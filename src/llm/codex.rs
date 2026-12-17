//! OpenAI Codex Responses 的 SSE 连接层（pi `openai-codex-responses.ts`）。
//!
//! Codex 与标准 Responses 共用请求体与 12 事件翻译（[`super::openai_responses`]），
//! 差别只在连接与鉴权：
//! - URL 是 `{base}/codex/responses`，默认 `https://chatgpt.com/backend-api`；
//! - 用 ChatGPT 登录得到的 OAuth JWT（不是平台 API key），并要从 JWT payload 的
//!   `https://api.openai.com/auth.chatgpt_account_id` 解出账号，放 `chatgpt-account-id`；
//! - SSE 请求带 `OpenAI-Beta: responses=experimental`。
//!
//! 本模块只做**可离线确定**的 SSE HTTP 形态。两项 pi 能力刻意不在此伪造：
//! - ChatGPT OAuth 登录 / token 刷新：由 [`super::auth::AccessTokenProvider`] 注入
//!   （真实换 token 是外部 OAuth 流程，需凭证与联网）；
//! - WebSocket 主传输（连接缓存、续接、zstd 请求压缩）：是另一条有状态双向传输端口，
//!   不套进当前请求-响应 [`super::HttpTransport`]；SSE 是 pi 自身保留的回退路径，
//!   功能完整，WS 属于传输后端替换，不改 loop 与事件翻译。

use async_trait::async_trait;
use serde_json::Value;

use crate::types::{ErrorCode, ModelError};

use super::auth::AccessTokenProvider;
use super::transport::{upsert_header, HttpTransport, WireRequest, WireResponse};

/// pi `DEFAULT_CODEX_BASE_URL`。
pub const DEFAULT_CODEX_BASE_URL: &str = "https://chatgpt.com/backend-api";
/// Codex SSE beta 头（pi `buildSSEHeaders`）。
pub const CODEX_BETA_HEADER: &str = "responses=experimental";
/// JWT payload 中账号信息的命名空间 claim。
const AUTH_CLAIM_NAMESPACE: &str = "https://api.openai.com/auth";

/// 归一 Codex SSE 端点（pi `resolveCodexUrl`）：
/// 已以 `/codex/responses` 结尾原样；`/codex` 补 `/responses`；其余补 `/codex/responses`。
pub fn codex_url(base_url: Option<&str>) -> String {
    let raw = base_url
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_CODEX_BASE_URL);
    let normalized = raw.trim_end_matches('/');
    if normalized.ends_with("/codex/responses") {
        normalized.to_string()
    } else if normalized.ends_with("/codex") {
        format!("{normalized}/responses")
    } else {
        format!("{normalized}/codex/responses")
    }
}

/// 从 ChatGPT OAuth JWT（不验签，仅解 base64url payload）提取 account id。
///
/// 与 pi `extractAccountId` 一致：token 是三段 JWT，第二段是 JSON，账号在
/// `https://api.openai.com/auth.chatgpt_account_id`。格式错误 / 缺 claim 返回 Auth 错误。
pub fn extract_account_id(jwt: &str) -> Result<String, ModelError> {
    let payload_b64 = jwt
        .split('.')
        .nth(1)
        .ok_or_else(|| ModelError::new(ErrorCode::Auth, "Codex token 不是三段 JWT"))?;
    let bytes = base64url_decode(payload_b64)
        .map_err(|_| ModelError::new(ErrorCode::Auth, "Codex token payload 不是合法 base64url"))?;
    let payload: Value = serde_json::from_slice(&bytes)
        .map_err(|_| ModelError::new(ErrorCode::Auth, "Codex token payload 不是合法 JSON"))?;
    payload
        .get(AUTH_CLAIM_NAMESPACE)
        .and_then(|auth| auth.get("chatgpt_account_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| ModelError::new(ErrorCode::Auth, "Codex token 缺少 chatgpt_account_id"))
}

/// 无填充 base64url 解码（JWT payload 专用；不引额外依赖）。
fn base64url_decode(input: &str) -> Result<Vec<u8>, ()> {
    let mut buf = input.replace('-', "+").replace('_', "/");
    while !buf.len().is_multiple_of(4) {
        buf.push('=');
    }

    fn sextet(c: u8) -> Result<u8, ()> {
        match c {
            b'A'..=b'Z' => Ok(c - b'A'),
            b'a'..=b'z' => Ok(c - b'a' + 26),
            b'0'..=b'9' => Ok(c - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(()),
        }
    }

    let bytes = buf.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() * 3 / 4);
    let mut chunk = [0u8; 4];
    let mut n = 0;
    for &c in bytes {
        if c == b'=' {
            break;
        }
        chunk[n] = sextet(c)?;
        n += 1;
        if n == 4 {
            out.push((chunk[0] << 2) | (chunk[1] >> 4));
            out.push((chunk[1] << 4) | (chunk[2] >> 2));
            out.push((chunk[2] << 6) | chunk[3]);
            n = 0;
        }
    }
    match n {
        2 => out.push((chunk[0] << 2) | (chunk[1] >> 4)),
        3 => {
            out.push((chunk[0] << 2) | (chunk[1] >> 4));
            out.push((chunk[1] << 4) | (chunk[2] >> 2));
        }
        _ => {}
    }
    Ok(out)
}

/// 用 ChatGPT OAuth token 装饰 Codex SSE 请求的传输层。
///
/// 每次发送前向 [`AccessTokenProvider`] 取最新 token（刷新由其实现负责），解出账号，
/// 覆盖 `Authorization` / `chatgpt-account-id` / `OpenAI-Beta` / `originator` 后转发。
pub struct CodexAuthTransport<T, P> {
    inner: T,
    tokens: P,
    originator: String,
}

impl<T, P> CodexAuthTransport<T, P> {
    /// 默认 originator 标识本 harness（pi 写死 `"pi"`，这里不冒充其来源）。
    pub fn new(inner: T, tokens: P) -> Self {
        Self {
            inner,
            tokens,
            originator: "fasthi".to_string(),
        }
    }

    /// 覆盖 originator（如需对齐官方客户端白名单）。
    pub fn with_originator(mut self, originator: impl Into<String>) -> Self {
        self.originator = originator.into();
        self
    }
}

#[async_trait(?Send)]
impl<T, P> HttpTransport for CodexAuthTransport<T, P>
where
    T: HttpTransport,
    P: AccessTokenProvider,
{
    async fn send(&self, mut request: WireRequest) -> Result<WireResponse, ModelError> {
        let token = self.tokens.access_token().await?;
        let account_id = extract_account_id(&token)?;

        upsert_header(
            &mut request.headers,
            "authorization",
            format!("Bearer {token}"),
        );
        upsert_header(&mut request.headers, "chatgpt-account-id", account_id);
        upsert_header(
            &mut request.headers,
            "OpenAI-Beta",
            CODEX_BETA_HEADER.to_string(),
        );
        upsert_header(&mut request.headers, "originator", self.originator.clone());
        self.inner.send(request).await
    }
}

/// Codex WebSocket beta 协议版本（pi `OPENAI_BETA_RESPONSES_WEBSOCKETS`）。
pub const CODEX_WS_BETA_HEADER: &str = "responses_websockets=2026-02-06";

/// 把 Codex SSE 端点换成 WebSocket 端点：路径不变，仅 `https→wss` / `http→ws`
/// （对应 pi `resolveCodexWebSocketUrl`）。
pub fn codex_ws_url(base_url: Option<&str>) -> String {
    codex_url(base_url)
        .replacen("https://", "wss://", 1)
        .replacen("http://", "ws://", 1)
}

/// 构造 Codex WS 握手头（对应 pi `buildWebSocketHeaders`）。
///
/// 在鉴权 / 账号 / originator 基础上，删除 SSE 专用的 `accept`、`content-type` 与旧
/// `OpenAI-Beta`，换成 WS beta；`x-client-request-id` 与 `session-id` 同取本次请求 id。
pub fn apply_codex_ws_headers(
    headers: &mut Vec<(String, String)>,
    account_id: &str,
    token: &str,
    request_id: &str,
    originator: &str,
) {
    headers.retain(|(name, _)| {
        !matches!(
            name.to_ascii_lowercase().as_str(),
            "accept" | "content-type" | "openai-beta"
        )
    });
    upsert_header(headers, "authorization", format!("Bearer {token}"));
    upsert_header(headers, "chatgpt-account-id", account_id.to_string());
    upsert_header(headers, "OpenAI-Beta", CODEX_WS_BETA_HEADER.to_string());
    upsert_header(headers, "x-client-request-id", request_id.to_string());
    upsert_header(headers, "session-id", request_id.to_string());
    upsert_header(headers, "originator", originator.to_string());
}

/// 把 Responses 请求体包成 Codex WS 文本帧：`{"type":"response.create", ...body}`。
///
/// 服务端回帧仍是逐帧一个 Responses 事件（`response.completed/done/...`），可直接喂给
/// [`super::openai_responses::ResponsesTranslator`]，无需另一套事件翻译。
pub fn codex_ws_create_frame(body: &Value) -> Result<String, ModelError> {
    let Some(mut object) = body.as_object().cloned() else {
        return Err(ModelError::new(
            ErrorCode::InvalidRequest,
            "Codex WS 请求体必须是 JSON 对象",
        ));
    };
    object.insert(
        "type".to_string(),
        Value::String("response.create".to_string()),
    );
    serde_json::to_string(&Value::Object(object)).map_err(|e| {
        ModelError::new(
            ErrorCode::InvalidRequest,
            format!("序列化 Codex WS 帧失败: {e}"),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;
    use std::cell::RefCell;
    use std::rc::Rc;

    fn b64url_encode(bytes: &[u8]) -> String {
        const TABLE: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let b0 = chunk[0] as u32;
            let b1 = *chunk.get(1).unwrap_or(&0) as u32;
            let b2 = *chunk.get(2).unwrap_or(&0) as u32;
            let triple = (b0 << 16) | (b1 << 8) | b2;
            out.push(TABLE[((triple >> 18) & 63) as usize] as char);
            out.push(TABLE[((triple >> 12) & 63) as usize] as char);
            if chunk.len() > 1 {
                out.push(TABLE[((triple >> 6) & 63) as usize] as char);
            }
            if chunk.len() > 2 {
                out.push(TABLE[(triple & 63) as usize] as char);
            }
        }
        out
    }

    fn jwt_with(payload: &str) -> String {
        format!(
            "{}.{}.sig",
            b64url_encode(b"{}"),
            b64url_encode(payload.as_bytes())
        )
    }

    #[test]
    fn url_normalization_matches_pi() {
        assert_eq!(
            codex_url(None),
            "https://chatgpt.com/backend-api/codex/responses"
        );
        assert_eq!(
            codex_url(Some("https://chatgpt.com/backend-api/")),
            "https://chatgpt.com/backend-api/codex/responses"
        );
        assert_eq!(
            codex_url(Some("https://h/codex")),
            "https://h/codex/responses"
        );
        assert_eq!(
            codex_url(Some("https://h/codex/responses")),
            "https://h/codex/responses"
        );
    }

    #[test]
    fn extracts_account_id_from_jwt_claim() {
        let token = jwt_with(r#"{"https://api.openai.com/auth":{"chatgpt_account_id":"acct_42"}}"#);
        assert_eq!(extract_account_id(&token).unwrap(), "acct_42");

        assert!(extract_account_id("not-a-jwt").is_err());
        assert!(extract_account_id(&jwt_with(r#"{"other":1}"#)).is_err());
    }

    struct Rec {
        headers: Rc<RefCell<Vec<(String, String)>>>,
        url: Rc<RefCell<String>>,
    }

    #[async_trait(?Send)]
    impl HttpTransport for Rec {
        async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
            *self.headers.borrow_mut() = request.headers;
            *self.url.borrow_mut() = request.url;
            Ok(WireResponse {
                status: 200,
                retry_after_ms: None,
                retry_forbidden: false,
                body: Box::pin(stream::iter(vec![])),
            })
        }
    }

    struct FixedToken(String);

    #[async_trait(?Send)]
    impl AccessTokenProvider for FixedToken {
        async fn access_token(&self) -> Result<String, ModelError> {
            Ok(self.0.clone())
        }
    }

    #[tokio::test]
    async fn transport_injects_codex_headers() {
        let headers = Rc::new(RefCell::new(Vec::new()));
        let url = Rc::new(RefCell::new(String::new()));
        let token = jwt_with(r#"{"https://api.openai.com/auth":{"chatgpt_account_id":"acct_9"}}"#);
        let transport = CodexAuthTransport::new(
            Rec {
                headers: headers.clone(),
                url: url.clone(),
            },
            FixedToken(token.clone()),
        );

        transport
            .send(WireRequest::post(codex_url(None), "{}".to_string()))
            .await
            .unwrap();

        let hs = headers.borrow();
        assert!(hs
            .iter()
            .any(|(k, v)| k == "authorization" && v == &format!("Bearer {token}")));
        assert!(hs
            .iter()
            .any(|(k, v)| k == "chatgpt-account-id" && v == "acct_9"));
        assert!(hs
            .iter()
            .any(|(k, v)| k == "OpenAI-Beta" && v == CODEX_BETA_HEADER));
        assert!(hs.iter().any(|(k, _)| k == "originator"));
        assert!(url.borrow().ends_with("/codex/responses"));
    }

    #[test]
    fn ws_url_switches_scheme_but_keeps_path() {
        assert_eq!(
            codex_ws_url(None),
            "wss://chatgpt.com/backend-api/codex/responses"
        );
        assert_eq!(
            codex_ws_url(Some("http://localhost:8000/codex")),
            "ws://localhost:8000/codex/responses"
        );
    }

    #[test]
    fn ws_headers_drop_sse_only_headers_and_pin_request_ids() {
        let mut headers = vec![
            ("accept".to_string(), "text/event-stream".to_string()),
            ("content-type".to_string(), "application/json".to_string()),
            ("OpenAI-Beta".to_string(), CODEX_BETA_HEADER.to_string()),
            ("x-custom".to_string(), "keep".to_string()),
        ];

        apply_codex_ws_headers(&mut headers, "acct_1", "jwt", "req-7", "fasthi");

        let get = |name: &str| {
            headers
                .iter()
                .rev()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        assert!(get("accept").is_none());
        assert!(get("content-type").is_none());
        assert_eq!(get("OpenAI-Beta"), Some(CODEX_WS_BETA_HEADER));
        assert_eq!(get("session-id"), Some("req-7"));
        assert_eq!(get("x-client-request-id"), Some("req-7"));
        assert_eq!(get("authorization"), Some("Bearer jwt"));
        assert_eq!(get("chatgpt-account-id"), Some("acct_1"));
        assert_eq!(get("originator"), Some("fasthi"));
        assert_eq!(get("x-custom"), Some("keep"));
    }

    #[test]
    fn ws_create_frame_flattens_body_under_response_create_type() {
        let body = serde_json::json!({
            "model": "gpt-codex",
            "input": [{"type": "message"}],
            "store": false,
        });
        let frame: Value = serde_json::from_str(&codex_ws_create_frame(&body).unwrap()).unwrap();
        assert_eq!(frame["type"], "response.create");
        assert_eq!(frame["model"], "gpt-codex");
        assert_eq!(frame["store"], false);
        assert!(frame["input"].is_array());

        assert!(codex_ws_create_frame(&Value::Array(vec![])).is_err());
    }
}
