//! GitHub Copilot 连接层。
//!
//! 照抄 pi `auth/oauth/github-copilot.ts` 与 `api/github-copilot-headers.ts` 的确定部分：
//! - 长期 GitHub 令牌（PAT / 设备流换来的 OAuth token）通过 `copilot_internal/v2/token`
//!   换取短期 Copilot token，响应 `expires_at` 为秒级 Unix 时间，提前 5 分钟刷新并缓存；
//! - 业务请求统一带 Copilot 固定头与 `X-Initiator` / `Openai-Intent`。
//!
//! 设备码登录、模型策略开通（`/models/{id}/policy`）属于有状态交互/账户管理，不在本模块；
//! 长期令牌由外层 [`AccessTokenProvider`] 注入，这里不内置假登录。

use std::cell::RefCell;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::Value;

use crate::types::{ErrorCode, ModelError};

use super::auth::AccessTokenProvider;
use super::transport::{upsert_header, HttpTransport, WireRequest, WireResponse};

const USER_AGENT: &str = "GitHubCopilotChat/0.35.0";
const EDITOR_VERSION: &str = "vscode/1.107.0";
const EDITOR_PLUGIN_VERSION: &str = "copilot-chat/0.35.0";
const INTEGRATION_ID: &str = "vscode-chat";
const API_VERSION: &str = "2026-06-01";
/// pi：过期前 5 分钟即视为需要刷新（`expiresAt * 1000 - 5 * 60 * 1000`）。
const REFRESH_MARGIN_SECS: u64 = 5 * 60;

/// GitHub OAuth 公开客户端 ID（pi 内 base64 常量解码：`Iv1.b507a08c87ecfe98`）。
/// 设备码登录与 token 交换都用它；这是公开的 OAuth client_id，不是密钥。
pub const GITHUB_COPILOT_CLIENT_ID: &str = "Iv1.b507a08c87ecfe98";
/// 设备流申请的 scope（与 pi 一致）。
pub const GITHUB_COPILOT_SCOPE: &str = "read:user";

/// GitHub 登录域（设备码 / OAuth token）。默认 `github.com`，企业版传企业域。
pub fn github_login_domain(enterprise_domain: Option<&str>) -> &str {
    enterprise_domain
        .map(str::trim)
        .filter(|d| !d.is_empty())
        .unwrap_or("github.com")
}

/// 换 Copilot 短期 token 的地址。默认 `https://api.github.com/...`；
/// 企业域 `example.ghe.com` 走 `https://api.example.ghe.com/...`。
pub fn copilot_token_url(enterprise_domain: Option<&str>) -> String {
    let domain = github_login_domain(enterprise_domain);
    format!("https://api.{domain}/copilot_internal/v2/token")
}

/// 从 Copilot token 正文的 `proxy-ep=...;` 派生业务 API 根：
/// `proxy.individual.githubcopilot.com` -> `https://api.individual.githubcopilot.com`。
pub fn api_base_from_copilot_token(token: &str) -> Option<String> {
    let proxy_host = token
        .split(';')
        .filter_map(|part| part.trim().strip_prefix("proxy-ep="))
        .map(str::trim)
        .find(|h| !h.is_empty())?;
    let api_host = match proxy_host.strip_prefix("proxy.") {
        Some(rest) => format!("api.{rest}"),
        None => proxy_host.to_string(),
    };
    Some(format!("https://{api_host}"))
}

/// 按最后一条消息判断请求发起方（pi `inferCopilotInitiator`）。
///
/// 本仓线协议里工具结果有两种落点：OpenAI 的 `role:"tool"`，或 Anthropic 风格把
/// `tool_result` 包在 `user` 消息的内容数组里；两者都算 agent 续跑，而不是用户新输入。
/// 解析失败 / 无消息时按 pi 的默认返回 `user`。
pub fn initiator_from_body(body: &str) -> &'static str {
    let Ok(value) = serde_json::from_str::<Value>(body) else {
        return "user";
    };
    let Some(last) = value
        .get("messages")
        .and_then(|m| m.as_array())
        .and_then(|a| a.last())
    else {
        return "user";
    };

    let role = last.get("role").and_then(|r| r.as_str()).unwrap_or("");
    if role == "assistant" || role == "tool" {
        return "agent";
    }
    if role == "user" {
        if let Some(content) = last.get("content").and_then(|c| c.as_array()) {
            let is_tool_result = content.iter().any(|block| {
                let ty = block.get("type").and_then(|t| t.as_str()).unwrap_or("");
                matches!(
                    ty,
                    "tool_result" | "function_call_output" | "toolCallOutput"
                )
            });
            if is_tool_result {
                return "agent";
            }
        }
    }
    "user"
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn common_headers(headers: &mut Vec<(String, String)>) {
    for (k, v) in [
        ("user-agent", USER_AGENT),
        ("editor-version", EDITOR_VERSION),
        ("editor-plugin-version", EDITOR_PLUGIN_VERSION),
        ("copilot-integration-id", INTEGRATION_ID),
        ("x-github-api-version", API_VERSION),
    ] {
        upsert_header(headers, k, v.to_string());
    }
}

async fn collect_body(response: &mut WireResponse) -> Result<Vec<u8>, ModelError> {
    let mut out = Vec::new();
    while let Some(chunk) = response.body.next().await {
        out.extend_from_slice(&chunk?);
    }
    Ok(out)
}

/// 用长期 GitHub 令牌换并缓存 Copilot 短期令牌的提供者。
pub struct CopilotTokenProvider<T, G> {
    inner: T,
    github: G,
    enterprise_domain: Option<String>,
    cache: RefCell<Option<(String, u64)>>,
}

impl<T, G> CopilotTokenProvider<T, G> {
    pub fn new(inner: T, github: G, enterprise_domain: Option<String>) -> Self {
        Self {
            inner,
            github,
            enterprise_domain,
            cache: RefCell::new(None),
        }
    }

    /// 强制发起一次换票（忽略缓存），成功后写入缓存。
    pub async fn refresh(&self) -> Result<String, ModelError>
    where
        T: HttpTransport,
        G: AccessTokenProvider,
    {
        let github_token = self.github.access_token().await?;
        let url = copilot_token_url(self.enterprise_domain.as_deref());
        let mut headers = Vec::new();
        upsert_header(&mut headers, "accept", "application/json".to_string());
        upsert_header(
            &mut headers,
            "authorization",
            format!("Bearer {github_token}"),
        );
        common_headers(&mut headers);

        let request = WireRequest {
            method: "GET",
            url,
            headers,
            body: String::new(),
        };

        let mut response = self.inner.send(request).await?;
        let bytes = collect_body(&mut response).await?;
        if !(200..300).contains(&response.status) {
            let text = String::from_utf8_lossy(&bytes);
            return Err(ModelError::new(
                ErrorCode::from_http(response.status),
                format!("Copilot 换票失败 HTTP {}: {}", response.status, text.trim()),
            ));
        }

        let parsed: Value = serde_json::from_slice(&bytes).map_err(|e| {
            ModelError::new(
                ErrorCode::InvalidRequest,
                format!("Copilot 换票响应不是合法 JSON: {e}"),
            )
        })?;
        let token = parsed
            .get("token")
            .and_then(|t| t.as_str())
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                ModelError::new(ErrorCode::InvalidRequest, "Copilot 换票响应缺少 token")
            })?;
        let expires_at = parsed
            .get("expires_at")
            .and_then(|e| e.as_f64())
            .map(|e| e as u64)
            .ok_or_else(|| {
                ModelError::new(ErrorCode::InvalidRequest, "Copilot 换票响应缺少 expires_at")
            })?;

        let token = token.to_string();
        self.cache.replace(Some((token.clone(), expires_at)));
        Ok(token)
    }
}

#[async_trait(?Send)]
impl<T, G> AccessTokenProvider for CopilotTokenProvider<T, G>
where
    T: HttpTransport,
    G: AccessTokenProvider,
{
    async fn access_token(&self) -> Result<String, ModelError> {
        let cached = self.cache.borrow().clone();
        if let Some((token, expires_at)) = cached {
            if expires_at.saturating_sub(REFRESH_MARGIN_SECS) > now_secs() {
                return Ok(token);
            }
        }
        self.refresh().await
    }
}

/// 给 Copilot 业务请求注入短期令牌、固定头与动态发起方头。
///
/// `P` 通常是 [`CopilotTokenProvider`]，也可以是外部已换好的静态 Copilot token。
pub struct CopilotTransport<T, P> {
    inner: T,
    tokens: P,
}

impl<T, P> CopilotTransport<T, P> {
    pub fn new(inner: T, tokens: P) -> Self {
        Self { inner, tokens }
    }
}

#[async_trait(?Send)]
impl<T: HttpTransport, P: AccessTokenProvider> HttpTransport for CopilotTransport<T, P> {
    async fn send(&self, mut request: WireRequest) -> Result<WireResponse, ModelError> {
        let token = self.tokens.access_token().await?;
        upsert_header(
            &mut request.headers,
            "authorization",
            format!("Bearer {token}"),
        );
        common_headers(&mut request.headers);
        upsert_header(
            &mut request.headers,
            "x-initiator",
            initiator_from_body(&request.body).to_string(),
        );
        upsert_header(
            &mut request.headers,
            "openai-intent",
            "conversation-edits".to_string(),
        );
        self.inner.send(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::StaticBearer;
    use futures_util::stream;
    use std::cell::RefCell;
    use std::rc::Rc;

    type ReqLog = Rc<RefCell<Vec<WireRequest>>>;

    struct ScriptTransport {
        log: ReqLog,
        status: u16,
        body: String,
    }

    #[async_trait(?Send)]
    impl HttpTransport for ScriptTransport {
        async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
            self.log.borrow_mut().push(request);
            let bytes = self.body.clone().into_bytes();
            Ok(WireResponse {
                status: self.status,
                retry_after_ms: None,
                retry_forbidden: false,
                body: Box::pin(stream::iter(vec![Ok(bytes)])),
            })
        }
    }

    #[test]
    fn token_url_default_and_enterprise() {
        assert_eq!(
            copilot_token_url(None),
            "https://api.github.com/copilot_internal/v2/token"
        );
        assert_eq!(
            copilot_token_url(Some("ghe.example.com")),
            "https://api.ghe.example.com/copilot_internal/v2/token"
        );
    }

    #[test]
    fn base_from_proxy_ep() {
        let token = "tid=abc;exp=1;proxy-ep=proxy.individual.githubcopilot.com;x=y";
        assert_eq!(
            api_base_from_copilot_token(token).as_deref(),
            Some("https://api.individual.githubcopilot.com")
        );
        assert_eq!(api_base_from_copilot_token("tid=abc"), None);
    }

    #[test]
    fn initiator_rules() {
        let assistant = r#"{"messages":[{"role":"user"},{"role":"assistant"}]}"#;
        assert_eq!(initiator_from_body(assistant), "agent");

        let user = r#"{"messages":[{"role":"assistant"},{"role":"user"}]}"#;
        assert_eq!(initiator_from_body(user), "user");

        let openai_tool = r#"{"messages":[{"role":"tool","content":"ok"}]}"#;
        assert_eq!(initiator_from_body(openai_tool), "agent");

        let anthropic_tool = r#"{"messages":[{"role":"user","content":[{"type":"tool_result"}]}]}"#;
        assert_eq!(initiator_from_body(anthropic_tool), "agent");

        assert_eq!(initiator_from_body("not json"), "user");
        assert_eq!(initiator_from_body(r#"{}"#), "user");
    }

    #[tokio::test]
    async fn exchanges_then_caches_until_expiry() {
        let log: ReqLog = Rc::new(RefCell::new(Vec::new()));
        let transport = ScriptTransport {
            log: log.clone(),
            status: 200,
            body: r#"{"token":"cp-token","expires_at":9999999999}"#.into(),
        };
        let provider = CopilotTokenProvider::new(transport, StaticBearer("gh-pat".into()), None);

        assert_eq!(provider.access_token().await.unwrap(), "cp-token");
        assert_eq!(provider.access_token().await.unwrap(), "cp-token");
        assert_eq!(log.borrow().len(), 1, "未过期不应重复换票");

        let req = &log.borrow()[0];
        assert_eq!(req.method, "GET");
        assert_eq!(req.url, "https://api.github.com/copilot_internal/v2/token");
        assert!(req
            .headers
            .iter()
            .any(|(k, v)| k == "authorization" && v == "Bearer gh-pat"));
        assert!(req
            .headers
            .iter()
            .any(|(k, v)| k == "copilot-integration-id" && v == INTEGRATION_ID));
    }

    #[tokio::test]
    async fn expired_token_is_refreshed_each_time() {
        let log: ReqLog = Rc::new(RefCell::new(Vec::new()));
        let transport = ScriptTransport {
            log: log.clone(),
            status: 200,
            body: r#"{"token":"cp","expires_at":1}"#.into(),
        };
        let provider = CopilotTokenProvider::new(transport, StaticBearer("gh".into()), None);
        provider.access_token().await.unwrap();
        provider.access_token().await.unwrap();
        assert_eq!(
            log.borrow().len(),
            2,
            "已过期（或在刷新窗口内）必须重新换票"
        );
    }

    #[tokio::test]
    async fn exchange_http_error_is_classified() {
        let log: ReqLog = Rc::new(RefCell::new(Vec::new()));
        let transport = ScriptTransport {
            log,
            status: 401,
            body: r#"{"message":"bad credentials"}"#.into(),
        };
        let provider = CopilotTokenProvider::new(transport, StaticBearer("bad".into()), None);
        let err = provider.access_token().await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Auth);
    }

    #[tokio::test]
    async fn business_transport_injects_headers() {
        let log: ReqLog = Rc::new(RefCell::new(Vec::new()));
        let inner = ScriptTransport {
            log: log.clone(),
            status: 200,
            body: String::new(),
        };
        let transport = CopilotTransport::new(inner, StaticBearer("cp".into()));
        let body = r#"{"messages":[{"role":"assistant"}]}"#.to_string();
        let req = WireRequest::post("https://api.x/chat", body);
        transport.send(req).await.unwrap();

        let sent = &log.borrow()[0];
        let header = |name: &str| {
            sent.headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        assert_eq!(header("authorization"), Some("Bearer cp"));
        assert_eq!(header("x-initiator"), Some("agent"));
        assert_eq!(header("openai-intent"), Some("conversation-edits"));
        assert_eq!(header("editor-version"), Some(EDITOR_VERSION));
    }
}
