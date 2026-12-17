//! 模型 HTTP 传输端口（AI 层的最后一跳）。
//!
//! 翻译员负责“请求/响应长什么样”，传输只负责“把字节发出去、把字节流收回来”。
//! 真实 reqwest / 云 SDK 是这个端口的外层实现，按用户约定在真正接通网络时再选型；
//! 测试用录制字节实现，不依赖网络与真实密钥。重试不在这一层，归 [`crate::recovery`]。

use std::pin::Pin;
use std::time::SystemTime;

use futures_util::Stream;

use crate::types::ModelError;

/// 已完成协议翻译的 HTTP 请求。
#[derive(Debug, Clone)]
pub struct WireRequest {
    pub method: &'static str,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl WireRequest {
    pub fn post(url: impl Into<String>, body: String) -> Self {
        Self {
            method: "POST",
            url: url.into(),
            headers: vec![
                ("content-type".to_string(), "application/json".to_string()),
                ("accept".to_string(), "text/event-stream".to_string()),
            ],
            body,
        }
    }

    pub fn bearer(self, token: &str) -> Self {
        self.header("authorization", format!("Bearer {token}"))
    }

    /// 追加一个请求头（如 Anthropic 的 `x-api-key` / `anthropic-version`）。
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// 大小写不敏感地覆盖同名头；不存在则追加（链式）。
    pub fn replace_header(mut self, name: &str, value: impl Into<String>) -> Self {
        upsert_header(&mut self.headers, name, value.into());
        self
    }
}

/// 大小写不敏感地覆盖同名请求头；不存在则追加。
pub fn upsert_header(headers: &mut Vec<(String, String)>, name: &str, value: String) {
    if let Some(existing) = headers
        .iter_mut()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
    {
        existing.1 = value;
    } else {
        headers.push((name.to_string(), value));
    }
}

/// 响应体字节块流；块错误也是统一模型错误（传输中断 / 超时等）。
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Vec<u8>, ModelError>> + 'static>>;

/// 拿到响应头后的 HTTP 响应。非 2xx 时 `body` 仍可能带厂商错误 JSON；
/// 共用驱动会有限读取一小段用于错误分类，读取上限 / 超时见 driver。
pub struct WireResponse {
    pub status: u16,
    /// 从 `Retry-After-MS` 或 `Retry-After` 解析出的等待毫秒。
    pub retry_after_ms: Option<u64>,
    /// `x-should-retry` 的明确决定；None 表示缺失或无法识别。
    pub retry_override: Option<bool>,
    pub body: ByteStream,
}

/// 可替换的 HTTP 传输。本地（非 `Send`）异步：内核是 current-thread 协作式。
#[async_trait::async_trait(?Send)]
pub trait HttpTransport {
    async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError>;
}

/// 解析 `Retry-After`：数字按秒（允许小数与负数），HTTP-date 按与当前时间的差值换算。
/// 已过期的日期和非正秒数返回 0；无法解析或秒数乘 1000 溢出时返回 `None`。
pub fn retry_after_ms(value: &str) -> Option<u64> {
    let value = value.trim();
    if let Ok(secs) = value.parse::<u64>() {
        return secs.checked_mul(1000);
    }
    if let Ok(secs) = value.parse::<f64>() {
        if !secs.is_finite() {
            return None;
        }
        if secs <= 0.0 {
            return Some(0);
        }
        let delay_ms = secs * 1000.0;
        if !delay_ms.is_finite() || delay_ms >= u64::MAX as f64 {
            return None;
        }
        return Some(delay_ms.ceil() as u64);
    }

    let retry_at = httpdate::parse_http_date(value).ok()?;
    let delay_ms = retry_at
        .duration_since(SystemTime::now())
        .map(|delay| delay.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0);
    Some(delay_ms)
}

/// 解析非标准但被 OpenAI / pi 使用的 `retry-after-ms`。
/// 非有限值或超出 `u64` 的值视为无效；负数按 0，正小数向上取整，避免缩短等待。
pub fn retry_after_ms_header(value: &str) -> Option<u64> {
    let millis = value.trim().parse::<f64>().ok()?;
    if !millis.is_finite() || millis >= u64::MAX as f64 {
        return None;
    }
    if millis <= 0.0 {
        return Some(0);
    }
    Some(millis.ceil() as u64)
}

/// `retry-after-ms` 优先；缺失或无效时回退到标准 `Retry-After`。
pub fn server_retry_delay_ms(
    retry_after_ms_value: Option<&str>,
    retry_after_value: Option<&str>,
) -> Option<u64> {
    if let Some(value) = retry_after_ms_value {
        if let Some(ms) = retry_after_ms_header(value) {
            return Some(ms);
        }
    }
    retry_after_value.and_then(retry_after_ms)
}

/// 只采纳明确的 `true` / `false`；缺失或无法识别时保持错误类别判定。
pub fn retry_override(value: Option<&str>) -> Option<bool> {
    match value?.trim() {
        value if value.eq_ignore_ascii_case("true") => Some(true),
        value if value.eq_ignore_ascii_case("false") => Some(false),
        _ => None,
    }
}

/// 给每个请求补一组固定头的传输装饰。
///
/// 用于会话/网关上下文这类**装配期或每会话确定、但不属于协议翻译**的头，例如 OpenCode 的
/// `x-opencode-session`（pi 仅在有 sessionId 时注入）。每个会话组装一个带对应值的实例即可；
/// 同名头大小写不敏感覆盖，不重复追加。
pub struct StaticHeadersTransport<T> {
    inner: T,
    headers: Vec<(String, String)>,
}

impl<T> StaticHeadersTransport<T> {
    pub fn new(inner: T, headers: Vec<(String, String)>) -> Self {
        Self { inner, headers }
    }

    /// 追加单个头的链式构造。
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

#[async_trait::async_trait(?Send)]
impl<T: HttpTransport> HttpTransport for StaticHeadersTransport<T> {
    async fn send(&self, mut request: WireRequest) -> Result<WireResponse, ModelError> {
        for (name, value) in &self.headers {
            upsert_header(&mut request.headers, name, value.clone());
        }
        self.inner.send(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_retry_delay_headers_with_millisecond_precedence() {
        assert_eq!(retry_after_ms("30"), Some(30_000));
        assert_eq!(retry_after_ms(" 2 "), Some(2_000));
        assert_eq!(retry_after_ms("1.5"), Some(1_500));
        assert_eq!(retry_after_ms("-1"), Some(0));
        assert_eq!(server_retry_delay_ms(Some("250"), Some("30")), Some(250));
        assert_eq!(server_retry_delay_ms(Some("12.5"), Some("30")), Some(13));
        assert_eq!(server_retry_delay_ms(Some("-1"), Some("30")), Some(0));
        assert_eq!(server_retry_delay_ms(None, Some(" 2 ")), Some(2_000));
        assert_eq!(
            server_retry_delay_ms(Some("not-a-number"), Some("2")),
            Some(2_000)
        );
        assert_eq!(server_retry_delay_ms(Some("NaN"), Some("2")), Some(2_000));
        assert_eq!(retry_override(Some(" false ")), Some(false));
        assert_eq!(retry_override(Some("TRUE")), Some(true));
        assert_eq!(retry_override(Some("0")), None);
        assert_eq!(retry_override(None), None);
    }

    #[test]
    fn parses_http_date_and_clamps_past_date_to_zero() {
        assert_eq!(retry_after_ms("Wed, 21 Oct 2015 07:28:00 GMT"), Some(0));
        assert!(matches!(
            retry_after_ms("Wed, 21 Oct 2099 07:28:00 GMT"),
            Some(ms) if ms > 0
        ));
        assert_eq!(retry_after_ms("not a date"), None);
    }

    #[test]
    fn overflowing_delta_seconds_is_unavailable_not_panicking() {
        assert_eq!(retry_after_ms(&u64::MAX.to_string()), None);
    }

    #[test]
    fn request_builds_bearer_header() {
        let req = WireRequest::post("https://x/v1/chat", "{}".into()).bearer("k");
        assert_eq!(req.method, "POST");
        assert!(req
            .headers
            .iter()
            .any(|(k, v)| k == "authorization" && v == "Bearer k"));
    }

    #[tokio::test]
    async fn static_headers_are_upserted() {
        use std::cell::RefCell;
        use std::rc::Rc;

        let seen: Rc<RefCell<Vec<WireRequest>>> = Rc::new(RefCell::new(Vec::new()));
        struct Record(Rc<RefCell<Vec<WireRequest>>>);
        #[async_trait::async_trait(?Send)]
        impl HttpTransport for Record {
            async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
                self.0.borrow_mut().push(request);
                Ok(WireResponse {
                    status: 200,
                    retry_after_ms: None,
                    retry_override: None,
                    body: Box::pin(futures_util::stream::empty()),
                })
            }
        }

        let inner = Record(seen.clone());
        let transport = StaticHeadersTransport::new(inner, Vec::new())
            .with_header("x-opencode-session", "sess-1")
            .with_header("X-OpenCode-Session", "sess-2"); // 同名不同大小写：覆盖而非重复

        let req =
            WireRequest::post("https://x", "{}".into()).header("x-opencode-session", "preexisting");
        transport.send(req).await.unwrap();

        let sent = &seen.borrow()[0];
        let values: Vec<&str> = sent
            .headers
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case("x-opencode-session"))
            .map(|(_, v)| v.as_str())
            .collect();
        assert_eq!(values, vec!["sess-2"]);
    }
}
