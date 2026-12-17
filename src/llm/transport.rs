//! 模型 HTTP 传输端口（AI 层的最后一跳）。
//!
//! 翻译员负责“请求/响应长什么样”，传输只负责“把字节发出去、把字节流收回来”。
//! 真实 reqwest / 云 SDK 是这个端口的外层实现，按用户约定在真正接通网络时再选型；
//! 测试用录制字节实现，不依赖网络与真实密钥。重试不在这一层，归 [`crate::recovery`]。

use std::pin::Pin;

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
    /// 已从 `Retry-After` 解析出的等待毫秒（仅 delta-seconds；HTTP-date 暂不解析）。
    pub retry_after_ms: Option<u64>,
    pub body: ByteStream,
}

/// 可替换的 HTTP 传输。本地（非 `Send`）异步：内核是 current-thread 协作式。
#[async_trait::async_trait(?Send)]
pub trait HttpTransport {
    async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError>;
}

/// 解析 `Retry-After` 头值。数字按秒；HTTP 日期格式需要时钟换算，当前不支持，
/// 返回 `None` 交由上层走默认指数退避（不臆造时间）。
pub fn retry_after_ms(value: &str) -> Option<u64> {
    value.trim().parse::<u64>().ok().map(|secs| secs * 1000)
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
    fn parses_delta_seconds() {
        assert_eq!(retry_after_ms("30"), Some(30_000));
        assert_eq!(retry_after_ms(" 2 "), Some(2_000));
        assert_eq!(retry_after_ms("Wed, 21 Oct 2099 07:28:00 GMT"), None);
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
