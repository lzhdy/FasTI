//! 基于 reqwest 的真实 HTTP 传输（[`HttpTransport`] 的生产实现）。
//!
//! 职责极窄：把已签名 / 已加鉴权头的 [`WireRequest`] 发出去，把响应状态、
//! `Retry-After` 和字节流交给上层网关。**不重试**；默认请求总时限覆盖连接、
//! 响应头与响应体，避免连接建立后或流中途停住时无限等待。块间取消另由
//! [`crate::ports::CancelToken`] 与外层恢复策略负责。
//!
//! 测试只打本机 loopback，不访问外网、不需要密钥。

use std::time::Duration;

use futures_util::StreamExt;

use crate::types::{ErrorCode, ModelError};

use super::transport::{
    retry_override, server_retry_delay_ms, HttpTransport, WireRequest, WireResponse,
};

/// 默认单次 HTTP 请求总时限；覆盖连接、响应头和正在读取的响应体。
/// pi 的 `ProviderRequestOptions.timeoutMs` 允许 provider 设置同类 HTTP 超时，
/// 其文档举例 OpenAI / Anthropic SDK 默认 10 分钟。
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// reqwest 客户端传输。连接池 / TLS 后端由内部 [`reqwest::Client`] 持有，可跨请求复用。
#[derive(Clone)]
pub struct ReqwestTransport {
    client: reqwest::Client,
    request_timeout: Option<Duration>,
}

impl ReqwestTransport {
    /// 用默认 TLS（rustls）、连接池与 10 分钟请求总时限构造。
    pub fn new() -> Result<Self, ModelError> {
        let client = reqwest::Client::builder().build().map_err(|e| {
            ModelError::new(ErrorCode::Server, format!("初始化 HTTP 客户端失败: {e}"))
        })?;
        Ok(Self {
            client,
            request_timeout: Some(DEFAULT_REQUEST_TIMEOUT),
        })
    }

    /// 复用外部已配置的 [`reqwest::Client`]（代理、自定义根证书等由外层装配）。
    /// 此时不在每个请求上叠加默认时限，超时完全沿用外部 client 配置。
    pub fn with_client(client: reqwest::Client) -> Self {
        Self {
            client,
            request_timeout: None,
        }
    }

    /// 覆盖当前传输的单请求总时限。
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = Some(timeout);
        self
    }
}

fn map_reqwest_error(error: reqwest::Error) -> ModelError {
    let code = if error.is_builder() {
        ErrorCode::InvalidRequest
    } else if error.is_timeout() {
        ErrorCode::Timeout
    } else if error.is_connect() || error.is_request() || error.is_body() {
        // 连接 / 发送 / 响应体中断：传输层故障，交给恢复层判断是否可重试。
        ErrorCode::Server
    } else {
        ErrorCode::Unknown
    };
    ModelError::new(code, format!("HTTP 传输失败: {error}"))
}

#[async_trait::async_trait(?Send)]
impl HttpTransport for ReqwestTransport {
    async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
        let method =
            reqwest::Method::from_bytes(request.method.as_bytes()).unwrap_or(reqwest::Method::POST);

        let mut builder = self.client.request(method, &request.url).body(request.body);
        if let Some(timeout) = self.request_timeout {
            builder = builder.timeout(timeout);
        }
        for (name, value) in &request.headers {
            builder = builder.header(name, value);
        }

        let response = builder.send().await.map_err(map_reqwest_error)?;

        let status = response.status().as_u16();
        let headers = response.headers();
        let retry_after_ms = server_retry_delay_ms(
            headers.get("retry-after-ms").and_then(|v| v.to_str().ok()),
            headers
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
        );
        let retry_decision =
            retry_override(headers.get("x-should-retry").and_then(|v| v.to_str().ok()));

        let body = response
            .bytes_stream()
            .map(|chunk| chunk.map(|b| b.to_vec()).map_err(map_reqwest_error));

        Ok(WireResponse {
            status,
            retry_after_ms,
            retry_override: retry_decision,
            body: Box::pin(body),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::transport::WireRequest;
    use futures_util::StreamExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn sends_headers_and_streams_error_response() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            // 请求体极小，一次读即可拿到完整请求；读完再回。
            let _ = socket.read(&mut buf).await;
            socket
                .write_all(
                    b"HTTP/1.1 429 Too Many Requests\r\n\
                      retry-after: 5\r\n\
                      retry-after-ms: 250\r\n\
                      x-should-retry: false\r\n\
                      content-length: 2\r\n\
                      connection: close\r\n\r\nok",
                )
                .await
                .unwrap();
            socket.shutdown().await.ok();
        });

        let transport = ReqwestTransport::new().unwrap();
        let request =
            WireRequest::post(format!("http://{addr}/v1/chat"), "{}".into()).bearer("test-key");

        let response = transport.send(request).await.unwrap();
        assert_eq!(response.status, 429);
        assert_eq!(response.retry_after_ms, Some(250));
        assert_eq!(response.retry_override, Some(false));

        let chunks: Vec<Result<Vec<u8>, ModelError>> = response.body.collect().await;
        let mut all = Vec::new();
        for chunk in chunks {
            all.extend(chunk.unwrap());
        }
        assert_eq!(all, b"ok");
    }

    #[tokio::test]
    async fn request_timeout_covers_response_body_after_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let _ = socket.read(&mut buf).await;
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\n\
                      content-length: 100\r\n\
                      connection: close\r\n\r\n",
                )
                .await
                .unwrap();
            // 已发送响应头，但一直不发声明的 100 字节 body。
            tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let transport = ReqwestTransport::new().unwrap();
        assert_eq!(transport.request_timeout, Some(DEFAULT_REQUEST_TIMEOUT));
        let transport = transport.with_request_timeout(Duration::from_millis(100));
        let request = WireRequest::post(format!("http://{addr}/v1/chat"), "{}".into());

        let error = tokio::time::timeout(Duration::from_secs(2), async {
            match transport.send(request).await {
                Ok(mut response) => response
                    .body
                    .next()
                    .await
                    .expect("响应体应返回超时错误而不是永久等待")
                    .expect_err("停滞响应体应失败"),
                Err(error) => error,
            }
        })
        .await
        .expect("测试不应挂起");

        assert_eq!(error.code, ErrorCode::Timeout, "{error:?}");
    }
}
