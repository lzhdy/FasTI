//! Bedrock 传输网关：SigV4 / bearer 传输 + 二进制 event-stream 拆帧 + 统一事件流。
//!
//! 与 OpenAI/Anthropic 的差别（pi 同样如此）：Bedrock ConverseStream 不是 SSE，而是
//! AWS 签名的 HTTP/2 + `application/vnd.amazon.eventstream` 二进制帧，因此不套
//! [`super::driver`] 的 SSE 状态机，在这里直接实现 [`Model`]；但块间取消、Start 前后
//! 重试边界、错误分类与标准驱动保持一致。请求/响应翻译复用 [`super::bedrock`]，
//! 签名复用 [`super::aws_auth::SigV4Transport`]，bearer 复用
//! [`super::auth::BearerAuthTransport`]。

use std::collections::VecDeque;

use bytes::BytesMut;
use futures_util::{stream::unfold, StreamExt};

use aws_smithy_eventstream::frame::{DecodedFrame, MessageFrameDecoder};
use aws_smithy_types::event_stream::HeaderValue;

use crate::ports::{CancelToken, Model, ModelStream};
use crate::types::{ErrorCode, ErrorTerm, ModelError, ModelEvent, ModelRequest};

use super::bedrock::{
    build_request_body, converse_stream_url, runtime_endpoint, BedrockCompat, BedrockTranslator,
};
use super::transport::{ByteStream, HttpTransport, WireRequest};

const EVENT_STREAM_ACCEPT: &str = "application/vnd.amazon.eventstream";

/// Bedrock 协议装配：模型 id、区域 / 自定义端点、输出上限与能力开关。
pub struct BedrockProtocol {
    pub model: String,
    pub region: String,
    pub endpoint: String,
    pub max_output_tokens: Option<u32>,
    pub compat: BedrockCompat,
}

impl BedrockProtocol {
    /// `endpoint` 为 None 时用标准 `https://bedrock-runtime.{region}.amazonaws.com`；
    /// VPC / 代理 / FIPS 由调用方显式给 base URL 覆盖。
    pub fn new(
        model: impl Into<String>,
        region: impl Into<String>,
        endpoint: Option<String>,
        max_output_tokens: Option<u32>,
        compat: BedrockCompat,
    ) -> Self {
        let region = region.into();
        let endpoint = endpoint.unwrap_or_else(|| runtime_endpoint(&region));
        Self {
            model: model.into(),
            region,
            endpoint,
            max_output_tokens,
            compat,
        }
    }

    fn build_wire(&self, request: &ModelRequest) -> WireRequest {
        let body = build_request_body(self.max_output_tokens, request, &self.compat);
        let url = converse_stream_url(&self.endpoint, &self.model);
        WireRequest::post(url, body.to_string()).replace_header("accept", EVENT_STREAM_ACCEPT)
    }
}

/// 已拆出的一帧：`:event-type`、`:message-type` 与原始 JSON 负载。
struct Frame {
    event_type: String,
    message_type: Option<String>,
    payload: Vec<u8>,
}

/// 字节流 → event-stream 帧（内部处理跨块半包，对齐 AWS `MessageFrameDecoder`）。
#[derive(Default)]
struct EventStreamFramer {
    buf: BytesMut,
    decoder: MessageFrameDecoder,
}

impl EventStreamFramer {
    fn new() -> Self {
        Self::default()
    }

    fn push(&mut self, chunk: &[u8]) -> Result<Vec<Frame>, ModelError> {
        self.buf.extend_from_slice(chunk);
        let mut frames = Vec::new();
        loop {
            match self.decoder.decode_frame(&mut self.buf) {
                Ok(DecodedFrame::Complete(message)) => {
                    let mut event_type = String::new();
                    let mut message_type = None;
                    for header in message.headers() {
                        let name = header.name().as_str();
                        let value = match header.value() {
                            HeaderValue::String(v) => Some(v.as_str()),
                            _ => None,
                        };
                        if name == ":event-type" {
                            if let Some(v) = value {
                                event_type = v.to_string();
                            }
                        } else if name == ":message-type" {
                            if let Some(v) = value {
                                message_type = Some(v.to_string());
                            }
                        }
                    }
                    frames.push(Frame {
                        event_type,
                        message_type,
                        payload: message.payload().to_vec(),
                    });
                }
                Ok(DecodedFrame::Incomplete) => break,
                Err(e) => {
                    return Err(ModelError::new(
                        ErrorCode::Server,
                        format!("Bedrock event-stream 帧解码失败: {e}"),
                    ));
                }
            }
        }
        Ok(frames)
    }
}

/// Bedrock 模型网关。`T` 通常是 [`super::aws_auth::SigV4Transport`] 或
/// [`super::auth::BearerAuthTransport`] 包装的真实 / 录制传输。
pub struct BedrockModel<T> {
    protocol: BedrockProtocol,
    transport: T,
}

impl<T: HttpTransport> BedrockModel<T> {
    pub fn new(protocol: BedrockProtocol, transport: T) -> Self {
        Self {
            protocol,
            transport,
        }
    }
}

enum Phase {
    New(WireRequest),
    Reading(ByteStream),
    Ended,
}

struct Machine<'a, T> {
    transport: &'a T,
    cancel: &'a CancelToken,
    phase: Phase,
    framer: EventStreamFramer,
    decoder: BedrockTranslator,
    out: VecDeque<ModelEvent>,
}

fn is_terminal(event: &ModelEvent) -> bool {
    matches!(event, ModelEvent::Done { .. } | ModelEvent::Error { .. })
}

fn error_event(error: ModelError) -> ModelEvent {
    ModelEvent::Error {
        term: ErrorTerm::Error,
        error,
    }
}

fn aborted_event() -> ModelEvent {
    ModelEvent::Error {
        term: ErrorTerm::Aborted,
        error: ModelError::new(ErrorCode::Aborted, "模型调用被取消"),
    }
}

/// Bedrock 流内异常名 → 统一错误码（建连前的 HTTP 状态由驱动按状态码分类）。
fn exception_code(name: &str) -> ErrorCode {
    match name {
        "ThrottlingException" | "TooManyRequestsException" => ErrorCode::RateLimit,
        "AccessDeniedException"
        | "UnrecognizedClientException"
        | "ExpiredTokenException"
        | "InvalidSignatureException" => ErrorCode::Auth,
        "ValidationException" => ErrorCode::InvalidRequest,
        "ModelTimeoutException" => ErrorCode::Timeout,
        "ServiceUnavailableException" | "InternalServerException" => ErrorCode::Server,
        _ => ErrorCode::Server,
    }
}

impl<T: HttpTransport> Model for BedrockModel<T> {
    fn model_id(&self) -> Option<&str> {
        Some(&self.protocol.model)
    }
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let wire = self.protocol.build_wire(request);
        let machine = Machine {
            transport: &self.transport,
            cancel,
            phase: Phase::New(wire),
            framer: EventStreamFramer::new(),
            decoder: BedrockTranslator::new(),
            out: VecDeque::new(),
        };
        Ok(Box::pin(unfold(machine, step)))
    }
}

async fn step<'a, T: HttpTransport>(mut m: Machine<'a, T>) -> Option<(ModelEvent, Machine<'a, T>)> {
    if let Some(event) = m.out.pop_front() {
        return Some((event, m));
    }

    loop {
        match std::mem::replace(&mut m.phase, Phase::Ended) {
            Phase::Ended => return None,

            Phase::New(wire) => {
                if m.cancel.is_cancelled() {
                    m.out.push_back(aborted_event());
                    m.phase = Phase::Ended;
                } else {
                    match m.transport.send(wire).await {
                        Err(error) => {
                            m.out.push_back(error_event(error));
                            m.phase = Phase::Ended;
                        }
                        Ok(response) if !(200..300).contains(&response.status) => {
                            let mut error = ModelError::new(
                                ErrorCode::from_http(response.status),
                                format!("Bedrock 返回 HTTP {}", response.status),
                            );
                            if let Some(wait_ms) = response.retry_after_ms {
                                error = error.with_retry_after(wait_ms);
                            }
                            m.out.push_back(error_event(error));
                            m.phase = Phase::Ended;
                        }
                        Ok(response) => {
                            m.out.push_back(ModelEvent::Start);
                            m.phase = Phase::Reading(response.body);
                        }
                    }
                }
                if let Some(event) = m.out.pop_front() {
                    return Some((event, m));
                }
            }

            Phase::Reading(mut body) => {
                if m.cancel.is_cancelled() {
                    m.out.push_back(aborted_event());
                    m.phase = Phase::Ended;
                    return m.out.pop_front().map(|e| (e, m));
                }

                match body.next().await {
                    None => {
                        m.out.extend(m.decoder.finish());
                        m.phase = Phase::Ended;
                    }
                    Some(Err(error)) => {
                        m.out.push_back(error_event(error));
                        m.phase = Phase::Ended;
                    }
                    Some(Ok(bytes)) => match m.framer.push(&bytes) {
                        Err(error) => {
                            m.out.push_back(error_event(error));
                            m.phase = Phase::Ended;
                        }
                        Ok(frames) => {
                            let mut terminal = false;
                            for frame in frames {
                                if is_error_frame(&frame) {
                                    let message = parse_exception_message(&frame.payload);
                                    let code = exception_code(&frame.event_type);
                                    m.out.push_back(error_event(ModelError::new(
                                        code,
                                        format!("Bedrock {}: {message}", frame.event_type),
                                    )));
                                    terminal = true;
                                    break;
                                }

                                let payload: serde_json::Value = if frame.payload.is_empty() {
                                    serde_json::Value::Null
                                } else {
                                    match serde_json::from_slice(&frame.payload) {
                                        Ok(v) => v,
                                        Err(e) => {
                                            m.out.push_back(error_event(ModelError::new(
                                                ErrorCode::Server,
                                                format!("Bedrock 事件负载不是合法 JSON: {e}"),
                                            )));
                                            terminal = true;
                                            break;
                                        }
                                    }
                                };

                                let events = m.decoder.accept(&frame.event_type, &payload);
                                if events.iter().any(is_terminal) {
                                    terminal = true;
                                }
                                m.out.extend(events);
                            }
                            m.phase = if terminal {
                                Phase::Ended
                            } else {
                                Phase::Reading(body)
                            };
                        }
                    },
                }

                if let Some(event) = m.out.pop_front() {
                    return Some((event, m));
                }
                if let Phase::Ended = m.phase {
                    return None;
                }
            }
        }
    }
}

/// `:message-type` 为 `exception` / `error` 的帧是流内错误。
fn is_error_frame(frame: &Frame) -> bool {
    matches!(
        frame.message_type.as_deref(),
        Some("exception") | Some("error")
    )
}

fn parse_exception_message(payload: &[u8]) -> String {
    serde_json::from_slice::<serde_json::Value>(payload)
        .ok()
        .and_then(|v| {
            v.get("message")
                .or_else(|| v.get("Message"))
                .and_then(|m| m.as_str())
                .map(str::to_string)
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "流内异常".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::aws_auth::{AwsCredential, SigV4Transport, StaticAwsCredentialProvider};
    use crate::llm::transport::WireResponse;
    use crate::types::{CallOptions, DoneReason, Msg, Usage};
    use aws_smithy_types::event_stream::{Header, HeaderValue, Message};
    use aws_smithy_types::str_bytes::StrBytes;
    use bytes::Bytes;
    use std::cell::RefCell;
    use std::rc::Rc;

    type HeadersLog = Rc<RefCell<Vec<Vec<(String, String)>>>>;

    fn event_frame(event_type: &str, payload: serde_json::Value) -> Vec<u8> {
        let mut buf = BytesMut::new();
        let message = Message::new_from_parts(
            vec![Header::new(
                ":event-type",
                HeaderValue::String(StrBytes::from(event_type.to_string())),
            )],
            Bytes::from(payload.to_string()),
        );
        aws_smithy_eventstream::frame::write_message_to(&message, &mut buf).unwrap();
        buf.to_vec()
    }

    fn exception_frame(name: &str, message: &str) -> Vec<u8> {
        let mut buf = BytesMut::new();
        let message = Message::new_from_parts(
            vec![
                Header::new(
                    ":event-type",
                    HeaderValue::String(StrBytes::from(name.to_string())),
                ),
                Header::new(
                    ":message-type",
                    HeaderValue::String(StrBytes::from("exception".to_string())),
                ),
            ],
            Bytes::from(format!(r#"{{"message":"{message}"}}"#)),
        );
        aws_smithy_eventstream::frame::write_message_to(&message, &mut buf).unwrap();
        buf.to_vec()
    }

    #[test]
    fn framer_buffers_partial_frame_across_chunks() {
        let mut all = Vec::new();
        all.extend(event_frame(
            "messageStart",
            serde_json::json!({"role":"assistant"}),
        ));
        all.extend(event_frame(
            "messageStop",
            serde_json::json!({"stopReason":"end_turn"}),
        ));

        let mut framer = EventStreamFramer::new();
        // 只喂前 3 字节（prelude 都不完整）：0 帧。
        assert!(framer.push(&all[..3]).unwrap().is_empty());
        let frames = framer.push(&all[3..]).unwrap();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].event_type, "messageStart");
        assert_eq!(frames[1].event_type, "messageStop");
    }

    struct RecTransport {
        status: u16,
        body: Vec<u8>,
        headers: HeadersLog,
    }

    #[async_trait::async_trait(?Send)]
    impl HttpTransport for RecTransport {
        async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
            self.headers.borrow_mut().push(request.headers);
            let body = self.body.clone();
            Ok(WireResponse {
                status: self.status,
                retry_after_ms: None,
                retry_override: None,
                body: Box::pin(futures_util::stream::iter(vec![Ok(body)])),
            })
        }
    }

    fn user_request() -> ModelRequest {
        ModelRequest {
            system: None,
            messages: vec![Msg::User("hi".into())],
            tools: vec![],
            options: CallOptions::default(),
        }
    }

    #[tokio::test]
    async fn signed_model_streams_text_and_usage_done() {
        let mut body = Vec::new();
        body.extend(event_frame(
            "contentBlockDelta",
            serde_json::json!({"contentBlockIndex":0,"delta":{"text":"你好"}}),
        ));
        body.extend(event_frame(
            "contentBlockStop",
            serde_json::json!({"contentBlockIndex":0}),
        ));
        body.extend(event_frame(
            "messageStop",
            serde_json::json!({"stopReason":"end_turn"}),
        ));
        body.extend(event_frame(
            "metadata",
            serde_json::json!({"usage":{"inputTokens":4,"outputTokens":2}}),
        ));

        let headers = Rc::new(RefCell::new(Vec::new()));
        let rec = RecTransport {
            status: 200,
            body,
            headers: headers.clone(),
        };
        let creds = StaticAwsCredentialProvider(AwsCredential::new("ak", "sk", None::<String>));
        let transport = SigV4Transport::bedrock(rec, creds, "us-east-1");
        let protocol = BedrockProtocol::new(
            "anthropic.claude-test",
            "us-east-1",
            None,
            Some(1024),
            BedrockCompat::default(),
        );
        let model = BedrockModel::new(protocol, transport);

        let cancel = CancelToken::default();
        let request = user_request();
        let stream = model.stream(&request, &cancel).unwrap();
        let events: Vec<ModelEvent> = stream.collect().await;

        assert!(matches!(events[0], ModelEvent::Start));
        assert!(events.iter().any(|e| matches!(
            e,
            ModelEvent::TextEnd { content, .. } if content == "你好"
        )));
        let done = events.last().unwrap();
        match done {
            ModelEvent::Done { reason, usage, .. } => {
                assert_eq!(*reason, DoneReason::Stop);
                assert_eq!(
                    usage,
                    &Some(Usage {
                        input_tokens: 4,
                        output_tokens: 2,
                        ..Default::default()
                    })
                );
            }
            other => panic!("期望 Done，实际 {other:?}"),
        }

        // 签名头确实经装饰器注入，且 accept 是二进制事件流。
        let sent = headers.borrow();
        let first = &sent[0];
        assert!(first
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("authorization")
                && v.starts_with("AWS4-HMAC-SHA256")));
        assert!(first
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("accept") && v == EVENT_STREAM_ACCEPT));
    }

    #[tokio::test]
    async fn exception_frame_maps_to_rate_limit_error() {
        let body = exception_frame("ThrottlingException", "slow down");
        let rec = RecTransport {
            status: 200,
            body,
            headers: Rc::new(RefCell::new(Vec::new())),
        };
        let protocol = BedrockProtocol::new("m", "us-east-1", None, None, BedrockCompat::default());
        let model = BedrockModel::new(protocol, rec);

        let request = user_request();
        let cancel = CancelToken::default();
        let stream = model.stream(&request, &cancel).unwrap();
        let events: Vec<ModelEvent> = stream.collect().await;
        let err = events
            .iter()
            .find_map(|e| match e {
                ModelEvent::Error { error, .. } => Some(error),
                _ => None,
            })
            .expect("应有错误事件");
        assert_eq!(err.code, ErrorCode::RateLimit);
        assert!(err.message.contains("slow down"));
    }
}
