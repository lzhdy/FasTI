//! 标准 HTTP+SSE 聊天协议的共用流式驱动（对应 pi 里 `iterateSseMessages` 那层）。
//!
//! 复用边界（核实 pi 源码后确定）：字节读取、SSE 分帧、建连 / 响应头错误分类、
//! 块间取消、`Start` 前后的重试边界在所有“HTTP 拿文本事件流”的协议间同构，
//! 收敛到这里一份；**请求怎么拼、每个 data 帧翻译成什么事件、如何收尾**由
//! [`ChatProtocol`] / [`FrameDecoder`] 的各协议实现决定（OpenAI、Anthropic 各一套）。
//!
//! 非标准传输（AWS Bedrock SDK、Google Vertex 鉴权 + 区域端点、Cloudflare binding）
//! 不套这个驱动，直接实现 [`crate::ports::Model`] 与 [`crate::llm::transport::HttpTransport`]。
//! 重试仍归 [`crate::recovery`]，本驱动不重发。

use std::collections::VecDeque;
use std::time::Duration;

use futures_util::{stream::unfold, StreamExt};

use crate::ports::{CancelToken, Model, ModelStream};
use crate::types::{ErrorCode, ErrorTerm, ModelError, ModelEvent, ModelRequest};

use super::sse::SseFramer;
use super::transport::{ByteStream, HttpTransport, WireRequest};

/// 一家协议的帧翻译器：吃 SSE data 负载，吐统一事件。
///
/// 实现自己认识结束哨兵（OpenAI 的 `[DONE]`、Anthropic 的 `message_stop`）；
/// [`FrameDecoder::finish`] 在连接关闭时兜底，且必须幂等。
pub trait FrameDecoder {
    /// 处理一个已剥 `data:` 前缀的负载（可能是 `[DONE]` 这类哨兵）。
    fn feed(&mut self, payload: &str) -> Vec<ModelEvent>;

    /// 流正常关闭时产出唯一终态（Done / Error）；已终态则返回空。
    fn finish(&mut self) -> Vec<ModelEvent>;
}

/// 一家聊天协议的请求构造与解码器工厂。
pub trait ChatProtocol {
    type Decoder: FrameDecoder;

    /// 把内核请求翻译成线上 HTTP 请求（含鉴权头）。纯配置错误（缺密钥等）同步返回 `Err`。
    fn build_wire(&self, request: &ModelRequest) -> Result<WireRequest, ModelError>;

    /// 2xx 建连后创建一个全新的帧解码器。
    fn decoder(&self) -> Self::Decoder;
}

/// 走标准 HTTP+SSE 的模型网关：协议 `P` 负责翻译，传输 `T` 负责字节。
pub struct HttpChatModel<P, T> {
    pub(crate) protocol: P,
    pub(crate) transport: T,
}

impl<P: ChatProtocol, T: HttpTransport> HttpChatModel<P, T> {
    pub fn new(protocol: P, transport: T) -> Self {
        Self {
            protocol,
            transport,
        }
    }
}

impl<P: ChatProtocol, T: HttpTransport> Model for HttpChatModel<P, T> {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let wire = self.protocol.build_wire(request)?;
        let machine = Machine {
            transport: &self.transport,
            cancel,
            framer: SseFramer::new(),
            decoder: self.protocol.decoder(),
            phase: Phase::New(wire),
            out: VecDeque::new(),
        };
        Ok(Box::pin(unfold(machine, step)))
    }
}

enum Phase {
    New(WireRequest),
    Reading(ByteStream),
    Ended,
}

struct Machine<'a, D, T> {
    transport: &'a T,
    cancel: &'a CancelToken,
    framer: SseFramer,
    decoder: D,
    phase: Phase,
    /// 一次 IO 推进可能产生多个事件，排队逐个产出，调用方得以在块间取消。
    out: VecDeque<ModelEvent>,
}

impl<'a, D: FrameDecoder, T> Machine<'a, D, T> {
    /// 喂一个完整 data 负载；返回是否已出现终态（应停止读后续字节）。
    fn dispatch(&mut self, payload: &str) -> bool {
        let events = self.decoder.feed(payload);
        let terminal = events.iter().any(is_terminal);
        self.out.extend(events);
        terminal
    }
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

const ERROR_BODY_LIMIT: usize = 16 * 1024;
const ERROR_BODY_TIMEOUT: Duration = Duration::from_secs(15);
// 对齐 pi `utils/retry.ts:7-24` 的通用配额 / 预算 / 账单不可重试模式；
// 这里只取与具体厂商套餐、活动文案无关的四项，不声称覆盖其全部正则。
const QUOTA_ERROR_MARKERS: &[&[u8]] = &[
    b"insufficient_quota",
    b"out of budget",
    b"quota exceeded",
    b"billing",
];

/// 非 2xx 错误体与 Responses 流内错误共用同一组保守英文标记。
pub(super) fn contains_quota_error_marker(text: &[u8]) -> bool {
    QUOTA_ERROR_MARKERS.iter().any(|marker| {
        text.windows(marker.len())
            .any(|window| window.eq_ignore_ascii_case(marker))
    })
}

/// 非 2xx 也读取一小段错误体，避免 HTTP 429 + 配额 / 账单耗尽被状态码
/// 误判成可重试限流。最多 16 KiB / 15 秒；截断、流错误或超时都退回状态码分类，
/// 不让错误处理本身无限等待或吃内存。错误正文不进入模型消息 / 账本。
async fn classify_http_error(status: u16, mut body: ByteStream, cancel: &CancelToken) -> ErrorCode {
    let mut bytes = Vec::new();
    let drain = async {
        while bytes.len() < ERROR_BODY_LIMIT {
            let next_chunk = tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                chunk = body.next() => chunk,
            };
            match next_chunk {
                Some(Ok(chunk)) => {
                    let remaining = ERROR_BODY_LIMIT - bytes.len();
                    let take = chunk.len().min(remaining);
                    bytes.extend_from_slice(&chunk[..take]);
                }
                Some(Err(_)) | None => break,
            }
        }
    };
    let _ = tokio::time::timeout(ERROR_BODY_TIMEOUT, drain).await;

    if cancel.is_cancelled() {
        ErrorCode::Aborted
    } else if contains_quota_error_marker(&bytes) {
        ErrorCode::Quota
    } else {
        ErrorCode::from_http(status)
    }
}

fn aborted_event() -> ModelEvent {
    ModelEvent::Error {
        term: ErrorTerm::Aborted,
        error: ModelError::new(ErrorCode::Aborted, "模型调用被取消"),
    }
}

async fn step<'a, D: FrameDecoder, T: HttpTransport>(
    mut m: Machine<'a, D, T>,
) -> Option<(ModelEvent, Machine<'a, D, T>)> {
    // 先排空上一次 IO 已产生的事件，让调用方在块间有机会取消。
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
                    let send = m.transport.send(wire);
                    tokio::pin!(send);
                    let sent = tokio::select! {
                        biased;
                        _ = m.cancel.cancelled() => None,
                        result = &mut send => Some(result),
                    };
                    match sent {
                        None => {
                            m.out.push_back(aborted_event());
                            m.phase = Phase::Ended;
                        }
                        Some(Err(error)) => {
                            // Start 之前：建连 / 超时类错误，恢复层可重试。
                            m.out.push_back(error_event(error));
                            m.phase = Phase::Ended;
                        }
                        Some(Ok(response)) if !(200..300).contains(&response.status) => {
                            let code =
                                classify_http_error(response.status, response.body, m.cancel).await;
                            if code == ErrorCode::Aborted {
                                m.out.push_back(aborted_event());
                            } else {
                                let mut error = ModelError::new(
                                    code,
                                    format!("模型网关返回 HTTP {}", response.status),
                                );
                                if let Some(wait_ms) = response.retry_after_ms {
                                    error = error.with_retry_after(wait_ms);
                                }
                                m.out.push_back(error_event(error));
                            }
                            m.phase = Phase::Ended;
                        }
                        Some(Ok(response)) => {
                            // 响应头成功才算“开始出流”，先发整体 Start。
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
                // 块间取消：不再读下一块，已聚合内容由上层 aborted 收口。
                if m.cancel.is_cancelled() {
                    m.out.push_back(aborted_event());
                    m.phase = Phase::Ended;
                    return m.out.pop_front().map(|e| (e, m));
                }

                let next_chunk = tokio::select! {
                    biased;
                    _ = m.cancel.cancelled() => {
                        m.out.push_back(aborted_event());
                        m.phase = Phase::Ended;
                        return m.out.pop_front().map(|e| (e, m));
                    }
                    chunk = body.next() => chunk,
                };

                match next_chunk {
                    None => {
                        // 连接关闭：冲出最后一个无换行帧，再让协议兜底收尾（幂等）。
                        if let Some(last) = m.framer.finish() {
                            m.dispatch(&last);
                        }
                        m.out.extend(m.decoder.finish());
                        m.phase = Phase::Ended;
                    }
                    Some(Err(error)) => {
                        // 已发 Start：出流后的传输错误不自动重发。
                        m.out.push_back(error_event(error));
                        m.phase = Phase::Ended;
                    }
                    Some(Ok(bytes)) => {
                        let payloads = m.framer.push(&bytes);
                        let mut terminal = false;
                        for payload in payloads {
                            if m.dispatch(&payload) {
                                terminal = true;
                            }
                        }
                        m.phase = if terminal {
                            Phase::Ended
                        } else {
                            Phase::Reading(body)
                        };
                    }
                }

                if let Some(event) = m.out.pop_front() {
                    return Some((event, m));
                }
                if let Phase::Ended = m.phase {
                    return None;
                }
                // 本块只有心跳 / 空帧且仍在 Reading：继续读下一块。
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;

    #[tokio::test(start_paused = true)]
    async fn stalled_error_body_times_out_to_status_classification() {
        let body: ByteStream = Box::pin(stream::pending());
        let code = classify_http_error(429, body, &CancelToken::default()).await;
        assert_eq!(code, ErrorCode::RateLimit);
    }

    #[tokio::test]
    async fn quota_and_billing_markers_override_retryable_http_status() {
        for message in ["quota exceeded", "out of budget", "billing hard limit"] {
            let payload = format!(r#"{{"error":{{"message":"{message}"}}}}"#);
            let body: ByteStream = Box::pin(stream::iter(vec![Ok(payload.into_bytes())]));
            let code = classify_http_error(429, body, &CancelToken::default()).await;
            assert_eq!(code, ErrorCode::Quota, "错误正文：{message}");
            assert!(!code.retryable(), "配额 / 账单耗尽不应自动退避重试");
        }
    }
}
