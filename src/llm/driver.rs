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

    /// 协议配置中的真实模型 id；未暴露时为 None，不用逻辑路由名冒充。
    fn model_id(&self) -> Option<&str> {
        None
    }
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
    fn model_id(&self) -> Option<&str> {
        self.protocol.model_id()
    }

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
// 对齐 pi `utils/retry.ts:7-42` 的配额 / 预算 / 账单与套餐用量模式；
// 不声称覆盖所有厂商的结构化错误通道。
const QUOTA_ERROR_MARKERS: &[&[u8]] = &[
    b"GoUsageLimitError",
    b"FreeUsageLimitError",
    b"Monthly usage limit reached",
    b"available balance",
    b"insufficient_quota",
    b"out of budget",
    b"quota exceeded",
    b"billing",
    b"subscription_sharing_usage_limit_exceeded",
    b"subscription_sharing_workplace_individual_usage_limit_exceeded",
    b"Monthly Google AI Ultra allowance reached",
    b"is not available on the Google AI Ultra plan",
];
const ZAI_USAGE_LIMIT_CODE: u64 = 1308;
// 上下文 / 请求体积溢出的高置信英文模式，出处见 pi `utils/overflow.ts:40-71`。
// 不移植完整正则引擎；需要数字边界的 provider 文案用同段关键词共现表达。
// 通用 “too many tokens” 必须先过限流排除，避免把“请稍后重试”的 429
// 当成需要压缩的永久超长。
const CONTEXT_OVERFLOW_MARKERS: &[&[u8]] = &[
    b"context_length_exceeded",
    b"context length exceeded",
    b"context window exceeded",
    b"context window exceeds limit",
    b"exceeds the context window",
    b"maximum context length",
    b"maximum allowed input length",
    b"maximum prompt length is",
    b"prompt is too long",
    b"prompt too long",
    b"prompt exceeds max length",
    b"decoded body exceeds",
    b"input is too long for requested model",
    b"range of input length should be",
    b"model_context_window_exceeded",
    b"too many tokens",
    b"token limit exceeded",
    b"exceeded model token limit",
    b"exceeds the available context size",
    b"greater than the context length",
    b"reduce the length of the messages",
];
const CONTEXT_OVERFLOW_SEQUENCES: &[&[&[u8]]] = &[
    // Google Gemini
    &[b"input token count", b"exceeds the maximum"],
    // GitHub Copilot
    &[b"prompt token count", b"exceeds the limit of"],
    // Together AI；不在 apostrophe 写法上做穷举。
    &[b"is longer than the model", b"context length"],
    // DS4
    &[b"prompt has", b"configured context size is"],
];
const NON_CONTEXT_OVERFLOW_MARKERS: &[&[u8]] = &[
    b"rate limit",
    b"rate_limit",
    b"ratelimit",
    b"too many requests",
    b"throttling",
    b"service unavailable",
];

fn find_marker(text: &[u8], marker: &[u8]) -> Option<usize> {
    text.windows(marker.len())
        .position(|window| window.eq_ignore_ascii_case(marker))
}

fn contains_marker(text: &[u8], marker: &[u8]) -> bool {
    find_marker(text, marker).is_some()
}

const GOOGLE_ULTRA_LIMIT_PREFIXES: &[&[u8]] = &[b"reached your monthly", b"reached today's"];
const GOOGLE_ULTRA_LIMIT_SUFFIXES: &[&[u8]] = &[b"allowance", b"limit"];

/// pi 将 “reached your monthly/today's ... allowance/limit” 视为 Google Ultra
/// 长周期用量耗尽；只在同一行内按先后顺序匹配，避免把 JSON 中无关字段拼在一起。
fn contains_google_ultra_limit(text: &[u8]) -> bool {
    for prefix in GOOGLE_ULTRA_LIMIT_PREFIXES {
        let mut rest = text;
        while let Some(pos) = find_marker(rest, prefix) {
            rest = &rest[pos + prefix.len()..];
            let line_end = rest
                .iter()
                .position(|byte| matches!(byte, b'\r' | b'\n'))
                .unwrap_or(rest.len());
            if contains_any_marker(&rest[..line_end], GOOGLE_ULTRA_LIMIT_SUFFIXES) {
                return true;
            }
        }
    }
    false
}

fn contains_any_marker(text: &[u8], markers: &[&[u8]]) -> bool {
    markers.iter().any(|marker| contains_marker(text, marker))
}

fn contains_context_overflow_marker(text: &[u8]) -> bool {
    contains_any_marker(text, CONTEXT_OVERFLOW_MARKERS)
        || contains_request_too_large_code(text)
        || CONTEXT_OVERFLOW_SEQUENCES
            .iter()
            .any(|markers| markers.iter().all(|marker| contains_marker(text, marker)))
}

/// pi 用标识符边界匹配 `request_too_large`，避免 `plugin_request_too_large`
/// 这类更长错误码被误当成 Anthropic 请求体积溢出。
fn contains_request_too_large_code(text: &[u8]) -> bool {
    const CODE: &[u8] = b"request_too_large";

    text.windows(CODE.len()).enumerate().any(|(start, window)| {
        if !window.eq_ignore_ascii_case(CODE) {
            return false;
        }
        let end = start + CODE.len();
        let previous_is_ident = start > 0 && is_ascii_ident_byte(text[start - 1]);
        let next_is_ident = text.get(end).is_some_and(|byte| is_ascii_ident_byte(*byte));
        !previous_is_ident && !next_is_ident
    })
}

fn is_ascii_ident_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

/// 非 2xx 错误体与 OpenAI 风格流内错误共用额度 / 预算 / 账单标记。
pub(super) fn contains_quota_error_marker(text: &[u8]) -> bool {
    contains_any_marker(text, QUOTA_ERROR_MARKERS)
        || contains_google_ultra_limit(text)
        || contains_zai_usage_limit_code(text)
}

/// 对齐 pi 对 z.ai `"code":1308` / `"code":"1308"` 的识别；允许 JSON 空白，
/// 且 1308 后仍为数字时不能命中（例如 13080）。
fn contains_zai_usage_limit_code(text: &[u8]) -> bool {
    const KEY: &[u8] = b"\"code\"";
    const CODE: &[u8] = b"1308";
    if text.len() < KEY.len() + 1 + CODE.len() {
        return false;
    }
    for pos in 0..=text.len() - KEY.len() {
        if !text[pos..].starts_with(KEY) {
            continue;
        }
        let mut i = pos + KEY.len();
        while matches!(text.get(i), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            i += 1;
        }
        if text.get(i) != Some(&b':') {
            continue;
        }
        i += 1;
        while matches!(text.get(i), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            i += 1;
        }
        if text.get(i) == Some(&b'"') {
            i += 1;
        }
        if text.get(i..i + CODE.len()) == Some(CODE)
            && text
                .get(i + CODE.len())
                .is_none_or(|byte| !byte.is_ascii_digit())
        {
            return true;
        }
    }
    false
}

fn classify_error_parts(parts: &[&[u8]]) -> Option<ErrorCode> {
    if parts.iter().any(|text| contains_quota_error_marker(text)) {
        return Some(ErrorCode::Quota);
    }
    if parts
        .iter()
        .any(|text| contains_any_marker(text, NON_CONTEXT_OVERFLOW_MARKERS))
    {
        return None;
    }
    if parts
        .iter()
        .any(|text| contains_context_overflow_marker(text))
    {
        return Some(ErrorCode::ContextTooLong);
    }
    None
}

/// 错误体只用于细分状态码；没有把握时返回 `None`，由 HTTP status 兜底。
pub(super) fn classify_provider_error_text(text: &[u8]) -> Option<ErrorCode> {
    classify_error_parts(&[text])
}

/// 错误对象的 code/type 与最终消息一起参与分类。
/// 未识别时返回 `None`，由各协议保留自己的结构化错误码映射。
pub(super) fn classify_provider_stream_error(
    error: &serde_json::Value,
    message: &str,
) -> Option<ErrorCode> {
    let code = error.get("code").and_then(serde_json::Value::as_str);
    if code == Some("1308")
        || error.get("code").and_then(serde_json::Value::as_u64) == Some(ZAI_USAGE_LIMIT_CODE)
    {
        return Some(ErrorCode::Quota);
    }
    let kind = error.get("type").and_then(serde_json::Value::as_str);
    let mut parts = Vec::with_capacity(3);
    if let Some(code) = code {
        parts.push(code.as_bytes());
    }
    if let Some(kind) = kind {
        parts.push(kind.as_bytes());
    }
    parts.push(message.as_bytes());
    classify_error_parts(&parts)
}

/// OpenAI 风格流内没有 HTTP status，未识别错误按 Server 处理。
pub(super) fn classify_openai_stream_error(error: &serde_json::Value, message: &str) -> ErrorCode {
    classify_provider_stream_error(error, message).unwrap_or(ErrorCode::Server)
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
    } else if let Some(code) = classify_provider_error_text(&bytes) {
        code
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
                                error = error.with_retry_override(response.retry_override);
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
        for message in [
            "quota exceeded",
            "out of budget",
            "billing hard limit",
            "GoUsageLimitError",
            "FreeUsageLimitError",
            "Monthly usage limit reached",
            "available balance",
            "subscription_sharing_usage_limit_exceeded",
            "subscription_sharing_workplace_individual_usage_limit_exceeded",
            "You've reached your monthly Google AI Ultra allowance in third-party apps.",
            "Monthly Google AI Ultra allowance reached (resets in 1 day).",
            "gemini-test is not available on the Google AI Ultra plan. Choose another model.",
            "You've reached today's limit for Google AI Ultra.",
        ] {
            let payload = format!(r#"{{"error":{{"message":"{message}"}}}}"#);
            let body: ByteStream = Box::pin(stream::iter(vec![Ok(payload.into_bytes())]));
            let code = classify_http_error(429, body, &CancelToken::default()).await;
            assert_eq!(code, ErrorCode::Quota, "错误正文：{message}");
            assert!(!code.retryable(), "配额 / 账单耗尽不应自动退避重试");
        }

        for payload in [
            r#"429: {"error":{"code":1308,"message":"usage limit"}}"#,
            r#"{"error":{"code" : "1308"}}"#,
        ] {
            let body: ByteStream = Box::pin(stream::iter(vec![Ok(payload.as_bytes().to_vec())]));
            assert_eq!(
                classify_http_error(429, body, &CancelToken::default()).await,
                ErrorCode::Quota,
                "错误正文：{payload}"
            );
        }

        let stream_error = serde_json::json!({"code": 1308, "message": "usage limit"});
        assert_eq!(
            classify_openai_stream_error(&stream_error, ""),
            ErrorCode::Quota
        );
        let stream_error = serde_json::json!({"code": "1308"});
        assert_eq!(
            classify_openai_stream_error(&stream_error, ""),
            ErrorCode::Quota
        );

        let body: ByteStream = Box::pin(stream::iter(vec![Ok(
            br#"{"error":{"code":13080}}"#.to_vec()
        )]));
        assert_eq!(
            classify_http_error(429, body, &CancelToken::default()).await,
            ErrorCode::RateLimit,
            "1308 后仍有数字时不能误命中"
        );
    }

    #[tokio::test]
    async fn context_overflow_markers_override_status_except_throttling() {
        let cases = [
            (
                400,
                r#"{"error":{"code":"context_length_exceeded","message":"too long"}}"#,
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                "Your input exceeds the context window of this model",
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                "The input token count (1196265) exceeds the maximum number of tokens allowed (1048575)",
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                "This model's maximum prompt length is 131072 but the request contains 537812 tokens",
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                "prompt token count of 9000 exceeds the limit of 8000",
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                "The input (265330 tokens) is longer than the model's context length (262144 tokens).",
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                "Prompt has 200000 tokens, but the configured context size is 131072 tokens",
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                "Range of input length should be [1, 131072]",
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                "Input is too long for requested model",
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                "Upstream request failed: decoded body exceeds 50331648 bytes",
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                "Prompt exceeds max length",
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                "model_context_window_exceeded",
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                r#"{"error":{"code":"request_too_large","message":"Request exceeds the maximum size"}}"#,
                ErrorCode::ContextTooLong,
            ),
            (
                400,
                r#"{"error":{"code":"plugin_request_too_large","message":"plugin rejected request"}}"#,
                ErrorCode::InvalidRequest,
            ),
            (
                400,
                r#"{"error":{"code":"request_too_large_extra","message":"unrelated provider error"}}"#,
                ErrorCode::InvalidRequest,
            ),
            (413, "", ErrorCode::ContextTooLong),
            (
                429,
                "ThrottlingException: Too many tokens, please wait before trying again.",
                ErrorCode::RateLimit,
            ),
        ];
        for (status, payload, expected) in cases {
            let body: ByteStream = Box::pin(stream::iter(vec![Ok(payload.as_bytes().to_vec())]));
            let code = classify_http_error(status, body, &CancelToken::default()).await;
            assert_eq!(code, expected, "HTTP {status}，错误正文：{payload}");
        }
    }
}
