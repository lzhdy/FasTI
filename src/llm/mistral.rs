//! Mistral Conversations 协议翻译员（pi `mistral-conversations.ts` 的 Rust 对应）。
//!
//! 它与 OpenAI 线同属「POST JSON + SSE」，但不是换个 base_url：
//! - 思考块在 `delta.content` 数组里（`{type:"thinking",thinking:[{text}]}`），不是独立字段；
//! - 工具调用 id 可能缺失或是字符串 `"null"`，Mistral 要求回传 id 为合法短 id，需按 index 派生；
//! - 思考强度有两种线上形态：有档位表的模型发 `reasoning_effort`，其余推理模型发 `prompt_mode`；
//! - 缓存不是 cache_control，而是会话级 `prompt_cache_key`；
//! - 工具结果错误要加 `[tool error] ` 前缀，空结果有占位文案。
//!
//! 本模块只做纯翻译；连接 / SSE 分帧 / 取消时序复用 [`super::driver`]。

use std::collections::BTreeMap;

use serde_json::{json, Value};

use crate::types::{
    CacheRetention, DoneReason, ErrorCode, ErrorTerm, ModelError, ModelEvent, ModelRequest, Msg,
    ThinkingLevel, ToolCall, ToolChoice, Usage,
};

/// Mistral 思考参数的两种线上形态（pi 按 `model.reasoning` 与 `thinkingLevelMap` 二选一）。
///
/// 模型能力目录尚未转换，无法从模型 id 自动判定，因此由装配处按具体模型显式选择；
/// 默认 [`MistralReasoningMode::None`] = 不发送任何思考参数，避免给不支持的模型制造 400。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MistralReasoningMode {
    #[default]
    None,
    /// 有思考档位表：发 `reasoning_effort`（none/low/medium/high/max）。
    Effort,
    /// 无档位表的推理模型：非 off 时发 `prompt_mode: "reasoning"`。
    PromptMode,
}

#[derive(Debug, Clone, Default)]
pub struct MistralCompat {
    pub reasoning: MistralReasoningMode,
}

/// 统一七档 → Mistral `reasoning_effort` 词表（pi `"none"|"low"|"medium"|"high"|"max"`）。
/// 显式 `off` 在 effort 线上发 `"none"`（pi 取 `thinkingLevelMap.off`）；调用方未指定思考时
/// 根本不进入请求构造，因此这里的 off 只代表用户显式关闭。
fn reasoning_effort(level: ThinkingLevel) -> Option<&'static str> {
    match level {
        ThinkingLevel::Off => Some("none"),
        ThinkingLevel::Minimal | ThinkingLevel::Low => Some("low"),
        ThinkingLevel::Medium => Some("medium"),
        // Mistral 最高档为 max：high/xhigh/max 统一就近到 max。
        ThinkingLevel::High | ThinkingLevel::XHigh | ThinkingLevel::Max => Some("max"),
    }
}

/// 构造 `/v1/chat/completions` 请求体。
///
/// `cache_key` 显式指定会话缓存键；为 `None` 时回退到 `request.options.session_id`。
/// 拿不到稳定键就不发 `prompt_cache_key`——不随机生成，否则每次都是新键、缓存永不命中。
pub fn build_request_body(
    model: &str,
    request: &ModelRequest,
    compat: &MistralCompat,
    cache_key: Option<&str>,
) -> Value {
    let mut messages = Vec::new();
    if let Some(system) = &request.system {
        if !system.is_empty() {
            messages.push(json!({"role": "system", "content": system}));
        }
    }
    for msg in &request.messages {
        if let Some(m) = map_message(msg) {
            messages.push(m);
        }
    }

    let mut body = json!({
        "model": model,
        "messages": messages,
        "stream": true,
    });

    if !request.tools.is_empty() {
        let tools: Vec<Value> = request
            .tools
            .iter()
            .map(|t| {
                let parameters: Value = serde_json::from_str(&t.json_schema)
                    .unwrap_or_else(|_| json!({"type": "object"}));
                json!({
                    "type": "function",
                    "function": {
                        "name": t.name,
                        "description": t.description,
                        "parameters": parameters,
                    }
                })
            })
            .collect();
        body["tools"] = json!(tools);
        body["tool_choice"] = match request.options.tool_choice {
            ToolChoice::Auto => json!("auto"),
            ToolChoice::None => json!("none"),
        };
    }

    if let Some(level) = request.options.thinking {
        match compat.reasoning {
            MistralReasoningMode::Effort => {
                if let Some(effort) = reasoning_effort(level) {
                    body["reasoning_effort"] = json!(effort);
                }
            }
            MistralReasoningMode::PromptMode => {
                if level != ThinkingLevel::Off {
                    body["prompt_mode"] = json!("reasoning");
                }
            }
            MistralReasoningMode::None => {}
        }
    }

    // 会话缓存键（pi `shouldUsePromptCaching`）：仅显式 `cache=none` 关闭；未指定时按
    // short 处理。键优先用显式传入值，否则回退到外层注入的 `session_id`；都没有就不发，
    // 绝不随机生成（否则每次都是新键、缓存永不命中）。长短保留由 Mistral 服务端策略决定。
    let cache_disabled = matches!(request.options.cache, Some(CacheRetention::None));
    let cache_key = cache_key.or(request.options.session_id.as_deref());
    if !cache_disabled {
        if let Some(key) = cache_key {
            body["prompt_cache_key"] = json!(key);
        }
    }

    crate::llm::sampling::apply_openai_top_level(&mut body, &request.options);

    body
}

/// 映射一条消息；完全为空的 assistant 消息返回 `None`（pi 同样不推送空 assistant）。
fn map_message(msg: &Msg) -> Option<Value> {
    Some(match msg {
        Msg::Summary(text) | Msg::Context(text) => json!({"role": "system", "content": text}),
        Msg::User(text) => {
            json!({"role": "user", "content": crate::llm::multimodal::openai_chat_content(text, &[])})
        }
        Msg::UserParts { text, images } => {
            json!({"role": "user", "content": crate::llm::multimodal::openai_chat_content(text, images)})
        }
        Msg::Assistant { text, calls, .. } => {
            if text.is_none() && calls.is_empty() {
                return None;
            }
            let mut m = json!({"role": "assistant"});
            match text {
                Some(t) if !t.is_empty() => m["content"] = json!(t),
                _ => m["content"] = Value::Null,
            }
            if !calls.is_empty() {
                m["tool_calls"] = json!(calls
                    .iter()
                    .map(|c| json!({
                        "id": c.id,
                        "type": "function",
                        "function": {"name": c.name, "arguments": c.arguments},
                    }))
                    .collect::<Vec<_>>());
            }
            m
        }
        Msg::Tool {
            call_id,
            is_error,
            content,
        } => json!({
            "role": "tool",
            "tool_call_id": call_id,
            "content": tool_result_text(content, *is_error),
        }),
    })
}

/// 对齐 pi `buildToolResultText`：错误加前缀，空输出给占位，避免空 tool 内容被拒。
fn tool_result_text(text: &str, is_error: bool) -> String {
    let trimmed = text.trim();
    let prefix = if is_error { "[tool error] " } else { "" };
    if !trimmed.is_empty() {
        format!("{prefix}{trimmed}")
    } else if is_error {
        format!("{prefix}(no tool output)")
    } else {
        "(no tool output)".to_string()
    }
}

/// 模型未给合法 id 时，按厂商分片 index 派生一个稳定的 9 位字母数字 id。
///
/// 对应 pi `deriveMistralToolCallId` 的约束（清洗非字母数字、长度 9）；哈希具体算法
/// 跨语言无需逐位相同，只需在本进程内对同一 index 稳定，且工具结果原样回传即可。
fn fallback_tool_id(index: u64) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut h: u64 = 0xcbf29ce484222325 ^ index.wrapping_add(1);
    for _ in 0..9 {
        h ^= h >> 29;
        h = h.wrapping_mul(0x9e3779b185ebca87);
        h ^= h >> 32;
    }
    let mut out = String::with_capacity(9);
    for _ in 0..9 {
        out.push(ALPHABET[(h % ALPHABET.len() as u64) as usize] as char);
        h /= ALPHABET.len() as u64;
    }
    out
}

#[derive(Default)]
struct TextBlock {
    index: u32,
    buffer: String,
}

#[derive(Default)]
struct ToolBlock {
    index: u32,
    id: String,
    name: String,
    arguments: String,
}

/// 有状态的 Mistral 流翻译器：SSE JSON 帧 → 12 统一事件。
#[derive(Default)]
pub struct MistralStreamTranslator {
    next_index: u32,
    text: Option<TextBlock>,
    thinking: Option<TextBlock>,
    tools: BTreeMap<u64, ToolBlock>,
    tool_order: Vec<u64>,
    usage: Option<Usage>,
    finish_reason: Option<DoneReason>,
    /// 未知 finish_reason（如厂商临时 error）的消息；收尾时发 Error 而非 Done。
    provider_error: Option<String>,
    terminal: bool,
}

impl MistralStreamTranslator {
    pub fn new() -> Self {
        Self::default()
    }

    fn alloc_index(&mut self) -> u32 {
        let i = self.next_index;
        self.next_index += 1;
        i
    }

    fn error_event(code: ErrorCode, message: String) -> ModelEvent {
        ModelEvent::Error {
            term: ErrorTerm::Error,
            error: ModelError::new(code, message),
        }
    }

    /// 处理一个已解析的 completion chunk。
    pub fn accept(&mut self, chunk: &Value) -> Vec<ModelEvent> {
        let mut events = Vec::new();

        if let Some(error) = chunk.get("error") {
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("Mistral 流返回错误")
                .to_string();
            self.terminal = true;
            return vec![Self::error_event(ErrorCode::Server, message)];
        }

        if let Some(usage) = parse_usage(chunk) {
            self.usage = Some(usage);
        }

        // finish_reason 已到：后续只剩 usage 收尾块，不再产出内容。
        if self.finish_reason.is_some() || self.provider_error.is_some() {
            return events;
        }

        let Some(choice) = chunk
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
        else {
            return events;
        };

        if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
            self.close_blocks(&mut events);
            match map_finish_reason(reason) {
                Ok(done) => self.finish_reason = Some(done),
                Err(message) => self.provider_error = Some(message),
            }
        }

        if let Some(delta) = choice.get("delta") {
            self.accept_content(delta, &mut events);
            self.accept_tools(delta, &mut events);
        }

        events
    }

    /// Mistral 的 `delta.content` 可能是字符串，也可能是内容块数组（text / thinking）。
    fn accept_content(&mut self, delta: &Value, events: &mut Vec<ModelEvent>) {
        let Some(content) = delta.get("content") else {
            return;
        };

        if let Some(piece) = content.as_str() {
            self.push_text(piece, events);
            return;
        }

        let Some(items) = content.as_array() else {
            return;
        };
        for item in items {
            match item.get("type").and_then(Value::as_str) {
                Some("thinking") => {
                    let joined = item
                        .get("thinking")
                        .and_then(Value::as_array)
                        .map(|parts| {
                            parts
                                .iter()
                                .filter_map(|p| p.get("text").and_then(Value::as_str))
                                .collect::<String>()
                        })
                        .unwrap_or_default();
                    self.push_thinking(&joined, events);
                }
                // 显式 text 块，以及未知块类型里若带 text 也不丢正文。
                _ => {
                    if let Some(text) = item.get("text").and_then(Value::as_str) {
                        self.push_text(text, events);
                    }
                }
            }
        }
    }

    fn push_text(&mut self, piece: &str, events: &mut Vec<ModelEvent>) {
        // GLM-on-Mistral 会在思考 / 工具前后发空串；为空时绝不开块，否则把思考切成多段，
        // 回放时会被 Mistral 拒绝（pi 同款注释）。
        if piece.is_empty() {
            return;
        }
        if self.thinking.is_some() {
            self.close_thinking(events);
        }
        let first = self.text.is_none();
        if first {
            let index = self.alloc_index();
            self.text = Some(TextBlock {
                index,
                ..Default::default()
            });
            events.push(ModelEvent::TextStart { index });
        }
        let block = self.text.as_mut().unwrap();
        events.push(ModelEvent::TextDelta {
            index: block.index,
            delta: piece.to_string(),
        });
        block.buffer.push_str(piece);
    }

    fn push_thinking(&mut self, piece: &str, events: &mut Vec<ModelEvent>) {
        if piece.is_empty() {
            return;
        }
        if self.text.is_some() {
            self.close_text(events);
        }
        let first = self.thinking.is_none();
        if first {
            let index = self.alloc_index();
            self.thinking = Some(TextBlock {
                index,
                ..Default::default()
            });
            events.push(ModelEvent::ThinkingStart { index });
        }
        let block = self.thinking.as_mut().unwrap();
        events.push(ModelEvent::ThinkingDelta {
            index: block.index,
            delta: piece.to_string(),
        });
        block.buffer.push_str(piece);
    }

    fn accept_tools(&mut self, delta: &Value, events: &mut Vec<ModelEvent>) {
        let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) else {
            return;
        };
        if calls.is_empty() {
            return;
        }
        // 工具调用开始前关闭当前正文 / 思考块（对齐 pi finishCurrentBlock）。
        self.close_text(events);
        self.close_thinking(events);

        for call in calls {
            let vendor_index = call.get("index").and_then(Value::as_u64).unwrap_or(0);
            let given_id = call
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty() && *s != "null");

            let first = !self.tools.contains_key(&vendor_index);
            if first {
                let index = self.alloc_index();
                let id = given_id
                    .map(str::to_string)
                    .unwrap_or_else(|| fallback_tool_id(vendor_index));
                let name = call
                    .pointer("/function/name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                self.tool_order.push(vendor_index);
                self.tools.insert(
                    vendor_index,
                    ToolBlock {
                        index,
                        id: id.clone(),
                        name: name.clone(),
                        ..Default::default()
                    },
                );
                events.push(ModelEvent::ToolCallStart {
                    index,
                    id: Some(id),
                    name: Some(name),
                });
            }

            let block = self.tools.get_mut(&vendor_index).expect("已插入工具块");
            // 后续片若给出真实 id，覆盖首片的派生 id，保证 end 与回账用权威值。
            if let Some(id) = given_id {
                block.id = id.to_string();
            }
            if let Some(name) = call
                .pointer("/function/name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                block.name = name.to_string();
            }

            let args = match call.pointer("/function/arguments") {
                Some(Value::String(s)) if !s.is_empty() => s.clone(),
                Some(other @ (Value::Object(_) | Value::Array(_))) => other.to_string(),
                _ => continue,
            };
            block.arguments.push_str(&args);
            events.push(ModelEvent::ToolCallDelta {
                index: block.index,
                arguments_delta: args,
            });
        }
    }

    fn close_text(&mut self, events: &mut Vec<ModelEvent>) {
        if let Some(block) = self.text.take() {
            events.push(ModelEvent::TextEnd {
                index: block.index,
                content: block.buffer,
            });
        }
    }

    fn close_thinking(&mut self, events: &mut Vec<ModelEvent>) {
        if let Some(block) = self.thinking.take() {
            events.push(ModelEvent::ThinkingEnd {
                index: block.index,
                content: block.buffer,
            });
        }
    }

    /// finish_reason 到达：关闭仍打开的正文 / 思考 / 工具块，补发权威 end。
    fn close_blocks(&mut self, events: &mut Vec<ModelEvent>) {
        self.close_text(events);
        self.close_thinking(events);
        for vendor_index in &self.tool_order {
            if let Some(block) = self.tools.get(vendor_index) {
                events.push(ModelEvent::ToolCallEnd {
                    index: block.index,
                    call: ToolCall {
                        id: block.id.clone(),
                        name: block.name.clone(),
                        arguments: block.arguments.clone(),
                        thought_signature: None,
                    },
                });
            }
        }
    }

    fn had_content(&self) -> bool {
        self.text.as_ref().is_some_and(|b| !b.buffer.is_empty())
            || self.thinking.as_ref().is_some_and(|b| !b.buffer.is_empty())
            || self
                .tools
                .values()
                .any(|t| !t.arguments.is_empty() || !t.name.is_empty())
    }
}

impl crate::llm::driver::FrameDecoder for MistralStreamTranslator {
    fn feed(&mut self, payload: &str) -> Vec<ModelEvent> {
        if super::sse::is_done_sentinel(payload) {
            return self.finish();
        }
        match serde_json::from_str::<Value>(payload) {
            Ok(chunk) => self.accept(&chunk),
            Err(_) => {
                self.terminal = true;
                vec![Self::error_event(
                    ErrorCode::Server,
                    "无法解析 Mistral 返回的 SSE 数据帧".to_string(),
                )]
            }
        }
    }

    fn finish(&mut self) -> Vec<ModelEvent> {
        if self.terminal {
            return Vec::new();
        }
        self.terminal = true;

        if let Some(message) = self.provider_error.take() {
            return vec![Self::error_event(ErrorCode::Server, message)];
        }

        if let Some(reason) = self.finish_reason.take() {
            // 兜底：某些路径下 close_blocks 已在 finish_reason 当刻执行；这里块已空，
            // 直接发终态 Done，usage 可能在更晚的独立块，但连接关闭意味着不会再有。
            return vec![ModelEvent::Done {
                reason,
                usage: self.usage.take(),
                replay: vec![],
            }];
        }

        let (code, message) = if self.had_content() {
            (ErrorCode::Server, "Mistral 流在 finish_reason 前中断")
        } else {
            (ErrorCode::EmptyResponse, "Mistral 未返回任何内容")
        };
        vec![Self::error_event(code, message.to_string())]
    }
}

/// Mistral `finish_reason` → 统一结束原因；未知非空值按 pi 视为错误停止。
fn map_finish_reason(reason: &str) -> Result<DoneReason, String> {
    match reason {
        "stop" => Ok(DoneReason::Stop),
        "length" | "model_length" => Ok(DoneReason::Length),
        "tool_calls" => Ok(DoneReason::ToolUse),
        other => Err(format!("Mistral 以未识别原因停止: {other}")),
    }
}

/// 解析 Mistral usage；缓存 token 字段在不同模型 / API 版本有多种命名，全部兼容。
/// input 对齐 pi：`prompt_tokens - cached_tokens`。
fn parse_usage(chunk: &Value) -> Option<Usage> {
    let usage = chunk.get("usage")?;
    let prompt = usage.get("prompt_tokens").and_then(Value::as_u64)?;
    let completion = usage
        .get("completion_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let cached = [
        pointer_u64(usage, "/prompt_tokens_details/cached_tokens"),
        pointer_u64(usage, "/promptTokensDetails/cachedTokens"),
        pointer_u64(usage, "/prompt_token_details/cached_tokens"),
        pointer_u64(usage, "/promptTokenDetails/cachedTokens"),
        usage.get("num_cached_tokens").and_then(Value::as_u64),
        usage.get("numCachedTokens").and_then(Value::as_u64),
    ]
    .into_iter()
    .flatten()
    .next()
    .unwrap_or(0)
    .min(prompt);

    let reasoning = [
        pointer_u64(usage, "/completion_tokens_details/reasoning_tokens"),
        pointer_u64(usage, "/completionTokensDetails/reasoningTokens"),
    ]
    .into_iter()
    .flatten()
    .next();

    Some(Usage {
        input_tokens: prompt.saturating_sub(cached),
        output_tokens: completion,
        reasoning_tokens: reasoning,
        cache_read_tokens: (cached > 0).then_some(cached),
        cache_write_tokens: None,
    })
}

fn pointer_u64(value: &Value, pointer: &str) -> Option<u64> {
    value.pointer(pointer).and_then(Value::as_u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::driver::FrameDecoder;
    use crate::types::{CallOptions, Msg, ToolSpec};

    fn feed(t: &mut MistralStreamTranslator, payload: &str) -> Vec<ModelEvent> {
        t.feed(payload)
    }

    #[test]
    fn thinking_and_text_content_blocks_lifecycle() {
        let mut t = MistralStreamTranslator::new();
        let mut events = Vec::new();

        events.extend(feed(
            &mut t,
            r#"{"choices":[{"delta":{"content":[{"type":"thinking","thinking":[{"text":"想"}]}]}}]}"#,
        ));
        events.extend(feed(
            &mut t,
            r#"{"choices":[{"delta":{"content":[{"type":"thinking","thinking":[{"text":"一下"}]}]}}]}"#,
        ));
        // 空串不得开文本块。
        events.extend(feed(&mut t, r#"{"choices":[{"delta":{"content":""}}]}"#));
        events.extend(feed(
            &mut t,
            r#"{"choices":[{"delta":{"content":[{"type":"text","text":"答案"}]}}]}"#,
        ));
        events.extend(feed(
            &mut t,
            r#"{"choices":[{"finish_reason":"stop","delta":{}}]}"#,
        ));
        events.extend(t.finish());

        assert!(matches!(events[0], ModelEvent::ThinkingStart { .. }));
        assert!(events.iter().any(|e| matches!(
            e,
            ModelEvent::ThinkingEnd { content, .. } if content == "想一下"
        )));
        // thinking end 必须先于 text start（块切换顺序）。
        let think_end = events
            .iter()
            .position(|e| matches!(e, ModelEvent::ThinkingEnd { .. }))
            .unwrap();
        let text_start = events
            .iter()
            .position(|e| matches!(e, ModelEvent::TextStart { .. }))
            .unwrap();
        assert!(think_end < text_start);
        assert!(events.iter().any(|e| matches!(
            e,
            ModelEvent::TextEnd { content, .. } if content == "答案"
        )));
        assert!(matches!(
            events.last(),
            Some(ModelEvent::Done {
                reason: DoneReason::Stop,
                ..
            })
        ));
    }

    #[test]
    fn missing_tool_id_is_derived_and_args_concatenated() {
        let mut t = MistralStreamTranslator::new();
        let mut events = Vec::new();
        events.extend(feed(
            &mut t,
            r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"f","arguments":"{\"a\":"}}]}}]}"#,
        ));
        events.extend(feed(
            &mut t,
            r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"null","function":{"arguments":"1}"}}]}}]}"#,
        ));
        events.extend(feed(
            &mut t,
            r#"{"choices":[{"finish_reason":"tool_calls","delta":{}}]}"#,
        ));
        events.extend(t.finish());

        let start = events
            .iter()
            .find_map(|e| match e {
                ModelEvent::ToolCallStart { id, name, .. } => Some((id.clone(), name.clone())),
                _ => None,
            })
            .unwrap();
        let id = start.0.unwrap();
        assert_eq!(id.len(), 9);
        assert!(id.chars().all(|c| c.is_ascii_alphanumeric()));
        assert_eq!(start.1.as_deref(), Some("f"));

        let end = events
            .iter()
            .find_map(|e| match e {
                ModelEvent::ToolCallEnd { call, .. } => Some(call.clone()),
                _ => None,
            })
            .unwrap();
        assert_eq!(end.id, id);
        assert_eq!(end.name, "f");
        assert_eq!(end.arguments, r#"{"a":1}"#);
        assert!(matches!(
            events.last(),
            Some(ModelEvent::Done {
                reason: DoneReason::ToolUse,
                ..
            })
        ));
    }

    #[test]
    fn usage_cached_variants_and_input_subtraction() {
        let mut t = MistralStreamTranslator::new();
        feed(
            &mut t,
            r#"{"choices":[{"finish_reason":"stop","delta":{}}],"usage":{"prompt_tokens":100,"completion_tokens":5,"num_cached_tokens":40,"completion_tokens_details":{"reasoning_tokens":3}}}"#,
        );
        let done = t.finish().into_iter().last().unwrap();
        match done {
            ModelEvent::Done { usage, .. } => {
                let u = usage.unwrap();
                assert_eq!(u.input_tokens, 60);
                assert_eq!(u.output_tokens, 5);
                assert_eq!(u.cache_read_tokens, Some(40));
                assert_eq!(u.reasoning_tokens, Some(3));
            }
            other => panic!("期望 Done，实际 {other:?}"),
        }
    }

    #[test]
    fn unknown_finish_reason_is_error() {
        let mut t = MistralStreamTranslator::new();
        feed(
            &mut t,
            r#"{"choices":[{"finish_reason":"error","delta":{"content":"x"}}]}"#,
        );
        let events = t.finish();
        assert!(matches!(
            &events[0],
            ModelEvent::Error {
                term: ErrorTerm::Error,
                ..
            }
        ));
    }

    #[test]
    fn early_close_without_finish_is_empty_response_error() {
        let mut t = MistralStreamTranslator::new();
        let events = t.finish();
        assert!(matches!(
            &events[0],
            ModelEvent::Error {
                error: ModelError {
                    code: ErrorCode::EmptyResponse,
                    ..
                },
                ..
            }
        ));
    }

    #[test]
    fn request_body_maps_prompt_mode_cache_and_tool_error_prefix() {
        let request = ModelRequest {
            system: Some("sys".into()),
            messages: vec![
                Msg::User("hi".into()),
                Msg::Tool {
                    call_id: "c1".into(),
                    is_error: true,
                    content: "boom".into(),
                },
                Msg::Assistant {
                    text: None,
                    calls: vec![],
                    reasoning: vec![],
                },
            ],
            tools: vec![ToolSpec {
                name: "f".into(),
                description: "d".into(),
                json_schema: r#"{"type":"object"}"#.into(),
            }],
            options: CallOptions {
                thinking: Some(ThinkingLevel::High),
                cache: Some(CacheRetention::Long),
                tool_choice: Default::default(),
                session_id: None,
                temperature: None,
                sampling: Default::default(),
            },
        };

        let body = build_request_body(
            "m",
            &request,
            &MistralCompat {
                reasoning: MistralReasoningMode::PromptMode,
            },
            Some("sess-1"),
        );
        assert_eq!(body["prompt_mode"], json!("reasoning"));
        assert_eq!(body["prompt_cache_key"], json!("sess-1"));
        // 空 assistant 被跳过：system + user + tool = 3 条。
        assert_eq!(body["messages"].as_array().unwrap().len(), 3);
        assert_eq!(body["messages"][2]["content"], json!("[tool error] boom"));
        assert_eq!(body["tool_choice"], json!("auto"));

        // Effort 模式 + 无 cache key：不发缓存键，高档落 max。
        let body2 = build_request_body(
            "m",
            &request,
            &MistralCompat {
                reasoning: MistralReasoningMode::Effort,
            },
            None,
        );
        assert_eq!(body2["reasoning_effort"], json!("max"));
        assert!(body2.get("prompt_cache_key").is_none());
        assert!(body2.get("prompt_mode").is_none());

        // 无显式 key 时回退 session_id；cache 未指定按默认 short 仍发送。
        let mut session_req = request.clone();
        session_req.options.cache = None;
        session_req.options.session_id = Some("sess-9".into());
        let body3 = build_request_body(
            "m",
            &session_req,
            &MistralCompat {
                reasoning: MistralReasoningMode::Effort,
            },
            None,
        );
        assert_eq!(body3["prompt_cache_key"], json!("sess-9"));

        // 显式 cache=none 时即使有 session 也不发缓存键。
        session_req.options.cache = Some(CacheRetention::None);
        let body4 = build_request_body(
            "m",
            &session_req,
            &MistralCompat {
                reasoning: MistralReasoningMode::Effort,
            },
            None,
        );
        assert!(body4.get("prompt_cache_key").is_none());

        // effort 线显式 off 发 "none"。
        session_req.options.thinking = Some(ThinkingLevel::Off);
        let body5 = build_request_body(
            "m",
            &session_req,
            &MistralCompat {
                reasoning: MistralReasoningMode::Effort,
            },
            None,
        );
        assert_eq!(body5["reasoning_effort"], json!("none"));
    }

    #[test]
    fn tool_result_text_trims_prefix_and_empty_placeholder() {
        // 文本 trim、错误前缀与空输出占位口径，对齐 pi
        // mistral-conversations.ts `buildToolResultText` 的文本 / 占位分支。
        let cases = [
            ("  payload  ", false, "payload"),
            ("  payload  ", true, "[tool error] payload"),
            ("", false, "(no tool output)"),
            ("   ", false, "(no tool output)"),
            ("", true, "[tool error] (no tool output)"),
            ("  \n\t ", true, "[tool error] (no tool output)"),
        ];
        for (text, is_error, want) in cases {
            assert_eq!(tool_result_text(text, is_error), want);
        }
    }

    #[test]
    fn reasoning_effort_maps_levels_to_mistral_effort() {
        // 档位就近归并口径。pi `mistral-conversations.ts:37` 的
        // `MistralReasoningEffort` 允许 "none" | "low" | "medium" | "high" | "max"；
        // 本仓 High/XHigh/Max 统一就近到 max（不发 high），Minimal/Low 到 low。
        let cases = [
            (ThinkingLevel::Off, Some("none")),
            (ThinkingLevel::Minimal, Some("low")),
            (ThinkingLevel::Low, Some("low")),
            (ThinkingLevel::Medium, Some("medium")),
            (ThinkingLevel::High, Some("max")),
            (ThinkingLevel::XHigh, Some("max")),
            (ThinkingLevel::Max, Some("max")),
        ];
        for (level, want) in cases {
            assert_eq!(reasoning_effort(level), want);
        }
    }

    #[test]
    fn finish_reason_maps_to_done_reason() {
        // 对齐 pi `mistral-conversations.ts:891-900` `mapChatStopReason`：
        // stop→stop，length/model_length→length，tool_calls→toolUse，其余→error。
        let cases = [
            ("stop", Some(DoneReason::Stop)),
            ("length", Some(DoneReason::Length)),
            ("model_length", Some(DoneReason::Length)),
            ("tool_calls", Some(DoneReason::ToolUse)),
        ];
        for (reason, want) in cases {
            assert_eq!(map_finish_reason(reason).ok(), want);
        }
        let err = map_finish_reason("error").unwrap_err();
        assert!(err.contains("error"));
    }

    #[test]
    fn cached_pointer_variants_resolve_to_cache_read() {
        // 对齐 pi `mistral-conversations.ts:530-549` `getMistralCachedPromptTokens`：
        // 缓存 token 有多种命名变体，取首个命中；input = prompt - cached，cached>0 才挂 cache_read。
        // `num_cached_tokens` 已由 `usage_cached_variants_and_input_subtraction` 流测试覆盖，这里补其余五处。
        let cases: [(&str, Value); 5] = [
            (
                "prompt_tokens_details.cached_tokens",
                json!({"usage":{"prompt_tokens":100,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":40}}}),
            ),
            (
                "promptTokensDetails.cachedTokens",
                json!({"usage":{"prompt_tokens":100,"completion_tokens":5,"promptTokensDetails":{"cachedTokens":40}}}),
            ),
            (
                "prompt_token_details.cached_tokens",
                json!({"usage":{"prompt_tokens":100,"completion_tokens":5,"prompt_token_details":{"cached_tokens":40}}}),
            ),
            (
                "promptTokenDetails.cachedTokens",
                json!({"usage":{"prompt_tokens":100,"completion_tokens":5,"promptTokenDetails":{"cachedTokens":40}}}),
            ),
            (
                "numCachedTokens",
                json!({"usage":{"prompt_tokens":100,"completion_tokens":5,"numCachedTokens":40}}),
            ),
        ];
        for (label, chunk) in cases {
            let u = parse_usage(&chunk).expect(label);
            assert_eq!(u.input_tokens, 60, "{label}");
            assert_eq!(u.output_tokens, 5, "{label}");
            assert_eq!(u.cache_read_tokens, Some(40), "{label}");
            assert_eq!(u.reasoning_tokens, None, "{label}");
        }
    }

    #[test]
    fn usage_missing_fields_and_cached_clamp() {
        // cached>prompt 钳制到 prompt（对齐 pi `mistral-conversations.ts:548` 的 Math.min）；
        // completion 缺失按 0；reasoning 与缓存缺失分别落 None。
        let over = parse_usage(&json!({"usage":{"prompt_tokens":30,"completion_tokens":4,"prompt_tokens_details":{"cached_tokens":50}}})).unwrap();
        assert_eq!(over.input_tokens, 0);
        assert_eq!(over.output_tokens, 4);
        assert_eq!(over.cache_read_tokens, Some(30));

        let no_completion = parse_usage(
            &json!({"usage":{"prompt_tokens":100,"prompt_tokens_details":{"cached_tokens":10}}}),
        )
        .unwrap();
        assert_eq!(no_completion.output_tokens, 0);
        assert_eq!(no_completion.input_tokens, 90);

        let sparse =
            parse_usage(&json!({"usage":{"prompt_tokens":100,"completion_tokens":5}})).unwrap();
        assert_eq!(sparse.reasoning_tokens, None);
        assert_eq!(sparse.cache_read_tokens, None);
        assert_eq!(sparse.input_tokens, 100);
    }

    #[test]
    fn fallback_tool_id_is_stable_alphanumeric_and_distinct() {
        const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
        // 同一下标两次派生应一致（确定性），且固定 9 个字母表字符。
        for index in [0u64, 1, 2, 7, 1000] {
            let a = fallback_tool_id(index);
            let b = fallback_tool_id(index);
            assert_eq!(a, b);
            assert_eq!(a.len(), 9);
            assert!(a.bytes().all(|c| ALPHABET.contains(&c)));
        }
        // 不同厂商下标应得到不同兜底 id（区分度）。
        let ids: Vec<String> = [0u64, 1, 2, 7, 1000]
            .into_iter()
            .map(fallback_tool_id)
            .collect();
        for i in 0..ids.len() {
            for j in (i + 1)..ids.len() {
                assert_ne!(ids[i], ids[j]);
            }
        }
    }
}
