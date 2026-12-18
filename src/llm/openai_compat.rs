//! OpenAI Chat Completions 兼容协议翻译员（pi `openai-completions` 的 Rust 对应）。
//!
//! DeepSeek、xAI、Groq、OpenRouter、Moonshot、Qwen、小米、智谱等二十余家共用这一套
//! 线协议。本模块只做两件纯翻译，不发 HTTP、不读密钥、不重试：
//! 1. [`build_request_body`]：内核 [`ModelRequest`] → 厂商请求 JSON；
//! 2. [`OpenAiStreamTranslator`]：逐块 SSE JSON → 统一 [`ModelEvent`]（12 事件）。
//!
//! 发送 / SSE 字节分帧 / 鉴权是传输层的最后一跳（见 `transport` 端口），重试归
//! [`crate::recovery`]。厂商差异（是否支持 `reasoning_effort`、缓存字段、特殊头）
//! 由 [`OpenAiCompat`] 与通讯录配置决定，不在内核里写 if 厂商名。

use std::collections::BTreeMap;

use serde_json::{json, Value};

use crate::types::{
    CacheRetention, DoneReason, ErrorCode, ErrorTerm, ModelError, ModelEvent, ModelRequest, Msg,
    Stop, ThinkingLevel, ToolCall, ToolChoice, Usage,
};

/// 仅发送跨家稳定字段的保守兼容开关；具体厂商的差异项随通讯录 compat 数据补齐。
/// 对应 pi 的 `getCompat(model)`：不支持的参数宁可不发，也不制造 400。
#[derive(Debug, Clone, Default)]
pub struct OpenAiCompat {
    /// 是否发送 `reasoning_effort`（OpenAI / 部分官方兼容端点支持）。
    /// DeepSeek 推理强度主要由模型名（reasoner）决定，默认关。
    pub request_reasoning_effort: bool,
    /// 是否支持长缓存保留 `prompt_cache_retention: "24h"`（pi
    /// `compat.supportsLongCacheRetention`）。仅 long 且开启时发送，默认关以免第三方 400。
    pub supports_long_cache_retention: bool,
    /// 历史 assistant 思考文本的回放字段名（DeepSeek / Kimi 为 `reasoning_content`，
    /// 个别端点是 `reasoning` / `reasoning_text`）。`None` 表示不回传，避免给不支持的
    /// 端点塞未知字段。对应 pi 把 thinking block 写回该字段的转换。
    pub reasoning_replay_field: Option<String>,
    /// 对推理模型的历史 assistant 消息，即使没有思考文本也补一个空的回放字段
    /// （pi `requiresReasoningContentOnAssistantMessages`：DeepSeek 系要求该字段存在，
    /// 缺失可能在多轮 / 工具调用时被拒）。是否适用于当前模型由装配层结合能力表判定。
    pub fill_empty_reasoning_field: bool,
    /// DeepSeek V4 原生思考开关（pi `thinkingFormat: "deepseek"`）：显式请求思考档时
    /// 发 `thinking: {"type":"enabled"}`。关闭仍按本仓约定“不发参数”，交由服务端默认，
    /// 不强行发 `disabled`（避免在用户未显式关闭时改变模型默认行为）。
    pub deepseek_thinking_toggle: bool,
}

/// 统一思考档 → OpenAI `reasoning_effort` 词表；不支持的高档就近取最高档。
/// 返回 `None` 表示该档没有可发送的值（如 `off` 由模型选择表达）。
pub fn reasoning_effort(level: ThinkingLevel) -> Option<&'static str> {
    match level {
        ThinkingLevel::Off => None,
        ThinkingLevel::Minimal => Some("minimal"),
        ThinkingLevel::Low => Some("low"),
        ThinkingLevel::Medium => Some("medium"),
        // high / xhigh / max 在只认四档的端点上统一落到 high（先往高找、再往低）。
        ThinkingLevel::High | ThinkingLevel::XHigh | ThinkingLevel::Max => Some("high"),
    }
}

/// 选 effort 线值：有逐模型能力表按表就近回退，否则用通用四档保守映射。
pub fn resolve_effort(
    cap: Option<&super::thinking::ThinkingCapability>,
    level: ThinkingLevel,
) -> Option<String> {
    match cap {
        Some(cap) => cap.resolve_wire(level),
        None => reasoning_effort(level).map(str::to_string),
    }
}

/// 缓存三词在 OpenAI 兼容线上的映射。
///
/// OpenAI 系默认服务端自动缓存，没有通用的“短/长”开关；`long` 的保留期字段随
/// API 版本与 compat 变化（pi 用 `supportsLongCacheRetention` 等开关区分）。
/// 因此默认不往请求里塞未经核实的缓存字段，三词被识别但不产生非法参数；
/// 真正需要显式缓存标记的协议（Anthropic `cache_control` 等）在各自翻译器实现。
pub fn cache_field(_retention: CacheRetention) -> Option<(&'static str, Value)> {
    None
}

/// OpenAI 系会话缓存键（pi `clampOpenAIPromptCacheKey` + `cacheSessionId`）。
///
/// - 显式 [`CacheRetention::None`] 时不发键（pi 此时 `cacheSessionId = undefined`）；
/// - 未指定缓存时 pi 默认按 `short` 处理，因此仍允许发键；
/// - 键来自外层注入的 `session_id`，按 Unicode 字符截断到 64。
///
/// 长保留期的 `prompt_cache_retention` / `prompt_cache_options` 依赖精确的厂商 compat
/// 开关，待模型能力表接入后再发，避免向不支持的端点塞非法参数。
pub fn prompt_cache_key(
    retention: Option<CacheRetention>,
    session_id: Option<&str>,
) -> Option<String> {
    if retention == Some(CacheRetention::None) {
        return None;
    }
    let key = session_id?;
    if key.is_empty() {
        return None;
    }
    let chars: Vec<char> = key.chars().collect();
    Some(if chars.len() > 64 {
        chars[..64].iter().collect()
    } else {
        key.to_string()
    })
}

/// 把内核请求翻译成 `/chat/completions` 的流式请求体。
pub fn build_request_body(
    model: &str,
    request: &ModelRequest,
    compat: &OpenAiCompat,
    thinking: Option<&super::thinking::ThinkingCapability>,
) -> Value {
    let mut messages = Vec::new();
    if let Some(system) = &request.system {
        if !system.is_empty() {
            messages.push(json!({"role": "system", "content": system}));
        }
    }
    for msg in &request.messages {
        messages.push(map_message(msg, compat));
    }

    let mut body = json!({
        "model": model,
        "messages": messages,
        "stream": true,
        "stream_options": {"include_usage": true},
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

    if compat.request_reasoning_effort {
        if let Some(level) = request.options.thinking {
            if let Some(effort) = resolve_effort(thinking, level) {
                body["reasoning_effort"] = json!(effort);
            }
        }
    }

    // DeepSeek V4 原生 thinking 开关（与 reasoning_effort 互斥的宿主形态）。
    if compat.deepseek_thinking_toggle {
        if let Some(level) = request.options.thinking {
            let enabled =
                !matches!(level, ThinkingLevel::Off) && resolve_effort(thinking, level).is_some();
            if enabled {
                body["thinking"] = json!({ "type": "enabled" });
            }
        }
    }

    // 长缓存保留：pi 仅在 cache=long 且 compat 支持时发 "24h"；其余情况不发未经核实的字段。
    if compat.supports_long_cache_retention
        && matches!(request.options.cache, Some(CacheRetention::Long))
    {
        body["prompt_cache_retention"] = json!("24h");
    }
    if let Some(retention) = request.options.cache {
        if let Some((key, value)) = cache_field(retention) {
            body[key] = value;
        }
    }
    if let Some(key) =
        prompt_cache_key(request.options.cache, request.options.session_id.as_deref())
    {
        body["prompt_cache_key"] = json!(key);
    }

    super::sampling::apply_openai_top_level(&mut body, &request.options);

    body
}

/// OpenAI Chat Completions 的 user `content`：无图片时按 pi 直接给字符串（请求体与旧形态
/// 完全一致）；有图片时给 `text` + `image_url` 内容块数组，图片以 data URL 内联。
pub fn user_content_json(text: &str, images: &[crate::types::ImagePart]) -> Value {
    crate::llm::multimodal::openai_chat_content(text, images)
}

fn map_message(msg: &Msg, compat: &OpenAiCompat) -> Value {
    match msg {
        // 压缩摘要 / 运行时上下文在 OpenAI 线上没有独立角色，作为 system 事实注入；
        // 投影层已决定它们出现的位置与时机，翻译器只负责不丢内容。
        Msg::Summary(text) | Msg::Context(text) => json!({"role": "system", "content": text}),
        Msg::User(text) => json!({"role": "user", "content": user_content_json(text, &[])}),
        Msg::UserParts { text, images } => {
            json!({"role": "user", "content": user_content_json(text, images)})
        }
        Msg::Assistant {
            text,
            calls,
            reasoning,
        } => {
            let mut m = json!({"role": "assistant"});
            m["content"] = match text {
                Some(t) => json!(t),
                None => Value::Null,
            };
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
            // 思考回放：仅当该家族声明了字段名时发送。有思考文本回传拼接全文；
            // 没有文本但装配层要求字段存在（DeepSeek 推理模型）时补空串。
            if let Some(field) = &compat.reasoning_replay_field {
                let mut replayed = String::new();
                for block in reasoning {
                    if let Some(t) = block.as_text() {
                        replayed.push_str(t);
                    }
                }
                if !replayed.is_empty() {
                    m[field] = json!(replayed);
                } else if compat.fill_empty_reasoning_field {
                    m[field] = json!("");
                }
            }
            m
        }
        Msg::Tool {
            call_id, content, ..
        } => json!({
            "role": "tool",
            "tool_call_id": call_id,
            "content": content,
        }),
    }
}

#[derive(Default)]
struct TextBlock {
    index: u32,
    buffer: String,
    ended: bool,
}

#[derive(Default)]
struct ToolBlock {
    index: u32,
    id: String,
    name: String,
    arguments: String,
    ended: bool,
}

/// 有状态的 chunk 翻译器：把 OpenAI 增量块补全成带 start/end 生命周期的统一事件。
///
/// OpenAI 只发 delta、不发块结束；本类型按块累积，并在 `finish_reason` 时补发
/// `*_end`（用累积全文作为权威内容），最后发一次 `Done`。
#[derive(Default)]
pub struct OpenAiStreamTranslator {
    next_index: u32,
    text: Option<TextBlock>,
    thinking: Option<TextBlock>,
    tools: BTreeMap<u32, ToolBlock>,
    tool_order: Vec<u32>,
    usage: Option<Usage>,
    /// 收到的 finish_reason；Done 延迟到流真正结束（usage 收尾块之后）再发。
    finish_reason: Option<DoneReason>,
    /// 各内容块是否已补发 end（finish_reason 到达即关闭）。
    blocks_closed: bool,
    /// 已发出流内 error 终态，finish 不再补 Done/错误。
    error_sent: bool,
    /// 已产出唯一终态（Done/Error），`finish` 幂等。
    terminal: bool,
}

impl OpenAiStreamTranslator {
    pub fn new() -> Self {
        Self::default()
    }

    fn alloc_index(&mut self) -> u32 {
        let i = self.next_index;
        self.next_index += 1;
        i
    }

    /// 处理一个已解析的 SSE JSON 负载，返回 0..n 个统一事件。
    pub fn accept(&mut self, chunk: &Value) -> Vec<ModelEvent> {
        let mut events = Vec::new();

        if let Some(error) = chunk.get("error") {
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("模型流返回错误")
                .to_string();
            let code = super::driver::classify_openai_stream_error(error, &message);
            events.push(Self::error_event(code, message));
            self.error_sent = true;
            self.terminal = true;
            self.blocks_closed = true;
            return events;
        }

        // usage 可能在 finish_reason 之后的独立收尾块，任何状态下都先记下。
        if let Some(usage) = parse_usage(chunk) {
            self.usage = Some(usage);
        }

        if self.blocks_closed {
            return events;
        }

        let Some(choice) = chunk
            .get("choices")
            .and_then(|c| c.as_array())
            .and_then(|a| a.first())
        else {
            // 仅含 usage 的收尾块。
            return events;
        };

        if let Some(delta) = choice.get("delta") {
            self.accept_text(delta, &mut events);
            self.accept_thinking(delta, &mut events);
            self.accept_tools(delta, &mut events);
        }

        if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
            events.extend(self.close_blocks(reason));
        }

        events
    }

    fn accept_text(&mut self, delta: &Value, events: &mut Vec<ModelEvent>) {
        let Some(piece) = delta.get("content").and_then(Value::as_str) else {
            return;
        };
        if piece.is_empty() {
            return;
        }
        let first = self.text.is_none();
        if first {
            let index = self.alloc_index();
            self.text = Some(TextBlock {
                index,
                ..Default::default()
            });
        }
        let block = self.text.as_mut().unwrap();
        if first {
            events.push(ModelEvent::TextStart { index: block.index });
        }
        events.push(ModelEvent::TextDelta {
            index: block.index,
            delta: piece.to_string(),
        });
        block.buffer.push_str(piece);
    }

    fn accept_thinking(&mut self, delta: &Value, events: &mut Vec<ModelEvent>) {
        // DeepSeek 用 reasoning_content；部分厂商用 reasoning（字符串）。
        let piece = delta
            .get("reasoning_content")
            .or_else(|| delta.get("reasoning"))
            .and_then(Value::as_str);
        let Some(piece) = piece.filter(|s| !s.is_empty()) else {
            return;
        };
        let first = self.thinking.is_none();
        if first {
            let index = self.alloc_index();
            self.thinking = Some(TextBlock {
                index,
                ..Default::default()
            });
        }
        let block = self.thinking.as_mut().unwrap();
        if first {
            events.push(ModelEvent::ThinkingStart { index: block.index });
        }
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
        for call in calls {
            let vendor_index = call.get("index").and_then(Value::as_u64).unwrap_or(0) as u32;
            let first = !self.tools.contains_key(&vendor_index);
            if first {
                let global = self.alloc_index();
                self.tool_order.push(vendor_index);
                self.tools.insert(
                    vendor_index,
                    ToolBlock {
                        index: global,
                        ..Default::default()
                    },
                );
            }
            let block = self
                .tools
                .get_mut(&vendor_index)
                .expect("tool block inserted");

            let id = call
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            let name = call
                .pointer("/function/name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            if first {
                events.push(ModelEvent::ToolCallStart {
                    index: block.index,
                    id: id.map(str::to_string),
                    name: name.map(str::to_string),
                });
            }
            if let Some(id) = id {
                block.id = id.to_string();
            }
            if let Some(name) = name {
                block.name = name.to_string();
            }
            if let Some(args) = call
                .pointer("/function/arguments")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                block.arguments.push_str(args);
                events.push(ModelEvent::ToolCallDelta {
                    index: block.index,
                    arguments_delta: args.to_string(),
                });
            }
        }
    }

    /// 收到 finish_reason：补发各块 end 并记下结束原因；此时 usage 收尾块可能未到，
    /// 不发 Done，Done 由 [`Self::end_stream`] 在 `[DONE]` / 连接结束时发出。
    fn close_blocks(&mut self, reason: &str) -> Vec<ModelEvent> {
        if self.blocks_closed {
            return Vec::new();
        }
        self.blocks_closed = true;
        self.finish_reason = Some(map_finish_reason(reason));
        let mut events = Vec::new();

        if let Some(block) = self.text.take() {
            if !block.ended {
                events.push(ModelEvent::TextEnd {
                    index: block.index,
                    content: block.buffer,
                });
            }
        }
        if let Some(block) = self.thinking.take() {
            if !block.ended {
                events.push(ModelEvent::ThinkingEnd {
                    index: block.index,
                    content: block.buffer,
                });
            }
        }
        for vendor_index in &self.tool_order {
            if let Some(block) = self.tools.get(vendor_index) {
                if !block.ended {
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

        events
    }

    fn error_event(code: ErrorCode, message: String) -> ModelEvent {
        ModelEvent::Error {
            term: ErrorTerm::Error,
            error: ModelError::new(code, message),
        }
    }
}

impl crate::llm::driver::FrameDecoder for OpenAiStreamTranslator {
    fn feed(&mut self, payload: &str) -> Vec<ModelEvent> {
        if super::sse::is_done_sentinel(payload) {
            return self.finish();
        }
        match serde_json::from_str::<Value>(payload) {
            Ok(json) => self.accept(&json),
            Err(_) => {
                self.terminal = true;
                vec![Self::error_event(
                    ErrorCode::Server,
                    "无法解析模型返回的 SSE 数据帧".to_string(),
                )]
            }
        }
    }

    fn finish(&mut self) -> Vec<ModelEvent> {
        if self.terminal {
            return Vec::new();
        }
        self.terminal = true;
        if self.error_sent {
            return Vec::new();
        }
        if let Some(reason) = self.finish_reason.take() {
            return vec![ModelEvent::Done {
                reason,
                usage: self.usage.take(),
                replay: vec![],
            }];
        }

        let had_content = self.text.is_some()
            || self.thinking.is_some()
            || self
                .tools
                .values()
                .any(|t| !t.arguments.is_empty() || !t.name.is_empty());
        let (code, message) = if had_content {
            (ErrorCode::Server, "模型流在 finish_reason 前中断")
        } else {
            (ErrorCode::EmptyResponse, "模型未返回任何内容")
        };
        vec![Self::error_event(code, message.to_string())]
    }
}

/// OpenAI `finish_reason` → 统一结束原因。
/// `content_filter` 在 pi 里也是正常终止类，内核无独立过滤档，按 stop 收口，
/// 已生成内容保留（过滤说明通常已在文本中）。
pub fn map_finish_reason(reason: &str) -> DoneReason {
    match reason {
        "length" => DoneReason::Length,
        "tool_calls" | "function_call" => DoneReason::ToolUse,
        // "stop" | "content_filter" | 未知值：按正常说完处理。
        _ => DoneReason::Stop,
    }
}

fn parse_usage(chunk: &Value) -> Option<Usage> {
    let u = chunk.get("usage")?;
    let num = |keys: &[&str]| -> Option<u64> {
        keys.iter().find_map(|k| u.get(*k).and_then(Value::as_u64))
    };
    let input = num(&["prompt_tokens", "input_tokens"]).unwrap_or(0);
    let output = num(&["completion_tokens", "output_tokens"]).unwrap_or(0);
    let reasoning = u
        .pointer("/completion_tokens_details/reasoning_tokens")
        .and_then(Value::as_u64)
        .or_else(|| {
            u.get("completion_tokens_details")
                .and_then(|d| d.get("reasoning"))
                .and_then(Value::as_u64)
        });
    let cache_read = u
        .pointer("/prompt_tokens_details/cached_tokens")
        .and_then(Value::as_u64)
        .or_else(|| u.get("prompt_cache_hit_tokens").and_then(Value::as_u64));
    let cache_write = u
        .pointer("/prompt_tokens_details/cache_write_tokens")
        .and_then(Value::as_u64);

    Some(Usage {
        // prompt_tokens 已包含缓存读 / 写；统一存净输入，再由 context_tokens
        // 加回，避免重复计数。OpenAI 兼容厂商的字段位置并不完全相同：
        // DeepSeek 使用 prompt_cache_hit_tokens，OpenRouter 等可在
        // prompt_tokens_details.cache_write_tokens 给出独立写入量。
        input_tokens: input
            .saturating_sub(cache_read.unwrap_or(0))
            .saturating_sub(cache_write.unwrap_or(0)),
        output_tokens: output,
        reasoning_tokens: reasoning,
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
    })
}

/// 供测试与传输层把内核 [`Stop`] 与 done 原因对照（示例 / 断言用）。
pub fn stop_from_done(reason: DoneReason, has_tool_calls: bool) -> Stop {
    match reason {
        DoneReason::Length => Stop::MaxTokens,
        DoneReason::ToolUse => Stop::ToolCalls,
        DoneReason::Stop if has_tool_calls => Stop::ToolCalls,
        DoneReason::Stop => Stop::Completed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::driver::FrameDecoder;
    use crate::types::{CallOptions, Msg, ReasoningBlock, ToolSpec};
    use serde_json::json;

    fn request() -> ModelRequest {
        ModelRequest {
            system: Some("系统".into()),
            messages: vec![
                Msg::Context("运行时".into()),
                Msg::User("你好".into()),
                Msg::Assistant {
                    text: None,
                    calls: vec![ToolCall {
                        id: "c1".into(),
                        name: "count".into(),
                        arguments: "{}".into(),
                        thought_signature: None,
                    }],
                    reasoning: vec![],
                },
                Msg::Tool {
                    call_id: "c1".into(),
                    is_error: false,
                    content: "3".into(),
                },
            ],
            tools: vec![ToolSpec {
                name: "count".into(),
                description: "数行".into(),
                json_schema: r#"{"type":"object"}"#.into(),
            }],
            options: CallOptions::default(),
        }
    }

    #[test]
    fn request_body_maps_messages_to_openai_roles() {
        let body = build_request_body("deepseek-chat", &request(), &OpenAiCompat::default(), None);
        let msgs = body["messages"].as_array().unwrap();
        assert_eq!(msgs[0], json!({"role": "system", "content": "系统"}));
        assert_eq!(msgs[1], json!({"role": "system", "content": "运行时"}));
        assert_eq!(msgs[2], json!({"role": "user", "content": "你好"}));
        assert_eq!(msgs[3]["role"], "assistant");
        assert_eq!(msgs[3]["tool_calls"][0]["function"]["name"], "count");
        assert_eq!(
            msgs[4],
            json!({"role": "tool", "tool_call_id": "c1", "content": "3"})
        );
        assert_eq!(body["stream"], json!(true));
        assert_eq!(body["stream_options"]["include_usage"], json!(true));
        assert_eq!(
            body["tools"][0]["function"]["parameters"]["type"],
            json!("object")
        );
        assert_eq!(body["tool_choice"], json!("auto"));
    }

    #[test]
    fn tool_choice_none_is_serialized() {
        let mut req = request();
        req.options.tool_choice = ToolChoice::None;
        let body = build_request_body("m", &req, &OpenAiCompat::default(), None);
        assert_eq!(body["tool_choice"], json!("none"));
    }

    #[test]
    fn reasoning_content_is_replayed_when_compat_declares_field() {
        let mut req = request();
        req.messages = vec![
            Msg::User("继续".into()),
            Msg::Assistant {
                text: Some("答案".into()),
                calls: vec![],
                reasoning: vec![ReasoningBlock::text("先想一想")],
            },
        ];
        let compat = OpenAiCompat {
            reasoning_replay_field: Some("reasoning_content".into()),
            ..Default::default()
        };
        let body = build_request_body("deepseek-chat", &req, &compat, None);
        let assistant = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["role"] == "assistant")
            .unwrap();
        assert_eq!(assistant["reasoning_content"], json!("先想一想"));
    }

    #[test]
    fn reasoning_content_empty_fill_is_gated_by_flag() {
        // request() 的 assistant 带工具调用但没有思考文本。
        let fill = OpenAiCompat {
            reasoning_replay_field: Some("reasoning_content".into()),
            fill_empty_reasoning_field: true,
            ..Default::default()
        };
        let body = build_request_body("m", &request(), &fill, None);
        assert_eq!(body["messages"][3]["reasoning_content"], json!(""));

        // 只声明回放字段、不允许补空：无思考文本时不发送该字段。
        let no_fill = OpenAiCompat {
            reasoning_replay_field: Some("reasoning_content".into()),
            ..Default::default()
        };
        let body2 = build_request_body("m", &request(), &no_fill, None);
        assert!(body2["messages"][3].get("reasoning_content").is_none());
    }

    #[test]
    fn reasoning_field_absent_by_default_for_other_vendors() {
        let mut req = request();
        req.messages = vec![Msg::Assistant {
            text: Some("x".into()),
            calls: vec![],
            reasoning: vec![ReasoningBlock::text("不应外发")],
        }];
        let body = build_request_body("gpt-5", &req, &OpenAiCompat::default(), None);
        let assistant = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["role"] == "assistant")
            .unwrap();
        assert!(assistant.get("reasoning_content").is_none());
    }

    #[test]
    fn reasoning_effort_only_sent_when_compat_allows() {
        let mut req = request();
        req.options.thinking = Some(ThinkingLevel::XHigh);
        let off = build_request_body("m", &req, &OpenAiCompat::default(), None);
        assert!(off.get("reasoning_effort").is_none());

        let on = build_request_body(
            "m",
            &req,
            &OpenAiCompat {
                request_reasoning_effort: true,
                ..Default::default()
            },
            None,
        );
        assert_eq!(on["reasoning_effort"], json!("high"));
    }

    #[test]
    fn deepseek_thinking_toggle_sent_independently_of_effort_field() {
        let mut req = request();
        req.options.thinking = Some(ThinkingLevel::High);

        // DeepSeek 原生形态：发 thinking.enabled，但不发通用 reasoning_effort。
        let body = build_request_body(
            "deepseek-v4-pro",
            &req,
            &OpenAiCompat {
                deepseek_thinking_toggle: true,
                ..Default::default()
            },
            None,
        );
        assert_eq!(body["thinking"], json!({ "type": "enabled" }));
        assert!(body.get("reasoning_effort").is_none());

        // 关闭档按本仓约定不发开关，交由服务端默认。
        req.options.thinking = Some(ThinkingLevel::Off);
        let off = build_request_body(
            "deepseek-v4-pro",
            &req,
            &OpenAiCompat {
                deepseek_thinking_toggle: true,
                ..Default::default()
            },
            None,
        );
        assert!(off.get("thinking").is_none());

        // 未开启该 compat 的普通端点不发 thinking 对象。
        req.options.thinking = Some(ThinkingLevel::High);
        let default = build_request_body("m", &req, &OpenAiCompat::default(), None);
        assert!(default.get("thinking").is_none());
    }

    #[test]
    fn user_content_stays_string_without_images() {
        assert_eq!(user_content_json("你好", &[]), json!("你好"));
    }

    #[test]
    fn user_content_inlines_images_as_image_url_parts() {
        use crate::types::ImagePart;
        let images = vec![ImagePart::new("QUJD", "image/png")];

        // 有文字：text 块在前，图片块在后。
        let with_text = user_content_json("看这张图", &images);
        assert_eq!(
            with_text,
            json!([
                {"type": "text", "text": "看这张图"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,QUJD"}},
            ])
        );

        // 无文字：只发图片块，不塞空 text。
        let image_only = user_content_json("", &images);
        assert_eq!(image_only.as_array().unwrap().len(), 1);
        assert_eq!(image_only[0]["type"], "image_url");
    }

    #[test]
    fn image_part_parses_data_url_and_rejects_non_base64() {
        use crate::types::ImagePart;
        let parsed = ImagePart::from_data_url("data:image/jpeg;base64,/9j/4AAQ").unwrap();
        assert_eq!(parsed.mime_type, "image/jpeg");
        assert_eq!(parsed.data_b64, "/9j/4AAQ");
        assert_eq!(parsed.data_url(), "data:image/jpeg;base64,/9j/4AAQ");

        assert!(ImagePart::from_data_url("https://x/a.png").is_err());
        assert!(ImagePart::from_data_url("data:image/png,QUJD").is_err());
    }

    #[test]
    fn long_cache_retention_only_sent_when_compat_allows() {
        let mut req = request();
        req.options.cache = Some(CacheRetention::Long);

        let denied = build_request_body("m", &req, &OpenAiCompat::default(), None);
        assert!(denied.get("prompt_cache_retention").is_none());

        let allowed = build_request_body(
            "m",
            &req,
            &OpenAiCompat {
                supports_long_cache_retention: true,
                ..Default::default()
            },
            None,
        );
        assert_eq!(allowed["prompt_cache_retention"], json!("24h"));

        // short 即使开关开也不发长保留字段。
        req.options.cache = Some(CacheRetention::Short);
        let short = build_request_body(
            "m",
            &req,
            &OpenAiCompat {
                supports_long_cache_retention: true,
                ..Default::default()
            },
            None,
        );
        assert!(short.get("prompt_cache_retention").is_none());
    }

    #[test]
    fn text_stream_emits_lifecycle_and_done_with_usage() {
        let mut t = OpenAiStreamTranslator::new();
        let events = [
            json!({"choices":[{"delta":{"content":"你"}}]}),
            json!({"choices":[{"delta":{"content":"好"}}]}),
            json!({"choices":[{"delta":{},"finish_reason":"stop"}]}),
            json!({"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":2,
                "completion_tokens_details":{"reasoning_tokens":1},
                "prompt_tokens_details":{"cached_tokens":4}}}),
        ];

        let mut all = Vec::new();
        for c in &events {
            all.extend(t.accept(c));
        }
        all.extend(t.finish());

        assert!(matches!(all[0], ModelEvent::TextStart { .. }));
        assert!(matches!(&all[1], ModelEvent::TextDelta { delta, .. } if delta == "你"));
        assert!(matches!(&all[2], ModelEvent::TextDelta { delta, .. } if delta == "好"));
        assert!(matches!(&all[3], ModelEvent::TextEnd { content, .. } if content == "你好"));
        let last = all.last().unwrap();
        match last {
            ModelEvent::Done { reason, usage, .. } => {
                assert_eq!(*reason, DoneReason::Stop);
                let u = usage.as_ref().unwrap();
                assert_eq!(u.input_tokens, 6);
                assert_eq!(u.output_tokens, 2);
                assert_eq!(u.reasoning_tokens, Some(1));
                assert_eq!(u.cache_read_tokens, Some(4));
            }
            other => panic!("期望 Done，实际 {other:?}"),
        }

        let deepseek = parse_usage(&json!({"usage":{
            "prompt_tokens":12,
            "completion_tokens":3,
            "prompt_cache_hit_tokens":5
        }}))
        .unwrap();
        assert_eq!(deepseek.input_tokens, 7);
        assert_eq!(deepseek.cache_read_tokens, Some(5));
        assert_eq!(deepseek.context_tokens(), 15);

        let cache_write = parse_usage(&json!({"usage":{
            "prompt_tokens":12,
            "completion_tokens":2,
            "prompt_tokens_details":{"cached_tokens":4,"cache_write_tokens":3}
        }}))
        .unwrap();
        assert_eq!(cache_write.input_tokens, 5);
        assert_eq!(cache_write.cache_read_tokens, Some(4));
        assert_eq!(cache_write.cache_write_tokens, Some(3));
        assert_eq!(cache_write.context_tokens(), 14);
    }

    #[test]
    fn deepseek_reasoning_content_becomes_thinking_events() {
        let mut t = OpenAiStreamTranslator::new();
        let events = t.accept(&json!({"choices":[{"delta":{
            "reasoning_content":"想一想","content":"答"}}]}));
        assert!(events
            .iter()
            .any(|e| matches!(e, ModelEvent::ThinkingStart { .. })));
        assert!(events
            .iter()
            .any(|e| matches!(e, ModelEvent::ThinkingDelta { delta, .. } if delta == "想一想")));
        assert!(events
            .iter()
            .any(|e| matches!(e, ModelEvent::TextDelta { delta, .. } if delta == "答")));
    }

    #[test]
    fn tool_call_fragments_assemble_into_end() {
        let mut t = OpenAiStreamTranslator::new();
        t.accept(&json!({"choices":[{"delta":{"tool_calls":[
            {"index":0,"id":"c1","type":"function",
             "function":{"name":"count","arguments":""}}]}}]}));
        t.accept(&json!({"choices":[{"delta":{"tool_calls":[
            {"index":0,"function":{"arguments":"{\"p\":"}}]}}]}));
        t.accept(&json!({"choices":[{"delta":{"tool_calls":[
            {"index":0,"function":{"arguments":"1}"}}]}}]}));
        let end = t.accept(&json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]}));

        let tool_end = end
            .iter()
            .find_map(|e| match e {
                ModelEvent::ToolCallEnd { call, .. } => Some(call),
                _ => None,
            })
            .expect("应有 ToolCallEnd");
        assert_eq!(tool_end.id, "c1");
        assert_eq!(tool_end.name, "count");
        assert_eq!(tool_end.arguments, r#"{"p":1}"#);
        let done = t.finish();
        assert!(done.iter().any(|e| matches!(
            e,
            ModelEvent::Done {
                reason: DoneReason::ToolUse,
                ..
            }
        )));
    }

    #[test]
    fn length_finish_maps_to_length() {
        let mut t = OpenAiStreamTranslator::new();
        t.accept(&json!({"choices":[{"delta":{},"finish_reason":"length"}]}));
        let events = t.finish();
        assert!(events.iter().any(|e| matches!(
            e,
            ModelEvent::Done {
                reason: DoneReason::Length,
                ..
            }
        )));
    }

    #[test]
    fn missing_finish_after_partial_emits_error_event() {
        let mut t = OpenAiStreamTranslator::new();
        t.accept(&json!({"choices":[{"delta":{"content":"半截"}}]}));
        let terminal = t.finish();
        let err = terminal.first().expect("应有终态事件");
        match err {
            ModelEvent::Error { error, .. } => assert_eq!(error.code, ErrorCode::Server),
            other => panic!("期望 Error，实际 {other:?}"),
        }
    }

    #[test]
    fn stream_error_classifies_context_overflow_and_quota() {
        for (code, message, expected) in [
            (
                "context_length_exceeded",
                "maximum context length exceeded",
                ErrorCode::ContextTooLong,
            ),
            ("server_error", "QUOTA EXCEEDED", ErrorCode::Quota),
        ] {
            let mut t = OpenAiStreamTranslator::new();
            let events = t.accept(&json!({
                "error": {"code": code, "message": message}
            }));
            let Some(ModelEvent::Error { error, .. }) = events.first() else {
                panic!("流内 error 应产生错误事件");
            };
            assert_eq!(error.code, expected, "错误正文：{message}");
            assert!(!error.code.retryable());
            assert!(t.finish().is_empty());
        }
    }

    #[test]
    fn prompt_cache_key_rules() {
        // 未指定缓存（pi 默认 short）：有会话键就发。
        assert_eq!(
            prompt_cache_key(None, Some("sess-1")).as_deref(),
            Some("sess-1")
        );
        // 显式不缓存：不发键。
        assert_eq!(
            prompt_cache_key(Some(CacheRetention::None), Some("sess-1")),
            None
        );
        // 无会话 id / 空串：不发。
        assert_eq!(prompt_cache_key(Some(CacheRetention::Short), None), None);
        assert_eq!(prompt_cache_key(None, Some("")), None);
        // 按 Unicode 字符截断到 64。
        let long = "好".repeat(80);
        let clipped = prompt_cache_key(None, Some(&long)).unwrap();
        assert_eq!(clipped.chars().count(), 64);
    }
}
