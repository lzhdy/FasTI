//! Anthropic Messages 协议翻译员（pi `anthropic-messages` 的 Rust 对应）。
//!
//! 覆盖 Claude 线协议的稳定核心：
//! - 请求：顶层 `system`、`messages` 块结构、`tools.input_schema`、`tool_choice`、
//!   扩展思考 `thinking`、提示缓存 `cache_control`；
//! - 响应：`message_start` / `content_block_*` / `message_delta` / `message_stop`
//!   等 SSE 事件 → 统一 [`ModelEvent`]。
//!
//! 暂不搬运的 pi 高级分支（依赖外层能力 / 鉴权，不属于消息翻译主干）：
//! OAuth 的 Claude Code 身份伪装、adaptive thinking effort 标记消息、native tool
//! 热更新块、fallback 模型、严格工具 sampling。它们应在鉴权与模型能力目录就位后，
//! 经 compat 开关与独立端口接入，而不是在这里写死。

use std::collections::BTreeMap;

use serde_json::{json, Value};

use crate::types::{
    CacheRetention, DoneReason, ErrorCode, ErrorTerm, ModelError, ModelEvent, ModelRequest, Msg,
    ThinkingLevel, ToolCall, ToolChoice, Usage,
};

/// Anthropic 端点的能力差异开关（对应 pi `getAnthropicCompat` 的一小部分）。
#[derive(Debug, Clone, Default)]
pub struct AnthropicCompat {
    /// 是否支持 1 小时缓存 TTL（`cache_control.ttl = "1h"`）。
    /// 旧端点 / 部分 Anthropic 兼容网关只认默认 5 分钟，默认不发 `ttl` 以免 400。
    pub supports_long_cache_ttl: bool,
    /// 新 adaptive-thinking 模型：发 `thinking.type="adaptive"` + `output_config.effort`，
    /// 而不是旧的固定 `budget_tokens`（对应 pi `model.compat.forceAdaptiveThinking`）。
    /// 模型能力表未给出该标志前默认 false，由装配层按模型显式开启。
    pub force_adaptive_thinking: bool,
    /// 是否接受 `temperature`（对齐 pi `compat.supportsTemperature ?? true`）。
    /// `None` 按 pi 默认视为支持；仅明确不支持的模型家族由装配层置 `Some(false)`。
    /// 扩展思考开启时无论此值如何都不发温度（见 [`super::sampling::apply_anthropic`]）。
    pub supports_temperature: Option<bool>,
}

/// 思考预算与回答共享 `max_tokens` 时，始终给回答留出的下限（pi `MIN_ANSWER_TOKENS`）。
const MIN_ANSWER_TOKENS: u32 = 1024;

/// pi `DEFAULT_THINKING_BUDGETS`：旧 budget 型模型各档的思考 token 预算。
/// `xhigh`/`max` 在 budget 线上没有更大值，按 pi `clampReasoning` 归到 high。
fn thinking_budget_for(level: ThinkingLevel) -> u32 {
    match level {
        ThinkingLevel::Off => 0,
        ThinkingLevel::Minimal => 1024,
        ThinkingLevel::Low => 2048,
        ThinkingLevel::Medium => 8192,
        ThinkingLevel::High | ThinkingLevel::XHigh | ThinkingLevel::Max => 16384,
    }
}

/// adaptive 线的通用 effort 词表（pi `mapThinkingLevelToEffort` 的兜底分支）。
/// 逐模型 `thinkingLevelMap` 由能力表 [`super::thinking::ThinkingCapability`] 提供并优先。
fn adaptive_effort(
    cap: Option<&super::thinking::ThinkingCapability>,
    level: ThinkingLevel,
) -> Option<String> {
    if let Some(cap) = cap {
        if let Some(wire) = cap.resolve_wire(level) {
            return Some(wire);
        }
    }
    let mapped = match level {
        ThinkingLevel::Off => return None,
        ThinkingLevel::Minimal | ThinkingLevel::Low => "low",
        ThinkingLevel::Medium => "medium",
        ThinkingLevel::High | ThinkingLevel::XHigh | ThinkingLevel::Max => "high",
    };
    Some(mapped.to_string())
}

/// 缓存三词 → Anthropic `cache_control`。
/// - `none`：不打标记（Anthropic 不缓存）；
/// - `short`：默认 ephemeral（5 分钟）；
/// - `long`：ephemeral + 1h，但仅在 [`AnthropicCompat::supports_long_cache_ttl`] 时发 `ttl`，
///   否则退回标准 ephemeral（不编造不支持的字段）。
fn cache_control(retention: Option<CacheRetention>, compat: &AnthropicCompat) -> Option<Value> {
    match retention.unwrap_or(CacheRetention::Short) {
        CacheRetention::None => None,
        CacheRetention::Short => Some(json!({"type": "ephemeral"})),
        CacheRetention::Long if compat.supports_long_cache_ttl => {
            Some(json!({"type": "ephemeral", "ttl": "1h"}))
        }
        CacheRetention::Long => Some(json!({"type": "ephemeral"})),
    }
}

/// 构造 Anthropic Messages 流式请求体。
///
/// `max_output_tokens` 是 Anthropic 必填的输出上限，来自模型能力目录（pi 用
/// `model.maxTokens`）；在模型目录转换落地前由网关构造时显式给定，不在这里臆造全局默认。
pub fn build_request_body(
    model: &str,
    max_output_tokens: u32,
    request: &ModelRequest,
    compat: &AnthropicCompat,
    thinking_cap: Option<&super::thinking::ThinkingCapability>,
) -> Value {
    let cache = cache_control(request.options.cache, compat);

    // Anthropic 只有顶层 system。压缩摘要 / 运行时上下文在投影里本就靠前，
    // 与请求级 system 合并为同一段系统事实（pi 也会把中间 system 折叠到开头）。
    let mut system_parts: Vec<String> = Vec::new();
    if let Some(text) = &request.system {
        if !text.is_empty() {
            system_parts.push(text.clone());
        }
    }

    // messages 是 {role, content: [块...]}；相邻 user 角色（普通文本与 tool_result、
    // 连续多个工具结果）必须合并到同一条 user 消息，否则违反块顺序 / 交替约束。
    let mut messages: Vec<Value> = Vec::new();

    for msg in &request.messages {
        match msg {
            Msg::Summary(text) | Msg::Context(text) => system_parts.push(text.clone()),
            Msg::User(text) => {
                for block in crate::llm::multimodal::anthropic_blocks(text, &[]) {
                    push_user_block(&mut messages, block);
                }
            }
            Msg::UserParts { text, images } => {
                for block in crate::llm::multimodal::anthropic_blocks(text, images) {
                    push_user_block(&mut messages, block);
                }
            }
            Msg::Tool {
                call_id,
                content,
                is_error,
            } => push_user_block(
                &mut messages,
                json!({
                    "type": "tool_result",
                    "tool_use_id": call_id,
                    "content": content,
                    "is_error": is_error,
                }),
            ),
            Msg::Assistant { text, calls, .. } => {
                let mut blocks = Vec::new();
                if let Some(text) = text {
                    if !text.trim().is_empty() {
                        blocks.push(json!({"type": "text", "text": text}));
                    }
                }
                for call in calls {
                    // tool_use.input 必须是 JSON 对象。完整工具调用的参数是合法 JSON；
                    // 残缺 / 被中止的调用不应作为历史 assistant 消息进入投影（恢复层会收口），
                    // 因此解析失败时退化为空对象，而不是把字符串塞进 object 字段。
                    let input: Value =
                        serde_json::from_str(&call.arguments).unwrap_or_else(|_| json!({}));
                    blocks.push(json!({
                        "type": "tool_use",
                        "id": call.id,
                        "name": call.name,
                        "input": input,
                    }));
                }
                if !blocks.is_empty() {
                    messages.push(json!({"role": "assistant", "content": blocks}));
                }
            }
        }
    }

    // 缓存断点：最后一条 user 消息的最后一个块（对齐 pi）。
    if let Some(cc) = &cache {
        if let Some(last_user) = messages
            .iter_mut()
            .rev()
            .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
        {
            if let Some(blocks) = last_user.get_mut("content").and_then(Value::as_array_mut) {
                if let Some(last_block) = blocks.last_mut() {
                    if last_block.is_object() {
                        last_block["cache_control"] = cc.clone();
                    }
                }
            }
        }
    }

    let mut body = json!({
        "model": model,
        "max_tokens": max_output_tokens,
        "stream": true,
        "messages": messages,
    });

    if !system_parts.is_empty() {
        let system_text = system_parts.join("\n\n");
        let mut block = json!({"type": "text", "text": system_text});
        if let Some(cc) = &cache {
            block["cache_control"] = cc.clone();
        }
        body["system"] = json!([block]);
    }

    if !request.tools.is_empty() {
        let tools: Vec<Value> = request
            .tools
            .iter()
            .map(|t| {
                let input_schema: Value = serde_json::from_str(&t.json_schema)
                    .unwrap_or_else(|_| json!({"type": "object"}));
                json!({
                    "name": t.name,
                    "description": t.description,
                    "input_schema": input_schema,
                })
            })
            .collect();
        body["tools"] = json!(tools);
    }

    body["tool_choice"] = match request.options.tool_choice {
        ToolChoice::Auto => json!({"type": "auto"}),
        ToolChoice::None => json!({"type": "none"}),
    };

    if let Some(level) = request.options.thinking {
        match level {
            ThinkingLevel::Off => {
                body["thinking"] = json!({"type": "disabled"});
            }
            _ if compat.force_adaptive_thinking => {
                // 新 adaptive 模型：不发固定预算，由模型自行决定思考量，档位走 output_config.effort。
                body["thinking"] = json!({"type": "adaptive", "display": "summarized"});
                if let Some(effort) = adaptive_effort(thinking_cap, level) {
                    body["output_config"] = json!({"effort": effort});
                }
            }
            _ => {
                // 旧 budget 模型：按档位给预算（pi DEFAULT_THINKING_BUDGETS），并在共享
                // max_tokens 下至少留 1024 给回答。Anthropic 还要求 budget >= 1024 且
                // 严格小于 max_tokens；空间不足时宁可不发思考字段，避免直接 400。
                let room = max_output_tokens.saturating_sub(MIN_ANSWER_TOKENS);
                let budget = thinking_budget_for(level).min(room);
                if budget >= MIN_ANSWER_TOKENS {
                    body["thinking"] = json!({"type": "enabled", "budget_tokens": budget, "display": "summarized"});
                }
            }
        }
    }

    // 温度门控：扩展思考请求与温度互斥；compat 显式不支持时也不发（pi 同条件）。
    let thinking_enabled = matches!(
        request.options.thinking,
        Some(level) if !matches!(level, ThinkingLevel::Off)
    );
    super::sampling::apply_anthropic(
        &mut body,
        request.options.temperature,
        thinking_enabled,
        compat.supports_temperature.unwrap_or(true),
    );

    body
}

/// 向 `messages` 追加一个 user 内容块；若末条已是 user（数组内容）则合并。
fn push_user_block(messages: &mut Vec<Value>, block: Value) {
    if let Some(last) = messages.last_mut() {
        if last.get("role").and_then(Value::as_str) == Some("user") {
            if let Some(content) = last.get_mut("content").and_then(Value::as_array_mut) {
                content.push(block);
                return;
            }
        }
    }
    messages.push(json!({"role": "user", "content": [block]}));
}

#[derive(Default)]
struct Block {
    kind: BlockKind,
    buffer: String,
    id: String,
    name: String,
}

#[derive(Default, PartialEq, Eq)]
enum BlockKind {
    #[default]
    Text,
    Thinking,
    Tool,
}

/// Anthropic 流式事件翻译器。Anthropic 的每个 data JSON 自带 `type`，
/// 因此不依赖 SSE 的 `event:` 行。块 index 直接复用厂商的 `index`。
#[derive(Default)]
pub struct AnthropicStreamTranslator {
    blocks: BTreeMap<u32, Block>,
    usage: Option<Usage>,
    stop_reason: Option<DoneReason>,
    terminal: bool,
}

impl AnthropicStreamTranslator {
    pub fn new() -> Self {
        Self::default()
    }

    /// 处理一个已解析的 Anthropic 事件 JSON，返回 0..n 个统一事件。
    pub fn accept(&mut self, event: &Value) -> Vec<ModelEvent> {
        let mut out = Vec::new();
        let kind = event.get("type").and_then(Value::as_str).unwrap_or("");

        match kind {
            "message_start" => {
                out.push(ModelEvent::Start);
                if let Some(message) = event.get("message") {
                    self.usage = Some(parse_usage(
                        &message.get("usage").cloned().unwrap_or(Value::Null),
                    ));
                }
            }
            "content_block_start" => {
                let Some(index) = event.get("index").and_then(Value::as_u64) else {
                    return out;
                };
                let index = index as u32;
                let content_block = event.get("content_block").cloned().unwrap_or(Value::Null);
                let block_type = content_block
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let mut block = Block::default();
                match block_type {
                    "thinking" => {
                        block.kind = BlockKind::Thinking;
                        out.push(ModelEvent::ThinkingStart { index });
                    }
                    "tool_use" => {
                        block.kind = BlockKind::Tool;
                        block.id = content_block
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        block.name = content_block
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        out.push(ModelEvent::ToolCallStart {
                            index,
                            id: Some(block.id.clone()),
                            name: Some(block.name.clone()),
                        });
                    }
                    // "text" 及其它未知块按文本处理，避免丢内容。
                    _ => {
                        block.kind = BlockKind::Text;
                        out.push(ModelEvent::TextStart { index });
                    }
                }
                self.blocks.insert(index, block);
            }
            "content_block_delta" => {
                let Some(index) = event.get("index").and_then(Value::as_u64) else {
                    return out;
                };
                let index = index as u32;
                let Some(delta) = event.get("delta") else {
                    return out;
                };
                let delta_type = delta.get("type").and_then(Value::as_str).unwrap_or("");
                let Some(block) = self.blocks.get_mut(&index) else {
                    return out;
                };
                match delta_type {
                    "text_delta" => {
                        if let Some(piece) = delta.get("text").and_then(Value::as_str) {
                            block.buffer.push_str(piece);
                            out.push(ModelEvent::TextDelta {
                                index,
                                delta: piece.to_string(),
                            });
                        }
                    }
                    "thinking_delta" => {
                        if let Some(piece) = delta.get("thinking").and_then(Value::as_str) {
                            block.buffer.push_str(piece);
                            out.push(ModelEvent::ThinkingDelta {
                                index,
                                delta: piece.to_string(),
                            });
                        }
                    }
                    "input_json_delta" => {
                        if let Some(piece) = delta.get("partial_json").and_then(Value::as_str) {
                            block.buffer.push_str(piece);
                            out.push(ModelEvent::ToolCallDelta {
                                index,
                                arguments_delta: piece.to_string(),
                            });
                        }
                    }
                    _ => {}
                }
            }
            "content_block_stop" => {
                let Some(index) = event.get("index").and_then(Value::as_u64) else {
                    return out;
                };
                let index = index as u32;
                if let Some(block) = self.blocks.remove(&index) {
                    match block.kind {
                        BlockKind::Text => out.push(ModelEvent::TextEnd {
                            index,
                            content: block.buffer,
                        }),
                        BlockKind::Thinking => out.push(ModelEvent::ThinkingEnd {
                            index,
                            content: block.buffer,
                        }),
                        BlockKind::Tool => out.push(ModelEvent::ToolCallEnd {
                            index,
                            call: ToolCall {
                                id: block.id,
                                name: block.name,
                                arguments: block.buffer,
                                thought_signature: None,
                            },
                        }),
                    }
                }
            }
            "message_delta" => {
                if let Some(reason) = event.pointer("/delta/stop_reason").and_then(Value::as_str) {
                    self.stop_reason = Some(map_stop_reason(reason));
                }
                if let Some(usage) = event.get("usage") {
                    let mut merged = self.usage.take().unwrap_or_default();
                    let parsed = parse_usage(usage);
                    // output_tokens 在 message_delta 给出；输入 / 缓存若此处缺省则保留首帧值。
                    if parsed.output_tokens > 0 {
                        merged.output_tokens = parsed.output_tokens;
                    }
                    if parsed.cache_read_tokens.is_some() {
                        merged.cache_read_tokens = parsed.cache_read_tokens;
                    }
                    if parsed.cache_write_tokens.is_some() {
                        merged.cache_write_tokens = parsed.cache_write_tokens;
                    }
                    if parsed.reasoning_tokens.is_some() {
                        merged.reasoning_tokens = parsed.reasoning_tokens;
                    }
                    self.usage = Some(merged);
                }
            }
            "message_stop" => {
                if !self.terminal {
                    self.terminal = true;
                    out.push(ModelEvent::Done {
                        reason: self.stop_reason.unwrap_or(DoneReason::Stop),
                        usage: self.usage.take(),
                        replay: vec![],
                    });
                }
            }
            "error" => {
                self.terminal = true;
                let message = event
                    .pointer("/error/message")
                    .and_then(Value::as_str)
                    .unwrap_or("Anthropic 流返回错误")
                    .to_string();
                let error = event.get("error");
                let code = error
                    .and_then(|error| {
                        super::driver::classify_provider_stream_error(error, &message)
                    })
                    .or_else(|| {
                        error
                            .and_then(|error| error.get("type"))
                            .and_then(Value::as_str)
                            .map(error_code)
                    })
                    .unwrap_or(ErrorCode::Server);
                out.push(ModelEvent::Error {
                    term: ErrorTerm::Error,
                    error: ModelError::new(code, message),
                });
            }
            // ping / message_start 之外的生命周期事件（如 content_block 其它变体）忽略。
            _ => {}
        }

        out
    }
}

impl crate::llm::driver::FrameDecoder for AnthropicStreamTranslator {
    fn feed(&mut self, payload: &str) -> Vec<ModelEvent> {
        match serde_json::from_str::<Value>(payload) {
            Ok(event) => self.accept(&event),
            Err(_) => {
                self.terminal = true;
                vec![ModelEvent::Error {
                    term: ErrorTerm::Error,
                    error: ModelError::new(
                        ErrorCode::Server,
                        "无法解析 Anthropic 返回的 SSE 数据帧",
                    ),
                }]
            }
        }
    }

    /// 连接关闭但未收到 `message_stop`：有内容按中断，全空按空响应。
    fn finish(&mut self) -> Vec<ModelEvent> {
        if self.terminal {
            return Vec::new();
        }
        self.terminal = true;
        let had_content =
            !self.blocks.is_empty() || self.usage.is_some() || self.stop_reason.is_some();
        let (code, message) = if had_content {
            (ErrorCode::Server, "Anthropic 流在 message_stop 前中断")
        } else {
            (ErrorCode::EmptyResponse, "Anthropic 未返回任何内容")
        };
        vec![ModelEvent::Error {
            term: ErrorTerm::Error,
            error: ModelError::new(code, message),
        }]
    }
}

/// Anthropic `stop_reason` → 统一结束原因。
fn map_stop_reason(reason: &str) -> DoneReason {
    match reason {
        "max_tokens" => DoneReason::Length,
        "tool_use" => DoneReason::ToolUse,
        // "end_turn" | "stop_sequence" | 未知：按正常说完收口。
        _ => DoneReason::Stop,
    }
}

/// Anthropic 错误类型 → 内核错误码。
fn error_code(error_type: &str) -> ErrorCode {
    match error_type {
        "authentication_error" | "permission_error" => ErrorCode::Auth,
        "rate_limit_error" => ErrorCode::RateLimit,
        "overloaded_error" => ErrorCode::Overloaded,
        "invalid_request_error" => ErrorCode::InvalidRequest,
        "not_found_error" => ErrorCode::InvalidRequest,
        _ => ErrorCode::Server,
    }
}

fn parse_usage(u: &Value) -> Usage {
    let num = |keys: &[&str]| -> u64 {
        keys.iter()
            .find_map(|k| u.get(*k).and_then(Value::as_u64))
            .unwrap_or(0)
    };
    Usage {
        input_tokens: num(&["input_tokens"]),
        output_tokens: num(&["output_tokens"]),
        // Anthropic 把缓存读 / 写分别计数；写缓存对应 cache_creation_input_tokens。
        cache_read_tokens: u.get("cache_read_input_tokens").and_then(Value::as_u64),
        cache_write_tokens: u.get("cache_creation_input_tokens").and_then(Value::as_u64),
        reasoning_tokens: u
            .pointer("/output_tokens_details/thinking_tokens")
            .and_then(Value::as_u64),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::driver::FrameDecoder;
    use crate::types::{CallOptions, ToolSpec};

    fn request() -> ModelRequest {
        ModelRequest {
            system: Some("系统".into()),
            messages: vec![
                Msg::Summary("摘要".into()),
                Msg::User("调用工具".into()),
                Msg::Assistant {
                    text: None,
                    calls: vec![ToolCall {
                        id: "t1".into(),
                        name: "count".into(),
                        arguments: r#"{"line":3}"#.into(),
                        thought_signature: None,
                    }],
                    reasoning: vec![],
                },
                Msg::Tool {
                    call_id: "t1".into(),
                    is_error: false,
                    content: "3".into(),
                },
                Msg::Tool {
                    call_id: "t2".into(),
                    is_error: true,
                    content: "失败".into(),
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
    fn request_maps_system_tool_blocks_and_merges_results() {
        let body = build_request_body(
            "claude",
            8192,
            &request(),
            &AnthropicCompat::default(),
            None,
        );

        let system = body["system"].as_array().unwrap();
        assert_eq!(system[0]["type"], "text");
        assert!(system[0]["text"].as_str().unwrap().contains("系统"));
        assert!(system[0]["text"].as_str().unwrap().contains("摘要"));

        let msgs = body["messages"].as_array().unwrap();
        // user("调用工具") 与后面的 tool_result 不相邻（中间有 assistant），不合并；
        // 两个连续 tool_result 合并为同一条 user。
        assert_eq!(msgs[0]["role"], "user");
        assert_eq!(msgs[0]["content"][0]["type"], "text");

        let assistant = &msgs[1];
        assert_eq!(assistant["role"], "assistant");
        assert_eq!(assistant["content"][0]["type"], "tool_use");
        assert_eq!(assistant["content"][0]["input"]["line"], 3);

        let tool_user = &msgs[2];
        assert_eq!(tool_user["role"], "user");
        let blocks = tool_user["content"].as_array().unwrap();
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[0]["type"], "tool_result");
        assert_eq!(blocks[0]["tool_use_id"], "t1");
        assert_eq!(blocks[1]["is_error"], true);

        assert_eq!(body["max_tokens"], 8192);
        assert_eq!(body["stream"], true);
        assert_eq!(body["tools"][0]["input_schema"]["type"], "object");
        assert_eq!(body["tool_choice"]["type"], "auto");
    }

    #[test]
    fn cache_breakpoint_on_system_and_last_user_block() {
        let body = build_request_body(
            "claude",
            8192,
            &request(),
            &AnthropicCompat::default(),
            None,
        );
        assert_eq!(body["system"][0]["cache_control"]["type"], "ephemeral");
        let last_user = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .unwrap();
        let last_block = last_user["content"].as_array().unwrap().last().unwrap();
        assert_eq!(last_block["cache_control"]["type"], "ephemeral");

        // none：不打缓存标记。
        let mut req = request();
        req.options.cache = Some(CacheRetention::None);
        let none_body = build_request_body("c", 8192, &req, &AnthropicCompat::default(), None);
        assert!(none_body["system"][0].get("cache_control").is_none());

        // long 默认不发 1h ttl；compat 开启后才发。
        req.options.cache = Some(CacheRetention::Long);
        let long_default = build_request_body("c", 8192, &req, &AnthropicCompat::default(), None);
        assert!(long_default["system"][0]["cache_control"]
            .get("ttl")
            .is_none());
        let long_1h = build_request_body(
            "c",
            8192,
            &req,
            &AnthropicCompat {
                supports_long_cache_ttl: true,
                ..Default::default()
            },
            None,
        );
        assert_eq!(long_1h["system"][0]["cache_control"]["ttl"], "1h");
    }

    #[test]
    fn thinking_budget_levels_follow_pi_defaults() {
        let mut req = request();

        // 上限充足时按档位给预算：minimal 1024 / high 16384。
        req.options.thinking = Some(ThinkingLevel::Minimal);
        let minimal = build_request_body("c", 64_000, &req, &AnthropicCompat::default(), None);
        assert_eq!(minimal["thinking"]["type"], "enabled");
        assert_eq!(minimal["thinking"]["budget_tokens"], 1024);

        req.options.thinking = Some(ThinkingLevel::High);
        let high = build_request_body("c", 64_000, &req, &AnthropicCompat::default(), None);
        assert_eq!(high["thinking"]["budget_tokens"], 16384);

        // 共享上限时至少给回答留 1024：8192 - 1024 = 7168。
        let squeezed = build_request_body("c", 8192, &req, &AnthropicCompat::default(), None);
        assert_eq!(squeezed["thinking"]["budget_tokens"], 7168);

        // 空间不足以容纳最小预算时不发 thinking，避免 Anthropic 400。
        let tiny = build_request_body("c", 1500, &req, &AnthropicCompat::default(), None);
        assert!(tiny.get("thinking").is_none());

        req.options.thinking = Some(ThinkingLevel::Off);
        let off = build_request_body("c", 8192, &req, &AnthropicCompat::default(), None);
        assert_eq!(off["thinking"]["type"], "disabled");
    }

    #[test]
    fn adaptive_thinking_emits_effort_instead_of_budget() {
        let mut req = request();
        req.options.thinking = Some(ThinkingLevel::XHigh);
        let compat = AnthropicCompat {
            force_adaptive_thinking: true,
            ..Default::default()
        };
        let body = build_request_body("c", 64_000, &req, &compat, None);
        assert_eq!(body["thinking"]["type"], "adaptive");
        assert!(body["thinking"].get("budget_tokens").is_none());
        // xhigh 在通用 effort 兜底里归 high。
        assert_eq!(body["output_config"]["effort"], "high");
    }

    #[test]
    fn text_stream_lifecycle_usage_and_done() {
        let mut t = AnthropicStreamTranslator::new();
        let frames = [
            json!({"type":"message_start","message":{"usage":{
                "input_tokens":10,"cache_read_input_tokens":4}}}),
            json!({"type":"content_block_start","index":0,
                "content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,
                "delta":{"type":"text_delta","text":"你"}}),
            json!({"type":"content_block_delta","index":0,
                "delta":{"type":"text_delta","text":"好"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},
                "usage":{"output_tokens":3}}),
            json!({"type":"message_stop"}),
        ];

        let mut all = Vec::new();
        for f in &frames {
            all.extend(t.accept(f));
        }

        assert!(matches!(all[0], ModelEvent::Start));
        assert!(all
            .iter()
            .any(|e| matches!(e, ModelEvent::TextEnd { content, .. } if content == "你好")));
        let done = all.last().unwrap();
        match done {
            ModelEvent::Done { reason, usage, .. } => {
                assert_eq!(*reason, DoneReason::Stop);
                let u = usage.as_ref().unwrap();
                assert_eq!(u.input_tokens, 10);
                assert_eq!(u.output_tokens, 3);
                assert_eq!(u.cache_read_tokens, Some(4));
            }
            other => panic!("期望 Done，实际 {other:?}"),
        }
        // message_stop 幂等：finish 不再补错误。
        assert!(t.finish().is_empty());
    }

    #[test]
    fn tool_input_fragments_and_stop_reason() {
        let mut t = AnthropicStreamTranslator::new();
        t.accept(&json!({"type":"message_start","message":{"usage":{}}}));
        t.accept(&json!({"type":"content_block_start","index":0,
            "content_block":{"type":"tool_use","id":"t9","name":"run"}}));
        t.accept(&json!({"type":"content_block_delta","index":0,
            "delta":{"type":"input_json_delta","partial_json":"{\"a\":"}}));
        t.accept(&json!({"type":"content_block_delta","index":0,
            "delta":{"type":"input_json_delta","partial_json":"1}"}}));
        let stop = t.accept(&json!({"type":"content_block_stop","index":0}));
        let end = stop
            .iter()
            .find_map(|e| match e {
                ModelEvent::ToolCallEnd { call, .. } => Some(call),
                _ => None,
            })
            .unwrap();
        assert_eq!(end.id, "t9");
        assert_eq!(end.name, "run");
        assert_eq!(end.arguments, r#"{"a":1}"#);

        t.accept(&json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{}}));
        let done = t.accept(&json!({"type":"message_stop"}));
        assert!(done.iter().any(|e| matches!(
            e,
            ModelEvent::Done {
                reason: DoneReason::ToolUse,
                ..
            }
        )));
    }

    #[test]
    fn error_event_maps_auth_and_context_overflow_and_is_terminal() {
        for (error_type, message, expected) in [
            ("authentication_error", "bad key", ErrorCode::Auth),
            (
                "invalid_request_error",
                "prompt is too long: 213462 tokens > 200000 maximum",
                ErrorCode::ContextTooLong,
            ),
            (
                "rate_limit_error",
                "ThrottlingException: Too many tokens, please wait before trying again.",
                ErrorCode::RateLimit,
            ),
        ] {
            let mut t = AnthropicStreamTranslator::new();
            let events = t.accept(&json!({"type":"error","error":{
                "type": error_type, "message": message}}));
            match &events[0] {
                ModelEvent::Error { error, .. } => assert_eq!(error.code, expected),
                other => panic!("期望 Error，实际 {other:?}"),
            }
            assert!(t.finish().is_empty());
        }
    }

    #[test]
    fn early_close_without_stop_is_error() {
        let mut t = AnthropicStreamTranslator::new();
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
}
