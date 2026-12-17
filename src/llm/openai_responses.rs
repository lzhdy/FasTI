//! OpenAI Responses API 翻译员（pi `openai-responses` / `openai-responses-shared`）。
//!
//! 与 Chat Completions 的差别（照 pi）：
//! - 端点是 `POST {base}/responses`，请求体用 `input` 条目数组而非 `messages`，且固定
//!   `stream:true`、`store:false`（无状态多轮，历史由调用方重放）；
//! - 流式事件是带 `type` 的语义事件（`response.output_text.delta`、
//!   `response.function_call_arguments.delta`、`response.completed` …），按
//!   `output_index` 对应每个输出条目，而不是 choices 下标；
//! - usage 的 input 要减去缓存读 / 缓存写，缓存写在 `input_tokens_details.cache_write_tokens`；
//! - 结束状态看 `response.status`，`incomplete_details.reason == max_output_tokens` 才是长度截断。
//!
//! 已支持 reasoning 加密签名的持久化与后续轮回放（含终态 output 按 id 补抓）；
//! custom grammar 工具 / configuration_update 尚未移植，按显式不支持处理，不伪造字段。
//! 标准文本 / 思考文本 / function call / function_call_output 支持。

use std::collections::HashMap;

use serde_json::{json, Value};

use crate::types::{
    DoneReason, ErrorCode, ErrorTerm, ModelError, ModelEvent, ModelRequest, Msg, ThinkingLevel,
    ToolCall, ToolChoice, Usage,
};

/// Responses 线的能力开关；默认保守，不发未经模型 / 端点确认的字段。
#[derive(Debug, Clone, Default)]
pub struct ResponsesCompat {
    /// 是否发送 `reasoning`（思考强度 + summary）。OpenAI 官方 / xAI 等支持，兼容代理未必。
    pub request_reasoning: bool,
    /// 是否支持长缓存保留（pi `supportsLongCacheRetention`；Responses 官方默认 true，
    /// 但第三方兼容端点需显式开启）。
    pub supports_long_cache_retention: bool,
    /// 是否使用显式缓存模式 `prompt_cache_options`（pi `supportsExplicitPromptCacheMode`，
    /// 仅对有缓存写入定价的模型开启）。开启后长缓存走 `{ttl:"30m"}` 而非 `prompt_cache_retention`。
    pub supports_explicit_prompt_cache_mode: bool,
}

/// `prompt_cache_retention`：long + 支持长保留 + **未**启用显式模式时发 `"24h"`
/// （pi `getPromptCacheRetention`）。
fn prompt_cache_retention(
    compat: &ResponsesCompat,
    retention: crate::types::CacheRetention,
) -> Option<&'static str> {
    if retention == crate::types::CacheRetention::Long
        && compat.supports_long_cache_retention
        && !compat.supports_explicit_prompt_cache_mode
    {
        Some("24h")
    } else {
        None
    }
}

/// `prompt_cache_options`（pi `getPromptCacheOptions`）：
/// - 显式 `none` 缓存：`{mode:"explicit"}`，告诉服务端不要自动缓存；
/// - `long` 且支持长保留：`{ttl:"30m"}`；
/// - 其余（默认 short）不发。未开启显式模式整体返回 `None`。
fn prompt_cache_options(
    compat: &ResponsesCompat,
    retention: crate::types::CacheRetention,
) -> Option<Value> {
    if !compat.supports_explicit_prompt_cache_mode {
        return None;
    }
    match retention {
        crate::types::CacheRetention::None => Some(json!({"mode": "explicit"})),
        crate::types::CacheRetention::Long if compat.supports_long_cache_retention => {
            Some(json!({"ttl": "30m"}))
        }
        _ => None,
    }
}

/// 统一思考档 → Responses `reasoning.effort` 词表。
///
/// Responses 通用能力只到 `high`；`xhigh/max` 按 pi 就近规则先向上（无）再向下归到 `high`。
/// 逐模型能力表接入后，这里改为使用该模型的 [`super::thinking::ThinkingCapability`]。
pub fn reasoning_effort(level: ThinkingLevel) -> Option<&'static str> {
    use super::thinking::{wire_name, ThinkingCapability};
    if matches!(level, ThinkingLevel::Off) {
        return None;
    }
    let chosen = ThinkingCapability::continuous_named(ThinkingLevel::High).clamp(level);
    (!matches!(chosen, ThinkingLevel::Off)).then(|| wire_name(chosen))
}

/// 选 effort 线值：有逐模型能力表时按表就近回退，否则用 Responses 通用上限的默认映射。
pub fn resolve_effort(
    cap: Option<&super::thinking::ThinkingCapability>,
    level: ThinkingLevel,
) -> Option<String> {
    match cap {
        Some(cap) => cap.resolve_wire(level),
        None => reasoning_effort(level).map(str::to_string),
    }
}

/// Responses 对 call_id 字符集有限制：非法字符替换为 `_`，截断 64，去掉尾部下划线。
/// assistant 的 function_call.call_id 与 function_call_output.call_id 必须用同一结果。
pub fn normalize_call_id(id: &str) -> String {
    let mut out: String = id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .take(64)
        .collect();
    while out.ends_with('_') {
        out.pop();
    }
    if out.is_empty() {
        "call".to_string()
    } else {
        out
    }
}

/// 构造 `/responses` 流式请求体。
pub fn build_request_body(
    model: &str,
    request: &ModelRequest,
    compat: &ResponsesCompat,
    thinking: Option<&super::thinking::ThinkingCapability>,
) -> Value {
    let mut input: Vec<Value> = Vec::new();

    if let Some(system) = &request.system {
        if !system.is_empty() {
            input.push(system_message(system));
        }
    }

    for (message_index, msg) in request.messages.iter().enumerate() {
        match msg {
            Msg::Summary(text) | Msg::Context(text) => input.push(system_message(text)),
            Msg::User(text) => {
                input.push(crate::llm::multimodal::responses_user_message(text, &[]))
            }
            Msg::UserParts { text, images } => {
                input.push(crate::llm::multimodal::responses_user_message(text, images))
            }
            Msg::Assistant {
                text,
                calls,
                reasoning,
                ..
            } => {
                // 加密 reasoning item 必须排在本轮可见文本 / function_call 之前，
                // 与服务端 output 顺序一致；仅在声明支持 reasoning 的连接上回放。
                if compat.request_reasoning {
                    for block in reasoning {
                        if block.kind != OPENAI_REASONING_KIND {
                            continue;
                        }
                        let Some(enc) = block
                            .payload
                            .get("encrypted_content")
                            .and_then(Value::as_str)
                        else {
                            continue;
                        };
                        let mut item = json!({
                            "type": "reasoning",
                            "encrypted_content": enc,
                        });
                        if let Some(id) = block
                            .payload
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                        {
                            item["id"] = json!(id);
                        }
                        if let Some(summary) = block.payload.get("summary").filter(|v| v.is_array())
                        {
                            item["summary"] = summary.clone();
                        }
                        input.push(item);
                    }
                }
                if let Some(text) = text {
                    if !text.is_empty() {
                        let mut message = json!({
                            "type": "message",
                            "role": "assistant",
                            "id": format!("msg_fasti_{message_index}"),
                            "status": "completed",
                            "content": [{"type": "output_text", "text": text, "annotations": []}],
                        });
                        if let Some(replay) = single_text_message_replay(reasoning) {
                            if let Some(id) = replay
                                .get("id")
                                .and_then(Value::as_str)
                                .filter(|id| !id.is_empty() && id.len() <= 64)
                            {
                                message["id"] = json!(id);
                                if let Some(phase) = replay
                                    .get("phase")
                                    .and_then(Value::as_str)
                                    .filter(|phase| matches!(*phase, "commentary" | "final_answer"))
                                {
                                    message["phase"] = json!(phase);
                                }
                            }
                        }
                        input.push(message);
                    }
                }
                for call in calls {
                    let mut item = json!({
                        "type": "function_call",
                        "call_id": normalize_call_id(&call.id),
                        "name": call.name,
                        "arguments": call.arguments,
                        "status": "completed",
                    });
                    if let Some(id) = function_call_item_id(reasoning, &call.id, model) {
                        item["id"] = json!(id);
                    }
                    input.push(item);
                }
            }
            Msg::Tool {
                call_id, content, ..
            } => {
                let output = if content.trim().is_empty() {
                    "(no tool output)"
                } else {
                    content.as_str()
                };
                input.push(json!({
                    "type": "function_call_output",
                    "call_id": normalize_call_id(call_id),
                    "output": output,
                }));
            }
        }
    }

    let mut body = json!({
        "model": model,
        "input": input,
        "stream": true,
        // 无状态：不把服务端会话存下来，多轮历史完全由上面的 input 重放。
        "store": false,
    });

    if compat.request_reasoning {
        // store:false 时必须显式索取加密 reasoning，后续轮才能作为 reasoning item 回放。
        body["include"] = json!(["reasoning.encrypted_content"]);
    }

    if !request.tools.is_empty() {
        let tools: Vec<Value> = request
            .tools
            .iter()
            .map(|t| {
                let parameters: Value = serde_json::from_str(&t.json_schema)
                    .unwrap_or_else(|_| json!({"type": "object"}));
                // Responses 的 function 工具是扁平结构（没有 chat completions 的 function 嵌套）。
                json!({
                    "type": "function",
                    "name": t.name,
                    "description": t.description,
                    "parameters": parameters,
                })
            })
            .collect();
        body["tools"] = json!(tools);
        body["tool_choice"] = match request.options.tool_choice {
            ToolChoice::Auto => json!("auto"),
            ToolChoice::None => json!("none"),
        };
    }

    if compat.request_reasoning {
        if let Some(level) = request.options.thinking {
            if let Some(effort) = resolve_effort(thinking, level) {
                body["reasoning"] = json!({"effort": effort, "summary": "auto"});
            }
        }
    }

    if let Some(key) = super::openai_compat::prompt_cache_key(
        request.options.cache,
        request.options.session_id.as_deref(),
    ) {
        body["prompt_cache_key"] = json!(key);
    }

    // pi 默认缓存策略为 short（env PI_CACHE_RETENTION=long 由外层解析后显式传入，这里不读环境）。
    let retention = request
        .options
        .cache
        .unwrap_or(crate::types::CacheRetention::Short);
    if let Some(value) = prompt_cache_retention(compat, retention) {
        body["prompt_cache_retention"] = json!(value);
    }
    if let Some(options) = prompt_cache_options(compat, retention) {
        body["prompt_cache_options"] = options;
    }

    super::sampling::apply_openai_top_level(&mut body, &request.options);

    body
}

fn system_message(text: &str) -> Value {
    json!({
        "type": "message",
        "role": "system",
        "content": [{"type": "input_text", "text": text}],
    })
}

/// 一个 `Msg::Assistant` 目前只有一段可见文本；只有对应唯一的服务端 message
/// item 时才复用其 ID，多个 message item 时避免把 ID 绑到错误文本。
fn single_text_message_replay(blocks: &[crate::types::ReasoningBlock]) -> Option<&Value> {
    let mut messages = blocks
        .iter()
        .filter(|block| block.kind == OPENAI_MESSAGE_KIND);
    let first = messages.next()?;
    if messages.next().is_some() {
        return None;
    }
    Some(&first.payload)
}

/// 工具条目 ID 与执行层 call_id 分开保存。只有同一 call_id 的元数据唯一、
/// 且 ID 形似本协议的 function_call item 时才回填；歧义或跨类型 ID 一律省略。
fn function_call_item_id<'a>(
    blocks: &'a [crate::types::ReasoningBlock],
    call_id: &str,
    model: &str,
) -> Option<&'a str> {
    let mut matches = blocks.iter().filter(|block| {
        block.kind == OPENAI_FUNCTION_CALL_KIND
            && block.payload.get("call_id").and_then(Value::as_str) == Some(call_id)
    });
    let first = matches.next()?;
    if matches.next().is_some() {
        return None;
    }
    if first.payload.get("model").and_then(Value::as_str) != Some(model) {
        return None;
    }
    first
        .payload
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| id.starts_with("fc_") && !id.is_empty() && id.len() <= 64)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotKind {
    Text,
    Thinking,
    Tool,
}

#[derive(Default)]
struct Slot {
    kind: Option<SlotKind>,
    started: bool,
    ended: bool,
    id: String,
    /// 事件里的 `call_id`；单独用于身份一致性检查，不用 `fc_*` item id 冒充。
    call_id: String,
    /// Responses 条目的 `fc_*` item id，与执行期 `call_id` 分开保存。
    provider_item_id: String,
    /// 同一 output_index 出现多个 item / call 身份时，继续拼接会把不同调用混在一起。
    identity_conflict: bool,
    name: String,
    text: String,
    arguments: String,
}

impl Slot {
    fn bind_identity(current: &mut String, incoming: &str) -> bool {
        if incoming.is_empty() {
            return false;
        }
        if current.is_empty() {
            *current = incoming.to_string();
            false
        } else {
            current != incoming
        }
    }

    fn observe_tool_ids(&mut self, provider_item_id: &str, call_id: &str) {
        let item_conflict = Self::bind_identity(&mut self.provider_item_id, provider_item_id);
        let call_conflict = Self::bind_identity(&mut self.call_id, call_id);
        self.identity_conflict |= item_conflict || call_conflict;
    }
}

/// Responses SSE 事件 → 统一 12 事件的有状态翻译器。
#[derive(Default)]
pub struct ResponsesTranslator {
    /// 本轮响应所属模型；回放 function_call item id 时据此避免跨模型复用。
    model: Option<String>,
    slots: HashMap<u32, Slot>,
    usage: Option<Usage>,
    finish_reason: Option<DoneReason>,
    /// 已收到 `response.completed/incomplete` 终态（Done 延迟到连接关闭 / finish）。
    response_terminal: bool,
    /// 已发流内 error 终态。
    error_sent: bool,
    /// `finish` 幂等。
    terminal: bool,
    /// 已结束的工具块数量（用于 toolUse 完整性校验）。
    tool_ended: u32,
    /// 已结束 output item 的厂商回放数据。reasoning 可暂时缺少加密内容，供终态
    /// `response.output` 按 id 补抓；文本 message 保存服务端 item id / phase。
    output_replay: Vec<crate::types::ReasoningBlock>,
}

/// 厂商回放块 kind：payload 为需在后续轮原样放回 `input` 的 Responses reasoning item
/// （至少含 `encrypted_content`，可带 `id` / `summary`）。
pub(crate) const OPENAI_REASONING_KIND: &str = "openai-response-reasoning";
/// 文本 message 的服务端 item id / phase；与加密 reasoning 共用既有 replay 账本通道。
pub(crate) const OPENAI_MESSAGE_KIND: &str = "openai-response-message";
/// function_call 的服务端 item id；payload 同时保存执行层 call_id 用于精确配对。
pub(crate) const OPENAI_FUNCTION_CALL_KIND: &str = "openai-response-function-call";

impl ResponsesTranslator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    fn error_event(code: ErrorCode, message: String) -> ModelEvent {
        ModelEvent::Error {
            term: ErrorTerm::Error,
            error: ModelError::new(code, message),
        }
    }

    fn slot(&mut self, index: u32) -> &mut Slot {
        self.slots.entry(index).or_default()
    }

    fn start_if_needed(slot: &mut Slot, index: u32, events: &mut Vec<ModelEvent>) {
        if slot.started {
            return;
        }
        slot.started = true;
        match slot.kind {
            Some(SlotKind::Text) => events.push(ModelEvent::TextStart { index }),
            Some(SlotKind::Thinking) => events.push(ModelEvent::ThinkingStart { index }),
            Some(SlotKind::Tool) => events.push(ModelEvent::ToolCallStart {
                index,
                id: Some(slot.id.clone()).filter(|s| !s.is_empty()),
                name: Some(slot.name.clone()).filter(|s| !s.is_empty()),
            }),
            None => {}
        }
    }

    /// 处理一个已解析事件负载（JSON 自带 `type`）。
    pub fn accept(&mut self, event: &Value) -> Vec<ModelEvent> {
        let mut events = Vec::new();
        let kind = event.get("type").and_then(Value::as_str).unwrap_or("");

        // 错误终态后忽略残余事件，避免已失败的响应继续发出文本或工具增量。
        if self.error_sent {
            return events;
        }

        // 终态后忽略残余增量。
        if self.response_terminal && !matches!(kind, "response.completed" | "response.incomplete") {
            return events;
        }

        match kind {
            "response.output_item.added" => {
                let index = output_index(event);
                let item = event.get("item").unwrap_or(&Value::Null);
                let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
                let slot = self.slot(index);
                match item_type {
                    "message" => slot.kind = Some(SlotKind::Text),
                    "reasoning" => slot.kind = Some(SlotKind::Thinking),
                    "function_call" => {
                        slot.kind = Some(SlotKind::Tool);
                        slot.observe_tool_ids(
                            item.get("id").and_then(Value::as_str).unwrap_or(""),
                            item.get("call_id").and_then(Value::as_str).unwrap_or(""),
                        );
                        slot.id = call_id_of(item);
                        slot.name = item
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        // pi 在 added 即发 toolcall_start。
                        Self::start_if_needed(slot, index, &mut events);
                    }
                    _ => {}
                }
            }

            "response.output_text.delta" | "response.refusal.delta" => {
                let index = output_index(event);
                let delta = event.get("delta").and_then(Value::as_str).unwrap_or("");
                if delta.is_empty() {
                    return events;
                }
                let slot = self.slot(index);
                slot.kind.get_or_insert(SlotKind::Text);
                Self::start_if_needed(slot, index, &mut events);
                slot.text.push_str(delta);
                events.push(ModelEvent::TextDelta {
                    index,
                    delta: delta.to_string(),
                });
            }

            "response.reasoning_text.delta" | "response.reasoning_summary_text.delta" => {
                let index = output_index(event);
                let delta = event.get("delta").and_then(Value::as_str).unwrap_or("");
                if delta.is_empty() {
                    return events;
                }
                let slot = self.slot(index);
                slot.kind.get_or_insert(SlotKind::Thinking);
                Self::start_if_needed(slot, index, &mut events);
                slot.text.push_str(delta);
                events.push(ModelEvent::ThinkingDelta {
                    index,
                    delta: delta.to_string(),
                });
            }

            "response.reasoning_summary_part.done" => {
                let index = output_index(event);
                let slot = self.slot(index);
                if slot.kind != Some(SlotKind::Thinking) {
                    return events;
                }
                Self::start_if_needed(slot, index, &mut events);
                slot.text.push_str("\n\n");
                events.push(ModelEvent::ThinkingDelta {
                    index,
                    delta: "\n\n".to_string(),
                });
            }

            "response.function_call_arguments.delta" => {
                let index = output_index(event);
                let delta = event.get("delta").and_then(Value::as_str).unwrap_or("");
                if delta.is_empty() {
                    return events;
                }
                let slot = self.slot(index);
                slot.kind.get_or_insert(SlotKind::Tool);
                slot.observe_tool_ids(
                    event.get("item_id").and_then(Value::as_str).unwrap_or(""),
                    "",
                );
                Self::start_if_needed(slot, index, &mut events);
                slot.arguments.push_str(delta);
                events.push(ModelEvent::ToolCallDelta {
                    index,
                    arguments_delta: delta.to_string(),
                });
            }

            "response.function_call_arguments.done" => {
                let index = output_index(event);
                let Some(arguments) = event.get("arguments").and_then(Value::as_str) else {
                    return events;
                };
                let slot = self.slot(index);
                if slot.ended {
                    return events;
                }
                slot.kind.get_or_insert(SlotKind::Tool);
                slot.observe_tool_ids(
                    event.get("item_id").and_then(Value::as_str).unwrap_or(""),
                    "",
                );
                Self::start_if_needed(slot, index, &mut events);
                let prefix_len = slot.arguments.len();
                if arguments.starts_with(&slot.arguments) {
                    let missing = arguments[prefix_len..].to_string();
                    slot.arguments.push_str(&missing);
                    if !missing.is_empty() {
                        events.push(ModelEvent::ToolCallDelta {
                            index,
                            arguments_delta: missing,
                        });
                    }
                } else {
                    // 权威全文与已发增量不是前缀关系时，不能再发“追加”帧；
                    // 修正内部原文，最终 ToolCallEnd 仍以 output_item.done 为准。
                    slot.arguments = arguments.to_string();
                }
            }

            "response.output_item.done" => {
                let index = output_index(event);
                let item = event.get("item").cloned().unwrap_or(Value::Null);
                self.finish_item(index, &item, &mut events);
            }

            "response.completed" | "response.incomplete" => {
                let response = event.get("response").cloned().unwrap_or(Value::Null);
                self.backfill_reasoning_signatures(&response);
                if let Some(usage) = parse_usage(&response) {
                    self.usage = Some(usage);
                }
                let status = response.get("status").and_then(Value::as_str).unwrap_or("");
                let incomplete_reason = response
                    .pointer("/incomplete_details/reason")
                    .and_then(Value::as_str);

                let identity_conflict = self
                    .slots
                    .values()
                    .any(|slot| slot.kind == Some(SlotKind::Tool) && slot.identity_conflict);

                if matches!(status, "failed" | "cancelled") {
                    let message = response
                        .pointer("/error/message")
                        .and_then(Value::as_str)
                        .filter(|message| !message.is_empty())
                        .unwrap_or(match status {
                            "failed" => "Response 状态为 failed",
                            _ => "Response 状态为 cancelled",
                        });
                    self.error_sent = true;
                    self.terminal = true;
                    let code = provider_stream_error_code(
                        response.get("error").unwrap_or(&Value::Null),
                        message,
                    );
                    events.push(Self::error_event(code, message.to_string()));
                } else if identity_conflict {
                    self.error_sent = true;
                    self.terminal = true;
                    events.push(Self::error_event(
                        ErrorCode::Server,
                        "Responses 同一 output_index 对应多个工具调用，拒绝合并".to_string(),
                    ));
                } else if kind == "response.incomplete"
                    || (kind == "response.completed" && status == "incomplete")
                {
                    if incomplete_reason == Some("max_output_tokens") {
                        self.finish_reason = Some(DoneReason::Length);
                        self.response_terminal = true;
                    } else {
                        self.error_sent = true;
                        self.terminal = true;
                        events.push(Self::error_event(
                            ErrorCode::Unknown,
                            format!("Response 未完成: {}", incomplete_reason.unwrap_or("无原因")),
                        ));
                    }
                } else {
                    // 按 output_index 对实际出现过的工具块去重计数；只收到 delta、
                    // 漏掉 added 或 done 的调用也必须纳入完整性校验。
                    let tool_seen = self
                        .slots
                        .values()
                        .filter(|slot| slot.kind == Some(SlotKind::Tool))
                        .count() as u32;
                    let mut reason = DoneReason::Stop;
                    // 有工具调用时按 toolUse 收口（对齐 pi finalizeResponse）。
                    if tool_seen > 0 {
                        reason = DoneReason::ToolUse;
                    }
                    // 工具参数没收尾却要进工具执行：参数可能被截断，按错误交出而不是半调用。
                    if reason == DoneReason::ToolUse && self.tool_ended < tool_seen {
                        self.error_sent = true;
                        self.terminal = true;
                        events.push(Self::error_event(
                            ErrorCode::Server,
                            "Responses 流结束时存在未完成的工具调用".to_string(),
                        ));
                    } else {
                        self.finish_reason = Some(reason);
                        self.response_terminal = true;
                    }
                }
            }

            "error" => {
                let message = event
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("Responses 流返回 error 事件")
                    .to_string();
                self.error_sent = true;
                self.terminal = true;
                events.push(Self::error_event(
                    provider_stream_error_code(event, &message),
                    message,
                ));
            }

            "response.failed" => {
                let message = event
                    .pointer("/response/error/message")
                    .and_then(Value::as_str)
                    .or_else(|| {
                        event
                            .pointer("/response/incomplete_details/reason")
                            .and_then(Value::as_str)
                    })
                    .unwrap_or("response.failed")
                    .to_string();
                self.error_sent = true;
                self.terminal = true;
                let code = provider_stream_error_code(
                    event.pointer("/response/error").unwrap_or(&Value::Null),
                    &message,
                );
                events.push(Self::error_event(code, message));
            }

            _ => {}
        }

        events
    }

    /// Azure 可能只在终态 response.output 中返回 encrypted_content。仅补本轮回放队列
    /// 里已有的同 id 条目，且不覆盖 output_item.done 已给出的签名；不凭终态新增块。
    fn backfill_reasoning_signatures(&mut self, response: &Value) {
        let Some(output) = response.get("output").and_then(Value::as_array) else {
            return;
        };
        for item in output {
            if item.get("type").and_then(Value::as_str) != Some("reasoning") {
                continue;
            }
            let Some(id) = item
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
            else {
                continue;
            };
            let Some(enc) = item
                .get("encrypted_content")
                .and_then(Value::as_str)
                .filter(|enc| !enc.is_empty())
            else {
                continue;
            };
            for block in &mut self.output_replay {
                if block.kind == OPENAI_REASONING_KIND
                    && block.payload.get("id").and_then(Value::as_str) == Some(id)
                    && block.payload.get("encrypted_content").is_none()
                {
                    block.payload["encrypted_content"] = json!(enc);
                }
            }
        }
    }

    fn finish_item(&mut self, index: u32, item: &Value, events: &mut Vec<ModelEvent>) {
        let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
        let slot = self.slot(index);

        match item_type {
            "message" => {
                let text = item
                    .get("content")
                    .and_then(Value::as_array)
                    .map(|parts| {
                        parts
                            .iter()
                            .filter_map(|c| {
                                c.get("text")
                                    .or_else(|| c.get("refusal"))
                                    .and_then(Value::as_str)
                            })
                            .collect::<Vec<_>>()
                            .join("")
                    })
                    .unwrap_or_default();
                slot.kind.get_or_insert(SlotKind::Text);
                slot.text = text;
                Self::start_if_needed(slot, index, events);
                if !slot.ended {
                    slot.ended = true;
                    events.push(ModelEvent::TextEnd {
                        index,
                        content: std::mem::take(&mut slot.text),
                    });
                    if let Some(id) = item
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|id| !id.is_empty())
                    {
                        let mut payload = json!({"id": id});
                        if let Some(phase) = item
                            .get("phase")
                            .and_then(Value::as_str)
                            .filter(|phase| matches!(*phase, "commentary" | "final_answer"))
                        {
                            payload["phase"] = json!(phase);
                        }
                        self.output_replay.push(crate::types::ReasoningBlock {
                            kind: OPENAI_MESSAGE_KIND.to_string(),
                            payload,
                        });
                    }
                }
            }
            "reasoning" => {
                let text = reasoning_text(item);
                // 先保留 id / summary；加密内容可能要等 response.completed 才补齐。
                let mut payload = json!({});
                if let Some(enc) = item
                    .get("encrypted_content")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    payload["encrypted_content"] = json!(enc);
                }
                if let Some(id) = item
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    payload["id"] = json!(id);
                }
                if let Some(summary) = item.get("summary").filter(|v| v.is_array()) {
                    payload["summary"] = summary.clone();
                }
                slot.kind.get_or_insert(SlotKind::Thinking);
                if !text.is_empty() {
                    slot.text = text;
                }
                Self::start_if_needed(slot, index, events);
                if !slot.ended {
                    slot.ended = true;
                    events.push(ModelEvent::ThinkingEnd {
                        index,
                        content: std::mem::take(&mut slot.text),
                    });
                }
                // slot 的可变借用到此结束，再写入翻译器级回放队列。
                self.output_replay.push(crate::types::ReasoningBlock {
                    kind: OPENAI_REASONING_KIND.to_string(),
                    payload,
                });
            }
            "function_call" => {
                slot.kind.get_or_insert(SlotKind::Tool);
                slot.observe_tool_ids(
                    item.get("id").and_then(Value::as_str).unwrap_or(""),
                    item.get("call_id").and_then(Value::as_str).unwrap_or(""),
                );
                if let Some(id) = item.get("call_id").and_then(Value::as_str) {
                    if !id.is_empty() {
                        slot.id = id.to_string();
                    }
                }
                if let Some(name) = item.get("name").and_then(Value::as_str) {
                    if !name.is_empty() {
                        slot.name = name.to_string();
                    }
                }
                if let Some(args) = item.get("arguments").and_then(Value::as_str) {
                    slot.arguments = args.to_string();
                }
                Self::start_if_needed(slot, index, events);
                if !slot.ended {
                    slot.ended = true;
                    let call = ToolCall {
                        id: normalize_call_id(&slot.id),
                        name: slot.name.clone(),
                        arguments: std::mem::take(&mut slot.arguments),
                        thought_signature: None,
                    };
                    let provider_replay = if slot.provider_item_id.is_empty() {
                        None
                    } else {
                        let mut payload = json!({
                            "call_id": normalize_call_id(&slot.id),
                            "id": slot.provider_item_id,
                        });
                        if let Some(model) = &self.model {
                            payload["model"] = json!(model);
                        }
                        Some(payload)
                    };
                    events.push(ModelEvent::ToolCallEnd { index, call });
                    self.tool_ended += 1;
                    if let Some(payload) = provider_replay {
                        self.output_replay.push(crate::types::ReasoningBlock {
                            kind: OPENAI_FUNCTION_CALL_KIND.to_string(),
                            payload,
                        });
                    }
                }
            }
            _ => {}
        }
    }
}

fn output_index(event: &Value) -> u32 {
    event
        .get("output_index")
        .and_then(Value::as_u64)
        .unwrap_or(0) as u32
}

/// 流内 failed / error 与非 2xx 共用额度、预算、账单和上下文超长标记。
/// 同时检查结构化 code/type 与最终错误消息；其余 provider 错误仍保守按 Server。
fn provider_stream_error_code(error: &Value, message: &str) -> ErrorCode {
    super::driver::classify_openai_stream_error(error, message)
}

fn call_id_of(item: &Value) -> String {
    item.get("call_id")
        .or_else(|| item.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

fn reasoning_text(item: &Value) -> String {
    let summary = item
        .get("summary")
        .and_then(Value::as_array)
        .map(|parts| {
            parts
                .iter()
                .filter_map(|p| p.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n\n")
        })
        .unwrap_or_default();
    if !summary.is_empty() {
        return summary;
    }
    item.get("content")
        .and_then(Value::as_array)
        .map(|parts| {
            parts
                .iter()
                .filter_map(|p| p.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n\n")
        })
        .unwrap_or_default()
}

fn parse_usage(response: &Value) -> Option<Usage> {
    let u = response.get("usage")?;
    let input_tokens = u.get("input_tokens").and_then(Value::as_u64).unwrap_or(0);
    let output_tokens = u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0);
    let cached = u
        .pointer("/input_tokens_details/cached_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cache_write = u
        .pointer("/input_tokens_details/cache_write_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let reasoning = u
        .pointer("/output_tokens_details/reasoning_tokens")
        .and_then(Value::as_u64);

    Some(Usage {
        // 缓存读 / 写已包含在 input_tokens 内，输入净量要减去（对齐 pi）。
        input_tokens: input_tokens
            .saturating_sub(cached)
            .saturating_sub(cache_write),
        output_tokens,
        reasoning_tokens: reasoning,
        cache_read_tokens: Some(cached),
        cache_write_tokens: Some(cache_write),
    })
}

impl crate::llm::driver::FrameDecoder for ResponsesTranslator {
    fn feed(&mut self, payload: &str) -> Vec<ModelEvent> {
        if super::sse::is_done_sentinel(payload) {
            return self.finish();
        }
        match serde_json::from_str::<Value>(payload) {
            Ok(event) => self.accept(&event),
            Err(_) => {
                self.terminal = true;
                vec![Self::error_event(
                    ErrorCode::Server,
                    "无法解析 Responses SSE 数据帧".to_string(),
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
            let replay = std::mem::take(&mut self.output_replay)
                .into_iter()
                .filter(|block| match block.kind.as_str() {
                    OPENAI_REASONING_KIND => block
                        .payload
                        .get("encrypted_content")
                        .and_then(Value::as_str)
                        .is_some_and(|enc| !enc.is_empty()),
                    OPENAI_MESSAGE_KIND => block
                        .payload
                        .get("id")
                        .and_then(Value::as_str)
                        .is_some_and(|id| !id.is_empty()),
                    OPENAI_FUNCTION_CALL_KIND => {
                        block
                            .payload
                            .get("call_id")
                            .and_then(Value::as_str)
                            .is_some_and(|id| !id.is_empty())
                            && block
                                .payload
                                .get("id")
                                .and_then(Value::as_str)
                                .is_some_and(|id| id.starts_with("fc_") && id.len() <= 64)
                    }
                    _ => false,
                })
                .collect();
            return vec![ModelEvent::Done {
                reason,
                usage: self.usage.take(),
                replay,
            }];
        }

        let had_content = self.slots.values().any(|s| {
            // Text / reasoning / arguments are taken into their End events on done;
            // `ended` still proves an output item arrived before the stream broke.
            s.ended || !s.text.is_empty() || !s.arguments.is_empty() || !s.name.is_empty()
        });
        let (code, message) = if had_content {
            (ErrorCode::Server, "Responses 流在终态事件前中断")
        } else {
            (ErrorCode::EmptyResponse, "模型未返回任何内容")
        };
        vec![Self::error_event(code, message.to_string())]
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
                Msg::User("你好".into()),
                Msg::Assistant {
                    text: Some("在的".into()),
                    calls: vec![ToolCall {
                        id: "call-1".into(),
                        name: "count".into(),
                        arguments: "{}".into(),
                        thought_signature: None,
                    }],
                    reasoning: vec![],
                },
                Msg::Tool {
                    call_id: "call-1".into(),
                    is_error: false,
                    content: "3".into(),
                },
            ],
            tools: vec![ToolSpec {
                name: "count".into(),
                description: "计数".into(),
                json_schema: r#"{"type":"object"}"#.into(),
            }],
            options: CallOptions::default(),
        }
    }

    #[test]
    fn request_body_uses_input_items_and_flat_tools() {
        let body = build_request_body("gpt", &request(), &ResponsesCompat::default(), None);
        assert_eq!(body["model"], json!("gpt"));
        assert_eq!(body["stream"], json!(true));
        assert_eq!(body["store"], json!(false));

        let input = body["input"].as_array().unwrap();
        assert_eq!(input[0]["role"], "system");
        assert_eq!(input[1]["role"], "user");
        assert_eq!(input[1]["content"][0]["type"], "input_text");
        assert_eq!(input[2]["type"], "message");
        assert_eq!(input[3]["type"], "function_call");
        assert_eq!(input[3]["call_id"], "call-1");
        assert_eq!(input[3]["arguments"], "{}");
        assert_eq!(input[4]["type"], "function_call_output");
        assert_eq!(input[4]["call_id"], "call-1");
        assert_eq!(input[4]["output"], "3");

        // 扁平 function 工具，没有 chat completions 的 function 嵌套。
        assert_eq!(body["tools"][0]["type"], "function");
        assert_eq!(body["tools"][0]["name"], "count");
        assert!(body["tools"][0].get("function").is_none());
    }

    #[test]
    fn assistant_messages_replay_with_unique_fallback_ids() {
        let mut req = request();
        req.system = None;
        req.messages = vec![
            Msg::Assistant {
                text: Some("第一条".into()),
                calls: vec![],
                reasoning: vec![],
            },
            Msg::User("中间输入".into()),
            Msg::Assistant {
                text: Some("第二条".into()),
                calls: vec![],
                reasoning: vec![],
            },
        ];

        let body = build_request_body("gpt", &req, &ResponsesCompat::default(), None);
        let ids = body["input"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["type"] == "message" && item["role"] == "assistant")
            .map(|item| item["id"].as_str().unwrap_or("<missing>"))
            .collect::<Vec<_>>();
        assert_eq!(ids, ["msg_fasti_0", "msg_fasti_2"]);
        assert_eq!(
            body,
            build_request_body("gpt", &req, &ResponsesCompat::default(), None)
        );
    }

    #[test]
    fn text_message_replay_reuses_only_unique_server_id_and_phase() {
        let mut translator = ResponsesTranslator::new();
        let mut assembler = crate::llm::Assembler::default();
        for event in translator.accept(&json!({
            "type": "response.output_item.done",
            "output_index": 0,
            "item": {
                "type": "message",
                "id": "msg_server_1",
                "phase": "final_answer",
                "content": [{"type": "output_text", "text": "回答"}]
            }
        })) {
            assembler.push(event);
        }
        for event in translator.accept(&json!({
            "type": "response.completed",
            "response": {"status": "completed", "usage": {}}
        })) {
            assembler.push(event);
        }
        for event in translator.finish() {
            assembler.push(event);
        }
        let reply = assembler.finish().expect("完整文本响应应成功");
        let request = ModelRequest {
            system: None,
            messages: vec![Msg::Assistant {
                text: reply.text,
                calls: reply.calls,
                reasoning: reply.reasoning,
            }],
            tools: vec![],
            options: CallOptions::default(),
        };

        let body = build_request_body("gpt", &request, &ResponsesCompat::default(), None);
        let message = &body["input"][0];
        assert_eq!(message["id"], json!("msg_server_1"));
        assert_eq!(message["phase"], json!("final_answer"));

        // 当前投影只有一段可见文本；若同轮有多个 message item，不猜该绑定哪个 ID。
        let mut ambiguous = request.clone();
        let Msg::Assistant { reasoning, .. } = &mut ambiguous.messages[0] else {
            unreachable!()
        };
        reasoning.push(crate::types::ReasoningBlock {
            kind: OPENAI_MESSAGE_KIND.to_string(),
            payload: json!({"id": "msg_server_2", "phase": "commentary"}),
        });
        let body = build_request_body("gpt", &ambiguous, &ResponsesCompat::default(), None);
        assert_eq!(body["input"][0]["id"], json!("msg_fasti_0"));
        assert!(body["input"][0].get("phase").is_none());
    }

    #[test]
    fn text_deltas_then_done_with_net_usage() {
        let mut t = ResponsesTranslator::new();
        let events = [
            json!({"type":"response.output_text.delta","output_index":0,"delta":"你"}),
            json!({"type":"response.output_text.delta","output_index":0,"delta":"好"}),
            json!({"type":"response.output_item.done","output_index":0,"item":{
                "type":"message","content":[{"type":"output_text","text":"你好"}]}}),
            json!({"type":"response.completed","response":{
                "status":"completed",
                "usage":{"input_tokens":14,"output_tokens":2,"total_tokens":16,
                    "input_tokens_details":{"cached_tokens":4,"cache_write_tokens":1},
                    "output_tokens_details":{"reasoning_tokens":0}}}}),
        ];
        let mut all = Vec::new();
        for e in &events {
            all.extend(t.accept(e));
        }
        all.extend(t.finish());

        assert!(matches!(all[0], ModelEvent::TextStart { .. }));
        assert!(matches!(&all[1], ModelEvent::TextDelta { delta, .. } if delta == "你"));
        assert!(matches!(&all[2], ModelEvent::TextDelta { delta, .. } if delta == "好"));
        assert!(matches!(&all[3], ModelEvent::TextEnd { content, .. } if content == "你好"));
        let done = all.last().unwrap();
        match done {
            ModelEvent::Done { reason, usage, .. } => {
                assert_eq!(*reason, DoneReason::Stop);
                let u = usage.as_ref().unwrap();
                // 14 - 4 缓存读 - 1 缓存写 = 9 净输入。
                assert_eq!(u.input_tokens, 9);
                assert_eq!(u.cache_read_tokens, Some(4));
                assert_eq!(u.cache_write_tokens, Some(1));
            }
            other => panic!("期望 Done，实际 {other:?}"),
        }
    }

    #[test]
    fn encrypted_reasoning_item_captured_in_done_replay() {
        let mut t = ResponsesTranslator::new();
        let mut all = Vec::new();
        all.extend(t.accept(&json!({
            "type": "response.output_item.done",
            "output_index": 0,
            "item": {
                "type": "reasoning",
                "id": "rs_1",
                "encrypted_content": "enc",
                "summary": [{"type": "summary_text", "text": "想一想"}]
            }
        })));
        all.extend(t.accept(&json!({
            "type": "response.completed",
            "response": {"status": "completed", "usage": {}}
        })));
        all.extend(t.finish());

        let done = all
            .iter()
            .find(|e| matches!(e, ModelEvent::Done { .. }))
            .expect("应收到 Done");
        let replay = match done {
            ModelEvent::Done { replay, .. } => replay,
            _ => unreachable!(),
        };
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].kind, OPENAI_REASONING_KIND);
        assert_eq!(replay[0].payload["encrypted_content"], json!("enc"));
        assert_eq!(replay[0].payload["id"], json!("rs_1"));
        assert_eq!(replay[0].payload["summary"][0]["text"], json!("想一想"));
    }

    #[test]
    fn completed_response_backfills_only_missing_reasoning_signature() {
        let mut t = ResponsesTranslator::new();
        let mut all = Vec::new();
        for (index, item) in [
            json!({"type": "reasoning", "id": "rs_missing", "summary": []}),
            json!({
                "type": "reasoning",
                "id": "rs_existing",
                "encrypted_content": "from-done",
                "summary": []
            }),
            json!({
                "type": "reasoning",
                "id": "rs_without_signature",
                "summary": []
            }),
        ]
        .into_iter()
        .enumerate()
        {
            all.extend(t.accept(&json!({
                "type": "response.output_item.done",
                "output_index": index,
                "item": item
            })));
        }
        all.extend(t.accept(&json!({
            "type": "response.completed",
            "response": {
                "status": "completed",
                "usage": {},
                "output": [
                    {
                        "type": "reasoning",
                        "id": "rs_missing",
                        "encrypted_content": "from-completed"
                    },
                    {
                        "type": "reasoning",
                        "id": "rs_existing",
                        "encrypted_content": "must-not-overwrite"
                    },
                    {
                        "type": "reasoning",
                        "id": "rs_not_streamed",
                        "encrypted_content": "must-not-create-block"
                    }
                ]
            }
        })));
        all.extend(t.finish());

        let done = all
            .iter()
            .find(|e| matches!(e, ModelEvent::Done { .. }))
            .expect("应收到 Done");
        let replay = match done {
            ModelEvent::Done { replay, .. } => replay,
            _ => unreachable!(),
        };
        assert_eq!(replay.len(), 2, "终态 output 不应凭空新增未流经 done 的块");
        assert_eq!(replay[0].payload["id"], json!("rs_missing"));
        assert_eq!(
            replay[0].payload["encrypted_content"],
            json!("from-completed")
        );
        assert_eq!(replay[1].payload["id"], json!("rs_existing"));
        assert_eq!(replay[1].payload["encrypted_content"], json!("from-done"));
    }

    #[test]
    fn reasoning_summary_part_done_preserves_paragraph_separator() {
        let mut t = ResponsesTranslator::new();
        let mut events = Vec::new();
        events.extend(t.accept(&json!({
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {"type": "reasoning", "id": "rs_1"}
        })));
        events.extend(t.accept(&json!({
            "type": "response.reasoning_summary_text.delta",
            "output_index": 0,
            "delta": "第一段"
        })));
        events.extend(t.accept(&json!({
            "type": "response.reasoning_summary_part.done",
            "output_index": 0
        })));
        events.extend(t.accept(&json!({
            "type": "response.reasoning_summary_text.delta",
            "output_index": 0,
            "delta": "第二段"
        })));

        let streamed = events
            .iter()
            .filter_map(|event| match event {
                ModelEvent::ThinkingDelta { delta, .. } => Some(delta.as_str()),
                _ => None,
            })
            .collect::<String>();
        assert_eq!(streamed, "第一段\n\n第二段");
    }

    #[test]
    fn reasoning_item_replayed_before_call_with_include() {
        let block = crate::types::ReasoningBlock {
            kind: OPENAI_REASONING_KIND.to_string(),
            payload: json!({
                "encrypted_content": "enc",
                "id": "rs_1",
                "summary": [{"type": "summary_text", "text": "想一想"}]
            }),
        };
        let request = ModelRequest {
            system: None,
            messages: vec![Msg::Assistant {
                text: None,
                calls: vec![ToolCall {
                    id: "c1".into(),
                    name: "f".into(),
                    arguments: "{}".into(),
                    thought_signature: None,
                }],
                reasoning: vec![block],
            }],
            tools: vec![],
            options: CallOptions::default(),
        };
        let compat = ResponsesCompat {
            request_reasoning: true,
            ..Default::default()
        };
        let body = build_request_body("gpt-x", &request, &compat, None);
        assert_eq!(body["include"][0], json!("reasoning.encrypted_content"));
        let input = body["input"].as_array().unwrap();
        assert_eq!(input[0]["type"], json!("reasoning"));
        assert_eq!(input[0]["encrypted_content"], json!("enc"));
        assert_eq!(input[0]["id"], json!("rs_1"));
        assert_eq!(input[1]["type"], json!("function_call"));

        // 关闭 reasoning 的连接不索取、不回放加密项。
        let compat_off = ResponsesCompat {
            request_reasoning: false,
            ..Default::default()
        };
        let body2 = build_request_body("gpt-x", &request, &compat_off, None);
        assert!(body2.get("include").is_none());
        assert_eq!(body2["input"][0]["type"], json!("function_call"));
    }

    #[test]
    fn function_call_lifecycle_maps_to_tool_use() {
        let mut t = ResponsesTranslator::new().with_model("gpt");
        let mut all = Vec::new();
        all.extend(t.accept(
            &json!({"type":"response.output_item.added","output_index":1,
            "item":{"type":"function_call","id":"fc_1","call_id":"c1","name":"count"}}),
        ));
        all.extend(t.accept(&json!({"type":"response.function_call_arguments.delta","output_index":1,"item_id":"fc_1","delta":"{\"p\":"})));
        all.extend(t.accept(
            &json!({"type":"response.function_call_arguments.delta","output_index":1,"item_id":"fc_1","delta":"1}"}),
        ));
        all.extend(t.accept(
            &json!({"type":"response.output_item.done","output_index":1,"item":{
            "type":"function_call","id":"fc_1","call_id":"c1","name":"count","arguments":"{\"p\":1}"}}),
        ));
        all.extend(t.accept(
            &json!({"type":"response.completed","response":{"status":"completed","usage":{}}}),
        ));
        all.extend(t.finish());

        assert!(all
            .iter()
            .any(|e| matches!(e, ModelEvent::ToolCallStart { .. })));
        assert!(all
            .iter()
            .any(|e| matches!(e, ModelEvent::ToolCallDelta { .. })));
        let end = all
            .iter()
            .find_map(|e| match e {
                ModelEvent::ToolCallEnd { call, .. } => Some(call),
                _ => None,
            })
            .unwrap();
        assert_eq!(end.id, "c1");
        assert_eq!(end.name, "count");
        assert_eq!(end.arguments, r#"{"p":1}"#);
        let mut assembler = crate::llm::Assembler::default();
        for event in all {
            assembler.push(event);
        }
        let reply = assembler.finish().expect("完整工具调用应成功装配");
        assert_eq!(reply.calls.len(), 1);
        let next_request = ModelRequest {
            system: None,
            messages: vec![Msg::Assistant {
                text: reply.text,
                calls: reply.calls,
                reasoning: reply.reasoning,
            }],
            tools: vec![],
            options: CallOptions::default(),
        };
        let body = build_request_body("gpt", &next_request, &ResponsesCompat::default(), None);
        let function_call = body["input"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["type"] == "function_call")
            .unwrap();
        assert_eq!(function_call["id"], json!("fc_1"));
        assert_eq!(function_call["call_id"], json!("c1"));

        let switched = build_request_body(
            "gpt-other",
            &next_request,
            &ResponsesCompat::default(),
            None,
        );
        let switched_call = switched["input"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["type"] == "function_call")
            .unwrap();
        assert!(switched_call.get("id").is_none());
    }

    #[test]
    fn function_arguments_done_emits_only_missing_suffix() {
        let mut t = ResponsesTranslator::new();
        t.accept(
            &json!({"type":"response.output_item.added","output_index":0,
            "item":{"type":"function_call","id":"fc1","call_id":"c1","name":"count"}}),
        );
        t.accept(&json!({"type":"response.function_call_arguments.delta",
            "output_index":0,"item_id":"fc1","delta":"{\"p\":"}));

        let events = t.accept(&json!({
            "type":"response.function_call_arguments.done",
            "output_index":0,
            "item_id":"fc1",
            "arguments":"{\"p\":1}"
        }));
        let suffix: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                ModelEvent::ToolCallDelta {
                    arguments_delta, ..
                } => Some(arguments_delta.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(suffix, vec!["1}"]);

        t.accept(
            &json!({"type":"response.output_item.done","output_index":0,"item":{
                "type":"function_call","id":"fc1","call_id":"c1","name":"count",
                "arguments":"{\"p\":1}"
            }}),
        );
        let terminal = t.accept(&json!({
            "type":"response.completed",
            "response":{"status":"completed","usage":{}}
        }));
        assert!(!terminal
            .iter()
            .any(|event| matches!(event, ModelEvent::Error { .. })));
        let done = t.finish();
        assert!(done.iter().any(|event| matches!(
            event,
            ModelEvent::Done {
                reason: DoneReason::ToolUse,
                ..
            }
        )));
    }

    #[test]
    fn parallel_tool_calls_without_output_index_are_not_silently_merged() {
        let mut t = ResponsesTranslator::new();
        let call = |id: &str, args: &str| {
            json!({"type":"function_call","id":format!("fc_{id}"),
                "call_id":format!("call_{id}"),"name":"echo","arguments":args})
        };

        // 非合规服务端省略所有 output_index，并在两段参数之后才依次发送 done。
        t.accept(&json!({"type":"response.output_item.added","item":call("a","")}));
        t.accept(&json!({"type":"response.function_call_arguments.delta",
            "item_id":"fc_a","delta":"{\"text\":\"a\"}"}));
        t.accept(&json!({"type":"response.output_item.added","item":call("b","")}));
        t.accept(&json!({"type":"response.function_call_arguments.delta",
            "item_id":"fc_b","delta":"{\"text\":\"b\"}"}));
        t.accept(&json!({"type":"response.output_item.done","item":call("a",r#"{"text":"a"}"#)}));
        t.accept(&json!({"type":"response.output_item.done","item":call("b",r#"{"text":"b"}"#)}));
        let events = t.accept(&json!({
            "type":"response.completed",
            "response":{"status":"completed","usage":{}}
        }));

        assert!(events.iter().any(|event| matches!(
            event,
            ModelEvent::Error {
                error: ModelError { code: ErrorCode::Server, message, .. },
                ..
            } if message.contains("output_index")
        )));
        assert!(!events
            .iter()
            .any(|event| matches!(event, ModelEvent::Done { .. })));
        assert!(t.finish().is_empty());
    }

    #[test]
    fn failed_terminal_status_does_not_turn_tool_call_into_done() {
        let mut t = ResponsesTranslator::new();
        t.accept(&json!({
            "type": "response.output_item.done",
            "output_index": 0,
            "item": {
                "type": "function_call",
                "call_id": "c1",
                "name": "count",
                "arguments": "{\"p\":1}"
            }
        }));
        let events = t.accept(&json!({
            "type": "response.completed",
            "response": {
                "status": "failed",
                "error": {"code": "server_error", "message": "provider rejected"},
                "usage": {}
            }
        }));

        assert!(events.iter().any(|e| matches!(
            e,
            ModelEvent::Error {
                error: ModelError {
                    code: ErrorCode::Server,
                    message,
                    ..
                },
                ..
            } if message.contains("provider rejected")
        )));
        assert!(!events.iter().any(|e| matches!(e, ModelEvent::Done { .. })));
        assert!(t.finish().is_empty());
    }

    #[test]
    fn provider_limit_markers_in_failed_response_keep_specific_error_code() {
        for (code, message, expected) in [
            ("insufficient_quota", "quota exhausted", ErrorCode::Quota),
            ("server_error", "QUOTA EXCEEDED", ErrorCode::Quota),
            ("server_error", "out of budget", ErrorCode::Quota),
            ("server_error", "billing hard limit", ErrorCode::Quota),
            (
                "context_length_exceeded",
                "input is too long",
                ErrorCode::ContextTooLong,
            ),
            (
                "server_error",
                "Your input exceeds the context window of this model",
                ErrorCode::ContextTooLong,
            ),
        ] {
            let mut t = ResponsesTranslator::new();
            let events = t.accept(&json!({
                "type": "response.failed",
                "response": {
                    "status": "failed",
                    "error": {"code": code, "message": message}
                }
            }));
            let Some(ModelEvent::Error { error, .. }) = events.first() else {
                panic!("failed 响应应产生错误事件");
            };
            assert_eq!(error.code, expected, "错误正文：{message}");
            assert!(!error.code.retryable());
            assert!(error.message.contains(message));
            assert!(t.finish().is_empty());
        }
    }

    #[test]
    fn top_level_error_classifies_quota_and_ignores_later_output() {
        let mut t = ResponsesTranslator::new();
        let events = t.accept(&json!({
            "type": "error",
            "code": "server_error",
            "message": "out of budget"
        }));
        let Some(ModelEvent::Error { error, .. }) = events.first() else {
            panic!("顶层 error 事件应产生错误事件");
        };
        assert_eq!(error.code, ErrorCode::Quota);
        assert!(!error.code.retryable());
        assert!(error.message.contains("out of budget"));

        let later = t.accept(&json!({
            "type": "response.output_item.done",
            "output_index": 0,
            "item": {
                "type": "message",
                "id": "msg_late",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "late"}]
            }
        }));
        assert!(later.is_empty(), "错误终态后的输出必须忽略：{later:?}");
        assert!(t.finish().is_empty());
    }

    #[test]
    fn unfinished_tool_call_without_done_is_error_not_stop() {
        let mut t = ResponsesTranslator::new();
        t.accept(&json!({
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {"type": "function_call", "call_id": "c1", "name": "count"}
        }));
        t.accept(&json!({
            "type": "response.function_call_arguments.delta",
            "output_index": 0,
            "delta": "{\"p\":"
        }));
        let mut events = t.accept(&json!({
            "type": "response.completed",
            "response": {"status": "completed", "usage": {}}
        }));
        events.extend(t.finish());

        assert!(
            events.iter().any(|e| matches!(
                e,
                ModelEvent::Error {
                    error: ModelError {
                        code: ErrorCode::Server,
                        ..
                    },
                    ..
                }
            )),
            "缺少 output_item.done 的残调用必须报错，实际事件：{events:?}"
        );
        assert!(!events.iter().any(|e| matches!(e, ModelEvent::Done { .. })));
        assert!(!events
            .iter()
            .any(|e| matches!(e, ModelEvent::ToolCallEnd { .. })));
    }

    #[test]
    fn max_tokens_incomplete_maps_to_length() {
        let mut t = ResponsesTranslator::new();
        t.accept(&json!({"type":"response.output_text.delta","output_index":0,"delta":"x"}));
        t.accept(&json!({"type":"response.incomplete","response":{
            "status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}}));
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
    fn non_length_incomplete_reasons_are_non_retryable_errors() {
        for reason in ["content_filter", "max_time_limit"] {
            let mut t = ResponsesTranslator::new();
            t.accept(&json!({
                "type": "response.output_text.delta",
                "output_index": 0,
                "delta": "半截"
            }));
            let events = t.accept(&json!({
                "type": "response.incomplete",
                "response": {
                    "status": "incomplete",
                    "incomplete_details": {"reason": reason}
                }
            }));

            let error = events
                .iter()
                .find_map(|event| match event {
                    ModelEvent::Error { error, .. } => Some(error),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("{reason} 必须产生错误，实际事件：{events:?}"));
            assert_eq!(error.code, ErrorCode::Unknown, "原因：{reason}");
            assert!(!error.code.retryable(), "原因：{reason} 不应退避重试");
            assert!(error.message.contains(reason));
            assert!(!events
                .iter()
                .any(|event| matches!(event, ModelEvent::Done { .. })));
            assert!(t.finish().is_empty());
        }
    }

    #[test]
    fn failed_event_is_error_terminal() {
        let mut t = ResponsesTranslator::new();
        let events = t.accept(&json!({"type":"response.failed","response":{
            "status":"failed","error":{"code":"server_error","message":"boom"}}}));
        assert!(matches!(
            events.first(),
            Some(ModelEvent::Error {
                term: ErrorTerm::Error,
                ..
            })
        ));
        // finish 幂等，不再补 Done。
        assert!(t.finish().is_empty());
    }

    #[test]
    fn missing_terminal_after_content_is_server_error() {
        let mut t = ResponsesTranslator::new();
        t.accept(&json!({"type":"response.output_text.delta","output_index":0,"delta":"半截"}));
        let events = t.finish();
        assert!(matches!(
            events.first(),
            Some(ModelEvent::Error {
                error: ModelError {
                    code: ErrorCode::Server,
                    ..
                },
                ..
            })
        ));
    }

    #[test]
    fn missing_terminal_after_completed_text_item_is_not_empty_response() {
        let mut t = ResponsesTranslator::new();
        t.accept(
            &json!({"type":"response.output_item.done","output_index":0,"item":{
            "type":"message","content":[{"type":"output_text","text":"完整文本"}]}}),
        );
        let events = t.finish();
        assert!(matches!(
            events.first(),
            Some(ModelEvent::Error {
                error: ModelError {
                    code: ErrorCode::Server,
                    ..
                },
                ..
            })
        ));
        assert!(!events.iter().any(|e| matches!(e, ModelEvent::Done { .. })));
    }

    #[test]
    fn call_id_normalization_is_shared_between_call_and_output() {
        assert_eq!(normalize_call_id("a/b c."), "a_b_c");
        let long = "x".repeat(80);
        assert_eq!(normalize_call_id(&long).len(), 64);
    }

    #[test]
    fn capability_table_drives_effort_in_request_body() {
        use super::super::thinking::ThinkingCapability;
        let mut req = request();
        req.options.thinking = Some(ThinkingLevel::High);

        // 该模型只到 low，且显式不支持 medium/high：就近先向上（无）再向下落到 low。
        let cap = ThinkingCapability::continuous_named(ThinkingLevel::Low)
            .deny(ThinkingLevel::Medium)
            .deny(ThinkingLevel::High);
        let compat = ResponsesCompat {
            request_reasoning: true,
            ..Default::default()
        };
        let body = build_request_body("m", &req, &compat, Some(&cap));
        assert_eq!(body["reasoning"]["effort"], json!("low"));

        // 无能力表时回退 Responses 通用上限：High 原样。
        let default_body = build_request_body("m", &req, &compat, None);
        assert_eq!(default_body["reasoning"]["effort"], json!("high"));
    }

    #[test]
    fn cache_retention_and_explicit_options_follow_pi_gates() {
        use crate::types::CacheRetention;

        let mut req = request();
        req.options.session_id = Some("s1".into());

        // 默认（未指定 cache）按 short：只发 key，不发 retention/options。
        let short = build_request_body("m", &req, &ResponsesCompat::default(), None);
        assert_eq!(short["prompt_cache_key"], json!("s1"));
        assert!(short.get("prompt_cache_retention").is_none());
        assert!(short.get("prompt_cache_options").is_none());

        // long + 长保留开关、但未开显式模式：发 24h retention，不发 options。
        req.options.cache = Some(CacheRetention::Long);
        let legacy = ResponsesCompat {
            supports_long_cache_retention: true,
            ..Default::default()
        };
        let body = build_request_body("m", &req, &legacy, None);
        assert_eq!(body["prompt_cache_retention"], json!("24h"));
        assert!(body.get("prompt_cache_options").is_none());

        // 显式模式开启后：long 改走 options.ttl=30m，且不再发 retention。
        let explicit = ResponsesCompat {
            supports_long_cache_retention: true,
            supports_explicit_prompt_cache_mode: true,
            ..Default::default()
        };
        let long_explicit = build_request_body("m", &req, &explicit, None);
        assert!(long_explicit.get("prompt_cache_retention").is_none());
        assert_eq!(long_explicit["prompt_cache_options"], json!({"ttl": "30m"}));

        // 显式 none：发 {mode:"explicit"}，且不发缓存 key。
        req.options.cache = Some(CacheRetention::None);
        let none_explicit = build_request_body("m", &req, &explicit, None);
        assert_eq!(
            none_explicit["prompt_cache_options"],
            json!({"mode": "explicit"})
        );
        assert!(none_explicit.get("prompt_cache_key").is_none());
    }
}
