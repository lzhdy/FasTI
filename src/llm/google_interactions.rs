//! Google Interactions API 翻译员（pi `google-interactions.ts`，Google AI Ultra 套餐）。
//!
//! 端点 `POST {base}/interactions:createPerUserQuota`，无状态：固定 `store:false`，
//! 整段历史以类型化 step 重放（`user_input` / `thought` / `function_call` /
//! `function_result` / `model_output`）。响应是普通 SSE，事件只有三类步级生命周期
//! `step.start` / `step.delta` / `step.stop`，最后由 `interaction.completed` 收尾。
//!
//! 与 Gemini `generateContent`（[`super::google`]）是两套线协议，不要混用。
//! 鉴权是 OAuth access token（pi 由 provider auth 注入 `Authorization`）；静态 key
//! 仅在显式给出时使用，ADC / 默认凭证走 [`super::auth`] 的传输装饰器。
//!
//! 本仓 [`crate::types::Msg`] 不持久化思考签名，因此重放工具调用前按 pi 的兼容做法
//! 补一个 Google 官方“跳过签名校验”的哨兵 thought；不伪造真实签名。

use std::collections::HashMap;

use serde_json::{json, Value};

use crate::types::{
    DoneReason, ErrorCode, ErrorTerm, ModelError, ModelEvent, ModelRequest, Msg, ThinkingLevel,
    ToolCall, ToolChoice, Usage,
};

/// Google 对“本轮工具调用前缺少已签名 thought”的官方跳过哨兵。
const SKIP_THOUGHT_SIGNATURE: &str = "skip_thought_signature_validator";

/// 统一思考档 → Interactions `generation_config.thinking_level` 小写词表。
///
/// Interactions 没有 `max` 档（pi 类型为 `Exclude<ThinkingLevel,"max">`）；按 pi 就近规则，
/// `max` 先向上（无）再向下落到存在的最高档 `xhigh`，`off` 不发送该字段。
pub fn thinking_level(level: ThinkingLevel) -> Option<&'static str> {
    use super::thinking::{wire_name, ThinkingCapability};
    if matches!(level, ThinkingLevel::Off) {
        return None;
    }
    let chosen = ThinkingCapability::continuous_named(ThinkingLevel::XHigh).clamp(level);
    (!matches!(chosen, ThinkingLevel::Off)).then(|| wire_name(chosen))
}

/// 选 Interactions thinking 线值：有逐模型能力表按表回退，否则用最高 `xhigh` 的默认映射。
pub fn resolve_thinking(
    cap: Option<&super::thinking::ThinkingCapability>,
    level: ThinkingLevel,
) -> Option<String> {
    match cap {
        Some(cap) => cap.resolve_wire(level),
        None => thinking_level(level).map(str::to_string),
    }
}

/// 构造 `interactions:createPerUserQuota` 请求体。
pub fn build_request_body(
    model: &str,
    request: &ModelRequest,
    thinking: Option<&super::thinking::ThinkingCapability>,
) -> Value {
    // Interactions 只有单一 system_instruction 字符串；把独立 system 与
    // Summary/Context 一并合并，避免丢弃内核上下文。
    let mut system_parts: Vec<&str> = Vec::new();
    if let Some(system) = &request.system {
        if !system.trim().is_empty() {
            system_parts.push(system);
        }
    }

    let mut input: Vec<Value> = Vec::new();
    for msg in &request.messages {
        match msg {
            Msg::Summary(text) | Msg::Context(text) => {
                if !text.trim().is_empty() {
                    system_parts.push(text);
                }
            }
            Msg::User(text) => {
                let content = crate::llm::multimodal::interactions_blocks(text, &[]);
                if !content.is_empty() {
                    input.push(json!({"type": "user_input", "content": content}));
                }
            }
            Msg::UserParts { text, images } => {
                let content = crate::llm::multimodal::interactions_blocks(text, images);
                if !content.is_empty() {
                    input.push(json!({"type": "user_input", "content": content}));
                }
            }
            Msg::Assistant { text, calls, .. } => {
                if let Some(text) = text {
                    if !text.is_empty() {
                        input.push(json!({
                            "type": "model_output",
                            "content": [{"type": "text", "text": text}],
                        }));
                    }
                }
                for call in calls {
                    // 无签名历史时补跳过哨兵（对齐 pi convertMessages）。
                    input.push(json!({
                        "type": "thought",
                        "signature": SKIP_THOUGHT_SIGNATURE,
                    }));
                    let arguments = serde_json::from_str::<Value>(&call.arguments)
                        .unwrap_or_else(|_| Value::String(call.arguments.clone()));
                    input.push(json!({
                        "type": "function_call",
                        "id": call.id,
                        "name": call.name,
                        "arguments": arguments,
                    }));
                }
            }
            Msg::Tool {
                call_id,
                is_error,
                content,
            } => {
                let mut step = json!({
                    "type": "function_result",
                    "call_id": call_id,
                    "result": content,
                });
                if *is_error {
                    step["is_error"] = json!(true);
                }
                input.push(step);
            }
        }
    }

    let mut body = json!({
        "model": model,
        "store": false,
        "stream": true,
        "input": input,
    });

    let system_instruction = system_parts.join("\n\n");
    if !system_instruction.is_empty() {
        body["system_instruction"] = json!(system_instruction);
    }

    if !request.tools.is_empty() {
        let tools: Vec<Value> = request
            .tools
            .iter()
            .map(|t| {
                let parameters: Value = serde_json::from_str(&t.json_schema)
                    .unwrap_or_else(|_| json!({"type": "object"}));
                json!({
                    "type": "function",
                    "name": t.name,
                    "description": t.description,
                    "parameters": parameters,
                })
            })
            .collect();
        body["tools"] = json!(tools);

        // Interactions 还支持 "any"，本仓 ToolChoice 只有 Auto/None。
        if let ToolChoice::None = request.options.tool_choice {
            body["generation_config"]["tool_choice"] = json!("none");
        } else if !request.tools.is_empty() {
            body["generation_config"]["tool_choice"] = json!("auto");
        }
    }

    if let Some(level) = request
        .options
        .thinking
        .and_then(|level| resolve_thinking(thinking, level))
    {
        body["generation_config"]["thinking_level"] = json!(level);
        body["generation_config"]["thinking_summaries"] = json!("auto");
    }

    body
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepKind {
    Text,
    Thinking,
    Tool,
}

#[derive(Default)]
struct StepSlot {
    kind: Option<StepKind>,
    id: String,
    name: String,
    text: String,
    arguments: String,
}

/// Interactions SSE 事件 → 统一 12 事件的有状态翻译器。
#[derive(Default)]
pub struct InteractionsTranslator {
    slots: HashMap<u32, StepSlot>,
    usage: Option<Usage>,
    finish_reason: Option<DoneReason>,
    error_sent: bool,
    terminal: bool,
    tool_ended: u32,
}

impl InteractionsTranslator {
    pub fn new() -> Self {
        Self::default()
    }

    fn error_event(code: ErrorCode, message: String) -> ModelEvent {
        ModelEvent::Error {
            term: ErrorTerm::Error,
            error: ModelError::new(code, message),
        }
    }

    fn index_of(event: &Value) -> u32 {
        event.get("index").and_then(Value::as_u64).unwrap_or(0) as u32
    }

    /// 处理一个已解析 SSE 事件。
    pub fn accept(&mut self, event: &Value) -> Vec<ModelEvent> {
        let mut events = Vec::new();
        // Google 线上字段名为 event_type；兼容部分版本的 type。
        let kind = event
            .get("event_type")
            .or_else(|| event.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("");

        if self.terminal && kind != "error" {
            return events;
        }

        match kind {
            "step.start" => {
                let index = Self::index_of(event);
                let step = event.get("step").unwrap_or(&Value::Null);
                let step_type = step.get("type").and_then(Value::as_str).unwrap_or("");
                let mut slot = StepSlot::default();
                let start = match step_type {
                    "thought" => {
                        slot.kind = Some(StepKind::Thinking);
                        ModelEvent::ThinkingStart { index }
                    }
                    "model_output" => {
                        slot.kind = Some(StepKind::Text);
                        ModelEvent::TextStart { index }
                    }
                    "function_call" => {
                        slot.kind = Some(StepKind::Tool);
                        slot.id = step
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        slot.name = step
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        ModelEvent::ToolCallStart {
                            index,
                            id: Some(slot.id.clone()).filter(|s| !s.is_empty()),
                            name: Some(slot.name.clone()).filter(|s| !s.is_empty()),
                        }
                    }
                    // 服务端工具步（代码执行 / 搜索等）pi 也不外发。
                    _ => return events,
                };
                self.slots.insert(index, slot);
                events.push(start);
            }

            "step.delta" => {
                let index = Self::index_of(event);
                let Some(slot) = self.slots.get_mut(&index) else {
                    return events;
                };
                let delta = event.get("delta").unwrap_or(&Value::Null);
                let delta_type = delta.get("type").and_then(Value::as_str).unwrap_or("");
                match (delta_type, slot.kind) {
                    ("text", Some(StepKind::Text)) => {
                        let text = delta.get("text").and_then(Value::as_str).unwrap_or("");
                        if text.is_empty() {
                            return events;
                        }
                        slot.text.push_str(text);
                        events.push(ModelEvent::TextDelta {
                            index,
                            delta: text.to_string(),
                        });
                    }
                    ("thought_summary", Some(StepKind::Thinking)) => {
                        let text = delta
                            .pointer("/content/text")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        if text.is_empty() {
                            return events;
                        }
                        slot.text.push_str(text);
                        events.push(ModelEvent::ThinkingDelta {
                            index,
                            delta: text.to_string(),
                        });
                    }
                    // thought_signature 仅用于多轮签名回放；本仓消息不持久化，忽略增量。
                    ("thought_signature", Some(StepKind::Thinking)) => {}
                    ("arguments_delta", Some(StepKind::Tool)) => {
                        let args = delta.get("arguments").and_then(Value::as_str).unwrap_or("");
                        if args.is_empty() {
                            return events;
                        }
                        slot.arguments.push_str(args);
                        events.push(ModelEvent::ToolCallDelta {
                            index,
                            arguments_delta: args.to_string(),
                        });
                    }
                    _ => {}
                }
            }

            "step.stop" => {
                let index = Self::index_of(event);
                let Some(slot) = self.slots.remove(&index) else {
                    return events;
                };
                match slot.kind {
                    Some(StepKind::Text) => events.push(ModelEvent::TextEnd {
                        index,
                        content: slot.text,
                    }),
                    Some(StepKind::Thinking) => events.push(ModelEvent::ThinkingEnd {
                        index,
                        content: slot.text,
                    }),
                    Some(StepKind::Tool) => {
                        self.tool_ended += 1;
                        events.push(ModelEvent::ToolCallEnd {
                            index,
                            call: ToolCall {
                                id: slot.id,
                                name: slot.name,
                                arguments: slot.arguments,
                                thought_signature: None,
                            },
                        });
                    }
                    None => {}
                }
            }

            "interaction.completed" => {
                let interaction = event.get("interaction").unwrap_or(&Value::Null);
                if let Some(usage) = parse_usage(interaction) {
                    self.usage = Some(usage);
                }
                let status = interaction
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();

                // pi mapStatus：completed→stop（有工具调用则 toolUse）、
                // requires_action→toolUse、incomplete→length，其余按流错误终态。
                let reason = match status.as_str() {
                    "completed" => {
                        if self.tool_ended > 0 {
                            DoneReason::ToolUse
                        } else {
                            DoneReason::Stop
                        }
                    }
                    "requires_action" => DoneReason::ToolUse,
                    "incomplete" => DoneReason::Length,
                    other => {
                        self.terminal = true;
                        self.error_sent = true;
                        events.push(Self::error_event(
                            ErrorCode::Server,
                            format!("Google interaction 结束于异常状态 {other}"),
                        ));
                        return events;
                    }
                };
                self.finish_reason = Some(reason);
            }

            "error" => {
                self.terminal = true;
                self.error_sent = true;
                let message = event
                    .pointer("/error/message")
                    .and_then(Value::as_str)
                    .unwrap_or("Google Interactions 流错误")
                    .to_string();
                events.push(Self::error_event(ErrorCode::Server, message));
            }

            _ => {}
        }

        events
    }
}

fn parse_usage(interaction: &Value) -> Option<Usage> {
    let u = interaction.get("usage")?;
    let cached = u
        .get("total_cached_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let thought = u
        .get("total_thought_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let input = u
        .get("total_input_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let output = u
        .get("total_output_tokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    Some(Usage {
        // 缓存读包含在输入总量内，净输入扣除（对齐 pi）。
        input_tokens: input.saturating_sub(cached),
        // 思考 token 计入输出，同时单列推理量。
        output_tokens: output + thought,
        reasoning_tokens: Some(thought),
        cache_read_tokens: Some(cached),
        cache_write_tokens: None,
    })
}

impl crate::llm::driver::FrameDecoder for InteractionsTranslator {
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
                    "无法解析 Google Interactions SSE 数据帧".to_string(),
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
        // 未见 interaction.completed 连接就关闭：按中断处理，而不是短回答。
        vec![Self::error_event(
            ErrorCode::Server,
            "Google Interactions 流在 interaction.completed 前结束".to_string(),
        )]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::driver::FrameDecoder;
    use crate::types::ToolSpec;

    fn req() -> ModelRequest {
        ModelRequest {
            system: Some("系统".into()),
            messages: vec![
                Msg::Summary("摘要".into()),
                Msg::User("你好".into()),
                Msg::Assistant {
                    text: Some("在的".into()),
                    calls: vec![ToolCall {
                        id: "c1".into(),
                        name: "count".into(),
                        arguments: "{\"p\":1}".into(),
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
                description: "计数".into(),
                json_schema: "{\"type\":\"object\"}".into(),
            }],
            options: Default::default(),
        }
    }

    #[test]
    fn request_steps_follow_pi_shape() {
        let body = build_request_body("gemini-ultra", &req(), None);
        assert_eq!(body["model"], "gemini-ultra");
        assert_eq!(body["store"], false);
        assert_eq!(body["stream"], true);
        // system 与 summary 合并为单一指令。
        let sys = body["system_instruction"].as_str().unwrap();
        assert!(sys.contains("系统") && sys.contains("摘要"));

        let input = body["input"].as_array().unwrap();
        assert_eq!(input[0]["type"], "user_input");
        assert_eq!(input[1]["type"], "model_output");
        // 工具调用前补跳过签名哨兵。
        assert_eq!(input[2]["type"], "thought");
        assert_eq!(input[2]["signature"], SKIP_THOUGHT_SIGNATURE);
        assert_eq!(input[3]["type"], "function_call");
        assert_eq!(input[3]["arguments"]["p"], 1);
        assert_eq!(input[4]["type"], "function_result");
        assert_eq!(input[4]["call_id"], "c1");
        // 扁平工具定义。
        assert_eq!(body["tools"][0]["name"], "count");
        assert!(body["tools"][0].get("function").is_none());
    }

    #[test]
    fn thinking_max_clamps_to_xhigh() {
        let mut r = req();
        r.options.thinking = Some(ThinkingLevel::Max);
        let body = build_request_body("m", &r, None);
        assert_eq!(body["generation_config"]["thinking_level"], "xhigh");
        assert_eq!(body["generation_config"]["thinking_summaries"], "auto");

        r.options.thinking = Some(ThinkingLevel::Off);
        let body = build_request_body("m", &r, None);
        assert!(body["generation_config"].get("thinking_level").is_none());
    }

    fn feed_all(frames: &[Value]) -> Vec<ModelEvent> {
        let mut t = InteractionsTranslator::new();
        let mut all = Vec::new();
        for f in frames {
            all.extend(t.accept(f));
        }
        all.extend(t.finish());
        all
    }

    #[test]
    fn text_steps_emit_and_usage_is_net() {
        let frames = vec![
            json!({"event_type":"step.start","index":0,"step":{"type":"model_output"}}),
            json!({"event_type":"step.delta","index":0,"delta":{"type":"text","text":"你"}}),
            json!({"event_type":"step.delta","index":0,"delta":{"type":"text","text":"好"}}),
            json!({"event_type":"step.stop","index":0}),
            json!({"event_type":"interaction.completed","interaction":{
                "status":"completed",
                "usage":{"total_input_tokens":14,"total_cached_tokens":4,
                         "total_output_tokens":2,"total_thought_tokens":1,"total_tokens":17}
            }}),
        ];
        let all = feed_all(&frames);
        assert!(matches!(all[0], ModelEvent::TextStart { index: 0 }));
        assert!(matches!(&all[1], ModelEvent::TextDelta { delta, .. } if delta == "你"));
        assert!(matches!(&all[3], ModelEvent::TextEnd { content, .. } if content == "你好"));
        let done = all.last().unwrap();
        match done {
            ModelEvent::Done {
                reason: DoneReason::Stop,
                usage: Some(u),
                ..
            } => {
                assert_eq!(u.input_tokens, 10);
                assert_eq!(u.output_tokens, 3);
                assert_eq!(u.reasoning_tokens, Some(1));
                assert_eq!(u.cache_read_tokens, Some(4));
            }
            other => panic!("期望 Stop+usage，实际 {other:?}"),
        }
    }

    #[test]
    fn function_call_completion_becomes_tool_use() {
        let frames = vec![
            json!({"event_type":"step.start","index":2,"step":{
                "type":"function_call","id":"c9","name":"count"}}),
            json!({"event_type":"step.delta","index":2,
                "delta":{"type":"arguments_delta","arguments":"{\"p\":"}}),
            json!({"event_type":"step.delta","index":2,
                "delta":{"type":"arguments_delta","arguments":"1}"}}),
            json!({"event_type":"step.stop","index":2}),
            json!({"event_type":"interaction.completed","interaction":{"status":"completed"}}),
        ];
        let all = feed_all(&frames);
        assert!(all
            .iter()
            .any(|e| matches!(e, ModelEvent::ToolCallStart { .. })));
        let end = all
            .iter()
            .find_map(|e| match e {
                ModelEvent::ToolCallEnd { call, .. } => Some(call),
                _ => None,
            })
            .unwrap();
        assert_eq!(end.id, "c9");
        assert_eq!(end.name, "count");
        assert_eq!(end.arguments, "{\"p\":1}");
        assert!(matches!(
            all.last().unwrap(),
            ModelEvent::Done {
                reason: DoneReason::ToolUse,
                ..
            }
        ));
    }

    #[test]
    fn requires_action_and_incomplete_map_reasons() {
        let mut t = InteractionsTranslator::new();
        t.accept(&json!({"event_type":"interaction.completed",
            "interaction":{"status":"requires_action"}}));
        assert!(matches!(
            t.finish().last(),
            Some(ModelEvent::Done {
                reason: DoneReason::ToolUse,
                ..
            })
        ));

        let mut t = InteractionsTranslator::new();
        t.accept(&json!({"event_type":"interaction.completed",
            "interaction":{"status":"incomplete"}}));
        assert!(matches!(
            t.finish().last(),
            Some(ModelEvent::Done {
                reason: DoneReason::Length,
                ..
            })
        ));
    }

    #[test]
    fn stream_error_and_truncated_finish_are_errors() {
        let mut t = InteractionsTranslator::new();
        let ev = t.accept(&json!({"event_type":"error","error":{"message":"boom"}}));
        assert!(matches!(&ev[0], ModelEvent::Error { .. }));
        // 终态后 finish 不再重复发。
        assert!(t.finish().is_empty());

        // 无 completed 直接关闭：中断错误。
        let mut t = InteractionsTranslator::new();
        t.accept(&json!({"event_type":"step.start","index":0,"step":{"type":"model_output"}}));
        let end = t.finish();
        assert!(matches!(end[0], ModelEvent::Error { .. }));
    }

    #[test]
    fn done_sentinel_is_ignored_by_feed() {
        let mut t = InteractionsTranslator::new();
        // 未 completed 时 [DONE] 触发 finish，得到中断错误而非解析错误。
        let ev = t.feed("[DONE]");
        assert!(matches!(ev[0], ModelEvent::Error { .. }));
    }
}
