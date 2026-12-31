//! Google Gemini Generative AI 翻译员（pi `google-generative-ai.ts` / `google-shared.ts`）。
//!
//! 与 OpenAI 线的真实差异：
//! - 请求是 `contents` + `systemInstruction`，角色只有 `user` / `model`，没有中间 system；
//! - 工具结果是 `functionResponse` part，且**必须带函数名**、连续结果合并进同一 user 轮；
//! - 模型回复里的工具调用 `functionCall` 是**整包一次到达**，不是参数分片；
//! - 思考是 text part 上的 `thought: true`；用量在 `usageMetadata`；
//! - 流没有 `[DONE]` 哨兵，靠连接关闭 + 最后一帧 `finishReason` 收尾（由 driver 调 `finish`）。
//!
//! 缓存：Google 与 OpenAI 一样由服务端自动缓存，pi 请求侧也不发缓存开关 / 资源名，
//! 只在 `usageMetadata.cachedContentTokenCount` 读命中量（见 `parse_usage`），因此三词
//! 不产生请求字段。Vertex 端点与鉴权见 `google_gateway`，动态令牌端口见 `auth`。

use std::collections::BTreeMap;

use serde_json::{json, Value};

use crate::types::{
    DoneReason, ErrorCode, ModelError, ModelEvent, ModelRequest, Msg, ThinkingLevel, ToolCall,
    ToolChoice, Usage,
};

/// 思考参数的线上形态（pi 按模型代际二选一）。能力目录转换前由装配显式选择。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum GoogleThinkingMode {
    /// 不发送思考配置（默认，避免给不支持的模型制造 400）。
    #[default]
    None,
    /// 旧模型：`generationConfig.thinkingConfig.thinkingBudget`。
    /// `off=0` 关闭；2.5 系列按官方分档预算，其余模型用 `-1`（动态决定）。
    Budget,
    /// Gemini 3+：`thinkingLevel` 离散档（MINIMAL..XHIGH）。
    Level,
}

#[derive(Debug, Clone, Default)]
pub struct GoogleCompat {
    pub thinking: GoogleThinkingMode,
    /// 是否在 functionCall / functionResponse 上带 `id`（pi `requiresToolCallId`，
    /// 仅部分模型 / 网关接受该字段）。默认不带。
    pub send_tool_call_id: bool,
}

/// pi `usesGoogleThinkingLevel`：该模型用离散 `thinkingLevel`（Gemini 3+ / Gemma 4）
/// 还是旧的 token `thinkingBudget`（2.5 系）。
///
/// 只决定线上字段形态；是否发送、发哪一档仍由调用方结合思考能力与
/// [`GoogleCompat::thinking`] 决定。匹配刻意不锚定开头，以兼容网关给 id 加前缀。
pub fn uses_google_thinking_level(model: &str) -> bool {
    let id = model.to_ascii_lowercase();
    gemini3_pro_or_flash(&id)
        || gemini_major_version(&id).is_some_and(|major| major >= 4)
        || id == "gemini-flash-latest"
        || id == "gemini-flash-lite-latest"
        || gemma4(&id)
}

/// `gemini-3[.小版本]-(pro|flash)` 子串匹配（pi 第一条正则）。
fn gemini3_pro_or_flash(id: &str) -> bool {
    let Some(pos) = id.find("gemini-3") else {
        return false;
    };
    let mut rest = &id[pos + "gemini-3".len()..];
    if let Some(tail) = rest.strip_prefix('.') {
        let digits = tail.chars().take_while(|c| c.is_ascii_digit()).count();
        if digits == 0 {
            return false;
        }
        rest = &tail[digits..];
    }
    let Some(tail) = rest.strip_prefix('-') else {
        return false;
    };
    tail.starts_with("pro") || tail.starts_with("flash")
}

/// pi `getGeminiMajorVersion`：`gemini[-live]-<主版本号>`，允许厂商前缀。
fn gemini_major_version(id: &str) -> Option<u32> {
    let mut from = 0;
    while let Some(rel) = id[from..].find("gemini") {
        let start = from + rel;
        let after = &id[start + "gemini".len()..];
        let rest = after
            .strip_prefix("-live-")
            .or_else(|| after.strip_prefix('-'));
        if let Some(rest) = rest {
            let digits = rest.chars().take_while(|c| c.is_ascii_digit()).count();
            if digits > 0 {
                if let Ok(v) = rest[..digits].parse::<u32>() {
                    return Some(v);
                }
            }
        }
        from = start + "gemini".len();
    }
    None
}

/// `gemma-?4`：`gemma4` 或 `gemma-4` 子串。
fn gemma4(id: &str) -> bool {
    let mut from = 0;
    while let Some(rel) = id[from..].find("gemma") {
        let start = from + rel;
        let after = &id[start + "gemma".len()..];
        let after = after.strip_prefix('-').unwrap_or(after);
        if after.starts_with('4') {
            return true;
        }
        from = start + "gemma".len();
    }
    false
}

/// 构造 `:streamGenerateContent` 请求体。`model` 只用于与其他翻译器签名一致——
/// Google 的模型名在 URL 路径里，不放进请求体。
pub fn build_request_body(model: &str, request: &ModelRequest, compat: &GoogleCompat) -> Value {
    // Google 无中间 system 角色：请求级 system 与摘要 / 上下文事实合并为一条 systemInstruction。
    let mut system_parts: Vec<&str> = Vec::new();
    if let Some(system) = &request.system {
        if !system.trim().is_empty() {
            system_parts.push(system);
        }
    }

    for msg in &request.messages {
        if let Msg::Summary(t) | Msg::Context(t) = msg {
            if !t.trim().is_empty() {
                system_parts.push(t);
            }
        }
    }

    // functionResponse names belong to the immediately preceding tool batch.
    let mut call_names: BTreeMap<&str, &str> = BTreeMap::new();
    let mut contents: Vec<Value> = Vec::new();
    for msg in &request.messages {
        if !matches!(msg, Msg::Tool { .. }) {
            call_names.clear();
        }
        match msg {
            Msg::User(text) => contents.push(json!({"role": "user", "parts": crate::llm::multimodal::google_parts(text, &[])})),
            Msg::UserParts { text, images } => contents.push(json!({"role": "user", "parts": crate::llm::multimodal::google_parts(text, images)})),

            Msg::Assistant {
                text,
                calls,
                reasoning,
                ..
            } => {
                let mut parts: Vec<Value> = Vec::new();
                // 有 Google 原生回放块时按原 part 还原（含文本/思考签名），
                // 不再用合并后的 text 重建，避免同一文本发两遍。
                if let Some(native) = google_outbound_parts(reasoning) {
                    parts.extend(native);
                } else if let Some(t) = text {
                    if !t.trim().is_empty() {
                        parts.push(json!({"text": t}));
                    }
                }
                for c in calls {
                    call_names.insert(c.id.as_str(), c.name.as_str());
                    let args: Value = serde_json::from_str(&c.arguments).unwrap_or_else(|_| {
                        // 残参不应进入重放投影；解析失败退空对象，与 Anthropic 翻译一致。
                        json!({})
                    });
                    let mut call = json!({"name": c.name, "args": args});
                    if compat.send_tool_call_id {
                        call["id"] = json!(c.id);
                    }
                    // 签名必须与 functionCall 在同一个 part 上（pi google-shared），
                    // 不挪到别的 part、不跨调用合并；非法值不发送。
                    let mut part = json!({"functionCall": call});
                    if let Some(sig) = c
                        .thought_signature
                        .as_deref()
                        .filter(|s| valid_thought_signature(s))
                    {
                        part["thoughtSignature"] = json!(sig);
                    }
                    parts.push(part);
                }
                if !parts.is_empty() {
                    contents.push(json!({"role": "model", "parts": parts}));
                }
            }

            Msg::Tool {
                call_id,
                is_error,
                content,
            } => {
                let name = call_names.get(call_id.as_str()).copied().unwrap_or("");
                let response = if *is_error {
                    json!({"error": content})
                } else {
                    json!({"output": content})
                };
                let mut func_resp = json!({
                    "name": name,
                    "response": response,
                });
                if compat.send_tool_call_id {
                    func_resp["id"] = json!(call_id);
                }
                let part = json!({"functionResponse": func_resp});

                // 连续工具结果合并进同一个 user 轮（pi 同款合并）。
                let merged = contents.last_mut().and_then(|last| {
                    if last.get("role").and_then(Value::as_str) == Some("user") {
                        last.get_mut("parts")?.as_array_mut()
                    } else {
                        None
                    }
                });
                if let Some(parts) = merged {
                    let is_func_turn = parts.iter().any(|p| p.get("functionResponse").is_some());
                    if is_func_turn {
                        parts.push(part);
                        continue;
                    }
                }
                contents.push(json!({"role": "user", "parts": [part]}));
            }

            // 已并入 systemInstruction。
            Msg::Summary(_) | Msg::Context(_) => {}
        }
    }

    let mut body = json!({
        "contents": contents,
    });
    if !system_parts.is_empty() {
        body["systemInstruction"] = json!({
            "parts": [{"text": system_parts.join("\n\n")}]
        });
    }

    if !request.tools.is_empty() {
        let decls: Vec<Value> = request
            .tools
            .iter()
            .map(|t| {
                let schema: Value = serde_json::from_str(&t.json_schema)
                    .unwrap_or_else(|_| json!({"type": "object"}));
                json!({
                    "name": t.name,
                    "description": t.description,
                    "parametersJsonSchema": schema,
                })
            })
            .collect();
        body["tools"] = json!([{"functionDeclarations": decls}]);
        let mode = match request.options.tool_choice {
            ToolChoice::Auto => "AUTO",
            ToolChoice::None => "NONE",
        };
        body["toolConfig"] = json!({"functionCallingConfig": {"mode": mode}});
    }

    if let Some(thinking) = thinking_config(model, request.options.thinking, compat.thinking) {
        body["generationConfig"] = json!({"thinkingConfig": thinking});
    }

    super::sampling::apply_google_generation_config(&mut body, request.options.temperature);

    body
}

/// 旧 budget 线的逐模型思考预算（pi `getGoogleBudget`）。
/// 仅 2.5 系列有官方分档表；其余模型返回 `-1`（Google 动态决定）。`xhigh/max` 止于 high 档。
fn google_budget(model: &str, level: ThinkingLevel) -> i32 {
    let id = model.to_ascii_lowercase();
    // 顺序与 pi 一致：先 pro，再 flash-lite（其 id 也含 "flash"），最后普通 flash。
    let table: Option<[i32; 4]> = if id.contains("2.5-pro") {
        Some([128, 2048, 8192, 32768])
    } else if id.contains("2.5-flash-lite") {
        Some([512, 2048, 8192, 24576])
    } else if id.contains("2.5-flash") {
        Some([128, 2048, 8192, 24576])
    } else {
        None
    };
    let high = match level {
        ThinkingLevel::Minimal => 0,
        ThinkingLevel::Low => 1,
        ThinkingLevel::Medium => 2,
        ThinkingLevel::High | ThinkingLevel::XHigh | ThinkingLevel::Max => 3,
        ThinkingLevel::Off => return 0,
    };
    match table {
        Some(b) => b[high],
        None => -1,
    }
}

fn thinking_config(
    model: &str,
    level: Option<ThinkingLevel>,
    mode: GoogleThinkingMode,
) -> Option<Value> {
    let level = level?;
    match mode {
        GoogleThinkingMode::None => None,
        GoogleThinkingMode::Budget => match level {
            // 关闭分支不带 includeThoughts（对齐 pi disabled config）。
            ThinkingLevel::Off => Some(json!({"thinkingBudget": 0})),
            _ => Some(json!({
                "thinkingBudget": google_budget(model, level),
                "includeThoughts": true,
            })),
        },
        GoogleThinkingMode::Level => {
            // off 的离散档禁用形态依赖逐模型支持表；数据缺失时不臆造字段，省略即模型默认。
            let wire = match level {
                ThinkingLevel::Off => return None,
                ThinkingLevel::Minimal => "MINIMAL",
                ThinkingLevel::Low => "LOW",
                ThinkingLevel::Medium => "MEDIUM",
                ThinkingLevel::High => "HIGH",
                ThinkingLevel::XHigh | ThinkingLevel::Max => "XHIGH",
            };
            Some(json!({"thinkingLevel": wire, "includeThoughts": true}))
        }
    }
}

/// pi `isValidThoughtSignature`：Google 签名是 TYPE_BYTES 的 base64，兼容标准与
/// URL-safe 字符集，长度为 4 的倍数、结尾最多两个 `=`。非法值不回传，避免把普通
/// 文本误当签名导致请求 400。
/// 厂商回放块 kind：值为按线上顺序保存的 Google text/thought parts。
pub(crate) const GOOGLE_PARTS_KIND: &str = "google-parts";

/// 从账本 reasoning 块还原 Google 出站 parts；无原生块时返回 `None`，
/// 由调用方回退到合并后的可见文本。
fn google_outbound_parts(reasoning: &[crate::types::ReasoningBlock]) -> Option<Vec<Value>> {
    let block = reasoning.iter().find(|b| b.kind == GOOGLE_PARTS_KIND)?;
    let arr = block.payload.get("parts").and_then(Value::as_array)?;
    let mut out = Vec::with_capacity(arr.len());
    for p in arr {
        let text = p.get("text").and_then(Value::as_str).unwrap_or("");
        let thought = p.get("thought").and_then(Value::as_bool).unwrap_or(false);
        let sig = p
            .get("thoughtSignature")
            .and_then(Value::as_str)
            .filter(|s| valid_thought_signature(s));
        // 对齐 pi：空文本 / 空思考仅在带合法签名时保留为占位 part。
        if text.trim().is_empty() && sig.is_none() {
            continue;
        }
        let mut part = if thought {
            json!({ "thought": true, "text": text })
        } else {
            json!({ "text": text })
        };
        if let Some(s) = sig {
            part["thoughtSignature"] = json!(s);
        }
        out.push(part);
    }
    Some(out)
}

fn valid_thought_signature(sig: &str) -> bool {
    let bytes = sig.as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return false;
    }
    let padding = bytes.iter().rev().take_while(|&&c| c == b'=').count();
    if padding > 2 || padding == bytes.len() {
        return false;
    }
    bytes[..bytes.len() - padding]
        .iter()
        .all(|&c| c.is_ascii_alphanumeric() || matches!(c, b'+' | b'/' | b'_' | b'-'))
}

#[derive(Default)]
struct TextBlock {
    index: u32,
    buffer: String,
    /// pi `retainThoughtSignature`：签名可能只在该 part 的首帧或末帧出现，
    /// 空帧不得覆盖已收到的非空签名。
    signature: Option<String>,
}

/// 一个需跨轮回放的 Google 文本 / 思考 part（pi content block 的 Google 形态）。
#[derive(Debug, Clone)]
struct ReplayPart {
    thought: bool,
    text: String,
    signature: Option<String>,
}

/// Google 流式响应翻译器。每个 SSE data 帧是一个 `GenerateContentResponse`。
#[derive(Default)]
pub struct GoogleStreamTranslator {
    next_index: u32,
    text: Option<TextBlock>,
    thinking: Option<TextBlock>,
    /// 已产出的工具调用 id，用于检测模型给出的重复 id。工具调用整包到达、立即发完 end，
    /// 无需缓存参数，只留 id 去重。
    tool_ids: Vec<String>,
    saw_tool: bool,
    /// 已闭合的文本 / 思考 part，按到达顺序；Done 时打包成厂商回放块。
    replay_parts: Vec<ReplayPart>,
    usage: Option<Usage>,
    finish: Option<Result<DoneReason, String>>,
    block_error: Option<String>,
    terminal: bool,
}

impl GoogleStreamTranslator {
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
            term: crate::types::ErrorTerm::Error,
            error: ModelError::new(code, message),
        }
    }

    pub fn accept(&mut self, chunk: &Value) -> Vec<ModelEvent> {
        let mut events = Vec::new();

        if let Some(feedback) = chunk.get("promptFeedback") {
            if let Some(reason) = feedback.get("blockReason").and_then(Value::as_str) {
                let detail = feedback
                    .get("blockReasonMessage")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                self.block_error = Some(
                    format!("Google 提示被拦截: {reason} {detail}")
                        .trim()
                        .to_string(),
                );
            }
        }

        if let Some(usage) = parse_usage(chunk) {
            self.usage = Some(usage);
        }

        if self.finish.is_some() {
            return events;
        }

        let Some(candidate) = chunk
            .get("candidates")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
        else {
            return events;
        };

        if let Some(parts) = candidate
            .pointer("/content/parts")
            .and_then(Value::as_array)
        {
            for part in parts {
                self.accept_part(part, &mut events);
            }
        }

        if let Some(reason) = candidate.get("finishReason").and_then(Value::as_str) {
            self.close_blocks(&mut events);
            self.finish = Some(map_finish_reason(reason, self.saw_tool));
        }

        events
    }

    fn accept_part(&mut self, part: &Value, events: &mut Vec<ModelEvent>) {
        let part_signature = part
            .get("thoughtSignature")
            .and_then(Value::as_str)
            .filter(|s| valid_thought_signature(s))
            .map(str::to_string);
        let is_thinking = part
            .get("thought")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        if let Some(text) = part.get("text").and_then(Value::as_str) {
            if is_thinking {
                self.push_thinking(text, events);
                if let (Some(b), Some(sig)) = (self.thinking.as_mut(), &part_signature) {
                    b.signature = Some(sig.clone());
                }
            } else {
                self.push_text(text, events);
                if let (Some(b), Some(sig)) = (self.text.as_mut(), &part_signature) {
                    b.signature = Some(sig.clone());
                }
            }
            return;
        }

        // 仅有签名、没有文本键的占位 part（pi：Gemini 可能用空文本 part 承载签名，
        // 丢弃会断思考链）。优先挂到同类型仍开放的块，否则作为空 part 保序留存。
        if let Some(sig) = part_signature {
            let attached = if is_thinking {
                if let Some(b) = self.thinking.as_mut() {
                    b.signature = Some(sig.clone());
                    true
                } else {
                    false
                }
            } else if let Some(b) = self.text.as_mut() {
                b.signature = Some(sig.clone());
                true
            } else {
                false
            };
            if !attached {
                self.replay_parts.push(ReplayPart {
                    thought: is_thinking,
                    text: String::new(),
                    signature: Some(sig),
                });
            }
        }

        if let Some(call) = part.get("functionCall") {
            self.close_text(events);
            self.close_thinking(events);

            let name = call.get("name").and_then(Value::as_str).unwrap_or("");
            let args = call
                .get("args")
                .map(|v| {
                    if v.is_string() {
                        v.as_str().unwrap_or("").to_string()
                    } else {
                        v.to_string()
                    }
                })
                .unwrap_or_else(|| "{}".to_string());

            let seq = self.tool_ids.len() as u64;
            let given_id = call
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            let duplicate = given_id
                .map(|gid| self.tool_ids.iter().any(|id| id == gid))
                .unwrap_or(false);
            let id = match given_id {
                Some(id) if !duplicate => id.to_string(),
                _ => fallback_tool_id(name, seq),
            };

            let index = self.alloc_index();
            self.tool_ids.push(id.clone());
            self.saw_tool = true;

            events.push(ModelEvent::ToolCallStart {
                index,
                id: Some(id.clone()),
                name: Some(name.to_string()),
            });
            events.push(ModelEvent::ToolCallDelta {
                index,
                arguments_delta: args.clone(),
            });
            events.push(ModelEvent::ToolCallEnd {
                index,
                call: ToolCall {
                    id,
                    name: name.to_string(),
                    arguments: args,
                    // 签名与该 functionCall part 同级到达，绑在本调用上；
                    // 非法 / 缺失则为 None，不跨 part 挪用。
                    thought_signature: part
                        .get("thoughtSignature")
                        .and_then(Value::as_str)
                        .filter(|s| valid_thought_signature(s))
                        .map(str::to_string),
                },
            });
        }
    }

    fn push_text(&mut self, piece: &str, events: &mut Vec<ModelEvent>) {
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

    fn close_text(&mut self, events: &mut Vec<ModelEvent>) {
        if let Some(b) = self.text.take() {
            events.push(ModelEvent::TextEnd {
                index: b.index,
                content: b.buffer.clone(),
            });
            if !b.buffer.is_empty() || b.signature.is_some() {
                self.replay_parts.push(ReplayPart {
                    thought: false,
                    text: b.buffer,
                    signature: b.signature,
                });
            }
        }
    }

    fn close_thinking(&mut self, events: &mut Vec<ModelEvent>) {
        if let Some(b) = self.thinking.take() {
            events.push(ModelEvent::ThinkingEnd {
                index: b.index,
                content: b.buffer.clone(),
            });
            if !b.buffer.is_empty() || b.signature.is_some() {
                self.replay_parts.push(ReplayPart {
                    thought: true,
                    text: b.buffer,
                    signature: b.signature,
                });
            }
        }
    }

    fn close_blocks(&mut self, events: &mut Vec<ModelEvent>) {
        self.close_text(events);
        self.close_thinking(events);
        // 工具调用在到达时已立即发 end，无需补发。
    }

    fn had_content(&self) -> bool {
        self.text.as_ref().is_some_and(|b| !b.buffer.is_empty())
            || self.thinking.as_ref().is_some_and(|b| !b.buffer.is_empty())
            || !self.tool_ids.is_empty()
    }

    /// 把按序闭合的文本/思考 part 打包成一个厂商不透明回放块。
    /// 内核不解释其结构，出站时由 Google 翻译器原样还原到同级 part。
    fn google_replay_blocks(&self) -> Vec<crate::types::ReasoningBlock> {
        if self.replay_parts.is_empty() {
            return Vec::new();
        }
        let parts: Vec<Value> = self
            .replay_parts
            .iter()
            .map(|p| {
                let mut part = json!({ "text": p.text });
                if p.thought {
                    part["thought"] = json!(true);
                }
                if let Some(sig) = p
                    .signature
                    .as_deref()
                    .filter(|s| valid_thought_signature(s))
                {
                    part["thoughtSignature"] = json!(sig);
                }
                part
            })
            .collect();
        vec![crate::types::ReasoningBlock {
            kind: GOOGLE_PARTS_KIND.to_string(),
            payload: json!({ "parts": parts }),
        }]
    }
}

impl crate::llm::driver::FrameDecoder for GoogleStreamTranslator {
    fn feed(&mut self, payload: &str) -> Vec<ModelEvent> {
        match serde_json::from_str::<Value>(payload) {
            Ok(chunk) => self.accept(&chunk),
            Err(_) => {
                self.terminal = true;
                vec![Self::error_event(
                    ErrorCode::Server,
                    "无法解析 Google 返回的 SSE 数据帧".to_string(),
                )]
            }
        }
    }

    fn finish(&mut self) -> Vec<ModelEvent> {
        if self.terminal {
            return Vec::new();
        }
        self.terminal = true;

        // 安全 / 提示拦截优先作为错误终态（pi 在缺少正常 finish 时抛出 block 原因）。
        if let Some(message) = self.block_error.take() {
            if self.finish.is_none() {
                return vec![Self::error_event(ErrorCode::InvalidRequest, message)];
            }
        }

        let replay = self.google_replay_blocks();
        match self.finish.take() {
            Some(Ok(reason)) => vec![ModelEvent::Done {
                reason,
                usage: self.usage.take(),
                replay,
            }],
            Some(Err(message)) => vec![Self::error_event(ErrorCode::Server, message)],
            None => {
                let (code, message) = if self.had_content() {
                    (ErrorCode::Server, "Google 流在 finishReason 前中断")
                } else {
                    (ErrorCode::EmptyResponse, "Google 未返回任何内容")
                };
                vec![Self::error_event(code, message.to_string())]
            }
        }
    }
}

/// Google `FinishReason` → 统一结束原因。`STOP` 但本轮有工具调用时改判 `ToolUse`。
fn map_finish_reason(reason: &str, saw_tool: bool) -> Result<DoneReason, String> {
    match reason {
        "STOP" => Ok(if saw_tool {
            DoneReason::ToolUse
        } else {
            DoneReason::Stop
        }),
        "MAX_TOKENS" | "CONTINUATION" => Ok(DoneReason::Length),
        // SAFETY / RECITATION / MALFORMED_* / 其他枚举在 pi 均归为 error 停止。
        other => Err(format!("Google 以异常原因停止: {other}")),
    }
}

fn parse_usage(chunk: &Value) -> Option<Usage> {
    let meta = chunk.get("usageMetadata")?;
    let prompt = meta
        .get("promptTokenCount")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cached = meta
        .get("cachedContentTokenCount")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        .min(prompt);
    let candidates = meta
        .get("candidatesTokenCount")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let thoughts = meta
        .get("thoughtsTokenCount")
        .and_then(Value::as_u64)
        .unwrap_or(0);

    Some(Usage {
        input_tokens: prompt.saturating_sub(cached),
        output_tokens: candidates + thoughts,
        reasoning_tokens: (thoughts > 0).then_some(thoughts),
        cache_read_tokens: (cached > 0).then_some(cached),
        cache_write_tokens: None,
    })
}

/// 模型未给合法 id（或 id 重复）时，按函数名 + 序号派生稳定 id；清洗为 Google 可接受字符。
fn fallback_tool_id(name: &str, seq: u64) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .take(40)
        .collect();
    format!("{cleaned}_{seq}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::driver::FrameDecoder;
    use crate::types::ToolSpec;

    fn feed(t: &mut GoogleStreamTranslator, payload: &str) -> Vec<ModelEvent> {
        t.feed(payload)
    }

    #[test]
    fn thought_and_text_parts_without_done_sentinel() {
        let mut t = GoogleStreamTranslator::new();
        let mut events = Vec::new();
        events.extend(feed(
            &mut t,
            r#"{"candidates":[{"content":{"role":"model","parts":[{"thought":true,"text":"思考"}]}}]}"#,
        ));
        events.extend(feed(
            &mut t,
            r#"{"candidates":[{"content":{"role":"model","parts":[{"text":"回答"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":20,"candidatesTokenCount":2,"thoughtsTokenCount":1,"cachedContentTokenCount":5}}"#,
        ));
        events.extend(t.finish());

        assert!(events.iter().any(|e| matches!(
            e,
            ModelEvent::ThinkingEnd { content, .. } if content == "思考"
        )));
        assert!(events.iter().any(|e| matches!(
            e,
            ModelEvent::TextEnd { content, .. } if content == "回答"
        )));
        match events.last().unwrap() {
            ModelEvent::Done { reason, usage, .. } => {
                assert_eq!(*reason, DoneReason::Stop);
                let u = usage.as_ref().unwrap();
                assert_eq!(u.input_tokens, 15);
                assert_eq!(u.output_tokens, 3);
                assert_eq!(u.reasoning_tokens, Some(1));
                assert_eq!(u.cache_read_tokens, Some(5));
            }
            other => panic!("期望 Done，实际 {other:?}"),
        }
    }

    #[test]
    fn function_call_is_whole_and_stop_reclassified_to_tool_use() {
        let mut t = GoogleStreamTranslator::new();
        let chunk = json!({
            "candidates": [{
                "content": {"parts": [
                    {"functionCall": {"name": "f", "args": {"a": 1}}}
                ]},
                "finishReason": "STOP"
            }]
        })
        .to_string();
        let events = feed(&mut t, &chunk);
        // finishReason 与 part 同帧：先处理 part 再映射 reason。
        let start = events
            .iter()
            .any(|e| matches!(e, ModelEvent::ToolCallStart { .. }));
        let end = events.iter().find_map(|e| match e {
            ModelEvent::ToolCallEnd { call, .. } => Some(call.clone()),
            _ => None,
        });
        assert!(start);
        let call = end.unwrap();
        assert_eq!(call.name, "f");
        assert_eq!(call.arguments, r#"{"a":1}"#);
        assert_eq!(call.id, "f_0");

        let done = t.finish();
        assert!(matches!(
            done.last(),
            Some(ModelEvent::Done {
                reason: DoneReason::ToolUse,
                ..
            })
        ));
    }

    #[test]
    fn function_call_signature_is_captured_on_same_call_only_when_valid() {
        let sig = "c2lnbmF0dXJl"; // 合法 base64 形态。
        let mut t = GoogleStreamTranslator::new();
        let chunk = json!({
            "candidates": [{
                "content": {"parts": [
                    {"functionCall": {"name": "f", "args": {}}, "thoughtSignature": sig}
                ]}
            }]
        })
        .to_string();
        let events = feed(&mut t, &chunk);
        let call = events.iter().find_map(|e| match e {
            ModelEvent::ToolCallEnd { call, .. } => Some(call.clone()),
            _ => None,
        });
        assert_eq!(call.unwrap().thought_signature.as_deref(), Some(sig));

        // 非法签名（长度不是 4 的倍数 / 含非法字符）不保留，避免回传触发 400。
        for bad in ["abc", "not base64!!"] {
            let mut t2 = GoogleStreamTranslator::new();
            let chunk = json!({
                "candidates": [{
                    "content": {"parts": [
                        {"functionCall": {"name": "g", "args": {}}, "thoughtSignature": bad}
                    ]}
                }]
            })
            .to_string();
            let events = feed(&mut t2, &chunk);
            let call = events.iter().find_map(|e| match e {
                ModelEvent::ToolCallEnd { call, .. } => Some(call.clone()),
                _ => None,
            });
            assert_eq!(call.unwrap().thought_signature, None, "{bad} 应被判非法");
        }
    }

    #[test]
    fn function_call_signature_replayed_on_same_part() {
        let sig = "c2lnbmF0dXJl";
        let request = ModelRequest {
            system: None,
            messages: vec![Msg::Assistant {
                text: None,
                calls: vec![ToolCall {
                    id: "f_0".into(),
                    name: "f".into(),
                    arguments: "{}".into(),
                    thought_signature: Some(sig.into()),
                }],
                reasoning: vec![],
            }],
            tools: vec![],
            options: crate::types::CallOptions::default(),
        };
        let body = build_request_body("gemini-3-flash", &request, &GoogleCompat::default());
        let part = &body["contents"][0]["parts"][0];
        // 签名与 functionCall 同级、同一个 part，而不是塞进 functionCall 内或另起 part。
        assert_eq!(part["functionCall"]["name"], json!("f"));
        assert_eq!(part["thoughtSignature"], json!(sig));

        // 无签名时不发送该字段。
        let unsigned = ModelRequest {
            messages: vec![Msg::Assistant {
                text: None,
                calls: vec![ToolCall {
                    id: "f_0".into(),
                    name: "f".into(),
                    arguments: "{}".into(),
                    thought_signature: None,
                }],
                reasoning: vec![],
            }],
            ..request.clone()
        };
        let body2 = build_request_body("gemini-3-flash", &unsigned, &GoogleCompat::default());
        assert!(body2["contents"][0]["parts"][0]
            .get("thoughtSignature")
            .is_none());
    }

    #[test]
    fn text_and_thought_signatures_replayed_on_their_own_parts() {
        let sig = "c2lnbmF0dXJl";
        let native = crate::types::ReasoningBlock {
            kind: GOOGLE_PARTS_KIND.to_string(),
            payload: json!({ "parts": [
                {"thought": true, "text": "想一想", "thoughtSignature": sig},
                {"text": "回答", "thoughtSignature": sig},
                {"text": "   "},
                {"text": "", "thoughtSignature": sig},
            ]}),
        };
        let request = ModelRequest {
            system: None,
            messages: vec![Msg::Assistant {
                // 即使合并文本存在，也以原生 parts 为准，避免重复输出。
                text: Some("回答".into()),
                calls: vec![],
                reasoning: vec![native],
            }],
            tools: vec![],
            options: crate::types::CallOptions::default(),
        };
        let body = build_request_body("gemini-3-flash", &request, &GoogleCompat::default());
        let parts = &body["contents"][0]["parts"];
        let arr = parts.as_array().unwrap();
        // 纯空白且无签名的占位被丢弃；空文本但带签名的占位保留。
        assert_eq!(arr.len(), 3);

        assert_eq!(arr[0]["thought"], json!(true));
        assert_eq!(arr[0]["text"], json!("想一想"));
        assert_eq!(arr[0]["thoughtSignature"], json!(sig));

        assert!(arr[1].get("thought").is_none());
        assert_eq!(arr[1]["text"], json!("回答"));
        assert_eq!(arr[1]["thoughtSignature"], json!(sig));

        assert!(arr[2].get("thought").is_none());
        assert_eq!(arr[2]["text"], json!(""));
        assert_eq!(arr[2]["thoughtSignature"], json!(sig));
    }

    #[test]
    fn inbound_text_signature_packed_into_done_replay_block() {
        let mut t = GoogleStreamTranslator::new();
        let payload = r#"{"candidates":[{"content":{"role":"model","parts":[{"text":"回答","thoughtSignature":"c2lnbmF0dXJl"}]},"finishReason":"STOP"}]}"#;
        let mut events = feed(&mut t, payload);
        // Google 的 Done 在流关闭 finish() 时才发出。
        events.extend(crate::llm::driver::FrameDecoder::finish(&mut t));
        let replay = events
            .into_iter()
            .find_map(|e| match e {
                ModelEvent::Done { replay, .. } => Some(replay),
                _ => None,
            })
            .expect("应收到 Done");
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].kind, GOOGLE_PARTS_KIND);
        let parts = &replay[0].payload["parts"];
        assert_eq!(parts[0]["text"], json!("回答"));
        assert_eq!(parts[0]["thoughtSignature"], json!("c2lnbmF0dXJl"));
    }

    #[test]
    fn uses_thinking_level_follows_pi_generation_rules() {
        // Gemini 3 各小版本 / 预览名。
        for id in [
            "gemini-3-flash-preview",
            "gemini-3-pro-preview",
            "gemini-3.1-pro-preview",
            "gemini-3.8-flash",
        ] {
            assert!(uses_google_thinking_level(id), "{id} 应用 thinkingLevel");
        }

        // 主版本 >=4，允许网关前缀与 -live 形态。
        assert!(uses_google_thinking_level("randomprefix-gemini-4-argon"));
        assert!(uses_google_thinking_level("gemini-5-pro"));
        assert!(uses_google_thinking_level("gemini-live-4-flash"));

        // 两个 latest 别名与 Gemma 4 两种命名。
        assert!(uses_google_thinking_level("gemini-flash-latest"));
        assert!(uses_google_thinking_level("gemini-flash-lite-latest"));
        assert!(uses_google_thinking_level("gemma-4-it"));
        assert!(uses_google_thinking_level("gemma4"));

        // 旧 2.5 系与 Gemma 3 仍走 budget。
        assert!(!uses_google_thinking_level("gemini-2.5-pro"));
        assert!(!uses_google_thinking_level("gemini-2.5-flash"));
        assert!(!uses_google_thinking_level("gemma-3"));
        assert!(!uses_google_thinking_level("some-other-model"));
    }

    #[test]
    fn safety_finish_is_error() {
        let mut t = GoogleStreamTranslator::new();
        feed(&mut t, r#"{"candidates":[{"finishReason":"SAFETY"}]}"#);
        let events = t.finish();
        assert!(matches!(
            &events[0],
            ModelEvent::Error {
                error: ModelError {
                    code: ErrorCode::Server,
                    ..
                },
                ..
            }
        ));
    }

    #[test]
    fn empty_close_is_empty_response() {
        let mut t = GoogleStreamTranslator::new();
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
    fn reused_id_is_resolved_against_its_own_assistant_batch() {
        let mut messages = vec![Msg::User("run tools".into())];
        for name in ["first", "second"] {
            messages.push(Msg::Assistant {
                text: None,
                calls: vec![ToolCall {
                    id: "same".into(),
                    name: name.into(),
                    arguments: "{}".into(),
                    thought_signature: None,
                }],
                reasoning: vec![],
            });
            messages.push(Msg::Tool {
                call_id: "same".into(),
                is_error: false,
                content: name.into(),
            });
        }
        let request = ModelRequest {
            system: None,
            messages,
            tools: vec![],
            options: Default::default(),
        };
        let body = build_request_body("gemini", &request, &GoogleCompat::default());
        assert_eq!(
            body["contents"][2]["parts"][0]["functionResponse"]["name"],
            "first"
        );
        assert_eq!(
            body["contents"][4]["parts"][0]["functionResponse"]["name"],
            "second"
        );
    }

    #[test]
    fn request_merges_system_tool_results_and_function_name() {
        let request = ModelRequest {
            system: Some("sys".into()),
            messages: vec![
                Msg::Context("ctx".into()),
                Msg::User("do".into()),
                Msg::Assistant {
                    text: None,
                    calls: vec![ToolCall {
                        id: "c1".into(),
                        name: "lookup".into(),
                        arguments: "{}".into(),
                        thought_signature: None,
                    }],
                    reasoning: vec![],
                },
                Msg::Tool {
                    call_id: "c1".into(),
                    is_error: false,
                    content: "r1".into(),
                },
                Msg::Tool {
                    call_id: "c1".into(),
                    is_error: true,
                    content: "r2".into(),
                },
            ],
            tools: vec![ToolSpec {
                name: "lookup".into(),
                description: "d".into(),
                json_schema: r#"{"type":"object"}"#.into(),
            }],
            options: crate::types::CallOptions {
                thinking: Some(ThinkingLevel::XHigh),
                tool_choice: ToolChoice::None,
                ..Default::default()
            },
        };

        let body = build_request_body(
            "gemini",
            &request,
            &GoogleCompat {
                thinking: GoogleThinkingMode::Level,
                send_tool_call_id: false,
            },
        );

        // system + ctx 合并；contents = user、model、合并后的 tool 轮 = 3。
        let sys = body["systemInstruction"]["parts"][0]["text"]
            .as_str()
            .unwrap();
        assert!(sys.contains("sys") && sys.contains("ctx"));
        let contents = body["contents"].as_array().unwrap();
        assert_eq!(contents.len(), 3);

        let tool_parts = contents[2]["parts"].as_array().unwrap();
        assert_eq!(tool_parts.len(), 2);
        let resp0 = &tool_parts[0]["functionResponse"];
        assert_eq!(resp0["name"], json!("lookup"));
        assert_eq!(resp0["response"]["output"], json!("r1"));
        let resp1 = &tool_parts[1]["functionResponse"];
        assert_eq!(resp1["response"]["error"], json!("r2"));
        assert!(resp0.get("id").is_none());

        assert_eq!(
            body["tools"][0]["functionDeclarations"][0]["name"],
            json!("lookup")
        );
        assert_eq!(
            body["toolConfig"]["functionCallingConfig"]["mode"],
            json!("NONE")
        );
        assert_eq!(
            body["generationConfig"]["thinkingConfig"]["thinkingLevel"],
            json!("XHIGH")
        );
        // 启用思考时要求回传思考块摘要（pi includeThoughts）。
        assert_eq!(
            body["generationConfig"]["thinkingConfig"]["includeThoughts"],
            json!(true)
        );
    }

    #[test]
    fn budget_table_matches_pi_per_family() {
        use ThinkingLevel::*;
        // 2.5-pro：128/2048/8192/32768，xhigh/max 止于 high。
        assert_eq!(google_budget("gemini-2.5-pro", Minimal), 128);
        assert_eq!(google_budget("gemini-2.5-pro", Low), 2048);
        assert_eq!(google_budget("gemini-2.5-pro", Medium), 8192);
        assert_eq!(google_budget("gemini-2.5-pro", High), 32768);
        assert_eq!(google_budget("gemini-2.5-pro", Max), 32768);
        // flash-lite 先于 flash 命中：512 起步、high 24576。
        assert_eq!(google_budget("gemini-2.5-flash-lite", Minimal), 512);
        assert_eq!(google_budget("gemini-2.5-flash-lite", High), 24576);
        // 普通 flash：128 起步。
        assert_eq!(google_budget("gemini-2.5-flash", Minimal), 128);
        // 其它模型用动态 -1。
        assert_eq!(google_budget("gemini-3-pro", High), -1);
    }
}
