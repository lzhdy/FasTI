//! Amazon Bedrock ConverseStream 协议翻译员（pi `bedrock-converse-stream` 的 Rust 对应）。
//!
//! Bedrock 不是 SSE：线上是 AWS 签名的 HTTP/2 + 二进制 event-stream，由传输层
//! （官方 AWS SDK / SigV4 + event-stream 解码）负责建连、签名与拆帧；拆出的每个事件是
//! `(事件类型, JSON 负载)`，本模块只做这层之后的纯翻译，因此可用录制 JSON 离线测试，
//! 不依赖 AWS 凭证与网络。
//!
//! 已对齐 pi 的确定性部分：
//! - 请求：顶层 `system`、Converse `messages` 块、连续工具结果合并为一条 user、
//!   `toolSpec.inputSchema.json`、`toolChoice`、`inferenceConfig.maxTokens`、
//!   Claude `cachePoint` 与思考预算；
//! - 响应：`messageStart` / `contentBlockStart/Delta/Stop` / `messageStop` / `metadata`
//!   → 统一 [`ModelEvent`]。注意文本与思考块**没有 start 帧**，首个增量惰性发 start；
//! - 用量：`inputTokens/outputTokens/cacheReadInputTokens/cacheWriteInputTokens`；
//! - 结束原因：`end_turn/stop_sequence/max_tokens/model_context_window_exceeded/tool_use`。
//!
//! 与 pi 的已知表示差异（内核消息模型尚未承载，不臆造字段）：
//! - 加密 / 签名思考块（`reasoningContent.signature`、`redactedContent`）只产出思考文本增量，
//!   不跨轮回放签名；[`crate::types::Msg::Assistant`] 当前没有 thinking 字段。
//! - 模型家族能力判定（adaptive thinking、strict tool、GovCloud beta、图片块、代理）依赖
//!   尚未转换的模型能力目录与外层传输，这里通过 [`BedrockCompat`] 显式开关 / 映射接入，
//!   不按模型 id 写死表。

use std::collections::BTreeMap;

use serde_json::{json, Value};

use crate::types::{
    CacheRetention, DoneReason, ErrorCode, ErrorTerm, ModelError, ModelEvent, ModelRequest, Msg,
    ThinkingLevel, ToolCall, ToolChoice, Usage,
};

const EMPTY_TEXT_PLACEHOLDER: &str = "<empty>";

/// Bedrock 思考字段的下发策略。不同模型家族在 `additionalModelRequestFields` 里的形状不同，
/// 能力目录转换前由装配按模型显式选择，不在这里猜模型 id。
#[derive(Debug, Clone, Default)]
pub enum BedrockReasoning {
    /// 不发思考字段（默认）。
    #[default]
    None,
    /// Claude 系：`thinking={type:"enabled",budget_tokens}`，预算按 pi 默认表。
    ClaudeBudget,
    /// 扁平 `reasoning_effort`（Kimi / gpt-oss 等）；字符串由装配按能力表给出，
    /// 可包含 `Off`（pi 对部分家族即使 off 也显式发值，避免模型自行 max）。
    FlatEffort(Vec<(ThinkingLevel, String)>),
}

/// Bedrock 端点 / 模型家族能力开关（对应 pi 从模型目录与 env 计算的 compat 位）。
#[derive(Debug, Clone, Default)]
pub struct BedrockCompat {
    /// 是否支持提示缓存点 `cachePoint`（仅受支持的 Claude 模型）。默认 false，不臆造。
    pub supports_prompt_caching: bool,
    /// 是否支持缓存点 `ttl="1h"`（长缓存）。
    pub supports_long_cache_ttl: bool,
    /// 思考字段形状。
    pub reasoning: BedrockReasoning,
}

/// 构造 ConverseStream 请求体（不含 `modelId`：模型在 URL 路径，见 [`converse_stream_url`]）。
///
/// `max_output_tokens` 为可选输出上限：pi 仅对 Claude 用 `model.maxTokens`，其它家族可不发，
/// 因此由网关装配按模型目录显式传入，不全局硬编码。
pub fn build_request_body(
    max_output_tokens: Option<u32>,
    request: &ModelRequest,
    compat: &BedrockCompat,
) -> Value {
    let retention = request.options.cache.unwrap_or(CacheRetention::Short);
    let use_cache = compat.supports_prompt_caching && retention != CacheRetention::None;

    // Bedrock 只有顶层 system；Summary/Context 与请求级 system 合并为同一段。
    let mut system_parts: Vec<String> = Vec::new();
    if let Some(text) = &request.system {
        if !text.is_empty() {
            system_parts.push(text.clone());
        }
    }

    let mut messages: Vec<Value> = Vec::new();
    for msg in &request.messages {
        match msg {
            Msg::Summary(text) | Msg::Context(text) => system_parts.push(text.clone()),
            Msg::User(text) => {
                for block in crate::llm::multimodal::bedrock_blocks(required_text(text), &[]) {
                    push_user_block(&mut messages, block);
                }
            }
            Msg::UserParts { text, images } => {
                for block in crate::llm::multimodal::bedrock_blocks(required_text(text), images) {
                    push_user_block(&mut messages, block);
                }
            }
            Msg::Tool {
                call_id,
                content,
                is_error,
            } => {
                let status = if *is_error { "error" } else { "success" };
                let text = if content.trim().is_empty() {
                    EMPTY_TEXT_PLACEHOLDER
                } else {
                    content.as_str()
                };
                push_user_block(
                    &mut messages,
                    json!({
                        "toolResult": {
                            "toolUseId": normalize_tool_call_id(call_id),
                            "content": [{"text": text}],
                            "status": status,
                        }
                    }),
                );
            }
            Msg::Assistant { text, calls, .. } => {
                let mut blocks = Vec::new();
                if let Some(text) = text {
                    if !text.trim().is_empty() {
                        blocks.push(json!({"text": text}));
                    }
                }
                for call in calls {
                    // toolUse.input 必须是 JSON 对象；残参 / 中止调用退化为空对象。
                    let input: Value =
                        serde_json::from_str(&call.arguments).unwrap_or_else(|_| json!({}));
                    blocks.push(json!({
                        "toolUse": {
                            "toolUseId": normalize_tool_call_id(&call.id),
                            "name": call.name,
                            "input": input,
                        }
                    }));
                }
                // Bedrock 拒绝空 content 的 assistant 消息（如被中止的轮次）。
                if !blocks.is_empty() {
                    messages.push(json!({"role": "assistant", "content": blocks}));
                }
            }
        }
    }

    // 缓存点：system 末尾 + 最后一条 user 末尾（对齐 pi 两处插入）。
    let mut system_blocks: Vec<Value> = system_parts
        .iter()
        .filter(|s| !s.is_empty())
        .map(|s| json!({"text": s}))
        .collect();
    if use_cache && !system_blocks.is_empty() {
        system_blocks.push(cache_point(retention, compat));
    }

    if use_cache {
        if let Some(last_user) = messages
            .iter_mut()
            .rev()
            .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))
        {
            if let Some(blocks) = last_user.get_mut("content").and_then(Value::as_array_mut) {
                blocks.push(cache_point(retention, compat));
            }
        }
    }

    let mut body = json!({"messages": messages});
    if !system_blocks.is_empty() {
        body["system"] = json!(system_blocks);
    }
    finalize_body(&mut body, max_output_tokens, request, compat);
    body
}

/// 把 inferenceConfig / toolConfig / additionalModelRequestFields 收尾进 body。
fn finalize_body(
    body: &mut Value,
    max_output_tokens: Option<u32>,
    request: &ModelRequest,
    compat: &BedrockCompat,
) {
    if let Some(max) = max_output_tokens {
        body["inferenceConfig"] = json!({"maxTokens": max});
    }
    // 在 maxTokens 建对象之后合并温度，避免整体赋值覆盖（pi inferenceConfig 同级字段）。
    super::sampling::apply_bedrock_inference_config(body, request.options.temperature);

    // pi：无工具或 toolChoice=none 时整个 toolConfig 不下发。
    if !request.tools.is_empty() && request.options.tool_choice != ToolChoice::None {
        let tools: Vec<Value> = request
            .tools
            .iter()
            .map(|t| {
                let schema: Value = serde_json::from_str(&t.json_schema)
                    .unwrap_or_else(|_| json!({"type": "object"}));
                json!({
                    "toolSpec": {
                        "name": t.name,
                        "description": t.description,
                        "inputSchema": {"json": schema},
                    }
                })
            })
            .collect();
        body["toolConfig"] = json!({
            "tools": tools,
            "toolChoice": {"auto": {}},
        });
    }

    if let Some(level) = request.options.thinking {
        if let Some(fields) = reasoning_fields(level, compat, max_output_tokens) {
            body["additionalModelRequestFields"] = fields;
        }
    }
}

/// 缓存点块；长缓存仅在 compat 支持时发 `ttl`。
fn cache_point(retention: CacheRetention, compat: &BedrockCompat) -> Value {
    let mut cp = json!({"type": "default"});
    if retention == CacheRetention::Long && compat.supports_long_cache_ttl {
        cp["ttl"] = json!("1h");
    }
    json!({"cachePoint": cp})
}

/// 思考统一档位 → Bedrock 模型附加字段。
fn reasoning_fields(
    level: ThinkingLevel,
    compat: &BedrockCompat,
    max_output_tokens: Option<u32>,
) -> Option<Value> {
    match &compat.reasoning {
        BedrockReasoning::None => None,
        BedrockReasoning::ClaudeBudget => {
            let budget = match level {
                ThinkingLevel::Off => return None,
                ThinkingLevel::Minimal => 1024,
                ThinkingLevel::Low => 2048,
                ThinkingLevel::Medium => 8192,
                // xhigh/max 在按预算收口的 Claude 上被夹到 high（pi 默认表）。
                ThinkingLevel::High | ThinkingLevel::XHigh | ThinkingLevel::Max => 16384,
            };
            // 显式输出上限时，思考与回答共享该额度，至少留 1024 给回答（pi
            // adjustMaxTokensForThinking）；空间不足以容纳最小预算则不发，避免 400。
            let budget = if let Some(max) = max_output_tokens {
                let fitted = budget.min(max.saturating_sub(1024));
                if fitted < 1024 {
                    return None;
                }
                fitted
            } else {
                budget
            };
            Some(json!({"thinking": {"type": "enabled", "budget_tokens": budget}}))
        }
        BedrockReasoning::FlatEffort(map) => map
            .iter()
            .find(|(lvl, _)| *lvl == level)
            .map(|(_, effort)| json!({"reasoning_effort": effort})),
    }
}

/// 非空文本原样；纯空白用 Bedrock 要求的占位文本（pi `createRequiredTextBlock`）。
fn required_text(text: &str) -> &str {
    if text.trim().is_empty() {
        EMPTY_TEXT_PLACEHOLDER
    } else {
        text
    }
}

/// Bedrock 工具 id 只允许字母数字与 `_-`，长度上限 64（pi `normalizeToolCallId`）。
pub fn normalize_tool_call_id(id: &str) -> String {
    let sanitized: String = id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.len() > 64 {
        sanitized[..64].to_string()
    } else {
        sanitized
    }
}

/// 向 messages 追加一个 user content 块；末条已是 user 则合并 content 数组。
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

/// Bedrock 流式事件翻译器。
///
/// 输入是已拆帧的 `(事件类型, 负载 JSON)`：事件类型对应 event-stream 的 `:event-type`
/// （`messageStart` / `contentBlockDelta` / ...），负载是该成员对象。连接关闭时由
/// [`BedrockTranslator::finish`] 产出唯一终态，且幂等。
#[derive(Default)]
pub struct BedrockTranslator {
    blocks: BTreeMap<u32, Block>,
    usage: Option<Usage>,
    /// `Ok(reason)` = messageStop 正常结束；`Err(message)` = 未知 / 错误 stopReason。
    stop: Option<Result<DoneReason, String>>,
    terminal: bool,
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

impl BedrockTranslator {
    pub fn new() -> Self {
        Self::default()
    }

    /// 处理一个 ConverseStream 事件，返回 0..n 个统一事件。
    pub fn accept(&mut self, event_type: &str, payload: &Value) -> Vec<ModelEvent> {
        if self.terminal {
            return Vec::new();
        }
        match event_type {
            // 角色校验由传输 / SDK 完成；messageStart 不产事件（Start 由建连成功时发一次）。
            "messageStart" => Vec::new(),
            "contentBlockStart" => self.on_block_start(payload),
            "contentBlockDelta" => self.on_block_delta(payload),
            "contentBlockStop" => self.on_block_stop(payload),
            "messageStop" => {
                if let Some(reason) = payload.get("stopReason").and_then(Value::as_str) {
                    self.stop = Some(map_stop_reason(reason));
                }
                Vec::new()
            }
            "metadata" => {
                if let Some(usage) = payload.get("usage") {
                    self.usage = Some(parse_usage(usage));
                }
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    /// 兼容 SDK 风格的单键枚举项（如 `{"contentBlockDelta": {...}}`），自动拆出类型。
    pub fn accept_item(&mut self, item: &Value) -> Vec<ModelEvent> {
        const KEYS: &[&str] = &[
            "messageStart",
            "contentBlockStart",
            "contentBlockDelta",
            "contentBlockStop",
            "messageStop",
            "metadata",
        ];
        for key in KEYS {
            if let Some(payload) = item.get(*key) {
                return self.accept(key, payload);
            }
        }
        Vec::new()
    }

    fn on_block_start(&mut self, event: &Value) -> Vec<ModelEvent> {
        let Some(index) = block_index(event) else {
            return Vec::new();
        };
        let start = event.get("start").cloned().unwrap_or(Value::Null);
        // 只有工具块显式 start；文本 / 思考块在首个 delta 惰性创建。
        if let Some(tool) = start.get("toolUse") {
            let id = tool
                .get("toolUseId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let name = tool
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let mut block = Block {
                kind: BlockKind::Tool,
                id: id.clone(),
                name: name.clone(),
                ..Default::default()
            };
            if id.is_empty() {
                block.id = fallback_tool_id(index);
            }
            self.blocks.insert(index, block);
            return vec![ModelEvent::ToolCallStart {
                index,
                id: Some(if id.is_empty() {
                    fallback_tool_id(index)
                } else {
                    id
                }),
                name: if name.is_empty() { None } else { Some(name) },
            }];
        }
        Vec::new()
    }

    fn on_block_delta(&mut self, event: &Value) -> Vec<ModelEvent> {
        let Some(index) = block_index(event) else {
            return Vec::new();
        };
        let Some(delta) = event.get("delta") else {
            return Vec::new();
        };
        let mut out = Vec::new();

        if let Some(piece) = delta.get("text").and_then(Value::as_str) {
            let block = self.ensure_block(index, BlockKind::Text, &mut out);
            block.buffer.push_str(piece);
            out.push(ModelEvent::TextDelta {
                index,
                delta: piece.to_string(),
            });
        } else if let Some(tool_input) = delta.pointer("/toolUse/input").and_then(Value::as_str) {
            if let Some(block) = self.blocks.get_mut(&index) {
                if block.kind == BlockKind::Tool {
                    block.buffer.push_str(tool_input);
                    out.push(ModelEvent::ToolCallDelta {
                        index,
                        arguments_delta: tool_input.to_string(),
                    });
                }
            }
        } else if let Some(piece) = delta
            .pointer("/reasoningContent/text")
            .and_then(Value::as_str)
        {
            // signature / redactedContent 依赖思考跨轮回放，当前消息模型不承载，显式忽略。
            let block = self.ensure_block(index, BlockKind::Thinking, &mut out);
            block.buffer.push_str(piece);
            out.push(ModelEvent::ThinkingDelta {
                index,
                delta: piece.to_string(),
            });
        }
        out
    }

    fn on_block_stop(&mut self, event: &Value) -> Vec<ModelEvent> {
        let Some(index) = block_index(event) else {
            return Vec::new();
        };
        let Some(block) = self.blocks.remove(&index) else {
            return Vec::new();
        };
        match block.kind {
            BlockKind::Text => vec![ModelEvent::TextEnd {
                index,
                content: block.buffer,
            }],
            BlockKind::Thinking => vec![ModelEvent::ThinkingEnd {
                index,
                content: block.buffer,
            }],
            BlockKind::Tool => vec![ModelEvent::ToolCallEnd {
                index,
                call: ToolCall {
                    id: block.id,
                    name: block.name,
                    arguments: block.buffer,
                    thought_signature: None,
                },
            }],
        }
    }

    /// 惰性创建文本 / 思考块，并补发对应的 Start 事件。
    fn ensure_block(
        &mut self,
        index: u32,
        kind: BlockKind,
        out: &mut Vec<ModelEvent>,
    ) -> &mut Block {
        if let std::collections::btree_map::Entry::Vacant(e) = self.blocks.entry(index) {
            e.insert(Block {
                kind: if kind == BlockKind::Thinking {
                    BlockKind::Thinking
                } else {
                    BlockKind::Text
                },
                ..Default::default()
            });
            match kind {
                BlockKind::Thinking => out.push(ModelEvent::ThinkingStart { index }),
                _ => out.push(ModelEvent::TextStart { index }),
            }
        }
        self.blocks.get_mut(&index).expect("刚插入的块")
    }

    /// 连接关闭：Bedrock 在 `messageStop` 后还会发 `metadata`，故 Done 在收尾时发，幂等。
    pub fn finish(&mut self) -> Vec<ModelEvent> {
        if self.terminal {
            return Vec::new();
        }
        self.terminal = true;

        match self.stop.take() {
            Some(Ok(reason)) => vec![ModelEvent::Done {
                reason,
                usage: self.usage.take(),
                replay: vec![],
            }],
            Some(Err(message)) => vec![ModelEvent::Error {
                term: ErrorTerm::Error,
                error: ModelError::new(ErrorCode::Unknown, message),
            }],
            None => {
                let had_content = !self.blocks.is_empty() || self.usage.is_some();
                let (code, message) = if had_content {
                    (ErrorCode::Server, "Bedrock 流在 messageStop 前中断")
                } else {
                    (ErrorCode::EmptyResponse, "Bedrock 未返回任何内容")
                };
                vec![ModelEvent::Error {
                    term: ErrorTerm::Error,
                    error: ModelError::new(code, message),
                }]
            }
        }
    }
}

fn block_index(event: &Value) -> Option<u32> {
    event
        .get("contentBlockIndex")
        .and_then(Value::as_u64)
        .map(|i| i as u32)
}

/// 缺失工具 id 时按块序号派生会话内稳定 id（Bedrock 正常必给 toolUseId）。
fn fallback_tool_id(index: u32) -> String {
    format!("bedrock-tool-{index}")
}

/// Bedrock `stopReason` → 统一结束原因；未知值作为错误（对齐 pi mapStopReason）。
fn map_stop_reason(reason: &str) -> Result<DoneReason, String> {
    match reason {
        "end_turn" | "stop_sequence" => Ok(DoneReason::Stop),
        "max_tokens" | "model_context_window_exceeded" => Ok(DoneReason::Length),
        "tool_use" => Ok(DoneReason::ToolUse),
        other => Err(format!("Bedrock 以未识别的 stopReason 结束: {other}")),
    }
}

fn parse_usage(u: &Value) -> Usage {
    Usage {
        input_tokens: u.get("inputTokens").and_then(Value::as_u64).unwrap_or(0),
        output_tokens: u.get("outputTokens").and_then(Value::as_u64).unwrap_or(0),
        cache_read_tokens: u.get("cacheReadInputTokens").and_then(Value::as_u64),
        cache_write_tokens: u.get("cacheWriteInputTokens").and_then(Value::as_u64),
        // Bedrock 未在 Converse metadata 给出独立思考 token 计数。
        reasoning_tokens: None,
    }
}

// ---------- 区域 / 端点 / 凭证（纯解析；签名与默认凭证链在传输层用官方 crate） ----------

/// 从模型 id（可能是 inference profile ARN）提取区域：
/// `arn:aws:bedrock:{region}:...` / `arn:aws-us-gov:bedrock:{region}:...`。
pub fn region_from_model_arn(model_id: &str) -> Option<String> {
    let mut parts = model_id.split(':');
    if parts.next() != Some("arn") {
        return None;
    }
    // parts: partition, service, region, account, ...
    let _partition = parts.next()?;
    if parts.next() != Some("bedrock") {
        return None;
    }
    let region = parts.next().unwrap_or("");
    if region.is_empty() {
        None
    } else {
        Some(region.to_string())
    }
}

/// 从标准 Bedrock runtime 主机名提取区域：
/// `bedrock-runtime.{region}.amazonaws.com` 或 `-fips` / `.amazonaws.com.cn`。
pub fn region_from_host(host: &str) -> Option<String> {
    let host = host.to_ascii_lowercase();
    let first = host.split('.').next()?;
    if first != "bedrock-runtime" && first != "bedrock-runtime-fips" {
        return None;
    }
    host.split('.')
        .nth(1)
        .filter(|r| !r.is_empty())
        .map(str::to_string)
}

/// 区域解析顺序（对齐 pi，去掉其 Node profile 环境探测的硬编码 us-east-1 兜底——
/// Rust 侧默认凭证链 / AWS SDK 自己决定区域，强行写死反而可能覆盖正确配置）：
/// 模型 ARN 内嵌区域 > 显式参数 > `AWS_REGION` > `AWS_DEFAULT_REGION` > 自定义端点主机区域。
pub fn resolve_region(
    explicit: Option<&str>,
    model_id: &str,
    endpoint_host_region: Option<&str>,
    get_env: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    region_from_model_arn(model_id)
        .or_else(|| explicit.map(str::to_string))
        .or_else(|| get_env("AWS_REGION"))
        .or_else(|| get_env("AWS_DEFAULT_REGION"))
        .or_else(|| endpoint_host_region.map(str::to_string))
        .filter(|s| !s.trim().is_empty())
}

/// Bedrock runtime 标准基址（不含模型路径）。
pub fn runtime_endpoint(region: &str) -> String {
    format!("https://bedrock-runtime.{region}.amazonaws.com")
}

/// 拼接 ConverseStream REST 路径；模型 id（可能是含 `:` `/` 的 ARN）做路径段编码。
pub fn converse_stream_url(base: &str, model_id: &str) -> String {
    let base = base.trim_end_matches('/');
    format!(
        "{base}/model/{}/converse-stream",
        percent_encode_path(model_id)
    )
}

/// 最小路径段百分号编码：保留未保留字符与 `-_.~`，其余（含 `:` `/`）编码。
fn percent_encode_path(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        let ok = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~');
        if ok {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// 从环境读取静态凭证；AK/SK 任一缺失即返回 None（交给默认凭证链，不造假凭证）。
pub fn static_credentials_from_env(
    get_env: impl Fn(&str) -> Option<String>,
) -> Option<super::aws_auth::AwsCredential> {
    let ak = get_env("AWS_ACCESS_KEY_ID")?;
    let sk = get_env("AWS_SECRET_ACCESS_KEY")?;
    if ak.trim().is_empty() || sk.trim().is_empty() {
        return None;
    }
    let token = get_env("AWS_SESSION_TOKEN").filter(|t| !t.trim().is_empty());
    Some(super::aws_auth::AwsCredential::new(ak, sk, token))
}

/// Bedrock bearer / API key：显式值优先，否则读 `AWS_BEARER_TOKEN_BEDROCK`。
pub fn bearer_token(
    explicit: Option<&str>,
    get_env: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    explicit
        .map(str::to_string)
        .filter(|s| !s.trim().is_empty())
        .or_else(|| get_env("AWS_BEARER_TOKEN_BEDROCK").filter(|s| !s.trim().is_empty()))
}

#[cfg(test)]
mod tests {
    use super::*;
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
                        id: "t:1".into(),
                        name: "count".into(),
                        arguments: r#"{"line":3}"#.into(),
                        thought_signature: None,
                    }],
                    reasoning: vec![],
                },
                Msg::Tool {
                    call_id: "t:1".into(),
                    is_error: false,
                    content: "3".into(),
                },
                Msg::Tool {
                    call_id: "t:2".into(),
                    is_error: true,
                    content: "  ".into(),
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
    fn request_maps_system_tooluse_and_merged_results() {
        let body = build_request_body(Some(8192), &request(), &BedrockCompat::default());

        let system = body["system"].as_array().unwrap();
        assert_eq!(system.len(), 2);
        assert!(system[0]["text"].as_str().unwrap().contains("系统"));
        assert!(system[1]["text"].as_str().unwrap().contains("摘要"));

        let msgs = body["messages"].as_array().unwrap();
        assert_eq!(msgs[0]["role"], "user");
        assert_eq!(msgs[0]["content"][0]["text"], "调用工具");

        let assistant = &msgs[1];
        assert_eq!(assistant["role"], "assistant");
        let tool_use = &assistant["content"][0]["toolUse"];
        assert_eq!(tool_use["toolUseId"], "t_1");
        assert_eq!(tool_use["name"], "count");
        assert_eq!(tool_use["input"]["line"], 3);

        let results = &msgs[2];
        assert_eq!(results["role"], "user");
        let blocks = results["content"].as_array().unwrap();
        assert_eq!(blocks.len(), 2);
        let r0 = &blocks[0]["toolResult"];
        assert_eq!(r0["toolUseId"], "t_1");
        assert_eq!(r0["status"], "success");
        assert_eq!(r0["content"][0]["text"], "3");
        let r1 = &blocks[1]["toolResult"];
        assert_eq!(r1["status"], "error");
        // 空白工具输出用占位文本，避免空 content 被拒。
        assert_eq!(r1["content"][0]["text"], EMPTY_TEXT_PLACEHOLDER);

        assert_eq!(body["inferenceConfig"]["maxTokens"], 8192);
        let tool = &body["toolConfig"]["tools"][0]["toolSpec"];
        assert_eq!(tool["inputSchema"]["json"]["type"], "object");
        assert_eq!(body["toolConfig"]["toolChoice"]["auto"], json!({}));
    }

    #[test]
    fn tool_choice_none_omits_tool_config() {
        let mut req = request();
        req.options.tool_choice = ToolChoice::None;
        let body = build_request_body(None, &req, &BedrockCompat::default());
        assert!(body.get("toolConfig").is_none());
        assert!(body.get("inferenceConfig").is_none());
    }

    #[test]
    fn cache_points_only_when_compat_allows() {
        let mut req = request();
        req.options.cache = Some(CacheRetention::Long);

        // 默认 compat 不支持缓存：不发 cachePoint。
        let off = build_request_body(Some(100), &req, &BedrockCompat::default());
        assert!(off["system"]
            .as_array()
            .unwrap()
            .iter()
            .all(|b| b.get("cachePoint").is_none()));

        // 开启缓存 + 长 TTL。
        let compat = BedrockCompat {
            supports_prompt_caching: true,
            supports_long_cache_ttl: true,
            ..Default::default()
        };
        let on = build_request_body(Some(100), &req, &compat);
        let system = on["system"].as_array().unwrap();
        assert_eq!(system.last().unwrap()["cachePoint"]["type"], "default");
        assert_eq!(system.last().unwrap()["cachePoint"]["ttl"], "1h");
        let last_user = on["messages"]
            .as_array()
            .unwrap()
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .unwrap();
        let last_block = last_user["content"].as_array().unwrap().last().unwrap();
        assert_eq!(last_block["cachePoint"]["type"], "default");

        // none：即使支持也不打缓存点。
        req.options.cache = Some(CacheRetention::None);
        let none = build_request_body(Some(100), &req, &compat);
        assert!(none["system"]
            .as_array()
            .unwrap()
            .iter()
            .all(|b| b.get("cachePoint").is_none()));
    }

    #[test]
    fn claude_budget_reasoning_fields() {
        let mut req = request();
        req.options.thinking = Some(ThinkingLevel::High);
        let compat = BedrockCompat {
            reasoning: BedrockReasoning::ClaudeBudget,
            ..Default::default()
        };
        let body = build_request_body(None, &req, &compat);
        assert_eq!(
            body["additionalModelRequestFields"]["thinking"]["budget_tokens"],
            16384
        );

        // 显式 maxTokens 时留 1024 给回答：8192 -> 7168。
        let squeezed = build_request_body(Some(8192), &req, &compat);
        assert_eq!(
            squeezed["additionalModelRequestFields"]["thinking"]["budget_tokens"],
            7168
        );
        // 空间不足最小预算时不发思考字段。
        let tiny = build_request_body(Some(1500), &req, &compat);
        assert!(tiny.get("additionalModelRequestFields").is_none());

        req.options.thinking = Some(ThinkingLevel::Off);
        let off = build_request_body(None, &req, &compat);
        assert!(off.get("additionalModelRequestFields").is_none());

        // 扁平 effort 映射（装配显式给值，含 off）。
        req.options.thinking = Some(ThinkingLevel::Minimal);
        let flat = BedrockCompat {
            reasoning: BedrockReasoning::FlatEffort(vec![
                (ThinkingLevel::Minimal, "low".into()),
                (ThinkingLevel::Off, "none".into()),
            ]),
            ..Default::default()
        };
        let body = build_request_body(None, &req, &flat);
        assert_eq!(
            body["additionalModelRequestFields"]["reasoning_effort"],
            "low"
        );
    }

    #[test]
    fn text_blocks_are_lazy_start_and_done_on_finish() {
        let mut t = BedrockTranslator::new();
        let mut events = Vec::new();
        // Bedrock 文本块没有 contentBlockStart。
        events.extend(t.accept(
            "contentBlockDelta",
            &json!({"contentBlockIndex":0,"delta":{"text":"你"}}),
        ));
        events.extend(t.accept(
            "contentBlockDelta",
            &json!({"contentBlockIndex":0,"delta":{"text":"好"}}),
        ));
        events.extend(t.accept("contentBlockStop", &json!({"contentBlockIndex":0})));
        t.accept("messageStop", &json!({"stopReason":"end_turn"}));
        t.accept(
            "metadata",
            &json!({"usage":{"inputTokens":11,"outputTokens":3,
                "cacheReadInputTokens":5,"cacheWriteInputTokens":2}}),
        );
        events.extend(t.finish());

        assert!(matches!(events[0], ModelEvent::TextStart { index: 0 }));
        assert!(events.iter().any(|e| matches!(
            e,
            ModelEvent::TextEnd { content, .. } if content == "你好"
        )));
        let done = events.last().unwrap();
        match done {
            ModelEvent::Done { reason, usage, .. } => {
                assert_eq!(*reason, DoneReason::Stop);
                let u = usage.as_ref().unwrap();
                assert_eq!(u.input_tokens, 11);
                assert_eq!(u.output_tokens, 3);
                assert_eq!(u.cache_read_tokens, Some(5));
                assert_eq!(u.cache_write_tokens, Some(2));
            }
            other => panic!("期望 Done，实际 {other:?}"),
        }
        assert!(t.finish().is_empty(), "finish 幂等");
    }

    #[test]
    fn tool_call_fragments_and_tool_use_stop() {
        let mut t = BedrockTranslator::new();
        t.accept(
            "contentBlockStart",
            &json!({"contentBlockIndex":2,"start":{"toolUse":{
                "toolUseId":"id-9","name":"run"}}}),
        );
        t.accept(
            "contentBlockDelta",
            &json!({"contentBlockIndex":2,"delta":{"toolUse":{"input":"{\"a\":"}}}),
        );
        t.accept(
            "contentBlockDelta",
            &json!({"contentBlockIndex":2,"delta":{"toolUse":{"input":"1}"}}}),
        );
        let stop = t.accept("contentBlockStop", &json!({"contentBlockIndex":2}));
        let end = stop
            .iter()
            .find_map(|e| match e {
                ModelEvent::ToolCallEnd { call, .. } => Some(call),
                _ => None,
            })
            .unwrap();
        assert_eq!(end.id, "id-9");
        assert_eq!(end.name, "run");
        assert_eq!(end.arguments, r#"{"a":1}"#);

        t.accept("messageStop", &json!({"stopReason":"tool_use"}));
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
    fn reasoning_text_uses_lazy_thinking_events() {
        let mut t = BedrockTranslator::new();
        let events = t.accept(
            "contentBlockDelta",
            &json!({"contentBlockIndex":1,
                "delta":{"reasoningContent":{"text":"想想"}}}),
        );
        assert!(matches!(events[0], ModelEvent::ThinkingStart { index: 1 }));
        assert!(matches!(events[1], ModelEvent::ThinkingDelta { .. }));
    }

    #[test]
    fn unknown_stop_reason_is_error_terminal() {
        let mut t = BedrockTranslator::new();
        t.accept("messageStop", &json!({"stopReason":"someFutureReason"}));
        let events = t.finish();
        assert!(matches!(
            &events[0],
            ModelEvent::Error {
                term: ErrorTerm::Error,
                error: ModelError {
                    code: ErrorCode::Unknown,
                    ..
                }
            }
        ));
        assert!(t.finish().is_empty());
    }

    #[test]
    fn early_close_empty_is_empty_response() {
        let mut t = BedrockTranslator::new();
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
    fn sdk_style_single_key_items_dispatch() {
        let mut t = BedrockTranslator::new();
        let events = t.accept_item(&json!({"messageStop":{"stopReason":"max_tokens"}}));
        assert!(events.is_empty());
        let done = t.finish();
        assert!(matches!(
            done.last(),
            Some(ModelEvent::Done {
                reason: DoneReason::Length,
                ..
            })
        ));
    }

    #[test]
    fn arn_host_region_and_url_encoding() {
        let arn = "arn:aws:bedrock:us-west-2:123456:inference-profile/x";
        assert_eq!(region_from_model_arn(arn), Some("us-west-2".into()));
        let gov = "arn:aws-us-gov:bedrock:us-gov-west-1:123:model/x";
        assert_eq!(region_from_model_arn(gov), Some("us-gov-west-1".into()));
        assert_eq!(region_from_model_arn("anthropic.claude"), None);

        assert_eq!(
            region_from_host("bedrock-runtime-fips.us-east-1.amazonaws.com"),
            Some("us-east-1".into())
        );

        let env = |k: &str| match k {
            "AWS_REGION" => Some("eu-west-1".into()),
            _ => None,
        };
        // ARN 最高优先。
        assert_eq!(
            resolve_region(None, arn, None, env),
            Some("us-west-2".into())
        );
        // 显式优先于 env。
        assert_eq!(
            resolve_region(Some("ap-south-1"), "m", None, env),
            Some("ap-south-1".into())
        );
        // env 次之，端点主机兜底。
        assert_eq!(
            resolve_region(None, "m", Some("ca-1"), env),
            Some("eu-west-1".into())
        );
        let no_env = |_: &str| None;
        assert_eq!(
            resolve_region(None, "m", Some("ca-1"), no_env),
            Some("ca-1".into())
        );

        let url = converse_stream_url(
            "https://bedrock-runtime.us-east-1.amazonaws.com",
            "arn:aws:bedrock:us-east-1:1:model/x",
        );
        assert!(url.starts_with(
            "https://bedrock-runtime.us-east-1.amazonaws.com/model/arn%3Aaws%3Abedrock%3Aus-east-1%3A1%3Amodel%2Fx/converse-stream"
        ));
    }

    #[test]
    fn static_credentials_and_bearer_env() {
        let env = |k: &str| match k {
            "AWS_ACCESS_KEY_ID" => Some("ak".into()),
            "AWS_SECRET_ACCESS_KEY" => Some("sk".into()),
            "AWS_SESSION_TOKEN" => Some("tok".into()),
            "AWS_BEARER_TOKEN_BEDROCK" => Some("bearer".into()),
            _ => None,
        };
        let creds = static_credentials_from_env(env).unwrap();
        assert_eq!(creds.access_key_id, "ak");
        assert_eq!(creds.session_token.as_deref(), Some("tok"));
        assert_eq!(bearer_token(None, env).as_deref(), Some("bearer"));
        assert_eq!(
            bearer_token(Some("explicit"), env).as_deref(),
            Some("explicit")
        );

        let missing = |k: &str| {
            if k == "AWS_ACCESS_KEY_ID" {
                Some("ak".into())
            } else {
                None
            }
        };
        assert!(static_credentials_from_env(missing).is_none());
    }
}
