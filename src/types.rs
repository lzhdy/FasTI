//! 进出内核的共享数据类型。工具参数与结果一律是 JSON 字符串（边界只传 JSON）。

use serde::{Deserialize, Serialize};

/// 一次工具调用。`id` 由模型给出，结果必须带着同一个 id 回账。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
    /// 厂商在该调用所在内容块上给出的加密思考签名（当前为 Google
    /// `thoughtSignature`）。多轮历史必须在**同一个** functionCall part 原样回传，
    /// 不能跨调用合并或移动。内核只存取、不解释；非该形态的协议为 `None`。
    /// 旧账本缺该字段时按 `None` 反序列化。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thought_signature: Option<String>,
}

/// 需在后续请求中回放的厂商私有内容（对齐 pi content block signature / reasoning replay）。
///
/// 内核不解释 [`ReasoningBlock::payload`]，只负责落账、投影与透传；各协议翻译器按
/// [`ReasoningBlock::kind`] 取自己认得的形态写回线上字段。这样 DeepSeek 的
/// `reasoning_content`、Google 的加密 `thoughtSignature`、OpenAI Responses 的
/// reasoning item、文本 message item 与 function_call item 可以共用同一条账本/投影通道，而不必让内核
/// 枚举各家私有结构。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReasoningBlock {
    /// 块形态。当前稳定形态：
    /// - `"text"`：通用思考全文，`payload = {"text": "..."}`。
    ///
    /// 厂商不透明形态（加密签名、`reasoning_details` 等）使用各自带前缀的 kind，
    /// 内核只存取 JSON，不保证能跨厂商互换。
    pub kind: String,
    pub payload: serde_json::Value,
}

impl ReasoningBlock {
    /// 构造一段通用文本思考块。
    pub fn text(content: impl Into<String>) -> Self {
        Self {
            kind: "text".to_string(),
            payload: serde_json::json!({ "text": content.into() }),
        }
    }

    /// 若是通用文本块，返回其内容；厂商不透明块返回 `None`。
    pub fn as_text(&self) -> Option<&str> {
        if self.kind == "text" {
            self.payload.get("text").and_then(|v| v.as_str())
        } else {
            None
        }
    }
}

/// 一条内联图片（对齐 pi `ImageContent`：base64 + MIME，不引外部图床）。
///
/// 内核只存取字节与类型，不做解码/压缩；各协议翻译器负责拼成自己的 part 形态。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImagePart {
    /// 不带 `data:` 前缀的标准 base64 编码字节。
    pub data_b64: String,
    /// 如 `image/png`、`image/jpeg`、`image/gif`、`image/webp`。
    pub mime_type: String,
}

impl ImagePart {
    pub fn new(data_b64: impl Into<String>, mime_type: impl Into<String>) -> Self {
        Self {
            data_b64: data_b64.into(),
            mime_type: mime_type.into(),
        }
    }

    /// 拼成 `data:{mime};base64,{data}` 形式的 data URL（OpenAI `image_url.url` 等使用）。
    pub fn data_url(&self) -> String {
        format!("data:{};base64,{}", self.mime_type, self.data_b64)
    }

    /// 解析 `data:{mime};base64,{data}` 输入；非 base64 data URL 返回错误说明。
    pub fn from_data_url(url: &str) -> Result<Self, String> {
        let Some(rest) = url.strip_prefix("data:") else {
            return Err("仅支持 data: URL 形式的内联图片".to_string());
        };
        let Some((meta, data)) = rest.split_once(',') else {
            return Err("data URL 缺少逗号分隔的载荷".to_string());
        };
        let mime_type = meta.split(';').next().unwrap_or("").trim().to_string();
        if mime_type.is_empty() || !meta.split(';').any(|p| p.eq_ignore_ascii_case("base64")) {
            return Err("data URL 必须声明 MIME 且为 base64 编码".to_string());
        }
        Ok(Self::new(data.trim(), mime_type))
    }
}

/// 投影后发给模型的一条消息。与账本事件不是一回事：这是投影结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Msg {
    /// 纯文本用户消息（对应 pi `content` 为字符串）。
    User(String),
    /// 带文本与内联图片的用户消息（对应 pi `content` 为
    /// `(TextContent | ImageContent)[]` 块数组）。纯文本历史仍用 [`Msg::User`]。
    UserParts {
        text: String,
        images: Vec<ImagePart>,
    },
    Assistant {
        text: Option<String>,
        calls: Vec<ToolCall>,
        /// 需在多轮历史中回放的厂商块（思考 / 签名 / 文本 item 元数据等）。
        /// 投影层原样携带；不支持的协议翻译器自行忽略，不发未知字段。
        reasoning: Vec<ReasoningBlock>,
    },
    Tool {
        call_id: String,
        is_error: bool,
        content: String,
    },
    /// 压缩检查点：替代被摘要掉的旧区间。
    Summary(String),
    /// 运行时上下文（时间、目录、环境等），每个 turn 首次入账一次。
    Context(String),
}

/// 取消来源（对齐 DSH user / parent / disposed / hook 的区分）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CancelSource {
    /// 用户主动停止。
    User,
    /// 父任务 / 编排层取消。
    Parent,
    /// 宿主或会话被销毁。
    Disposed,
    /// 钩子（如准入 / 权限）拒绝并中止。
    Hook,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub json_schema: String,
}

// 含 CallOptions（f64 温度与 JSON 透传字典），浮点/JSON 不满足 Eq，故只派生 PartialEq。
#[derive(Debug, Clone, PartialEq)]
pub struct ModelRequest {
    /// 系统提示（请求级，不进账本投影消息）；由外层装配，内核只透传。
    pub system: Option<String>,
    pub messages: Vec<Msg>,
    pub tools: Vec<ToolSpec>,
    /// 厂商无关的统一调用选项（思考强度、缓存、工具选择等）。
    pub options: CallOptions,
}

/// 思考强度统一刻度（对齐 pi `ThinkingLevel` 候选档）。
///
/// 厂商不支持某一档时，由该厂商翻译器按自己的能力表就近映射（pi 的做法是
/// 先往高找、再往低找），内核不感知各家私有参数名。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ThinkingLevel {
    Off,
    Minimal,
    Low,
    Medium,
    High,
    XHigh,
    Max,
}

/// 提示缓存统一三词（对齐 pi `cacheRetention`：不缓存 / 短缓存 / 长缓存）。
/// 各家翻译器把它映射成自己的缓存标记（贴便签、插路标、报会员卡号）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CacheRetention {
    None,
    Short,
    Long,
}

/// 工具选择的统一口径（对齐 pi `ToolChoice`）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ToolChoice {
    #[default]
    Auto,
    None,
}

/// 与消息内容分开的调用选项（对齐 pi `StreamOptions` / `SimpleStreamOptions`）。
/// 内核只给厂商无关的统一值，具体请求 JSON 由翻译器映射。
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CallOptions {
    pub thinking: Option<ThinkingLevel>,
    pub cache: Option<CacheRetention>,
    pub tool_choice: ToolChoice,
    /// 会话标识（对齐 pi `StreamOptions.sessionId`）：用作 OpenAI 系 `prompt_cache_key`
    /// 与会话路由头（如 `x-opencode-session`）的稳定来源。由外层会话/接入层注入，
    /// agent loop 自身不产生它；`None` 时各翻译器不发送依赖会话的缓存键。
    #[serde(default)]
    pub session_id: Option<String>,
    /// 采样温度（对齐 pi 一等字段 `temperature`）。`None` 时不发送，沿用服务端默认。
    /// 注意：部分家族在开启扩展思考时不接受温度，由对应翻译器按门控决定是否发送。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    /// 其余厂商相关采样参数（对齐 pi `samplingParams` 自由字典，如 `top_p`、
    /// `frequency_penalty`）。翻译器不解释键含义，只放到该协议规定的采样位置；
    /// 为空时不序列化，保持历史请求形态。
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub sampling: serde_json::Map<String, serde_json::Value>,
}

/// 模型这一次开口是怎么停的。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Stop {
    /// 正常说完，没有工具调用。
    Completed,
    /// 要求调用工具。
    ToolCalls,
    /// 撞到输出长度上限，参数可能是残的。
    MaxTokens,
    /// 被用户中止，可能留有半截文本。
    Aborted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssistantReply {
    pub text: Option<String>,
    pub calls: Vec<ToolCall>,
    pub stop: Stop,
    /// 本次回复累积、需要在后续轮次回放的思考块。
    pub reasoning: Vec<ReasoningBlock>,
}

/// 一次模型响应的 token 用量（对齐 DSH `TokenUsage`）。
/// Agent 会把正式回复的非零 usage 持久化为独立事件；它不进入对话投影。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    #[serde(default)]
    pub reasoning_tokens: Option<u64>,
    #[serde(default)]
    pub cache_read_tokens: Option<u64>,
    #[serde(default)]
    pub cache_write_tokens: Option<u64>,
}

impl Usage {
    /// pi `calculateContextTokens` 口径：本次请求的输入 / 输出与缓存读写总量。
    /// reasoning 通常已包含在 output 中，不重复相加；缺失的缓存项按 0。
    pub fn context_tokens(&self) -> u64 {
        self.input_tokens
            .saturating_add(self.output_tokens)
            .saturating_add(self.cache_read_tokens.unwrap_or(0))
            .saturating_add(self.cache_write_tokens.unwrap_or(0))
    }
}

/// 模型正常收尾的直接原因（对齐 pi `done.reason` 的 `stop/length/toolUse`）。
///
/// pi 另有 `deferred`（异步延迟响应句柄），它依赖调度与跨请求续取，归问题 005
/// 一起定；当前循环不产生也不消费该终态，故先不放进本枚举，避免臆造句柄结构。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DoneReason {
    Stop,
    Length,
    ToolUse,
}

/// 错误终态的性质（对齐 pi `error.reason` 的 `error/aborted`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorTerm {
    Error,
    Aborted,
}

/// 统一流式报告：12 种事件（对齐 pi `AssistantMessageEvent`）。
///
/// 三类内容（正文 / 思考 / 工具调用）各有 `start/delta/end`，外加整体的
/// [`ModelEvent::Start`]、[`ModelEvent::Done`]、[`ModelEvent::Error`]：
/// 1 + 3×3 + 1 + 1 = 12。每个内容块带 `index`（块序号），`end` 带权威全文 / 调用。
///
/// 与 pi 的唯一表示差别：pi 在每个事件里塞同一份可变 `partial` 消息引用，界面直接
/// 替换；Rust 不能把跨 await 累积的可变消息借进每个事件，因此事件只带序号、增量与
/// 权威内容，“目前为止的完整消息”由 `llm::Assembler` 聚合后给出，信息不丢。
///
/// 终态只有 [`Done`](ModelEvent::Done) 或 [`Error`](ModelEvent::Error)，之后流关闭。
/// 翻译器必须 catch 内部错误并转成 [`Error`](ModelEvent::Error) 事件，而不是让异常
/// 穿出（pi 的 stream 硬约束）；同步配置错误（缺密钥等）在发起时直接返回 `Err`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelEvent {
    /// 响应开始；必先于任何内容事件（对齐 pi `start`）。
    Start,
    TextStart {
        index: u32,
    },
    TextDelta {
        index: u32,
        delta: String,
    },
    /// 该文本块的权威全文（对齐 pi `text_end.content`）。
    TextEnd {
        index: u32,
        content: String,
    },
    ThinkingStart {
        index: u32,
    },
    ThinkingDelta {
        index: u32,
        delta: String,
    },
    ThinkingEnd {
        index: u32,
        content: String,
    },
    ToolCallStart {
        index: u32,
        /// 首片可能已给出调用 id / 名字；缺失时等 `ToolCallEnd` 权威补齐。
        id: Option<String>,
        name: Option<String>,
    },
    /// 工具参数 JSON 的字符串增量，需按序拼接（对齐 pi `toolcall_delta.delta`）。
    ToolCallDelta {
        index: u32,
        arguments_delta: String,
    },
    /// 该工具调用的权威完整形态（对齐 pi `toolcall_end.toolCall`）。
    ToolCallEnd {
        index: u32,
        call: ToolCall,
    },
    /// 正常结束；`usage` 是收尾给出的最终用量（对齐 pi `done.message.usage`）。
    Done {
        reason: DoneReason,
        usage: Option<Usage>,
        /// 厂商私有的块级回放数据（Google 文本/思考签名、OpenAI Responses
        /// reasoning item 等），按线上 part/output 顺序排列；内核只透传落账。
        /// 没有这类数据时为空。
        replay: Vec<ReasoningBlock>,
    },
    /// 异常 / 中止终态；之后不再有事件（对齐 pi `error`）。
    Error {
        term: ErrorTerm,
        error: ModelError,
    },
}

/// 重开账本时，上一轮未闭合事实应采用的恢复分类。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunRecovery {
    /// 已持久化的普通用户 / 父级中止。
    Abort(CancelSource),
    /// 外层明确标记的重启遗弃；不同于无标记崩溃。
    Restart,
}

/// Agent 账本里的持久运行状态迁移。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunStateEvent {
    /// 请求在下次安全点 / 重开恢复时按该分类闭合旧事实。
    Requested(RunRecovery),
    /// 启动恢复已消费对应请求，后续重开不得重复分类。
    Recovered(RunRecovery),
}

/// 一个 step 检查点所处的持久阶段。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StepCheckpointPhase {
    /// 提交已认领并打开 step，尚未产生模型副作用。
    Claimed,
    /// step 已到达安全闭步边界，可在重开后从后续队列继续。
    Closed,
}

/// step 派生状态与收件箱投影共用同一事务提交的恢复检查点。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepCheckpoint {
    pub turn: u64,
    pub step: u64,
    pub phase: StepCheckpointPhase,
}

/// 一轮（turn）的结束原因。`Interrupted` / `Restarted` 只在崩溃恢复时由账本补出。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TurnEnd {
    Completed,
    /// 模型因输出长度上限停止；已有部分回答仍保留，不等同于请求失败。
    MaxTokens,
    Failed {
        code: ErrorCode,
        message: String,
    },
    Aborted {
        source: CancelSource,
    },
    /// 步前准入 / 钩子拒绝，未真正调用模型。
    Blocked {
        reason: String,
    },
    Interrupted,
    /// 进程重开时，持久任务 / 宿主状态明确要求按重启遗弃恢复。
    Restarted,
}

/// 请求级错误分类。只有可重试的瞬时错误才进退避重试。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ErrorCode {
    RateLimit,
    /// HTTP 409；沿用 OpenAI/Anthropic SDK 的通用重试策略，不代表业务冲突可自动解决。
    Conflict,
    Server,
    Timeout,
    Overloaded,
    EmptyResponse,
    /// 上下文 / 输出超过模型窗口；不做普通退避，先尝试反应式压缩再重试。
    ContextTooLong,
    Auth,
    Quota,
    InvalidRequest,
    Aborted,
    Unknown,
}

impl ErrorCode {
    /// 限流 / 服务端 / 超时 / 过载 / 空回复可重试；认证、配额、永久参数错、中止不重试。
    pub fn retryable(self) -> bool {
        matches!(
            self,
            Self::RateLimit
                | Self::Conflict
                | Self::Server
                | Self::Timeout
                | Self::Overloaded
                | Self::EmptyResponse
        )
    }

    /// 模型适配器可直接用 HTTP 状态码归类。
    pub fn from_http(status: u16) -> Self {
        match status {
            401 => Self::Auth,
            402 | 403 => Self::Quota,
            408 | 504 => Self::Timeout,
            409 => Self::Conflict,
            413 => Self::ContextTooLong,
            429 => Self::RateLimit,
            529 => Self::Overloaded,
            400 | 422 => Self::InvalidRequest,
            500 | 502 | 503 | 520 | 524 | 525 => Self::Server,
            _ if (500..600).contains(&status) => Self::Server,
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelError {
    pub code: ErrorCode,
    pub message: String,
    /// 服务端通过 Retry-After 给出的等待毫秒数。
    pub retry_after_ms: Option<u64>,
    /// `x-should-retry` 的明确决定：true 强制重试，false 禁止重试；
    /// None 时按错误类别判断。Aborted 永远不能被强制重试。
    pub retry_override: Option<bool>,
}

impl ModelError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retry_after_ms: None,
            retry_override: None,
        }
    }

    pub fn with_retry_after(mut self, ms: u64) -> Self {
        self.retry_after_ms = Some(ms);
        self
    }

    pub fn with_retry_override(mut self, retry: Option<bool>) -> Self {
        self.retry_override = retry;
        self
    }

    /// 服务端明确决定优先于状态码 / 错误正文推导；取消始终不可重试。
    pub fn should_retry(&self) -> bool {
        self.code != ErrorCode::Aborted
            && self.retry_override.unwrap_or_else(|| self.code.retryable())
    }
}

/// 工具执行结果。`is_error=true` 不是异常退出，而是要回灌给模型的事实。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolOutput {
    pub content: String,
    pub is_error: bool,
    /// 要求结束本轮；一批调用全部为 `true` 时 loop 才真正停（对齐 pi terminate）。
    pub terminate: bool,
    /// 工具产生的附加上下文，作为下一步输入注入（对齐 DSH additionalContexts）。
    pub context: Option<String>,
}

impl ToolOutput {
    pub fn ok(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: false,
            terminate: false,
            context: None,
        }
    }

    pub fn error(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: true,
            terminate: false,
            context: None,
        }
    }

    /// 标记该工具希望在本批结束后终止轮次。
    pub fn terminate(mut self) -> Self {
        self.terminate = true;
        self
    }

    /// 附带一段要进入下一步上下文的信息。
    pub fn with_context(mut self, context: impl Into<String>) -> Self {
        self.context = Some(context.into());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_409_is_classified_conflict_and_retryable() {
        let code = ErrorCode::from_http(409);
        let error = ModelError::new(code, "conflict");
        assert_eq!(code, ErrorCode::Conflict);
        assert!(code.retryable());
        assert!(error.should_retry());
    }

    #[test]
    fn retryable_http_statuses_classify_to_retryable_codes() {
        // 对齐 pi provider-retry.ts 固定提交 cd55b23：408/409/429/≥500 可重试；
        // 本仓把 ≥500 细分到 Server/Timeout/Overloaded，三者都在可重试集合内。
        let cases: &[(u16, ErrorCode)] = &[
            (408, ErrorCode::Timeout),
            (409, ErrorCode::Conflict),
            (429, ErrorCode::RateLimit),
            (500, ErrorCode::Server),
            (503, ErrorCode::Server),
            (504, ErrorCode::Timeout),
            (529, ErrorCode::Overloaded),
            (501, ErrorCode::Server), // 未逐一枚举的 5xx 走兜底 Server
        ];
        for (status, expected) in cases {
            let code = ErrorCode::from_http(*status);
            assert_eq!(code, *expected, "HTTP {status} 归类不符");
            assert!(code.retryable(), "HTTP {status} 应可重试");
            assert!(
                ModelError::new(code, "status").should_retry(),
                "HTTP {status} 默认应进退避"
            );
        }
    }

    #[test]
    fn non_retryable_http_statuses_classify_to_non_retryable_codes() {
        let cases: &[(u16, ErrorCode)] = &[
            (401, ErrorCode::Auth),
            (402, ErrorCode::Quota),
            (403, ErrorCode::Quota),
            (400, ErrorCode::InvalidRequest),
            (413, ErrorCode::ContextTooLong),
            (422, ErrorCode::InvalidRequest),
            (404, ErrorCode::Unknown),
            (451, ErrorCode::Unknown),
        ];
        for (status, expected) in cases {
            let code = ErrorCode::from_http(*status);
            assert_eq!(code, *expected, "HTTP {status} 归类不符");
            assert!(!code.retryable(), "HTTP {status} 不应自动退避");
            assert!(
                !ModelError::new(code, "status").should_retry(),
                "HTTP {status} 默认不应重试"
            );
        }
    }

    #[test]
    fn context_tokens_sum_input_output_and_cache_without_reasoning() {
        // reasoning 通常已包含在 output 中，不重复相加；缓存读写都计入请求总量。
        let usage = Usage {
            input_tokens: 100,
            output_tokens: 10,
            reasoning_tokens: Some(999),
            cache_read_tokens: Some(20),
            cache_write_tokens: Some(30),
        };
        assert_eq!(usage.context_tokens(), 160);
    }

    #[test]
    fn context_tokens_treat_missing_cache_as_zero() {
        let usage = Usage {
            input_tokens: 50,
            output_tokens: 5,
            ..Usage::default()
        };
        assert_eq!(usage.context_tokens(), 55);
    }

    #[test]
    fn context_tokens_does_not_overflow_on_extreme_totals() {
        let usage = Usage {
            input_tokens: u64::MAX,
            output_tokens: 1,
            ..Usage::default()
        };
        assert_eq!(usage.context_tokens(), u64::MAX);
    }
}
