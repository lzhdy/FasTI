//! 进出内核的共享数据类型。工具参数与结果一律是 JSON 字符串（边界只传 JSON）。

/// 一次工具调用。`id` 由模型给出，结果必须带着同一个 id 回账。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

/// 投影后发给模型的一条消息。与账本事件不是一回事：这是投影结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Msg {
    User(String),
    Assistant {
        text: Option<String>,
        calls: Vec<ToolCall>,
    },
    Tool {
        call_id: String,
        is_error: bool,
        content: String,
    },
    /// 压缩检查点：替代被摘要掉的旧区间。
    Summary(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub json_schema: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRequest {
    pub messages: Vec<Msg>,
    pub tools: Vec<ToolSpec>,
}

/// 模型这一次开口是怎么停的。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
}

/// 请求级错误分类。只有可重试的瞬时错误才进退避重试。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    RateLimit,
    Server,
    Timeout,
    Overloaded,
    EmptyResponse,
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
            Self::RateLimit | Self::Server | Self::Timeout | Self::Overloaded | Self::EmptyResponse
        )
    }

    /// 模型适配器可直接用 HTTP 状态码归类。
    pub fn from_http(status: u16) -> Self {
        match status {
            401 => Self::Auth,
            402 | 403 => Self::Quota,
            408 | 504 => Self::Timeout,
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
}

impl ModelError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retry_after_ms: None,
        }
    }

    pub fn with_retry_after(mut self, ms: u64) -> Self {
        self.retry_after_ms = Some(ms);
        self
    }
}

/// 工具执行结果。`is_error=true` 不是异常退出，而是要回灌给模型的事实。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolOutput {
    pub content: String,
    pub is_error: bool,
}

impl ToolOutput {
    pub fn ok(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: false,
        }
    }

    pub fn error(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: true,
        }
    }
}
