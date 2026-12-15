//! 进出内核的共享数据类型。工具参数与结果一律是 JSON 字符串（边界只传 JSON）。

use serde::{Deserialize, Serialize};

/// 一次工具调用。`id` 由模型给出，结果必须带着同一个 id 回账。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRequest {
    /// 系统提示（请求级，不进账本投影消息）；由外层装配，内核只透传。
    pub system: Option<String>,
    pub messages: Vec<Msg>,
    pub tools: Vec<ToolSpec>,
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
}

/// 一轮（turn）的结束原因。`Interrupted` 只在崩溃恢复时由账本补出。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TurnEnd {
    Completed,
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
}

/// 请求级错误分类。只有可重试的瞬时错误才进退避重试。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ErrorCode {
    RateLimit,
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
