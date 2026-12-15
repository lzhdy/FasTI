//! FasTI agent loop 内核（对应 pi-agent-core / DSH agent-loop 一层）。
//!
//! 单 crate 内分层，依赖只允许向下、可跨层、不成环：
//! - L0 契约 [`types`]：消息、工具调用、错误码、模型与工具 IO；
//! - L1 事实与队列 [`ledger`]、[`inbox`]：只追加账本与投影、两队列；
//! - L2 端口 [`ports`]：模型、工具、压缩、等待、裁决契约与工具注册表；
//! - L2.5 模型恢复 [`recovery`]：请求错误的有界重试 / 退避决策（可替换）；
//! - L3 循环 [`agent`]：turn/step 编排、停止裁决与崩溃恢复。
//!
//! 模型提供方、工具后端、持久化、压缩与界面是外层适配器，实现 [`ports`]，
//! 依赖指向内核；内核不依赖任何适配器。

pub mod agent;
pub mod inbox;
pub mod ledger;
pub mod ports;
pub mod recovery;
pub mod types;

pub use agent::{Agent, RunOutcome};
pub use inbox::Inbox;
pub use ledger::{Event, Ledger, Record};
pub use ports::{
    Admission, AllowAll, CancelToken, Compactor, Decider, Decision, DefaultDecider, Model,
    NoCompaction, NoHook, NoSleep, Registry, Sleeper, StdSleeper, Tool, ToolHook,
};
pub use recovery::{
    complete_with_retry, BoundedRetry, RecoveryAction, RecoveryPolicy, RetryConfig,
};
pub use types::{
    AssistantReply, CancelSource, ErrorCode, ModelError, ModelRequest, Msg, Stop, ToolCall,
    ToolOutput, ToolSpec, TurnEnd,
};
