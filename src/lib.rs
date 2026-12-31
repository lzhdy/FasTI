//! FasTI 单 Agent 循环、会话状态及可选宿主。
//!
//! L0 [`contracts`] 集中定义共享值、事件、模型和工具调用契约。
//! 关闭默认特性时保留 L0–L2、内存账本及注入接口。
//! `task-runtime` 启用 L3，默认装配以及 `sqlite` 和 `host` 都会启用它。

pub mod agent;
#[cfg(feature = "sqlite")]
mod agent_storage;
#[cfg(feature = "task-runtime")]
pub mod agent_task;
pub mod assembler;
#[cfg(any(feature = "decision-authority", feature = "execution-authority"))]
pub mod authority_contracts;
pub mod compaction;
pub mod contracts;
#[cfg(feature = "decision-authority")]
pub mod decision_authority;
#[cfg(feature = "execution-authority")]
pub mod execution_authority;
#[cfg(feature = "host")]
pub mod host;
pub mod inbox;
pub mod inbox_flow;
#[cfg(feature = "jsonl")]
#[path = "ledger/jsonl.rs"]
mod jsonl;
pub mod ledger;
#[cfg(feature = "llm")]
pub mod llm;
#[cfg(feature = "observability")]
pub mod observability;
pub mod ports;
pub mod recovery;
#[cfg(feature = "task-runtime")]
pub mod scheduler;
#[cfg(all(feature = "script-executor", any(unix, windows)))]
mod script_process;
pub mod session;
pub mod session_state;
#[cfg(all(feature = "shell-tool", any(unix, windows)))]
pub mod shell;
#[cfg(feature = "sqlite")]
pub mod sqlite_store;
#[cfg(feature = "task-runtime")]
mod storage_error;
#[cfg(feature = "task-runtime")]
pub mod store;
#[cfg(feature = "task-runtime")]
pub mod task_runtime;
#[cfg(feature = "task-runtime")]
pub mod task_store;
pub mod tool_execution;
#[cfg(feature = "tool-management")]
pub mod tool_management;
#[cfg(feature = "file-tools")]
pub mod tools;
pub mod types;

/// 最小配置下保留旧的契约导入路径，无需编译组合存储。
#[cfg(not(feature = "task-runtime"))]
pub mod store {
    pub use crate::contracts::{
        Actor, Audience, InputSource, NewSubmission, QueueMode, SettleOutcome,
    };
    pub use crate::session::{
        ClaimTarget, Claimed, Entry, Phase, RunState, Submission, SubmissionStatus,
    };
}

pub use agent::{Agent, RunOutcome, SteerHandle, Turn, WithdrawHandle};
#[cfg(feature = "task-runtime")]
pub use agent_task::{AgentDrainExecutor, AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION};
pub use assembler::Assembler;
pub use compaction::{ModelCompactor, RequestBudget, RequestTokens};
pub use contracts::{Audience, InputSource};
#[cfg(feature = "host")]
pub use host::{Host, HostHandle, HostTaskError};
pub use inbox::Inbox;
pub use ledger::{Event, Ledger, Record};
pub use ports::{
    Admission, AllowAll, CancelToken, CompactionOutcome, Compactor, HookUpdate, InProcessRunner,
    LoopEvent, LoopSink, MessagePhase, Model, ModelStream, NoCompaction, NoHook, NoHooks,
    NoLoopSink, NoSink, NoSleep, Registry, RequestInfo, Sleeper, StdSleeper, StepDecision,
    StepInfo, StreamSink, Tool, ToolCtx, ToolExecutionMode, ToolHook, ToolOutputLimits, ToolRunner,
    TurnHookChain, TurnHooks,
};
pub use recovery::{
    complete_with_retry, BoundedRetry, RecoveryAction, RecoveryPolicy, RetryConfig,
};
#[cfg(feature = "task-runtime")]
pub use scheduler::{
    restart_limit_reached, sleep_due, AbortReason, Clock, FakeClock, SystemClock, TaskBlockReason,
    TaskCreationSchedule, TaskOutcome, TaskOutcomeError, TaskRecord, TaskStatus, TaskTable,
    WaitMode, WakeDecision, WakeReason, DEFAULT_RESTART_LIMIT,
};
#[cfg(feature = "task-runtime")]
pub use task_runtime::{
    drain_ready, drain_ready_with_cancellation, CreateTaskOutcome, CreateTaskRequest, DrainReport,
    OwnerRejection, SharedTaskRuntime, TaskAbortHandle, TaskCreateHandle, TaskExecution,
    TaskExecutor, TaskInvocationCancellation, TaskProgress, TaskQueryHandle,
};
#[cfg(feature = "file-tools")]
pub use tools::{ReadFile, RootedReadFile};
pub use types::{
    AssistantReply, CacheRetention, CallOptions, CancelSource, DoneReason, ErrorCode, ErrorTerm,
    ImagePart, ModelError, ModelEvent, ModelRequest, Msg, ReasoningBlock, Stop, ThinkingLevel,
    ToolCall, ToolChoice, ToolOutput, ToolSpec, TurnEnd, Usage,
};
