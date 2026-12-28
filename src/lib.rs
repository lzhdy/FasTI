//! FasTI 单 Agent 循环、会话状态及可选宿主。
//!
//! L0 [`contracts`] 集中定义共享值、事件、模型和工具调用契约。
//! 默认启用全部适配器，保留原有模块路径。关闭默认特性时保留 L0–L3、内存存储及注入接口。
//! 可独立启用 `jsonl`、`sqlite`、`file-tools`、`llm` 和 `host`，无需引入产品入口。

pub mod agent;
#[cfg(feature = "sqlite")]
mod agent_storage;
pub mod agent_task;
pub mod assembler;
pub mod compaction;
pub mod contracts;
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
pub mod ports;
pub mod recovery;
pub mod scheduler;
pub mod session;
#[cfg(feature = "sqlite")]
pub mod sqlite_store;
mod storage_error;
pub mod store;
pub mod task_runtime;
pub mod task_store;
#[cfg(feature = "file-tools")]
pub mod tools;
pub mod types;

pub use agent::{Agent, RunOutcome, SteerHandle, Turn, WithdrawHandle};
pub use agent_task::{AgentDrainExecutor, AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION};
pub use assembler::Assembler;
pub use compaction::ModelCompactor;
#[cfg(feature = "host")]
pub use host::{Host, HostHandle, HostTaskError};
pub use inbox::Inbox;
pub use ledger::{Event, Ledger, Record};
pub use ports::{
    Admission, AllowAll, BatchDecision, CancelToken, Compactor, Decider, Decision, DefaultDecider,
    HookUpdate, InProcessRunner, LoopEvent, LoopSink, Model, ModelStream, NoCompaction, NoHook,
    NoHooks, NoLoopSink, NoSink, NoSleep, Registry, RequestInfo, Sleeper, StdSleeper, StepInfo,
    StreamSink, Tool, ToolCtx, ToolExecutionMode, ToolHook, ToolOutputLimits, ToolRunner,
    TurnHooks,
};
pub use recovery::{
    complete_with_retry, BoundedRetry, RecoveryAction, RecoveryPolicy, RetryConfig,
};
pub use scheduler::{
    restart_limit_reached, sleep_due, AbortReason, Clock, FakeClock, SystemClock, TaskBlockReason,
    TaskCreationSchedule, TaskOutcome, TaskOutcomeError, TaskRecord, TaskStatus, TaskTable,
    WaitMode, WakeDecision, WakeReason, DEFAULT_RESTART_LIMIT,
};
pub use store::{Audience, InputSource};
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
