//! FasTI agent loop 内核（对应 pi-agent-core / DSH agent-loop 一层）。
//!
//! 单 crate 内分层，依赖只允许向下、可跨层、不成环：
//! - L0 契约 [`types`]：消息、工具调用、错误码、模型与工具 IO；
//! - L1 事实与队列 [`ledger`]、[`inbox`]、[`inbox_flow`]：只追加账本与投影、两队列、事件溯源收件箱 fold；
//! - L2 端口 [`ports`]：模型流式调用、工具、压缩、等待、裁决、增量出口与注册表；
//! - L2.5 模型恢复 [`recovery`]：流消费、有界重试 / 退避决策（可替换）；
//! - L2.6 模型协议 [`llm`]：分片聚合等与具体厂商无关的流式零件；
//! - L3 循环 [`agent`]：turn/step 编排、停止裁决与崩溃恢复。
//!
//! 模型提供方、工具后端、持久化、压缩与界面是外层适配器，实现 [`ports`]，
//! 依赖指向内核；内核不依赖任何具体厂商传输。

pub mod agent;
pub mod agent_task;
pub mod compaction;
pub mod host;
pub mod inbox;
pub mod inbox_flow;
pub mod ledger;
pub mod llm;
pub mod ports;
pub mod recovery;
pub mod scheduler;
pub mod sqlite_store;
pub mod store;
pub mod task_runtime;
pub mod tools;
pub mod types;

pub use agent::{Agent, RunOutcome, SteerHandle, Turn, WithdrawHandle};
pub use agent_task::{AgentDrainExecutor, AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION};
pub use compaction::ModelCompactor;
pub use host::{Host, HostHandle, HostTaskError};
pub use inbox::Inbox;
pub use ledger::{Event, Ledger, Record};
pub use llm::Assembler;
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
pub use tools::{ReadFile, RootedReadFile};
pub use types::{
    AssistantReply, CacheRetention, CallOptions, CancelSource, DoneReason, ErrorCode, ErrorTerm,
    ImagePart, ModelError, ModelEvent, ModelRequest, Msg, ReasoningBlock, Stop, ThinkingLevel,
    ToolCall, ToolChoice, ToolOutput, ToolSpec, TurnEnd, Usage,
};
