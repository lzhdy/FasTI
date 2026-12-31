//! L0 基础契约。这里不持有会话投影、存储连接或任务状态。

mod events;
mod input;
mod io;
mod tool_result;
pub(crate) mod types;

pub use events::{
    Event, InboxEvent, LoopEvent, ModelAttemptEnd, Record, RunOrigin, ToolExecutionEnd,
};
pub use input::{Actor, Audience, InputSource, NewSubmission, QueueMode, SettleOutcome, UserInput};
pub use io::{
    CancelToken, Model, ModelStream, Sleeper, StreamSink, Tool, ToolCtx, ToolExecutionMode,
    ToolFact, ToolOutputLimits, ToolRunner,
};
pub use io::{ExecutionEvent, ToolIdentity};
pub(crate) use io::{HookRequest, Runtime};
pub use tool_result::{ToolFailure, ToolResult, ToolStage, ToolStatus};
pub use types::*;
