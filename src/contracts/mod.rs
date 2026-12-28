//! L0 基础契约。这里不持有会话投影、存储连接或任务状态。

mod events;
mod input;
mod io;
pub(crate) mod types;

pub use events::{Event, InboxEvent, LoopEvent, Record};
pub use input::{Actor, Audience, InputSource, NewSubmission, QueueMode, SettleOutcome, UserInput};
pub use io::{
    CancelToken, Model, ModelStream, Sleeper, StreamSink, Tool, ToolCtx, ToolExecutionMode,
    ToolOutputLimits, ToolRunner,
};
pub use types::*;
