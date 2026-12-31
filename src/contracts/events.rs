//! 会话事实、记录信封与运行时通知。重放和投影由消费方实现。

use serde::{Deserialize, Serialize};

use super::input::{NewSubmission, SettleOutcome};
use super::types::{
    ErrorCode, ImagePart, ModelError, ReasoningBlock, RunStateEvent, StepCheckpoint, Stop,
    ToolCall, TurnEnd, Usage,
};

/// 收件箱生命周期事件；顺序即事实，重放结果必须确定。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum InboxEvent {
    /// 一条提交被接受并进对应队列；相同 `request_id` 的重放不重复入队。
    Submitted { id: u64, draft: NewSubmission },
    /// 一个步边界批次被认领（step 全部，第一步可再带一个 turn 队首）。
    Claimed { ids: Vec<u64> },
    /// 认领批次已真正开步（`StepStarted`），pending 清空且不可再退回。
    StepOpened,
    /// 把尚未开步的最近认领批次整批按原序退回各队列队首。
    ReturnClaimed,
    /// 首条用户条目已写入对话账本，立即关联其序号（不必等到结算）。
    /// 对齐 pi：输入入账拿到 `entry.id` 后，placed 提交即挂上该关联。
    EntryLinked {
        id: u64,
        entry_seq: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn: Option<u64>,
    },
    /// 认领提交结算，并可关联入账的用户条目序号。
    Settled {
        id: u64,
        outcome: SettleOutcome,
        entry_seq: Option<u64>,
    },
    /// 认领开跑前显式撤回一条仍在队列的提交；不经过认领 / 用户入账，
    /// 直接以未答复撤回原因终态移出队列（对齐 pi 撤回 queued submission、
    /// DSH 以 `outcome:"canceled"` 的 splice 移除待处理输入）。
    Withdrawn { id: u64, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Event {
    /// 用户消息（claim 到任务后才入账，重试不重复写）。
    User(String),
    /// 带内联图片的用户消息；旧账本无此变体，反序列化不受影响。
    UserParts {
        text: String,
        #[serde(default)]
        images: Vec<ImagePart>,
    },
    /// 模型一次完整回复。
    Assistant {
        text: Option<String>,
        calls: Vec<ToolCall>,
        stop: Stop,
        /// 需在后续多轮请求中回放的厂商块；旧账本缺该字段时按空处理。
        #[serde(default)]
        reasoning: Vec<ReasoningBlock>,
    },
    /// 与 Assistant 同批持久化的模型用量；`assistant_seq` 指向对应回复。
    /// 这是上下文估算 / 计量事实，不进入对话投影，也不对前端历史冒充一条消息。
    ModelUsage { assistant_seq: u64, usage: Usage },
    /// 工具已开始执行，用于崩溃后区分“结果未知”和“根本没启动”。
    ToolStarted { call_id: String },
    /// 工具结果（含错误结果），必须按 call_id 与调用配对。
    ToolResult {
        call_id: String,
        is_error: bool,
        content: String,
    },
    /// 重试计划。delay_ms 是相对间隔，不表示已安排跨重启唤醒。
    RetryScheduled {
        attempt: u32,
        delay_ms: u64,
        code: ErrorCode,
    },
    /// 一轮开始（先于认领消息入账），与 `TurnEnded` 按 `turn` 配对。
    TurnStarted { turn: u64 },
    /// 一轮结束及原因（完成 / 失败 / 中止）；崩溃未闭合的轮在恢复时补 `Interrupted`。
    TurnEnded { turn: u64, reason: TurnEnd },
    /// 一步开始：模型一次开口及其触发的工具批次，与 `StepEnded` 配对。
    /// 重试是同一步内的尝试，不另开步。
    StepStarted { turn: u64, step: u64 },
    /// 一步结束（只表边界）；本轮成败 / 中止原因统一看 `TurnEnded`，不重复记录。
    StepEnded { turn: u64, step: u64 },
    /// step 派生投影已经到达的持久安全点；SQLite 模式下与关系投影、meta 同一事务提交。
    StepCheckpoint(StepCheckpoint),
    /// 压缩检查点：`up_to_seq`（含）之前的事件由 `summary` 替代投影。
    Compaction { up_to_seq: u64, summary: String },
    /// 运行时上下文（时间、目录、环境等），每个 turn 首次入账一次。
    RuntimeContext { turn: u64, text: String },
    /// 内核钩子（prepareNextTurn 等）注入的上下文，区别于用户原话，投影为 Context。
    InjectedContext { turn: u64, text: String },
    /// 可执行工具集相对上次请求发生增删；投影成一条 Context 告知模型（对齐 pi
    /// declareToolChanges），工具清单本身仍走请求的 tools 字段。
    ToolCatalogChanged {
        turn: u64,
        step: u64,
        added: Vec<String>,
        removed: Vec<String>,
    },
    /// 用于重建队列、认领和结算状态的控制事件，不进入对话消息。
    Inbox(InboxEvent),
    /// 普通中止 / 重启遗弃的持久运行状态及启动消费回执。
    RunState(RunStateEvent),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub seq: u64,
    /// 账本信封中的 Unix 毫秒时间；重开时保留原值，不用于排序或证明先后。
    pub ts_ms: u64,
    pub event: Event,
}

/// 外部任务 / 接入层赋予一次 Agent 驱动的因果来源。
/// 它只携带身份，不携带用户输入或任务正文。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunOrigin {
    /// 触发本次驱动的外部操作身份，例如 task invocation。
    pub caused_by: String,
    /// 可选的父操作身份，例如 `task:<id>:attempt:<n>`。
    pub parent_id: Option<String>,
}

/// 一次真实模型流尝试的终态摘要。错误只含统一分类与消息，不含请求 / 响应正文。
#[derive(Debug, Clone, PartialEq)]
pub struct ModelAttemptEnd {
    pub duration_ms: u64,
    pub output_started: bool,
    pub stop: Option<Stop>,
    pub usage: Option<Usage>,
    pub error: Option<ModelError>,
}

/// 工具真实执行结果的元数据；内容字节数仅用于诊断，不携带内容本身。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolExecutionEnd {
    pub duration_ms: u64,
    pub outcome_unknown: bool,
    pub is_error: bool,
    pub terminate: bool,
    pub output_bytes: usize,
    pub context_bytes: usize,
    /// 工具标记为错误时的诊断文本；观察适配器会再次脱敏、截断，不记录成功输出。
    pub error: Option<String>,
}

/// loop 生命周期与易失实时事件（对应 pi `AgentEvent` 的编排 / 增量部分）。
///
/// Recorded 携带完整的账本事件。模型增量和工具进度仅用于实时通知。
/// 观察者同步接收通知，慢速输出应由观察者自行排队。
#[derive(Debug, Clone, PartialEq)]
pub enum LoopEvent {
    /// 一次 `run` 开始（先于崩溃恢复与认领）。
    RunStarted,
    /// 一次 `run` 结束，携带最终轮结束原因。
    RunEnded { reason: TurnEnd },
    /// 一条事实已写入账本（含全局序号与信封时间）。
    Recorded { seq: u64, ts_ms: u64, event: Event },
    /// 模型文本增量（不落账本，仅实时外发；重连后只能由最终 Assistant 事件对齐）。
    ModelTextDelta {
        turn: u64,
        step: u64,
        index: u32,
        delta: String,
    },
    /// 模型思考增量（不落账本，仅实时外发；重连后不能据此还原完整思考块）。
    ModelThinkingDelta {
        turn: u64,
        step: u64,
        index: u32,
        delta: String,
    },
    /// 模型开始生成一个工具调用（不落账本；id / name 可能随后补齐）。
    ModelToolCallStart {
        turn: u64,
        step: u64,
        index: u32,
        call_id: Option<String>,
        name: Option<String>,
    },
    /// 工具调用参数 JSON 原文增量（不落账本，需按 index 顺序拼接）。
    ModelToolCallArgumentsDelta {
        turn: u64,
        step: u64,
        index: u32,
        arguments_delta: String,
    },
    /// 工具调用的权威完整形态（不落账本，最终 Assistant 事件负责持久对齐）。
    ModelToolCallEnd {
        turn: u64,
        step: u64,
        index: u32,
        call: ToolCall,
    },
    /// 工具执行中的增量进度（不落账本，仅实时外发）。
    ToolProgress {
        turn: u64,
        step: u64,
        call_id: String,
        name: String,
        text: String,
    },
}
