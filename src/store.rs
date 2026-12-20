//! 持久化运行时的事务存储内核（问题 004、007）。
//!
//! 这是 agent 循环之外的一层：五类对象在**一个事务**里读改写——
//!
//! | 对象 | 形态 |
//! |---|---|
//! | [`Entry`] | 只追加的会话事实，负载复用账本 [`Event`]，可选带作者 [`Actor`] |
//! | [`Submission`] | 每条输入的幂等 id、队列模式、来源 / 定向与结算状态 |
//! | 两队列 | `next_step`（插队）与 `next_turn`（后续任务）的提交 id 顺序 |
//! | [`TaskRecord`] | 005 调度任务的状态、依赖、取消、checkpoint、outcome 与 owner 边 |
//! | [`RunState`] | turn/step、阶段、尝试次数、到期时间、重启计数、中止请求 |
//!
//! 循环只依赖 [`DurableStore`] 的原子提交口与 [`StoreTx`] 的事务内操作，不直接碰
//! SQLite / 文件。当前 [`MemoryStore`] 在状态副本上执行闭包：成功才整体替换，
//! 闭包返回 [`StoreError`] 则丢弃副本，以此在单进程内表达“要么全成、要么全不变”。
//!
//! 它**不是**崩溃安全的真实事务：跨进程原子提交、WAL、fsync、撕裂尾行修复由后续
//! SQLite 适配器（或带修复的 JSONL 介质）提供；本模块先把对象、幂等与认领状态机定死。

use std::collections::VecDeque;

use serde::{Deserialize, Serialize};

use crate::inbox::UserInput;
use crate::ledger::Event;
use crate::scheduler::TaskRecord;
use crate::types::{CancelSource, TurnEnd};

/// 一条事实的产生者（问题 007）。单角色旧数据为 `None`；圆桌 / 多模型时区分
/// 人格与实际 provider/model。内核只存取，不据此改变投影算法。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Actor {
    /// 人格 / 角色 id；未配置人格时为 `None`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persona_id: Option<String>,
    /// 实际服务提供方（如 `openai` / `deepseek`）。
    pub provider: String,
    /// 实际模型 id。
    pub model: String,
}

/// 输入进入哪条队列（对齐 pi steer / followUp）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueueMode {
    /// 模型干活期间的插队，在下一个步边界并入（next-step）。
    Steer,
    /// 本轮彻底停后再处理的后续任务（next-turn）。
    FollowUp,
}

/// 输入来源（问题 007）。语音 / 定时 / 主动搭话等外层触发在提交时标明，
/// 与用户手输区分；当前内核只存取，不改变循环顺序。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InputSource {
    /// 界面文本 / 键盘输入。
    UserText,
    /// 语音转写后提交。
    Voice,
    /// 定时提醒 / 例行程序触发。
    Scheduled,
    /// 主动搭话产生。
    Proactive,
    /// 系统注入（运行时上下文、钩子说明等非用户原话）。
    System,
}

impl InputSource {
    /// HTTP / 任务输入共用的线格式；持久化枚举本身仍由 Serde 表示。
    pub fn parse_wire(value: &str) -> Result<Self, String> {
        Ok(match value {
            "user_text" => Self::UserText,
            "voice" => Self::Voice,
            "scheduled" => Self::Scheduled,
            "proactive" => Self::Proactive,
            "system" => Self::System,
            other => return Err(format!("未知 source：{other}")),
        })
    }
}

/// 输入的目标角色（问题 007）：默认当前角色、指定某角色，或全体广播。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Audience {
    /// 未指定定向，交给当前 / 默认会话。
    Default,
    /// 定向到某个角色 id（名字定向）。
    Persona(String),
    /// 全体广播。
    All,
}

impl Audience {
    /// 字符串形式只接受 default / all；角色定向由 [`Self::persona`] 构造。
    pub fn parse_wire_flag(value: &str) -> Result<Self, String> {
        Ok(match value {
            "default" => Self::Default,
            "all" => Self::All,
            other => return Err(format!("未知 audience：{other}")),
        })
    }

    pub fn persona(value: &str) -> Result<Self, String> {
        if value.trim().is_empty() {
            return Err("audience.persona 不能为空".to_string());
        }
        if value.contains('\0') {
            return Err("audience.persona 不能包含 NUL".to_string());
        }
        Ok(Self::Persona(value.to_string()))
    }
}

/// 提交的结算结果（对齐 pi submission 终态）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SettleOutcome {
    /// 已处理并产生答复。
    Answered,
    /// 已直接结算（如直接写入 / 无需模型答复）。
    Done,
    /// 未答复即终结；`reason` 说明中止 / 失败 / 丢弃原因。
    Unanswered { reason: String },
}

/// 一条提交的生命周期状态。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubmissionStatus {
    /// 已入队，等待认领。
    Queued,
    /// 已被认领、尚未结算（入账窗口 / 处理中）。
    Placed,
    /// 已到终态。
    Settled(SettleOutcome),
}

/// 一条幂等提交：输入内容、入队模式、来源定向与状态。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Submission {
    /// 存储内部连续 id。
    pub id: u64,
    /// 调用方提供的幂等键；同一键重试返回同一条，不重复入队 / 执行。
    pub request_id: String,
    pub input: UserInput,
    pub mode: QueueMode,
    pub source: InputSource,
    pub audience: Audience,
    pub status: SubmissionStatus,
    /// 认领后入账的用户 Entry 序号；入账前为 `None`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_seq: Option<u64>,
}

/// 只追加条目：连续序号 + 账本事实 + 可选作者。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub seq: u64,
    pub event: Event,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<Actor>,
}

/// 认领目标：先取空插队，再取本 turn 队首。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimTarget {
    NextStep,
    NextTurn,
}

/// 一次成功认领的提交。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claimed {
    pub id: u64,
    pub request_id: String,
    pub mode: QueueMode,
    pub input: UserInput,
}

/// 循环当前所处阶段（RunState 检查点的一部分）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Idle,
    Claimed,
    Requesting,
    ExecutingTools,
    Waiting,
}

/// 跨重启的运行状态与检查点（问题 004）。
///
/// 长等待的绝对到期、重启计数、中止请求与结束原因随事务提交；调度 / 唤醒执行
/// 归 005，本对象只保证这些字段有一致的落盘位置。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunState {
    pub turn: u64,
    pub step: u64,
    pub phase: Phase,
    /// 当前步的模型请求尝试次数（重试是同一步内的再次尝试）。
    pub attempt: u32,
    /// 退避 / 睡眠的绝对到期毫秒时间戳；`None` 表示没有持久等待。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due_ms: Option<u64>,
    /// 反复在检查点前崩溃的重启计数（上限策略待定，参考 pi 默认 5）。
    pub restart_count: u32,
    /// 已持久化的中止请求来源；`None` 表示未请求中止。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel: Option<CancelSource>,
    /// 最近一轮的结束原因；运行中为 `None`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_reason: Option<TurnEnd>,
}

impl Default for RunState {
    fn default() -> Self {
        Self {
            turn: 0,
            step: 0,
            phase: Phase::Idle,
            attempt: 0,
            due_ms: None,
            restart_count: 0,
            cancel: None,
            end_reason: None,
        }
    }
}

/// 存储重放得到的完整当前态。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub next_seq: u64,
    pub next_submission_id: u64,
    pub entries: Vec<Entry>,
    pub submissions: Vec<Submission>,
    pub step_queue: VecDeque<u64>,
    pub turn_queue: VecDeque<u64>,
    #[serde(default)]
    pub tasks: Vec<TaskRecord>,
    pub run: RunState,
}

impl Default for Snapshot {
    fn default() -> Self {
        Self {
            next_seq: 0,
            next_submission_id: 1,
            entries: Vec::new(),
            submissions: Vec::new(),
            step_queue: VecDeque::new(),
            turn_queue: VecDeque::new(),
            tasks: Vec::new(),
            run: RunState::default(),
        }
    }
}

/// 新建提交的入参（幂等键、内容、队列与来源定向）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewSubmission {
    pub request_id: String,
    pub input: UserInput,
    pub mode: QueueMode,
    pub source: InputSource,
    pub audience: Audience,
}

impl NewSubmission {
    /// 一条默认用户文本：follow-up 队列、文本来源、默认定向。
    pub fn user_text(request_id: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            request_id: request_id.into(),
            input: UserInput::text(text),
            mode: QueueMode::FollowUp,
            source: InputSource::UserText,
            audience: Audience::Default,
        }
    }

    /// 构造 JSONL 收件箱提交，并把提交 id 同步写入用户输入。
    /// Agent 后续据此把 User 与 EntryLinked 同批落账；id 必须与 Submitted 相同。
    pub fn user_text_for_submission(
        id: u64,
        request_id: impl Into<String>,
        text: impl Into<String>,
    ) -> Self {
        let mut draft = Self::user_text(request_id, text);
        draft.input.flow_id = Some(id);
        draft
    }
}

/// 事务内可执行的读改写操作。所有变更只在 [`DurableStore::commit`] 成功后生效。
pub trait StoreTx {
    /// 追加一条条目，返回连续序号。
    fn append_entry(&mut self, event: Event, actor: Option<Actor>) -> u64;

    /// 幂等提交：同一 `request_id` 已存在时原样返回其 id，不重复入队。
    fn submit(&mut self, draft: NewSubmission) -> Result<u64, StoreError>;

    /// 从指定队列认领队首；认领后提交转为 [`SubmissionStatus::Placed`]。
    fn claim(&mut self, target: ClaimTarget) -> Option<Claimed>;

    /// 把已认领但未入账 / 步前被拒的提交按原序退回队首，状态回到 Queued。
    fn requeue_front(&mut self, id: u64) -> Result<(), StoreError>;

    /// 结算一条已认领提交，并可关联入账的用户条目序号。
    fn settle(
        &mut self,
        id: u64,
        outcome: SettleOutcome,
        entry_seq: Option<u64>,
    ) -> Result<(), StoreError>;

    /// 新增或完整替换一条调度任务记录。任务状态、checkpoint、outcome 与 owner 边
    /// 与同一事务中的提交 / 运行状态一起原子提交；不存在独立的隐式任务表提交。
    fn put_task(&mut self, record: TaskRecord) -> Result<(), StoreError>;

    /// 在当前事务内读取一条任务，供执行回执校验持久 attempt / Running 状态。
    fn task_record(&mut self, id: &str) -> Result<Option<TaskRecord>, StoreError>;

    /// 可变运行状态检查点，随事务一起提交。
    fn run_state(&mut self) -> &mut RunState;
}

/// 存储操作的状态错误（非 IO 错误）。真实适配器的连接 / SQL / 磁盘错误用
/// [`StoreError::Backend`] 上抛；存储提交失败按致命错误处理，不做进程内盲目重试。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    /// 提交 id 不存在。
    NotFound(u64),
    /// 当前状态不允许该流转（如对 Queued 提交结算、重复结算）。
    InvalidState(u64, String),
    /// 持久任务已被其他写入者推进，当前执行令牌或前置状态失效。
    Conflict {
        /// 能确定冲突任务时返回其 id；非任务冲突为 None。
        task_id: Option<String>,
        /// 不含存储连接信息的冲突说明。
        message: String,
    },
    /// 底层数据库 / 序列化 / IO 失败。
    Backend(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::NotFound(id) => write!(f, "提交 {id} 不存在"),
            StoreError::InvalidState(id, msg) => write!(f, "提交 {id} 状态非法：{msg}"),
            StoreError::Conflict { message, .. } => write!(f, "存储状态冲突：{message}"),
            StoreError::Backend(msg) => write!(f, "存储后端错误：{msg}"),
        }
    }
}

impl std::error::Error for StoreError {}

impl StoreError {
    /// 返回持久状态冲突对应的任务 id（若错误能定位到单条任务）。
    pub fn conflict_task_id(&self) -> Option<&str> {
        match self {
            Self::Conflict { task_id, .. } => task_id.as_deref(),
            _ => None,
        }
    }
}

/// 持久存储端口：一个事务闭包完成“追加 + 认领 / 出队 + 结算 + 状态推进”。
pub trait DurableStore {
    /// 在单个事务内执行 `work`；闭包返回 Err 时全部变更回滚。
    fn commit<R>(
        &mut self,
        work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError>;

    /// 重放得到条目、未结算提交、队列与运行状态。
    fn replay(&self) -> Snapshot;

    /// 只读取任务记录，供低频外部新任务发现使用。默认复用完整 replay；
    /// SQLite 可覆盖为仅查询 tasks 表，避免轮询加载全部账本与提交。
    fn task_records(&self) -> Result<Vec<crate::scheduler::TaskRecord>, StoreError> {
        Ok(self.replay().tasks)
    }

    /// 按 id 读取已提交任务，供单任务查询绕过本地发现快照。
    /// 默认复用完整任务列表；SQLite 覆盖为主键查询。
    fn task_record(&self, id: &str) -> Result<Option<crate::scheduler::TaskRecord>, StoreError> {
        Ok(self.task_records()?.into_iter().find(|task| task.id == id))
    }
}

impl<T: DurableStore + ?Sized> DurableStore for &mut T {
    fn commit<R>(
        &mut self,
        work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        (**self).commit(work)
    }

    fn replay(&self) -> Snapshot {
        (**self).replay()
    }

    fn task_records(&self) -> Result<Vec<crate::scheduler::TaskRecord>, StoreError> {
        (**self).task_records()
    }

    fn task_record(&self, id: &str) -> Result<Option<crate::scheduler::TaskRecord>, StoreError> {
        (**self).task_record(id)
    }
}

/// 进程内事务实现：在 [`Snapshot`] 副本上跑事务，成功才替换。
#[derive(Debug, Default)]
pub struct MemoryStore {
    state: Snapshot,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// 直接查看当前已提交状态（测试 / 只读投影用）。
    pub fn snapshot(&self) -> &Snapshot {
        &self.state
    }
}

/// 事务进行中的可变句柄，作用在一份临时状态上。
struct MemTx<'a> {
    state: &'a mut Snapshot,
}

impl<'a> MemTx<'a> {
    fn submission_mut(&mut self, id: u64) -> Result<&mut Submission, StoreError> {
        self.state
            .submissions
            .iter_mut()
            .find(|s| s.id == id)
            .ok_or(StoreError::NotFound(id))
    }

    fn queue_mut(&mut self, target: ClaimTarget) -> &mut VecDeque<u64> {
        match target {
            ClaimTarget::NextStep => &mut self.state.step_queue,
            ClaimTarget::NextTurn => &mut self.state.turn_queue,
        }
    }
}

impl StoreTx for MemTx<'_> {
    fn append_entry(&mut self, event: Event, actor: Option<Actor>) -> u64 {
        let seq = self.state.next_seq;
        self.state.next_seq += 1;
        self.state.entries.push(Entry { seq, event, actor });
        seq
    }

    fn submit(&mut self, draft: NewSubmission) -> Result<u64, StoreError> {
        if let Some(existing) = self
            .state
            .submissions
            .iter()
            .find(|s| s.request_id == draft.request_id)
        {
            return Ok(existing.id);
        }

        let id = self.state.next_submission_id;
        self.state.next_submission_id += 1;
        let mut submission = Submission {
            id,
            request_id: draft.request_id,
            input: draft.input,
            mode: draft.mode,
            source: draft.source,
            audience: draft.audience,
            status: SubmissionStatus::Queued,
            entry_seq: None,
        };
        // 队列归属以 mode 为准，避免调用方传入不一致的目标队列。
        let queue = match draft.mode {
            QueueMode::Steer => &mut self.state.step_queue,
            QueueMode::FollowUp => &mut self.state.turn_queue,
        };
        queue.push_back(id);
        submission.mode = draft.mode;
        self.state.submissions.push(submission);
        Ok(id)
    }

    fn claim(&mut self, target: ClaimTarget) -> Option<Claimed> {
        let id = self.queue_mut(target).pop_front()?;
        let submission = self
            .state
            .submissions
            .iter_mut()
            .find(|s| s.id == id)
            .expect("队列中的 id 必须对应一条提交");
        if submission.status != SubmissionStatus::Queued {
            // 正常状态机下不会发生：队列只保留 Queued 项。fail-closed 跳过坏 id。
            return None;
        }
        submission.status = SubmissionStatus::Placed;
        Some(Claimed {
            id,
            request_id: submission.request_id.clone(),
            mode: submission.mode,
            input: submission.input.clone(),
        })
    }

    fn requeue_front(&mut self, id: u64) -> Result<(), StoreError> {
        let submission = self.submission_mut(id)?;
        if !matches!(submission.status, SubmissionStatus::Placed) {
            return Err(StoreError::InvalidState(
                id,
                "只有已认领（Placed）未结算的提交才能退回".to_string(),
            ));
        }
        let mode = submission.mode;
        submission.status = SubmissionStatus::Queued;
        match mode {
            QueueMode::Steer => self.state.step_queue.push_front(id),
            QueueMode::FollowUp => self.state.turn_queue.push_front(id),
        }
        Ok(())
    }

    fn settle(
        &mut self,
        id: u64,
        outcome: SettleOutcome,
        entry_seq: Option<u64>,
    ) -> Result<(), StoreError> {
        let submission = self.submission_mut(id)?;
        if !matches!(submission.status, SubmissionStatus::Placed) {
            return Err(StoreError::InvalidState(
                id,
                format!("当前状态 {:?}，不能结算", submission.status),
            ));
        }
        submission.status = SubmissionStatus::Settled(outcome);
        submission.entry_seq = entry_seq;
        Ok(())
    }

    fn put_task(&mut self, record: TaskRecord) -> Result<(), StoreError> {
        if let Some(existing) = self
            .state
            .tasks
            .iter_mut()
            .find(|current| current.id == record.id)
        {
            *existing = record;
        } else {
            self.state.tasks.push(record);
        }
        Ok(())
    }

    fn task_record(&mut self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        Ok(self
            .state
            .tasks
            .iter()
            .find(|record| record.id == id)
            .cloned())
    }

    fn run_state(&mut self) -> &mut RunState {
        &mut self.state.run
    }
}

impl DurableStore for MemoryStore {
    fn commit<R>(
        &mut self,
        work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        let mut draft = self.state.clone();
        let mut tx = MemTx { state: &mut draft };
        match work(&mut tx) {
            Ok(result) => {
                self.state = draft;
                Ok(result)
            }
            Err(error) => Err(error), // draft 丢弃：append / claim / 状态修改全部回滚
        }
    }

    fn replay(&self) -> Snapshot {
        self.state.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ErrorCode;

    fn user_req(id: &str, text: &str, mode: QueueMode) -> NewSubmission {
        let mut draft = NewSubmission::user_text(id, text);
        draft.mode = mode;
        draft
    }

    #[test]
    fn submit_is_idempotent_and_queues_by_mode() {
        let mut store = MemoryStore::new();
        let first = store
            .commit(|tx| tx.submit(user_req("r1", "你好", QueueMode::FollowUp)))
            .unwrap();
        let second = store
            .commit(|tx| tx.submit(user_req("r1", "重复提交", QueueMode::Steer)))
            .unwrap();
        assert_eq!(first, second, "同一 request_id 返回同一提交 id");

        let snap = store.replay();
        assert_eq!(snap.submissions.len(), 1, "不重复创建提交");
        assert_eq!(snap.turn_queue, VecDeque::from([1]));
        assert!(snap.step_queue.is_empty());
        assert_eq!(
            snap.submissions[0].input.text, "你好",
            "幂等重试不改写原内容"
        );
    }

    #[test]
    fn claim_prefers_steps_then_turns_and_marks_placed() {
        let mut store = MemoryStore::new();
        store
            .commit(|tx| {
                tx.submit(user_req("t1", "后续任务", QueueMode::FollowUp))?;
                tx.submit(user_req("s1", "插队", QueueMode::Steer))?;
                Ok(())
            })
            .unwrap();

        let step = store
            .commit(|tx| Ok(tx.claim(ClaimTarget::NextStep)))
            .unwrap()
            .expect("应先取到插队");
        assert_eq!(step.request_id, "s1");
        assert_eq!(step.mode, QueueMode::Steer);

        let turn = store
            .commit(|tx| Ok(tx.claim(ClaimTarget::NextTurn)))
            .unwrap()
            .expect("再取到 turn");
        assert_eq!(turn.request_id, "t1");

        let snap = store.replay();
        assert!(snap.step_queue.is_empty() && snap.turn_queue.is_empty());
        assert!(snap
            .submissions
            .iter()
            .all(|s| s.status == SubmissionStatus::Placed));
    }

    #[test]
    fn requeue_front_restores_order_and_allows_reclaim() {
        let mut store = MemoryStore::new();
        store
            .commit(|tx| tx.submit(user_req("t1", "一", QueueMode::FollowUp)))
            .unwrap();
        store
            .commit(|tx| tx.submit(user_req("t2", "二", QueueMode::FollowUp)))
            .unwrap();

        let first = store
            .commit(|tx| Ok(tx.claim(ClaimTarget::NextTurn)))
            .unwrap()
            .unwrap();
        assert_eq!(first.request_id, "t1");

        // 步前取消 / 准入拒绝：t1 退回队首，t2 仍在其后。
        store.commit(|tx| tx.requeue_front(first.id)).unwrap();

        let snap = store.replay();
        assert_eq!(snap.turn_queue, VecDeque::from([1, 2]));
        assert_eq!(snap.submissions[0].status, SubmissionStatus::Queued);

        let again = store
            .commit(|tx| Ok(tx.claim(ClaimTarget::NextTurn)))
            .unwrap()
            .unwrap();
        assert_eq!(again.request_id, "t1", "退回后应最先被重新认领");
    }

    #[test]
    fn settle_records_outcome_and_entry_seq_and_rejects_double_settle() {
        let mut store = MemoryStore::new();
        let id = store
            .commit(|tx| tx.submit(NewSubmission::user_text("r1", "hi")))
            .unwrap();
        store
            .commit(|tx| {
                let claimed = tx.claim(ClaimTarget::NextTurn).expect("claimed");
                let seq = tx.append_entry(Event::User("hi".into()), None);
                tx.settle(claimed.id, SettleOutcome::Answered, Some(seq))
            })
            .unwrap();

        let snap = store.replay();
        let s = &snap.submissions[0];
        assert_eq!(s.status, SubmissionStatus::Settled(SettleOutcome::Answered));
        assert_eq!(s.entry_seq, Some(0));
        assert_eq!(snap.entries.len(), 1);

        let err = store
            .commit(|tx| tx.settle(id, SettleOutcome::Done, None))
            .unwrap_err();
        assert!(matches!(err, StoreError::InvalidState(..)));
    }

    #[test]
    fn failed_commit_rolls_back_all_changes() {
        let mut store = MemoryStore::new();
        let before = store.replay();

        let err = store
            .commit(|tx| {
                tx.submit(NewSubmission::user_text("r1", "hi"))?;
                tx.append_entry(Event::User("hi".into()), None);
                tx.put_task(TaskRecord::pending("rolled-back"))?;
                // 对一个不存在的 id 结算，触发错误，整个事务应回滚。
                tx.settle(999, SettleOutcome::Done, None)
            })
            .unwrap_err();
        assert!(matches!(err, StoreError::NotFound(999)));

        let after = store.replay();
        assert_eq!(after, before, "失败事务不得留下提交、条目或序号增长");
    }

    #[test]
    fn run_state_commits_with_transaction() {
        let mut store = MemoryStore::new();
        store
            .commit(|tx| {
                let run = tx.run_state();
                run.turn = 3;
                run.step = 2;
                run.phase = Phase::Requesting;
                run.attempt = 1;
                run.due_ms = Some(1_700_000_000_000);
                run.restart_count = 2;
                run.cancel = Some(CancelSource::User);
                run.end_reason = Some(TurnEnd::Failed {
                    code: ErrorCode::Server,
                    message: "boom".into(),
                });
                Ok(())
            })
            .unwrap();

        let run = &store.replay().run;
        assert_eq!(run.turn, 3);
        assert_eq!(run.step, 2);
        assert_eq!(run.phase, Phase::Requesting);
        assert_eq!(run.attempt, 1);
        assert_eq!(run.due_ms, Some(1_700_000_000_000));
        assert_eq!(run.restart_count, 2);
        assert_eq!(run.cancel, Some(CancelSource::User));
        assert_eq!(
            run.end_reason,
            Some(TurnEnd::Failed {
                code: ErrorCode::Server,
                message: "boom".into()
            })
        );
    }

    #[test]
    fn task_record_upsert_replaces_same_id_without_duplicate() {
        let mut store = MemoryStore::new();
        let mut record = TaskRecord::pending("task-1");
        record.restarts = 2;
        store.commit(|tx| tx.put_task(record.clone())).unwrap();
        record.status = crate::scheduler::TaskStatus::Running;
        record.checkpoint = Some(serde_json::json!({"phase": "generate", "attempt": 1}));
        store.commit(|tx| tx.put_task(record.clone())).unwrap();

        let tasks = &store.replay().tasks;
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0], record);
    }

    #[test]
    fn submission_source_audience_and_actor_roundtrip_json() {
        let mut store = MemoryStore::new();
        store
            .commit(|tx| {
                let mut draft = NewSubmission::user_text("voice-1", "你好");
                draft.source = InputSource::Voice;
                draft.audience = Audience::Persona("pet-1".into());
                let id = tx.submit(draft)?;
                tx.append_entry(
                    Event::Assistant {
                        text: Some("在".into()),
                        calls: vec![],
                        stop: crate::types::Stop::Completed,
                        reasoning: vec![],
                    },
                    Some(Actor {
                        persona_id: Some("pet-1".into()),
                        provider: "deepseek".into(),
                        model: "chat".into(),
                    }),
                );
                Ok(id)
            })
            .unwrap();

        let json = serde_json::to_string(&store.replay()).unwrap();
        let back: Snapshot = serde_json::from_str(&json).unwrap();
        let s = &back.submissions[0];
        assert_eq!(s.source, InputSource::Voice);
        assert_eq!(s.audience, Audience::Persona("pet-1".into()));
        assert_eq!(back.entries[0].actor.as_ref().unwrap().model, "chat");
    }
}
