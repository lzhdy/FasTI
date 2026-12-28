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
//! 通用事务接口与内存实现。Agent SQLite journal 另有专用的事件批次写入路径。

use std::collections::VecDeque;

use serde::{Deserialize, Serialize};

use crate::contracts::Event;
pub use crate::contracts::{Actor, Audience, InputSource, NewSubmission, QueueMode, SettleOutcome};
pub use crate::session::{
    ClaimTarget, Claimed, Entry, Phase, RunState, Submission, SubmissionStatus,
};
pub use crate::storage_error::StoreError;
use crate::task_store::{TaskRecord, TaskSnapshot, TaskStore, TaskTx};

mod memory;
pub use memory::MemoryStore;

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

/// 持久存储端口：一个事务闭包完成“追加 + 认领 / 出队 + 结算 + 状态推进”。
pub trait DurableStore {
    /// 在单个事务内执行 `work`；闭包返回 Err 时全部变更回滚。
    fn commit<R>(
        &mut self,
        work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError>;

    /// 仅任务事务。默认在旧组合接口上限制可用操作，后端可独立隔离会话写入。
    fn task_transaction<R>(
        &mut self,
        work: impl FnOnce(&mut dyn TaskTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        self.commit(|tx| work(&mut TaskView(tx)))
    }

    /// 重放得到条目、未结算提交、队列与运行状态。
    fn replay(&self) -> Snapshot;

    /// 只读取任务记录，供低频外部新任务发现使用。默认复用完整 replay；
    /// SQLite 可覆盖为仅查询 tasks 表，避免轮询加载全部账本与提交。
    fn task_records(&self) -> Result<Vec<TaskRecord>, StoreError> {
        Ok(self.replay().tasks)
    }

    /// 按 id 读取已提交任务，供单任务查询绕过本地发现快照。
    /// 默认复用完整任务列表；SQLite 覆盖为主键查询。
    fn task_record(&self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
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

    fn task_transaction<R>(
        &mut self,
        work: impl FnOnce(&mut dyn TaskTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        (**self).task_transaction(work)
    }

    fn replay(&self) -> Snapshot {
        (**self).replay()
    }

    fn task_records(&self) -> Result<Vec<TaskRecord>, StoreError> {
        (**self).task_records()
    }

    fn task_record(&self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        (**self).task_record(id)
    }
}

// 旧组合事务继续对外可用。调度器只拿到以下受限视图。
struct TaskView<'a>(&'a mut dyn StoreTx);

impl TaskTx for TaskView<'_> {
    fn task_record(&mut self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        self.0.task_record(id)
    }
    fn put_task(&mut self, record: TaskRecord) -> Result<(), StoreError> {
        self.0.put_task(record)
    }
}

impl<T: DurableStore + ?Sized> TaskStore for T {
    fn task_snapshot(&self) -> Result<TaskSnapshot, StoreError> {
        Ok(TaskSnapshot {
            tasks: self.task_records()?,
        })
    }

    fn task_by_id(&self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        self.task_record(id)
    }

    fn commit_tasks<R>(
        &mut self,
        work: impl FnOnce(&mut dyn TaskTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        self.task_transaction(work)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::{CancelSource, ErrorCode, TurnEnd};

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
        record.status = crate::task_store::TaskStatus::Running;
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
