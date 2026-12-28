use super::*;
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
