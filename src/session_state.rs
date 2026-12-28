//! L1 会话状态。账本是外部输入和对话历史的唯一事实源。
//! 收件箱投影从已确认记录重建，内部派生输入只在本进程排队。

use crate::contracts::{Event, Record, UserInput};
use crate::inbox::Inbox;
use crate::inbox_flow::{InboxEvent, InboxFlow};
use crate::ledger::Ledger;
use crate::session::History;

#[derive(Default)]
pub struct SessionState {
    ledger: Ledger,
    flow: InboxFlow,
    internal: Inbox,
    turn_no: u64,
    restored: bool,
}

impl SessionState {
    /// 与挂载日志一样，在首次恢复时重放已有记录。
    pub fn from_ledger(ledger: Ledger) -> Self {
        Self {
            ledger,
            ..Self::default()
        }
    }

    /// 消费整个会话，丢弃派生投影与未入账的内部队列。
    pub fn into_ledger(self) -> Ledger {
        self.ledger
    }

    pub fn history(&self) -> &History {
        self.ledger.history()
    }

    /// 供需要账本只读视图的压缩器和宿主使用。
    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    pub fn inbox_projection(&self) -> &InboxFlow {
        &self.flow
    }

    pub(crate) fn attach_ledger(&mut self, ledger: Ledger) {
        self.ledger = ledger;
        self.flow = InboxFlow::default();
        self.restored = false;
    }

    pub(crate) fn is_restored(&self) -> bool {
        self.restored
    }

    pub(crate) fn restore_projection(&mut self) -> std::io::Result<()> {
        if !self.restored {
            self.flow = self.ledger.inbox_flow().map_err(|error| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("收件箱控制事件重放失败，账本状态不一致：{error}"),
                )
            })?;
        }
        Ok(())
    }

    /// 补偿记录提交成功后才能确认恢复进度。
    pub(crate) fn finish_recovery(&mut self, max_turn: u64, resume: bool) {
        self.turn_no = self.turn_no.max(max_turn);
        self.restored |= resume;
    }

    pub(crate) fn next_turn(&self) -> u64 {
        self.turn_no + 1
    }

    pub(crate) fn submitted_input(&self, id: u64) -> Option<UserInput> {
        self.flow
            .submissions
            .get(&id)
            .map(|sub| sub.draft.input.clone())
    }

    pub(crate) fn push_internal_step(&mut self, text: String) {
        self.internal.push_step(text);
    }

    pub(crate) fn drain_internal_steps(&mut self) -> Vec<UserInput> {
        self.internal.drain_steps()
    }

    pub(crate) fn return_internal_steps_front(&mut self, inputs: Vec<UserInput>) {
        self.internal.return_steps_front(inputs);
    }

    /// 外部提交的 User 与 EntryLinked 必须同批入账。内部输入没有提交身份。
    pub(crate) fn input_events(&self, turn: u64, input: UserInput) -> Vec<Event> {
        let user = if input.images.is_empty() {
            Event::User(input.text)
        } else {
            Event::UserParts {
                text: input.text,
                images: input.images,
            }
        };
        let mut events = vec![user];
        if let Some(id) = input.flow_id {
            events.push(Event::Inbox(InboxEvent::EntryLinked {
                id,
                entry_seq: self.ledger.next_seq(),
                turn: Some(turn),
            }));
        }
        events
    }

    /// 先确认整批，再按记录顺序更新派生状态。观察者看到每条记录对应的投影。
    pub(crate) fn commit_batch(
        &mut self,
        events: Vec<Event>,
        mut confirmed: impl FnMut(&Record, Option<(&InboxFlow, &[u64])>),
    ) -> std::io::Result<Vec<u64>> {
        let first = self.ledger.records().len();
        let seqs = self.ledger.commit_session_batch(events)?;
        for record in &self.ledger.records()[first..] {
            if let Event::TurnStarted { turn } = &record.event {
                self.turn_no = *turn;
            }
            if let Event::Inbox(event) = &record.event {
                let ids = self.flow.affected_ids(event);
                self.flow
                    .apply_at(event, Some(record.ts_ms))
                    .expect("收件箱事件违反状态机：内存投影与账本不一致");
                confirmed(record, Some((&self.flow, &ids)));
            } else {
                confirmed(record, None);
            }
        }
        Ok(seqs)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_append_for_test(&mut self) {
        self.ledger.fail_next_append_for_test();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::NewSubmission;

    fn submission() -> Event {
        Event::Inbox(InboxEvent::Submitted {
            id: 0,
            draft: NewSubmission::user_text_for_submission(0, "request", "外部输入"),
        })
    }

    #[test]
    fn replay_restores_only_submitted_inputs() {
        let mut session = SessionState::default();
        session.push_internal_step("内部提示".into());
        session.commit_batch(vec![submission()], |_, _| {}).unwrap();
        let pending = session.drain_internal_steps();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].flow_id, None);
        assert_eq!(session.submitted_input(0).unwrap().flow_id, Some(0));
        session.return_internal_steps_front(pending);
        let projection = session.inbox_projection().clone();
        assert_eq!(projection.turn, [0]);

        let mut reopened = SessionState::from_ledger(session.into_ledger());
        reopened.restore_projection().unwrap();
        assert_eq!(reopened.inbox_projection(), &projection);
        assert!(reopened.drain_internal_steps().is_empty());
    }

    #[test]
    fn rejected_batch_does_not_advance_or_publish_state() {
        let mut session = SessionState::default();
        session.fail_next_append_for_test();
        let events = vec![submission(), Event::TurnStarted { turn: 1 }];
        assert!(session
            .commit_batch(events, |_, _| panic!("失败批次不能发布"))
            .is_err());
        assert!(session.history().records().is_empty());
        assert_eq!(session.inbox_projection(), &InboxFlow::default());
        assert_eq!(session.next_turn(), 1);
    }
}
