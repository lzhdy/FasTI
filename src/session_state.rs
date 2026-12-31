//! L1 会话读写与投影。默认从账本派生状态，也可直接更新消息和收件箱。
use std::io;

use crate::contracts::{Event, Msg, Record, RunRecovery, RunStateEvent, UserInput};
use crate::inbox::Inbox;
use crate::inbox_flow::{FlowStatus, InboxEvent, InboxFlow};
use crate::ledger::Ledger;
use crate::session::{prepare_batch, recovery, History, TurnHistory};

/// 可注入的会话状态。只需提供当前消息、收件箱和原子更新，无需保存事件历史。
/// 序号与时间由 L1 分配。apply 只接收本次变更，失败必须保留原状态。
/// 成功时 messages 返回可直接发送给模型的历史，inbox_projection 包含本批收件箱变更。
pub trait Session {
    fn messages(&self) -> Vec<Msg>;
    fn inbox_projection(&self) -> &InboxFlow;
    fn apply(&mut self, changes: &[Record]) -> io::Result<()>;
}

/// 默认适配器。外部提交和消息均以账本为准。
#[derive(Default)]
pub struct LedgerSession {
    ledger: Ledger,
    flow: InboxFlow,
    turn_start: usize,
}

/// 注入状态的进程内适配器。仅暂存当前轮的通知，轮末交给观察者。
pub struct LiveSession<S> {
    state: S,
    next_seq: u64,
    pending: Option<RunRecovery>,
    turn: Vec<Record>,
}

/// 两种装配共用的读写入口。存储扩展由适配器提供，不要求注入状态实现。
#[doc(hidden)]
pub trait Backend {
    fn messages(&self) -> Vec<Msg>;
    fn inbox_projection(&self) -> &InboxFlow;
    fn next_seq(&self) -> u64;
    fn commit(&mut self, events: Vec<Event>, confirmed: &mut Confirmed<'_>) -> io::Result<()>;
    fn pending_request(&self) -> Option<RunRecovery>;
    fn turn_history(&mut self, turn: u64) -> TurnHistory;
    fn restore(
        &mut self,
        _cold: bool,
        _request: Option<RunRecovery>,
    ) -> io::Result<(u64, Vec<Event>)> {
        Ok((0, Vec::new()))
    }
    fn compaction_source(&self) -> Option<&Ledger> {
        None
    }
}

pub type Confirmed<'a> = dyn FnMut(&Record, Option<(&InboxFlow, &[u64])>) + 'a;

impl Backend for LedgerSession {
    fn messages(&self) -> Vec<Msg> {
        self.ledger.project_for_model()
    }
    fn inbox_projection(&self) -> &InboxFlow {
        &self.flow
    }
    fn next_seq(&self) -> u64 {
        self.ledger.next_seq()
    }
    fn compaction_source(&self) -> Option<&Ledger> {
        Some(&self.ledger)
    }
    fn pending_request(&self) -> Option<RunRecovery> {
        recovery::pending_request(self.ledger.records())
    }
    fn turn_history(&mut self, turn: u64) -> TurnHistory {
        self.ledger
            .history()
            .turn_history_from(turn, self.turn_start)
    }
    fn restore(
        &mut self,
        cold: bool,
        request: Option<RunRecovery>,
    ) -> io::Result<(u64, Vec<Event>)> {
        if cold {
            self.flow = self.ledger.inbox_flow().map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("收件箱控制事件重放失败，账本状态不一致：{error}"),
                )
            })?;
        }
        Ok(recovery::close_open_calls(self.ledger.records(), request))
    }
    fn commit(&mut self, events: Vec<Event>, confirmed: &mut Confirmed<'_>) -> io::Result<()> {
        let first = self.ledger.records().len();
        self.ledger.commit_session_batch(events)?;
        for (offset, record) in self.ledger.records()[first..].iter().enumerate() {
            if matches!(record.event, Event::TurnStarted { .. }) {
                self.turn_start = first + offset;
            }
            publish(record, &mut self.flow, confirmed);
        }
        Ok(())
    }
}

fn publish(record: &Record, flow: &mut InboxFlow, confirmed: &mut Confirmed<'_>) {
    if let Event::Inbox(event) = &record.event {
        let ids = flow.affected_ids(event);
        flow.apply_at(event, Some(record.ts_ms))
            .expect("收件箱事件违反状态机：内存投影与账本不一致");
        confirmed(record, Some((flow, &ids)));
    } else {
        confirmed(record, None);
    }
}

impl<S: Session> Backend for LiveSession<S> {
    fn messages(&self) -> Vec<Msg> {
        crate::session::projection::project_messages(self.state.messages())
    }
    fn inbox_projection(&self) -> &InboxFlow {
        self.state.inbox_projection()
    }
    fn next_seq(&self) -> u64 {
        self.next_seq
    }
    fn pending_request(&self) -> Option<RunRecovery> {
        self.pending
    }
    fn turn_history(&mut self, turn: u64) -> TurnHistory {
        TurnHistory::from_records(turn, std::mem::take(&mut self.turn))
    }
    fn commit(&mut self, events: Vec<Event>, confirmed: &mut Confirmed<'_>) -> io::Result<()> {
        let batch = prepare_batch(self.next_seq, events)?;
        // 只有收件箱变更需要逐事件的通知视图。它不参与提交或后续读取。
        let mut before = batch
            .iter()
            .any(|r| matches!(r.event, Event::Inbox(_)))
            .then(|| self.state.inbox_projection().clone());
        self.state.apply(&batch)?;
        for record in batch {
            self.next_seq = record.seq + 1;
            match record.event {
                Event::TurnStarted { .. } => self.turn.clear(),
                Event::RunState(RunStateEvent::Requested(request)) => self.pending = Some(request),
                Event::RunState(RunStateEvent::Recovered(_)) => self.pending = None,
                _ => {}
            }
            if let Some(flow) = &mut before {
                publish(&record, flow, confirmed);
            } else {
                confirmed(&record, None);
            }
            if !self.turn.is_empty() || matches!(record.event, Event::TurnStarted { .. }) {
                self.turn.push(record);
            }
        }
        Ok(())
    }
}

pub struct SessionState<B = LedgerSession> {
    backend: B,
    internal: Inbox,
    turn_no: u64,
    restored: bool,
}

impl Default for SessionState {
    fn default() -> Self {
        Self::from_ledger(Ledger::default())
    }
}

impl SessionState {
    /// 在首次恢复时从已有记录重建投影。
    pub fn from_ledger(ledger: Ledger) -> Self {
        Self {
            backend: LedgerSession {
                ledger,
                flow: InboxFlow::default(),
                turn_start: 0,
            },
            internal: Inbox::default(),
            turn_no: 0,
            restored: false,
        }
    }

    /// 消费会话，丢弃派生投影与未入账的内部队列。
    pub fn into_ledger(self) -> Ledger {
        self.backend.ledger
    }
    pub fn history(&self) -> &History {
        self.backend.ledger.history()
    }
    pub fn ledger(&self) -> &Ledger {
        &self.backend.ledger
    }

    pub(crate) fn attach_ledger(&mut self, ledger: Ledger) {
        self.backend = LedgerSession {
            ledger,
            flow: InboxFlow::default(),
            turn_start: 0,
        };
        self.restored = false;
    }
    #[cfg(test)]
    pub(crate) fn fail_next_append_for_test(&mut self) {
        self.backend.ledger.fail_next_append_for_test();
    }
}

impl<S: Session> SessionState<LiveSession<S>> {
    pub fn new(state: S) -> Self {
        // 允许注入已有排队输入的状态，不能重用已占用的提交或消息标识。
        let submissions = state.inbox_projection().submissions.values();
        let next_seq = submissions
            .clone()
            .map(|s| s.id.max(s.entry_seq.unwrap_or(0)))
            .max()
            .map_or(0, |id| id.saturating_add(1));
        let turn_no = submissions.filter_map(|s| s.turn).max().unwrap_or(0);
        Self {
            backend: LiveSession {
                state,
                next_seq,
                pending: None,
                turn: Vec::new(),
            },
            internal: Inbox::default(),
            turn_no,
            restored: false,
        }
    }
    pub fn state(&self) -> &S {
        &self.backend.state
    }
}

impl<B: Backend> SessionState<B> {
    pub fn inbox_projection(&self) -> &InboxFlow {
        self.backend.inbox_projection()
    }
    pub fn messages(&self) -> Vec<Msg> {
        self.backend.messages()
    }
    pub(crate) fn next_seq(&self) -> u64 {
        self.backend.next_seq()
    }
    pub(crate) fn compaction_source(&self) -> Option<&Ledger> {
        self.backend.compaction_source()
    }
    pub(crate) fn is_restored(&self) -> bool {
        self.restored
    }
    pub(crate) fn pending_request(&self) -> Option<RunRecovery> {
        self.backend.pending_request()
    }
    pub(crate) fn turn_history(&mut self, turn: u64) -> TurnHistory {
        self.backend.turn_history(turn)
    }
    // 事务回滚只撤销失败批次。即使已完成冷恢复，也要处理同实例残留的认领。
    pub(crate) fn recovery_events(
        &mut self,
        resume: bool,
        request: Option<RunRecovery>,
    ) -> io::Result<(u64, Vec<Event>)> {
        let (max_turn, mut events) = self.backend.restore(!self.restored, request)?;
        let flow = self.inbox_projection();
        if resume
            && flow
                .submissions
                .values()
                .any(|s| matches!(s.status, FlowStatus::Claimed { .. }))
        {
            recovery::restore_inbox(flow, request, &mut events);
        }
        Ok((max_turn, events))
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
        self.inbox_projection()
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
                entry_seq: self.next_seq(),
                turn: Some(turn),
            }));
        }
        events
    }

    pub(crate) fn commit_batch(
        &mut self,
        events: Vec<Event>,
        mut confirmed: impl FnMut(&Record, Option<(&InboxFlow, &[u64])>),
    ) -> io::Result<()> {
        self.backend.commit(events, &mut |record, change| {
            if let Event::TurnStarted { turn } = record.event {
                self.turn_no = turn;
            }
            confirmed(record, change);
        })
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
        reopened.recovery_events(true, None).unwrap();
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
