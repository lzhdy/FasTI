//! 从公开接口装配单 Agent，使用脚本模型和独立内存事务日志。
use super::{call_reply, final_reply, ledger_user_texts, CancelOnWait, CountLines, ScriptedModel};
use fasthi_loop::{session::SessionJournal, *};
use std::io;
use std::sync::{Arc, Mutex};

/// 只存当前消息和收件箱。批次确认后不保留任何事件记录。
#[derive(Default)]
struct MemorySession {
    messages: Vec<Msg>,
    inbox: inbox_flow::InboxFlow,
}

impl session_state::Session for MemorySession {
    fn messages(&self) -> Vec<Msg> {
        self.messages.clone()
    }

    fn inbox_projection(&self) -> &inbox_flow::InboxFlow {
        &self.inbox
    }

    fn apply(&mut self, changes: &[Record]) -> io::Result<()> {
        let mut inbox = self.inbox.clone();
        let mut messages = Vec::new();
        for change in changes {
            match &change.event {
                Event::Inbox(event) => inbox
                    .apply_at(event, Some(change.ts_ms))
                    .map_err(io::Error::other)?,
                Event::User(text) => messages.push(Msg::User(text.clone())),
                Event::Assistant {
                    text,
                    calls,
                    reasoning,
                    stop,
                } if *stop != Stop::Aborted => {
                    messages.push(Msg::Assistant {
                        text: text.clone(),
                        calls: calls.clone(),
                        reasoning: reasoning.clone(),
                    });
                }
                Event::ToolResult {
                    call_id,
                    is_error,
                    content,
                } => {
                    messages.push(Msg::Tool {
                        call_id: call_id.clone(),
                        is_error: *is_error,
                        content: content.clone(),
                    });
                }
                _ => {}
            }
        }
        self.inbox = inbox;
        self.messages.extend(messages);
        Ok(())
    }
}

#[tokio::test]
async fn direct_state_runs_two_turns_with_tool_feedback_without_a_journal() {
    let model = ScriptedModel::new(vec![
        Ok(final_reply("收到")),
        Ok(call_reply("c1", "count_lines", "{}")),
        Ok(final_reply("三行")),
    ]);
    let mut state = MemorySession::default();
    state
        .inbox
        .apply(&inbox_flow::InboxEvent::Submitted {
            id: 40,
            draft: contracts::NewSubmission::user_text_for_submission(40, "first", "记住文件"),
        })
        .unwrap();
    let mut agent = Agent::with_session(Box::new(model.clone()), state).tool(Box::new(CountLines));
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    let next = agent.enqueue("统计行数").unwrap();
    assert!(next > 40);
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    let seen = model.seen.borrow();
    assert_eq!(seen.len(), 3);
    assert!(matches!(seen[1].messages.as_slice(),
        [Msg::User(first), Msg::Assistant{text:Some(reply),..}, Msg::User(second)]
        if first=="记住文件" && reply=="收到" && second=="统计行数"
    ));
    assert!(matches!(seen[2].messages.as_slice(),
        [_,_,_,Msg::Assistant{calls,..},Msg::Tool{call_id, content, is_error:false}]
        if calls.len()==1 && calls[0].id=="c1" && call_id=="c1" && content=="3"
    ));
    let state = agent.session.state();
    assert_eq!(state.messages.len(), 6);
    assert!(
        matches!(state.messages.last(),Some(Msg::Assistant{text:Some(text),..}) if text=="三行")
    );
    assert_eq!(state.inbox.submissions.len(), 2);
    assert!(state.inbox.unsettled().is_empty());
}

/// 只依据当前投影压缩，旧消息仍由 MemorySession 持有。
struct Shorten(MessagePhase);

#[async_trait::async_trait(?Send)]
impl TurnHooks for Shorten {
    async fn transform_messages(
        &mut self,
        phase: MessagePhase,
        messages: &[Msg],
        _cancel: &CancelToken,
    ) -> Option<Vec<Msg>> {
        if phase != self.0 {
            return None;
        }
        let (latest, history) = messages.split_last()?;
        if history.is_empty() {
            return Some(messages.to_vec());
        }
        Some(vec![Msg::Summary("摘要".into()), latest.clone()])
    }
}

fn with_history() -> MemorySession {
    MemorySession {
        messages: vec![Msg::Context("旧上下文".into()), Msg::User("旧问题".into())],
        ..Default::default()
    }
}

fn overflow() -> ModelError {
    ModelError::new(ErrorCode::ContextTooLong, "context length")
}

#[tokio::test]
async fn session_compaction_only_changes_the_selected_request() {
    for phase in [MessagePhase::BeforeRequest, MessagePhase::Overflow] {
        let mut replies = vec![Ok(final_reply("完成"))];
        if phase == MessagePhase::Overflow {
            replies.insert(0, Err(overflow()));
        }
        let model = ScriptedModel::new(replies);
        let mut agent = Agent::with_session(Box::new(model.clone()), with_history())
            .turn_hooks(Box::new(Shorten(phase)));
        assert_eq!(agent.run("新问题").await, RunOutcome::Completed);

        let seen = model.seen.borrow();
        if phase == MessagePhase::Overflow {
            assert_eq!(seen.len(), 2);
            assert_eq!(seen[0].messages, agent.session.state().messages[..3]);
        } else {
            assert_eq!(seen.len(), 1);
        }
        assert_eq!(
            seen.last().unwrap().messages,
            [Msg::Summary("摘要".into()), Msg::User("新问题".into())]
        );
        let state = agent.session.state();
        assert_eq!(&state.messages[..2], with_history().messages);
        assert_eq!(state.messages.len(), 4);
        assert_eq!(state.messages[2], Msg::User("新问题".into()));
        assert!(matches!(state.messages[3], Msg::Assistant { .. }));
    }
}

#[tokio::test]
async fn session_compaction_without_policy_or_changed_messages_does_not_retry() {
    for unchanged in [false, true] {
        let model = ScriptedModel::new(vec![Err(overflow())]);
        let mut agent = Agent::with_session(Box::new(model.clone()), MemorySession::default());
        if unchanged {
            agent = agent.turn_hooks(Box::new(Shorten(MessagePhase::Overflow)));
        }
        assert!(matches!(
            agent.run("问题").await,
            RunOutcome::Failed {
                code: ErrorCode::ContextTooLong,
                ..
            }
        ));
        assert_eq!(model.calls(), 1);
        assert_eq!(model.seen.borrow()[0].messages, [Msg::User("问题".into())]);
    }
}

#[tokio::test]
async fn session_compaction_retries_overflow_only_once() {
    let model = ScriptedModel::new(vec![Err(overflow()), Err(overflow())]);
    let mut agent = Agent::with_session(Box::new(model.clone()), with_history())
        .turn_hooks(Box::new(Shorten(MessagePhase::Overflow)));
    assert!(matches!(
        agent.run("问题").await,
        RunOutcome::Failed {
            code: ErrorCode::ContextTooLong,
            ..
        }
    ));
    assert_eq!(model.calls(), 2);
    assert_eq!(agent.session.state().messages.len(), 3);
}

#[tokio::test]
async fn session_compaction_cancellation_stops_before_dispatch_or_retry() {
    struct CancelAt(MessagePhase);

    #[async_trait::async_trait(?Send)]
    impl TurnHooks for CancelAt {
        async fn transform_messages(
            &mut self,
            phase: MessagePhase,
            _messages: &[Msg],
            cancel: &CancelToken,
        ) -> Option<Vec<Msg>> {
            if phase != self.0 {
                return None;
            }
            cancel.cancel_by(CancelSource::Hook);
            Some(vec![Msg::Summary("不应发送".into())])
        }
    }

    for (phase, calls) in [(MessagePhase::BeforeRequest, 0), (MessagePhase::Overflow, 1)] {
        let model = ScriptedModel::new(vec![Err(overflow())]);
        let mut agent = Agent::with_session(Box::new(model.clone()), with_history())
            .turn_hooks(Box::new(CancelAt(phase)));
        assert!(matches!(
            agent.run("问题").await,
            RunOutcome::Aborted {
                source: CancelSource::Hook,
                ..
            }
        ));
        assert_eq!(model.calls(), calls);
        assert_eq!(agent.session.state().messages.len(), 3);
    }
}

#[derive(Clone, Default)]
struct MemoryLog(Arc<Mutex<Vec<Record>>>);

impl MemoryLog {
    fn snapshot(&self) -> Vec<Record> {
        self.0.lock().unwrap().clone()
    }

    fn agent(&self, model: ScriptedModel) -> Agent {
        Agent::new(Box::new(model))
            .sleeper(Box::new(NoSleep))
            .session_journal(self.clone(), self.snapshot())
            .unwrap()
    }
}

impl SessionJournal for MemoryLog {
    type Error = io::Error;

    fn commit_batch(&mut self, next_seq: u64, events: Vec<Event>) -> io::Result<Vec<Record>> {
        let mut rows = self.0.lock().unwrap();
        if rows.len() as u64 != next_seq {
            return Err(io::Error::other("stale writer"));
        }
        let batch: Vec<_> = events
            .into_iter()
            .enumerate()
            .map(|(i, event)| {
                let seq = next_seq + i as u64;
                Record {
                    seq,
                    ts_ms: 1000 + seq,
                    event,
                }
            })
            .collect();
        rows.extend_from_slice(&batch);
        Ok(batch)
    }
}

#[tokio::test]
async fn injected_session_runs_retry_tool_steer_and_stop_without_a_runtime() {
    let log = MemoryLog::default();
    let model = ScriptedModel::new(vec![
        Err(ModelError::new(ErrorCode::Server, "503").with_retry_after(0)),
        Ok(call_reply("c1", "count_lines", "{}")),
        Ok(final_reply("done")),
    ]);
    let mut agent = log.agent(model.clone()).tool(Box::new(CountLines));
    let main = agent.enqueue(Turn::new("main").request_id("main")).unwrap();
    agent
        .enqueue(Turn::new("note").steer().request_id("s1"))
        .unwrap();
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 3);
    assert_eq!(ledger_user_texts(&agent), ["main", "note"]);
    let rows = log.snapshot();
    assert_eq!(agent.session.history().records(), rows);
    assert!(rows.iter().all(|row| row.ts_ms == 1000 + row.seq));
    assert_eq!(
        rows.iter()
            .filter(|r| matches!(r.event, Event::RetryScheduled { .. }))
            .count(),
        1
    );
    assert!(rows.iter().any(|r|matches!(&r.event,Event::ToolResult{call_id,content,is_error:false} if call_id=="c1" && content=="3")));
    assert!(matches!(
        rows.last().unwrap().event,
        Event::TurnEnded {
            reason: TurnEnd::Completed,
            ..
        }
    ));
    let mut reopened = log.agent(ScriptedModel::new(vec![]));
    assert_eq!(
        reopened
            .enqueue(Turn::new("duplicate").request_id("main"))
            .unwrap(),
        main
    );
    assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
    assert_eq!(log.snapshot(), rows);
}

#[tokio::test]
async fn cancelled_wait_is_not_replayed_on_an_injected_session() {
    let log = MemoryLog::default();
    let model = ScriptedModel::new(vec![Err(ModelError::new(ErrorCode::RateLimit, "429"))]);
    let mut agent = log.agent(model.clone()).sleeper(Box::new(CancelOnWait));
    assert!(matches!(
        agent.run("stop").await,
        RunOutcome::Aborted { .. }
    ));
    assert_eq!(model.calls(), 1);
    let rows = log.snapshot();
    assert_eq!(agent.session.history().records(), rows);
    let mut reopened = log.agent(ScriptedModel::new(vec![]));
    assert!(matches!(
        reopened.run_pending().await,
        RunOutcome::Aborted {
            source: CancelSource::User,
            ..
        }
    ));
    let recovered = log.snapshot();
    assert_eq!(recovered.len(), rows.len() + 1);
    assert!(matches!(
        recovered.last().unwrap().event,
        Event::RunState(contracts::RunStateEvent::Recovered(
            contracts::RunRecovery::Abort(CancelSource::User)
        ))
    ));
    assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
    assert_eq!(log.snapshot(), recovered);
}

struct NeverRun;

impl Tool for NeverRun {
    fn name(&self) -> &str {
        "count_lines"
    }
    fn run(&self, _: &str, _: &ToolCtx) -> Result<ToolOutput, String> {
        panic!("已启动而结果未知的工具不能再次执行")
    }
}

#[tokio::test]
async fn unknown_tool_result_is_closed_once_without_executing_the_tool() {
    let mut log = MemoryLog::default();
    let reply = call_reply("uncertain", "count_lines", "{}");
    log.commit_batch(
        0,
        vec![
            Event::TurnStarted { turn: 1 },
            Event::StepStarted { turn: 1, step: 1 },
            Event::Assistant {
                text: None,
                calls: reply.calls,
                stop: Stop::ToolCalls,
                reasoning: vec![],
            },
            Event::ToolStarted {
                call_id: "uncertain".into(),
            },
        ],
    )
    .unwrap();
    let mut first = log
        .agent(ScriptedModel::new(vec![]))
        .tool(Box::new(NeverRun));
    assert_eq!(first.run_pending().await, RunOutcome::Completed);
    let closed = log.snapshot();
    assert_eq!(
        closed
            .iter()
            .filter(
                |r| matches!(&r.event, Event::ToolResult{call_id,content,is_error:true}
        if call_id=="uncertain" && content.contains("TOOL_OUTCOME_UNKNOWN"))
            )
            .count(),
        1
    );
    let mut second = log
        .agent(ScriptedModel::new(vec![]))
        .tool(Box::new(NeverRun));
    assert_eq!(second.run_pending().await, RunOutcome::Completed);
    assert_eq!(log.snapshot(), closed);
}

#[test]
fn stale_or_invalid_session_never_replaces_confirmed_history() {
    let log = MemoryLog::default();
    let mut a = log.agent(ScriptedModel::new(vec![]));
    let mut b = log.agent(ScriptedModel::new(vec![]));
    a.enqueue("accepted").unwrap();
    assert!(b.enqueue("stale").is_err());
    assert!(b.session.history().records().is_empty());
    assert_eq!(a.session.history().records(), log.snapshot());
    assert!(a
        .session
        .into_ledger()
        .try_append(Event::User("bypass".into()))
        .is_err());
    assert!(log
        .agent(ScriptedModel::new(vec![]))
        .session_journal(log.clone(), log.snapshot())
        .is_err());
    let mut bad = log.snapshot();
    bad[0].seq = 99;
    assert!(Agent::new(Box::new(ScriptedModel::new(vec![])))
        .session_journal(log, bad)
        .is_err());
}

#[test]
fn legacy_assembler_imports_and_shared_ledger_remain_compatible() {
    fn shared<T: Send + Sync + std::fmt::Debug>() {}
    shared::<Ledger>();
    #[cfg(feature = "llm")]
    {
        let a: fasthi_loop::llm::assembler::Assembler = Assembler::default();
        let b: fasthi_loop::llm::Assembler = a;
        let _: fasthi_loop::assembler::Assembler = b;
    }
}

#[test]
fn invalid_commit_receipt_stops_the_session_without_publishing() {
    struct BadReceipt;
    impl SessionJournal for BadReceipt {
        type Error = io::Error;

        fn commit_batch(&mut self, next_seq: u64, events: Vec<Event>) -> io::Result<Vec<Record>> {
            Ok(events
                .into_iter()
                .map(|event| Record {
                    seq: next_seq + 1,
                    ts_ms: 10,
                    event,
                })
                .collect())
        }
    }

    struct NoConfirmation;
    impl LoopSink for NoConfirmation {
        fn on_loop_event(&mut self, event: &LoopEvent) {
            assert!(!matches!(event, LoopEvent::Recorded { .. }));
        }
    }

    let mut agent = Agent::new(Box::new(ScriptedModel::new(vec![])))
        .session_journal(BadReceipt, vec![])
        .unwrap()
        .loop_sink(Box::new(NoConfirmation));
    assert_eq!(
        agent.enqueue("first").unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert!(agent
        .enqueue("cannot continue")
        .unwrap_err()
        .to_string()
        .contains("此前写入失败"));
    assert!(agent.session.history().records().is_empty());
}

#[cfg(feature = "task-runtime")]
#[tokio::test]
async fn lifecycle_drives_injected_session_and_tool_without_a_host() {
    use fasthi_loop::{agent_task::AgentLifecycle, store::MemoryStore};
    use tokio::sync::{watch, Notify};

    let log = MemoryLog::default();
    let model = ScriptedModel::new(vec![
        Ok(call_reply("count", "count_lines", "{}")),
        Ok(final_reply("done")),
    ]);
    let mut agent = log.agent(model.clone()).tool(Box::new(CountLines));
    agent.enqueue("queued").unwrap();
    let runtime = SharedTaskRuntime::open(MemoryStore::new()).unwrap();
    runtime
        .register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION)
        .unwrap();
    let wake = Arc::new(Notify::new());
    let (stop, rx) = watch::channel(false);
    let mut lifecycle = AgentLifecycle::new(Some(runtime.clone()), wake.clone(), rx);
    lifecycle.drive_next(&mut agent).await.unwrap().unwrap();
    let tasks = runtime.read_tasks().unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].status, TaskStatus::Terminal);
    assert!(
        matches!(&tasks[0].outcome,Some(TaskOutcome::Completed{result}) if result["end"]=="completed")
    );
    assert_eq!(model.calls(), 2);
    assert!(log.snapshot().iter().any(
        |r| matches!(&r.event,Event::ToolResult{call_id,is_error:false,..} if call_id=="count")
    ));
    assert!(agent.inbox_projection().unsettled().is_empty());

    agent.enqueue("pending").unwrap();
    let saved = log.snapshot();
    stop.send(true).unwrap();
    wake.notify_one();
    assert!(lifecycle.drive_next(&mut agent).await.is_none());
    assert_eq!(log.snapshot(), saved);
    assert_eq!(runtime.read_tasks().unwrap(), tasks);
    assert_eq!(model.calls(), 2);
}

#[cfg(feature = "task-runtime")]
#[tokio::test]
async fn runtime_returns_creation_receipts_without_http() {
    let runtime = SharedTaskRuntime::open(store::MemoryStore::new()).unwrap();
    let handle = runtime.create_handle();
    let submit = || handle.request_create_with_receipt("id", AGENT_DRAIN_KIND, None, None);
    let created = submit();
    let replay = submit();
    assert!(runtime.process_next_create().await);
    assert!(matches!(
        created.await.unwrap().unwrap(),
        CreateTaskOutcome::Created(_)
    ));
    assert!(runtime.process_next_create().await);
    assert!(matches!(
        replay.await.unwrap().unwrap(),
        CreateTaskOutcome::Existing(_)
    ));
    assert_eq!(runtime.read_tasks().unwrap().len(), 1);
}

#[test]
fn guard_receipt_rejects_replaced_or_reordered_events_before_publishing() {
    struct WrongEcho {
        reorder: bool,
    }
    impl SessionJournal for WrongEcho {
        type Error = io::Error;
        fn commit_batch(&mut self, next: u64, mut events: Vec<Event>) -> io::Result<Vec<Record>> {
            if self.reorder {
                events.reverse();
            } else {
                events[0] = Event::User("different".into());
            }
            Ok(events
                .into_iter()
                .enumerate()
                .map(|(i, event)| Record {
                    seq: next + i as u64,
                    ts_ms: 42,
                    event,
                })
                .collect())
        }
    }
    #[derive(Clone, Default)]
    struct Published(std::rc::Rc<std::cell::Cell<usize>>);
    impl LoopSink for Published {
        fn on_loop_event(&mut self, event: &LoopEvent) {
            if matches!(event, LoopEvent::Recorded { .. }) {
                self.0.set(self.0.get() + 1);
            }
        }
    }
    for reorder in [false, true] {
        let published = Published::default();
        let mut agent = Agent::new(Box::new(ScriptedModel::new(vec![])))
            .session_journal(WrongEcho { reorder }, vec![])
            .unwrap()
            .loop_sink(Box::new(published.clone()));
        if reorder {
            agent.enqueue("first").unwrap();
            agent.enqueue("second").unwrap();
        }
        let old = agent.session.history().records().to_vec();
        let flow = agent.inbox_projection().clone();
        let status = agent.session.ledger().storage_status();
        let err = if reorder {
            agent.withdraw_all_queued().unwrap_err()
        } else {
            agent.enqueue("first").unwrap_err()
        };
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(status.failed());
        assert_eq!(agent.storage_error_kind(), Some(io::ErrorKind::InvalidData));
        assert!(agent.enqueue("stop").is_err());
        assert_eq!(agent.session.history().records(), old);
        assert_eq!(agent.inbox_projection(), &flow);
        assert_eq!(published.0.get(), old.len());
    }
}
