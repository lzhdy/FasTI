//! 持久化与恢复回归。运行 cargo test --offline --test loop_test persistence::

use super::{final_reply, output_usage, temp_journal, FailAfterDelta, ScriptedModel};
#[cfg(feature = "sqlite")]
use fasthi_loop::sqlite_store::SqliteStore;
#[cfg(feature = "sqlite")]
use fasthi_loop::store::{DurableStore, NewSubmission, Phase};
#[cfg(feature = "sqlite")]
use fasthi_loop::types::{StepCheckpoint, StepCheckpointPhase};
use fasthi_loop::*;
use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::rc::Rc;
use std::time::Duration;

struct Scratch(PathBuf);

impl Scratch {
    fn new(tag: &str) -> Self {
        let dir = temp_journal(tag).with_extension("case");
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn empty_agent() -> Agent {
    // 空脚本会在意外调用模型时失败。
    Agent::new(Box::new(ScriptedModel::new(vec![])))
}

// 单后端构建也必须执行重试与恢复断言，只有跨后端对照才同时要求两种实现。
#[derive(Clone, Copy)]
enum Journal {
    #[cfg(feature = "jsonl")]
    Jsonl,
    #[cfg(feature = "sqlite")]
    Sqlite,
}

const JOURNALS: &[Journal] = &[
    #[cfg(feature = "jsonl")]
    Journal::Jsonl,
    #[cfg(feature = "sqlite")]
    Journal::Sqlite,
];

/// 在收到确认时从独立连接或只读快照核对落盘结果，等待口再核对已发布的计划。
#[derive(Clone)]
struct RetryProbe {
    path: PathBuf,
    journal: Journal,
    recorded: Rc<RefCell<Vec<Record>>>,
    waits: Rc<RefCell<Vec<u64>>>,
    cancel_on_wait: bool,
}

impl RetryProbe {
    fn new(dir: &Scratch, journal: Journal) -> Self {
        Self {
            path: dir.0.join(match journal {
                #[cfg(feature = "jsonl")]
                Journal::Jsonl => "session.jsonl",
                #[cfg(feature = "sqlite")]
                Journal::Sqlite => "session.db",
            }),
            journal,
            recorded: Rc::default(),
            waits: Rc::default(),
            cancel_on_wait: false,
        }
    }

    fn open(&self, agent: Agent) -> Agent {
        match self.journal {
            #[cfg(feature = "jsonl")]
            Journal::Jsonl => agent.journal(&self.path, "test"),
            #[cfg(feature = "sqlite")]
            Journal::Sqlite => agent.sqlite_journal(&self.path, "test"),
        }
        .unwrap()
    }

    fn agent(&self, model: impl Model + 'static) -> Agent {
        self.open(
            Agent::new(Box::new(model))
                .sleeper(Box::new(self.clone()))
                .loop_sink(Box::new(self.clone())),
        )
    }

    fn assert_replay(&self, agent: Agent, expected_waits: &[u64]) -> Vec<Record> {
        assert_eq!(self.waits.borrow().as_slice(), expected_waits);
        let live = agent.session.history().records().to_vec();
        assert_eq!(self.recorded.borrow().as_slice(), live);
        drop(agent);
        let reopened = self.open(empty_agent());
        assert_eq!(reopened.session.history().records(), live);
        reopened.session.history().inbox_flow().unwrap();
        for (i, record) in live.iter().enumerate() {
            assert_eq!(record.seq, i as u64);
        }
        let attempts: Vec<_> = live
            .iter()
            .filter_map(|r| match r.event {
                Event::RetryScheduled {
                    attempt, delay_ms, ..
                } => Some((attempt, delay_ms)),
                _ => None,
            })
            .collect();
        assert_eq!(
            attempts,
            (1u32..)
                .zip(expected_waits.iter().copied())
                .collect::<Vec<_>>()
        );
        live
    }
}

impl LoopSink for RetryProbe {
    fn on_loop_event(&mut self, event: &LoopEvent) {
        let LoopEvent::Recorded { seq, ts_ms, event } = event else {
            return;
        };
        self.recorded.borrow_mut().push(Record {
            seq: *seq,
            ts_ms: *ts_ms,
            event: event.clone(),
        });
        if matches!(event, Event::RetryScheduled { .. }) {
            let rows = match self.journal {
                #[cfg(feature = "sqlite")]
                Journal::Sqlite => {
                    SqliteStore::open(&self.path)
                        .unwrap()
                        .enable_agent_journal("verify")
                        .unwrap()
                        .1
                }
                #[cfg(feature = "jsonl")]
                Journal::Jsonl => Ledger::open_readonly(&self.path)
                    .unwrap()
                    .records()
                    .to_vec(),
            };
            assert_eq!(rows, *self.recorded.borrow(), "发布时已可重放");
        }
    }
}

#[async_trait::async_trait(?Send)]
impl Sleeper for RetryProbe {
    async fn sleep(&self, duration: Duration, cancel: &CancelToken) -> bool {
        let ms = duration.as_millis() as u64;
        let mut waits = self.waits.borrow_mut();
        waits.push(ms);
        assert!(
            matches!(self.recorded.borrow().last().map(|r| &r.event),
                Some(Event::RetryScheduled { attempt, delay_ms, .. })
                if *attempt as usize == waits.len() && *delay_ms == ms
            ),
            "等待前应已发布本次计划"
        );
        if self.cancel_on_wait {
            cancel.cancel();
        }
        !cancel.is_cancelled()
    }
}

fn transient(ms: u64) -> ModelError {
    ModelError::new(ErrorCode::Server, "503").with_retry_after(ms)
}

async fn check_journal(journal: Journal, retry: bool) {
    let dir = Scratch::new("journal-usage");
    let probe = RetryProbe::new(&dir, journal);
    let mut steps = vec![];
    let mut usages = vec![];
    if retry {
        steps.push(Err(transient(0)));
        usages.push(None);
    }
    steps.push(Ok(final_reply("ok")));
    usages.push(Some(output_usage(1)));
    let model = ScriptedModel::new(steps).with_usages(usages);
    let mut agent = probe.agent(model.clone());
    assert_eq!(agent.run("probe").await, RunOutcome::Completed);
    assert_eq!(model.calls(), 1 + usize::from(retry));
    let rows = probe.assert_replay(agent, if retry { &[0] } else { &[] });
    assert_eq!(rows.len(), 14 + usize::from(retry));
    assert_usage_link(&rows);
}

fn assert_usage_link(rows: &[Record]) {
    assert_eq!(
        rows.iter()
            .filter(|r| matches!(r.event, Event::ModelUsage { .. }))
            .count(),
        1
    );
    assert!(rows.windows(2).any(|w| {
        matches!(w[0].event, Event::Assistant { .. })
            && matches!(w[1].event, Event::ModelUsage { assistant_seq, .. } if assistant_seq == w[0].seq)
    }));
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn jsonl_retry_preserves_recorded_events_and_usage() {
    check_journal(Journal::Jsonl, true).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_success_preserves_recorded_events_and_usage() {
    check_journal(Journal::Sqlite, false).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_retry_preserves_recorded_events_and_usage() {
    check_journal(Journal::Sqlite, true).await;
}

#[tokio::test]
async fn multiple_retries_are_committed_before_each_wait() {
    let dir = Scratch::new("many-retries");
    for &journal in JOURNALS {
        let probe = RetryProbe::new(&dir, journal);
        let model = ScriptedModel::new(vec![
            Err(transient(7)),
            Err(transient(19)),
            Ok(final_reply("ok")),
        ])
        .with_usages(vec![None, None, Some(output_usage(2))]);
        let mut agent = probe.agent(model.clone());
        assert_eq!(agent.run("probe").await, RunOutcome::Completed);
        assert_eq!(model.calls(), 3);
        assert!(model.seen.borrow().windows(2).all(|w| w[0] == w[1]));
        let rows = probe.assert_replay(agent, &[7, 19]);
        assert_eq!(rows.len(), 16);
        assert_eq!(
            rows.iter()
                .filter(|r| matches!(r.event, Event::User(_)))
                .count(),
            1
        );
        assert_usage_link(&rows);
    }
}

#[tokio::test]
async fn exhausted_retry_budget_never_schedules_an_extra_attempt() {
    let dir = Scratch::new("retry-budget");
    for &journal in JOURNALS {
        let probe = RetryProbe::new(&dir, journal);
        let model = ScriptedModel::new(vec![Err(transient(5)), Err(transient(10))]);
        let mut agent = probe.agent(model.clone()).retry_config(RetryConfig {
            max_retries: 1,
            ..RetryConfig::default()
        });
        assert!(matches!(
            agent.run("probe").await,
            RunOutcome::Failed {
                code: ErrorCode::Server,
                ..
            }
        ));
        assert_eq!(model.calls(), 2);
        let rows = probe.assert_replay(agent, &[5]);
        assert!(matches!(
            rows.last().unwrap().event,
            Event::TurnEnded {
                reason: TurnEnd::Failed { .. },
                ..
            }
        ));
    }
}

#[tokio::test]
async fn cancel_during_wait_keeps_only_the_confirmed_retry() {
    let dir = Scratch::new("cancel-wait");
    for &journal in JOURNALS {
        let mut probe = RetryProbe::new(&dir, journal);
        probe.cancel_on_wait = true;
        let model = ScriptedModel::new(vec![Err(transient(11))]);
        let mut agent = probe.agent(model.clone());
        assert!(matches!(
            agent.run("probe").await,
            RunOutcome::Aborted { .. }
        ));
        assert_eq!(model.calls(), 1);
        probe.assert_replay(agent, &[11]);
    }
}

#[tokio::test]
async fn partial_output_failure_does_not_schedule_a_retry() {
    let dir = Scratch::new("stream-failure");
    for &journal in JOURNALS {
        let probe = RetryProbe::new(&dir, journal);
        let calls = Rc::new(Cell::new(0));
        let mut agent = probe.agent(FailAfterDelta {
            calls: calls.clone(),
        });
        assert!(matches!(
            agent.run("probe").await,
            RunOutcome::Failed {
                code: ErrorCode::RateLimit,
                ..
            }
        ));
        assert_eq!(calls.get(), 1);
        probe.assert_replay(agent, &[]);
    }
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn failed_sqlite_retry_transaction_does_not_publish_wait_or_continue() {
    let dir = Scratch::new("retry-rollback");
    let probe = RetryProbe::new(&dir, Journal::Sqlite);
    let model = ScriptedModel::new(vec![Err(transient(12)), Ok(final_reply("must not run"))]);
    let mut agent = probe.agent(model.clone());
    // 只让重试批次在 INSERT 之后失败，验证回滚，并允许发现错误的后续收尾写入。
    rusqlite::Connection::open(&probe.path)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fail_retry AFTER INSERT ON entries
         WHEN json_type(NEW.event_json, '$.RetryScheduled') IS NOT NULL
         BEGIN SELECT RAISE(ABORT, 'retry write failed'); END;",
        )
        .unwrap();
    let outcome = agent.run("probe").await;
    assert!(
        matches!(outcome, RunOutcome::Failed { code: ErrorCode::Server, ref message } if message.contains("账本持久化失败")),
        "{outcome:?}"
    );
    assert_eq!(model.calls(), 1);
    let rows = probe.assert_replay(agent, &[]);
    assert!(!rows.iter().any(|r| matches!(
        r.event,
        Event::Assistant { .. }
            | Event::ModelUsage { .. }
            | Event::StepEnded { .. }
            | Event::TurnEnded { .. }
            | Event::Inbox(contracts::InboxEvent::Settled { .. })
    )));
}

#[cfg(feature = "sqlite")]
fn reject_event(probe: &RetryProbe, kind: &str) -> rusqlite::Connection {
    let db = rusqlite::Connection::open(&probe.path).unwrap();
    db.execute_batch(&format!(
        "CREATE TRIGGER reject_event AFTER INSERT ON entries
         WHEN json_type(NEW.event_json, '$.{kind}') IS NOT NULL
         BEGIN SELECT RAISE(ABORT, 'rollback'); END;"
    ))
    .unwrap();
    db
}

#[cfg(feature = "sqlite")]
async fn assert_recovery_stable(probe: &RetryProbe, mut agent: Agent) {
    assert!(agent.inbox_projection().unsettled().is_empty());
    assert_eq!(
        agent.inbox_projection(),
        &agent.session.history().inbox_flow().unwrap()
    );
    let saved = SqliteStore::open(&probe.path).unwrap().replay();
    assert_eq!(saved.run.phase, Phase::Idle);
    let count = agent.session.history().records().len();
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(agent.session.history().records().len(), count);
    // 包括失败轮，所有 Recorded 必须与连续、可重放的已提交记录逐条一致。
    probe.assert_replay(agent, &[]);
    let mut reopened = probe.open(empty_agent());
    assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
    assert!(reopened.inbox_projection().unsettled().is_empty());
    assert_eq!(SqliteStore::open(&probe.path).unwrap().replay(), saved);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn same_agent_rollback_before_step_returns_claim_in_order() {
    use contracts::{InboxEvent, SettleOutcome};
    let dir = Scratch::new("same-before");
    let probe = RetryProbe::new(&dir, Journal::Sqlite);
    let model = ScriptedModel::new(vec![Ok(final_reply("one")), Ok(final_reply("two"))]);
    let mut agent = probe.agent(model.clone());
    agent.enqueue("first").unwrap();
    agent.enqueue("second").unwrap();
    let db = reject_event(&probe, "TurnStarted");
    assert!(matches!(
        agent.run_pending().await,
        RunOutcome::Failed { .. }
    ));
    assert_eq!(model.calls(), 0);
    let before = SqliteStore::open(&probe.path).unwrap().replay();
    assert_eq!(
        before.submissions[0].status,
        store::SubmissionStatus::Placed
    );
    assert_eq!(before.turn_queue.front(), Some(&1));
    assert!(agent.inbox_projection().has_unopened_claim());

    db.execute_batch("DROP TRIGGER reject_event").unwrap();
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 2);
    let rows = agent.session.history().records();
    assert!(matches!(
        rows[before.entries.len()].event,
        Event::Inbox(InboxEvent::ReturnClaimed)
    ));
    // 回滚的 TurnStarted 不能消耗轮号，同一实例与重开后从同一轮开始。
    let turns: Vec<_> = rows
        .iter()
        .filter_map(|r| match r.event {
            Event::TurnStarted { turn } => Some(turn),
            _ => None,
        })
        .collect();
    assert_eq!(turns, [1, 2]);
    let users: Vec<_> = rows
        .iter()
        .filter_map(|r| match &r.event {
            Event::User(text) => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(users, ["first", "second"]);
    let saved = SqliteStore::open(&probe.path).unwrap().replay();
    assert_eq!(saved.submissions.len(), 2);
    assert!(saved
        .submissions
        .iter()
        .all(|s| s.status == store::SubmissionStatus::Settled(SettleOutcome::Answered)));
    assert_recovery_stable(&probe, agent).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn same_agent_rollback_after_step_settles_without_retrying_model() {
    use contracts::{InboxEvent, SettleOutcome};
    let dir = Scratch::new("same-after");
    let probe = RetryProbe::new(&dir, Journal::Sqlite);
    let model = ScriptedModel::new(vec![Err(transient(12))]);
    let mut agent = probe.agent(model.clone());
    let db = reject_event(&probe, "RetryScheduled");
    assert!(matches!(
        agent.run("first").await,
        RunOutcome::Failed { .. }
    ));
    let before = SqliteStore::open(&probe.path).unwrap().replay();
    assert_eq!(before.run.phase, Phase::Claimed);
    assert_eq!(
        before.submissions[0].status,
        store::SubmissionStatus::Placed
    );
    let linked = before.submissions[0].entry_seq.unwrap();
    db.execute_batch("DROP TRIGGER reject_event").unwrap();

    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 1);
    let saved = SqliteStore::open(&probe.path).unwrap().replay();
    assert_eq!(
        saved.submissions[0].status,
        store::SubmissionStatus::Settled(SettleOutcome::Unanswered {
            reason: "interrupted".into()
        })
    );
    let events: Vec<_> = agent.session.history().records()[before.entries.len()..]
        .iter()
        .map(|r| &r.event)
        .collect();
    assert!(matches!(events.as_slice(), [
        Event::StepEnded { turn: 1, step: 1 },
        Event::TurnEnded { turn: 1, reason: TurnEnd::Interrupted },
        Event::Inbox(InboxEvent::Settled { id: 0, entry_seq: Some(seq), .. }),
    ] if *seq == linked));
    assert_recovery_stable(&probe, agent).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn same_agent_rollback_during_recovery_never_replays_started_tool() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    struct Effect(Arc<AtomicUsize>);
    impl Tool for Effect {
        fn name(&self) -> &str {
            "effect"
        }
        fn run(&self, _: &str, _: &ToolCtx) -> Result<ToolOutput, String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(ToolOutput::ok("done"))
        }
    }
    let dir = Scratch::new("same-effect");
    let probe = RetryProbe::new(&dir, Journal::Sqlite);
    let model = ScriptedModel::new(vec![Ok(super::call_reply("c1", "effect", "{}"))]);
    let calls = Arc::new(AtomicUsize::new(0));
    let mut agent = probe
        .agent(model.clone())
        .tool(Box::new(Effect(calls.clone())));
    let db = reject_event(&probe, "ToolResult");
    assert!(matches!(
        agent.run("first").await,
        RunOutcome::Failed { .. }
    ));
    let before = SqliteStore::open(&probe.path).unwrap().replay();
    // 首次补偿也回滚，不能清除待恢复认领或发布未提交的未知结果。
    assert!(matches!(
        agent.run_pending().await,
        RunOutcome::Failed { .. }
    ));
    assert_eq!(SqliteStore::open(&probe.path).unwrap().replay(), before);
    assert_eq!(probe.recorded.borrow().len(), before.entries.len());
    db.execute_batch("DROP TRIGGER reject_event").unwrap();
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert!(matches!(
        &agent.session.history().records()[before.entries.len()].event,
        Event::ToolResult { call_id, is_error: true, content }
            if call_id == "c1" && content.contains("TOOL_OUTCOME_UNKNOWN")
    ));
    assert_recovery_stable(&probe, agent).await;
    assert_eq!((model.calls(), calls.load(Ordering::Relaxed)), (1, 1));
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[tokio::test]
async fn standalone_retry_keeps_ledger_api_and_stops_on_readonly_failure() {
    let dir = Scratch::new("retry-ledger");
    let probe = RetryProbe::new(&dir, Journal::Jsonl);
    let request = ModelRequest {
        system: None,
        messages: vec![],
        tools: vec![],
        options: CallOptions::default(),
    };
    let mut ledger = Ledger::open(&probe.path, "standalone").unwrap();
    let model = ScriptedModel::new(vec![Err(transient(3)), Ok(final_reply("ok"))]);
    let mut sink = probe.clone();
    let result = complete_with_retry(
        &model,
        &request,
        None,
        1,
        1,
        &mut BoundedRetry::default(),
        &mut ledger,
        &probe,
        &mut NoSink,
        &mut sink,
        &CancelToken::default(),
    )
    .await
    .unwrap();
    assert_eq!(result.reply.text.as_deref(), Some("ok"));
    assert_eq!(model.calls(), 2);
    let mut readonly = Ledger::open_readonly(&probe.path).unwrap();
    let sql = RetryProbe::new(&dir, Journal::Sqlite);
    let mut transactional = sql.open(empty_agent()).session.into_ledger();
    for restricted in [&mut readonly, &mut transactional] {
        let failing = ScriptedModel::new(vec![Err(transient(9))]);
        let error = complete_with_retry(
            &failing,
            &request,
            None,
            1,
            1,
            &mut BoundedRetry::default(),
            restricted,
            &probe,
            &mut NoSink,
            &mut sink,
            &CancelToken::default(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.code, ErrorCode::Server);
        assert!(error.message.contains("PermissionDenied"));
        assert_eq!(failing.calls(), 1);
    }
    assert!(transactional.records().is_empty());
    assert!(sql
        .open(empty_agent())
        .session
        .history()
        .records()
        .is_empty());
    assert_eq!(*probe.waits.borrow(), [3]);
    assert_eq!(ledger.records(), readonly.records());
    assert_eq!(ledger.records(), probe.recorded.borrow().as_slice());
}

#[cfg(feature = "sqlite")]
#[test]
fn stale_writer_cannot_overwrite_an_accepted_submission() {
    let dir = Scratch::new("two-writers");
    let path = dir.0.join("session.db");
    let mut first = empty_agent().sqlite_journal(&path, "first").unwrap();
    let second = empty_agent().sqlite_journal(&path, "second");
    let one = first.enqueue(Turn::new("one").request_id("one")).unwrap();
    // 允许打开时拒绝第二写者、提交时拒绝过期写入，或刷新后分配独立 id。
    let two = second
        .and_then(|mut a| a.enqueue(Turn::new("two").request_id("two")))
        .ok();
    drop(first);
    let reopened = empty_agent().sqlite_journal(&path, "reopen").unwrap();
    let flow = reopened.session.history().inbox_flow().unwrap();
    assert_eq!(flow.id_for_request("one"), Some(one));
    assert_eq!(flow.id_for_request("two"), two);
    assert_ne!(two, Some(one));
    let snapshot = SqliteStore::open(&path).unwrap().replay();
    assert_eq!(snapshot.turn_queue, flow.turn);
}

#[cfg(feature = "sqlite")]
#[test]
fn enabling_agent_journal_cannot_erase_existing_queue() {
    let dir = Scratch::new("mixed-store");
    let path = dir.0.join("mixed.db");
    let mut store = SqliteStore::open(&path).unwrap();
    let id = store
        .commit(|tx| {
            let id = tx.submit(NewSubmission::user_text("existing", "x"))?;
            tx.append_entry(Event::User("existing".into()), None);
            Ok(id)
        })
        .unwrap();
    let before = store.replay();
    assert_eq!(before.turn_queue.front(), Some(&id));
    // 可以拒绝不兼容的打开或写入，但不能丢掉已接受的提交。
    if let Ok((mut journal, _)) = store.enable_agent_journal("agent") {
        let _ = journal.append_agent_events(vec![Event::TurnStarted { turn: 1 }]);
    }
    let after = SqliteStore::open(&path).unwrap().replay();
    assert_eq!(after.turn_queue, before.turn_queue);
    assert_eq!(after.submissions, before.submissions);
    assert!(after.entries.starts_with(&before.entries));
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn interrupted_step_resets_phase_without_replaying_the_model() {
    let dir = Scratch::new("interrupted-step");
    let path = dir.0.join("session.db");
    let (mut journal, _) = SqliteStore::open(&path)
        .unwrap()
        .enable_agent_journal("old")
        .unwrap();
    journal
        .append_agent_events(vec![
            Event::TurnStarted { turn: 1 },
            Event::StepStarted { turn: 1, step: 1 },
            Event::StepCheckpoint(StepCheckpoint {
                turn: 1,
                step: 1,
                phase: StepCheckpointPhase::Claimed,
            }),
        ])
        .unwrap();
    drop(journal);
    assert_eq!(
        SqliteStore::open(&path).unwrap().replay().run.phase,
        Phase::Claimed
    );
    for run in ["recover", "again"] {
        let mut agent = empty_agent().sqlite_journal(&path, run).unwrap();
        assert_eq!(agent.run_pending().await, RunOutcome::Completed);
        assert_eq!(agent.session.history().records().len(), 5);
        assert_eq!(
            agent
                .session
                .history()
                .last_step_checkpoint()
                .unwrap()
                .phase,
            StepCheckpointPhase::Claimed
        );
        // 绕过启用日志时的旧库修复，独立检查恢复事务本身。
        let state = SqliteStore::open(&path).unwrap().replay().run;
        assert_eq!((state.turn, state.step, state.phase), (1, 1, Phase::Idle));
    }
    let (store, rows) = SqliteStore::open(path)
        .unwrap()
        .enable_agent_journal("check")
        .unwrap();
    assert_eq!(
        rows.iter()
            .filter(|r| matches!(r.event, Event::StepEnded { turn: 1, step: 1 }))
            .count(),
        1
    );
    assert_eq!(
        rows.iter()
            .filter(|r| matches!(
                r.event,
                Event::TurnEnded {
                    turn: 1,
                    reason: TurnEnd::Interrupted
                }
            ))
            .count(),
        1
    );
    assert_eq!(store.replay().run.phase, Phase::Idle);
}

#[cfg(feature = "sqlite")]
fn claimed_point(step: u64) -> Event {
    Event::StepCheckpoint(StepCheckpoint {
        turn: 1,
        step,
        phase: StepCheckpointPhase::Claimed,
    })
}

#[cfg(feature = "sqlite")]
#[test]
fn step_end_does_not_clear_a_later_claim_in_the_same_batch() {
    let dir = Scratch::new("step-order");
    let path = dir.0.join("session.db");
    let (mut journal, _) = SqliteStore::open(&path)
        .unwrap()
        .enable_agent_journal("old")
        .unwrap();
    journal
        .append_agent_events(vec![
            Event::TurnStarted { turn: 1 },
            Event::StepStarted { turn: 1, step: 1 },
            claimed_point(1),
            Event::StepEnded { turn: 1, step: 1 },
            Event::StepStarted { turn: 1, step: 2 },
            claimed_point(2),
        ])
        .unwrap();
    drop(journal);
    let (store, _) = SqliteStore::open(path)
        .unwrap()
        .enable_agent_journal("check")
        .unwrap();
    let state = store.replay().run;
    assert_eq!(
        (state.turn, state.step, state.phase),
        (1, 2, Phase::Claimed)
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn legacy_closed_claim_is_repaired_without_rewriting_history_or_other_fields() {
    let dir = Scratch::new("old-closed-claim");
    let path = dir.0.join("session.db");
    let (mut journal, _) = SqliteStore::open(&path)
        .unwrap()
        .enable_agent_journal("old")
        .unwrap();
    let original = journal
        .append_agent_events(vec![
            Event::TurnStarted { turn: 1 },
            Event::StepStarted { turn: 1, step: 1 },
            claimed_point(1),
            Event::StepEnded { turn: 1, step: 1 },
            Event::TurnEnded {
                turn: 1,
                reason: TurnEnd::Interrupted,
            },
        ])
        .unwrap();
    let mut run = journal.replay().run;
    drop(journal);
    // 模拟旧版本已补齐边界、仅元数据滞后的库。非阶段字段必须原样保留。
    run.phase = Phase::Claimed;
    run.attempt = 3;
    run.restart_count = 2;
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE meta SET value=?1 WHERE key='run_state'",
            [serde_json::to_string(&run).unwrap()],
        )
        .unwrap();
    assert_eq!(SqliteStore::open(&path).unwrap().replay().run, run);
    run.phase = Phase::Idle;
    for id in ["repair", "again"] {
        let (store, rows) = SqliteStore::open(&path)
            .unwrap()
            .enable_agent_journal(id)
            .unwrap();
        assert_eq!(original, rows);
        assert_eq!(store.replay().run, run);
    }
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn recovery_rollback_keeps_open_claim_then_settles_and_consumes_restart_once() {
    use contracts::{InboxEvent, RunRecovery, RunStateEvent, SettleOutcome};
    let dir = Scratch::new("recovery-rollback");
    let probe = RetryProbe::new(&dir, Journal::Sqlite);
    let (mut journal, _) = SqliteStore::open(&probe.path)
        .unwrap()
        .enable_agent_journal("old")
        .unwrap();
    let mut draft = NewSubmission::user_text("old", "once");
    draft.input.flow_id = Some(0);
    let original = journal
        .append_agent_events(vec![
            Event::Inbox(InboxEvent::Submitted { id: 0, draft }),
            Event::Inbox(InboxEvent::Claimed { ids: vec![0] }),
            Event::TurnStarted { turn: 1 },
            Event::StepStarted { turn: 1, step: 1 },
            Event::Inbox(InboxEvent::StepOpened),
            claimed_point(1),
            Event::User("once".into()),
            Event::Inbox(InboxEvent::EntryLinked {
                id: 0,
                entry_seq: 6,
                turn: Some(1),
            }),
            Event::Assistant {
                text: None,
                calls: vec![ToolCall {
                    id: "tool".into(),
                    name: "effect".into(),
                    arguments: "{}".into(),
                    thought_signature: None,
                }],
                stop: Stop::ToolCalls,
                reasoning: vec![],
            },
            Event::ToolStarted {
                call_id: "tool".into(),
            },
            Event::RunState(RunStateEvent::Requested(RunRecovery::Restart)),
        ])
        .unwrap();
    let before = journal.replay();
    drop(journal);
    let db = rusqlite::Connection::open(&probe.path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fail_phase BEFORE UPDATE ON meta
        WHEN NEW.key='run_state' BEGIN SELECT RAISE(ABORT, 'phase write failed'); END;",
    )
    .unwrap();
    let model = ScriptedModel::new(vec![]);
    let mut agent = probe.agent(model.clone());
    assert!(matches!(
        agent.run_pending().await,
        RunOutcome::Failed {
            code: ErrorCode::Server,
            ..
        }
    ));
    assert!(probe.recorded.borrow().is_empty());
    assert_eq!(agent.session.history().records(), original);
    assert_eq!(SqliteStore::open(&probe.path).unwrap().replay(), before);
    db.execute_batch("DROP TRIGGER fail_phase;").unwrap();
    assert!(matches!(
        agent.run_pending().await,
        RunOutcome::Aborted {
            source: CancelSource::Parent,
            ..
        }
    ));
    let saved = SqliteStore::open(&probe.path).unwrap().replay();
    assert_eq!(saved.run.phase, Phase::Idle);
    assert!(
        matches!(&saved.submissions[0].status,store::SubmissionStatus::Settled(SettleOutcome::Unanswered{reason}) if reason=="restarted")
    );
    let events = probe
        .recorded
        .borrow()
        .iter()
        .map(|r| r.event.clone())
        .collect::<Vec<_>>();
    assert!(
        matches!(&events[..], [
        Event::ToolResult{is_error:true,content,..},
        Event::StepEnded{turn:1,step:1},
        Event::TurnEnded{turn:1,reason:TurnEnd::Restarted},
        Event::Inbox(InboxEvent::Settled{id:0,entry_seq:Some(6),..}),
        Event::RunState(RunStateEvent::Recovered(RunRecovery::Restart)),
    ] if content.contains("TOOL_OUTCOME_UNKNOWN")),
        "{events:?}"
    );
    drop(agent);
    let mut reopened = probe.agent(model.clone());
    assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 0);
    assert_eq!(SqliteStore::open(&probe.path).unwrap().replay(), saved);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn running_task_and_open_step_recover_together_without_replaying_bound_input() {
    use contracts::{InboxEvent, SettleOutcome};
    let dir = Scratch::new("bound-interruption");
    let path = dir.0.join("session.db");
    let mut agent = empty_agent().sqlite_journal(&path, "old").unwrap();
    let id = agent.enqueue("once").unwrap();
    drop(agent);
    // 同一个 SQLite 文件中的两个独立提交边界。任务已有 bind，会话刚写完开步批次。
    let bind = serde_json::json!({"phase":"bind","turn_ids":[id]});
    let first_attempt = {
        let (mut journal, _) = SqliteStore::open(&path)
            .unwrap()
            .enable_agent_journal("old")
            .unwrap();
        let mut tasks = TaskTable::open(&mut journal).unwrap();
        tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
        let attempt = tasks
            .transact(&mut journal, |table| {
                table.add_pending_kind("drain", AGENT_DRAIN_KIND, None, false);
                let claimed = table.reserve_next(0).unwrap();
                assert!(table.commit_checkpoint_for_attempt(
                    "drain",
                    claimed.attempt,
                    bind.clone()
                ));
                claimed.attempt
            })
            .unwrap();
        journal
            .append_agent_events(vec![
                Event::Inbox(InboxEvent::Claimed { ids: vec![id] }),
                Event::TurnStarted { turn: 1 },
                Event::StepStarted { turn: 1, step: 1 },
                Event::Inbox(InboxEvent::StepOpened),
                claimed_point(1),
            ])
            .unwrap();
        attempt
    };
    let model = ScriptedModel::new(vec![]);
    let mut first = None;
    for expected in [1, 0] {
        let runtime = SharedTaskRuntime::open(SqliteStore::open(&path).unwrap()).unwrap();
        runtime
            .register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION)
            .unwrap();
        if expected == 1 {
            let pending = runtime.task("drain").unwrap().unwrap();
            assert_eq!(pending.restarts, 1);
            assert_eq!(pending.checkpoint, Some(bind.clone()));
        }
        let agent = Agent::new(Box::new(model.clone()))
            .sqlite_journal(&path, "recover")
            .unwrap();
        let mut executor = AgentDrainExecutor::new(agent);
        let report = runtime
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert_eq!((report.reserved, report.receipts), (expected, expected));
        assert_eq!(model.calls(), 0);
        let snapshot = SqliteStore::open(&path).unwrap().replay();
        assert_eq!(snapshot.run.phase, Phase::Idle);
        assert_eq!(snapshot.tasks[0].status, TaskStatus::Terminal);
        assert_eq!(snapshot.tasks[0].attempt, first_attempt + 1);
        assert!(
            matches!(&snapshot.submissions[0].status,store::SubmissionStatus::Settled(SettleOutcome::Unanswered{reason}) if reason=="interrupted")
        );
        if let Some(previous) = &first {
            assert_eq!(previous, &snapshot);
        }
        first = Some(snapshot);
    }
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[test]
fn selecting_jsonl_after_sqlite_cannot_silently_keep_the_sqlite_writer() {
    let dir = Scratch::new("journal-selection");
    let db = dir.0.join("session.db");
    let path = dir.0.join("session.jsonl");
    let agent = empty_agent().sqlite_journal(&db, "sqlite").unwrap();
    // 可以显式拒绝二次配置。成功时必须写入所选的 JSONL。
    if let Ok(mut agent) = agent.journal(&path, "jsonl") {
        let id = agent.enqueue(Turn::new("x").request_id("x")).unwrap();
        drop(agent);
        let flow = Ledger::open_readonly(path).unwrap().inbox_flow().unwrap();
        assert_eq!(flow.id_for_request("x"), Some(id));
        assert!(SqliteStore::open(db).unwrap().replay().entries.is_empty());
    }
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[test]
fn memory_jsonl_and_sqlite_agree_on_order_withdrawal_and_idempotence() {
    fn exercise(mut a: Agent) -> Vec<Record> {
        let first = a.enqueue(Turn::new("first").request_id("one")).unwrap();
        let step = a
            .enqueue(Turn::new("next").steer().request_id("two"))
            .unwrap();
        let third = a.enqueue(Turn::new("third").request_id("three")).unwrap();
        assert_eq!((first, step, third), (0, 1, 2));
        assert_eq!(
            a.enqueue(Turn::new("duplicate").request_id("one")).unwrap(),
            first
        );
        assert!(a.withdraw_queued("three").unwrap());
        assert!(!a.withdraw_queued("three").unwrap());
        let history = a.session.history();
        let flow = history.inbox_flow().unwrap();
        assert_eq!(flow.turn, [first]);
        assert_eq!(flow.step, [step]);
        assert_eq!(history.next_seq(), 4);
        history.records().to_vec()
    }

    let dir = Scratch::new("equivalent-journals");
    let file = dir.0.join("session.jsonl");
    let db = dir.0.join("session.db");
    let memory = exercise(empty_agent());
    let json = exercise(empty_agent().journal(&file, "first").unwrap());
    let sql = exercise(empty_agent().sqlite_journal(&db, "first").unwrap());
    for (expected, mut reopened) in [
        (json, empty_agent().journal(&file, "next").unwrap()),
        (sql, empty_agent().sqlite_journal(&db, "next").unwrap()),
    ] {
        assert_eq!(reopened.session.history().records(), expected);
        assert_eq!(
            reopened
                .enqueue(Turn::new("ignored").request_id("one"))
                .unwrap(),
            0
        );
        assert_eq!(reopened.session.history().records(), expected);
        for (i, (actual, original)) in expected.iter().zip(&memory).enumerate() {
            assert_eq!(actual.seq, i as u64);
            assert_eq!(actual.event, original.event);
        }
    }
}

#[cfg(feature = "sqlite")]
#[test]
fn generic_queue_created_after_agent_open_prevents_first_append() {
    let dir = Scratch::new("queue-only");
    let db = dir.0.join("session.db");
    let mut agent = empty_agent().sqlite_journal(&db, "first").unwrap();
    let mut generic = SqliteStore::open(&db).unwrap();
    generic
        .commit(|tx| tx.submit(NewSubmission::user_text("queued", "keep")))
        .unwrap();
    let before = generic.replay();
    assert!(before.entries.is_empty());
    assert!(agent.enqueue("second").is_err());
    assert!(agent.session.history().records().is_empty());
    assert_eq!(generic.replay(), before);
    assert!(generic.enable_agent_journal("retry").is_err());
}

#[cfg(feature = "sqlite")]
#[test]
fn agent_journal_blocks_generic_sessions_but_allows_isolated_task_commits() {
    use fasthi_loop::task_store::TaskStore;
    let dir = Scratch::new("task-port");
    let db = dir.0.join("session.db");
    let mut generic = SqliteStore::open(&db).unwrap();
    let mut agent = empty_agent().sqlite_journal(&db, "agent").unwrap();
    agent
        .enqueue(Turn::new("accepted").request_id("a"))
        .unwrap();
    let before = generic.replay();
    let result: Result<(), _> = generic.commit(|_| panic!("必须先检查写入模式"));
    assert!(result.is_err());
    assert_eq!(generic.replay(), before);
    let record = TaskRecord::pending("independent");
    generic
        .commit_tasks(|tx| tx.put_task(record.clone()))
        .unwrap();
    assert_eq!(generic.task_snapshot().unwrap().tasks, [record]);
    assert_eq!(generic.replay().entries, before.entries);
    assert_eq!(agent.enqueue("next").unwrap(), 1);
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[test]
fn journal_configuration_rejects_a_second_path_before_opening_it() {
    let dir = Scratch::new("second-path");
    let file = dir.0.join("session.jsonl");
    let db = dir.0.join("unused.db");
    let other = dir.0.join("other.jsonl");
    let agent = empty_agent().journal(&file, "first").unwrap();
    assert!(agent.sqlite_journal(&db, "second").is_err());
    assert!(!db.exists());
    let agent = empty_agent().journal(&file, "first").unwrap();
    assert!(agent.journal(&other, "second").is_err());
    assert!(!other.exists());
    let agent = empty_agent()
        .sqlite_journal(dir.0.join("active.db"), "first")
        .unwrap();
    assert!(agent.sqlite_journal(&db, "second").is_err());
    assert!(!db.exists());
}

#[cfg(feature = "sqlite")]
#[test]
fn inconsistent_projection_is_never_rebuilt_over_existing_data() {
    let dir = Scratch::new("inconsistent-projection");
    let path = dir.0.join("legacy.db");
    let mut writer = empty_agent().sqlite_journal(&path, "first").unwrap();
    writer
        .enqueue(Turn::new("keep").request_id("known"))
        .unwrap();
    let external = rusqlite::Connection::open(&path).unwrap();
    external
        .execute("UPDATE queue SET submission_id=99 WHERE kind='turn'", [])
        .unwrap();
    let before = SqliteStore::open(&path).unwrap().replay();
    assert_eq!(before.turn_queue.front(), Some(&99));
    assert!(writer.enqueue("reject stale projection").is_err());
    assert_eq!(writer.session.history().records().len(), 1);
    assert!(empty_agent().sqlite_journal(&path, "reopen").is_err());
    assert_eq!(SqliteStore::open(&path).unwrap().replay(), before);
}

#[cfg(feature = "sqlite")]
#[test]
fn sqlite_rejects_a_mismatched_head_and_preserves_the_old_snapshot() {
    use fasthi_loop::session::SessionJournal;
    let dir = Scratch::new("mismatched-head");
    let path = dir.0.join("session.db");
    let (mut journal, _) = SqliteStore::open(&path)
        .unwrap()
        .enable_agent_journal("first")
        .unwrap();
    let event = Event::TurnStarted { turn: 1 };
    assert!(journal.commit_batch(1, vec![event.clone()]).is_err());
    assert!(journal.replay().entries.is_empty());
    assert_eq!(journal.commit_batch(0, vec![event]).unwrap()[0].seq, 0);
    let external = rusqlite::Connection::open(&path).unwrap();
    external
        .execute("UPDATE meta SET value='0' WHERE key='next_seq'", [])
        .unwrap();
    let before = journal.replay();
    assert!(journal
        .append_agent_events(vec![Event::User("keep out".into())])
        .is_err());
    assert!(journal.enable_agent_journal("second").is_err());
    assert_eq!(SqliteStore::open(path).unwrap().replay(), before);
}

// 与重开时使用同一组跨记录约束，允许日志在合法的中断点结束。
#[cfg(feature = "sqlite")]
#[test]
fn guard_append_rejects_invalid_batches_and_keeps_open_prefix() {
    use fasthi_loop::session::SessionJournal;
    let dir = Scratch::new("append-guard");
    let path = dir.0.join("session.db");
    let open = || {
        SqliteStore::open(&path)
            .unwrap()
            .enable_agent_journal("test")
            .unwrap()
    };
    let (mut writer, _) = open();
    let empty = writer.replay();
    assert!(writer
        .append_agent_events(vec![Event::StepEnded { turn: 1, step: 1 }])
        .is_err());
    assert_eq!(writer.replay(), empty);
    let prefix = writer
        .append_agent_events(vec![
            Event::TurnStarted { turn: 1 },
            Event::StepStarted { turn: 1, step: 1 },
            claimed_point(1),
        ])
        .unwrap();
    drop(writer);
    let (mut writer, actual) = open();
    assert_eq!(actual, prefix);
    let snapshot = writer.replay();
    for invalid in [
        Event::StepEnded { turn: 1, step: 2 },
        Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Interrupted,
        },
        Event::ToolStarted {
            call_id: "missing".into(),
        },
        Event::ModelUsage {
            assistant_seq: 3,
            usage: output_usage(1),
        },
        Event::Compaction {
            up_to_seq: 4,
            summary: "too late".into(),
        },
        Event::Inbox(contracts::InboxEvent::Submitted {
            id: 4,
            draft: NewSubmission::user_text("bad", "missing flow id"),
        }),
    ] {
        assert!(
            writer
                .commit_batch(3, vec![Event::User("rollback".into()), invalid.clone()])
                .is_err(),
            "{invalid:?}"
        );
        assert_eq!(writer.replay(), snapshot);
        assert_eq!(open().1, prefix);
    }
    let end = writer
        .append_agent_events(vec![
            Event::StepEnded { turn: 1, step: 1 },
            Event::TurnEnded {
                turn: 1,
                reason: TurnEnd::Interrupted,
            },
        ])
        .unwrap();
    assert_eq!(end[0].seq, 3);
    assert_eq!(open().1, [prefix, end].concat());
}

#[cfg(feature = "sqlite")]
#[test]
fn guard_append_checks_prior_records_even_if_head_did_not_move() {
    let dir = Scratch::new("append-prior");
    let path = dir.0.join("session.db");
    let (mut writer, _) = SqliteStore::open(&path)
        .unwrap()
        .enable_agent_journal("old")
        .unwrap();
    writer
        .append_agent_events(vec![Event::TurnStarted { turn: 1 }])
        .unwrap();
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "UPDATE entries SET event_json=?1 WHERE seq=0",
            [serde_json::to_string(&Event::TurnStarted { turn: 2 }).unwrap()],
        )
        .unwrap();
    let before = writer.replay();
    assert!(writer
        .append_agent_events(vec![Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Interrupted
        }])
        .is_err());
    assert_eq!(writer.replay(), before);
}

#[cfg(feature = "sqlite")]
#[test]
fn guard_append_preserves_cross_batch_tool_and_usage_links() {
    let dir = Scratch::new("append-tool");
    let path = dir.0.join("session.db");
    let (mut writer, _) = SqliteStore::open(&path)
        .unwrap()
        .enable_agent_journal("old")
        .unwrap();
    let calls = super::call_reply("c1", "tool", "{}").calls;
    writer
        .append_agent_events(vec![
            Event::TurnStarted { turn: 1 },
            Event::StepStarted { turn: 1, step: 1 },
            Event::Assistant {
                text: None,
                calls,
                stop: Stop::ToolCalls,
                reasoning: vec![],
            },
        ])
        .unwrap();
    let usage = Event::ModelUsage {
        assistant_seq: 2,
        usage: output_usage(1),
    };
    writer.append_agent_events(vec![usage.clone()]).unwrap();
    assert!(writer.append_agent_events(vec![usage]).is_err());
    writer
        .append_agent_events(vec![Event::ToolStarted {
            call_id: "c1".into(),
        }])
        .unwrap();
    let before = writer.replay();
    assert!(writer
        .append_agent_events(vec![Event::StepEnded { turn: 1, step: 1 }])
        .is_err());
    assert_eq!(writer.replay(), before);
    writer
        .append_agent_events(vec![
            Event::ToolResult {
                call_id: "c1".into(),
                is_error: false,
                content: "ok".into(),
            },
            Event::StepEnded { turn: 1, step: 1 },
        ])
        .unwrap();
    drop(writer);
    assert_eq!(
        SqliteStore::open(path)
            .unwrap()
            .enable_agent_journal("check")
            .unwrap()
            .1
            .len(),
        7
    );
}

#[cfg(feature = "sqlite")]
fn prepare_legacy_file(path: &std::path::Path, changes: &str) -> Vec<u8> {
    let db = rusqlite::Connection::open(path).unwrap();
    db.execute_batch("PRAGMA journal_mode=DELETE;").unwrap();
    db.execute_batch(changes).unwrap();
    drop(db);
    std::fs::read(path).unwrap()
}

#[cfg(feature = "sqlite")]
fn assert_database_unchanged(path: &std::path::Path, before: &[u8]) {
    assert!(
        std::fs::read(path).unwrap() == before,
        "拒绝接管不能更改文件、表结构、元数据或日志模式"
    );
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = path.as_os_str().to_owned();
        sidecar.push(suffix);
        assert!(!std::path::Path::new(&sidecar).exists());
    }
}

#[cfg(feature = "sqlite")]
#[test]
fn guard_preflight_refuses_legacy_generic_queue_before_migration() {
    let dir = Scratch::new("preflight-generic");
    let path = dir.0.join("generic.db");
    let mut store = SqliteStore::open(&path).unwrap();
    store
        .commit(|tx| tx.submit(NewSubmission::user_text("old", "keep")))
        .unwrap();
    let snapshot = store.replay();
    drop(store);
    let before = prepare_legacy_file(
        &path,
        "ALTER TABLE entries DROP COLUMN ts_ms;
         ALTER TABLE entries DROP COLUMN run_id;
         ALTER TABLE submissions DROP COLUMN opened;
         ALTER TABLE submissions DROP COLUMN turn;
         ALTER TABLE submissions DROP COLUMN created_ts_ms;",
    );
    assert!(empty_agent().sqlite_journal(&path, "reject").is_err());
    assert_database_unchanged(&path, &before);
    let store = SqliteStore::open(&path).unwrap();
    assert_eq!(store.replay(), snapshot);
    assert!(store.enable_agent_journal("reject").is_err());
    assert_database_unchanged(&path, &before);
    let mut generic = SqliteStore::open(&path).unwrap();
    assert_eq!(
        generic
            .commit(|tx| tx.submit(NewSubmission::user_text("new", "next")))
            .unwrap(),
        2
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn guard_preflight_preserves_mixed_history_and_invalid_projection() {
    for change in [
        "UPDATE entries SET run_id=NULL, ts_ms=NULL",
        "UPDATE entries SET actor_json='{}'",
        "UPDATE queue SET submission_id=42",
        "UPDATE meta SET value='7' WHERE key='next_seq'",
        "UPDATE entries SET event_json='{\"StepEnded\":{\"turn\":1,\"step\":1}}'",
        "ALTER TABLE submissions DROP COLUMN created_ts_ms",
    ] {
        let dir = Scratch::new("preflight-invalid");
        let path = dir.0.join("invalid.db");
        let mut agent = empty_agent().sqlite_journal(&path, "old").unwrap();
        agent.enqueue("keep").unwrap();
        drop(agent);
        let before = prepare_legacy_file(&path, change);
        assert!(
            empty_agent().sqlite_journal(&path, "reject").is_err(),
            "{change}"
        );
        assert_database_unchanged(&path, &before);
        assert!(
            SqliteStore::open(&path)
                .unwrap()
                .enable_agent_journal("reject")
                .is_err(),
            "{change}"
        );
        assert_database_unchanged(&path, &before);
    }
}

#[cfg(feature = "sqlite")]
#[test]
fn guard_preflight_does_not_initialize_foreign_or_read_only_files() {
    let dir = Scratch::new("preflight-foreign");
    let path = dir.0.join("foreign.db");
    let before = prepare_legacy_file(
        &path,
        "CREATE TABLE other(note TEXT); INSERT INTO other VALUES ('keep')",
    );
    assert!(empty_agent().sqlite_journal(&path, "reject").is_err());
    assert_database_unchanged(&path, &before);
    let mut permissions = std::fs::metadata(&path).unwrap().permissions();
    let original = permissions.clone();
    permissions.set_readonly(true);
    std::fs::set_permissions(&path, permissions).unwrap();
    let result = empty_agent().sqlite_journal(&path, "reject");
    std::fs::set_permissions(&path, original).unwrap();
    assert!(result.is_err());
    assert_database_unchanged(&path, &before);
}

#[cfg(feature = "sqlite")]
#[test]
fn guard_preflight_accepts_compatible_empty_legacy_schema() {
    let dir = Scratch::new("preflight-empty");
    let path = dir.0.join("legacy.db");
    drop(SqliteStore::open(&path).unwrap());
    prepare_legacy_file(
        &path,
        "ALTER TABLE entries DROP COLUMN ts_ms;
         ALTER TABLE entries DROP COLUMN run_id;
         ALTER TABLE submissions DROP COLUMN opened;
         ALTER TABLE submissions DROP COLUMN turn;
         ALTER TABLE submissions DROP COLUMN created_ts_ms;",
    );
    let mut agent = empty_agent().sqlite_journal(&path, "new").unwrap();
    assert_eq!(agent.enqueue("first").unwrap(), 0);
    drop(agent);
    assert_eq!(
        empty_agent()
            .sqlite_journal(&path, "again")
            .unwrap()
            .session
            .history()
            .records()
            .len(),
        1
    );
}

#[cfg(feature = "sqlite")]
#[test]
fn guard_preflight_generic_refusal_cannot_migrate_an_agent_database() {
    let dir = Scratch::new("preflight-reverse");
    let path = dir.0.join("agent.db");
    let mut writer = empty_agent().sqlite_journal(&path, "old").unwrap();
    writer.enqueue("keep").unwrap();
    drop(writer);
    let before = prepare_legacy_file(&path, "ALTER TABLE submissions DROP COLUMN turn");
    let mut store = SqliteStore::open(&path).unwrap();
    let rejected: Result<(), _> = store.commit(|_| panic!("不应进入通用写入闭包"));
    assert!(rejected.is_err());
    drop(store);
    assert_database_unchanged(&path, &before);
    // 该提交未开轮，缺少的 turn 与 NULL 兼容，合法接管仍可完成迁移。
    let mut reopened = empty_agent().sqlite_journal(&path, "legal").unwrap();
    assert_eq!(reopened.enqueue("next").unwrap(), 1);
}

#[cfg(feature = "sqlite")]
#[test]
fn guard_preflight_reads_legacy_snapshot_without_creating_missing_task_table() {
    let dir = Scratch::new("preflight-snapshot");
    let path = dir.0.join("old.db");
    let initial = SqliteStore::open(&path).unwrap().replay();
    let before = prepare_legacy_file(&path, "DROP TABLE tasks");
    let mut store = SqliteStore::open(&path).unwrap();
    assert!(store.task_records().unwrap().is_empty());
    assert!(store.task_record("first").unwrap().is_none());
    assert_eq!(store.replay(), initial);
    assert_database_unchanged(&path, &before);
    let first = TaskRecord::pending("first");
    store
        .task_transaction(|tx| tx.put_task(first.clone()))
        .unwrap();
    assert_eq!(store.task_records().unwrap(), [first]);
}
fn verify_tool_pairs(messages: &[Msg]) {
    let mut pending = std::collections::HashSet::new();
    for message in messages {
        match message {
            Msg::Assistant { calls, .. } => {
                assert!(pending.is_empty(), "前一组调用未闭合");
                for call in calls {
                    assert!(!call.id.trim().is_empty());
                    assert!(pending.insert(call.id.as_str()), "同一组调用 ID 重复");
                }
            }
            Msg::Tool { call_id, .. } => {
                assert!(pending.remove(call_id.as_str()), "孤立结果 {call_id}")
            }
            _ => assert!(pending.is_empty(), "工具调用与结果之间有无关消息"),
        }
    }
    assert!(pending.is_empty(), "请求末尾有孤立调用");
}

#[tokio::test]
async fn rejected_batches_reopen_and_next_request_preserves_reused_ids() {
    use super::{call_reply, CountLines};
    use serde_json::Value;

    for &journal in JOURNALS {
        let dir = Scratch::new("malformed-tool-ids");
        let probe = RetryProbe::new(&dir, journal);
        let blank = call_reply("", "count_lines", "{}");
        let mut duplicate = call_reply("reused", "count_lines", "{}");
        duplicate.calls.push(duplicate.calls[0].clone());
        let mut mixed = duplicate.clone();
        mixed
            .calls
            .extend(call_reply(" \t", "count_lines", "{}").calls);
        mixed
            .calls
            .extend(call_reply("valid-but-rejected", "count_lines", "{}").calls);
        mixed.text = Some("调用前的正文".into());
        let mut aborted = call_reply("reused", "count_lines", "{}");
        aborted.stop = Stop::Aborted;
        let model = ScriptedModel::new(vec![
            Ok(call_reply("reused", "count_lines", "{}")),
            Ok(call_reply(
                "reused",
                "count_lines",
                r#"{"path":"missing.txt"}"#,
            )),
            Ok(final_reply("正常步骤已完成")),
            Ok(aborted.clone()),
            Ok(blank.clone()),
            Ok(duplicate.clone()),
            Ok(mixed.clone()),
        ]);
        let mut agent = probe.agent(model.clone()).tool(Box::new(CountLines));
        assert_eq!(
            agent.run("复用合法 ID，包括一次工具错误").await,
            RunOutcome::Completed
        );
        assert!(matches!(
            agent.run("相同 ID 的中止批次").await,
            RunOutcome::Aborted { .. }
        ));
        for text in ["空白", "重复", "混合"] {
            assert!(matches!(
                agent.run(text).await,
                RunOutcome::Failed {
                    code: ErrorCode::Server,
                    ..
                }
            ));
        }
        for request in model.seen.borrow().iter() {
            verify_tool_pairs(&request.messages);
        }
        let before = probe.assert_replay(agent, &[]);
        for expected in [aborted, blank, duplicate, mixed] {
            assert!(before.iter().any(|row| matches!(&row.event,
                Event::Assistant { calls, text, stop, .. }
                    if calls == &expected.calls && text == &expected.text && stop == &expected.stop
            )));
        }
        assert_eq!(
            before
                .iter()
                .filter(|row| matches!(row.event, Event::ToolStarted { .. }))
                .count(),
            2
        );
        assert_eq!(
            before
                .iter()
                .filter(|row| matches!(row.event, Event::ToolResult { .. }))
                .count(),
            2
        );

        let next = ScriptedModel::new(vec![
            Ok(call_reply("reused", "count_lines", "{}")),
            Ok(final_reply("已继续")),
        ]);
        let mut reopened =
            probe.open(Agent::new(Box::new(next.clone())).tool(Box::new(CountLines)));
        assert_eq!(reopened.session.history().records(), before);
        assert_eq!(reopened.run("修正 ID 后继续").await, RunOutcome::Completed);
        assert_eq!(
            &reopened.session.history().records()[..before.len()],
            before
        );
        let seen = next.seen.borrow();
        for request in seen.iter() {
            verify_tool_pairs(&request.messages);
        }
        let results: Vec<_> = seen[1]
            .messages
            .iter()
            .filter_map(|message| match message {
                Msg::Tool {
                    call_id, content, ..
                } => {
                    assert_eq!(call_id, "reused");
                    Some(serde_json::from_str::<Value>(content).unwrap())
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            results
                .iter()
                .map(|v| v["status"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["ok", "error", "ok"]
        );
        let contexts: Vec<_> = seen[0]
            .messages
            .iter()
            .filter_map(|msg| match msg {
                Msg::Context(text) => text.strip_prefix("历史工具调用诊断："),
                _ => None,
            })
            .flat_map(|body| serde_json::from_str::<Vec<Value>>(body).unwrap())
            .collect();
        for code in [
            "blank_call_id",
            "duplicate_call_id",
            "invalid_batch_call_id",
        ] {
            assert!(contexts.iter().any(|v| v["status"] == "skipped"
                && v["error"]["code"] == code
                && v["error"]["outcome_unknown"] == false));
        }
        assert!(seen[0].messages.iter().any(|msg| matches!(msg, Msg::Assistant {text:Some(text),calls,reasoning} if text == "调用前的正文" && calls.is_empty() && reasoning.is_empty())));
    }
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn crash_after_invalid_declaration_can_reopen_without_replaying_tools() {
    use super::{call_reply, LedgerAppendExt};
    let dir = Scratch::new("malformed-open-step");
    let probe = RetryProbe::new(&dir, Journal::Jsonl);
    {
        let mut ledger = Ledger::open(&probe.path, "before-crash").unwrap();
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::StepStarted { turn: 1, step: 1 });
        ledger.append(Event::User("崩溃前的任务".into()));
        let mut calls = Vec::new();
        for id in [
            "repeated",
            "repeated",
            " \t",
            "not-started",
            "uncertain",
            "failed",
        ] {
            calls.extend(call_reply(id, "count_lines", "{}").calls);
        }
        ledger.append(Event::Assistant {
            text: None,
            calls,
            stop: Stop::ToolCalls,
            reasoning: vec![ReasoningBlock::text("残缺批次的回放")],
        });
        // 已提交的启动 / 失败事实必须保留，即使同一步还有不合法的声明。
        for id in ["uncertain", "failed"] {
            ledger.append(Event::ToolStarted { call_id: id.into() });
        }
        ledger.append(Event::ToolResult {
            call_id: "failed".into(),
            is_error: true,
            content: "此前明确失败".into(),
        });
    }
    let model = ScriptedModel::new(vec![Ok(final_reply("重启后可继续"))]);
    let mut agent = probe.agent(model.clone());
    assert_eq!(agent.run("恢复检查").await, RunOutcome::Completed);
    agent.session.history().inbox_flow().unwrap();
    let seen = model.seen.borrow();
    verify_tool_pairs(&seen[0].messages);
    let results: Vec<_> = seen[0]
        .messages
        .iter()
        .filter_map(|message| match message {
            Msg::Tool {
                call_id,
                content,
                is_error,
            } => {
                assert!(*is_error);
                Some((call_id.as_str(), content.as_str()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].0, "uncertain");
    let uncertain: serde_json::Value = serde_json::from_str(results[0].1).unwrap();
    assert_eq!(uncertain["status"], "unknown");
    assert_eq!(uncertain["error"]["outcome_unknown"], true);
    assert_eq!(results[1], ("failed", "此前明确失败"));
    assert!(seen[0]
        .messages
        .iter()
        .all(|msg| !matches!(msg, Msg::Assistant { reasoning, .. } if !reasoning.is_empty())));
    assert!(seen[0]
        .messages
        .iter()
        .any(|msg| matches!(msg, Msg::Context(text)
        if text.contains("not-started") && text.contains("invalid_batch_call_id"))));
    let raw = agent.session.history().records();
    assert_eq!(
        raw.iter()
            .filter(|row| matches!(row.event, Event::ToolStarted { .. }))
            .count(),
        2
    );
    assert_eq!(
        raw.iter()
            .filter(|row| matches!(row.event, Event::ToolResult { .. }))
            .count(),
        2
    );
    let committed = raw.to_vec();
    let published = probe.recorded.borrow();
    assert_eq!(
        published.as_slice(),
        &committed[7..],
        "只发布恢复及后续提交，不重发原事实"
    );
    drop(agent);
    let reopened = probe.open(empty_agent());
    assert_eq!(reopened.session.history().records(), committed);
}
