//! 统一观察系统的公开契约与真实 Agent Loop 验证。全部使用本地脚本模型，不访问真实模型。

#![cfg(feature = "observability")]

#[path = "support/memory_session.rs"]
mod memory_session;

use std::collections::VecDeque;
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

use fasthi_loop::contracts::{
    CancelSource, ErrorCode, Model, ModelError, ModelEvent, ModelRequest, ModelStream, RunOrigin,
    Tool, ToolCall, ToolCtx, ToolOutput,
};
use fasthi_loop::observability::{
    ErrorDetail, Fact, FactEvent, FactQuery, FactQueryTransport, FactStore, FactTransport,
    JsonlFactStore, MemoryFactStore, Observation, ObservationConfig, PublishAck, SubscriptionItem,
    TcpFactTransport, TransportBatch,
};
use fasthi_loop::session_state::Session;
use fasthi_loop::{Agent, CancelToken, RunOutcome, ToolExecutionMode};
use futures_util::{stream, StreamExt};
use memory_session::MemorySession;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("系统时间早于 UNIX_EPOCH")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "fasti-observability-{name}-{}-{}-{nonce}",
            std::process::id(),
            TEMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

enum ScriptedResponse {
    Events(Vec<ModelEvent>),
    Error(ModelError),
}

struct ScriptedModel {
    responses: Mutex<VecDeque<ScriptedResponse>>,
    calls: AtomicUsize,
    delay: Duration,
}

impl ScriptedModel {
    fn new(responses: Vec<ScriptedResponse>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
            calls: AtomicUsize::new(0),
            delay: Duration::ZERO,
        }
    }

    fn delayed(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }
}

impl Model for ScriptedModel {
    fn model_id(&self) -> Option<&str> {
        Some("simulated-model")
    }

    fn stream<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let response = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| ScriptedResponse::Events(final_reply("unexpected")));
        let events = match response {
            ScriptedResponse::Error(error) => return Err(error),
            ScriptedResponse::Events(events) => events,
        };
        let delay = self.delay;
        Ok(Box::pin(stream::iter(events).then(
            move |event| async move {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                event
            },
        )))
    }
}

fn model_error(code: ErrorCode, message: &str) -> ScriptedResponse {
    ScriptedResponse::Error(ModelError::new(code, message))
}

fn final_reply(text: &str) -> Vec<ModelEvent> {
    vec![
        ModelEvent::Start,
        ModelEvent::TextStart { index: 0 },
        ModelEvent::TextEnd {
            index: 0,
            content: text.to_string(),
        },
        ModelEvent::Done {
            reason: fasthi_loop::DoneReason::Stop,
            usage: None,
            replay: vec![],
        },
    ]
}

fn call_reply(calls: Vec<ToolCall>) -> Vec<ModelEvent> {
    let mut events = vec![ModelEvent::Start];
    for (index, call) in calls.iter().enumerate() {
        events.push(ModelEvent::ToolCallStart {
            index: index as u32,
            id: Some(call.id.clone()),
            name: Some(call.name.clone()),
        });
        events.push(ModelEvent::ToolCallEnd {
            index: index as u32,
            call: call.clone(),
        });
    }
    events.push(ModelEvent::Done {
        reason: fasthi_loop::DoneReason::ToolUse,
        usage: None,
        replay: vec![],
    });
    events
}

fn call(id: &str, name: &str, arguments: &str) -> ToolCall {
    ToolCall {
        id: id.into(),
        name: name.into(),
        arguments: arguments.into(),
        thought_signature: None,
    }
}

struct FlakyTool {
    calls: AtomicUsize,
}

impl Tool for FlakyTool {
    fn name(&self) -> &str {
        "probe"
    }

    fn version(&self) -> Option<String> {
        Some("simulated-tool-v1".into())
    }

    fn run(&self, _arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Ok(ToolOutput::error("simulated tool failure"))
        } else {
            Ok(ToolOutput::ok("SUCCESS_TOOL_OUTPUT_MUST_NOT_BE_RECORDED"))
        }
    }
}

fn observation() -> Observation {
    Observation::with_store(
        Box::new(MemoryFactStore::new()),
        ObservationConfig::default(),
    )
    .unwrap()
}

fn all_facts(observation: &Observation) -> Vec<Fact> {
    let mut after = 0;
    let mut result = Vec::new();
    loop {
        let page = observation
            .query(&FactQuery::new().after_id(after).limit(1000))
            .unwrap();
        result.extend(page.facts);
        if !page.has_more {
            break;
        }
        after = page.next_after_id;
    }
    result
}

fn count_kind(facts: &[Fact], kind: &str) -> usize {
    facts.iter().filter(|fact| fact.kind == kind).count()
}

#[tokio::test]
async fn no_history_run_records_retry_failed_tool_and_live_restart_parity() {
    let temp = TempDir::new("main-chain");
    let obs = Observation::open_dir(temp.path()).unwrap();
    let agent_obs = obs.agent("session-no-ledger");
    let model = ScriptedModel::new(vec![
        model_error(ErrorCode::Timeout, "simulated connect timeout"),
        ScriptedResponse::Events(call_reply(vec![call(
            "c1",
            "probe",
            r#"{"data":"ARGUMENTS_MUST_NOT_BE_RECORDED"}"#,
        )])),
        ScriptedResponse::Events(call_reply(vec![call("c2", "probe", "{}")])),
        ScriptedResponse::Events(final_reply("MODEL_REPLY_MUST_NOT_BE_RECORDED")),
    ]);
    let mut agent = Agent::with_session(Box::new(model), MemorySession::default())
        .retry_config(fasthi_loop::RetryConfig {
            max_retries: 2,
            base_delay_ms: 0,
            max_delay_ms: 0,
            jitter_ratio: 0.0,
        })
        .tool(Box::new(FlakyTool {
            calls: AtomicUsize::new(0),
        }))
        .add_loop_sink(agent_obs.into_sink());

    let mut subscription = obs.subscribe(0);
    let run = agent.run("USER_BODY_MUST_NOT_BE_RECORDED");
    let collect = async {
        let mut live = Vec::new();
        loop {
            match subscription.next().await.unwrap() {
                SubscriptionItem::Fact(fact) => {
                    let ended = fact.kind == "run.ended";
                    live.push(fact);
                    if ended {
                        break;
                    }
                }
                SubscriptionItem::Gap(gap) => panic!("unexpected gap: {gap:?}"),
            }
        }
        live
    };
    let (outcome, live) = futures_util::join!(run, collect);
    assert_eq!(outcome, RunOutcome::Completed);

    let facts = all_facts(&obs);
    assert_eq!(live.len(), facts.len());
    assert_eq!(
        live.iter().map(|fact| fact.id).collect::<Vec<_>>(),
        facts.iter().map(|fact| fact.id).collect::<Vec<_>>()
    );
    assert_eq!(count_kind(&facts, "run.started"), 1);
    assert_eq!(count_kind(&facts, "run.ended"), 1);
    assert_eq!(count_kind(&facts, "turn.started"), 1);
    assert_eq!(count_kind(&facts, "turn.ended"), 1);
    assert_eq!(count_kind(&facts, "step.started"), 3);
    assert_eq!(count_kind(&facts, "step.ended"), 3);
    assert_eq!(count_kind(&facts, "model.request.started"), 3);
    assert_eq!(count_kind(&facts, "model.attempt.started"), 4);
    assert_eq!(count_kind(&facts, "model.attempt.ended"), 4);
    assert_eq!(count_kind(&facts, "model.retry_scheduled"), 1);
    assert_eq!(count_kind(&facts, "tool.execution.started"), 2);
    assert_eq!(count_kind(&facts, "tool.execution.ended"), 2);
    assert_eq!(count_kind(&facts, "session.user_input.committed"), 1);

    let first_attempt_error = facts
        .iter()
        .find(|fact| fact.kind == "model.attempt.ended" && fact.status == "error")
        .unwrap();
    assert_eq!(first_attempt_error.attempt, Some(1));
    let request_start = facts
        .iter()
        .find(|fact| fact.kind == "model.attempt.started" && fact.attempt == Some(1))
        .unwrap();
    assert_eq!(request_start.data["model"], "simulated-model");

    let tool_error = facts
        .iter()
        .find(|fact| fact.kind == "tool.execution.ended" && fact.status == "error")
        .unwrap();
    assert_eq!(tool_error.call_id.as_deref(), Some("c1"));
    assert_eq!(
        tool_error.error.as_ref().unwrap().message,
        "simulated tool failure"
    );
    assert_eq!(tool_error.data["output_bytes"], 22);
    let tool_ok = facts
        .iter()
        .find(|fact| fact.kind == "tool.execution.ended" && fact.status == "ok")
        .unwrap();
    assert_eq!(tool_ok.call_id.as_deref(), Some("c2"));
    assert!(facts.iter().any(|fact| {
        fact.kind == "tool.execution.started" && fact.data["version"] == "simulated-tool-v1"
    }));

    let run_id = facts
        .iter()
        .find(|fact| fact.kind == "run.started")
        .unwrap()
        .run_id
        .clone();
    assert!(run_id.is_some());
    for fact in &facts {
        if fact.kind != "turn.settled" {
            assert_eq!(fact.run_id, run_id, "fact {} 串入其他 run", fact.kind);
        }
    }
    let step1 = facts
        .iter()
        .find(|fact| fact.kind == "step.started" && fact.step == Some(1))
        .unwrap()
        .operation_id
        .clone();
    let request1 = facts
        .iter()
        .find(|fact| fact.kind == "model.request.started" && fact.step == Some(1))
        .unwrap();
    assert_eq!(request1.parent_id.as_deref(), Some(step1.as_str()));
    assert!(request1.request_id.is_some());

    let serialized = serde_json::to_string(&facts).unwrap();
    for forbidden in [
        "USER_BODY_MUST_NOT_BE_RECORDED",
        "MODEL_REPLY_MUST_NOT_BE_RECORDED",
        "ARGUMENTS_MUST_NOT_BE_RECORDED",
        "SUCCESS_TOOL_OUTPUT_MUST_NOT_BE_RECORDED",
    ] {
        assert!(
            !serialized.contains(forbidden),
            "观察记录包含正文：{forbidden}"
        );
    }

    let sample = facts
        .iter()
        .find(|fact| fact.kind == "tool.execution.ended" && fact.status == "error")
        .unwrap();
    println!(
        "OBSERVABILITY_SAMPLE {}",
        serde_json::to_string(sample).unwrap()
    );

    drop(subscription);
    drop(agent);
    drop(obs);
    let reopened = Observation::open_dir(temp.path()).unwrap();
    let restarted = all_facts(&reopened);
    assert_eq!(restarted, facts);
    let page = reopened
        .query(&FactQuery::new().run_id(run_id.unwrap()).limit(1000))
        .unwrap();
    assert!(!page.facts.is_empty());
}

#[tokio::test]
async fn abort_and_session_commit_failure_are_recorded_without_ledger_success() {
    // 父令牌在 run 前取消；本地 reset 不会清掉它。
    let obs = observation();
    let agent_obs = obs.agent("abort-session");
    let parent = CancelToken::default();
    parent.cancel_by(CancelSource::Parent);
    let model = ScriptedModel::new(vec![]);
    let mut agent = Agent::with_session(Box::new(model), MemorySession::default())
        .cancel_token(parent)
        .add_loop_sink(agent_obs.into_sink());
    assert!(matches!(
        agent.run("停止").await,
        RunOutcome::Aborted { .. }
    ));
    let facts = all_facts(&obs);
    assert_eq!(count_kind(&facts, "run.started"), 1);
    assert_eq!(count_kind(&facts, "run.ended"), 1);
    assert!(facts
        .iter()
        .any(|fact| fact.kind == "run.ended" && fact.status.starts_with("aborted")));
    assert_eq!(count_kind(&facts, "model.request.started"), 0);

    #[derive(Default)]
    struct FailingSession {
        inner: MemorySession,
    }

    impl Session for FailingSession {
        fn messages(&self) -> Vec<fasthi_loop::Msg> {
            self.inner.messages()
        }

        fn inbox_projection(&self) -> &fasthi_loop::inbox_flow::InboxFlow {
            self.inner.inbox_projection()
        }

        fn apply(&mut self, _changes: &[fasthi_loop::contracts::Record]) -> io::Result<()> {
            Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "simulated commit denied",
            ))
        }
    }

    let obs = observation();
    let agent_obs = obs.agent("failed-commit-session");
    let model = ScriptedModel::new(vec![]);
    let mut agent = Agent::with_session(Box::new(model), FailingSession::default())
        .add_loop_sink(agent_obs.into_sink());
    assert!(matches!(
        agent.run("不会提交").await,
        RunOutcome::Failed { .. }
    ));
    let facts = all_facts(&obs);
    let failures: Vec<_> = facts
        .iter()
        .filter(|fact| fact.kind == "session.commit.failed")
        .collect();
    assert!(!failures.is_empty());
    assert_eq!(
        failures[0].error.as_ref().unwrap().code.as_deref(),
        Some("PermissionDenied")
    );
    assert!(facts
        .iter()
        .any(|fact| fact.kind == "run.ended" && fact.status == "failed"));
    assert_eq!(count_kind(&facts, "model.request.started"), 0);
    assert_eq!(count_kind(&facts, "ledger.record.committed"), 0);
}

#[tokio::test]
async fn concurrent_agents_and_tool_calls_keep_their_own_identities() {
    let obs = observation();
    let barrier = Arc::new(Barrier::new(2));
    let model_for = || {
        ScriptedModel::new(vec![
            ScriptedResponse::Events(call_reply(vec![
                call("ca", "a", "{}"),
                call("cb", "b", "{}"),
            ])),
            ScriptedResponse::Events(final_reply("done")),
        ])
    };
    struct NamedBarrier {
        name: &'static str,
        barrier: Arc<Barrier>,
    }
    impl Tool for NamedBarrier {
        fn name(&self) -> &str {
            self.name
        }
        fn run(&self, _arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
            self.barrier.wait();
            Ok(ToolOutput::ok("done"))
        }
    }
    // 重新构造 first，避免上面同名工具覆盖造成无效并发。
    let mut first = Agent::with_session(Box::new(model_for()), MemorySession::default())
        .tool_execution_mode(ToolExecutionMode::Parallel)
        .tool(Box::new(NamedBarrier {
            name: "a",
            barrier: barrier.clone(),
        }))
        .tool(Box::new(NamedBarrier { name: "b", barrier }))
        .add_loop_sink(obs.agent("agent-a").into_sink());
    first.set_run_origin(RunOrigin {
        caused_by: "http:request-42".into(),
        parent_id: Some("http-connection-42:request".into()),
    });

    let delayed = || {
        ScriptedModel::new(vec![ScriptedResponse::Events(final_reply("other"))])
            .delayed(Duration::from_millis(2))
    };
    let mut second = Agent::with_session(Box::new(delayed()), MemorySession::default())
        .add_loop_sink(obs.agent("agent-b").into_sink());

    let (a, b) = tokio::join!(first.run("a"), second.run("b"));
    assert_eq!(a, RunOutcome::Completed);
    assert_eq!(b, RunOutcome::Completed);

    let facts = all_facts(&obs);
    for session in ["agent-a", "agent-b"] {
        let session_facts: Vec<_> = facts
            .iter()
            .filter(|fact| fact.session_id.as_deref() == Some(session))
            .collect();
        let run_ids: std::collections::HashSet<_> = session_facts
            .iter()
            .filter_map(|fact| fact.run_id.as_ref())
            .collect();
        assert_eq!(run_ids.len(), 1, "{session} 的事实串入多个 run");
    }
    let run_a = facts
        .iter()
        .find(|fact| fact.kind == "run.started" && fact.session_id.as_deref() == Some("agent-a"))
        .unwrap();
    assert_eq!(run_a.caused_by.as_deref(), Some("http:request-42"));
    assert_eq!(
        run_a.parent_id.as_deref(),
        Some("http-connection-42:request")
    );

    for (call_id, name) in [("ca", "a"), ("cb", "b")] {
        let started = facts
            .iter()
            .find(|fact| {
                fact.kind == "tool.execution.started" && fact.call_id.as_deref() == Some(call_id)
            })
            .unwrap();
        assert_eq!(started.data["name"], name);
        let ended = facts
            .iter()
            .find(|fact| {
                fact.kind == "tool.execution.ended" && fact.call_id.as_deref() == Some(call_id)
            })
            .unwrap();
        assert_eq!(started.operation_id, ended.operation_id);
        assert_eq!(started.parent_id, ended.parent_id);
    }
    let op_a = facts
        .iter()
        .find(|fact| fact.kind == "tool.execution.started" && fact.call_id.as_deref() == Some("ca"))
        .unwrap()
        .operation_id
        .clone();
    let op_b = facts
        .iter()
        .find(|fact| fact.kind == "tool.execution.started" && fact.call_id.as_deref() == Some("cb"))
        .unwrap()
        .operation_id
        .clone();
    assert_ne!(op_a, op_b);
}

struct FailFirstStore {
    inner: MemoryFactStore,
    failures: usize,
}

impl FactStore for FailFirstStore {
    fn latest_id(&self) -> Result<u64, String> {
        self.inner.latest_id()
    }
    fn append(&mut self, facts: &[Fact]) -> Result<(), String> {
        if self.failures > 0 {
            self.failures -= 1;
            return Err("simulated disk unavailable".into());
        }
        self.inner.append(facts)
    }
    fn query(&self, query: &FactQuery) -> Result<fasthi_loop::observability::FactPage, String> {
        self.inner.query(query)
    }
    fn prune(&mut self, before: u64, keep: bool) -> Result<usize, String> {
        self.inner.prune(before, keep)
    }
}

#[test]
fn write_failure_exposes_gap_and_concurrent_source_sequences_stay_ordered() {
    let obs = Observation::with_store(
        Box::new(FailFirstStore {
            inner: MemoryFactStore::new(),
            failures: 1,
        }),
        ObservationConfig::default(),
    )
    .unwrap();
    let source = obs.source("model", "model-instance");
    source.emit(FactEventExt::fact("first"));
    source.emit(FactEventExt::fact("second"));
    let facts = all_facts(&obs);
    assert_eq!(facts.len(), 2, "一条 gap 标记 + 一条成功事实");
    assert_eq!(facts[0].kind, "observation.gap");
    assert_eq!(facts[0].data["from_seq"], 1);
    assert_eq!(facts[0].data["to_seq"], 1);
    assert_eq!(facts[1].data["message"], "second");
    let health = obs.health();
    assert_eq!(health.write_failures, 1);
    assert_eq!(health.dropped_facts, 1);
    assert!(health
        .last_error
        .as_deref()
        .unwrap()
        .contains("simulated disk unavailable"));

    let obs = observation();
    let source = obs.source("stress", "same-instance");
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let source = source.clone();
            scope.spawn(move || {
                for index in 0..25 {
                    source.emit(FactEventExt::fact(&format!("f-{index}")));
                }
            });
        }
    });
    let facts = obs
        .query(&FactQuery::new().module("stress").limit(1000))
        .unwrap()
        .facts;
    assert_eq!(facts.len(), 100);
    let sequences: Vec<_> = facts.iter().map(|fact| fact.source_seq).collect();
    assert_eq!(sequences, (1..=100).collect::<Vec<_>>());
}

/// 只用于让测试代码少导入一个类型名。
struct FactEventExt;

impl FactEventExt {
    fn fact(message: &str) -> fasthi_loop::observability::FactEvent {
        fasthi_loop::observability::FactEvent::new("test.fact", "ok").data("message", message)
    }
}

#[test]
fn query_pagination_event_cursor_and_bad_tail_are_explicit() {
    let obs = observation();
    let source = obs.source("test", "pagination");
    for index in 0..5 {
        source.emit(FactEventExt::fact(&format!("f-{index}")));
    }
    let first = obs.query(&FactQuery::new().limit(2)).unwrap();
    assert_eq!(first.facts.len(), 2);
    assert!(first.has_more);
    let second = obs
        .query(&FactQuery::new().after_id(first.next_after_id).limit(2))
        .unwrap();
    assert_eq!(second.facts[0].id, first.next_after_id + 1);
    let one = obs
        .query(&FactQuery::new().event_id(second.facts[0].id))
        .unwrap();
    assert_eq!(one.facts.len(), 1);

    let temp = TempDir::new("bad-tail");
    let path = temp.path().join("facts.jsonl");
    let obs = Observation::open_dir(temp.path()).unwrap();
    obs.source("test", "x").emit(FactEventExt::fact("ok"));
    drop(obs);
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(b"{broken-json-without-newline").unwrap();
    drop(file);
    let reopened = Observation::open_dir(temp.path()).unwrap();
    let page = reopened.query(&FactQuery::new()).unwrap();
    assert!(page
        .invalid_records
        .iter()
        .any(|record| record.incomplete_tail));
    assert!(reopened.prune_before(u64::MAX, true).is_err());
}

#[test]
fn jsonl_store_reopens_and_keeps_stable_ids() {
    let temp = TempDir::new("store-reopen");
    let path = temp.path().join("facts.jsonl");
    let store = JsonlFactStore::open(&path, true).unwrap();
    let obs = Observation::with_store(Box::new(store), ObservationConfig::default()).unwrap();
    obs.source("test", "restart")
        .emit(FactEventExt::fact("one"));
    drop(obs);
    let reopened = Observation::open_dir(temp.path()).unwrap();
    assert_eq!(reopened.query(&FactQuery::new()).unwrap().facts.len(), 1);
}

#[test]
fn error_diagnostics_redact_credential_fragments() {
    let obs = observation();
    obs.source("test", "redaction").emit(
        fasthi_loop::observability::FactEvent::new("test.error", "error").error(
            fasthi_loop::observability::ErrorDetail::new(
                "injected",
                "Authorization: Bearer opaque-demo-019283 api_key: demo-token-value \
                 Authorization: Bearer BEARER_SECRET api_key=API_KEY_SECRET \
                 https://user:URL_SECRET@example.com",
            ),
        ),
    );
    let serialized = serde_json::to_string(&all_facts(&obs)).unwrap();
    for secret in [
        "opaque-demo-019283",
        "demo-token-value",
        "BEARER_SECRET",
        "API_KEY_SECRET",
        "URL_SECRET",
    ] {
        assert!(!serialized.contains(secret), "凭证进入观察记录：{secret}");
    }
}

#[test]
fn prune_keeps_failed_and_blocked_errors_then_preserves_cursor_high_water() {
    let temp = TempDir::new("cursor-highwater");
    {
        let obs = Observation::open_dir(temp.path()).unwrap();
        let source = obs.source("test", "retention");
        source.emit(FactEventExt::fact("ordinary"));
        for (kind, status) in [("test.failed", "failed"), ("test.blocked", "blocked")] {
            source.emit(
                fasthi_loop::observability::FactEvent::new(kind, status).error(
                    fasthi_loop::observability::ErrorDetail::new("injected", status),
                ),
            );
        }

        assert_eq!(obs.prune_before(u64::MAX, true).unwrap(), 1);
        let retained = all_facts(&obs);
        assert_eq!(retained.len(), 2);
        assert!(retained.iter().any(|fact| fact.status == "failed"));
        assert!(retained.iter().any(|fact| fact.status == "blocked"));
        assert!(retained.iter().all(|fact| fact.error.is_some()));

        assert_eq!(obs.prune_before(u64::MAX, false).unwrap(), 2);
        assert!(all_facts(&obs).is_empty());
    }

    let reopened = Observation::open_dir(temp.path()).unwrap();
    reopened
        .source("test", "after-restart")
        .emit(FactEventExt::fact("new"));
    let page = reopened
        .query(&FactQuery::new().after_id(3).limit(10))
        .unwrap();
    assert_eq!(page.facts.len(), 1);
    assert_eq!(page.facts[0].id, 4, "清理和重启后不得重用 id=1");
    assert_eq!(page.facts[0].data["message"], "new");
    assert_eq!(
        reopened
            .query(&FactQuery::new().after_id(1).limit(10))
            .unwrap()
            .facts[0]
            .id,
        4
    );
}

#[test]
fn http_origin_is_part_of_persisted_user_input_and_old_input_defaults_to_none() {
    let mut input = fasthi_loop::contracts::UserInput::text("body");
    input.caused_by = Some("conn:request:7".into());
    input.parent_id = Some("conn".into());
    let encoded = serde_json::to_string(&input).unwrap();
    let restored: fasthi_loop::contracts::UserInput = serde_json::from_str(&encoded).unwrap();
    assert_eq!(restored.caused_by.as_deref(), Some("conn:request:7"));
    assert_eq!(restored.parent_id.as_deref(), Some("conn"));

    let old: fasthi_loop::contracts::UserInput =
        serde_json::from_str(r#"{"text":"old","images":[],"flow_id":null}"#).unwrap();
    assert_eq!(old.caused_by, None);
    assert_eq!(old.parent_id, None);
}

#[test]
fn recreating_same_source_reuses_sequence_and_other_instances_are_independent() {
    let obs = observation();
    let first = obs.source("model", "same-instance");
    first.emit(FactEventExt::fact("one"));
    drop(first);
    let second = obs.source("model", "same-instance");
    second.emit(FactEventExt::fact("two"));
    let other = obs.source("model", "other-instance");
    other.emit(FactEventExt::fact("other"));

    let facts = all_facts(&obs);
    let same: Vec<u64> = facts
        .iter()
        .filter(|fact| fact.instance == "same-instance")
        .map(|fact| fact.source_seq)
        .collect();
    assert_eq!(same, vec![1, 2]);
    let other = facts
        .iter()
        .find(|fact| fact.instance == "other-instance")
        .unwrap();
    assert_eq!(other.source_seq, 1);
}

struct BlockingStore {
    inner: MemoryFactStore,
    block_next: bool,
    entered: std::sync::mpsc::SyncSender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

impl FactStore for BlockingStore {
    fn latest_id(&self) -> Result<u64, String> {
        self.inner.latest_id()
    }
    fn append(&mut self, facts: &[Fact]) -> Result<(), String> {
        if self.block_next {
            self.block_next = false;
            self.entered.send(()).unwrap();
            self.release.recv().unwrap();
        }
        self.inner.append(facts)
    }
    fn query(&self, query: &FactQuery) -> Result<fasthi_loop::observability::FactPage, String> {
        self.inner.query(query)
    }
    fn prune(&mut self, before: u64, keep: bool) -> Result<usize, String> {
        self.inner.prune(before, keep)
    }
}

#[test]
fn stalled_io_does_not_block_producer_and_queue_overflow_is_a_visible_gap() {
    let (entered, entered_rx) = std::sync::mpsc::sync_channel(0);
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let obs = Observation::with_store(
        Box::new(BlockingStore {
            inner: MemoryFactStore::new(),
            block_next: true,
            entered,
            release: release_rx,
        }),
        ObservationConfig {
            queue_capacity: 1,
            ..ObservationConfig::default()
        },
    )
    .unwrap();
    let source = obs.source("test", "bounded");

    source.emit(FactEventExt::fact("blocked-writer"));
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    source.emit(FactEventExt::fact("queued"));
    let started = std::time::Instant::now();
    source.emit(FactEventExt::fact("must-drop"));
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "队列满时生产端被观察 I/O 阻塞"
    );
    release_tx.send(()).unwrap();

    let facts = all_facts(&obs);
    let gap = facts
        .iter()
        .find(|fact| fact.kind == "observation.gap")
        .expect("缺少持久缺口");
    assert_eq!(gap.data["from_seq"], 3);
    assert_eq!(gap.data["to_seq"], 3);
    assert!(facts.iter().any(|fact| {
        fact.data.get("message").and_then(serde_json::Value::as_str) == Some("blocked-writer")
    }));
    assert!(facts.iter().any(|fact| {
        fact.data.get("message").and_then(serde_json::Value::as_str) == Some("queued")
    }));
    assert!(!facts.iter().any(|fact| {
        fact.data.get("message").and_then(serde_json::Value::as_str) == Some("must-drop")
    }));
    let health = obs.health();
    assert!(health.dropped_facts >= 1);
    assert!(health.last_error.is_some());
}

struct TwoGateStore {
    inner: MemoryFactStore,
    entered: std::sync::mpsc::Sender<u64>,
    release: std::sync::mpsc::Receiver<()>,
}

impl FactStore for TwoGateStore {
    fn latest_id(&self) -> Result<u64, String> {
        self.inner.latest_id()
    }

    fn append(&mut self, facts: &[Fact]) -> Result<(), String> {
        let seq = facts
            .iter()
            .find(|fact| fact.kind == "test.fact")
            .map(|fact| fact.source_seq);
        if matches!(seq, Some(1) | Some(2)) {
            self.entered.send(seq.unwrap()).unwrap();
            self.release.recv().unwrap();
        }
        self.inner.append(facts)
    }

    fn query(&self, query: &FactQuery) -> Result<fasthi_loop::observability::FactPage, String> {
        self.inner.query(query)
    }

    fn prune(&mut self, before: u64, keep: bool) -> Result<usize, String> {
        self.inner.prune(before, keep)
    }
}

#[test]
fn disjoint_queue_gaps_do_not_bridge_a_successful_sequence() {
    let (entered, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let obs = Observation::with_store(
        Box::new(TwoGateStore {
            inner: MemoryFactStore::new(),
            entered,
            release: release_rx,
        }),
        ObservationConfig {
            queue_capacity: 2,
            ..ObservationConfig::default()
        },
    )
    .unwrap();
    let source = obs.source("test", "disjoint-gaps");

    source.emit(FactEventExt::fact("one"));
    assert_eq!(entered_rx.recv_timeout(Duration::from_secs(2)).unwrap(), 1);
    source.emit(FactEventExt::fact("two"));
    source.emit(FactEventExt::fact("three"));
    source.emit(FactEventExt::fact("four-dropped"));

    release_tx.send(()).unwrap();
    assert_eq!(entered_rx.recv_timeout(Duration::from_secs(2)).unwrap(), 2);
    // 此时 three 已在队列中，five 可以入队，six 因队列满丢失。
    source.emit(FactEventExt::fact("five"));
    source.emit(FactEventExt::fact("six-dropped"));

    let health = obs.health();
    let ranges: Vec<(u64, u64)> = health
        .gaps
        .iter()
        .filter(|gap| gap.source_module == "test")
        .map(|gap| (gap.from_seq, gap.to_seq))
        .collect();
    assert_eq!(ranges, vec![(4, 4), (6, 6)]);
    assert!(ranges.iter().all(|(from, to)| !(*from <= 5 && 5 <= *to)));

    release_tx.send(()).unwrap();
    let facts = all_facts(&obs);
    let mut gap_ranges: Vec<(u64, u64)> = facts
        .iter()
        .filter(|fact| fact.kind == "observation.gap")
        .map(|fact| {
            (
                fact.data["from_seq"].as_u64().unwrap(),
                fact.data["to_seq"].as_u64().unwrap(),
            )
        })
        .collect();
    gap_ranges.sort_unstable();
    assert_eq!(gap_ranges, vec![(4, 4), (6, 6)]);

    let successful: Vec<u64> = facts
        .iter()
        .filter(|fact| fact.kind == "test.fact")
        .map(|fact| fact.source_seq)
        .collect();
    assert_eq!(successful, vec![1, 2, 3, 5]);
    for gap in facts.iter().filter(|fact| fact.kind == "observation.gap") {
        let from = gap.data["from_seq"].as_u64().unwrap();
        let to = gap.data["to_seq"].as_u64().unwrap();
        assert!(
            !successful.iter().any(|seq| from <= *seq && *seq <= to),
            "缺口 [{from}, {to}] 包含了成功写入的事实"
        );
    }
    assert!(obs.health().gaps.is_empty());
}

struct ObserverProcess {
    child: std::process::Child,
    addr: String,
}

impl ObserverProcess {
    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ObserverProcess {
    fn drop(&mut self) {
        self.stop();
    }
}

fn spawn_observer(directory: &std::path::Path, addr: Option<&str>) -> ObserverProcess {
    let binary = env!("CARGO_BIN_EXE_fasti-observer");
    let mut command = std::process::Command::new(binary);
    command
        .arg("serve")
        .arg("--dir")
        .arg(directory)
        .arg("--listen")
        .arg(addr.unwrap_or("127.0.0.1:0"))
        .arg("--sync-each")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit());
    let mut child = command.spawn().expect("启动 fasti-observer");
    let stdout = child.stdout.take().expect("观察进程 stdout");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::BufRead;
        let mut reader = std::io::BufReader::new(stdout);
        let mut line = String::new();
        let result = reader.read_line(&mut line);
        let _ = tx.send((result, line));
    });
    let (result, line) = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("等待观察进程监听地址");
    result.unwrap();
    let addr = line
        .trim()
        .strip_prefix("fasti-observer listening ")
        .unwrap_or_else(|| panic!("意外观察启动输出：{line:?}"))
        .to_string();
    ObserverProcess { child, addr }
}

fn remote_query(addr: &str, module: &str) -> Vec<Fact> {
    let mut transport = TcpFactTransport::new(addr);
    transport
        .query(&FactQuery::new().module(module).limit(1000))
        .unwrap()
        .facts
}

#[test]
fn independent_observer_process_receives_facts_and_queries_after_runtime_exit() {
    let temp = TempDir::new("tcp-observer");
    let mut observer = spawn_observer(temp.path(), None);
    let addr = observer.addr.clone();
    let config = ObservationConfig {
        transport_attempts: 3,
        transport_retry_delay_ms: 20,
        ..ObservationConfig::default()
    };
    let observation = Observation::connect(&addr, config).unwrap();
    let source = observation.source("cross-process", "runtime-A");

    let mut started = FactEvent::new("run.started", "ok")
        .operation("run-1")
        .parent("http-conn-1")
        .caused_by("http-request-1")
        .data("safe_count", 7);
    started.run_id = Some("run-1".into());
    started.session_id = Some("session-1".into());
    started.turn = Some(2);
    started.step = Some(3);
    source.emit(started);

    let mut failed = FactEvent::new("model.attempt.ended", "failed").error(ErrorDetail::new(
        "simulated",
        "Authorization: Bearer opaque-demo-019283 api_key: demo-token-value",
    ));
    failed.run_id = Some("run-1".into());
    failed.turn = Some(2);
    failed.step = Some(3);
    failed.request_id = Some(9);
    failed.attempt = Some(1);
    source.emit(failed);

    let mut tool = FactEvent::new("tool.execution.ended", "ok")
        .operation("tool-call-1")
        .parent("step-3");
    tool.run_id = Some("run-1".into());
    tool.turn = Some(2);
    tool.step = Some(3);
    tool.call_id = Some("call-1".into());
    source.emit(tool);
    observation.flush().unwrap();
    drop(observation);

    let facts = remote_query(&addr, "cross-process");
    assert_eq!(facts.len(), 3);
    assert_eq!(
        facts.iter().map(|fact| fact.source_seq).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    let producer_id = facts[0].producer_id.clone().expect("跨进程生产者身份");
    assert!(facts
        .iter()
        .all(|fact| fact.producer_id == Some(producer_id.clone())));
    assert_eq!(facts[0].run_id.as_deref(), Some("run-1"));
    assert_eq!(facts[0].caused_by.as_deref(), Some("http-request-1"));
    assert_eq!(facts[0].turn, Some(2));
    assert_eq!(facts[0].step, Some(3));
    assert_eq!(facts[1].request_id, Some(9));
    assert_eq!(facts[1].attempt, Some(1));
    assert_eq!(facts[2].call_id.as_deref(), Some("call-1"));
    let serialized = serde_json::to_string(&facts).unwrap();
    assert!(!serialized.contains("opaque-demo-019283"));
    assert!(!serialized.contains("demo-token-value"));

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_fasti-observer"))
        .arg("query")
        .arg("--addr")
        .arg(&addr)
        .arg("--module")
        .arg("cross-process")
        .arg("--limit")
        .arg("100")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "observer query 失败：{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let page: fasthi_loop::observability::FactPage =
        serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(page.facts.len(), 3);

    observer.stop();
    let mut observer = spawn_observer(temp.path(), Some(&addr));
    let restored = remote_query(&addr, "cross-process");
    assert_eq!(restored.len(), 3, "观察进程重启后历史仍可查询");
    assert_eq!(restored[0].id, facts[0].id);
    observer.stop();
}

#[tokio::test]
async fn real_agent_run_keeps_causal_chain_across_processes() {
    let temp = TempDir::new("tcp-agent-chain");
    let mut observer = spawn_observer(temp.path(), None);
    let addr = observer.addr.clone();
    let observation = Observation::connect(&addr, ObservationConfig::default()).unwrap();
    let agent_observation = observation.agent("session-remote");
    let model = ScriptedModel::new(vec![
        ScriptedResponse::Events(call_reply(vec![call(
            "remote-c1",
            "probe",
            r#"{"data":"ARGUMENTS_MUST_NOT_BE_RECORDED"}"#,
        )])),
        ScriptedResponse::Events(final_reply("MODEL_REPLY_MUST_NOT_BE_RECORDED")),
    ]);
    let mut agent = Agent::with_session(Box::new(model), MemorySession::default())
        .tool(Box::new(FlakyTool {
            calls: AtomicUsize::new(0),
        }))
        .add_loop_sink(agent_observation.into_sink());
    assert_eq!(
        agent.run("USER_BODY_MUST_NOT_BE_RECORDED").await,
        RunOutcome::Completed
    );
    observation.flush().unwrap();
    drop(agent);
    drop(observation);

    let mut query = TcpFactTransport::new(&addr);
    let facts = query.query(&FactQuery::new().limit(1000)).unwrap().facts;
    assert_eq!(count_kind(&facts, "run.started"), 1);
    assert_eq!(count_kind(&facts, "run.ended"), 1);
    assert!(facts.iter().any(|fact| fact.kind == "step.started"));
    assert!(facts
        .iter()
        .any(|fact| fact.kind == "model.request.started"));
    let tool_error = facts
        .iter()
        .find(|fact| fact.kind == "tool.execution.ended" && fact.status == "error")
        .unwrap();
    assert_eq!(tool_error.call_id.as_deref(), Some("remote-c1"));
    assert_eq!(
        tool_error.error.as_ref().unwrap().message,
        "simulated tool failure"
    );
    let run_id = tool_error.run_id.as_ref().unwrap();
    assert!(facts
        .iter()
        .filter(|fact| fact.kind != "turn.settled")
        .all(|fact| fact.run_id.as_ref() == Some(run_id)));
    let serialized = serde_json::to_string(&facts).unwrap();
    assert!(!serialized.contains("USER_BODY_MUST_NOT_BE_RECORDED"));
    assert!(!serialized.contains("MODEL_REPLY_MUST_NOT_BE_RECORDED"));
    assert!(!serialized.contains("ARGUMENTS_MUST_NOT_BE_RECORDED"));
    observer.stop();
}

#[test]
fn tcp_disconnect_reconnect_reports_only_the_actual_missing_sequences() {
    let temp = TempDir::new("tcp-reconnect");
    let mut observer = spawn_observer(temp.path(), None);
    let addr = observer.addr.clone();
    let observation = Observation::connect(
        &addr,
        ObservationConfig {
            queue_capacity: 2,
            transport_attempts: 1,
            transport_retry_delay_ms: 0,
            ..ObservationConfig::default()
        },
    )
    .unwrap();
    let source = observation.source("reconnect", "runtime-A");
    source.emit(FactEventExt::fact("before"));
    observation.flush().unwrap();

    observer.stop();
    source.emit(FactEventExt::fact("dropped-2"));
    observation.flush().unwrap();
    source.emit(FactEventExt::fact("dropped-3"));
    observation.flush().unwrap();
    assert!(!observation.health().gaps.is_empty());

    let mut observer = spawn_observer(temp.path(), Some(&addr));
    source.emit(FactEventExt::fact("after-reconnect"));
    observation.flush().unwrap();
    assert!(observation.health().gaps.is_empty());

    let facts = remote_query(&addr, "reconnect");
    let messages: Vec<(u64, &str)> = facts
        .iter()
        .map(|fact| {
            (
                fact.source_seq,
                fact.data.get("message").and_then(|v| v.as_str()).unwrap(),
            )
        })
        .collect();
    assert_eq!(messages, vec![(1, "before"), (4, "after-reconnect")]);

    let gaps = {
        let mut transport = TcpFactTransport::new(&addr);
        transport
            .query(&FactQuery::new().kind("observation.gap").limit(100))
            .unwrap()
            .facts
    };
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].data["from_seq"], 2);
    assert_eq!(gaps[0].data["to_seq"], 3);
    assert_eq!(gaps[0].data["missing_count"], 2);
    observer.stop();
}

struct BlockingTransport {
    entered: std::sync::mpsc::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
    block_next: bool,
}

impl FactTransport for BlockingTransport {
    fn publish_batch(&mut self, batch: &TransportBatch) -> Result<PublishAck, String> {
        if self.block_next {
            self.block_next = false;
            self.entered.send(()).unwrap();
            self.release.recv().unwrap();
        }
        Ok(PublishAck {
            accepted: batch.facts.len(),
            duplicates: 0,
        })
    }
}

#[test]
fn stalled_remote_transport_overflows_bounded_queue_without_blocking_producer() {
    let (entered, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let observation = Observation::with_transport(
        Box::new(BlockingTransport {
            entered,
            release: release_rx,
            block_next: true,
        }),
        None,
        ObservationConfig {
            queue_capacity: 1,
            transport_attempts: 1,
            ..ObservationConfig::default()
        },
    )
    .unwrap();
    let source = observation.source("remote-backpressure", "runtime-A");
    source.emit(FactEventExt::fact("blocked"));
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    source.emit(FactEventExt::fact("queued"));
    let started = std::time::Instant::now();
    source.emit(FactEventExt::fact("dropped"));
    assert!(started.elapsed() < Duration::from_millis(500));
    assert!(observation.health().dropped_facts >= 1);
    release_tx.send(()).unwrap();
    observation.flush().unwrap();
}

struct LoseAckOnce {
    inner: TcpFactTransport,
    sent: Arc<Mutex<Vec<TransportBatch>>>,
    lose_next: bool,
}

impl FactTransport for LoseAckOnce {
    fn publish_batch(&mut self, batch: &TransportBatch) -> Result<PublishAck, String> {
        self.sent.lock().unwrap().push(batch.clone());
        let ack = self.inner.publish_batch(batch)?;
        if self.lose_next {
            self.lose_next = false;
            return Err("simulated lost ack after durable append".into());
        }
        Ok(ack)
    }
}

fn reconciliation_wire_fact(
    producer: &str,
    module: &str,
    instance: &str,
    source_seq: u64,
    operation_id: &str,
    kind: &str,
    data: serde_json::Value,
) -> Fact {
    serde_json::from_value(serde_json::json!({
        "id": 0,
        "producer_id": producer,
        "operation_id": operation_id,
        "module": module,
        "instance": instance,
        "kind": kind,
        "ts_ms": 1,
        "source_seq": source_seq,
        "status": if kind == "observation.gap" { "gap" } else { "ok" },
        "data": data,
    }))
    .unwrap()
}

fn unknown_gap_wire_fact(producer: &str, from_seq: u64, to_seq: u64) -> Fact {
    reconciliation_wire_fact(
        producer,
        "observation",
        "recorder",
        1,
        "observation-gap-unknown",
        "observation.gap",
        serde_json::json!({
            "source_module": "ack-reconcile",
            "source_instance": "runtime-A",
            "from_seq": from_seq,
            "to_seq": to_seq,
            "missing_count": to_seq - from_seq + 1,
            "reason": "simulated ambiguous publish",
            "delivery": "unknown",
        }),
    )
}

#[test]
fn unresolved_delivery_is_explicit_unknown_when_history_may_be_pruned() {
    let observation = Observation::with_store(
        Box::new(MemoryFactStore::new()),
        ObservationConfig {
            retention: Some(fasthi_loop::observability::Retention {
                max_age_ms: u64::MAX,
                keep_errors_and_gaps: true,
            }),
            ..ObservationConfig::default()
        },
    )
    .unwrap();
    let producer = "producer-unknown";
    let gap = unknown_gap_wire_fact(producer, 1, 1);
    let later = reconciliation_wire_fact(
        producer,
        "ack-reconcile",
        "runtime-A",
        2,
        "op-2",
        "test.fact",
        serde_json::json!({"message": "later"}),
    );
    observation
        .ingest(TransportBatch::new(producer, vec![gap, later]))
        .unwrap();

    let unknown = observation
        .query(
            &FactQuery::new()
                .kind("observation.delivery_unknown")
                .limit(10),
        )
        .unwrap()
        .facts;
    assert_eq!(unknown.len(), 1);
    assert_eq!(unknown[0].status, "unknown");
    assert_eq!(unknown[0].data["delivery"], "unknown");
    assert_eq!(unknown[0].data["from_seq"], 1);
    assert!(observation
        .query(&FactQuery::new().kind("observation.gap").limit(10))
        .unwrap()
        .facts
        .is_empty());
}

#[test]
fn receiver_gap_reconciliation_keeps_only_unpersisted_holes() {
    let observation = Observation::with_store(
        Box::new(MemoryFactStore::new()),
        ObservationConfig::default(),
    )
    .unwrap();
    let producer = "producer-partial";
    let facts = [1, 3]
        .into_iter()
        .map(|seq| {
            reconciliation_wire_fact(
                producer,
                "ack-reconcile",
                "runtime-A",
                seq,
                &format!("op-{seq}"),
                "test.fact",
                serde_json::json!({"message": "persisted"}),
            )
        })
        .collect();
    observation
        .ingest(TransportBatch::new(producer, facts))
        .unwrap();
    let mut gap = unknown_gap_wire_fact(producer, 1, 3);
    gap.source_seq = 90;
    let later = reconciliation_wire_fact(
        producer,
        "ack-reconcile",
        "runtime-A",
        4,
        "op-4",
        "test.fact",
        serde_json::json!({"message": "later"}),
    );
    observation
        .ingest(TransportBatch::new(producer, vec![gap, later]))
        .unwrap();

    let gaps = observation
        .query(&FactQuery::new().kind("observation.gap").limit(10))
        .unwrap()
        .facts;
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].data["from_seq"], 2);
    assert_eq!(gaps[0].data["to_seq"], 2);
    assert_eq!(gaps[0].data["missing_count"], 1);
    assert_eq!(gaps[0].data["delivery"], "confirmed_missing");
}

#[test]
fn lost_ack_without_retry_does_not_create_a_false_gap() {
    let temp = TempDir::new("tcp-lost-ack");
    let mut observer = spawn_observer(temp.path(), None);
    let addr = observer.addr.clone();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let writer = LoseAckOnce {
        inner: TcpFactTransport::new(&addr),
        sent: sent.clone(),
        lose_next: true,
    };
    let observation = Observation::with_transport(
        Box::new(writer),
        Some(Box::new(TcpFactTransport::new(&addr))),
        ObservationConfig {
            transport_attempts: 1,
            transport_retry_delay_ms: 0,
            ..ObservationConfig::default()
        },
    )
    .unwrap();
    let source = observation.source("ack-reconcile", "runtime-A");

    source.emit(FactEventExt::fact("durable-but-ack-lost"));
    observation.flush().unwrap();
    source.emit(FactEventExt::fact("second"));
    observation.flush().unwrap();
    let health = observation.health();
    assert_eq!(health.write_failures, 1);
    assert_eq!(health.dropped_facts, 0, "ack 丢失不等于确定丢弃");

    let facts = remote_query(&addr, "ack-reconcile");
    assert_eq!(
        facts
            .iter()
            .map(|fact| (fact.source_seq, fact.data["message"].as_str().unwrap()))
            .collect::<Vec<_>>(),
        vec![(1, "durable-but-ack-lost"), (2, "second")]
    );
    let gaps = {
        let mut transport = TcpFactTransport::new(&addr);
        transport
            .query(&FactQuery::new().kind("observation.gap").limit(100))
            .unwrap()
            .facts
    };
    assert!(
        gaps.iter().all(|fact| {
            fact.data
                .get("source_module")
                .and_then(|value| value.as_str())
                != Some("ack-reconcile")
        }),
        "已持久化的 seq 1 不得被报告为缺口：{gaps:?}"
    );

    drop(observation);
    observer.stop();
}

#[test]
fn ambiguous_publish_retry_and_observer_restart_do_not_duplicate_facts() {
    let temp = TempDir::new("tcp-idempotent");
    let mut observer = spawn_observer(temp.path(), None);
    let addr = observer.addr.clone();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let writer = LoseAckOnce {
        inner: TcpFactTransport::new(&addr),
        sent: sent.clone(),
        lose_next: true,
    };
    let observation = Observation::with_transport(
        Box::new(writer),
        Some(Box::new(TcpFactTransport::new(&addr))),
        ObservationConfig {
            transport_attempts: 3,
            transport_retry_delay_ms: 10,
            ..ObservationConfig::default()
        },
    )
    .unwrap();
    observation
        .source("idempotent", "runtime-A")
        .emit(FactEventExt::fact("once"));
    observation.flush().unwrap();
    assert_eq!(remote_query(&addr, "idempotent").len(), 1);
    let batches = sent.lock().unwrap().clone();
    assert_eq!(batches.len(), 2, "ack 丢失后应重试同一批次");
    assert_eq!(batches[0], batches[1]);
    let batch = batches[0].clone();
    drop(observation);

    observer.stop();
    let mut observer = spawn_observer(temp.path(), Some(&addr));
    let ack = TcpFactTransport::new(&addr).publish_batch(&batch).unwrap();
    assert_eq!(ack.accepted, 0);
    assert_eq!(ack.duplicates, 1);
    assert_eq!(remote_query(&addr, "idempotent").len(), 1);
    observer.stop();
}

#[cfg(feature = "task-runtime")]
#[tokio::test]
async fn observed_task_store_and_executor_record_lifecycle_without_task_bodies() {
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::rc::Rc;

    use fasthi_loop::observability::{ObservedTaskExecutor, ObservedTaskStore};
    use fasthi_loop::task_store::{StoreError, TaskSnapshot, TaskStore, TaskTx};
    use fasthi_loop::{
        drain_ready, TaskExecution, TaskExecutor, TaskOutcome, TaskProgress, TaskRecord, TaskTable,
    };

    #[derive(Default, Clone)]
    struct Rows(Rc<RefCell<BTreeMap<String, TaskRecord>>>);

    impl TaskTx for Rows {
        fn task_record(&mut self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
            Ok(self.0.borrow().get(id).cloned())
        }
        fn put_task(&mut self, record: TaskRecord) -> Result<(), StoreError> {
            self.0.borrow_mut().insert(record.id.clone(), record);
            Ok(())
        }
    }

    impl TaskStore for Rows {
        fn task_snapshot(&self) -> Result<TaskSnapshot, StoreError> {
            Ok(TaskSnapshot {
                tasks: self.0.borrow().values().cloned().collect(),
            })
        }
        fn commit_tasks<R>(
            &mut self,
            work: impl FnOnce(&mut dyn TaskTx) -> Result<R, StoreError>,
        ) -> Result<R, StoreError> {
            let mut tx = Rows(self.0.clone());
            work(&mut tx)
        }
    }

    struct Job;

    impl TaskExecutor for Job {
        async fn execute(
            &mut self,
            _task: TaskRecord,
            _progress: &mut TaskProgress<'_>,
        ) -> TaskExecution {
            TaskExecution::Complete(TaskOutcome::Completed {
                result: serde_json::json!("TASK_RESULT_BODY_MUST_NOT_BE_RECORDED"),
            })
        }
    }

    let obs = observation();
    let mut store = ObservedTaskStore::new(Rows::default(), &obs);
    let mut pending = TaskRecord::pending("observed-job");
    pending.input = serde_json::json!("TASK_INPUT_BODY_MUST_NOT_BE_RECORDED");
    pending.checkpoint = Some(serde_json::json!("TASK_CHECKPOINT_MUST_NOT_BE_RECORDED"));
    store.commit_tasks(|tx| tx.put_task(pending)).unwrap();
    let mut table = TaskTable::open(&mut store).unwrap();
    table.register_task("task", 1);
    let mut executor = ObservedTaskExecutor::new(Job, &obs);
    let report = drain_ready(
        &mut table,
        &mut store,
        &mut executor,
        &fasthi_loop::FakeClock::new(1),
    )
    .await
    .unwrap();
    assert_eq!(report.receipts, 1);

    let facts = all_facts(&obs);
    assert!(facts
        .iter()
        .any(|fact| fact.kind == "task.invocation.started"));
    let ended = facts
        .iter()
        .find(|fact| fact.kind == "task.invocation.ended")
        .unwrap();
    assert_eq!(ended.status, "completed");
    assert!(facts
        .iter()
        .any(|fact| fact.kind == "task.record.committed"));
    let serialized = serde_json::to_string(&facts).unwrap();
    for forbidden in [
        "TASK_INPUT_BODY_MUST_NOT_BE_RECORDED",
        "TASK_CHECKPOINT_MUST_NOT_BE_RECORDED",
        "TASK_RESULT_BODY_MUST_NOT_BE_RECORDED",
    ] {
        assert!(
            !serialized.contains(forbidden),
            "任务观察记录包含正文：{forbidden}"
        );
    }
}
