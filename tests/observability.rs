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
    Fact, FactQuery, FactStore, JsonlFactStore, MemoryFactStore, Observation, ObservationConfig,
    SubscriptionItem,
};
use fasthi_loop::session_state::Session;
use fasthi_loop::{Agent, CancelToken, RunOutcome, ToolExecutionMode};
use futures_util::{stream, StreamExt};
use memory_session::MemorySession;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "fasti-observability-{name}-{}-{}",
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
            "ARGUMENTS_MUST_NOT_BE_RECORDED",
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
