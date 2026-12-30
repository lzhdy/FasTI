use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use execution_handover::{
    FileHandoverStore, HandoverController, HandoverPlan, HandoverPolicy, HandoverState,
    HandoverStore, RollbackPlan,
};
use fasthi_loop::authority_contracts::{
    Authorization, Change, Decision, DecisionPort, DecisionRecord, DecisionService, ExecutionReport,
    Principal, Proposal, Receipt, References, Status, Target,
};
use fasthi_loop::decision_authority::{Authority, SqliteDecisionStore};
use fasthi_loop::execution_authority::Capability;
use fasthi_loop::observability::{
    Fact, FactQuery, FactQueryTransport, Observation, ObservationConfig, TcpFactTransport,
};
use fasthi_loop::tool_management::{
    Executors, Growth, JsonToolStore, QuickJs, ToolCatalog, ToolDefinition, ToolStore,
};
use fasthi_loop::{
    Agent, CancelToken, DoneReason, Model, ModelError, ModelEvent, ModelRequest, ModelStream, Msg,
    RunOutcome, ToolCall,
};
use futures_util::stream;
use serde_json::{json, Value};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "execution-handover-{name}-{}-{now}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        Self(directory)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct ObserverProcess {
    child: Child,
    addr: String,
}

impl ObserverProcess {
    fn spawn(directory: &Path) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_observer"));
        command
            .arg("serve")
            .arg("--dir")
            .arg(directory)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut child = command.spawn().expect("启动观察进程失败");
        let stdout = child.stdout.take().expect("观察进程 stdout");
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            use std::io::BufRead;
            let mut line = String::new();
            let result = std::io::BufReader::new(stdout).read_line(&mut line);
            let _ = sender.send((result, line));
        });
        let (result, line) = receiver
            .recv_timeout(Duration::from_secs(10))
            .expect("等待观察进程监听地址");
        result.unwrap();
        let addr = line
            .trim()
            .strip_prefix("handover-observer listening ")
            .unwrap_or_else(|| panic!("意外观察启动输出：{line:?}"))
            .to_string();
        Self { child, addr }
    }
}

impl Drop for ObserverProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn connect_observation(addr: &str) -> Observation {
    Observation::connect(
        addr,
        ObservationConfig {
            transport_attempts: 3,
            transport_retry_delay_ms: 20,
            ..ObservationConfig::default()
        },
    )
    .unwrap()
}

fn remote_facts(addr: &str, module: &str) -> Vec<Fact> {
    let mut transport = TcpFactTransport::new(addr);
    transport
        .query(&FactQuery::new().module(module).limit(1000))
        .unwrap()
        .facts
}

fn wait_fact<F>(addr: &str, module: &str, predicate: F) -> Fact
where
    F: Fn(&Fact) -> bool,
{
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if let Some(fact) = remote_facts(addr, module)
            .into_iter()
            .find(|fact| predicate(fact))
        {
            return fact;
        }
        assert!(Instant::now() < deadline, "等待 {module} 事实超时");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn authority(directory: &Path) -> Arc<Authority> {
    let store = SqliteDecisionStore::open(directory.join("decisions.sqlite")).unwrap();
    Arc::new(Authority::new(
        store,
        HandoverPolicy {
            allowed_rollback: vec!["v1".into()],
        },
        Duration::from_secs(60),
    ))
}

fn programs(v2: PathBuf) -> BTreeMap<String, PathBuf> {
    let mut programs = BTreeMap::new();
    programs.insert(
        "v1".into(),
        PathBuf::from(env!("CARGO_BIN_EXE_worker_v1")),
    );
    programs.insert("v2".into(), v2);
    programs
}

fn decide_grant(decisions: &Authority, proposal: Proposal) -> (String, Authorization) {
    let decision = DecisionService::decide(decisions, proposal).unwrap();
    assert_eq!(
        decision.record.status,
        Status::Ready,
        "{}",
        decision.record.evaluation.reason
    );
    let id = decision.record.id.clone();
    (id, decision.authorization.expect("提案应获批"))
}

fn definition(factor: u64) -> ToolDefinition {
    ToolDefinition {
        name: "scale".into(),
        description: format!("乘以 {factor}"),
        input_schema: json!({"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}),
        executor: "quickjs".into(),
        implementation: json!({"source":format!("({{n}}) => n * {factor}")}),
    }
}

fn executors() -> Executors {
    let mut executors = Executors::default();
    executors.register("quickjs", QuickJs);
    executors
}

fn prepare_growth(directory: &Path) -> Growth {
    let saved = JsonToolStore(directory.join("tools.json"));
    saved.save(&definition(2)).unwrap();
    let mut growth = Growth::new(executors());
    growth
        .restore(Box::new(JsonToolStore(saved.0.clone())))
        .unwrap();
    growth
}

fn tool_change(version: u64, factor: u64) -> Change {
    Change {
        scope: "handover-session".into(),
        operation: "update_tool".into(),
        target: Target {
            kind: "tool".into(),
            id: "scale".into(),
            version: Some(version),
        },
        payload: serde_json::to_value(definition(factor)).unwrap(),
    }
}

fn tool_grant(decisions: &Authority, version: u64, factor: u64) -> (String, Authorization) {
    let proposal = Proposal {
        proposer: Principal::new("model", "agent-model"),
        change: tool_change(version, factor),
        references: References {
            call_id: Some(format!("update-{factor}")),
            ..References::default()
        },
    };
    decide_grant(decisions, proposal)
}

fn pid_exists(pid: u32) -> bool {
    Path::new("/proc").join(pid.to_string()).exists()
}

fn wait_pid_gone(pid: u32) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while pid_exists(pid) {
        assert!(Instant::now() < deadline, "进程 {pid} 未退出");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[derive(Clone)]
struct BlockGate {
    entered: Arc<(Mutex<bool>, Condvar)>,
    release: Arc<(Mutex<bool>, Condvar)>,
}

impl BlockGate {
    fn new() -> Self {
        Self {
            entered: Arc::new((Mutex::new(false), Condvar::new())),
            release: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    fn signal_entered(&self) {
        let (lock, condvar) = &*self.entered;
        *lock.lock().unwrap() = true;
        condvar.notify_all();
    }

    fn wait_entered(&self) {
        let (lock, condvar) = &*self.entered;
        let mut entered = lock.lock().unwrap();
        while !*entered {
            entered = condvar.wait(entered).unwrap();
        }
    }

    fn wait_release(&self) {
        let (lock, condvar) = &*self.release;
        let mut released = lock.lock().unwrap();
        while !*released {
            released = condvar.wait(released).unwrap();
        }
    }

    fn release(&self) {
        let (lock, condvar) = &*self.release;
        *lock.lock().unwrap() = true;
        condvar.notify_all();
    }
}

struct CountingCapability {
    actual: Change,
    applies: Arc<AtomicUsize>,
    gate: Option<BlockGate>,
}

impl Capability for CountingCapability {
    fn supports(&self, change: &Change) -> bool {
        change == &self.actual
    }

    fn current(&self, _: &Change) -> Result<Change, String> {
        Ok(self.actual.clone())
    }

    fn apply(&self, change: &Change, acceptance: &Value) -> Result<(), String> {
        assert_eq!(change, &self.actual);
        assert_eq!(acceptance, &json!({"status": "applied"}));
        if let Some(gate) = &self.gate {
            gate.signal_entered();
            gate.wait_release();
        }
        self.applies.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

struct ToolUpdateCapability {
    catalog: ToolCatalog,
    definition: ToolDefinition,
    actual: Change,
    applies: Arc<AtomicUsize>,
    gate: Option<BlockGate>,
}

impl Capability for ToolUpdateCapability {
    fn supports(&self, change: &Change) -> bool {
        change == &self.actual
    }

    fn current(&self, _: &Change) -> Result<Change, String> {
        Ok(self.actual.clone())
    }

    fn apply(&self, change: &Change, acceptance: &Value) -> Result<(), String> {
        assert_eq!(change, &self.actual);
        assert_eq!(acceptance, &json!({"status": "applied"}));
        if let Some(gate) = &self.gate {
            gate.signal_entered();
            gate.wait_release();
        }
        self.catalog.update(self.definition.clone())?;
        self.applies.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

struct FailingStore {
    inner: FileHandoverStore,
    fail: AtomicBool,
}

impl HandoverStore for FailingStore {
    fn load(&self) -> Result<HandoverState, String> {
        self.inner.load()
    }

    fn load_existing(&self) -> Result<Option<HandoverState>, String> {
        self.inner.load_existing()
    }

    fn initialize(&self, state: &HandoverState) -> Result<(), String> {
        self.inner.initialize(state)
    }

    fn save(&self, state: &HandoverState) -> Result<(), String> {
        if self.fail.load(Ordering::Acquire) {
            Err("注入交接记录写入失败".into())
        } else {
            self.inner.save(state)
        }
    }
}

struct LoseConsumeAck<'a> {
    decisions: &'a Authority,
    controller: &'a HandoverController,
}

impl DecisionPort for LoseConsumeAck<'_> {
    fn consume(&self, grant: &Authorization, actual: &Change) -> Result<Receipt, String> {
        let _ = DecisionPort::consume(self.decisions, grant, actual)?;
        let _ = self.controller.kill_active_worker();
        Err("模拟消费确认丢失".into())
    }

    fn report(&self, report: ExecutionReport) -> Result<(), String> {
        DecisionPort::report(self.decisions, report)
    }
}

impl DecisionService for LoseConsumeAck<'_> {
    fn decide(&self, proposal: Proposal) -> Result<Decision, String> {
        DecisionService::decide(self.decisions, proposal)
    }

    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String> {
        DecisionService::get(self.decisions, id)
    }

    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String> {
        DecisionService::recent(self.decisions, limit)
    }
}

struct ScaleModel {
    description: &'static str,
    expected: &'static str,
    step: Cell<usize>,
}

impl Model for ScaleModel {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let step = self.step.get();
        self.step.set(step + 1);
        let scale = request
            .tools
            .iter()
            .find(|tool| tool.name == "scale")
            .expect("缺少预置工具 scale");
        assert_eq!(scale.description, self.description);
        let mut events = vec![ModelEvent::Start];
        let reason = match step {
            0 => {
                let call = ToolCall {
                    id: "scale-call".into(),
                    name: "scale".into(),
                    arguments: r#"{"n":8}"#.into(),
                    thought_signature: None,
                };
                events.push(ModelEvent::ToolCallStart {
                    index: 0,
                    id: Some(call.id.clone()),
                    name: Some(call.name.clone()),
                });
                events.push(ModelEvent::ToolCallEnd { index: 0, call });
                DoneReason::ToolUse
            }
            1 => {
                let content = request
                    .messages
                    .iter()
                    .find_map(|message| match message {
                        Msg::Tool {
                            call_id,
                            content,
                            is_error,
                        } if call_id == "scale-call" => {
                            assert!(!*is_error, "{content}");
                            Some(content.clone())
                        }
                        _ => None,
                    })
                    .expect("缺少工具结果回灌");
                assert_eq!(content, self.expected);
                events.push(ModelEvent::TextEnd {
                    index: 0,
                    content: "完成".into(),
                });
                DoneReason::Stop
            }
            _ => panic!("多余的模型请求"),
        };
        events.push(ModelEvent::Done {
            reason,
            usage: None,
            replay: vec![],
        });
        Ok(Box::pin(stream::iter(events)))
    }
}

async fn run_scale_agent(
    growth: &Growth,
    description: &'static str,
    expected: &'static str,
) -> RunOutcome {
    let mut agent = Agent::new(Box::new(ScaleModel {
        description,
        expected,
        step: Cell::new(0),
    }))
    .tools(growth.registry());
    agent.run("调用预置工具").await
}

fn handover_plan() -> HandoverPlan {
    HandoverPlan {
        from_version: "v1".into(),
        to_version: "v2".into(),
        from_generation: 1,
        rollback_scope: vec!["v1".into()],
    }
}

fn assert_no_credentials(addr: &str) {
    for module in ["handover", "execution"] {
        for fact in remote_facts(addr, module) {
            let serialized = fact.json_value().to_string();
            assert!(!serialized.contains("\"token\""), "{serialized}");
            assert!(!serialized.contains("\"authorization\""), "{serialized}");
            assert!(!serialized.contains("\"receipt\""), "{serialized}");
        }
    }
}

#[tokio::test]
async fn normal_handover_previews_drains_switches_and_rejects_stale() {
    let scratch = Scratch::new("normal");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    let state_path = scratch.0.join("state.json");
    let controller = Arc::new(
        HandoverController::start(
            Arc::new(FileHandoverStore::new(&state_path)),
            programs(PathBuf::from(env!("CARGO_BIN_EXE_worker_v2"))),
            "v1",
            connect_observation(&observer.addr),
            Some(observer.addr.clone()),
        )
        .unwrap(),
    );
    let v1_handle = controller.active();
    let growth = prepare_growth(&scratch.0);
    let catalog = growth.catalog();
    assert_eq!(
        run_scale_agent(&growth, "乘以 2", "16").await,
        RunOutcome::Completed
    );

    let (v1_id, v1_grant) = tool_grant(&decisions, 1, 3);
    let v1_applies = Arc::new(AtomicUsize::new(0));
    let gate = BlockGate::new();
    let v1_capability = ToolUpdateCapability {
        catalog: catalog.clone(),
        definition: definition(3),
        actual: v1_grant.change.clone(),
        applies: v1_applies.clone(),
        gate: Some(gate.clone()),
    };
    let (handover_id, handover_grant) =
        decide_grant(&decisions, controller.handover_proposal(handover_plan()));

    let handover_controller = controller.clone();
    let handover_decisions = decisions.clone();
    let handover_gate = gate.clone();
    let thread_handover_grant = handover_grant.clone();
    let handover_thread = std::thread::spawn(move || {
        handover_gate.wait_entered();
        handover_controller
            .execute_control(&thread_handover_grant, handover_decisions.as_ref())
            .unwrap()
    });

    let (probe_id, probe_grant) = tool_grant(&decisions, 1, 9);
    let probe_applies = Arc::new(AtomicUsize::new(0));
    let probe_capability = CountingCapability {
        actual: probe_grant.change.clone(),
        applies: probe_applies.clone(),
        gate: None,
    };
    let probe_controller = controller.clone();
    let probe_decisions = decisions.clone();
    let probe_handle = v1_handle.clone();
    let probe_gate = gate.clone();
    let probe_thread = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(8);
        while !probe_controller.is_paused() {
            assert!(Instant::now() < deadline, "等待交接暂停超时");
            std::thread::sleep(Duration::from_millis(5));
        }
        let error = probe_controller
            .execute_change(
                &probe_handle,
                &probe_grant,
                probe_decisions.as_ref(),
                &probe_capability,
            )
            .unwrap_err();
        assert!(error.contains("暂停"), "{error}");
        assert_eq!(
            probe_decisions
                .get(&probe_id)
                .unwrap()
                .unwrap()
                .status,
            Status::Ready
        );
        assert_eq!(probe_applies.load(Ordering::Relaxed), 0);
        probe_gate.release();
    });

    let v1_outcome = controller
        .execute_change(&v1_handle, &v1_grant, decisions.as_ref(), &v1_capability)
        .unwrap();
    probe_thread.join().unwrap();
    let handover_outcome = handover_thread.join().unwrap();
    assert!(v1_outcome.result.is_ok());
    assert!(v1_outcome.record_error.is_none());
    assert!(handover_outcome.result.is_ok());
    assert_eq!(v1_applies.load(Ordering::Relaxed), 1);
    assert_eq!(catalog.get("scale").unwrap().version, Some(2));
    assert_eq!(catalog.definition("scale").unwrap().description, "乘以 3");
    assert_eq!(
        decisions.get(&v1_id).unwrap().unwrap().status,
        Status::Succeeded
    );

    let state = controller.state();
    assert_eq!(state.generation, 2);
    assert_eq!(state.active_version, "v2");
    assert_eq!(state.previous_version.as_deref(), Some("v1"));
    assert_eq!(state.rollback_scope, vec!["v1".to_string()]);
    assert_eq!(state.handover_decision_id.as_deref(), Some(handover_id.as_str()));
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let v2_handle = controller.active();
    assert_eq!(v2_handle.version, "v2");
    assert_eq!(v2_handle.generation, 2);
    assert_ne!(v2_handle.pid, v1_handle.pid);
    assert!(controller.active_alive());
    assert!(pid_exists(v1_handle.pid), "旧 V1 进程应仍存活以验证入口拒绝");

    let (stale_id, stale_grant) = tool_grant(&decisions, 2, 4);
    let stale_applies = Arc::new(AtomicUsize::new(0));
    let stale_capability = ToolUpdateCapability {
        catalog: catalog.clone(),
        definition: definition(4),
        actual: stale_grant.change.clone(),
        applies: stale_applies.clone(),
        gate: None,
    };
    let stale_error = controller
        .execute_change(&v1_handle, &stale_grant, decisions.as_ref(), &stale_capability)
        .unwrap_err();
    assert!(stale_error.contains("失效"), "{stale_error}");
    assert_eq!(stale_applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&stale_id).unwrap().unwrap().status,
        Status::Ready
    );
    assert_eq!(catalog.get("scale").unwrap().version, Some(2));
    assert_eq!(catalog.definition("scale").unwrap().description, "乘以 3");

    let v2_outcome = controller
        .execute_change(&v2_handle, &stale_grant, decisions.as_ref(), &stale_capability)
        .unwrap();
    v2_outcome.result.unwrap();
    assert_eq!(stale_applies.load(Ordering::Relaxed), 1);
    assert_eq!(catalog.get("scale").unwrap().version, Some(3));
    assert_eq!(catalog.definition("scale").unwrap().description, "乘以 4");
    assert_eq!(
        decisions.get(&stale_id).unwrap().unwrap().status,
        Status::Succeeded
    );

    let repeated = controller
        .execute_change(&v2_handle, &stale_grant, decisions.as_ref(), &stale_capability)
        .unwrap_err();
    assert!(repeated.contains("已消费"), "{repeated}");
    assert_eq!(stale_applies.load(Ordering::Relaxed), 1);
    assert_eq!(catalog.get("scale").unwrap().version, Some(3));
    assert_eq!(
        decisions.get(&stale_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let repeated_control = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap_err();
    assert!(!repeated_control.is_empty());
    assert_eq!(controller.state(), state);
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert_eq!(
        run_scale_agent(&growth, "乘以 4", "32").await,
        RunOutcome::Completed
    );

    controller.flush_observation().unwrap();
    for kind in [
        "handover.started",
        "handover.worker_ready",
        "handover.paused",
        "handover.drained",
        "handover.persisted",
        "handover.switched",
        "handover.completed",
    ] {
        let fact = wait_fact(&observer.addr, "handover", |fact| {
            fact.operation_id == handover_id && fact.kind == kind
        });
        let expected = if kind == "handover.started" {
            "started"
        } else {
            "ok"
        };
        assert_eq!(fact.status, expected, "{kind}");
    }
    let completed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.completed"
    });
    assert_eq!(completed.data["generation"], json!(2));
    assert_eq!(completed.data["to_version"], json!("v2"));
    assert_eq!(completed.data["rollback_scope"], json!(["v1"]));
    let stale_fact = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == stale_id && fact.kind == "handover.stale_rejected"
    });
    assert_eq!(stale_fact.status, "error");
    assert_eq!(stale_fact.data["instance_version"], json!("v1"));
    assert_eq!(stale_fact.data["active_version"], json!("v2"));

    let v1_apply = wait_fact(&observer.addr, "execution", |fact| {
        fact.operation_id == v1_id && fact.kind == "execution.apply"
    });
    assert_eq!(v1_apply.status, "ok");
    assert_eq!(v1_apply.session_id, Some(format!("executor-v1-{}", v1_handle.pid)));
    let v2_apply = wait_fact(&observer.addr, "execution", |fact| {
        fact.operation_id == stale_id && fact.kind == "execution.apply"
    });
    assert_eq!(v2_apply.status, "ok");
    assert_eq!(v2_apply.session_id, Some(format!("executor-v2-{}", v2_handle.pid)));
    let handover_apply = wait_fact(&observer.addr, "execution", |fact| {
        fact.operation_id == handover_id && fact.kind == "execution.apply"
    });
    assert_eq!(handover_apply.status, "ok");
    let execution_facts = remote_facts(&observer.addr, "execution");
    for id in [&v1_id, &stale_id] {
        assert_eq!(
            execution_facts
                .iter()
                .filter(|fact| fact.operation_id == *id && fact.kind == "execution.apply")
                .count(),
            1
        );
    }
    assert_no_credentials(&observer.addr);
}

#[test]
fn v2_startup_failure_keeps_v1_active_and_consumes_grant_once() {
    let scratch = Scratch::new("startup");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(PathBuf::from(env!("CARGO_BIN_EXE_worker_bad"))),
        "v1",
        connect_observation(&observer.addr),
        Some(observer.addr.clone()),
    )
    .unwrap();
    let growth = prepare_growth(&scratch.0);
    let catalog = growth.catalog();
    let (handover_id, handover_grant) =
        decide_grant(&decisions, controller.handover_proposal(handover_plan()));
    let outcome = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap();
    let error = outcome.result.unwrap_err();
    assert!(error.contains("启动失败"), "{error}");
    assert!(outcome.record_error.is_none());
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Failed
    );
    let state = controller.state();
    assert_eq!(state.generation, 1);
    assert_eq!(state.active_version, "v1");
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert!(!controller.is_paused());
    assert!(controller.active_alive());

    let (change_id, change_grant) = tool_grant(&decisions, 1, 3);
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = ToolUpdateCapability {
        catalog: catalog.clone(),
        definition: definition(3),
        actual: change_grant.change.clone(),
        applies: applies.clone(),
        gate: None,
    };
    let outcome = controller
        .execute_change(
            &controller.active(),
            &change_grant,
            decisions.as_ref(),
            &capability,
        )
        .unwrap();
    outcome.result.unwrap();
    assert_eq!(applies.load(Ordering::Relaxed), 1);
    assert_eq!(catalog.get("scale").unwrap().version, Some(2));
    assert_eq!(
        decisions.get(&change_id).unwrap().unwrap().status,
        Status::Succeeded
    );

    let repeated = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap_err();
    assert!(repeated.contains("已消费"), "{repeated}");
    assert_eq!(controller.state(), state);

    controller.flush_observation().unwrap();
    let failed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.failed"
    });
    assert_eq!(failed.status, "error");
    assert_eq!(failed.data["stage"], json!("start"));
    let handover_facts = remote_facts(&observer.addr, "handover");
    assert!(!handover_facts
        .iter()
        .any(|fact| fact.operation_id == handover_id && fact.kind == "handover.paused"));
    assert!(!handover_facts
        .iter()
        .any(|fact| fact.operation_id == handover_id && fact.kind == "handover.completed"));
    assert_no_credentials(&observer.addr);
}

#[test]
fn record_write_failure_keeps_old_generation_and_instance() {
    let scratch = Scratch::new("persist");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    let state_path = scratch.0.join("state.json");
    let store = Arc::new(FailingStore {
        inner: FileHandoverStore::new(&state_path),
        fail: AtomicBool::new(false),
    });
    let controller = HandoverController::start(
        store.clone(),
        programs(PathBuf::from(env!("CARGO_BIN_EXE_worker_v2"))),
        "v1",
        connect_observation(&observer.addr),
        Some(observer.addr.clone()),
    )
    .unwrap();
    store.fail.store(true, Ordering::Release);
    let growth = prepare_growth(&scratch.0);
    let catalog = growth.catalog();
    let (handover_id, handover_grant) =
        decide_grant(&decisions, controller.handover_proposal(handover_plan()));
    let outcome = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap();
    let error = outcome.result.unwrap_err();
    assert!(error.contains("交接记录写入失败"), "{error}");
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Failed
    );
    let state = controller.state();
    assert_eq!(state.generation, 1);
    assert_eq!(state.active_version, "v1");
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert!(!controller.is_paused());
    assert!(controller.active_alive());

    let (change_id, change_grant) = tool_grant(&decisions, 1, 3);
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = ToolUpdateCapability {
        catalog: catalog.clone(),
        definition: definition(3),
        actual: change_grant.change.clone(),
        applies: applies.clone(),
        gate: None,
    };
    let outcome = controller
        .execute_change(
            &controller.active(),
            &change_grant,
            decisions.as_ref(),
            &capability,
        )
        .unwrap();
    outcome.result.unwrap();
    assert_eq!(applies.load(Ordering::Relaxed), 1);
    assert_eq!(
        decisions.get(&change_id).unwrap().unwrap().status,
        Status::Succeeded
    );

    controller.flush_observation().unwrap();
    let ready = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.worker_ready"
    });
    let v2_pid = ready.data["pid"].as_u64().unwrap() as u32;
    wait_pid_gone(v2_pid);
    let failed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.failed"
    });
    assert_eq!(failed.status, "error");
    assert_eq!(failed.data["stage"], json!("persist"));
    assert_eq!(failed.data["error"], json!("交接记录写入失败"));
    let handover_facts = remote_facts(&observer.addr, "handover");
    assert!(!handover_facts
        .iter()
        .any(|fact| fact.operation_id == handover_id && fact.kind == "handover.completed"));

    let repeated = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap_err();
    assert!(repeated.contains("已消费"), "{repeated}");
    assert_eq!(controller.state(), state);
    assert_no_credentials(&observer.addr);
}

#[tokio::test]
async fn v1_unknown_result_blocks_handover_without_replay() {
    let scratch = Scratch::new("unknown");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(PathBuf::from(env!("CARGO_BIN_EXE_worker_v2"))),
        "v1",
        connect_observation(&observer.addr),
        Some(observer.addr.clone()),
    )
    .unwrap();
    let growth = prepare_growth(&scratch.0);
    let v1_handle = controller.active();

    let (unknown_id, unknown_grant) = tool_grant(&decisions, 1, 3);
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
        actual: unknown_grant.change.clone(),
        applies: applies.clone(),
        gate: None,
    };
    let lossy = LoseConsumeAck {
        decisions: decisions.as_ref(),
        controller: &controller,
    };
    let error = controller
        .execute_change(&v1_handle, &unknown_grant, &lossy, &capability)
        .unwrap_err();
    assert!(!error.is_empty());
    assert_eq!(applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&unknown_id).unwrap().unwrap().status,
        Status::Consumed
    );
    assert!(v1_handle.is_paused());

    controller.flush_observation().unwrap();
    let unknown_fact = wait_fact(&observer.addr, "execution", |fact| {
        fact.operation_id == unknown_id && fact.kind == "execution.unknown"
    });
    assert_eq!(unknown_fact.status, "unknown");
    assert_eq!(unknown_fact.data["decision_id"], json!(unknown_id));
    assert!(remote_facts(&observer.addr, "execution")
        .iter()
        .all(|fact| fact.operation_id != unknown_id || fact.kind != "execution.apply"));

    let (handover_id, handover_grant) =
        decide_grant(&decisions, controller.handover_proposal(handover_plan()));
    let outcome = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap();
    let error = outcome.result.unwrap_err();
    assert!(error.contains("结果未知"), "{error}");
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Failed
    );
    let state = controller.state();
    assert_eq!(state.generation, 1);
    assert_eq!(state.active_version, "v1");
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert!(controller.is_paused(), "结果未知时必须保持暂停");
    assert!(!controller.active_alive());

    let (fresh_id, fresh_grant) = tool_grant(&decisions, 1, 4);
    let fresh_applies = Arc::new(AtomicUsize::new(0));
    let fresh_capability = CountingCapability {
        actual: fresh_grant.change.clone(),
        applies: fresh_applies.clone(),
        gate: None,
    };
    let paused_error = controller
        .execute_change(&v1_handle, &fresh_grant, decisions.as_ref(), &fresh_capability)
        .unwrap_err();
    assert!(paused_error.contains("暂停"), "{paused_error}");
    assert_eq!(fresh_applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&fresh_id).unwrap().unwrap().status,
        Status::Ready
    );
    let replay_error = controller
        .execute_change(&v1_handle, &unknown_grant, decisions.as_ref(), &capability)
        .unwrap_err();
    assert!(replay_error.contains("暂停"), "{replay_error}");
    assert_eq!(applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&unknown_id).unwrap().unwrap().status,
        Status::Consumed
    );
    let repeated = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap_err();
    assert!(repeated.contains("已消费"), "{repeated}");
    assert_eq!(controller.state(), state);

    assert_eq!(
        run_scale_agent(&growth, "乘以 2", "16").await,
        RunOutcome::Completed
    );

    controller.flush_observation().unwrap();
    for kind in ["handover.started", "handover.paused"] {
        let fact = wait_fact(&observer.addr, "handover", |fact| {
            fact.operation_id == handover_id && fact.kind == kind
        });
        assert_eq!(
            fact.status,
            if kind == "handover.started" { "started" } else { "ok" }
        );
    }
    let blocked = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.blocked"
    });
    assert_eq!(blocked.status, "error");
    assert_eq!(blocked.data["stage"], json!("drain"));
    let failed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.failed"
    });
    assert_eq!(failed.status, "error");
    assert_eq!(failed.data["stage"], json!("drain"));
    let ready = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.worker_ready"
    });
    let v2_pid = ready.data["pid"].as_u64().unwrap() as u32;
    wait_pid_gone(v2_pid);
    let handover_facts = remote_facts(&observer.addr, "handover");
    assert_eq!(
        handover_facts
            .iter()
            .filter(|fact| fact.operation_id == handover_id && fact.kind == "handover.worker_ready")
            .count(),
        1
    );
    assert!(!handover_facts
        .iter()
        .any(|fact| fact.operation_id == handover_id && fact.kind == "handover.completed"));
    assert_no_credentials(&observer.addr);
}

#[tokio::test]
async fn v2_crash_after_handover_and_authorized_rollback_uses_new_generation() {
    let scratch = Scratch::new("crash");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(PathBuf::from(env!("CARGO_BIN_EXE_worker_v2"))),
        "v1",
        connect_observation(&observer.addr),
        Some(observer.addr.clone()),
    )
    .unwrap();
    let growth = prepare_growth(&scratch.0);
    let old_v1_handle = controller.active();

    let (handover_id, handover_grant) =
        decide_grant(&decisions, controller.handover_proposal(handover_plan()));
    let outcome = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap();
    outcome.result.unwrap();
    assert_eq!(controller.state().generation, 2);
    assert_eq!(controller.state().active_version, "v2");
    let v2_handle = controller.active();
    assert_eq!(v2_handle.version, "v2");
    assert_eq!(v2_handle.generation, 2);
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Succeeded
    );

    controller.kill_active_worker().unwrap();
    assert!(!controller.active_alive());
    wait_pid_gone(v2_handle.pid);

    let (failed_id, failed_grant) = tool_grant(&decisions, 1, 3);
    let failed_applies = Arc::new(AtomicUsize::new(0));
    let failed_capability = CountingCapability {
        actual: failed_grant.change.clone(),
        applies: failed_applies.clone(),
        gate: None,
    };
    let error = controller
        .execute_change(&v2_handle, &failed_grant, decisions.as_ref(), &failed_capability)
        .unwrap_err();
    assert!(error.contains("执行服务"), "{error}");
    assert!(v2_handle.is_paused());
    assert_eq!(failed_applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&failed_id).unwrap().unwrap().status,
        Status::Ready
    );
    let crashed_state = controller.state();
    assert_eq!(crashed_state.generation, 2);
    assert_eq!(crashed_state.active_version, "v2");
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), crashed_state);

    controller.flush_observation().unwrap();
    let delivery = wait_fact(&observer.addr, "execution", |fact| {
        fact.operation_id == failed_id && fact.kind == "execution.delivery"
    });
    assert_eq!(delivery.status, "not_executed");
    assert_eq!(
        delivery.error.as_ref().map(|error| error.message.as_str()),
        Some("执行服务连接或交付失败，未实施变更")
    );
    assert!(remote_facts(&observer.addr, "execution")
        .iter()
        .all(|fact| fact.operation_id != failed_id || fact.kind != "execution.apply"));

    assert_eq!(
        run_scale_agent(&growth, "乘以 2", "16").await,
        RunOutcome::Completed
    );

    let unauthorized_rollback = RollbackPlan {
        from_version: "v2".into(),
        to_version: "v3".into(),
        from_generation: 2,
        handover_decision_id: handover_id.clone(),
    };
    let denied = DecisionService::decide(
        decisions.as_ref(),
        controller.rollback_proposal(unauthorized_rollback),
    )
    .unwrap();
    assert_eq!(denied.record.status, Status::Denied);
    assert!(denied.authorization.is_none());
    let broad_scope = HandoverPlan {
        from_version: "v1".into(),
        to_version: "v2".into(),
        from_generation: 1,
        rollback_scope: vec!["v1".into(), "v3".into()],
    };
    let broad_denied =
        DecisionService::decide(decisions.as_ref(), controller.handover_proposal(broad_scope))
            .unwrap();
    assert_eq!(broad_denied.record.status, Status::Denied);
    assert!(broad_denied.authorization.is_none());
    assert_eq!(controller.state(), crashed_state);

    let rollback = RollbackPlan {
        from_version: "v2".into(),
        to_version: "v1".into(),
        from_generation: 2,
        handover_decision_id: handover_id.clone(),
    };
    let (rollback_id, rollback_grant) =
        decide_grant(&decisions, controller.rollback_proposal(rollback));
    let outcome = controller
        .execute_control(&rollback_grant, decisions.as_ref())
        .unwrap();
    outcome.result.unwrap();
    assert_eq!(
        decisions.get(&rollback_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let state = controller.state();
    assert_eq!(state.generation, 3);
    assert_eq!(state.active_version, "v1");
    assert_eq!(state.previous_version.as_deref(), Some("v2"));
    assert_eq!(state.handover_decision_id.as_deref(), Some(rollback_id.as_str()));
    assert!(state.rollback_scope.is_empty());
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    let new_v1_handle = controller.active();
    assert_eq!(new_v1_handle.version, "v1");
    assert_eq!(new_v1_handle.generation, 3);
    assert_ne!(new_v1_handle.pid, old_v1_handle.pid);
    assert_ne!(new_v1_handle.pid, v2_handle.pid);
    assert!(controller.active_alive());
    assert!(pid_exists(old_v1_handle.pid), "旧 V1 进程应仍存活以验证入口拒绝");

    let (fresh_id, fresh_grant) = tool_grant(&decisions, 1, 4);
    let fresh_applies = Arc::new(AtomicUsize::new(0));
    let fresh_capability = CountingCapability {
        actual: fresh_grant.change.clone(),
        applies: fresh_applies.clone(),
        gate: None,
    };
    let stale_error = controller
        .execute_change(
            &old_v1_handle,
            &fresh_grant,
            decisions.as_ref(),
            &fresh_capability,
        )
        .unwrap_err();
    assert!(stale_error.contains("失效"), "{stale_error}");
    assert_eq!(fresh_applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&fresh_id).unwrap().unwrap().status,
        Status::Ready
    );
    let outcome = controller
        .execute_change(
            &new_v1_handle,
            &fresh_grant,
            decisions.as_ref(),
            &fresh_capability,
        )
        .unwrap();
    outcome.result.unwrap();
    assert_eq!(fresh_applies.load(Ordering::Relaxed), 1);
    assert_eq!(
        decisions.get(&fresh_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let repeated = controller
        .execute_change(
            &new_v1_handle,
            &fresh_grant,
            decisions.as_ref(),
            &fresh_capability,
        )
        .unwrap_err();
    assert!(repeated.contains("已消费"), "{repeated}");
    assert_eq!(fresh_applies.load(Ordering::Relaxed), 1);
    assert_eq!(
        decisions.get(&failed_id).unwrap().unwrap().status,
        Status::Ready,
        "V2 崩溃前未消费的授权不得自动重放"
    );
    assert!(remote_facts(&observer.addr, "execution")
        .iter()
        .all(|fact| fact.operation_id != failed_id || fact.kind != "execution.apply"));
    assert_eq!(
        run_scale_agent(&growth, "乘以 2", "16").await,
        RunOutcome::Completed
    );

    controller.flush_observation().unwrap();
    for kind in [
        "handover.rollback.started",
        "handover.rollback.worker_ready",
        "handover.rollback.paused",
        "handover.rollback.drained",
        "handover.rollback.persisted",
        "handover.rollback.switched",
        "handover.rollback.completed",
    ] {
        let fact = wait_fact(&observer.addr, "handover", |fact| {
            fact.operation_id == rollback_id && fact.kind == kind
        });
        assert_eq!(
            fact.status,
            if kind.ends_with("started") {
                "started"
            } else {
                "ok"
            },
            "{kind}"
        );
    }
    let completed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == rollback_id && fact.kind == "handover.rollback.completed"
    });
    assert_eq!(completed.data["generation"], json!(3));
    assert_eq!(completed.data["to_version"], json!("v1"));
    let stale_fact = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == fresh_id && fact.kind == "handover.stale_rejected"
    });
    assert_eq!(stale_fact.status, "error");
    assert_eq!(stale_fact.data["instance_generation"], json!(1));
    assert_eq!(stale_fact.data["active_generation"], json!(3));
    let apply = wait_fact(&observer.addr, "execution", |fact| {
        fact.operation_id == fresh_id && fact.kind == "execution.apply"
    });
    assert_eq!(apply.status, "ok");
    assert_eq!(
        apply.session_id,
        Some(format!("executor-v1-{}", new_v1_handle.pid))
    );
    assert_no_credentials(&observer.addr);
}

#[test]
fn restart_with_persisted_generation_rejects_instead_of_resetting() {
    let scratch = Scratch::new("restart");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    let state_path = scratch.0.join("state.json");
    let worker_programs = programs(PathBuf::from(env!("CARGO_BIN_EXE_worker_v2")));
    let controller = HandoverController::start(
        Arc::new(FileHandoverStore::new(&state_path)),
        worker_programs.clone(),
        "v1",
        connect_observation(&observer.addr),
        Some(observer.addr.clone()),
    )
    .unwrap();
    let (handover_id, handover_grant) =
        decide_grant(&decisions, controller.handover_proposal(handover_plan()));
    let outcome = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap();
    outcome.result.unwrap();
    let persisted = FileHandoverStore::new(&state_path).load().unwrap();
    assert_eq!(persisted.generation, 2);
    assert_eq!(persisted.active_version, "v2");
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    drop(controller);

    let restart = HandoverController::start(
        Arc::new(FileHandoverStore::new(&state_path)),
        worker_programs,
        "v1",
        connect_observation(&observer.addr),
        Some(observer.addr.clone()),
    );
    let error = match restart {
        Ok(_) => panic!("已有持久记录时必须恢复或拒绝启动，不能重新初始化代次 1"),
        Err(error) => error,
    };
    assert!(error.contains("持久记录"), "{error}");
    assert!(error.contains("拒绝启动"), "{error}");
    let after = FileHandoverStore::new(&state_path).load().unwrap();
    assert_eq!(after, persisted);
    assert_eq!(after.generation, 2);
    assert_eq!(after.active_version, "v2");
    assert_no_credentials(&observer.addr);
}

#[test]
fn second_controller_in_same_domain_rejected_and_authoritative_record_gates_changes() {
    let scratch = Scratch::new("domain");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    let state_path = scratch.0.join("state.json");
    let worker_programs = programs(PathBuf::from(env!("CARGO_BIN_EXE_worker_v2")));
    let controller = HandoverController::start(
        Arc::new(FileHandoverStore::new(&state_path)),
        worker_programs.clone(),
        "v1",
        connect_observation(&observer.addr),
        Some(observer.addr.clone()),
    )
    .unwrap();
    let (handover_id, handover_grant) =
        decide_grant(&decisions, controller.handover_proposal(handover_plan()));
    let outcome = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap();
    outcome.result.unwrap();
    let state = controller.state();
    assert_eq!(state.generation, 2);
    assert_eq!(state.active_version, "v2");
    let v2_handle = controller.active();
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Succeeded
    );

    let second = HandoverController::start(
        Arc::new(FileHandoverStore::new(&state_path)),
        worker_programs,
        "v1",
        connect_observation(&observer.addr),
        Some(observer.addr.clone()),
    );
    let error = match second {
        Ok(_) => panic!("同一交接域不应允许第二个控制器启动并覆盖有效实例"),
        Err(error) => error,
    };
    assert!(error.contains("持久记录"), "{error}");
    assert!(error.contains("拒绝启动"), "{error}");
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);

    let growth = prepare_growth(&scratch.0);
    let catalog = growth.catalog();
    let (first_id, first_grant) = tool_grant(&decisions, 1, 3);
    let first_applies = Arc::new(AtomicUsize::new(0));
    let first_capability = ToolUpdateCapability {
        catalog: catalog.clone(),
        definition: definition(3),
        actual: first_grant.change.clone(),
        applies: first_applies.clone(),
        gate: None,
    };
    let outcome = controller
        .execute_change(
            &v2_handle,
            &first_grant,
            decisions.as_ref(),
            &first_capability,
        )
        .unwrap();
    outcome.result.unwrap();
    assert_eq!(first_applies.load(Ordering::Relaxed), 1);
    assert_eq!(catalog.get("scale").unwrap().version, Some(2));
    assert_eq!(catalog.definition("scale").unwrap().description, "乘以 3");
    assert_eq!(
        decisions.get(&first_id).unwrap().unwrap().status,
        Status::Succeeded
    );

    let overwritten = HandoverState {
        generation: 1,
        active_version: "v1".into(),
        active_pid: std::process::id(),
        previous_version: None,
        handover_decision_id: None,
        rollback_scope: Vec::new(),
    };
    FileHandoverStore::new(&state_path)
        .save(&overwritten)
        .unwrap();
    let (blocked_id, blocked_grant) = tool_grant(&decisions, 2, 4);
    let blocked_applies = Arc::new(AtomicUsize::new(0));
    let blocked_capability = ToolUpdateCapability {
        catalog: catalog.clone(),
        definition: definition(4),
        actual: blocked_grant.change.clone(),
        applies: blocked_applies.clone(),
        gate: None,
    };
    let stale_error = controller
        .execute_change(
            &v2_handle,
            &blocked_grant,
            decisions.as_ref(),
            &blocked_capability,
        )
        .unwrap_err();
    assert!(stale_error.contains("失效"), "{stale_error}");
    assert_eq!(blocked_applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&blocked_id).unwrap().unwrap().status,
        Status::Ready
    );
    assert_eq!(catalog.get("scale").unwrap().version, Some(2));
    assert_eq!(catalog.definition("scale").unwrap().description, "乘以 3");
    assert_eq!(
        FileHandoverStore::new(&state_path).load().unwrap(),
        overwritten
    );

    controller.flush_observation().unwrap();
    let stale_fact = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == blocked_id && fact.kind == "handover.stale_rejected"
    });
    assert_eq!(stale_fact.status, "error");
    assert_eq!(stale_fact.data["active_version"], json!("v1"));
    assert_eq!(stale_fact.data["active_generation"], json!(1));
    assert_no_credentials(&observer.addr);
}
