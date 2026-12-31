use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fasthi_loop::authority_contracts::{
    Authorization, Change, Decision, DecisionPort, DecisionRecord, DecisionService,
    ExecutionActivation, ExecutionInstance, ExecutionReport, Principal, Proposal, Receipt,
    References, Status, Target,
};
use fasthi_loop::decision_authority::{Authority, Evaluation, Policy, SqliteDecisionStore};
#[cfg(unix)]
use fasthi_loop::decision_authority::ipc::DecisionClient;
use fasthi_loop::execution_authority::handover::{
    FileHandoverStore, HandoverConfig, HandoverController, HandoverEvent, HandoverObserver,
    HandoverPlan, HandoverState, HandoverStore, ObservationHandover, RollbackPlan, WorkerProgram,
};
use fasthi_loop::execution_authority::ipc::CapabilityRegistry;
use fasthi_loop::execution_authority::{Capability, ExecutionObserver};
use fasthi_loop::observability::{
    Fact, FactQuery, FactQueryTransport, Observation, ObservationConfig,
    TcpFactTransport,
};
use fasthi_loop::tool_management::{
    Executors, Growth, JsonToolStore, QuickJs, ToolChange, ToolDefinition, ToolStore,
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
            "fasti-handover-{name}-{}-{now}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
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
        let mut command = Command::new(env!("CARGO_BIN_EXE_fasti-observer"));
        command
            .arg("serve")
            .arg("--dir")
            .arg(directory)
            .arg("--listen")
            .arg("127.0.0.1:0")
            .arg("--sync-each")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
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
            .strip_prefix("fasti-observer listening ")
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

#[cfg(unix)]
struct DecisionProcess {
    dir: Scratch,
    child: Option<Child>,
}

#[cfg(unix)]
impl DecisionProcess {
    const CLIENT_ID: &'static str = "fasthi-runtime";
    const TOKEN: [u8; 32] = [0x5a; 32];
    const TOKEN_HEX: &'static str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";
    const PROPOSERS: &'static str =
        "model:agent-model,system:tool_catalog,user:test-operator,system:execution_authority";

    fn start() -> Self {
        let dir = Scratch::new("decision-process");
        let socket = dir.0.join("decision.sock");
        let db = dir.0.join("decisions.sqlite");
        let ready = dir.0.join("ready");
        let mut command = Command::new(env!("CARGO_BIN_EXE_fasti-decision-fixture"));
        command.env_clear();
        command.env("FASTI_DECISION_DB", &db);
        command.env("FASTI_DECISION_SOCKET", &socket);
        command.env("FASTI_DECISION_CLIENT_ID", Self::CLIENT_ID);
        command.env("FASTI_DECISION_TOKEN", Self::TOKEN_HEX);
        command.env("FASTI_DECISION_PROPOSERS", Self::PROPOSERS);
        command.env("FASTI_DECISION_TTL_SECS", "60");
        command.env("FASTI_DECISION_READY_FILE", &ready);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let mut child = command.spawn().expect("启动决策进程失败");
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if ready.exists() {
                break;
            }
            if let Some(status) = child.try_wait().unwrap() {
                use std::io::Read;
                let mut stderr = String::new();
                if let Some(mut pipe) = child.stderr.take() {
                    let _ = pipe.read_to_string(&mut stderr);
                }
                panic!("决策进程提前退出：{status}：{stderr}");
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("决策进程启动超时");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        Self {
            dir,
            child: Some(child),
        }
    }

    fn client(&self) -> DecisionClient {
        DecisionClient::new(
            self.dir.0.join("decision.sock"),
            Self::CLIENT_ID,
            Self::TOKEN,
        )
    }
}

#[cfg(unix)]
impl Drop for DecisionProcess {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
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

fn observe(
    observer_addr: &str,
) -> (
    Observation,
    Arc<ObservationHandover>,
    Arc<dyn ExecutionObserver>,
) {
    let observation = connect_observation(observer_addr);
    let handover = Arc::new(ObservationHandover::new(
        &observation,
        format!("handover-{}", std::process::id()),
    ));
    let sink: Arc<dyn ExecutionObserver> =
        Arc::new(observation.agent(format!("handover-runtime-{}", std::process::id())));
    (observation, handover, sink)
}

fn handover_config(
    observer: Arc<dyn HandoverObserver>,
    sink: Arc<dyn ExecutionObserver>,
    observer_addr: &str,
    drain_timeout: Duration,
) -> HandoverConfig {
    HandoverConfig {
        observer: Some(observer),
        execution_observer: Some(sink),
        worker_observer_address: Some(observer_addr.to_string()),
        drain_timeout,
        ..HandoverConfig::default()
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

struct HandoverPolicy {
    allowed_rollback: Vec<String>,
}

impl Policy for HandoverPolicy {
    fn decider(&self) -> Principal {
        Principal::new("policy", "handover-test")
    }

    fn version(&self) -> &str {
        "handover-test-1"
    }

    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String> {
        let change = &proposal.change;
        let approved = match proposal.proposer.kind.as_str() {
            "model" => {
                proposal.proposer == Principal::new("model", "agent-model")
                    && change.target.kind == "tool"
                    && change.target.id == "scale"
                    && change.operation == "update_tool"
            }
            "system" => {
                let trusted = proposal.proposer == Principal::new("system", "execution_authority")
                    && change.target.kind == "execution_domain"
                    && change.target.id == "executor"
                    && change.operation == "activate_instance";
                trusted
                    && match ExecutionActivation::parse(change) {
                        Ok(activation) if change == &activation.change() => true,
                        Ok(_) if change.payload.get("handover_decision_id").is_some() => {
                            match RollbackPlan::parse(change) {
                                Ok(plan) => {
                                    plan.from_version != plan.version
                                        && !plan.handover_decision_id.is_empty()
                                        && self.allowed_rollback.contains(&plan.version)
                                }
                                Err(_) => false,
                            }
                        }
                        Ok(_) => match HandoverPlan::parse(change) {
                            Ok(plan) => {
                                plan.identity == "executor-v2"
                                    && plan.version == "v2"
                                    && plan.from_version == "v1"
                                    && plan.expected_generation >= 1
                                    && plan.rollback_scope == self.allowed_rollback
                            }
                            Err(_) => false,
                        },
                        Err(_) => false,
                    }
            }
            _ => false,
        };
        Ok(Evaluation {
            approved,
            reason: if approved {
                "handover-test approved"
            } else {
                "handover-test denied"
            }
            .into(),
        })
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

fn instance(identity: &str, version: &str, generation: u64) -> ExecutionInstance {
    ExecutionInstance {
        identity: identity.into(),
        version: version.into(),
        generation,
    }
}

fn decide_grant(decisions: &dyn DecisionService, proposal: Proposal) -> (String, Authorization) {
    let decision = decisions.decide(proposal).unwrap();
    assert_eq!(
        decision.record.status,
        Status::Ready,
        "{}",
        decision.record.evaluation.reason
    );
    let id = decision.record.id.clone();
    (id, decision.authorization.expect("提案应获批"))
}

fn activate_initial(decisions: &dyn DecisionService, instance: &ExecutionInstance) {
    let activation = ExecutionActivation {
        identity: instance.identity.clone(),
        version: instance.version.clone(),
        expected_generation: instance.generation.saturating_sub(1),
    };
    let decision = decisions
        .decide(Proposal {
            proposer: Principal::new("system", "execution_authority"),
            change: activation.change(),
            references: References::default(),
        })
        .unwrap();
    assert_eq!(decision.record.status, Status::Ready);
    let grant = decision.authorization.expect("初始实例应获批");
    assert_eq!(
        decisions.activate_execution_instance(&grant).unwrap(),
        *instance
    );
}

fn programs() -> BTreeMap<String, WorkerProgram> {
    let mut programs = BTreeMap::new();
    programs.insert(
        "v1".into(),
        WorkerProgram {
            identity: "executor-v1".into(),
            path: PathBuf::from(env!("CARGO_BIN_EXE_fasti-executor")),
        },
    );
    programs.insert(
        "v2".into(),
        WorkerProgram {
            identity: "executor-v2".into(),
            path: PathBuf::from(env!("CARGO_BIN_EXE_fasti-executor")),
        },
    );
    programs
}

struct ChildGuard(Child);

impl ChildGuard {
    fn pid(&self) -> u32 {
        self.0.id()
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn_live_worker(instance: &ExecutionInstance) -> ChildGuard {
    let mut command = Command::new(env!("CARGO_BIN_EXE_fasti-executor"));
    command.env_clear();
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    command.env(
        "FASTI_EXECUTION_INSTANCE",
        serde_json::to_string(instance).unwrap(),
    );
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = command.spawn().expect("启动独立执行进程失败");
    {
        use std::io::{BufRead, Write};
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(&[7u8; 32]).unwrap();
        let mut line = String::new();
        std::io::BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        assert!(line.starts_with("fasti-executor listening "), "{line}");
    }
    ChildGuard(child)
}

struct RecoveryChild {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    lines: std::sync::mpsc::Receiver<String>,
}

impl RecoveryChild {
    fn spawn(state_path: &Path, database: &Path, instance: &ExecutionInstance) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_fasti-handover-recovery-fixture"));
        command
            .env("FASTI_RECOVERY_STATE", state_path)
            .env("FASTI_RECOVERY_DB", database)
            .env(
                "FASTI_RECOVERY_WORKER",
                env!("CARGO_BIN_EXE_fasti-executor"),
            )
            .env("FASTI_RECOVERY_IDENTITY", &instance.identity)
            .env("FASTI_RECOVERY_VERSION", &instance.version)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        let mut child = command.spawn().expect("启动交接恢复夹具失败");
        let stdin = child.stdin.take().expect("交接恢复夹具 stdin");
        let stdout = child.stdout.take().expect("交接恢复夹具 stdout");
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            use std::io::BufRead;
            for line in std::io::BufReader::new(stdout).lines() {
                let Ok(line) = line else {
                    break;
                };
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child: Some(child),
            stdin: Some(stdin),
            lines: receiver,
        }
    }

    fn line(&self, label: &str) -> String {
        self.lines
            .recv_timeout(Duration::from_secs(20))
            .unwrap_or_else(|_| panic!("等待交接恢复夹具 {label} 输出超时"))
    }

    fn send_line(&mut self, line: &str) {
        if let Some(stdin) = self.stdin.as_mut() {
            use std::io::Write;
            let _ = writeln!(stdin, "{line}");
            let _ = stdin.flush();
        }
    }

    fn wait(mut self) -> std::process::ExitStatus {
        self.stdin.take();
        self.child
            .take()
            .expect("夹具进程已回收")
            .wait()
            .expect("等待交接恢复夹具退出失败")
    }
}

impl Drop for RecoveryChild {
    fn drop(&mut self) {
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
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

fn prepare_growth(directory: &Path, decisions: Arc<dyn DecisionService>) -> Growth {
    let saved = JsonToolStore(directory.join("tools.json"));
    saved.save(&definition(2)).unwrap();
    let mut growth = Growth::managed(executors(), Some(decisions));
    growth
        .restore(Box::new(JsonToolStore(saved.0.clone())))
        .unwrap();
    growth
}

fn tool_proposal(version: u64, factor: u64, scope: &str) -> Proposal {
    Proposal {
        proposer: Principal::new("model", "agent-model"),
        change: Change {
            scope: scope.into(),
            operation: "update_tool".into(),
            target: Target {
                kind: "tool".into(),
                id: "scale".into(),
                version: Some(version),
            },
            payload: serde_json::to_value(definition(factor)).unwrap(),
        },
        references: References {
            call_id: Some(format!("update-{factor}")),
            ..References::default()
        },
    }
}

fn handover_plan() -> HandoverPlan {
    HandoverPlan {
        identity: "executor-v2".into(),
        version: "v2".into(),
        expected_generation: 1,
        from_version: "v1".into(),
        rollback_scope: vec!["v1".into()],
    }
}

fn rollback_plan(
    from_version: &str,
    to_version: &str,
    expected_generation: u64,
    handover_decision_id: &str,
) -> RollbackPlan {
    RollbackPlan {
        identity: "executor-v1".into(),
        version: to_version.into(),
        expected_generation,
        from_version: from_version.into(),
        handover_decision_id: handover_decision_id.into(),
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

    fn wait_entered(&self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(8);
        let (lock, condvar) = &*self.entered;
        let mut entered = lock.lock().unwrap();
        while !*entered {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            entered = condvar.wait_timeout(entered, remaining).unwrap().0;
        }
        true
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

struct LostActivationAck {
    inner: Arc<Authority>,
    swallow: AtomicBool,
}

impl DecisionPort for LostActivationAck {
    fn consume(&self, grant: &Authorization, actual: &Change) -> Result<Receipt, String> {
        DecisionPort::consume(self.inner.as_ref(), grant, actual)
    }

    fn consume_for_instance(
        &self,
        grant: &Authorization,
        actual: &Change,
    ) -> Result<Receipt, String> {
        DecisionPort::consume_for_instance(self.inner.as_ref(), grant, actual)
    }

    fn report(&self, report: ExecutionReport) -> Result<(), String> {
        DecisionPort::report(self.inner.as_ref(), report)
    }

    fn confirm_execution_instance(
        &self,
        expected: Option<&ExecutionInstance>,
    ) -> Result<(), String> {
        DecisionPort::confirm_execution_instance(self.inner.as_ref(), expected)
    }
}

impl DecisionService for LostActivationAck {
    fn decide(&self, proposal: Proposal) -> Result<Decision, String> {
        DecisionService::decide(self.inner.as_ref(), proposal)
    }

    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String> {
        DecisionService::get(self.inner.as_ref(), id)
    }

    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String> {
        DecisionService::recent(self.inner.as_ref(), limit)
    }

    fn execution_instance(&self) -> Result<Option<ExecutionInstance>, String> {
        DecisionService::execution_instance(self.inner.as_ref())
    }

    fn activate_execution_instance(
        &self,
        grant: &Authorization,
    ) -> Result<ExecutionInstance, String> {
        let result = DecisionService::activate_execution_instance(self.inner.as_ref(), grant);
        if self.swallow.load(Ordering::Acquire) && result.is_ok() {
            Err("模拟激活回应丢失".into())
        } else {
            result
        }
    }

    fn pause_execution_admission(&self) -> Result<(), String> {
        DecisionService::pause_execution_admission(self.inner.as_ref())
    }

    fn resume_execution_admission(&self) -> Result<(), String> {
        DecisionService::resume_execution_admission(self.inner.as_ref())
    }

    fn pause_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        DecisionService::pause_execution_admission_for(self.inner.as_ref(), grant)
    }

    fn resume_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        DecisionService::resume_execution_admission_for(self.inner.as_ref(), grant)
    }

    fn execution_admission_paused(&self) -> Result<bool, String> {
        DecisionService::execution_admission_paused(self.inner.as_ref())
    }

    fn execution_in_flight(&self) -> Result<bool, String> {
        DecisionService::execution_in_flight(self.inner.as_ref())
    }
}

struct RejectActivation {
    inner: Arc<Authority>,
}

impl DecisionPort for RejectActivation {
    fn consume(&self, grant: &Authorization, actual: &Change) -> Result<Receipt, String> {
        DecisionPort::consume(self.inner.as_ref(), grant, actual)
    }

    fn consume_for_instance(
        &self,
        grant: &Authorization,
        actual: &Change,
    ) -> Result<Receipt, String> {
        DecisionPort::consume_for_instance(self.inner.as_ref(), grant, actual)
    }

    fn report(&self, report: ExecutionReport) -> Result<(), String> {
        DecisionPort::report(self.inner.as_ref(), report)
    }

    fn confirm_execution_instance(
        &self,
        expected: Option<&ExecutionInstance>,
    ) -> Result<(), String> {
        DecisionPort::confirm_execution_instance(self.inner.as_ref(), expected)
    }
}

impl DecisionService for RejectActivation {
    fn decide(&self, proposal: Proposal) -> Result<Decision, String> {
        DecisionService::decide(self.inner.as_ref(), proposal)
    }

    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String> {
        DecisionService::get(self.inner.as_ref(), id)
    }

    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String> {
        DecisionService::recent(self.inner.as_ref(), limit)
    }

    fn execution_instance(&self) -> Result<Option<ExecutionInstance>, String> {
        DecisionService::execution_instance(self.inner.as_ref())
    }

    fn activate_execution_instance(
        &self,
        _grant: &Authorization,
    ) -> Result<ExecutionInstance, String> {
        Err("模拟激活请求失败".into())
    }

    fn pause_execution_admission(&self) -> Result<(), String> {
        DecisionService::pause_execution_admission(self.inner.as_ref())
    }

    fn resume_execution_admission(&self) -> Result<(), String> {
        DecisionService::resume_execution_admission(self.inner.as_ref())
    }

    fn pause_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        DecisionService::pause_execution_admission_for(self.inner.as_ref(), grant)
    }

    fn resume_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        DecisionService::resume_execution_admission_for(self.inner.as_ref(), grant)
    }

    fn execution_admission_paused(&self) -> Result<bool, String> {
        DecisionService::execution_admission_paused(self.inner.as_ref())
    }

    fn execution_in_flight(&self) -> Result<bool, String> {
        DecisionService::execution_in_flight(self.inner.as_ref())
    }
}

struct LoseConsumeAck {
    decisions: Arc<Authority>,
    controller: HandoverController,
}

impl DecisionPort for LoseConsumeAck {
    fn consume(&self, grant: &Authorization, actual: &Change) -> Result<Receipt, String> {
        let _ = DecisionPort::consume(self.decisions.as_ref(), grant, actual)?;
        let _ = self.controller.kill_active_worker();
        Err("模拟消费确认丢失".into())
    }

    fn consume_for_instance(
        &self,
        grant: &Authorization,
        actual: &Change,
    ) -> Result<Receipt, String> {
        let _ = DecisionPort::consume_for_instance(self.decisions.as_ref(), grant, actual)?;
        let _ = self.controller.kill_active_worker();
        Err("模拟消费确认丢失".into())
    }

    fn report(&self, report: ExecutionReport) -> Result<(), String> {
        DecisionPort::report(self.decisions.as_ref(), report)
    }

    fn confirm_execution_instance(
        &self,
        expected: Option<&ExecutionInstance>,
    ) -> Result<(), String> {
        DecisionPort::confirm_execution_instance(self.decisions.as_ref(), expected)
    }
}

impl DecisionService for LoseConsumeAck {
    fn decide(&self, proposal: Proposal) -> Result<Decision, String> {
        DecisionService::decide(self.decisions.as_ref(), proposal)
    }

    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String> {
        DecisionService::get(self.decisions.as_ref(), id)
    }

    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String> {
        DecisionService::recent(self.decisions.as_ref(), limit)
    }

    fn execution_instance(&self) -> Result<Option<ExecutionInstance>, String> {
        DecisionService::execution_instance(self.decisions.as_ref())
    }

    fn activate_execution_instance(
        &self,
        grant: &Authorization,
    ) -> Result<ExecutionInstance, String> {
        DecisionService::activate_execution_instance(self.decisions.as_ref(), grant)
    }

    fn pause_execution_admission(&self) -> Result<(), String> {
        DecisionService::pause_execution_admission(self.decisions.as_ref())
    }

    fn resume_execution_admission(&self) -> Result<(), String> {
        DecisionService::resume_execution_admission(self.decisions.as_ref())
    }

    fn pause_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        DecisionService::pause_execution_admission_for(self.decisions.as_ref(), grant)
    }

    fn resume_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        DecisionService::resume_execution_admission_for(self.decisions.as_ref(), grant)
    }

    fn execution_admission_paused(&self) -> Result<bool, String> {
        DecisionService::execution_admission_paused(self.decisions.as_ref())
    }

    fn execution_in_flight(&self) -> Result<bool, String> {
        DecisionService::execution_in_flight(self.decisions.as_ref())
    }
}

struct KillOnActivated {
    inner: Arc<ObservationHandover>,
    armed: AtomicBool,
    worker_pid: Mutex<Option<u32>>,
    killed_pid: Mutex<Option<u32>>,
}

impl KillOnActivated {
    fn new(inner: Arc<ObservationHandover>) -> Self {
        Self {
            inner,
            armed: AtomicBool::new(true),
            worker_pid: Mutex::new(None),
            killed_pid: Mutex::new(None),
        }
    }

    fn killed_pid(&self) -> Option<u32> {
        *self.killed_pid.lock().unwrap()
    }
}

impl HandoverObserver for KillOnActivated {
    fn record(&self, event: &HandoverEvent) {
        if event.kind == "handover.worker_ready" {
            if let Some(pid) = event
                .data
                .iter()
                .find(|(key, _)| key == "pid")
                .and_then(|(_, value)| value.as_u64())
            {
                *self.worker_pid.lock().unwrap() = Some(pid as u32);
            }
        }
        if event.kind == "handover.activated" && self.armed.swap(false, Ordering::SeqCst) {
            if let Some(pid) = *self.worker_pid.lock().unwrap() {
                kill_pid(pid);
                wait_process_stopped(pid);
                *self.killed_pid.lock().unwrap() = Some(pid);
            }
        }
        self.inner.record(event);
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
        _cancel: &'a CancelToken,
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

#[cfg(unix)]
fn pid_exists(pid: u32) -> bool {
    if Path::new("/proc").exists() {
        Path::new("/proc").join(pid.to_string()).exists()
    } else {
        unsafe { libc::kill(pid as i32, 0) == 0 }
    }
}

#[cfg(windows)]
fn pid_exists(pid: u32) -> bool {
    Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/NH"])
        .output()
        .map(|output| String::from_utf8_lossy(&output.stdout).contains(&pid.to_string()))
        .unwrap_or(false)
}

fn wait_pid_gone(pid: u32) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while pid_exists(pid) {
        assert!(Instant::now() < deadline, "进程 {pid} 未退出");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[cfg(unix)]
fn kill_pid(pid: u32) {
    unsafe {
        libc::kill(pid as i32, libc::SIGKILL);
    }
}

#[cfg(windows)]
fn kill_pid(pid: u32) {
    let _ = Command::new("taskkill")
        .args(["/F", "/PID", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

fn wait_process_stopped(pid: u32) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if !pid_exists(pid) {
            return;
        }
        #[cfg(target_os = "linux")]
        if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            if stat
                .rsplit(')')
                .next()
                .and_then(|rest| rest.split_whitespace().next())
                == Some("Z")
            {
                return;
            }
        }
        if Instant::now() >= deadline {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[tokio::test]
async fn normal_handover_switches_entry_rejects_stale_and_recycles_v1() {
    let scratch = Scratch::new("normal");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink.clone(),
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let v1_handle = controller.active();
    assert_eq!(v1_handle.version, "v1");
    assert_eq!(v1_handle.generation, 1);

    let decisions_arc: Arc<dyn DecisionService> = decisions.clone();
    let growth = prepare_growth(&scratch.0, decisions_arc.clone());
    let catalog = growth.catalog();
    catalog
        .set_execution_entry(controller.execution_entry())
        .unwrap();
    catalog.set_execution_observer(sink);

    assert_eq!(
        run_scale_agent(&growth, "乘以 2", "16").await,
        RunOutcome::Completed
    );
    assert!(catalog
        .request_change(
            ToolChange::Update(definition(3)),
            Principal::new("model", "agent-model")
        )
        .unwrap());
    assert_eq!(catalog.definition("scale").unwrap().description, "乘以 3");
    let records = decisions.recent(50).unwrap();
    let v1_update = records
        .iter()
        .find(|record| {
            record.status == Status::Succeeded
                && record.proposal.change.target.kind == "tool"
                && record.proposal.change.payload["description"] == "乘以 3"
        })
        .expect("缺少 V1 工具变更记录");
    let v1_fact = wait_fact(&observer.addr, "execution", |fact| {
        fact.operation_id == v1_update.id && fact.kind == "execution.apply"
    });
    assert_eq!(v1_fact.status, "ok");
    assert_eq!(
        v1_fact.session_id,
        Some(format!("executor-{}", v1_handle.pid))
    );
    assert_eq!(
        run_scale_agent(&growth, "乘以 3", "24").await,
        RunOutcome::Completed
    );

    let stale_scope = v1_update.proposal.change.scope.clone();
    let stale_proposal = tool_proposal(2, 7, &stale_scope);
    let stale_decision = decisions.decide(stale_proposal).unwrap();
    assert_eq!(stale_decision.record.status, Status::Ready);
    let stale_id = stale_decision.record.id.clone();
    let stale_grant = stale_decision.authorization.unwrap();
    assert_eq!(
        stale_grant.execution_instance,
        Some(instance("executor-v1", "v1", 1))
    );

    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        controller.handover_proposal(handover_plan()),
    );
    let outcome = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap();
    outcome.result.unwrap();
    assert!(outcome.record_error.is_none());

    let state = controller.state();
    assert_eq!(state.generation, 2);
    assert_eq!(state.identity, "executor-v2");
    assert_eq!(state.version, "v2");
    assert_eq!(state.previous_version.as_deref(), Some("v1"));
    assert_eq!(state.rollback_scope, vec!["v1".to_string()]);
    assert_eq!(
        state.handover_decision_id.as_deref(),
        Some(handover_id.as_str())
    );
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v2", "v2", 2))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let v2_handle = controller.active();
    assert_eq!(v2_handle.version, "v2");
    assert_eq!(v2_handle.generation, 2);
    assert_ne!(v2_handle.pid, v1_handle.pid);
    assert!(controller.active_alive());
    assert!(!controller.is_paused());
    wait_pid_gone(v1_handle.pid);

    let stale_applies = Arc::new(AtomicUsize::new(0));
    let stale_capability = CountingCapability {
        actual: stale_grant.change.clone(),
        applies: stale_applies.clone(),
        gate: None,
    };
    let mut registry = CapabilityRegistry::default();
    registry.register("change", &stale_capability).unwrap();
    let error = controller
        .execution_entry()
        .execute(&stale_grant, decisions.as_ref(), &registry)
        .unwrap_err();
    assert!(error.contains("执行实例与授权不匹配"), "{error}");
    assert_eq!(stale_applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&stale_id).unwrap().unwrap().status,
        Status::Ready
    );

    let (fresh_id, fresh_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(2, 4, "handover-session"),
    );
    let fresh_applies = Arc::new(AtomicUsize::new(0));
    let fresh_capability = CountingCapability {
        actual: fresh_grant.change.clone(),
        applies: fresh_applies.clone(),
        gate: None,
    };
    let stale_handle_error = controller
        .execute_change(
            &v1_handle,
            &fresh_grant,
            decisions.as_ref(),
            &fresh_capability,
        )
        .unwrap_err();
    assert!(stale_handle_error.contains("失效"), "{stale_handle_error}");
    assert_eq!(fresh_applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&fresh_id).unwrap().unwrap().status,
        Status::Ready
    );
    let outcome = controller
        .execute_change(
            &v2_handle,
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
    let fresh_fact = wait_fact(&observer.addr, "execution", |fact| {
        fact.operation_id == fresh_id && fact.kind == "execution.apply"
    });
    assert_eq!(
        fresh_fact.session_id,
        Some(format!("executor-{}", v2_handle.pid))
    );

    assert!(catalog
        .request_change(
            ToolChange::Update(definition(5)),
            Principal::new("model", "agent-model")
        )
        .unwrap());
    assert_eq!(catalog.definition("scale").unwrap().description, "乘以 5");
    let records = decisions.recent(50).unwrap();
    let v2_update = records
        .iter()
        .find(|record| {
            record.status == Status::Succeeded
                && record.proposal.change.target.kind == "tool"
                && record.proposal.change.payload["description"] == "乘以 5"
        })
        .expect("缺少 V2 工具变更记录");
    let v2_fact = wait_fact(&observer.addr, "execution", |fact| {
        fact.operation_id == v2_update.id && fact.kind == "execution.apply"
    });
    assert_eq!(v2_fact.status, "ok");
    assert_eq!(
        v2_fact.session_id,
        Some(format!("executor-{}", v2_handle.pid))
    );
    assert_eq!(
        run_scale_agent(&growth, "乘以 5", "40").await,
        RunOutcome::Completed
    );

    observation.flush().unwrap();
    for kind in [
        "handover.started",
        "handover.worker_ready",
        "handover.paused",
        "handover.drained",
        "handover.activated",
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
    assert_no_credentials(&observer.addr);
}

#[cfg(unix)]
#[test]
fn handover_with_real_decision_process_switches_generation() {
    let scratch = Scratch::new("real-decision");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let process = DecisionProcess::start();
    let decisions = process.client();
    activate_initial(&decisions, &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        &decisions,
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let v1_handle = controller.active();
    let (handover_id, handover_grant) = decide_grant(
        &decisions,
        controller.handover_proposal(handover_plan()),
    );
    let outcome = controller
        .execute_control(&handover_grant, &decisions)
        .unwrap();
    outcome.result.unwrap();
    let state = controller.state();
    assert_eq!(state.generation, 2);
    assert_eq!(state.identity, "executor-v2");
    assert_eq!(state.version, "v2");
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v2", "v2", 2))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let v2_handle = controller.active();
    assert_eq!(v2_handle.generation, 2);
    assert_ne!(v2_handle.pid, v1_handle.pid);
    assert!(controller.active_alive());
    assert!(!controller.is_paused());
    wait_pid_gone(v1_handle.pid);

    let (change_id, change_grant) = decide_grant(
        &decisions,
        tool_proposal(1, 3, "handover-session"),
    );
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
        actual: change_grant.change.clone(),
        applies: applies.clone(),
        gate: None,
    };
    let outcome = controller
        .execute_change(&v2_handle, &change_grant, &decisions, &capability)
        .unwrap();
    outcome.result.unwrap();
    assert_eq!(applies.load(Ordering::Relaxed), 1);
    assert_eq!(
        decisions.get(&change_id).unwrap().unwrap().status,
        Status::Succeeded
    );

    observation.flush().unwrap();
    let completed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.completed"
    });
    assert_eq!(completed.status, "ok");
    assert_eq!(completed.data["generation"], json!(2));
    assert_no_credentials(&observer.addr);
}

#[test]
fn v2_startup_failure_keeps_v1_active_without_activation() {
    let scratch = Scratch::new("startup");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let mut programs = programs();
    programs.get_mut("v2").unwrap().path = scratch.0.join("missing-executor");
    let controller = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs,
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_secs(5),
        ),
    )
    .unwrap();
    let v1_handle = controller.active();
    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        controller.handover_proposal(handover_plan()),
    );
    let error = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap_err();
    assert!(error.contains("启动失败"), "{error}");
    assert_eq!(
        controller.state(),
        HandoverState {
            generation: 1,
            identity: "executor-v1".into(),
            version: "v1".into(),
            active_pid: v1_handle.pid,
            previous_version: None,
            handover_decision_id: None,
            rollback_scope: Vec::new(),
        }
    );
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Ready
    );
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), controller.state());
    assert!(!controller.is_paused());
    assert!(controller.active_alive());

    let (change_id, change_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 3, "handover-session"),
    );
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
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

    observation.flush().unwrap();
    let failed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.failed"
    });
    assert_eq!(failed.status, "error");
    assert_eq!(failed.data["stage"], json!("start"));
    let handover_runtime = remote_facts(&observer.addr, "handover");
    assert!(!handover_runtime.iter().any(|fact| {
        fact.operation_id == handover_id && fact.kind == "handover.completed"
    }));
    assert_no_credentials(&observer.addr);
}

#[test]
fn record_write_failure_keeps_old_generation_and_instance() {
    let scratch = Scratch::new("persist");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let store = Arc::new(FailingStore {
        inner: FileHandoverStore::new(&state_path),
        fail: AtomicBool::new(false),
    });
    let controller = HandoverController::start(
        decisions.as_ref(),
        store.clone(),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_secs(5),
        ),
    )
    .unwrap();
    let v1_handle = controller.active();
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), controller.state());
    store.fail.store(true, Ordering::Release);

    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        controller.handover_proposal(handover_plan()),
    );
    let error = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap_err();
    assert!(error.contains("交接记录写入失败"), "{error}");
    assert_eq!(
        controller.state(),
        HandoverState {
            generation: 1,
            identity: "executor-v1".into(),
            version: "v1".into(),
            active_pid: v1_handle.pid,
            previous_version: None,
            handover_decision_id: None,
            rollback_scope: Vec::new(),
        }
    );
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Ready
    );
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), controller.state());
    assert!(!controller.is_paused());
    assert!(controller.active_alive());

    observation.flush().unwrap();
    let ready = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.worker_ready"
    });
    let v2_pid = ready.data["pid"].as_u64().unwrap() as u32;
    wait_pid_gone(v2_pid);
    let failed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.failed"
    });
    assert_eq!(failed.data["stage"], json!("persist"));
    assert_eq!(failed.data["error"], json!("交接记录写入失败"));

    let (change_id, change_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 3, "handover-session"),
    );
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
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
    assert_no_credentials(&observer.addr);
}

#[test]
fn lost_activation_acknowledgment_reconciles_to_effective_generation() {
    let scratch = Scratch::new("lost-ack");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let authority = authority(&scratch.0);
    activate_initial(authority.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        authority.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let v1_handle = controller.active();
    let decisions = LostActivationAck {
        inner: authority.clone(),
        swallow: AtomicBool::new(true),
    };
    let (handover_id, handover_grant) = decide_grant(
        &decisions,
        controller.handover_proposal(handover_plan()),
    );
    let outcome = controller
        .execute_control(&handover_grant, &decisions)
        .unwrap();
    outcome.result.unwrap();
    let state = controller.state();
    assert_eq!(state.generation, 2);
    assert_eq!(state.identity, "executor-v2");
    assert_eq!(state.version, "v2");
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert_eq!(
        authority.execution_instance().unwrap(),
        Some(instance("executor-v2", "v2", 2))
    );
    assert_eq!(
        authority.get(&handover_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let v2_handle = controller.active();
    assert_eq!(v2_handle.generation, 2);
    assert_ne!(v2_handle.pid, v1_handle.pid);
    assert!(controller.active_alive());
    assert!(!controller.is_paused());
    wait_pid_gone(v1_handle.pid);

    let (change_id, change_grant) = decide_grant(
        &decisions,
        tool_proposal(1, 3, "handover-session"),
    );
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
        actual: change_grant.change.clone(),
        applies: applies.clone(),
        gate: None,
    };
    let outcome = controller
        .execute_change(&v2_handle, &change_grant, &decisions, &capability)
        .unwrap();
    outcome.result.unwrap();
    assert_eq!(applies.load(Ordering::Relaxed), 1);
    assert_eq!(
        authority.get(&change_id).unwrap().unwrap().status,
        Status::Succeeded
    );

    observation.flush().unwrap();
    let reconciled = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.activation_reconciled"
    });
    assert_eq!(reconciled.status, "ok");
    assert_eq!(reconciled.data["generation"], json!(2));
    let activated = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.activated"
    });
    assert_eq!(activated.data["reconciled"], json!(true));
    let completed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.completed"
    });
    assert_eq!(completed.status, "ok");
    assert_no_credentials(&observer.addr);
}

#[test]
fn rejected_activation_reverts_record_and_keeps_v1_effective() {
    let scratch = Scratch::new("reject-activation");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let authority = authority(&scratch.0);
    activate_initial(authority.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        authority.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let v1_handle = controller.active();
    let decisions = RejectActivation {
        inner: authority.clone(),
    };
    let (handover_id, handover_grant) = decide_grant(
        &decisions,
        controller.handover_proposal(handover_plan()),
    );
    let error = controller
        .execute_control(&handover_grant, &decisions)
        .unwrap_err();
    assert!(error.contains("执行实例激活失败"), "{error}");
    assert_eq!(
        controller.state(),
        HandoverState {
            generation: 1,
            identity: "executor-v1".into(),
            version: "v1".into(),
            active_pid: v1_handle.pid,
            previous_version: None,
            handover_decision_id: None,
            rollback_scope: Vec::new(),
        }
    );
    assert_eq!(
        authority.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );
    assert_eq!(
        authority.get(&handover_id).unwrap().unwrap().status,
        Status::Ready
    );
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), controller.state());
    assert!(!controller.is_paused());
    assert!(controller.active_alive());

    observation.flush().unwrap();
    let ready = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.worker_ready"
    });
    let v2_pid = ready.data["pid"].as_u64().unwrap() as u32;
    wait_pid_gone(v2_pid);
    let failed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.failed"
    });
    assert_eq!(failed.data["stage"], json!("activate"));
    assert_eq!(failed.data["error"], json!("执行实例激活失败"));

    let (change_id, change_grant) = decide_grant(
        &decisions,
        tool_proposal(1, 3, "handover-session"),
    );
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
        actual: change_grant.change.clone(),
        applies: applies.clone(),
        gate: None,
    };
    let outcome = controller
        .execute_change(&v1_handle, &change_grant, &decisions, &capability)
        .unwrap();
    outcome.result.unwrap();
    assert_eq!(applies.load(Ordering::Relaxed), 1);
    assert_eq!(
        authority.get(&change_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert_no_credentials(&observer.addr);
}

#[tokio::test]
async fn handover_waits_for_in_flight_change_while_agent_and_tools_still_run() {
    let scratch = Scratch::new("drain");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink.clone(),
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let v1_handle = controller.active();
    let decisions_arc: Arc<dyn DecisionService> = decisions.clone();
    let growth = prepare_growth(&scratch.0, decisions_arc);
    growth
        .catalog()
        .set_execution_entry(controller.execution_entry())
        .unwrap();
    growth.catalog().set_execution_observer(sink);

    let (change_id, change_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 3, "handover-session"),
    );
    let gate = BlockGate::new();
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
        actual: change_grant.change.clone(),
        applies: applies.clone(),
        gate: Some(gate.clone()),
    };
    let change_controller = controller.clone();
    let change_decisions = decisions.clone();
    let change_handle = v1_handle.clone();
    let change_thread = std::thread::spawn(move || {
        change_controller.execute_change(
            &change_handle,
            &change_grant,
            change_decisions.as_ref(),
            &capability,
        )
    });
    assert!(gate.wait_entered(), "旧执行未进入 apply");

    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        controller.handover_proposal(handover_plan()),
    );
    let handover_controller = controller.clone();
    let handover_decisions = decisions.clone();
    let handover_thread = std::thread::spawn(move || {
        handover_controller
            .execute_control(&handover_grant, handover_decisions.as_ref())
            .unwrap()
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while !controller.is_paused() {
        assert!(Instant::now() < deadline, "等待交接暂停超时");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!handover_thread.is_finished(), "交接不得越过未完成的旧执行");

    let (probe_id, probe_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(2, 9, "handover-session"),
    );
    let probe_applies = Arc::new(AtomicUsize::new(0));
    let probe_capability = CountingCapability {
        actual: probe_grant.change.clone(),
        applies: probe_applies.clone(),
        gate: None,
    };
    let error = controller
        .execute_change(
            &v1_handle,
            &probe_grant,
            decisions.as_ref(),
            &probe_capability,
        )
        .unwrap_err();
    assert!(error.contains("暂停"), "{error}");
    assert_eq!(probe_applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&probe_id).unwrap().unwrap().status,
        Status::Ready
    );

    assert_eq!(
        run_scale_agent(&growth, "乘以 2", "16").await,
        RunOutcome::Completed
    );
    assert!(!handover_thread.is_finished(), "旧执行完成前不得切换");

    gate.release();
    let change_outcome = change_thread.join().unwrap().unwrap();
    change_outcome.result.unwrap();
    let handover_outcome = handover_thread.join().unwrap();
    handover_outcome.result.unwrap();
    assert_eq!(applies.load(Ordering::Relaxed), 1);
    assert_eq!(
        decisions.get(&change_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let state = controller.state();
    assert_eq!(state.generation, 2);
    assert_eq!(state.version, "v2");
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v2", "v2", 2))
    );
    assert!(controller.active_alive());
    assert!(!controller.is_paused());
    let v2_handle = controller.active();
    assert_ne!(v2_handle.pid, v1_handle.pid);
    wait_pid_gone(v1_handle.pid);
    assert_eq!(
        run_scale_agent(&growth, "乘以 2", "16").await,
        RunOutcome::Completed
    );

    observation.flush().unwrap();
    let applied = wait_fact(&observer.addr, "execution", |fact| {
        fact.operation_id == change_id && fact.kind == "execution.apply"
    });
    assert_eq!(applied.session_id, Some(format!("executor-{}", v1_handle.pid)));
    let completed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.completed"
    });
    assert_eq!(completed.status, "ok");
    assert_no_credentials(&observer.addr);
}

#[test]
fn drain_timeout_blocks_handover_and_retries_after_old_change_finishes() {
    let scratch = Scratch::new("drain-timeout");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_millis(300),
        ),
    )
    .unwrap();
    let v1_handle = controller.active();

    let (change_id, change_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 3, "handover-session"),
    );
    let gate = BlockGate::new();
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
        actual: change_grant.change.clone(),
        applies: applies.clone(),
        gate: Some(gate.clone()),
    };
    let change_controller = controller.clone();
    let change_decisions = decisions.clone();
    let change_handle = v1_handle.clone();
    let change_thread = std::thread::spawn(move || {
        change_controller.execute_change(
            &change_handle,
            &change_grant,
            change_decisions.as_ref(),
            &capability,
        )
    });
    assert!(gate.wait_entered(), "旧执行未进入 apply");

    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        controller.handover_proposal(handover_plan()),
    );
    let error = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap_err();
    assert!(error.contains("排空执行实例超时"), "{error}");
    assert_eq!(controller.state().generation, 1);
    assert_eq!(controller.state().version, "v1");
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Ready
    );
    assert!(controller.is_paused(), "排空超时后必须保持暂停");
    assert!(controller.active_alive());

    observation.flush().unwrap();
    let ready = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.worker_ready"
    });
    let first_v2_pid = ready.data["pid"].as_u64().unwrap() as u32;
    wait_pid_gone(first_v2_pid);
    let blocked = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.blocked"
    });
    assert_eq!(blocked.data["stage"], json!("drain"));
    assert_eq!(blocked.data["error"], json!("排空执行实例超时"));

    gate.release();
    let change_outcome = change_thread.join().unwrap().unwrap();
    change_outcome.result.unwrap();
    assert_eq!(applies.load(Ordering::Relaxed), 1);
    assert_eq!(
        decisions.get(&change_id).unwrap().unwrap().status,
        Status::Succeeded
    );

    let outcome = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap();
    outcome.result.unwrap();
    let state = controller.state();
    assert_eq!(state.generation, 2);
    assert_eq!(state.version, "v2");
    assert!(!controller.is_paused());
    assert!(controller.active_alive());
    wait_pid_gone(v1_handle.pid);
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v2", "v2", 2))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let completed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.completed"
    });
    assert_eq!(completed.status, "ok");
    assert_no_credentials(&observer.addr);
}

#[tokio::test]
async fn unknown_change_blocks_handover_and_replay_while_tools_keep_running() {
    let scratch = Scratch::new("unknown");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink.clone(),
            &observer.addr,
            Duration::from_secs(5),
        ),
    )
    .unwrap();
    let v1_handle = controller.active();
    let decisions_arc: Arc<dyn DecisionService> = decisions.clone();
    let growth = prepare_growth(&scratch.0, decisions_arc);
    growth
        .catalog()
        .set_execution_entry(controller.execution_entry())
        .unwrap();
    growth.catalog().set_execution_observer(sink);

    let (unknown_id, unknown_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 3, "handover-session"),
    );
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
        actual: unknown_grant.change.clone(),
        applies: applies.clone(),
        gate: None,
    };
    let lossy = LoseConsumeAck {
        decisions: decisions.clone(),
        controller: controller.clone(),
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

    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        controller.handover_proposal(handover_plan()),
    );
    let error = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap_err();
    assert!(error.contains("结果未知"), "{error}");
    assert_eq!(controller.state().generation, 1);
    assert_eq!(controller.state().version, "v1");
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), controller.state());
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Ready
    );
    assert!(controller.is_paused(), "结果未知时必须保持暂停");
    assert!(!controller.active_alive());

    observation.flush().unwrap();
    let blocked = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.blocked"
    });
    assert_eq!(blocked.data["stage"], json!("drain"));
    assert_eq!(blocked.data["error"], json!("当前执行实例结果未知，禁止切换"));
    assert!(!remote_facts(&observer.addr, "handover").iter().any(|fact| {
        fact.operation_id == handover_id && fact.kind == "handover.worker_ready"
    }));
    let unknown_fact = wait_fact(&observer.addr, "execution", |fact| {
        fact.operation_id == unknown_id && fact.kind == "execution.unknown"
    });
    assert_eq!(unknown_fact.status, "unknown");
    assert!(remote_facts(&observer.addr, "execution")
        .iter()
        .all(|fact| fact.operation_id != unknown_id || fact.kind != "execution.apply"));

    let (fresh_id, fresh_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 4, "handover-session"),
    );
    let fresh_applies = Arc::new(AtomicUsize::new(0));
    let fresh_capability = CountingCapability {
        actual: fresh_grant.change.clone(),
        applies: fresh_applies.clone(),
        gate: None,
    };
    let paused_error = controller
        .execute_change(
            &v1_handle,
            &fresh_grant,
            decisions.as_ref(),
            &fresh_capability,
        )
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
    assert_eq!(
        run_scale_agent(&growth, "乘以 2", "16").await,
        RunOutcome::Completed
    );
    assert_no_credentials(&observer.addr);
}

#[test]
fn v2_takeover_failure_is_blocked_and_authorized_rollback_uses_new_generation() {
    let scratch = Scratch::new("takeover");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let hook = Arc::new(KillOnActivated::new(handover_facts));
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            hook.clone(),
            sink,
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let old_v1_handle = controller.active();
    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        controller.handover_proposal(handover_plan()),
    );
    let error = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap_err();
    assert!(error.contains("执行进程接管失败"), "{error}");
    let killed_v2 = hook.killed_pid().expect("未在激活后杀死 V2");
    let failed_state = controller.state();
    assert_eq!(failed_state.generation, 2);
    assert_eq!(failed_state.identity, "executor-v2");
    assert_eq!(failed_state.version, "v2");
    assert_eq!(failed_state.active_pid, killed_v2);
    assert_eq!(
        FileHandoverStore::new(&state_path).load().unwrap(),
        failed_state
    );
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v2", "v2", 2)),
        "决策端实际代次必须作为权威记录保留"
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert!(controller.is_paused());
    assert!(!controller.active_alive());
    assert!(
        pid_exists(old_v1_handle.pid),
        "接管失败时旧 V1 进程应保留，但其句柄不得生效"
    );
    wait_pid_gone(killed_v2);

    let (blocked_id, blocked_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 3, "handover-session"),
    );
    let blocked_applies = Arc::new(AtomicUsize::new(0));
    let blocked_capability = CountingCapability {
        actual: blocked_grant.change.clone(),
        applies: blocked_applies.clone(),
        gate: None,
    };
    let paused = controller
        .execute_change(
            &old_v1_handle,
            &blocked_grant,
            decisions.as_ref(),
            &blocked_capability,
        )
        .unwrap_err();
    assert!(paused.contains("暂停"), "{paused}");
    assert_eq!(blocked_applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&blocked_id).unwrap().unwrap().status,
        Status::Ready
    );

    let denied = decisions
        .decide(controller.rollback_proposal(rollback_plan(
            "v2",
            "v3",
            2,
            &handover_id,
        )))
        .unwrap();
    assert_eq!(denied.record.status, Status::Denied);
    assert!(denied.authorization.is_none());
    let wrong_owner = controller.rollback_proposal(rollback_plan(
        "v2",
        "v1",
        2,
        "wrong-handover-id",
    ));
    let (wrong_id, wrong_grant) = decide_grant(decisions.as_ref(), wrong_owner);
    let error = controller
        .execute_recovery(&wrong_grant, decisions.as_ref())
        .unwrap_err();
    assert!(error.contains("回滚范围未获预授权"), "{error}");
    assert_eq!(
        decisions.get(&wrong_id).unwrap().unwrap().status,
        Status::Ready
    );
    assert_eq!(controller.state(), failed_state);
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v2", "v2", 2))
    );

    let (rollback_id, rollback_grant) = decide_grant(
        decisions.as_ref(),
        controller.rollback_proposal(rollback_plan("v2", "v1", 2, &handover_id)),
    );
    let rejecting = RejectActivation {
        inner: decisions.clone(),
    };
    let rejected = controller
        .execute_recovery(&rollback_grant, &rejecting)
        .unwrap_err();
    assert!(rejected.contains("执行实例激活失败"), "{rejected}");
    assert_eq!(controller.state(), failed_state);
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v2", "v2", 2))
    );
    assert_eq!(
        decisions.get(&rollback_id).unwrap().unwrap().status,
        Status::Ready
    );
    assert!(
        controller.is_paused(),
        "接管失败的实例未恢复可用前必须保持暂停"
    );
    let outcome = controller
        .execute_recovery(&rollback_grant, decisions.as_ref())
        .unwrap();
    outcome.result.unwrap();
    let state = controller.state();
    assert_eq!(state.generation, 3);
    assert_eq!(state.identity, "executor-v1");
    assert_eq!(state.version, "v1");
    assert_eq!(state.previous_version.as_deref(), Some("v2"));
    assert_eq!(state.handover_decision_id.as_deref(), Some(rollback_id.as_str()));
    assert!(state.rollback_scope.is_empty());
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 3))
    );
    assert_eq!(
        decisions.get(&rollback_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let new_v1_handle = controller.active();
    assert_eq!(new_v1_handle.version, "v1");
    assert_eq!(new_v1_handle.generation, 3);
    assert_ne!(new_v1_handle.pid, old_v1_handle.pid);
    assert_ne!(new_v1_handle.pid, killed_v2);
    assert!(controller.active_alive());
    assert!(!controller.is_paused());
    wait_pid_gone(old_v1_handle.pid);

    let (fresh_id, fresh_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 4, "handover-session"),
    );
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

    observation.flush().unwrap();
    let blocked = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.blocked"
    });
    assert_eq!(blocked.data["stage"], json!("takeover"));
    assert_eq!(blocked.data["error"], json!("执行进程接管失败"));
    for kind in [
        "handover.rollback.started",
        "handover.rollback.worker_ready",
        "handover.rollback.paused",
        "handover.rollback.drained",
        "handover.rollback.activated",
        "handover.rollback.persisted",
        "handover.rollback.switched",
        "handover.rollback.completed",
    ] {
        let fact = wait_fact(&observer.addr, "handover", |fact| {
            fact.operation_id == rollback_id && fact.kind == kind
        });
        assert_eq!(
            fact.status,
            if kind.ends_with("started") { "started" } else { "ok" },
            "{kind}"
        );
    }
    let completed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == rollback_id && fact.kind == "handover.rollback.completed"
    });
    assert_eq!(completed.data["generation"], json!(3));
    assert_eq!(completed.data["to_version"], json!("v1"));
    assert_no_credentials(&observer.addr);
}

#[test]
fn active_instance_drives_handover_and_recovery_entry_is_explicit() {
    let scratch = Scratch::new("driver");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let v1_handle = controller.active();
    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        controller.handover_proposal(handover_plan()),
    );
    let outcome = controller
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap();
    outcome.result.unwrap();
    let v2_handle = controller.active();
    assert_eq!(v2_handle.version, "v2");
    assert_eq!(v2_handle.generation, 2);
    assert_ne!(v2_handle.pid, v1_handle.pid);
    wait_pid_gone(v1_handle.pid);

    observation.flush().unwrap();
    for kind in [
        "handover.started",
        "handover.worker_ready",
        "handover.paused",
        "handover.drained",
        "handover.persisted",
        "handover.activated",
        "handover.switched",
        "handover.completed",
    ] {
        let fact = wait_fact(&observer.addr, "handover", |fact| {
            fact.operation_id == handover_id && fact.kind == kind
        });
        assert_eq!(fact.data["driver_pid"], json!(v1_handle.pid), "{kind}");
        assert!(fact.data.get("driver").is_none(), "{kind}");
    }

    let (rollback_id, rollback_grant) = decide_grant(
        decisions.as_ref(),
        controller.rollback_proposal(rollback_plan("v2", "v1", 2, &handover_id)),
    );
    let error = controller
        .execute_recovery(&rollback_grant, decisions.as_ref())
        .unwrap_err();
    assert!(error.contains("仍可用"), "{error}");
    assert_eq!(controller.state().generation, 2);

    controller.kill_active_worker().unwrap();
    wait_pid_gone(v2_handle.pid);
    assert!(!controller.active_alive());
    let error = controller
        .execute_control(&rollback_grant, decisions.as_ref())
        .unwrap_err();
    assert!(error.contains("失效") && error.contains("禁止交接"), "{error}");
    assert!(!remote_facts(&observer.addr, "handover")
        .iter()
        .any(|fact| fact.operation_id == rollback_id));
    assert_eq!(
        decisions.get(&rollback_id).unwrap().unwrap().status,
        Status::Ready
    );

    let outcome = controller
        .execute_recovery(&rollback_grant, decisions.as_ref())
        .unwrap();
    outcome.result.unwrap();
    let state = controller.state();
    assert_eq!(state.generation, 3);
    assert_eq!(state.identity, "executor-v1");
    assert_eq!(state.version, "v1");
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 3))
    );
    assert_eq!(
        decisions.get(&rollback_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let new_v1 = controller.active();
    assert_eq!(new_v1.pid, state.active_pid);
    assert!(controller.active_alive());

    observation.flush().unwrap();
    for kind in [
        "handover.rollback.started",
        "handover.rollback.worker_ready",
        "handover.rollback.paused",
        "handover.rollback.drained",
        "handover.rollback.persisted",
        "handover.rollback.activated",
        "handover.rollback.switched",
        "handover.rollback.completed",
    ] {
        let fact = wait_fact(&observer.addr, "handover", |fact| {
            fact.operation_id == rollback_id && fact.kind == kind
        });
        assert_eq!(fact.data["driver"], json!("recovery"), "{kind}");
        assert!(fact.data.get("driver_pid").is_none(), "{kind}");
    }
    assert_no_credentials(&observer.addr);
}

#[test]
fn bypass_paths_and_overlapping_consumption_are_rejected() {
    let scratch = Scratch::new("bypass");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let controller = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink.clone(),
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let v1_handle = controller.active();
    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        controller.handover_proposal(handover_plan()),
    );
    let error = decisions
        .activate_execution_instance(&handover_grant)
        .unwrap_err();
    assert!(error.contains("准入尚未暂停"), "{error}");
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Ready
    );

    decisions.pause_execution_admission().unwrap();
    let error = decisions
        .activate_execution_instance(&handover_grant)
        .unwrap_err();
    assert!(error.contains("绑定"), "{error}");
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Ready
    );
    decisions.resume_execution_admission().unwrap();

    let (raw_id, raw_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 7, "handover-session"),
    );
    let raw_applies = Arc::new(AtomicUsize::new(0));
    let raw_capability = CountingCapability {
        actual: raw_grant.change.clone(),
        applies: raw_applies.clone(),
        gate: None,
    };
    let mut raw_registry = CapabilityRegistry::default();
    raw_registry.register("change", &raw_capability).unwrap();
    decisions.pause_execution_admission().unwrap();
    let error = v1_handle
        .client()
        .execute(&raw_grant, decisions.as_ref(), &raw_registry)
        .unwrap_err();
    assert!(error.contains("已暂停新增变更"), "{error}");
    assert_eq!(raw_applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&raw_id).unwrap().unwrap().status,
        Status::Ready
    );
    decisions.resume_execution_admission().unwrap();

    let (change_id, change_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 3, "handover-session"),
    );
    let gate = BlockGate::new();
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
        actual: change_grant.change.clone(),
        applies: applies.clone(),
        gate: Some(gate.clone()),
    };
    let change_controller = controller.clone();
    let change_decisions = decisions.clone();
    let change_handle = v1_handle.clone();
    let change_thread = std::thread::spawn(move || {
        change_controller.execute_change(
            &change_handle,
            &change_grant,
            change_decisions.as_ref(),
            &capability,
        )
    });
    assert!(gate.wait_entered(), "旧执行未进入 apply");
    assert_eq!(
        decisions.get(&change_id).unwrap().unwrap().status,
        Status::Consumed
    );
    decisions.pause_execution_admission_for(&handover_grant).unwrap();
    let error = decisions
        .activate_execution_instance(&handover_grant)
        .unwrap_err();
    assert!(error.contains("未完成的变更"), "{error}");
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );

    let handover_controller = controller.clone();
    let handover_decisions = decisions.clone();
    let handover_thread = std::thread::spawn(move || {
        handover_controller
            .execute_control(&handover_grant, handover_decisions.as_ref())
            .unwrap()
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while !controller.is_paused() {
        assert!(Instant::now() < deadline, "等待交接暂停超时");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!handover_thread.is_finished(), "旧执行未完成前不得切换");
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Ready
    );
    assert_eq!(controller.active().pid, v1_handle.pid);
    assert_eq!(applies.load(Ordering::Relaxed), 0);

    gate.release();
    let change_outcome = change_thread.join().unwrap().unwrap();
    change_outcome.result.unwrap();
    let handover_outcome = handover_thread.join().unwrap();
    handover_outcome.result.unwrap();
    assert_eq!(applies.load(Ordering::Relaxed), 1);
    assert_eq!(
        decisions.get(&change_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v2", "v2", 2))
    );
    let v2_handle = controller.active();
    assert_eq!(v2_handle.version, "v2");
    assert_eq!(v2_handle.generation, 2);
    wait_pid_gone(v1_handle.pid);

    let decisions_dyn: Arc<dyn DecisionService> = decisions.clone();
    let growth = prepare_growth(&scratch.0, decisions_dyn);
    let catalog = growth.catalog();
    let error = catalog
        .request_change(
            ToolChange::Update(definition(3)),
            Principal::new("model", "agent-model"),
        )
        .unwrap_err();
    assert!(error.contains("绑定"), "{error}");
    assert!(error.contains("独立执行进程"), "{error}");
    assert_eq!(catalog.definition("scale").unwrap().description, "乘以 2");
    assert_eq!(
        FileHandoverStore::new(&state_path).load().unwrap(),
        controller.state()
    );
    observation.flush().unwrap();
    assert_no_credentials(&observer.addr);
}

#[test]
fn restart_restores_persisted_instance_without_resetting_generation() {
    let scratch = Scratch::new("restart-normal");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let first = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts.clone(),
            sink.clone(),
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let first_handle = first.active();
    assert_eq!(first_handle.version, "v1");
    assert_eq!(first_handle.generation, 1);
    let (first_change_id, first_change_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 3, "restart-session"),
    );
    let first_applies = Arc::new(AtomicUsize::new(0));
    let first_capability = CountingCapability {
        actual: first_change_grant.change.clone(),
        applies: first_applies.clone(),
        gate: None,
    };
    let outcome = first
        .execute_change(
            &first_handle,
            &first_change_grant,
            decisions.as_ref(),
            &first_capability,
        )
        .unwrap();
    outcome.result.unwrap();
    assert_eq!(first_applies.load(Ordering::Relaxed), 1);
    assert_eq!(
        decisions.get(&first_change_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let persisted = first.state();
    drop(first);
    wait_pid_gone(first_handle.pid);
    assert_eq!(
        FileHandoverStore::new(&state_path).load().unwrap(),
        persisted
    );

    let second = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let state = second.state();
    assert_eq!(state.generation, 1);
    assert_eq!(state.identity, "executor-v1");
    assert_eq!(state.version, "v1");
    assert_eq!(state.previous_version, None);
    assert_ne!(state.active_pid, first_handle.pid);
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );
    assert!(second.active_alive());
    assert!(!second.is_paused());
    let second_handle = second.active();
    assert_eq!(second_handle.pid, state.active_pid);
    assert_eq!(second_handle.generation, 1);
    assert_eq!(second_handle.version, "v1");

    let (fresh_id, fresh_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 4, "restart-session"),
    );
    let fresh_applies = Arc::new(AtomicUsize::new(0));
    let fresh_capability = CountingCapability {
        actual: fresh_grant.change.clone(),
        applies: fresh_applies.clone(),
        gate: None,
    };
    let outcome = second
        .execute_change(
            &second_handle,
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

    observation.flush().unwrap();
    let recovered = wait_fact(&observer.addr, "handover", |fact| {
        fact.kind == "handover.recovered" && fact.data["pid"] == json!(second_handle.pid)
    });
    assert_eq!(recovered.status, "ok");
    assert_eq!(recovered.data["generation"], json!(1));
    assert_eq!(recovered.data["version"], json!("v1"));
    assert_no_credentials(&observer.addr);
}

#[test]
fn restart_after_handover_restores_target_version_generation() {
    let scratch = Scratch::new("restart-handover");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let first = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts.clone(),
            sink.clone(),
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let v1_handle = first.active();
    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        first.handover_proposal(handover_plan()),
    );
    let outcome = first
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap();
    outcome.result.unwrap();
    let v2_handle = first.active();
    let persisted = first.state();
    assert_eq!(persisted.generation, 2);
    assert_eq!(persisted.version, "v2");
    drop(first);
    wait_pid_gone(v2_handle.pid);
    wait_pid_gone(v1_handle.pid);
    assert_eq!(
        FileHandoverStore::new(&state_path).load().unwrap(),
        persisted
    );

    let second = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let state = second.state();
    assert_eq!(state.generation, 2);
    assert_eq!(state.identity, "executor-v2");
    assert_eq!(state.version, "v2");
    assert_eq!(state.previous_version.as_deref(), Some("v1"));
    assert_eq!(state.rollback_scope, vec!["v1".to_string()]);
    assert_eq!(
        state.handover_decision_id.as_deref(),
        Some(handover_id.as_str())
    );
    assert_eq!(state.active_pid, second.active().pid);
    assert_ne!(state.active_pid, v2_handle.pid);
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v2", "v2", 2))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert!(second.active_alive());
    assert!(!second.is_paused());
    let restored = second.active();
    assert_eq!(restored.identity, "executor-v2");
    assert_eq!(restored.version, "v2");
    assert_eq!(restored.generation, 2);

    let (change_id, change_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(2, 5, "restart-session"),
    );
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
        actual: change_grant.change.clone(),
        applies: applies.clone(),
        gate: None,
    };
    let stale_error = second
        .execute_change(
            &v1_handle,
            &change_grant,
            decisions.as_ref(),
            &capability,
        )
        .unwrap_err();
    assert!(stale_error.contains("失效"), "{stale_error}");
    assert_eq!(applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&change_id).unwrap().unwrap().status,
        Status::Ready
    );
    let outcome = second
        .execute_change(&restored, &change_grant, decisions.as_ref(), &capability)
        .unwrap();
    outcome.result.unwrap();
    assert_eq!(applies.load(Ordering::Relaxed), 1);
    assert_eq!(
        decisions.get(&change_id).unwrap().unwrap().status,
        Status::Succeeded
    );

    observation.flush().unwrap();
    let recovered = wait_fact(&observer.addr, "handover", |fact| {
        fact.kind == "handover.recovered" && fact.data["pid"] == json!(restored.pid)
    });
    assert_eq!(recovered.data["generation"], json!(2));
    assert_eq!(recovered.data["version"], json!("v2"));
    assert_no_credentials(&observer.addr);
}

#[test]
fn duplicate_start_while_controller_active_is_rejected() {
    let scratch = Scratch::new("duplicate");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (_observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let first = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts.clone(),
            sink.clone(),
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let handle = first.active();
    let persisted = first.state();
    let error = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .err()
    .expect("重复启动必须被拒绝");
    assert!(error.contains("重复启动"), "{error}");
    assert!(error.contains("已有活动执行实例"), "{error}");
    assert_eq!(
        FileHandoverStore::new(&state_path).load().unwrap(),
        persisted
    );
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );
    assert!(first.active_alive());
    assert_eq!(first.active().pid, handle.pid);

    let (change_id, change_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 3, "duplicate-session"),
    );
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
        actual: change_grant.change.clone(),
        applies: applies.clone(),
        gate: None,
    };
    let outcome = first
        .execute_change(&handle, &change_grant, decisions.as_ref(), &capability)
        .unwrap();
    outcome.result.unwrap();
    assert_eq!(applies.load(Ordering::Relaxed), 1);
    assert_eq!(
        decisions.get(&change_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert_eq!(
        FileHandoverStore::new(&state_path).load().unwrap(),
        first.state()
    );
    assert_no_credentials(&observer.addr);
}

#[test]
fn restart_recovers_confirmed_takeover_failure_and_rolls_back() {
    let scratch = Scratch::new("restart-confirmed");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let hook = Arc::new(KillOnActivated::new(handover_facts.clone()));
    let state_path = scratch.0.join("state.json");
    let first = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            hook.clone(),
            sink.clone(),
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let old_v1 = first.active();
    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        first.handover_proposal(handover_plan()),
    );
    let error = first
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap_err();
    assert!(error.contains("执行进程接管失败"), "{error}");
    let killed_v2 = hook.killed_pid().expect("未在激活后杀死 V2");
    let failed_state = first.state();
    assert_eq!(failed_state.generation, 2);
    assert_eq!(failed_state.version, "v2");
    assert!(first.is_paused());
    drop(first);
    wait_pid_gone(killed_v2);
    wait_pid_gone(old_v1.pid);

    let second = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let recovered_state = second.state();
    assert_eq!(recovered_state.generation, 2);
    assert_eq!(recovered_state.identity, "executor-v2");
    assert_eq!(recovered_state.version, "v2");
    assert_eq!(
        recovered_state.handover_decision_id.as_deref(),
        Some(handover_id.as_str())
    );
    assert_ne!(recovered_state.active_pid, killed_v2);
    assert_eq!(
        FileHandoverStore::new(&state_path).load().unwrap(),
        recovered_state
    );
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v2", "v2", 2))
    );
    assert!(second.is_paused());
    assert!(second.active_alive());
    assert!(decisions.execution_admission_paused().unwrap());
    let recovered_v2 = second.active();
    assert_eq!(recovered_v2.version, "v2");
    assert_eq!(recovered_v2.generation, 2);

    let (blocked_id, blocked_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(2, 3, "restart-session"),
    );
    let blocked_applies = Arc::new(AtomicUsize::new(0));
    let blocked_capability = CountingCapability {
        actual: blocked_grant.change.clone(),
        applies: blocked_applies.clone(),
        gate: None,
    };
    let paused = second
        .execute_change(
            &recovered_v2,
            &blocked_grant,
            decisions.as_ref(),
            &blocked_capability,
        )
        .unwrap_err();
    assert!(paused.contains("暂停"), "{paused}");
    assert_eq!(blocked_applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&blocked_id).unwrap().unwrap().status,
        Status::Ready
    );

    let (rollback_id, rollback_grant) = decide_grant(
        decisions.as_ref(),
        second.rollback_proposal(rollback_plan("v2", "v1", 2, &handover_id)),
    );
    let outcome = second
        .execute_control(&rollback_grant, decisions.as_ref())
        .unwrap();
    outcome.result.unwrap();
    let state = second.state();
    assert_eq!(state.generation, 3);
    assert_eq!(state.identity, "executor-v1");
    assert_eq!(state.version, "v1");
    assert_eq!(state.previous_version.as_deref(), Some("v2"));
    assert_eq!(
        state.handover_decision_id.as_deref(),
        Some(rollback_id.as_str())
    );
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 3))
    );
    assert_eq!(
        decisions.get(&rollback_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert!(second.active_alive());
    assert!(!second.is_paused());
    wait_pid_gone(recovered_v2.pid);

    observation.flush().unwrap();
    let completed = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == rollback_id && fact.kind == "handover.rollback.completed"
    });
    assert_eq!(completed.data["driver_pid"], json!(recovered_v2.pid));
    assert_eq!(completed.data["generation"], json!(3));
    assert_no_credentials(&observer.addr);
}

#[test]
fn restart_preserves_unknown_execution_and_blocks_replay() {
    let scratch = Scratch::new("restart-unknown");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let first = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts.clone(),
            sink.clone(),
            &observer.addr,
            Duration::from_secs(5),
        ),
    )
    .unwrap();
    let old_handle = first.active();
    let (unknown_id, unknown_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 3, "restart-session"),
    );
    let applies = Arc::new(AtomicUsize::new(0));
    let capability = CountingCapability {
        actual: unknown_grant.change.clone(),
        applies: applies.clone(),
        gate: None,
    };
    let lossy = LoseConsumeAck {
        decisions: decisions.clone(),
        controller: first.clone(),
    };
    let error = first
        .execute_change(&old_handle, &unknown_grant, &lossy, &capability)
        .unwrap_err();
    assert!(!error.is_empty());
    drop(lossy);
    assert_eq!(applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&unknown_id).unwrap().unwrap().status,
        Status::Consumed
    );
    drop(first);
    wait_pid_gone(old_handle.pid);

    let second = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_secs(5),
        ),
    )
    .unwrap();
    let state = second.state();
    assert_eq!(state.generation, 1);
    assert_eq!(state.version, "v1");
    assert_ne!(state.active_pid, old_handle.pid);
    assert!(second.active_alive());
    assert!(second.is_paused());
    let restored = second.active();

    let replay_error = second
        .execute_change(
            &restored,
            &unknown_grant,
            decisions.as_ref(),
            &capability,
        )
        .unwrap_err();
    assert!(replay_error.contains("暂停"), "{replay_error}");
    assert_eq!(applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&unknown_id).unwrap().unwrap().status,
        Status::Consumed
    );

    let (fresh_id, fresh_grant) = decide_grant(
        decisions.as_ref(),
        tool_proposal(1, 4, "restart-session"),
    );
    let fresh_applies = Arc::new(AtomicUsize::new(0));
    let fresh_capability = CountingCapability {
        actual: fresh_grant.change.clone(),
        applies: fresh_applies.clone(),
        gate: None,
    };
    let paused_error = second
        .execute_change(
            &restored,
            &fresh_grant,
            decisions.as_ref(),
            &fresh_capability,
        )
        .unwrap_err();
    assert!(paused_error.contains("暂停"), "{paused_error}");
    assert_eq!(fresh_applies.load(Ordering::Relaxed), 0);
    assert_eq!(
        decisions.get(&fresh_id).unwrap().unwrap().status,
        Status::Ready
    );

    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        second.handover_proposal(handover_plan()),
    );
    let error = second
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap_err();
    assert!(error.contains("结果未知"), "{error}");
    assert_eq!(second.state().generation, 1);
    assert_eq!(second.state().version, "v1");
    assert_eq!(
        FileHandoverStore::new(&state_path).load().unwrap(),
        second.state()
    );
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Ready
    );
    observation.flush().unwrap();
    let blocked = wait_fact(&observer.addr, "handover", |fact| {
        fact.operation_id == handover_id && fact.kind == "handover.blocked"
    });
    assert_eq!(blocked.data["error"], json!("当前执行实例结果未知，禁止切换"));
    assert!(!remote_facts(&observer.addr, "handover").iter().any(|fact| {
        fact.operation_id == handover_id && fact.kind == "handover.worker_ready"
    }));
    assert_no_credentials(&observer.addr);
}

#[test]
fn restart_reverts_confirmed_unapplied_handover_record() {
    let scratch = Scratch::new("restart-revert");
    let observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let decisions = authority(&scratch.0);
    activate_initial(decisions.as_ref(), &instance("executor-v1", "v1", 1));
    let (observation, handover_facts, sink) = observe(&observer.addr);
    let state_path = scratch.0.join("state.json");
    let first = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts.clone(),
            sink.clone(),
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let old_v1 = first.active();
    let (handover_id, handover_grant) = decide_grant(
        decisions.as_ref(),
        first.handover_proposal(handover_plan()),
    );
    drop(first);
    wait_pid_gone(old_v1.pid);

    decisions
        .pause_execution_admission_for(&handover_grant)
        .unwrap();
    let crashed = HandoverState {
        generation: 2,
        identity: "executor-v2".into(),
        version: "v2".into(),
        active_pid: old_v1.pid,
        previous_version: Some("v1".into()),
        handover_decision_id: Some(handover_id.clone()),
        rollback_scope: vec!["v1".into()],
    };
    FileHandoverStore::new(&state_path)
        .save(&crashed)
        .unwrap();

    let second = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        handover_config(
            handover_facts,
            sink,
            &observer.addr,
            Duration::from_secs(10),
        ),
    )
    .unwrap();
    let state = second.state();
    assert_eq!(state.generation, 1);
    assert_eq!(state.identity, "executor-v1");
    assert_eq!(state.version, "v1");
    assert_ne!(state.active_pid, old_v1.pid);
    assert_eq!(state.previous_version, None);
    assert_eq!(state.handover_decision_id, None);
    assert!(state.rollback_scope.is_empty());
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v1", "v1", 1))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Ready
    );
    assert!(second.is_paused());
    assert!(second.active_alive());
    let reverted_v1 = second.active();
    assert_eq!(reverted_v1.version, "v1");
    assert_eq!(reverted_v1.generation, 1);

    let outcome = second
        .execute_control(&handover_grant, decisions.as_ref())
        .unwrap();
    outcome.result.unwrap();
    let state = second.state();
    assert_eq!(state.generation, 2);
    assert_eq!(state.identity, "executor-v2");
    assert_eq!(state.version, "v2");
    assert_eq!(FileHandoverStore::new(&state_path).load().unwrap(), state);
    assert_eq!(
        decisions.execution_instance().unwrap(),
        Some(instance("executor-v2", "v2", 2))
    );
    assert_eq!(
        decisions.get(&handover_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert!(second.active_alive());
    assert!(!second.is_paused());
    wait_pid_gone(reverted_v1.pid);

    observation.flush().unwrap();
    let recovered = wait_fact(&observer.addr, "handover", |fact| {
        fact.kind == "handover.recovered" && fact.data["reconciled"] == json!(true)
    });
    assert_eq!(recovered.data["generation"], json!(1));
    assert_eq!(recovered.data["version"], json!("v1"));
    assert_no_credentials(&observer.addr);
}

#[test]
fn restart_rejects_second_worker_while_persisted_pid_is_alive() {
    let scratch = Scratch::new("restart-orphan");
    let decisions = authority(&scratch.0);
    let initial = instance("executor-v1", "v1", 1);
    activate_initial(decisions.as_ref(), &initial);
    let state_path = scratch.0.join("state.json");
    let orphan = spawn_live_worker(&initial);
    let state = HandoverState {
        generation: 1,
        identity: "executor-v1".into(),
        version: "v1".into(),
        active_pid: orphan.pid(),
        previous_version: None,
        handover_decision_id: None,
        rollback_scope: Vec::new(),
    };
    let store = FileHandoverStore::new(&state_path);
    let owner_path = store.ownership_path().unwrap();
    store.save(&state).unwrap();

    let error = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        HandoverConfig::default(),
    )
    .err()
    .expect("旧执行进程仍存活时必须拒绝重复启动");
    assert!(error.contains("已有活动执行实例"), "{error}");
    assert_eq!(
        FileHandoverStore::new(&state_path).load().unwrap(),
        state
    );
    assert_eq!(decisions.execution_instance().unwrap(), Some(initial));
    assert!(owner_path.exists());
    let again = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        HandoverConfig::default(),
    )
    .err()
    .expect("祖先进程仍存活时再次恢复仍须拒绝");
    assert!(again.contains("已有活动执行实例"), "{again}");
}

#[test]
fn restart_rejects_unconfirmed_record_mismatch() {
    let scratch = Scratch::new("restart-mismatch");
    let decisions = authority(&scratch.0);
    let initial = instance("executor-v1", "v1", 1);
    activate_initial(decisions.as_ref(), &initial);
    let state_path = scratch.0.join("state.json");
    let state = HandoverState {
        generation: 2,
        identity: "executor-v2".into(),
        version: "v2".into(),
        active_pid: 0,
        previous_version: Some("v1".into()),
        handover_decision_id: Some("missing-handover".into()),
        rollback_scope: vec!["v1".into()],
    };
    let store = FileHandoverStore::new(&state_path);
    let owner_path = store.ownership_path().unwrap();
    store.save(&state).unwrap();

    let error = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        HandoverConfig::default(),
    )
    .err()
    .expect("无法确认代次的记录必须拒绝自动恢复");
    assert!(error.contains("无法确认实际代次"), "{error}");
    assert_eq!(
        FileHandoverStore::new(&state_path).load().unwrap(),
        state
    );
    assert_eq!(decisions.execution_instance().unwrap(), Some(initial));
    assert!(owner_path.exists());
    let again = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        HandoverConfig::default(),
    )
    .err()
    .expect("代次不一致时再次恢复仍须拒绝");
    assert!(again.contains("无法确认实际代次"), "{again}");
}

#[test]
fn concurrent_processes_racing_stale_recovery_only_one_succeeds() {
    let scratch = Scratch::new("restart-race");
    let decisions = authority(&scratch.0);
    let initial = instance("executor-v1", "v1", 1);
    activate_initial(decisions.as_ref(), &initial);
    let state_path = scratch.0.join("state.json");
    let decision_db = scratch.0.join("decisions.sqlite");

    let old_worker = spawn_live_worker(&initial);
    let dead_pid = old_worker.pid();
    drop(old_worker);
    wait_pid_gone(dead_pid);

    let state = HandoverState {
        generation: 1,
        identity: "executor-v1".into(),
        version: "v1".into(),
        active_pid: dead_pid,
        previous_version: None,
        handover_decision_id: None,
        rollback_scope: Vec::new(),
    };
    let store = FileHandoverStore::new(&state_path);
    store.save(&state).unwrap();
    let owner_path = store.ownership_path().unwrap();
    std::fs::write(&owner_path, format!("{dead_pid}\nstale\n")).unwrap();

    let mut first = RecoveryChild::spawn(&state_path, &decision_db, &initial);
    assert_eq!(first.line("first"), "ready");
    let mut second = RecoveryChild::spawn(&state_path, &decision_db, &initial);
    assert_eq!(second.line("second"), "ready");

    {
        let first_stdin = first.stdin.as_mut().unwrap();
        let second_stdin = second.stdin.as_mut().unwrap();
        let barrier = Barrier::new(3);
        std::thread::scope(|scope| {
            let one = scope.spawn(|| {
                use std::io::Write;
                barrier.wait();
                let _ = writeln!(first_stdin, "go");
                let _ = first_stdin.flush();
            });
            let two = scope.spawn(|| {
                use std::io::Write;
                barrier.wait();
                let _ = writeln!(second_stdin, "go");
                let _ = second_stdin.flush();
            });
            barrier.wait();
            one.join().unwrap();
            two.join().unwrap();
        });
    }

    let first_line = first.line("first");
    let second_line = second.line("second");
    let mut succeeded = Vec::new();
    let mut rejected = Vec::new();
    for line in [&first_line, &second_line] {
        if line.starts_with("ok ") {
            succeeded.push(line.as_str());
        } else if line.starts_with("error ") {
            rejected.push(line.as_str());
        } else {
            panic!("意外的交接恢复夹具输出：{line}");
        }
    }
    assert_eq!(
        succeeded.len(),
        1,
        "必须只有一个进程恢复成功：{first_line:?} / {second_line:?}"
    );
    assert_eq!(
        rejected.len(),
        1,
        "另一个进程必须被拒绝：{first_line:?} / {second_line:?}"
    );
    assert!(rejected[0].contains("已有活动执行实例"), "{}", rejected[0]);

    let mut fields = succeeded[0].split_whitespace();
    assert_eq!(fields.next(), Some("ok"));
    let winner_pid: u32 = fields.next().unwrap().parse().unwrap();
    let winner_generation: u64 = fields.next().unwrap().parse().unwrap();
    let winner_version = fields.next().unwrap();
    assert_eq!(winner_generation, 1);
    assert_eq!(winner_version, "v1");
    assert_ne!(winner_pid, dead_pid);

    let recovered = FileHandoverStore::new(&state_path).load().unwrap();
    assert_eq!(recovered.generation, 1);
    assert_eq!(recovered.identity, "executor-v1");
    assert_eq!(recovered.version, "v1");
    assert_eq!(recovered.active_pid, winner_pid);
    assert_eq!(decisions.execution_instance().unwrap(), Some(initial));
    assert!(owner_path.exists());
    let owner_content = std::fs::read_to_string(&owner_path).unwrap();
    assert!(!owner_content.contains("stale"), "{owner_content}");

    if first_line.starts_with("ok ") {
        first.send_line("exit-without-drop");
        assert!(first.wait().success());
        assert!(second.wait().success());
    } else {
        second.send_line("exit-without-drop");
        assert!(second.wait().success());
        assert!(first.wait().success());
    }
    kill_pid(winner_pid);
    wait_pid_gone(winner_pid);
    assert!(owner_path.exists());

    let restarted = HandoverController::start(
        decisions.as_ref(),
        Arc::new(FileHandoverStore::new(&state_path)),
        programs(),
        "v1",
        HandoverConfig::default(),
    )
    .unwrap();
    let restored_pid = restarted.state().active_pid;
    assert_eq!(restored_pid, restarted.active().pid);
    assert_eq!(restarted.state().generation, 1);
    drop(restarted);
    wait_pid_gone(restored_pid);
    assert!(owner_path.exists());
}
