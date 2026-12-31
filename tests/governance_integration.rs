//! Real Agent Loop and observer process. Unix also runs the decision service.
//! The execution-ipc cases launch the worker on both Windows and Unix.

#![cfg(any(unix, feature = "execution-ipc"))]

use std::cell::Cell;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fasthi_loop::authority_contracts::DecisionService;
#[cfg(unix)]
use fasthi_loop::decision_authority::ipc::DecisionClient;
use fasthi_loop::decision_authority::{Change, Principal, Proposal, References, Status, Target};
use fasthi_loop::execution_authority::Capability;
#[cfg(unix)]
use fasthi_loop::execution_authority::ExecutionAuthority;
use fasthi_loop::observability::{Fact, FactQuery, FactQueryTransport, TcpFactTransport};
#[cfg(unix)]
use fasthi_loop::observability::{Observation, ObservationConfig};
use fasthi_loop::tool_management::{Executors, Growth, QuickJs, ToolDefinition};
#[cfg(unix)]
use fasthi_loop::tool_management::{JsonToolStore, ToolCatalog, ToolStore};
use fasthi_loop::{
    Agent, CancelToken, DoneReason, Model, ModelError, ModelEvent, ModelRequest, ModelStream, Msg,
    RunOutcome, ToolCall,
};
use futures_util::stream;
use serde_json::{json, Value};

#[cfg(unix)]
const CLIENT_ID: &str = "fasthi-runtime";
#[cfg(unix)]
const TOKEN: [u8; 32] = [0x5a; 32];
#[cfg(unix)]
const TOKEN_HEX: &str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";
#[cfg(unix)]
const PROPOSERS: &str = "model:agent-model,system:tool_catalog,user:test-operator";

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let directory = std::env::temp_dir().join(format!(
            "fasti-governance-{name}-{}-{now}-{sequence}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        #[cfg(unix)]
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        Self(directory)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[cfg(unix)]
struct DecisionProcess {
    dir: Scratch,
    child: Option<Child>,
}

#[cfg(unix)]
impl DecisionProcess {
    fn new(name: &str) -> Self {
        Self {
            dir: Scratch::new(name),
            child: None,
        }
    }

    fn socket(&self) -> PathBuf {
        self.dir.0.join("decision.sock")
    }

    fn db(&self) -> PathBuf {
        self.dir.0.join("decisions.sqlite")
    }

    fn ready(&self) -> PathBuf {
        self.dir.0.join("ready")
    }

    fn start(&mut self) {
        assert!(self.child.is_none());
        let _ = std::fs::remove_file(self.ready());
        let _ = std::fs::remove_file(self.socket());
        let mut command = Command::new(env!("CARGO_BIN_EXE_fasti-decision-fixture"));
        command.env_clear();
        command.env("FASTI_DECISION_DB", self.db());
        command.env("FASTI_DECISION_SOCKET", self.socket());
        command.env("FASTI_DECISION_CLIENT_ID", CLIENT_ID);
        command.env("FASTI_DECISION_TOKEN", TOKEN_HEX);
        command.env("FASTI_DECISION_PROPOSERS", PROPOSERS);
        command.env("FASTI_DECISION_TTL_SECS", "60");
        command.env("FASTI_DECISION_READY_FILE", self.ready());
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let mut child = command.spawn().expect("启动决策进程失败");
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if self.ready().exists() {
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
        self.child = Some(child);
    }

    fn client(&self) -> DecisionClient {
        DecisionClient::new(self.socket(), CLIENT_ID, TOKEN)
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = std::fs::remove_file(self.socket());
        let _ = std::fs::remove_file(self.ready());
    }
}

#[cfg(unix)]
impl Drop for DecisionProcess {
    fn drop(&mut self) {
        self.stop();
    }
}

struct ObserverProcess {
    child: Child,
    addr: String,
}

impl ObserverProcess {
    fn spawn(directory: &std::path::Path) -> Self {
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
        Self { child, addr }
    }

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

fn remote_facts(addr: &str, module: &str) -> Vec<Fact> {
    let mut transport = TcpFactTransport::new(addr);
    transport
        .query(&FactQuery::new().module(module).limit(1000))
        .unwrap()
        .facts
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

#[cfg(unix)]
/// Test adapter around a real ToolCatalog. `available` models an execution capability that is
/// temporarily absent; the capability itself only applies the exact approved update.
struct ToolUpdateCapability {
    catalog: ToolCatalog,
    definition: ToolDefinition,
    actual: Change,
    available: AtomicBool,
    applied: AtomicUsize,
}

#[cfg(unix)]
impl Capability for ToolUpdateCapability {
    fn supports(&self, change: &Change) -> bool {
        self.available.load(Ordering::Acquire) && change == &self.actual
    }

    fn current(&self, _: &Change) -> Result<Change, String> {
        Ok(self.actual.clone())
    }

    fn apply(&self, actual: &Change, acceptance: &Value) -> Result<(), String> {
        assert_eq!(actual, &self.actual);
        assert_eq!(acceptance, &json!({"status":"applied"}));
        self.applied.fetch_add(1, Ordering::Relaxed);
        self.catalog.update(self.definition.clone())
    }
}

#[cfg(unix)]
struct ScaleModel {
    description: &'static str,
    expected: &'static str,
    step: Cell<usize>,
}

#[cfg(unix)]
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
                            Some(
                                serde_json::from_str::<serde_json::Value>(content).unwrap()["data"]
                                    .to_string(),
                            )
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

fn update_proposal() -> Proposal {
    Proposal {
        proposer: Principal::new("model", "agent-model"),
        change: Change {
            scope: "governance-session".into(),
            operation: "update_tool".into(),
            target: Target {
                kind: "tool".into(),
                id: "scale".into(),
                version: Some(1),
            },
            payload: serde_json::to_value(definition(3)).unwrap(),
        },
        references: References {
            call_id: Some("update-call".into()),
            ..References::default()
        },
    }
}

#[cfg(unix)]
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
#[tokio::test]
async fn three_power_acceptance_restores_capability_with_same_grant_and_decision_id() {
    let scratch = Scratch::new("workflow");
    let mut observer = ObserverProcess::spawn(&scratch.0.join("facts"));
    let observer_addr = observer.addr.clone();
    let mut decisions = DecisionProcess::new("workflow");
    decisions.start();
    assert_eq!(
        std::fs::metadata(decisions.socket())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    let observation = Observation::connect(
        &observer_addr,
        ObservationConfig {
            transport_attempts: 3,
            transport_retry_delay_ms: 20,
            ..ObservationConfig::default()
        },
    )
    .unwrap();
    let trace = observation.agent("governance-runtime");

    // Pre-seed one real QuickJS tool and verify the Agent Loop can use it.
    let saved = JsonToolStore(scratch.0.join("tools.json"));
    saved.save(&definition(2)).unwrap();
    let mut growth = Growth::new(executors());
    growth
        .restore(Box::new(JsonToolStore(saved.0.clone())))
        .unwrap();
    let catalog = growth.catalog();
    catalog.set_lifecycle_sink(Arc::new(trace.clone()));
    assert_eq!(catalog.get("scale").unwrap().version, Some(1));
    assert_eq!(
        catalog
            .get("scale")
            .unwrap()
            .definition
            .unwrap()
            .description,
        "乘以 2"
    );
    assert_eq!(
        run_scale_agent(&growth, "乘以 2", "16").await,
        RunOutcome::Completed
    );

    let client = decisions.client();
    assert!(!client.is_paused());
    let decision = client.decide(update_proposal()).unwrap();
    assert_eq!(decision.record.status, Status::Ready);
    let decision_id = decision.record.id.clone();
    let grant = decision.authorization.expect("更新提案应获批");
    assert_eq!(grant.decision_id(), decision_id);

    let capability = ToolUpdateCapability {
        catalog: catalog.clone(),
        definition: definition(3),
        actual: grant.change.clone(),
        available: AtomicBool::new(false),
        applied: AtomicUsize::new(0),
    };
    let execution = ExecutionAuthority::new(&client).with_observer(Arc::new(trace.clone()));

    // Capability is deliberately unavailable: nothing is consumed and no tool changes.
    let error = execution
        .execute(&grant, &[&capability])
        .err()
        .expect("缺少执行能力时必须失败");
    assert_eq!(error, "缺少匹配的执行能力");
    assert_eq!(capability.applied.load(Ordering::Relaxed), 0);
    assert_eq!(catalog.get("scale").unwrap().version, Some(1));
    assert_eq!(
        catalog
            .get("scale")
            .unwrap()
            .definition
            .unwrap()
            .description,
        "乘以 2"
    );
    assert_eq!(
        client.get(&decision_id).unwrap().unwrap().status,
        Status::Ready
    );

    observation.flush().unwrap();
    let facts = remote_facts(&observer_addr, "execution");
    let failed = facts
        .iter()
        .find(|fact| fact.operation_id == decision_id && fact.kind == "execution.select")
        .expect("观察进程缺少执行失败事实");
    assert_eq!(failed.status, "error");
    assert_eq!(
        failed.data.get("decision_id").and_then(Value::as_str),
        Some(decision_id.as_str())
    );
    assert_eq!(
        failed.data.get("stage").and_then(Value::as_str),
        Some("select")
    );
    assert_eq!(
        failed.error.as_ref().map(|error| error.message.as_str()),
        Some("缺少匹配的执行能力")
    );
    assert!(!facts
        .iter()
        .any(|fact| fact.operation_id == decision_id && fact.kind == "execution.apply"));

    // Restore the same capability and execute the same valid authorization once.
    capability.available.store(true, Ordering::Release);
    let outcome = execution.execute(&grant, &[&capability]).unwrap();
    outcome.result.unwrap();
    assert!(outcome.record_error.is_none());
    assert_eq!(capability.applied.load(Ordering::Relaxed), 1);
    assert_eq!(catalog.get("scale").unwrap().version, Some(2));
    assert_eq!(
        catalog
            .get("scale")
            .unwrap()
            .definition
            .unwrap()
            .description,
        "乘以 3"
    );
    assert_eq!(
        client.get(&decision_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert_eq!(
        run_scale_agent(&growth, "乘以 3", "24").await,
        RunOutcome::Completed
    );

    // Reusing the consumed authorization is rejected and cannot apply a second update.
    let repeated = execution
        .execute(&grant, &[&capability])
        .err()
        .expect("重复执行必须被拒绝");
    assert!(repeated.contains("已消费"), "{repeated}");
    assert_eq!(capability.applied.load(Ordering::Relaxed), 1);
    assert_eq!(catalog.get("scale").unwrap().version, Some(2));
    assert_eq!(
        client.get(&decision_id).unwrap().unwrap().status,
        Status::Succeeded
    );

    observation.flush().unwrap();
    let facts = remote_facts(&observer_addr, "execution");
    let applied = facts
        .iter()
        .find(|fact| fact.operation_id == decision_id && fact.kind == "execution.apply")
        .expect("观察进程缺少执行成功事实");
    assert_eq!(applied.status, "ok");
    assert_eq!(
        applied.data.get("decision_id").and_then(Value::as_str),
        Some(decision_id.as_str())
    );
    let rejected = facts
        .iter()
        .find(|fact| fact.operation_id == decision_id && fact.kind == "execution.consume")
        .expect("观察进程缺少重复执行拒绝事实");
    assert_eq!(rejected.status, "error");
    assert_eq!(
        rejected.data.get("decision_id").and_then(Value::as_str),
        Some(decision_id.as_str())
    );
    let records = client.recent(10).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].id, decision_id);
    assert_eq!(records[0].status, Status::Succeeded);
    for fact in facts.iter().filter(|fact| fact.operation_id == decision_id) {
        let serialized = fact.json_value().to_string();
        assert!(!serialized.contains(TOKEN_HEX), "{serialized}");
        assert!(!serialized.contains("\"token\""), "{serialized}");
        assert!(!serialized.contains("\"authorization\""), "{serialized}");
        assert!(!serialized.contains("\"receipt\""), "{serialized}");
    }
    let serialized = serde_json::to_string(&records).unwrap();
    assert!(!serialized.contains(TOKEN_HEX), "{serialized}");
    assert!(!serialized.contains("\"token\""), "{serialized}");

    observation.flush().unwrap();
    drop(observation);
    observer.stop();
    decisions.stop();
}

#[cfg(feature = "execution-ipc")]
#[path = "support/execution_process.rs"]
mod execution_process;
