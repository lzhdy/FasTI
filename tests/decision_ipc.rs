#![cfg(unix)]

use std::cell::Cell;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fasthi_loop::authority_contracts::{
    ApplicationRelation, ApplicationRelationKind, ApplicationStatus, Change, DecisionPort,
    DecisionService, ExecutionReport, GrowthApplication, GrowthApplicationFields,
    GrowthFeedbackStatus, GrowthPermission, Receipt, ScreeningIssueCode,
};
use fasthi_loop::decision_authority::ipc::DecisionClient;
use fasthi_loop::decision_authority::{
    Principal, Proposal, References, SessionFeedbackRouter, Status, Target,
};
use fasthi_loop::execution_authority::{Capability, ExecutionAuthority};
use fasthi_loop::observability::{FactQuery, Observation};
use fasthi_loop::tool_management::{
    Executors, Growth, JsonToolStore, QuickJs, ToolChange, ToolDefinition, ToolStore,
};
use fasthi_loop::{
    Agent, CancelToken, DoneReason, Model, ModelError, ModelEvent, ModelRequest, ModelStream, Msg,
    RunOutcome, ToolCall, ToolCtx,
};
use futures_util::stream;
use serde_json::json;

const CLIENT_ID: &str = "fasthi-runtime";
const TOKEN: [u8; 32] = [0x5a; 32];
const TOKEN_HEX: &str = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a";
const PROPOSERS: &str = "model:agent-model,system:tool_catalog,user:test-operator";

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "fasti-decision-ipc-{name}-{}-{now}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        Self(directory)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Fixture {
    dir: Scratch,
    child: Option<Child>,
    crash_after: Option<&'static str>,
    proposers: Option<&'static str>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        Self {
            dir: Scratch::new(name),
            child: None,
            crash_after: None,
            proposers: None,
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

    fn client(&self) -> DecisionClient {
        DecisionClient::new(self.socket(), CLIENT_ID, TOKEN)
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
        command.env(
            "FASTI_DECISION_PROPOSERS",
            self.proposers.unwrap_or(PROPOSERS),
        );
        command.env("FASTI_DECISION_TTL_SECS", "20");
        command.env("FASTI_DECISION_READY_FILE", self.ready());
        if let Some(mode) = self.crash_after {
            command.env("FASTI_DECISION_CRASH_AFTER", mode);
        }
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let mut child = command.spawn().expect("启动决策夹具失败");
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
                panic!("决策夹具提前退出：{status}：{stderr}");
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("决策夹具启动超时");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        self.child = Some(child);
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

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop();
    }
}

fn wire<T: serde::Serialize + serde::de::DeserializeOwned>(value: &T) -> T {
    serde_json::from_slice(&serde_json::to_vec(value).unwrap()).unwrap()
}

fn read_test_frame(stream: &mut std::os::unix::net::UnixStream) -> serde_json::Value {
    use std::io::Read;
    let mut header = [0u8; 4];
    stream.read_exact(&mut header).unwrap();
    let length = u32::from_be_bytes(header) as usize;
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body).unwrap();
    serde_json::from_slice(&body).unwrap()
}

fn write_test_frame(stream: &mut std::os::unix::net::UnixStream, value: &serde_json::Value) {
    let body = serde_json::to_vec(value).unwrap();
    stream
        .write_all(&(body.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&body).unwrap();
    stream.flush().unwrap();
}

fn proposal() -> Proposal {
    Proposal {
        proposer: Principal::new("model", "agent-model"),
        change: Change {
            scope: "session".into(),
            operation: "create_tool".into(),
            target: Target {
                kind: "tool".into(),
                id: "scale".into(),
                version: None,
            },
            payload: json!({"name": "scale"}),
        },
        references: References::default(),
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

fn result(request: &ModelRequest, id: &str, error: bool) -> String {
    request
        .messages
        .iter()
        .find_map(|message| match message {
            Msg::Tool {
                call_id,
                content,
                is_error,
            } if call_id == id => {
                assert_eq!(*is_error, error, "{content}");
                let envelope: serde_json::Value = serde_json::from_str(content).unwrap();
                let payload = if error {
                    &envelope["error"]["message"]
                } else {
                    &envelope["data"]
                };
                Some(
                    payload
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| payload.to_string()),
                )
            }
            _ => None,
        })
        .expect("缺少真实工具回灌")
}

fn growth_fields(
    version: &str,
    session: Option<&str>,
    evidence: &[&str],
    permissions: Vec<GrowthPermission>,
    relation: Option<ApplicationRelation>,
) -> GrowthApplicationFields {
    GrowthApplicationFields {
        applicant: Principal::new("model", "agent-model"),
        goal: "通过独立决策进程申请工具成长".into(),
        implementation_version: version.into(),
        references: References {
            evidence_ids: evidence.iter().map(|item| item.to_string()).collect(),
            run_id: None,
            operation_id: None,
            call_id: None,
        },
        dependencies: Vec::new(),
        permissions,
        acceptance: json!({"status": "applied"}),
        extension: json!({"tool_contract": "v1"}),
        session_id: session.map(str::to_string),
        relation,
    }
}

fn growth_application_with(
    version: &str,
    session: Option<&str>,
    evidence: &[&str],
    permissions: Vec<GrowthPermission>,
    relation: Option<ApplicationRelation>,
) -> GrowthApplication {
    growth_fields(version, session, evidence, permissions, relation).into_application(Change {
        scope: "session".into(),
        operation: "create_tool".into(),
        target: Target {
            kind: "tool".into(),
            id: "scale".into(),
            version: None,
        },
        payload: serde_json::to_value(definition(2)).unwrap(),
    })
}

fn growth_application(version: &str, evidence: &[&str]) -> GrowthApplication {
    growth_application_with(
        version,
        Some("session-ipc"),
        evidence,
        vec![GrowthPermission::new("tool", "create")],
        None,
    )
}

struct FeedbackModel {
    requests: Arc<Mutex<Vec<Vec<Msg>>>>,
}

impl Model for FeedbackModel {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        self.requests.lock().unwrap().push(request.messages.clone());
        Ok(Box::pin(stream::iter(vec![
            ModelEvent::Start,
            ModelEvent::TextEnd {
                index: 0,
                content: "已处理成长反馈".into(),
            },
            ModelEvent::Done {
                reason: DoneReason::Stop,
                usage: None,
                replay: vec![],
            },
        ])))
    }
}

/// 创建、调用、拒绝、更新成功、执行失败并继续对话的一次完整模型脚本。
struct Workflow {
    step: Cell<usize>,
}

impl Model for Workflow {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let step = self.step.get();
        self.step.set(step + 1);
        let scale = request.tools.iter().find(|tool| tool.name == "scale");
        let mut events = vec![ModelEvent::Start];
        let action = match step {
            0 => {
                assert!(scale.is_none());
                Some(("create_tool", serde_json::to_value(definition(2)).unwrap()))
            }
            1 => {
                assert_eq!(scale.unwrap().description, "乘以 2");
                assert!(result(request, "call-0", false).contains("已批准"));
                Some(("scale", json!({"n": 7})))
            }
            2 => {
                assert_eq!(result(request, "call-1", false), "14");
                let mut blocked = definition(3);
                blocked.name = "blocked".into();
                Some(("create_tool", serde_json::to_value(blocked).unwrap()))
            }
            3 => {
                assert!(result(request, "call-2", true).contains("拒绝"));
                Some(("update_tool", serde_json::to_value(definition(3)).unwrap()))
            }
            4 => {
                assert!(result(request, "call-3", false).contains("已批准"));
                assert_eq!(scale.unwrap().description, "乘以 3");
                Some(("scale", json!({"n": 8})))
            }
            5 => {
                assert_eq!(result(request, "call-4", false), "24");
                let mut fault = definition(4);
                fault.implementation = json!({"source": "("});
                Some(("update_tool", serde_json::to_value(fault).unwrap()))
            }
            6 => {
                assert!(result(request, "call-5", false).contains("已批准"));
                assert!(request.messages.iter().any(|msg| matches!(
                    msg,
                    Msg::Context(text) if text.contains("scale") && text.contains("发布失败")
                )));
                assert_eq!(scale.unwrap().description, "乘以 3");
                events.push(ModelEvent::TextEnd {
                    index: 0,
                    content: "完成".into(),
                });
                None
            }
            _ => panic!("多余的模型请求"),
        };
        let reason = if let Some((name, arguments)) = action {
            let call = ToolCall {
                id: format!("call-{step}"),
                name: name.into(),
                arguments: arguments.to_string(),
                thought_signature: None,
            };
            events.push(ModelEvent::ToolCallStart {
                index: 0,
                id: Some(call.id.clone()),
                name: Some(call.name.clone()),
            });
            events.push(ModelEvent::ToolCallEnd { index: 0, call });
            DoneReason::ToolUse
        } else {
            DoneReason::Stop
        };
        events.push(ModelEvent::Done {
            reason,
            usage: None,
            replay: vec![],
        });
        Ok(Box::pin(stream::iter(events)))
    }
}

struct ScaleModel {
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
        let mut events = vec![ModelEvent::Start];
        let reason = match step {
            0 => {
                assert!(request.tools.iter().any(|tool| tool.name == "scale"));
                let call = ToolCall {
                    id: "call-0".into(),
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
                assert_eq!(result(request, "call-0", false), "16");
                events.push(ModelEvent::TextEnd {
                    index: 0,
                    content: "正常对话完成".into(),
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

struct Probe {
    actual: Change,
    calls: Cell<usize>,
}

impl Capability for Probe {
    fn supports(&self, change: &Change) -> bool {
        change.target.kind == self.actual.target.kind
    }

    fn current(&self, _: &Change) -> Result<Change, String> {
        Ok(self.actual.clone())
    }

    fn apply(&self, actual: &Change, acceptance: &serde_json::Value) -> Result<(), String> {
        assert_eq!(actual, &self.actual);
        assert_eq!(acceptance, &json!({"status":"applied"}));
        self.calls.set(self.calls.get() + 1);
        Ok(())
    }
}

#[tokio::test]
async fn independent_process_handles_governed_growth_and_queries_after_runtime_exit() {
    let mut fixture = Fixture::new("workflow");
    fixture.start();
    let socket = fixture.socket();
    assert_eq!(
        std::fs::metadata(&socket).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let observation = Observation::open_dir(fixture.dir.0.join("facts")).unwrap();
    let trace = observation.agent("ipc-agent");
    {
        let client = Arc::new(fixture.client());
        assert!(!client.is_paused());
        let mut growth = Growth::managed(executors(), Some(client.clone()));
        growth
            .restore(Box::new(JsonToolStore(fixture.dir.0.join("tools.json"))))
            .unwrap();
        let catalog = growth.catalog();
        catalog.set_lifecycle_sink(Arc::new(trace.clone()));
        catalog.set_execution_observer(Arc::new(trace.clone()));
        let mut agent = Agent::new(Box::new(Workflow { step: Cell::new(0) }))
            .tools(growth.registry())
            .turn_hooks(Box::new(growth))
            .add_loop_sink(trace.into_sink());
        assert_eq!(
            agent.run("创建、更新、拒绝并回传工具变更").await,
            RunOutcome::Completed
        );
        let scale = catalog.get("scale").unwrap();
        assert_eq!(scale.version, Some(2));
        assert_eq!(scale.definition.unwrap().description, "乘以 3");
        assert!(catalog.get("blocked").is_none());
    }

    // 运行域已经退出；独立决策进程仍持有记录并接受只读查询。
    let query = fixture.client();
    let records = query.recent(20).unwrap();
    assert_eq!(records.len(), 4);
    let create = records
        .iter()
        .find(|record| record.proposal.references.call_id.as_deref() == Some("call-0"))
        .unwrap();
    let denied = records
        .iter()
        .find(|record| record.proposal.references.call_id.as_deref() == Some("call-2"))
        .unwrap();
    let update = records
        .iter()
        .find(|record| record.proposal.references.call_id.as_deref() == Some("call-3"))
        .unwrap();
    let failed = records
        .iter()
        .find(|record| record.proposal.references.call_id.as_deref() == Some("call-5"))
        .unwrap();
    assert_eq!(create.status, Status::Succeeded);
    assert_eq!(denied.status, Status::Denied);
    assert_eq!(update.status, Status::Succeeded);
    assert_eq!(failed.status, Status::Failed);
    assert!(failed.execution_error.is_some());
    assert_eq!(
        query.get(&create.id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert!(query.get("missing").unwrap().is_none());
    let serialized = serde_json::to_string(&records).unwrap();
    assert!(!serialized.contains("\"token\""), "{serialized}");

    observation.flush().unwrap();
    let facts = observation
        .query(&FactQuery::new().limit(500))
        .unwrap()
        .facts;
    for record in [create, update, failed] {
        assert!(facts
            .iter()
            .any(|fact| fact.operation_id == record.id && fact.kind == "execution.apply"));
    }
    for fact in &facts {
        let json = fact.json_value().to_string();
        assert!(!json.contains("\"token\""), "{json}");
        assert!(!json.contains("\"receipt\""), "{json}");
        assert!(!json.contains("\"authorization\""), "{json}");
    }
}

#[test]
fn restart_preserves_records_and_invalidates_outstanding_grants() {
    let mut fixture = Fixture::new("restart");
    fixture.start();
    let (id, grant) = {
        let client = fixture.client();
        let decision = client.decide(proposal()).unwrap();
        assert_eq!(decision.record.status, Status::Ready);
        (
            decision.record.id.clone(),
            decision.authorization.expect("应批准"),
        )
    };
    fixture.stop();
    fixture.start();
    let client = fixture.client();
    let persisted = client.get(&id).unwrap().unwrap();
    assert_eq!(persisted.status, Status::Ready);
    assert_eq!(persisted.proposal.change, proposal().change);
    let error = client
        .consume(&grant, &grant.change)
        .err()
        .expect("重启后旧授权应失效");
    assert!(error.contains("过期") || error.contains("无效"), "{error}");
    assert_eq!(client.get(&id).unwrap().unwrap().status, Status::Ready);

    let decision = client.decide(proposal()).unwrap();
    let grant = decision.authorization.expect("应批准");
    for mutate in [
        (|grant: &mut fasthi_loop::authority_contracts::Authorization| {
            grant.change.payload = json!({"tampered": true});
        }) as fn(&mut fasthi_loop::authority_contracts::Authorization),
        |grant: &mut fasthi_loop::authority_contracts::Authorization| {
            grant.change.scope = "other".into();
        },
        |grant: &mut fasthi_loop::authority_contracts::Authorization| {
            grant.change.target.version = Some(99);
        },
        |grant: &mut fasthi_loop::authority_contracts::Authorization| {
            grant.token[0] ^= 1;
        },
        |grant: &mut fasthi_loop::authority_contracts::Authorization| {
            grant.acceptance = json!(null);
        },
        |grant: &mut fasthi_loop::authority_contracts::Authorization| {
            grant.expires_at_ms += 1;
        },
    ] {
        let mut forged = wire(&grant);
        mutate(&mut forged);
        assert!(client.consume(&forged, &forged.change).is_err());
    }
    let forged_receipt = Receipt {
        id: grant.id.clone(),
        token: [0u8; 32],
    };
    assert!(client
        .report(ExecutionReport {
            receipt: forged_receipt,
            result: Ok(())
        })
        .is_err());
    assert_eq!(
        client.get(&grant.id).unwrap().unwrap().status,
        Status::Ready
    );

    let receipt = client.consume(&grant, &grant.change).unwrap();
    assert_eq!(receipt.id, grant.id);
    assert!(client.consume(&grant, &grant.change).is_err());
    assert_eq!(
        client.get(&grant.id).unwrap().unwrap().status,
        Status::Consumed
    );
    let mut bad_receipt = wire(&receipt);
    bad_receipt.token[0] ^= 1;
    assert!(client
        .report(ExecutionReport {
            receipt: bad_receipt,
            result: Ok(())
        })
        .is_err());
    assert_eq!(
        client.get(&grant.id).unwrap().unwrap().status,
        Status::Consumed
    );
    let duplicate = wire(&receipt);
    client
        .report(ExecutionReport {
            receipt,
            result: Ok(()),
        })
        .unwrap();
    assert_eq!(
        client.get(&grant.id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert!(client
        .report(ExecutionReport {
            receipt: duplicate,
            result: Ok(())
        })
        .is_err());

    let records = client.recent(10).unwrap();
    assert_eq!(records.len(), 2);
    assert!(records
        .iter()
        .any(|record| record.id == id && record.status == Status::Ready));
    assert!(records
        .iter()
        .any(|record| record.id == grant.id && record.status == Status::Succeeded));
}

#[test]
fn forged_credentials_and_untrusted_proposers_are_rejected() {
    let mut fixture = Fixture::new("forgery");
    fixture.start();
    let trusted = fixture.client();
    assert!(trusted.recent(10).unwrap().is_empty());
    let wrong = DecisionClient::new(fixture.socket(), CLIENT_ID, [0u8; 32]);
    let error = wrong.recent(10).unwrap_err();
    assert!(wrong.is_paused());
    assert!(!error.contains(TOKEN_HEX), "{error}");
    let repeated = wrong.recent(10).unwrap_err();
    assert!(repeated.contains("暂停"), "{repeated}");
    let unknown = DecisionClient::new(fixture.socket(), "other-client", TOKEN);
    assert!(unknown.recent(1).is_err());
    assert!(unknown.is_paused());

    let mut unauthorized = proposal();
    unauthorized.proposer = Principal::new("user", "mallory");
    let error = trusted
        .decide(unauthorized)
        .err()
        .expect("未知发起者应被拒绝");
    assert!(
        error.contains("身份") || error.contains("不受信任"),
        "{error}"
    );
    assert!(!trusted.is_paused());
    assert!(trusted.recent(10).unwrap().is_empty());

    // 未认证的畸形本地连接不得影响已认证服务。
    let mut raw = std::os::unix::net::UnixStream::connect(fixture.socket()).unwrap();
    raw.write_all(&[0xff, 0xff, 0xff, 0xff]).unwrap();
    drop(raw);
    let mut malformed = std::os::unix::net::UnixStream::connect(fixture.socket()).unwrap();
    malformed.write_all(&[0, 0, 0, 2]).unwrap();
    malformed.write_all(b"{}").unwrap();
    drop(malformed);
    let decision = trusted.decide(proposal()).unwrap();
    assert!(decision.authorization.is_some());
}

#[tokio::test]
async fn unavailable_decision_process_pauses_growth_but_keeps_conversation_and_tools() {
    let mut fixture = Fixture::new("unavailable");
    fixture.start();
    fixture.stop();
    let saved = JsonToolStore(fixture.dir.0.join("tools.json"));
    saved.save(&definition(2)).unwrap();
    let client = Arc::new(fixture.client());
    let mut growth = Growth::managed(
        executors(),
        Some(client.clone() as Arc<dyn DecisionService>),
    );
    growth
        .restore(Box::new(JsonToolStore(saved.0.clone())))
        .unwrap();
    let catalog = growth.catalog();
    let mut new_tool = definition(3);
    new_tool.name = "other".into();
    let ctx = ToolCtx::new(
        "unavailable".into(),
        CancelToken::default(),
        Arc::new(|_| {}),
    );
    let error = catalog.create(new_tool.clone()).unwrap_err();
    assert!(
        error.contains("暂停") || error.contains("不可用"),
        "{error}"
    );
    assert!(client.is_paused());
    assert!(catalog.get("other").is_none());
    let repeated = catalog.create(new_tool).unwrap_err();
    assert!(repeated.contains("暂停"), "{repeated}");
    let registry = growth.registry();
    assert!(catalog.get("scale").is_some());
    let output = registry
        .get("scale")
        .unwrap()
        .run(r#"{"n":8}"#, &ctx)
        .unwrap();
    assert!(!output.is_error);
    assert_eq!(output.content, "16");
    let mut agent = Agent::new(Box::new(ScaleModel { step: Cell::new(0) }))
        .tools(registry)
        .turn_hooks(Box::new(growth));
    assert_eq!(agent.run("调用已有工具").await, RunOutcome::Completed);
}

#[test]
fn client_rejects_unauthenticated_server_before_sending_requests() {
    let scratch = Scratch::new("impostor");
    let socket = scratch.0.join("impostor.sock");
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let hello = read_test_frame(&mut stream);
        assert_eq!(hello["protocol"], 2);
        assert_eq!(hello["client_id"], CLIENT_ID);
        let nonce = vec![1u8; 32];
        write_test_frame(&mut stream, &json!({"protocol": 2, "nonce": nonce}));
        let auth = read_test_frame(&mut stream);
        assert!(auth.get("proof").is_some());
        let wrong = vec![0u8; 32];
        write_test_frame(&mut stream, &json!({"proof": wrong}));
        use std::io::Read;
        let mut header = [0u8; 4];
        stream.read_exact(&mut header).is_err()
    });
    let client = DecisionClient::new(&socket, CLIENT_ID, TOKEN);
    let error = client.recent(1).err().expect("应拒绝未认证服务端");
    assert!(error.contains("认证") || error.contains("暂停"), "{error}");
    assert!(client.is_paused());
    assert!(!error.contains(TOKEN_HEX), "{error}");
    assert!(handle.join().unwrap(), "客户端不得向未认证服务端发送请求");
}

#[test]
fn lost_consume_reply_pauses_without_replay_and_persists_consumed() {
    let mut fixture = Fixture::new("lost-reply");
    fixture.crash_after = Some("consume");
    fixture.start();
    let client = fixture.client();
    let decision = client.decide(proposal()).unwrap();
    let grant = decision.authorization.unwrap();
    let id = grant.id.clone();
    let probe = Probe {
        actual: grant.change.clone(),
        calls: Cell::new(0),
    };
    let execution = ExecutionAuthority::new(&client);
    let error = execution.execute(&grant, &[&probe]).unwrap_err();
    assert!(client.is_paused(), "{error}");
    assert!(
        error.contains("暂停") || error.contains("中断") || error.contains("不可用"),
        "{error}"
    );
    assert_eq!(probe.calls.get(), 0);
    let replay = execution.execute(&grant, &[&probe]).unwrap_err();
    assert!(replay.contains("暂停"), "{replay}");
    assert_eq!(probe.calls.get(), 0);

    fixture.crash_after = None;
    fixture.stop();
    fixture.start();
    let query = fixture.client();
    assert_eq!(query.get(&id).unwrap().unwrap().status, Status::Consumed);
    let execution = ExecutionAuthority::new(&query);
    assert!(execution.execute(&grant, &[&probe]).is_err());
    assert_eq!(probe.calls.get(), 0);
    assert_eq!(query.get(&id).unwrap().unwrap().status, Status::Consumed);
}

#[tokio::test]
async fn growth_application_ipc_full_flow_survives_restart_and_delivers_feedback() {
    let mut fixture = Fixture::new("growth");
    fixture.proposers =
        Some("model:agent-model,system:tool_catalog,user:test-operator,system:evidence_growth");
    fixture.start();
    let client = Arc::new(fixture.client());
    let mut growth = Growth::managed(
        executors(),
        Some(client.clone() as Arc<dyn DecisionService>),
    );
    growth
        .restore(Box::new(JsonToolStore(fixture.dir.0.join("tools.json"))))
        .unwrap();
    let catalog = growth.catalog();

    // 1. The IPC service enforces the proposer boundary for typed and raw documents.
    let mut forged = growth_application_with(
        "approve",
        Some("session-ipc"),
        &["ev:forged"],
        vec![GrowthPermission::new("tool", "create")],
        None,
    );
    forged.applicant = Principal::new("user", "mallory");
    let error = client
        .submit_growth_application(forged)
        .err()
        .expect("伪造发起者应被拒绝");
    assert!(error.contains("不受信任"), "{error}");
    let mut evidence = growth_application_with(
        "approve",
        Some("session-ipc"),
        &["ev:evidence"],
        vec![GrowthPermission::new("tool", "create")],
        None,
    );
    evidence.applicant = Principal::new("system", "evidence_growth");
    let error = client
        .submit_growth_application(evidence)
        .err()
        .expect("证据系统不得作为发起者");
    assert!(error.contains("不受信任"), "{error}");
    for document in [
        json!({"applicant": {"kind": "user", "id": "mallory"}}),
        json!({"applicant": {"kind": "system", "id": "evidence_growth"}}),
        json!({"applicant": {"kind": "", "id": "agent-model"}}),
        json!({"goal": "缺少发起者"}),
    ] {
        let error = client
            .submit_growth_application_document(document)
            .err()
            .expect("不可信文档应被拒绝");
        assert!(error.contains("不受信任"), "{error}");
    }
    assert!(client.growth_applications(10).unwrap().is_empty());
    assert!(client.growth_feedback(10).unwrap().is_empty());
    assert!(client.recent(10).unwrap().is_empty());

    // 2. Trusted screening failures are durable but never become candidates.
    let missing_goal = json!({
        "schema_version": 1,
        "applicant": {"kind": "model", "id": "agent-model"},
        "change": {
            "target": {"kind": "tool", "id": "scale", "version": null},
            "operation": "create_tool",
            "scope": "scope",
            "payload": serde_json::to_value(definition(2)).unwrap()
        },
        "implementation_version": "reject",
        "references": {"evidence_ids": ["ev:document"]},
        "dependencies": [],
        "permissions": [{"resource": "tool", "action": "create"}],
        "acceptance": {"status": "applied"},
        "extension": {}
    });
    let illegal = client
        .submit_growth_application_document(missing_goal)
        .unwrap();
    assert_eq!(illegal.status, ApplicationStatus::ScreeningRejected);
    assert!(illegal
        .screening_issues
        .iter()
        .any(|issue| { issue.code == ScreeningIssueCode::MissingField && issue.field == "goal" }));
    let stored = client
        .get_growth_application(&illegal.application_id)
        .unwrap()
        .unwrap();
    assert!(stored.application.is_none());
    assert_eq!(stored.document["applicant"]["kind"], "model");

    let permission = client
        .submit_growth_application(growth_application_with(
            "reject",
            Some("session-ipc"),
            &["ev:permission"],
            vec![GrowthPermission::new("shell", "exec")],
            None,
        ))
        .unwrap();
    assert_eq!(permission.status, ApplicationStatus::ScreeningRejected);
    assert!(permission.screening_issues.iter().any(|issue| {
        issue.code == ScreeningIssueCode::PermissionNotRequestable
            && issue.field == "permissions[0]"
    }));

    let rejected = client
        .submit_growth_application(growth_application("reject", &["ev:reject"]))
        .unwrap();
    assert_eq!(rejected.status, ApplicationStatus::PendingReview);
    assert!(rejected.screening_issues.is_empty());
    let reject_id = rejected.application_id.clone();
    let candidates = client.growth_candidates(10).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].application_id, reject_id);
    assert_eq!(candidates[0].status, ApplicationStatus::PendingReview);
    assert!(catalog.get("scale").is_none());
    let unauthorized = catalog
        .load_approved_growth_candidate(&reject_id)
        .unwrap_err();
    assert!(unauthorized.contains("尚未获准"), "{unauthorized}");

    // 3. Asynchronous review rejects with durable feedback but does not block or load.
    let denied = client.review_growth_application(&reject_id).unwrap();
    assert!(!denied.record.evaluation.approved);
    assert!(denied.authorization.is_none());
    assert_eq!(denied.record.status, Status::Denied);
    let denied_id = denied.record.id.clone();
    let stored = client.get_growth_application(&reject_id).unwrap().unwrap();
    assert_eq!(stored.status, ApplicationStatus::Rejected);
    let review = stored.review.as_ref().unwrap();
    assert_eq!(review.decision_id, denied_id);
    assert_eq!(review.evidence_ids, ["ev:reject"]);
    let duplicate = client
        .review_growth_application(&reject_id)
        .err()
        .expect("重复评审应失败");
    assert!(duplicate.contains("不在待评审状态"), "{duplicate}");
    let pending = client.pending_growth_feedback(10).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].application_id, reject_id);
    assert_eq!(pending[0].session_id.as_deref(), Some("session-ipc"));
    assert_eq!(pending[0].status, GrowthFeedbackStatus::Pending);
    let feedback_id = pending[0].id.clone();

    // 4. Restart preserves records, decisions and undelivered feedback.
    fixture.stop();
    fixture.start();
    let reloaded = Arc::new(fixture.client());
    let records = reloaded.growth_applications(10).unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(
        records
            .iter()
            .filter(|record| record.status == ApplicationStatus::ScreeningRejected)
            .count(),
        2
    );
    let stored = reloaded
        .get_growth_application(&reject_id)
        .unwrap()
        .unwrap();
    assert_eq!(stored.status, ApplicationStatus::Rejected);
    assert_eq!(stored.review.as_ref().unwrap().decision_id, denied_id);
    assert_eq!(
        reloaded.get(&denied_id).unwrap().unwrap().status,
        Status::Denied
    );
    let pending = reloaded.pending_growth_feedback(10).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, feedback_id);

    // 5. Feedback reaches an active session's existing steer path without waking a model.
    let requests = Arc::new(Mutex::new(Vec::new()));
    let router = Arc::new(SessionFeedbackRouter::new());
    let mut agent = Agent::new(Box::new(FeedbackModel {
        requests: requests.clone(),
    }));
    router.attach("session-ipc", agent.steer_handle());
    reloaded.set_growth_feedback_delivery(router.clone());
    let delivered = reloaded.deliver_pending_growth_feedback().unwrap();
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].id, feedback_id);
    assert_eq!(delivered[0].status, GrowthFeedbackStatus::Delivered);
    assert!(delivered[0].delivered_at_ms.is_some());
    assert!(reloaded.pending_growth_feedback(10).unwrap().is_empty());
    assert!(!reloaded
        .mark_growth_feedback_delivered(&feedback_id)
        .unwrap());
    assert!(reloaded
        .deliver_pending_growth_feedback()
        .unwrap()
        .is_empty());
    assert!(requests.lock().unwrap().is_empty());
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    {
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(
            requests[0].iter().any(|message| matches!(
                message,
                Msg::User(text) | Msg::Context(text)
                    if text.contains(&reject_id) && text.contains("被退回")
            )),
            "{:?}",
            requests[0]
        );
    }

    // 6. An appeal is reviewed asynchronously and loads only through the existing boundary.
    let appeal = catalog
        .submit_growth_application(
            ToolChange::Create(definition(2)),
            growth_fields(
                "approve",
                Some("session-ipc"),
                &["ev:reject", "ev:appeal"],
                vec![GrowthPermission::new("tool", "create")],
                Some(ApplicationRelation {
                    application_id: reject_id.clone(),
                    kind: ApplicationRelationKind::Appeal,
                }),
            ),
        )
        .unwrap();
    assert_eq!(appeal.status, ApplicationStatus::PendingReview);
    assert!(appeal.screening_issues.is_empty());
    let appeal_id = appeal.application_id.clone();
    let approved = reloaded.review_growth_application(&appeal_id).unwrap();
    assert!(approved.record.evaluation.approved);
    assert!(approved.authorization.is_some());
    assert_eq!(approved.record.status, Status::Ready);
    assert_eq!(approved.record.acceptance, json!({"generation": 1}));
    let approved_id = approved.record.id.clone();
    let stored = reloaded
        .get_growth_application(&appeal_id)
        .unwrap()
        .unwrap();
    assert_eq!(stored.status, ApplicationStatus::Approved);
    assert_eq!(
        stored.review.as_ref().unwrap().evidence_ids,
        ["ev:reject", "ev:appeal"]
    );
    let delivered = reloaded.deliver_pending_growth_feedback().unwrap();
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].application_id, appeal_id);
    assert!(delivered[0].approved);
    assert_eq!(delivered[0].status, GrowthFeedbackStatus::Delivered);
    assert!(reloaded.pending_growth_feedback(10).unwrap().is_empty());
    assert_eq!(requests.lock().unwrap().len(), 1);
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    {
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(
            requests[1].iter().any(|message| matches!(
                message,
                Msg::User(text) | Msg::Context(text)
                    if text.contains(&appeal_id) && text.contains("已获批准")
            )),
            "{:?}",
            requests[1]
        );
    }

    let execution = catalog.load_approved_growth_candidate(&appeal_id).unwrap();
    assert!(execution.result.is_ok(), "{:?}", execution.result);
    assert!(execution.record_error.is_none());
    let info = catalog.get("scale").unwrap();
    assert_eq!(info.version, Some(1));
    assert_eq!(info.definition, Some(definition(2)));
    let registry = growth.registry();
    let ctx = ToolCtx::new("call".into(), CancelToken::default(), Arc::new(|_| {}));
    let output = registry
        .get("scale")
        .unwrap()
        .run(r#"{"n":7}"#, &ctx)
        .unwrap();
    assert_eq!(output.content, "14");
    assert_eq!(
        reloaded.get(&approved_id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert!(catalog.load_approved_growth_candidate(&appeal_id).is_err());
    let duplicate = reloaded
        .review_growth_application(&appeal_id)
        .err()
        .expect("重复评审应失败");
    assert!(duplicate.contains("不在待评审状态"), "{duplicate}");
    assert_eq!(reloaded.recent(10).unwrap().len(), 2);

    // 7. A second restart keeps records and feedback but invalidates the approval grant.
    fixture.stop();
    fixture.start();
    let fresh = Arc::new(fixture.client());
    let records = fresh.growth_applications(10).unwrap();
    assert_eq!(records.len(), 4);
    assert_eq!(
        records
            .iter()
            .find(|record| record.id == appeal_id)
            .unwrap()
            .status,
        ApplicationStatus::Approved
    );
    assert_eq!(
        records
            .iter()
            .find(|record| record.id == reject_id)
            .unwrap()
            .status,
        ApplicationStatus::Rejected
    );
    let feedback = fresh.growth_feedback(10).unwrap();
    assert_eq!(feedback.len(), 2);
    assert!(feedback.iter().all(|feedback| {
        feedback.status == GrowthFeedbackStatus::Delivered && feedback.delivered_at_ms.is_some()
    }));
    assert!(fresh.pending_growth_feedback(10).unwrap().is_empty());
    let decisions = fresh.recent(10).unwrap();
    assert_eq!(decisions.len(), 2);
    assert!(decisions
        .iter()
        .any(|record| record.id == approved_id && record.status == Status::Succeeded));
    assert!(decisions
        .iter()
        .any(|record| record.id == denied_id && record.status == Status::Denied));

    let restored = Growth::managed(executors(), Some(fresh.clone() as Arc<dyn DecisionService>));
    let restored_catalog = restored.catalog();
    let error = restored_catalog
        .load_approved_growth_candidate(&appeal_id)
        .unwrap_err();
    assert!(
        error.contains("授权") || error.contains("未签发") || error.contains("过期"),
        "{error}"
    );
    assert!(restored_catalog.get("scale").is_none());
    let duplicate = fresh
        .review_growth_application(&appeal_id)
        .err()
        .expect("重复评审应失败");
    assert!(duplicate.contains("不在待评审状态"), "{duplicate}");
    assert_eq!(fresh.recent(10).unwrap().len(), 2);

    // 8. Feedback without an active session stays pending until marked explicitly.
    let third = fresh
        .submit_growth_application(growth_application_with(
            "reject",
            None,
            &["ev:third"],
            vec![GrowthPermission::new("tool", "create")],
            Some(ApplicationRelation {
                application_id: reject_id.clone(),
                kind: ApplicationRelationKind::Appeal,
            }),
        ))
        .unwrap();
    assert_eq!(third.status, ApplicationStatus::PendingReview);
    let denied = fresh
        .review_growth_application(&third.application_id)
        .unwrap();
    assert!(!denied.record.evaluation.approved);
    let pending = fresh.pending_growth_feedback(10).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].application_id, third.application_id);
    assert_eq!(pending[0].session_id, None);
    let third_feedback = pending[0].id.clone();
    assert!(fresh
        .mark_growth_feedback_delivered(&third_feedback)
        .unwrap());
    assert!(!fresh
        .mark_growth_feedback_delivered(&third_feedback)
        .unwrap());
    assert!(fresh.pending_growth_feedback(10).unwrap().is_empty());
    assert_eq!(fresh.recent(10).unwrap().len(), 3);

    fixture.stop();
    fixture.start();
    let final_client = fixture.client();
    assert_eq!(final_client.recent(10).unwrap().len(), 3);
    assert_eq!(final_client.growth_applications(10).unwrap().len(), 5);
    let feedback = final_client.growth_feedback(10).unwrap();
    assert_eq!(feedback.len(), 3);
    assert!(feedback
        .iter()
        .all(|feedback| feedback.status == GrowthFeedbackStatus::Delivered));
}

#[test]
fn growth_review_crash_after_commit_keeps_atomic_state_without_duplicate_or_lost_feedback() {
    let mut fixture = Fixture::new("growth-crash");
    fixture.crash_after = Some("growth-review");
    fixture.start();
    let client = fixture.client();
    let submitted = client
        .submit_growth_application(growth_application("approve", &["ev:crash"]))
        .unwrap();
    assert_eq!(submitted.status, ApplicationStatus::PendingReview);
    let application_id = submitted.application_id;
    let error = client
        .review_growth_application(&application_id)
        .err()
        .expect("提交后中断不应返回评审结果");
    assert!(client.is_paused(), "{error}");

    fixture.crash_after = None;
    fixture.stop();
    fixture.start();
    let recovered = fixture.client();
    let records = recovered.growth_applications(10).unwrap();
    assert_eq!(records.len(), 1);
    let record = records
        .iter()
        .find(|record| record.id == application_id)
        .unwrap();
    assert_eq!(record.status, ApplicationStatus::Approved);
    let review = record.review.as_ref().unwrap();
    assert!(review.approved);
    let decision_id = review.decision_id.clone();
    assert_eq!(record.decision_id.as_deref(), Some(decision_id.as_str()));
    assert_eq!(review.evidence_ids, ["ev:crash"]);

    let decisions = recovered.recent(10).unwrap();
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].id, decision_id);
    assert_eq!(decisions[0].status, Status::Ready);
    assert!(decisions[0].evaluation.approved);
    assert!(recovered
        .growth_application_grant(&application_id)
        .unwrap()
        .is_none());

    let pending = recovered.pending_growth_feedback(10).unwrap();
    assert_eq!(pending.len(), 1);
    let feedback_id = pending[0].id.clone();
    assert_eq!(pending[0].application_id, application_id);
    assert_eq!(pending[0].decision_id, decision_id);
    assert!(pending[0].approved);
    assert_eq!(pending[0].status, GrowthFeedbackStatus::Pending);

    let duplicate = recovered
        .review_growth_application(&application_id)
        .err()
        .expect("终态申请不得重复审批");
    assert!(duplicate.contains("不在待评审状态"), "{duplicate}");
    assert_eq!(recovered.recent(10).unwrap().len(), 1);
    assert_eq!(recovered.growth_applications(10).unwrap().len(), 1);
    assert_eq!(recovered.pending_growth_feedback(10).unwrap().len(), 1);

    assert!(recovered
        .mark_growth_feedback_delivered(&feedback_id)
        .unwrap());
    assert!(recovered.pending_growth_feedback(10).unwrap().is_empty());
    assert!(!recovered
        .mark_growth_feedback_delivered(&feedback_id)
        .unwrap());

    fixture.stop();
    fixture.start();
    let final_client = fixture.client();
    assert_eq!(final_client.recent(10).unwrap().len(), 1);
    assert_eq!(final_client.growth_applications(10).unwrap().len(), 1);
    let feedback = final_client.growth_feedback(10).unwrap();
    assert_eq!(feedback.len(), 1);
    assert_eq!(feedback[0].id, feedback_id);
    assert_eq!(feedback[0].status, GrowthFeedbackStatus::Delivered);
    assert!(feedback[0].delivered_at_ms.is_some());
}
