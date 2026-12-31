//! Exercise the actual worker and observer on Windows and Unix. On Unix use
//! the existing separate decision service as well.
use super::*;
use fasthi_loop::authority_contracts::{
    Authorization, Decision, DecisionPort, ExecutionActivation, ExecutionInstance, ExecutionReport,
    Receipt,
};
use fasthi_loop::decision_authority::{Authority, Evaluation, Policy, SqliteDecisionStore};
use fasthi_loop::execution_authority::ipc::{CapabilityRegistry, ExecutionClient};
use fasthi_loop::observability::{AgentObservation, Observation, ObservationConfig};
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::sync::Mutex;

struct Worker {
    process: Mutex<Child>,
    addr: SocketAddr,
    key: [u8; 32],
}

impl Worker {
    fn start(observer: &ObserverProcess) -> Self {
        Self::start_with_instance(observer, None)
    }

    fn start_with_instance(
        observer: &ObserverProcess,
        instance: Option<ExecutionInstance>,
    ) -> Self {
        let mut key = [0; 32];
        getrandom::fill(&mut key).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_fasti-executor"));
        command.env_clear();
        // Winsock loads its local service provider relative to SystemRoot.
        #[cfg(windows)]
        command.env("SystemRoot", std::env::var_os("SystemRoot").unwrap());
        if let Some(instance) = instance {
            command.env(
                "FASTI_EXECUTION_INSTANCE",
                serde_json::to_string(&instance).unwrap(),
            );
        }
        let mut child = command
            .env("FASTI_EXECUTION_OBSERVER", &observer.addr)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(&key).unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let addr = line
            .trim()
            .strip_prefix("fasti-executor listening ")
            .unwrap()
            .parse()
            .unwrap();
        Self {
            process: Mutex::new(child),
            addr,
            key,
        }
    }

    fn client(&self) -> ExecutionClient {
        ExecutionClient::new(self.addr, self.key)
    }

    fn stop(&self) {
        let mut child = self.process.lock().unwrap();
        let _ = child.kill();
        child.wait().unwrap();
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stop();
    }
}

fn runtime_observation(addr: impl Into<String>) -> (Observation, Arc<AgentObservation>) {
    let addr = addr.into();
    let observation = Observation::with_transport(
        Box::new(TcpFactTransport::new(addr.clone())),
        Some(Box::new(TcpFactTransport::new(addr))),
        ObservationConfig::default(),
    )
    .unwrap();
    let sink = Arc::new(observation.agent("managed-execution-runtime"));
    (observation, sink)
}

struct Services {
    #[cfg(unix)]
    _decision: DecisionProcess,
    decisions: Arc<dyn DecisionService>,
    observer: ObserverProcess,
    _dir: Scratch,
}

impl Services {
    fn start() -> Self {
        let dir = Scratch::new("isolation");
        let observer = ObserverProcess::spawn(&dir.0.join("facts"));
        #[cfg(unix)]
        let mut process = DecisionProcess::new("exec");
        #[cfg(unix)]
        process.start();
        #[cfg(unix)]
        let decisions = Arc::new(process.client());
        #[cfg(not(unix))]
        let decisions = {
            use fasthi_loop::decision_authority::{
                Authority, Evaluation, Policy, SqliteDecisionStore,
            };
            struct ScriptPolicy;
            impl Policy for ScriptPolicy {
                fn version(&self) -> &str {
                    "isolation-test"
                }
                fn decider(&self) -> Principal {
                    Principal::new("policy", "test")
                }
                fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String> {
                    Ok(Evaluation {
                        approved: proposal.proposer == Principal::new("model", "agent-model")
                            && proposal.change.target.id == "scale"
                            && matches!(
                                proposal.change.operation.as_str(),
                                "create_tool" | "update_tool"
                            ),
                        reason: "test".into(),
                    })
                }
            }
            Arc::new(Authority::new(
                SqliteDecisionStore::open(dir.0.join("decisions.sqlite")).unwrap(),
                ScriptPolicy,
                Duration::from_secs(60),
            ))
        };
        Self {
            decisions,
            observer,
            _dir: dir,
            #[cfg(unix)]
            _decision: process,
        }
    }

    fn execution_fact(&self, id: &str, kind: &str) -> Fact {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(f) = remote_facts(&self.observer.addr, "execution")
                .into_iter()
                .find(|f| f.operation_id == id && f.kind == kind)
            {
                return f;
            }
            assert!(Instant::now() < deadline, "missing {kind}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

struct EditModel(Cell<usize>);

impl Model for EditModel {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let step = self.0.get();
        self.0.set(step + 1);
        let output = |i: usize| {
            request
                .messages
                .iter()
                .find_map(|m| match m {
                    Msg::Tool {
                        call_id,
                        content,
                        is_error,
                    } if *call_id == format!("isolated-{i}") => {
                        assert!(!*is_error, "{content}");
                        let envelope: serde_json::Value = serde_json::from_str(content).unwrap();
                        let data = &envelope["data"];
                        Some(
                            data.as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| data.to_string()),
                        )
                    }
                    _ => None,
                })
                .unwrap()
        };
        let action = match step {
            0 => Some(("create_tool", serde_json::to_value(definition(2)).unwrap())),
            1 => {
                assert!(output(0).contains("已批准"));
                Some(("scale", json!({"n":7})))
            }
            2 => {
                assert_eq!(output(1), "14");
                Some(("update_tool", serde_json::to_value(definition(3)).unwrap()))
            }
            3 => {
                assert!(output(2).contains("已批准"));
                Some(("scale", json!({"n":8})))
            }
            4 => {
                assert_eq!(output(3), "24");
                None
            }
            5 => Some(("update_tool", serde_json::to_value(definition(4)).unwrap())),
            6 => {
                assert!(request
                    .messages
                    .iter()
                    .any(|m| matches!(m, Msg::Context(s) if s.contains("暂停"))));
                Some(("scale", json!({"n":9})))
            }
            7 => {
                assert_eq!(output(6), "27");
                None
            }
            _ => panic!("unexpected model request"),
        };
        let mut events = vec![ModelEvent::Start];
        let reason = if let Some((name, arguments)) = action {
            let call = ToolCall {
                id: format!("isolated-{step}"),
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
            events.push(ModelEvent::TextEnd {
                index: 0,
                content: "done".into(),
            });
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

#[tokio::test]
async fn managed_agent_uses_worker_and_keeps_tools_after_it_stops() {
    let services = Services::start();
    let worker = Worker::start(&services.observer);
    let client = Arc::new(worker.client());
    let growth = Growth::managed(executors(), Some(services.decisions.clone()));
    let catalog = growth.catalog();
    let (runtime_observation, runtime_sink) = runtime_observation(services.observer.addr.clone());
    catalog.set_execution_observer(runtime_sink.clone());
    catalog.set_execution_client(client.clone()).unwrap();
    let mut agent = Agent::new(Box::new(EditModel(Cell::new(0))))
        .tools(growth.registry())
        .add_loop_sink((*runtime_sink).clone().into_sink())
        .turn_hooks(Box::new(growth));
    assert_eq!(
        agent.run("创建、调用、更新和调用").await,
        RunOutcome::Completed
    );
    let records = services.decisions.recent(10).unwrap();
    assert_eq!(records.len(), 2);
    for record in records {
        assert_eq!(record.status, Status::Succeeded);
        let fact = services.execution_fact(&record.id, "execution.apply");
        assert_eq!(fact.status, "ok");
        assert_eq!(
            fact.session_id,
            Some(format!("executor-{}", worker.process.lock().unwrap().id()))
        );
        assert_eq!(fact.data["target"], "scale");
        assert!(!fact.json_value().to_string().contains("token"));
        let facts = remote_facts(&services.observer.addr, "execution");
        assert_eq!(
            facts
                .iter()
                .filter(|f| f.operation_id == record.id && f.kind == "execution.apply")
                .count(),
            1,
            "正常执行不能由运行端重复记录 apply"
        );
    }
    worker.stop();
    assert_eq!(
        agent.run("更新失败后照常调用旧工具").await,
        RunOutcome::Completed
    );
    assert!(client.is_paused());
    assert_eq!(catalog.definition("scale"), Some(definition(3)));
    assert!(catalog.pin("scale").unwrap_err().contains("暂停"));
    let records = services.decisions.recent(10).unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(records[0].status, Status::Ready);
    runtime_observation.flush().unwrap();
    let failure = services.execution_fact(&records[0].id, "execution.delivery");
    assert_eq!(failure.status, "not_executed");
    assert_eq!(failure.data["decision_id"], records[0].id);
    assert_eq!(failure.data["stage"], "delivery");
    assert_eq!(
        failure.error.as_ref().map(|error| error.message.as_str()),
        Some("执行服务连接或交付失败，未实施变更")
    );
    let facts = remote_facts(&services.observer.addr, "execution");
    assert!(!facts
        .iter()
        .any(|fact| { fact.operation_id == records[0].id && fact.kind == "execution.apply" }));
    assert!(!failure.json_value().to_string().contains("token"));
    let restarted = Worker::start(&services.observer);
    assert_eq!(
        client
            .reconnect(restarted.addr, restarted.key, services.decisions.as_ref())
            .unwrap(),
        Status::Ready
    );
    assert_eq!(catalog.definition("scale"), Some(definition(3)));
    assert_eq!(
        services
            .decisions
            .get(&records[0].id)
            .unwrap()
            .unwrap()
            .status,
        Status::Ready
    );
    // Recovery permits a fresh request, never an implicit replay of the pending edit.
    catalog
        .request_change(
            fasthi_loop::tool_management::ToolChange::Update(definition(5)),
            Principal::new("model", "agent-model"),
        )
        .unwrap();
    assert_eq!(catalog.definition("scale"), Some(definition(5)));
    assert_eq!(
        services
            .decisions
            .get(&records[0].id)
            .unwrap()
            .unwrap()
            .status,
        Status::Ready
    );
}

struct Probe<'a> {
    applies: Cell<u32>,
    stop_after_apply: Option<&'a Worker>,
}

impl Capability for Probe<'_> {
    fn supports(&self, change: &Change) -> bool {
        change.target.id == "scale"
    }
    fn current(&self, _: &Change) -> Result<Change, String> {
        Ok(update_proposal().change)
    }
    fn apply(&self, change: &Change, acceptance: &Value) -> Result<(), String> {
        assert_eq!(change, &update_proposal().change);
        assert_eq!(acceptance, &json!({"status":"applied"}));
        self.applies.set(self.applies.get() + 1);
        if let Some(worker) = self.stop_after_apply {
            worker.stop();
        }
        Ok(())
    }
}

struct LoseConsumeAck<'a> {
    decisions: &'a dyn DecisionService,
    worker: &'a Worker,
}

impl DecisionPort for LoseConsumeAck<'_> {
    fn consume(&self, grant: &Authorization, actual: &Change) -> Result<Receipt, String> {
        self.decisions.consume(grant, actual)?;
        // The decision is already Consumed, but the worker dies before it can
        // receive the receipt or send an Apply request.
        self.worker.stop();
        Err("simulated lost consume acknowledgment".into())
    }

    fn consume_for_instance(
        &self,
        grant: &Authorization,
        actual: &Change,
    ) -> Result<Receipt, String> {
        self.decisions.consume_for_instance(grant, actual)?;
        self.worker.stop();
        Err("simulated lost consume acknowledgment".into())
    }

    fn confirm_execution_instance(
        &self,
        expected: Option<&ExecutionInstance>,
    ) -> Result<(), String> {
        self.decisions.confirm_execution_instance(expected)
    }

    fn report(&self, report: ExecutionReport) -> Result<(), String> {
        self.decisions.report(report)
    }
}

impl DecisionService for LoseConsumeAck<'_> {
    fn decide(&self, proposal: Proposal) -> Result<Decision, String> {
        self.decisions.decide(proposal)
    }

    fn get(
        &self,
        id: &str,
    ) -> Result<Option<fasthi_loop::decision_authority::DecisionRecord>, String> {
        self.decisions.get(id)
    }

    fn recent(
        &self,
        limit: usize,
    ) -> Result<Vec<fasthi_loop::decision_authority::DecisionRecord>, String> {
        self.decisions.recent(limit)
    }

    fn execution_instance(&self) -> Result<Option<ExecutionInstance>, String> {
        self.decisions.execution_instance()
    }

    fn activate_execution_instance(
        &self,
        grant: &Authorization,
    ) -> Result<ExecutionInstance, String> {
        self.decisions.activate_execution_instance(grant)
    }

    fn pause_execution_admission(&self) -> Result<(), String> {
        self.decisions.pause_execution_admission()
    }

    fn resume_execution_admission(&self) -> Result<(), String> {
        self.decisions.resume_execution_admission()
    }

    fn pause_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        self.decisions.pause_execution_admission_for(grant)
    }

    fn resume_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        self.decisions.resume_execution_admission_for(grant)
    }

    fn execution_admission_paused(&self) -> Result<bool, String> {
        self.decisions.execution_admission_paused()
    }

    fn execution_in_flight(&self) -> Result<bool, String> {
        self.decisions.execution_in_flight()
    }
}

#[test]
fn authenticated_discovery_and_explicit_ready_recovery() {
    let services = Services::start();
    let worker = Worker::start(&services.observer);
    let decisions = services.decisions.as_ref();
    let grant = decisions
        .decide(update_proposal())
        .unwrap()
        .authorization
        .unwrap();
    let probe = Probe {
        applies: Cell::new(0),
        stop_after_apply: None,
    };
    let mut registry = CapabilityRegistry::default();
    let client = ExecutionClient::new(worker.addr, [0; 32]);
    assert!(client.execute(&grant, decisions, &registry).is_err());
    assert!(client.is_paused());
    assert_eq!(
        client
            .reconnect(worker.addr, worker.key, decisions)
            .unwrap(),
        Status::Ready
    );
    assert!(client
        .execute(&grant, decisions, &registry)
        .unwrap_err()
        .contains("缺少"));
    assert_eq!(
        services
            .execution_fact(&grant.id, "execution.select")
            .status,
        "error"
    );
    registry.register("probe", &probe).unwrap();
    let mut wrong_target = grant.clone();
    wrong_target.change.target.id = "other".into();
    let mut stale = grant.clone();
    stale.change.target.version = Some(9);
    let mut wrong_scope = grant.clone();
    wrong_scope.change.scope = "another-session".into();
    let mut substituted = grant.clone();
    substituted.change.payload = serde_json::to_value(definition(4)).unwrap();
    for invalid in [&wrong_target, &stale, &wrong_scope, &substituted] {
        assert!(client.execute(invalid, decisions, &registry).is_err());
    }
    let mut tampered = grant.clone();
    tampered.acceptance = json!({"generation":7});
    assert!(client.execute(&tampered, decisions, &registry).is_err());
    assert_eq!(
        decisions.get(&grant.id).unwrap().unwrap().status,
        Status::Ready
    );
    assert_eq!(probe.applies.get(), 0);
    client
        .execute(&grant, decisions, &registry)
        .unwrap()
        .result
        .unwrap();
    assert!(client.execute(&grant, decisions, &registry).is_err());
    assert_eq!(probe.applies.get(), 1);
}

#[test]
fn lost_worker_after_apply_preserves_effect_and_blocks_replay() {
    let services = Services::start();
    let worker = Worker::start(&services.observer);
    let (runtime_observation, runtime_sink) = runtime_observation(services.observer.addr.clone());
    let client = worker.client().with_observer(runtime_sink);
    let decisions = services.decisions.as_ref();
    let grant = decisions
        .decide(update_proposal())
        .unwrap()
        .authorization
        .unwrap();
    let probe = Probe {
        applies: Cell::new(0),
        stop_after_apply: Some(&worker),
    };
    let mut registry = CapabilityRegistry::default();
    registry.register("probe", &probe).unwrap();
    let outcome = client.execute(&grant, decisions, &registry).unwrap();
    assert!(outcome.result.is_ok());
    assert!(outcome.record_error.is_some());
    assert!(client.is_paused());
    runtime_observation.flush().unwrap();
    let applied = services.execution_fact(&grant.id, "execution.apply");
    assert_eq!(applied.status, "ok");
    let interrupted = services.execution_fact(&grant.id, "execution.delivery");
    assert_eq!(interrupted.status, "interrupted");
    assert!(remote_facts(&services.observer.addr, "execution")
        .iter()
        .all(|fact| fact.operation_id != grant.id || fact.kind != "execution.unknown"));
    let restarted = Worker::start(&services.observer);
    assert!(client
        .reconnect(restarted.addr, restarted.key, decisions)
        .is_err());
    assert!(client.execute(&grant, decisions, &registry).is_err());
    assert!(restarted
        .client()
        .execute(&grant, decisions, &registry)
        .is_err());
    assert_eq!(probe.applies.get(), 1);
    assert_eq!(
        decisions.get(&grant.id).unwrap().unwrap().status,
        Status::Consumed
    );
}

#[test]
fn ambiguous_consume_is_unknown_without_fabricating_apply_failure() {
    let services = Services::start();
    let worker = Worker::start(&services.observer);
    let (runtime_observation, runtime_sink) = runtime_observation(services.observer.addr.clone());
    let client = worker.client().with_observer(runtime_sink);
    let decisions = services.decisions.as_ref();
    let grant = decisions
        .decide(update_proposal())
        .unwrap()
        .authorization
        .unwrap();
    let probe = Probe {
        applies: Cell::new(0),
        stop_after_apply: None,
    };
    let mut registry = CapabilityRegistry::default();
    registry.register("probe", &probe).unwrap();
    let ambiguous = LoseConsumeAck {
        decisions,
        worker: &worker,
    };

    assert!(client.execute(&grant, &ambiguous, &registry).is_err());
    assert!(client.is_paused());
    assert_eq!(probe.applies.get(), 0);
    runtime_observation.flush().unwrap();

    let unknown = services.execution_fact(&grant.id, "execution.unknown");
    assert_eq!(unknown.status, "unknown");
    assert_eq!(unknown.data["decision_id"], grant.id);
    assert_eq!(
        unknown.error.as_ref().map(|error| error.message.as_str()),
        Some("执行交付中断，授权消费或实施结果未知，禁止重放")
    );
    let facts = remote_facts(&services.observer.addr, "execution");
    assert!(!facts
        .iter()
        .any(|fact| fact.operation_id == grant.id && fact.kind == "execution.apply"));
    assert!(!facts.iter().any(|fact| {
        fact.operation_id == grant.id
            && fact.kind == "execution.delivery"
            && fact.status == "not_executed"
    }));
    assert!(!unknown.json_value().to_string().contains("token"));
    assert_eq!(
        decisions.get(&grant.id).unwrap().unwrap().status,
        Status::Consumed
    );
}

struct InstancePolicy;

impl Policy for InstancePolicy {
    fn decider(&self) -> Principal {
        Principal::new("policy", "instance-test")
    }

    fn version(&self) -> &str {
        "instance-test-1"
    }

    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String> {
        let approved = match proposal.proposer.kind.as_str() {
            "model" => {
                proposal.proposer == Principal::new("model", "agent-model")
                    && proposal.change.target.kind == "tool"
                    && proposal.change.target.id == "scale"
                    && matches!(
                        proposal.change.operation.as_str(),
                        "create_tool" | "update_tool"
                    )
            }
            "operator" => ExecutionActivation::parse(&proposal.change).is_ok(),
            _ => false,
        };
        Ok(Evaluation {
            approved,
            reason: if approved { "allowed" } else { "denied" }.into(),
        })
    }
}

fn switch_instance(decisions: &Authority, instance: &ExecutionInstance, expected_generation: u64) {
    let proposal = Proposal {
        proposer: Principal::new("operator", "instance-test"),
        change: ExecutionActivation {
            identity: instance.identity.clone(),
            version: instance.version.clone(),
            expected_generation,
        }
        .change(),
        references: References::default(),
    };
    let grant = decisions
        .decide(proposal)
        .unwrap()
        .authorization
        .expect("switch should be approved");
    if expected_generation > 0 {
        decisions.pause_execution_admission_for(&grant).unwrap();
    }
    assert_eq!(
        decisions.activate_execution_instance(&grant).unwrap(),
        *instance
    );
    if expected_generation > 0 {
        decisions.resume_execution_admission_for(&grant).unwrap();
    }
}

#[test]
fn stale_worker_instance_is_rejected_before_consume_and_apply() {
    let dir = Scratch::new("instance-worker");
    let observer = ObserverProcess::spawn(&dir.0.join("facts"));
    let decisions = Authority::new(
        SqliteDecisionStore::open(dir.0.join("decisions.sqlite")).unwrap(),
        InstancePolicy,
        Duration::from_secs(60),
    );
    let v1 = ExecutionInstance {
        identity: "executor-v1".into(),
        version: "v1".into(),
        generation: 1,
    };
    let v2 = ExecutionInstance {
        identity: "executor-v2".into(),
        version: "v2".into(),
        generation: 2,
    };
    switch_instance(&decisions, &v1, 0);
    let worker_v1 = Worker::start_with_instance(&observer, Some(v1.clone()));
    switch_instance(&decisions, &v2, 1);
    let worker_v2 = Worker::start_with_instance(&observer, Some(v2.clone()));
    assert!(worker_v1
        .process
        .lock()
        .unwrap()
        .try_wait()
        .unwrap()
        .is_none());
    assert!(worker_v2
        .process
        .lock()
        .unwrap()
        .try_wait()
        .unwrap()
        .is_none());

    let grant = decisions
        .decide(update_proposal())
        .unwrap()
        .authorization
        .unwrap();
    assert_eq!(grant.execution_instance.as_ref(), Some(&v2));
    let probe = Probe {
        applies: Cell::new(0),
        stop_after_apply: None,
    };
    let mut registry = CapabilityRegistry::default();
    registry.register("probe", &probe).unwrap();

    let v1_client = worker_v1.client().with_instance(v1.clone());
    let error = v1_client
        .execute(&grant, &decisions, &registry)
        .unwrap_err();
    assert!(error.contains("执行实例"), "{error}");
    assert_eq!(probe.applies.get(), 0);
    assert_eq!(
        decisions.get(&grant.id).unwrap().unwrap().status,
        Status::Ready
    );
    assert!(worker_v1
        .process
        .lock()
        .unwrap()
        .try_wait()
        .unwrap()
        .is_none());

    let mismatched_client =
        ExecutionClient::new(worker_v1.addr, worker_v1.key).with_instance(v2.clone());
    let error = mismatched_client
        .execute(&grant, &decisions, &registry)
        .unwrap_err();
    assert!(error.contains("执行实例"), "{error}");
    assert_eq!(probe.applies.get(), 0);
    assert_eq!(
        decisions.get(&grant.id).unwrap().unwrap().status,
        Status::Ready
    );

    let v2_client = worker_v2.client().with_instance(v2.clone());
    let outcome = v2_client.execute(&grant, &decisions, &registry).unwrap();
    assert!(outcome.result.is_ok());
    assert!(outcome.record_error.is_none());
    assert_eq!(probe.applies.get(), 1);
    assert_eq!(
        decisions.get(&grant.id).unwrap().unwrap().status,
        Status::Succeeded
    );
    assert!(v2_client.execute(&grant, &decisions, &registry).is_err());
    assert_eq!(probe.applies.get(), 1);
}
