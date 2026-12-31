use std::cell::Cell;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fasthi_loop::authority_contracts::{
    Authorization, DecisionPort, DecisionService, ExecutionReport, Receipt,
};
use fasthi_loop::decision_authority::{
    Authority, Change, DecisionRecord, DecisionStore, Evaluation, Policy, Principal, Proposal,
    References, SqliteDecisionStore, Status, Target,
};
use fasthi_loop::execution_authority::{
    Capability, ExecutionAuthority, ExecutionFact, ExecutionObserver,
};
use fasthi_loop::observability::{FactQuery, Observation};
use fasthi_loop::tool_management::{
    Executable, Executor, Executors, Growth, JsonToolStore, QuickJs, ToolChange, ToolDefinition,
    ToolStore,
};
use fasthi_loop::{
    Agent, CancelToken, DoneReason, Model, ModelError, ModelEvent, ModelRequest, ModelStream, Msg,
    RunOutcome, ToolCall, ToolCtx,
};
use futures_util::stream;
use serde_json::json;

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "fasti-decision-{name}-{}-{now}",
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

struct TestPolicy;

impl Policy for TestPolicy {
    fn decider(&self) -> Principal {
        Principal::new("policy", "test")
    }
    fn version(&self) -> &str {
        "2026-1"
    }
    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String> {
        let approved = match proposal.proposer.kind.as_str() {
            "model" => {
                proposal.change.operation == "create_tool" && proposal.change.target.id == "scale"
            }
            "user" => matches!(
                proposal.change.operation.as_str(),
                "pin" | "unpin" | "unload"
            ),
            _ => false,
        };
        Ok(Evaluation {
            approved,
            reason: if approved {
                "create allowed"
            } else {
                "change denied"
            }
            .into(),
        })
    }
}

fn authority(path: &std::path::Path, ttl: Duration) -> Authority {
    Authority::new(SqliteDecisionStore::open(path).unwrap(), TestPolicy, ttl)
}

fn proposal() -> Proposal {
    Proposal {
        proposer: Principal::new("model", "script"),
        change: Change {
            scope: "scope".into(),
            operation: "create_tool".into(),
            target: Target {
                kind: "tool".into(),
                id: "scale".into(),
                version: Some(2),
            },
            payload: json!({"factor": 2}),
        },
        references: References::default(),
    }
}

// Exercise a transport boundary in both directions, without sharing any grant object.
fn wire<T: serde::Serialize + serde::de::DeserializeOwned>(value: &T) -> T {
    serde_json::from_slice(&serde_json::to_vec(value).unwrap()).unwrap()
}

struct WirePort<'a>(&'a Authority);

impl DecisionPort for WirePort<'_> {
    fn consume(&self, grant: &Authorization, actual: &Change) -> Result<Receipt, String> {
        self.0
            .consume(&wire(grant), &wire(actual))
            .map(|r| wire(&r))
    }

    fn report(&self, report: ExecutionReport) -> Result<(), String> {
        self.0.report(wire(&report))
    }
}

struct TestCapability {
    actual: Change,
    calls: Cell<usize>,
    fail: bool,
}

impl Capability for TestCapability {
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
        if self.fail {
            Err("执行错误".into())
        } else {
            Ok(())
        }
    }
}

#[test]
fn execution_rejections_are_observable_without_spending_the_grant() {
    struct BadPort;
    impl DecisionPort for BadPort {
        fn consume(&self, grant: &Authorization, _: &Change) -> Result<Receipt, String> {
            // An adapter error may contain credentials. Only a fixed summary may reach facts.
            if grant.token[0] == 0 {
                return Err(serde_json::to_string(grant).unwrap());
            }
            Ok(Receipt {
                id: "wrong-decision".into(),
                token: grant.token,
            })
        }
        fn report(&self, _: ExecutionReport) -> Result<(), String> {
            panic!("invalid receipt must not be used")
        }
    }

    let temp = Scratch::new("execution-rejections");
    let observation = Observation::open_dir(temp.0.join("facts")).unwrap();
    let trace = Arc::new(observation.agent("execution"));
    let service = authority(&temp.0.join("decisions.sqlite"), Duration::from_secs(20))
        .with_observer(trace.clone());
    let grant = service.decide(proposal()).unwrap().authorization.unwrap();
    let execution = ExecutionAuthority::new(&service).with_observer(trace.clone());
    let mut capability = TestCapability {
        actual: grant.change.clone(),
        calls: Cell::new(0),
        fail: false,
    };
    assert!(execution.execute(&grant, &[]).unwrap_err().contains("缺少"));
    assert!(execution
        .execute(&grant, &[&capability, &capability])
        .is_err());
    capability.actual.target.version = Some(3);
    assert!(execution.execute(&grant, &[&capability]).is_err());
    capability.actual = grant.change.clone();

    let broken = ExecutionAuthority::new(&BadPort).with_observer(trace);
    let mut copy = grant.clone();
    copy.token[0] = 0;
    let error = broken.execute(&copy, &[&capability]).unwrap_err();
    assert_eq!(error, serde_json::to_string(&copy).unwrap());
    let leaked_token = serde_json::to_string(&copy.token).unwrap();
    copy.token[0] = 1;
    assert!(broken.execute(&copy, &[&capability]).is_err());

    assert_eq!(capability.calls.get(), 0);
    assert_eq!(
        service.get(&grant.id).unwrap().unwrap().status,
        Status::Ready
    );
    observation.flush().unwrap();
    let mut facts = observation
        .query(&FactQuery::new().module("execution"))
        .unwrap()
        .facts;
    facts.sort_by_key(|f| f.source_seq);
    let expected = [
        ("select", "缺少匹配的执行能力"),
        ("select", "执行能力匹配不唯一"),
        ("inspect", "执行目标、版本、范围或内容与授权不匹配"),
        ("consume", "授权消费失败"),
        ("receipt", "消费回执与决策不匹配"),
    ];
    assert_eq!(facts.len(), expected.len());
    for (fact, (stage, summary)) in facts.iter().zip(expected) {
        assert_eq!(fact.operation_id, grant.id);
        assert_eq!(fact.data["decision_id"], grant.id);
        assert_eq!(fact.data["target_kind"], "tool");
        assert_eq!(fact.data["target"], "scale");
        assert_eq!(fact.data["version"], 2);
        assert_eq!(fact.data["stage"], stage);
        assert_eq!(fact.status, "error");
        assert_eq!(fact.error.as_ref().unwrap().message, summary);
        let json = fact.json_value().to_string();
        assert!(!json.contains("token") && !json.contains(&leaked_token));
    }
    execution
        .execute(&grant, &[&capability])
        .unwrap()
        .result
        .unwrap();
    assert_eq!(capability.calls.get(), 1);
}

#[test]
fn execution_observer_failure_cannot_change_the_outcome() {
    struct BrokenObserver;
    impl ExecutionObserver for BrokenObserver {
        fn record(&self, fact: ExecutionFact<'_>) -> Result<(), String> {
            if fact.status == "ok" {
                panic!("observer failed");
            }
            Err("observer unavailable".into())
        }
    }
    let temp = Scratch::new("observer-failure");
    let service = authority(&temp.0.join("decisions.sqlite"), Duration::from_secs(20));
    let execution = ExecutionAuthority::new(&service).with_observer(Arc::new(BrokenObserver));
    for fail in [false, true] {
        let grant = service.decide(proposal()).unwrap().authorization.unwrap();
        let capability = TestCapability {
            actual: grant.change.clone(),
            calls: Cell::new(0),
            fail,
        };
        assert_eq!(
            execution.execute(&grant, &[]).unwrap_err(),
            "缺少匹配的执行能力"
        );
        let outcome = execution.execute(&grant, &[&capability]).unwrap();
        assert_eq!(capability.calls.get(), 1);
        assert_eq!(
            outcome.result,
            if fail {
                Err("执行错误".into())
            } else {
                Ok(())
            }
        );
        assert!(outcome.record_error.is_none());
        assert_eq!(
            service.get(&grant.id).unwrap().unwrap().status,
            if fail {
                Status::Failed
            } else {
                Status::Succeeded
            }
        );
    }
}

#[test]
fn exact_grant_is_single_use_and_durable() {
    let temp = Scratch::new("consumption");
    let path = temp.0.join("decisions.sqlite");
    let proposal = proposal();
    let service = authority(&path, Duration::from_secs(20));
    let decision = service.decide(proposal.clone()).unwrap();
    let grant = wire(&decision.authorization.unwrap());
    let port = WirePort(&service);
    let execution = ExecutionAuthority::new(&port);
    let mut capability = TestCapability {
        actual: proposal.change.clone(),
        calls: Cell::new(0),
        fail: false,
    };
    let id = grant.decision_id().to_owned();
    for mismatch in [
        Change {
            target: Target {
                id: "other".into(),
                ..proposal.change.target.clone()
            },
            ..proposal.change.clone()
        },
        Change {
            target: Target {
                version: Some(3),
                ..proposal.change.target.clone()
            },
            ..proposal.change.clone()
        },
        Change {
            payload: json!({"factor": 3}),
            ..proposal.change.clone()
        },
        Change {
            scope: "other".into(),
            ..proposal.change.clone()
        },
        Change {
            operation: "overwrite".into(),
            ..proposal.change.clone()
        },
    ] {
        capability.actual = mismatch.clone();
        assert!(execution.execute(&grant, &[&capability]).is_err());
        let mut forged = grant.clone();
        forged.change = mismatch;
        assert!(execution.execute(&forged, &[&capability]).is_err());
    }
    capability.actual = proposal.change.clone();
    let mut forged = grant.clone();
    forged.token[0] ^= 1;
    assert!(execution.execute(&forged, &[&capability]).is_err());
    let mut forged = grant.clone();
    forged.acceptance = json!(null);
    assert!(execution.execute(&forged, &[&capability]).is_err());
    let mut forged = grant.clone();
    forged.expires_at_ms += 1;
    assert!(execution.execute(&forged, &[&capability]).is_err());
    assert!(execution.execute(&grant, &[]).is_err());
    assert!(execution
        .execute(&grant, &[&capability, &capability])
        .is_err());
    assert_eq!(capability.calls.get(), 0);
    assert_eq!(service.get(&id).unwrap().unwrap().status, Status::Ready);
    let mut unrelated = TestCapability {
        actual: proposal.change.clone(),
        calls: Cell::new(0),
        fail: true,
    };
    unrelated.actual.target.kind = "other".into();
    execution
        .execute(&grant, &[&unrelated, &capability])
        .unwrap()
        .result
        .unwrap();
    assert_eq!(unrelated.calls.get(), 0);
    assert!(execution.execute(&grant, &[&capability]).is_err());
    assert_eq!(capability.calls.get(), 1);

    let failed = service
        .decide(proposal.clone())
        .unwrap()
        .authorization
        .unwrap();
    let failed_id = failed.decision_id().to_owned();
    capability.fail = true;
    assert_eq!(
        execution
            .execute(&failed, &[&capability])
            .unwrap()
            .result
            .unwrap_err(),
        "执行错误"
    );
    assert!(execution.execute(&failed, &[&capability]).is_err());
    assert_eq!(capability.calls.get(), 2);
    drop(service);

    let reopened = authority(&path, Duration::ZERO);
    assert_eq!(
        reopened.get(&id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let failure = reopened.get(&failed_id).unwrap().unwrap();
    assert_eq!(failure.status, Status::Failed);
    assert_eq!(failure.execution_error.as_deref(), Some("执行错误"));
    let execution = ExecutionAuthority::new(&reopened);
    assert!(execution.execute(&grant, &[&capability]).is_err());
    let expired = reopened
        .decide(proposal.clone())
        .unwrap()
        .authorization
        .unwrap();
    assert!(execution
        .execute(&expired, &[&capability])
        .unwrap_err()
        .contains("过期"));
    assert_eq!(capability.calls.get(), 2);
    let mut admin = proposal.clone();
    admin.change.target.kind = "decision_authority".into();
    assert!(reopened.decide(admin).unwrap().authorization.is_none());
}

#[test]
fn only_the_consumer_can_report_once() {
    let temp = Scratch::new("receipt");
    let service = authority(&temp.0.join("decisions.sqlite"), Duration::from_secs(20));
    let grant = service.decide(proposal()).unwrap().authorization.unwrap();
    let receipt = service.consume(&grant, &grant.change).unwrap();
    let mut fake = wire(&receipt);
    fake.token[0] ^= 1;
    assert!(service
        .report(ExecutionReport {
            receipt: fake,
            result: Ok(())
        })
        .is_err());
    assert_eq!(
        service.get(&grant.id).unwrap().unwrap().status,
        Status::Consumed
    );
    service
        .report(ExecutionReport {
            receipt: wire(&receipt),
            result: Err("apply failed".into()),
        })
        .unwrap();
    assert!(service
        .report(ExecutionReport {
            receipt,
            result: Ok(())
        })
        .is_err());
    assert_eq!(
        service.get(&grant.id).unwrap().unwrap().status,
        Status::Failed
    );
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

#[derive(Default, PartialEq, Clone, Copy)]
enum Update {
    #[default]
    Denied,
    Paused,
    Applied,
    Fault,
    Unmet,
}

#[derive(Default)]
struct Script {
    step: Cell<usize>,
    update: Update,
}

impl Model for Script {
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
                if self.update == Update::Paused {
                    assert!(request.messages.iter().any(|msg| matches!(
                        msg, Msg::Context(text) if text.contains("scale 已发布")
                            && text.contains("终态记录异常") && text.contains("变更已暂停")
                    )));
                    assert!(!request.messages.iter().any(|msg| matches!(
                        msg, Msg::Context(text) if text.contains("发布失败")
                    )));
                }
                Some(("scale", json!({"n": 7})))
            }
            2 => {
                assert_eq!(result(request, "call-1", false), "14");
                let mut update = definition(3);
                if self.update == Update::Fault {
                    update.implementation = json!({"source":"("});
                }
                Some(("update_tool", serde_json::to_value(update).unwrap()))
            }
            3 => {
                match self.update {
                    Update::Denied => assert!(result(request, "call-2", true).contains("拒绝")),
                    Update::Paused => assert!(result(request, "call-2", true).contains("暂停")),
                    Update::Applied | Update::Fault | Update::Unmet => {
                        assert!(result(request, "call-2", false).contains("已批准"));
                        if self.update != Update::Applied {
                            assert!(request.messages.iter().any(|msg| matches!(msg,
                                Msg::Context(text) if text.contains("scale") && text.contains("发布失败")
                            )));
                        }
                    }
                }
                let expected = if self.update == Update::Applied {
                    "乘以 3"
                } else {
                    "乘以 2"
                };
                assert_eq!(scale.unwrap().description, expected);
                Some(("scale", json!({"n": 8})))
            }
            4 => {
                let expected = if self.update == Update::Applied {
                    "24"
                } else {
                    "16"
                };
                assert_eq!(result(request, "call-3", false), expected);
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

#[tokio::test]
async fn managed_quickjs_growth_and_observation() {
    let temp = Scratch::new("growth");
    let db = temp.0.join("decisions.sqlite");
    let observation = Observation::open_dir(temp.0.join("facts")).unwrap();
    let trace = observation.agent("decision-test-agent");
    let authority =
        Arc::new(authority(&db, Duration::from_secs(20)).with_observer(Arc::new(trace.clone())));
    let mut growth = Growth::managed(executors(), Some(authority.clone()));
    let pinned = temp.0.join("tools.json");
    growth
        .restore(Box::new(JsonToolStore(pinned.clone())))
        .unwrap();
    let catalog = growth.catalog();
    catalog.set_lifecycle_sink(Arc::new(trace.clone()));
    assert!(catalog.create(definition(2)).is_err());
    let registry = growth.registry();
    let mut agent = Agent::new(Box::new(Script::default()))
        .tools(registry)
        .turn_hooks(Box::new(growth))
        .add_loop_sink(trace.into_sink());
    assert_eq!(
        agent.run("创建工具、调用、尝试更新再调用").await,
        RunOutcome::Completed
    );
    assert_eq!(catalog.get("scale").unwrap().version, Some(1));
    assert!(catalog.update(definition(3)).is_err());
    assert!(catalog.pin("scale").is_err());
    assert!(catalog.unpin("scale").is_err());
    assert!(!catalog.unload("scale"));
    assert!(!pinned.exists());
    assert_eq!(catalog.get("scale").unwrap().version, Some(1));

    let user = Principal::new("user", "test-operator");
    assert!(catalog
        .request_change(ToolChange::Pin("scale".into()), user.clone())
        .unwrap());
    assert!(pinned.exists());
    assert!(catalog
        .request_change(ToolChange::Unload("scale".into()), user.clone())
        .unwrap());
    assert!(catalog.definition("scale").is_none());
    assert!(catalog
        .request_change(ToolChange::Unpin("scale".into()), user)
        .unwrap());
    assert!(catalog.get("scale").is_none());

    observation.flush().unwrap();
    let records = authority.recent(20).unwrap();
    let approved = records
        .iter()
        .find(|r| r.status == Status::Succeeded && r.proposal.change.operation == "create_tool")
        .expect("缺少批准执行记录");
    let denied = records
        .iter()
        .find(|r| r.proposal.references.call_id.as_deref() == Some("call-2"))
        .expect("缺少更新决策");
    assert_eq!(denied.status, Status::Denied);
    assert_eq!(denied.proposal.change.target.version, Some(1));
    assert!(approved.proposal.references.run_id.is_some());
    assert!(approved.proposal.references.operation_id.is_some());
    let facts = observation
        .query(&FactQuery::new().limit(500))
        .unwrap()
        .facts;
    for (id, kind, status) in [
        (&approved.id, "decision.proposed", "ok"),
        (&approved.id, "decision.decided", "approved"),
        (&approved.id, "decision.execution", "ok"),
        (&denied.id, "decision.decided", "denied"),
    ] {
        assert!(
            facts
                .iter()
                .any(|f| &f.operation_id == id && f.kind == kind && f.status == status),
            "缺少事实 {kind} {status}"
        );
    }
}

#[test]
fn failed_unpin_keeps_catalog_and_generation_unchanged() {
    let temp = Scratch::new("unpin");
    let service = Arc::new(authority(
        &temp.0.join("decisions.sqlite"),
        Duration::from_secs(20),
    ));
    let saved = JsonToolStore(temp.0.join("tools.json"));
    saved.save(&definition(2)).unwrap();
    let mut growth = Growth::managed(executors(), Some(service.clone()));
    growth
        .restore(Box::new(JsonToolStore(saved.0.clone())))
        .unwrap();
    let catalog = growth.catalog();
    let user = Principal::new("user", "test");
    assert!(saved.remove("scale").unwrap());
    assert!(catalog
        .request_change(ToolChange::Unpin("scale".into()), user.clone())
        .is_err());
    assert_eq!(
        catalog.get("scale").unwrap().pinned_definition,
        Some(definition(2))
    );
    catalog
        .request_change(ToolChange::Pin("scale".into()), user)
        .unwrap();
    let records = service.recent(2).unwrap();
    assert_eq!(records[1].status, Status::Failed);
    assert_eq!(records[0].status, Status::Succeeded);
    assert_eq!(records[0].proposal.change.target.version, Some(1));
}

struct EditPolicy(Update);

impl Policy for EditPolicy {
    fn decider(&self) -> Principal {
        TestPolicy.decider()
    }
    fn version(&self) -> &str {
        "edits-1"
    }
    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String> {
        Ok(Evaluation {
            approved: proposal.proposer.kind == "model"
                && proposal.change.target.id == "scale"
                && matches!(
                    proposal.change.operation.as_str(),
                    "create_tool" | "update_tool"
                ),
            reason: "scripted edits".into(),
        })
    }
    fn acceptance(&self, proposal: &Proposal) -> serde_json::Value {
        let expected = match proposal.change.operation.as_str() {
            "create_tool" => 1,
            _ if self.0 == Update::Unmet => 99,
            _ => 2,
        };
        json!({"generation":expected})
    }
}

#[tokio::test]
async fn approved_update_publishes_only_on_success_and_reports_actual_result() {
    for update in [Update::Applied, Update::Fault, Update::Unmet] {
        let temp = Scratch::new("update");
        let observation = Observation::open_dir(temp.0.join("facts")).unwrap();
        let trace = observation.agent("execution-test");
        let service = Arc::new(
            Authority::new(
                SqliteDecisionStore::open(temp.0.join("decisions.sqlite")).unwrap(),
                EditPolicy(update),
                Duration::from_secs(20),
            )
            .with_observer(Arc::new(trace.clone())),
        );
        let growth = Growth::managed(executors(), Some(service.clone()));
        let catalog = growth.catalog();
        catalog.set_execution_observer(Arc::new(trace.clone()));
        let mut agent = Agent::new(Box::new(Script {
            update,
            ..Default::default()
        }))
        .tools(growth.registry())
        .turn_hooks(Box::new(growth))
        .add_loop_sink(trace.into_sink());
        assert_eq!(agent.run("更新并调用").await, RunOutcome::Completed);
        let success = update == Update::Applied;
        let records = service.recent(10).unwrap();
        assert_eq!(records.len(), 2);
        let record = &records[0];
        assert_eq!(record.proposal.change.operation, "update_tool");
        assert_eq!(record.proposal.change.target.version, Some(1));
        assert_eq!(
            record.proposal.references.call_id.as_deref(),
            Some("call-2")
        );
        assert_eq!(
            record.status,
            if success {
                Status::Succeeded
            } else {
                Status::Failed
            }
        );
        assert_eq!(record.execution_error.is_some(), !success);
        if update == Update::Unmet {
            assert!(record
                .execution_error
                .as_ref()
                .unwrap()
                .contains("验收条件"));
        }
        assert_eq!(
            catalog.get("scale").unwrap().version,
            Some(if success { 2 } else { 1 })
        );
        observation.flush().unwrap();
        let facts = observation
            .query(&FactQuery::new().limit(500))
            .unwrap()
            .facts;
        let expected = if success { "ok" } else { "error" };
        assert!(facts.iter().any(|f| f.operation_id == record.id
            && f.kind == "decision.execution"
            && f.status == expected
            && f.call_id == record.proposal.references.call_id));
        assert!(facts.iter().any(|f| f.operation_id == record.id
            && f.kind == "execution.apply"
            && f.status == expected
            && f.error.is_some() == !success));
    }
}

struct BrokenStore;

impl DecisionStore for BrokenStore {
    fn insert(&self, _: &DecisionRecord) -> Result<(), String> {
        Err("disk unavailable".into())
    }
    fn get(&self, _: &str) -> Result<Option<DecisionRecord>, String> {
        unreachable!()
    }
    fn recent(&self, _: usize) -> Result<Vec<DecisionRecord>, String> {
        unreachable!()
    }
    fn transition(&self, _: &str, _: Status, _: Status, _: Option<&str>) -> Result<bool, String> {
        unreachable!()
    }
}

#[test]
fn unavailable_storage_fails_closed() {
    let temp = Scratch::new("unavailable");
    let saved = JsonToolStore(temp.0.join("tools.json"));
    saved.save(&definition(2)).unwrap();
    let authority = Arc::new(Authority::new(
        BrokenStore,
        TestPolicy,
        Duration::from_secs(1),
    ));
    let mut growth = Growth::managed(executors(), Some(authority.clone()));
    growth.restore(Box::new(saved)).unwrap();
    let registry = growth.registry();
    let ctx =
        fasthi_loop::ToolCtx::new("test-call".into(), CancelToken::default(), Arc::new(|_| {}));

    let mut new_tool = definition(3);
    new_tool.name = "candidate".into();
    let result = registry
        .get("create_tool")
        .unwrap()
        .run(&serde_json::to_string(&new_tool).unwrap(), &ctx);
    assert!(result.unwrap_err().contains("决策存储不可用"));
    assert!(authority.decide(proposal()).is_err());
    assert!(growth.catalog().definition("candidate").is_none());
    let existing = registry
        .get("scale")
        .unwrap()
        .run(r#"{"n":8}"#, &ctx)
        .unwrap();
    assert!(!existing.is_error);
    assert_eq!(existing.content, "16");
}

struct CountingExecutor {
    assemblies: Arc<AtomicUsize>,
    authority: Option<Arc<Authority>>,
}

impl Executor for CountingExecutor {
    fn assemble(&self, implementation: &serde_json::Value) -> Result<Box<dyn Executable>, String> {
        if let Some(authority) = &self.authority {
            let records = authority.recent(10).unwrap();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].status, Status::Consumed);
        }
        self.assemblies.fetch_add(1, Ordering::Relaxed);
        QuickJs.assemble(implementation)
    }
}

#[test]
fn rejected_and_unavailable_model_edits_do_not_assemble() {
    let temp = Scratch::new("no-assembly");
    let service = Authority::new(
        SqliteDecisionStore::open(temp.0.join("decisions.sqlite")).unwrap(),
        TestPolicy,
        Duration::from_secs(20),
    );
    for (authority, expected) in [
        (Some(Arc::new(service) as Arc<dyn DecisionService>), "拒绝"),
        (None, "不可用"),
    ] {
        let assemblies = Arc::new(AtomicUsize::new(0));
        let mut executors = Executors::default();
        executors.register(
            "quickjs",
            CountingExecutor {
                assemblies: assemblies.clone(),
                authority: None,
            },
        );
        let mut growth = Growth::managed(executors, authority);
        let saved = JsonToolStore(temp.0.join(format!("{expected}.json")));
        saved.save(&definition(2)).unwrap();
        growth.restore(Box::new(saved)).unwrap();
        assert_eq!(assemblies.swap(0, Ordering::Relaxed), 1);
        let registry = growth.registry();
        let ctx = ToolCtx::new("update".into(), CancelToken::default(), Arc::new(|_| {}));
        let error = registry
            .get("update_tool")
            .unwrap()
            .run(&serde_json::to_string(&definition(3)).unwrap(), &ctx)
            .unwrap_err();
        assert!(error.contains(expected), "{error}");
        let mut new_tool = definition(4);
        new_tool.name = "other".into();
        let error = registry
            .get("create_tool")
            .unwrap()
            .run(&serde_json::to_string(&new_tool).unwrap(), &ctx)
            .unwrap_err();
        assert!(error.contains(expected), "{error}");
        assert_eq!(assemblies.load(Ordering::Relaxed), 0);
    }
}

struct FailTerminalStore(SqliteDecisionStore);

impl DecisionStore for FailTerminalStore {
    fn insert(&self, record: &DecisionRecord) -> Result<(), String> {
        self.0.insert(record)
    }
    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String> {
        self.0.get(id)
    }
    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String> {
        self.0.recent(limit)
    }
    fn transition(
        &self,
        id: &str,
        from: Status,
        to: Status,
        error: Option<&str>,
    ) -> Result<bool, String> {
        if from == Status::Consumed {
            return Err("故意阻断终态写入".into());
        }
        self.0.transition(id, from, to, error)
    }
}

#[tokio::test]
async fn terminal_write_failure_reports_published_tool_and_pauses_growth() {
    let temp = Scratch::new("terminal-write");
    let path = temp.0.join("decisions.sqlite");
    let service = Arc::new(Authority::new(
        FailTerminalStore(SqliteDecisionStore::open(&path).unwrap()),
        TestPolicy,
        Duration::from_secs(20),
    ));
    let assemblies = Arc::new(AtomicUsize::new(0));
    let mut executors = Executors::default();
    executors.register(
        "quickjs",
        CountingExecutor {
            assemblies: assemblies.clone(),
            authority: Some(service.clone()),
        },
    );
    let growth = Growth::managed(executors, Some(service.clone()));
    let observation = Observation::open_dir(temp.0.join("facts")).unwrap();
    growth
        .catalog()
        .set_execution_observer(Arc::new(observation.agent("terminal")));
    let registry = growth.registry();
    let mut agent = Agent::new(Box::new(Script {
        update: Update::Paused,
        ..Script::default()
    }))
    .tools(registry)
    .turn_hooks(Box::new(growth));
    assert_eq!(agent.run("创建并调用工具").await, RunOutcome::Completed);
    // Creation was assembled exactly once. The subsequent update was blocked before assembly.
    assert_eq!(assemblies.load(Ordering::Relaxed), 1);
    assert!(service.decide(proposal()).is_err());
    let records = service.recent(10).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].status, Status::Consumed);
    observation.flush().unwrap();
    let facts = observation
        .query(&FactQuery::new().module("execution"))
        .unwrap()
        .facts;
    assert_eq!(facts.len(), 2);
    for (kind, status) in [("execution.apply", "ok"), ("execution.report", "error")] {
        assert!(facts.iter().any(|f| f.operation_id == records[0].id
            && f.kind == kind
            && f.status == status
            && f.error.is_some() == (status == "error")));
    }
    drop(agent);
    drop(service);
    assert_eq!(
        SqliteDecisionStore::open(&path)
            .unwrap()
            .get(&records[0].id)
            .unwrap()
            .unwrap()
            .status,
        Status::Consumed
    );
}
