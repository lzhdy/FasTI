use std::cell::Cell;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fasthi_loop::decision_authority::{
    Authority, Change, DecisionRecord, DecisionStore, Evaluation, Policy, Principal, Proposal,
    References, SqliteDecisionStore, Status, Target,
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

#[test]
fn exact_grant_is_single_use_and_durable() {
    let temp = Scratch::new("consumption");
    let path = temp.0.join("decisions.sqlite");
    let proposal = proposal();
    let service = authority(&path, Duration::from_secs(20));
    let decision = service.decide(proposal.clone()).unwrap();
    let grant = decision.authorization.unwrap();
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
        assert!(service
            .execute::<()>(&grant, &mismatch, || panic!("越权执行"))
            .is_err());
    }
    service
        .execute(&grant, &proposal.change, || Ok(()))
        .unwrap()
        .result
        .unwrap();
    assert!(service
        .execute::<()>(&grant, &proposal.change, || panic!("重放"))
        .is_err());

    let failed = service
        .decide(proposal.clone())
        .unwrap()
        .authorization
        .unwrap();
    let failed_id = failed.decision_id().to_owned();
    assert_eq!(
        service
            .execute::<()>(&failed, &proposal.change, || Err("执行错误".into()))
            .unwrap()
            .result
            .unwrap_err(),
        "执行错误"
    );
    assert!(service
        .execute::<()>(&failed, &proposal.change, || panic!("失败后重放"))
        .is_err());
    drop(service);

    let reopened = authority(&path, Duration::ZERO);
    assert_eq!(
        reopened.get(&id).unwrap().unwrap().status,
        Status::Succeeded
    );
    let failure = reopened.get(&failed_id).unwrap().unwrap();
    assert_eq!(failure.status, Status::Failed);
    assert_eq!(failure.execution_error.as_deref(), Some("执行错误"));
    assert!(reopened
        .execute::<()>(&grant, &proposal.change, || panic!("重启后重放"))
        .is_err());
    let expired = reopened
        .decide(proposal.clone())
        .unwrap()
        .authorization
        .unwrap();
    assert!(reopened
        .execute::<()>(&expired, &proposal.change, || panic!("过期后执行"))
        .unwrap_err()
        .contains("过期"));
    let mut admin = proposal.clone();
    admin.change.target.kind = "decision_authority".into();
    assert!(reopened.decide(admin).unwrap().authorization.is_none());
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
                Some(content.clone())
            }
            _ => None,
        })
        .expect("缺少真实工具回灌")
}

#[derive(Default)]
struct Script {
    step: Cell<usize>,
    fail_terminal_write: bool,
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
                if self.fail_terminal_write {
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
                Some(("update_tool", serde_json::to_value(definition(3)).unwrap()))
            }
            3 => {
                let expected = if self.fail_terminal_write {
                    "暂停"
                } else {
                    "拒绝"
                };
                assert!(result(request, "call-2", true).contains(expected));
                assert_eq!(scale.unwrap().description, "乘以 2");
                Some(("scale", json!({"n": 8})))
            }
            4 => {
                assert_eq!(result(request, "call-3", false), "16");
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
    for (authority, expected) in [(Some(Arc::new(service)), "拒绝"), (None, "不可用")] {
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
    let registry = growth.registry();
    let mut agent = Agent::new(Box::new(Script {
        fail_terminal_write: true,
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
