//! Optional script executor: trusted configuration, JSON protocol, growth
//! snapshot binding, isolated authorized trials and persistence/restart.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fasthi_loop::authority_contracts::{
    ApplicationStatus, GrowthApplicationFields, GrowthDependency, GrowthPermission, References,
    ScreeningIssueCode,
};
use fasthi_loop::contracts::ToolFact;
use fasthi_loop::decision_authority::{
    Authority, Evaluation, Policy, Principal, Proposal, SqliteDecisionStore, Status,
};
use fasthi_loop::observability::{
    Fact, FactQuery, MemoryFactStore, Observation, ObservationConfig,
};
#[cfg(windows)]
use fasthi_loop::tool_management::PowerShell;
use fasthi_loop::tool_management::{
    script_digest, tool_growth_screening_with_script_executor, Executable, Executor, Executors,
    Growth, JsonToolStore, QuickJs, ScriptExecutor, ScriptExecutorConfig, ScriptLanguage,
    ToolChange, ToolDefinition,
};
use fasthi_loop::{
    Agent, CancelToken, DoneReason, Model, ModelError, ModelEvent, ModelRequest, ModelStream,
    RunOutcome, ToolCall, ToolCtx, ToolOutput,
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
        let directory =
            std::env::temp_dir().join(format!("fasti-script-{name}-{}-{now}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        Self(directory)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn fixture_path() -> PathBuf {
    std::path::absolute(env!("CARGO_BIN_EXE_fasti-script-fixture")).unwrap()
}

struct FakeLanguage;

impl ScriptLanguage for FakeLanguage {
    fn id(&self) -> &str {
        "powershell"
    }

    fn description(&self) -> &str {
        "offline deterministic fixture interpreter"
    }

    fn configure(&self, command: &mut Command, snapshot: &Path) {
        command.env("FASTI_SCRIPT_SNAPSHOT", snapshot);
    }
}

fn base_config(timeout_ms: u64) -> ScriptExecutorConfig {
    ScriptExecutorConfig::new(fixture_path())
        .enable()
        .with_timeout(Duration::from_millis(timeout_ms))
        .with_output_limit(64 * 1024)
}

fn value_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {"value": {"type": "integer"}},
        "required": ["value"]
    })
}

fn object_schema() -> Value {
    json!({"type": "object"})
}

fn implementation(script: &str, version: &str, schema: Value) -> Value {
    json!({
        "script": script,
        "version": version,
        "digest": script_digest(script),
        "output_schema": schema
    })
}

fn assemble(config: ScriptExecutorConfig, script: &str, schema: Value) -> Box<dyn Executable> {
    let executor = ScriptExecutor::new(config, FakeLanguage).unwrap();
    executor
        .assemble(&implementation(script, "test-v1", schema))
        .unwrap()
}

fn ctx_with_facts(call_id: &str, token: CancelToken) -> (ToolCtx, Arc<Mutex<Vec<ToolFact>>>) {
    let facts = Arc::new(Mutex::new(Vec::new()));
    let sink = facts.clone();
    let ctx = ToolCtx::new(call_id.into(), token, Arc::new(|_| {}))
        .with_fact_reporter(Arc::new(move |fact| sink.lock().unwrap().push(fact)));
    (ctx, facts)
}

fn error_body(output: &ToolOutput) -> Value {
    assert!(output.is_error, "expected error output: {}", output.content);
    serde_json::from_str(&output.content).unwrap()
}

#[test]
fn script_executor_is_disabled_by_default_and_validates_trusted_configuration() {
    let path = fixture_path();
    let config = ScriptExecutorConfig::new(&path);
    assert!(!config.is_enabled());
    let error = match ScriptExecutor::new(config, FakeLanguage) {
        Ok(_) => panic!("disabled executor must not be constructible"),
        Err(error) => error,
    };
    assert!(error.contains("禁用"), "{error}");

    for (config, expected) in [
        (
            ScriptExecutorConfig::new("relative/interpreter").enable(),
            "绝对路径",
        ),
        (
            ScriptExecutorConfig::new(path.with_extension("missing")).enable(),
            "不存在",
        ),
        (
            ScriptExecutorConfig::new(&path)
                .enable()
                .with_timeout(Duration::ZERO),
            "超时",
        ),
        (
            ScriptExecutorConfig::new(&path)
                .enable()
                .with_output_limit(0),
            "输出上限",
        ),
        (
            ScriptExecutorConfig::new(&path)
                .enable()
                .with_working_directory(path.with_extension("missing-dir")),
            "工作目录",
        ),
    ] {
        let error = match ScriptExecutor::new(config, FakeLanguage) {
            Ok(_) => panic!("invalid config accepted: {expected}"),
            Err(error) => error,
        };
        assert!(error.contains(expected), "{error}");
    }

    let executor = ScriptExecutor::new(base_config(2_000), FakeLanguage).unwrap();
    assert_eq!(executor.language_id(), "powershell");
    assert!(executor.implementation_help().contains("不是沙箱"));

    let valid = implementation("multiply 2", "test-v1", value_schema());
    assert!(executor.assemble(&valid).is_ok());

    let mut wrong_digest = valid.clone();
    wrong_digest["digest"] = json!(format!("sha256:{}", "0".repeat(64)));
    let error = executor.assemble(&wrong_digest).err().unwrap();
    assert!(error.contains("digest"), "{error}");

    let mut path_field = valid.clone();
    path_field["path"] = json!("C:/workspace/script.ps1");
    let error = executor.assemble(&path_field).err().unwrap();
    assert!(error.contains("path"), "{error}");

    let mut missing_contract = valid.clone();
    missing_contract
        .as_object_mut()
        .unwrap()
        .remove("output_schema");
    assert!(executor.assemble(&missing_contract).is_err());

    let mut bad_schema = valid.clone();
    bad_schema["output_schema"] = json!("not a schema");
    assert!(executor.assemble(&bad_schema).is_err());

    let mut too_long = valid.clone();
    too_long["timeout_ms"] = json!(10_000);
    let error = executor.assemble(&too_long).err().unwrap();
    assert!(error.contains("超时"), "{error}");

    let mut zero_timeout = valid.clone();
    zero_timeout["timeout_ms"] = json!(0);
    let error = executor.assemble(&zero_timeout).err().unwrap();
    assert!(error.contains("正整数"), "{error}");

    let mut empty_version = valid;
    empty_version["version"] = json!("");
    assert!(executor.assemble(&empty_version).is_err());
}

#[test]
fn script_protocol_uses_snapshot_json_contract_and_structured_errors() {
    // Success, stdin/stdout JSON contract, snapshot content and cleanup.
    let executable = assemble(base_config(2_000), "multiply 2", value_schema());
    let (ctx, facts) = ctx_with_facts("call-ok", CancelToken::default());
    let output = executable.run_with_context(&json!({"n": 7}), &ctx).unwrap();
    assert!(!output.is_error);
    let value: Value = serde_json::from_str(&output.content).unwrap();
    assert_eq!(value, json!({"value": 14}));
    let facts = facts.lock().unwrap().clone();
    let fact = facts
        .iter()
        .find(|fact| fact.kind == "tool.script.execution")
        .expect("script execution fact");
    assert_eq!(fact.status, "ok");
    assert_eq!(fact.data["language"], "powershell");
    assert_eq!(fact.data["implementation_version"], "test-v1");
    assert_eq!(fact.data["digest"], script_digest("multiply 2"));
    assert_eq!(fact.data["script_bytes"], "multiply 2".len());
    assert_eq!(fact.data["exit_code"], 0);
    assert_eq!(fact.data["outcome_unknown"], false);
    assert!(fact.data["duration_ms"].is_u64());
    assert!(fact.data["output_bytes"].as_u64().unwrap() > 0);
    assert!(fact.error.is_none());

    let snapshot = assemble(
        base_config(2_000),
        "snapshot",
        json!({"type":"object","properties":{"script":{"type":"string"}},"required":["script"]}),
    );
    let (ctx, _) = ctx_with_facts("call-snapshot", CancelToken::default());
    let output = snapshot.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    let body: Value = serde_json::from_str(&output.content).unwrap();
    assert_eq!(body["script"], "snapshot");

    // Environment allowlist excludes host secrets.
    std::env::set_var("FASTI_SCRIPT_TEST_SECRET", "must-not-leak");
    let env_script = assemble(
        base_config(2_000),
        "env FASTI_SCRIPT_TEST_SECRET",
        json!({"type":"object","properties":{"present":{"type":"boolean"}},"required":["present"]}),
    );
    let (ctx, _) = ctx_with_facts("call-env", CancelToken::default());
    let output = env_script.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    std::env::remove_var("FASTI_SCRIPT_TEST_SECRET");
    let body: Value = serde_json::from_str(&output.content).unwrap();
    assert_eq!(body["present"], false);
    let path_script = assemble(
        base_config(2_000),
        "env PATH",
        json!({"type":"object","properties":{"present":{"type":"boolean"}},"required":["present"]}),
    );
    let (ctx, _) = ctx_with_facts("call-path", CancelToken::default());
    let output = path_script
        .run_with_context(&json!({"n": 1}), &ctx)
        .unwrap();
    let body: Value = serde_json::from_str(&output.content).unwrap();
    assert_eq!(body["present"], true);

    // Default working directory is a private temporary snapshot directory and is removed.
    let cwd_script = assemble(
        base_config(2_000),
        "cwd",
        json!({"type":"object","properties":{"cwd":{"type":"string"}},"required":["cwd"]}),
    );
    let (ctx, _) = ctx_with_facts("call-cwd", CancelToken::default());
    let output = cwd_script.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    let body: Value = serde_json::from_str(&output.content).unwrap();
    let cwd = PathBuf::from(body["cwd"].as_str().unwrap());
    assert!(!cwd.exists(), "snapshot directory should be removed");

    let work = Scratch::new("working-directory");
    let cwd_script = assemble(
        base_config(2_000).with_working_directory(work.path().to_path_buf()),
        "cwd",
        json!({"type":"object","properties":{"cwd":{"type":"string"}},"required":["cwd"]}),
    );
    let (ctx, _) = ctx_with_facts("call-cwd-custom", CancelToken::default());
    let output = cwd_script.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    let body: Value = serde_json::from_str(&output.content).unwrap();
    assert_eq!(
        std::fs::canonicalize(body["cwd"].as_str().unwrap()).unwrap(),
        std::fs::canonicalize(work.path()).unwrap()
    );

    // Output schema failure.
    let wrong_schema = assemble(
        base_config(2_000),
        "raw {\"value\":\"not-an-integer\"}",
        value_schema(),
    );
    let (ctx, facts) = ctx_with_facts("call-schema", CancelToken::default());
    let output = wrong_schema
        .run_with_context(&json!({"n": 1}), &ctx)
        .unwrap();
    let body = error_body(&output);
    assert_eq!(body["kind"], "output_schema");
    assert_eq!(body["outcome_unknown"], false);
    let facts = facts.lock().unwrap().clone();
    assert_eq!(facts[0].status, "error");
    assert_eq!(facts[0].data["error_kind"], "output_schema");
    assert!(facts[0].error.is_some());

    // Invalid JSON output.
    let invalid = assemble(base_config(2_000), "invalid", value_schema());
    let (ctx, facts) = ctx_with_facts("call-invalid", CancelToken::default());
    let output = invalid.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    let body = error_body(&output);
    assert_eq!(body["kind"], "invalid_json");
    assert_eq!(body["outcome_unknown"], false);
    assert_eq!(facts.lock().unwrap()[0].data["error_kind"], "invalid_json");

    // Non-zero exit records stderr/exit code but is a confirmed failure.
    let exit = assemble(base_config(2_000), "exit 7", object_schema());
    let (ctx, facts) = ctx_with_facts("call-exit", CancelToken::default());
    let output = exit.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    let body = error_body(&output);
    assert_eq!(body["kind"], "nonzero_exit");
    assert_eq!(body["exit_code"], 7);
    assert_eq!(body["outcome_unknown"], false);
    assert!(body["stderr"].as_str().unwrap().contains("fixture exit"));
    let facts = facts.lock().unwrap().clone();
    assert_eq!(facts[0].status, "error");
    assert_eq!(facts[0].data["error_kind"], "nonzero_exit");
    assert_eq!(facts[0].data["exit_code"], 7);
    assert!(facts[0].error.as_deref().unwrap().contains("nonzero_exit"));

    // Timeout kills the process tree and marks the outcome unknown.
    let slow = assemble(base_config(120), "slow 5000", object_schema());
    let (ctx, facts) = ctx_with_facts("call-timeout", CancelToken::default());
    let started = std::time::Instant::now();
    let output = slow.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    assert!(started.elapsed() < Duration::from_secs(5));
    let body = error_body(&output);
    assert_eq!(body["kind"], "timeout");
    assert_eq!(body["outcome_unknown"], true);
    let facts = facts.lock().unwrap().clone();
    assert_eq!(facts[0].status, "unknown");
    assert_eq!(facts[0].data["outcome_unknown"], true);
    assert_eq!(facts[0].data["error_kind"], "timeout");

    // Cancellation during execution is unknown; pre-cancellation never spawns.
    let hold = assemble(base_config(5_000), "hold", object_schema());
    let token = CancelToken::default();
    let canceller = token.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(60));
        canceller.cancel();
    });
    let (ctx, facts) = ctx_with_facts("call-cancel", token);
    let started = std::time::Instant::now();
    let output = hold.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    assert!(started.elapsed() < Duration::from_secs(5));
    let body = error_body(&output);
    assert_eq!(body["kind"], "cancelled");
    assert_eq!(body["outcome_unknown"], true);
    assert_eq!(facts.lock().unwrap()[0].data["outcome_unknown"], true);

    let pre_cancelled = CancelToken::default();
    pre_cancelled.cancel();
    let (ctx, facts) = ctx_with_facts("call-pre-cancel", pre_cancelled);
    let output = slow.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    let body = error_body(&output);
    assert_eq!(body["kind"], "cancelled");
    assert_eq!(body["outcome_unknown"], false);
    assert_eq!(facts.lock().unwrap()[0].status, "error");

    // Output limits stop a flooding process.
    let big = assemble(
        base_config(2_000).with_output_limit(64),
        "big 5000",
        object_schema(),
    );
    let (ctx, facts) = ctx_with_facts("call-big", CancelToken::default());
    let output = big.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    let body = error_body(&output);
    assert_eq!(body["kind"], "output_limit");
    assert_eq!(body["outcome_unknown"], true);
    assert_eq!(facts.lock().unwrap()[0].data["error_kind"], "output_limit");
}

struct ScriptPolicy;

impl Policy for ScriptPolicy {
    fn decider(&self) -> Principal {
        Principal::new("policy", "script-review")
    }

    fn version(&self) -> &str {
        "script-policy-1"
    }

    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String> {
        let approved = match proposal.change.operation.as_str() {
            "pin" => true,
            "trial_tool" => {
                proposal.proposer.kind == "model" && proposal.proposer.id == "agent-model"
            }
            _ => false,
        };
        Ok(Evaluation {
            approved,
            reason: if approved {
                "script policy allowed".into()
            } else {
                "script policy denied".into()
            },
        })
    }

    fn evaluate_growth_application(
        &self,
        application: &fasthi_loop::authority_contracts::GrowthApplication,
    ) -> Result<Evaluation, String> {
        let approved = application.implementation_version == "approve"
            || application.implementation_version.starts_with("approve-");
        Ok(Evaluation {
            approved,
            reason: if approved {
                "确定性评审通过".into()
            } else {
                "确定性评审退回".into()
            },
        })
    }

    fn acceptance_growth_application(
        &self,
        application: &fasthi_loop::authority_contracts::GrowthApplication,
    ) -> Value {
        let next = application.change.target.version.unwrap_or(0) + 1;
        json!({"generation": next})
    }
}

fn executors_with_script() -> Executors {
    let mut executors = Executors::default();
    executors.register("quickjs", QuickJs);
    let config = base_config(3_000);
    executors.register(
        "powershell",
        ScriptExecutor::new(config, FakeLanguage).unwrap(),
    );
    executors
}

fn authority(path: &Path) -> Arc<Authority> {
    let screening = tool_growth_screening_with_script_executor(true)
        .with_permission(GrowthPermission::new("tool", "create"))
        .with_permission(GrowthPermission::new("tool", "update"));
    Arc::new(
        Authority::new(
            SqliteDecisionStore::open(path).unwrap(),
            ScriptPolicy,
            Duration::from_secs(30),
        )
        .with_growth_screening(screening),
    )
}

fn fields(version: &str, evidence: &str) -> GrowthApplicationFields {
    GrowthApplicationFields {
        applicant: Principal::new("model", "agent-model"),
        goal: "提交可验证的脚本工具".into(),
        implementation_version: version.into(),
        references: References {
            evidence_ids: vec![evidence.into()],
            run_id: None,
            operation_id: None,
            call_id: None,
        },
        dependencies: vec![GrowthDependency {
            kind: "runtime".into(),
            id: "powershell".into(),
            version: Some("host-configured".into()),
        }],
        permissions: vec![
            GrowthPermission::new("tool", "create"),
            GrowthPermission::new("tool", "update"),
        ],
        acceptance: json!({"status": "applied"}),
        extension: json!({"contract": "script-v1"}),
        session_id: None,
        relation: None,
    }
}

fn script_definition(version: &str, script: &str) -> ToolDefinition {
    ToolDefinition {
        name: "transform".into(),
        description: "按脚本协议转换输入".into(),
        input_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {"n": {"type": "integer"}},
            "required": ["n"]
        }),
        executor: "powershell".into(),
        implementation: implementation(script, version, value_schema()),
    }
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

fn trial_facts(observation: &Observation, decision_id: &str) -> Vec<Fact> {
    observation.flush().unwrap();
    all_facts(observation)
        .into_iter()
        .filter(|fact| fact.kind.starts_with("tool.trial.") && fact.operation_id == decision_id)
        .collect()
}

struct OneCallModel {
    name: String,
    arguments: String,
}

impl Model for OneCallModel {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let called = request
            .messages
            .iter()
            .any(|message| matches!(message, fasthi_loop::Msg::Tool { .. }));
        let (events, reason) = if called {
            (
                vec![
                    ModelEvent::Start,
                    ModelEvent::TextEnd {
                        index: 0,
                        content: "已得到工具结果".into(),
                    },
                    ModelEvent::Done {
                        reason: DoneReason::Stop,
                        usage: None,
                        replay: vec![],
                    },
                ],
                DoneReason::Stop,
            )
        } else {
            let call = ToolCall {
                id: "call-0".into(),
                name: self.name.clone(),
                arguments: self.arguments.clone(),
                thought_signature: None,
            };
            (
                vec![
                    ModelEvent::Start,
                    ModelEvent::ToolCallStart {
                        index: 0,
                        id: Some(call.id.clone()),
                        name: Some(call.name.clone()),
                    },
                    ModelEvent::ToolCallEnd { index: 0, call },
                    ModelEvent::Done {
                        reason: DoneReason::ToolUse,
                        usage: None,
                        replay: vec![],
                    },
                ],
                DoneReason::ToolUse,
            )
        };
        let _ = reason;
        Ok(Box::pin(stream::iter(events)))
    }
}

async fn run_one_tool(
    registry: fasthi_loop::Registry,
    name: &str,
    arguments: &str,
) -> (Vec<Fact>, fasthi_loop::RunOutcome) {
    let obs = Observation::with_store(
        Box::new(MemoryFactStore::new()),
        ObservationConfig::default(),
    )
    .unwrap();
    let sink = obs.agent("script-test-session");
    let mut agent = Agent::new(Box::new(OneCallModel {
        name: name.into(),
        arguments: arguments.into(),
    }))
    .tools(registry)
    .add_loop_sink(sink.into_sink());
    let outcome = agent.run("调用脚本工具").await;
    (all_facts(&obs), outcome)
}

#[tokio::test]
async fn growth_application_binds_script_snapshot_runs_trials_and_restores_after_restart() {
    let temp = Scratch::new("growth-flow");
    let db = temp.path().join("decisions.sqlite");
    let store_path = temp.path().join("tools.json");
    let service = authority(&db);
    let mut growth = Growth::managed(executors_with_script(), Some(service.clone()));
    growth
        .restore(Box::new(JsonToolStore(store_path.clone())))
        .unwrap();
    let catalog = growth.catalog();
    let obs = Observation::with_store(
        Box::new(MemoryFactStore::new()),
        ObservationConfig::default(),
    )
    .unwrap();
    catalog.set_trial_observer(Arc::new(obs.agent("script-trial-session")));

    // 1. Screening rejects malformed script contracts before any review.
    let mut wrong_digest = script_definition("approve", "multiply 2");
    wrong_digest.implementation["digest"] = json!(format!("sha256:{}", "f".repeat(64)));
    let rejected = catalog
        .submit_growth_application(
            ToolChange::Create(wrong_digest),
            fields("approve", "ev:digest"),
        )
        .unwrap();
    assert_eq!(rejected.status, ApplicationStatus::ScreeningRejected);
    assert!(rejected.screening_issues.iter().any(|issue| {
        issue.code == ScreeningIssueCode::InvalidContract
            && issue.field == "change.payload.implementation.digest"
    }));
    let screening_rejected_id = rejected.application_id.clone();

    let mut path_field = script_definition("approve", "multiply 2");
    path_field.implementation["path"] = json!("workspace/script.ps1");
    let rejected = catalog
        .submit_growth_application(ToolChange::Create(path_field), fields("approve", "ev:path"))
        .unwrap();
    assert_eq!(rejected.status, ApplicationStatus::ScreeningRejected);
    assert!(rejected.screening_issues.iter().any(|issue| {
        issue.code == ScreeningIssueCode::InvalidContract
            && issue.field == "change.payload.implementation"
            && issue.message.contains("path")
    }));

    let mut wrong_version = script_definition("other-version", "multiply 2");
    wrong_version.implementation["output_schema"] = value_schema();
    let rejected = catalog
        .submit_growth_application(
            ToolChange::Create(wrong_version),
            fields("approve", "ev:version"),
        )
        .unwrap();
    assert_eq!(rejected.status, ApplicationStatus::ScreeningRejected);
    assert!(rejected.screening_issues.iter().any(|issue| {
        issue.code == ScreeningIssueCode::InvalidContract
            && issue.field == "change.payload.implementation.version"
    }));

    let mut bad_schema = script_definition("approve", "multiply 2");
    bad_schema.implementation["output_schema"] = json!({"type":"not-a-type"});
    let rejected = catalog
        .submit_growth_application(
            ToolChange::Create(bad_schema),
            fields("approve", "ev:schema"),
        )
        .unwrap();
    assert_eq!(rejected.status, ApplicationStatus::ScreeningRejected);
    assert!(rejected.screening_issues.iter().any(|issue| {
        issue.code == ScreeningIssueCode::InvalidContract
            && issue.field == "change.payload.implementation.output_schema"
    }));

    let mut bad_timeout = script_definition("approve", "multiply 2");
    bad_timeout.implementation["timeout_ms"] = json!(0);
    let rejected = catalog
        .submit_growth_application(
            ToolChange::Create(bad_timeout),
            fields("approve", "ev:timeout"),
        )
        .unwrap();
    assert_eq!(rejected.status, ApplicationStatus::ScreeningRejected);
    assert!(rejected.screening_issues.iter().any(|issue| {
        issue.code == ScreeningIssueCode::InvalidContract
            && issue.field == "change.payload.implementation.timeout_ms"
    }));

    assert!(catalog.growth_candidates(100).unwrap().is_empty());
    assert!(service.recent(10).unwrap().is_empty());
    assert!(catalog
        .trial_growth_candidate(
            &screening_rejected_id,
            json!({"n": 1}),
            Principal::new("model", "agent-model"),
        )
        .unwrap_err()
        .contains("初筛"));

    // 2. A valid but rejected candidate can be tried only through authorization;
    // trial never publishes, pins or changes the candidate status.
    let rejected_definition = script_definition("reject-trial", "multiply 4");
    let rejected_app = catalog
        .submit_growth_application(
            ToolChange::Create(rejected_definition.clone()),
            fields("reject-trial", "ev:reject"),
        )
        .unwrap();
    assert_eq!(rejected_app.status, ApplicationStatus::PendingReview);
    let pending_trial = catalog
        .trial_growth_candidate(
            &rejected_app.application_id,
            json!({"n": 3}),
            Principal::new("model", "agent-model"),
        )
        .unwrap();
    assert!(!pending_trial.output.is_error);
    assert_eq!(
        serde_json::from_str::<Value>(&pending_trial.output.content).unwrap(),
        json!({"value": 12})
    );
    assert!(!pending_trial.outcome_unknown);
    assert!(pending_trial.record_error.is_none());
    let facts = trial_facts(&obs, &pending_trial.decision_id);
    let started = facts
        .iter()
        .find(|fact| fact.kind == "tool.trial.started")
        .expect("trial started fact");
    assert_eq!(started.status, "started");
    assert_eq!(started.session_id.as_deref(), Some("script-trial-session"));
    assert_eq!(started.operation_id, pending_trial.decision_id);
    assert_eq!(
        started.data["application_id"].as_str(),
        Some(rejected_app.application_id.as_str())
    );
    assert_eq!(started.data["decision_id"], pending_trial.decision_id);
    assert_eq!(started.data["name"], "transform");
    assert_eq!(started.data["executor"], "powershell");
    assert_eq!(started.data["implementation_version"], "reject-trial");
    assert_eq!(started.data["digest"], script_digest("multiply 4"));
    assert_eq!(started.data["call_id"], "trial-transform");
    let ended = facts
        .iter()
        .find(|fact| fact.kind == "tool.trial.ended")
        .expect("trial ended fact");
    assert_eq!(ended.status, "ok");
    assert!(ended.data["duration_ms"].is_u64());
    assert_eq!(ended.data["outcome_unknown"], false);
    assert_eq!(ended.data["is_error"], false);
    assert_eq!(ended.data["call_id"], "trial-transform");
    assert_eq!(ended.data["digest"], script_digest("multiply 4"));
    assert!(ended.error.is_none());
    let fact = facts
        .iter()
        .find(|fact| fact.kind == "tool.trial.fact")
        .expect("trial fact");
    assert_eq!(fact.status, "ok");
    assert_eq!(fact.data["fact_kind"], "tool.script.execution");
    assert_eq!(fact.data["language"], "powershell");
    assert_eq!(fact.data["implementation_version"], "reject-trial");
    assert_eq!(fact.data["digest"], script_digest("multiply 4"));
    assert_eq!(
        fact.data["application_id"].as_str(),
        Some(rejected_app.application_id.as_str())
    );
    assert_eq!(fact.data["decision_id"], pending_trial.decision_id);
    assert!(fact.error.is_none());
    assert_eq!(
        catalog
            .growth_application(&rejected_app.application_id)
            .unwrap()
            .unwrap()
            .status,
        ApplicationStatus::PendingReview
    );
    assert!(catalog.get("transform").is_none());
    assert!(!growth.registry().has("transform"));
    let before_denied = all_facts(&obs)
        .iter()
        .filter(|fact| fact.kind.starts_with("tool.trial."))
        .count();
    let denied = catalog
        .trial_growth_candidate(
            &rejected_app.application_id,
            json!({"n": 3}),
            Principal::new("model", "intruder"),
        )
        .unwrap_err();
    assert!(denied.contains("拒绝"), "{denied}");
    obs.flush().unwrap();
    assert_eq!(
        all_facts(&obs)
            .iter()
            .filter(|fact| fact.kind.starts_with("tool.trial."))
            .count(),
        before_denied
    );
    let review = service
        .review_growth_application(&rejected_app.application_id)
        .unwrap();
    assert!(!review.record.evaluation.approved);
    let trial = catalog
        .trial_growth_candidate(
            &rejected_app.application_id,
            json!({"n": 5}),
            Principal::new("model", "agent-model"),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&trial.output.content).unwrap(),
        json!({"value": 20})
    );
    let trial_record = service.get(&trial.decision_id).unwrap().unwrap();
    assert_eq!(trial_record.proposal.change.operation, "trial_tool");
    assert_eq!(trial_record.status, Status::Succeeded);
    assert_eq!(
        catalog
            .growth_application(&rejected_app.application_id)
            .unwrap()
            .unwrap()
            .status,
        ApplicationStatus::Rejected
    );
    assert!(catalog.get("transform").is_none());
    assert!(!growth.registry().has("transform"));
    assert!(catalog
        .load_approved_growth_candidate(&rejected_app.application_id)
        .unwrap_err()
        .contains("尚未获准"));

    // Trial reports tool errors through the normal output path, still without fixing.
    let invalid_app = catalog
        .submit_growth_application(
            ToolChange::Create(script_definition("reject-invalid", "invalid")),
            fields("reject-invalid", "ev:invalid"),
        )
        .unwrap();
    service
        .review_growth_application(&invalid_app.application_id)
        .unwrap();
    let invalid_trial = catalog
        .trial_growth_candidate(
            &invalid_app.application_id,
            json!({"n": 1}),
            Principal::new("model", "agent-model"),
        )
        .unwrap();
    assert!(invalid_trial.output.is_error);
    let body: Value = serde_json::from_str(&invalid_trial.output.content).unwrap();
    assert_eq!(body["kind"], "invalid_json");
    assert!(!invalid_trial.outcome_unknown);
    let facts = trial_facts(&obs, &invalid_trial.decision_id);
    let ended = facts
        .iter()
        .find(|fact| fact.kind == "tool.trial.ended")
        .expect("trial ended fact");
    assert_eq!(ended.status, "error");
    assert_eq!(ended.data["outcome_unknown"], false);
    assert_eq!(ended.data["is_error"], true);
    assert_eq!(ended.data["digest"], script_digest("invalid"));
    assert_eq!(
        ended.data["application_id"].as_str(),
        Some(invalid_app.application_id.as_str())
    );
    assert!(ended
        .error
        .as_ref()
        .unwrap()
        .message
        .contains("invalid_json"));
    let fact = facts
        .iter()
        .find(|fact| fact.kind == "tool.trial.fact")
        .expect("trial fact");
    assert_eq!(fact.status, "error");
    assert_eq!(fact.data["fact_kind"], "tool.script.execution");
    assert_eq!(fact.data["digest"], script_digest("invalid"));
    assert_eq!(fact.data["error_kind"], "invalid_json");
    assert_eq!(
        fact.data["application_id"].as_str(),
        Some(invalid_app.application_id.as_str())
    );
    assert!(fact
        .error
        .as_ref()
        .unwrap()
        .message
        .contains("invalid_json"));
    assert_eq!(
        service
            .get(&invalid_trial.decision_id)
            .unwrap()
            .unwrap()
            .status,
        Status::Succeeded
    );
    assert!(!growth.registry().has("transform"));

    // 3. Approved candidate loading uses the original durable snapshot, not workspace files.
    let v1_definition = script_definition("approve", "multiply 2");
    let v1_app = catalog
        .submit_growth_application(
            ToolChange::Create(v1_definition.clone()),
            fields("approve", "ev:approve"),
        )
        .unwrap();
    assert_eq!(v1_app.status, ApplicationStatus::PendingReview);
    assert!(catalog
        .load_approved_growth_candidate(&v1_app.application_id)
        .unwrap_err()
        .contains("尚未获准"));
    let approved = service
        .review_growth_application(&v1_app.application_id)
        .unwrap();
    assert!(approved.record.evaluation.approved);
    assert!(catalog.get("transform").is_none());
    let execution = catalog
        .load_approved_growth_candidate(&v1_app.application_id)
        .unwrap();
    assert!(execution.result.is_ok());
    assert!(execution.record_error.is_none());
    assert_eq!(catalog.get("transform").unwrap().version, Some(1));
    assert_eq!(catalog.definition("transform"), Some(v1_definition.clone()));

    let workspace_file = temp.path().join("workspace.ps1");
    std::fs::write(&workspace_file, "multiply 999").unwrap();
    let stored = service
        .get_growth_application(&v1_app.application_id)
        .unwrap()
        .unwrap();
    let stored_definition: ToolDefinition =
        serde_json::from_value(stored.application.as_ref().unwrap().change.payload.clone())
            .unwrap();
    assert_eq!(stored_definition, v1_definition);
    assert_eq!(
        stored_definition.implementation["digest"],
        script_digest("multiply 2")
    );

    // Observation records concrete tool identity/version, duration, error and script facts.
    let (facts, outcome) = run_one_tool(growth.registry(), "transform", r#"{"n":7}"#).await;
    assert_eq!(outcome, RunOutcome::Completed);
    let started = facts
        .iter()
        .find(|fact| fact.kind == "tool.execution.started")
        .unwrap();
    assert_eq!(started.data["name"], "transform");
    assert_eq!(started.data["version"], "1");
    let ended = facts
        .iter()
        .find(|fact| fact.kind == "tool.execution.ended")
        .unwrap();
    assert_eq!(ended.status, "ok");
    assert!(ended.data["duration_ms"].is_u64());
    let script_fact = facts
        .iter()
        .find(|fact| fact.kind == "tool.script.execution")
        .unwrap();
    assert_eq!(script_fact.status, "ok");
    assert_eq!(script_fact.data["language"], "powershell");
    assert_eq!(script_fact.data["implementation_version"], "approve");
    assert_eq!(script_fact.data["digest"], script_digest("multiply 2"));
    assert_eq!(script_fact.data["outcome_unknown"], false);
    assert!(script_fact.data["duration_ms"].is_u64());
    let serialized = serde_json::to_string(&facts).unwrap();
    assert!(!serialized.contains("multiply 999"));

    // 4. Pin persists the snapshot; updates then reload through the same boundary.
    assert!(catalog
        .request_change(
            ToolChange::Pin("transform".into()),
            Principal::new("user", "operator")
        )
        .unwrap());
    assert_eq!(
        catalog
            .get("transform")
            .unwrap()
            .pinned_definition
            .as_ref()
            .unwrap()
            .implementation["version"],
        "approve"
    );

    let v2_definition = script_definition("approve-v2", "multiply 3");
    let v2_app = catalog
        .submit_growth_application(
            ToolChange::Update(v2_definition.clone()),
            fields("approve-v2", "ev:update"),
        )
        .unwrap();
    // Trial an update candidate in isolation before approval: catalog stays at v1.
    let update_trial = catalog
        .trial_growth_candidate(
            &v2_app.application_id,
            json!({"n": 7}),
            Principal::new("model", "agent-model"),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&update_trial.output.content).unwrap(),
        json!({"value": 21})
    );
    let facts = trial_facts(&obs, &update_trial.decision_id);
    assert!(facts.iter().any(|fact| fact.kind == "tool.trial.fact"
        && fact.data["implementation_version"] == "approve-v2"
        && fact.data["digest"] == script_digest("multiply 3")));
    assert_eq!(catalog.get("transform").unwrap().version, Some(1));
    assert_eq!(catalog.definition("transform"), Some(v1_definition.clone()));
    let update_decision = service
        .review_growth_application(&v2_app.application_id)
        .unwrap();
    assert!(update_decision.record.evaluation.approved);
    assert_eq!(
        update_decision.record.proposal.change.target.version,
        Some(2)
    );
    let update_execution = catalog
        .load_approved_growth_candidate(&v2_app.application_id)
        .unwrap();
    assert!(update_execution.result.is_ok());
    assert_eq!(catalog.get("transform").unwrap().version, Some(2));
    assert_eq!(catalog.definition("transform"), Some(v2_definition.clone()));
    assert!(catalog
        .request_change(
            ToolChange::Pin("transform".into()),
            Principal::new("user", "operator")
        )
        .unwrap());
    let (facts, _) = run_one_tool(growth.registry(), "transform", r#"{"n":7}"#).await;
    let script_fact = facts
        .iter()
        .find(|fact| fact.kind == "tool.script.execution")
        .unwrap();
    assert_eq!(script_fact.data["implementation_version"], "approve-v2");
    assert_eq!(script_fact.data["digest"], script_digest("multiply 3"));

    // 5. Update to a failing script: observation records version/duration/error.
    let v3_definition = script_definition("approve-v3", "exit 6");
    let v3_app = catalog
        .submit_growth_application(
            ToolChange::Update(v3_definition),
            fields("approve-v3", "ev:update-v3"),
        )
        .unwrap();
    service
        .review_growth_application(&v3_app.application_id)
        .unwrap();
    let v3_execution = catalog
        .load_approved_growth_candidate(&v3_app.application_id)
        .unwrap();
    assert!(v3_execution.result.is_ok());
    assert_eq!(catalog.get("transform").unwrap().version, Some(3));
    let (facts, outcome) = run_one_tool(growth.registry(), "transform", r#"{"n":7}"#).await;
    assert_eq!(outcome, RunOutcome::Completed);
    let started = facts
        .iter()
        .find(|fact| fact.kind == "tool.execution.started")
        .unwrap();
    assert_eq!(started.data["name"], "transform");
    assert_eq!(started.data["version"], "3");
    let ended = facts
        .iter()
        .find(|fact| fact.kind == "tool.execution.ended")
        .unwrap();
    assert_eq!(ended.status, "error");
    assert!(ended.data["duration_ms"].is_u64());
    assert!(ended
        .error
        .as_ref()
        .unwrap()
        .message
        .contains("nonzero_exit"));
    let script_fact = facts
        .iter()
        .find(|fact| fact.kind == "tool.script.execution")
        .unwrap();
    assert_eq!(script_fact.status, "error");
    assert_eq!(script_fact.data["implementation_version"], "approve-v3");
    assert_eq!(script_fact.data["digest"], script_digest("exit 6"));
    assert_eq!(script_fact.data["exit_code"], 6);
    assert_eq!(script_fact.data["error_kind"], "nonzero_exit");
    assert_eq!(script_fact.data["outcome_unknown"], false);
    assert!(script_fact.error.is_some());

    // 6. Restart restores the pinned v2 definition and its script snapshot.
    let reloaded = authority(&db);
    let mut restored = Growth::managed(executors_with_script(), Some(reloaded.clone()));
    restored
        .restore(Box::new(JsonToolStore(store_path.clone())))
        .unwrap();
    restored
        .catalog()
        .set_trial_observer(Arc::new(obs.agent("script-trial-restored")));
    assert_eq!(
        restored.catalog().definition("transform"),
        Some(v2_definition.clone())
    );
    assert!(restored.registry().has("transform"));
    let output = restored
        .registry()
        .get("transform")
        .unwrap()
        .run(
            r#"{"n":7}"#,
            &ToolCtx::new("restored".into(), CancelToken::default(), Arc::new(|_| {})),
        )
        .unwrap();
    assert!(!output.is_error);
    assert_eq!(
        serde_json::from_str::<Value>(&output.content).unwrap(),
        json!({"value": 21})
    );
    // Persisted past candidates remain discoverable after restart.
    assert!(restored
        .catalog()
        .growth_candidates(100)
        .unwrap()
        .iter()
        .any(|candidate| candidate.id == rejected_app.application_id));

    // Trial still works on a persisted rejected candidate after restart and does
    // not add it to the restored catalog.
    let persisted_trial = restored
        .catalog()
        .trial_growth_candidate(
            &rejected_app.application_id,
            json!({"n": 6}),
            Principal::new("model", "agent-model"),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&persisted_trial.output.content).unwrap(),
        json!({"value": 24})
    );
    let facts = trial_facts(&obs, &persisted_trial.decision_id);
    assert!(facts.iter().any(|fact| fact.kind == "tool.trial.started"
        && fact.session_id.as_deref() == Some("script-trial-restored")));
    assert_eq!(
        restored.catalog().get("transform").unwrap().version,
        Some(1)
    );
}

#[test]
fn quickjs_executor_remains_compatible_next_to_script_executor() {
    let growth = Growth::new(executors_with_script());
    let catalog = growth.catalog();
    catalog
        .create(ToolDefinition {
            name: "scale".into(),
            description: "乘以 2".into(),
            input_schema: json!({
                "type":"object",
                "properties":{"n":{"type":"integer"}},
                "required":["n"]
            }),
            executor: "quickjs".into(),
            implementation: json!({"source": "({n}) => n * 2"}),
        })
        .unwrap();
    let registry = growth.registry();
    let output = registry
        .get("scale")
        .unwrap()
        .run(
            r#"{"n":7}"#,
            &ToolCtx::new("qjs".into(), CancelToken::default(), Arc::new(|_| {})),
        )
        .unwrap();
    assert!(!output.is_error);
    assert_eq!(output.content, "14");
}

#[cfg(windows)]
fn real_powershell_executor(config: ScriptExecutorConfig) -> ScriptExecutor<PowerShell> {
    ScriptExecutor::new(config, PowerShell).unwrap()
}

#[cfg(windows)]
fn windows_powershell() -> PathBuf {
    let root = std::env::var("SystemRoot").expect("SystemRoot");
    let path = PathBuf::from(root).join(r"System32\WindowsPowerShell\v1.0\powershell.exe");
    assert!(
        path.is_file(),
        "缺少 Windows PowerShell：{}",
        path.display()
    );
    path
}

#[cfg(windows)]
#[tokio::test]
async fn real_windows_powershell_executes_script_protocol_and_environment_isolation() {
    let interpreter = windows_powershell();
    // Use the host's normal budget for cold startup and the first JSON cmdlet.
    // The dedicated timeout case below sets a 200 ms budget explicitly.
    let config = ScriptExecutorConfig::new(&interpreter)
        .enable()
        .with_output_limit(64 * 1024);
    let executor = real_powershell_executor(config.clone());

    let script = concat!(
        "[Console]::Error.WriteLine('diag:script-enter ' + [DateTime]::UtcNow.Ticks); ",
        "$body = [Console]::In.ReadToEnd(); ",
        "[Console]::Error.WriteLine('diag:stdin-read ' + [DateTime]::UtcNow.Ticks); ",
        "$req = $body | ConvertFrom-Json; ",
        "[Console]::Error.WriteLine('diag:json-read ' + [DateTime]::UtcNow.Ticks); ",
        "$name = if ($req.name) { [string]$req.name } else { '' }; ",
        "$out = @{ value = [int]$req.n * 2; text = $name } | ConvertTo-Json -Compress; ",
        "[Console]::Error.WriteLine('diag:json-written ' + [DateTime]::UtcNow.Ticks); ",
        "[Console]::Out.Write($out); ",
        "[Console]::Error.WriteLine('diag:stdout-written ' + [DateTime]::UtcNow.Ticks)"
    );
    let schema = json!({
        "type": "object",
        "required": ["value", "text"],
        "properties": {"value": {"type": "integer"}, "text": {"type": "string"}}
    });
    let executable = executor
        .assemble(&implementation(script, "win-v1", schema))
        .unwrap();
    let (ctx, facts) = ctx_with_facts("win-ok", CancelToken::default());
    let output = executable
        .run_with_context(&json!({"n": 7, "name": "脚本测试"}), &ctx)
        .unwrap();
    assert!(!output.is_error, "{}", output.content);
    let body: Value = serde_json::from_str(&output.content).unwrap();
    assert_eq!(body["value"], 14);
    assert_eq!(body["text"], "脚本测试");
    let facts = facts.lock().unwrap().clone();
    assert_eq!(facts[0].status, "ok");
    assert_eq!(facts[0].data["implementation_version"], "win-v1");

    std::env::set_var("FASTI_WINDOWS_SCRIPT_SECRET", "must-not-leak");
    let env_script = concat!(
        "$present = [bool]$env:FASTI_WINDOWS_SCRIPT_SECRET; ",
        "[Console]::Out.Write((@{ present = $present } | ConvertTo-Json -Compress))"
    );
    let env_schema = json!({
        "type": "object",
        "required": ["present"],
        "properties": {"present": {"type": "boolean"}}
    });
    let env_executable = executor
        .assemble(&implementation(env_script, "win-env", env_schema))
        .unwrap();
    let (ctx, _) = ctx_with_facts("win-env", CancelToken::default());
    let output = env_executable
        .run_with_context(&json!({"n": 1}), &ctx)
        .unwrap();
    std::env::remove_var("FASTI_WINDOWS_SCRIPT_SECRET");
    assert!(!output.is_error, "{}", output.content);
    let body: Value = serde_json::from_str(&output.content).unwrap();
    assert_eq!(body["present"], false);

    let invalid = executor
        .assemble(&implementation(
            "[Console]::Out.Write('not-json')",
            "win-invalid",
            object_schema(),
        ))
        .unwrap();
    let (ctx, _) = ctx_with_facts("win-invalid", CancelToken::default());
    let output = invalid.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    let body = error_body(&output);
    assert_eq!(body["kind"], "invalid_json");

    let exiting = executor
        .assemble(&implementation("exit 7", "win-exit", object_schema()))
        .unwrap();
    let (ctx, _) = ctx_with_facts("win-exit", CancelToken::default());
    let output = exiting.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    let body = error_body(&output);
    assert_eq!(body["kind"], "nonzero_exit");
    assert_eq!(body["exit_code"], 7);
    assert_eq!(body["outcome_unknown"], false);

    let lazy_config = ScriptExecutorConfig::new(&interpreter)
        .enable()
        .with_timeout(Duration::from_millis(200))
        .with_output_limit(64 * 1024);
    let lazy_executor = real_powershell_executor(lazy_config);
    let lazy = lazy_executor
        .assemble(&implementation(
            "Start-Sleep -Milliseconds 5000",
            "win-timeout",
            object_schema(),
        ))
        .unwrap();
    let (ctx, _) = ctx_with_facts("win-timeout", CancelToken::default());
    let started = std::time::Instant::now();
    let output = lazy.run_with_context(&json!({"n": 1}), &ctx).unwrap();
    assert!(started.elapsed() < Duration::from_secs(5));
    let body = error_body(&output);
    assert_eq!(body["kind"], "timeout");
    assert_eq!(body["outcome_unknown"], true);

    // Full growth application flow against real Windows PowerShell.
    let temp = Scratch::new("windows-flow");
    let service = authority(&temp.path().join("decisions.sqlite"));
    let mut executors = Executors::default();
    executors.register("quickjs", QuickJs);
    executors.register("powershell", real_powershell_executor(config));
    let mut growth = Growth::managed(executors, Some(service.clone()));
    growth
        .restore(Box::new(JsonToolStore(temp.path().join("tools.json"))))
        .unwrap();
    let catalog = growth.catalog();
    let ps_script = concat!(
        "$req = [Console]::In.ReadToEnd() | ConvertFrom-Json; ",
        "$out = @{ value = [int]$req.n * 2 } | ConvertTo-Json -Compress; ",
        "[Console]::Out.Write($out)"
    );
    let definition = script_definition("approve", ps_script);
    let receipt = catalog
        .submit_growth_application(
            ToolChange::Create(definition.clone()),
            fields("approve", "ev:windows"),
        )
        .unwrap();
    assert_eq!(receipt.status, ApplicationStatus::PendingReview);
    let decision = service
        .review_growth_application(&receipt.application_id)
        .unwrap();
    assert!(decision.record.evaluation.approved);
    let execution = catalog
        .load_approved_growth_candidate(&receipt.application_id)
        .unwrap();
    assert!(execution.result.is_ok());
    let (facts, outcome) = run_one_tool(growth.registry(), "transform", r#"{"n":7}"#).await;
    assert_eq!(outcome, RunOutcome::Completed);
    let script_fact = facts
        .iter()
        .find(|fact| fact.kind == "tool.script.execution")
        .unwrap();
    assert_eq!(script_fact.status, "ok");
    assert_eq!(script_fact.data["implementation_version"], "approve");
    assert_eq!(script_fact.data["language"], "powershell");
}
