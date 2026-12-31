use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fasthi_loop::authority_contracts::{
    ApplicationRelation, ApplicationRelationKind, ApplicationStatus, GrowthApplicationFields,
    GrowthDependency, GrowthPermission, References, ScreeningIssueCode,
};
use fasthi_loop::decision_authority::{
    Authority, Change, Evaluation, GrowthFeedbackStatus, Policy, Principal, Proposal,
    SessionFeedbackRouter, SqliteDecisionStore, Status, Target,
};
use fasthi_loop::tool_management::{
    tool_growth_screening, Executors, Growth, JsonToolStore, QuickJs, ToolChange, ToolDefinition,
    ToolStore,
};
use fasthi_loop::{
    Agent, CancelToken, DoneReason, Model, ModelError, ModelEvent, ModelRequest, ModelStream, Msg,
    RunOutcome, SteerHandle, ToolCtx,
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
            "fasti-growth-{name}-{}-{now}",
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

struct SimPolicy;

impl Policy for SimPolicy {
    fn decider(&self) -> Principal {
        Principal::new("policy", "simulated-review")
    }

    fn version(&self) -> &str {
        "sim-1"
    }

    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String> {
        let approved = proposal.change.operation == "pin";
        Ok(Evaluation {
            approved,
            reason: if approved {
                "pin allowed"
            } else {
                "change denied"
            }
            .into(),
        })
    }

    /// Deterministic simulated review. Only implementation_version == "approve"
    /// is approved; everything else is rejected with fixed evidence.
    fn evaluate_growth_application(
        &self,
        application: &fasthi_loop::authority_contracts::GrowthApplication,
    ) -> Result<Evaluation, String> {
        let approved = application.implementation_version == "approve";
        Ok(Evaluation {
            approved,
            reason: if approved {
                "模拟评审通过：实现版本与验收条件满足".into()
            } else {
                "模拟评审退回：实现版本与验收证据不一致".into()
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

fn executors() -> Executors {
    let mut executors = Executors::default();
    executors.register("quickjs", QuickJs);
    executors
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

fn authority(path: &std::path::Path, router: Option<Arc<SessionFeedbackRouter>>) -> Arc<Authority> {
    let screening = tool_growth_screening()
        .with_permission(GrowthPermission::new("tool", "create"));
    let mut service = Authority::new(
        SqliteDecisionStore::open(path).unwrap(),
        SimPolicy,
        Duration::from_secs(30),
    )
    .with_growth_screening(screening);
    if let Some(router) = router {
        service = service.with_growth_feedback_delivery(router);
    }
    Arc::new(service)
}

fn fields(
    version: &str,
    session: Option<&str>,
    evidence: &[&str],
    permissions: Vec<GrowthPermission>,
    relation: Option<ApplicationRelation>,
) -> GrowthApplicationFields {
    GrowthApplicationFields {
        applicant: Principal::new("model", "agent-model"),
        goal: "新增 scale 工具并满足验收".into(),
        implementation_version: version.into(),
        references: References {
            evidence_ids: evidence.iter().map(|item| item.to_string()).collect(),
            run_id: None,
            operation_id: None,
            call_id: None,
        },
        dependencies: vec![GrowthDependency {
            kind: "tool".into(),
            id: "read_file".into(),
            version: Some("1".into()),
        }],
        permissions,
        acceptance: json!({"status":"applied"}),
        extension: json!({"tool_contract":"v1"}),
        session_id: session.map(str::to_string),
        relation,
    }
}

fn valid_document() -> Value {
    json!({
        "schema_version": 1,
        "applicant": {"kind":"model","id":"agent-model"},
        "goal": "新增 scale 工具并满足验收",
        "change": {
            "target": {"kind":"tool","id":"scale","version":null},
            "operation": "create_tool",
            "scope": "scope",
            "payload": serde_json::to_value(definition(2)).unwrap()
        },
        "implementation_version": "reject",
        "references": {"evidence_ids": ["ev:raw"]},
        "dependencies": [],
        "permissions": [{"resource":"tool","action":"create"}],
        "acceptance": {"status":"applied"},
        "extension": {}
    })
}

#[test]
fn deterministic_review_flow_screens_rejects_discovers_and_loads_only_approved() {
    let temp = Scratch::new("flow");
    let router = Arc::new(SessionFeedbackRouter::new());
    let service = authority(&temp.0.join("decisions.sqlite"), Some(router.clone()));
    let growth = Growth::managed(executors(), Some(service.clone()));
    let catalog = growth.catalog();

    // 1. Missing fields are rejected immediately with structured reasons.
    let mut missing_goal = valid_document();
    missing_goal.as_object_mut().unwrap().remove("goal");
    missing_goal
        .as_object_mut()
        .unwrap()
        .remove("implementation_version");
    let illegal = service
        .submit_growth_application_document(missing_goal)
        .unwrap();
    assert_eq!(illegal.status, ApplicationStatus::ScreeningRejected);
    assert!(illegal.screening_issues.iter().any(|issue| {
        issue.code == ScreeningIssueCode::MissingField && issue.field == "goal"
    }));
    assert!(illegal.screening_issues.iter().any(|issue| {
        issue.code == ScreeningIssueCode::MissingField && issue.field == "implementation_version"
    }));
    let stored = service
        .get_growth_application(&illegal.application_id)
        .unwrap()
        .unwrap();
    assert!(stored.application.is_none());
    assert_eq!(stored.document["applicant"]["kind"], "model");

    // 2. Permission not requestable and invalid target contracts are rejected.
    let permission = service
        .submit_growth_application(
            fields(
                "reject",
                Some("session-original"),
                &["ev:permission"],
                vec![GrowthPermission::new("shell", "exec")],
                None,
            )
            .into_application(Change {
                target: Target {
                    kind: "tool".into(),
                    id: "scale".into(),
                    version: None,
                },
                operation: "create_tool".into(),
                scope: "scope".into(),
                payload: serde_json::to_value(definition(3)).unwrap(),
            }),
        )
        .unwrap();
    assert_eq!(permission.status, ApplicationStatus::ScreeningRejected);
    assert!(permission.screening_issues.iter().any(|issue| {
        issue.code == ScreeningIssueCode::PermissionNotRequestable
            && issue.field == "permissions[0]"
    }));

    let mut bad_contract = definition(4);
    bad_contract.input_schema = json!({"type":"string"});
    let contract = catalog
        .submit_growth_application(
            ToolChange::Create(bad_contract),
            fields(
                "reject",
                Some("session-original"),
                &["ev:contract"],
                vec![GrowthPermission::new("tool", "create")],
                None,
            ),
        )
        .unwrap();
    assert_eq!(contract.status, ApplicationStatus::ScreeningRejected);
    assert!(contract.screening_issues.iter().any(|issue| {
        issue.code == ScreeningIssueCode::InvalidContract
            && issue.field == "change.payload.input_schema"
    }));

    let relation = service
        .submit_growth_application(
            fields(
                "reject",
                Some("session-original"),
                &["ev:relation"],
                vec![GrowthPermission::new("tool", "create")],
                Some(ApplicationRelation {
                    application_id: "missing-application".into(),
                    kind: ApplicationRelationKind::Correction,
                }),
            )
            .into_application(Change {
                target: Target {
                    kind: "tool".into(),
                    id: "scale".into(),
                    version: None,
                },
                operation: "create_tool".into(),
                scope: "scope".into(),
                payload: serde_json::to_value(definition(5)).unwrap(),
            }),
        )
        .unwrap();
    assert_eq!(relation.status, ApplicationStatus::ScreeningRejected);
    assert!(relation.screening_issues.iter().any(|issue| {
        issue.code == ScreeningIssueCode::InvalidRelation
            && issue.field == "relation.application_id"
    }));

    let decision_target = service
        .submit_growth_application(
            fields(
                "reject",
                None,
                &["ev:decision"],
                vec![],
                None,
            )
            .into_application(Change {
                target: Target {
                    kind: "decision_authority".into(),
                    id: "policy".into(),
                    version: None,
                },
                operation: "create_tool".into(),
                scope: "scope".into(),
                payload: serde_json::to_value(definition(6)).unwrap(),
            }),
        )
        .unwrap();
    assert_eq!(decision_target.status, ApplicationStatus::ScreeningRejected);
    assert!(decision_target.screening_issues.iter().any(|issue| {
        issue.code == ScreeningIssueCode::InvalidContract && issue.field == "change.target.kind"
    }));

    // Screening failures never enter review and never become candidates.
    assert!(service.recent(10).unwrap().is_empty());
    assert!(service.review_next_growth_application().unwrap().is_none());
    assert!(catalog.growth_candidates(10).unwrap().is_empty());

    // 3. Correction referencing the original rejected application passes
    // screening and is accepted for asynchronous review only.
    let correction = catalog
        .submit_growth_application(
            ToolChange::Create(definition(2)),
            fields(
                "reject",
                Some("session-original"),
                &["ev:correction"],
                vec![GrowthPermission::new("tool", "create")],
                Some(ApplicationRelation {
                    application_id: illegal.application_id.clone(),
                    kind: ApplicationRelationKind::Correction,
                }),
            ),
        )
        .unwrap();
    assert_eq!(correction.status, ApplicationStatus::PendingReview);
    assert!(correction.screening_issues.is_empty());
    assert!(service.recent(10).unwrap().is_empty());
    let pending_record = service
        .get_growth_application(&correction.application_id)
        .unwrap()
        .unwrap();
    assert_eq!(pending_record.status, ApplicationStatus::PendingReview);
    assert_eq!(
        pending_record
            .application
            .as_ref()
            .unwrap()
            .relation
            .as_ref()
            .unwrap()
            .application_id,
        illegal.application_id
    );
    let candidates = catalog.growth_candidates(10).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].application_id, correction.application_id);
    assert_eq!(candidates[0].status, ApplicationStatus::PendingReview);
    assert_eq!(candidates[0].implementation(), &serde_json::to_value(definition(2)).unwrap());
    assert!(catalog.get("scale").is_none());
    let unauthorized = catalog
        .load_approved_growth_candidate(&correction.application_id)
        .unwrap_err();
    assert!(unauthorized.contains("尚未获准"), "{unauthorized}");

    // 4. The original session ends before review; rejection feedback stays pending.
    router.attach("session-original", SteerHandle::default());
    assert!(router.detach("session-original"));
    let decision = service
        .review_next_growth_application()
        .unwrap()
        .expect("pending review");
    assert!(!decision.record.evaluation.approved);
    assert!(decision.authorization.is_none());
    assert_eq!(decision.record.status, Status::Denied);
    let rejected = service
        .get_growth_application(&correction.application_id)
        .unwrap()
        .unwrap();
    assert_eq!(rejected.status, ApplicationStatus::Rejected);
    let review = rejected.review.as_ref().unwrap();
    assert!(!review.approved);
    assert_eq!(review.decision_id, decision.record.id);
    assert_eq!(review.evidence_ids, ["ev:correction"]);
    assert_eq!(service.growth_feedback(10).unwrap().len(), 1);
    let pending_feedback = service.pending_growth_feedback(10).unwrap();
    assert_eq!(pending_feedback.len(), 1);
    assert_eq!(pending_feedback[0].application_id, correction.application_id);
    assert_eq!(pending_feedback[0].session_id.as_deref(), Some("session-original"));
    assert!(
        service
            .deliver_pending_growth_feedback()
            .unwrap()
            .is_empty()
    );
    assert_eq!(service.pending_growth_feedback(10).unwrap().len(), 1);
    assert!(catalog
        .load_approved_growth_candidate(&correction.application_id)
        .is_err());
    assert!(!growth.registry().has("scale"));
    assert!(!router.is_active("session-original"));

    // 5. A new task discovers the rejected candidate and its rejection evidence,
    // then resubmits based on the original implementation.
    let candidate = catalog
        .growth_candidates(10)
        .unwrap()
        .into_iter()
        .find(|candidate| candidate.id == correction.application_id)
        .expect("rejected candidate remains discoverable");
    assert_eq!(candidate.status, ApplicationStatus::Rejected);
    assert_eq!(candidate.implementation_version(), "reject");
    let rejection = candidate.rejection().unwrap();
    assert_eq!(rejection.evidence_ids, ["ev:correction"]);
    let old_definition: ToolDefinition =
        serde_json::from_value(candidate.implementation().clone()).unwrap();
    assert_eq!(old_definition, definition(2));

    // Re-opening the durable store from a fresh authority keeps the candidate
    // and the undelivered feedback visible to a new task.
    let reloaded = authority(&temp.0.join("decisions.sqlite"), None);
    let persisted = reloaded.growth_candidates(10).unwrap();
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0].id, correction.application_id);
    assert_eq!(persisted[0].status, ApplicationStatus::Rejected);
    assert_eq!(persisted[0].rejection().unwrap().evidence_ids, ["ev:correction"]);
    assert_eq!(reloaded.pending_growth_feedback(10).unwrap().len(), 1);
    drop(reloaded);
    let mut evidence = rejection.evidence_ids.clone();
    evidence.push("ev:retry".into());
    let resubmit = catalog
        .submit_growth_application(
            ToolChange::Create(old_definition),
            fields(
                "approve",
                Some("session-new"),
                &evidence.iter().map(String::as_str).collect::<Vec<_>>(),
                vec![GrowthPermission::new("tool", "create")],
                Some(ApplicationRelation {
                    application_id: candidate.id.clone(),
                    kind: ApplicationRelationKind::Appeal,
                }),
            ),
        )
        .unwrap();
    assert_eq!(resubmit.status, ApplicationStatus::PendingReview);
    assert!(resubmit.screening_issues.is_empty());
    assert_eq!(service.recent(10).unwrap().len(), 1);
    assert_eq!(service.pending_growth_feedback(10).unwrap().len(), 1);

    // 6. Asynchronous approval creates a ready grant, then loading goes through
    // the existing authorization and execution boundary exactly once.
    let approved = service
        .review_growth_application(&resubmit.application_id)
        .unwrap();
    assert!(approved.record.evaluation.approved);
    assert!(approved.authorization.is_some());
    assert_eq!(approved.record.acceptance, json!({"generation": 1}));
    assert_eq!(
        service
            .get_growth_application(&resubmit.application_id)
            .unwrap()
            .unwrap()
            .status,
        ApplicationStatus::Approved
    );
    assert!(catalog.get("scale").is_none());
    let execution = catalog
        .load_approved_growth_candidate(&resubmit.application_id)
        .unwrap();
    assert!(execution.result.is_ok());
    assert!(execution.record_error.is_none());
    let info = catalog.get("scale").unwrap();
    assert_eq!(info.version, Some(1));
    assert_eq!(info.definition, Some(definition(2)));
    let registry = growth.registry();
    assert!(registry.has("scale"));
    let ctx = ToolCtx::new(
        "call".into(),
        CancelToken::default(),
        Arc::new(|_| {}),
    );
    let output = registry.get("scale").unwrap().run(r#"{"n":7}"#, &ctx).unwrap();
    assert_eq!(output.content, "14");
    assert_eq!(
        service
            .get(&approved.record.id)
            .unwrap()
            .unwrap()
            .status,
        Status::Succeeded
    );
    // The approval grant is single-use; a consumed candidate cannot reload.
    assert!(catalog
        .load_approved_growth_candidate(&resubmit.application_id)
        .is_err());
    assert_eq!(catalog.get("scale").unwrap().version, Some(1));
}

#[test]
fn approved_candidate_cannot_bypass_version_binding() {
    let temp = Scratch::new("version");
    let service = authority(&temp.0.join("decisions.sqlite"), None);
    let saved = JsonToolStore(temp.0.join("tools.json"));
    saved.save(&definition(2)).unwrap();
    let mut growth = Growth::managed(executors(), Some(service.clone()));
    growth
        .restore(Box::new(JsonToolStore(saved.0.clone())))
        .unwrap();
    let catalog = growth.catalog();
    let application = catalog
        .submit_growth_application(
            ToolChange::Update(definition(3)),
            fields(
                "approve",
                None,
                &["ev:update"],
                vec![GrowthPermission::new("tool", "create")],
                None,
            ),
        )
        .unwrap();
    assert_eq!(application.status, ApplicationStatus::PendingReview);
    let decision = service
        .review_growth_application(&application.application_id)
        .unwrap();
    assert!(decision.record.evaluation.approved);
    assert_eq!(decision.record.proposal.change.target.version, Some(1));

    // Another approved change advances the catalog generation before loading.
    assert!(catalog
        .request_change(
            ToolChange::Pin("scale".into()),
            Principal::new("user", "operator"),
        )
        .unwrap());
    let stale = catalog
        .load_approved_growth_candidate(&application.application_id)
        .unwrap_err();
    assert!(
        stale.contains("变化") || stale.contains("不匹配") || stale.contains("版本"),
        "{stale}"
    );
    assert_eq!(catalog.definition("scale"), Some(definition(2)));
    assert_eq!(catalog.get("scale").unwrap().version, Some(1));

    // A fresh application bound to the advanced generation loads successfully.
    let fresh = catalog
        .submit_growth_application(
            ToolChange::Update(definition(3)),
            fields(
                "approve",
                None,
                &["ev:update-retry"],
                vec![GrowthPermission::new("tool", "create")],
                None,
            ),
        )
        .unwrap();
    assert_eq!(fresh.status, ApplicationStatus::PendingReview);
    let decision = service
        .review_growth_application(&fresh.application_id)
        .unwrap();
    assert!(decision.record.evaluation.approved);
    assert_eq!(decision.record.proposal.change.target.version, Some(2));
    let execution = catalog
        .load_approved_growth_candidate(&fresh.application_id)
        .unwrap();
    assert!(execution.result.is_ok());
    assert_eq!(catalog.definition("scale"), Some(definition(3)));
    assert_eq!(catalog.get("scale").unwrap().version, Some(2));
}

struct CaptureModel {
    requests: Arc<Mutex<Vec<Vec<Msg>>>>,
}

impl Model for CaptureModel {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        self.requests
            .lock()
            .unwrap()
            .push(request.messages.clone());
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

#[tokio::test]
async fn active_session_feedback_uses_steer_without_waking_a_model() {
    let temp = Scratch::new("active-feedback");
    let router = Arc::new(SessionFeedbackRouter::new());
    let service = authority(&temp.0.join("decisions.sqlite"), Some(router.clone()));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let mut agent = Agent::new(Box::new(CaptureModel {
        requests: requests.clone(),
    }));
    router.attach("session-active", agent.steer_handle());

    let receipt = service
        .submit_growth_application(
            fields(
                "approve",
                Some("session-active"),
                &["ev:active"],
                vec![GrowthPermission::new("tool", "create")],
                None,
            )
            .into_application(Change {
                target: Target {
                    kind: "tool".into(),
                    id: "scale".into(),
                    version: None,
                },
                operation: "create_tool".into(),
                scope: "scope".into(),
                payload: serde_json::to_value(definition(2)).unwrap(),
            }),
        )
        .unwrap();
    assert_eq!(receipt.status, ApplicationStatus::PendingReview);
    let decision = service
        .review_growth_application(&receipt.application_id)
        .unwrap();
    assert!(decision.record.evaluation.approved);
    let feedback = service.growth_feedback(10).unwrap();
    assert_eq!(feedback.len(), 1);
    assert_eq!(feedback[0].status, GrowthFeedbackStatus::Delivered);
    assert!(feedback[0].delivered_at_ms.is_some());
    assert!(service.pending_growth_feedback(10).unwrap().is_empty());
    // Delivering to the steer handle must not start a run or call the model.
    assert!(requests.lock().unwrap().is_empty());
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let delivered = requests[0].iter().any(|message| match message {
        Msg::User(text) | Msg::Context(text) => {
            text.contains(&receipt.application_id)
                && text.contains("已获批准")
                && text.contains(&decision.record.id)
        }
        _ => false,
    });
    assert!(delivered, "{:?}", requests[0]);

    // A session that already ended never receives the feedback and is not woken.
    router.detach("session-active");
    let ended = service
        .submit_growth_application(
            fields(
                "reject",
                Some("session-active"),
                &["ev:ended"],
                vec![GrowthPermission::new("tool", "create")],
                None,
            )
            .into_application(Change {
                target: Target {
                    kind: "tool".into(),
                    id: "scale".into(),
                    version: None,
                },
                operation: "create_tool".into(),
                scope: "scope".into(),
                payload: serde_json::to_value(definition(2)).unwrap(),
            }),
        )
        .unwrap();
    service
        .review_growth_application(&ended.application_id)
        .unwrap();
    assert!(service.pending_growth_feedback(10).unwrap().len() == 1);
    assert!(service.deliver_pending_growth_feedback().unwrap().is_empty());
    assert_eq!(service.pending_growth_feedback(10).unwrap().len(), 1);
    assert_eq!(requests.len(), 1);
}
