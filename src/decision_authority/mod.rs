//! Optional decision API. Host adapters supply authenticated identities and current state.

mod store;
pub use store::SqliteDecisionStore;

mod policy;
pub use policy::ConfiguredPolicy;

mod growth_application;
pub use growth_application::{
    candidate_is_loadable, parse_growth_application, GrowthApplicationValidator,
    GrowthFeedbackDelivery, GrowthScreening, SessionFeedbackRouter,
};

#[cfg(feature = "decision-ipc")]
pub mod ipc;

#[cfg(feature = "observability")]
pub mod evidence;

#[cfg(feature = "model-growth-review")]
pub mod model_review;

use crate::authority_contracts::{millis, DecisionPort, DecisionService, ExecutionReport, Receipt};
pub use crate::authority_contracts::{
    ApplicationReceipt, ApplicationRelation, ApplicationRelationKind, ApplicationStatus,
    Authorization, Change, Decision, DecisionRecord, Evaluation, ExecutionActivation,
    ExecutionInstance, GrowthApplication, GrowthApplicationFields, GrowthApplicationRecord,
    GrowthCandidate, GrowthDependency, GrowthFeedback, GrowthFeedbackStatus, GrowthPermission,
    Principal, Proposal, References, ReviewResult, ScreeningIssue, ScreeningIssueCode, Status,
    Target, GROWTH_APPLICATION_SCHEMA_VERSION,
};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// A host scheduler or observation consumer can produce the same proposals as an immediate caller.
pub trait ProposalSource {
    fn next_proposal(&mut self) -> Result<Option<Proposal>, String>;
}

pub trait Policy: Send + Sync {
    fn decider(&self) -> Principal;
    fn version(&self) -> &str;
    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String>;

    /// Conditions are chosen by the policy. Capabilities must reject unknown conditions.
    fn acceptance(&self, _proposal: &Proposal) -> Value {
        serde_json::json!({"status":"applied"})
    }

    /// Growth review policy sees the full unified application (goal, evidence,
    /// dependencies, permissions, acceptance and extension) in addition to the
    /// exact change. Policies that do not override this keep evaluating the
    /// proposal projection.
    fn evaluate_growth_application(
        &self,
        application: &GrowthApplication,
    ) -> Result<Evaluation, String> {
        self.evaluate(&application.proposal())
    }

    fn acceptance_growth_application(&self, application: &GrowthApplication) -> Value {
        self.acceptance(&application.proposal())
    }
}

/// Result of atomically verifying and claiming a Ready decision for one exact instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumeOutcome {
    Consumed,
    NotReady,
    InstanceChanged,
    InstanceUnbound,
    AdmissionPaused,
}

/// Durable binding between a paused admission gate and one approved handover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionBinding {
    pub decision_id: String,
    pub expected: ExecutionInstance,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindAdmissionOutcome {
    Bound,
    InstanceChanged,
    Conflict,
    DecisionUnavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeAdmissionOutcome {
    Resumed,
    BindingMismatch,
    InstanceChanged,
    DecisionUnavailable,
}

/// insert and successful transitions must be durable before returning. transition performs
/// a compare-and-set. Proposal and evaluation fields are immutable after insertion.
pub trait DecisionStore: Send + Sync {
    fn insert(&self, record: &DecisionRecord) -> Result<(), String>;
    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String>;
    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String>;
    fn transition(
        &self,
        id: &str,
        from: Status,
        to: Status,
        error: Option<&str>,
    ) -> Result<bool, String>;

    /// Stores without explicit execution-instance records keep the legacy unbound behavior.
    fn execution_instance(&self) -> Result<Option<ExecutionInstance>, String> {
        Ok(None)
    }

    /// Atomically mark the approved switch decision Succeeded and compare-and-set the effective
    /// instance from `expected_current` to `next`, advancing generation by exactly one.
    fn activate_execution_instance(
        &self,
        _decision_id: &str,
        _expected_current: Option<&ExecutionInstance>,
        _next: &ExecutionInstance,
    ) -> Result<bool, String> {
        Err("决策存储不支持执行实例激活".into())
    }

    /// Durable admission gate for new independent execution consumption.
    fn execution_admission_paused(&self) -> Result<bool, String> {
        Ok(false)
    }

    fn set_execution_admission_paused(&self, _paused: bool) -> Result<(), String> {
        Err("决策存储不支持执行准入暂停".into())
    }

    /// Whether an independent execution consumed a bound grant for this instance without a
    /// terminal result yet.
    fn has_consumed_execution(&self, _instance: &ExecutionInstance) -> Result<bool, String> {
        Ok(false)
    }

    /// Atomically verify Ready status, effective instance and admission state, then mark the
    /// decision Consumed in one transaction. Stores without instance records keep the legacy
    /// compare-and-set fallback.
    fn consume_ready(
        &self,
        decision_id: &str,
        expected_instance: Option<&ExecutionInstance>,
        independent: bool,
    ) -> Result<ConsumeOutcome, String> {
        if self.execution_instance()?.as_ref() != expected_instance {
            return Ok(ConsumeOutcome::InstanceChanged);
        }
        if independent {
            if expected_instance.is_none() {
                return Ok(ConsumeOutcome::InstanceUnbound);
            }
            if self.execution_admission_paused()? {
                return Ok(ConsumeOutcome::AdmissionPaused);
            }
        }
        Ok(
            if self.transition(decision_id, Status::Ready, Status::Consumed, None)? {
                ConsumeOutcome::Consumed
            } else {
                ConsumeOutcome::NotReady
            },
        )
    }

    /// Atomically verify the approved switch decision and current instance, then bind the
    /// paused admission gate to that decision and expected generation.
    fn bind_handover_admission(
        &self,
        _decision_id: &str,
        _expected: &ExecutionInstance,
    ) -> Result<BindAdmissionOutcome, String> {
        Err("决策存储不支持交接准入绑定".into())
    }

    /// Atomically release a bound pause only when the decision is still Ready at the expected
    /// generation or Succeeded at the exact target generation.
    fn resume_handover_admission(
        &self,
        _decision_id: &str,
        _expected: &ExecutionInstance,
        _target: &ExecutionInstance,
    ) -> Result<ResumeAdmissionOutcome, String> {
        Err("决策存储不支持交接准入恢复".into())
    }

    fn execution_admission_binding(&self) -> Result<Option<AdmissionBinding>, String> {
        Ok(None)
    }

    /// Clear an unbound generic pause. Returns false when the pause is bound to a handover.
    fn clear_generic_execution_admission(&self) -> Result<bool, String> {
        self.set_execution_admission_paused(false)?;
        Ok(true)
    }

    /// Durable growth applications, candidates and pending feedback share the
    /// existing decision store. Stores without these records keep the legacy
    /// decision-only behavior.
    fn insert_growth_application(&self, _record: &GrowthApplicationRecord) -> Result<(), String> {
        Err("决策存储不支持成长申请".into())
    }

    fn update_growth_application(
        &self,
        _record: &GrowthApplicationRecord,
        _expected: ApplicationStatus,
    ) -> Result<bool, String> {
        Err("决策存储不支持成长申请".into())
    }

    fn get_growth_application(&self, _id: &str) -> Result<Option<GrowthApplicationRecord>, String> {
        Err("决策存储不支持成长申请".into())
    }

    fn list_growth_applications(
        &self,
        _limit: usize,
    ) -> Result<Vec<GrowthApplicationRecord>, String> {
        Err("决策存储不支持成长申请".into())
    }

    fn insert_growth_feedback(&self, _feedback: &GrowthFeedback) -> Result<(), String> {
        Err("决策存储不支持成长反馈".into())
    }

    fn update_growth_feedback(
        &self,
        _feedback: &GrowthFeedback,
        _expected: GrowthFeedbackStatus,
    ) -> Result<bool, String> {
        Err("决策存储不支持成长反馈".into())
    }

    fn list_growth_feedback(&self, _limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        Err("决策存储不支持成长反馈".into())
    }

    /// Atomically persist the review decision, the application terminal state
    /// and the pending feedback in one durable commit. Returns false without
    /// changing any of the three when the expected application status no longer
    /// matches.
    fn commit_growth_review(
        &self,
        _decision: &DecisionRecord,
        _application: &GrowthApplicationRecord,
        _expected: ApplicationStatus,
        _feedback: &GrowthFeedback,
    ) -> Result<bool, String> {
        Err("决策存储不支持成长申请原子评审提交".into())
    }
}

/// Observation contains identifiers and status only. It has no grant or store access.
pub struct DecisionFact<'a> {
    pub id: &'a str,
    pub kind: &'a str,
    pub status: &'a str,
    pub target: &'a Target,
    pub operation: &'a str,
    pub references: &'a References,
}

pub trait DecisionObserver: Send + Sync {
    fn references(&self, _call_id: Option<&str>) -> References {
        References::default()
    }
    fn record(&self, fact: DecisionFact<'_>);
}

// Only the decision service holds monotonic deadlines and outstanding credentials.
// Restart invalidates outstanding credentials. Durable consumption still prevents replay.
#[derive(Default)]
struct Tickets {
    ready: HashMap<String, ([u8; 32], Instant)>,
    reporting: HashMap<String, ([u8; 32], Proposal)>,
}

fn secret() -> Result<[u8; 32], String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|e| format!("无法签发授权凭据：{e}"))?;
    Ok(bytes)
}

#[derive(Default)]
struct GrowthRuntime {
    screening: GrowthScreening,
    delivery: Option<Arc<dyn GrowthFeedbackDelivery>>,
    grants: HashMap<String, Authorization>,
}

pub struct Authority {
    store: Box<dyn DecisionStore>,
    policy: Box<dyn Policy>,
    observer: Option<Arc<dyn DecisionObserver>>,
    tickets: Mutex<Tickets>,
    growth: Mutex<GrowthRuntime>,
    review_lock: Mutex<()>,
    #[cfg(feature = "model-growth-review")]
    model_review: Option<model_review::ModelReview>,
    ttl: Duration,
    paused: AtomicBool,
}

impl Authority {
    pub fn new(
        store: impl DecisionStore + 'static,
        policy: impl Policy + 'static,
        ttl: Duration,
    ) -> Self {
        Self {
            store: Box::new(store),
            policy: Box::new(policy),
            observer: None,
            tickets: Mutex::default(),
            growth: Mutex::new(GrowthRuntime::default()),
            review_lock: Mutex::default(),
            #[cfg(feature = "model-growth-review")]
            model_review: None,
            ttl,
            paused: AtomicBool::new(false),
        }
    }

    pub fn with_observer(mut self, observer: Arc<dyn DecisionObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    pub fn with_growth_screening(mut self, screening: GrowthScreening) -> Self {
        self.growth.get_mut().expect("成长状态锁中毒").screening = screening;
        self
    }

    pub fn with_growth_feedback_delivery(
        mut self,
        delivery: Arc<dyn GrowthFeedbackDelivery>,
    ) -> Self {
        self.growth.get_mut().expect("成长状态锁中毒").delivery = Some(delivery);
        self
    }

    pub fn set_growth_feedback_delivery(
        &self,
        delivery: Arc<dyn GrowthFeedbackDelivery>,
    ) -> Result<(), String> {
        self.growth
            .lock()
            .map_err(|_| "成长申请服务不可用")?
            .delivery = Some(delivery);
        Ok(())
    }

    fn durable<T>(&self, result: Result<T, String>) -> Result<T, String> {
        result.map_err(|error| {
            self.paused.store(true, Ordering::Release);
            format!("决策存储不可用，变更已暂停：{error}")
        })
    }

    fn check_available(&self) -> Result<(), String> {
        if self.paused.load(Ordering::Acquire) {
            return Err("决策存储发生错误，变更已暂停".into());
        }
        Ok(())
    }

    pub fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String> {
        self.durable(self.store.get(id))
    }

    pub fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String> {
        self.durable(self.store.recent(limit))
    }

    fn emit(&self, id: &str, proposal: &Proposal, kind: &str, status: &str) {
        if let Some(observer) = &self.observer {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                observer.record(DecisionFact {
                    id,
                    kind,
                    status,
                    target: &proposal.change.target,
                    operation: &proposal.change.operation,
                    references: &proposal.references,
                })
            }));
        }
    }

    pub fn execution_instance(&self) -> Result<Option<ExecutionInstance>, String> {
        self.durable(self.store.execution_instance())
    }

    pub fn pause_execution_admission(&self) -> Result<(), String> {
        self.check_available()?;
        self.durable(self.store.set_execution_admission_paused(true))
    }

    pub fn resume_execution_admission(&self) -> Result<(), String> {
        self.check_available()?;
        if !self.durable(self.store.clear_generic_execution_admission())? {
            return Err("执行准入已绑定获批交接，禁止直接恢复".into());
        }
        Ok(())
    }

    fn admission_grant_plan(
        &self,
        grant: &Authorization,
        allow_succeeded: bool,
    ) -> Result<(String, ExecutionInstance, ExecutionInstance), String> {
        let id = grant.decision_id();
        let record = self.get(id)?.ok_or("找不到授权的决策记录")?;
        if record.id != grant.id {
            return Err("执行目标、版本、范围、内容或条件与授权不匹配".into());
        }
        let usable = record.status == Status::Ready
            || (allow_succeeded && record.status == Status::Succeeded);
        if !usable || !record.evaluation.approved {
            return Err("授权已消费或未获准".into());
        }
        if grant.change != record.proposal.change
            || grant.acceptance != record.acceptance
            || Some(grant.expires_at_ms) != record.expires_at_ms
        {
            return Err("执行目标、版本、范围、内容或条件与授权不匹配".into());
        }
        let expected = record
            .execution_instance
            .clone()
            .ok_or("授权执行实例绑定不匹配")?;
        if grant.execution_instance.as_ref() != Some(&expected) {
            return Err("授权执行实例绑定不匹配".into());
        }
        let (token, deadline) = self
            .tickets
            .lock()
            .map_err(|_| "授权服务不可用")?
            .ready
            .get(id)
            .copied()
            .ok_or("授权无效或已过期")?;
        if grant.token != token {
            return Err("授权凭据不匹配".into());
        }
        if Instant::now() >= deadline || millis() >= grant.expires_at_ms {
            return Err("授权已过期".into());
        }
        let activation = ExecutionActivation::parse(&record.proposal.change)?;
        if activation.expected_generation != expected.generation {
            return Err("执行实例代次不匹配".into());
        }
        let generation = expected
            .generation
            .checked_add(1)
            .ok_or("执行实例代次已耗尽")?;
        let target = ExecutionInstance {
            identity: activation.identity,
            version: activation.version,
            generation,
        };
        Ok((id.to_string(), expected, target))
    }

    pub fn pause_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        self.check_available()?;
        let (id, expected, _) = self.admission_grant_plan(grant, false)?;
        match self.durable(self.store.bind_handover_admission(&id, &expected))? {
            BindAdmissionOutcome::Bound => Ok(()),
            BindAdmissionOutcome::InstanceChanged => Err("执行实例已失效".into()),
            BindAdmissionOutcome::Conflict => Err("执行准入已绑定其他获批交接，禁止替换".into()),
            BindAdmissionOutcome::DecisionUnavailable => Err("授权已消费或未获准".into()),
        }
    }

    pub fn resume_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        self.check_available()?;
        let (id, expected, target) = self.admission_grant_plan(grant, true)?;
        match self.durable(
            self.store
                .resume_handover_admission(&id, &expected, &target),
        )? {
            ResumeAdmissionOutcome::Resumed => Ok(()),
            ResumeAdmissionOutcome::BindingMismatch => {
                Err("执行准入未绑定当前获批交接，禁止恢复".into())
            }
            ResumeAdmissionOutcome::InstanceChanged => Err("执行实例已失效".into()),
            ResumeAdmissionOutcome::DecisionUnavailable => Err("授权已消费或未获准".into()),
        }
    }

    pub fn execution_admission_paused(&self) -> Result<bool, String> {
        self.check_available()?;
        self.durable(self.store.execution_admission_paused())
    }

    pub fn execution_in_flight(&self) -> Result<bool, String> {
        self.check_available()?;
        match self.durable(self.store.execution_instance())? {
            Some(instance) => self.durable(self.store.has_consumed_execution(&instance)),
            None => Ok(false),
        }
    }

    pub fn decide(&self, proposal: Proposal) -> Result<Decision, String> {
        let id = new_id("decision");
        // Observer-provided correlations are recording metadata. They cannot affect evaluation.
        let mut recorded = proposal.clone();
        if let Some(observer) = &self.observer {
            let references = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                observer.references(proposal.references.call_id.as_deref())
            }))
            .unwrap_or_default();
            recorded.references.run_id = recorded.references.run_id.or(references.run_id);
            recorded.references.operation_id =
                recorded.references.operation_id.or(references.operation_id);
        }
        self.emit(&id, &recorded, "proposed", "ok");
        let result = self.make_decision(&id, &proposal, &recorded);
        self.emit(
            &id,
            &recorded,
            "decided",
            match &result {
                Ok(decision) if decision.authorization.is_some() => "approved",
                Ok(_) => "denied",
                Err(_) => "unavailable",
            },
        );
        result
    }

    fn make_decision(
        &self,
        id: &str,
        proposal: &Proposal,
        recorded: &Proposal,
    ) -> Result<Decision, String> {
        self.check_available()?;
        let execution_instance = self.durable(self.store.execution_instance())?;
        // Scope and policy administration is an out-of-band host operation. A submitted
        // proposal can never change this authority's policy or enlarge its own grant.
        #[cfg(feature = "model-growth-review")]
        let requires_review = self.model_review.is_some()
            && proposal.proposer.kind == "model"
            && proposal.change.target.kind == "tool"
            && matches!(
                proposal.change.operation.as_str(),
                "create_tool" | "update_tool"
            );
        #[cfg(not(feature = "model-growth-review"))]
        let requires_review = false;
        let evaluation = if requires_review {
            Evaluation {
                approved: false,
                reason: "模型创建或更新工具须提交成长申请并通过评审".into(),
            }
        } else if proposal.change.target.kind == "decision_authority" {
            Evaluation {
                approved: false,
                reason: "决策权限只能由可信宿主配置".into(),
            }
        } else {
            self.policy
                .evaluate(proposal)
                .unwrap_or_else(|error| Evaluation {
                    approved: false,
                    reason: format!("决策策略不可用：{error}"),
                })
        };
        let acceptance = if evaluation.approved {
            self.policy.acceptance(proposal)
        } else {
            Value::Null
        };
        self.finish_decision(id, recorded, evaluation, acceptance, execution_instance)
    }

    fn prepare_decision(
        &self,
        id: &str,
        recorded: &Proposal,
        evaluation: Evaluation,
        acceptance: Value,
        execution_instance: Option<ExecutionInstance>,
    ) -> Result<(Decision, Instant), String> {
        let deadline = Instant::now()
            .checked_add(self.ttl)
            .ok_or("授权有效期超限")?;
        let now = millis();
        let record = DecisionRecord {
            id: id.into(),
            proposal: recorded.clone(),
            decider: self.policy.decider(),
            policy_version: self.policy.version().into(),
            status: if evaluation.approved {
                Status::Ready
            } else {
                Status::Denied
            },
            expires_at_ms: evaluation
                .approved
                .then(|| now.saturating_add(self.ttl.as_millis().try_into().unwrap_or(u64::MAX))),
            evaluation,
            acceptance,
            decided_at_ms: now,
            execution_error: None,
            execution_instance: execution_instance.clone(),
        };
        let authorization = match record.expires_at_ms {
            Some(expires_at_ms) => Some(Authorization {
                id: id.into(),
                token: secret()?,
                change: record.proposal.change.clone(),
                acceptance: record.acceptance.clone(),
                expires_at_ms,
                execution_instance,
            }),
            None => None,
        };
        Ok((
            Decision {
                record,
                authorization,
            },
            deadline,
        ))
    }

    fn register_decision_ticket(
        &self,
        authorization: Option<&Authorization>,
        deadline: Instant,
    ) -> Result<(), String> {
        if let Some(grant) = authorization {
            let mut tickets = self.tickets.lock().map_err(|_| "授权服务不可用")?;
            let now = Instant::now();
            tickets.ready.retain(|_, (_, end)| *end > now);
            tickets
                .ready
                .insert(grant.id.clone(), (grant.token, deadline));
        }
        Ok(())
    }

    fn finish_decision(
        &self,
        id: &str,
        recorded: &Proposal,
        evaluation: Evaluation,
        acceptance: Value,
        execution_instance: Option<ExecutionInstance>,
    ) -> Result<Decision, String> {
        let (decision, deadline) =
            self.prepare_decision(id, recorded, evaluation, acceptance, execution_instance)?;
        self.durable(self.store.insert(&decision.record))?;
        self.register_decision_ticket(decision.authorization.as_ref(), deadline)?;
        Ok(decision)
    }

    pub fn activate_execution_instance(
        &self,
        grant: &Authorization,
    ) -> Result<ExecutionInstance, String> {
        self.check_available()?;
        let id = grant.decision_id();
        let record = self.get(id)?.ok_or("找不到授权的决策记录")?;
        let verify = || -> Result<(ExecutionInstance, Instant), String> {
            if record.status != Status::Ready || !record.evaluation.approved {
                return Err("授权已消费或未获准".into());
            }
            if grant.change != record.proposal.change
                || grant.acceptance != record.acceptance
                || Some(grant.expires_at_ms) != record.expires_at_ms
            {
                return Err("执行目标、版本、范围、内容或条件与授权不匹配".into());
            }
            if grant.execution_instance != record.execution_instance {
                return Err("授权执行实例绑定不匹配".into());
            }
            let (token, deadline) = self
                .tickets
                .lock()
                .map_err(|_| "授权服务不可用")?
                .ready
                .get(id)
                .copied()
                .ok_or("授权无效或已过期")?;
            if grant.token != token {
                return Err("授权凭据不匹配".into());
            }
            if Instant::now() >= deadline || millis() >= grant.expires_at_ms {
                return Err("授权已过期".into());
            }
            let activation = ExecutionActivation::parse(&record.proposal.change)?;
            let current = self.durable(self.store.execution_instance())?;
            if current != record.execution_instance {
                return Err("执行实例已失效".into());
            }
            let current_generation = current.as_ref().map(|i| i.generation).unwrap_or(0);
            if activation.expected_generation != current_generation {
                return Err("执行实例代次不匹配".into());
            }
            if let Some(current) = &current {
                if !self.durable(self.store.execution_admission_paused())? {
                    return Err("执行准入尚未暂停，禁止激活执行实例".into());
                }
                let bound = matches!(
                    self.durable(self.store.execution_admission_binding())?,
                    Some(binding)
                        if binding.decision_id == id && binding.expected == *current
                );
                if !bound {
                    return Err("执行准入未绑定当前获批交接，禁止激活执行实例".into());
                }
                if self.durable(self.store.has_consumed_execution(current))? {
                    return Err("执行实例仍有未完成的变更，禁止激活执行实例".into());
                }
            }
            let generation = activation
                .expected_generation
                .checked_add(1)
                .ok_or("执行实例代次已耗尽")?;
            let next = ExecutionInstance {
                identity: activation.identity,
                version: activation.version,
                generation,
            };
            let switched = self.durable(self.store.activate_execution_instance(
                id,
                current.as_ref(),
                &next,
            ))?;
            if !switched {
                return Err("执行实例激活冲突或授权已消费".into());
            }
            Ok((next, deadline))
        };
        let (next, _) = verify().map_err(|error: String| {
            self.emit(id, &record.proposal, "execution", "rejected");
            error
        })?;
        // Keep the pending credential until expiry so the same approved grant can authorize
        // releasing its bound admission pause after activation succeeded.
        self.emit(id, &record.proposal, "execution", "ok");
        Ok(next)
    }
}

impl Authority {
    fn screen_growth_application(
        &self,
        application: &GrowthApplication,
    ) -> Result<Vec<ScreeningIssue>, String> {
        let mut issues = {
            let growth = self.growth.lock().map_err(|_| "成长申请服务不可用")?;
            growth.screening.validate(application)
        };
        if let Some(relation) = &application.relation {
            if !relation.application_id.trim().is_empty()
                && self
                    .durable(self.store.get_growth_application(&relation.application_id))?
                    .is_none()
            {
                issues.push(ScreeningIssue::invalid_relation(
                    "relation.application_id",
                    format!("找不到关联原申请 {}", relation.application_id),
                ));
            }
        }
        Ok(issues)
    }

    fn store_growth_application(
        &self,
        application: Option<GrowthApplication>,
        document: Value,
        status: ApplicationStatus,
        screening_issues: Vec<ScreeningIssue>,
    ) -> Result<ApplicationReceipt, String> {
        let id = new_id("growth-app");
        let record = GrowthApplicationRecord {
            id: id.clone(),
            status,
            application,
            document,
            screening_issues: screening_issues.clone(),
            review: None,
            decision_id: None,
            submitted_at_ms: millis(),
            decided_at_ms: None,
        };
        self.durable(self.store.insert_growth_application(&record))?;
        Ok(ApplicationReceipt {
            application_id: id,
            status,
            screening_issues,
        })
    }

    /// Submit a typed application. Screening failures are durable audit records
    /// with structured reasons; passing screening only queues asynchronous review.
    pub fn submit_growth_application(
        &self,
        application: GrowthApplication,
    ) -> Result<ApplicationReceipt, String> {
        self.check_available()?;
        let document =
            serde_json::to_value(&application).map_err(|e| format!("成长申请无法序列化：{e}"))?;
        let issues = self.screen_growth_application(&application)?;
        let status = if issues.is_empty() {
            ApplicationStatus::PendingReview
        } else {
            ApplicationStatus::ScreeningRejected
        };
        self.store_growth_application(Some(application), document, status, issues)
    }

    /// Submit a raw JSON document. Missing fields and contract errors are
    /// reported structurally and never reach asynchronous policy review.
    pub fn submit_growth_application_document(
        &self,
        document: Value,
    ) -> Result<ApplicationReceipt, String> {
        self.check_available()?;
        match parse_growth_application(&document) {
            Ok(application) => {
                let issues = self.screen_growth_application(&application)?;
                let status = if issues.is_empty() {
                    ApplicationStatus::PendingReview
                } else {
                    ApplicationStatus::ScreeningRejected
                };
                self.store_growth_application(Some(application), document, status, issues)
            }
            Err(issues) => self.store_growth_application(
                None,
                document,
                ApplicationStatus::ScreeningRejected,
                issues,
            ),
        }
    }

    pub fn get_growth_application(
        &self,
        id: &str,
    ) -> Result<Option<GrowthApplicationRecord>, String> {
        self.durable(self.store.get_growth_application(id))
    }

    pub fn growth_applications(
        &self,
        limit: usize,
    ) -> Result<Vec<GrowthApplicationRecord>, String> {
        self.durable(self.store.list_growth_applications(limit))
    }

    /// Discoverable persisted candidates, including rejected ones with their
    /// rejection evidence. Screening failures never become candidates.
    pub fn growth_candidates(&self, limit: usize) -> Result<Vec<GrowthCandidate>, String> {
        let records = self.durable(self.store.list_growth_applications(10_000))?;
        Ok(records
            .into_iter()
            .filter_map(|record| record.candidate())
            .take(limit)
            .collect())
    }

    pub fn growth_feedback(&self, limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        self.durable(self.store.list_growth_feedback(limit))
    }

    pub fn pending_growth_feedback(&self, limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        let feedback = self.durable(self.store.list_growth_feedback(10_000))?;
        Ok(feedback
            .into_iter()
            .filter(|feedback| feedback.status == GrowthFeedbackStatus::Pending)
            .take(limit)
            .collect())
    }

    pub fn mark_growth_feedback_delivered(&self, id: &str) -> Result<bool, String> {
        self.check_available()?;
        let pending = self.pending_growth_feedback(10_000)?;
        let Some(mut feedback) = pending.into_iter().find(|feedback| feedback.id == id) else {
            return Ok(false);
        };
        feedback.status = GrowthFeedbackStatus::Delivered;
        feedback.delivered_at_ms = Some(millis());
        self.durable(
            self.store
                .update_growth_feedback(&feedback, GrowthFeedbackStatus::Pending),
        )
    }

    pub fn deliver_pending_growth_feedback(&self) -> Result<Vec<GrowthFeedback>, String> {
        self.check_available()?;
        let pending = self.pending_growth_feedback(10_000)?;
        let delivery = self
            .growth
            .lock()
            .map_err(|_| "成长申请服务不可用")?
            .delivery
            .clone();
        let Some(delivery) = delivery else {
            return Ok(Vec::new());
        };
        let mut delivered = Vec::new();
        for feedback in pending {
            let sent = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                delivery.deliver(&feedback)
            }))
            .unwrap_or(false);
            if !sent {
                continue;
            }
            let mut updated = feedback;
            updated.status = GrowthFeedbackStatus::Delivered;
            updated.delivered_at_ms = Some(millis());
            if self.durable(
                self.store
                    .update_growth_feedback(&updated, GrowthFeedbackStatus::Pending),
            )? {
                delivered.push(updated);
            }
        }
        Ok(delivered)
    }

    /// Run deterministic or model-backed policy review asynchronously from the
    /// submission path. Approved candidates keep an in-memory one-time grant;
    /// restart invalidation matches the existing authorization model.
    pub fn review_growth_application(&self, application_id: &str) -> Result<Decision, String> {
        #[cfg(feature = "model-growth-review")]
        if self.model_review.is_some() {
            return Err("该决策进程要求通过模型评审流程处理成长申请".into());
        }
        self.check_available()?;
        let _serial = self.review_lock.lock().map_err(|_| "成长申请评审不可用")?;
        let record = self.pending_growth_application(application_id)?;
        let application = record.application.as_ref().ok_or("成长申请缺少契约内容")?;
        let evaluation = self
            .policy
            .evaluate_growth_application(application)
            .unwrap_or_else(|error| Evaluation {
                approved: false,
                reason: format!("决策策略不可用：{error}"),
            });
        let evidence_ids = application.references.evidence_ids.clone();
        self.commit_growth_evaluation(record, evaluation, evidence_ids)
    }

    fn pending_growth_application(
        &self,
        application_id: &str,
    ) -> Result<GrowthApplicationRecord, String> {
        let record = self
            .durable(self.store.get_growth_application(application_id))?
            .ok_or_else(|| format!("找不到成长申请 {application_id}"))?;
        if record.status != ApplicationStatus::PendingReview {
            return Err(format!("成长申请 {application_id} 不在待评审状态"));
        }
        Ok(record)
    }

    fn commit_growth_evaluation(
        &self,
        record: GrowthApplicationRecord,
        evaluation: Evaluation,
        evidence_ids: Vec<String>,
    ) -> Result<Decision, String> {
        let application_id = record.id.clone();
        let application = record.application.clone().ok_or("成长申请缺少契约内容")?;
        let execution_instance = self.durable(self.store.execution_instance())?;
        let id = new_id("decision");
        let proposal = application.proposal();
        let mut recorded = proposal.clone();
        recorded.references.evidence_ids.clone_from(&evidence_ids);
        if let Some(observer) = &self.observer {
            let references = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                observer.references(proposal.references.call_id.as_deref())
            }))
            .unwrap_or_default();
            recorded.references.run_id = recorded.references.run_id.or(references.run_id);
            recorded.references.operation_id =
                recorded.references.operation_id.or(references.operation_id);
        }
        self.emit(&id, &recorded, "proposed", "ok");
        let acceptance = if evaluation.approved {
            self.policy.acceptance_growth_application(&application)
        } else {
            Value::Null
        };
        let (decision, deadline) =
            match self.prepare_decision(&id, &recorded, evaluation, acceptance, execution_instance)
            {
                Ok(prepared) => prepared,
                Err(error) => {
                    self.emit(&id, &recorded, "decided", "unavailable");
                    return Err(error);
                }
            };
        let approved = decision.record.evaluation.approved;
        let authorization = decision.authorization.clone();
        if approved && authorization.is_none() {
            self.emit(&id, &recorded, "decided", "unavailable");
            return Err("批准决策缺少授权凭据".into());
        }
        let now = millis();
        let review = ReviewResult {
            approved,
            decision_id: decision.record.id.clone(),
            reason: decision.record.evaluation.reason.clone(),
            evidence_ids,
            decided_at_ms: now,
        };
        let mut updated = record;
        updated.status = if approved {
            ApplicationStatus::Approved
        } else {
            ApplicationStatus::Rejected
        };
        updated.review = Some(review.clone());
        updated.decision_id = Some(decision.record.id.clone());
        updated.decided_at_ms = Some(now);
        let feedback = GrowthFeedback {
            id: new_id("growth-feedback"),
            application_id: application_id.clone(),
            session_id: application.session_id.clone(),
            decision_id: decision.record.id.clone(),
            approved,
            reason: review.reason.clone(),
            evidence_ids: review.evidence_ids.clone(),
            status: GrowthFeedbackStatus::Pending,
            created_at_ms: now,
            delivered_at_ms: None,
        };
        let committed = match self.durable(self.store.commit_growth_review(
            &decision.record,
            &updated,
            ApplicationStatus::PendingReview,
            &feedback,
        )) {
            Ok(committed) => committed,
            Err(error) => {
                self.emit(&id, &recorded, "decided", "unavailable");
                return Err(error);
            }
        };
        if !committed {
            self.emit(&id, &recorded, "decided", "unavailable");
            return Err("成长申请状态已变化，评审结果未写入".into());
        }
        self.emit(
            &id,
            &recorded,
            "decided",
            if approved { "approved" } else { "denied" },
        );
        if let Some(grant) = authorization {
            let mut growth = self.growth.lock().map_err(|_| "成长申请服务不可用")?;
            self.register_decision_ticket(Some(&grant), deadline)?;
            growth.grants.insert(application_id, grant);
        }
        let delivery = self
            .growth
            .lock()
            .map_err(|_| "成长申请服务不可用")?
            .delivery
            .clone();
        if let Some(delivery) = delivery {
            let sent = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                delivery.deliver(&feedback)
            }))
            .unwrap_or(false);
            if sent {
                let mut updated = feedback;
                updated.status = GrowthFeedbackStatus::Delivered;
                updated.delivered_at_ms = Some(millis());
                self.durable(
                    self.store
                        .update_growth_feedback(&updated, GrowthFeedbackStatus::Pending),
                )?;
            }
        }
        Ok(decision)
    }

    pub fn review_next_growth_application(&self) -> Result<Option<Decision>, String> {
        let records = self.growth_applications(10_000)?;
        for record in records {
            if record.status == ApplicationStatus::PendingReview {
                return self.review_growth_application(&record.id).map(Some);
            }
        }
        Ok(None)
    }

    pub fn review_pending_growth_applications(
        &self,
        limit: usize,
    ) -> Result<Vec<Decision>, String> {
        let mut decisions = Vec::new();
        while decisions.len() < limit {
            match self.review_next_growth_application()? {
                Some(decision) => decisions.push(decision),
                None => break,
            }
        }
        Ok(decisions)
    }

    pub fn growth_application_grant(
        &self,
        application_id: &str,
    ) -> Result<Option<Authorization>, String> {
        self.check_available()?;
        let Some(record) = self.durable(self.store.get_growth_application(application_id))? else {
            return Ok(None);
        };
        if record.status != ApplicationStatus::Approved {
            return Ok(None);
        }
        let application = record.application.as_ref().ok_or("成长申请缺少契约内容")?;
        let grant = self
            .growth
            .lock()
            .map_err(|_| "成长申请服务不可用")?
            .grants
            .get(application_id)
            .cloned();
        let Some(grant) = grant else {
            return Ok(None);
        };
        if record.decision_id.as_deref() != Some(grant.id.as_str())
            || grant.change != application.change
        {
            return Err("成长候选授权与申请不匹配".into());
        }
        let decision = self.durable(self.store.get(&grant.id))?;
        let usable = decision.is_some_and(|decision| {
            decision.status == Status::Ready
                && decision.evaluation.approved
                && decision.proposal.change == grant.change
                && decision.acceptance == grant.acceptance
                && Some(grant.expires_at_ms) == decision.expires_at_ms
        });
        Ok(usable.then_some(grant))
    }
}

impl Authority {
    fn consume_inner(
        &self,
        grant: &Authorization,
        actual: &Change,
        independent: bool,
    ) -> Result<Receipt, String> {
        self.check_available()?;
        let id = grant.decision_id();
        let record = self.get(id)?.ok_or("找不到授权的决策记录")?;
        let verify = || {
            if record.status != Status::Ready || !record.evaluation.approved {
                return Err("授权已消费或未获准".into());
            }
            if record.proposal.change.target.kind
                == crate::authority_contracts::EXECUTION_DOMAIN_TARGET_KIND
                || record.proposal.change.scope == "execution-domain"
            {
                return Err("执行实例切换决策只能通过激活入口".into());
            }
            if &record.proposal.change != actual
                || grant.change != *actual
                || grant.acceptance != record.acceptance
                || Some(grant.expires_at_ms) != record.expires_at_ms
            {
                return Err("执行目标、版本、范围、内容或条件与授权不匹配".into());
            }
            let (token, deadline) = self
                .tickets
                .lock()
                .map_err(|_| "授权服务不可用")?
                .ready
                .get(id)
                .copied()
                .ok_or("授权无效或已过期")?;
            if grant.token != token {
                return Err("授权凭据不匹配".into());
            }
            let receipt = Receipt {
                id: id.into(),
                token: secret()?,
            };
            if Instant::now() >= deadline || millis() >= grant.expires_at_ms {
                return Err("授权已过期".into());
            }
            if grant.execution_instance != record.execution_instance {
                return Err("授权执行实例绑定不匹配".into());
            }
            let effective = self.durable(self.store.execution_instance())?;
            if effective != record.execution_instance {
                return Err("执行实例已失效".into());
            }
            if independent {
                if record.execution_instance.is_none() {
                    return Err("执行实例未绑定，禁止独立执行消费".into());
                }
            } else if grant.execution_instance.is_some() || record.execution_instance.is_some() {
                return Err("绑定执行实例的授权只能通过独立执行实例消费".into());
            }
            match self.durable(self.store.consume_ready(
                id,
                record.execution_instance.as_ref(),
                independent,
            ))? {
                ConsumeOutcome::Consumed => {}
                ConsumeOutcome::NotReady => return Err("授权已消费".into()),
                ConsumeOutcome::InstanceChanged => return Err("执行实例已失效".into()),
                ConsumeOutcome::InstanceUnbound => {
                    return Err("执行实例未绑定，禁止独立执行消费".into());
                }
                ConsumeOutcome::AdmissionPaused => {
                    return Err("执行实例交接中，已暂停新增变更".into());
                }
            }
            Ok((receipt, deadline))
        };
        let (receipt, deadline) = verify().map_err(|error: String| {
            self.emit(id, &record.proposal, "execution", "rejected");
            error
        })?;
        {
            let mut tickets = self.tickets.lock().map_err(|_| "授权服务不可用")?;
            tickets.ready.remove(id);
            tickets
                .reporting
                .insert(id.into(), (receipt.token, record.proposal));
        }
        // A blocked durable write can outlive the lease. Never release an expired permit.
        let valid = self.check_available().and_then(|()| {
            if Instant::now() >= deadline || millis() >= grant.expires_at_ms {
                Err("授权在消费期间过期，未执行变更".into())
            } else {
                Ok(())
            }
        });
        if let Err(error) = valid {
            self.report(ExecutionReport {
                receipt,
                result: Err(error.clone()),
            })?;
            return Err(error);
        }
        Ok(receipt)
    }
}

impl DecisionPort for Authority {
    fn consume(&self, grant: &Authorization, actual: &Change) -> Result<Receipt, String> {
        self.consume_inner(grant, actual, false)
    }

    fn consume_for_instance(
        &self,
        grant: &Authorization,
        actual: &Change,
    ) -> Result<Receipt, String> {
        self.consume_inner(grant, actual, true)
    }

    fn report(&self, report: ExecutionReport) -> Result<(), String> {
        let id = report.receipt.id.as_str();
        let proposal = {
            let mut tickets = self.tickets.lock().map_err(|_| "授权服务不可用")?;
            let (token, _) = tickets.reporting.get(id).ok_or("回执无效或已使用")?;
            if *token != report.receipt.token {
                return Err("回执凭据不匹配".into());
            }
            tickets.reporting.remove(id).expect("verified receipt").1
        };
        let (status, outcome) = if report.result.is_ok() {
            (Status::Succeeded, "ok")
        } else {
            (Status::Failed, "error")
        };
        self.emit(id, &proposal, "execution", outcome);
        let recorded = self
            .store
            .transition(
                id,
                Status::Consumed,
                status,
                report.result.as_ref().err().map(String::as_str),
            )
            .and_then(|ok| {
                ok.then_some(())
                    .ok_or_else(|| "未写入终态，消费记录不匹配".into())
            });
        if recorded.is_err() {
            self.paused.store(true, Ordering::Release);
            self.emit(id, &proposal, "recording", "error");
        }
        recorded
    }

    fn confirm_execution_instance(
        &self,
        expected: Option<&ExecutionInstance>,
    ) -> Result<(), String> {
        self.check_available()?;
        let effective = self.durable(self.store.execution_instance())?;
        if effective.as_ref() == expected {
            Ok(())
        } else {
            Err("执行实例已失效".into())
        }
    }
}

impl DecisionService for Authority {
    fn decide(&self, proposal: Proposal) -> Result<Decision, String> {
        self.decide(proposal)
    }

    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String> {
        self.get(id)
    }

    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String> {
        self.recent(limit)
    }

    fn execution_instance(&self) -> Result<Option<ExecutionInstance>, String> {
        self.execution_instance()
    }

    fn activate_execution_instance(
        &self,
        grant: &Authorization,
    ) -> Result<ExecutionInstance, String> {
        self.activate_execution_instance(grant)
    }

    fn pause_execution_admission(&self) -> Result<(), String> {
        self.pause_execution_admission()
    }

    fn resume_execution_admission(&self) -> Result<(), String> {
        self.resume_execution_admission()
    }

    fn pause_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        self.pause_execution_admission_for(grant)
    }

    fn resume_execution_admission_for(&self, grant: &Authorization) -> Result<(), String> {
        self.resume_execution_admission_for(grant)
    }

    fn execution_admission_paused(&self) -> Result<bool, String> {
        self.execution_admission_paused()
    }

    fn execution_in_flight(&self) -> Result<bool, String> {
        self.execution_in_flight()
    }

    fn submit_growth_application(
        &self,
        application: GrowthApplication,
    ) -> Result<ApplicationReceipt, String> {
        self.submit_growth_application(application)
    }

    fn submit_growth_application_document(
        &self,
        document: Value,
    ) -> Result<ApplicationReceipt, String> {
        self.submit_growth_application_document(document)
    }

    fn get_growth_application(&self, id: &str) -> Result<Option<GrowthApplicationRecord>, String> {
        self.get_growth_application(id)
    }

    fn growth_applications(&self, limit: usize) -> Result<Vec<GrowthApplicationRecord>, String> {
        self.growth_applications(limit)
    }

    fn growth_candidates(&self, limit: usize) -> Result<Vec<GrowthCandidate>, String> {
        self.growth_candidates(limit)
    }

    fn review_growth_application(&self, application_id: &str) -> Result<Decision, String> {
        self.review_growth_application(application_id)
    }

    fn review_next_growth_application(&self) -> Result<Option<Decision>, String> {
        self.review_next_growth_application()
    }

    fn review_pending_growth_applications(&self, limit: usize) -> Result<Vec<Decision>, String> {
        self.review_pending_growth_applications(limit)
    }

    fn growth_feedback(&self, limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        self.growth_feedback(limit)
    }

    fn pending_growth_feedback(&self, limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        self.pending_growth_feedback(limit)
    }

    fn deliver_pending_growth_feedback(&self) -> Result<Vec<GrowthFeedback>, String> {
        self.deliver_pending_growth_feedback()
    }

    fn mark_growth_feedback_delivered(&self, id: &str) -> Result<bool, String> {
        self.mark_growth_feedback_delivered(id)
    }

    fn growth_application_grant(
        &self,
        application_id: &str,
    ) -> Result<Option<Authorization>, String> {
        self.growth_application_grant(application_id)
    }
}

pub(crate) fn new_id(prefix: &str) -> String {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!(
        "{prefix}-{}-{now}-{}",
        std::process::id(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    )
}
