//! Transport values between decision and execution. Bearer secrets must stay out of facts and logs.
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Target {
    pub kind: String,
    pub id: String,
    pub version: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Change {
    pub target: Target,
    pub operation: String,
    pub scope: String,
    pub payload: Value,
}

/// Delivery of an exact decision. The issuer verifies every field against its own state.
pub const EXECUTION_DOMAIN_TARGET_KIND: &str = "execution_domain";
pub const EXECUTION_DOMAIN_TARGET_ID: &str = "executor";
pub const ACTIVATE_INSTANCE_OPERATION: &str = "activate_instance";

/// Durable identity and monotonic generation of the effective execution instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionInstance {
    pub identity: String,
    pub version: String,
    pub generation: u64,
}

/// Exact switch plan carried by an approved change decision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionActivation {
    pub identity: String,
    pub version: String,
    pub expected_generation: u64,
}

impl ExecutionActivation {
    pub fn change(&self) -> Change {
        Change {
            scope: "execution-domain".into(),
            operation: ACTIVATE_INSTANCE_OPERATION.into(),
            target: Target {
                kind: EXECUTION_DOMAIN_TARGET_KIND.into(),
                id: EXECUTION_DOMAIN_TARGET_ID.into(),
                version: Some(self.expected_generation),
            },
            payload: serde_json::to_value(self).expect("执行实例切换计划可序列化"),
        }
    }

    pub fn parse(change: &Change) -> Result<Self, String> {
        if change.scope != "execution-domain"
            || change.target.kind != EXECUTION_DOMAIN_TARGET_KIND
            || change.target.id != EXECUTION_DOMAIN_TARGET_ID
            || change.operation != ACTIVATE_INSTANCE_OPERATION
        {
            return Err("不是执行实例切换决策".into());
        }
        let activation: Self = serde_json::from_value(change.payload.clone())
            .map_err(|_| "执行实例切换计划无效".to_string())?;
        if activation.identity.is_empty()
            || activation.version.is_empty()
            || change.target.version != Some(activation.expected_generation)
        {
            return Err("执行实例切换计划无效".into());
        }
        Ok(activation)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Authorization {
    pub id: String,
    pub token: [u8; 32],
    pub change: Change,
    pub acceptance: Value,
    pub expires_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_instance: Option<ExecutionInstance>,
}

impl Authorization {
    pub fn decision_id(&self) -> &str {
        &self.id
    }
}

/// Only the successful consumer receives the separate credential for reporting the outcome.
#[derive(Serialize, Deserialize)]
pub struct Receipt {
    pub id: String,
    pub token: [u8; 32],
}

#[derive(Serialize, Deserialize)]
pub struct ExecutionReport {
    pub receipt: Receipt,
    pub result: Result<(), String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Principal {
    pub kind: String,
    pub id: String,
}

impl Principal {
    pub fn new(kind: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            id: id.into(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct References {
    pub evidence_ids: Vec<String>,
    pub run_id: Option<String>,
    pub operation_id: Option<String>,
    pub call_id: Option<String>,
}

/// A proposal is submitted by an authenticated principal for policy evaluation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Proposal {
    pub proposer: Principal,
    pub change: Change,
    pub references: References,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Evaluation {
    pub approved: bool,
    pub reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
    Denied,
    Ready,
    Consumed,
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecisionRecord {
    pub id: String,
    pub proposal: Proposal,
    pub decider: Principal,
    pub policy_version: String,
    pub evaluation: Evaluation,
    #[serde(default)]
    pub acceptance: Value,
    pub decided_at_ms: u64,
    pub expires_at_ms: Option<u64>,
    pub status: Status,
    pub execution_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_instance: Option<ExecutionInstance>,
}

#[derive(Serialize, Deserialize)]
pub struct Decision {
    pub record: DecisionRecord,
    pub authorization: Option<Authorization>,
}

/// A successful consume means the exact change was durably claimed once.
/// A transport adapter must authenticate the service and protect both bearer credentials.
pub trait DecisionPort {
    fn consume(&self, grant: &Authorization, actual: &Change) -> Result<Receipt, String>;
    fn report(&self, report: ExecutionReport) -> Result<(), String>;

    /// Consume from an authenticated independent execution session. Bound grants
    /// are only admitted through this entry and only while admission is open.
    fn consume_for_instance(
        &self,
        grant: &Authorization,
        actual: &Change,
    ) -> Result<Receipt, String> {
        self.consume(grant, actual)
    }

    /// Reconfirm the instance bound to a grant is still effective before applying it.
    /// Ports without instance records keep the legacy unbound behavior.
    fn confirm_execution_instance(
        &self,
        _expected: Option<&ExecutionInstance>,
    ) -> Result<(), String> {
        Ok(())
    }
}

/// Proposal submission, read-only queries, consumption and reporting.
/// Implementations either hold the decision authority in-process or authenticate to an adapter.
pub trait DecisionService: DecisionPort + Send + Sync {
    fn decide(&self, proposal: Proposal) -> Result<Decision, String>;
    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String>;
    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String>;

    /// Current durable effective execution instance, if this service uses instance isolation.
    fn execution_instance(&self) -> Result<Option<ExecutionInstance>, String> {
        Ok(None)
    }

    /// Atomically apply one approved switch decision and advance the persistent generation.
    fn activate_execution_instance(
        &self,
        _grant: &Authorization,
    ) -> Result<ExecutionInstance, String> {
        Err("决策服务不支持执行实例激活".into())
    }

    /// Durably pause or resume new consumption by independent execution sessions.
    fn pause_execution_admission(&self) -> Result<(), String> {
        Err("决策服务不支持执行准入暂停".into())
    }

    fn resume_execution_admission(&self) -> Result<(), String> {
        Err("决策服务不支持执行准入恢复".into())
    }

    /// Pause admission bound to one approved handover grant and its current generation.
    fn pause_execution_admission_for(&self, _grant: &Authorization) -> Result<(), String> {
        Err("决策服务不支持绑定执行准入暂停".into())
    }

    /// Resume only the admission pause bound to this approved handover grant.
    fn resume_execution_admission_for(&self, _grant: &Authorization) -> Result<(), String> {
        Err("决策服务不支持绑定执行准入恢复".into())
    }

    fn execution_admission_paused(&self) -> Result<bool, String> {
        Ok(false)
    }

    /// Whether a consumed change bound to the effective instance has not reached a terminal result.
    fn execution_in_flight(&self) -> Result<bool, String> {
        Ok(false)
    }

    /// Programmatically screen and accept a unified growth application. Acceptance
    /// only means pending asynchronous review; it never approves a change.
    fn submit_growth_application(
        &self,
        _application: GrowthApplication,
    ) -> Result<ApplicationReceipt, String> {
        Err("决策服务不支持成长申请".into())
    }

    /// Raw JSON submission entry used by hosts that forward an untrusted document.
    fn submit_growth_application_document(
        &self,
        _document: Value,
    ) -> Result<ApplicationReceipt, String> {
        Err("决策服务不支持成长申请".into())
    }

    fn get_growth_application(&self, _id: &str) -> Result<Option<GrowthApplicationRecord>, String> {
        Err("决策服务不支持成长申请".into())
    }

    fn growth_applications(&self, _limit: usize) -> Result<Vec<GrowthApplicationRecord>, String> {
        Err("决策服务不支持成长申请".into())
    }

    fn growth_candidates(&self, _limit: usize) -> Result<Vec<GrowthCandidate>, String> {
        Err("决策服务不支持成长申请".into())
    }

    /// Run policy review for one pending application and record the decision,
    /// approval grant and pending feedback atomically at the service boundary.
    fn review_growth_application(&self, _application_id: &str) -> Result<Decision, String> {
        Err("决策服务不支持成长申请评审".into())
    }

    fn review_next_growth_application(&self) -> Result<Option<Decision>, String> {
        Err("决策服务不支持成长申请评审".into())
    }

    fn review_pending_growth_applications(&self, _limit: usize) -> Result<Vec<Decision>, String> {
        Err("决策服务不支持成长申请评审".into())
    }

    fn growth_feedback(&self, _limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        Err("决策服务不支持成长反馈".into())
    }

    fn pending_growth_feedback(&self, _limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        Err("决策服务不支持成长反馈".into())
    }

    /// Attempt delivery of pending feedback through the configured adapter. Feedback
    /// stays pending when no active session is attached; this never wakes a model.
    fn deliver_pending_growth_feedback(&self) -> Result<Vec<GrowthFeedback>, String> {
        Err("决策服务不支持成长反馈".into())
    }

    /// Acknowledge that one pending feedback was handed to an active session's
    /// existing message path. The durable store claims Pending -> Delivered once.
    fn mark_growth_feedback_delivered(&self, _id: &str) -> Result<bool, String> {
        Err("决策服务不支持成长反馈".into())
    }

    /// In-memory approval grant for an approved candidate, usable only through the
    /// existing execution boundary and subject to its version/instance checks.
    fn growth_application_grant(
        &self,
        _application_id: &str,
    ) -> Result<Option<Authorization>, String> {
        Err("决策服务不支持成长申请".into())
    }
}

/// Actual application and the terminal write can succeed or fail independently.
#[derive(Debug)]
pub struct Execution {
    pub result: Result<(), String>,
    pub record_error: Option<String>,
}

/// Version of the stable common growth-application contract. Target-specific
/// objects belong in `GrowthApplication::extension` and are validated by a
/// registered target contract.
pub const GROWTH_APPLICATION_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrowthDependency {
    pub kind: String,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrowthPermission {
    pub resource: String,
    pub action: String,
}

impl GrowthPermission {
    pub fn new(resource: impl Into<String>, action: impl Into<String>) -> Self {
        Self {
            resource: resource.into(),
            action: action.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApplicationRelationKind {
    Correction,
    Appeal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApplicationRelation {
    pub application_id: String,
    pub kind: ApplicationRelationKind,
}

/// Unified growth application. The change, references and proposer reuse the
/// existing decision contracts; the remaining fields carry the common
/// application information plus an object extension for the growth target.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrowthApplication {
    pub schema_version: u32,
    pub applicant: Principal,
    pub goal: String,
    pub change: Change,
    pub implementation_version: String,
    pub references: References,
    pub dependencies: Vec<GrowthDependency>,
    pub permissions: Vec<GrowthPermission>,
    pub acceptance: Value,
    pub extension: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relation: Option<ApplicationRelation>,
}

impl GrowthApplication {
    pub fn proposal(&self) -> Proposal {
        Proposal {
            proposer: self.applicant.clone(),
            change: self.change.clone(),
            references: self.references.clone(),
        }
    }
}

/// Common fields of an application before a trusted target adapter snapshots
/// the current `Change` (scope, target generation and payload).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrowthApplicationFields {
    pub applicant: Principal,
    pub goal: String,
    pub implementation_version: String,
    pub references: References,
    pub dependencies: Vec<GrowthDependency>,
    pub permissions: Vec<GrowthPermission>,
    pub acceptance: Value,
    pub extension: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relation: Option<ApplicationRelation>,
}

impl GrowthApplicationFields {
    pub fn into_application(self, change: Change) -> GrowthApplication {
        GrowthApplication {
            schema_version: GROWTH_APPLICATION_SCHEMA_VERSION,
            applicant: self.applicant,
            goal: self.goal,
            change,
            implementation_version: self.implementation_version,
            references: self.references,
            dependencies: self.dependencies,
            permissions: self.permissions,
            acceptance: self.acceptance,
            extension: self.extension,
            session_id: self.session_id,
            relation: self.relation,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScreeningIssueCode {
    MissingField,
    InvalidContract,
    PermissionNotRequestable,
    InvalidRelation,
    UnsupportedSchema,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScreeningIssue {
    pub code: ScreeningIssueCode,
    pub field: String,
    pub message: String,
}

impl ScreeningIssue {
    pub fn new(
        code: ScreeningIssueCode,
        field: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code,
            field: field.into(),
            message: message.into(),
        }
    }

    pub fn missing(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(ScreeningIssueCode::MissingField, field, message)
    }

    pub fn invalid_contract(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(ScreeningIssueCode::InvalidContract, field, message)
    }

    pub fn permission_not_requestable(
        field: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::new(ScreeningIssueCode::PermissionNotRequestable, field, message)
    }

    pub fn invalid_relation(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(ScreeningIssueCode::InvalidRelation, field, message)
    }

    pub fn unsupported_schema(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(ScreeningIssueCode::UnsupportedSchema, field, message)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApplicationStatus {
    ScreeningRejected,
    PendingReview,
    Rejected,
    Approved,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplicationReceipt {
    pub application_id: String,
    pub status: ApplicationStatus,
    pub screening_issues: Vec<ScreeningIssue>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewResult {
    pub approved: bool,
    pub decision_id: String,
    pub reason: String,
    pub evidence_ids: Vec<String>,
    pub decided_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GrowthApplicationRecord {
    pub id: String,
    pub status: ApplicationStatus,
    /// Present when the submitted document matched the common contract.
    pub application: Option<GrowthApplication>,
    /// Original submitted JSON document, retained for audit and correction.
    pub document: Value,
    pub screening_issues: Vec<ScreeningIssue>,
    pub review: Option<ReviewResult>,
    pub decision_id: Option<String>,
    pub submitted_at_ms: u64,
    pub decided_at_ms: Option<u64>,
}

impl GrowthApplicationRecord {
    /// Candidates are discovered from accepted applications; screening failures
    /// never become loadable candidates.
    pub fn candidate(&self) -> Option<GrowthCandidate> {
        let application = self.application.as_ref()?;
        if self.status == ApplicationStatus::ScreeningRejected {
            return None;
        }
        Some(GrowthCandidate {
            id: self.id.clone(),
            application_id: self.id.clone(),
            status: self.status,
            application: application.clone(),
            review: self.review.clone(),
            decision_id: self.decision_id.clone(),
            submitted_at_ms: self.submitted_at_ms,
            updated_at_ms: self.decided_at_ms.unwrap_or(self.submitted_at_ms),
        })
    }
}

/// Discoverable, persisted candidate. It is never part of the formal tool
/// catalog or registry until an approved authorization is consumed through the
/// existing execution boundary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GrowthCandidate {
    pub id: String,
    pub application_id: String,
    pub status: ApplicationStatus,
    pub application: GrowthApplication,
    pub review: Option<ReviewResult>,
    pub decision_id: Option<String>,
    pub submitted_at_ms: u64,
    pub updated_at_ms: u64,
}

impl GrowthCandidate {
    pub fn implementation(&self) -> &Value {
        &self.application.change.payload
    }

    pub fn implementation_version(&self) -> &str {
        &self.application.implementation_version
    }

    pub fn rejection(&self) -> Option<&ReviewResult> {
        self.review.as_ref().filter(|review| !review.approved)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GrowthFeedbackStatus {
    Pending,
    Delivered,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrowthFeedback {
    pub id: String,
    pub application_id: String,
    pub session_id: Option<String>,
    pub decision_id: String,
    pub approved: bool,
    pub reason: String,
    pub evidence_ids: Vec<String>,
    pub status: GrowthFeedbackStatus,
    pub created_at_ms: u64,
    pub delivered_at_ms: Option<u64>,
}

impl GrowthFeedback {
    /// Fixed, credential-free feedback text for an existing message/steer path.
    pub fn message(&self) -> String {
        if self.approved {
            format!(
                "成长申请 {} 已获批准（决策 {}）：{}。候选已获准，但仍须在当前版本与现场核验通过后加载。",
                self.application_id, self.decision_id, self.reason
            )
        } else {
            format!(
                "成长申请 {} 被退回（决策 {}）：{}。候选与退回证据仍可发现，可基于原实现重新提交或申诉。",
                self.application_id, self.decision_id, self.reason
            )
        }
    }
}

pub(crate) fn millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
