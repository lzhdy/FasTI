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
}

/// Actual application and the terminal write can succeed or fail independently.
#[derive(Debug)]
pub struct Execution {
    pub result: Result<(), String>,
    pub record_error: Option<String>,
}

pub(crate) fn millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
