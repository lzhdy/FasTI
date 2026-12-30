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
#[derive(Clone, Serialize, Deserialize)]
pub struct Authorization {
    pub id: String,
    pub token: [u8; 32],
    pub change: Change,
    pub acceptance: Value,
    pub expires_at_ms: u64,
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
}

/// Proposal submission, read-only queries, consumption and reporting.
/// Implementations either hold the decision authority in-process or authenticate to an adapter.
pub trait DecisionService: DecisionPort + Send + Sync {
    fn decide(&self, proposal: Proposal) -> Result<Decision, String>;
    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String>;
    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String>;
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
