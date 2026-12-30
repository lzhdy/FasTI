//! Optional decision API. Host adapters supply authenticated identities and current state.

mod store;
pub use store::SqliteDecisionStore;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct References {
    pub evidence_ids: Vec<String>,
    pub run_id: Option<String>,
    pub operation_id: Option<String>,
    pub call_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Proposal {
    pub proposer: Principal,
    pub change: Change,
    pub references: References,
}

/// A host scheduler or observation consumer can produce the same proposals as an immediate caller.
pub trait ProposalSource {
    fn next_proposal(&mut self) -> Result<Option<Proposal>, String>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Evaluation {
    pub approved: bool,
    pub reason: String,
}

pub trait Policy: Send + Sync {
    fn decider(&self) -> Principal;
    fn version(&self) -> &str;
    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String>;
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
    pub decided_at_ms: u64,
    pub expires_at_ms: Option<u64>,
    pub status: Status,
    pub execution_error: Option<String>,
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
}

pub struct Authorization {
    id: String,
    issuer: Arc<()>,
    deadline: Instant,
}

impl Authorization {
    pub fn decision_id(&self) -> &str {
        &self.id
    }
}

pub struct Decision {
    pub record: DecisionRecord,
    pub authorization: Option<Authorization>,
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

/// The operation result is independent of the terminal decision write.
#[derive(Debug)]
pub struct Execution<T> {
    pub result: Result<T, String>,
    pub record_error: Option<String>,
}

pub struct Authority {
    store: Box<dyn DecisionStore>,
    policy: Box<dyn Policy>,
    observer: Option<Arc<dyn DecisionObserver>>,
    issuer: Arc<()>,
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
            issuer: Arc::new(()),
            ttl,
            paused: AtomicBool::new(false),
        }
    }

    pub fn with_observer(mut self, observer: Arc<dyn DecisionObserver>) -> Self {
        self.observer = Some(observer);
        self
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
        // Scope and policy administration is an out-of-band host operation. A submitted
        // proposal can never change this authority's policy or enlarge its own grant.
        let evaluation = if proposal.change.target.kind == "decision_authority" {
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
            decided_at_ms: now,
            execution_error: None,
        };
        self.durable(self.store.insert(&record))?;
        let authorization = record.evaluation.approved.then(|| Authorization {
            id: id.into(),
            issuer: self.issuer.clone(),
            deadline,
        });
        Ok(Decision {
            record,
            authorization,
        })
    }

    /// The trusted adapter supplies the exact operation and the current target revision.
    /// The callback runs only after durable consumption. A crash can lose an operation,
    /// but the consumed grant is never run again. An outer error means the execution
    /// boundary was not crossed. Terminal write errors pause new growth and are reported
    /// separately from the actual operation result.
    pub fn execute<T>(
        &self,
        authorization: &Authorization,
        actual: &Change,
        apply: impl FnOnce() -> Result<T, String>,
    ) -> Result<Execution<T>, String> {
        self.check_available()?;
        if !Arc::ptr_eq(&authorization.issuer, &self.issuer) {
            return Err("授权不属于当前决策实例".into());
        }
        let id = authorization.decision_id();
        let record = self.get(id)?.ok_or("找不到授权的决策记录")?;
        let verify = || {
            if record.status != Status::Ready || !record.evaluation.approved {
                return Err("授权已消费或未获准".into());
            }
            if Instant::now() >= authorization.deadline {
                return Err("授权已过期".into());
            }
            if &record.proposal.change != actual {
                return Err("执行目标、版本、范围或内容与授权不匹配".into());
            }
            if !self.durable(
                self.store
                    .transition(id, Status::Ready, Status::Consumed, None),
            )? {
                return Err("授权已消费".into());
            }
            Ok(())
        };
        if let Err(error) = verify() {
            self.emit(id, &record.proposal, "execution", "rejected");
            return Err(error);
        }

        // The durable write can wait for the database lock. A grant that expired
        // during that wait stays consumed but cannot start the requested change.
        let result = if Instant::now() >= authorization.deadline {
            Err("授权在消费期间过期，未执行变更".into())
        } else {
            self.check_available().and_then(|()| apply())
        };
        self.emit(
            id,
            &record.proposal,
            "execution",
            if result.is_ok() { "ok" } else { "error" },
        );
        let status = if result.is_ok() {
            Status::Succeeded
        } else {
            Status::Failed
        };
        let recorded = self.store.transition(
            id,
            Status::Consumed,
            status,
            result.as_ref().err().map(String::as_str),
        );
        let record_error = match recorded {
            Ok(true) => None,
            Ok(false) => Some("未写入终态，消费记录不匹配".to_owned()),
            Err(error) => Some(error),
        };
        if record_error.is_some() {
            self.paused.store(true, Ordering::Release);
            self.emit(id, &record.proposal, "recording", "error");
        }
        Ok(Execution {
            result,
            record_error,
        })
    }
}

fn millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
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
