//! Optional, domain-independent dispatch of authorized changes.
#[cfg(feature = "execution-ipc")]
pub mod handover;
#[cfg(feature = "execution-ipc")]
pub mod ipc;

use crate::authority_contracts::{
    millis, Authorization, Change, DecisionPort, Execution, ExecutionReport, Target,
};
use serde_json::Value;
use std::sync::Arc;

/// Identifiers and fixed diagnostics only. Never pass grants, receipts, payloads,
/// or untrusted adapter error strings to an observer.
pub struct ExecutionFact<'a> {
    pub decision_id: &'a str,
    pub target: &'a Target,
    pub operation: &'a str,
    pub stage: &'static str,
    pub status: &'static str,
    pub error: Option<&'static str>,
}

pub trait ExecutionObserver: Send + Sync {
    fn record(&self, fact: ExecutionFact<'_>) -> Result<(), String>;
}

/// Trusted application adapter. Routing and inspection must be side-effect free.
/// Apply only the supplied change, reject unsupported conditions before mutation,
/// and return success only once the approved effect has actually occurred.
pub trait Capability {
    fn supports(&self, change: &Change) -> bool;
    fn current(&self, change: &Change) -> Result<Change, String>;
    fn apply(&self, change: &Change, acceptance: &Value) -> Result<(), String>;

    /// Host execution limit for this capability, if it needs longer IPC waits.
    #[cfg(feature = "execution-ipc")]
    fn apply_budget(&self) -> Option<std::time::Duration> {
        None
    }
}

pub struct ExecutionAuthority<'a> {
    decisions: &'a dyn DecisionPort,
    observer: Option<Arc<dyn ExecutionObserver>>,
}

impl<'a> ExecutionAuthority<'a> {
    pub fn new(decisions: &'a dyn DecisionPort) -> Self {
        Self {
            decisions,
            observer: None,
        }
    }

    pub fn with_observer(mut self, observer: Arc<dyn ExecutionObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    fn emit(&self, grant: &Authorization, stage: &'static str, error: Option<&'static str>) {
        if let Some(observer) = &self.observer {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                observer.record(ExecutionFact {
                    decision_id: grant.decision_id(),
                    target: &grant.change.target,
                    operation: &grant.change.operation,
                    stage,
                    status: if error.is_some() { "error" } else { "ok" },
                    error,
                })
            }));
        }
    }

    /// No fallback to a different capability after consumption, even on failure.
    pub fn execute(
        &self,
        grant: &Authorization,
        capabilities: &[&dyn Capability],
    ) -> Result<Execution, String> {
        self.dispatch(grant, capabilities, || true)
    }

    // A disconnected adapter cannot attest that a mutation failed. Do not report
    // a fabricated failure in place of the missing result.
    fn dispatch(
        &self,
        grant: &Authorization,
        capabilities: &[&dyn Capability],
        confirmed: impl FnOnce() -> bool,
    ) -> Result<Execution, String> {
        let reject = |stage, summary| {
            self.emit(grant, stage, Some(summary));
            summary.to_owned()
        };
        let mut matches = capabilities.iter().filter(|c| c.supports(&grant.change));
        let capability = matches
            .next()
            .ok_or_else(|| reject("select", "缺少匹配的执行能力"))?;
        if matches.next().is_some() {
            return Err(reject("select", "执行能力匹配不唯一"));
        }
        let actual = capability
            .current(&grant.change)
            .inspect_err(|_| self.emit(grant, "inspect", Some("读取执行现场失败")))?;
        if actual != grant.change {
            return Err(reject("inspect", "执行目标、版本、范围或内容与授权不匹配"));
        }
        let receipt = self
            .decisions
            .consume(grant, &actual)
            .inspect_err(|_| self.emit(grant, "consume", Some("授权消费失败")))?;
        if receipt.id != grant.id {
            return Err(reject("receipt", "消费回执与决策不匹配"));
        }
        let result = if millis() >= grant.expires_at_ms {
            Err(reject("delivery", "授权在交付期间过期，未执行变更"))
        } else if self
            .decisions
            .confirm_execution_instance(grant.execution_instance.as_ref())
            .is_err()
        {
            Err(reject("delivery", "执行实例已失效，未实施变更"))
        } else {
            let result = capability.apply(&actual, &grant.acceptance);
            if !confirmed() {
                return Err(reject("unknown", "执行结果未确认，禁止重放"));
            }
            self.emit(
                grant,
                "apply",
                result.is_err().then_some("执行能力实施变更失败"),
            );
            result
        };
        let record_error = self
            .decisions
            .report(ExecutionReport {
                receipt,
                result: result.clone(),
            })
            .inspect_err(|_| self.emit(grant, "report", Some("执行结果回报失败")))
            .err();
        Ok(Execution {
            result,
            record_error,
        })
    }
}

// Optional adapter to the existing fact sink. Dispatch never depends on this feature.
#[cfg(feature = "observability")]
impl ExecutionObserver for crate::observability::AgentObservation {
    fn record(&self, fact: ExecutionFact<'_>) -> Result<(), String> {
        use crate::observability::{ErrorDetail, FactEvent};

        let mut event = FactEvent::new(format!("execution.{}", fact.stage), fact.status)
            .operation(fact.decision_id)
            .data("decision_id", fact.decision_id)
            .data("stage", fact.stage)
            .data("action", fact.operation)
            .data("target_kind", fact.target.kind.as_str())
            .data("target", fact.target.id.as_str())
            .data("version", fact.target.version);
        event.error = fact.error.map(ErrorDetail::message);
        let (turn, step) = self.active_position();
        self.emit("execution", event, turn, step);
        Ok(())
    }
}
