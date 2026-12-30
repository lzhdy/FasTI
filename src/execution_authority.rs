//! Optional, domain-independent dispatch of authorized changes.
use crate::authority_contracts::{
    millis, Authorization, Change, DecisionPort, Execution, ExecutionReport,
};
use serde_json::Value;

/// Trusted application adapter. Routing and inspection must be side-effect free.
/// Apply only the supplied change, reject unsupported conditions before mutation,
/// and return success only once the approved effect has actually occurred.
pub trait Capability {
    fn supports(&self, change: &Change) -> bool;
    fn current(&self, change: &Change) -> Result<Change, String>;
    fn apply(&self, change: &Change, acceptance: &Value) -> Result<(), String>;
}

pub struct ExecutionAuthority<'a> {
    decisions: &'a dyn DecisionPort,
}

impl<'a> ExecutionAuthority<'a> {
    pub fn new(decisions: &'a dyn DecisionPort) -> Self {
        Self { decisions }
    }

    /// No fallback to a different capability after consumption, even on failure.
    pub fn execute(
        &self,
        grant: &Authorization,
        capabilities: &[&dyn Capability],
    ) -> Result<Execution, String> {
        let mut matches = capabilities.iter().filter(|c| c.supports(&grant.change));
        let capability = matches.next().ok_or("缺少匹配的执行能力")?;
        if matches.next().is_some() {
            return Err("执行能力匹配不唯一".into());
        }
        let actual = capability.current(&grant.change)?;
        if actual != grant.change {
            return Err("执行目标、版本、范围或内容与授权不匹配".into());
        }
        let receipt = self.decisions.consume(grant, &actual)?;
        if receipt.id != grant.id {
            return Err("消费回执与决策不匹配".into());
        }
        let result = if millis() >= grant.expires_at_ms {
            Err("授权在交付期间过期，未执行变更".into())
        } else {
            capability.apply(&actual, &grant.acceptance)
        };
        let record_error = self
            .decisions
            .report(ExecutionReport {
                receipt,
                result: result.clone(),
            })
            .err();
        Ok(Execution {
            result,
            record_error,
        })
    }
}
