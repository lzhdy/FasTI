//! Explicit file-backed allow rules for the standalone decision service.
//! Unmatched proposals are denied; this type is only one replaceable `Policy`.

use std::path::Path;

use serde::Deserialize;
use serde_json::{json, Value};

use super::{Evaluation, Policy, Principal, Proposal};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyFile {
    decider: Principal,
    version: String,
    #[serde(default)]
    rules: Vec<Rule>,
    #[serde(default = "default_deny_reason")]
    deny_reason: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    proposer: Principal,
    target_kind: Option<String>,
    target_id: Option<String>,
    operations: Vec<String>,
    #[serde(default = "default_acceptance")]
    acceptance: Value,
    reason: Option<String>,
}

fn default_acceptance() -> Value {
    json!({"status": "applied"})
}

fn default_deny_reason() -> String {
    "未匹配显式决策规则，已拒绝".into()
}

/// A deliberately small rule language. Target kind/id may be omitted only when
/// the operator intends to allow every target of the selected kind/id scope.
pub struct ConfiguredPolicy {
    config: PolicyFile,
}

impl ConfiguredPolicy {
    pub fn load(path: impl AsRef<Path>) -> Result<Self, String> {
        let text = std::fs::read_to_string(path.as_ref())
            .map_err(|error| format!("读取决策策略失败：{error}"))?;
        let config: PolicyFile =
            serde_json::from_str(&text).map_err(|error| format!("解析决策策略失败：{error}"))?;
        config.validate()?;
        Ok(Self { config })
    }

    fn matching(&self, proposal: &Proposal) -> Option<&Rule> {
        self.config.rules.iter().find(|rule| {
            rule.proposer == proposal.proposer
                && rule
                    .target_kind
                    .as_ref()
                    .is_none_or(|kind| kind == &proposal.change.target.kind)
                && rule
                    .target_id
                    .as_ref()
                    .is_none_or(|id| id == &proposal.change.target.id)
                && rule.operations.contains(&proposal.change.operation)
        })
    }
}

impl PolicyFile {
    fn validate(&self) -> Result<(), String> {
        if self.version.trim().is_empty()
            || self.decider.kind.trim().is_empty()
            || self.decider.id.trim().is_empty()
            || self.deny_reason.trim().is_empty()
        {
            return Err("决策策略的 decider、version 和 deny_reason 不能为空".into());
        }
        for rule in &self.rules {
            if rule.proposer.kind.trim().is_empty()
                || rule.proposer.id.trim().is_empty()
                || rule.operations.is_empty()
                || rule
                    .operations
                    .iter()
                    .any(|operation| operation.trim().is_empty())
                || rule
                    .target_kind
                    .as_ref()
                    .is_some_and(|kind| kind.trim().is_empty())
                || rule
                    .target_id
                    .as_ref()
                    .is_some_and(|id| id.trim().is_empty())
                || !rule.acceptance.is_object()
            {
                return Err("决策策略包含无效规则".into());
            }
        }
        Ok(())
    }
}

impl Policy for ConfiguredPolicy {
    fn decider(&self) -> Principal {
        self.config.decider.clone()
    }

    fn version(&self) -> &str {
        &self.config.version
    }

    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String> {
        Ok(match self.matching(proposal) {
            Some(rule) => Evaluation {
                approved: true,
                reason: rule
                    .reason
                    .clone()
                    .unwrap_or_else(|| "匹配显式决策规则，已批准".into()),
            },
            None => Evaluation {
                approved: false,
                reason: self.config.deny_reason.clone(),
            },
        })
    }

    fn acceptance(&self, proposal: &Proposal) -> Value {
        self.matching(proposal)
            .map(|rule| rule.acceptance.clone())
            .unwrap_or_else(default_acceptance)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decision_authority::{References, Target};
    use serde_json::json;

    fn proposal(proposer: Principal, operation: &str) -> Proposal {
        Proposal {
            proposer,
            change: crate::authority_contracts::Change {
                scope: "session".into(),
                operation: operation.into(),
                target: Target {
                    kind: "tool".into(),
                    id: "scale".into(),
                    version: None,
                },
                payload: json!({}),
            },
            references: References::default(),
        }
    }

    fn policy(rules: Value) -> ConfiguredPolicy {
        let config: PolicyFile = serde_json::from_value(json!({
            "decider": {"kind": "policy", "id": "test"},
            "version": "test-1",
            "rules": rules,
        }))
        .unwrap();
        config.validate().unwrap();
        ConfiguredPolicy { config }
    }

    #[test]
    fn unmatched_proposals_are_denied() {
        let policy = policy(json!([]));
        let proposal = proposal(Principal::new("model", "agent"), "create_tool");
        assert!(!policy.evaluate(&proposal).unwrap().approved);
    }

    #[test]
    fn exact_rule_selects_approval_and_acceptance() {
        let policy = policy(json!([{
            "proposer": {"kind": "model", "id": "agent"},
            "target_kind": "tool",
            "target_id": "scale",
            "operations": ["create_tool"],
            "acceptance": {"generation": 2}
        }]));
        let allowed = proposal(Principal::new("model", "agent"), "create_tool");
        assert!(policy.evaluate(&allowed).unwrap().approved);
        assert_eq!(policy.acceptance(&allowed), json!({"generation": 2}));

        let wrong_operation = proposal(Principal::new("model", "agent"), "update_tool");
        assert!(!policy.evaluate(&wrong_operation).unwrap().approved);
        let wrong_proposer = proposal(Principal::new("model", "other"), "create_tool");
        assert!(!policy.evaluate(&wrong_proposer).unwrap().approved);
    }

    #[test]
    fn invalid_empty_operation_list_is_rejected() {
        let config: PolicyFile = serde_json::from_value(json!({
            "decider": {"kind": "policy", "id": "test"},
            "version": "test-1",
            "rules": [{
                "proposer": {"kind": "model", "id": "agent"},
                "operations": []
            }]
        }))
        .unwrap();
        assert!(config.validate().is_err());
    }
}
