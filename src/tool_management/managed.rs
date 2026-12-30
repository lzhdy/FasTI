use std::{collections::BTreeMap, sync::Arc};

use serde_json::Value;

use crate::decision_authority::{
    self, Authority, Authorization, Change, Execution, Principal, Proposal, References, Target,
};

use super::{ToolCatalog, ToolDefinition, CREATE, UPDATE};

/// Tool-specific adapter. The decision API itself accepts open operation and target names.
pub enum ToolChange {
    Create(ToolDefinition),
    Update(ToolDefinition),
    Pin(String),
    Unpin(String),
    Unload(String),
}

#[derive(Clone)]
pub(super) struct Gate {
    authority: Option<Arc<Authority>>,
    scope: String,
    versions: BTreeMap<String, u64>,
    pub(super) sealed: bool,
}

impl Gate {
    pub(super) fn new(authority: Option<Arc<Authority>>) -> Self {
        Self {
            authority,
            scope: decision_authority::new_id("tool-session"),
            versions: BTreeMap::new(),
            sealed: false,
        }
    }

    pub(super) fn restored(&mut self, names: &[String]) {
        self.versions
            .extend(names.iter().cloned().map(|name| (name, 1)));
    }

    pub(super) fn change(&self, name: &str, operation: &str, payload: Value) -> Change {
        Change {
            scope: self.scope.clone(),
            operation: operation.into(),
            target: Target {
                kind: "tool".into(),
                id: name.into(),
                version: self.versions.get(name).copied(),
            },
            payload,
        }
    }

    fn authority(&self) -> Result<&Authority, String> {
        self.authority
            .as_deref()
            .ok_or_else(|| "决策权不可用，工具变更已暂停".into())
    }

    pub(super) fn authorize(
        &self,
        change: Change,
        proposer: Principal,
        call_id: Option<String>,
    ) -> Result<Authorization, String> {
        let decision = self.authority()?.decide(Proposal {
            proposer,
            change,
            references: References {
                call_id,
                ..References::default()
            },
        })?;
        decision.authorization.ok_or_else(|| {
            format!(
                "决策 {} 拒绝工具变更：{}",
                decision.record.id, decision.record.evaluation.reason
            )
        })
    }

    pub(super) fn execute<T>(
        &self,
        catalog: &ToolCatalog,
        authorization: &Authorization,
        actual: Change,
        apply: impl FnOnce() -> Result<T, String>,
    ) -> Result<Execution<T>, String> {
        let name = actual.target.id.clone();
        let version = actual
            .target
            .version
            .unwrap_or(0)
            .checked_add(1)
            .ok_or("工具代数已耗尽")?;
        self.authority()?.execute(authorization, &actual, || {
            let result = apply()?;
            // Advance only after the catalog or its configured storage actually changed.
            catalog
                .state
                .borrow_mut()
                .gate
                .as_mut()
                .expect("managed catalog")
                .versions
                .insert(name, version);
            Ok(result)
        })
    }
}

impl ToolCatalog {
    pub fn is_managed(&self) -> bool {
        self.state.borrow().gate.is_some()
    }

    pub(super) fn gate(&self) -> Option<Gate> {
        self.state.borrow().gate.clone()
    }

    /// `proposer` comes from the trusted host, never from a model's tool arguments.
    pub fn request_change(&self, request: ToolChange, proposer: Principal) -> Result<bool, String> {
        let approved = self
            .gate()
            .map(|gate| {
                let authorization =
                    gate.authorize(self.intent(&request, &gate)?, proposer, None)?;
                // Re-read execution state after the decision, at the point of mutation.
                let current = self.gate().ok_or("受管理目录配置缺失")?;
                let actual = self.intent(&request, &current)?;
                Ok::<_, String>((current, authorization, actual))
            })
            .transpose()?;
        let apply = || match request {
            ToolChange::Create(def) => self.edit(CREATE, def).map(|()| true),
            ToolChange::Update(def) => self.edit(UPDATE, def).map(|()| true),
            ToolChange::Pin(name) => self.pin_inner(&name).map(|()| true),
            ToolChange::Unpin(name) => {
                if self
                    .get(&name)
                    .is_none_or(|info| info.pinned_definition.is_none())
                {
                    return Err(format!("找不到已固化的工具 {name}"));
                }
                self.unpin_inner(&name).and_then(|ok| {
                    ok.then_some(true)
                        .ok_or_else(|| format!("工具存储未移除 {name}"))
                })
            }
            ToolChange::Unload(name) => self
                .unload_inner(&name)
                .then_some(true)
                .ok_or_else(|| format!("找不到可卸载的工具 {name}")),
        };
        match approved {
            Some((gate, authorization, actual)) => {
                gate.execute(self, &authorization, actual, apply)?.result
            }
            None => apply(),
        }
    }

    fn intent(&self, request: &ToolChange, gate: &Gate) -> Result<Change, String> {
        let (operation, name, payload) = match request {
            ToolChange::Create(def) => (CREATE, def.name.clone(), definition_payload(def)?),
            ToolChange::Update(def) => (UPDATE, def.name.clone(), definition_payload(def)?),
            ToolChange::Pin(name) => (
                "pin",
                name.clone(),
                self.definition(name)
                    .as_ref()
                    .map(definition_payload)
                    .transpose()?
                    .unwrap_or(Value::Null),
            ),
            ToolChange::Unpin(name) => (
                "unpin",
                name.clone(),
                self.get(name)
                    .and_then(|info| info.pinned_definition)
                    .as_ref()
                    .map(definition_payload)
                    .transpose()?
                    .unwrap_or(Value::Null),
            ),
            ToolChange::Unload(name) => ("unload", name.clone(), Value::Null),
        };
        Ok(gate.change(&name, operation, payload))
    }
}

pub(super) fn definition_payload(definition: &ToolDefinition) -> Result<Value, String> {
    serde_json::to_value(definition).map_err(|e| e.to_string())
}

pub(super) fn direct_caller() -> Principal {
    Principal::new("system", "tool_catalog")
}
