use std::{collections::BTreeMap, sync::Arc};

use serde_json::Value;

use crate::authority_contracts::{
    Authorization, Change, DecisionService, Execution, Principal, Proposal, References, Target,
};
use crate::decision_authority::new_id;

#[cfg(feature = "execution-authority")]
use crate::execution_authority::{Capability, ExecutionAuthority, ExecutionObserver};

#[cfg(feature = "execution-ipc")]
use crate::execution_authority::ipc::{CapabilityRegistry, ExecutionClient, ExecutionEntry};

use super::{ToolCatalog, ToolDefinition, CREATE, UPDATE};

/// Tool-specific adapter. The decision API itself accepts open operation and target names.
pub enum ToolChange {
    Create(ToolDefinition),
    Update(ToolDefinition),
    Pin(String),
    Unpin(String),
    Unload(String),
}

type DecisionReferences = Arc<dyn Fn(Option<&str>) -> References + Send + Sync>;

#[derive(Clone)]
pub(super) struct Gate {
    authority: Option<Arc<dyn DecisionService>>,
    references: Option<DecisionReferences>,
    #[cfg(feature = "execution-authority")]
    observer: Option<Arc<dyn ExecutionObserver>>,
    #[cfg(feature = "execution-authority")]
    pub(super) trial_observer: Option<Arc<dyn super::TrialObserver>>,
    #[cfg(feature = "execution-ipc")]
    worker: Option<Arc<dyn ExecutionEntry>>,
    scope: String,
    versions: BTreeMap<String, u64>,
    pub(super) sealed: bool,
    pub(super) growth_applicant: Principal,
    pub(super) growth_session_id: Option<String>,
}

impl Gate {
    pub(super) fn new(authority: Option<Arc<dyn DecisionService>>) -> Self {
        Self {
            authority,
            references: None,
            #[cfg(feature = "execution-authority")]
            observer: None,
            #[cfg(feature = "execution-authority")]
            trial_observer: None,
            #[cfg(feature = "execution-ipc")]
            worker: None,
            scope: new_id("tool-session"),
            versions: BTreeMap::new(),
            sealed: false,
            growth_applicant: Principal::new("model", "agent-model"),
            growth_session_id: None,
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

    pub(super) fn authority(&self) -> Result<&dyn DecisionService, String> {
        self.authority
            .as_deref()
            .ok_or_else(|| "决策权不可用，工具变更已暂停".into())
    }

    pub(super) fn authority_arc(&self) -> Result<Arc<dyn DecisionService>, String> {
        self.authority
            .clone()
            .ok_or_else(|| "决策权不可用，工具变更已暂停".into())
    }

    pub(super) fn references(&self, call_id: Option<&str>) -> References {
        let mut references = self
            .references
            .as_ref()
            .map_or_else(References::default, |source| {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| source(call_id)))
                    .unwrap_or_default()
            });
        references.call_id = call_id.map(str::to_owned);
        references
    }

    pub(super) fn authorize(
        &self,
        change: Change,
        proposer: Principal,
        call_id: Option<String>,
    ) -> Result<Authorization, String> {
        if !cfg!(feature = "execution-authority") {
            return Err("执行权未启用，工具变更已暂停".into());
        }
        #[cfg(feature = "execution-ipc")]
        if self
            .worker
            .as_ref()
            .is_some_and(|client| client.is_paused())
        {
            return Err("执行服务异常，相关成长已暂停".into());
        }
        let references = self.references(call_id.as_deref());
        let decision = self.authority()?.decide(Proposal {
            proposer,
            change,
            references,
        })?;
        decision.authorization.ok_or_else(|| {
            format!(
                "决策 {} 拒绝工具变更：{}",
                decision.record.id, decision.record.evaluation.reason
            )
        })
    }
}

#[cfg(feature = "execution-authority")]
struct ToolCapability<'a> {
    catalog: &'a ToolCatalog,
    request: ToolChange,
}

#[cfg(feature = "execution-authority")]
impl Capability for ToolCapability<'_> {
    fn supports(&self, change: &Change) -> bool {
        change.target.kind == "tool"
            && matches!(
                change.operation.as_str(),
                CREATE | UPDATE | "pin" | "unpin" | "unload"
            )
    }

    fn current(&self, _: &Change) -> Result<Change, String> {
        let gate = self.catalog.gate().ok_or("受管理目录配置缺失")?;
        self.catalog.intent(&self.request, &gate)
    }

    fn apply(&self, actual: &Change, acceptance: &Value) -> Result<(), String> {
        // Recheck at the mutation boundary even if consumption involved a round trip.
        if &self.current(actual)? != actual {
            return Err("消费期间工具状态已变化".into());
        }
        let version = actual
            .target
            .version
            .unwrap_or(0)
            .checked_add(1)
            .ok_or("工具代数已耗尽")?;
        if acceptance != &serde_json::json!({"status":"applied"})
            && acceptance != &serde_json::json!({"generation":version})
        {
            return Err("不支持或无法满足工具验收条件".into());
        }
        let name = &actual.target.id;
        match &self.request {
            ToolChange::Create(def) => self.catalog.edit(CREATE, def.clone())?,
            ToolChange::Update(def) => self.catalog.edit(UPDATE, def.clone())?,
            ToolChange::Pin(_) => self.catalog.pin_inner(name)?,
            ToolChange::Unpin(_) => {
                if self
                    .catalog
                    .get(name)
                    .is_none_or(|info| info.pinned_definition.is_none())
                {
                    return Err(format!("找不到已固化的工具 {name}"));
                }
                if !self.catalog.unpin_inner(name)? {
                    return Err(format!("工具存储未移除 {name}"));
                }
            }
            ToolChange::Unload(_) => {
                if !self.catalog.unload_inner(name) {
                    return Err(format!("找不到可卸载的工具 {name}"));
                }
            }
        }
        // Advance only after a successful catalog or storage change.
        self.catalog
            .state
            .borrow_mut()
            .gate
            .as_mut()
            .expect("managed catalog")
            .versions
            .insert(name.clone(), version);
        Ok(())
    }
}

impl ToolCatalog {
    /// Choose isolated dispatch once during trusted assembly. Never fall back
    /// to in-process execution on a network, authentication or worker error.
    #[cfg(feature = "execution-ipc")]
    pub fn set_execution_client(&self, client: Arc<ExecutionClient>) -> Result<(), String> {
        let entry: Arc<dyn ExecutionEntry> = client;
        self.set_execution_entry(entry)
    }

    /// Install the runtime execution entry. The entry may route to a replaceable
    /// execution domain, but once installed this catalog never falls back to
    /// in-process execution.
    #[cfg(feature = "execution-ipc")]
    pub fn set_execution_entry(&self, entry: Arc<dyn ExecutionEntry>) -> Result<(), String> {
        let mut state = self.state.borrow_mut();
        let gate = state.gate.as_mut().ok_or("需要受管理目录")?;
        if gate.sealed || gate.worker.is_some() {
            return Err("仅在初始装配时选择执行服务".into());
        }
        if let Some(observer) = &gate.observer {
            entry.set_observer(observer.clone());
        }
        gate.worker = Some(entry);
        Ok(())
    }

    /// Install the optional fact sink for managed changes, including step-boundary edits.
    #[cfg(feature = "execution-authority")]
    pub fn set_execution_observer(&self, observer: Arc<dyn ExecutionObserver>) {
        if let Some(gate) = &mut self.state.borrow_mut().gate {
            #[cfg(feature = "execution-ipc")]
            if let Some(worker) = &gate.worker {
                worker.set_observer(observer.clone());
            }
            gate.observer = Some(observer);
        }
    }

    /// Attach runtime correlation before taking the first tool registry snapshot.
    pub fn set_decision_references(
        &self,
        source: impl Fn(Option<&str>) -> References + Send + Sync + 'static,
    ) -> Result<(), String> {
        let mut state = self.state.borrow_mut();
        let gate = state.gate.as_mut().ok_or("需要受管理目录")?;
        if gate.sealed {
            return Err("目录已开始运行，无法设置决策关联".into());
        }
        gate.references = Some(Arc::new(source));
        Ok(())
    }

    pub fn is_managed(&self) -> bool {
        self.state.borrow().gate.is_some()
    }

    pub(super) fn gate(&self) -> Option<Gate> {
        self.state.borrow().gate.clone()
    }

    /// `proposer` comes from the trusted host, never from a model's tool arguments.
    pub fn request_change(&self, request: ToolChange, proposer: Principal) -> Result<bool, String> {
        let gate = self.gate().ok_or("需要受管理目录")?;
        let authorization = gate.authorize(self.intent(&request, &gate)?, proposer, None)?;
        self.execute_authorized(request, &authorization)?
            .result
            .map(|()| true)
    }

    /// Snapshot a live definition and the exact scope and generation of its update.
    #[cfg(feature = "execution-ipc")]
    pub fn current_update(&self, name: &str) -> Result<(Change, u64), String> {
        let gate = self.gate().ok_or("需要受管理目录")?;
        let info = self.get(name).ok_or("找不到工具")?;
        let definition = info.definition.ok_or("工具没有已发布定义")?;
        let version = info.version.ok_or("工具没有已发布版本")?;
        Ok((
            self.intent(&ToolChange::Update(definition), &gate)?,
            version,
        ))
    }

    /// Deliver an externally approved update through the existing execution boundary.
    #[cfg(feature = "execution-ipc")]
    pub fn apply_approved_update(&self, grant: &Authorization) -> Result<Execution, String> {
        if grant.change.operation != UPDATE
            || !self.gate().is_some_and(|gate| gate.worker.is_some())
        {
            return Err("外部更新须通过已配置的独立执行入口".into());
        }
        let definition = serde_json::from_value(grant.change.payload.clone())
            .map_err(|_| "获准更新的工具定义无效")?;
        self.execute_authorized(ToolChange::Update(definition), grant)
    }

    /// Dispatch one authorized capability through the installed execution
    /// boundary. IPC, instance binding and observer behavior stay identical
    /// for catalog edits and isolated trials.
    #[cfg(feature = "execution-authority")]
    pub(super) fn execute_capability(
        &self,
        authorization: &Authorization,
        capability_name: &str,
        capability: &dyn crate::execution_authority::Capability,
    ) -> Result<Execution, String> {
        let gate = self.gate().ok_or("受管理目录配置缺失")?;
        Self::execute_capability_with_gate(&gate, authorization, capability_name, capability)
    }

    #[cfg(feature = "execution-authority")]
    pub(super) fn execute_capability_with_gate(
        gate: &Gate,
        authorization: &Authorization,
        capability_name: &str,
        capability: &dyn crate::execution_authority::Capability,
    ) -> Result<Execution, String> {
        #[cfg(not(feature = "execution-ipc"))]
        let _ = capability_name;
        #[cfg(feature = "execution-ipc")]
        if let Some(client) = &gate.worker {
            let mut registry = CapabilityRegistry::default();
            registry.register(capability_name, capability)?;
            return client.execute(authorization, gate.authority()?, &registry);
        }
        match gate.authority()?.execution_instance() {
            Ok(Some(_)) => {
                return Err("绑定执行实例时禁止进程内执行，须通过独立执行进程".into());
            }
            Ok(None) => {}
            Err(error) => {
                return Err(format!("决策服务不可用，变更已暂停：{error}"));
            }
        }
        let decisions: &dyn crate::authority_contracts::DecisionPort = gate.authority()?;
        let mut execution = ExecutionAuthority::new(decisions);
        if let Some(observer) = &gate.observer {
            execution = execution.with_observer(observer.clone());
        }
        execution.execute(authorization, &[capability])
    }

    pub(super) fn execute_authorized(
        &self,
        request: ToolChange,
        authorization: &Authorization,
    ) -> Result<Execution, String> {
        #[cfg(feature = "execution-authority")]
        {
            let capability = ToolCapability {
                catalog: self,
                request,
            };
            self.execute_capability(authorization, "tool_catalog", &capability)
        }
        #[cfg(not(feature = "execution-authority"))]
        {
            let _ = (request, authorization);
            Err("执行权未启用，工具变更已暂停".into())
        }
    }

    pub(super) fn intent(&self, request: &ToolChange, gate: &Gate) -> Result<Change, String> {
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
