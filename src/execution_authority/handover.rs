//! Self-replacement of the independently executing worker process.
//!
//! The active execution instance (V1) drives an approved handover while the
//! runtime keeps ownership of tools, capabilities and decision connectivity.
//! No resident host process and no second local execution authority are
//! introduced: the decision service remains the single durable source of the
//! effective instance generation, and the execution entry never falls back to
//! in-process execution.

use super::ipc::{CapabilityRegistry, ExecutionClient, ExecutionEntry};
use super::{Capability, ExecutionObserver};
use crate::authority_contracts::{
    Authorization, Change, DecisionService, Execution, ExecutionActivation, ExecutionInstance,
    Principal, Proposal, References, Status,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

pub const TARGET_KIND: &str = crate::authority_contracts::EXECUTION_DOMAIN_TARGET_KIND;
pub const TARGET_ID: &str = crate::authority_contracts::EXECUTION_DOMAIN_TARGET_ID;

/// Approved handover plan. Its payload is also a valid `ExecutionActivation`
/// for the decision authority's atomic activation entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoverPlan {
    pub identity: String,
    pub version: String,
    pub expected_generation: u64,
    pub from_version: String,
    pub rollback_scope: Vec<String>,
}

impl HandoverPlan {
    pub fn change(&self) -> Change {
        let activation = ExecutionActivation {
            identity: self.identity.clone(),
            version: self.version.clone(),
            expected_generation: self.expected_generation,
        };
        let mut change = activation.change();
        change.payload = serde_json::to_value(self).expect("交接计划可序列化");
        change
    }

    pub fn parse(change: &Change) -> Result<Self, String> {
        ExecutionActivation::parse(change)?;
        let plan: Self = serde_json::from_value(change.payload.clone())
            .map_err(|_| "交接计划无效".to_string())?;
        if plan.identity.is_empty()
            || plan.version.is_empty()
            || plan.from_version.is_empty()
            || plan.expected_generation == 0
            || plan.version == plan.from_version
            || plan.rollback_scope.iter().any(String::is_empty)
        {
            return Err("交接计划无效".into());
        }
        Ok(plan)
    }
}

/// Approved rollback plan within the scope recorded by the handover decision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollbackPlan {
    pub identity: String,
    pub version: String,
    pub expected_generation: u64,
    pub from_version: String,
    pub handover_decision_id: String,
}

impl RollbackPlan {
    pub fn change(&self) -> Change {
        let activation = ExecutionActivation {
            identity: self.identity.clone(),
            version: self.version.clone(),
            expected_generation: self.expected_generation,
        };
        let mut change = activation.change();
        change.payload = serde_json::to_value(self).expect("回滚计划可序列化");
        change
    }

    pub fn parse(change: &Change) -> Result<Self, String> {
        ExecutionActivation::parse(change)?;
        let plan: Self = serde_json::from_value(change.payload.clone())
            .map_err(|_| "回滚计划无效".to_string())?;
        if plan.identity.is_empty()
            || plan.version.is_empty()
            || plan.from_version.is_empty()
            || plan.handover_decision_id.is_empty()
            || plan.expected_generation == 0
            || plan.version == plan.from_version
        {
            return Err("回滚计划无效".into());
        }
        Ok(plan)
    }
}

/// Durable runtime record for one execution domain. Its effective identity,
/// version and generation must agree with the decision authority's durable
/// `execution_instance` record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoverState {
    pub generation: u64,
    pub identity: String,
    pub version: String,
    pub active_pid: u32,
    pub previous_version: Option<String>,
    pub handover_decision_id: Option<String>,
    pub rollback_scope: Vec<String>,
}

impl HandoverState {
    pub fn instance(&self) -> ExecutionInstance {
        ExecutionInstance {
            identity: self.identity.clone(),
            version: self.version.clone(),
            generation: self.generation,
        }
    }
}

pub trait HandoverStore: Send + Sync {
    fn load(&self) -> Result<HandoverState, String>;
    fn save(&self, state: &HandoverState) -> Result<(), String>;

    fn load_existing(&self) -> Result<Option<HandoverState>, String> {
        self.load().map(Some)
    }

    fn initialize(&self, state: &HandoverState) -> Result<(), String> {
        if self.load_existing()?.is_some() {
            return Err("交接域已存在持久记录，拒绝启动".into());
        }
        self.save(state)
    }

    fn save_if_unchanged(
        &self,
        expected: &HandoverState,
        next: &HandoverState,
    ) -> Result<(), String> {
        let current = self.load()?;
        if &current != expected {
            return Err("交接域持久记录已被其他实例更新".into());
        }
        self.save(next)
    }
}

pub struct FileHandoverStore {
    path: PathBuf,
}

impl FileHandoverStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn temporary_path(&self, label: &str) -> PathBuf {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        self.path
            .with_extension(format!("{label}-{}-{sequence}", std::process::id()))
    }
}

fn write_synced(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut file = File::create(path).map_err(|e| format!("创建交接记录失败：{e}"))?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|e| format!("写入交接记录失败：{e}"))
}

impl HandoverStore for FileHandoverStore {
    fn load(&self) -> Result<HandoverState, String> {
        let bytes = fs::read(&self.path).map_err(|e| format!("读取交接记录失败：{e}"))?;
        serde_json::from_slice(&bytes).map_err(|e| format!("交接记录 JSON 无效：{e}"))
    }

    fn load_existing(&self) -> Result<Option<HandoverState>, String> {
        match fs::read(&self.path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| format!("交接记录 JSON 无效：{e}")),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(format!("读取交接记录失败：{error}")),
        }
    }

    fn initialize(&self, state: &HandoverState) -> Result<(), String> {
        let directory = self
            .path
            .parent()
            .ok_or_else(|| "交接记录缺少目录".to_string())?;
        fs::create_dir_all(directory).map_err(|e| format!("创建交接记录目录失败：{e}"))?;
        let temporary = self.temporary_path("init");
        let bytes = serde_json::to_vec_pretty(state).map_err(|e| e.to_string())?;
        let result = (|| -> Result<(), String> {
            write_synced(&temporary, &bytes)?;
            match fs::hard_link(&temporary, &self.path) {
                Ok(()) => {
                    if let Ok(directory) = File::open(directory) {
                        let _ = directory.sync_all();
                    }
                    Ok(())
                }
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                    Err("交接域已存在持久记录，拒绝启动".into())
                }
                Err(error) => Err(format!("创建交接记录失败：{error}")),
            }
        })();
        let _ = fs::remove_file(&temporary);
        result
    }

    fn save(&self, state: &HandoverState) -> Result<(), String> {
        let directory = self
            .path
            .parent()
            .ok_or_else(|| "交接记录缺少目录".to_string())?;
        fs::create_dir_all(directory).map_err(|e| format!("创建交接记录目录失败：{e}"))?;
        let temporary = self.temporary_path("tmp");
        let bytes = serde_json::to_vec_pretty(state).map_err(|e| e.to_string())?;
        let result = (|| -> Result<(), String> {
            write_synced(&temporary, &bytes)?;
            fs::rename(&temporary, &self.path).map_err(|e| format!("替换交接记录失败：{e}"))?;
            if let Ok(directory) = File::open(directory) {
                let _ = directory.sync_all();
            }
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result
    }
}

/// Open event shape delivered to the independent observation system. No
/// credentials, keys, grants, receipts or payloads are included.
#[derive(Debug, Clone)]
pub struct HandoverEvent {
    pub kind: String,
    pub status: String,
    pub operation_id: Option<String>,
    pub data: Vec<(String, Value)>,
}

pub trait HandoverObserver: Send + Sync {
    fn record(&self, event: &HandoverEvent);
}

#[cfg(feature = "observability")]
pub struct ObservationHandover {
    source: crate::observability::Source,
}

#[cfg(feature = "observability")]
impl ObservationHandover {
    pub fn new(
        observation: &crate::observability::Observation,
        instance: impl Into<String>,
    ) -> Self {
        Self {
            source: observation.source("handover", instance),
        }
    }
}

#[cfg(feature = "observability")]
impl HandoverObserver for ObservationHandover {
    fn record(&self, event: &HandoverEvent) {
        use crate::observability::FactEvent;

        let mut fact = FactEvent::new(event.kind.clone(), event.status.clone());
        if let Some(id) = &event.operation_id {
            fact = fact.operation(id.clone()).data("decision_id", id.clone());
        }
        for (key, value) in &event.data {
            fact = fact.data(key.clone(), value.clone());
        }
        self.source.emit(fact);
    }
}

#[derive(Clone, Debug)]
pub struct WorkerProgram {
    pub identity: String,
    pub path: PathBuf,
}

#[derive(Clone)]
pub struct HandoverConfig {
    pub observer: Option<Arc<dyn HandoverObserver>>,
    pub execution_observer: Option<Arc<dyn ExecutionObserver>>,
    pub worker_observer_address: Option<String>,
    pub drain_timeout: Duration,
    pub startup_timeout: Duration,
}

impl Default for HandoverConfig {
    fn default() -> Self {
        Self {
            observer: None,
            execution_observer: None,
            worker_observer_address: None,
            drain_timeout: Duration::from_secs(20),
            startup_timeout: Duration::from_secs(5),
        }
    }
}

#[derive(Clone)]
enum Action {
    Handover,
    Rollback,
}

impl Action {
    fn name(&self) -> &'static str {
        match self {
            Self::Handover => "handover",
            Self::Rollback => "rollback",
        }
    }

    fn kind(&self, suffix: &str) -> String {
        match self {
            Self::Handover => format!("handover.{suffix}"),
            Self::Rollback => format!("handover.rollback.{suffix}"),
        }
    }
}

enum Plan {
    Handover(HandoverPlan),
    Rollback(RollbackPlan),
}

impl Plan {
    fn parse(change: &Change) -> Result<Self, String> {
        if change.target.kind == TARGET_KIND && change.target.id == TARGET_ID {
            let activation = ExecutionActivation::parse(change)?;
            if change.operation == crate::authority_contracts::ACTIVATE_INSTANCE_OPERATION {
                let _ = activation;
                if serde_json::from_value::<RollbackPlan>(change.payload.clone()).is_ok()
                    && change
                        .payload
                        .get("handover_decision_id")
                        .is_some()
                {
                    return RollbackPlan::parse(change).map(Self::Rollback);
                }
                return HandoverPlan::parse(change).map(Self::Handover);
            }
        }
        Err("不是执行权目标".into())
    }

    fn action(&self) -> Action {
        match self {
            Self::Handover(_) => Action::Handover,
            Self::Rollback(_) => Action::Rollback,
        }
    }

    fn identity(&self) -> &str {
        match self {
            Self::Handover(plan) => &plan.identity,
            Self::Rollback(plan) => &plan.identity,
        }
    }

    fn version(&self) -> &str {
        match self {
            Self::Handover(plan) => &plan.version,
            Self::Rollback(plan) => &plan.version,
        }
    }

    fn expected_generation(&self) -> u64 {
        match self {
            Self::Handover(plan) => plan.expected_generation,
            Self::Rollback(plan) => plan.expected_generation,
        }
    }

    fn from_version(&self) -> &str {
        match self {
            Self::Handover(plan) => &plan.from_version,
            Self::Rollback(plan) => &plan.from_version,
        }
    }

    fn rollback_scope(&self) -> Vec<String> {
        match self {
            Self::Handover(plan) => plan.rollback_scope.clone(),
            Self::Rollback(_) => Vec::new(),
        }
    }

    fn matches(&self, state: &HandoverState, effective: &ExecutionInstance) -> Result<(), String> {
        if state.identity != effective.identity
            || state.version != effective.version
            || state.generation != effective.generation
        {
            return Err("执行实例已失效".into());
        }
        if self.expected_generation() != state.generation
            || self.from_version() != state.version
            || self.version() == state.version
        {
            return Err("执行权当前状态与交接计划不匹配".into());
        }
        if let Self::Rollback(plan) = self {
            if state.handover_decision_id.as_deref()
                != Some(plan.handover_decision_id.as_str())
                || !state.rollback_scope.contains(&plan.version)
            {
                return Err("回滚范围未获预授权".into());
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct ExecutionHandle {
    pub identity: String,
    pub version: String,
    pub generation: u64,
    pub pid: u32,
    client: Arc<ExecutionClient>,
}

impl ExecutionHandle {
    pub fn instance(&self) -> ExecutionInstance {
        ExecutionInstance {
            identity: self.identity.clone(),
            version: self.version.clone(),
            generation: self.generation,
        }
    }

    pub fn is_paused(&self) -> bool {
        self.client.is_paused()
    }

    /// The bound client for this exact instance. It rejects other instances and
    /// is retained after replacement so stale handles fail closed.
    pub fn client(&self) -> Arc<ExecutionClient> {
        self.client.clone()
    }
}

struct WorkerProcess {
    child: Mutex<Child>,
}

impl WorkerProcess {
    fn new(child: Child) -> Self {
        Self {
            child: Mutex::new(child),
        }
    }

    fn kill(&self) -> Result<(), String> {
        let mut child = self
            .child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _ = child.kill();
        let _ = child.wait();
        Ok(())
    }

    fn alive(&self) -> bool {
        let mut child = self
            .child
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        matches!(child.try_wait(), Ok(None))
    }
}

impl Drop for WorkerProcess {
    fn drop(&mut self) {
        let _ = self.kill();
    }
}

struct Mutable {
    state: HandoverState,
    active: WorkerProcess,
    active_handle: ExecutionHandle,
    retired: Vec<WorkerProcess>,
    paused: bool,
    in_flight: usize,
    last_interruption: Option<(ExecutionInstance, String)>,
}

struct Shared {
    store: Arc<dyn HandoverStore>,
    programs: BTreeMap<String, WorkerProgram>,
    observer: Option<Arc<dyn HandoverObserver>>,
    execution_observer: Mutex<Option<Arc<dyn ExecutionObserver>>>,
    worker_observer_address: Option<String>,
    drain_timeout: Duration,
    startup_timeout: Duration,
    mutable: Mutex<Mutable>,
    drained: Condvar,
    control: Mutex<()>,
}

impl Shared {
    fn state(&self) -> HandoverState {
        self.mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .state
            .clone()
    }

    fn authoritative(&self) -> Result<HandoverState, String> {
        self.store
            .load()
            .map_err(|error| format!("读取权威交接记录失败：{error}"))
    }

    fn emit(
        &self,
        kind: &str,
        status: &str,
        decision_id: Option<&str>,
        data: Vec<(&str, Value)>,
    ) {
        let Some(observer) = &self.observer else {
            return;
        };
        let event = HandoverEvent {
            kind: kind.to_string(),
            status: status.to_string(),
            operation_id: decision_id.map(str::to_string),
            data: data
                .into_iter()
                .map(|(key, value)| (key.to_string(), value))
                .collect(),
        };
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            observer.record(&event)
        }));
    }

    fn is_effective(&self, instance: &ExecutionInstance, pid: u32) -> bool {
        let local = self
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if local.state.identity != instance.identity
            || local.state.version != instance.version
            || local.state.generation != instance.generation
            || local.state.active_pid != pid
            || local.active_handle.pid != pid
            || local.active_handle.identity != instance.identity
            || local.active_handle.version != instance.version
            || local.active_handle.generation != instance.generation
        {
            return false;
        }
        let state = local.state.clone();
        drop(local);
        matches!(
            self.store.load(),
            Ok(authoritative)
                if authoritative.identity == state.identity
                    && authoritative.version == state.version
                    && authoritative.generation == state.generation
                    && authoritative.active_pid == state.active_pid
        )
    }

    fn owns_active(&self, authoritative: &HandoverState) -> bool {
        let mutable = self
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        mutable.state == *authoritative
            && mutable.active_handle.identity == authoritative.identity
            && mutable.active_handle.version == authoritative.version
            && mutable.active_handle.generation == authoritative.generation
            && mutable.active_handle.pid == authoritative.active_pid
    }

    fn begin_execution(
        &self,
        requested: Option<&ExecutionHandle>,
        grant: &Authorization,
        decisions: &dyn DecisionService,
    ) -> Result<ExecutionHandle, String> {
        let mut mutable = self
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if mutable.paused {
            return Err("执行实例交接中，已暂停新增变更".into());
        }
        let active = mutable.active_handle.clone();
        let state = mutable.state.clone();
        let mut stale = None;
        if active.identity != state.identity
            || active.version != state.version
            || active.generation != state.generation
            || active.pid != state.active_pid
        {
            stale = Some((active.clone(), state.clone(), None));
        }
        if stale.is_none() {
            if let Some(requested) = requested {
                if requested.identity != active.identity
                    || requested.version != active.version
                    || requested.generation != active.generation
                    || requested.pid != active.pid
                {
                    stale = Some((requested.clone(), state.clone(), None));
                }
            }
        }
        if stale.is_none() {
            match self.store.load() {
                Ok(authoritative) if authoritative == state => {}
                Ok(authoritative) => {
                    stale = Some((active.clone(), authoritative, None));
                }
                Err(error) => return Err(format!("交接记录不可用，变更已暂停：{error}")),
            }
        }
        if stale.is_none() {
            if active.client.is_paused() {
                return Err("执行服务异常，相关成长已暂停".into());
            }
            match decisions.execution_instance() {
                Ok(Some(effective)) if effective == active.instance() => {}
                Ok(effective) => {
                    stale = Some((active.clone(), state.clone(), effective));
                }
                Err(error) => {
                    return Err(format!("决策服务不可用，变更已暂停：{error}"));
                }
            }
        }
        if let Some((instance, authoritative, effective)) = stale {
            drop(mutable);
            let mut data = vec![
                ("instance_identity", json!(instance.identity)),
                ("instance_version", json!(instance.version)),
                ("instance_generation", json!(instance.generation)),
                ("instance_pid", json!(instance.pid)),
                ("active_identity", json!(authoritative.identity)),
                ("active_version", json!(authoritative.version)),
                ("active_generation", json!(authoritative.generation)),
                ("active_pid", json!(authoritative.active_pid)),
            ];
            if let Some(effective) = effective {
                data.push(("effective_identity", json!(effective.identity)));
                data.push(("effective_version", json!(effective.version)));
                data.push(("effective_generation", json!(effective.generation)));
            }
            self.emit(
                "handover.stale_rejected",
                "error",
                Some(grant.decision_id()),
                data,
            );
            return Err("执行实例已失效".into());
        }
        mutable.in_flight += 1;
        Ok(active)
    }
}

struct InFlightGuard {
    shared: Arc<Shared>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let mut mutable = self
            .shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        mutable.in_flight = mutable.in_flight.saturating_sub(1);
        self.shared.drained.notify_all();
    }
}

struct EffectiveCapability<'a> {
    inner: &'a dyn Capability,
    shared: &'a Arc<Shared>,
    instance: ExecutionInstance,
    pid: u32,
}

impl Capability for EffectiveCapability<'_> {
    fn supports(&self, change: &Change) -> bool {
        self.shared.is_effective(&self.instance, self.pid) && self.inner.supports(change)
    }

    fn current(&self, change: &Change) -> Result<Change, String> {
        if !self.shared.is_effective(&self.instance, self.pid) {
            return Err("执行实例已失效".into());
        }
        self.inner.current(change)
    }

    fn apply(&self, change: &Change, acceptance: &Value) -> Result<(), String> {
        if !self.shared.is_effective(&self.instance, self.pid) {
            self.shared.emit(
                "handover.stale_rejected",
                "error",
                None,
                vec![
                    ("instance_identity", json!(self.instance.identity)),
                    ("instance_version", json!(self.instance.version)),
                    ("instance_generation", json!(self.instance.generation)),
                    ("instance_pid", json!(self.pid)),
                    ("stage", json!("apply")),
                ],
            );
            return Err("执行实例已失效，拒绝实施变更".into());
        }
        self.inner.apply(change, acceptance)
    }
}

struct HandoverEntry {
    shared: Arc<Shared>,
}

impl ExecutionEntry for HandoverEntry {
    fn execute(
        &self,
        grant: &Authorization,
        decisions: &dyn DecisionService,
        registry: &CapabilityRegistry<'_>,
    ) -> Result<Execution, String> {
        let handle = self.shared.begin_execution(None, grant, decisions)?;
        let guard = InFlightGuard {
            shared: self.shared.clone(),
        };
        let result = handle.client.execute(grant, decisions, registry);
        if handle.client.is_paused() {
            let mut mutable = self
                .shared
                .mutable
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            mutable.last_interruption = Some((handle.instance(), grant.decision_id().to_string()));
        }
        drop(guard);
        result
    }

    fn is_paused(&self) -> bool {
        let mutable = self
            .shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        mutable.paused || mutable.active_handle.client.is_paused()
    }

    fn set_observer(&self, observer: Arc<dyn ExecutionObserver>) {
        *self
            .shared
            .execution_observer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(observer.clone());
        let handle = self
            .shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active_handle
            .clone();
        handle.client.set_observer(observer);
    }
}

#[derive(Clone)]
pub struct HandoverController {
    shared: Arc<Shared>,
}

impl HandoverController {
    pub fn start(
        decisions: &dyn DecisionService,
        store: Arc<dyn HandoverStore>,
        programs: BTreeMap<String, WorkerProgram>,
        initial_version: &str,
        config: HandoverConfig,
    ) -> Result<Self, String> {
        if let Some(existing) = store.load_existing()? {
            return Err(format!(
                "交接域已存在持久记录（generation={}, active_version={}），拒绝启动",
                existing.generation, existing.version
            ));
        }
        let instance = decisions
            .execution_instance()?
            .ok_or_else(|| "决策端尚未激活初始执行实例".to_string())?;
        if instance.identity.is_empty() || instance.version.is_empty() || instance.generation == 0 {
            return Err("有效执行实例配置无效".into());
        }
        if instance.version != initial_version {
            return Err("初始执行版本与有效实例不匹配".into());
        }
        let program = programs
            .get(initial_version)
            .cloned()
            .ok_or_else(|| format!("初始执行进程 {initial_version} 未配置"))?;
        if program.identity != instance.identity {
            return Err("初始执行进程身份与有效实例不匹配".into());
        }
        let (handle, process) = spawn_worker(
            &program,
            &instance,
            config.worker_observer_address.as_deref(),
            config.execution_observer.clone(),
            config.startup_timeout,
        )?;
        if let Err(error) = handle.client.authenticate() {
            drop(process);
            return Err(format!("初始执行进程认证失败：{error}"));
        }
        let state = HandoverState {
            generation: instance.generation,
            identity: instance.identity,
            version: instance.version,
            active_pid: handle.pid,
            previous_version: None,
            handover_decision_id: None,
            rollback_scope: Vec::new(),
        };
        if let Err(error) = store.initialize(&state) {
            drop(process);
            return Err(error);
        }
        let shared = Arc::new(Shared {
            store,
            programs,
            observer: config.observer,
            execution_observer: Mutex::new(config.execution_observer),
            worker_observer_address: config.worker_observer_address,
            drain_timeout: config.drain_timeout,
            startup_timeout: config.startup_timeout,
            mutable: Mutex::new(Mutable {
                state,
                active: process,
                active_handle: handle,
                retired: Vec::new(),
                paused: false,
                in_flight: 0,
                last_interruption: None,
            }),
            drained: Condvar::new(),
            control: Mutex::new(()),
        });
        Ok(Self { shared })
    }

    pub fn state(&self) -> HandoverState {
        self.shared.state()
    }

    pub fn active(&self) -> ExecutionHandle {
        self.shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active_handle
            .clone()
    }

    pub fn active_alive(&self) -> bool {
        self.shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .active
            .alive()
    }

    pub fn is_paused(&self) -> bool {
        self.shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .paused
    }

    pub fn kill_active_worker(&self) -> Result<(), String> {
        let mutable = self
            .shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        mutable.active.kill()
    }

    /// The stable runtime entry. It always routes to the currently effective
    /// bound worker and rejects stale instances or paused domains.
    pub fn execution_entry(&self) -> Arc<dyn ExecutionEntry> {
        Arc::new(HandoverEntry {
            shared: self.shared.clone(),
        })
    }

    pub fn handover_proposal(&self, plan: HandoverPlan) -> Proposal {
        self.proposal("handover", plan.change())
    }

    pub fn rollback_proposal(&self, plan: RollbackPlan) -> Proposal {
        self.proposal("rollback", plan.change())
    }

    fn proposal(&self, label: &str, change: Change) -> Proposal {
        Proposal {
            proposer: Principal::new("system", "execution_authority"),
            change,
            references: References {
                call_id: Some(format!("execution-{label}")),
                ..References::default()
            },
        }
    }

    pub fn execute_change(
        &self,
        handle: &ExecutionHandle,
        grant: &Authorization,
        decisions: &dyn DecisionService,
        capability: &dyn Capability,
    ) -> Result<Execution, String> {
        let active = self
            .shared
            .begin_execution(Some(handle), grant, decisions)?;
        let guard = InFlightGuard {
            shared: self.shared.clone(),
        };
        let guarded = EffectiveCapability {
            inner: capability,
            shared: &self.shared,
            instance: active.instance(),
            pid: active.pid,
        };
        let mut registry = CapabilityRegistry::default();
        registry.register("change", &guarded)?;
        let result = active.client.execute(grant, decisions, &registry);
        if active.client.is_paused() {
            let mut mutable = self
                .shared
                .mutable
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            mutable.last_interruption = Some((active.instance(), grant.decision_id().to_string()));
        }
        drop(guard);
        result
    }

    /// Drive an approved handover or rollback from the currently effective V1
    /// or V2 instance. The atomic decision activation is authoritative; the
    /// result is always reconciled against the persisted instance record.
    pub fn execute_control(
        &self,
        grant: &Authorization,
        decisions: &dyn DecisionService,
    ) -> Result<Execution, String> {
        let _control = self
            .shared
            .control
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let paused_before = self
            .shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .paused;
        let plan = Plan::parse(&grant.change)?;
        let action = plan.action();
        let state = self.shared.authoritative()?;
        if !self.shared.owns_active(&state) {
            return Err("执行实例已失效，禁止交接".into());
        }
        let effective = decisions
            .execution_instance()?
            .ok_or_else(|| "决策端尚未记录有效执行实例".to_string())?;
        plan.matches(&state, &effective)?;
        validate_control_grant(decisions, grant, &state, &effective)?;
        let from_version = state.version.clone();
        let from_generation = state.generation;
        let to_version = plan.version().to_string();
        let to_identity = plan.identity().to_string();
        let to_generation = from_generation
            .checked_add(1)
            .ok_or_else(|| "交接代次已耗尽".to_string())?;
        let rollback_scope = plan.rollback_scope();
        self.shared.emit(
            &action.kind("started"),
            "started",
            Some(grant.decision_id()),
            vec![
                ("action", json!(action.name())),
                ("from_version", json!(from_version)),
                ("to_version", json!(to_version)),
                ("from_generation", json!(from_generation)),
                ("to_generation", json!(to_generation)),
                ("rollback_scope", json!(rollback_scope)),
            ],
        );
        let Some(program) = self.shared.programs.get(&to_version).cloned() else {
            let error = format!("执行进程 {to_version} 启动失败：未配置");
            self.fail(&action, grant.decision_id(), "start", "执行进程未配置");
            return Err(error);
        };
        if program.identity != to_identity {
            self.fail(
                &action,
                grant.decision_id(),
                "start",
                "执行进程身份与计划不匹配",
            );
            return Err("执行进程身份与计划不匹配".into());
        }
        let target = ExecutionInstance {
            identity: to_identity.clone(),
            version: to_version.clone(),
            generation: to_generation,
        };
        let execution_observer = self
            .shared
            .execution_observer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let (new_handle, new_process) = match spawn_worker(
            &program,
            &target,
            self.shared.worker_observer_address.as_deref(),
            execution_observer,
            self.shared.startup_timeout,
        ) {
            Ok(started) => started,
            Err(error) => {
                self.fail(
                    &action,
                    grant.decision_id(),
                    "start",
                    "执行进程启动失败",
                );
                return Err(format!("执行进程 {to_version} 启动失败：{error}"));
            }
        };
        if let Err(error) = new_handle.client.authenticate() {
            drop(new_process);
            self.fail(
                &action,
                grant.decision_id(),
                "auth",
                "执行进程认证失败",
            );
            return Err(format!("执行进程 {to_version} 认证失败：{error}"));
        }
        self.shared.emit(
            &action.kind("worker_ready"),
            "ok",
            Some(grant.decision_id()),
            vec![
                ("identity", json!(target.identity)),
                ("version", json!(target.version)),
                ("generation", json!(target.generation)),
                ("pid", json!(new_handle.pid)),
            ],
        );
        {
            let mut mutable = self
                .shared
                .mutable
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            mutable.paused = true;
        }
        self.shared.emit(
            &action.kind("paused"),
            "ok",
            Some(grant.decision_id()),
            vec![
                ("from_version", json!(from_version)),
                ("from_generation", json!(from_generation)),
            ],
        );
        let deadline = Instant::now() + self.shared.drain_timeout;
        let mut mutable = self
            .shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            if mutable.in_flight == 0 {
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                drop(mutable);
                drop(new_process);
                self.shared.emit(
                    &action.kind("blocked"),
                    "error",
                    Some(grant.decision_id()),
                    vec![
                        ("stage", json!("drain")),
                        ("error", json!("排空执行实例超时")),
                    ],
                );
                self.fail(&action, grant.decision_id(), "drain", "排空执行实例超时");
                return Err("排空执行实例超时".into());
            }
            let (guard, _) = self
                .shared
                .drained
                .wait_timeout(mutable, deadline - now)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            mutable = guard;
        }
        let active_handle = mutable.active_handle.clone();
        let interruption = mutable.last_interruption.clone();
        drop(mutable);
        if active_handle.client.is_paused() {
            let resolved = interruption.as_ref().is_some_and(|(instance, id)| {
                *instance == active_handle.instance()
                    && matches!(
                        decisions.get(id),
                        Ok(Some(record))
                            if matches!(
                                record.status,
                                Status::Ready | Status::Succeeded | Status::Failed
                            )
                    )
            });
            if !resolved {
                drop(new_process);
                self.shared.emit(
                    &action.kind("blocked"),
                    "error",
                    Some(grant.decision_id()),
                    vec![
                        ("stage", json!("drain")),
                        ("active_version", json!(active_handle.version)),
                        ("active_generation", json!(active_handle.generation)),
                        ("error", json!("当前执行实例结果未知，禁止切换")),
                    ],
                );
                self.fail(
                    &action,
                    grant.decision_id(),
                    "drain",
                    "当前执行实例结果未知，禁止切换",
                );
                return Err("当前执行实例结果未知，禁止切换".into());
            }
        }
        self.shared.emit(
            &action.kind("drained"),
            "ok",
            Some(grant.decision_id()),
            vec![
                ("from_version", json!(from_version)),
                ("from_generation", json!(from_generation)),
            ],
        );
        let next = HandoverState {
            generation: to_generation,
            identity: target.identity.clone(),
            version: target.version.clone(),
            active_pid: new_handle.pid,
            previous_version: Some(from_version.clone()),
            handover_decision_id: Some(grant.decision_id().to_string()),
            rollback_scope: rollback_scope.clone(),
        };
        let saved = self
            .shared
            .store
            .save_if_unchanged(&state, &next)
            .and_then(|()| match self.shared.store.load() {
                Ok(loaded) if loaded == next => Ok(()),
                Ok(_) => Err("交接记录未持久化".into()),
                Err(error) => Err(error),
            });
        if saved.is_err() {
            drop(new_process);
            let mut mutable = self
                .shared
                .mutable
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            mutable.paused = paused_before;
            drop(mutable);
            self.shared.drained.notify_all();
            self.fail(
                &action,
                grant.decision_id(),
                "persist",
                "交接记录写入失败",
            );
            return Err("交接记录写入失败".into());
        }
        let activation = decisions.activate_execution_instance(grant);
        let observed = decisions.execution_instance();
        match observed {
            Ok(Some(actual)) if actual == target => {
                let reconciled = activation.is_err();
                if reconciled {
                    self.shared.emit(
                        &action.kind("activation_reconciled"),
                        "ok",
                        Some(grant.decision_id()),
                        vec![
                            ("identity", json!(actual.identity)),
                            ("version", json!(actual.version)),
                            ("generation", json!(actual.generation)),
                        ],
                    );
                }
                self.shared.emit(
                    &action.kind("activated"),
                    "ok",
                    Some(grant.decision_id()),
                    vec![
                        ("identity", json!(actual.identity)),
                        ("version", json!(actual.version)),
                        ("generation", json!(actual.generation)),
                        ("reconciled", json!(reconciled)),
                    ],
                );
                let old_process = {
                    let mut mutable = self
                        .shared
                        .mutable
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let old = std::mem::replace(&mut mutable.active, new_process);
                    mutable.active_handle = new_handle.clone();
                    mutable.state = next.clone();
                    mutable.last_interruption = None;
                    old
                };
                self.shared.emit(
                    &action.kind("persisted"),
                    "ok",
                    Some(grant.decision_id()),
                    vec![
                        ("identity", json!(next.identity)),
                        ("version", json!(next.version)),
                        ("generation", json!(next.generation)),
                        ("pid", json!(next.active_pid)),
                    ],
                );
                self.shared.emit(
                    &action.kind("switched"),
                    "ok",
                    Some(grant.decision_id()),
                    vec![
                        ("from_version", json!(from_version)),
                        ("to_version", json!(to_version)),
                        ("identity", json!(next.identity)),
                        ("generation", json!(next.generation)),
                        ("pid", json!(new_handle.pid)),
                    ],
                );
                let usable = new_handle.client.authenticate().is_ok() && self.active_alive();
                if usable {
                    let _ = old_process.kill();
                    drop(old_process);
                    let retired = {
                        let mut mutable = self
                            .shared
                            .mutable
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        mutable.paused = false;
                        mutable.last_interruption = None;
                        std::mem::take(&mut mutable.retired)
                    };
                    for process in retired {
                        let _ = process.kill();
                    }
                    self.shared.drained.notify_all();
                    self.shared.emit(
                        &action.kind("completed"),
                        "ok",
                        Some(grant.decision_id()),
                        vec![
                            ("from_version", json!(from_version)),
                            ("to_version", json!(to_version)),
                            ("identity", json!(next.identity)),
                            ("generation", json!(next.generation)),
                            ("pid", json!(new_handle.pid)),
                            ("rollback_scope", json!(next.rollback_scope)),
                        ],
                    );
                    Ok(Execution {
                        result: Ok(()),
                        record_error: None,
                    })
                } else {
                    {
                        let mut mutable = self
                            .shared
                            .mutable
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        mutable.retired.push(old_process);
                    }
                    self.shared.emit(
                        &action.kind("blocked"),
                        "error",
                        Some(grant.decision_id()),
                        vec![
                            ("stage", json!("takeover")),
                            ("identity", json!(next.identity)),
                            ("version", json!(next.version)),
                            ("generation", json!(next.generation)),
                            ("error", json!("执行进程接管失败")),
                        ],
                    );
                    self.fail(
                        &action,
                        grant.decision_id(),
                        "takeover",
                        "执行进程接管失败",
                    );
                    Err("执行进程接管失败".into())
                }
            }
            Ok(Some(actual)) if actual == effective => {
                let reverted = self
                    .shared
                    .store
                    .save_if_unchanged(&next, &state)
                    .and_then(|()| match self.shared.store.load() {
                        Ok(loaded) if loaded == state => Ok(()),
                        Ok(_) => Err("交接记录恢复失败".into()),
                        Err(error) => Err(error),
                    });
                drop(new_process);
                if reverted.is_ok() {
                    {
                        let mut mutable = self
                            .shared
                            .mutable
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        mutable.paused = paused_before;
                    }
                    self.shared.drained.notify_all();
                    self.fail(
                        &action,
                        grant.decision_id(),
                        "activate",
                        "执行实例激活失败",
                    );
                    Err("执行实例激活失败".into())
                } else {
                    self.fail(
                        &action,
                        grant.decision_id(),
                        "reconcile",
                        "交接记录恢复失败",
                    );
                    Err("交接记录恢复失败".into())
                }
            }
            Ok(other) => {
                drop(new_process);
                let actual_generation = other.as_ref().map(|instance| instance.generation);
                self.shared.emit(
                    &action.kind("blocked"),
                    "error",
                    Some(grant.decision_id()),
                    vec![
                        ("stage", json!("reconcile")),
                        ("actual_generation", json!(actual_generation)),
                        ("error", json!("执行实例状态与交接计划不一致")),
                    ],
                );
                self.fail(
                    &action,
                    grant.decision_id(),
                    "reconcile",
                    "执行实例状态与交接计划不一致",
                );
                Err("执行实例状态与交接计划不一致".into())
            }
            Err(error) => {
                let mut mutable = self
                    .shared
                    .mutable
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                mutable.retired.push(new_process);
                drop(mutable);
                self.shared.emit(
                    &action.kind("blocked"),
                    "error",
                    Some(grant.decision_id()),
                    vec![
                        ("stage", json!("reconcile")),
                        ("error", json!("无法确认执行实例实际代次")),
                    ],
                );
                self.fail(
                    &action,
                    grant.decision_id(),
                    "reconcile",
                    "无法确认执行实例实际代次",
                );
                Err(format!("无法确认执行实例实际代次：{error}"))
            }
        }
    }

    fn fail(&self, action: &Action, decision_id: &str, stage: &'static str, error: &str) {
        self.shared.emit(
            &action.kind("failed"),
            "error",
            Some(decision_id),
            vec![("stage", json!(stage)), ("error", json!(error))],
        );
    }
}

fn validate_control_grant(
    decisions: &dyn DecisionService,
    grant: &Authorization,
    state: &HandoverState,
    effective: &ExecutionInstance,
) -> Result<(), String> {
    let record = decisions
        .get(grant.decision_id())?
        .ok_or_else(|| "找不到授权的决策记录".to_string())?;
    if record.id != grant.id {
        return Err("执行目标、版本、范围、内容或条件与授权不匹配".into());
    }
    if record.status != Status::Ready || !record.evaluation.approved {
        return Err("授权已消费或未获准".into());
    }
    if record.proposal.change != grant.change
        || record.acceptance != grant.acceptance
        || Some(grant.expires_at_ms) != record.expires_at_ms
    {
        return Err("执行目标、版本、范围、内容或条件与授权不匹配".into());
    }
    if grant.execution_instance.as_ref() != Some(effective)
        || record.execution_instance.as_ref() != Some(effective)
    {
        return Err("授权执行实例绑定不匹配".into());
    }
    if state.instance() != *effective {
        return Err("执行实例已失效".into());
    }
    Ok(())
}

fn terminate(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

fn spawn_worker(
    program: &WorkerProgram,
    instance: &ExecutionInstance,
    worker_observer_address: Option<&str>,
    execution_observer: Option<Arc<dyn ExecutionObserver>>,
    startup_timeout: Duration,
) -> Result<(ExecutionHandle, WorkerProcess), String> {
    if instance.identity.is_empty() || instance.version.is_empty() || instance.generation == 0 {
        return Err("执行实例配置无效".into());
    }
    let mut key = [0u8; 32];
    use ring::rand::SecureRandom;
    ring::rand::SystemRandom::new()
        .fill(&mut key)
        .map_err(|_| "生成执行服务密钥失败".to_string())?;
    let mut command = Command::new(&program.path);
    command.env_clear();
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    if let Some(address) = worker_observer_address {
        command.env("FASTI_EXECUTION_OBSERVER", address);
    }
    command.env(
        "FASTI_EXECUTION_INSTANCE",
        serde_json::to_string(instance).map_err(|e| e.to_string())?,
    );
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command
        .spawn()
        .map_err(|e| format!("无法启动执行进程：{e}"))?;
    let pid = child.id();
    if let Some(mut stdin) = child.stdin.take() {
        if stdin.write_all(&key).is_err() {
            terminate(&mut child);
            return Err("写入执行服务密钥失败".into());
        }
    }
    let Some(stdout) = child.stdout.take() else {
        terminate(&mut child);
        return Err("执行进程缺少标准输出".into());
    };
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::BufRead;
        let mut line = String::new();
        let result = std::io::BufReader::new(stdout).read_line(&mut line);
        let _ = sender.send((result, line));
    });
    let (read, line) = match receiver.recv_timeout(startup_timeout) {
        Ok(result) => result,
        Err(_) => {
            terminate(&mut child);
            return Err("等待执行进程启动输出超时".into());
        }
    };
    if read.unwrap_or(0) == 0 {
        terminate(&mut child);
        let mut stderr = String::new();
        if let Some(mut pipe) = child.stderr.take() {
            let _ = pipe.read_to_string(&mut stderr);
        }
        let detail = stderr.trim();
        return Err(if detail.is_empty() {
            "执行进程在就绪前退出".into()
        } else {
            format!("执行进程在就绪前退出：{detail}")
        });
    }
    let line = line.trim();
    let Some(address) = line
        .strip_prefix("fasti-executor listening ")
        .and_then(|value| value.parse::<SocketAddr>().ok())
    else {
        terminate(&mut child);
        return Err(format!("执行进程启动输出无效：{line}"));
    };
    if matches!(child.try_wait(), Ok(Some(_))) {
        terminate(&mut child);
        return Err("执行进程在就绪前退出".into());
    }
    let mut client = ExecutionClient::new(address, key).with_instance(instance.clone());
    if let Some(observer) = execution_observer {
        client = client.with_observer(observer);
    }
    let handle = ExecutionHandle {
        identity: instance.identity.clone(),
        version: instance.version.clone(),
        generation: instance.generation,
        pid,
        client: Arc::new(client),
    };
    Ok((handle, WorkerProcess::new(child)))
}
