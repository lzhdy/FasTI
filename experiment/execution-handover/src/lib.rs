//! Minimal experiment: execution-authority version handover with real independent
//! V1/V2 worker processes, persisted handover generations, and preview-(V2)-then-drain
//! switching. No host layer and no kernel changes.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use fasthi_loop::authority_contracts::{
    Authorization, Change, DecisionPort, DecisionService, Evaluation, Execution, Principal,
    Proposal, References, Status, Target,
};
use fasthi_loop::decision_authority::Policy;
use fasthi_loop::execution_authority::ipc::{CapabilityRegistry, ExecutionClient};
use fasthi_loop::execution_authority::{Capability, ExecutionAuthority, ExecutionObserver};
use fasthi_loop::observability::{serve_tcp, FactEvent, Observation, ObservationConfig, Source};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const TARGET_KIND: &str = "execution_authority";
pub const TARGET_ID: &str = "executor";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoverPlan {
    pub from_version: String,
    pub to_version: String,
    pub from_generation: u64,
    pub rollback_scope: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollbackPlan {
    pub from_version: String,
    pub to_version: String,
    pub from_generation: u64,
    pub handover_decision_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoverState {
    pub generation: u64,
    pub active_version: String,
    pub active_pid: u32,
    pub previous_version: Option<String>,
    pub handover_decision_id: Option<String>,
    pub rollback_scope: Vec<String>,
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
        self.path.with_extension(format!(
            "{label}-{}-{sequence}",
            std::process::id()
        ))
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

pub struct HandoverPolicy {
    pub allowed_rollback: Vec<String>,
}

impl Policy for HandoverPolicy {
    fn decider(&self) -> Principal {
        Principal::new("policy", "handover-experiment")
    }

    fn version(&self) -> &str {
        "handover-policy-1"
    }

    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String> {
        let change = &proposal.change;
        let (approved, reason) = match change.target.kind.as_str() {
            "tool" => {
                let ok = proposal.proposer == Principal::new("model", "agent-model")
                    && change.operation == "update_tool"
                    && change.target.id == "scale";
                (ok, if ok { "实验策略批准工具变更" } else { "实验策略拒绝工具变更" })
            }
            TARGET_KIND => {
                if proposal.proposer != Principal::new("system", "execution_authority")
                    || change.target.id != TARGET_ID
                {
                    (false, "执行权变更发起者或目标不受信任")
                } else {
                    match change.operation.as_str() {
                        "handover" => match serde_json::from_value::<HandoverPlan>(change.payload.clone()) {
                            Ok(plan) => {
                                let ok = plan.from_version == "v1"
                                    && plan.to_version == "v2"
                                    && plan.from_generation >= 1
                                    && plan.rollback_scope == self.allowed_rollback;
                                (ok, if ok { "实验策略批准交接计划" } else { "交接或回滚范围未获预授权" })
                            }
                            Err(_) => (false, "交接计划无效"),
                        },
                        "rollback" => {
                            match serde_json::from_value::<RollbackPlan>(change.payload.clone()) {
                                Ok(plan) => {
                                    let ok = plan.from_version != plan.to_version
                                        && plan.from_generation >= 1
                                        && !plan.handover_decision_id.is_empty()
                                        && self.allowed_rollback.contains(&plan.to_version);
                                    (ok, if ok { "实验策略批准预授权范围内回滚" } else { "回滚范围未获预授权" })
                                }
                                Err(_) => (false, "回滚计划无效"),
                            }
                        }
                        _ => (false, "未知执行权操作"),
                    }
                }
            }
            _ => (false, "实验策略拒绝该目标"),
        };
        Ok(Evaluation {
            approved,
            reason: reason.into(),
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Action {
    Handover,
    Rollback,
}

impl Action {
    fn name(self) -> &'static str {
        match self {
            Self::Handover => "handover",
            Self::Rollback => "rollback",
        }
    }

    fn kind(self, suffix: &str) -> String {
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
        if change.target.kind != TARGET_KIND || change.target.id != TARGET_ID {
            return Err("不是执行权目标".into());
        }
        match change.operation.as_str() {
            "handover" => serde_json::from_value(change.payload.clone())
                .map(Self::Handover)
                .map_err(|_| "交接计划无效".into()),
            "rollback" => serde_json::from_value(change.payload.clone())
                .map(Self::Rollback)
                .map_err(|_| "回滚计划无效".into()),
            _ => Err("未知执行权操作".into()),
        }
    }

    fn action(&self) -> Action {
        match self {
            Self::Handover(_) => Action::Handover,
            Self::Rollback(_) => Action::Rollback,
        }
    }

    fn from_version(&self) -> &str {
        match self {
            Self::Handover(plan) => &plan.from_version,
            Self::Rollback(plan) => &plan.from_version,
        }
    }

    fn to_version(&self) -> &str {
        match self {
            Self::Handover(plan) => &plan.to_version,
            Self::Rollback(plan) => &plan.to_version,
        }
    }

    fn from_generation(&self) -> u64 {
        match self {
            Self::Handover(plan) => plan.from_generation,
            Self::Rollback(plan) => plan.from_generation,
        }
    }

    fn rollback_scope(&self) -> Vec<String> {
        match self {
            Self::Handover(plan) => plan.rollback_scope.clone(),
            Self::Rollback(_) => Vec::new(),
        }
    }

    fn matches(&self, state: &HandoverState, target_version: Option<u64>) -> Result<(), String> {
        if target_version != Some(state.generation) {
            return Err("执行权当前状态与交接计划不匹配".into());
        }
        if self.from_version() != state.active_version
            || self.from_generation() != state.generation
            || self.to_version() == state.active_version
        {
            return Err("执行权当前状态与交接计划不匹配".into());
        }
        if let Self::Rollback(plan) = self {
            if state.handover_decision_id.as_deref() != Some(plan.handover_decision_id.as_str())
                || !state.rollback_scope.contains(&plan.to_version)
            {
                return Err("回滚范围未获预授权".into());
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct ExecutionHandle {
    pub version: String,
    pub generation: u64,
    pub pid: u32,
    client: Arc<ExecutionClient>,
}

impl ExecutionHandle {
    pub fn is_paused(&self) -> bool {
        self.client.is_paused()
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
    last_interruption: Option<(u64, String)>,
}

struct Shared {
    store: Arc<dyn HandoverStore>,
    programs: BTreeMap<String, PathBuf>,
    observer_address: Option<String>,
    observation: Observation,
    facts: Source,
    execution_observer: Arc<dyn ExecutionObserver>,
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

    fn is_effective(&self, generation: u64, version: &str, pid: u32) -> bool {
        let local = self
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .state
            .clone();
        if local.generation != generation
            || local.active_version != version
            || local.active_pid != pid
        {
            return false;
        }
        matches!(
            self.authoritative(),
            Ok(authoritative)
                if authoritative.generation == generation
                    && authoritative.active_version == version
                    && authoritative.active_pid == pid
        )
    }

    fn owns_active(&self, authoritative: &HandoverState) -> bool {
        let mutable = self
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        mutable.state == *authoritative
            && mutable.active_handle.generation == authoritative.generation
            && mutable.active_handle.version == authoritative.active_version
            && mutable.active_handle.pid == authoritative.active_pid
    }

    fn emit(
        &self,
        kind: &str,
        status: &str,
        decision_id: Option<&str>,
        data: Vec<(&str, Value)>,
    ) {
        let mut event = FactEvent::new(kind, status);
        if let Some(decision_id) = decision_id {
            event = event
                .operation(decision_id)
                .data("decision_id", decision_id);
        }
        for (key, value) in data {
            event = event.data(key, value);
        }
        self.facts.emit(event);
    }
}

pub struct HandoverController {
    shared: Arc<Shared>,
}

impl HandoverController {
    pub fn start(
        store: Arc<dyn HandoverStore>,
        programs: BTreeMap<String, PathBuf>,
        initial_version: &str,
        observation: Observation,
        observer_address: Option<String>,
    ) -> Result<Self, String> {
        if let Some(existing) = store.load_existing()? {
            return Err(format!(
                "交接域已存在持久记录（generation={}, active_version={}），拒绝启动",
                existing.generation, existing.active_version
            ));
        }
        let program = programs
            .get(initial_version)
            .cloned()
            .ok_or_else(|| format!("初始执行进程 {initial_version} 未配置"))?;
        let execution_observer: Arc<dyn ExecutionObserver> =
            Arc::new(observation.agent("handover-runtime"));
        let (handle, process) = spawn_worker(
            &program,
            initial_version,
            1,
            observer_address.as_deref(),
            execution_observer.clone(),
        )?;
        let state = HandoverState {
            generation: 1,
            active_version: initial_version.into(),
            active_pid: handle.pid,
            previous_version: None,
            handover_decision_id: None,
            rollback_scope: Vec::new(),
        };
        if let Err(error) = store.initialize(&state) {
            let _ = process.kill();
            return Err(error);
        }
        let facts = observation.source("handover", format!("handover-{}", std::process::id()));
        let shared = Arc::new(Shared {
            store,
            programs,
            observer_address,
            observation,
            facts,
            execution_observer,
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

    pub fn flush_observation(&self) -> Result<(), String> {
        self.shared.observation.flush()
    }

    pub fn kill_active_worker(&self) -> Result<(), String> {
        let mutable = self
            .shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        mutable.active.kill()
    }

    pub fn handover_proposal(&self, plan: HandoverPlan) -> Proposal {
        self.proposal("handover", serde_json::to_value(plan).expect("交接计划可序列化"))
    }

    pub fn rollback_proposal(&self, plan: RollbackPlan) -> Proposal {
        self.proposal("rollback", serde_json::to_value(plan).expect("回滚计划可序列化"))
    }

    fn proposal(&self, operation: &str, payload: Value) -> Proposal {
        Proposal {
            proposer: Principal::new("system", "execution_authority"),
            change: Change {
                scope: "execution-handover".into(),
                operation: operation.into(),
                target: Target {
                    kind: TARGET_KIND.into(),
                    id: TARGET_ID.into(),
                    version: Some(self.state().generation),
                },
                payload,
            },
            references: References {
                call_id: Some(format!("execution-{operation}")),
                ..References::default()
            },
        }
    }

    pub fn execute_control(
        &self,
        authorization: &Authorization,
        decisions: &dyn DecisionService,
    ) -> Result<Execution, String> {
        let port: &dyn DecisionPort = decisions;
        let authority =
            ExecutionAuthority::new(port).with_observer(self.shared.execution_observer.clone());
        let capability = HandoverCapability {
            shared: self.shared.clone(),
            decision_id: authorization.id.clone(),
            decisions,
        };
        authority.execute(authorization, &[&capability])
    }

    pub fn execute_change(
        &self,
        handle: &ExecutionHandle,
        grant: &Authorization,
        decisions: &dyn DecisionService,
        capability: &dyn Capability,
    ) -> Result<Execution, String> {
        let mut mutable = self
            .shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if mutable.paused {
            return Err("执行实例交接中，已暂停新增变更".into());
        }
        let authoritative = self.shared.authoritative()?;
        let local_effective = mutable.state.generation == handle.generation
            && mutable.state.active_version == handle.version
            && mutable.state.active_pid == handle.pid;
        let authoritative_effective = authoritative.generation == handle.generation
            && authoritative.active_version == handle.version
            && authoritative.active_pid == handle.pid;
        if !local_effective || !authoritative_effective {
            drop(mutable);
            self.shared.emit(
                "handover.stale_rejected",
                "error",
                Some(grant.decision_id()),
                vec![
                    ("instance_version", json!(handle.version)),
                    ("instance_generation", json!(handle.generation)),
                    ("instance_pid", json!(handle.pid)),
                    ("active_version", json!(authoritative.active_version)),
                    ("active_generation", json!(authoritative.generation)),
                    ("active_pid", json!(authoritative.active_pid)),
                ],
            );
            return Err("执行实例已失效".into());
        }
        if handle.client.is_paused() {
            return Err("执行服务异常，相关成长已暂停".into());
        }
        mutable.in_flight += 1;
        drop(mutable);
        let _guard = InFlightGuard {
            shared: self.shared.clone(),
        };
        let guarded = EffectiveCapability {
            inner: capability,
            shared: &self.shared,
            version: handle.version.clone(),
            generation: handle.generation,
            pid: handle.pid,
        };
        let mut registry = CapabilityRegistry::default();
        registry.register("change", &guarded)?;
        let result = handle.client.execute(grant, decisions, &registry);
        if result.is_err() || handle.client.is_paused() {
            let mut mutable = self
                .shared
                .mutable
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            mutable.last_interruption = Some((handle.generation, grant.decision_id().to_string()));
        }
        result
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
    shared: &'a Shared,
    version: String,
    generation: u64,
    pid: u32,
}

impl Capability for EffectiveCapability<'_> {
    fn supports(&self, change: &Change) -> bool {
        self.shared
            .is_effective(self.generation, &self.version, self.pid)
            && self.inner.supports(change)
    }

    fn current(&self, change: &Change) -> Result<Change, String> {
        if !self
            .shared
            .is_effective(self.generation, &self.version, self.pid)
        {
            return Err("执行实例已失效".into());
        }
        self.inner.current(change)
    }

    fn apply(&self, change: &Change, acceptance: &Value) -> Result<(), String> {
        if !self
            .shared
            .is_effective(self.generation, &self.version, self.pid)
        {
            self.shared.emit(
                "handover.stale_rejected",
                "error",
                None,
                vec![
                    ("instance_version", json!(self.version)),
                    ("instance_generation", json!(self.generation)),
                    ("instance_pid", json!(self.pid)),
                    ("stage", json!("apply")),
                ],
            );
            return Err("执行实例已失效，拒绝实施变更".into());
        }
        self.inner.apply(change, acceptance)
    }
}

struct HandoverCapability<'a> {
    shared: Arc<Shared>,
    decision_id: String,
    decisions: &'a dyn DecisionService,
}

impl Capability for HandoverCapability<'_> {
    fn supports(&self, change: &Change) -> bool {
        change.target.kind == TARGET_KIND
            && change.target.id == TARGET_ID
            && matches!(change.operation.as_str(), "handover" | "rollback")
    }

    fn current(&self, change: &Change) -> Result<Change, String> {
        let plan = Plan::parse(change)?;
        let state = self.shared.authoritative()?;
        plan.matches(&state, change.target.version)?;
        if !self.shared.owns_active(&state) {
            return Err("执行实例已失效，禁止交接".into());
        }
        Ok(change.clone())
    }

    fn apply(&self, actual: &Change, acceptance: &Value) -> Result<(), String> {
        if acceptance != &json!({"status": "applied"}) {
            return Err("不支持的验收条件".into());
        }
        let plan = Plan::parse(actual)?;
        let action = plan.action();
        let _control = self
            .shared
            .control
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let state = match self.shared.authoritative() {
            Ok(state) => state,
            Err(reason) => {
                self.fail(action, "inspect", &reason);
                return Err(reason);
            }
        };
        if let Err(reason) = plan.matches(&state, actual.target.version) {
            self.fail(action, "inspect", &reason);
            return Err(reason);
        }
        if !self.shared.owns_active(&state) {
            let reason = "执行实例已失效，禁止交接".to_string();
            self.fail(action, "inspect", &reason);
            return Err(reason);
        }
        let to_version = plan.to_version().to_string();
        let from_version = state.active_version.clone();
        let from_generation = state.generation;
        let to_generation = from_generation
            .checked_add(1)
            .ok_or_else(|| "交接代次已耗尽".to_string())?;
        let rollback_scope = plan.rollback_scope();
        self.shared.emit(
            &action.kind("started"),
            "started",
            Some(&self.decision_id),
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
            self.fail(action, "start", &error);
            return Err(error);
        };
        let (new_handle, new_process) = match spawn_worker(
            &program,
            &to_version,
            to_generation,
            self.shared.observer_address.as_deref(),
            self.shared.execution_observer.clone(),
        ) {
            Ok(started) => started,
            Err(error) => {
                let message = format!("执行进程 {to_version} 启动失败：{error}");
                self.fail(action, "start", "执行进程启动失败");
                return Err(message);
            }
        };
        self.shared.emit(
            &action.kind("worker_ready"),
            "ok",
            Some(&self.decision_id),
            vec![
                ("version", json!(to_version)),
                ("generation", json!(to_generation)),
                ("pid", json!(new_handle.pid)),
            ],
        );

        self.shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .paused = true;
        self.shared.emit(
            &action.kind("paused"),
            "ok",
            Some(&self.decision_id),
            vec![
                ("from_version", json!(from_version)),
                ("from_generation", json!(from_generation)),
            ],
        );

        let deadline = Instant::now() + Duration::from_secs(20);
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
                self.fail(action, "drain", "排空执行实例超时");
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
            let resolved = interruption.as_ref().is_some_and(|(generation, id)| {
                *generation == active_handle.generation
                    && matches!(
                        self.decisions.get(id),
                        Ok(Some(record))
                            if matches!(
                                record.status,
                                Status::Ready | Status::Succeeded | Status::Failed
                            )
                    )
            });
            if !resolved {
                self.shared.emit(
                    "handover.blocked",
                    "error",
                    Some(&self.decision_id),
                    vec![
                        ("stage", json!("drain")),
                        ("active_version", json!(active_handle.version)),
                        ("active_generation", json!(active_handle.generation)),
                        ("error", json!("当前执行实例结果未知，禁止切换")),
                    ],
                );
                self.fail(action, "drain", "当前执行实例结果未知，禁止切换");
                return Err("当前执行实例结果未知，禁止切换".into());
            }
        }
        self.shared.emit(
            &action.kind("drained"),
            "ok",
            Some(&self.decision_id),
            vec![
                ("from_version", json!(from_version)),
                ("from_generation", json!(from_generation)),
            ],
        );

        let next = HandoverState {
            generation: to_generation,
            active_version: to_version.clone(),
            active_pid: new_handle.pid,
            previous_version: Some(from_version.clone()),
            handover_decision_id: Some(self.decision_id.clone()),
            rollback_scope: plan.rollback_scope(),
        };
        let mut mutable = self
            .shared
            .mutable
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.shared.store.save_if_unchanged(&state, &next).is_err() {
            mutable.paused = false;
            self.shared.drained.notify_all();
            drop(mutable);
            self.shared.emit(
                &action.kind("failed"),
                "error",
                Some(&self.decision_id),
                vec![
                    ("stage", json!("persist")),
                    ("error", json!("交接记录写入失败")),
                    ("generation", json!(to_generation)),
                ],
            );
            return Err("交接记录写入失败".into());
        }
        let old = std::mem::replace(&mut mutable.active, new_process);
        mutable.retired.push(old);
        mutable.active_handle = new_handle.clone();
        mutable.state = next.clone();
        mutable.paused = false;
        mutable.last_interruption = None;
        self.shared.drained.notify_all();
        drop(mutable);
        self.shared.emit(
            &action.kind("persisted"),
            "ok",
            Some(&self.decision_id),
            vec![
                ("generation", json!(next.generation)),
                ("active_version", json!(next.active_version)),
                ("pid", json!(next.active_pid)),
            ],
        );
        self.shared.emit(
            &action.kind("switched"),
            "ok",
            Some(&self.decision_id),
            vec![
                ("from_version", json!(from_version)),
                ("to_version", json!(to_version)),
                ("generation", json!(to_generation)),
                ("pid", json!(new_handle.pid)),
            ],
        );
        self.shared.emit(
            &action.kind("completed"),
            "ok",
            Some(&self.decision_id),
            vec![
                ("from_version", json!(from_version)),
                ("to_version", json!(to_version)),
                ("generation", json!(to_generation)),
                ("pid", json!(new_handle.pid)),
                ("rollback_scope", json!(next.rollback_scope)),
            ],
        );
        Ok(())
    }
}

impl HandoverCapability<'_> {
    fn fail(&self, action: Action, stage: &'static str, error: &str) {
        self.shared.emit(
            &action.kind("failed"),
            "error",
            Some(&self.decision_id),
            vec![("stage", json!(stage)), ("error", json!(error))],
        );
    }
}

fn terminate(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

fn spawn_worker(
    program: &Path,
    version: &str,
    generation: u64,
    observer_address: Option<&str>,
    execution_observer: Arc<dyn ExecutionObserver>,
) -> Result<(ExecutionHandle, WorkerProcess), String> {
    let mut key = [0u8; 32];
    getrandom::fill(&mut key).map_err(|e| format!("生成执行服务密钥失败：{e}"))?;
    let mut command = Command::new(program);
    if let Some(address) = observer_address {
        command.env("FASTI_EXECUTION_OBSERVER", address);
    }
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
    let (read, line) = match receiver.recv_timeout(Duration::from_secs(5)) {
        Ok(result) => result,
        Err(_) => {
            terminate(&mut child);
            return Err("等待启动输出超时".into());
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
            "进程在就绪前退出".into()
        } else {
            format!("进程在就绪前退出：{detail}")
        });
    }
    let line = line.trim();
    let prefix = format!("execution-handover worker version={version} pid={pid} addr=");
    let Some(address) = line.strip_prefix(&prefix) else {
        terminate(&mut child);
        return Err(format!("意外启动输出：{line}"));
    };
    let address: SocketAddr = match address.parse() {
        Ok(address) => address,
        Err(_) => {
            terminate(&mut child);
            return Err("启动输出地址无效".into());
        }
    };
    if matches!(child.try_wait(), Ok(Some(_))) {
        return Err("进程在就绪前退出".into());
    }
    let client = ExecutionClient::new(address, key).with_observer(execution_observer);
    let handle = ExecutionHandle {
        version: version.into(),
        generation,
        pid,
        client: Arc::new(client),
    };
    Ok((handle, WorkerProcess::new(child)))
}

/// Entry point shared by the V1/V2 experiment worker binaries.
pub fn run_worker(version: &str) -> Result<(), String> {
    let mut key = [0u8; 32];
    std::io::stdin()
        .read_exact(&mut key)
        .map_err(|_| "需要通过私有管道提供执行服务密钥".to_string())?;
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .map_err(|e| format!("绑定执行服务失败：{e}"))?;
    let observer = match std::env::var("FASTI_EXECUTION_OBSERVER") {
        Ok(address) => {
            let observation =
                Observation::connect(address, Default::default()).unwrap_or_else(Observation::unavailable);
            Some(Arc::new(
                observation.agent(format!("executor-{version}-{}", std::process::id())),
            ) as Arc<dyn ExecutionObserver>)
        }
        Err(_) => None,
    };
    let address = listener
        .local_addr()
        .map_err(|e| format!("读取执行服务地址失败：{e}"))?;
    println!(
        "execution-handover worker version={version} pid={} addr={address}",
        std::process::id()
    );
    std::io::stdout()
        .flush()
        .map_err(|e| format!("刷新启动输出失败：{e}"))?;
    fasthi_loop::execution_authority::ipc::serve(listener, key, observer)
}

/// Minimal real observer process using the existing observation engine.
pub fn run_observer(directory: PathBuf) -> Result<(), String> {
    fs::create_dir_all(&directory).map_err(|e| format!("创建观察目录失败：{e}"))?;
    let observation = Observation::open_dir_with_config(
        &directory,
        ObservationConfig {
            sync_each: true,
            ..ObservationConfig::default()
        },
    )?;
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .map_err(|e| format!("绑定观察地址失败：{e}"))?;
    let address = listener
        .local_addr()
        .map_err(|e| format!("读取观察地址失败：{e}"))?;
    println!("handover-observer listening {address}");
    std::io::stdout()
        .flush()
        .map_err(|e| format!("刷新观察输出失败：{e}"))?;
    serve_tcp(listener, observation).map_err(|e| format!("观察服务失败：{e}"))
}
