use super::{
    Call, Channel, ControlCall, ControlReply, ExecutionGate, Job, Request, CONTROL_TIMEOUT,
};
use crate::authority_contracts::{
    millis, Authorization, Change, DecisionService, Execution, ExecutionInstance, Receipt, Status,
};
use crate::execution_authority::{Capability, ExecutionFact, ExecutionObserver};
use std::{
    collections::BTreeMap,
    net::{SocketAddr, TcpStream},
    sync::{Arc, Mutex},
    time::Duration,
};

const INVALID: &str = "执行 IPC 请求与当前授权或阶段不符";
const PAUSED: &str = "执行服务异常，相关成长已暂停";

/// Runtime-owned, borrowed registrations. Only matching names cross the wire.
#[derive(Default)]
pub struct CapabilityRegistry<'a>(BTreeMap<String, &'a dyn Capability>);

impl<'a> CapabilityRegistry<'a> {
    pub fn register(&mut self, name: &str, capability: &'a dyn Capability) -> Result<(), String> {
        if name.is_empty() || self.0.contains_key(name) {
            return Err("执行能力名称为空或重复".into());
        }
        self.0.insert(name.into(), capability);
        Ok(())
    }

    pub fn discover(&self, change: &Change) -> Vec<String> {
        self.0
            .iter()
            .filter(|(_, cap)| cap.supports(change))
            .map(|(name, _)| name.clone())
            .collect()
    }
}

#[derive(Clone)]
struct Config {
    address: SocketAddr,
    key: [u8; 32],
    instance: Option<ExecutionInstance>,
    pid: Option<u32>,
    gate: Option<Arc<dyn ExecutionGate>>,
}

impl Config {
    fn connect(&self) -> Result<Channel, String> {
        if !self.address.ip().is_loopback() {
            return Err("执行服务只允许本机回环地址".into());
        }
        let stream = TcpStream::connect_timeout(&self.address, Duration::from_secs(3))
            .map_err(|_| "执行服务不可用")?;
        Channel::open(stream, &self.key, false, self.instance.as_ref())
    }
}

struct State {
    interrupted: Option<String>,
    observer: Option<Arc<dyn ExecutionObserver>>,
}

struct GateGuard {
    gate: Option<Arc<dyn ExecutionGate>>,
    pid: u32,
}

impl Drop for GateGuard {
    fn drop(&mut self) {
        if let Some(gate) = &self.gate {
            gate.leave(self.pid);
        }
    }
}

/// Use one client per independently paused growth domain. A failed session
/// cannot be retried implicitly, including after the worker is restarted.
pub struct ExecutionClient {
    config: Mutex<Config>,
    state: Mutex<State>,
    session: Mutex<()>,
}

/// Runtime side of an active execution process' handover control session.
pub(crate) struct ControlLink {
    channel: Channel,
}

impl ControlLink {
    pub(crate) fn next(&mut self) -> Result<ControlCall, String> {
        self.channel.recv()
    }

    pub(crate) fn reply(&mut self, reply: &ControlReply) -> Result<(), String> {
        self.channel.send(reply)
    }
}

impl ExecutionClient {
    pub fn new(address: SocketAddr, key: [u8; 32]) -> Self {
        Self {
            config: Mutex::new(Config {
                address,
                key,
                instance: None,
                pid: None,
                gate: None,
            }),
            state: Mutex::new(State {
                interrupted: None,
                observer: None,
            }),
            session: Mutex::new(()),
        }
    }

    /// Bind this client to the execution instance it expects the authenticated worker to have.
    /// Unconfigured clients keep the legacy unbound behavior.
    pub fn with_instance(self, instance: ExecutionInstance) -> Self {
        self.config
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .instance = Some(instance);
        self
    }

    /// Record the process identity owning this client for admission accounting.
    pub fn with_pid(self, pid: u32) -> Self {
        self.config
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .pid = Some(pid);
        self
    }

    /// Runtime-side facts for delivery failures. Normal select/apply/report
    /// facts remain owned by the worker and are not duplicated here.
    pub fn with_observer(self, observer: Arc<dyn ExecutionObserver>) -> Self {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .observer = Some(observer);
        self
    }

    pub fn set_observer(&self, observer: Arc<dyn ExecutionObserver>) {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .observer = Some(observer);
    }

    /// Attach the execution domain's admission gate to this client. Every
    /// execution attempt, including direct client use, passes through it.
    pub fn set_gate(&self, gate: Arc<dyn ExecutionGate>) {
        self.config
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .gate = Some(gate);
    }

    fn emit(
        observer: Option<&Arc<dyn ExecutionObserver>>,
        grant: &Authorization,
        stage: &'static str,
        status: &'static str,
        error: Option<&'static str>,
    ) {
        let Some(observer) = observer else {
            return;
        };
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            observer.record(ExecutionFact {
                decision_id: grant.decision_id(),
                target: &grant.change.target,
                operation: &grant.change.operation,
                stage,
                status,
                error,
            })
        }));
    }

    /// Whether the delivery state is interrupted or a session is in progress.
    pub fn is_paused(&self) -> bool {
        if self.session.try_lock().is_err() {
            return true;
        }
        self.is_interrupted()
    }

    /// Only the durable delivery interruption flag, excluding an active session.
    pub fn is_interrupted(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .interrupted
            .is_some()
    }

    /// Restore a durable unresolved delivery interruption after a runtime restart.
    /// The client stays paused until the decision is reconciled or replaced.
    pub(crate) fn interrupt_for_recovery(&self, decision_id: &str) {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .interrupted = Some(decision_id.to_string());
    }

    /// Authenticate the configured worker and verify its bound execution instance
    /// without submitting any work or consuming an authorization.
    pub fn authenticate(&self) -> Result<(), String> {
        let _session = self.session.try_lock().map_err(|_| PAUSED)?;
        if self.is_interrupted() {
            return Err(PAUSED.into());
        }
        let config = self
            .config
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        drop(config.connect()?);
        Ok(())
    }

    /// Explicitly reconcile the interrupted decision before changing endpoints.
    /// Ready permits another explicit dispatch. Consumed without a terminal
    /// record needs operator reconciliation and cannot resume here.
    pub fn reconnect(
        &self,
        address: SocketAddr,
        key: [u8; 32],
        decisions: &dyn DecisionService,
    ) -> Result<Status, String> {
        let _session = self.session.try_lock().map_err(|_| PAUSED)?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = state
            .interrupted
            .as_deref()
            .ok_or("没有待核实的执行")?
            .to_string();
        let record = decisions.get(&id)?.ok_or("找不到中断的决策")?;
        if record.id != id || record.status == Status::Consumed {
            return Err("授权已消费或状态不明，须核实实际结果，禁止重放".into());
        }
        let mut config = self
            .config
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let next = Config {
            address,
            key,
            ..config.clone()
        };
        // Authenticate without submitting any work.
        next.connect()?;
        *config = next;
        state.interrupted = None;
        Ok(record.status)
    }

    /// Open a control connection to the active execution process. The process
    /// drives the handover sequence; the runtime only answers its requests.
    pub(crate) fn connect_control(&self, grant: Authorization) -> Result<ControlLink, String> {
        let config = self
            .config
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if grant.execution_instance.as_ref() != config.instance.as_ref() {
            return Err("执行实例与授权不匹配".into());
        }
        let mut channel = config.connect()?;
        channel.set_timeout(Some(CONTROL_TIMEOUT))?;
        channel.send(&Request::Control { grant })?;
        Ok(ControlLink { channel })
    }

    pub fn execute(
        &self,
        grant: &Authorization,
        decisions: &dyn DecisionService,
        registry: &CapabilityRegistry<'_>,
    ) -> Result<Execution, String> {
        let _session = self.session.try_lock().map_err(|_| PAUSED)?;
        let observer = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.interrupted.is_some() {
                return Err(PAUSED.into());
            }
            state.observer.clone()
        };
        let config = self
            .config
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if grant.execution_instance.as_ref() != config.instance.as_ref() {
            Self::emit(
                observer.as_ref(),
                grant,
                "instance",
                "error",
                Some("执行实例与授权不匹配"),
            );
            return Err("执行实例与授权不匹配".into());
        }
        let pid = config.pid.unwrap_or(0);
        if let Some(gate) = &config.gate {
            gate.enter(pid, grant, decisions)?;
        }
        let _leave = GateGuard {
            gate: config.gate.clone(),
            pid,
        };
        let mut state = Session::default();
        let wire = config
            .connect()
            .and_then(|mut channel| state.exchange(&mut channel, grant, decisions, registry));
        if wire.is_err() {
            Self::observe_interruption(observer.as_ref(), grant, &state);
        }
        if wire.is_err() || state.record_error.is_some() || state.uncertain {
            self.state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .interrupted = Some(grant.id.clone());
        }
        match (wire, state.actual) {
            // Even if the last acknowledgment was lost, the runtime knows the
            // real local result. Never turn successful publication into failure.
            (Err(error), Some(result)) => Ok(Execution {
                result,
                record_error: Some(format!("{PAUSED}：{error}")),
            }),
            (Err(error), None) => Err(format!("{PAUSED}：{error}")),
            (Ok(Err(error)), _) => Err(error),
            (Ok(Ok(())), Some(result)) => Ok(Execution {
                result,
                record_error: state.record_error,
            }),
            _ => Err(INVALID.into()),
        }
    }

    fn observe_interruption(
        observer: Option<&Arc<dyn ExecutionObserver>>,
        grant: &Authorization,
        state: &Session,
    ) {
        if let Some(result) = &state.actual {
            if !state.apply_started {
                Self::emit(
                    observer,
                    grant,
                    "delivery",
                    "not_executed",
                    Some("执行前置条件未满足，未实施变更"),
                );
                return;
            }
            // If the apply reply may have reached the worker, its normal apply
            // fact already exists. Otherwise preserve the real local outcome here.
            if !state.apply_reply_sent {
                Self::emit(
                    observer,
                    grant,
                    "apply",
                    if result.is_ok() { "ok" } else { "error" },
                    result.is_err().then_some("执行能力实施变更失败"),
                );
            }
            Self::emit(
                observer,
                grant,
                "delivery",
                "interrupted",
                Some("执行结果已确认，后续交付中断，禁止重放"),
            );
        } else if state.consumed || state.uncertain {
            Self::emit(
                observer,
                grant,
                "unknown",
                "unknown",
                Some("执行交付中断，授权消费或实施结果未知，禁止重放"),
            );
        } else {
            Self::emit(
                observer,
                grant,
                "delivery",
                "not_executed",
                Some("执行服务连接或交付失败，未实施变更"),
            );
        }
    }
}

#[derive(Default)]
struct Session {
    actual: Option<Result<(), String>>,
    record_error: Option<String>,
    uncertain: bool,
    consumed: bool,
    apply_started: bool,
    apply_reply_sent: bool,
}

impl Session {
    // The runtime validates every callback independently. An authenticated
    // worker cannot choose another grant, capability, payload, or report.
    fn exchange(
        &mut self,
        channel: &mut Channel,
        grant: &Authorization,
        decisions: &dyn DecisionService,
        registry: &CapabilityRegistry<'_>,
    ) -> Result<Result<(), String>, String> {
        let matches = registry.discover(&grant.change);
        let unique = match matches.as_slice() {
            [name] => Some((name.clone(), registry.0[name])),
            _ => None,
        };
        channel.send(&Request::Job(Job {
            grant: grant.clone(),
            matches,
            apply_budget: unique.as_ref().and_then(|(_, cap)| cap.apply_budget()),
        }))?;
        let mut inspected = false;
        let mut receipt: Option<Receipt> = None;
        let mut reported = false;
        let mut rejected = false;
        loop {
            let call = channel.recv::<Call>()?;
            if let Call::Finish(result) = call {
                if result.is_ok() != reported || (receipt.is_some() && !reported) {
                    return Err(INVALID.into());
                }
                return Ok(result);
            }
            if rejected || reported {
                return Err(INVALID.into());
            }
            let (name, cap) = unique.as_ref().ok_or(INVALID)?;
            match call {
                Call::Inspect(slot) if !inspected && &slot == name => {
                    let current = cap.current(&grant.change);
                    inspected = current.as_ref().is_ok_and(|change| *change == grant.change);
                    rejected = !inspected;
                    channel.send(&current)?;
                }
                Call::Consume(change)
                    if inspected && receipt.is_none() && change == grant.change =>
                {
                    let consumed = if grant.execution_instance.is_some() {
                        decisions.consume_for_instance(grant, &change)
                    } else {
                        decisions.consume(grant, &change)
                    };
                    rejected = consumed.is_err();
                    if rejected {
                        self.uncertain = !matches!(decisions.get(&grant.id),
                            Ok(Some(r)) if r.status != Status::Consumed);
                    }
                    channel.send(&consumed)?;
                    receipt = consumed.ok();
                    self.consumed = receipt.is_some();
                    if receipt.as_ref().is_some_and(|r| r.id != grant.id) {
                        return Err(INVALID.into());
                    }
                }
                Call::Apply(slot, change, acceptance)
                    if receipt.is_some()
                        && self.actual.is_none()
                        && &slot == name
                        && change == grant.change
                        && acceptance == grant.acceptance =>
                {
                    let instance_valid = decisions
                        .confirm_execution_instance(grant.execution_instance.as_ref())
                        .is_ok();
                    let outcome = if millis() >= grant.expires_at_ms {
                        Err("授权已过期，未执行变更".into())
                    } else if !instance_valid {
                        Err("执行实例已失效，未实施变更".into())
                    } else if cap.current(&change).as_ref() != Ok(&change) {
                        Err("消费期间执行现场已变化".into())
                    } else {
                        self.apply_started = true;
                        cap.apply(&change, &acceptance)
                    };
                    self.actual = Some(outcome);
                    channel.send(self.actual.as_ref().unwrap())?;
                    self.apply_reply_sent = true;
                }
                Call::Report(report) => {
                    let expected = receipt.as_ref().ok_or(INVALID)?;
                    if expected.id != report.receipt.id || expected.token != report.receipt.token {
                        return Err(INVALID.into());
                    }
                    if self.actual.is_none()
                        && millis() >= grant.expires_at_ms
                        && report.result.is_err()
                    {
                        self.actual = Some(report.result.clone());
                    }
                    if self.actual.as_ref() != Some(&report.result) {
                        return Err(INVALID.into());
                    }
                    let acknowledgment = decisions.report(report);
                    reported = true;
                    self.record_error = acknowledgment.clone().err();
                    channel.send(&acknowledgment)?;
                }
                _ => return Err(INVALID.into()),
            }
        }
    }
}

impl super::ExecutionEntry for ExecutionClient {
    fn execute(
        &self,
        grant: &Authorization,
        decisions: &dyn DecisionService,
        registry: &CapabilityRegistry<'_>,
    ) -> Result<Execution, String> {
        ExecutionClient::execute(self, grant, decisions, registry)
    }

    fn is_paused(&self) -> bool {
        ExecutionClient::is_paused(self)
    }

    fn set_observer(&self, observer: Arc<dyn ExecutionObserver>) {
        ExecutionClient::set_observer(self, observer);
    }
}
