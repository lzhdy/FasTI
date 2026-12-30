use super::{Call, Channel, Job};
use crate::authority_contracts::{
    millis, Authorization, Change, DecisionService, Execution, Receipt, Status,
};
use crate::execution_authority::Capability;
use std::{
    collections::BTreeMap,
    net::{SocketAddr, TcpStream},
    sync::Mutex,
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

struct Endpoint {
    address: SocketAddr,
    key: [u8; 32],
    interrupted: Option<String>,
}

impl Endpoint {
    fn connect(&self) -> Result<Channel, String> {
        if !self.address.ip().is_loopback() {
            return Err("执行服务只允许本机回环地址".into());
        }
        let stream = TcpStream::connect_timeout(&self.address, Duration::from_secs(3))
            .map_err(|_| "执行服务不可用")?;
        Channel::open(stream, &self.key, false)
    }
}

/// Use one client per independently paused growth domain. A failed session
/// cannot be retried implicitly, including after the worker is restarted.
pub struct ExecutionClient(Mutex<Endpoint>);

impl ExecutionClient {
    pub fn new(address: SocketAddr, key: [u8; 32]) -> Self {
        Self(Mutex::new(Endpoint {
            address,
            key,
            interrupted: None,
        }))
    }

    pub fn is_paused(&self) -> bool {
        self.0.try_lock().map_or(true, |e| e.interrupted.is_some())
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
        let mut endpoint = self.0.try_lock().map_err(|_| PAUSED)?;
        let id = endpoint.interrupted.as_deref().ok_or("没有待核实的执行")?;
        let record = decisions.get(id)?.ok_or("找不到中断的决策")?;
        if record.id != id || record.status == Status::Consumed {
            return Err("授权已消费或状态不明，须核实实际结果，禁止重放".into());
        }
        let next = Endpoint {
            address,
            key,
            interrupted: None,
        };
        // Authenticate without submitting any work.
        next.connect()?;
        *endpoint = next;
        Ok(record.status)
    }

    pub fn execute(
        &self,
        grant: &Authorization,
        decisions: &dyn DecisionService,
        registry: &CapabilityRegistry<'_>,
    ) -> Result<Execution, String> {
        let mut endpoint = self.0.try_lock().map_err(|_| PAUSED)?;
        if endpoint.interrupted.is_some() {
            return Err(PAUSED.into());
        }
        let mut state = Session::default();
        let wire = endpoint
            .connect()
            .and_then(|mut channel| state.exchange(&mut channel, grant, decisions, registry));
        if wire.is_err() || state.record_error.is_some() || state.uncertain {
            endpoint.interrupted = Some(grant.id.clone());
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
}

#[derive(Default)]
struct Session {
    actual: Option<Result<(), String>>,
    record_error: Option<String>,
    uncertain: bool,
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
        channel.send(&Job {
            grant: grant.clone(),
            matches,
        })?;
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
                    let consumed = decisions.consume(grant, &change);
                    rejected = consumed.is_err();
                    if rejected {
                        self.uncertain = !matches!(decisions.get(&grant.id),
                            Ok(Some(r)) if r.status != Status::Consumed);
                    }
                    channel.send(&consumed)?;
                    receipt = consumed.ok();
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
                    let outcome = if millis() >= grant.expires_at_ms {
                        Err("授权已过期，未执行变更".into())
                    } else if cap.current(&change).as_ref() != Ok(&change) {
                        Err("消费期间执行现场已变化".into())
                    } else {
                        cap.apply(&change, &acceptance)
                    };
                    self.actual = Some(outcome);
                    channel.send(self.actual.as_ref().unwrap())?;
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
