//! Authenticated, one-shot execution sessions. The worker owns selection and
//! sequencing. The runtime owns the capability objects and the decision port.
mod channel;
mod client;
pub use client::{CapabilityRegistry, ExecutionClient};

/// Runtime entry for dispatching an authorized change through an execution domain.
/// Once installed, failures or pauses never fall back to in-process execution.
pub trait ExecutionEntry: Send + Sync {
    fn execute(
        &self,
        grant: &Authorization,
        decisions: &dyn DecisionService,
        registry: &CapabilityRegistry<'_>,
    ) -> Result<Execution, String>;
    fn is_paused(&self) -> bool;
    fn set_observer(&self, observer: Arc<dyn ExecutionObserver>);
}

/// Shared admission gate injected into every client owned by an execution domain.
/// It counts every execution attempt, including direct clients handed to callers,
/// before the request reaches the worker.
pub trait ExecutionGate: Send + Sync {
    fn enter(
        &self,
        pid: u32,
        grant: &Authorization,
        decisions: &dyn DecisionService,
    ) -> Result<(), String>;
    fn leave(&self, pid: u32);
}

use super::{Capability, ExecutionAuthority, ExecutionObserver};
use crate::authority_contracts::{
    Authorization, Change, DecisionPort, DecisionService, Execution, ExecutionInstance,
    ExecutionReport, Receipt,
};
use channel::Channel;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use std::{
    cell::{Cell, RefCell},
    net::{TcpListener, TcpStream},
    sync::Arc,
    time::Duration,
};

#[derive(Serialize, Deserialize)]
struct Job {
    grant: Authorization,
    matches: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    apply_budget: Option<Duration>,
}

#[derive(Serialize, Deserialize)]
enum Request {
    Job(Job),
    Control { grant: Authorization },
}

pub(crate) const CONTROL_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Serialize, Deserialize)]
pub(crate) enum ControlCall {
    Begin,
    SpawnTarget,
    Pause,
    Drain,
    PersistState,
    Activate,
    ConfirmActivation,
    Revert,
    RestoreAdmission,
    ReconcileMismatch,
    ReconcileUnknown,
    Switch,
    Finish(Result<(), String>),
}

#[derive(Serialize, Deserialize)]
pub(crate) enum ControlReply {
    Ack,
    Activated { reconciled: bool },
    ActivationNotApplied,
    Mismatch,
    Unknown { message: String },
    Error { message: String },
}

fn expect_ack(reply: ControlReply) -> Result<(), String> {
    match reply {
        ControlReply::Ack => Ok(()),
        ControlReply::Error { message } => Err(message),
        _ => Err("执行实例控制应答无效".into()),
    }
}

/// The active execution process owns the handover sequence. It requests each
/// primitive from the runtime and decides the next step from the replies.
pub(crate) fn drive_control(
    mut call: impl FnMut(ControlCall) -> Result<ControlReply, String>,
) -> Result<(), String> {
    expect_ack(call(ControlCall::Begin)?)?;
    expect_ack(call(ControlCall::SpawnTarget)?)?;
    expect_ack(call(ControlCall::Pause)?)?;
    expect_ack(call(ControlCall::Drain)?)?;
    expect_ack(call(ControlCall::PersistState)?)?;
    // Activation is reconciled through the durable effective instance, never
    // through the immediate acknowledgment alone.
    let _ = call(ControlCall::Activate)?;
    match call(ControlCall::ConfirmActivation)? {
        ControlReply::Activated { .. } => {
            expect_ack(call(ControlCall::Switch)?)?;
            expect_ack(call(ControlCall::RestoreAdmission)?)?;
            Ok(())
        }
        ControlReply::ActivationNotApplied => match call(ControlCall::Revert)? {
            ControlReply::Ack => Err("执行实例激活失败".into()),
            ControlReply::Error { message } => Err(message),
            _ => Err("执行实例控制应答无效".into()),
        },
        ControlReply::Mismatch => {
            expect_ack(call(ControlCall::ReconcileMismatch)?)?;
            Err("执行实例状态与交接计划不一致".into())
        }
        ControlReply::Unknown { message } => {
            expect_ack(call(ControlCall::ReconcileUnknown)?)?;
            Err(format!("无法确认执行实例实际代次：{message}"))
        }
        ControlReply::Error { message } => Err(message),
        ControlReply::Ack => Err("执行实例控制应答无效".into()),
    }
}

// One request-scoped capability discovery snapshot. No generic decision,
// catalog access or arbitrary host operation is available over this channel.
#[derive(Serialize, Deserialize)]
enum Call {
    Inspect(String),
    Consume(Change),
    Apply(String, Change, Value),
    Report(ExecutionReport),
    Finish(Result<(), String>),
}

struct Runtime {
    channel: RefCell<Channel>,
    lost: Cell<bool>,
    apply_budget: Option<Duration>,
}

impl Runtime {
    fn call<T: DeserializeOwned>(&self, call: Call) -> Result<T, String> {
        let mut channel = self.channel.borrow_mut();
        let reply = channel.send(&call).and_then(|()| match &call {
            Call::Apply(..) => match self.apply_budget {
                Some(budget) => channel.recv_apply_reply(budget),
                None => channel.recv(),
            },
            _ => channel.recv(),
        });
        reply.inspect_err(|_| self.lost.set(true))?
    }
}

impl DecisionPort for Runtime {
    fn consume(&self, _: &Authorization, actual: &Change) -> Result<Receipt, String> {
        self.call(Call::Consume(actual.clone()))
    }
    fn report(&self, report: ExecutionReport) -> Result<(), String> {
        self.call(Call::Report(report))
    }
}

struct RemoteCapability<'a> {
    name: String,
    runtime: &'a Runtime,
}

impl Capability for RemoteCapability<'_> {
    fn supports(&self, _: &Change) -> bool {
        // Only candidates discovered for the exact job were announced.
        true
    }
    fn current(&self, _: &Change) -> Result<Change, String> {
        self.runtime.call(Call::Inspect(self.name.clone()))
    }
    fn apply(&self, change: &Change, acceptance: &Value) -> Result<(), String> {
        self.runtime.call(Call::Apply(
            self.name.clone(),
            change.clone(),
            acceptance.clone(),
        ))
    }
}

/// The caller supplies a loopback-only listener and a private 32-byte deployment key.
/// No catalog, decision policy, persistent credentials or session state is loaded.
pub fn serve(
    listener: TcpListener,
    key: [u8; 32],
    observer: Option<Arc<dyn ExecutionObserver>>,
) -> Result<(), String> {
    serve_inner(listener, key, None, observer)
}

/// Serve an authenticated worker bound to one durable execution instance. Both peers must
/// declare the same identity, version and generation before any grant is processed.
pub fn serve_with_instance(
    listener: TcpListener,
    key: [u8; 32],
    instance: ExecutionInstance,
    observer: Option<Arc<dyn ExecutionObserver>>,
) -> Result<(), String> {
    if instance.identity.is_empty() || instance.version.is_empty() || instance.generation == 0 {
        return Err("执行实例配置无效".into());
    }
    serve_inner(listener, key, Some(instance), observer)
}

fn serve_inner(
    listener: TcpListener,
    key: [u8; 32],
    instance: Option<ExecutionInstance>,
    observer: Option<Arc<dyn ExecutionObserver>>,
) -> Result<(), String> {
    if !listener
        .local_addr()
        .map_err(|e| e.to_string())?
        .ip()
        .is_loopback()
    {
        return Err("执行服务只允许本机回环地址".into());
    }
    for stream in listener.incoming() {
        let stream = stream.map_err(|_| "执行服务监听失败")?;
        let instance = instance.clone();
        let observer = observer.clone();
        // Isolate malformed or interrupted sessions. A separate thread per
        // connection lets a control session drain while a job is still in flight.
        std::thread::spawn(move || {
            let _ = handle(stream, &key, instance.as_ref(), observer);
        });
    }
    Ok(())
}

fn handle(
    stream: TcpStream,
    key: &[u8; 32],
    instance: Option<&ExecutionInstance>,
    observer: Option<Arc<dyn ExecutionObserver>>,
) -> Result<(), String> {
    let mut channel = Channel::open(stream, key, true, instance)?;
    let request: Request = channel.recv()?;
    match request {
        Request::Job(job) => {
            if job.grant.execution_instance.as_ref() != instance {
                channel.send(&Call::Finish(Err("执行实例与授权不匹配".into())))?;
                return Ok(());
            }
            serve_job(channel, job, observer)
        }
        Request::Control { grant } => {
            if grant.execution_instance.as_ref() != instance {
                channel.send(&ControlCall::Finish(Err("执行实例与授权不匹配".into())))?;
                return Ok(());
            }
            channel.set_timeout(Some(CONTROL_TIMEOUT))?;
            let result = drive_control(|call| {
                channel.send(&call)?;
                channel.recv::<ControlReply>()
            });
            channel.send(&ControlCall::Finish(result))?;
            Ok(())
        }
    }
}

fn serve_job(
    channel: Channel,
    job: Job,
    observer: Option<Arc<dyn ExecutionObserver>>,
) -> Result<(), String> {
    let Job {
        grant,
        matches,
        apply_budget,
    } = job;
    let runtime = Runtime {
        channel: RefCell::new(channel),
        lost: Cell::new(false),
        apply_budget,
    };
    let candidates: Vec<_> = matches
        .into_iter()
        .map(|name| RemoteCapability {
            name,
            runtime: &runtime,
        })
        .collect();
    let capabilities: Vec<_> = candidates
        .iter()
        .map(|cap| cap as &dyn Capability)
        .collect();
    let mut authority = ExecutionAuthority::new(&runtime);
    if let Some(sink) = observer {
        authority = authority.with_observer(sink);
    }
    let result = authority.dispatch(&grant, &capabilities, || !runtime.lost.get());
    if !runtime.lost.get() {
        runtime
            .channel
            .borrow_mut()
            .send(&Call::Finish(result.map(|_| ())))?;
    }
    Ok(())
}
