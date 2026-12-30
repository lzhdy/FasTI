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
};

#[derive(Serialize, Deserialize)]
struct Job {
    grant: Authorization,
    matches: Vec<String>,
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
}

impl Runtime {
    fn call<T: DeserializeOwned>(&self, call: Call) -> Result<T, String> {
        let mut channel = self.channel.borrow_mut();
        let reply = channel
            .send(&call)
            .and_then(|()| channel.recv::<Result<T, String>>());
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
        // Isolate malformed or interrupted sessions. No retry or result cache.
        let _ = handle(stream, &key, instance.as_ref(), observer.clone());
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
    let Job { grant, matches } = channel.recv()?;
    if grant.execution_instance.as_ref() != instance {
        channel.send(&Call::Finish(Err("执行实例与授权不匹配".into())))?;
        return Ok(());
    }
    let runtime = Runtime {
        channel: RefCell::new(channel),
        lost: Cell::new(false),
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
