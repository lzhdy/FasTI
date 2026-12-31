//! FasTI 横向观察系统：只接收模块主动暴露的事实，不读取会话正文、不评分、不决策。
//!
//! 内核不依赖本模块。Agent 侧通过公开 `LoopSink` 接入；任务和工具存储使用只读装饰器，
//! Host 与工具目录通过各自的公开生命周期出口接入。观察写入失败只形成缺口和健康状态，
//! 不向 Agent Loop 抛回错误。

mod agent;
mod facts;
#[cfg(feature = "host")]
mod host;
mod store;
mod transport;

#[cfg(feature = "task-runtime")]
mod task;
#[cfg(feature = "tool-management")]
mod tools;
#[cfg(all(
    feature = "tool-management",
    feature = "decision-authority",
    feature = "execution-authority"
))]
mod trials;
#[cfg(feature = "task-runtime")]
pub use task::{ObservedTaskExecutor, ObservedTaskStore};

pub use agent::{AgentObservation, ObservedLoopSink};
pub use facts::{
    ErrorDetail, Fact, FactPage, FactQuery, InvalidRecord, ObservationHealth, RecordGap, Retention,
    SubscriptionItem,
};
#[cfg(feature = "host")]
pub use host::HostObservation;
pub use store::{FactStore, JsonlFactStore, MemoryFactStore};
pub use transport::{
    serve_tcp, FactQueryTransport, FactTransport, ObservationRequest, ObservationResponse,
    PublishAck, TcpFactTransport, TransportBatch, FACT_TRANSPORT_PROTOCOL,
};

use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value};
use tokio::sync::{broadcast, Notify};

/// 观察记录策略。默认不记录任务 / 存储的每次只读扫描；错误始终保留。
#[derive(Debug, Clone)]
pub struct ObservationConfig {
    /// 每条 JSONL 写入后 fsync；默认 false，掉电、系统崩溃或存储故障可能丢失未同步写入。
    pub sync_each: bool,
    /// 记录每次模型请求前的会话投影消息数；不记录消息正文。
    pub record_session_reads: bool,
    /// 任务存储读取是否也产生事实。高频快照读取默认关闭。
    pub record_task_reads: bool,
    /// 错误文案最大字符数；超长截断。
    pub max_error_chars: usize,
    /// 打开观察器时执行一次保留期清理；`None` 表示不自动清理。
    pub retention: Option<Retention>,
    /// 后台写线程之前的有界消息队列容量；满后丢弃新事实并形成可见缺口。
    pub queue_capacity: usize,
    /// 远程传输单批事实的总尝试次数（含首次）；失败后仍按来源序号形成缺口。
    pub transport_attempts: usize,
    /// 远程传输两次尝试之间的退避时间。
    pub transport_retry_delay_ms: u64,
}

impl Default for ObservationConfig {
    fn default() -> Self {
        Self {
            sync_each: false,
            record_session_reads: true,
            record_task_reads: false,
            max_error_chars: 1600,
            retention: None,
            queue_capacity: 4096,
            transport_attempts: 3,
            transport_retry_delay_ms: 100,
        }
    }
}

/// 模块事件的构造参数。`kind` 与 `data` 完全开放，未来模块无需修改观察器枚举。
#[derive(Debug, Clone, Default)]
pub struct FactEvent {
    pub kind: String,
    pub status: String,
    pub operation_id: Option<String>,
    pub parent_id: Option<String>,
    pub caused_by: Option<String>,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    pub turn: Option<u64>,
    pub step: Option<u64>,
    pub request_id: Option<u64>,
    pub attempt: Option<u32>,
    pub call_id: Option<String>,
    pub error: Option<ErrorDetail>,
    pub data: Map<String, Value>,
}

impl FactEvent {
    pub fn new(kind: impl Into<String>, status: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            status: status.into(),
            ..Self::default()
        }
    }

    pub fn operation(mut self, id: impl Into<String>) -> Self {
        self.operation_id = Some(id.into());
        self
    }

    pub fn parent(mut self, id: impl Into<String>) -> Self {
        self.parent_id = Some(id.into());
        self
    }

    pub fn caused_by(mut self, id: impl Into<String>) -> Self {
        self.caused_by = Some(id.into());
        self
    }

    pub fn correlation(mut self, correlation: &Correlation) -> Self {
        self.run_id = correlation.run_id.clone();
        self.parent_id = correlation.parent_id.clone();
        self.caused_by = correlation.caused_by.clone();
        self.session_id = correlation.session_id.clone();
        self.turn = correlation.turn;
        self.step = correlation.step;
        self.request_id = correlation.request_id;
        self.attempt = correlation.attempt;
        self.call_id = correlation.call_id.clone();
        self
    }

    pub fn error(mut self, error: ErrorDetail) -> Self {
        self.error = Some(error);
        self
    }

    pub fn data(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.data.insert(key.into(), value.into());
        self
    }
}

/// 外部模块显式提供的关联；禁止用全局当前 Step 或时间戳补全。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Correlation {
    pub run_id: Option<String>,
    pub parent_id: Option<String>,
    pub caused_by: Option<String>,
    pub session_id: Option<String>,
    pub turn: Option<u64>,
    pub step: Option<u64>,
    pub request_id: Option<u64>,
    pub attempt: Option<u32>,
    pub call_id: Option<String>,
}

/// 一个模块实例的事实源。每个 Source 拥有独立、连续的 source_seq。
#[derive(Clone)]
pub struct Source {
    observation: Observation,
    module: String,
    instance: String,
    state: Arc<SourceState>,
}

impl Source {
    pub fn module(&self) -> &str {
        &self.module
    }

    pub fn instance(&self) -> &str {
        &self.instance
    }

    pub fn emit(&self, mut event: FactEvent) {
        if event.operation_id.is_none() {
            event.operation_id = Some(new_operation_id("op"));
        }
        self.observation.write(self, event);
    }
}

enum WriterMsg {
    Append {
        facts: Vec<Fact>,
        source_key: String,
        source_module: String,
        source_instance: String,
        source_seq: u64,
    },
    Prune {
        before_ms: u64,
        keep_errors_and_gaps: bool,
        reply: std::sync::mpsc::Sender<Result<usize, String>>,
    },
    Flush(std::sync::mpsc::Sender<()>),
    Ingest {
        batch: TransportBatch,
        reply: std::sync::mpsc::Sender<Result<PublishAck, String>>,
    },
    Shutdown(std::sync::mpsc::SyncSender<()>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeliveryCertainty {
    /// 事实在发送前已确定丢弃，或接收端有完整历史可确认区间内没有该序号。
    ConfirmedMissing,
    /// 发送结果未知，例如请求可能已落盘但确认在回程丢失。
    Unknown,
}

impl DeliveryCertainty {
    fn as_str(self) -> &'static str {
        match self {
            Self::ConfirmedMissing => "confirmed_missing",
            Self::Unknown => "unknown",
        }
    }

    fn merge(self, other: Self) -> Self {
        if self == Self::Unknown || other == Self::Unknown {
            Self::Unknown
        } else {
            Self::ConfirmedMissing
        }
    }

    fn from_gap_data(value: Option<&serde_json::Value>) -> Self {
        match value.and_then(serde_json::Value::as_str) {
            Some("confirmed_missing") => Self::ConfirmedMissing,
            // 旧版本没有 delivery 字段时，无法区分确定丢弃与确认丢失，
            // 按未知处理；后续完整历史仍可将其调和为确认缺口。
            _ => Self::Unknown,
        }
    }
}

#[derive(Clone)]
struct PendingGap {
    range: RecordGap,
    delivery: DeliveryCertainty,
}

struct SourceState {
    next_seq: AtomicU64,
    emit_lock: Mutex<()>,
}

#[derive(Default)]
struct ObservationBackends {
    store: Option<Arc<Mutex<Box<dyn FactStore>>>>,
    query_transport: Option<Arc<Mutex<Box<dyn FactQueryTransport>>>>,
    sender: Option<std::sync::mpsc::SyncSender<WriterMsg>>,
}

struct Inner {
    external_handles: AtomicUsize,
    next_id: AtomicU64,
    producer_id: String,
    sources: Mutex<HashMap<String, Arc<SourceState>>>,
    store: Option<Arc<Mutex<Box<dyn FactStore>>>>,
    query_transport: Option<Arc<Mutex<Box<dyn FactQueryTransport>>>>,
    sender: Option<std::sync::mpsc::SyncSender<WriterMsg>>,
    writer: Mutex<Option<std::thread::JoinHandle<()>>>,
    pending_gaps: Mutex<HashMap<String, Vec<PendingGap>>>,
    write_failures: AtomicU64,
    dropped_facts: AtomicU64,
    last_error: Mutex<Option<String>>,
    open_warnings: Vec<InvalidRecord>,
    notify: Notify,
    gap_tx: broadcast::Sender<RecordGap>,
    config: ObservationConfig,
    gap_seq: AtomicU64,
}

/// 观察器句柄可 Clone，共享同一存储与健康状态。
pub struct Observation {
    inner: Arc<Inner>,
}

impl Clone for Observation {
    fn clone(&self) -> Self {
        self.inner.external_handles.fetch_add(1, Ordering::AcqRel);
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl Observation {
    pub fn open_dir(directory: impl AsRef<Path>) -> Result<Self, String> {
        Self::open_dir_with_config(directory, ObservationConfig::default())
    }

    pub fn open_dir_with_config(
        directory: impl AsRef<Path>,
        config: ObservationConfig,
    ) -> Result<Self, String> {
        let path = directory.as_ref().join("facts.jsonl");
        let store = JsonlFactStore::open(path, config.sync_each)?;
        Self::with_store(Box::new(store), config)
    }

    pub fn with_store(
        store: Box<dyn FactStore>,
        config: ObservationConfig,
    ) -> Result<Self, String> {
        let next_id = store.latest_id()?.saturating_add(1);
        let open_warnings = store
            .query(&FactQuery::new().limit(1))
            .map(|page| page.invalid_records)
            .unwrap_or_default();
        let seen = load_replay_index(store.as_ref())?;
        let next_gap_seq = seen.next_gap_seq;
        let (gap_tx, _) = broadcast::channel(256);
        let store: Arc<Mutex<Box<dyn FactStore>>> = Arc::new(Mutex::new(store));
        let capacity = config.queue_capacity.max(1);
        let (sender, receiver) = std::sync::mpsc::sync_channel(capacity);
        let observation = Self::new_inner(
            next_id,
            new_operation_id("producer"),
            ObservationBackends {
                store: Some(store.clone()),
                sender: Some(sender),
                ..ObservationBackends::default()
            },
            gap_tx,
            open_warnings,
            config,
        );
        observation
            .inner
            .gap_seq
            .store(next_gap_seq, Ordering::Relaxed);
        Self::spawn_writer(&observation, Some(store), None, seen, receiver)?;
        if let Some(retention) = observation.inner.config.retention {
            let now = now_ms();
            let before = now.saturating_sub(retention.max_age_ms);
            if let Err(error) = observation.prune_before(before, retention.keep_errors_and_gaps) {
                *observation.inner.last_error.lock().expect("观察错误锁中毒") = Some(error);
            }
        }
        Ok(observation)
    }

    /// 使用自定义远程传输。查询适配器可以与写入传输不同；不支持远程查询时传 `None`。
    pub fn with_transport(
        transport: Box<dyn FactTransport>,
        query_transport: Option<Box<dyn FactQueryTransport>>,
        config: ObservationConfig,
    ) -> Result<Self, String> {
        let (gap_tx, _) = broadcast::channel(256);
        let capacity = config.queue_capacity.max(1);
        let (sender, receiver) = std::sync::mpsc::sync_channel(capacity);
        let query_transport = query_transport
            .map(|transport| Arc::new(Mutex::new(transport)))
            .map(|transport| transport as Arc<Mutex<Box<dyn FactQueryTransport>>>);
        let observation = Self::new_inner(
            1,
            new_operation_id("producer"),
            ObservationBackends {
                query_transport,
                sender: Some(sender),
                ..ObservationBackends::default()
            },
            gap_tx,
            Vec::new(),
            config,
        );
        Self::spawn_writer(
            &observation,
            None,
            Some(transport),
            ReplayIndex {
                next_gap_seq: 1,
                ..ReplayIndex::default()
            },
            receiver,
        )?;
        Ok(observation)
    }

    /// 连接独立的 `fasti-observer` 或其他兼容 TCP 接收端。
    pub fn connect(address: impl Into<String>, config: ObservationConfig) -> Result<Self, String> {
        let address = address.into();
        let writer = TcpFactTransport::new(address.clone());
        let query = TcpFactTransport::new(address);
        Self::with_transport(Box::new(writer), Some(Box::new(query)), config)
    }

    fn spawn_writer(
        observation: &Observation,
        store: Option<Arc<Mutex<Box<dyn FactStore>>>>,
        mut transport: Option<Box<dyn FactTransport>>,
        mut seen: ReplayIndex,
        receiver: std::sync::mpsc::Receiver<WriterMsg>,
    ) -> Result<(), String> {
        let weak = Arc::downgrade(&observation.inner);
        let handle = std::thread::Builder::new()
            .name("fasti-observability-writer".into())
            .spawn(move || {
                let mut shutdown_ack = None;
                while let Ok(message) = receiver.recv() {
                    let Some(inner) = weak.upgrade() else {
                        break;
                    };
                    match message {
                        WriterMsg::Append {
                            facts,
                            source_key,
                            source_module,
                            source_instance,
                            source_seq,
                        } => {
                            let (facts, persisted_gaps) =
                                prepare_append(&inner, facts, &source_key, source_seq);
                            let delivery = if transport.is_some() {
                                DeliveryCertainty::Unknown
                            } else {
                                DeliveryCertainty::ConfirmedMissing
                            };
                            let result = if let Some(store) = &store {
                                let mut store = store.lock().expect("观察存储锁中毒");
                                let result = store.append(&facts);
                                if result.is_ok() {
                                    for fact in &facts {
                                        seen.remember(fact);
                                    }
                                }
                                result
                            } else if let Some(transport) = transport.as_mut() {
                                let batch = TransportBatch::new(inner.producer_id.clone(), facts);
                                publish_with_retries(transport.as_mut(), &batch, &inner.config)
                                    .map(|_| ())
                            } else {
                                Err("观察后端不可用".into())
                            };
                            match result {
                                Ok(()) => {
                                    recover_append(
                                        &inner,
                                        &source_key,
                                        source_seq,
                                        &persisted_gaps,
                                    );
                                    inner.notify.notify_waiters();
                                }
                                Err(error) => record_failure_inner(
                                    &inner,
                                    &source_module,
                                    &source_instance,
                                    &source_key,
                                    source_seq,
                                    &error,
                                    delivery,
                                ),
                            }
                        }
                        WriterMsg::Prune {
                            before_ms,
                            keep_errors_and_gaps,
                            reply,
                        } => {
                            let result = match &store {
                                Some(store) => store
                                    .lock()
                                    .expect("观察存储锁中毒")
                                    .prune(before_ms, keep_errors_and_gaps),
                                None => Err("远程观察传输不支持本地保留期清理".into()),
                            };
                            let _ = reply.send(result);
                        }
                        WriterMsg::Flush(reply) => {
                            let _ = reply.send(());
                        }
                        WriterMsg::Ingest { batch, reply } => {
                            let result = match &store {
                                Some(store) => ingest_batch(&inner, store, &mut seen, batch),
                                None => Err("当前观察器没有可接收事实的本地存储".into()),
                            };
                            if result.is_ok() {
                                inner.notify.notify_waiters();
                            }
                            let _ = reply.send(result);
                        }
                        WriterMsg::Shutdown(ack) => {
                            shutdown_ack = Some(ack);
                            break;
                        }
                    }
                }
                drop(store);
                drop(transport);
                if let Some(ack) = shutdown_ack {
                    let _ = ack.send(());
                }
            })
            .map_err(|error| format!("启动观察写线程失败：{error}"))?;
        *observation.inner.writer.lock().expect("观察写线程锁中毒") = Some(handle);
        Ok(())
    }

    /// 接收一个跨进程批次，按生产者来源身份幂等写入。
    pub fn ingest(&self, batch: TransportBatch) -> Result<PublishAck, String> {
        let Some(sender) = &self.inner.sender else {
            return Err("观察接收写线程不可用".into());
        };
        let (reply, receiver) = std::sync::mpsc::channel();
        sender
            .send(WriterMsg::Ingest { batch, reply })
            .map_err(|_| "观察接收写线程已停止".to_string())?;
        receiver
            .recv()
            .map_err(|_| "观察接收写线程未返回结果".to_string())?
    }

    /// 存储打开失败时的降级句柄：保留健康状态和实时缺口通知，但不伪装成已持久化。
    pub fn unavailable(error: impl Into<String>) -> Self {
        let (gap_tx, _) = broadcast::channel(256);
        let message = sanitize(&error.into(), 1600);
        let observation = Self::new_inner(
            1,
            new_operation_id("producer"),
            ObservationBackends::default(),
            gap_tx,
            Vec::new(),
            ObservationConfig::default(),
        );
        *observation.inner.last_error.lock().expect("观察错误锁中毒") = Some(message);
        observation
    }

    fn new_inner(
        next_id: u64,
        producer_id: String,
        backends: ObservationBackends,
        gap_tx: broadcast::Sender<RecordGap>,
        open_warnings: Vec<InvalidRecord>,
        config: ObservationConfig,
    ) -> Self {
        let ObservationBackends {
            store,
            query_transport,
            sender,
        } = backends;
        Self {
            inner: Arc::new(Inner {
                external_handles: AtomicUsize::new(1),
                next_id: AtomicU64::new(next_id),
                producer_id,
                sources: Mutex::new(HashMap::new()),
                store,
                query_transport,
                sender,
                writer: Mutex::new(None),
                pending_gaps: Mutex::new(HashMap::new()),
                write_failures: AtomicU64::new(0),
                dropped_facts: AtomicU64::new(0),
                last_error: Mutex::new(None),
                open_warnings,
                notify: Notify::new(),
                gap_tx,
                config,
                gap_seq: AtomicU64::new(1),
            }),
        }
    }

    pub fn source(&self, module: impl Into<String>, instance: impl Into<String>) -> Source {
        let module = module.into();
        let instance = instance.into();
        let key = source_key(&module, &instance);
        let state = self
            .inner
            .sources
            .lock()
            .expect("观察来源锁中毒")
            .entry(key)
            .or_insert_with(|| {
                Arc::new(SourceState {
                    next_seq: AtomicU64::new(1),
                    emit_lock: Mutex::new(()),
                })
            })
            .clone();
        Source {
            observation: self.clone(),
            module,
            instance,
            state,
        }
    }

    pub fn agent(&self, session_id: impl Into<String>) -> AgentObservation {
        AgentObservation::new(self.clone(), session_id.into())
    }

    pub fn query(&self, query: &FactQuery) -> Result<FactPage, String> {
        self.flush()?;
        if let Some(store) = &self.inner.store {
            return store.lock().expect("观察存储锁中毒").query(query);
        }
        if let Some(transport) = &self.inner.query_transport {
            return transport.lock().expect("观察查询传输锁中毒").query(query);
        }
        Err("观察查询接口不可用".into())
    }

    /// 等待调用前已入队的写入完成；只阻塞查询 / 维护调用者，不阻塞事实生产端。
    pub fn flush(&self) -> Result<(), String> {
        let Some(sender) = &self.inner.sender else {
            return if self.inner.store.is_some() || self.inner.query_transport.is_some() {
                Ok(())
            } else {
                Err("观察后端不可用".into())
            };
        };
        let (reply, receiver) = std::sync::mpsc::channel();
        sender
            .send(WriterMsg::Flush(reply))
            .map_err(|_| "观察写线程已停止".to_string())?;
        receiver
            .recv()
            .map_err(|_| "观察写线程未返回刷新结果".to_string())
    }

    pub fn subscribe(&self, after_id: u64) -> FactSubscription {
        FactSubscription {
            observation: self.clone(),
            after_id,
            buffer: std::collections::VecDeque::new(),
            gaps: self.inner.gap_tx.subscribe(),
        }
    }

    pub fn health(&self) -> ObservationHealth {
        let mut gaps: Vec<_> = self
            .inner
            .pending_gaps
            .lock()
            .expect("观察缺口锁中毒")
            .values()
            .flatten()
            .map(|gap| gap.range.clone())
            .collect();
        gaps.sort_by(|left, right| {
            left.source_module
                .cmp(&right.source_module)
                .then_with(|| left.source_instance.cmp(&right.source_instance))
                .then_with(|| left.from_seq.cmp(&right.from_seq))
                .then_with(|| left.to_seq.cmp(&right.to_seq))
        });
        ObservationHealth {
            write_failures: self.inner.write_failures.load(Ordering::Relaxed),
            dropped_facts: self.inner.dropped_facts.load(Ordering::Relaxed),
            gaps,
            last_error: self
                .inner
                .last_error
                .lock()
                .expect("观察错误锁中毒")
                .clone(),
            open_warnings: self.inner.open_warnings.clone(),
        }
    }

    /// 清理指定时间之前的正常事实；返回删除条数。坏行存在时拒绝清理。
    pub fn prune_before(
        &self,
        before_ms: u64,
        keep_errors_and_gaps: bool,
    ) -> Result<usize, String> {
        let Some(sender) = &self.inner.sender else {
            return Err("观察存储不可用".into());
        };
        let (reply, receiver) = std::sync::mpsc::channel();
        sender
            .send(WriterMsg::Prune {
                before_ms,
                keep_errors_and_gaps,
                reply,
            })
            .map_err(|_| "观察写线程已停止".to_string())?;
        receiver
            .recv()
            .map_err(|_| "观察写线程未返回清理结果".to_string())?
    }

    fn write(&self, source: &Source, event: FactEvent) {
        let error = event.error.map(|error| ErrorDetail {
            code: error.code,
            message: sanitize(&error.message, self.inner.config.max_error_chars),
        });
        let mut fact = Fact {
            id: 0,
            producer_id: Some(self.inner.producer_id.clone()),
            run_id: event.run_id,
            operation_id: event.operation_id.unwrap_or_else(|| new_operation_id("op")),
            parent_id: event.parent_id,
            caused_by: event.caused_by,
            session_id: event.session_id,
            turn: event.turn,
            step: event.step,
            request_id: event.request_id,
            attempt: event.attempt,
            call_id: event.call_id,
            module: source.module.clone(),
            instance: source.instance.clone(),
            kind: event.kind,
            ts_ms: now_ms(),
            source_seq: 0,
            status: event.status,
            error,
            data: event.data,
        };

        // 同一来源的序号分配与入袋保持同序；锁内没有磁盘 I/O。
        let _order = source.state.emit_lock.lock().expect("观察来源顺序锁中毒");
        let source_seq = source.state.next_seq.fetch_add(1, Ordering::Relaxed);
        fact.source_seq = source_seq;
        let source_key = source_key(&source.module, &source.instance);
        let batch = vec![fact];

        let Some(sender) = &self.inner.sender else {
            self.record_failure(source, &source_key, source_seq, "观察后端不可用");
            return;
        };
        let message = WriterMsg::Append {
            facts: batch,
            source_key: source_key.clone(),
            source_module: source.module.clone(),
            source_instance: source.instance.clone(),
            source_seq,
        };
        if let Err(error) = sender.try_send(message) {
            let reason = match error {
                std::sync::mpsc::TrySendError::Full(_) => {
                    "观察写入队列已满，当前事实被丢弃".to_string()
                }
                std::sync::mpsc::TrySendError::Disconnected(_) => {
                    "观察写线程已停止，当前事实被丢弃".to_string()
                }
            };
            self.record_failure(source, &source_key, source_seq, &reason);
        }
    }

    fn record_failure(&self, source: &Source, source_key: &str, seq: u64, error: &str) {
        record_failure_inner(
            &self.inner,
            &source.module,
            &source.instance,
            source_key,
            seq,
            error,
            DeliveryCertainty::ConfirmedMissing,
        );
    }
}

impl Drop for Observation {
    fn drop(&mut self) {
        if self.inner.external_handles.fetch_sub(1, Ordering::AcqRel) == 1 {
            let _ = self.flush();
            if let Some(sender) = &self.inner.sender {
                let (ack, receiver) = std::sync::mpsc::sync_channel(0);
                if sender.send(WriterMsg::Shutdown(ack)).is_ok() {
                    let _ = receiver.recv();
                }
            }
            // 等线程退出并显式释放后端，保证 drop 返回时存储锁和连接已关闭。
            let writer = self.inner.writer.lock().expect("观察写线程锁中毒").take();
            if let Some(writer) = writer {
                let _ = writer.join();
            }
            if let Some(inner) = Arc::get_mut(&mut self.inner) {
                inner.store.take();
                inner.query_transport.take();
            }
        }
    }
}

type FactKey = (String, String, String, u64);
type ProducerSourceKey = (String, String, String);

#[derive(Default)]
struct ReplayIndex {
    keys: HashSet<FactKey>,
    source_sequences: HashMap<ProducerSourceKey, BTreeSet<u64>>,
    gap_operations: HashSet<(String, String)>,
    next_gap_seq: u64,
}

impl ReplayIndex {
    fn remember(&mut self, fact: &Fact) {
        let producer = fact.producer_id.clone().unwrap_or_default();
        self.keys.insert(fact_key(fact));
        self.source_sequences
            .entry((producer.clone(), fact.module.clone(), fact.instance.clone()))
            .or_default()
            .insert(fact.source_seq);
        if fact.module == "observation" && fact.instance == "recorder" {
            self.next_gap_seq = self.next_gap_seq.max(fact.source_seq.saturating_add(1));
            if fact.kind == "observation.gap" || fact.kind == "observation.delivery_unknown" {
                self.gap_operations
                    .insert((producer, fact.operation_id.clone()));
            }
        }
    }
}

fn fact_key(fact: &Fact) -> FactKey {
    (
        fact.producer_id.clone().unwrap_or_default(),
        fact.module.clone(),
        fact.instance.clone(),
        fact.source_seq,
    )
}

/// 启动时分页重建幂等索引。查询存储本身即可，不要求自定义存储增加接口。
fn load_replay_index(store: &dyn FactStore) -> Result<ReplayIndex, String> {
    let mut seen = ReplayIndex {
        next_gap_seq: 1,
        ..ReplayIndex::default()
    };
    let mut after_id = 0;
    loop {
        let page = store.query(&FactQuery::new().after_id(after_id).limit(1000))?;
        for fact in &page.facts {
            seen.remember(fact);
        }
        if !page.has_more || page.facts.is_empty() {
            break;
        }
        if page.next_after_id <= after_id {
            return Err("重建观察去重索引时游标没有前进".into());
        }
        after_id = page.next_after_id;
    }
    Ok(seen)
}

struct GapCandidate {
    target: ProducerSourceKey,
    from_seq: u64,
    to_seq: u64,
    certainty: DeliveryCertainty,
}

fn gap_candidate(fact: &Fact) -> Option<GapCandidate> {
    if fact.kind != "observation.gap" {
        return None;
    }
    let source_module = fact.data.get("source_module")?.as_str()?;
    let source_instance = fact.data.get("source_instance")?.as_str()?;
    let from_seq = fact.data.get("from_seq")?.as_u64()?;
    let to_seq = fact.data.get("to_seq")?.as_u64()?;
    Some(GapCandidate {
        target: (
            fact.producer_id.clone().unwrap_or_default(),
            source_module.to_string(),
            source_instance.to_string(),
        ),
        from_seq,
        to_seq,
        certainty: DeliveryCertainty::from_gap_data(fact.data.get("delivery")),
    })
}

fn remove_seq_from_regions(regions: Vec<(u64, u64)>, sequence: u64) -> Vec<(u64, u64)> {
    let mut remaining = Vec::with_capacity(regions.len() + 1);
    for (from, to) in regions {
        if sequence < from || sequence > to {
            remaining.push((from, to));
            continue;
        }
        if from < sequence {
            remaining.push((from, sequence - 1));
        }
        if sequence < to {
            remaining.push((sequence + 1, to));
        }
    }
    remaining
}

fn ingest_batch(
    inner: &Arc<Inner>,
    store: &Arc<Mutex<Box<dyn FactStore>>>,
    seen: &mut ReplayIndex,
    batch: TransportBatch,
) -> Result<PublishAck, String> {
    if batch.producer_id.trim().is_empty() {
        return Err("观察批次缺少 producer_id".into());
    }
    let original_count = batch.facts.len();
    let mut batch = batch;
    for fact in &mut batch.facts {
        fact.producer_id = Some(batch.producer_id.clone());
        if fact.module == "observation" && fact.instance == "recorder" {
            inner
                .gap_seq
                .fetch_max(fact.source_seq.saturating_add(1), Ordering::Relaxed);
        }
        if let Some(error) = &mut fact.error {
            error.message = sanitize(&error.message, inner.config.max_error_chars);
        }
    }

    // 本批即将写入的普通事实也参与缺口调和：它们可能正是上一请求中
    // 已落盘但 ack 丢失的序号，或者与缺口位于同一批次。
    let mut batch_sequences: HashMap<ProducerSourceKey, BTreeSet<u64>> = HashMap::new();
    for fact in &batch.facts {
        if gap_candidate(fact).is_none() {
            batch_sequences
                .entry((
                    batch.producer_id.clone(),
                    fact.module.clone(),
                    fact.instance.clone(),
                ))
                .or_default()
                .insert(fact.source_seq);
        }
    }

    let mut queued = HashSet::new();
    let mut queued_operations = HashSet::new();
    let mut fresh = Vec::new();
    for fact in batch.facts {
        let Some(candidate) = gap_candidate(&fact) else {
            let key = fact_key(&fact);
            if seen.keys.contains(&key) || !queued.insert(key) {
                continue;
            }
            let mut fact = fact;
            fact.id = inner.next_id.fetch_add(1, Ordering::Relaxed);
            fresh.push(fact);
            continue;
        };

        let (producer, _, _) = &candidate.target;
        let mut persisted = Vec::new();
        if let Some(sequences) = seen.source_sequences.get(&candidate.target) {
            persisted.extend(
                sequences
                    .range(candidate.from_seq..=candidate.to_seq)
                    .copied(),
            );
        }
        if let Some(sequences) = batch_sequences.get(&candidate.target) {
            persisted.extend(
                sequences
                    .range(candidate.from_seq..=candidate.to_seq)
                    .copied(),
            );
        }
        persisted.sort_unstable();
        persisted.dedup();
        let mut regions = vec![(candidate.from_seq, candidate.to_seq)];
        for sequence in persisted {
            regions = remove_seq_from_regions(regions, sequence);
        }

        let persisted_progress = seen
            .source_sequences
            .get(&candidate.target)
            .and_then(BTreeSet::last)
            .copied()
            .unwrap_or(0);
        let batch_progress = batch_sequences
            .get(&candidate.target)
            .and_then(BTreeSet::last)
            .copied()
            .unwrap_or(0);
        let progress = persisted_progress.max(batch_progress);
        let complete_history = inner.config.retention.is_none();
        let region_count = regions.len();

        for (index, (from_seq, to_seq)) in regions.into_iter().enumerate() {
            // 没有保留期清理且已有更晚来源事实时，接收端完整历史可以确认
            // 区间内剩余序号确实不存在；否则只能标记交付状态未知。
            let confirmed = candidate.certainty == DeliveryCertainty::ConfirmedMissing
                || (complete_history && progress > candidate.to_seq);
            let mut output = fact.clone();
            let unchanged = region_count == 1
                && index == 0
                && from_seq == candidate.from_seq
                && to_seq == candidate.to_seq;
            let preserve_operation = unchanged && confirmed && fact.kind == "observation.gap";
            output.kind = if confirmed {
                "observation.gap".to_string()
            } else {
                "observation.delivery_unknown".to_string()
            };
            output.status = if confirmed { "gap" } else { "unknown" }.to_string();
            if !preserve_operation {
                output.operation_id = format!(
                    "{}:{}:{from_seq}-{to_seq}",
                    fact.operation_id,
                    if confirmed { "missing" } else { "unknown" }
                );
            }
            // 接收端为调和后的观察记录分配独立序号，避免与多个生产者
            // 自带的 gap_seq 或拆分出的多条区间互相碰撞。
            output.source_seq = inner.gap_seq.fetch_add(1, Ordering::Relaxed);
            let data = &mut output.data;
            data.insert("from_seq".into(), from_seq.into());
            data.insert("to_seq".into(), to_seq.into());
            data.insert(
                "missing_count".into(),
                to_seq.saturating_sub(from_seq).saturating_add(1).into(),
            );
            data.insert(
                "delivery".into(),
                if confirmed {
                    DeliveryCertainty::ConfirmedMissing.as_str().into()
                } else {
                    DeliveryCertainty::Unknown.as_str().into()
                },
            );
            let operation_key = (producer.clone(), output.operation_id.clone());
            if seen.gap_operations.contains(&operation_key)
                || !queued_operations.insert(operation_key)
            {
                continue;
            }
            let key = fact_key(&output);
            if !queued.insert(key) {
                continue;
            }
            output.id = inner.next_id.fetch_add(1, Ordering::Relaxed);
            fresh.push(output);
        }
    }
    let accepted = fresh.len();
    if !fresh.is_empty() {
        let mut store = store.lock().expect("观察存储锁中毒");
        if let Err(error) = store.append(&fresh) {
            // 存储错误不保证整批未写入。重新扫描已确认记录，之后重试只会补缺失项。
            if let Ok(reloaded) = load_replay_index(store.as_ref()) {
                *seen = reloaded;
            }
            return Err(error);
        }
    }
    for fact in &fresh {
        seen.remember(fact);
    }
    inner
        .gap_seq
        .fetch_max(seen.next_gap_seq, Ordering::Relaxed);
    Ok(PublishAck {
        accepted,
        duplicates: original_count.saturating_sub(accepted),
    })
}

fn publish_with_retries(
    transport: &mut dyn FactTransport,
    batch: &TransportBatch,
    config: &ObservationConfig,
) -> Result<PublishAck, String> {
    let attempts = config.transport_attempts.max(1);
    let mut last_error = None;
    for attempt in 0..attempts {
        match transport.publish_batch(batch) {
            Ok(ack) => return Ok(ack),
            Err(error) => {
                last_error = Some(error);
                if attempt + 1 < attempts && config.transport_retry_delay_ms > 0 {
                    std::thread::sleep(std::time::Duration::from_millis(
                        config.transport_retry_delay_ms,
                    ));
                }
            }
        }
    }
    Err(last_error.unwrap_or_else(|| "观察传输失败".into()))
}

fn prepare_append(
    inner: &Arc<Inner>,
    facts: Vec<Fact>,
    source_key: &str,
    source_seq: u64,
) -> (Vec<Fact>, Vec<PendingGap>) {
    let pending = inner
        .pending_gaps
        .lock()
        .expect("观察缺口锁中毒")
        .get(source_key)
        .cloned()
        .unwrap_or_default();
    let template = facts.last();
    let mut leading = Vec::new();
    let mut trailing = Vec::new();
    let mut persisted_gaps = Vec::new();
    for gap in pending {
        // 即使旧状态或并发合并把当前序号包进了区间，也必须先把它剔除：
        // 本批事实即将成功写入，不能把成功序号报告成缺失。
        for piece in subtract_range(vec![gap], source_seq, source_seq) {
            if piece.range.to_seq < source_seq {
                leading.push(gap_fact(inner, &piece, template));
            } else if piece.range.from_seq > source_seq {
                trailing.push(gap_fact(inner, &piece, template));
            } else {
                continue;
            }
            persisted_gaps.push(piece);
        }
    }
    let mut batch = Vec::with_capacity(leading.len() + facts.len() + trailing.len());
    batch.extend(leading);
    batch.extend(facts);
    batch.extend(trailing);
    for fact in &mut batch {
        fact.id = inner.next_id.fetch_add(1, Ordering::Relaxed);
    }
    (batch, persisted_gaps)
}

fn gap_fact(inner: &Arc<Inner>, pending: &PendingGap, template: Option<&Fact>) -> Fact {
    let gap = &pending.range;
    let gap_seq = inner.gap_seq.fetch_add(1, Ordering::Relaxed);
    let from_seq = gap.from_seq;
    let to_seq = gap.to_seq;
    let missing_count = gap.missing_count();
    Fact {
        id: 0,
        producer_id: Some(inner.producer_id.clone()),
        run_id: template.and_then(|fact| fact.run_id.clone()),
        operation_id: format!("observation-gap-{}", gap_seq),
        parent_id: None,
        caused_by: None,
        session_id: template.and_then(|fact| fact.session_id.clone()),
        turn: template.and_then(|fact| fact.turn),
        step: template.and_then(|fact| fact.step),
        request_id: None,
        attempt: None,
        call_id: None,
        module: "observation".into(),
        instance: "recorder".into(),
        kind: "observation.gap".into(),
        ts_ms: now_ms(),
        source_seq: gap_seq,
        status: "gap".into(),
        error: None,
        data: serde_json::json!({
            "source_module": gap.source_module,
            "source_instance": gap.source_instance,
            "from_seq": from_seq,
            "to_seq": to_seq,
            "reason": gap.reason,
            "missing_count": missing_count,
            "delivery": pending.delivery.as_str(),
        })
        .as_object()
        .expect("gap object")
        .clone(),
    }
}

fn recover_append(
    inner: &Arc<Inner>,
    source_key: &str,
    source_seq: u64,
    persisted_gaps: &[PendingGap],
) {
    let mut pending = inner.pending_gaps.lock().expect("观察缺口锁中毒");
    let Some(gaps) = pending.get_mut(source_key) else {
        return;
    };
    let mut remaining = std::mem::take(gaps);
    for gap in persisted_gaps {
        remaining = subtract_range(remaining, gap.range.from_seq, gap.range.to_seq);
    }
    // 成功写入的事实永远不能留在待报告缺口里。
    remaining = subtract_range(remaining, source_seq, source_seq);
    if remaining.is_empty() {
        pending.remove(source_key);
    } else {
        *gaps = remaining;
    }
}

/// 从有序且不重叠的区间集合中切掉 `[from_seq, to_seq]`，保留两侧的独立区间。
fn subtract_range(gaps: Vec<PendingGap>, from_seq: u64, to_seq: u64) -> Vec<PendingGap> {
    let remove_from = from_seq.min(to_seq);
    let remove_to = from_seq.max(to_seq);
    let mut remaining = Vec::with_capacity(gaps.len() + 1);
    for gap in gaps {
        if gap.range.to_seq < remove_from || gap.range.from_seq > remove_to {
            remaining.push(gap);
            continue;
        }
        if gap.range.from_seq < remove_from {
            let mut left = gap.clone();
            left.range.to_seq = gap.range.to_seq.min(remove_from.saturating_sub(1));
            remaining.push(left);
        }
        if gap.range.to_seq > remove_to {
            let mut right = gap;
            right.range.from_seq = right.range.from_seq.max(remove_to.saturating_add(1));
            remaining.push(right);
        }
    }
    remaining
}

fn insert_gap(gaps: &mut Vec<PendingGap>, mut gap: PendingGap) {
    let mut from_seq = gap.range.from_seq;
    let mut to_seq = gap.range.to_seq;
    let mut delivery = gap.delivery;
    let mut separate = Vec::new();
    for existing in gaps.drain(..) {
        let touches = existing.range.from_seq <= to_seq.saturating_add(1)
            && from_seq <= existing.range.to_seq.saturating_add(1);
        if touches {
            from_seq = from_seq.min(existing.range.from_seq);
            to_seq = to_seq.max(existing.range.to_seq);
            delivery = delivery.merge(existing.delivery);
        } else {
            separate.push(existing);
        }
    }
    gap.range.from_seq = from_seq;
    gap.range.to_seq = to_seq;
    gap.delivery = delivery;
    separate.push(gap);
    separate.sort_by_key(|gap| (gap.range.from_seq, gap.range.to_seq));
    *gaps = separate;
}

fn record_failure_inner(
    inner: &Arc<Inner>,
    module: &str,
    instance: &str,
    source_key: &str,
    seq: u64,
    error: &str,
    delivery: DeliveryCertainty,
) {
    inner.write_failures.fetch_add(1, Ordering::Relaxed);
    if delivery == DeliveryCertainty::ConfirmedMissing {
        inner.dropped_facts.fetch_add(1, Ordering::Relaxed);
    }
    let message = sanitize(error, inner.config.max_error_chars);
    *inner.last_error.lock().expect("观察错误锁中毒") = Some(message.clone());
    let reason = if delivery == DeliveryCertainty::Unknown {
        format!("交付状态未知：{message}")
    } else {
        message
    };
    let mut gaps = inner.pending_gaps.lock().expect("观察缺口锁中毒");
    let notification = RecordGap {
        source_module: module.to_string(),
        source_instance: instance.to_string(),
        from_seq: seq,
        to_seq: seq,
        reason: reason.clone(),
    };
    insert_gap(
        gaps.entry(source_key.to_string()).or_default(),
        PendingGap {
            range: notification.clone(),
            delivery,
        },
    );
    drop(gaps);
    let _ = inner.gap_tx.send(notification);
}

/// 历史读取与实时通知共用同一查询路径；断线后用最后 fact.id 续读。
pub struct FactSubscription {
    observation: Observation,
    after_id: u64,
    buffer: std::collections::VecDeque<Fact>,
    gaps: broadcast::Receiver<RecordGap>,
}

impl FactSubscription {
    pub fn after_id(&self) -> u64 {
        self.after_id
    }

    pub async fn next(&mut self) -> Result<SubscriptionItem, String> {
        loop {
            if let Some(fact) = self.buffer.pop_front() {
                self.after_id = fact.id;
                return Ok(SubscriptionItem::Fact(Box::new(fact)));
            }
            let notified = self.observation.inner.notify.notified();
            let page = self
                .observation
                .query(&FactQuery::new().after_id(self.after_id).limit(256))?;
            if !page.facts.is_empty() {
                self.after_id = page.facts[0].id.saturating_sub(1).max(self.after_id);
                self.buffer = page.facts.into();
                continue;
            }
            match self.gaps.try_recv() {
                Ok(gap) => return Ok(SubscriptionItem::Gap(gap)),
                Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                Err(broadcast::error::TryRecvError::Empty) => {}
                Err(broadcast::error::TryRecvError::Closed) => {
                    return Err("观察缺口通道已关闭".into());
                }
            }
            tokio::select! {
                _ = notified => {}
                gap = self.gaps.recv() => {
                    match gap {
                        Ok(gap) => return Ok(SubscriptionItem::Gap(gap)),
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => return Err("观察缺口通道已关闭".into()),
                    }
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(200)),
                    if self.observation.inner.query_transport.is_some() => {}
            }
        }
    }
}

fn source_key(module: &str, instance: &str) -> String {
    let mut key = String::with_capacity(module.len() + instance.len() + 1);
    key.push_str(module);
    key.push('\0');
    key.push_str(instance);
    key
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

pub(crate) fn now_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0)
}

pub(crate) fn new_operation_id(prefix: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    format!(
        "{prefix}-{:x}-{}-{}",
        now_nanos(),
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// 保守脱敏：错误文本里的疑似凭证 token 整段移除，再按字符截断。
pub fn sanitize_error(message: &str, max_chars: usize) -> String {
    const MARKERS: &[&str] = &[
        "authorization",
        "api_key",
        "apikey",
        "api-key",
        "x-api-key",
        "access_token",
        "refresh_token",
        "token=",
        "token:",
        "secret",
        "password",
        "bearer",
    ];
    let mut cleaned = Vec::new();
    let mut redact_next = false;
    for token in message.split_whitespace() {
        let lower = token.to_ascii_lowercase();
        if redact_next {
            cleaned.push("[REDACTED]".to_string());
            // Authorization: Bearer <secret> 需要继续消费认证方案后面的凭证。
            redact_next = matches!(
                lower.trim_matches(|c: char| { c.is_ascii_punctuation() || c.is_whitespace() }),
                "bearer" | "basic"
            );
            continue;
        }
        if token.starts_with("sk-") && token.len() >= 10 {
            cleaned.push("[REDACTED]".to_string());
            continue;
        }
        if lower.contains("://") && lower.contains('@') {
            cleaned.push("[REDACTED_URL_USERINFO]".to_string());
            continue;
        }
        if MARKERS.iter().any(|marker| lower.contains(marker)) {
            cleaned.push("[REDACTED]".to_string());
            let inline_value = lower
                .split_once([':', '='])
                .map(|(_, value)| {
                    !value
                        .trim_matches(|c: char| c.is_ascii_punctuation() || c.is_whitespace())
                        .is_empty()
                })
                .unwrap_or(false);
            let is_label = lower.ends_with(':')
                || lower.ends_with('=')
                || lower.trim_end_matches(['"', '\'']).ends_with(':');
            let is_auth_scheme = matches!(
                lower.trim_matches(|c: char| c.is_ascii_punctuation() || c.is_whitespace()),
                "bearer" | "basic"
            );
            redact_next = (!inline_value && is_label) || is_auth_scheme;
            continue;
        }
        cleaned.push(token.to_string());
    }
    let joined = cleaned.join(" ");
    let max = max_chars.max(128);
    if joined.chars().count() <= max {
        joined
    } else {
        let mut truncated: String = joined.chars().take(max).collect();
        truncated.push('…');
        truncated
    }
}

fn sanitize(message: &str, max_chars: usize) -> String {
    sanitize_error(message, max_chars)
}
