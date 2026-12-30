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

#[cfg(feature = "task-runtime")]
mod task;
#[cfg(feature = "tool-management")]
mod tools;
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

use std::collections::HashMap;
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
    Shutdown(std::sync::mpsc::SyncSender<()>),
}

struct SourceState {
    next_seq: AtomicU64,
    emit_lock: Mutex<()>,
}

struct Inner {
    external_handles: AtomicUsize,
    next_id: AtomicU64,
    sources: Mutex<HashMap<String, Arc<SourceState>>>,
    store: Option<Arc<Mutex<Box<dyn FactStore>>>>,
    sender: Option<std::sync::mpsc::SyncSender<WriterMsg>>,
    pending_gaps: Mutex<HashMap<String, RecordGap>>,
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
        let (gap_tx, _) = broadcast::channel(256);
        let store: Arc<Mutex<Box<dyn FactStore>>> = Arc::new(Mutex::new(store));
        let capacity = config.queue_capacity.max(1);
        let (sender, receiver) = std::sync::mpsc::sync_channel(capacity);
        let observation = Self::new_inner(
            next_id,
            Some(store.clone()),
            Some(sender),
            gap_tx,
            open_warnings,
            config,
        );
        let weak = Arc::downgrade(&observation.inner);
        std::thread::Builder::new()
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
                            let (facts, covered_to) =
                                prepare_append(&inner, facts, &source_key, source_seq);
                            let result = store.lock().expect("观察存储锁中毒").append(&facts);
                            match result {
                                Ok(()) => {
                                    recover_gap(
                                        &inner,
                                        &source_key,
                                        covered_to.unwrap_or(source_seq),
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
                                    true,
                                ),
                            }
                        }
                        WriterMsg::Prune {
                            before_ms,
                            keep_errors_and_gaps,
                            reply,
                        } => {
                            let result = store
                                .lock()
                                .expect("观察存储锁中毒")
                                .prune(before_ms, keep_errors_and_gaps);
                            let _ = reply.send(result);
                        }
                        WriterMsg::Flush(reply) => {
                            let _ = reply.send(());
                        }
                        WriterMsg::Shutdown(ack) => {
                            shutdown_ack = Some(ack);
                            break;
                        }
                    }
                }
                drop(store);
                if let Some(ack) = shutdown_ack {
                    let _ = ack.send(());
                }
            })
            .map_err(|error| format!("启动观察写线程失败：{error}"))?;
        if let Some(retention) = observation.inner.config.retention {
            let now = now_ms();
            let before = now.saturating_sub(retention.max_age_ms);
            if let Err(error) = observation.prune_before(before, retention.keep_errors_and_gaps) {
                *observation.inner.last_error.lock().expect("观察错误锁中毒") = Some(error);
            }
        }
        Ok(observation)
    }

    /// 存储打开失败时的降级句柄：保留健康状态和实时缺口通知，但不伪装成已持久化。
    pub fn unavailable(error: impl Into<String>) -> Self {
        let (gap_tx, _) = broadcast::channel(256);
        let message = sanitize(&error.into(), 1600);
        let observation = Self::new_inner(
            1,
            None,
            None,
            gap_tx,
            Vec::new(),
            ObservationConfig::default(),
        );
        *observation.inner.last_error.lock().expect("观察错误锁中毒") = Some(message);
        observation
    }

    fn new_inner(
        next_id: u64,
        store: Option<Arc<Mutex<Box<dyn FactStore>>>>,
        sender: Option<std::sync::mpsc::SyncSender<WriterMsg>>,
        gap_tx: broadcast::Sender<RecordGap>,
        open_warnings: Vec<InvalidRecord>,
        config: ObservationConfig,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                external_handles: AtomicUsize::new(1),
                next_id: AtomicU64::new(next_id),
                sources: Mutex::new(HashMap::new()),
                store,
                sender,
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
        let store = self.inner.store.as_ref().ok_or("观察存储不可用")?;
        store.lock().expect("观察存储锁中毒").query(query)
    }

    /// 等待调用前已入队的写入完成；只阻塞查询 / 维护调用者，不阻塞事实生产端。
    pub fn flush(&self) -> Result<(), String> {
        let Some(sender) = &self.inner.sender else {
            return if self.inner.store.is_some() {
                Ok(())
            } else {
                Err("观察存储不可用".into())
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
        let gaps = self
            .inner
            .pending_gaps
            .lock()
            .expect("观察缺口锁中毒")
            .values()
            .cloned()
            .collect();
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
            self.record_failure(source, &source_key, source_seq, "观察存储不可用", true);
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
            self.record_failure(source, &source_key, source_seq, &reason, true);
        }
    }

    fn record_failure(
        &self,
        source: &Source,
        source_key: &str,
        seq: u64,
        error: &str,
        count_dropped: bool,
    ) {
        record_failure_inner(
            &self.inner,
            &source.module,
            &source.instance,
            source_key,
            seq,
            error,
            count_dropped,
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
        }
    }
}

fn prepare_append(
    inner: &Arc<Inner>,
    facts: Vec<Fact>,
    source_key: &str,
    source_seq: u64,
) -> (Vec<Fact>, Option<u64>) {
    let previous_gap = inner
        .pending_gaps
        .lock()
        .expect("观察缺口锁中毒")
        .get(source_key)
        .cloned();
    let template = facts.last();
    let mut leading = Vec::new();
    let mut trailing = Vec::new();
    let mut covered_to = None;
    if let Some(gap) = previous_gap {
        covered_to = Some(gap.to_seq);
        if gap.from_seq < source_seq {
            let end = gap.to_seq.min(source_seq.saturating_sub(1));
            if gap.from_seq <= end {
                leading.push(gap_fact(inner, &gap, gap.from_seq, end, template));
            }
        }
        if gap.to_seq > source_seq {
            let start = gap.from_seq.max(source_seq.saturating_add(1));
            if start <= gap.to_seq {
                trailing.push(gap_fact(inner, &gap, start, gap.to_seq, template));
            }
        }
    }
    let mut batch = Vec::with_capacity(leading.len() + facts.len() + trailing.len());
    batch.extend(leading);
    batch.extend(facts);
    batch.extend(trailing);
    for fact in &mut batch {
        fact.id = inner.next_id.fetch_add(1, Ordering::Relaxed);
    }
    (batch, covered_to)
}

fn gap_fact(
    inner: &Arc<Inner>,
    gap: &RecordGap,
    from_seq: u64,
    to_seq: u64,
    template: Option<&Fact>,
) -> Fact {
    let gap_seq = inner.gap_seq.fetch_add(1, Ordering::Relaxed);
    let missing_count = to_seq.saturating_sub(from_seq).saturating_add(1);
    Fact {
        id: 0,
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
        })
        .as_object()
        .expect("gap object")
        .clone(),
    }
}

fn recover_gap(inner: &Arc<Inner>, source_key: &str, recovered_to_seq: u64) {
    let mut gaps = inner.pending_gaps.lock().expect("观察缺口锁中毒");
    let Some(gap) = gaps.get_mut(source_key) else {
        return;
    };
    if gap.to_seq <= recovered_to_seq {
        gaps.remove(source_key);
    } else if gap.from_seq <= recovered_to_seq {
        gap.from_seq = recovered_to_seq.saturating_add(1);
    }
}

fn record_failure_inner(
    inner: &Arc<Inner>,
    module: &str,
    instance: &str,
    source_key: &str,
    seq: u64,
    error: &str,
    count_dropped: bool,
) {
    inner.write_failures.fetch_add(1, Ordering::Relaxed);
    if count_dropped {
        inner.dropped_facts.fetch_add(1, Ordering::Relaxed);
    }
    let message = sanitize(error, inner.config.max_error_chars);
    *inner.last_error.lock().expect("观察错误锁中毒") = Some(message.clone());
    let mut gaps = inner.pending_gaps.lock().expect("观察缺口锁中毒");
    let gap = gaps
        .entry(source_key.to_string())
        .or_insert_with(|| RecordGap {
            source_module: module.to_string(),
            source_instance: instance.to_string(),
            from_seq: seq,
            to_seq: seq,
            reason: message.clone(),
        });
    gap.from_seq = gap.from_seq.min(seq);
    gap.to_seq = gap.to_seq.max(seq);
    gap.reason = message;
    let _ = inner.gap_tx.send(gap.clone());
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
                return Ok(SubscriptionItem::Fact(fact));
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
