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
use std::sync::atomic::{AtomicU64, Ordering};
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
}

impl Default for ObservationConfig {
    fn default() -> Self {
        Self {
            sync_each: false,
            record_session_reads: true,
            record_task_reads: false,
            max_error_chars: 1600,
            retention: None,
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
        self.status = "error".into();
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
    next_seq: Arc<AtomicU64>,
}

impl Source {
    pub fn module(&self) -> &str {
        &self.module
    }

    pub fn instance(&self) -> &str {
        &self.instance
    }

    #[cfg(feature = "host")]
    pub(crate) fn observation(&self) -> &Observation {
        &self.observation
    }

    pub fn emit(&self, mut event: FactEvent) {
        if event.operation_id.is_none() {
            event.operation_id = Some(new_operation_id("op"));
        }
        self.observation.write(self, event);
    }
}

#[derive(Default)]
struct WriterState {
    store: Option<Box<dyn FactStore>>,
    next_id: u64,
}

struct Inner {
    writer: Mutex<WriterState>,
    pending_gaps: Mutex<HashMap<String, RecordGap>>,
    write_failures: AtomicU64,
    dropped_facts: AtomicU64,
    last_error: Mutex<Option<String>>,
    open_warnings: Vec<InvalidRecord>,
    notify: Notify,
    gap_tx: broadcast::Sender<RecordGap>,
    causation: Mutex<HashMap<String, String>>,
    config: ObservationConfig,
    gap_seq: AtomicU64,
}

/// 观察器句柄可 Clone，共享同一存储与健康状态。
#[derive(Clone)]
pub struct Observation {
    inner: Arc<Inner>,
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
        let observation = Self {
            inner: Arc::new(Inner {
                writer: Mutex::new(WriterState {
                    store: Some(store),
                    next_id,
                }),
                pending_gaps: Mutex::new(HashMap::new()),
                write_failures: AtomicU64::new(0),
                dropped_facts: AtomicU64::new(0),
                last_error: Mutex::new(None),
                open_warnings,
                notify: Notify::new(),
                gap_tx,
                causation: Mutex::new(HashMap::new()),
                config,
                gap_seq: AtomicU64::new(1),
            }),
        };
        if let Some(retention) = observation.inner.config.retention {
            let now = now_ms();
            let before = now.saturating_sub(retention.max_age_ms);
            if let Err(error) = observation.prune_before(before, retention.keep_errors_and_gaps) {
                *observation.inner.last_error.lock().expect("观察错误锁中毒") = Some(error);
            }
        }
        Ok(observation)
    }

    pub fn source(&self, module: impl Into<String>, instance: impl Into<String>) -> Source {
        Source {
            observation: self.clone(),
            module: module.into(),
            instance: instance.into(),
            next_seq: Arc::new(AtomicU64::new(1)),
        }
    }

    pub fn agent(&self, session_id: impl Into<String>) -> AgentObservation {
        AgentObservation::new(self.clone(), session_id.into())
    }

    /// 记录外部幂等键与请求操作的关联，供提交事实补充 caused_by。
    pub fn remember_causation(&self, key: impl Into<String>, operation_id: impl Into<String>) {
        self.inner
            .causation
            .lock()
            .expect("观察因果锁中毒")
            .insert(key.into(), operation_id.into());
    }

    pub fn causation(&self, key: &str) -> Option<String> {
        self.inner
            .causation
            .lock()
            .expect("观察因果锁中毒")
            .get(key)
            .cloned()
    }

    pub fn query(&self, query: &FactQuery) -> Result<FactPage, String> {
        let writer = self.inner.writer.lock().expect("观察写锁中毒");
        let store = writer.store.as_ref().ok_or("观察存储已卸载")?;
        store.query(query)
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
        let mut writer = self.inner.writer.lock().expect("观察写锁中毒");
        writer
            .store
            .as_mut()
            .ok_or("观察存储已卸载")?
            .prune(before_ms, keep_errors_and_gaps)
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

        // 来源序号与全局记录号在同一写锁内分配，保证并发 emit 时两者顺序一致。
        let mut writer = self.inner.writer.lock().expect("观察写锁中毒");
        let source_seq = source.next_seq.fetch_add(1, Ordering::Relaxed);
        fact.source_seq = source_seq;
        let source_key = source_key(&source.module, &source.instance);
        let mut batch = Vec::with_capacity(2);
        let previous_gap = self
            .inner
            .pending_gaps
            .lock()
            .expect("观察缺口锁中毒")
            .remove(&source_key);
        let had_previous_gap = previous_gap.is_some();
        if let Some(mut gap) = previous_gap {
            gap.to_seq = gap.to_seq.max(source_seq.saturating_sub(1));
            if gap.from_seq <= gap.to_seq {
                let gap_seq = self.inner.gap_seq.fetch_add(1, Ordering::Relaxed);
                batch.push(Fact {
                    id: self.take_id(&mut writer),
                    run_id: fact.run_id.clone(),
                    operation_id: format!("observation-gap-{}", gap_seq),
                    parent_id: None,
                    caused_by: None,
                    session_id: fact.session_id.clone(),
                    turn: fact.turn,
                    step: fact.step,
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
                        "from_seq": gap.from_seq,
                        "to_seq": gap.to_seq,
                        "reason": gap.reason,
                        "missing_count": gap.missing_count(),
                    })
                    .as_object()
                    .expect("gap object")
                    .clone(),
                });
            }
            // 尚未发生的当前事实如果再次写失败，会并入同一缺口区间。
            gap.to_seq = gap.to_seq.max(source_seq);
            self.inner
                .pending_gaps
                .lock()
                .expect("观察缺口锁中毒")
                .insert(source_key.clone(), gap);
        }
        fact.id = self.take_id(&mut writer);
        batch.push(fact);

        let Some(store) = writer.store.as_mut() else {
            self.record_failure(source, &source_key, source_seq, "观察存储已卸载", false);
            return;
        };
        match store.append(&batch) {
            Ok(()) => {
                if had_previous_gap {
                    // 当前批次已成功；若没有新的失败，移除临时合并区间。
                    self.inner
                        .pending_gaps
                        .lock()
                        .expect("观察缺口锁中毒")
                        .remove(&source_key);
                }
                self.inner.notify.notify_waiters();
            }
            Err(error) => {
                self.record_failure(source, &source_key, source_seq, &error, true);
            }
        }
    }

    fn take_id(&self, writer: &mut WriterState) -> u64 {
        let id = writer.next_id;
        writer.next_id = writer.next_id.saturating_add(1);
        id
    }

    fn record_failure(
        &self,
        source: &Source,
        source_key: &str,
        seq: u64,
        error: &str,
        count_dropped: bool,
    ) {
        self.inner.write_failures.fetch_add(1, Ordering::Relaxed);
        if count_dropped {
            self.inner.dropped_facts.fetch_add(1, Ordering::Relaxed);
        }
        let message = sanitize(error, self.inner.config.max_error_chars);
        *self.inner.last_error.lock().expect("观察错误锁中毒") = Some(message.clone());
        let mut gaps = self.inner.pending_gaps.lock().expect("观察缺口锁中毒");
        let gap = gaps
            .entry(source_key.to_string())
            .or_insert_with(|| RecordGap {
                source_module: source.module.clone(),
                source_instance: source.instance.clone(),
                from_seq: seq,
                to_seq: seq,
                reason: message.clone(),
            });
        gap.from_seq = gap.from_seq.min(seq);
        gap.to_seq = gap.to_seq.max(seq);
        gap.reason = message;
        let _ = self.inner.gap_tx.send(gap.clone());
    }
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
        "secret",
        "password",
        "bearer ",
    ];
    let mut cleaned = Vec::new();
    let mut redact_next = false;
    for token in message.split_whitespace() {
        let lower = token.to_ascii_lowercase();
        if redact_next {
            cleaned.push("[REDACTED]".to_string());
            redact_next = false;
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
            if lower.contains("bearer") && !lower.contains("bearer=") {
                redact_next = true;
            }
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
