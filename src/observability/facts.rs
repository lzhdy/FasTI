//! 开放的观察事实信封。事件类型与扩展数据由产生模块定义，不设封闭枚举。

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// 一条已分配稳定编号的原始事实。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Fact {
    /// 存储内单调递增的记录编号；分页与断线续读的排他游标。
    pub id: u64,
    /// 产生这批事实的运行进程身份；跨进程接收端用于幂等去重。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_id: Option<String>,
    /// 一次驱动 / 任务 / 宿主操作的运行身份。独立操作可以没有 run。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// 本事实所描述操作的稳定身份，例如 turn、step、request、tool 或 task invocation。
    pub operation_id: String,
    /// 父操作身份；用于组成 run → turn → step → request/tool 树。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    /// 触发本操作的外部身份，例如 HTTP 请求或任务 invocation。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caused_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<u64>,
    /// 同一步内一次逻辑模型请求的编号；压缩 / 溢出重试会得到新的 request_id。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<u64>,
    /// 一次逻辑请求内的真实尝试序号，从 1 开始。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
    /// 模型调用或工具调用的既有身份。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    /// 事实产生模块，例如 agent、session、model、tool、task、host。
    pub module: String,
    /// 产生模块的实例身份；同一实例的 source_seq 连续递增。
    pub instance: String,
    /// 开放事件类型，使用点分名称；未知类型必须原样保留，不能映射成“其他”后丢弃。
    pub kind: String,
    /// Unix 毫秒时间。只用于展示和时间过滤，不用于推断因果或先后。
    pub ts_ms: u64,
    /// 来源实例内的顺序号。写入失败会形成可识别的区间缺口。
    pub source_seq: u64,
    /// 开放状态，例如 started、committed、ok、error、aborted、waiting。
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorDetail>,
    /// 模块定义的扩展字段。只允许身份、状态、消耗、计数和诊断信息。
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub data: Map<String, Value>,
}

impl Fact {
    pub fn json_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

/// 可安全展示的错误摘要；观察者在落盘前会再次脱敏和截断。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorDetail {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub message: String,
}

impl ErrorDetail {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: Some(code.into()),
            message: message.into(),
        }
    }

    pub fn message(message: impl Into<String>) -> Self {
        Self {
            code: None,
            message: message.into(),
        }
    }
}

/// 写入 / 采集缺口。它表示缺失区间，不是一条被补写的原始事实。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordGap {
    pub source_module: String,
    pub source_instance: String,
    pub from_seq: u64,
    pub to_seq: u64,
    pub reason: String,
}

impl RecordGap {
    pub fn missing_count(&self) -> u64 {
        self.to_seq.saturating_sub(self.from_seq).saturating_add(1)
    }
}

/// 历史查询条件。所有时间均为 Unix 毫秒，边界包含。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FactQuery {
    /// 排他记录游标；0 表示从头开始。
    pub after_id: u64,
    pub limit: usize,
    pub run_id: Option<String>,
    pub session_id: Option<String>,
    pub operation_id: Option<String>,
    pub call_id: Option<String>,
    pub module: Option<String>,
    pub kind: Option<String>,
    pub turn: Option<u64>,
    pub step: Option<u64>,
    pub since_ms: Option<u64>,
    pub until_ms: Option<u64>,
    /// 只取一个稳定记录编号；命中时仍遵守其他过滤条件。
    pub event_id: Option<u64>,
}

impl FactQuery {
    pub fn new() -> Self {
        Self {
            limit: 200,
            ..Self::default()
        }
    }

    pub fn for_run(run_id: impl Into<String>) -> Self {
        Self::new().run_id(run_id)
    }

    pub fn run_id(mut self, value: impl Into<String>) -> Self {
        self.run_id = Some(value.into());
        self
    }

    pub fn session_id(mut self, value: impl Into<String>) -> Self {
        self.session_id = Some(value.into());
        self
    }

    pub fn step(mut self, turn: u64, step: u64) -> Self {
        self.turn = Some(turn);
        self.step = Some(step);
        self
    }

    pub fn module(mut self, value: impl Into<String>) -> Self {
        self.module = Some(value.into());
        self
    }

    pub fn kind(mut self, value: impl Into<String>) -> Self {
        self.kind = Some(value.into());
        self
    }

    pub fn after_id(mut self, value: u64) -> Self {
        self.after_id = value;
        self
    }

    pub fn event_id(mut self, value: u64) -> Self {
        self.event_id = Some(value);
        self
    }

    pub fn limit(mut self, value: usize) -> Self {
        self.limit = value.clamp(1, 1000);
        self
    }

    pub fn matches(&self, fact: &Fact) -> bool {
        if fact.id <= self.after_id {
            return false;
        }
        if self.event_id.is_some_and(|id| fact.id != id) {
            return false;
        }
        if self
            .run_id
            .as_deref()
            .is_some_and(|v| fact.run_id.as_deref() != Some(v))
        {
            return false;
        }
        if self
            .session_id
            .as_deref()
            .is_some_and(|v| fact.session_id.as_deref() != Some(v))
        {
            return false;
        }
        if self
            .operation_id
            .as_deref()
            .is_some_and(|v| fact.operation_id != v)
        {
            return false;
        }
        if self
            .call_id
            .as_deref()
            .is_some_and(|v| fact.call_id.as_deref() != Some(v))
        {
            return false;
        }
        if self.module.as_deref().is_some_and(|v| fact.module != v) {
            return false;
        }
        if self.kind.as_deref().is_some_and(|v| fact.kind != v) {
            return false;
        }
        if self.turn.is_some_and(|v| fact.turn != Some(v)) {
            return false;
        }
        if self.step.is_some_and(|v| fact.step != Some(v)) {
            return false;
        }
        if self.since_ms.is_some_and(|v| fact.ts_ms < v) {
            return false;
        }
        if self.until_ms.is_some_and(|v| fact.ts_ms > v) {
            return false;
        }
        true
    }
}

/// 无法解析的记录行。尾部半行与中间损坏行分开标识。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvalidRecord {
    pub line: u64,
    pub reason: String,
    pub incomplete_tail: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FactPage {
    pub facts: Vec<Fact>,
    pub has_more: bool,
    /// 本页最后一条记录的 id；无记录时等于请求的 after_id。
    pub next_after_id: u64,
    /// 扫描中发现的坏行；不会用时间戳或猜测补齐。
    pub invalid_records: Vec<InvalidRecord>,
}

/// 实时订阅项。持久事实与内存缺口使用同一顺序通道；缺口也可能已由恢复标记持久化。
#[derive(Debug, Clone, PartialEq)]
pub enum SubscriptionItem {
    Fact(Box<Fact>),
    Gap(RecordGap),
}

/// 保留策略。按事实时间清理；错误与观察缺口可选择保留。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    pub max_age_ms: u64,
    pub keep_errors_and_gaps: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservationHealth {
    pub write_failures: u64,
    pub dropped_facts: u64,
    pub gaps: Vec<RecordGap>,
    pub last_error: Option<String>,
    pub open_warnings: Vec<InvalidRecord>,
}
