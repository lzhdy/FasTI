//! 模型和工具的调用接口，及共享的协作取消与等待契约。

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use super::events::ToolExecutionEnd;
use futures_util::Stream;
use serde::Serialize;
use tokio::sync::watch;

use super::types::{CancelSource, ModelError, ModelEvent, ModelRequest, ToolCall, ToolOutput};

/// 一次模型调用的事件流。本地（非 `Send`）流：当前内核是单任务协作式，
/// 模型流不跨线程；阻塞工具的并发由 [`ToolRunner`] 执行后端负责。
pub type ModelStream<'a> = Pin<Box<dyn Stream<Item = ModelEvent> + 'a>>;

/// 工具执行期上下文：取消查询与增量进度回报（对齐 pi 传给 `execute` 的
/// `signal` 与 `onUpdate`）。每个调用独占一个；进度由执行器接到 loop 事件口。
#[derive(Clone)]
pub struct ToolCtx {
    pub(crate) call_id: String,
    pub(crate) deadline: Option<std::time::Instant>,
    pub(crate) child_sequence: Arc<std::sync::atomic::AtomicUsize>,
    pub(crate) runtime: Option<Runtime>,
    cancel: CancelToken,
    progress: Arc<dyn Fn(&str) + Send + Sync>,
    fact: Arc<dyn Fn(ToolFact) + Send + Sync>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ToolIdentity {
    pub call_id: String,
    pub parent_call_id: Option<String>,
    pub tool: String,
    pub version: Option<String>,
}

#[derive(Debug, Clone)]
pub enum ExecutionEvent {
    Started(ToolIdentity),
    Ended(ToolIdentity, ToolExecutionEnd),
    Skipped(ToolIdentity, &'static str),
}

pub(crate) enum HookRequest {
    Before(
        ToolCall,
        std::sync::mpsc::SyncSender<Result<(), ToolOutput>>,
    ),
    After(
        ToolCall,
        ToolOutput,
        std::sync::mpsc::SyncSender<ToolOutput>,
    ),
}

#[derive(Clone)]
pub(crate) struct Runtime {
    pub runner: Arc<dyn ToolRunner>,
    pub hook: Arc<dyn Fn(HookRequest) + Send + Sync>,
    pub observe: Arc<dyn Fn(ExecutionEvent) + Send + Sync>,
}

/// 工具内部子操作主动暴露的开放事实；不得携带参数、结果或会话正文。
#[derive(Debug, Clone, PartialEq)]
pub struct ToolFact {
    pub kind: String,
    pub status: String,
    pub error: Option<String>,
    pub data: serde_json::Map<String, serde_json::Value>,
}

impl ToolFact {
    pub fn new(kind: impl Into<String>, status: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            status: status.into(),
            error: None,
            data: serde_json::Map::new(),
        }
    }

    pub fn data(mut self, key: impl Into<String>, value: impl Into<serde_json::Value>) -> Self {
        self.data.insert(key.into(), value.into());
        self
    }
}

impl ToolCtx {
    /// 由执行后端构造；`progress` 收到的是该调用的一段进度文本。
    pub fn new(
        call_id: String,
        cancel: CancelToken,
        progress: Arc<dyn Fn(&str) + Send + Sync>,
    ) -> Self {
        Self {
            call_id,
            deadline: None,
            child_sequence: Default::default(),
            runtime: None,
            cancel,
            progress,
            fact: Arc::new(|_| {}),
        }
    }

    /// 替换内部子操作事实出口；由 Agent 在构造每次调用上下文时安装。
    pub fn with_fact_reporter(self, reporter: Arc<dyn Fn(ToolFact) + Send + Sync>) -> Self {
        Self {
            fact: reporter,
            ..self
        }
    }

    /// 当前调用 id。
    pub fn call_id(&self) -> &str {
        &self.call_id
    }

    /// 调用是否已被取消。同步工具不会被强杀，只应在安全检查点自行提前返回；
    /// 强杀 / 超时 / 子进程隔离归工具执行后端（问题 002）。
    ///
    /// 注意：这个信号代表**整轮 / 整批**取消（用户停止、父任务中止等）。
    /// 执行后端自己的“单个工具超时”不要去触发它，否则会误伤同批其他调用与后续步骤；
    /// 单调用超时应在 [`ToolRunner`] 内部收敛成一条 `is_error` 的 [`ToolOutput`] 返回。
    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// 回报一段执行进度（如“已处理 3/10”）；界面实时可见，不进对话账本。
    pub fn progress(&self, text: impl Into<String>) {
        (self.progress)(&text.into());
    }

    /// 上报工具内部子操作；实现不得在此复制参数或输出正文。
    pub fn report_fact(&self, fact: ToolFact) {
        (self.fact)(fact);
    }
}

/// 一个工具。参数与结果都是 JSON 字符串；`Err` 会被内核转成错误工具结果。
///
/// 要求 `Send + Sync`：默认执行后端可把一批工具放到独立线程并发跑；
/// 工具内部的可变状态请自行加锁。
pub trait Tool: Send + Sync {
    fn name(&self) -> &str;
    fn description(&self) -> &str {
        ""
    }
    fn json_schema(&self) -> &str {
        "{}"
    }
    /// 工具定义的实际版本；未暴露时为 None，观察者不会伪造版本号。
    fn version(&self) -> Option<String> {
        None
    }
    /// Validate input without executing the tool. Typed tools can add their own
    /// argument checks here and reuse the parser in run.
    fn validate_arguments(&self, arguments: &str, _ctx: &ToolCtx) -> Result<(), String> {
        let value: serde_json::Value =
            serde_json::from_str(arguments).map_err(|e| format!("工具参数不是有效 JSON：{e}"))?;
        if !value.is_object() {
            return Err("工具参数须为 JSON 对象".into());
        }
        Ok(())
    }

    /// Optional structured data in addition to the legacy text projection.
    fn result_data(&self, output: &ToolOutput) -> Option<serde_json::Value> {
        (!output.is_error).then(|| serde_json::Value::String(output.content.clone()))
    }

    fn failure_message(&self, output: &ToolOutput) -> String {
        output.content.clone()
    }

    /// Some tools can report that execution began but its effects cannot be confirmed.
    fn outcome_unknown(&self, _output: &ToolOutput) -> bool {
        false
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String>;

    /// 该工具自身的批次执行偏好；`None` 表示跟随 Agent 的全局模式。
    /// 对齐 pi：一批里只要有一个工具声明 `Sequential`，整批串行执行，
    /// 避免有顺序依赖或共享副作用的工具被并发跑。
    fn execution_mode(&self) -> Option<ToolExecutionMode> {
        None
    }

    /// 最终文本结果的保留上限；工具可按自身输出格式覆盖。
    /// 默认对齐 pi durable harness：保留开头 50 KiB、2000 行。
    fn output_limits(&self) -> ToolOutputLimits {
        ToolOutputLimits::DEFAULT
    }
}

/// 工具最终文本进入账本和后续模型请求前的截断阈值。
/// 行数按换行分隔的实际行计算，文件末尾换行不额外制造一个空行。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ToolOutputLimits {
    pub max_bytes: usize,
    pub max_lines: usize,
}

impl ToolOutputLimits {
    pub const DEFAULT: Self = Self {
        max_bytes: 50 * 1024,
        max_lines: 2000,
    };
}

impl Default for ToolOutputLimits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// 一批工具的执行模式（对齐 pi `ToolExecutionMode`）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ToolExecutionMode {
    /// 一个跑完再跑下一个。默认：本仓工具多为有副作用的本地操作，
    /// 在缺少每工具 `executionMode` 声明前保守串行；需要并发时显式选 [`Self::Parallel`]。
    #[default]
    Sequential,
    /// 准备阶段通过的调用并发执行，结果仍按模型给出的原始顺序回灌。
    Parallel,
}

/// 单个工具调用的执行后端端口。
///
/// 循环负责批次调度、钩子和结果入账。执行器负责运行一次调用并返回工具结果。
pub trait ToolRunner: Send + Sync {
    fn execute(&self, tool: &dyn Tool, call: &ToolCall, ctx: &ToolCtx) -> ToolOutput;

    /// Report whether a failed call may have executed without a confirmed result.
    /// A custom runner that can distinguish confirmed failures should override this.
    fn execute_report(
        &self,
        tool: &dyn Tool,
        call: &ToolCall,
        ctx: &ToolCtx,
    ) -> (ToolOutput, bool) {
        let output = self.execute(tool, call, ctx);
        let unknown = output.is_error;
        (output, unknown)
    }
}

/// 模型网关发起一次请求，返回这条响应的统一事件流
/// （对齐 pi `streamSimple` / DSH `LlmRuntime.stream`）。
///
/// - 流是拉模式：调用方（恢复层 / 循环）逐事件消费并决定何时停止；
/// - `cancel` 直达发起处与块间读取，适配器在等待网络时也应能因取消而以
///   [`ModelEvent::Error`]（`Aborted`）结束流；
/// - 同步配置错误（缺密钥、非法模型 / 参数）在拿到流之前直接以 `Err` 返回
///   （对齐 pi `streamSimple` 同步 throw）；流一旦返回，建连后 / 生成中的失败
///   一律转成流内 [`ModelEvent::Error`] 终态，不抛异常；
/// - 重试由调用方的恢复策略决定，适配器不私自重发。
pub trait Model {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError>;

    /// 当前实际提供服务的模型 id；未知自定义适配器可返回 None。
    fn model_id(&self) -> Option<&str> {
        None
    }
}

/// 流式事件的外发口（界面对应 pi 的 `message_update` / DSH 的 chunk 订阅）。
///
/// 循环每收到一个统一事件就回调；这里只负责显示 / 转发，不决定控制流，也不写对话账本。
/// 默认空实现供无界面运行与测试使用。
pub trait StreamSink {
    fn on_event(&mut self, _event: &ModelEvent) {}
}

/// 协作式取消信号。内核在步边界、重试前、退避等待和流式块间检查它；
/// 适配器在网络等待中也应响应它（或在流被丢弃时中断请求）。
/// 已经在执行的同步工具不会被强杀，只能等其返回；工具超时 / 隔离归问题 002。
#[derive(Clone)]
pub struct CancelToken {
    /// 本令牌自身的取消状态；`u8::MAX` 表示未取消，其余取值与 [`CancelSource`] 对应。
    /// watch 同时给异步等待者提供唤醒，状态仍是唯一事实来源。
    state: Arc<watch::Sender<u8>>,
    /// 外层（父任务 / 会话 / 宿主）取消源。父取消对子令牌单向级联；
    /// 子令牌自身的取消或复位都不影响父。
    parent: Option<Arc<CancelToken>>,
}

const NOT_CANCELLED: u8 = u8::MAX;

impl Default for CancelToken {
    fn default() -> Self {
        Self {
            state: Arc::new(watch::channel(NOT_CANCELLED).0),
            parent: None,
        }
    }
}

impl CancelToken {
    /// 派生一个子取消令牌：父令牌取消会级联到它，子令牌自身的取消 / 复位不影响父。
    pub fn child(&self) -> CancelToken {
        CancelToken {
            state: Arc::new(watch::channel(NOT_CANCELLED).0),
            parent: Some(Arc::new(self.clone())),
        }
    }

    /// 以“用户停止”为来源取消。
    pub fn cancel(&self) {
        self.cancel_by(CancelSource::User);
    }

    /// 以指定来源取消（父任务 / 宿主销毁 / 钩子）；只写本令牌自身，不向父传播。
    pub fn cancel_by(&self, source: CancelSource) {
        self.state.send_replace(source as u8);
    }

    pub fn is_cancelled(&self) -> bool {
        if *self.state.borrow() != NOT_CANCELLED {
            return true;
        }
        self.parent
            .as_ref()
            .is_some_and(|parent| parent.is_cancelled())
    }

    /// 异步等待本令牌或任一父层取消。先订阅整条父链再检查状态，避免“检查后、
    /// 睡眠前”的取消丢失；单纯 reset 会唤醒循环，但未取消时继续等待。
    pub async fn cancelled(&self) {
        let mut receivers = Vec::new();
        let mut current = Some(self);
        while let Some(token) = current {
            receivers.push(token.state.subscribe());
            current = token.parent.as_deref();
        }

        loop {
            if self.is_cancelled() {
                return;
            }
            let changes = receivers
                .iter_mut()
                .map(|receiver| Box::pin(receiver.changed()));
            let _ = futures_util::future::select_all(changes).await;
        }
    }

    /// 取消来源；父层取消是更根本的原因，优先于子层自身来源。均未取消时为 `None`。
    pub fn source(&self) -> Option<CancelSource> {
        if let Some(parent) = self.parent.as_ref() {
            if let Some(source) = parent.source() {
                return Some(source);
            }
        }
        Self::decode(*self.state.borrow())
    }

    /// 清除本令牌自身的取消标记，不影响父令牌。
    ///
    /// 仅供内核在一次新的驱动开始时重建易失的“本次运行”取消层（等价于 pi 为每次
    /// invocation 新建 controller）；不对宿主暴露，避免误清父任务 / 销毁信号。
    pub(crate) fn reset_local(&self) {
        self.state.send_replace(NOT_CANCELLED);
    }

    fn decode(value: u8) -> Option<CancelSource> {
        match value {
            NOT_CANCELLED => None,
            0 => Some(CancelSource::User),
            1 => Some(CancelSource::Parent),
            2 => Some(CancelSource::Disposed),
            _ => Some(CancelSource::Hook),
        }
    }
}

/// 等待口：睡满返回 `true`；等待期间被取消返回 `false`。
///
/// 异步等待而不是占线程睡眠：重试退避期间不阻塞执行器，取消在一个分片内可见。
/// 跨重启的长等待 / 到点唤醒仍归持久化运行时与调度层（004、005）。
#[async_trait::async_trait(?Send)]
pub trait Sleeper {
    async fn sleep(&self, duration: Duration, cancel: &CancelToken) -> bool;
}
