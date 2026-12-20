//! 内核对外的稳定插口：模型、工具、压缩、等待、轮末裁决。
//! 真实 API、子进程 / WASM 插件、磁盘存储都只是这些插口的不同实现。

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::Stream;
use tokio::sync::watch;

use crate::inbox_flow::InboxFlow;
use crate::ledger::{Event, Ledger, TurnHistory};
use crate::types::{
    AssistantReply, CallOptions, CancelSource, ModelError, ModelEvent, ModelRequest, Msg, ToolCall,
    ToolOutput, ToolSpec,
};

/// 一次模型调用的事件流。本地（非 `Send`）流：当前内核是单任务协作式，
/// 模型流不跨线程；阻塞工具的并发由 [`ToolRunner`] 执行后端负责。
pub type ModelStream<'a> = Pin<Box<dyn Stream<Item = ModelEvent> + 'a>>;

/// 工具执行期上下文：取消查询与增量进度回报（对齐 pi 传给 `execute` 的
/// `signal` 与 `onUpdate`）。每个调用独占一个；进度由执行器接到 loop 事件口。
#[derive(Clone)]
pub struct ToolCtx {
    call_id: String,
    cancel: CancelToken,
    progress: Arc<dyn Fn(&str) + Send + Sync>,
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
            cancel,
            progress,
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

/// 按完整行保留开头内容；截断提示不计入保留正文阈值。
/// 在写入 ToolResult 前调用，因此被截掉的原文不会进入 JSONL 或模型历史。
pub(crate) fn bound_tool_output(content: &str, limits: ToolOutputLimits) -> String {
    let line_count = if content.is_empty() {
        0
    } else {
        content.split('\n').count() - usize::from(content.ends_with('\n'))
    };
    if content.len() <= limits.max_bytes && line_count <= limits.max_lines {
        return content.to_string();
    }

    let mut kept = String::new();
    for (index, line) in content.split_inclusive('\n').enumerate() {
        if index >= limits.max_lines || kept.len() + line.len() > limits.max_bytes {
            break;
        }
        kept.push_str(line);
    }
    if !kept.is_empty() && !kept.ends_with('\n') {
        kept.push('\n');
    }
    kept.push_str(&format!(
        "[工具输出已截断：仅保留开头最多 {} 行、{} 字节；被省略的原文未写入账本。]",
        limits.max_lines, limits.max_bytes
    ));
    kept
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
/// loop 只负责准备（取消 / 未知工具 / before 钩子）、批次调度与收尾（after 钩子、
/// 落账、回灌）；“工具到底怎么跑”是这一层的事：默认 [`InProcessRunner`] 在进程内
/// 直接调用并兜底 panic，将来的超时、子进程 / WASM 隔离、远端执行都实现本口替换，
/// 不改 loop 主干（对应问题 005）。
pub trait ToolRunner: Send + Sync {
    fn execute(&self, tool: &dyn Tool, call: &ToolCall, ctx: &ToolCtx) -> ToolOutput;
}

/// 默认进程内执行器：调用工具，panic 转成错误结果而不是炸掉进程。
pub struct InProcessRunner;

impl ToolRunner for InProcessRunner {
    fn execute(&self, tool: &dyn Tool, call: &ToolCall, ctx: &ToolCtx) -> ToolOutput {
        let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            tool.run(&call.arguments, ctx)
        }));
        match ran {
            Ok(Ok(output)) => output,
            Ok(Err(message)) => ToolOutput::error(message),
            Err(_) => ToolOutput::error(format!("工具 {} 内部异常，未得到结果", call.name)),
        }
    }
}

/// 工具注册表：按模型给出的名字查找工具与 schema；不含执行策略。
#[derive(Default)]
pub struct Registry {
    tools: BTreeMap<String, Box<dyn Tool>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, tool: Box<dyn Tool>) -> &mut Self {
        self.tools.insert(tool.name().to_string(), tool);
        self
    }

    pub fn has(&self, name: &str) -> bool {
        self.tools.contains_key(name)
    }

    pub fn get(&self, name: &str) -> Option<&dyn Tool> {
        self.tools.get(name).map(|t| t.as_ref())
    }

    /// 当前可执行工具名（有序），用于和上次声明给模型的集合做差异。
    pub fn names(&self) -> Vec<String> {
        self.tools.keys().cloned().collect()
    }

    pub fn specs(&self) -> Vec<ToolSpec> {
        self.tools
            .values()
            .map(|t| ToolSpec {
                name: t.name().to_string(),
                description: t.description().to_string(),
                json_schema: t.json_schema().to_string(),
            })
            .collect()
    }
}

/// 工具执行前后的统一钩子（对应 pi 的 beforeToolCall / afterToolCall）。
/// 这是循环编排的一部分；权限、审计、改写结果都挂这里，工具后端本身不感知。
pub trait ToolHook {
    /// 真正执行前调用。返回 `Err(output)` 表示拦截：不启动工具，直接把该结果回灌。
    fn before(&mut self, call: &ToolCall) -> Result<(), ToolOutput> {
        let _ = call;
        Ok(())
    }

    /// 执行（或被拦截得到结果）后调用，可改写最终回灌内容、错误标记与终止标记。
    fn after(&mut self, call: &ToolCall, output: ToolOutput) -> ToolOutput {
        let _ = call;
        output
    }
}

/// 默认空钩子：不拦截、不改写。
pub struct NoHook;

impl ToolHook for NoHook {}

/// 步前准入：一批已认领、尚未入账的用户输入在进入模型前接受检查。
/// 返回 `Err(reason)` 表示拒绝本步：输入退回队列，本轮以 `Blocked` 结束，不调用模型。
pub trait Admission {
    fn check(&mut self, inputs: &[String]) -> Result<(), String> {
        let _ = inputs;
        Ok(())
    }
}

/// 默认准入：全部放行。
pub struct AllowAll;

impl Admission for AllowAll {}

/// 模型网关（翻译公司前台）：发起一次请求，返回这条响应的统一事件流
/// （对齐 pi `streamSimple` / DSH `LlmRuntime.stream`）。
///
/// - 流是拉模式：调用方（恢复层 / 循环）逐事件消费并决定何时停止；
/// - `cancel` 直达发起处与块间读取，适配器在等待网络时也应能因取消而以
///   [`ModelEvent::Error`]（`Aborted`）结束流；
/// - 同步配置错误（缺密钥、非法模型 / 参数）在拿到流之前直接以 `Err` 返回
///   （对齐 pi `streamSimple` 同步 throw）；流一旦返回，建连后 / 生成中的失败
///   一律转成流内 [`ModelEvent::Error`] 终态，不抛异常；
/// - 重试由 [`crate::recovery`] 决定，适配器不私自重发。
pub trait Model {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError>;
}

/// 流式事件的外发口（界面对应 pi 的 `message_update` / DSH 的 chunk 订阅）。
///
/// 循环每收到一个统一事件就回调；这里只负责显示 / 转发，不决定控制流，也不写对话账本。
/// 默认空实现供无界面运行与测试使用。
pub trait StreamSink {
    fn on_event(&mut self, _event: &ModelEvent) {}
}

/// 不消费任何增量的空出口。
pub struct NoSink;

impl StreamSink for NoSink {}

/// loop 生命周期与易失实时事件（对应 pi `AgentEvent` 的编排 / 增量部分）。
///
/// 与 [`StreamSink`] 的分工：模型原始流块仍先送 [`StreamSink`]；需要让宿主读模型
/// 统一外发的文本 / 思考增量会额外转成对应的 [`LoopEvent`]。轮次、步、消息入账、
/// 工具开始 / 进度 / 结束、重试等编排事实走这里。其中落账事实携带与 JSONL 账本一致的
/// 完整 [`Event`]，前台可直接渲染，不必再回读文件；文本 / 思考 / 模型工具调用流与
/// 工具执行进度不落账本。
/// 回调是同步的：慢的外发（网络推送）应由实现内部转异步队列，避免拖慢循环。
#[derive(Debug, Clone, PartialEq)]
pub enum LoopEvent {
    /// 一次 `run` 开始（先于崩溃恢复与认领）。
    RunStarted,
    /// 一次 `run` 结束，携带最终轮结束原因。
    RunEnded { reason: crate::types::TurnEnd },
    /// 一条事实已写入账本（含全局序号与信封时间）。
    Recorded { seq: u64, ts_ms: u64, event: Event },
    /// 模型文本增量（不落账本，仅实时外发；重连后只能由最终 Assistant 事件对齐）。
    ModelTextDelta {
        turn: u64,
        step: u64,
        index: u32,
        delta: String,
    },
    /// 模型思考增量（不落账本，仅实时外发；重连后不能据此还原完整思考块）。
    ModelThinkingDelta {
        turn: u64,
        step: u64,
        index: u32,
        delta: String,
    },
    /// 模型开始生成一个工具调用（不落账本；id / name 可能随后补齐）。
    ModelToolCallStart {
        turn: u64,
        step: u64,
        index: u32,
        call_id: Option<String>,
        name: Option<String>,
    },
    /// 工具调用参数 JSON 原文增量（不落账本，需按 index 顺序拼接）。
    ModelToolCallArgumentsDelta {
        turn: u64,
        step: u64,
        index: u32,
        arguments_delta: String,
    },
    /// 工具调用的权威完整形态（不落账本，最终 Assistant 事件负责持久对齐）。
    ModelToolCallEnd {
        turn: u64,
        step: u64,
        index: u32,
        call: crate::types::ToolCall,
    },
    /// 工具执行中的增量进度（不落账本，仅实时外发）。
    ToolProgress {
        turn: u64,
        step: u64,
        call_id: String,
        name: String,
        text: String,
    },
}

/// loop 编排事件的外发口；默认空实现供无界面运行与测试使用。
pub trait LoopSink {
    fn on_loop_event(&mut self, _event: &LoopEvent) {}

    /// 收件箱事件已落账并应用到内存投影后回调；`changed_ids` 是本次事件影响的
    /// 提交批次，可据此只发布 queued / claimed / running / unanswered 等即时状态。
    fn on_inbox_changed(&mut self, _flow: &InboxFlow, _changed_ids: &[u64]) {}

    /// 一个 turn 的 `TurnEnded` 已落账并应用到投影后回调。此时该轮认领与结算
    /// 均已完成，`claimed_ids` 可用于只发布本轮提交的最终结果和历史，不必等
    /// 同一次 `run_pending` 后续 turn 全部排空。
    fn on_turn_ended(&mut self, _flow: &InboxFlow, _claimed_ids: &[u64], _history: &TurnHistory) {}
}

/// 不消费 loop 事件的空出口。
pub struct NoLoopSink;

impl LoopSink for NoLoopSink {}

/// 压缩策略：正常在步前决定是否落压缩检查点；上下文超长时可被强制触发一次反应式压缩。
///
/// 异步端口：真正的摘要通常是一次慢模型请求，内核在 `await` 期间让出执行权，
/// 取消经 `cancel` 透传（对齐 pi 把压缩放在可等待的准备阶段、整轮携带 abort signal）。
/// 压缩器只产出 `(截止序号, 摘要)`；何时落 [`Event::Compaction`]、
/// 压缩返回后如何二次取插话，由 loop 固定，不在本 trait 内决定。
#[async_trait::async_trait(?Send)]
pub trait Compactor {
    /// 步前主动压缩（如达到阈值）。`fixed_context_tokens` 是当前系统提示与工具定义的
    /// 估算，只应在压缩器没有可信 usage 基线时加入；已有 usage 通常已包含这部分。
    async fn maybe_compact(
        &self,
        ledger: &Ledger,
        fixed_context_tokens: u64,
        cancel: &CancelToken,
    ) -> Option<(u64, String)>;

    /// 模型返回“上下文过长”后的反应式压缩。返回新检查点则内核用更小上下文重试一次；
    /// 默认不支持，直接把超长错误结束本轮。
    async fn compact_on_overflow(
        &self,
        _ledger: &Ledger,
        _cancel: &CancelToken,
    ) -> Option<(u64, String)> {
        None
    }
}

pub struct NoCompaction;

#[async_trait::async_trait(?Send)]
impl Compactor for NoCompaction {
    async fn maybe_compact(
        &self,
        _ledger: &Ledger,
        _fixed_context_tokens: u64,
        _cancel: &CancelToken,
    ) -> Option<(u64, String)> {
        None
    }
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

pub struct StdSleeper;

impl StdSleeper {
    /// 分片等待的粒度：取消信号最迟在这个间隔内被看到。
    const STEP: Duration = Duration::from_millis(25);
}

#[async_trait::async_trait(?Send)]
impl Sleeper for StdSleeper {
    async fn sleep(&self, duration: Duration, cancel: &CancelToken) -> bool {
        let mut remaining = duration;
        while remaining > Duration::ZERO {
            if cancel.is_cancelled() {
                return false;
            }
            let step = Self::STEP.min(remaining);
            tokio::time::sleep(step).await;
            remaining = remaining.saturating_sub(step);
        }
        !cancel.is_cancelled()
    }
}

pub struct NoSleep;

#[async_trait::async_trait(?Send)]
impl Sleeper for NoSleep {
    async fn sleep(&self, _duration: Duration, cancel: &CancelToken) -> bool {
        !cancel.is_cancelled()
    }
}

/// 轮末裁决（仅在模型这一次没有调用工具时询问）。
///
/// 继续的真实来源是“有东西要给模型”：注入下一步消息，或一次性的裸续步。
/// 工具结果、队列插队会自然驱动下一步，不经过这里。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Decision {
    /// 作为下一步插队消息注入的上下文（对应 DSH additionalContexts / steering）。
    pub inject_steps: Vec<String>,
    /// 不新增用户消息、仅凭已有上下文再走一步；内核保证每个 turn 最多兑现一次，
    /// 避免无状态判官每步都要求继续而无限空转。
    pub continue_once: bool,
}

impl Decision {
    /// 停止本轮（默认）。
    pub fn stop() -> Self {
        Self::default()
    }

    /// 注入若干下一步消息并继续。
    pub fn inject(steps: Vec<String>) -> Self {
        Self {
            inject_steps: steps,
            continue_once: false,
        }
    }

    /// 仅凭已有上下文再续一步（每轮一次）。
    pub fn continue_once() -> Self {
        Self {
            inject_steps: Vec::new(),
            continue_once: true,
        }
    }
}

pub trait Decider {
    /// 模型没有调用工具时的轮末裁决：默认停止；可注入下一步上下文或要求一次性续步。
    fn decide(&self, last: &AssistantReply) -> Decision;
}

pub struct DefaultDecider;

impl Decider for DefaultDecider {
    fn decide(&self, _last: &AssistantReply) -> Decision {
        Decision::default()
    }
}

/// 一个刚结束的 step 的可观察信息（传给 [`TurnHooks::prepare_next_step`]）。
#[derive(Debug, Clone, PartialEq)]
pub struct StepInfo {
    pub turn: u64,
    pub step: u64,
    /// 模型这一次的完整回复（含工具调用与停止原因）。
    pub reply: AssistantReply,
    /// 本批工具按调用原序的结果：`(call_id, is_error, content)`。
    pub tool_results: Vec<(String, bool, String)>,
}

/// 每次模型请求前的可观察信息（传给 [`TurnHooks::prepare_request`]）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestInfo {
    pub turn: u64,
    pub step: u64,
}

/// 准备钩子返回的运行时覆盖；所有字段 `None` 表示保持当前值。
///
/// 对应 pi `AgentLoopTurnUpdate` / `AgentRequestUpdate`：可换系统提示、调用选项
/// （思考档 / 缓存）、模型实例或工具集。模型与工具由外层装配（006 / 005），
/// loop 只负责在指定时机替换并让变更生效，不负责构造它们。
#[derive(Default)]
pub struct HookUpdate {
    pub system: Option<String>,
    pub options: Option<CallOptions>,
    pub model: Option<Box<dyn Model>>,
    pub tools: Option<Registry>,
    /// 仅 `prepare_next_step` 消费：在下一步前作为内核注入上下文入账（非用户原话）。
    /// `prepare_request` 返回时该字段被忽略。
    pub notes: Vec<String>,
}

impl HookUpdate {
    /// 只注入若干上下文说明，其余不变。
    pub fn notes(texts: Vec<String>) -> Self {
        Self {
            notes: texts,
            ..Default::default()
        }
    }
}

/// 工具批次结束后的宿主裁决（对应 pi 每个 step 后 `finishTurn` 在工具步的 `end`）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BatchDecision {
    /// 立即正常结束本轮：工具结果已落账，但不再回灌模型发起下一次请求。
    pub end_turn: bool,
    /// 插入下一步队列的消息；非空时即使工具自报全部 `terminate` 也强制再走一步。
    pub inject_steps: Vec<String>,
}

impl BatchDecision {
    /// 不干预，沿用内核默认（全部 terminate 才收尾，否则结果回灌继续）。
    pub fn proceed() -> Self {
        Self::default()
    }

    /// 宿主在工具批次后主动正常收尾。
    pub fn end() -> Self {
        Self {
            end_turn: true,
            inject_steps: Vec::new(),
        }
    }

    /// 注入若干下一步消息并继续。
    pub fn inject(steps: Vec<String>) -> Self {
        Self {
            end_turn: false,
            inject_steps: steps,
        }
    }
}

/// step 之间与请求之前的异步准备口（对齐 pi `prepareNextTurn` / `prepareRequest`）。
///
/// 典型用途：压缩 / 上下文整理后替换系统提示或模型、按上一步结果切换思考档、
/// 动态换工具集、注入下一步说明。默认全部不干预。
#[async_trait::async_trait(?Send)]
pub trait TurnHooks {
    /// 一个 step 结束且 loop 决定继续时、下一次认领前调用。
    /// 返回的 `notes` 先入账，运行时覆盖随后生效。
    async fn prepare_next_step(&mut self, info: &StepInfo) -> Option<HookUpdate> {
        let _ = info;
        None
    }

    /// 每次真正发起模型请求前调用（插队消息与工具变更声明均已入账）。
    /// 可替换本次及后续请求使用的系统提示 / 选项 / 模型 / 工具集。
    async fn prepare_request(&mut self, info: &RequestInfo) -> Option<HookUpdate> {
        let _ = info;
        None
    }

    /// 请求前的消息投影变换（对齐 pi `transformContext`）。
    ///
    /// 输入是账本投影出的完整消息，返回值**只用于这一次模型请求，不回写账本、
    /// 不改变持久 transcript**。典型用途：按当前状态即时裁剪旧消息、过滤 / 折叠
    /// 系统声明、注入仅本次生效的外部检索上下文。需要跨轮保留、成为对话事实的内容，
    /// 仍应通过 [`HookUpdate::notes`]、工具附加上下文或插队消息落账，而不是只在这里改。
    ///
    /// 契约（同 pi）：本变换不返回错误——外部 IO 失败时由实现内部兜底并返回原消息；
    /// 取消经 `cancel` 透传。实现需自行保持 assistant 工具调用与对应 tool 结果成对，
    /// 否则提供商会拒绝请求；内核不重写变换结果。
    async fn transform_messages(&mut self, messages: Vec<Msg>, _cancel: &CancelToken) -> Vec<Msg> {
        messages
    }

    /// 一批工具执行并落账后、内核按 `terminate` 聚合决定收尾还是回灌之前调用。
    /// 返回 `None` 表示不干预；[`BatchDecision::end`] 可在工具未要求终止时由宿主
    /// 正常刹车，[`BatchDecision::inject`] 可补入下一步消息。
    async fn after_tool_batch(&mut self, info: &StepInfo) -> Option<BatchDecision> {
        let _ = info;
        None
    }
}

/// 空准备钩子：运行时状态全程不变。
pub struct NoHooks;

#[async_trait::async_trait(?Send)]
impl TurnHooks for NoHooks {}

#[cfg(test)]
mod tool_output_tests {
    use super::*;

    #[test]
    fn bounds_complete_lines_by_count_and_utf8_bytes() {
        let by_lines = bound_tool_output(
            "aa\nbb\ncc",
            ToolOutputLimits {
                max_bytes: 100,
                max_lines: 2,
            },
        );
        assert!(by_lines.starts_with("aa\nbb\n"), "{by_lines}");
        assert!(!by_lines.contains("cc"), "{by_lines}");
        assert!(by_lines.contains("2 行"), "{by_lines}");

        let by_bytes = bound_tool_output(
            "aa\nbb\ncc",
            ToolOutputLimits {
                max_bytes: 4,
                max_lines: 10,
            },
        );
        assert!(by_bytes.starts_with("aa\n"), "{by_bytes}");
        assert!(!by_bytes.contains("bb"), "{by_bytes}");

        let unicode = bound_tool_output(
            "éé\nnext",
            ToolOutputLimits {
                max_bytes: 4,
                max_lines: 10,
            },
        );
        assert!(unicode.starts_with("[工具输出已截断"), "{unicode}");
        assert!(!unicode.contains("next"), "{unicode}");

        let trailing_newline = "a\nb\n";
        assert_eq!(
            bound_tool_output(
                trailing_newline,
                ToolOutputLimits {
                    max_bytes: 4,
                    max_lines: 2,
                },
            ),
            trailing_newline
        );
    }
}

#[cfg(test)]
mod cancel_tests {
    use super::*;
    use futures_util::FutureExt;

    #[tokio::test]
    async fn cancelled_wait_wakes_from_parent() {
        let parent = CancelToken::default();
        let child = parent.child();
        let mut waiting = Box::pin(child.cancelled());

        assert!(waiting.as_mut().now_or_never().is_none());
        parent.cancel_by(CancelSource::Disposed);
        tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("父层取消应唤醒子令牌等待");
        assert_eq!(child.source(), Some(CancelSource::Disposed));
    }

    #[test]
    fn cancel_records_user_source() {
        let token = CancelToken::default();
        token.cancel();
        assert!(token.is_cancelled());
        assert_eq!(token.source(), Some(CancelSource::User));
    }

    #[test]
    fn child_cancel_does_not_propagate_to_parent() {
        let parent = CancelToken::default();
        let child = parent.child();
        child.cancel();

        assert!(child.is_cancelled());
        assert!(!parent.is_cancelled());
        assert_eq!(parent.source(), None);
    }

    #[test]
    fn parent_source_takes_precedence_over_child() {
        let parent = CancelToken::default();
        let child = parent.child();
        parent.cancel_by(CancelSource::Parent);
        child.cancel_by(CancelSource::Hook);

        assert!(parent.is_cancelled());
        assert!(child.is_cancelled());
        assert_eq!(child.source(), Some(CancelSource::Parent));
    }

    #[test]
    fn reset_local_clears_self_but_not_parent_cascade() {
        let parent = CancelToken::default();
        let child = parent.child();

        child.cancel();
        assert!(child.is_cancelled());
        child.reset_local();
        assert!(!child.is_cancelled());

        parent.cancel_by(CancelSource::Disposed);
        assert!(child.is_cancelled());
        child.reset_local();
        assert!(child.is_cancelled());
        assert_eq!(child.source(), Some(CancelSource::Disposed));
    }
}
