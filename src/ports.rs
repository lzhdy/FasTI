//! 单 Agent 循环的钩子、注册表、默认实现与依赖会话投影的观察接口。
//! 基础端口通过原有路径重导出。

use std::collections::BTreeMap;
use std::time::Duration;

use crate::compaction::{RequestBudget, RequestTokens};
use crate::contracts::{
    AssistantReply, CallOptions, Event, ModelAttemptEnd, Msg, RunOrigin, ToolCall,
    ToolExecutionEnd, ToolFact, ToolOutput, ToolSpec,
};
pub use crate::contracts::{
    CancelToken, LoopEvent, Model, ModelStream, Sleeper, StreamSink, Tool, ToolCtx,
    ToolExecutionMode, ToolOutputLimits, ToolRunner,
};
use crate::inbox_flow::InboxFlow;
use crate::ledger::{Ledger, TurnHistory};
use crate::session_state::{Backend, Confirmed, SessionState};

/// 按完整行保留开头内容；截断提示不计入保留正文阈值。
/// 在写入 ToolResult 前调用，被截掉的原文不会进入会话日志或模型历史。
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

/// 默认进程内执行器：调用工具，panic 转成错误结果而不是炸掉进程。
pub struct InProcessRunner;

impl ToolRunner for InProcessRunner {
    fn execute(&self, tool: &dyn Tool, call: &ToolCall, ctx: &ToolCtx) -> ToolOutput {
        self.execute_report(tool, call, ctx).0
    }

    fn execute_report(
        &self,
        tool: &dyn Tool,
        call: &ToolCall,
        ctx: &ToolCtx,
    ) -> (ToolOutput, bool) {
        let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            tool.run(&call.arguments, ctx)
        }));
        match ran {
            Ok(Ok(output)) => (output, false),
            Ok(Err(message)) => (ToolOutput::error(message), false),
            Err(_) => (
                ToolOutput::error(format!("工具 {} 内部异常，未得到结果", call.name)),
                true,
            ),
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

/// 不消费任何增量的空出口。
pub struct NoSink;

impl StreamSink for NoSink {}

/// loop 编排事件的外发口；默认空实现供无界面运行与测试使用。
pub trait LoopSink {
    fn on_loop_event(&mut self, _event: &LoopEvent) {}

    /// 收件箱事件已落账并应用到内存投影后回调；`changed_ids` 是本次事件影响的
    /// 提交批次，可据此只发布 queued / claimed / running / unanswered 等即时状态。
    fn on_inbox_changed(&mut self, _flow: &InboxFlow, _changed_ids: &[u64]) {}

    /// 一个 turn 已认领提交、尚未写入 TurnStarted 时回调；用于建立提交与轮步的因果。
    fn on_turn_started(&mut self, _turn: u64, _flow: &InboxFlow, _claimed_ids: &[u64]) {}

    /// 一个 turn 的 `TurnEnded` 已落账并应用到投影后回调。此时该轮认领与结算
    /// 均已完成，`claimed_ids` 可用于只发布本轮提交的最终结果和历史，不必等
    /// 同一次 `run_pending` 后续 turn 全部排空。
    fn on_turn_ended(&mut self, _flow: &InboxFlow, _claimed_ids: &[u64], _history: &TurnHistory) {}

    /// 新驱动开始前的外部因果来源；与 RunStarted 事件成对，不含输入正文。
    fn on_run_started(&mut self, _origin: Option<&RunOrigin>) {}

    /// 模型适配器边界。request_id 标识逻辑请求，attempt 标识其中一次真实流尝试。
    fn on_model_attempt_started(
        &mut self,
        _turn: u64,
        _step: u64,
        _request_id: u64,
        _attempt: u32,
        _model: Option<&str>,
    ) {
    }

    fn on_model_attempt_ended(
        &mut self,
        _turn: u64,
        _step: u64,
        _request_id: u64,
        _attempt: u32,
        _end: &ModelAttemptEnd,
    ) {
    }

    /// 通过准备阶段并真正交给 ToolRunner 的执行。
    fn on_tool_execution_started(
        &mut self,
        _turn: u64,
        _step: u64,
        _call_id: &str,
        _name: &str,
        _version: Option<&str>,
    ) {
    }

    fn on_tool_execution_ended(
        &mut self,
        _turn: u64,
        _step: u64,
        _call_id: &str,
        _end: &ToolExecutionEnd,
    ) {
    }

    /// 工具在参数校验、准入或 before hook 阶段被拦截，未进入执行器。
    fn on_tool_prepare_failed(
        &mut self,
        _turn: u64,
        _step: u64,
        _call_id: &str,
        _name: &str,
        _reason: &str,
    ) {
    }

    /// 工具内部子操作主动上报的开放事实。
    fn on_tool_fact(&mut self, _turn: u64, _step: u64, _call_id: &str, _fact: &ToolFact) {}

    /// 从当前会话投影读取模型消息；count 是消息条数，不是正文。
    fn on_session_read(&mut self, _turn: u64, _step: u64, _kind: &str, _count: usize) {}

    /// 账本 / 自定义 Session 提交失败。不能依赖成功后的 Recorded 事件发现它。
    fn on_storage_error(&mut self, _error: &std::io::Error) {}

    fn on_recovery_completed(
        &mut self,
        _resume: bool,
        _cold_start: bool,
        _max_turn: u64,
        _event_count: usize,
    ) {
    }

    fn on_compaction_started(&mut self, _turn: u64, _step: u64, _phase: &str) {}

    fn on_compaction_usage(
        &mut self,
        _turn: u64,
        _step: u64,
        _phase: &str,
        _usage: &crate::contracts::Usage,
    ) {
    }

    fn on_compaction(
        &mut self,
        _turn: u64,
        _step: u64,
        _phase: &str,
        _committed: bool,
        _cancelled: bool,
        _error: Option<String>,
    ) {
    }
}

/// 只在一次提交或一次模型请求期间借用。普通事件和重试计划共享同一个确认与发布顺序。
pub(crate) struct LoopRecorder<'a> {
    target: &'a mut dyn BatchWriter,
    pub sink: &'a mut dyn LoopSink,
}

trait BatchWriter {
    fn write(&mut self, events: Vec<Event>, confirmed: &mut Confirmed<'_>) -> std::io::Result<()>;
}

impl<B: Backend> BatchWriter for SessionState<B> {
    fn write(&mut self, events: Vec<Event>, confirmed: &mut Confirmed<'_>) -> std::io::Result<()> {
        self.commit_batch(events, confirmed)
    }
}

// 独立的 complete_with_retry 只写重试计划，保留只读与事务账本的直接写入限制。
impl BatchWriter for Ledger {
    fn write(&mut self, events: Vec<Event>, confirmed: &mut Confirmed<'_>) -> std::io::Result<()> {
        let first = self.records().len();
        self.try_append_batch(events)?;
        for record in &self.records()[first..] {
            confirmed(record, None);
        }
        Ok(())
    }
}

impl<'a> LoopRecorder<'a> {
    pub fn for_agent<B: Backend>(
        session: &'a mut SessionState<B>,
        sink: &'a mut dyn LoopSink,
    ) -> Self {
        Self {
            target: session,
            sink,
        }
    }

    pub fn standalone(ledger: &'a mut Ledger, sink: &'a mut dyn LoopSink) -> Self {
        Self {
            target: ledger,
            sink,
        }
    }

    pub fn record_batch(&mut self, events: Vec<Event>) -> std::io::Result<()> {
        let mut publish = |record: &crate::contracts::Record,
                           change: Option<(&InboxFlow, &[u64])>| {
            if let Some((flow, ids)) = change {
                self.sink.on_inbox_changed(flow, ids);
            }
            self.sink.on_loop_event(&LoopEvent::Recorded {
                seq: record.seq,
                ts_ms: record.ts_ms,
                event: record.event.clone(),
            });
        };
        match self.target.write(events, &mut publish) {
            Ok(()) => Ok(()),
            Err(error) => {
                self.sink.on_storage_error(&error);
                Err(error)
            }
        }
    }
}

/// 不消费 loop 事件的空出口。
pub struct NoLoopSink;

impl LoopSink for NoLoopSink {}

/// 压缩器返回的检查点与可选诊断。普通“无需压缩”使用 `checkpoint=None, error=None`；
/// 模型失败或摘要未通过完整性校验时把原因放入 error，不能伪报为无需压缩。
#[derive(Debug, Clone)]
pub struct CompactionOutcome {
    pub usage: Option<crate::contracts::Usage>,
    pub checkpoint: Option<(u64, String)>,
    pub error: Option<String>,
}

impl CompactionOutcome {
    pub fn no_checkpoint() -> Self {
        Self {
            usage: None,
            checkpoint: None,
            error: None,
        }
    }

    pub fn failed(error: impl Into<String>) -> Self {
        Self {
            usage: None,
            checkpoint: None,
            error: Some(error.into()),
        }
    }
}

impl From<Result<Option<(u64, String)>, String>> for CompactionOutcome {
    fn from(result: Result<Option<(u64, String)>, String>) -> Self {
        match result {
            Ok(checkpoint) => Self {
                usage: None,
                checkpoint,
                error: None,
            },
            Err(error) => Self::failed(error),
        }
    }
}

/// Ledger 会话可选的持久压缩策略。仅裁剪本次请求时使用 [`TurnHooks::transform_messages`]。
///
/// 异步端口：真正的摘要通常是一次慢模型请求，内核在 `await` 期间让出执行权，
/// 取消经 `cancel` 透传（对齐 pi 把压缩放在可等待的准备阶段、整轮携带 abort signal）。
/// 压缩器只产出 `(截止序号, 摘要)`；何时落 [`crate::contracts::Event::Compaction`]、
/// 压缩返回后如何二次取插话，由 loop 固定，不在本 trait 内决定。
#[async_trait::async_trait(?Send)]
pub trait Compactor {
    /// The proactive budget this strategy offers to its caller, when configured.
    fn request_budget(&self) -> Option<RequestBudget> {
        None
    }

    /// Called only after measuring an assembled request that cannot fit.
    async fn compact_for_request(
        &self,
        ledger: &Ledger,
        _request: &crate::contracts::ModelRequest,
        tokens: RequestTokens,
        cancel: &CancelToken,
    ) -> CompactionOutcome {
        self.maybe_compact_with_diagnostic(ledger, tokens.fixed_input, cancel)
            .await
    }

    /// 步前主动压缩（如达到阈值）。`fixed_context_tokens` 是当前系统提示与工具定义的
    /// 估算，只应在压缩器没有可信 usage 基线时加入；已有 usage 通常已包含这部分。
    async fn maybe_compact(
        &self,
        ledger: &Ledger,
        fixed_context_tokens: u64,
        cancel: &CancelToken,
    ) -> Option<(u64, String)>;

    /// Agent 实际调用的诊断版本。默认兼容旧压缩器；具备内部失败信息的实现可覆盖。
    async fn maybe_compact_with_diagnostic(
        &self,
        ledger: &Ledger,
        fixed_context_tokens: u64,
        cancel: &CancelToken,
    ) -> CompactionOutcome {
        CompactionOutcome {
            usage: None,
            checkpoint: self
                .maybe_compact(ledger, fixed_context_tokens, cancel)
                .await,
            error: None,
        }
    }

    /// 模型返回“上下文过长”后的反应式压缩。返回新检查点则内核用更小上下文重试一次；
    /// 默认不支持，直接把超长错误结束本轮。
    async fn compact_on_overflow(
        &self,
        _ledger: &Ledger,
        _cancel: &CancelToken,
    ) -> Option<(u64, String)> {
        None
    }

    async fn compact_on_overflow_with_diagnostic(
        &self,
        ledger: &Ledger,
        cancel: &CancelToken,
    ) -> CompactionOutcome {
        CompactionOutcome {
            usage: None,
            checkpoint: self.compact_on_overflow(ledger, cancel).await,
            error: None,
        }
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

/// 每步记录回复及工具结果后，由 [`TurnHooks::after_step`] 返回的裁决。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum StepDecision {
    /// 无工具调用或全部工具要求终止时结束，否则回灌工具结果。
    #[default]
    Default,
    /// 结束本轮，保留已有的输出截断状态。
    End,
    /// 追加下一步输入并继续。没有非空白输入时沿用默认行为。
    Inject(Vec<String>),
    /// 默认会结束时，允许仅凭已有上下文再请求一次。每轮最多一次。
    ContinueOnce,
}

/// 刚结束的 step，供 [`TurnHooks::after_step`] 使用。
#[derive(Debug, Clone, PartialEq)]
pub struct StepInfo {
    pub turn: u64,
    pub step: u64,
    /// 模型这一次的完整回复（含工具调用与停止原因）。
    pub reply: AssistantReply,
    /// 本批工具按调用原序的结果：`(call_id, is_error, content)`。
    pub tool_results: Vec<(String, bool, String)>,
}

/// 请求消息的变换时机。两种变换都只影响本次请求。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessagePhase {
    /// 输入是当前会话的消息投影，可主动压缩、过滤或临时补充上下文。
    BeforeRequest,
    /// 输入是刚刚超长的实际出站消息，可能已经过主动压缩。
    Overflow,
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
    /// 由 `after_step` 返回且确认继续时，在下一步前作为上下文记录。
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

/// 步末裁决和请求前的异步钩子。
///
/// 典型用途：压缩 / 上下文整理后替换系统提示或模型、按上一步结果切换思考档、
/// 动态换工具集、注入下一步说明。默认全部不干预。
#[async_trait::async_trait(?Send)]
pub trait TurnHooks {
    /// 组装模型请求时调用，压缩后重建请求会再次调用。此时插队消息已入账。
    /// 可替换本次及后续请求使用的系统提示 / 选项 / 模型 / 工具集。
    async fn prepare_request(&mut self, info: &RequestInfo) -> Option<HookUpdate> {
        let _ = info;
        None
    }

    /// 返回仅用于本次请求的替代消息，不改变会话状态。实现需保留工具调用与结果的配对。
    /// 请求前返回 None 则使用原投影。超长时返回 None 或原消息则保留原错误或截断回复，
    /// 返回不同的消息则用原请求配置重试一次。若 Ledger 已写入恢复检查点，则从新投影
    /// 重新准备请求，不再调用 Overflow。需跨请求保留的摘要由会话或 Ledger 压缩器处理。
    async fn transform_messages(
        &mut self,
        _phase: MessagePhase,
        _messages: &[Msg],
        _cancel: &CancelToken,
    ) -> Option<Vec<Msg>> {
        None
    }

    /// 回复和工具结果记录后，一次返回步末裁决和可选的下一步更新。
    /// 模型失败、中止或工具调用身份无效时跳过。更新本身不会触发续步。
    /// 仅在确认继续且记录 StepEnded 后，先写入 notes，再应用运行时覆盖。
    async fn after_step(&mut self, _info: &StepInfo) -> (StepDecision, Option<HookUpdate>) {
        (StepDecision::Default, None)
    }
}

/// Runs hooks in installation order. Later explicit updates win for the same
/// field. Other fields survive, and the next transform sees the previous output.
pub struct TurnHookChain(Vec<Box<dyn TurnHooks>>);

impl TurnHookChain {
    pub fn new(hooks: Vec<Box<dyn TurnHooks>>) -> Self {
        Self(hooks)
    }
}

fn merge_hook_update(current: &mut Option<HookUpdate>, next: HookUpdate) {
    let destination = current.get_or_insert_with(HookUpdate::default);
    if next.system.is_some() {
        destination.system = next.system;
    }
    if next.options.is_some() {
        destination.options = next.options;
    }
    if next.model.is_some() {
        destination.model = next.model;
    }
    if next.tools.is_some() {
        destination.tools = next.tools;
    }
    destination.notes.extend(next.notes);
}

#[async_trait::async_trait(?Send)]
impl TurnHooks for TurnHookChain {
    async fn prepare_request(&mut self, info: &RequestInfo) -> Option<HookUpdate> {
        let mut combined = None;
        for hook in &mut self.0 {
            if let Some(update) = hook.prepare_request(info).await {
                merge_hook_update(&mut combined, update);
            }
        }
        combined
    }

    async fn transform_messages(
        &mut self,
        phase: MessagePhase,
        messages: &[Msg],
        cancel: &CancelToken,
    ) -> Option<Vec<Msg>> {
        let mut current: Option<Vec<Msg>> = None;
        for hook in &mut self.0 {
            if cancel.is_cancelled() {
                break;
            }
            if let Some(next) = hook
                .transform_messages(phase, current.as_deref().unwrap_or(messages), cancel)
                .await
            {
                current = Some(next);
            }
        }
        current
    }

    async fn after_step(&mut self, info: &StepInfo) -> (StepDecision, Option<HookUpdate>) {
        let mut combined = None;
        let mut end = false;
        let mut continue_once = false;
        let mut injected = Vec::new();
        for hook in &mut self.0 {
            let (decision, update) = hook.after_step(info).await;
            if let Some(update) = update {
                merge_hook_update(&mut combined, update);
            }
            match decision {
                StepDecision::Default => {}
                StepDecision::End => end = true,
                StepDecision::ContinueOnce => continue_once = true,
                StepDecision::Inject(inputs) => {
                    injected.extend(inputs.into_iter().filter(|text| !text.trim().is_empty()))
                }
            }
        }
        // End takes precedence. Meaningful injections come next and retain hook order.
        let decision = if end {
            StepDecision::End
        } else if !injected.is_empty() {
            StepDecision::Inject(injected)
        } else if continue_once {
            StepDecision::ContinueOnce
        } else {
            StepDecision::Default
        };
        (decision, combined)
    }
}

/// 保留默认循环行为，不修改运行时状态。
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
    use crate::contracts::CancelSource;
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
