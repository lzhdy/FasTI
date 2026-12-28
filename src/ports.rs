//! 单 Agent 循环的钩子、注册表、默认实现与依赖会话投影的观察接口。
//! 基础端口通过原有路径重导出。

use std::collections::BTreeMap;
use std::time::Duration;

use crate::contracts::{AssistantReply, CallOptions, Event, Msg, ToolCall, ToolOutput, ToolSpec};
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

/// 不消费任何增量的空出口。
pub struct NoSink;

impl StreamSink for NoSink {}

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
        self.target.write(events, &mut publish)
    }
}

/// 不消费 loop 事件的空出口。
pub struct NoLoopSink;

impl LoopSink for NoLoopSink {}

/// 压缩策略：正常在步前决定是否落压缩检查点；上下文超长时可被强制触发一次反应式压缩。
///
/// 异步端口：真正的摘要通常是一次慢模型请求，内核在 `await` 期间让出执行权，
/// 取消经 `cancel` 透传（对齐 pi 把压缩放在可等待的准备阶段、整轮携带 abort signal）。
/// 压缩器只产出 `(截止序号, 摘要)`；何时落 [`crate::contracts::Event::Compaction`]、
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
