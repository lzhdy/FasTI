//! 核心 agent loop：账本 + 两队列 + turn/step 双层循环。
//!
//! 一个任务轮（turn）处理一条认领的输入；轮内模型每开口一次是一个步（step），
//! 记录模型回复和工具结果后，由 after_step 统一裁决是否继续。
//! 本模块只做循环编排；持久事务、调度、工具隔离与具体网络传输分别在外层
//! （002/004/005/006）。

use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, Mutex};

use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::sync::{mpsc, oneshot};

use crate::compaction::{RequestBudget, RequestTokens};
use crate::contracts::{Audience, Event, InputSource, NewSubmission, QueueMode, SettleOutcome};
use crate::contracts::{
    CallOptions, CancelSource, ErrorCode, HookRequest, ImagePart, ModelAttemptEnd, ModelRequest,
    RunOrigin, RunRecovery, RunStateEvent, Runtime, StepCheckpoint, StepCheckpointPhase, Stop,
    ToolCall, ToolExecutionEnd, ToolFact, ToolOutput, TurnEnd,
};
use crate::inbox::UserInput;
use crate::inbox_flow::{InboxEvent, InboxFlow, UnsettledKind};
use crate::ports::{
    bound_tool_output, Admission, AllowAll, CancelToken, Compactor, HookUpdate, InProcessRunner,
    LoopEvent, LoopRecorder, LoopSink, MessagePhase, Model, NoHook, NoHooks, NoLoopSink, NoSink,
    Registry, RequestInfo, Sleeper, StdSleeper, StepDecision, StepInfo, StreamSink, ToolCtx,
    ToolExecutionMode, ToolHook, ToolRunner, TurnHooks,
};
use crate::recovery::{self, BoundedRetry, CompletionError, RecoveryPolicy, RetryConfig};
use crate::session::tool_calls::CallIds;
use crate::session_state::{Backend, LedgerSession, LiveSession, Session, SessionState};
use crate::tool_execution::{
    self, ExecutionEvent, ToolIdentity, ToolResult, ToolStage, ToolStatus,
};

mod session_adapter;
use session_adapter::CompactionAttempt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunOutcome {
    Completed,
    /// 至少一步撞到输出长度上限；部分回答与工具闭合事实仍已落账。
    MaxTokens,
    Failed {
        code: ErrorCode,
        message: String,
    },
    Aborted {
        source: CancelSource,
        partial: String,
    },
    /// 步前准入拒绝；已认领输入退回队列，未调用模型。
    Blocked {
        reason: String,
    },
}

impl From<&RunOutcome> for TurnEnd {
    fn from(outcome: &RunOutcome) -> Self {
        match outcome {
            RunOutcome::Completed => TurnEnd::Completed,
            RunOutcome::MaxTokens => TurnEnd::MaxTokens,
            RunOutcome::Failed { code, message } => TurnEnd::Failed {
                code: *code,
                message: message.clone(),
            },
            RunOutcome::Aborted { source, .. } => TurnEnd::Aborted { source: *source },
            RunOutcome::Blocked { reason } => TurnEnd::Blocked {
                reason: reason.clone(),
            },
        }
    }
}

/// 步末已确认的去向。仅继续时携带待应用的更新。
enum StepExit {
    End(RunOutcome),
    Continue {
        truncated: bool,
        update: Option<HookUpdate>,
    },
}

/// 工作线程回报的工具进度文本。
struct ProgressMsg {
    call_id: String,
    name: String,
    text: String,
}

/// 工作线程回报的工具进度或内部结构化事实。
enum WorkerMsg {
    Progress(ProgressMsg),
    Fact { call_id: String, fact: ToolFact },
    Hook(HookRequest),
    Execution(ExecutionEvent),
}

/// 同时保留宿主 / 用户既有出口，并追加观察出口。
struct FanoutLoopSink {
    primary: Box<dyn LoopSink>,
    additional: Box<dyn LoopSink>,
}

impl LoopSink for FanoutLoopSink {
    fn on_loop_event(&mut self, event: &LoopEvent) {
        self.primary.on_loop_event(event);
        self.additional.on_loop_event(event);
    }

    fn on_inbox_changed(&mut self, flow: &crate::inbox_flow::InboxFlow, changed_ids: &[u64]) {
        self.primary.on_inbox_changed(flow, changed_ids);
        self.additional.on_inbox_changed(flow, changed_ids);
    }

    fn on_turn_started(
        &mut self,
        turn: u64,
        flow: &crate::inbox_flow::InboxFlow,
        claimed_ids: &[u64],
    ) {
        self.primary.on_turn_started(turn, flow, claimed_ids);
        self.additional.on_turn_started(turn, flow, claimed_ids);
    }

    fn on_turn_ended(
        &mut self,
        flow: &crate::inbox_flow::InboxFlow,
        claimed_ids: &[u64],
        history: &crate::ledger::TurnHistory,
    ) {
        self.primary.on_turn_ended(flow, claimed_ids, history);
        self.additional.on_turn_ended(flow, claimed_ids, history);
    }

    fn on_run_started(&mut self, origin: Option<&RunOrigin>) {
        self.primary.on_run_started(origin);
        self.additional.on_run_started(origin);
    }

    fn on_model_attempt_started(
        &mut self,
        turn: u64,
        step: u64,
        request_id: u64,
        attempt: u32,
        model: Option<&str>,
    ) {
        self.primary
            .on_model_attempt_started(turn, step, request_id, attempt, model);
        self.additional
            .on_model_attempt_started(turn, step, request_id, attempt, model);
    }

    fn on_model_attempt_ended(
        &mut self,
        turn: u64,
        step: u64,
        request_id: u64,
        attempt: u32,
        end: &ModelAttemptEnd,
    ) {
        self.primary
            .on_model_attempt_ended(turn, step, request_id, attempt, end);
        self.additional
            .on_model_attempt_ended(turn, step, request_id, attempt, end);
    }

    fn on_tool_execution_started(
        &mut self,
        turn: u64,
        step: u64,
        call_id: &str,
        name: &str,
        version: Option<&str>,
    ) {
        self.primary
            .on_tool_execution_started(turn, step, call_id, name, version);
        self.additional
            .on_tool_execution_started(turn, step, call_id, name, version);
    }

    fn on_tool_execution_ended(
        &mut self,
        turn: u64,
        step: u64,
        call_id: &str,
        end: &ToolExecutionEnd,
    ) {
        self.primary
            .on_tool_execution_ended(turn, step, call_id, end);
        self.additional
            .on_tool_execution_ended(turn, step, call_id, end);
    }

    fn on_tool_prepare_failed(
        &mut self,
        turn: u64,
        step: u64,
        call_id: &str,
        name: &str,
        reason: &str,
    ) {
        self.primary
            .on_tool_prepare_failed(turn, step, call_id, name, reason);
        self.additional
            .on_tool_prepare_failed(turn, step, call_id, name, reason);
    }

    fn on_tool_fact(&mut self, turn: u64, step: u64, call_id: &str, fact: &ToolFact) {
        self.primary.on_tool_fact(turn, step, call_id, fact);
        self.additional.on_tool_fact(turn, step, call_id, fact);
    }

    fn on_session_read(&mut self, turn: u64, step: u64, kind: &str, count: usize) {
        self.primary.on_session_read(turn, step, kind, count);
        self.additional.on_session_read(turn, step, kind, count);
    }

    fn on_storage_error(&mut self, error: &std::io::Error) {
        self.primary.on_storage_error(error);
        self.additional.on_storage_error(error);
    }

    fn on_recovery_completed(
        &mut self,
        resume: bool,
        cold_start: bool,
        max_turn: u64,
        event_count: usize,
    ) {
        self.primary
            .on_recovery_completed(resume, cold_start, max_turn, event_count);
        self.additional
            .on_recovery_completed(resume, cold_start, max_turn, event_count);
    }

    fn on_compaction_started(&mut self, turn: u64, step: u64, phase: &str) {
        self.primary.on_compaction_started(turn, step, phase);
        self.additional.on_compaction_started(turn, step, phase);
    }

    fn on_compaction_usage(
        &mut self,
        turn: u64,
        step: u64,
        phase: &str,
        usage: &crate::contracts::Usage,
    ) {
        self.primary.on_compaction_usage(turn, step, phase, usage);
        self.additional
            .on_compaction_usage(turn, step, phase, usage);
    }

    fn on_compaction(
        &mut self,
        turn: u64,
        step: u64,
        phase: &str,
        committed: bool,
        cancelled: bool,
        error: Option<String>,
    ) {
        self.primary
            .on_compaction(turn, step, phase, committed, cancelled, error.clone());
        self.additional
            .on_compaction(turn, step, phase, committed, cancelled, error);
    }
}

pub struct Agent<B = LedgerSession> {
    pub session: SessionState<B>,
    model: Box<dyn Model>,
    tools: Arc<Registry>,
    compactor: Option<Box<dyn Compactor>>,
    sleeper: Box<dyn Sleeper>,
    recovery: Box<dyn RecoveryPolicy>,
    hook: Box<dyn ToolHook>,
    admission: Box<dyn Admission>,
    sink: Box<dyn StreamSink>,
    loop_sink: Box<dyn LoopSink>,
    runner: Arc<dyn ToolRunner>,
    hooks: Box<dyn TurnHooks>,
    execution_mode: ToolExecutionMode,
    /// 每次驱动开始时可复位的“本次运行”取消层。
    cancel: CancelToken,
    /// 宿主 / 外层停止层，位于运行令牌的父链上，不随 `begin_run` 复位。
    host_cancel: CancelToken,
    /// 运行中跨线程排队撤回意图；只存请求，落账在 turn 安全点由单写者完成。
    withdrawals: WithdrawHandle,
    /// 运行中跨线程 steer 意图；只存输入，落账 / 认领在步安全点由单写者完成。
    steers: SteerHandle,
    /// 跨线程持久运行状态请求；接收端只允许 Agent 单写者消费。
    run_state_tx: RunStateHandle,
    run_state_rx: mpsc::UnboundedReceiver<RunStateCommand>,
    /// 随每次请求下发的厂商无关调用选项（思考强度 / 缓存 / 工具选择）。
    call_options: CallOptions,
    /// 本次模型的输入上下文窗口（token）。仅在调用方明确知道时启用静默溢出判定；
    /// 不从自定义 OpenAI 兼容端点的模型 id 猜测。
    context_window: Option<u64>,
    request_budget: Option<RequestBudget>,
    /// 调用方明确知道的正常期望输出上限，仅用于判断 length 是否可恢复；
    /// 本字段不会被自动改写成请求的 max_tokens。未知时关闭该恢复。
    desired_max_output: Option<u64>,
    /// 随每次请求下发的系统提示；由外层装配，内核不把它写进对话账本。
    system_prompt: Option<String>,
    /// 每个 turn 首次入账一次的运行时上下文（时间 / 目录 / 环境）。
    runtime_context: Option<String>,
    /// 已向模型声明过的工具名集合；`None` 表示首个请求前尚未建立基线。
    announced_tools: Option<BTreeSet<String>>,
    /// 下一次 begin_run 时交给公开 LoopSink 的外部因果来源；finish 后清除。
    run_origin: Option<RunOrigin>,
}

/// 一轮外部输入。纯文本可直接 `agent.run("...")`，来源和定向均可省略。
/// 外层需要标记时可用 `Turn::new("hi").source("cli").audience("room-1")`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Turn {
    pub text: String,
    /// 随同一用户提交落账的内联图片；内核不做 base64 解码、压缩或内容识别。
    pub images: Vec<ImagePart>,
    pub source: Option<InputSource>,
    pub audience: Option<Audience>,
    /// 调用方提供的幂等键；同一键重试复用首次提交、不重复执行。`None` 时用内部序号键。
    pub request_id: Option<String>,
    /// 入队模式：默认 [`QueueMode::FollowUp`]（本轮停后再处理）；
    /// [`QueueMode::Steer`] 在下一个步边界并入当前轮（插话）。
    pub mode: QueueMode,
    /// 接入层显式提供的外部因果；随首次提交持久化，不使用 request_id 事后猜测。
    pub origin: Option<RunOrigin>,
}

impl Turn {
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            images: Vec::new(),
            source: None,
            audience: None,
            request_id: None,
            mode: QueueMode::FollowUp,
            origin: None,
        }
    }

    /// 标记为运行中插话（steer / next-step），而非排队的后续任务（follow-up / next-turn）。
    pub fn steer(mut self) -> Self {
        self.mode = QueueMode::Steer;
        self
    }

    pub fn source(mut self, source: impl Into<InputSource>) -> Self {
        self.source = Some(source.into());
        self
    }

    /// 设置随本轮提交的图片；顺序保留，并与文本一起进入 `UserParts`。
    pub fn images(mut self, images: Vec<ImagePart>) -> Self {
        self.images = images;
        self
    }

    pub fn audience(mut self, audience: impl Into<Audience>) -> Self {
        self.audience = Some(audience.into());
        self
    }

    /// 设置调用方幂等键；空或纯空白字符串等价于未设置，非空字符串原样保留。
    pub fn request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    /// 设置本次提交的外部因果来源；幂等重放不会覆盖首次提交中的值。
    pub fn origin(mut self, origin: RunOrigin) -> Self {
        self.origin = Some(origin);
        self
    }
}

/// 新幂等键的存储可移植性检查。旧账本中的 NUL 键仍允许重放和幂等命中，
/// 因此只在未命中已有提交、即将分配新提交 id 前调用。
pub fn ensure_valid_new_request_id(request_id: &str) -> std::io::Result<()> {
    if request_id.contains('\0') {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "request_id 不能包含 NUL",
        ));
    }
    Ok(())
}

impl From<String> for Turn {
    fn from(text: String) -> Self {
        Turn::new(text)
    }
}

impl From<&str> for Turn {
    fn from(text: &str) -> Self {
        Turn::new(text)
    }
}

type RunStateCommand = (RunRecovery, oneshot::Sender<std::io::Result<()>>);

/// 跨线程提交持久中止 / 重启状态的句柄。
#[derive(Clone)]
pub struct RunStateHandle {
    tx: mpsc::UnboundedSender<RunStateCommand>,
}

impl RunStateHandle {
    pub fn request(&self, recovery: RunRecovery) -> oneshot::Receiver<std::io::Result<()>> {
        let (tx, rx) = oneshot::channel();
        // Agent 持有接收端，Agent 存活时发送侧只会因通道容量失败，不会断开。
        self.tx
            .send((recovery, tx))
            .expect("Agent RunState 接收端不应提前关闭");
        rx
    }
}

/// 待在 turn 安全点由单写者消费的撤回意图：指定键集合与“清空全部排队”标志。
#[derive(Default)]
struct PendingWithdrawals {
    request_ids: HashSet<String>,
    all: bool,
}

/// 运行期可跨线程投递的“排队撤回”意图句柄（005 最小进程内命令接缝）。
///
/// [`Agent::withdraw_queued`] 需独占 `&mut Agent` 才能追加账本；当
/// [`Agent::run`] / [`Agent::run_pending`] 正持有该独占引用排空队列时，外层宿主
/// （未来的 HTTP / 前端停止按钮回调）可 clone 本句柄，在不碰账本的情况下请求撤回。
/// Agent 在每个 turn 认领前的单写者安全点取出意图，仍复用 `withdraw_queued` 落
/// `Withdrawn` 事件（对齐 pi 撤回排队 submission：
/// `packages/durable/src/harness/submissions.ts:149-158`，HEAD `cd55b23`）。
///
/// 边界（诚实）：
/// - 意图只存进程内存、**不持久化**：消费前进程崩溃则丢失，但目标消息仍保持 Queued，
///   不会被误删；持久撤回以已落账的 `Withdrawn` 为准，跨重启命令表属 005 调度 / 命令层。
/// - 只对消费时仍为 Queued 的提交生效；已认领 / 已开步 / 已结算不会被撤回，运行中中止
///   仍走 [`CancelToken`]。它不是 pi 的持久 task `abortRequested`，也不是会话级
///   `abortConversation`（`scheduler.ts:710-724`）。
#[derive(Clone, Default)]
pub struct WithdrawHandle {
    pending: Arc<Mutex<PendingWithdrawals>>,
}

impl WithdrawHandle {
    /// 请求在下一个 turn 安全点按外部 `request_id` 撤回一条仍在排队的提交。
    /// 重复请求幂等；未知键或消费时已非 Queued 均无效果、不写事件。
    pub fn request_queued(&self, request_id: impl Into<String>) {
        let mut pending = self.pending.lock().expect("撤回意图锁中毒");
        pending.request_ids.insert(request_id.into());
    }

    /// 请求在下一个 turn 安全点一次性撤回全部仍在排队（Queued）的提交。
    ///
    /// 对齐 DSH `Inbox.clear()`（`packages/core/agent-loop/src/inbox.ts:189-193`，
    /// HEAD `d87fa15`）与 pi `abortConversation` 单事务清空排队输入的部分
    /// （`packages/durable/src/harness/scheduler.ts:710-724`，HEAD `cd55b23`）。
    /// 只清未认领队列，**不中止正在执行的当前 turn**（那仍走 [`CancelToken`]）；
    /// 与同时投递的单条请求相比，全清是超集，消费时按一批 `Withdrawn` 落账。
    pub fn request_all_queued(&self) {
        self.pending.lock().expect("撤回意图锁中毒").all = true;
    }

    /// 单写者安全点取出并清空全部待处理意图。
    fn take_pending(&self) -> PendingWithdrawals {
        std::mem::take(&mut *self.pending.lock().expect("撤回意图锁中毒"))
    }
}

/// 待在步 / turn 安全点由单写者提交的运行中插话意图（007-S1 最小进程内通道）。
#[derive(Default)]
struct PendingSteers {
    turns: Vec<Turn>,
}

/// 运行期可跨线程投递的 steer（插话）意图句柄，与 [`WithdrawHandle`] 同为易失命令接缝。
///
/// [`Agent::enqueue`] 需独占 `&mut Agent`；当 drain / run 正持有该引用执行模型时，外层
/// 宿主（未来 HTTP / 前端输入回调）可 clone 本句柄，把 [`Turn::steer`] 输入先写入进程内
/// 队列，由 Agent 在步边界（工具后续步）或 turn 边界单写者落 `Submitted{mode:Steer}` 并
/// 认领。对齐 pi 在 `postTools` / `final` 边界按 steering 模式选取输入
/// （`packages/durable/src/harness/inbox.ts:89-135`，HEAD `cd55b23`）与 DSH 每个步边界
/// 取全部 next-step（`packages/core/agent-loop/src/inbox.ts:199-208`，HEAD `d87fa15`）。
///
/// 边界（诚实）：
/// - 意图只存进程内存、**不持久化**：消费前崩溃则该插话从未提交（不同于已落账提交的撤回
///   命令）；持久命令表 / 跨重启投递属 005 调度命令层。
/// - 不中止正在生成的回复：停止当前生成仍走 [`CancelToken`]；不做通用命令枚举或调用方
///   oneshot 应答通道（问题清单明确不提前造 RPC 扩展点）。
#[derive(Clone, Default)]
pub struct SteerHandle {
    pending: Arc<Mutex<PendingSteers>>,
}

impl SteerHandle {
    /// 投递一条希望在下一个步 / turn 边界并入的插话；相同 `request_id` 由内核幂等去重。
    pub fn send(&self, turn: impl Into<Turn>) {
        self.pending
            .lock()
            .expect("steer 意图锁中毒")
            .turns
            .push(turn.into());
    }

    /// 单写者安全点取出并清空全部待提交插话。
    fn take_pending(&self) -> Vec<Turn> {
        std::mem::take(&mut self.pending.lock().expect("steer 意图锁中毒").turns)
    }
}

impl Agent {
    pub fn new(model: Box<dyn Model>) -> Self {
        Self::from_session(model, SessionState::default())
    }

    /// 注入直接更新消息及收件箱的状态，无需绑定日志或运行时。
    pub fn with_session<S: Session>(model: Box<dyn Model>, state: S) -> Agent<LiveSession<S>> {
        Agent::from_session(model, SessionState::new(state))
    }
}

impl<B: Backend> Agent<B> {
    fn from_session(model: Box<dyn Model>, session: SessionState<B>) -> Self {
        let host_cancel = CancelToken::default();
        let cancel = host_cancel.child();
        let (run_state_tx, run_state_rx) = mpsc::unbounded_channel();
        Self {
            session,
            model,
            tools: Arc::new(Registry::new()),
            compactor: None,
            sleeper: Box::new(StdSleeper),
            recovery: Box::new(BoundedRetry::default()),
            hook: Box::new(NoHook),
            admission: Box::new(AllowAll),
            sink: Box::new(NoSink),
            loop_sink: Box::new(NoLoopSink),
            runner: Arc::new(InProcessRunner),
            hooks: Box::new(NoHooks),
            execution_mode: ToolExecutionMode::default(),
            cancel,
            host_cancel,
            withdrawals: WithdrawHandle::default(),
            steers: SteerHandle::default(),
            run_state_tx: RunStateHandle { tx: run_state_tx },
            run_state_rx,
            call_options: CallOptions::default(),
            context_window: None,
            request_budget: None,
            desired_max_output: None,
            system_prompt: None,
            runtime_context: None,
            announced_tools: None,
            run_origin: None,
        }
    }

    pub fn tool(mut self, tool: Box<dyn crate::ports::Tool>) -> Self {
        Arc::get_mut(&mut self.tools)
            .expect("工具注册表只在运行前由构建器持有")
            .register(tool);
        self
    }

    /// 显式设置模型上下文窗口（token），用于识别“HTTP 成功但用量显示输入超长”。
    /// `None` 保持关闭；传入 0 也视为未提供，避免把所有响应当成溢出。
    pub fn context_window(mut self, tokens: Option<u64>) -> Self {
        self.context_window = tokens.filter(|limit| *limit > 0);
        self
    }

    /// 显式设置正常请求的期望输出上限（token），用于 pi 式 recoverable-length 判定。
    /// 这不是出站请求上限；0 与 `None` 都关闭该恢复。运行中换模的 hook 需自行保证
    /// 此值仍适用于换模后的模型，当前内核不追踪 Assistant 的 provider/model 身份。
    pub fn desired_max_output(mut self, tokens: Option<u64>) -> Self {
        self.desired_max_output = tokens.filter(|limit| *limit > 0);
        self
    }

    /// Set a preflight budget independently of the ledger or compaction strategy.
    pub fn request_budget(mut self, budget: RequestBudget) -> Self {
        self.request_budget = Some(budget);
        self
    }

    pub fn sleeper(mut self, s: Box<dyn Sleeper>) -> Self {
        self.sleeper = s;
        self
    }

    pub fn tool_hook(mut self, hook: Box<dyn ToolHook>) -> Self {
        self.hook = hook;
        self
    }

    /// 步前准入：在用户输入入账、调用模型前检查，可拒绝并结束本轮。
    pub fn admission(mut self, gate: Box<dyn Admission>) -> Self {
        self.admission = gate;
        self
    }

    /// 注入模型流式事件出口（逐字 / 逐块）；不注入则事件只聚合、不外发。
    pub fn event_sink(mut self, sink: Box<dyn StreamSink>) -> Self {
        self.sink = sink;
        self
    }

    /// 注入 loop 生命周期事件出口（轮次 / 步 / 消息 / 工具进度）。
    pub fn loop_sink(mut self, sink: Box<dyn LoopSink>) -> Self {
        self.loop_sink = sink;
        self
    }

    /// 追加一个公开 loop 出口，保留此前安装的宿主 / 用户出口。
    pub fn add_loop_sink(mut self, sink: Box<dyn LoopSink>) -> Self {
        let primary = std::mem::replace(&mut self.loop_sink, Box::new(NoLoopSink));
        self.loop_sink = Box::new(FanoutLoopSink {
            primary,
            additional: sink,
        });
        self
    }

    /// 为下一次驱动设置显式外部因果来源；finish 后自动清除，不使用全局当前 Step。
    pub fn set_run_origin(&mut self, origin: RunOrigin) {
        self.run_origin = Some(origin);
    }

    /// 设置首次模型请求前可用的工具注册表；运行中换工具应走 `TurnHooks` 的更新。
    pub fn tools(mut self, tools: Registry) -> Self {
        self.tools = Arc::new(tools);
        self
    }

    /// 设置同一批次内工具的执行方式；单个工具声明 Sequential 时仍整批串行。
    pub fn tool_execution_mode(mut self, mode: ToolExecutionMode) -> Self {
        self.execution_mode = mode;
        self
    }

    /// 替换工具执行后端（超时 / 子进程 / WASM 隔离，问题 005）。
    pub fn tool_runner(mut self, runner: Box<dyn ToolRunner>) -> Self {
        self.runner = Arc::from(runner);
        self
    }

    /// 注入步末裁决和请求前的钩子。
    pub fn turn_hooks(mut self, hooks: Box<dyn TurnHooks>) -> Self {
        self.hooks = hooks;
        self
    }

    /// Append a hook without replacing already installed behavior.
    pub fn add_turn_hooks(mut self, hooks: Box<dyn TurnHooks>) -> Self {
        self.hooks = Box::new(crate::ports::TurnHookChain::new(vec![self.hooks, hooks]));
        self
    }

    /// 设置一批工具的执行模式（默认串行；可显式选并行）。
    pub fn tool_execution(mut self, mode: ToolExecutionMode) -> Self {
        self.execution_mode = mode;
        self
    }

    /// 设置随每次请求下发的统一调用选项（思考强度 / 缓存 / 工具选择）。
    pub fn call_options(mut self, options: CallOptions) -> Self {
        self.call_options = options;
        self
    }

    /// 设置每个 turn 首次入账一次的运行时上下文。
    pub fn runtime_context(mut self, text: impl Into<String>) -> Self {
        self.runtime_context = Some(text.into());
        self
    }

    /// 注入外层取消句柄（父任务 / 宿主销毁等持久来源）。
    ///
    /// 该令牌作为父层：一旦取消，本 Agent 后续每次驱动都会在认领前停下，且不会被
    /// 新的一次 `run` / `run_pending` 复位。运行中“停止当前生成”的易失信号由内核
    /// 每次驱动自建的子层承接（见 [`Agent::cancellation`]），当次结束后可再次驱动。
    pub fn cancel_token(mut self, token: CancelToken) -> Self {
        self.host_cancel = token.child();
        self.cancel = self.host_cancel.child();
        self
    }

    /// 注入共享的排队撤回命令句柄：宿主可在装配 Agent 前先持有同一句柄，
    /// 也可在运行中经 [`Agent::withdraw_handle`] 取克隆投递撤回请求。
    pub fn withdraw_bus(mut self, handle: WithdrawHandle) -> Self {
        self.withdrawals = handle;
        self
    }

    /// 注入共享的运行中插话（steer）命令句柄：宿主可在装配 Agent 前先持有同一句柄，
    /// 也可在运行中经 [`Agent::steer_handle`] 取克隆投递插话。
    pub fn steer_bus(mut self, handle: SteerHandle) -> Self {
        self.steers = handle;
        self
    }

    /// 设置随每次模型请求下发的系统提示。
    pub fn system(mut self, prompt: impl Into<String>) -> Self {
        self.system_prompt = Some(prompt.into());
        self
    }

    pub fn retry_config(mut self, cfg: RetryConfig) -> Self {
        self.recovery = Box::new(BoundedRetry::new(cfg));
        self
    }

    /// 换成自定义请求恢复策略（插件 / 模型决策等）；默认是有界退避。
    pub fn recovery_policy(mut self, policy: Box<dyn RecoveryPolicy>) -> Self {
        self.recovery = policy;
        self
    }

    /// 持久记录一次普通中止或重启遗弃，并立即设置本次运行取消层。
    pub fn request_run_state(&mut self, recovery: RunRecovery) -> std::io::Result<()> {
        self.record(Event::RunState(RunStateEvent::Requested(recovery)))?;
        match recovery {
            RunRecovery::Abort(source) => self.cancel.cancel_by(source),
            RunRecovery::Restart => self.cancel.cancel_by(CancelSource::Parent),
        }
        Ok(())
    }

    /// 放入一轮用户输入并把队列跑完；可直接传文本，或传 [`Turn`] 指定来源 / 定向 /
    /// 幂等键。失败 / 中止时停下，未处理的后续任务留在队列。
    pub async fn run(&mut self, turn: impl Into<Turn>) -> RunOutcome {
        let turn = turn.into();
        let result = async {
            self.begin_run()?;
            self.submit_turn(turn)?;
            self.drain_turns(None).await
        }
        .await;
        let outcome = Self::run_result(result);
        self.finish_run(outcome)
    }

    /// 不新增输入，只把当前已排队的 turn 跑到停（005 调度唤醒 / 重启续跑入口）。
    ///
    /// 启动恢复与 [`Agent::run`] 相同，随后直接消费收件箱投影中的 Queued；队列为空时
    /// 返回 [`RunOutcome::Completed`] 且不写任何提交 / 用户事件。已开步却被中断的提交
    /// 仍按启动恢复语义补结算、不自动重放（可能已有副作用）。
    /// 本方法只提供“驱动一次队列”的执行接缝，不含定时 / 到期 / 重启计数等调度策略。
    pub async fn run_pending(&mut self) -> RunOutcome {
        self.run_pending_inner().await
    }

    /// 准备限定输入范围的一次驱动。先恢复并广播 RunStarted，再落账首批
    /// 跨线程命令、应用撤回，返回此刻 `next-turn` 的内部 submission id。调用方必须在
    /// 模型调用前持久化或校验这组 id，随后调用 [`Self::drain_prepared`]。
    #[cfg(feature = "task-runtime")]
    pub(crate) fn begin_scoped_run(
        &mut self,
        cancel_before_claim: Option<CancelSource>,
        startup: Option<RunRecovery>,
    ) -> Result<Vec<u64>, RunOutcome> {
        let result = (|| {
            // 只有冷启动提示需要写入 Agent 账本；同进程 invocation 取消不伪造重启状态。
            if !self.session.is_restored() {
                if let Some(recovery) = startup {
                    self.request_run_state(recovery)?;
                }
            }
            // invocation 登记后已由运行时复位 local token，这里不能再次复位，
            // 否则会清掉登记后刚到达的 abort 信号。
            self.begin_run_with_reset(false)?;
            if let Some(source) = cancel_before_claim {
                self.cancel.cancel_by(source);
            }
            self.flush_steer_requests()?;
            self.apply_withdraw_requests()?;
            Ok(self.session.inbox_projection().turn.to_vec())
        })();
        match result {
            Ok(turn_ids) => Ok(turn_ids),
            Err(error) => {
                let outcome = Self::run_result(Err(error));
                Err(self.finish_run(outcome))
            }
        }
    }

    /// 驱动已由 [`Self::begin_scoped_run`] 准备好的会话。只允许 `turn_scope` 内的
    /// next-turn 成为主输入；运行中新增的 follow-up 留给下次驱动，next-step 不冻结。
    #[cfg(feature = "task-runtime")]
    pub(crate) async fn drain_prepared(&mut self, turn_scope: HashSet<u64>) -> RunOutcome {
        let result = self.drain_turns(Some(turn_scope)).await;
        let outcome = Self::run_result(result);
        self.finish_run(outcome)
    }

    /// 准备后、模型调用前提前退出时，仍闭合本次
    /// RunStarted 对应的 RunEnded。
    #[cfg(feature = "task-runtime")]
    pub(crate) fn finish_prepared(&mut self, outcome: RunOutcome) -> RunOutcome {
        self.finish_run(outcome)
    }

    async fn run_pending_inner(&mut self) -> RunOutcome {
        let result = async {
            self.begin_run_with_reset(true)?;
            self.drain_turns(None).await
        }
        .await;
        let outcome = Self::run_result(result);
        self.finish_run(outcome)
    }

    fn run_result(result: std::io::Result<RunOutcome>) -> RunOutcome {
        result.unwrap_or_else(|error| RunOutcome::Failed {
            code: ErrorCode::Server,
            message: format!(
                "账本持久化失败或恢复校验未通过（{:?}），已停止继续写入",
                error.kind()
            ),
        })
    }

    /// 只把一条输入持久入队、不驱动模型（007 外层宿主在两次驱动之间提交，或未来
    /// 串行命令 actor 调用）。返回首次提交 id；带相同 `request_id` 的重试幂等返回旧 id。
    ///
    /// 提交前先做一次启动恢复，保证重开后幂等查询基于完整 fold、崩溃残留认领已退回 /
    /// 补结算。入队后由 [`Self::run_pending`] 或 [`Self::run`] 认领；当前不做运行中
    /// 跨线程提交（运行中 `&mut Agent` 被循环占用，需另建易失意图句柄，见问题清单 007-S1）。
    pub fn enqueue(&mut self, turn: impl Into<Turn>) -> std::io::Result<u64> {
        let turn = turn.into();
        self.drain_run_state_requests()?;
        self.recover_once()?;
        self.submit_turn(turn)
    }

    /// 当前收件箱投影。启动恢复后由账本 fold 建立，运行期随每条控制事件增量更新；
    /// 宿主收尾直接复用，不必再扫描全部控制事件重建同一状态。
    pub fn inbox_projection(&self) -> &InboxFlow {
        self.session.inbox_projection()
    }

    /// 单写者安全点消费外部 RunState 请求；每条请求先落账再给出持久回执。
    fn drain_run_state_requests(&mut self) -> std::io::Result<()> {
        while let Ok((recovery, receipt)) = self.run_state_rx.try_recv() {
            let result = self.request_run_state(recovery);
            if let Err(error) = &result {
                let _ = receipt.send(Err(std::io::Error::other(error.to_string())));
                return result;
            }
            let _ = receipt.send(Ok(()));
        }
        Ok(())
    }

    /// 一次驱动会话的共同起步：广播开始、闭合悬空工具 / 轮、重建收件箱投影。
    fn begin_run(&mut self) -> std::io::Result<()> {
        self.begin_run_with_reset(true)
    }

    fn begin_run_with_reset(&mut self, reset_local: bool) -> std::io::Result<()> {
        // 每次普通驱动对应一个新的易失“本次运行”取消层：上一次用户停止不粘到下一次；
        // builder 注入的父 / 宿主令牌在父链上，reset_local 不会清除它。task drain 会在
        // invocation 登记后统一复位，并传入 false，避免清掉登记后刚到达的 abort 信号。
        if reset_local {
            self.cancel.reset_local();
        }
        self.drain_run_state_requests()?;
        self.loop_sink.on_run_started(self.run_origin.as_ref());
        self.loop_sink.on_loop_event(&LoopEvent::RunStarted);
        self.recover_once()
    }

    /// 首次访问持久状态前的幂等恢复：闭合悬空工具 / 轮并重建收件箱投影。
    /// `run` / `run_pending` 经 [`Self::begin_run`] 调用；不驱动队列的管理命令
    /// （如撤回）在查询投影前也调用一次，避免重开后内存为空而静默失败。
    fn recover_once(&mut self) -> std::io::Result<()> {
        self.apply_recovery(true)
    }

    /// 广播本次驱动结束并把结果原样返回。
    fn finish_run(&mut self, outcome: RunOutcome) -> RunOutcome {
        self.loop_sink.on_loop_event(&LoopEvent::RunEnded {
            reason: TurnEnd::from(&outcome),
        });
        self.run_origin = None;
        outcome
    }

    /// 从收件箱投影队首逐条认领并执行，直到队列空或本轮失败 / 中止 / 阻塞。
    /// `turn_scope` 为 Some 时只允许集合内的 `next-turn` 成为主输入；`next-step`
    /// 不受限制，仍可在当前 turn 的步边界动态加入。
    async fn drain_turns(
        &mut self,
        turn_scope: Option<HashSet<u64>>,
    ) -> std::io::Result<RunOutcome> {
        let mut outcome = RunOutcome::Completed;
        loop {
            // 单写者安全点顺序：先把跨线程 Turn 意图落账，再消费排队撤回。运行中（尤其
            // 单步 turn 期间）提交的 follow-up / steer 要到本安全点才成为 Queued；若先撤回，
            // 按 request_id 会因尚未落账而落空并清空撤回意图，随后 flush 仍把它认领执行。
            // flush 只提交不认领，撤回仍只作用于 Queued，不触碰正在执行的 turn。
            self.flush_steer_requests()?;
            self.apply_withdraw_requests()?;
            self.drain_run_state_requests()?;
            if self.cancel.is_cancelled() {
                outcome = self.aborted(String::new());
                break;
            }
            // 从账本派生的收件箱投影读取队首（对齐 DSH claim：每个步边界取全部 next-step，需要时再取
            // 一个 next-turn；pi applyBoundary 同构）。有 turn 队首时以它为主输入并带上
            // 当前全部 steer；没有 turn 但有 steer（空闲插话）时，最早一条 steer 开轮，
            // 其余 steer 同批并入。两者皆空才结束本次排空。
            let flow = self.session.inbox_projection();
            let turn_head = flow.turn.first().copied().filter(|id| {
                turn_scope
                    .as_ref()
                    .is_none_or(|allowed| allowed.contains(id))
            });
            let step_head = flow.step.first().copied();
            let Some(primary) = turn_head.or(step_head) else {
                break;
            };
            let mut ids = flow.boundary_ids(turn_head.is_some());
            let primary_input = self
                .session
                .submitted_input(primary)
                .expect("认领主 id 在投影中必有提交");
            let extra_inputs: Vec<UserInput> = ids
                .iter()
                .filter(|id| **id != primary)
                .filter_map(|id| self.session.submitted_input(*id))
                .collect();
            self.record(Event::Inbox(InboxEvent::Claimed { ids: ids.clone() }))?;

            // 先开轮，再在第一步把认领消息入账；无论怎么退出都配对 TurnEnded。
            let turn = self.session.next_turn();
            self.loop_sink
                .on_turn_started(turn, self.session.inbox_projection(), &ids);
            self.record(Event::TurnStarted { turn })?;

            outcome = self
                .run_turn(turn, primary_input, extra_inputs, &mut ids)
                .await?;
            self.ensure_abort_run_state(&outcome)?;

            self.record(Event::TurnEnded {
                turn,
                reason: TurnEnd::from(&outcome),
            })?;
            // 结算在 run_turn 的 StepExit::End 已完成，TurnEnded 也已持久化；
            // 立刻允许外层发布本轮结果 / 历史，不被后续 turn 的模型调用阻塞。
            let history = self.session.turn_history(turn);
            self.loop_sink
                .on_turn_ended(self.session.inbox_projection(), &ids, &history);

            // 失败到顶 / 中止即停，不自动重放同一条用户消息；后续任务仍留在队列。
            // MaxTokens 已有回答落账，按 Completed 一样继续处理后续提交，只保留轮原因。
            if !matches!(outcome, RunOutcome::Completed | RunOutcome::MaxTokens) {
                // 本 turn 异常退出后不会再回到循环顶部的安全点；退出前先把在途 Turn 意图
                // 落账为 Queued，再消费撤回，使同窗口“提交后撤回”不会因落账晚于撤回而落空。
                // 撤回仍只作用于 Queued：步前退回的当前提交可被一并撤回，已结算 turn 不受影响。
                self.flush_steer_requests()?;
                self.apply_withdraw_requests()?;
                break;
            }
        }
        Ok(outcome)
    }

    /// 取得可跨线程触发的取消句柄；在步边界、重试前和退避等待中生效。
    pub fn cancellation(&self) -> CancelToken {
        self.cancel.clone()
    }

    /// 取得宿主停止使用的持久父层；它比每次驱动的运行层多一层，复位运行取消不会清除它。
    pub fn host_cancellation(&self) -> CancelToken {
        self.host_cancel.clone()
    }

    /// 取得运行中可跨线程请求撤回排队消息的命令句柄；撤回在 turn 安全点落账。
    pub fn withdraw_handle(&self) -> WithdrawHandle {
        self.withdrawals.clone()
    }

    /// 取得运行中可跨线程投递插话的句柄；插话在下一个步 / turn 安全点落账认领。
    pub fn steer_handle(&self) -> SteerHandle {
        self.steers.clone()
    }

    /// 取得持久中止 / 重启运行状态句柄。
    pub fn run_state_handle(&self) -> RunStateHandle {
        self.run_state_tx.clone()
    }

    /// 构造一个带当前取消来源的中止结果。
    fn aborted(&self, partial: String) -> RunOutcome {
        RunOutcome::Aborted {
            source: self.cancel.source().unwrap_or(CancelSource::User),
            partial,
        }
    }

    /// 干净中止也要留下持久 RunState：若 TurnEnded 落盘前进程被杀，重开可按 abort 恢复。
    fn ensure_abort_run_state(&mut self, outcome: &RunOutcome) -> std::io::Result<()> {
        if let RunOutcome::Aborted { source, .. } = outcome {
            if self.session.pending_request().is_none() {
                self.record(Event::RunState(RunStateEvent::Requested(
                    RunRecovery::Abort(*source),
                )))?;
            }
        }
        Ok(())
    }

    fn step_checkpoint(turn: u64, step: u64, phase: StepCheckpointPhase) -> Event {
        Event::StepCheckpoint(StepCheckpoint { turn, step, phase })
    }

    fn record(&mut self, event: Event) -> std::io::Result<()> {
        self.record_batch(vec![event])
    }

    /// 一批事件确认后才更新收件箱并发布。
    fn record_batch(&mut self, events: Vec<Event>) -> std::io::Result<()> {
        LoopRecorder::for_agent(&mut self.session, self.loop_sink.as_mut()).record_batch(events)
    }

    /// 应用准备钩子返回的运行时覆盖（`None` 字段保持现值）。
    fn apply_update(
        &mut self,
        system: Option<String>,
        options: Option<CallOptions>,
        model: Option<Box<dyn Model>>,
        tools: Option<Registry>,
    ) {
        if let Some(prompt) = system {
            self.system_prompt = Some(prompt);
        }
        if let Some(options) = options {
            self.call_options = options;
        }
        if let Some(model) = model {
            self.model = model;
        }
        if let Some(tools) = tools {
            // 不重置 announced_tools：下一次请求前的差异声明要相对旧集合算出增删。
            self.tools = Arc::new(tools);
        }
    }

    /// 接收一条外部 turn：把完整提交作为 `Submitted` 事实落账（内容先持久），
    /// 收件箱投影即队列，`run` 循环下一次认领时从 turn 队首取出。提交 id 取该
    /// 事件的账本序号，重开后续号不冲突；首条 User 入账后立即写 `EntryLinked`
    /// 关联序号，`Settled.entry_seq` 再留同一结算快照。未显式给键时生成的
    /// `local-{id}` 也会避开已有 request_id，防止与更早的显式键相撞。
    ///
    /// 带外部 `request_id` 且投影中已存在时（含重启重放）对齐 pi `admitSubmission`：
    /// 不再追加 `Submitted`、不分配新 id，直接复用首次提交；其内容 / 来源 / 定向以
    /// 首次为准。已结算提交不在队列中，因此不会被再次执行；仍 Queued 的（如步前
    /// 拒绝 / 取消退回）则由本次 `run` 继续认领。
    fn submit_turn(&mut self, turn: Turn) -> std::io::Result<u64> {
        let Turn {
            text,
            images,
            source,
            audience,
            request_id,
            mode,
            origin,
        } = turn;
        // HTTP 入口早已把空白键视为缺失；库入口保持同一语义，避免多个调用方
        // 以 "" 或纯空白作为共享幂等键而互相吞掉新输入。非空键不做 trim。
        let request_id = request_id.filter(|rid| !rid.trim().is_empty());
        if let Some(rid) = request_id.as_deref() {
            if let Some(existing) = self.session.inbox_projection().id_for_request(rid) {
                return Ok(existing);
            }
            ensure_valid_new_request_id(rid)?;
        }

        let id = self.session.next_seq();
        let generated = request_id.is_none();
        let mut rid = request_id.unwrap_or_else(|| format!("local-{id}"));
        if generated {
            // 显式键可以恰好形如 local-<未来序号>；自动键必须避开它，否则会被
            // 下一次提交前的幂等查询误判为已知请求并吞掉新输入。
            let mut suffix = 2;
            while self
                .session
                .inbox_projection()
                .id_for_request(&rid)
                .is_some()
            {
                rid = format!("local-{id}-{suffix}");
                suffix += 1;
            }
        }
        let mut draft = NewSubmission::user_text_for_submission(id, rid, text);
        draft.input.images = images;
        draft.source = source;
        draft.audience = audience;
        draft.mode = mode;
        if let Some(origin) = origin {
            draft.input.caused_by = Some(origin.caused_by);
            draft.input.parent_id = origin.parent_id;
        }
        self.record(Event::Inbox(InboxEvent::Submitted { id, draft }))?;
        Ok(id)
    }

    /// 认领执行前，按外部 `request_id` 显式撤回一条仍在队列的提交（005/007 命令接缝）。
    ///
    /// 对齐 pi 对 queued submission 的 abort：结算为 `unanswered/aborted` 并移出收件箱
    /// （`packages/durable/src/harness/submissions.ts:148-158`，HEAD `cd55b23`），以及
    /// DSH 持久清空待处理输入的 `cancel()`（`packages/core/agent-loop/src/inbox.ts:188-193`，
    /// HEAD `d87fa15`）。只撤回尚未认领的 Queued：未知键、已认领 / 已开步或已结算均返回
    /// `false` 且不追加事件，因此重复撤回不会写第二条记录。
    ///
    /// 这是**显式撤回命令**，不改变“取消当前 drain 时未开步消息保留队列”的默认语义
    /// （那对应 DSH `returnClaims`，`inbox.ts:159-179`）；取消信号本身仍仅存内存、
    /// 跨重启不保留（见问题清单 005），本方法只把调用方明确要求撤回的这一条落账。
    /// 当前无 HTTP / 前端 / 调度器自动调用，仅库 API 与测试。
    pub fn withdraw_queued(&mut self, request_id: &str) -> std::io::Result<bool> {
        // 撤回可能发生在重开后、任何 run 之前（如外层收到取消请求）：先做一次性
        // 启动恢复，从账本重建投影并退回 / 结算崩溃残留认领，再判定是否仍可撤回。
        self.drain_run_state_requests()?;
        self.recover_once()?;
        self.withdraw_queued_now(request_id)
    }

    /// 撤回单条排队提交的实际判定与落账，不重复启动恢复；调用方须已完成
    /// [`Self::recover_once`]（公开命令）或处于已恢复的 drain 安全点。
    fn withdraw_queued_now(&mut self, request_id: &str) -> std::io::Result<bool> {
        let Some(id) = self.session.inbox_projection().id_for_request(request_id) else {
            return Ok(false);
        };
        let queued = matches!(
            self.session
                .inbox_projection()
                .submissions
                .get(&id)
                .map(|s| &s.status),
            Some(crate::inbox_flow::FlowStatus::Queued)
        );
        if !queued {
            return Ok(false);
        }
        self.record(Event::Inbox(InboxEvent::Withdrawn {
            id,
            reason: "aborted".to_string(),
        }))?;
        Ok(true)
    }

    /// 在 drain 的 turn 边界消费运行中积累的跨线程撤回意图。启动恢复已在
    /// `begin_run` 完成；未命中 / 非 Queued 的请求不写事件，重复请求已在句柄去重。
    fn apply_withdraw_requests(&mut self) -> std::io::Result<()> {
        let pending = self.withdrawals.take_pending();
        // 全清是逐条的超集：置位时直接一批撤回所有 Queued，忽略附带的单条键。
        if pending.all {
            self.withdraw_all_queued_now()?;
            return Ok(());
        }
        for request_id in pending.request_ids {
            self.withdraw_queued_now(&request_id)?;
        }
        Ok(())
    }

    /// 把跨线程 steer 意图落为持久 `Submitted{mode:Steer}`，只提交、不认领。
    ///
    /// 认领由 turn 边界的 `boundary_ids`（drain）或步内 [`Self::claim_step_steers`] 按
    /// 状态机统一完成。相同 `request_id` 命中既有提交时 [`Self::submit_turn`] 复用旧 id，
    /// 因此重复投递 / 重试不会产生第二条提交。
    fn flush_steer_requests(&mut self) -> std::io::Result<()> {
        for turn in self.steers.take_pending() {
            self.submit_turn(turn)?;
        }
        Ok(())
    }

    /// 宿主停止时只排空外部命令通道并落账，不认领、不执行新 turn。
    ///
    /// 先完成幂等启动恢复，使重开后尚未驱动的撤回也能作用于投影；顺序与运行期
    /// turn 安全点一致：先提交新输入，再消费撤回。调用方随后应发布脏提交读模型。
    pub fn flush_external_commands_at_shutdown(&mut self) -> std::io::Result<()> {
        self.drain_run_state_requests()?;
        self.recover_once()?;
        self.flush_steer_requests()?;
        self.apply_withdraw_requests()
    }

    /// 步边界消费运行中 steer：先落账，再在上一批已开步 / 退回（认领 pending 为空）时
    /// 把当前全部 step 队首认领到本步，返回待入账输入与其提交 id。
    ///
    /// 认领后**不立即** `StepOpened`：调用方在准入通过、`StepStarted` 后统一开步，使步前
    /// 取消 / 准入拒绝仍可用一个 `ReturnClaimed` 把本批整批退回。第一步的认领批次由 drain
    /// 完成、此处 pending 非空，因此只落账不认领，期间到达的 steer 顺延到下一个步边界，
    /// 不与首批抢认领（inbox 状态机要求上一批先开步或退回才能再次 claim）。
    fn claim_step_steers(&mut self) -> std::io::Result<(Vec<UserInput>, Vec<u64>)> {
        self.flush_steer_requests()?;
        if self.session.inbox_projection().has_unopened_claim() {
            return Ok((Vec::new(), Vec::new()));
        }
        let ids = self.session.inbox_projection().boundary_ids(false);
        if ids.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        self.record(Event::Inbox(InboxEvent::Claimed { ids: ids.clone() }))?;
        let inputs = ids
            .iter()
            .filter_map(|id| self.session.submitted_input(*id))
            .collect();
        Ok((inputs, ids))
    }

    /// 一次性撤回所有仍在队列（Queued）的提交，返回撤回条数（0 表示无待处理）。
    ///
    /// 对齐 DSH `Inbox.clear()` 持久清空全部待处理输入
    /// （`packages/core/agent-loop/src/inbox.ts:188-193`，HEAD `d87fa15`）：只移除尚未
    /// 认领 / 已在步前退回的排队消息；已开步（可能已入账或有工具副作用）与已结算提交
    /// 不在 Queued 分类中，不会被本方法撤回，运行中中止仍走取消与崩溃恢复语义。
    ///
    /// 与单条 [`Self::withdraw_queued`] 一样先做惰性启动恢复：重开后未驱动也能清掉
    /// 残留 Queued。多条 `Withdrawn` 经同一批次落账（一次 fsync）；重复调用时已撤回者
    /// 为终态，返回 0 且不追加事件。当前 step 队列尚无外部提交入口（见问题 007），
    /// 收集覆盖 turn/step 两类 Queued，顺序按 id 升序以保证重放确定。
    /// 这是显式批量撤回命令，不改变“取消当前 drain 时未开步消息默认保留队列”的语义；
    /// 本同步入口需独占 `&mut self`，运行中由 drain 持有时，外层改用
    /// [`WithdrawHandle::request_all_queued`] 投递、在 turn 安全点经同一内核落账。
    /// 不含运行中任务 abort、持久命令表或 HTTP 入口（属 005 调度 / 命令层）。
    pub fn withdraw_all_queued(&mut self) -> std::io::Result<usize> {
        self.drain_run_state_requests()?;
        self.recover_once()?;
        self.withdraw_all_queued_now()
    }

    /// 批量撤回的实际收集与一批落账，不重复启动恢复（同 [`Self::withdraw_queued_now`]）。
    fn withdraw_all_queued_now(&mut self) -> std::io::Result<usize> {
        let ids: Vec<u64> = self
            .session
            .inbox_projection()
            .unsettled()
            .into_iter()
            .filter(|(_, kind)| *kind == UnsettledKind::Queued)
            .map(|(id, _)| id)
            .collect();
        if ids.is_empty() {
            return Ok(0);
        }
        let events = ids
            .iter()
            .map(|id| {
                Event::Inbox(InboxEvent::Withdrawn {
                    id: *id,
                    reason: "aborted".to_string(),
                })
            })
            .collect();
        self.record_batch(events)?;
        Ok(ids.len())
    }

    /// 运行结果到收件箱结算终态的映射；未产生答复的结束统一记 `unanswered` 短码。
    fn settle_outcome(outcome: &RunOutcome) -> SettleOutcome {
        match outcome {
            RunOutcome::Completed | RunOutcome::MaxTokens => SettleOutcome::Answered,
            RunOutcome::Failed { .. } => SettleOutcome::Unanswered {
                reason: "failed".into(),
            },
            RunOutcome::Aborted { .. } => SettleOutcome::Unanswered {
                reason: "aborted".into(),
            },
            RunOutcome::Blocked { .. } => SettleOutcome::Unanswered {
                reason: "blocked".into(),
            },
        }
    }

    fn record_claimed_input(&mut self, turn: u64, input: UserInput) -> std::io::Result<()> {
        self.record_batch(self.session.input_events(turn, input))?;
        Ok(())
    }

    /// 把给定批次中仍处于“已开步认领”的提交按本轮结果批量结算。
    ///
    /// 已开步意味着 User 可能已入账、工具可能已执行，不能退回重放（对齐 DSH 开步后
    /// 不 returnClaim、pi placed 提交随 run 结束结算）；未开步（`opened:false`）与已终态
    /// 者跳过——前者由 [`Self::close_claims_before_step`] 的 `ReturnClaimed` 退回队列。
    fn opened_claim_settlement_events(&self, ids: &[u64], outcome: &RunOutcome) -> Vec<Event> {
        let settle = Self::settle_outcome(outcome);
        ids.iter()
            .filter_map(|id| {
                let sub = self.session.inbox_projection().submissions.get(id)?;
                matches!(
                    sub.status,
                    crate::inbox_flow::FlowStatus::Claimed { opened: true }
                )
                .then(|| {
                    Event::Inbox(InboxEvent::Settled {
                        id: *id,
                        outcome: settle.clone(),
                        entry_seq: sub.entry_seq,
                    })
                })
            })
            .collect()
    }

    fn settle_opened_claims(&mut self, ids: &[u64], outcome: &RunOutcome) -> std::io::Result<()> {
        let events = self.opened_claim_settlement_events(ids, outcome);
        if !events.is_empty() {
            self.record_batch(events)?;
        }
        Ok(())
    }

    /// 步前取消 / 准入拒绝时闭合认领状态并返回给定轮结果。
    ///
    /// - 本步刚认领、**尚未开步**的批次由一个 `ReturnClaimed` 按各自模式幂等插回
    ///   step / turn 队首（对齐 DSH `returnClaims`），用 `has_unopened_claim` 门控；
    /// - 更早步骤**已开步**的提交不退回（可能已有工具副作用），由
    ///   [`Self::settle_opened_claims`] 按本次退出结果当场结算，避免多步 turn 在工具步
    ///   之间退出时把 `ClaimAfterStep` 悬挂到下次重开才补 `interrupted`；
    /// - `internal_steps` 只是无提交 id 的内存派生消息，单独退回内存队列，不写收件箱事件。
    fn close_claims_before_step(
        &mut self,
        internal_steps: Vec<UserInput>,
        claimed_ids: &[u64],
        outcome: RunOutcome,
    ) -> std::io::Result<RunOutcome> {
        // 先退回未开批次：ReturnClaimed 后这些 id 回到 Queued，不会被下面的已开步结算命中。
        if self.session.inbox_projection().has_unopened_claim() {
            self.record(Event::Inbox(InboxEvent::ReturnClaimed))?;
        }
        self.settle_opened_claims(claimed_ids, &outcome)?;
        self.session.return_internal_steps_front(internal_steps);
        Ok(outcome)
    }

    async fn run_turn(
        &mut self,
        turn: u64,
        first_user: UserInput,
        external_steps: Vec<UserInput>,
        claimed_ids: &mut Vec<u64>,
    ) -> std::io::Result<RunOutcome> {
        let mut step = 0u64;
        let mut first_user = Some(first_user);
        // drain 同批认领的外部 steer 只在第一步入账；后续工具步改由步边界句柄认领。
        let mut external_steps = Some(external_steps);
        // 无消息裸续步每个 turn 最多兑现一次，防止钩子每步都要求继续而空转。
        let mut bare_continue_used = false;
        // DSH 口径：任一已执行步骤撞上限后，后续正常完成不得把轮原因降级为 Completed。
        let mut max_tokens_seen = false;

        loop {
            // 第一步取主输入与 drain 同批 steer；后续步此处为空。
            let turn_text = first_user.take();
            let mut persisted = external_steps.take().unwrap_or_default();

            // 运行中跨线程 steer 在步边界落账并认领（第一步 drain 批次尚未开步时顺延）。
            // 认领后仍处于“未开步可退回窗口”，准入拒绝 / 取消由 ReturnClaimed 整批退回。
            let (live_inputs, live_ids) = self.claim_step_steers()?;
            persisted.extend(live_inputs);
            claimed_ids.extend(live_ids);

            // 内存派生插队消息（无提交 id）只在进程内传递，不走进件箱状态机。
            let internal_steps = self.session.drain_internal_steps();

            // 认领后、开步前是“可退回窗口”：取消或准入拒绝都不写 User、不开 Step。
            // 持久批次（主输入 + steer）由 ReturnClaimed 按模式退回，内存派生单独退回。
            if self.cancel.is_cancelled() {
                let outcome = self.aborted(String::new());
                return self.close_claims_before_step(internal_steps, claimed_ids, outcome);
            }
            let admission_inputs: Vec<String> = turn_text
                .iter()
                .map(|input| input.text.clone())
                .chain(persisted.iter().map(|input| input.text.clone()))
                .chain(internal_steps.iter().map(|input| input.text.clone()))
                .collect();
            if let Err(reason) = self.admission.check(&admission_inputs) {
                let outcome = RunOutcome::Blocked { reason };
                return self.close_claims_before_step(internal_steps, claimed_ids, outcome);
            }
            if self.cancel.is_cancelled() {
                let outcome = self.aborted(String::new());
                return self.close_claims_before_step(internal_steps, claimed_ids, outcome);
            }

            // 通过准入、确认这一步要真正执行，才开步并把认领消息入账。第一步打开 drain
            // 认领批次，后续有运行中 steer 新批次时同样在此打开；无未开批次则不写空事件。
            step += 1;
            let mut opened = vec![Event::StepStarted { turn, step }];
            if self.session.inbox_projection().has_unopened_claim() {
                opened.push(Event::Inbox(InboxEvent::StepOpened));
            }
            opened.push(Self::step_checkpoint(
                turn,
                step,
                StepCheckpointPhase::Claimed,
            ));
            self.record_batch(opened)?;
            // 外部 steer 在前、内部派生在后，统一作为本步 step 输入入账。
            let mut step_texts = persisted;
            step_texts.extend(internal_steps);
            let exit = self
                .run_step(
                    turn,
                    step,
                    turn_text,
                    step_texts,
                    &mut bare_continue_used,
                    claimed_ids,
                )
                .await?;
            let closed_checkpoint = Self::step_checkpoint(turn, step, StepCheckpointPhase::Closed);

            match exit {
                StepExit::End(mut outcome) => {
                    if max_tokens_seen && matches!(outcome, RunOutcome::Completed) {
                        outcome = RunOutcome::MaxTokens;
                    }
                    // 能走到 End 说明本步已开步；未开步的取消 / 准入拒绝走
                    // close_claims_before_step 提前返回（未开批次退回 Queued、更早开步
                    // 批次结算），不会到这里。闭步检查点、StepEnded 与提交结算必须同一批，
                    // 避免重开时只看到其中一半。
                    let mut closed = vec![closed_checkpoint, Event::StepEnded { turn, step }];
                    closed.extend(self.opened_claim_settlement_events(claimed_ids, &outcome));
                    self.record_batch(closed)?;
                    return Ok(outcome);
                }
                StepExit::Continue { truncated, update } => {
                    self.record_batch(vec![closed_checkpoint, Event::StepEnded { turn, step }])?;
                    max_tokens_seen |= truncated;
                    // 记录事件时也可能收到取消。先记录说明，再替换下一步的配置。
                    if let Some(update) = update {
                        let HookUpdate {
                            system,
                            options,
                            model,
                            tools,
                            notes,
                        } = update;
                        for text in notes {
                            if self.cancel.is_cancelled() {
                                break;
                            }
                            self.record(Event::InjectedContext { turn, text })?;
                        }
                        if !self.cancel.is_cancelled() {
                            self.apply_update(system, options, model, tools);
                        }
                    }
                }
            }
        }
    }

    /// 执行一个已准入的步：输入入账、装配请求、调用模型、闭合本次工具批次。
    async fn run_step(
        &mut self,
        turn: u64,
        step: u64,
        turn_text: Option<UserInput>,
        step_texts: Vec<UserInput>,
        bare_continue_used: &mut bool,
        claimed_ids: &mut Vec<u64>,
    ) -> std::io::Result<StepExit> {
        // 认领的消息只在入账后进入事实源；模型重试发生在调用内部，不会重入这里重复写。
        // 每个 turn 的第一步先落一次运行时上下文（时间 / 目录 / 环境），再落用户消息。
        if let Some(input) = turn_text {
            if let Some(context) = self.runtime_context.clone() {
                self.record(Event::RuntimeContext {
                    turn,
                    text: context,
                })?;
            }
            self.record_claimed_input(turn, input)?;
        }
        for input in step_texts {
            // 外部 steer 带 flow_id，走 User+EntryLinked 同批；内部派生为单条 User。
            self.record_claimed_input(turn, input)?;
        }

        // 模型调用：常规瞬时错误走有界退避；上下文超长先反应式压缩，再用更小上下文重试一次。
        let mut overflow_retried = false;
        let mut proactive_checked = false;
        let (reply, usage) = loop {
            // 压缩 / 异步准备期间可能又有外部 steer：此时当前 step 已打开，新认领批次
            // 必须先过准入；拒绝 / 取消只退回这批未开步消息，旧批次仍由轮末结算。
            let (late_inputs, late_ids) = self.claim_step_steers()?;
            if self.cancel.is_cancelled() {
                if !late_ids.is_empty() {
                    self.record(Event::Inbox(InboxEvent::ReturnClaimed))?;
                }
                return Ok(StepExit::End(self.aborted(String::new())));
            }
            if !late_ids.is_empty() {
                let admission_inputs: Vec<String> =
                    late_inputs.iter().map(|input| input.text.clone()).collect();
                if let Err(reason) = self.admission.check(&admission_inputs) {
                    self.record(Event::Inbox(InboxEvent::ReturnClaimed))?;
                    return Ok(StepExit::End(RunOutcome::Blocked { reason }));
                }
                self.record_batch(vec![
                    Event::Inbox(InboxEvent::StepOpened),
                    Self::step_checkpoint(turn, step, StepCheckpointPhase::Claimed),
                ])?;
                claimed_ids.extend(late_ids);
                for input in late_inputs {
                    self.record_claimed_input(turn, input)?;
                }
            }

            // 压缩 / 异步准备期间也可能产生内部派生消息，在本次请求前入账。
            for input in self.session.drain_internal_steps() {
                self.record_claimed_input(turn, input)?;
            }

            // 每次请求前钩子：可换系统提示 / 选项 / 模型 / 工具集。
            let req_info = RequestInfo { turn, step };
            if let Some(update) = self.hooks.prepare_request(&req_info).await {
                self.apply_update(update.system, update.options, update.model, update.tools);
            }

            // 工具集相对上次请求有增删时，先落变更声明，再投影，保证本次上下文可见。
            self.announce_tool_changes(turn, step)?;

            let messages = self.session.messages();
            self.loop_sink
                .on_session_read(turn, step, "model_messages", messages.len());
            let messages = self
                .hooks
                .transform_messages(MessagePhase::BeforeRequest, &messages, &self.cancel)
                .await
                .unwrap_or(messages);
            if self.cancel.is_cancelled() {
                return Ok(StepExit::End(self.aborted(String::new())));
            }
            let mut request = ModelRequest {
                system: self.system_prompt.clone(),
                messages,
                tools: self.tools.specs(),
                options: self.call_options.clone(),
            };

            let budget = self.effective_request_budget();
            if let Some(limit) = budget {
                let tokens = self.estimate_request(limit, &request);
                if tokens.fixed_total() > limit.context_window {
                    return Ok(StepExit::End(Self::budget_failure(
                        limit,
                        tokens,
                        "系统提示、工具声明、请求配置和输出预留已超限",
                    )));
                }
                if tokens.total() > limit.context_window {
                    if proactive_checked || overflow_retried {
                        return Ok(StepExit::End(Self::budget_failure(
                            limit,
                            tokens,
                            "重建后的请求仍超限",
                        )));
                    }
                    proactive_checked = true;
                    let attempt = self
                        .compact_ledger(
                            turn,
                            step,
                            MessagePhase::BeforeRequest,
                            &request,
                            Some(tokens),
                        )
                        .await?;
                    if self.cancel.is_cancelled() {
                        return Ok(StepExit::End(self.aborted(String::new())));
                    }
                    let reason = match attempt {
                        CompactionAttempt::Committed => continue,
                        CompactionAttempt::Failed(error) => format!("压缩失败：{error}"),
                        CompactionAttempt::Unchanged => "压缩未启用或没有可压缩的历史".into(),
                    };
                    return Ok(StepExit::End(Self::budget_failure(limit, tokens, &reason)));
                }
            }
            if budget.is_none() && !proactive_checked && !overflow_retried {
                // Compatibility only for custom policies without a request budget.
                proactive_checked = true;
                let attempt = self
                    .compact_ledger(turn, step, MessagePhase::BeforeRequest, &request, None)
                    .await?;
                if self.cancel.is_cancelled() {
                    return Ok(StepExit::End(self.aborted(String::new())));
                }
                if matches!(attempt, CompactionAttempt::Committed) {
                    continue;
                }
            }

            let mut result = self.complete_request(&request, turn, step).await;
            let overflow = match &result {
                Ok(completion) => recovery::is_recoverable_length(
                    &completion.reply,
                    completion.usage.as_ref(),
                    self.desired_max_output,
                ),
                Err(CompletionError::Model(error)) => error.code == ErrorCode::ContextTooLong,
                Err(CompletionError::Storage(_)) => false,
            };
            if overflow && !overflow_retried {
                // A provider can reject an estimate. At most one retry, and with
                // a configured budget at most one ledger compaction per step.
                overflow_retried = true;
                if (budget.is_none() || !proactive_checked)
                    && matches!(
                        self.compact_ledger(turn, step, MessagePhase::Overflow, &request, None)
                            .await?,
                        CompactionAttempt::Committed
                    )
                {
                    continue;
                }
                if self.cancel.is_cancelled() {
                    return Ok(StepExit::End(self.aborted(String::new())));
                }

                // 临时恢复只替换同一请求的消息，不能把临时内容写入会话。
                let replacement = self
                    .hooks
                    .transform_messages(MessagePhase::Overflow, &request.messages, &self.cancel)
                    .await;
                if self.cancel.is_cancelled() {
                    return Ok(StepExit::End(self.aborted(String::new())));
                }
                if let Some(messages) = replacement.filter(|m| *m != request.messages) {
                    request.messages = messages;
                    if let Some(limit) = budget {
                        let tokens = self.estimate_request(limit, &request);
                        if tokens.total() > limit.context_window {
                            return Ok(StepExit::End(Self::budget_failure(
                                limit,
                                tokens,
                                "超长恢复后的请求仍超限",
                            )));
                        }
                    }
                    result = self.complete_request(&request, turn, step).await;
                }
            }

            match result {
                Ok(completion) => break (completion.reply, completion.usage),
                Err(CompletionError::Storage(error)) => return Err(error),
                Err(CompletionError::Model(error)) if error.code == ErrorCode::Aborted => {
                    return Ok(StepExit::End(self.aborted(String::new())));
                }
                Err(CompletionError::Model(error)) => {
                    // 请求错不伪装成工具结果：到顶 / 不可重试即结束本轮；
                    // 失败原因由 run 统一落成 TurnEnded::Failed。
                    return Ok(StepExit::End(RunOutcome::Failed {
                        code: error.code,
                        message: error.message,
                    }));
                }
            }
        };

        // 模型这一次开口先完整落账（含中止半截）；投影层负责规整残片调用。
        // 非零 usage 与 Assistant 同批一次 fsync；旧账本没有该事件时退回逐消息估算。
        let assistant_seq = self.session.next_seq();
        let mut assistant_events = vec![Event::Assistant {
            text: reply.text.clone(),
            calls: reply.calls.clone(),
            stop: reply.stop,
            reasoning: reply.reasoning.clone(),
        }];
        if let Some(usage) = usage.filter(|usage| usage.context_tokens() > 0) {
            assistant_events.push(Event::ModelUsage {
                assistant_seq,
                usage,
            });
        }
        self.record_batch(assistant_events)?;

        // 流出阶段被中止：不执行工具，直接结束本轮。
        if reply.stop == Stop::Aborted {
            return Ok(StepExit::End(
                self.aborted(reply.text.clone().unwrap_or_default()),
            ));
        }

        if reply.stop == Stop::ToolCalls && reply.calls.is_empty() {
            return Ok(StepExit::End(RunOutcome::Failed {
                code: ErrorCode::Server,
                message: "模型要求调用工具却未返回任何调用".to_string(),
            }));
        }

        // 同一 Assistant 批次的 call_id 是 ToolStarted / ToolResult 与恢复状态的唯一配对键。
        // 空或纯空白 id 无法形成有意义的调用身份；重复时无法判断结果属于哪一次调用。两种情况都
        // 整批不执行，保留 Assistant 作为故障证据，但不挑选调用盲目运行或伪造结果。
        let mut call_ids = CallIds::default();
        call_ids.add(&reply.calls);
        if let Some(issue) = call_ids.issue() {
            return Ok(StepExit::End(RunOutcome::Failed {
                code: ErrorCode::Server,
                message: issue.message().into(),
            }));
        }

        let mut info = StepInfo {
            turn,
            step,
            reply,
            tool_results: Vec::new(),
        };
        let default_continue = if info.reply.calls.is_empty() {
            false
        } else {
            let all_terminate = self.run_tool_batch(&mut info).await?;
            !all_terminate
        };

        // 批次中途取消时先闭合所有调用。异步裁决期间的取消也优先于策略。
        if self.cancel.is_cancelled() {
            return Ok(StepExit::End(
                self.aborted(info.reply.text.unwrap_or_default()),
            ));
        }
        let (decision, update) = self.hooks.after_step(&info).await;
        if self.cancel.is_cancelled() {
            return Ok(StepExit::End(
                self.aborted(info.reply.text.unwrap_or_default()),
            ));
        }

        let should_continue = match decision {
            StepDecision::End => false,
            StepDecision::Inject(mut inputs) => {
                inputs.retain(|text| !text.trim().is_empty());
                let injected = !inputs.is_empty();
                for text in inputs {
                    self.session.push_internal_step(text);
                }
                injected || default_continue
            }
            StepDecision::ContinueOnce if !default_continue && !*bare_continue_used => {
                *bare_continue_used = true;
                true
            }
            StepDecision::Default | StepDecision::ContinueOnce => default_continue,
        };
        let truncated = info.reply.stop == Stop::MaxTokens;
        Ok(if should_continue {
            StepExit::Continue { truncated, update }
        } else if truncated {
            StepExit::End(RunOutcome::MaxTokens)
        } else {
            StepExit::End(RunOutcome::Completed)
        })
    }

    fn effective_request_budget(&self) -> Option<RequestBudget> {
        let mut budget = self
            .request_budget
            .or_else(|| self.compactor.as_ref()?.request_budget())?;
        budget.output_reserve = budget
            .output_reserve
            .max(self.desired_max_output.unwrap_or(0));
        Some(budget)
    }

    fn estimate_request(&self, limit: RequestBudget, request: &ModelRequest) -> RequestTokens {
        let baseline = self
            .session
            .compaction_source()
            .and_then(|ledger| crate::compaction::usage_based_context_tokens(ledger.history()));
        limit.estimate_with_baseline(request, baseline)
    }

    fn budget_failure(limit: RequestBudget, tokens: RequestTokens, reason: &str) -> RunOutcome {
        RunOutcome::Failed {
            code: ErrorCode::ContextTooLong,
            message: format!(
                "{reason}（固定输入 {}，消息 {}，输出预留 {}，总计估算 {} tokens，上限 {}）",
                tokens.fixed_input,
                tokens.messages,
                tokens.output_reserve,
                tokens.total(),
                limit.context_window
            ),
        }
    }

    async fn complete_request(
        &mut self,
        request: &ModelRequest,
        turn: u64,
        step: u64,
    ) -> Result<recovery::ModelCompletion, CompletionError> {
        recovery::complete_with_recorder(
            self.model.as_ref(),
            request,
            self.context_window.or_else(|| {
                self.effective_request_budget()
                    .map(|budget| budget.context_window)
            }),
            turn,
            step,
            self.recovery.as_mut(),
            LoopRecorder::for_agent(&mut self.session, self.loop_sink.as_mut()),
            self.sleeper.as_ref(),
            self.sink.as_mut(),
            &self.cancel,
        )
        .await
    }

    /// 按调用顺序记录结果，返回是否全部工具都要求终止。
    async fn run_tool_batch(&mut self, info: &mut StepInfo) -> std::io::Result<bool> {
        let (turn, step) = (info.turn, info.step);
        let reply = &info.reply;
        let truncated = reply.stop == Stop::MaxTokens;
        let mut all_terminate = true;
        let mut contexts = Vec::new();

        // 对齐 pi：全局串行，或本批任一工具自身声明串行，则整批串行。
        let forced_sequential = reply.calls.iter().any(|call| {
            self.tools
                .get(&call.name)
                .and_then(|tool| tool.execution_mode())
                == Some(ToolExecutionMode::Sequential)
        });
        let execution_mode =
            if self.execution_mode == ToolExecutionMode::Sequential || forced_sequential {
                ToolExecutionMode::Sequential
            } else {
                ToolExecutionMode::Parallel
            };

        match execution_mode {
            ToolExecutionMode::Sequential => {
                // 逐个准备、启动、执行、落结果，保持账本 Started/Result 交错顺序。
                for call in &reply.calls {
                    let output = match self.prepare_call(call, truncated) {
                        Err(result) => {
                            self.observe_skip(turn, step, &result);
                            *result
                        }
                        Ok(identity) => {
                            self.record(Event::ToolStarted {
                                call_id: call.id.clone(),
                            })?;
                            let ran = self.run_tool_threaded(turn, step, call, identity).await;
                            tool_execution::finish(call, ran, self.hook.as_mut())
                        }
                    };
                    self.close_tool(
                        &call.id,
                        &call.name,
                        &output,
                        &mut all_terminate,
                        &mut contexts,
                        &mut info.tool_results,
                    )?;
                }
            }
            ToolExecutionMode::Parallel => {
                // 准备串行（取消 / 未知 / before 钩子），通过的调用并发执行，
                // 最终结果仍按模型给出的原始顺序落账与回灌（对齐 pi）。
                let mut prepared = Vec::new();
                let mut runnable = Vec::new();
                for call in &reply.calls {
                    match self.prepare_call(call, truncated) {
                        Err(result) => {
                            self.observe_skip(turn, step, &result);
                            prepared.push((call, Some(*result)));
                        }
                        Ok(identity) => {
                            self.record(Event::ToolStarted {
                                call_id: call.id.clone(),
                            })?;
                            runnable.push((call, identity));
                            prepared.push((call, None));
                        }
                    }
                }

                let executed = if runnable.is_empty() {
                    Vec::new()
                } else {
                    self.run_tools_parallel(turn, step, &runnable).await
                };

                let mut exec_index = 0;
                for (call, immediate) in prepared {
                    let output = match immediate {
                        Some(output) => output,
                        None => {
                            let raw = executed[exec_index].clone();
                            exec_index += 1;
                            tool_execution::finish(call, raw, self.hook.as_mut())
                        }
                    };
                    self.close_tool(
                        &call.id,
                        &call.name,
                        &output,
                        &mut all_terminate,
                        &mut contexts,
                        &mut info.tool_results,
                    )?;
                }
            }
        }

        // 工具附加上下文进入下一步插队，下一个步边界入账。
        for context in contexts {
            self.session.push_internal_step(context);
        }

        Ok(all_terminate)
    }

    fn observe_skip(&mut self, turn: u64, step: u64, result: &ToolResult) {
        self.emit_execution(
            turn,
            step,
            ExecutionEvent::Skipped(result.identity.clone(), result.error.as_ref().unwrap().code),
        );
    }

    fn prepare_call(
        &mut self,
        call: &ToolCall,
        truncated: bool,
    ) -> Result<ToolIdentity, Box<ToolResult>> {
        let tool = self.tools.get(&call.name);
        let identity = ToolIdentity::new(call, tool, None);
        let ctx = ToolCtx::new(call.id.clone(), self.cancel.clone(), Arc::new(|_| {}));
        tool_execution::prepare(tool, &identity, call, &ctx, truncated, self.hook.as_mut())?;
        Ok(identity)
    }

    /// 落一条工具结果并聚合终止标记、附加上下文与 step 事实。
    fn close_tool(
        &mut self,
        call_id: &str,
        tool_name: &str,
        result: &ToolResult,
        all_terminate: &mut bool,
        contexts: &mut Vec<String>,
        tool_results: &mut Vec<(String, bool, String)>,
    ) -> std::io::Result<()> {
        let output = &result.output;
        if !output.terminate {
            *all_terminate = false;
        }
        let limits = self
            .tools
            .get(tool_name)
            .map(|tool| tool.output_limits())
            .unwrap_or_default();
        if let Some(context) = output.context.as_ref() {
            contexts.push(bound_tool_output(context, limits));
        }
        let content = result.bounded_model_content(limits);
        self.record(Event::ToolResult {
            call_id: call_id.to_string(),
            is_error: output.is_error,
            content: content.clone(),
        })?;
        tool_results.push((call_id.to_string(), output.is_error, content));
        Ok(())
    }

    /// 启动一个同步工具线程；注册表与执行器用 Arc 移入线程，结果经 oneshot 返回。
    fn spawn_tool(
        tools: Arc<Registry>,
        runner: Arc<dyn ToolRunner>,
        cancel: CancelToken,
        call: ToolCall,
        identity: ToolIdentity,
        progress_tx: mpsc::UnboundedSender<WorkerMsg>,
    ) -> oneshot::Receiver<ToolResult> {
        let (result_tx, result_rx) = oneshot::channel();
        std::thread::spawn(move || {
            let tool = tools.get(&call.name).expect("immutable prepared registry");
            let pid = call.id.clone();
            let pname = call.name.clone();
            let fact_call_id = call.id.clone();
            let fact_tx = progress_tx.clone();
            let hook_tx = progress_tx.clone();
            let observation_tx = progress_tx.clone();
            let mut ctx = ToolCtx::new(
                call.id.clone(),
                cancel,
                Arc::new(move |text: &str| {
                    let _ = progress_tx.send(WorkerMsg::Progress(ProgressMsg {
                        call_id: pid.clone(),
                        name: pname.clone(),
                        text: text.to_string(),
                    }));
                }),
            )
            .with_fact_reporter(Arc::new(move |fact| {
                let _ = fact_tx.send(WorkerMsg::Fact {
                    call_id: fact_call_id.clone(),
                    fact,
                });
            }));
            let observe: Arc<dyn Fn(ExecutionEvent) + Send + Sync> = Arc::new(move |event| {
                let _ = observation_tx.send(WorkerMsg::Execution(event));
            });
            ctx.runtime = Some(Runtime {
                runner: runner.clone(),
                hook: Arc::new(move |request| {
                    let _ = hook_tx.send(WorkerMsg::Hook(request));
                }),
                observe: observe.clone(),
            });
            let output = tool_execution::execute(
                tool,
                &call,
                &ctx,
                identity,
                runner.as_ref(),
                observe.as_ref(),
            );
            let _ = result_tx.send(output);
        });
        result_rx
    }

    fn emit_worker_msg(&mut self, turn: u64, step: u64, message: WorkerMsg) {
        match message {
            WorkerMsg::Progress(progress) => {
                self.loop_sink.on_loop_event(&LoopEvent::ToolProgress {
                    turn,
                    step,
                    call_id: progress.call_id,
                    name: progress.name,
                    text: progress.text,
                });
            }
            WorkerMsg::Fact { call_id, fact } => {
                self.loop_sink.on_tool_fact(turn, step, &call_id, &fact);
            }
            WorkerMsg::Hook(request) => request.respond(self.hook.as_mut()),
            WorkerMsg::Execution(event) => self.emit_execution(turn, step, event),
        }
    }

    fn emit_execution(&mut self, turn: u64, step: u64, event: ExecutionEvent) {
        let id = match &event {
            ExecutionEvent::Started(id)
            | ExecutionEvent::Ended(id, _)
            | ExecutionEvent::Skipped(id, _) => id,
        };
        if let Some(parent) = &id.parent_call_id {
            let fact = match &event {
                ExecutionEvent::Started(_) => ToolFact::new("tool.execution.started", "started"),
                ExecutionEvent::Ended(_, end) => {
                    let status = if end.outcome_unknown {
                        "unknown"
                    } else if end.is_error {
                        "error"
                    } else {
                        "ok"
                    };
                    let mut fact = ToolFact::new("tool.execution.ended", status)
                        .data("duration_ms", end.duration_ms)
                        .data("terminate", end.terminate)
                        .data("output_bytes", end.output_bytes)
                        .data("context_bytes", end.context_bytes)
                        .data("outcome_unknown", end.outcome_unknown);
                    fact.error = end.error.clone();
                    fact
                }
                ExecutionEvent::Skipped(_, reason) => {
                    let mut fact = ToolFact::new("tool.execution.skipped", "skipped");
                    fact.error = Some((*reason).into());
                    fact
                }
            }
            .data("call_id", id.call_id.as_str())
            .data("name", id.tool.as_str())
            .data("version", id.version.clone());
            self.loop_sink.on_tool_fact(turn, step, parent, &fact);
            return;
        }
        match event {
            ExecutionEvent::Started(id) => self.loop_sink.on_tool_execution_started(
                turn,
                step,
                &id.call_id,
                &id.tool,
                id.version.as_deref(),
            ),
            ExecutionEvent::Ended(id, end) => {
                self.loop_sink
                    .on_tool_execution_ended(turn, step, &id.call_id, &end)
            }
            ExecutionEvent::Skipped(id, reason) => {
                self.loop_sink
                    .on_tool_prepare_failed(turn, step, &id.call_id, &id.tool, reason)
            }
        }
    }

    fn missing_tool_result(call: &ToolCall, identity: ToolIdentity) -> ToolResult {
        ToolResult::failed(
            identity,
            call,
            ToolStage::Execution,
            "outcome_unknown",
            ToolStatus::Unknown,
            ToolOutput::error(format!("工具 {} 未返回执行结果", call.name)),
        )
    }

    /// 在独立工作线程执行一个已放行的调用；等待时让出执行器，不阻塞宿主连接。
    async fn run_tool_threaded(
        &mut self,
        turn: u64,
        step: u64,
        call: &ToolCall,
        identity: ToolIdentity,
    ) -> ToolResult {
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<WorkerMsg>();
        let mut result_rx = Self::spawn_tool(
            self.tools.clone(),
            self.runner.clone(),
            self.cancel.clone(),
            call.clone(),
            identity.clone(),
            progress_tx,
        );

        let output = loop {
            tokio::select! {
                Some(message) = progress_rx.recv() => {
                    self.emit_worker_msg(turn, step, message);
                }
                result = &mut result_rx => {
                    break result.unwrap_or_else(|_| Self::missing_tool_result(call, identity));
                }
            }
        };
        // result 与 progress 是两个通道；等工作线程退出并关闭唯一发送端，确保末尾进度不丢。
        while let Some(message) = progress_rx.recv().await {
            self.emit_worker_msg(turn, step, message);
        }
        output
    }

    /// 并发执行一批已放行的调用；进度实时外发，结果按 `calls` 原序返回。
    async fn run_tools_parallel(
        &mut self,
        turn: u64,
        step: u64,
        calls: &[(&ToolCall, ToolIdentity)],
    ) -> Vec<ToolResult> {
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<WorkerMsg>();
        let mut pending = FuturesUnordered::new();
        for (index, &(call, ref identity)) in calls.iter().enumerate() {
            let result_rx = Self::spawn_tool(
                self.tools.clone(),
                self.runner.clone(),
                self.cancel.clone(),
                call.clone(),
                identity.clone(),
                progress_tx.clone(),
            );
            pending.push(async move { (index, result_rx.await) });
        }
        drop(progress_tx);

        let mut outputs: Vec<Option<ToolResult>> = (0..calls.len()).map(|_| None).collect();
        let mut remaining = calls.len();
        while remaining > 0 {
            tokio::select! {
                Some(message) = progress_rx.recv() => {
                    self.emit_worker_msg(turn, step, message);
                }
                Some((index, result)) = pending.next() => {
                    outputs[index] = Some(result.unwrap_or_else(|_| Self::missing_tool_result(calls[index].0, calls[index].1.clone())));
                    remaining -= 1;
                }
                else => break,
            }
        }
        while let Some(message) = progress_rx.recv().await {
            self.emit_worker_msg(turn, step, message);
        }

        outputs
            .into_iter()
            .enumerate()
            .map(|(index, output)| {
                output.unwrap_or_else(|| {
                    Self::missing_tool_result(calls[index].0, calls[index].1.clone())
                })
            })
            .collect()
    }

    /// 检测工具集增删并落一条变更声明；首个请求只建立基线，不把全量工具当“新增”。
    fn announce_tool_changes(&mut self, turn: u64, step: u64) -> std::io::Result<()> {
        let current: BTreeSet<String> = self.tools.names().into_iter().collect();
        let Some(previous) = self.announced_tools.clone() else {
            self.announced_tools = Some(current);
            return Ok(());
        };

        let added: Vec<String> = current.difference(&previous).cloned().collect();
        let removed: Vec<String> = previous.difference(&current).cloned().collect();
        if !added.is_empty() || !removed.is_empty() {
            self.record(Event::ToolCatalogChanged {
                turn,
                step,
                added,
                removed,
            })?;
        }
        self.announced_tools = Some(current);
        Ok(())
    }

    /// 崩溃 / 重启恢复：重放账本，给每个没有结果的工具调用补闭合错误结果，
    /// 给打开轮中未结束的步补 `StepEnded`，并给没有结束事件的打开轮补
    /// `Interrupted`。幂等。
    pub fn recover_open_calls(&mut self) -> std::io::Result<()> {
        self.apply_recovery(false)
    }

    /// 单独闭合工具与轮时不消费持久请求，也不提前退回或结算收件箱。
    fn apply_recovery(&mut self, resume: bool) -> std::io::Result<()> {
        let recovery = if resume {
            self.session.pending_request()
        } else {
            None
        };
        let cold_start = resume && !self.session.is_restored();
        let recovered = self.session.recovery_events(resume, recovery);
        let (max_turn, mut events) = match recovered {
            Ok(value) => value,
            Err(error) => {
                self.loop_sink.on_storage_error(&error);
                return Err(error);
            }
        };
        if let Some(request) = recovery {
            events.push(Event::RunState(RunStateEvent::Recovered(request)));
        }
        // 先提交再发布，事务失败后保留冷恢复资格。JSONL 仍能从任意完整行前缀续补。
        let event_count = events.len();
        if !events.is_empty() {
            self.record_batch(events)?;
        }
        self.session.finish_recovery(max_turn, resume);
        if cold_start {
            match recovery {
                Some(RunRecovery::Abort(source)) => self.cancel.cancel_by(source),
                Some(RunRecovery::Restart) => self.cancel.cancel_by(CancelSource::Parent),
                None => {}
            }
        }
        self.loop_sink
            .on_recovery_completed(resume, cold_start, max_turn, event_count);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::{ModelError, ModelStream};

    struct UnusedModel;

    impl Model for UnusedModel {
        fn stream<'a>(
            &'a self,
            _request: &'a ModelRequest,
            _cancel: &'a CancelToken,
        ) -> Result<ModelStream<'a>, ModelError> {
            unreachable!("账本在提交用户输入前失败，不应调用模型")
        }
    }

    #[tokio::test]
    async fn ledger_write_failure_ends_run_and_poisons_later_appends() {
        let mut agent = Agent::new(Box::new(UnusedModel));
        let submission_id = agent
            .enqueue(Turn::new("已持久入队").request_id("durable-before-failure"))
            .unwrap();
        agent.session.fail_next_append_for_test();

        let outcome = agent.run_pending().await;
        match outcome {
            RunOutcome::Failed { code, message } => {
                assert_eq!(code, ErrorCode::Server);
                assert!(message.contains("账本持久化失败"), "{message}");
            }
            other => panic!("认领写盘失败应结束本次驱动，实际为 {other:?}"),
        }
        assert_eq!(
            agent.session.history().records().len(),
            1,
            "只有失败前的 Submitted 可发布"
        );
        assert_eq!(
            agent.inbox_projection().turn,
            vec![submission_id],
            "认领失败后仍保持 Queued"
        );
        assert!(
            matches!(
                agent.inbox_projection().submissions[&submission_id].status,
                crate::inbox_flow::FlowStatus::Queued
            ),
            "不能把未落盘的 Claimed 当成当前状态"
        );

        let error = agent
            .enqueue(Turn::new("再次写入"))
            .expect_err("首次失败后必须拒绝后续追加");
        assert_eq!(error.kind(), std::io::ErrorKind::Other);
        assert!(error.to_string().contains("此前写入失败"));
    }
}
