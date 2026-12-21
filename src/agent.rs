//! 核心 agent loop：账本 + 两队列 + turn/step 双层循环。
//!
//! 一个任务轮（turn）处理一条认领的输入；轮内模型每开口一次是一个步（step），
//! 流式收块、调工具、收结果、再开口，直到没有工具调用、没有插队、判官也不要求继续。
//! 本模块只做循环编排；持久事务、调度、工具隔离与具体网络传输分别在外层
//! （002/004/005/006）。

use std::collections::{BTreeSet, HashSet};
use std::sync::{Arc, Mutex};

use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::sync::{mpsc, oneshot};

use crate::inbox::{Inbox, UserInput};
use crate::inbox_flow::{InboxEvent, InboxFlow, UnsettledKind};
use crate::ledger::{Event, Ledger};
use crate::ports::{
    bound_tool_output, Admission, AllowAll, CancelToken, Compactor, Decider, DefaultDecider,
    HookUpdate, InProcessRunner, LoopEvent, LoopSink, Model, NoCompaction, NoHook, NoHooks,
    NoLoopSink, NoSink, Registry, RequestInfo, Sleeper, StdSleeper, StepInfo, StreamSink, ToolCtx,
    ToolExecutionMode, ToolHook, ToolRunner, TurnHooks,
};
use crate::recovery::{self, BoundedRetry, RecoveryPolicy, RetryConfig};
use crate::scheduler::AbortReason;
use crate::sqlite_store::SqliteStore;
use crate::store::StoreError;
use crate::store::{Audience, InputSource, NewSubmission, QueueMode, SettleOutcome};
use crate::types::{
    CallOptions, CancelSource, ErrorCode, ImagePart, ModelRequest, RunRecovery, RunStateEvent,
    StepCheckpoint, StepCheckpointPhase, Stop, ToolCall, ToolOutput, TurnEnd,
};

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

/// 一个 step 执行完后，loop 是结束本轮还是带着事实进入下一步。
enum StepExit {
    End(RunOutcome),
    Continue(StepInfo),
}

/// 工作线程回报的工具进度（跨线程通道消息）。
struct ProgressMsg {
    call_id: String,
    name: String,
    text: String,
}

fn store_io_error(error: StoreError) -> std::io::Error {
    std::io::Error::other(error.to_string())
}

pub struct Agent {
    pub ledger: Ledger,
    durable_store: Option<SqliteStore>,
    /// 仅 step 插队消息的内存队列；turn 队列权威在 `flow` 投影。
    inbox: Inbox,
    /// 收件箱事件 fold 的增量当前态：启动从账本重建，运行期在事件落账后同步。
    flow: InboxFlow,
    model: Box<dyn Model>,
    tools: Arc<Registry>,
    compactor: Box<dyn Compactor>,
    sleeper: Box<dyn Sleeper>,
    decider: Box<dyn Decider>,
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
    /// 调用方明确知道的正常期望输出上限，仅用于判断 length 是否可恢复；
    /// 本字段不会被自动改写成请求的 max_tokens。未知时关闭该恢复。
    desired_max_output: Option<u64>,
    /// 随每次请求下发的系统提示；由外层装配，内核不把它写进对话账本。
    system_prompt: Option<String>,
    /// 每个 turn 首次入账一次的运行时上下文（时间 / 目录 / 环境）。
    runtime_context: Option<String>,
    /// 已向模型声明过的工具名集合；`None` 表示首个请求前尚未建立基线。
    announced_tools: Option<BTreeSet<String>>,
    /// 本次进程内已开启的轮序号；跨重启的全局 id / RunState 归持久层（004）。
    turn_no: u64,
    /// 启动收件箱恢复是否已在本实例执行过（对齐 DSH 挂载时只 restore 一次）。
    inbox_restored: bool,
}

/// 一轮外部输入的内容与提交元数据（问题 007 来源 / 定向、004 幂等键）。
///
/// 纯文本可直接 `agent.run("...")`（默认文本来源、未定向、无外部幂等键）；
/// 需要元数据时用 builder，例如
/// `Turn::new("hi").source(InputSource::Voice).request_id("r-1")`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Turn {
    pub text: String,
    /// 随同一用户提交落账的内联图片；内核不做 base64 解码、压缩或内容识别。
    pub images: Vec<ImagePart>,
    pub source: InputSource,
    pub audience: Audience,
    /// 调用方提供的幂等键；同一键重试复用首次提交、不重复执行。`None` 时用内部序号键。
    pub request_id: Option<String>,
    /// 入队模式：默认 [`QueueMode::FollowUp`]（本轮停后再处理）；
    /// [`QueueMode::Steer`] 在下一个步边界并入当前轮（插话）。
    pub mode: QueueMode,
}

impl Turn {
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            images: Vec::new(),
            source: InputSource::UserText,
            audience: Audience::Default,
            request_id: None,
            mode: QueueMode::FollowUp,
        }
    }

    /// 标记为运行中插话（steer / next-step），而非排队的后续任务（follow-up / next-turn）。
    pub fn steer(mut self) -> Self {
        self.mode = QueueMode::Steer;
        self
    }

    pub fn source(mut self, source: InputSource) -> Self {
        self.source = source;
        self
    }

    /// 设置随本轮提交的图片；顺序保留，并与文本一起进入 `UserParts`。
    pub fn images(mut self, images: Vec<ImagePart>) -> Self {
        self.images = images;
        self
    }

    pub fn audience(mut self, audience: Audience) -> Self {
        self.audience = audience;
        self
    }

    /// 设置调用方幂等键；空或纯空白字符串等价于未设置，非空字符串原样保留。
    pub fn request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }
}

/// 新幂等键的存储可移植性检查。旧账本中的 NUL 键仍允许重放和幂等命中，
/// 因此只在未命中已有提交、即将分配新提交 id 前调用。
pub(crate) fn ensure_valid_new_request_id(request_id: &str) -> std::io::Result<()> {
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
        let host_cancel = CancelToken::default();
        let cancel = host_cancel.child();
        let (run_state_tx, run_state_rx) = mpsc::unbounded_channel();
        Self {
            ledger: Ledger::default(),
            durable_store: None,
            inbox: Inbox::default(),
            flow: InboxFlow::default(),
            model,
            tools: Arc::new(Registry::new()),
            compactor: Box::new(NoCompaction),
            sleeper: Box::new(StdSleeper),
            decider: Box::new(DefaultDecider),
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
            desired_max_output: None,
            system_prompt: None,
            runtime_context: None,
            announced_tools: None,
            turn_no: 0,
            inbox_restored: false,
        }
    }

    pub fn tool(mut self, tool: Box<dyn crate::ports::Tool>) -> Self {
        Arc::get_mut(&mut self.tools)
            .expect("工具注册表只在运行前由构建器持有")
            .register(tool);
        self
    }

    pub fn compactor(mut self, c: Box<dyn Compactor>) -> Self {
        self.compactor = c;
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

    pub fn sleeper(mut self, s: Box<dyn Sleeper>) -> Self {
        self.sleeper = s;
        self
    }

    pub fn decider(mut self, d: Box<dyn Decider>) -> Self {
        self.decider = d;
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

    /// 设置首次模型请求前可用的工具注册表；运行中换工具应走 `TurnHooks` 的更新。
    pub fn tools(mut self, tools: Registry) -> Self {
        self.tools = Arc::new(tools);
        self
    }

    /// 替换工具执行后端（超时 / 子进程 / WASM 隔离，问题 005）。
    pub fn tool_runner(mut self, runner: Box<dyn ToolRunner>) -> Self {
        self.runner = Arc::from(runner);
        self
    }

    /// 注入 step 间 / 请求前准备钩子（对应 pi prepareNextTurn / prepareRequest）。
    pub fn turn_hooks(mut self, hooks: Box<dyn TurnHooks>) -> Self {
        self.hooks = hooks;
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

    /// 把账本接到 JSONL 追加文件：已存在则先读回全部事件，再追加新事件。
    /// 重开后首次 `run` 会自动执行冷恢复，闭合上次未完成的工具与轮次。
    pub fn journal(
        mut self,
        path: impl AsRef<std::path::Path>,
        run_id: impl Into<String>,
    ) -> std::io::Result<Self> {
        self.ledger = Ledger::open(path, run_id)?;
        Ok(self)
    }

    /// 使用 SQLite 作为 Agent 的权威事件与收件箱事务后端；内存 Ledger 只做缓存。
    pub fn sqlite_journal(
        mut self,
        path: impl AsRef<std::path::Path>,
        run_id: impl Into<String>,
    ) -> std::io::Result<Self> {
        let store = SqliteStore::open(path).map_err(store_io_error)?;
        let (store, records) = store.enable_agent_journal(run_id).map_err(store_io_error)?;
        self.ledger = Ledger::sqlite_cache(records);
        self.durable_store = Some(store);
        self.flow = InboxFlow::default();
        self.inbox_restored = false;
        Ok(self)
    }

    /// 放入一轮用户输入并把队列跑完；可直接传文本，或传 [`Turn`] 指定来源 / 定向 /
    /// 幂等键。失败 / 中止时停下，未处理的后续任务留在队列。
    pub async fn run(&mut self, turn: impl Into<Turn>) -> RunOutcome {
        let turn = turn.into();
        let result = async {
            self.begin_run()?;
            self.submit_turn(
                turn.text,
                turn.images,
                turn.source,
                turn.audience,
                turn.request_id,
                turn.mode,
            )?;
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
    /// 仍按 `Agent::restore_inbox_once` 的既有语义补结算、不自动重放（可能已有副作用）。
    /// 本方法只提供“驱动一次队列”的执行接缝，不含定时 / 到期 / 重启计数等调度策略。
    pub async fn run_pending(&mut self) -> RunOutcome {
        self.run_pending_inner().await
    }

    /// 调度 task 的准备阶段：与普通 drive 一样先恢复并广播 RunStarted，再落账首批
    /// 跨线程命令、应用撤回，返回此刻 `next-turn` 的内部 submission id。调用方必须在
    /// 模型调用前持久化或校验这组 id，随后调用 [`Self::drain_prepared_task`]。
    pub(crate) fn begin_task_run(
        &mut self,
        abort_before_claim: bool,
        abort_reason: Option<AbortReason>,
        startup_user_abort_recovery: bool,
        startup_restart_recovery: bool,
    ) -> Result<Vec<u64>, RunOutcome> {
        let result = (|| {
            // 只有冷启动提示需要写入 Agent 账本；同进程 invocation 取消不伪造重启状态。
            if !self.inbox_restored {
                if startup_user_abort_recovery || (abort_before_claim && abort_reason.is_none()) {
                    self.request_run_state(RunRecovery::Abort(CancelSource::Parent))?;
                } else if startup_restart_recovery
                    || (abort_before_claim && matches!(abort_reason, Some(AbortReason::Restart)))
                {
                    self.request_run_state(RunRecovery::Restart)?;
                }
            }
            // invocation 登记后已由运行时复位 local token，这里不能再次复位，
            // 否则会清掉登记后刚到达的 abort 信号。
            self.begin_run_with_reset(false)?;
            if abort_before_claim {
                self.cancel.cancel_by(CancelSource::Parent);
            }
            self.flush_steer_requests()?;
            self.apply_withdraw_requests()?;
            Ok(self.flow.turn.to_vec())
        })();
        match result {
            Ok(turn_ids) => Ok(turn_ids),
            Err(error) => {
                let outcome = Self::run_result(Err(error));
                Err(self.finish_run(outcome))
            }
        }
    }

    /// 驱动已由 [`Self::begin_task_run`] 准备好的 task。只允许 `turn_scope` 内的
    /// next-turn 成为主输入；运行中新增的 follow-up 留给下一 task，next-step 不冻结。
    pub(crate) async fn drain_prepared_task(&mut self, turn_scope: HashSet<u64>) -> RunOutcome {
        let result = self.drain_turns(Some(turn_scope)).await;
        let outcome = Self::run_result(result);
        self.finish_run(outcome)
    }

    /// task 在准备后、模型调用前因 checkpoint 无效或持久化失败退出时，仍闭合本次
    /// RunStarted 对应的 RunEnded。
    pub(crate) fn finish_prepared_task(&mut self, outcome: RunOutcome) -> RunOutcome {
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
        self.submit_turn(
            turn.text,
            turn.images,
            turn.source,
            turn.audience,
            turn.request_id,
            turn.mode,
        )
    }

    /// 账本写盘 / flush / fsync 失败后的错误类别；宿主据此报告存储故障。
    pub(crate) fn storage_error_kind(&self) -> Option<std::io::ErrorKind> {
        self.ledger.poison_kind()
    }

    /// 当前收件箱投影。启动恢复后由账本 fold 建立，运行期随每条控制事件增量更新；
    /// 宿主收尾直接复用，不必再扫描全部控制事件重建同一状态。
    pub(crate) fn inbox_projection(&self) -> &InboxFlow {
        &self.flow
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

    /// 找最后一条尚未被启动恢复消费的 RunState 请求。
    fn pending_run_recovery(&self) -> Option<RunRecovery> {
        let mut pending = None;
        for record in self.ledger.records() {
            match record.event {
                Event::RunState(RunStateEvent::Requested(recovery)) => pending = Some(recovery),
                Event::RunState(RunStateEvent::Recovered(_)) => pending = None,
                _ => {}
            }
        }
        pending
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
        self.loop_sink.on_loop_event(&LoopEvent::RunStarted);
        self.recover_once()
    }

    /// 首次访问持久状态前的幂等恢复：闭合悬空工具 / 轮并重建收件箱投影。
    /// `run` / `run_pending` 经 [`Self::begin_run`] 调用；不驱动队列的管理命令
    /// （如撤回）在查询投影前也调用一次，避免重开后内存为空而静默失败。
    fn recover_once(&mut self) -> std::io::Result<()> {
        let recovery = self.pending_run_recovery();
        self.recover_open_calls_with_recovery(recovery)?;
        self.restore_inbox_once(recovery)?;
        if let Some(recovery) = recovery {
            self.record(Event::RunState(RunStateEvent::Recovered(recovery)))?;
        }
        Ok(())
    }

    /// 广播本次驱动结束并把结果原样返回。
    fn finish_run(&mut self, outcome: RunOutcome) -> RunOutcome {
        self.loop_sink.on_loop_event(&LoopEvent::RunEnded {
            reason: TurnEnd::from(&outcome),
        });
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
            // 收件箱投影为权威（对齐 DSH claim：每个步边界取全部 next-step，需要时再取
            // 一个 next-turn；pi applyBoundary 同构）。有 turn 队首时以它为主输入并带上
            // 当前全部 steer；没有 turn 但有 steer（空闲插话）时，最早一条 steer 开轮，
            // 其余 steer 同批并入。两者皆空才结束本次排空。
            let turn_head = self.flow.turn.first().copied().filter(|id| {
                turn_scope
                    .as_ref()
                    .is_none_or(|allowed| allowed.contains(id))
            });
            let step_head = self.flow.step.first().copied();
            let Some(primary) = turn_head.or(step_head) else {
                break;
            };
            let mut ids = self.flow.boundary_ids(turn_head.is_some());
            let primary_input = self
                .flow
                .submissions
                .get(&primary)
                .map(|sub| sub.draft.input.clone())
                .expect("认领主 id 在投影中必有提交");
            let extra_inputs: Vec<UserInput> = ids
                .iter()
                .filter(|id| **id != primary)
                .filter_map(|id| {
                    self.flow
                        .submissions
                        .get(id)
                        .map(|sub| sub.draft.input.clone())
                })
                .collect();
            self.record(Event::Inbox(InboxEvent::Claimed { ids: ids.clone() }))?;

            // 先开轮，再在第一步把认领消息入账；无论怎么退出都配对 TurnEnded。
            self.turn_no += 1;
            let turn = self.turn_no;
            let turn_start = self.ledger.records().len();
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
            let history = self.ledger.turn_history_from(turn, turn_start);
            self.loop_sink.on_turn_ended(&self.flow, &ids, &history);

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
    pub(crate) fn host_cancellation(&self) -> CancelToken {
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
            if self.pending_run_recovery().is_none() {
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

    /// 追加一条账本事实并把同一事件实时广播给 loop 出口，返回其账本序号。
    fn record(&mut self, event: Event) -> std::io::Result<u64> {
        Ok(self
            .record_batch(vec![event])?
            .pop()
            .expect("单事件批次必返回其序号"))
    }

    /// 同一持久批次记录多条事实：JSONL 一次 fsync，SQLite 模式则由一个事务提交。
    fn record_batch(&mut self, events: Vec<Event>) -> std::io::Result<Vec<u64>> {
        let first = self.ledger.records().len();
        if let Some(store) = self.durable_store.as_mut() {
            let records = store.append_agent_events(events).map_err(store_io_error)?;
            let seqs = records.iter().map(|record| record.seq).collect();
            self.ledger.adopt_sqlite_batch(records);
            for offset in 0..self.ledger.records().len() - first {
                let record = &self.ledger.records()[first + offset];
                let ts_ms = record.ts_ms;
                let event = record.event.clone();
                if let Event::Inbox(inbox_event) = &event {
                    let changed_ids = self.flow.affected_ids(inbox_event);
                    self.flow
                        .apply_at(inbox_event, Some(ts_ms))
                        .expect("SQLite 已校验的收件箱事件在内存投影中必须一致");
                    self.loop_sink.on_inbox_changed(&self.flow, &changed_ids);
                }
                self.loop_sink.on_loop_event(&LoopEvent::Recorded {
                    seq: record.seq,
                    ts_ms,
                    event,
                });
            }
            return Ok(seqs);
        }

        let seqs = self.ledger.try_append_batch(events)?;
        for (offset, seq) in seqs.iter().copied().enumerate() {
            let record = &self.ledger.records()[first + offset];
            let ts_ms = record.ts_ms;
            let event = record.event.clone();
            // 先持久确认，再增量更新内存收件箱投影（运行期认领 / 退回的权威状态）。
            if let Event::Inbox(inbox_event) = &event {
                let changed_ids = self.flow.affected_ids(inbox_event);
                self.flow
                    .apply_at(inbox_event, Some(ts_ms))
                    .expect("收件箱事件违反状态机：内存投影与账本不一致");
                self.loop_sink.on_inbox_changed(&self.flow, &changed_ids);
            }
            self.loop_sink
                .on_loop_event(&LoopEvent::Recorded { seq, ts_ms, event });
        }
        Ok(seqs)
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
    fn submit_turn(
        &mut self,
        text: impl Into<String>,
        images: Vec<ImagePart>,
        source: InputSource,
        audience: Audience,
        request_id: Option<String>,
        mode: QueueMode,
    ) -> std::io::Result<u64> {
        // HTTP 入口早已把空白键视为缺失；库入口保持同一语义，避免多个调用方
        // 以 "" 或纯空白作为共享幂等键而互相吞掉新输入。非空键不做 trim。
        let request_id = request_id.filter(|rid| !rid.trim().is_empty());
        if let Some(rid) = request_id.as_deref() {
            if let Some(existing) = self.flow.id_for_request(rid) {
                return Ok(existing);
            }
            ensure_valid_new_request_id(rid)?;
        }

        let id = self.ledger.next_seq();
        let generated = request_id.is_none();
        let mut rid = request_id.unwrap_or_else(|| format!("local-{id}"));
        if generated {
            // 显式键可以恰好形如 local-<未来序号>；自动键必须避开它，否则会被
            // 下一次提交前的幂等查询误判为已知请求并吞掉新输入。
            let mut suffix = 2;
            while self.flow.id_for_request(&rid).is_some() {
                rid = format!("local-{id}-{suffix}");
                suffix += 1;
            }
        }
        let mut draft = NewSubmission::user_text_for_submission(id, rid, text);
        draft.input.images = images;
        draft.source = source;
        draft.audience = audience;
        draft.mode = mode;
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
        let Some(id) = self.flow.id_for_request(request_id) else {
            return Ok(false);
        };
        let queued = matches!(
            self.flow.submissions.get(&id).map(|s| &s.status),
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
            self.submit_turn(
                turn.text,
                turn.images,
                turn.source,
                turn.audience,
                turn.request_id,
                turn.mode,
            )?;
        }
        Ok(())
    }

    /// 宿主停止时只排空外部命令通道并落账，不认领、不执行新 turn。
    ///
    /// 先完成幂等启动恢复，使重开后尚未驱动的撤回也能作用于投影；顺序与运行期
    /// turn 安全点一致：先提交新输入，再消费撤回。调用方随后应发布脏提交读模型。
    pub(crate) fn flush_external_commands_at_shutdown(&mut self) -> std::io::Result<()> {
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
        if self.flow.has_unopened_claim() {
            return Ok((Vec::new(), Vec::new()));
        }
        let ids = self.flow.boundary_ids(false);
        if ids.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        self.record(Event::Inbox(InboxEvent::Claimed { ids: ids.clone() }))?;
        let inputs = ids
            .iter()
            .filter_map(|id| {
                self.flow
                    .submissions
                    .get(id)
                    .map(|sub| sub.draft.input.clone())
            })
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
            .flow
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

    /// 启动 / 重开时一次性恢复收件箱投影（004 崩溃恢复），先于本次新提交执行。
    ///
    /// 对齐 DSH agent 挂载后只调用一次的 `restoreInterrupted()`（启动恢复），
    /// 区别于运行期步前取消 / 准入拒绝时的 `ReturnClaimed` 事件：
    /// - 先从账本 fold 出 `self.flow`；Queued 提交本就在投影 turn 队列中，
    ///   `run` 认领时直接读取，无需再灌回内存 turn 队列；
    /// - 已认领但**未开步**（User 尚未入账）的批次，追加 `ReturnClaimed` 幂等退回；
    /// - **已开步**未结算（`ClaimAfterStep`）可能已发出模型请求 / 执行工具，
    ///   不退回队列、不重放；悬空工具与打开轮已由 [`Self::recover_open_calls`]
    ///   按持久 RunState 闭合，这里把遗留提交幂等补结算为
    ///   `unanswered/interrupted|aborted|restarted`，`entry_seq` 沿用已落账关联
    ///   （可能为 `None`，对应崩在 User 与 EntryLinked 两次追加之间的已知窗口）。
    ///   运行期干净中止已在轮末写 `Settled(aborted)`，不会留到这里。
    ///
    /// 每个 Agent 实例至多执行一次：运行期投影由 `record` 在事件落账后增量更新，
    /// 同进程失败 break 后 Queued / 已退回状态已在 `self.flow` 中，不重复补偿。
    fn restore_inbox_once(&mut self, recovery: Option<RunRecovery>) -> std::io::Result<()> {
        if self.inbox_restored {
            return Ok(());
        }
        self.inbox_restored = true;
        match recovery {
            Some(RunRecovery::Abort(source)) => self.cancel.cancel_by(source),
            Some(RunRecovery::Restart) => self.cancel.cancel_by(CancelSource::Parent),
            None => {}
        }

        // 投影已由 recover_open_calls 在任何恢复写入前 fold 并校验；此处只做一次性补偿。

        // 未开步认领先落退回事实（record 同步更新投影），这些 id 回到 turn 队首。
        if self.flow.has_unopened_claim() {
            self.record(Event::Inbox(InboxEvent::ReturnClaimed))?;
        }

        // 已开步却未结算：其打开轮已由 recover_open_calls 闭合；提交不退回重放，
        // 只补保守终态。fold 后已结算者不再属于 ClaimAfterStep，因此重复重开不会
        // 追加第二条结算（对齐 pi 已 placed 不回 inbox、由轮结束结算的口径）。
        let recovery_reason = match recovery {
            Some(RunRecovery::Abort(_)) => "aborted",
            Some(RunRecovery::Restart) => "restarted",
            None => "interrupted",
        };
        let opened: Vec<(u64, Option<u64>)> = self
            .flow
            .unsettled()
            .into_iter()
            .filter(|(_, kind)| *kind == UnsettledKind::ClaimAfterStep)
            .map(|(id, _)| {
                let entry_seq = self.flow.submissions.get(&id).and_then(|sub| sub.entry_seq);
                (id, entry_seq)
            })
            .collect();
        for (id, entry_seq) in opened {
            self.record(Event::Inbox(InboxEvent::Settled {
                id,
                outcome: SettleOutcome::Unanswered {
                    reason: recovery_reason.to_string(),
                },
                entry_seq,
            }))?;
        }
        Ok(())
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

    /// 构造一条用户入账事件（纯映射，便于与依赖其序号的关联事件组成同一批次）。
    fn user_event(input: &UserInput) -> Event {
        if input.images.is_empty() {
            Event::User(input.text.clone())
        } else {
            Event::UserParts {
                text: input.text.clone(),
                images: input.images.clone(),
            }
        }
    }

    /// 把一条已认领的内存派生步输入入账，返回该用户条目在账本中的序号。
    fn record_user_input(&mut self, input: UserInput) -> std::io::Result<u64> {
        self.record(Self::user_event(&input))
    }

    /// 入账一条步输入并关联其持久提交，返回 User 条目序号。
    ///
    /// 带 `flow_id`（外部 turn / steer 提交）时，把 User 事件与 `EntryLinked` 合并为
    /// 同一持久批次（一次 fsync，对齐 pi placed 即挂 entry 的单事务提交），消除崩在两次
    /// 追加之间、只留下没有 entry_seq 的 User 的窗口；内部派生 step 无提交 id，只写 User。
    fn record_claimed_input(&mut self, turn: u64, input: UserInput) -> std::io::Result<u64> {
        match input.flow_id {
            Some(id) => {
                let user_seq = self.ledger.next_seq();
                let seqs = self.record_batch(vec![
                    Self::user_event(&input),
                    Event::Inbox(InboxEvent::EntryLinked {
                        id,
                        entry_seq: user_seq,
                        turn: Some(turn),
                    }),
                ])?;
                debug_assert_eq!(seqs.first().copied(), Some(user_seq));
                Ok(user_seq)
            }
            None => self.record(Self::user_event(&input)),
        }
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
                let sub = self.flow.submissions.get(id)?;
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
        if self.flow.has_unopened_claim() {
            self.record(Event::Inbox(InboxEvent::ReturnClaimed))?;
        }
        self.settle_opened_claims(claimed_ids, &outcome)?;
        self.inbox.return_steps_front(internal_steps);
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
        // 无消息裸续步每个 turn 最多兑现一次，防止判官每步都要求继续而空转。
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
            let internal_steps = self.inbox.drain_steps();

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
            if self.flow.has_unopened_claim() {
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
                StepExit::Continue(info) => {
                    self.record_batch(vec![closed_checkpoint, Event::StepEnded { turn, step }])?;
                    max_tokens_seen |= info.reply.stop == Stop::MaxTokens;
                    // step 结束且还要继续：对应 pi prepareNextTurn，可注入上下文、
                    // 换模型 / 思考档 / 工具集；返回的 notes 先入账，再应用覆盖。
                    if let Some(update) = self.hooks.prepare_next_step(&info).await {
                        let HookUpdate {
                            system,
                            options,
                            model,
                            tools,
                            notes,
                        } = update;
                        for text in notes {
                            self.record(Event::InjectedContext { turn, text })?;
                        }
                        self.apply_update(system, options, model, tools);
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
        let (reply, usage) = loop {
            // 请求前最后时机：先按最新账本落主动压缩检查点。
            self.maybe_compact().await?;

            // 压缩可能是一次慢请求：它返回后若整轮已被取消，不再取插话 / 调模型。
            if self.cancel.is_cancelled() {
                return Ok(StepExit::End(self.aborted(String::new())));
            }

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
            for input in self.inbox.drain_steps() {
                self.record_user_input(input)?;
            }

            // 每次请求前钩子：可换系统提示 / 选项 / 模型 / 工具集。
            let req_info = RequestInfo { turn, step };
            if let Some(update) = self.hooks.prepare_request(&req_info).await {
                self.apply_update(update.system, update.options, update.model, update.tools);
            }

            // 工具集相对上次请求有增删时，先落变更声明，再投影，保证本次上下文可见。
            self.announce_tool_changes(turn, step)?;

            // 账本投影后、出站前的最后一道请求期变换（裁剪 / 过滤 / 临时注入）；
            // 产物只进本次请求，不回写账本（对齐 pi transformContext）。
            let mut messages = self.ledger.project_for_model();
            messages = self.hooks.transform_messages(messages, &self.cancel).await;

            let request = ModelRequest {
                system: self.system_prompt.clone(),
                messages,
                tools: self.tools.specs(),
                options: self.call_options.clone(),
            };

            match recovery::complete_with_retry(
                self.model.as_ref(),
                &request,
                self.context_window,
                turn,
                step,
                self.recovery.as_mut(),
                &mut self.ledger,
                self.sleeper.as_ref(),
                self.sink.as_mut(),
                self.loop_sink.as_mut(),
                &self.cancel,
            )
            .await
            {
                Ok(completion)
                    if !overflow_retried
                        && recovery::is_recoverable_length(
                            &completion.reply,
                            completion.usage.as_ref(),
                            self.desired_max_output,
                        ) =>
                {
                    // pi 只省略失败的 Assistant 上下文并压缩重试一次；这里同样尚未把它
                    // 写入正式 Assistant 事件。已经外发的易失增量无法撤回，见设计文档边界。
                    overflow_retried = true;
                    let checkpoint = self
                        .compactor
                        .compact_on_overflow(&self.ledger, &self.cancel)
                        .await;
                    if self.cancel.is_cancelled() {
                        return Ok(StepExit::End(self.aborted(String::new())));
                    }
                    if let Some((up_to_seq, summary)) = checkpoint {
                        self.record(Event::Compaction { up_to_seq, summary })?;
                        continue;
                    }
                    // 没有可用检查点时保留原 length 回复，不把它升级成上下文溢出失败。
                    break (completion.reply, completion.usage);
                }
                Ok(completion) => break (completion.reply, completion.usage),
                // 取消不是模型故障：记中止并退出，不写 TurnFailed。
                Err(error) if error.code == ErrorCode::Aborted => {
                    return Ok(StepExit::End(self.aborted(String::new())));
                }
                Err(error) if error.code == ErrorCode::ContextTooLong && !overflow_retried => {
                    overflow_retried = true;
                    let checkpoint = self
                        .compactor
                        .compact_on_overflow(&self.ledger, &self.cancel)
                        .await;
                    if self.cancel.is_cancelled() {
                        return Ok(StepExit::End(self.aborted(String::new())));
                    }
                    if let Some((up_to_seq, summary)) = checkpoint {
                        self.record(Event::Compaction { up_to_seq, summary })?;
                        continue;
                    }
                    // 压缩器不支持 / 无法再压：按普通失败结束，不无限重试。
                    return Ok(StepExit::End(RunOutcome::Failed {
                        code: error.code,
                        message: error.message,
                    }));
                }
                Err(error) => {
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
        let assistant_seq = self.ledger.next_seq();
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

        // 同一 Assistant 批次的 call_id 是 ToolStarted / ToolResult 与恢复状态的唯一配对键。
        // 空或纯空白 id 无法形成有意义的调用身份；重复时无法判断结果属于哪一次调用。两种情况都
        // 整批不执行，保留 Assistant 作为故障证据，但不挑选调用盲目运行或伪造结果。
        let mut call_ids = HashSet::new();
        for call in &reply.calls {
            if call.id.trim().is_empty() {
                return Ok(StepExit::End(RunOutcome::Failed {
                    code: ErrorCode::Server,
                    message: "模型返回了空的工具调用 call_id（空字符串或纯空白），已拒绝执行该批次"
                        .to_string(),
                }));
            }
            if !call_ids.insert(call.id.as_str()) {
                return Ok(StepExit::End(RunOutcome::Failed {
                    code: ErrorCode::Server,
                    message: "模型在同一步返回重复的工具调用 call_id，已拒绝执行该批次".to_string(),
                }));
            }
        }

        // 模型没有调工具：默认停；判官可注入下一步内容，或要求一次性裸续步。
        if reply.calls.is_empty() {
            let decision = self.decider.decide(&reply);

            if !decision.inject_steps.is_empty() {
                for text in decision.inject_steps {
                    self.inbox.push_step(text);
                }
                return Ok(StepExit::Continue(StepInfo {
                    turn,
                    step,
                    reply,
                    tool_results: Vec::new(),
                }));
            }

            if decision.continue_once && !*bare_continue_used {
                *bare_continue_used = true;
                return Ok(StepExit::Continue(StepInfo {
                    turn,
                    step,
                    reply,
                    tool_results: Vec::new(),
                }));
            }

            if reply.stop == Stop::MaxTokens {
                return Ok(StepExit::End(RunOutcome::MaxTokens));
            }
            return Ok(StepExit::End(RunOutcome::Completed));
        }

        // 有工具调用：按执行模式闭合批次，并聚合终止标记、附加上下文与 step 事实。
        let truncated = reply.stop == Stop::MaxTokens;
        let mut all_terminate = true;
        let mut contexts = Vec::new();
        let mut tool_results: Vec<(String, bool, String)> = Vec::new();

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
                        Err(output) => output,
                        Ok(()) => {
                            self.record(Event::ToolStarted {
                                call_id: call.id.clone(),
                            })?;
                            let ran = self.run_tool_threaded(turn, step, call).await;
                            self.hook.after(call, ran)
                        }
                    };
                    self.close_tool(
                        &call.id,
                        &call.name,
                        &output,
                        &mut all_terminate,
                        &mut contexts,
                        &mut tool_results,
                    )?;
                }
            }
            ToolExecutionMode::Parallel => {
                // 准备串行（取消 / 未知 / before 钩子），通过的调用并发执行，
                // 最终结果仍按模型给出的原始顺序落账与回灌（对齐 pi）。
                let mut prepared: Vec<(ToolCall, Option<ToolOutput>)> = Vec::new();
                for call in &reply.calls {
                    match self.prepare_call(call, truncated) {
                        Err(output) => prepared.push((call.clone(), Some(output))),
                        Ok(()) => {
                            self.record(Event::ToolStarted {
                                call_id: call.id.clone(),
                            })?;
                            prepared.push((call.clone(), None));
                        }
                    }
                }

                let runnable: Vec<ToolCall> = prepared
                    .iter()
                    .filter(|(_, immediate)| immediate.is_none())
                    .map(|(call, _)| call.clone())
                    .collect();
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
                            self.hook.after(&call, raw)
                        }
                    };
                    self.close_tool(
                        &call.id,
                        &call.name,
                        &output,
                        &mut all_terminate,
                        &mut contexts,
                        &mut tool_results,
                    )?;
                }
            }
        }

        // 工具附加上下文进入下一步插队，下一个步边界入账。
        for context in contexts {
            self.inbox.push_step(context);
        }

        // 批次执行期间收到取消：剩余调用已补闭合结果，不再发起下一次模型请求。
        if self.cancel.is_cancelled() {
            return Ok(StepExit::End(
                self.aborted(reply.text.clone().unwrap_or_default()),
            ));
        }

        let info = StepInfo {
            turn,
            step,
            reply,
            tool_results,
        };

        // 宿主在工具批次后的统一裁决（对应 pi finishTurn 的 end / 注入）。
        if let Some(decision) = self.hooks.after_tool_batch(&info).await {
            // 显式结束优先：工具结果已落账，但不再回灌模型。
            if decision.end_turn {
                let outcome = if info.reply.stop == Stop::MaxTokens {
                    RunOutcome::MaxTokens
                } else {
                    RunOutcome::Completed
                };
                return Ok(StepExit::End(outcome));
            }
            if !decision.inject_steps.is_empty() {
                for text in decision.inject_steps {
                    self.inbox.push_step(text);
                }
                return Ok(StepExit::Continue(info));
            }
        }

        // 对齐 pi：一批调用全部要求 terminate 才结束本轮；否则结果回灌，进入下一步。
        if all_terminate {
            let outcome = if info.reply.stop == Stop::MaxTokens {
                RunOutcome::MaxTokens
            } else {
                RunOutcome::Completed
            };
            return Ok(StepExit::End(outcome));
        }

        Ok(StepExit::Continue(info))
    }

    /// 单个调用执行前的统一闸门：截断残参、已取消、未知工具、before 钩子。
    /// 返回 `Err(output)` 表示不真正启动（不写 `ToolStarted`）。
    fn prepare_call(&mut self, call: &ToolCall, truncated: bool) -> Result<(), ToolOutput> {
        if truncated {
            return Err(ToolOutput::error(
                "输出被长度截断，参数不完整，该调用未执行",
            ));
        }
        if self.cancel.is_cancelled() {
            return Err(ToolOutput::error("操作已取消，该工具调用未执行"));
        }
        if !self.tools.has(&call.name) {
            return Err(ToolOutput::error(format!("未知工具：{}", call.name)));
        }
        self.hook.before(call)?;
        Ok(())
    }

    /// 落一条工具结果并聚合终止标记、附加上下文与 step 事实。
    fn close_tool(
        &mut self,
        call_id: &str,
        tool_name: &str,
        output: &ToolOutput,
        all_terminate: &mut bool,
        contexts: &mut Vec<String>,
        tool_results: &mut Vec<(String, bool, String)>,
    ) -> std::io::Result<()> {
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
        let content = bound_tool_output(&output.content, limits);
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
        progress_tx: mpsc::UnboundedSender<ProgressMsg>,
    ) -> oneshot::Receiver<ToolOutput> {
        let (result_tx, result_rx) = oneshot::channel();
        std::thread::spawn(move || {
            let Some(tool) = tools.get(&call.name) else {
                let _ = result_tx.send(ToolOutput::error(format!(
                    "工具 {} 在执行前已被移除",
                    call.name
                )));
                return;
            };
            let pid = call.id.clone();
            let pname = call.name.clone();
            let ctx = ToolCtx::new(
                call.id.clone(),
                cancel,
                Arc::new(move |text: &str| {
                    let _ = progress_tx.send(ProgressMsg {
                        call_id: pid.clone(),
                        name: pname.clone(),
                        text: text.to_string(),
                    });
                }),
            );
            let output = runner.execute(tool, &call, &ctx);
            let _ = result_tx.send(output);
        });
        result_rx
    }

    fn emit_tool_progress(&mut self, turn: u64, step: u64, progress: ProgressMsg) {
        self.loop_sink.on_loop_event(&LoopEvent::ToolProgress {
            turn,
            step,
            call_id: progress.call_id,
            name: progress.name,
            text: progress.text,
        });
    }

    /// 在独立工作线程执行一个已放行的调用；等待时让出执行器，不阻塞宿主连接。
    async fn run_tool_threaded(&mut self, turn: u64, step: u64, call: &ToolCall) -> ToolOutput {
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<ProgressMsg>();
        let mut result_rx = Self::spawn_tool(
            self.tools.clone(),
            self.runner.clone(),
            self.cancel.clone(),
            call.clone(),
            progress_tx,
        );

        let output = loop {
            tokio::select! {
                Some(progress) = progress_rx.recv() => {
                    self.emit_tool_progress(turn, step, progress);
                }
                result = &mut result_rx => {
                    break result.unwrap_or_else(|_| {
                        ToolOutput::error(format!("工具 {} 执行线程异常", call.name))
                    });
                }
            }
        };
        // result 与 progress 是两个通道；等工作线程退出并关闭唯一发送端，确保末尾进度不丢。
        while let Some(progress) = progress_rx.recv().await {
            self.emit_tool_progress(turn, step, progress);
        }
        output
    }

    /// 并发执行一批已放行的调用；进度实时外发，结果按 `calls` 原序返回。
    async fn run_tools_parallel(
        &mut self,
        turn: u64,
        step: u64,
        calls: &[ToolCall],
    ) -> Vec<ToolOutput> {
        let (progress_tx, mut progress_rx) = mpsc::unbounded_channel::<ProgressMsg>();
        let mut pending = FuturesUnordered::new();
        for (index, call) in calls.iter().enumerate() {
            let result_rx = Self::spawn_tool(
                self.tools.clone(),
                self.runner.clone(),
                self.cancel.clone(),
                call.clone(),
                progress_tx.clone(),
            );
            pending.push(async move { (index, result_rx.await) });
        }
        drop(progress_tx);

        let mut outputs: Vec<Option<ToolOutput>> = (0..calls.len()).map(|_| None).collect();
        let mut remaining = calls.len();
        while remaining > 0 {
            tokio::select! {
                Some(progress) = progress_rx.recv() => {
                    self.emit_tool_progress(turn, step, progress);
                }
                Some((index, result)) = pending.next() => {
                    let output = result.unwrap_or_else(|_| {
                        ToolOutput::error(format!("工具 {} 执行线程异常", calls[index].name))
                    });
                    outputs[index] = Some(output);
                    remaining -= 1;
                }
                else => break,
            }
        }
        while let Some(progress) = progress_rx.recv().await {
            self.emit_tool_progress(turn, step, progress);
        }

        outputs
            .into_iter()
            .enumerate()
            .map(|(index, output)| {
                output.unwrap_or_else(|| {
                    ToolOutput::error(format!("工具 {} 未返回执行结果", calls[index].name))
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

    /// 按压缩策略落一个检查点；策略自身需保证已压缩过的区间不重复落。
    async fn maybe_compact(&mut self) -> std::io::Result<()> {
        let tool_specs = self.tools.specs();
        let fixed_context_tokens = crate::compaction::estimate_fixed_context_tokens(
            self.system_prompt.as_deref(),
            &tool_specs,
        );
        let checkpoint = self
            .compactor
            .maybe_compact(&self.ledger, fixed_context_tokens, &self.cancel)
            .await;
        if let Some((up_to_seq, summary)) = checkpoint {
            self.record(Event::Compaction { up_to_seq, summary })?;
        }
        Ok(())
    }

    /// 崩溃 / 重启恢复：重放账本，给每个没有结果的工具调用补闭合错误结果，
    /// 给打开轮中未结束的步补 `StepEnded`，并给没有结束事件的打开轮补
    /// `Interrupted`。幂等。
    pub fn recover_open_calls(&mut self) -> std::io::Result<()> {
        self.recover_open_calls_with_recovery(None)
    }

    /// 按持久 RunState 闭合崩溃残留轮：普通 abort、重启遗弃与无标记崩溃三者不同口径。
    fn recover_open_calls_with_recovery(
        &mut self,
        recovery: Option<RunRecovery>,
    ) -> std::io::Result<()> {
        // 首次冷恢复写事件前先验证并重建收件箱投影。否则非法控制事件可能在补出
        // StepEnded / TurnEnded 之后才暴露，旧实现还会在 restore_inbox_once 中 panic。
        // 这里只 fold，不做退回 / 结算；补偿顺序仍是工具与打开轮先闭合。
        if !self.inbox_restored {
            self.flow = self.ledger.inbox_flow().map_err(|error| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("收件箱控制事件重放失败，账本状态不一致：{error}"),
                )
            })?;
        }

        let mut order = Vec::new();
        let mut started = HashSet::new();
        let mut answered = HashSet::new();
        let mut open_turn: Option<u64> = None;
        let mut open_step: Option<(u64, u64)> = None;
        let mut max_turn = 0u64;

        for record in self.ledger.records() {
            match &record.event {
                // 流出中断的残片调用从未派发，不补闭合结果；
                // 只有进入工具批次或已开始执行的调用才需要恢复。
                Event::Assistant { calls, stop, .. } if *stop != Stop::Aborted => {
                    for call in calls {
                        if !order.contains(&call.id) {
                            order.push(call.id.clone());
                        }
                    }
                }
                Event::ToolStarted { call_id } if order.contains(call_id) => {
                    started.insert(call_id.clone());
                }
                Event::ToolResult { call_id, .. } if order.contains(call_id) => {
                    answered.insert(call_id.clone());
                }
                Event::TurnStarted { turn } => {
                    max_turn = max_turn.max(*turn);
                    open_turn = Some(*turn);
                    open_step = None;
                    order.clear();
                    started.clear();
                    answered.clear();
                }
                Event::StepStarted { turn, step } if open_turn == Some(*turn) => {
                    open_step = Some((*turn, *step));
                }
                Event::StepEnded { turn, step } if open_step == Some((*turn, *step)) => {
                    open_step = None;
                    // 已闭合 step 的调用不再参与尾部恢复；否则跨 step 复用的
                    // call_id 会让 answered 集合误吞当前未闭合调用。
                    order.clear();
                    started.clear();
                    answered.clear();
                }
                Event::TurnEnded { turn, .. } => {
                    max_turn = max_turn.max(*turn);
                    open_turn = None;
                    open_step = None;
                    order.clear();
                    started.clear();
                    answered.clear();
                }
                _ => {}
            }
        }

        // turn 是同一会话日志内的序号，进程重开后不能从 0 重新编号，否则新轮会与
        // 历史 TurnStarted/TurnEnded 撞号、让按 (turn,step) 的批次投影与恢复配对歧义。
        // 续到账本已知最大值；重复恢复取 max 不回退，保持幂等。对齐 DSH 创建/恢复
        // agent 时以 turnBoundaryOf(session).lastTurn 作为起始 turn
        // （packages/core/agent-loop/src/index.ts:337，新轮 phase.turn+1 见 agent.ts:322，
        // 参考源码 HEAD d87fa15）。
        if max_turn > self.turn_no {
            self.turn_no = max_turn;
        }

        for call_id in order {
            if answered.contains(&call_id) {
                continue;
            }
            let (code, message) = if started.contains(&call_id) {
                (
                    "TOOL_OUTCOME_UNKNOWN",
                    "工具可能已执行，但结果在中断中丢失；不自动重放，交由模型或用户确认",
                )
            } else {
                ("TOOL_NOT_STARTED", "工具未启动即中断，可安全重试")
            };
            self.record(Event::ToolResult {
                call_id,
                is_error: true,
                content: format!("[{code}] {message}"),
            })?;
        }

        // 工具结果先闭合，再补步边界，最后结束崩溃时仍打开的轮次。顺序对齐 DSH
        // step/end 的 finally 先于 turn/end 的外层 finally（agent.ts:373-375,407-410，
        // 参考源码 HEAD d87fa15）。
        if let Some((turn, step)) = open_step {
            self.record(Event::StepEnded { turn, step })?;
        }
        if let Some(turn) = open_turn {
            let reason = match recovery {
                Some(RunRecovery::Abort(source)) => TurnEnd::Aborted { source },
                Some(RunRecovery::Restart) => TurnEnd::Restarted,
                None => TurnEnd::Interrupted,
            };
            self.record(Event::TurnEnded { turn, reason })?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DoneReason, ModelError, ModelEvent, ModelStream, NoSleep};
    use futures_util::stream::StreamExt;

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

    struct OneReply;

    impl Model for OneReply {
        fn stream<'a>(
            &'a self,
            _request: &'a ModelRequest,
            _cancel: &'a CancelToken,
        ) -> Result<ModelStream<'a>, ModelError> {
            Ok(futures_util::stream::iter(vec![
                ModelEvent::TextStart { index: 0 },
                ModelEvent::TextDelta {
                    index: 0,
                    delta: "已完成".into(),
                },
                ModelEvent::TextEnd {
                    index: 0,
                    content: "已完成".into(),
                },
                ModelEvent::Done {
                    reason: DoneReason::Stop,
                    usage: None,
                    replay: vec![],
                },
            ])
            .boxed_local())
        }
    }

    fn temp_sqlite_db(tag: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("fasthi_{tag}_{}_{nanos}.db", std::process::id()))
    }

    #[test]
    fn mainline_a1_a3_sqlite_transaction_rolls_back_all_agent_objects() {
        let path = temp_sqlite_db("rollback");
        let mut agent = Agent::new(Box::new(UnusedModel))
            .sqlite_journal(&path, "rollback-run")
            .unwrap();
        let store = agent.durable_store.as_mut().unwrap();
        store.inject_agent_submission_failure().unwrap();

        let error = agent
            .enqueue(Turn::new("不会提交").request_id("rollback-1"))
            .expect_err("触发器失败必须让整笔 Agent 事务失败");
        assert!(error
            .to_string()
            .contains("injected agent submission failure"));
        assert!(agent.ledger.records().is_empty());
        assert!(agent.flow.submissions.is_empty());
        assert!(agent.flow.turn.is_empty());

        let store = agent.durable_store.as_mut().unwrap();
        assert_eq!(store.agent_table_count("entries").unwrap(), 0);
        assert_eq!(store.agent_table_count("submissions").unwrap(), 0);
        assert_eq!(store.agent_table_count("queue").unwrap(), 0);
        store.clear_agent_failure_injection().unwrap();

        let id = agent
            .enqueue(Turn::new("重试提交").request_id("rollback-2"))
            .unwrap();
        assert_eq!(id, 0);
        let store = agent.durable_store.as_ref().unwrap();
        assert_eq!(store.agent_table_count("entries").unwrap(), 1);
        assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
        assert_eq!(store.agent_table_count("queue").unwrap(), 1);
        assert!(store.agent_table_count("meta").unwrap() >= 4);
    }

    #[tokio::test]
    async fn mainline_a1_a3_sqlite_agent_reopens_completed_inbox() {
        let path = temp_sqlite_db("reopen");
        let record_count;
        let request_id;
        {
            let mut agent = Agent::new(Box::new(OneReply))
                .sleeper(Box::new(NoSleep))
                .sqlite_journal(&path, "run-1")
                .unwrap();
            assert_eq!(agent.run("持久化一轮").await, RunOutcome::Completed);
            record_count = agent.ledger.records().len();
            assert!(record_count >= 8);
            assert!(agent.flow.turn.is_empty());
            assert_eq!(agent.flow.submissions.len(), 1);
            request_id = agent
                .flow
                .submissions
                .values()
                .next()
                .unwrap()
                .request_id
                .clone();
        }

        let mut reopened = Agent::new(Box::new(UnusedModel))
            .sleeper(Box::new(NoSleep))
            .sqlite_journal(&path, "run-2")
            .unwrap();
        assert_eq!(reopened.ledger.records().len(), record_count);
        assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
        assert!(reopened.flow.turn.is_empty());
        let submission = reopened
            .flow
            .submissions
            .values()
            .next()
            .expect("重开后保留提交")
            .clone();
        assert_eq!(
            submission.status,
            crate::inbox_flow::FlowStatus::Settled(SettleOutcome::Answered)
        );
        let repeated = reopened
            .enqueue(Turn::new("同键重试").request_id(request_id))
            .unwrap();
        assert_eq!(repeated, submission.id);
        assert_eq!(reopened.ledger.records().len(), record_count);

        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(
            store.agent_table_count("entries").unwrap(),
            record_count as u64
        );
        assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
        assert_eq!(store.agent_table_count("queue").unwrap(), 0);
        assert!(store.agent_table_count("meta").unwrap() >= 4);
    }

    #[tokio::test]
    async fn mainline_a4_derived_step_checkpoint_commits_with_inbox_relations_and_meta() {
        let path = temp_sqlite_db("a4-checkpoint");
        let record_count;
        {
            let mut agent = Agent::new(Box::new(OneReply))
                .sleeper(Box::new(NoSleep))
                .sqlite_journal(&path, "a4-run-1")
                .unwrap();
            agent
                .enqueue(Turn::new("检查点一轮").request_id("a4-1"))
                .unwrap();
            assert_eq!(agent.run_pending().await, RunOutcome::Completed);
            record_count = agent.ledger.records().len();
            assert_eq!(
                agent.ledger.last_step_checkpoint(),
                Some(StepCheckpoint {
                    turn: 1,
                    step: 1,
                    phase: StepCheckpointPhase::Closed,
                })
            );
            assert_eq!(agent.flow.turn.len(), 0);
            assert_eq!(agent.flow.submissions.len(), 1);
            let store = agent.durable_store.as_ref().unwrap();
            assert_eq!(
                store.agent_table_count("entries").unwrap(),
                record_count as u64
            );
            assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
            assert_eq!(store.agent_table_count("queue").unwrap(), 0);
            let run = store.agent_run_state().unwrap();
            assert_eq!(run.turn, 1);
            assert_eq!(run.step, 1);
            assert_eq!(run.phase, crate::store::Phase::Idle);
        }

        let mut reopened = Agent::new(Box::new(UnusedModel))
            .sleeper(Box::new(NoSleep))
            .sqlite_journal(&path, "a4-run-2")
            .unwrap();
        assert_eq!(
            reopened.ledger.last_step_checkpoint(),
            Some(StepCheckpoint {
                turn: 1,
                step: 1,
                phase: StepCheckpointPhase::Closed,
            })
        );
        assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
        assert_eq!(reopened.ledger.records().len(), record_count);
        assert_eq!(reopened.flow.turn.len(), 0);
        assert_eq!(reopened.flow.submissions.len(), 1);
        let store = SqliteStore::open(&path).unwrap();
        assert_eq!(
            store.agent_table_count("entries").unwrap(),
            record_count as u64
        );
        assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
        assert_eq!(store.agent_table_count("queue").unwrap(), 0);
        let run = store.agent_run_state().unwrap();
        assert_eq!(run.turn, 1);
        assert_eq!(run.step, 1);
        assert_eq!(run.phase, crate::store::Phase::Idle);
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn mainline_a4_derived_submission_failure_rolls_back_checkpoint_and_entries() {
        let path = temp_sqlite_db("a4-submission-rollback");
        let baseline_entries;
        {
            let mut agent = Agent::new(Box::new(OneReply))
                .sleeper(Box::new(NoSleep))
                .sqlite_journal(&path, "a4-submission-failed")
                .unwrap();
            agent
                .enqueue(Turn::new("失败后重试").request_id("a4-s1"))
                .unwrap();
            baseline_entries = agent.ledger.records().len();
            let store = agent.durable_store.as_mut().unwrap();
            assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
            assert_eq!(store.agent_table_count("queue").unwrap(), 1);
            store.inject_agent_submission_failure().unwrap();

            assert!(matches!(
                agent.run_pending().await,
                RunOutcome::Failed {
                    code: ErrorCode::Server,
                    ..
                }
            ));
            assert!(agent.ledger.last_step_checkpoint().is_none());
            assert_eq!(agent.ledger.records().len(), baseline_entries);
            assert_eq!(agent.flow.submissions.len(), 1);
            assert_eq!(agent.flow.turn.len(), 1);
            let store = agent.durable_store.as_ref().unwrap();
            assert_eq!(
                store.agent_table_count("entries").unwrap(),
                baseline_entries as u64
            );
            assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
            assert_eq!(store.agent_table_count("queue").unwrap(), 1);
            assert_eq!(
                store.agent_run_state().unwrap().phase,
                crate::store::Phase::Idle
            );
            agent
                .durable_store
                .as_mut()
                .unwrap()
                .clear_agent_failure_injection()
                .unwrap();
        }

        let mut reopened = Agent::new(Box::new(OneReply))
            .sleeper(Box::new(NoSleep))
            .sqlite_journal(&path, "a4-submission-retry")
            .unwrap();
        assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
        assert_eq!(
            reopened
                .ledger
                .last_step_checkpoint()
                .map(|point| point.phase),
            Some(StepCheckpointPhase::Closed)
        );
        assert_eq!(reopened.flow.turn.len(), 0);
        assert_eq!(reopened.flow.submissions.len(), 1);
        let store = reopened.durable_store.as_ref().unwrap();
        assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
        assert_eq!(store.agent_table_count("queue").unwrap(), 0);
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn mainline_a4_derived_meta_failure_rolls_back_checkpoint_and_relations() {
        let path = temp_sqlite_db("a4-meta-rollback");
        let baseline_entries;
        {
            let mut agent = Agent::new(Box::new(OneReply))
                .sleeper(Box::new(NoSleep))
                .sqlite_journal(&path, "a4-meta-failed")
                .unwrap();
            agent
                .enqueue(Turn::new("meta 失败后重试").request_id("a4-m1"))
                .unwrap();
            baseline_entries = agent.ledger.records().len();
            agent
                .durable_store
                .as_mut()
                .unwrap()
                .inject_agent_meta_failure()
                .unwrap();

            assert!(matches!(
                agent.run_pending().await,
                RunOutcome::Failed {
                    code: ErrorCode::Server,
                    ..
                }
            ));
            assert!(agent.ledger.last_step_checkpoint().is_none());
            assert_eq!(agent.ledger.records().len(), baseline_entries);
            assert_eq!(agent.flow.turn.len(), 1);
            let store = agent.durable_store.as_ref().unwrap();
            assert_eq!(
                store.agent_table_count("entries").unwrap(),
                baseline_entries as u64
            );
            assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
            assert_eq!(store.agent_table_count("queue").unwrap(), 1);
            assert_eq!(
                store.agent_run_state().unwrap().phase,
                crate::store::Phase::Idle
            );
            agent
                .durable_store
                .as_mut()
                .unwrap()
                .clear_agent_failure_injection()
                .unwrap();
        }

        let mut reopened = Agent::new(Box::new(OneReply))
            .sleeper(Box::new(NoSleep))
            .sqlite_journal(&path, "a4-meta-retry")
            .unwrap();
        assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
        assert_eq!(
            reopened.ledger.last_step_checkpoint(),
            Some(StepCheckpoint {
                turn: 1,
                step: 1,
                phase: StepCheckpointPhase::Closed,
            })
        );
        let store = reopened.durable_store.as_ref().unwrap();
        assert_eq!(store.agent_table_count("submissions").unwrap(), 1);
        assert_eq!(store.agent_table_count("queue").unwrap(), 0);
        assert_eq!(
            store.agent_run_state().unwrap().phase,
            crate::store::Phase::Idle
        );
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn ledger_write_failure_ends_run_and_poisons_later_appends() {
        let mut agent = Agent::new(Box::new(UnusedModel));
        let submission_id = agent
            .enqueue(Turn::new("已持久入队").request_id("durable-before-failure"))
            .unwrap();
        agent.ledger.fail_next_append_for_test();

        let outcome = agent.run_pending().await;
        match outcome {
            RunOutcome::Failed { code, message } => {
                assert_eq!(code, ErrorCode::Server);
                assert!(message.contains("账本持久化失败"), "{message}");
            }
            other => panic!("认领写盘失败应结束本次驱动，实际为 {other:?}"),
        }
        assert_eq!(
            agent.ledger.records().len(),
            1,
            "只有失败前的 Submitted 可发布"
        );
        assert_eq!(
            agent.flow.turn,
            vec![submission_id],
            "认领失败后仍保持 Queued"
        );
        assert!(
            matches!(
                agent.flow.submissions[&submission_id].status,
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
