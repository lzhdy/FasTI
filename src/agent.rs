//! 核心 agent loop：账本 + 两队列 + turn/step 双层循环。
//!
//! 一个任务轮（turn）处理一条认领的输入；轮内模型每开口一次是一个步（step），
//! 调工具、收结果、再开口，直到没有工具调用、没有插队、判官也不要求继续。
//! 本模块只做循环编排；持久事务、调度、工具隔离与真流式分别在外层（002/004/005/006）。

use std::collections::HashSet;

use crate::inbox::Inbox;
use crate::ledger::{Event, Ledger};
use crate::ports::{
    Admission, AllowAll, CancelToken, Compactor, Decider, DefaultDecider, Model, NoCompaction,
    NoHook, Registry, Sleeper, StdSleeper, ToolHook,
};
use crate::recovery::{self, BoundedRetry, RecoveryPolicy, RetryConfig};
use crate::types::{CancelSource, ErrorCode, ModelRequest, Stop, ToolCall, ToolOutput, TurnEnd};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunOutcome {
    Completed,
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

pub struct Agent {
    pub ledger: Ledger,
    pub inbox: Inbox,
    model: Box<dyn Model>,
    tools: Registry,
    compactor: Box<dyn Compactor>,
    sleeper: Box<dyn Sleeper>,
    decider: Box<dyn Decider>,
    recovery: Box<dyn RecoveryPolicy>,
    hook: Box<dyn ToolHook>,
    admission: Box<dyn Admission>,
    cancel: CancelToken,
    /// 随每次请求下发的系统提示；由外层装配，内核不把它写进对话账本。
    system_prompt: Option<String>,
    /// 每个 turn 首次入账一次的运行时上下文（时间 / 目录 / 环境）。
    runtime_context: Option<String>,
    /// 本次进程内已开启的轮序号；跨重启的全局 id / RunState 归持久层（004）。
    turn_no: u64,
}

impl Agent {
    pub fn new(model: Box<dyn Model>) -> Self {
        Self {
            ledger: Ledger::default(),
            inbox: Inbox::default(),
            model,
            tools: Registry::new(),
            compactor: Box::new(NoCompaction),
            sleeper: Box::new(StdSleeper),
            decider: Box::new(DefaultDecider),
            recovery: Box::new(BoundedRetry::default()),
            hook: Box::new(NoHook),
            admission: Box::new(AllowAll),
            cancel: CancelToken::default(),
            system_prompt: None,
            runtime_context: None,
            turn_no: 0,
        }
    }

    pub fn tool(mut self, tool: Box<dyn crate::ports::Tool>) -> Self {
        self.tools.register(tool);
        self
    }

    pub fn compactor(mut self, c: Box<dyn Compactor>) -> Self {
        self.compactor = c;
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

    /// 设置每个 turn 首次入账一次的运行时上下文。
    pub fn runtime_context(mut self, text: impl Into<String>) -> Self {
        self.runtime_context = Some(text.into());
        self
    }

    /// 注入外部取消句柄（父任务 / 宿主销毁等外层来源）；不注入则内核自建。
    pub fn cancel_token(mut self, token: CancelToken) -> Self {
        self.cancel = token;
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

    /// 放入一条新的用户任务并把队列跑完。失败 / 中止时停下，未处理的后续任务留在队列。
    pub fn run(&mut self, text: impl Into<String>) -> RunOutcome {
        self.recover_open_calls();
        self.inbox.push_turn(text);

        let mut outcome = RunOutcome::Completed;
        loop {
            if self.cancel.is_cancelled() {
                outcome = self.aborted(String::new());
                break;
            }
            let Some(text) = self.inbox.pop_turn() else {
                break;
            };

            // 先开轮，再在第一步把认领消息入账；无论怎么退出都配对 TurnEnded。
            self.turn_no += 1;
            let turn = self.turn_no;
            self.ledger.append(Event::TurnStarted { turn });

            outcome = self.run_turn(turn, text);

            self.ledger.append(Event::TurnEnded {
                turn,
                reason: TurnEnd::from(&outcome),
            });

            // 失败到顶 / 中止即停，不自动重放同一条用户消息；后续任务仍留在队列。
            if !matches!(outcome, RunOutcome::Completed) {
                break;
            }
        }
        outcome
    }

    /// 取得可跨线程触发的取消句柄；在步边界、重试前和退避等待中生效。
    pub fn cancellation(&self) -> CancelToken {
        self.cancel.clone()
    }

    /// 构造一个带当前取消来源的中止结果。
    fn aborted(&self, partial: String) -> RunOutcome {
        RunOutcome::Aborted {
            source: self.cancel.source().unwrap_or(CancelSource::User),
            partial,
        }
    }

    /// 把已认领但未入账的一批输入退回队列，并返回给定的轮结果。
    fn return_claimed(
        &mut self,
        turn_text: Option<String>,
        step_texts: Vec<String>,
        outcome: RunOutcome,
    ) -> RunOutcome {
        if let Some(text) = turn_text {
            self.inbox.return_turn_front(text);
        }
        self.inbox.return_steps_front(step_texts);
        outcome
    }

    fn run_turn(&mut self, turn: u64, first_user: String) -> RunOutcome {
        let mut step = 0u64;
        let mut first_user = Some(first_user);
        // 无消息裸续步每个 turn 最多兑现一次，防止判官每步都要求继续而空转。
        let mut bare_continue_used = false;

        loop {
            // 认领：先取空插队消息，第一步再带上本 turn 的输入。
            let turn_text = first_user.take();
            let step_texts = self.inbox.drain_steps();

            // 认领后、开步前是“可退回窗口”：取消或准入拒绝都不写 User、不开 Step。
            if self.cancel.is_cancelled() {
                let outcome = self.aborted(String::new());
                return self.return_claimed(turn_text, step_texts, outcome);
            }
            let admission_inputs: Vec<String> = turn_text
                .iter()
                .cloned()
                .chain(step_texts.iter().cloned())
                .collect();
            if let Err(reason) = self.admission.check(&admission_inputs) {
                let outcome = RunOutcome::Blocked { reason };
                return self.return_claimed(turn_text, step_texts, outcome);
            }
            if self.cancel.is_cancelled() {
                let outcome = self.aborted(String::new());
                return self.return_claimed(turn_text, step_texts, outcome);
            }

            // 通过准入、确认这一步要真正执行，才开步并把认领消息入账。
            step += 1;
            self.ledger.append(Event::StepStarted { turn, step });
            let done = self.run_step(turn, turn_text, step_texts, &mut bare_continue_used);
            self.ledger.append(Event::StepEnded { turn, step });

            if let Some(outcome) = done {
                return outcome;
            }
        }
    }

    /// 执行一个已准入的步：输入入账、装配请求、调用模型、闭合本次工具批次。
    /// 返回 `None` 表示工具结果 / 注入消息已就绪，应进入下一步；
    /// 返回 `Some` 表示本轮以此结果结束。
    fn run_step(
        &mut self,
        turn: u64,
        turn_text: Option<String>,
        step_texts: Vec<String>,
        bare_continue_used: &mut bool,
    ) -> Option<RunOutcome> {
        // 认领的消息只在入账后进入事实源；模型重试发生在调用内部，不会重入这里重复写。
        // 每个 turn 的第一步先落一次运行时上下文（时间 / 目录 / 环境），再落用户消息。
        if let Some(text) = turn_text {
            if let Some(context) = self.runtime_context.clone() {
                self.ledger.append(Event::RuntimeContext {
                    turn,
                    text: context,
                });
            }
            self.ledger.append(Event::User(text));
        }
        for text in step_texts {
            self.ledger.append(Event::User(text));
        }

        // 模型调用：常规瞬时错误走有界退避；上下文超长先反应式压缩，再用更小上下文重试一次。
        let mut overflow_retried = false;
        let reply = loop {
            // 请求前最后时机：先按最新账本落主动压缩检查点，再投影上下文 + 工具清单。
            self.maybe_compact();
            let request = ModelRequest {
                system: self.system_prompt.clone(),
                messages: self.ledger.project(),
                tools: self.tools.specs(),
            };

            match recovery::complete_with_retry(
                self.model.as_ref(),
                &request,
                self.recovery.as_mut(),
                &mut self.ledger,
                self.sleeper.as_ref(),
                &self.cancel,
            ) {
                Ok(reply) => break reply,
                // 取消不是模型故障：记中止并退出，不写 TurnFailed。
                Err(error) if error.code == ErrorCode::Aborted => {
                    return Some(self.aborted(String::new()));
                }
                Err(error) if error.code == ErrorCode::ContextTooLong && !overflow_retried => {
                    overflow_retried = true;
                    let checkpoint = self.compactor.compact_on_overflow(&self.ledger);
                    if let Some((up_to_seq, summary)) = checkpoint {
                        self.ledger.append(Event::Compaction { up_to_seq, summary });
                        continue;
                    }
                    // 压缩器不支持 / 无法再压：按普通失败结束，不无限重试。
                    return Some(RunOutcome::Failed {
                        code: error.code,
                        message: error.message,
                    });
                }
                Err(error) => {
                    // 请求错不伪装成工具结果：到顶 / 不可重试即结束本轮；
                    // 失败原因由 run 统一落成 TurnEnded::Failed。
                    return Some(RunOutcome::Failed {
                        code: error.code,
                        message: error.message,
                    });
                }
            }
        };

        // 模型这一次开口先完整落账（含中止半截）；投影层负责规整残片调用。
        self.ledger.append(Event::Assistant {
            text: reply.text.clone(),
            calls: reply.calls.clone(),
            stop: reply.stop,
        });

        // 流出阶段被中止：不执行工具，直接结束本轮。
        if reply.stop == Stop::Aborted {
            return Some(self.aborted(reply.text.clone().unwrap_or_default()));
        }

        // 模型没有调工具：默认停；判官可注入下一步内容，或要求一次性裸续步。
        if reply.calls.is_empty() {
            let decision = self.decider.decide(&reply);

            if !decision.inject_steps.is_empty() {
                for text in decision.inject_steps {
                    self.inbox.push_step(text);
                }
                return None;
            }

            if decision.continue_once && !*bare_continue_used {
                *bare_continue_used = true;
                return None;
            }

            return Some(RunOutcome::Completed);
        }

        // 有工具调用：逐个闭合，并聚合终止标记与附加上下文。
        let truncated = reply.stop == Stop::MaxTokens;
        let mut all_terminate = true;
        let mut contexts = Vec::new();

        for call in &reply.calls {
            let output = self.run_one_tool(call, truncated);

            if !output.terminate {
                all_terminate = false;
            }
            if let Some(context) = output.context.clone() {
                contexts.push(context);
            }

            self.ledger.append(Event::ToolResult {
                call_id: call.id.clone(),
                is_error: output.is_error,
                content: output.content,
            });
        }

        // 工具附加上下文进入下一步插队，下一个步边界入账。
        for context in contexts {
            self.inbox.push_step(context);
        }

        // 批次执行期间收到取消：剩余调用已补闭合结果，不再发起下一次模型请求。
        if self.cancel.is_cancelled() {
            return Some(self.aborted(reply.text.clone().unwrap_or_default()));
        }

        // 对齐 pi：一批调用全部要求 terminate 才结束本轮；否则结果回灌，进入下一步。
        if all_terminate {
            return Some(RunOutcome::Completed);
        }

        None
    }

    /// 闭合单个工具调用。截断残参、取消后未启动、未知工具都不真正执行，
    /// 也不写 `ToolStarted`；正常调用经 before 钩子、执行（含 panic 兜底）、after 钩子。
    fn run_one_tool(&mut self, call: &ToolCall, truncated: bool) -> ToolOutput {
        if truncated {
            return ToolOutput::error("输出被长度截断，参数不完整，该调用未执行");
        }
        if self.cancel.is_cancelled() {
            return ToolOutput::error("操作已取消，该工具调用未执行");
        }
        if !self.tools.has(&call.name) {
            return ToolOutput::error(format!("未知工具：{}", call.name));
        }

        if let Err(blocked) = self.hook.before(call) {
            return blocked;
        }

        self.ledger.append(Event::ToolStarted {
            call_id: call.id.clone(),
        });
        let output = self.tools.execute(call);
        self.hook.after(call, output)
    }

    /// 按压缩策略落一个检查点；策略自身需保证已压缩过的区间不重复落。
    fn maybe_compact(&mut self) {
        if let Some((up_to_seq, summary)) = self.compactor.maybe_compact(&self.ledger) {
            self.ledger.append(Event::Compaction { up_to_seq, summary });
        }
    }

    /// 崩溃 / 重启恢复：重放账本，给每个没有结果的工具调用补闭合错误结果，
    /// 并给没有结束事件的打开轮补 `Interrupted`。幂等。
    pub fn recover_open_calls(&mut self) {
        let mut order = Vec::new();
        let mut started = HashSet::new();
        let mut answered = HashSet::new();
        let mut open_turn: Option<u64> = None;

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
                Event::ToolStarted { call_id } => {
                    started.insert(call_id.clone());
                }
                Event::ToolResult { call_id, .. } => {
                    answered.insert(call_id.clone());
                }
                Event::TurnStarted { turn } => open_turn = Some(*turn),
                Event::TurnEnded { .. } => open_turn = None,
                _ => {}
            }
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
            self.ledger.append(Event::ToolResult {
                call_id,
                is_error: true,
                content: format!("[{code}] {message}"),
            });
        }

        // 工具结果先闭合，再结束崩溃时仍打开的轮次。
        if let Some(turn) = open_turn {
            self.ledger.append(Event::TurnEnded {
                turn,
                reason: TurnEnd::Interrupted,
            });
        }
    }
}
