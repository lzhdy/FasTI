//! 核心 agent loop：账本 + 两队列 + turn/step 双层循环。
//!
//! 一个任务轮（turn）处理一条认领的输入；轮内模型每开口一次是一个步（step），
//! 调工具、收结果、再开口，直到没有工具调用、没有插队、判官也不要求继续。

use std::collections::HashSet;
use std::time::Duration;

use crate::inbox::Inbox;
use crate::ledger::{Event, Ledger};
use crate::ports::{
    Compactor, Decider, DefaultDecider, Model, NoCompaction, Registry, Sleeper, StdSleeper,
};
use crate::types::{
    AssistantReply, ErrorCode, ModelError, ModelRequest, Stop, ToolOutput,
};

/// 重试参数。具体数值待定，这里先给参考默认（DSH normal：5 次，500ms–10s）。
#[derive(Debug, Clone, Copy)]
pub struct RetryConfig {
    pub max_retries: u32,
    pub base_delay_ms: u64,
    pub max_delay_ms: u64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 5,
            base_delay_ms: 500,
            max_delay_ms: 10_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunOutcome {
    Completed,
    Failed { code: ErrorCode, message: String },
    Aborted { partial: String },
}

pub struct Agent {
    pub ledger: Ledger,
    pub inbox: Inbox,
    model: Box<dyn Model>,
    tools: Registry,
    compactor: Box<dyn Compactor>,
    sleeper: Box<dyn Sleeper>,
    decider: Box<dyn Decider>,
    retry: RetryConfig,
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
            retry: RetryConfig::default(),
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

    pub fn retry_config(mut self, cfg: RetryConfig) -> Self {
        self.retry = cfg;
        self
    }

    /// 放入一条新的用户任务并把队列跑完。失败 / 中止时停下，未处理的后续任务留在队列。
    pub fn run(&mut self, text: impl Into<String>) -> RunOutcome {
        self.recover_open_calls();
        self.inbox.push_turn(text);

        let mut outcome = RunOutcome::Completed;
        while let Some(text) = self.inbox.pop_turn() {
            self.ledger.append(Event::User(text));
            outcome = self.run_turn();
            // 失败到顶 / 中止即停，不自动重放同一条用户消息；后续任务仍留在队列。
            if !matches!(outcome, RunOutcome::Completed) {
                break;
            }
        }
        outcome
    }

    fn run_turn(&mut self) -> RunOutcome {
        // 时机一：任务轮开始，可落压缩检查点，再由账本投影上下文。
        if let Some((up_to_seq, summary)) = self.compactor.maybe_compact(&self.ledger) {
            self.ledger.append(Event::Compaction {
                up_to_seq,
                summary,
            });
        }

        loop {
            // 步边界：并入 next-step 插队消息。
            for step in self.inbox.drain_steps() {
                self.ledger.append(Event::User(step));
            }

            // 时机二：请求前最后装配——投影上下文 + 工具清单，生成请求体。
            let request = ModelRequest {
                messages: self.ledger.project(),
                tools: self.tools.specs(),
            };

            let reply = match self.call_with_retry(&request) {
                Ok(reply) => reply,
                Err(error) => {
                    // 请求错不伪装成工具结果：到顶 / 不可重试即记失败并结束本轮。
                    self.ledger.append(Event::TurnFailed {
                        code: error.code,
                        message: error.message.clone(),
                    });
                    return RunOutcome::Failed {
                        code: error.code,
                        message: error.message,
                    };
                }
            };

            if reply.stop == Stop::Aborted {
                let partial = reply.text.clone().unwrap_or_default();
                self.ledger
                    .append(Event::TurnAborted { partial: partial.clone() });
                return RunOutcome::Aborted { partial };
            }

            self.ledger.append(Event::Assistant {
                text: reply.text.clone(),
                calls: reply.calls.clone(),
                stop: reply.stop,
            });

            // 模型没有调工具：默认停；判官可注入下一步或要求空转续轮。
            if reply.calls.is_empty() {
                let decision = self.decider.decide(&reply);
                if decision.force_continue || !decision.inject_steps.is_empty() {
                    for text in decision.inject_steps {
                        self.inbox.push_step(text);
                    }
                    continue;
                }
                return RunOutcome::Completed;
            }

            // 有工具调用：逐个闭合。长度截断的残参不执行，直接补错误结果；
            // 正常调用先记 ToolStarted（崩溃恢复据此区分结果未知 / 未启动）。
            let truncated = reply.stop == Stop::MaxTokens;
            for call in &reply.calls {
                let output = if truncated {
                    ToolOutput::error("输出被长度截断，参数不完整，该调用未执行")
                } else {
                    self.ledger.append(Event::ToolStarted {
                        call_id: call.id.clone(),
                    });
                    self.tools.execute(call)
                };

                self.ledger.append(Event::ToolResult {
                    call_id: call.id.clone(),
                    is_error: output.is_error,
                    content: output.content,
                });
            }
            // 工具结果入账后进入下一步，让模型看到结果再开口。
        }
    }

    /// 请求级有界重试。重试计划先落账再等待；同一打开轮次内重跑本步，不写用户消息。
    fn call_with_retry(&mut self, request: &ModelRequest) -> Result<AssistantReply, ModelError> {
        let mut retries = 0u32;
        loop {
            match self.model.complete(request) {
                Ok(reply) => return Ok(reply),
                Err(error) => {
                    if !error.code.retryable() || retries >= self.retry.max_retries {
                        return Err(error);
                    }
                    retries += 1;
                    let delay = backoff_ms(
                        retries,
                        error.retry_after_ms,
                        self.retry.base_delay_ms,
                        self.retry.max_delay_ms,
                    );
                    self.ledger.append(Event::RetryScheduled {
                        attempt: retries,
                        delay_ms: delay,
                        code: error.code,
                    });
                    self.sleeper.sleep(Duration::from_millis(delay));
                }
            }
        }
    }

    /// 崩溃 / 重启恢复：重放账本，给每个没有结果的工具调用补闭合错误结果。幂等。
    pub fn recover_open_calls(&mut self) {
        let mut order = Vec::new();
        let mut started = HashSet::new();
        let mut answered = HashSet::new();

        for record in self.ledger.records() {
            match &record.event {
                Event::Assistant { calls, .. } => {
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
    }
}

/// 指数退避：优先采用服务端 Retry-After（封顶到 max），否则 base * 2^(n-1) 并封顶。
/// 抖动待接入随机源后补充；不影响循环语义。
pub fn backoff_ms(
    attempt: u32,
    retry_after_ms: Option<u64>,
    base_ms: u64,
    max_ms: u64,
) -> u64 {
    if let Some(retry_after) = retry_after_ms {
        return retry_after.min(max_ms);
    }
    let shift = attempt.saturating_sub(1).min(10);
    base_ms
        .saturating_mul(1u64 << shift)
        .min(max_ms)
}
