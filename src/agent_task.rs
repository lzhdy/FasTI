//! Agent 队列排空与持久任务调度器的最小适配器。

use serde_json::json;

use crate::agent::{Agent, RunOutcome};
use crate::ports::CancelToken;
use crate::scheduler::{TaskOutcome, TaskOutcomeError, TaskRecord};
use crate::task_runtime::{TaskExecution, TaskExecutor, TaskProgress};

/// 一次执行驱动一次 [`Agent::run_pending`]：任务对应“当前收件箱队列的一轮排空”，
/// 不对应固定 submission 集合。pi 的 GenerationTask 同样使用空输入，并把 run 输入
/// 保存在会话 LiveDoc（`harness/generation.ts:72,182-189`）。
pub const AGENT_DRAIN_KIND: &str = "fasthi.agent-drain";
pub const AGENT_DRAIN_VERSION: u32 = 1;

/// 串行任务执行器持有一个 Agent。任务的 Running 恢复与至少一次语义由调度器负责；
/// Agent 自己的 inbox 恢复负责避免已开步 User 在重开后重复入账。
pub struct AgentDrainExecutor<A = Agent> {
    agent: A,
}

impl<A: std::borrow::BorrowMut<Agent>> AgentDrainExecutor<A> {
    pub fn new(agent: A) -> Self {
        Self { agent }
    }

    pub fn agent(&self) -> &Agent {
        self.agent.borrow()
    }

    fn outcome(outcome: RunOutcome) -> TaskOutcome {
        match outcome {
            RunOutcome::Completed => TaskOutcome::Completed {
                result: json!({"end": "completed"}),
            },
            RunOutcome::MaxTokens => TaskOutcome::Completed {
                result: json!({"end": "max_tokens"}),
            },
            RunOutcome::Failed { code, message } => TaskOutcome::Failed {
                error: TaskOutcomeError {
                    message,
                    detail: Some(json!({"code": format!("{code:?}")})),
                },
                result: None,
            },
            RunOutcome::Aborted { source, partial } => TaskOutcome::Aborted {
                reason: Some(format!("{source:?}")),
                result: Some(json!({"partial": partial})),
            },
            RunOutcome::Blocked { reason } => TaskOutcome::Failed {
                error: TaskOutcomeError {
                    message: reason,
                    detail: Some(json!({"code": "blocked"})),
                },
                result: None,
            },
        }
    }
}

impl<A: std::borrow::BorrowMut<Agent>> TaskExecutor for AgentDrainExecutor<A> {
    fn cancellation_token(&self) -> Option<CancelToken> {
        Some(self.agent.borrow().cancellation())
    }

    async fn execute(
        &mut self,
        task: TaskRecord,
        _progress: &mut TaskProgress<'_>,
    ) -> TaskExecution {
        let outcome = self
            .agent
            .borrow_mut()
            .run_pending_task(task.abort_requested)
            .await;
        TaskExecution::Complete(Self::outcome(outcome))
    }
}
