//! Agent 队列排空与持久任务调度器的最小适配器。

use std::collections::HashMap;

use serde_json::json;

use crate::agent::{Agent, RunOutcome};
use crate::inbox_flow::FlowStatus;
use crate::ports::CancelToken;
use crate::scheduler::{TaskOutcome, TaskOutcomeError, TaskRecord};
use crate::task_runtime::{TaskExecution, TaskExecutor, TaskProgress};

/// 一次执行驱动一次 `Agent::run_pending_task`：task 固定启动时已有的 next-turn
/// 集合，运行中新增的后续 turn 留给下一 task；next-step 插话仍可加入当前轮。
/// 绑定目前只是进程内快照，尚未写入 task checkpoint。pi 的 GenerationTask 使用空输入，
/// 并把单次 run 的输入保存在会话 LiveDoc（`harness/generation.ts:72,182-189`）。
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

    fn changed_request_ids(agent: &Agent, before: &HashMap<u64, FlowStatus>) -> Vec<String> {
        // 执行期间新提交但仍 Queued 的 follow-up / steer 属于后续 task，
        // 不能仅因“新出现在 after 快照”就计入本次 outcome。
        let mut changed: Vec<(u64, &str)> = agent
            .inbox_projection()
            .submissions
            .iter()
            .filter(|(id, submission)| {
                before.get(id) != Some(&submission.status)
                    && (before.contains_key(id) || !matches!(submission.status, FlowStatus::Queued))
            })
            .map(|(id, submission)| (*id, submission.request_id.as_str()))
            .collect();
        changed.sort_by_key(|(id, _)| *id);
        changed
            .into_iter()
            .map(|(_, request_id)| request_id.to_string())
            .collect()
    }

    fn outcome(outcome: RunOutcome, request_ids: Vec<String>) -> TaskOutcome {
        match outcome {
            RunOutcome::Completed => TaskOutcome::Completed {
                result: json!({"end": "completed", "request_ids": request_ids}),
            },
            RunOutcome::MaxTokens => TaskOutcome::Completed {
                result: json!({"end": "max_tokens", "request_ids": request_ids}),
            },
            RunOutcome::Failed { code, message } => TaskOutcome::Failed {
                error: TaskOutcomeError {
                    message,
                    detail: Some(json!({
                        "code": format!("{code:?}"),
                        "request_ids": request_ids,
                    })),
                },
                result: None,
            },
            RunOutcome::Aborted { source, partial } => TaskOutcome::Aborted {
                reason: Some(format!("{source:?}")),
                result: Some(json!({
                    "partial": partial,
                    "request_ids": request_ids,
                })),
            },
            RunOutcome::Blocked { reason } => TaskOutcome::Failed {
                error: TaskOutcomeError {
                    message: reason,
                    detail: Some(json!({
                        "code": "blocked",
                        "request_ids": request_ids,
                    })),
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
        let before = self
            .agent
            .borrow()
            .inbox_projection()
            .submissions
            .iter()
            .map(|(id, submission)| (*id, submission.status.clone()))
            .collect();
        let outcome = self
            .agent
            .borrow_mut()
            .run_pending_task(task.abort_requested)
            .await;
        let request_ids = {
            let agent = self.agent.borrow();
            Self::changed_request_ids(agent, &before)
        };
        TaskExecution::Complete(Self::outcome(outcome, request_ids))
    }
}
