//! Agent 队列排空与持久任务调度器的最小适配器。

use std::collections::{HashMap, HashSet};

use serde_json::{json, Value};

use crate::agent::{Agent, RunOutcome};
use crate::inbox_flow::{FlowStatus, InboxFlow};
use crate::ports::CancelToken;
use crate::scheduler::{TaskOutcome, TaskOutcomeError, TaskRecord};
use crate::store::QueueMode;
use crate::task_runtime::{TaskExecution, TaskExecutor, TaskProgress};
use crate::types::ErrorCode;

/// 一次执行驱动一次 `Agent` task drive：首次运行前把 next-turn 内部 id 集合持久化为
/// `phase=bind`，重试复用同一集合；运行中新增 follow-up 留给下一 task，next-step 不冻结。
/// pi 的 GenerationTask 使用空输入，并把单次 run 的输入保存在会话 LiveDoc
/// （`harness/generation.ts:72,182-189`）；本仓的 bind 只覆盖 next-turn id。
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

    fn changed_request_ids(
        agent: &Agent,
        before: &HashMap<u64, FlowStatus>,
        bound_turn_ids: &[u64],
    ) -> Vec<String> {
        // 执行期间新提交但仍 Queued 的 follow-up / steer 属于后续 task，
        // 不能仅因“新出现在 after 快照”就计入本次 outcome。已结算的 bind turn
        // 在崩溃重试时可能在 before 中已是 Settled，仍须稳定归属当前 task；
        // 仍 Queued / 未结算的绑定项则不能因位于集合中就谎报已处理。
        let bound: HashSet<u64> = bound_turn_ids.iter().copied().collect();
        let mut changed: Vec<(u64, &str)> = agent
            .inbox_projection()
            .submissions
            .iter()
            .filter(|(id, submission)| {
                let changed = before.get(id) != Some(&submission.status)
                    && (before.contains_key(id)
                        || !matches!(submission.status, FlowStatus::Queued));
                let settled_bind =
                    bound.contains(id) && matches!(submission.status, FlowStatus::Settled(_));
                changed || settled_bind
            })
            .map(|(id, submission)| (*id, submission.request_id.as_str()))
            .collect();
        changed.sort_by_key(|(id, _)| *id);
        changed
            .into_iter()
            .map(|(_, request_id)| request_id.to_string())
            .collect()
    }

    fn request_statuses(agent: &Agent) -> HashMap<u64, FlowStatus> {
        agent
            .inbox_projection()
            .submissions
            .iter()
            .map(|(id, submission)| (*id, submission.status.clone()))
            .collect()
    }

    /// 首次执行采用准备阶段看到的 Queued turn；重试只接受此前持久化的 bind 集合。
    /// 已处理 id 仍保留在 submissions 中，因此 terminal 回执丢失后的重试可以识别它们，
    /// 但不会再次进入队列。未知 id、重复 id 或把 steer 混入 turn 绑定都视为账本 / task
    /// 配对损坏，必须在模型调用前失败，不能静默换一组输入。
    fn resolve_turn_ids(
        checkpoint: Option<&Value>,
        prepared: Vec<u64>,
        flow: &InboxFlow,
    ) -> Result<Vec<u64>, String> {
        let Some(checkpoint) = checkpoint else {
            return Ok(prepared);
        };
        let object = checkpoint
            .as_object()
            .filter(|object| object.get("phase").and_then(Value::as_str) == Some("bind"))
            .ok_or_else(|| "agent-drain checkpoint 不是 phase=bind".to_string())?;
        let values = object
            .get("turn_ids")
            .and_then(Value::as_array)
            .ok_or_else(|| "agent-drain bind checkpoint 缺少 turn_ids 数组".to_string())?;
        let mut ids = Vec::with_capacity(values.len());
        let mut seen = HashSet::with_capacity(values.len());
        for value in values {
            let id = value
                .as_u64()
                .ok_or_else(|| "agent-drain bind turn_ids 必须全是无符号整数".to_string())?;
            if !seen.insert(id) {
                return Err(format!("agent-drain bind turn_ids 含重复 id={id}"));
            }
            ids.push(id);
        }
        for &id in &ids {
            let submission = flow
                .submissions
                .get(&id)
                .ok_or_else(|| format!("agent-drain bind id={id} 不在当前 Agent 账本投影中"))?;
            if submission.draft.mode != QueueMode::FollowUp {
                return Err(format!("agent-drain bind id={id} 不是 next-turn 输入"));
            }
        }
        Ok(ids)
    }

    fn preparation_failure(agent: &mut Agent, code: ErrorCode, message: String) -> TaskExecution {
        let outcome = agent.finish_prepared_task(RunOutcome::Failed { code, message });
        TaskExecution::Complete(Self::outcome(outcome, Vec::new()))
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
        progress: &mut TaskProgress<'_>,
    ) -> TaskExecution {
        let prepared = self.agent.borrow_mut().begin_task_run(task.abort_requested);
        let prepared_turn_ids = match prepared {
            Ok(ids) => ids,
            Err(outcome) => {
                return TaskExecution::Complete(Self::outcome(outcome, Vec::new()));
            }
        };
        let turn_ids = {
            let agent = self.agent.borrow();
            match Self::resolve_turn_ids(
                task.checkpoint.as_ref(),
                prepared_turn_ids,
                agent.inbox_projection(),
            ) {
                Ok(ids) => ids,
                Err(message) => {
                    return Self::preparation_failure(
                        self.agent.borrow_mut(),
                        ErrorCode::InvalidRequest,
                        message,
                    );
                }
            }
        };
        if task.checkpoint.is_none() {
            let checkpoint = json!({"phase": "bind", "turn_ids": turn_ids});
            match progress.checkpoint(checkpoint) {
                Ok(true) => {}
                Ok(false) => {
                    return Self::preparation_failure(
                        self.agent.borrow_mut(),
                        ErrorCode::Server,
                        "agent-drain bind checkpoint 未被当前 Running attempt 接受".to_string(),
                    );
                }
                Err(error) => {
                    return Self::preparation_failure(
                        self.agent.borrow_mut(),
                        ErrorCode::Server,
                        format!("agent-drain bind checkpoint 持久化失败：{error}"),
                    );
                }
            }
        }

        let before = Self::request_statuses(self.agent.borrow());
        let outcome = self
            .agent
            .borrow_mut()
            .drain_prepared_task(turn_ids.iter().copied().collect())
            .await;
        let request_ids = {
            let agent = self.agent.borrow();
            Self::changed_request_ids(agent, &before, &turn_ids)
        };
        TaskExecution::Complete(Self::outcome(outcome, request_ids))
    }
}
