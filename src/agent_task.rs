//! Agent 队列排空与持久任务调度器的最小适配器。

pub(crate) mod input_metadata;
mod lifecycle;
pub use lifecycle::AgentLifecycle;

use std::collections::{HashMap, HashSet};

use serde::Deserialize;
use serde_json::{json, Value};

use crate::agent::{Agent, RunOutcome, Turn};
use crate::contracts::{Audience, InputSource, NewSubmission, QueueMode, RunOrigin};
use crate::contracts::{CancelSource, ErrorCode, ImagePart, RunRecovery};
use crate::inbox_flow::{FlowStatus, InboxFlow};
use crate::ports::CancelToken;
use crate::scheduler::StartupAbort;
use crate::task_runtime::{TaskExecution, TaskExecutor, TaskProgress};
use crate::task_store::{TaskOutcome, TaskOutcomeError, TaskRecord};

/// 一次执行驱动一次 `Agent` task drive：首次运行前把 next-turn 内部 id 集合持久化为
/// `phase=bind`，重试复用同一集合；运行中新增 follow-up 留给下一 task，next-step 不冻结。
/// pi 的 GenerationTask 使用空输入，并把单次 run 的输入保存在会话 LiveDoc
/// （`harness/generation.ts:72,182-189`）；本仓的 bind 只覆盖 next-turn id。
pub const AGENT_DRAIN_KIND: &str = "fasthi.agent-drain";
pub const AGENT_DRAIN_VERSION: u32 = 1;

pub struct AgentDrainInput<'a> {
    pub text: &'a str,
    pub images: Vec<ImagePart>,
    pub source: InputSource,
    pub audience: Audience,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentTaskImage {
    data_b64: String,
    mime_type: String,
}

/// agent-drain 接受文本、内联图片及已有提交来源 / 定向；Null 表示排空既有队列。
/// 未知字段、mode、request_id 和 actor 均显式拒绝，避免误以为已经接线。
pub fn parse_agent_drain_input(input: &Value) -> Result<Option<AgentDrainInput<'_>>, String> {
    if input.is_null() {
        return Ok(None);
    }
    let object = input
        .as_object()
        .ok_or_else(|| "agent-drain input 必须是 null 或包含 text/images 的对象".to_string())?;
    for key in object.keys() {
        if !matches!(key.as_str(), "text" | "images" | "source" | "audience") {
            return Err(format!(
                "agent-drain input 不允许字段 {key}；当前只允许 text、images、source、audience"
            ));
        }
    }
    let text = match object.get("text") {
        None => "",
        Some(Value::String(text)) => text.as_str(),
        Some(_) => return Err("agent-drain input.text 必须是字符串".to_string()),
    };
    let images = match object.get("images") {
        None => Vec::new(),
        Some(value) => {
            let values = value
                .as_array()
                .ok_or_else(|| "agent-drain input.images 必须是数组".to_string())?;
            values
                .iter()
                .map(|value| {
                    let image = serde_json::from_value::<AgentTaskImage>(value.clone())
                        .map_err(|error| format!("agent-drain input.images 元素非法：{error}"))?;
                    Ok(ImagePart::new(image.data_b64, image.mime_type))
                })
                .collect::<Result<Vec<_>, String>>()?
        }
    };
    if text.trim().is_empty() && images.is_empty() {
        return Err("agent-drain input.text 与 images 不能同时为空".to_string());
    }
    // 任务省略元数据时保留旧任务的显式默认值，重启后仍能匹配首次提交。
    let source = match object.get("source") {
        None => "UserText".into(),
        Some(Value::String(value)) => input_metadata::parse_source(value)?,
        Some(_) => return Err("agent-drain input.source 必须是字符串".to_string()),
    };
    let audience = match object.get("audience") {
        None => "Default".into(),
        Some(Value::String(flag)) => input_metadata::parse_audience_flag(flag)?,
        Some(Value::Object(audience)) => {
            if audience.len() != 1 || !audience.contains_key("persona") {
                return Err("agent-drain input.audience 对象只允许 persona 字段".to_string());
            }
            let persona = audience
                .get("persona")
                .and_then(Value::as_str)
                .ok_or_else(|| "audience.persona 必须是字符串".to_string())?;
            input_metadata::persona(persona)?
        }
        Some(_) => {
            return Err(
                "agent-drain input.audience 必须是 default/all 字符串或 persona 对象".to_string(),
            );
        }
    };
    Ok(Some(AgentDrainInput {
        text,
        images,
        source,
        audience,
    }))
}

// 用户中止优先于重启提示。这里只翻译已有信号，不改变任务生命周期。
fn startup_recovery(task: &TaskRecord, hint: Option<StartupAbort>) -> Option<RunRecovery> {
    use StartupAbort::{Restart, User};
    match (hint, StartupAbort::requested_by(task)) {
        (Some(User), _) | (_, Some(User)) => Some(RunRecovery::Abort(CancelSource::Parent)),
        (Some(Restart), _) | (_, Some(Restart)) => Some(RunRecovery::Restart),
        (None, None) => None,
    }
}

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
        let outcome = agent.finish_prepared(RunOutcome::Failed { code, message });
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
        let invocation_id = format!("task:{}:attempt:{}", task.id, task.attempt);
        self.agent.borrow_mut().set_run_origin(RunOrigin {
            caused_by: invocation_id.clone(),
            parent_id: Some(invocation_id),
        });
        let prepared = self.agent.borrow_mut().begin_scoped_run(
            task.abort_requested.then_some(CancelSource::Parent),
            startup_recovery(&task, progress.startup_abort),
        );
        let mut prepared_turn_ids = match prepared {
            Ok(ids) => ids,
            Err(outcome) => {
                return TaskExecution::Complete(Self::outcome(outcome, Vec::new()));
            }
        };
        if task.checkpoint.is_none() && !task.abort_requested {
            let input = match parse_agent_drain_input(&task.input) {
                Ok(input) => input,
                Err(message) => {
                    return Self::preparation_failure(
                        self.agent.borrow_mut(),
                        ErrorCode::InvalidRequest,
                        message,
                    );
                }
            };
            if let Some(input) = input {
                let text = input.text;
                // input 与 bind checkpoint 分属 Agent 账本和任务库，不能一个事务提交。
                // 确定性 request_id 让“入队后、bind 前”崩溃的重试复用同一提交；
                // 若恢复后它已不在 Queued 集合，也把原 id 纳入本轮绑定用于结果归属。
                let request_id = format!("fasthi-agent-task-input:{}", task.id);
                let enqueued = self.agent.borrow_mut().enqueue(
                    Turn::new(text.to_string())
                        .images(input.images.clone())
                        .request_id(request_id.clone())
                        .source(input.source.clone())
                        .audience(input.audience.clone()),
                );
                match enqueued {
                    Ok(id) => {
                        let matches = {
                            let agent = self.agent.borrow();
                            agent.inbox_projection().submissions.get(&id).is_some_and(
                                |submission| {
                                    let mut expected = NewSubmission::user_text(&request_id, text);
                                    expected.input.images = input.images.clone();
                                    expected.source = Some(input.source);
                                    expected.audience = Some(input.audience);
                                    expected.input.flow_id = Some(id);
                                    submission.draft == expected
                                },
                            )
                        };
                        if !matches {
                            return Self::preparation_failure(
                                self.agent.borrow_mut(),
                                ErrorCode::InvalidRequest,
                                format!(
                                    "agent-drain input 的 request_id={request_id} 幂等提交不匹配"
                                ),
                            );
                        }
                        if !prepared_turn_ids.contains(&id) {
                            prepared_turn_ids.push(id);
                        }
                    }
                    Err(error) => {
                        return Self::preparation_failure(
                            self.agent.borrow_mut(),
                            ErrorCode::Server,
                            format!("agent-drain input 持久入队失败：{error}"),
                        );
                    }
                }
            }
        }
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
            .drain_prepared(turn_ids.iter().copied().collect())
            .await;
        let request_ids = {
            let agent = self.agent.borrow();
            Self::changed_request_ids(agent, &before, &turn_ids)
        };
        TaskExecution::Complete(Self::outcome(outcome, request_ids))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_signals_preserve_parent_abort_priority_over_restart() {
        use crate::task_store::AbortReason;
        let mut task = TaskRecord::pending("boundary");
        let parent = Some(RunRecovery::Abort(CancelSource::Parent));
        assert_eq!(startup_recovery(&task, None), None);
        assert_eq!(
            startup_recovery(&task, Some(StartupAbort::Restart)),
            Some(RunRecovery::Restart)
        );
        assert_eq!(startup_recovery(&task, Some(StartupAbort::User)), parent);
        task.abort_requested = true;
        assert_eq!(startup_recovery(&task, Some(StartupAbort::Restart)), parent);
        task.abort_reason = Some(AbortReason::Restart);
        assert_eq!(startup_recovery(&task, None), Some(RunRecovery::Restart));
        assert_eq!(startup_recovery(&task, Some(StartupAbort::User)), parent);
        task.abort_requested = false;
        assert_eq!(startup_recovery(&task, None), None);
    }
}
