//! L3 任务存储与执行器装饰器：只记录调度身份、状态、等待 / 唤醒与错误，
//! 不记录任务输入、checkpoint 或结果 JSON。

use std::time::Instant;

use crate::observability::{new_operation_id, ErrorDetail, FactEvent, Observation, Source};
use crate::scheduler::{TaskOutcome, TaskRecord, TaskStatus, WakeReason};
use crate::task_runtime::{TaskExecution, TaskExecutor, TaskProgress};
use crate::task_store::{StoreError, TaskSnapshot, TaskStore, TaskTx};

use super::sanitize_error;

fn status_name(status: TaskStatus) -> &'static str {
    match status {
        TaskStatus::Pending => "pending",
        TaskStatus::Running => "running",
        TaskStatus::Waiting => "waiting",
        TaskStatus::Sleeping => "sleeping",
        TaskStatus::Completing => "completing",
        TaskStatus::Terminal => "terminal",
    }
}

fn record_data(record: &TaskRecord) -> serde_json::Map<String, serde_json::Value> {
    serde_json::json!({
        "task_id": record.id,
        "status": status_name(record.status),
        "kind": record.kind,
        "version": record.version,
        "attempt": record.attempt,
        "restarts": record.restarts,
        "until": record.until,
        "waiting_on": record.waiting_on,
        "wait_mode": format!("{:?}", record.wait_mode),
        "wake": record.wake.as_ref().map(|wake| match wake {
            WakeReason::Time => "time",
            WakeReason::Tasks { .. } => "tasks",
        }),
        "abort_requested": record.abort_requested,
        "owner": record.owner,
        "background": record.background,
    })
    .as_object()
    .expect("task summary object")
    .clone()
}

fn store_error(error: &StoreError) -> ErrorDetail {
    ErrorDetail::message(sanitize_error(&error.to_string(), 1600))
}

/// 包装任意 TaskStore。事务成功后才逐条发出提交事实；失败显式记录且不伪报提交。
pub struct ObservedTaskStore<S> {
    inner: S,
    source: Option<Source>,
    record_reads: bool,
}

impl<S> ObservedTaskStore<S> {
    pub fn new(inner: S, observation: &Observation) -> Self {
        let instance = new_operation_id("task-store");
        Self {
            inner,
            source: Some(observation.source("task-store", instance)),
            record_reads: observation.inner.config.record_task_reads,
        }
    }

    /// 保留同一装饰器类型但完全不产生观察事实，供可选开关关闭时装配。
    pub fn passthrough(inner: S) -> Self {
        Self {
            inner,
            source: None,
            record_reads: false,
        }
    }

    fn emit(&self, event: FactEvent) {
        if let Some(source) = &self.source {
            source.emit(event);
        }
    }

    fn emit_error(&self, operation: &str, kind: &str, error: &StoreError) {
        self.emit(
            FactEvent::new(kind, "error")
                .operation(operation)
                .error(store_error(error)),
        );
    }
}

impl<S: TaskStore> TaskStore for ObservedTaskStore<S> {
    fn task_snapshot(&self) -> Result<TaskSnapshot, StoreError> {
        let result = self.inner.task_snapshot();
        match &result {
            Ok(snapshot) if self.record_reads => self.emit(
                FactEvent::new("task.snapshot.read", "ok")
                    .operation(new_operation_id("task-snapshot"))
                    .data("count", snapshot.tasks.len()),
            ),
            Ok(_) => {}
            Err(error) => self.emit_error("task-snapshot", "task.snapshot.read_failed", error),
        }
        result
    }

    fn task_by_id(&self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        let result = self.inner.task_by_id(id);
        match &result {
            Ok(record) if self.record_reads => self.emit(
                FactEvent::new("task.record.read", "ok")
                    .operation(format!("task:{id}"))
                    .data("found", record.is_some()),
            ),
            Ok(_) => {}
            Err(error) => self.emit_error(&format!("task:{id}"), "task.record.read_failed", error),
        }
        result
    }

    fn commit_tasks<R>(
        &mut self,
        work: impl FnOnce(&mut dyn TaskTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        let mut changed = Vec::new();
        let result = self.inner.commit_tasks(|tx| {
            let mut observed = ObservedTx {
                inner: tx,
                changed: &mut changed,
            };
            work(&mut observed)
        });
        match result {
            Ok(value) => {
                for record in changed {
                    let operation = format!("task:{}", record.id);
                    let mut event = FactEvent::new("task.record.committed", "committed")
                        .operation(operation.clone());
                    event.data = record_data(&record);
                    if record.status == TaskStatus::Running {
                        event.caused_by =
                            Some(format!("task:{}:attempt:{}", record.id, record.attempt));
                    }
                    self.emit(event);
                }
                Ok(value)
            }
            Err(error) => {
                self.emit_error("task-transaction", "task.transaction.failed", &error);
                Err(error)
            }
        }
    }
}

struct ObservedTx<'a> {
    inner: &'a mut dyn TaskTx,
    changed: &'a mut Vec<TaskRecord>,
}

impl TaskTx for ObservedTx<'_> {
    fn task_record(&mut self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        self.inner.task_record(id)
    }

    fn put_task(&mut self, record: TaskRecord) -> Result<(), StoreError> {
        self.inner.put_task(record.clone())?;
        self.changed.push(record);
        Ok(())
    }
}

/// 包装任务执行器，记录 invocation 起止、耗时和 park / wait 决策类别。
pub struct ObservedTaskExecutor<E> {
    inner: E,
    source: Source,
}

impl<E> ObservedTaskExecutor<E> {
    pub fn new(inner: E, observation: &Observation) -> Self {
        Self {
            inner,
            source: observation.source("task-executor", new_operation_id("task-executor")),
        }
    }

    fn emit(&self, event: FactEvent) {
        self.source.emit(event);
    }
}

impl<E: TaskExecutor> TaskExecutor for ObservedTaskExecutor<E> {
    fn cancellation_token(&self) -> Option<crate::ports::CancelToken> {
        self.inner.cancellation_token()
    }

    async fn execute(
        &mut self,
        task: TaskRecord,
        progress: &mut TaskProgress<'_>,
    ) -> TaskExecution {
        let invocation = format!("task:{}:attempt:{}", task.id, task.attempt);
        let parent = format!("task:{}", task.id);
        let started = Instant::now();
        let mut start = FactEvent::new("task.invocation.started", "started")
            .operation(invocation.clone())
            .parent(parent.clone());
        start.data = record_data(&task);
        start.caused_by = Some(invocation.clone());
        self.emit(start);

        let execution = self.inner.execute(task, progress).await;
        let (status, kind, until, waiting_on, error) = match &execution {
            TaskExecution::Complete(outcome) => match outcome {
                TaskOutcome::Completed { .. } => ("completed", "complete", None, None, None),
                TaskOutcome::Failed { error, .. } => (
                    "failed",
                    "complete",
                    None,
                    None,
                    Some(ErrorDetail::message(sanitize_error(&error.message, 1600))),
                ),
                TaskOutcome::Aborted { .. } => ("aborted", "complete", None, None, None),
                TaskOutcome::Orphaned { reason } => (
                    "orphaned",
                    "complete",
                    None,
                    None,
                    Some(ErrorDetail::message(sanitize_error(reason, 1600))),
                ),
                TaskOutcome::Faulted { error } => (
                    "faulted",
                    "complete",
                    None,
                    None,
                    Some(ErrorDetail::message(sanitize_error(&error.message, 1600))),
                ),
            },
            TaskExecution::Sleep { until_ms, .. } => {
                ("sleeping", "sleep", Some(*until_ms), None, None)
            }
            TaskExecution::Wait { on, mode: _, .. } => {
                ("waiting", "wait", None, Some(on.clone()), None)
            }
        };
        let wait_mode = match &execution {
            TaskExecution::Wait { mode, .. } => Some(format!("{mode:?}")),
            _ => None,
        };
        let mut end = FactEvent::new("task.invocation.ended", status)
            .operation(invocation.clone())
            .parent(parent)
            .caused_by(invocation)
            .data("duration_ms", started.elapsed().as_millis() as u64)
            .data("execution", kind)
            .data("until", until)
            .data("waiting_on", waiting_on)
            .data("wait_mode", wait_mode);
        end.error = error;
        self.emit(end);
        execution
    }
}
