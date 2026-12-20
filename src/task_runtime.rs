//! 持久任务的单进程串行执行端口与一轮排空。
//!
//! 本切片只证明“认领先落库、执行后回执”的闭环：每次从 [`TaskTable::reserve_next`]
//! 认领一个任务，经同一 [`DurableStore`] 事务写入 Running，再调用 [`TaskExecutor`]，
//! 最后用事务提交 [`TaskTable::complete`] 回执。执行期间不持有存储事务。
//!
//! 语义是**至少一次执行**，不是 exactly-once：若执行已产生副作用、但进程在回执前
//! 退出，或回执事务失败，重开时 Running 会被 [`TaskTable::open`] 视为切断的执行并
//! 重新排队。当前没有独立 invocation 表、并发执行、执行中 checkpoint 上报、取消
//! 中断、重试延迟回执或真实 Agent kind handler；也尚未接入常驻宿主和
//! `Agent::run_pending`。

use std::future::Future;

use crate::scheduler::{TaskOutcome, TaskRecord, TaskTable};
use crate::store::{DurableStore, StoreError};

/// 具体 kind 的离线执行端口。实现者负责解释 `kind`、`version` 和 `checkpoint`，
/// 并把业务失败映射为 [`TaskOutcome::Failed`] / [`TaskOutcome::Faulted`]；端口本身
/// 不负责推进任务状态或写持久存储。
pub trait TaskExecutor {
    fn execute(&mut self, task: TaskRecord) -> impl Future<Output = TaskOutcome>;
}

/// 一轮 [`drain_ready`] 的计数。`reserved` 是实际置为 Running 并交给执行器的次数；
/// `receipts` 是已被状态机接受且事务提交的回执数，不代表全部到达 Terminal
/// （有子任务的任务可能停在 Completing）。
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DrainReport {
    pub reserved: usize,
    pub receipts: usize,
}

/// 串行认领并执行当前全部可运行任务，直到没有可立即认领的候选。
///
/// 每次认领和回执分别提交，避免在用户执行器运行期间占用数据库事务。认领事务若
/// 同时终结达到重启上限的候选，也会由 `transact` 一并保存。回执不被接受时返回
/// [`StoreError::Backend`]，不再继续认领后续任务。
pub async fn drain_ready<E: TaskExecutor>(
    tasks: &mut TaskTable,
    store: &mut impl DurableStore,
    executor: &mut E,
    now_ms: u64,
) -> Result<DrainReport, StoreError> {
    let mut report = DrainReport::default();
    while let Some(task) = tasks.transact(store, |table| table.reserve_next(now_ms))? {
        report.reserved += 1;
        let id = task.id.clone();
        let outcome = executor.execute(task).await;
        let accepted = tasks.transact(store, |table| table.complete(&id, outcome))?;
        if !accepted {
            return Err(StoreError::Backend(format!(
                "任务 {id} 的执行回执无法被当前状态接受"
            )));
        }
        report.receipts += 1;
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::{TaskStatus, DEFAULT_RESTART_LIMIT};
    use crate::store::{MemoryStore, Snapshot, StoreTx};
    use serde_json::json;

    #[derive(Default)]
    struct FakeExecutor {
        calls: Vec<(String, u32)>,
    }

    impl TaskExecutor for FakeExecutor {
        async fn execute(&mut self, task: TaskRecord) -> TaskOutcome {
            self.calls.push((task.id, task.restarts));
            TaskOutcome::Completed {
                result: json!({"ok": true}),
            }
        }
    }

    struct FailCommitAt {
        inner: MemoryStore,
        fail_at: usize,
        commits: usize,
    }

    impl DurableStore for FailCommitAt {
        fn commit<R>(
            &mut self,
            work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
        ) -> Result<R, StoreError> {
            self.commits += 1;
            if self.commits == self.fail_at {
                return Err(StoreError::Backend("injected receipt failure".into()));
            }
            self.inner.commit(work)
        }

        fn replay(&self) -> Snapshot {
            self.inner.replay()
        }
    }

    fn open_table(store: &mut MemoryStore) -> TaskTable {
        let mut tasks = TaskTable::open(store).expect("open task table");
        tasks.register_task("task", 1);
        tasks
    }

    fn add_job(tasks: &mut TaskTable, store: &mut MemoryStore, id: &str) {
        tasks
            .transact(store, |table| table.add_pending(id))
            .expect("add pending job");
    }

    #[tokio::test]
    async fn successful_receipt_runs_once_and_survives_reopen() {
        let mut store = MemoryStore::new();
        let mut tasks = open_table(&mut store);
        add_job(&mut tasks, &mut store, "job");
        let mut executor = FakeExecutor::default();

        let report = drain_ready(&mut tasks, &mut store, &mut executor, 0)
            .await
            .expect("drain");
        assert_eq!(
            report,
            DrainReport {
                reserved: 1,
                receipts: 1
            }
        );
        assert_eq!(executor.calls, vec![("job".to_string(), 0)]);
        let ended = tasks.get("job").expect("job record");
        assert_eq!(ended.status, TaskStatus::Terminal);
        let ended_outcome = Some(TaskOutcome::Completed {
            result: json!({"ok": true}),
        });
        assert_eq!(ended.outcome, ended_outcome);

        let again = drain_ready(&mut tasks, &mut store, &mut executor, 0)
            .await
            .expect("idle drain");
        assert_eq!(again, DrainReport::default());
        assert_eq!(executor.calls.len(), 1);

        let mut reopened = open_table(&mut store);
        let after_reopen = drain_ready(&mut reopened, &mut store, &mut executor, 0)
            .await
            .expect("drain after reopen");
        assert_eq!(after_reopen, DrainReport::default());
        assert_eq!(executor.calls.len(), 1);
        let replayed = reopened.get("job").expect("replayed job");
        assert_eq!(replayed.status, TaskStatus::Terminal);
        assert_eq!(replayed.outcome, ended_outcome);
    }

    #[tokio::test]
    async fn claimed_without_receipt_is_recovered_and_reexecuted() {
        let mut store = MemoryStore::new();
        let mut tasks = open_table(&mut store);
        add_job(&mut tasks, &mut store, "job");

        let claimed = tasks
            .transact(&mut store, |table| table.reserve_next(0))
            .expect("persist claim")
            .expect("claimed job");
        assert_eq!(claimed.status, TaskStatus::Running);
        assert_eq!(
            tasks.get("job").expect("running in memory").status,
            TaskStatus::Running
        );
        // 不写 complete，模拟执行后、回执前进程退出。
        drop(tasks);

        let mut recovered = open_table(&mut store);
        let pending = recovered.get("job").expect("recovered job");
        assert_eq!(pending.status, TaskStatus::Pending);
        assert_eq!(pending.restarts, 1);

        let mut executor = FakeExecutor::default();
        let report = drain_ready(&mut recovered, &mut store, &mut executor, 0)
            .await
            .expect("reexecute");
        assert_eq!(
            report,
            DrainReport {
                reserved: 1,
                receipts: 1
            }
        );
        assert_eq!(executor.calls, vec![("job".to_string(), 1)]);
        assert_eq!(
            recovered.get("job").expect("ended").status,
            TaskStatus::Terminal
        );
    }

    #[tokio::test]
    async fn drain_skips_restart_limit_fault_and_still_runs_next_job() {
        let mut store = MemoryStore::new();
        let mut tasks = open_table(&mut store);
        add_job(&mut tasks, &mut store, "a-limit");
        add_job(&mut tasks, &mut store, "b-runnable");
        tasks
            .transact(&mut store, |table| {
                table.get_mut("a-limit").expect("a-limit").restarts = DEFAULT_RESTART_LIMIT;
            })
            .expect("persist restart limit");

        let mut executor = FakeExecutor::default();
        let report = drain_ready(&mut tasks, &mut store, &mut executor, 0)
            .await
            .expect("drain");
        assert_eq!(
            report,
            DrainReport {
                reserved: 1,
                receipts: 1
            }
        );
        assert_eq!(executor.calls, vec![("b-runnable".to_string(), 0)]);
        assert_eq!(
            tasks.get("a-limit").expect("a-limit").status,
            TaskStatus::Terminal
        );
        assert_eq!(
            tasks.get("b-runnable").expect("b-runnable").status,
            TaskStatus::Terminal
        );
        let Some(TaskOutcome::Faulted { error }) = &tasks.get("a-limit").expect("a-limit").outcome
        else {
            panic!("restart limit must fault the task");
        };
        assert_eq!(error.detail, Some(json!({"reason": "restart_limit"})));
    }

    #[tokio::test]
    async fn failed_receipt_commit_keeps_running_and_reopen_reexecutes() {
        let mut memory = MemoryStore::new();
        let mut tasks = open_table(&mut memory);
        add_job(&mut tasks, &mut memory, "job");
        let mut store = FailCommitAt {
            inner: memory,
            fail_at: 2,
            commits: 0,
        };
        let mut executor = FakeExecutor::default();

        let error = drain_ready(&mut tasks, &mut store, &mut executor, 0)
            .await
            .expect_err("receipt commit must fail");
        assert!(
            matches!(error, StoreError::Backend(message) if message == "injected receipt failure")
        );
        assert_eq!(executor.calls, vec![("job".to_string(), 0)]);
        let running = tasks.get("job").expect("job remains in memory");
        assert_eq!(running.status, TaskStatus::Running);
        assert_eq!(running.outcome, None);
        let persisted = store
            .inner
            .replay()
            .tasks
            .into_iter()
            .find(|task| task.id == "job")
            .expect("persisted job");
        assert_eq!(persisted.status, TaskStatus::Running);
        assert_eq!(persisted.outcome, None);

        drop(tasks);
        let mut recovered = TaskTable::open(&mut store).expect("recover after failed receipt");
        recovered.register_task("task", 1);
        let report = drain_ready(&mut recovered, &mut store, &mut executor, 0)
            .await
            .expect("retry after recovery");
        assert_eq!(
            report,
            DrainReport {
                reserved: 1,
                receipts: 1
            }
        );
        assert_eq!(
            executor.calls,
            vec![("job".to_string(), 0), ("job".to_string(), 1)]
        );
        assert_eq!(
            recovered.get("job").expect("ended").status,
            TaskStatus::Terminal
        );
    }
}
