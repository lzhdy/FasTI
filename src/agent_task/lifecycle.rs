//! 单写者的启动、等待、排空与停止。传输层负责接收命令、发布读模型和关闭连接。
use super::{AgentDrainExecutor, AGENT_DRAIN_KIND};
use crate::agent::Agent;
use crate::scheduler::{Clock, SystemClock, TaskOutcome, TaskRecord, TaskStatus};
use crate::task_runtime::{discovery_interval, SharedTaskRuntime};
use crate::task_store::{StoreError, TaskStore};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, Notify};

const HOST_AGENT_TASK_PREFIX: &str = "host-agent-drain-";

enum Wake {
    Input,
    DueOrRequeued,
    Discovery,
}

/// 供单写者驱动的等待与排空入口。调用方负责注册任务类型和处理传输层命令。
pub struct AgentLifecycle<S: TaskStore> {
    tasks: Option<SharedTaskRuntime<S>>,
    wake: Arc<Notify>,
    shutdown: watch::Receiver<bool>,
    discovery: Option<tokio::time::Interval>,
    next_wake_ms: Option<u64>,
    last_agent_task: Option<String>,
    next_task_id: u64,
}

impl<S: TaskStore> AgentLifecycle<S> {
    /// 在 Tokio 运行时内创建。初始唤醒用于恢复积压输入，之后由通知、定时器或任务变化触发。
    pub fn new(
        tasks: Option<SharedTaskRuntime<S>>,
        wake: Arc<Notify>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        let latest = tasks
            .as_ref()
            .and_then(|tasks| tasks.latest_numeric_suffix(HOST_AGENT_TASK_PREFIX));
        let (last_agent_task, next_task_id) = match latest {
            Some((id, n)) => (Some(id), n.wrapping_add(1)),
            None => (None, 0),
        };
        // 初始许可覆盖重开前已落账、没有易失唤醒的输入。
        wake.notify_one();
        Self {
            discovery: tasks.as_ref().map(|_| discovery_interval()),
            tasks,
            wake,
            shutdown,
            last_agent_task,
            next_task_id,
            next_wake_ms: None,
        }
    }

    /// 停止信号是否已经发出。
    pub fn stopping(&self) -> bool {
        *self.shutdown.borrow()
    }

    async fn wait(&mut self) -> Option<Wake> {
        if *self.shutdown.borrow_and_update() {
            return None;
        }
        let reason = tokio::select! {
            _ = self.wake.notified() => Wake::Input,
            _ = async {
                if let Some(at) = self.next_wake_ms {
                    let wait_ms = at.saturating_sub(SystemClock.now_ms());
                    tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                } else {
                    std::future::pending().await
                }
            } => Wake::DueOrRequeued,
            _ = async {
                if let Some(tasks) = &self.tasks {
                    tasks.requeue_wake().notified().await;
                } else {
                    std::future::pending().await
                }
            } => Wake::DueOrRequeued,
            _ = async {
                if let Some(interval) = &mut self.discovery {
                    interval.tick().await;
                } else {
                    std::future::pending().await
                }
            } => Wake::Discovery,
            changed = self.shutdown.changed() => {
                if changed.is_err() || *self.shutdown.borrow_and_update() {
                    return None;
                }
                Wake::Input
            }
        };
        // 停止与提交可能同时就绪。再次检查，避免 run_pending 复位取消层后重启旧队列。
        (!self.stopping()).then_some(reason)
    }

    /// 每轮结束交还控制权给宿主发布状态。停止后不再认领，宿主可收尾已经接收的命令。
    pub async fn drive_next(&mut self, agent: &mut Agent) -> Option<Result<(), StoreError>> {
        let reason = self.wait().await?;
        Some(self.drain(agent, reason).await)
    }

    async fn drain(&mut self, agent: &mut Agent, reason: Wake) -> Result<(), StoreError> {
        let Some(tasks) = &self.tasks else {
            agent.run_pending().await;
            return Ok(());
        };
        // 外部变化无需合成空输入。发现失败仍排空本地任务，随后报告错误。
        let create = match reason {
            Wake::Input => Ok(true),
            Wake::DueOrRequeued => Ok(agent_has_unsettled_input(agent)),
            Wake::Discovery => tasks
                .discover_external()
                .map(|n| n != 0 && !agent.inbox_projection().turn.is_empty()),
        };
        let ensured = if matches!(create, Ok(true)) {
            ensure_host_agent_task(tasks, &mut self.last_agent_task, &mut self.next_task_id)
        } else {
            Ok(())
        };
        let drained = match ensured {
            Ok(()) => tasks
                .drain_ready(&mut AgentDrainExecutor::new(&mut *agent), &SystemClock)
                .await
                .map(|_| ()),
            Err(error) => Err(error),
        };
        // 失败也要重新读取最早到期时间，避免丢失独立的睡眠任务。
        self.next_wake_ms = None;
        self.next_wake_ms = tasks.next_wake(SystemClock.now_ms())?;
        drained?;
        create?;
        if !agent.inbox_projection().turn.is_empty() {
            if let Some(id) = &self.last_agent_task {
                if tasks
                    .task(id)?
                    .as_ref()
                    .is_some_and(host_agent_task_finished_normally)
                {
                    // bind 以外的新 turn 交给下一任务，失败或中止不忙重试。
                    self.wake.notify_one();
                }
            }
        }
        Ok(())
    }
}

/// 只有正常排空到 Completed / MaxTokens 的宿主 drain 才能在仍有 turn 时自动续建。
/// Failed、Aborted、Blocked、Sleep、Wait 和 Completing 都不满足此条件。
fn host_agent_task_finished_normally(record: &TaskRecord) -> bool {
    record.status == TaskStatus::Terminal
        && matches!(
            &record.outcome,
            Some(TaskOutcome::Completed { result })
                if matches!(result.get("end").and_then(|value| value.as_str()), Some("completed" | "max_tokens"))
        )
}

/// 是否仍有排队或崩溃恢复中的提交；已 Settled 的历史输入不算待处理工作。
fn agent_has_unsettled_input(agent: &Agent) -> bool {
    !agent.inbox_projection().unsettled().is_empty()
}

/// 每个唤醒批次至多保留一个未终结的宿主 drain task；终结后下一次唤醒再建新 id。
/// Host 启动时从持久快照恢复最大数字编号，重开后先接续该 id，不从 0 重复建号。
/// 真正的互斥仍由单写者 Host 保证。
fn ensure_host_agent_task<S: TaskStore>(
    tasks: &SharedTaskRuntime<S>,
    last: &mut Option<String>,
    next_id: &mut u64,
) -> Result<(), StoreError> {
    if let Some(id) = last.as_deref() {
        if let Some(record) = tasks.task(id)? {
            if record.status != TaskStatus::Terminal {
                return Ok(());
            }
        }
    }

    let mut remaining_attempts = 8;
    loop {
        let mut created = None;
        let result = tasks.transact_checked(|table| loop {
            let id = format!("{HOST_AGENT_TASK_PREFIX}{next_id}");
            *next_id = next_id.wrapping_add(1);
            if table.get(&id).is_some() {
                continue;
            }
            table.add_pending_kind(id.clone(), AGENT_DRAIN_KIND, None, true);
            created = Some(id);
            break;
        });
        match result {
            Ok(()) => {
                *last = created;
                return Ok(());
            }
            Err(error) if remaining_attempts > 1 && error.conflict_task_id().is_some() => {
                // 冲突 id 已由其他 Host 创建；next_id 在闭包内已前进，下一轮换号。
                remaining_attempts -= 1;
            }
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::MemoryStore;

    struct UnusedModel;
    impl crate::ports::Model for UnusedModel {
        fn stream<'a>(
            &'a self,
            _: &'a crate::types::ModelRequest,
            _: &'a crate::ports::CancelToken,
        ) -> Result<crate::ports::ModelStream<'a>, crate::types::ModelError> {
            panic!("停止或空队列不能触发模型调用")
        }
    }

    #[tokio::test]
    async fn shutdown_beats_startup_and_queued_wake() {
        let tasks = SharedTaskRuntime::open(MemoryStore::new()).unwrap();
        let wake = Arc::new(Notify::new());
        let (tx, rx) = watch::channel(false);
        let mut driver = AgentLifecycle::new(Some(tasks.clone()), wake.clone(), rx);
        let mut agent = Agent::new(Box::new(UnusedModel));
        agent.enqueue("pending").unwrap();
        let before = agent.session.history().next_seq();
        wake.notify_one();
        tx.send(true).unwrap();
        assert!(driver.drive_next(&mut agent).await.is_none());
        assert_eq!(agent.session.history().next_seq(), before);
        assert!(tasks.read_tasks().unwrap().is_empty());
    }

    #[tokio::test]
    async fn requeue_and_timer_without_input_do_not_create_empty_successors() {
        let tasks = SharedTaskRuntime::open(MemoryStore::new()).unwrap();
        tasks
            .register_task(AGENT_DRAIN_KIND, crate::agent_task::AGENT_DRAIN_VERSION)
            .unwrap();
        let wake = Arc::new(Notify::new());
        let (_tx, rx) = watch::channel(false);
        let mut driver = AgentLifecycle::new(Some(tasks.clone()), wake, rx);
        let mut agent = Agent::new(Box::new(UnusedModel));
        driver.drive_next(&mut agent).await.unwrap().unwrap();
        assert_eq!(
            tasks.task("host-agent-drain-0").unwrap().unwrap().status,
            TaskStatus::Terminal
        );
        tasks.requeue_wake().notify_one();
        driver.drive_next(&mut agent).await.unwrap().unwrap();
        driver.next_wake_ms = Some(0);
        driver.drive_next(&mut agent).await.unwrap().unwrap();
        assert_eq!(tasks.read_tasks().unwrap().len(), 1);
        assert_eq!(driver.next_wake_ms, None);
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn host_agent_task_creation_cas_advances_id_after_conflict() {
        use crate::store::DurableStore;

        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-host-create-cas-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let first =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let second =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();

        let mut first_last = None;
        let mut first_next = 0;
        ensure_host_agent_task(&first, &mut first_last, &mut first_next).unwrap();
        assert_eq!(first_last.as_deref(), Some("host-agent-drain-0"));
        assert!(first.abort("host-agent-drain-0").unwrap());

        let mut second_last = None;
        let mut second_next = 0;
        ensure_host_agent_task(&second, &mut second_last, &mut second_next).unwrap();
        assert_eq!(second_last.as_deref(), Some("host-agent-drain-1"));
        assert_eq!(second_next, 2);

        let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let records = verifier.task_records().unwrap();
        let zero = records
            .iter()
            .find(|record| record.id == "host-agent-drain-0")
            .unwrap();
        assert!(
            zero.abort_requested,
            "冲突创建不得用全新的 Pending 记录覆盖甲的 abort"
        );
        assert!(records
            .iter()
            .any(|record| record.id == "host-agent-drain-1"));

        drop(first);
        drop(second);
        drop(verifier);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }
}
