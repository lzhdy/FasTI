//! 外部调用者只实现任务事务和快照，不提供会话账本或队列。
use fasthi_loop::agent_task::AgentLifecycle;
use fasthi_loop::store::{DurableStore, MemoryStore, Snapshot, StoreTx};
use fasthi_loop::task_store::{StoreError, TaskSnapshot, TaskStore, TaskTx};
use fasthi_loop::{
    drain_ready, drain_ready_with_cancellation, Agent, CancelToken, DoneReason, FakeClock, Model,
    ModelError, ModelEvent, ModelRequest, ModelStream, SharedTaskRuntime, TaskExecution,
    TaskExecutor, TaskInvocationCancellation, TaskOutcome, TaskProgress, TaskRecord, TaskStatus,
    TaskTable, AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION,
};
use serde_json::json;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::{watch, Notify};

#[derive(Default, Clone)]
struct Rows(BTreeMap<String, TaskRecord>);

impl TaskTx for Rows {
    fn task_record(&mut self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        Ok(self.0.get(id).cloned())
    }

    fn put_task(&mut self, record: TaskRecord) -> Result<(), StoreError> {
        self.0.insert(record.id.clone(), record);
        Ok(())
    }
}

#[derive(Default, Clone)]
struct TasksOnly(Rc<RefCell<Rows>>);

impl TaskStore for TasksOnly {
    fn task_snapshot(&self) -> Result<TaskSnapshot, StoreError> {
        Ok(TaskSnapshot {
            tasks: self.0.borrow().0.values().cloned().collect(),
        })
    }

    fn commit_tasks<R>(
        &mut self,
        work: impl FnOnce(&mut dyn TaskTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        let mut draft = self.0.borrow().clone();
        let result = work(&mut draft)?;
        self.0.replace(draft);
        Ok(result)
    }
}

struct Job;

impl TaskExecutor for Job {
    async fn execute(
        &mut self,
        task: TaskRecord,
        progress: &mut TaskProgress<'_>,
    ) -> TaskExecution {
        if task.checkpoint.is_none() {
            assert_eq!(task.restarts, 1);
            assert!(progress.checkpoint(json!({"phase":"running"})).unwrap());
            TaskExecution::Sleep {
                until_ms: 10,
                checkpoint: json!({"phase":"resume"}),
            }
        } else {
            assert_eq!(task.restarts, 0);
            assert_eq!(task.checkpoint, Some(json!({"phase":"resume"})));
            TaskExecution::Complete(TaskOutcome::Completed { result: json!(42) })
        }
    }
}

#[tokio::test]
async fn task_only_recovery_sleep_and_borrowed_drains_share_the_same_records() {
    let mut store = TasksOnly::default();
    let runtime = SharedTaskRuntime::open(store.clone()).unwrap();
    runtime.register_task("task", 1).unwrap();
    store
        .commit_tasks(|tx| tx.put_task(TaskRecord::pending("job")))
        .unwrap();
    assert_eq!(
        runtime.read_task("job").unwrap().unwrap().status,
        TaskStatus::Pending
    );
    assert!(runtime.read_tasks().unwrap().is_empty());
    assert_eq!(runtime.discover_external().unwrap(), 1);
    runtime
        .transact(|table| table.reserve_next(0))
        .unwrap()
        .unwrap();
    drop(runtime);

    let runtime = SharedTaskRuntime::open(store.clone()).unwrap();
    runtime.register_task("task", 1).unwrap();
    assert_eq!(runtime.read_task("job").unwrap().unwrap().restarts, 1);
    let report = runtime
        .drain_ready(&mut Job, &FakeClock::new(1))
        .await
        .unwrap();
    assert_eq!(report.sleeps, 1);
    drop(runtime);

    let mut table = TaskTable::open(&mut store).unwrap();
    table.register_task("task", 1);
    let early = drain_ready(&mut table, &mut store, &mut Job, &FakeClock::new(9))
        .await
        .unwrap();
    assert_eq!(early.reserved, 0);
    let due = drain_ready_with_cancellation(
        &mut table,
        &mut store,
        &mut Job,
        &FakeClock::new(10),
        &TaskInvocationCancellation::default(),
    )
    .await
    .unwrap();
    assert_eq!((due.reserved, due.receipts), (1, 1));
    let final_task = SharedTaskRuntime::open(store)
        .unwrap()
        .read_task("job")
        .unwrap()
        .unwrap();
    assert_eq!(final_task.status, TaskStatus::Terminal);
    assert_eq!(
        final_task.outcome,
        Some(TaskOutcome::Completed { result: json!(42) })
    );
}

struct Offline;

impl Model for Offline {
    fn stream<'a>(
        &'a self,
        _: &'a ModelRequest,
        _: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        Ok(Box::pin(futures_util::stream::iter([ModelEvent::Done {
            reason: DoneReason::Stop,
            usage: None,
            replay: vec![],
        }])))
    }
}

#[tokio::test]
async fn task_only_lifecycle_drains_the_agent_and_stops() {
    let store = TasksOnly::default();
    let runtime = SharedTaskRuntime::open(store.clone()).unwrap();
    runtime
        .register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION)
        .unwrap();
    let (stop, rx) = watch::channel(false);
    let mut lifecycle = AgentLifecycle::new(Some(runtime), Arc::new(Notify::new()), rx);
    let mut agent = Agent::new(Box::new(Offline));
    agent.enqueue("hello").unwrap();
    lifecycle.drive_next(&mut agent).await.unwrap().unwrap();
    assert!(agent.inbox_projection().unsettled().is_empty());
    stop.send(true).unwrap();
    assert!(lifecycle.drive_next(&mut agent).await.is_none());
    let records = store.task_snapshot().unwrap().tasks;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].status, TaskStatus::Terminal);
    assert!(matches!(
        records[0].outcome,
        Some(TaskOutcome::Completed { .. })
    ));
}

#[cfg(feature = "host")]
#[tokio::test]
async fn host_accepts_a_task_only_runtime() {
    let runtime = SharedTaskRuntime::open(TasksOnly::default()).unwrap();
    let _host =
        fasthi_loop::Host::with_task_runtime(Agent::new(Box::new(Offline)), runtime).unwrap();
}

#[test]
fn legacy_store_keeps_its_single_record_lookup() {
    struct Legacy(MemoryStore, Cell<usize>);
    impl DurableStore for Legacy {
        fn commit<R>(
            &mut self,
            work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
        ) -> Result<R, StoreError> {
            self.0.commit(work)
        }
        fn replay(&self) -> Snapshot {
            self.0.replay()
        }
        fn task_record(&self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
            self.1.set(self.1.get() + 1);
            self.0.task_record(id)
        }
    }

    fn old_caller<S: DurableStore>(store: &mut S) {
        let runtime = SharedTaskRuntime::open(store).unwrap();
        runtime.transact(|table| table.add_pending("old")).unwrap();
        assert_eq!(
            runtime.read_task("old").unwrap(),
            Some(TaskRecord::pending("old"))
        );
    }

    let mut store = Legacy(MemoryStore::new(), Cell::new(0));
    old_caller(&mut store);
    assert_eq!(store.1.get(), 1);
    assert_eq!(store.replay().tasks, [TaskRecord::pending("old")]);
}
