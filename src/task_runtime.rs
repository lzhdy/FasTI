//! 持久任务的单进程串行执行端口与一轮排空。
//!
//! 每次从 [`TaskTable::reserve_next`] 认领一个任务，经同一 [`TaskStore`] 事务写入
//! Running，再调用 [`TaskExecutor`]；执行器可通过 [`TaskProgress::checkpoint`] 提交
//! Running 进展，最后以 [`TaskExecution::Complete`] 提交 outcome，或以
//! [`TaskExecution::Sleep`] / [`TaskExecution::Wait`] 持久挂起到指定时间或依赖。
//! 执行期间不持有跨 await 的存储事务。
//!
//! 语义是**至少一次执行**，不是 exactly-once：若执行已产生副作用、但进程在回执前
//! 退出，或回执事务失败，重开时 Running 会被 [`TaskTable::open`] 视为切断的执行并
//! 重新排队。当前没有独立持久 invocation 记录、并发执行或跨进程持久 abort watch / 自动
//! 信号；真实 Agent 只解释 next-turn 的 `phase=bind` checkpoint，尚未实现 request / poll /
//! retry 等业务 phase handler。同一进程的 [`SharedTaskRuntime::abort`] 已能先提交持久 abort
//! mark、再取消活动 invocation，底层信号也可经 [`TaskInvocationCancellation`] 按 task id
//! 单独发送。可选常驻 HTTP Host 已驱动窄 agent-drain 路径，并允许显式 id 幂等创建
//! 这一种已接线任务；任意 kind / owner / 依赖图的通用创建 API 与跨进程实时 watch 尚未开放。

use std::cell::{Cell, RefCell, RefMut};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use tokio::sync::{oneshot, Notify};

use serde_json::Value;

use crate::ports::CancelToken;
use crate::scheduler::{
    Clock, StartupAbort, TaskCreationSchedule, TaskOutcome, TaskRecord, TaskStatus, TaskTable,
    WaitMode,
};
use crate::task_store::{StoreError, TaskSnapshot, TaskStore, TaskTx};
use crate::types::CancelSource;

/// 等待唤醒与活动 invocation 共用同一发现周期，跳过初始 tick，避免补跑积压。
pub(crate) fn discovery_interval() -> tokio::time::Interval {
    const PERIOD: std::time::Duration = std::time::Duration::from_secs(1);
    let mut interval = tokio::time::interval(PERIOD);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.reset_after(PERIOD);
    interval
}

/// 执行器在一次 invocation 中可使用的持久进展句柄。
///
/// 只开放 checkpoint，不允许 kind handler 直接改依赖、取消或终态。每次调用都是一个
/// 短事务；返回 `Ok(false)` 表示 checkpoint 缺少字符串 `phase` 或本地任务已不是匹配的
/// Running attempt，没有记录被修改。若持久记录已被其他写入者推进，则返回
/// [`StoreError::Conflict`]。一旦存储提交失败，错误会粘滞在句柄中，之后的 checkpoint
/// 直接返回原错误，[`drain_ready`] 也不会再写最终 complete 回执。
pub struct TaskProgress<'a> {
    commit_checkpoint: Box<dyn FnMut(Value) -> Result<bool, StoreError> + 'a>,
    failure: Option<StoreError>,
    /// 同 kind 唯一被切断任务的启动提示，供共享执行器冷恢复使用。
    pub(crate) startup_abort: Option<StartupAbort>,
}

impl<'a> TaskProgress<'a> {
    fn with_commit(
        commit_checkpoint: Box<dyn FnMut(Value) -> Result<bool, StoreError> + 'a>,
    ) -> Self {
        TaskProgress {
            commit_checkpoint,
            failure: None,
            startup_abort: None,
        }
    }

    /// 持久保存当前 Running 任务的 checkpoint。不同值会清零 `restarts`，相同值保留
    /// 原计数；相同记录经 `transact` diff 后不会产生数据库写入。
    pub fn checkpoint(&mut self, checkpoint: Value) -> Result<bool, StoreError> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let result = (self.commit_checkpoint)(checkpoint);
        if let Err(error) = &result {
            self.failure = Some(error.clone());
        }
        result
    }
}

/// 一次执行的最终状态提交：写 outcome、睡眠到绝对到期时间，或等待依赖结束。
/// 三种回执互斥；Sleep / Wait 都不是失败，也不会写 `TaskOutcome`。
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskExecution {
    Complete(TaskOutcome),
    Sleep {
        until_ms: u64,
        checkpoint: Value,
    },
    Wait {
        on: Vec<String>,
        mode: WaitMode,
        checkpoint: Value,
    },
}

/// 按 task id 定位当前运行中 invocation 的易失取消表。
///
/// 一张表应只服务一个串行 drain 所有者；登记发生在执行器 future 运行前，执行结束立即
/// 移除。`abort_running` 只发取消信号，不写持久 `abort_requested`：没有活动 invocation
/// 时返回 false，调用方应先持久化 abort 标记，让之后的认领走 abort 语义。
#[derive(Clone, Default)]
pub struct TaskInvocationCancellation {
    active: Arc<Mutex<HashMap<String, Arc<CancelToken>>>>,
}

impl TaskInvocationCancellation {
    pub fn new() -> Self {
        Self::default()
    }

    /// 中断指定 task 的当前执行，以 `Parent` 来源通知模型 / 工具等待。
    /// 返回 false 表示该 task 当前没有已登记的 invocation，本调用不会预取消下一次执行。
    pub fn abort_running(&self, task_id: &str) -> bool {
        let token = {
            let active = self
                .active
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            active.get(task_id).cloned()
        };
        token.is_some_and(|token| {
            token.cancel_by(CancelSource::Parent);
            true
        })
    }

    fn activate(&self, task_id: String, token: Option<CancelToken>) -> Option<ActiveInvocation> {
        let token = token?;
        let mut active = self
            .active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let token = Arc::new(token);
        active.insert(task_id.clone(), token.clone());
        // 在共享表可见后、执行器 future 启动前清理上一轮 local 取消。abort_running 必须
        // 先取得同一把锁才能 clone token，因此不会出现“信号已返回 true 又被启动复位清掉”。
        token.reset_local();
        drop(active);
        Some(ActiveInvocation {
            task_id,
            token,
            cancellation: self.clone(),
        })
    }
}

struct ActiveInvocation {
    task_id: String,
    token: Arc<CancelToken>,
    cancellation: TaskInvocationCancellation,
}

impl Drop for ActiveInvocation {
    fn drop(&mut self) {
        let mut active = self
            .cancellation
            .active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // 与 pi #end 的对象身份检查一致：旧 attempt / 旧 invocation 的 guard
        // 不得删掉同 task 新登记的取消入口。
        if active
            .get(&self.task_id)
            .is_some_and(|current| Arc::ptr_eq(current, &self.token))
        {
            active.remove(&self.task_id);
        }
    }
}

/// 具体 kind 的离线执行端口。实现者负责解释 `kind`、`version` 和启动时传入的
/// `checkpoint`，并把业务失败映射为 [`TaskOutcome::Failed`] / [`TaskOutcome::Faulted`]；
/// 持久进展只能经 `progress` 提交，不直接持有调度表或存储。
pub trait TaskExecutor {
    /// 当前执行器使用的本次 drive local 取消层。返回 None 的 kind 不接受运行中信号。
    /// [`drain_ready`] 在登记后、`execute` 前复位一次该 token；`execute` 不得再次复位，
    /// 否则会清掉登记后刚到达的取消。
    fn cancellation_token(&self) -> Option<CancelToken> {
        None
    }

    fn execute(
        &mut self,
        task: TaskRecord,
        progress: &mut TaskProgress<'_>,
    ) -> impl Future<Output = TaskExecution>;
}

/// 一轮 [`drain_ready`] 的计数。`reserved` 是实际置为 Running 并交给执行器的次数；
/// `receipts` 是已被状态机接受且事务提交的回执数，不代表全部到达 Terminal
/// （有子任务的任务可能停在 Completing）。
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DrainReport {
    pub reserved: usize,
    pub receipts: usize,
    pub sleeps: usize,
    pub waits: usize,
}

struct AbortCommand {
    id: String,
    receipt: Option<oneshot::Sender<Result<bool, String>>>,
}

/// 可跨线程投递的 task abort 意图。生产者不接触任务表或存储；真正的持久提交由
/// 运行时所在的单写者线程在 drain 安全点完成。意图只在内存中，崩溃即丢失，不是持久命令表。
#[derive(Clone, Default)]
pub struct TaskAbortHandle {
    pending: Arc<Mutex<VecDeque<AbortCommand>>>,
    wake: Arc<Notify>,
}

impl TaskAbortHandle {
    /// 请求中止一个 task。重复 id 保持幂等；未知 / 终态 id 在消费时由任务表返回 false。
    pub fn request_abort(&self, id: impl Into<String>) {
        self.push(AbortCommand {
            id: id.into(),
            receipt: None,
        });
    }

    /// 投递 abort 并等待持久事务结果。`Ok(false)` 表示未知 / 终态等未接受情况；
    /// `Err` 是供进程内诊断的错误文本，HTTP 层不得原样发给远端。
    pub fn request_abort_with_receipt(
        &self,
        id: impl Into<String>,
    ) -> oneshot::Receiver<Result<bool, String>> {
        let (sender, receiver) = oneshot::channel();
        self.push(AbortCommand {
            id: id.into(),
            receipt: Some(sender),
        });
        receiver
    }

    fn push(&self, command: AbortCommand) {
        self.pending
            .lock()
            .expect("task abort 意图锁中毒")
            .push_back(command);
        self.wake.notify_one();
    }

    fn pop(&self) -> Option<AbortCommand> {
        self.pending
            .lock()
            .expect("task abort 意图锁中毒")
            .pop_front()
    }

    fn push_front(&self, command: AbortCommand) {
        self.pending
            .lock()
            .expect("task abort 意图锁中毒")
            .push_front(command);
        self.wake.notify_one();
    }

    async fn wait(&self) -> AbortCommand {
        loop {
            let notified = self.wake.notified();
            if let Some(command) = self.pop() {
                return command;
            }
            notified.await;
            if let Some(command) = self.pop() {
                return command;
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateTaskRequest {
    pub id: String,
    pub kind: String,
    pub owner: Option<String>,
    pub until_ms: Option<u64>,
    pub waiting_on: Vec<String>,
    pub wait_mode: WaitMode,
    pub input: Value,
    /// 仅新建时生效；省略时保留 FastTI 的既有默认：无 owner 根任务为后台，
    /// owned 子任务为前台。显式值在同 id 回放时参与冲突检查。
    pub background: Option<bool>,
    /// 创建者是否不能在新 Host 重启后继续等待该任务；省略为 false。
    /// 显式值在同 id 回放时参与冲突检查。
    pub abandon_on_restart: Option<bool>,
}

struct CreateTaskCommand {
    request: CreateTaskRequest,
    receipt: Option<oneshot::Sender<Result<CreateTaskOutcome, String>>>,
}

/// owner 不允许承接新后代的原因。新建 id 尚不存在，因此自引用 / 环等同于未知 owner。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OwnerRejection {
    Unknown,
    Completing,
    Terminal,
    AbortRequested,
}

/// 外部创建任务的事务结果。`Existing` 是同 id 同 kind、且本次未指定不同 owner /
/// background 的幂等回放；各 Conflict 返回原记录，调用方不得覆盖它。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateTaskOutcome {
    Created(TaskRecord),
    Existing(TaskRecord),
    KindConflict(TaskRecord),
    InputConflict(TaskRecord),
    OwnerConflict(TaskRecord),
    BackgroundConflict(TaskRecord),
    AbandonOnRestartConflict(TaskRecord),
    CreationScheduleConflict(TaskRecord),
    OwnerRejected {
        owner: String,
        reason: OwnerRejection,
    },
    WaitRejected,
}

/// 可跨线程投递的 task 创建意图。与 abort 一样，生产者不直接接触任务表；
/// 持久事务由运行时所在的单写者线程执行。意图只在内存中，崩溃即丢失。
#[derive(Clone, Default)]
pub struct TaskCreateHandle {
    pending: Arc<Mutex<VecDeque<CreateTaskCommand>>>,
    wake: Arc<Notify>,
}

impl TaskCreateHandle {
    pub fn request_create_with_receipt(
        &self,
        id: impl Into<String>,
        kind: impl Into<String>,
        owner: Option<String>,
        until_ms: Option<u64>,
    ) -> oneshot::Receiver<Result<CreateTaskOutcome, String>> {
        self.request_create_wait_with_receipt(id, kind, owner, until_ms, Vec::new(), WaitMode::All)
    }

    pub fn request_create_wait_with_receipt(
        &self,
        id: impl Into<String>,
        kind: impl Into<String>,
        owner: Option<String>,
        until_ms: Option<u64>,
        waiting_on: Vec<String>,
        wait_mode: WaitMode,
    ) -> oneshot::Receiver<Result<CreateTaskOutcome, String>> {
        self.request_create(CreateTaskRequest {
            id: id.into(),
            kind: kind.into(),
            owner,
            until_ms,
            waiting_on,
            wait_mode,
            input: Value::Null,
            background: None,
            abandon_on_restart: None,
        })
    }

    pub fn request_create(
        &self,
        request: CreateTaskRequest,
    ) -> oneshot::Receiver<Result<CreateTaskOutcome, String>> {
        let (sender, receiver) = oneshot::channel();
        self.pending
            .lock()
            .expect("task 创建意图锁中毒")
            .push_back(CreateTaskCommand {
                request,
                receipt: Some(sender),
            });
        self.wake.notify_one();
        receiver
    }

    fn pop(&self) -> Option<CreateTaskCommand> {
        self.pending
            .lock()
            .expect("task 创建意图锁中毒")
            .pop_front()
    }

    async fn wait(&self) -> CreateTaskCommand {
        loop {
            let notified = self.wake.notified();
            if let Some(command) = self.pop() {
                return command;
            }
            notified.await;
            if let Some(command) = self.pop() {
                return command;
            }
        }
    }
}

/// 单任务持久读句柄。与跨线程快照不同，它在 Host 的单写者线程上借用存储；
/// 只能执行短只读查询，不能在模型 / 工具 await 期间持有。
type TaskReadFn = dyn Fn(&str) -> Result<Option<TaskRecord>, StoreError>;
type TaskListReadFn = dyn Fn() -> Result<Vec<TaskRecord>, StoreError>;

#[derive(Clone)]
pub struct TaskReadHandle {
    read: Rc<TaskReadFn>,
    list: Rc<TaskListReadFn>,
}

impl TaskReadHandle {
    pub fn get(&self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        (self.read)(id)
    }

    pub fn list(&self) -> Result<Vec<TaskRecord>, StoreError> {
        (self.list)()
    }
}

/// 可跨线程 Clone 的任务记录只读快照。它由单写者 runtime 在成功事务、发现新任务及
/// attempt 冲突后的单任务重载时刷新，不代表能自动看到外部进程对其他已有记录的修改。
#[derive(Clone, Default)]
pub struct TaskQueryHandle {
    records: Arc<Mutex<HashMap<String, TaskRecord>>>,
}

impl TaskQueryHandle {
    pub fn get(&self, id: &str) -> Option<TaskRecord> {
        self.records
            .lock()
            .expect("任务查询快照锁中毒")
            .get(id)
            .cloned()
    }

    /// 当前 Running 的指定 kind 任务 id。单写者 drain 串行执行，正常最多一个。
    pub fn running_id(&self, kind: &str) -> Option<String> {
        self.records
            .lock()
            .expect("任务查询快照锁中毒")
            .values()
            .find(|record| record.kind == kind && record.status == TaskStatus::Running)
            .map(|record| record.id.clone())
    }

    /// 返回数字后缀最大的指定前缀任务；非数字后缀不参与。
    /// 供 Host 重开时恢复 `host-agent-drain-N` 游标，避免从 0 重新建号。
    pub fn latest_numeric_suffix(&self, prefix: &str) -> Option<(String, u64)> {
        let records = self.records.lock().expect("任务查询快照锁中毒");
        records
            .values()
            .filter_map(|record| {
                let number = record.id.strip_prefix(prefix)?.parse::<u64>().ok()?;
                Some((number, record.id.clone()))
            })
            .max_by_key(|(number, _)| *number)
            .map(|(number, id)| (id, number))
    }

    /// 按 id 字典序返回过滤后的任务，最多 `limit` 条。调用方可请求 `limit + 1`
    /// 判断是否还有下一页；`after_id` 是排他游标，不要求仍存在于快照中。
    pub fn list(
        &self,
        after_id: Option<&str>,
        kind: Option<&str>,
        status: Option<TaskStatus>,
        limit: usize,
    ) -> Vec<TaskRecord> {
        let records = self.records.lock().expect("任务查询快照锁中毒");
        let mut filtered: Vec<TaskRecord> = records
            .values()
            .filter(|record| {
                after_id.is_none_or(|after| record.id.as_str() > after)
                    && kind.is_none_or(|kind| record.kind == kind)
                    && status.is_none_or(|status| record.status == status)
            })
            .cloned()
            .collect();
        filtered.sort_unstable_by(|left, right| left.id.cmp(&right.id));
        filtered.truncate(limit);
        filtered
    }

    fn replace(&self, table: &TaskTable) {
        let mut records = self.records.lock().expect("任务查询快照锁中毒");
        records.clear();
        records.extend(
            table
                .records()
                .map(|record| (record.id.clone(), record.clone())),
        );
    }
}

fn is_external_abort_request(local: &TaskRecord, external: &TaskRecord) -> bool {
    matches!(
        local.status,
        TaskStatus::Pending
            | TaskStatus::Sleeping
            | TaskStatus::Waiting
            | TaskStatus::Running
            | TaskStatus::Completing
    ) && !local.abort_requested
        && external.abort_requested
        && external.abort_reason.is_none()
}

/// 单写者共享的任务表与存储。只在同步事务期间临时借用内部 `RefCell`，因此执行器
/// await 模型 / 工具时，同一线程仍可通过 clone 句柄提交 checkpoint / abort 等命令；
/// 其他线程只可通过 [`TaskAbortHandle`] 投递 id，不能直接访问 `Rc<RefCell<_>>`。
pub struct SharedTaskRuntime<S: TaskStore, T = TaskTable> {
    tasks: Rc<RefCell<T>>,
    store: Rc<RefCell<S>>,
    query: TaskQueryHandle,
    cancellation: TaskInvocationCancellation,
    abort_requests: TaskAbortHandle,
    create_requests: TaskCreateHandle,
    requeue_wake: Arc<Notify>,
    reconcile_pending: Rc<Cell<bool>>,
}

impl<S: TaskStore, T> Clone for SharedTaskRuntime<S, T> {
    fn clone(&self) -> Self {
        Self {
            tasks: self.tasks.clone(),
            store: self.store.clone(),
            query: self.query.clone(),
            cancellation: self.cancellation.clone(),
            abort_requests: self.abort_requests.clone(),
            create_requests: self.create_requests.clone(),
            requeue_wake: Arc::clone(&self.requeue_wake),
            reconcile_pending: Rc::clone(&self.reconcile_pending),
        }
    }
}

impl<S: TaskStore> SharedTaskRuntime<S, TaskTable> {
    /// 打开任务表并恢复切断的 Running 记录；kind 注册仍须在每次启动时重新发布。
    pub fn open(mut store: S) -> Result<Self, StoreError> {
        let tasks = TaskTable::open(&mut store)?;
        Ok(Self::new(tasks, store))
    }

    pub fn new(tasks: TaskTable, store: S) -> Self {
        Self::with_cancellation(tasks, store, TaskInvocationCancellation::new())
    }
}

impl<S: TaskStore, T: std::borrow::BorrowMut<TaskTable>> SharedTaskRuntime<S, T> {
    /// 复用外部取消表；供旧调用方把命令句柄与 drain 指向同一运行时。
    /// `T` 可以是 TaskTable 或 `&mut TaskTable`，后者用于保留旧函数的所有权签名。
    pub fn with_cancellation(tasks: T, store: S, cancellation: TaskInvocationCancellation) -> Self {
        let tasks = Rc::new(RefCell::new(tasks));
        let query = TaskQueryHandle::default();
        query.replace(table_mut(&mut *tasks.borrow_mut()));
        Self {
            tasks,
            store: Rc::new(RefCell::new(store)),
            query,
            cancellation,
            abort_requests: TaskAbortHandle::default(),
            create_requests: TaskCreateHandle::default(),
            requeue_wake: Arc::new(Notify::new()),
            reconcile_pending: Rc::new(Cell::new(false)),
        }
    }

    /// 取得可跨线程读取本运行时已发布任务快照的句柄。
    pub fn query_handle(&self) -> TaskQueryHandle {
        self.query.clone()
    }

    /// 回执冲突耗尽且当前 attempt 成功重排后发出的一次性进程内唤醒。
    pub fn requeue_wake(&self) -> &Arc<Notify> {
        &self.requeue_wake
    }

    /// 注册 kind/version；这是内存配置，不写持久任务事务。
    pub fn register_task(
        &self,
        kind: impl Into<String>,
        version: u32,
    ) -> Result<Option<u32>, StoreError> {
        let mut tasks = borrow_runtime(&self.tasks)?;
        Ok(table_mut(&mut *tasks).register_task(kind, version))
    }

    /// 执行一次短事务；返回值在提交成功后才交给调用方。不得在闭包内 await。
    pub fn transact<R>(&self, work: impl FnOnce(&mut TaskTable) -> R) -> Result<R, StoreError> {
        let mut tasks = borrow_runtime(&self.tasks)?;
        let mut store = borrow_runtime(&self.store)?;
        let result = table_mut(&mut *tasks).transact(&mut *store, work);
        if result.is_ok() {
            self.query.replace(table_mut(&mut *tasks));
        }
        result
    }

    pub(crate) fn transact_checked<R>(
        &self,
        work: impl FnOnce(&mut TaskTable) -> R,
    ) -> Result<R, StoreError> {
        let mut tasks = borrow_runtime(&self.tasks)?;
        let mut store = borrow_runtime(&self.store)?;
        let result = table_mut(&mut *tasks).transact_checked(&mut *store, work);
        if result.is_ok() {
            self.query.replace(table_mut(&mut *tasks));
        }
        result
    }

    fn transact_external_abort<R>(
        &self,
        id: &str,
        work: impl FnOnce(&mut TaskTable) -> R,
    ) -> Result<R, StoreError> {
        let mut tasks = borrow_runtime(&self.tasks)?;
        let mut store = borrow_runtime(&self.store)?;
        let result = table_mut(&mut *tasks).transact_external_abort(&mut *store, id, work);
        if result.is_ok() {
            self.query.replace(table_mut(&mut *tasks));
        }
        result
    }

    fn transact_reserve<R>(&self, work: impl FnOnce(&mut TaskTable) -> R) -> Result<R, StoreError> {
        self.transact_checked(work)
    }

    /// 读取查询快照中数字后缀最大的指定前缀任务。
    pub fn latest_numeric_suffix(&self, prefix: &str) -> Option<(String, u64)> {
        self.query.latest_numeric_suffix(prefix)
    }

    /// 读取一条任务记录；若当前正处于同步事务，返回后端忙错误而不是 panic。
    pub fn task(&self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        let mut tasks = borrow_runtime(&self.tasks)?;
        Ok(table_mut(&mut *tasks).get(id).cloned())
    }

    /// 单任务查询优先读取已提交存储，避免外部写者的修改等待低频 discovery。
    /// 已知本地任务只应用 discovery 同样接受的 Terminal / Completing / 普通 abort 请求，
    /// 不直接暴露外部对 version、checkpoint 等字段的任意改写；未知 id 可返回持久原始记录，
    /// 但不会因此进入调度表。存储中不存在时回退本地表，兼容尚未持久化的内存任务。
    /// 本方法不合并或覆盖调度表，也不发送 abort 信号；读取失败明确报错，不冒充最新值。
    pub fn read_task(&self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        let external = self
            .store
            .try_borrow()
            .map_err(|_| {
                StoreError::Backend("任务运行时正在执行同步存储事务或被只读借用".to_string())
            })?
            .task_by_id(id)?;
        let mut tasks = borrow_runtime(&self.tasks)?;
        let table = table_mut(&mut *tasks);
        let Some(local) = table.get(id).cloned() else {
            return Ok(external);
        };
        Ok(Some(Self::project_known_task_read(table, local, external)))
    }

    /// 列表查询使用同一份已提交任务集做窄投影；只返回本地已知 id，不借列表发现
    /// 未知活跃任务。调用方必须先应用投影，再按 status / kind / after_id 过滤和分页。
    pub fn read_tasks(&self) -> Result<Vec<TaskRecord>, StoreError> {
        let external = self
            .store
            .try_borrow()
            .map_err(|_| {
                StoreError::Backend("任务运行时正在执行同步存储事务或被只读借用".to_string())
            })?
            .task_snapshot()?
            .tasks;
        let external: HashMap<String, TaskRecord> = external
            .into_iter()
            .map(|record| (record.id.clone(), record))
            .collect();
        let mut tasks = borrow_runtime(&self.tasks)?;
        let table = table_mut(&mut *tasks);
        Ok(table
            .records()
            .map(|local| {
                let external = external.get(local.id.as_str()).cloned();
                Self::project_known_task_read(table, local.clone(), external)
            })
            .collect())
    }

    fn project_known_task_read(
        table: &TaskTable,
        local: TaskRecord,
        external: Option<TaskRecord>,
    ) -> TaskRecord {
        let Some(external) = external else {
            return local;
        };
        if local.status != TaskStatus::Terminal && external.status == TaskStatus::Terminal {
            return external;
        }
        if external.status == TaskStatus::Completing
            && external.outcome.is_some()
            && table.can_apply_completing(&local.id)
        {
            return external;
        }
        if is_external_abort_request(&local, &external) {
            let mut view = local;
            view.abort_requested = true;
            return view;
        }
        local
    }

    pub fn read_handle(&self) -> TaskReadHandle
    where
        S: 'static,
        T: 'static,
    {
        let read = self.clone();
        let list = self.clone();
        TaskReadHandle {
            read: Rc::new(move |id| read.read_task(id)),
            list: Rc::new(move || list.read_tasks()),
        }
    }

    /// 冲突后从已提交存储窄重载一个已知任务。未知 id 不导入，读取失败不改动本地表；
    /// 返回是否实际替换。这不是外部依赖 / owner 图或其他任务的全量同步。
    pub fn reload_task(&self, id: &str) -> Result<bool, StoreError> {
        self.reload_task_inner(id, false)
    }

    fn reload_task_for_create(&self, id: &str) -> Result<bool, StoreError> {
        self.reload_task_inner(id, true)
    }

    fn reload_task_inner(&self, id: &str, import_unknown: bool) -> Result<bool, StoreError> {
        let record = self
            .store
            .try_borrow()
            .map_err(|_| {
                StoreError::Backend("任务运行时正在执行同步存储事务或被只读借用".to_string())
            })?
            .task_snapshot()?
            .tasks
            .into_iter()
            .find(|record| record.id == id);
        let Some(record) = record else {
            return Ok(false);
        };
        let mut tasks = borrow_runtime(&self.tasks)?;
        let table = table_mut(&mut *tasks);
        let replaced = if import_unknown {
            table.import_record(record);
            true
        } else {
            table.replace_known(record)
        };
        if replaced {
            self.query.replace(table);
        }
        Ok(replaced)
    }

    /// 读取存储并发现外部变化：导入本进程尚未见过的 Pending / Sleeping、直接依赖均已
    /// 加载的 Waiting 与 Terminal，并为候选及未知 Terminal 递归补齐缺失 owner 祖先；仅作为 owner 图节点
    /// 导入的外部 Running 可在远端 Waiting 且依赖齐全时窄升级。已知 Pending / Sleeping /
    /// Waiting 以及 `graph_only_running` 可窄升级为已持有 outcome 的外部 Completing，以及时
    /// 参与 FailFast / owner 收尾；已知非终态任务新增的普通 abort、外部已经写入的 Terminal
    /// 结果也会合并。其他活跃 checkpoint / outcome 不整体导入。Terminal / Completing 导入后
    /// 执行本地图对账，失败待办会在后续发现轮次重试。
    /// 返回导入、终态 / Completing 替换与接受 abort 的总数。Running abort 成功提交后会通知当前
    /// invocation。这不是多写者冲突解决或实时 watch。
    pub fn discover_external(&self) -> Result<usize, StoreError> {
        let records = {
            let store = borrow_runtime(&self.store)?;
            store.task_snapshot()?.tasks
        };
        let mut abort_ids = Vec::new();
        let mut terminal_records = Vec::new();
        let mut completing_records = Vec::new();
        let (imported, terminal_imported, completing_imported) = {
            let mut tasks = borrow_runtime(&self.tasks)?;
            let table = table_mut(&mut *tasks);
            for record in &records {
                let Some(local) = table.get(&record.id) else {
                    // 新建后在两次发现之间已经终结的任务也必须保留终态，否则查询、
                    // 等待图与 owner reconcile 会永远缺少这个节点。
                    if record.status == TaskStatus::Terminal {
                        terminal_records.push(record.clone());
                    }
                    continue;
                };
                if local.status != TaskStatus::Terminal && record.status == TaskStatus::Terminal {
                    terminal_records.push(record.clone());
                }
                if record.status == TaskStatus::Completing
                    && record.outcome.is_some()
                    && table.can_apply_completing(&record.id)
                {
                    // 无本地 invocation 的快照可提前获得 outcome，以触发 FailFast / owner
                    // 收尾；真实 Running 仍可能属于本进程活动执行，不覆盖。
                    completing_records.push(record.clone());
                }
                if is_external_abort_request(local, record) {
                    abort_ids.push(record.id.clone());
                }
            }
            let mut terminal_imported = 0;
            for record in terminal_records {
                let imported = if table.get(&record.id).is_some() {
                    usize::from(table.replace_known(record))
                } else {
                    table.import_terminal_with_owner_chain(record, &records)
                };
                terminal_imported += imported;
            }
            let mut completing_imported = 0;
            for record in completing_records {
                if table.replace_known(record) {
                    completing_imported += 1;
                }
            }
            let imported = table.import_new(records);
            if imported > 0 || terminal_imported > 0 || completing_imported > 0 {
                self.query.replace(table);
            }
            (imported, terminal_imported, completing_imported)
        };
        let mut changed = imported + terminal_imported + completing_imported;
        if imported > 0 || terminal_imported > 0 || completing_imported > 0 {
            // 新 Waiting 可能首次把 FailFast 边带入本地图；新 Pending / Sleeping 也可能
            // 是 abort 所有者的后代。即使没有新的 Terminal，也要跑一次幂等图对账。
            self.reconcile_pending.set(true);
        }
        for id in abort_ids {
            if self.abort_external(&id)? {
                changed += 1;
            }
        }
        if self.reconcile_pending.get() {
            let result = self.transact_checked(|tasks| tasks.reconcile());
            if let Err(error) = &result {
                if let Some(conflict_id) = error.conflict_task_id() {
                    let _ = self.reload_task(conflict_id);
                }
            }
            result?;
            self.reconcile_pending.set(false);
        }
        Ok(changed)
    }

    /// 最早仍未到期的 Sleeping 时刻；只持有同步任务表借用，不访问存储或跨 await。
    pub fn next_wake(&self, now_ms: u64) -> Result<Option<u64>, StoreError> {
        let mut tasks = borrow_runtime(&self.tasks)?;
        Ok(table_mut(&mut *tasks).next_wake(now_ms))
    }

    /// 先持久提交普通 abort mark，成功后才向活动 invocation 发信号。
    /// 未知 / 终态任务返回 false，不发信号；存储事务失败时保留旧表且不发信号。
    pub fn abort(&self, id: &str) -> Result<bool, StoreError> {
        self.abort_inner(id, false)
    }

    /// 外部写者已经持久化目标 abort 时，只合并本地状态与级联，不回写目标整行。
    fn abort_external(&self, id: &str) -> Result<bool, StoreError> {
        self.abort_inner(id, true)
    }

    fn abort_inner(&self, id: &str, external: bool) -> Result<bool, StoreError> {
        let mut newly_unmarked = HashSet::new();
        let mut affected = Vec::new();
        let work = |tasks: &mut TaskTable| {
            newly_unmarked.extend(
                tasks
                    .records()
                    .filter(|record| !record.abort_requested)
                    .map(|record| record.id.clone()),
            );
            let accepted = tasks.request_abort(id);
            if accepted {
                affected.extend(
                    tasks
                        .records()
                        .filter(|record| {
                            record.id == id
                                || (record.abort_requested && newly_unmarked.contains(&record.id))
                        })
                        .map(|record| record.id.clone()),
                );
            }
            accepted
        };
        let result = if external {
            self.transact_external_abort(id, work)
        } else {
            self.transact_checked(work)
        };
        if let Err(error) = &result {
            if let Some(conflict_id) = error.conflict_task_id() {
                let _ = self.reload_task(conflict_id);
            }
        }
        let accepted = result?;
        if accepted {
            // request_abort 会级联修改整棵普通前台 owner 子树；串行 drain 中真正在跑的
            // 可能是其中任一子任务，因此所有本轮新标记（以及重复请求的目标）都要发信号。
            for task_id in affected {
                self.cancellation.abort_running(&task_id);
            }
        }
        Ok(accepted)
    }

    /// 取得可跨线程 clone 的易失 abort 命令句柄；实际提交仍发生在 drain 所在线程。
    pub fn abort_handle(&self) -> TaskAbortHandle {
        self.abort_requests.clone()
    }

    pub fn create_handle(&self) -> TaskCreateHandle {
        self.create_requests.clone()
    }

    /// 等待并处理一条创建命令，向提交方回送原有回执。返回 true 时驱动方应唤醒队列。
    /// 等待时不借用存储，取出命令后到发送回执之间没有挂起点。
    pub async fn process_next_create(&self) -> bool {
        let command = self.create_requests.wait().await;
        let result = self.create_task_from_request(&command.request);
        let should_wake = result.is_ok();
        if let Some(receipt) = command.receipt {
            let _ = receipt.send(result.map_err(|error| error.to_string()));
        }
        should_wake
    }

    pub fn create_pending(&self, id: &str, kind: &str) -> Result<CreateTaskOutcome, StoreError> {
        self.create_pending_owned(id, kind, None)
    }

    /// 以显式 id 创建 Pending task。无 owner 的根任务为后台任务；有 owner 的子任务按 pi
    /// 规则保持前台，使 abort 能继续沿 owner 图传播。owner 必须在同一决策快照中 live 且
    /// 未打 abort；目标 id 与 owner 的旧值都参与 CAS，冲突后窄重载并最多尝试三次。
    /// 同 id 同 kind 且省略 owner（或显式传入相同 owner）时直接回放；显式传入不同
    /// owner 返回冲突，不校验新 owner，也不修改原记录。
    pub fn create_pending_owned(
        &self,
        id: &str,
        kind: &str,
        owner: Option<&str>,
    ) -> Result<CreateTaskOutcome, StoreError> {
        self.create_task_owned(id, kind, owner, None)
    }

    /// 创建任务，并可选地直接进入 Sleeping。`until_ms=Some(0)` 与其他已到期时间会在
    /// 下一次认领时立即就绪；`None` 保持 Pending。该时间只在真正新建记录时生效，同 id
    /// 回放不覆盖已有状态，也不比较创建后已经变化的 `until`。
    pub fn create_task_owned(
        &self,
        id: &str,
        kind: &str,
        owner: Option<&str>,
        until_ms: Option<u64>,
    ) -> Result<CreateTaskOutcome, StoreError> {
        self.create_task_wait_owned(id, kind, owner, until_ms, &[], WaitMode::All)
    }

    /// 创建尚未执行、已登记外部依赖的 Waiting task。此时 checkpoint 仍为 `None`；
    /// agent-drain 首次被依赖释放后才绑定当前 turn，不能把创建前等待误当成一次
    /// Running 执行期 Wait。依赖图先从持久快照补载，相关记录旧值与目标 / owner 一并
    /// 进入创建 CAS；未知依赖、环和 FailFast 非 owned 依赖在写入新行前拒绝。
    pub fn create_task_wait_owned(
        &self,
        id: &str,
        kind: &str,
        owner: Option<&str>,
        until_ms: Option<u64>,
        waiting_on: &[String],
        wait_mode: WaitMode,
    ) -> Result<CreateTaskOutcome, StoreError> {
        self.create_task_from_request(&CreateTaskRequest {
            id: id.to_string(),
            kind: kind.to_string(),
            owner: owner.map(str::to_string),
            until_ms,
            waiting_on: waiting_on.to_vec(),
            wait_mode,
            input: Value::Null,
            background: None,
            abandon_on_restart: None,
        })
    }

    /// 同 [`Self::create_task_wait_owned`]，并从统一请求对象保存不可变输入。
    /// 同 id 回放时 input 也必须完全一致；依赖、owner 与 CAS 重试语义不变。
    pub fn create_task_from_request(
        &self,
        request: &CreateTaskRequest,
    ) -> Result<CreateTaskOutcome, StoreError> {
        let id = request.id.as_str();
        let kind = request.kind.as_str();
        let owner = request.owner.as_deref();
        let until_ms = request.until_ms;
        let waiting_on = &request.waiting_on;
        let wait_mode = request.wait_mode;
        let input = &request.input;
        let background = request.background;
        let abandon_on_restart = request.abandon_on_restart;
        let creation_schedule = TaskCreationSchedule {
            until_ms,
            waiting_on: waiting_on.clone(),
            wait_mode,
        };
        const MAX_CREATE_ATTEMPTS: usize = 3;
        for attempt in 0..MAX_CREATE_ATTEMPTS {
            let mut tasks = borrow_runtime(&self.tasks)?;
            let mut store = borrow_runtime(&self.store)?;
            let wait_read_ids = if waiting_on.is_empty() {
                Vec::new()
            } else {
                prepare_wait_graph(table_mut(&mut *tasks), &mut *store, waiting_on)?
            };
            let result = table_mut(&mut *tasks).transact_create(
                &mut *store,
                id,
                owner,
                &wait_read_ids,
                |table| {
                    if let Some(existing) = table.get(id) {
                        if existing.kind != kind {
                            return CreateTaskOutcome::KindConflict(existing.clone());
                        }
                        if existing.input != *input {
                            return CreateTaskOutcome::InputConflict(existing.clone());
                        }
                        if let Some(expected_owner) = owner {
                            if existing.owner.as_deref() != Some(expected_owner) {
                                return CreateTaskOutcome::OwnerConflict(existing.clone());
                            }
                        }
                        if let Some(expected_background) = background {
                            if existing.background != expected_background {
                                return CreateTaskOutcome::BackgroundConflict(existing.clone());
                            }
                        }
                        if let Some(expected_abandon) = abandon_on_restart {
                            if existing.abandon_on_restart != expected_abandon {
                                return CreateTaskOutcome::AbandonOnRestartConflict(
                                    existing.clone(),
                                );
                            }
                        }
                        if let Some(initial) = existing.creation_schedule.as_ref() {
                            let until_changed = until_ms.is_some() && initial.until_ms != until_ms;
                            let waiting_changed = !waiting_on.is_empty()
                                && (initial.waiting_on != *waiting_on
                                    || initial.wait_mode != wait_mode);
                            if until_changed || waiting_changed {
                                return CreateTaskOutcome::CreationScheduleConflict(
                                    existing.clone(),
                                );
                            }
                        }
                        return CreateTaskOutcome::Existing(existing.clone());
                    }
                    if let Some(owner_id) = owner {
                        let rejection = match table.get(owner_id) {
                            None => Some(OwnerRejection::Unknown),
                            Some(parent) if parent.status == TaskStatus::Terminal => {
                                Some(OwnerRejection::Terminal)
                            }
                            Some(parent) if parent.status == TaskStatus::Completing => {
                                Some(OwnerRejection::Completing)
                            }
                            Some(parent) if parent.abort_requested => {
                                Some(OwnerRejection::AbortRequested)
                            }
                            Some(_) => None,
                        };
                        if let Some(reason) = rejection {
                            return CreateTaskOutcome::OwnerRejected {
                                owner: owner_id.to_string(),
                                reason,
                            };
                        }
                    }
                    if until_ms.is_some() && !waiting_on.is_empty() {
                        return CreateTaskOutcome::WaitRejected;
                    }
                    if !waiting_on.is_empty() && !table.new_wait_allowed(id, waiting_on, wait_mode)
                    {
                        return CreateTaskOutcome::WaitRejected;
                    }
                    table.add_pending_kind(
                        id.to_string(),
                        kind.to_string(),
                        owner,
                        background.unwrap_or(owner.is_none()),
                    );
                    {
                        let record = table.get_mut(id).expect("刚创建的 Pending task 必须存在");
                        record.input = input.clone();
                        record.creation_schedule = Some(creation_schedule.clone());
                        record.abandon_on_restart = abandon_on_restart.unwrap_or(false);
                    }
                    if let Some(until_ms) = until_ms {
                        assert!(
                            table.mark_sleeping(id, Some(until_ms)),
                            "刚创建的 Pending task 必须能进入 Sleeping"
                        );
                    }
                    if !waiting_on.is_empty() {
                        assert!(
                            table.mark_waiting(id, waiting_on.iter().cloned(), wait_mode),
                            "刚创建且预检通过的 Pending task 必须能进入 Waiting"
                        );
                    }
                    let record = table
                        .get(id)
                        .expect("刚创建的 Pending task 必须存在")
                        .clone();
                    CreateTaskOutcome::Created(record)
                },
            );
            match result {
                Ok(outcome) => {
                    self.query.replace(table_mut(&mut *tasks));
                    return Ok(outcome);
                }
                Err(error)
                    if attempt + 1 < MAX_CREATE_ATTEMPTS && error.conflict_task_id().is_some() =>
                {
                    drop(store);
                    drop(tasks);
                    self.reload_task_for_create(id)?;
                    if let Some(owner) = owner {
                        self.reload_task_for_create(owner)?;
                    }
                    for read_id in wait_read_ids {
                        self.reload_task_for_create(&read_id)?;
                    }
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("创建任务重试循环最多三次")
    }

    fn settle_abort_command(
        &self,
        mut command: AbortCommand,
        result: Result<bool, StoreError>,
    ) -> Result<bool, StoreError> {
        match &result {
            Ok(accepted) => {
                if let Some(receipt) = command.receipt.take() {
                    let _ = receipt.send(Ok(*accepted));
                }
            }
            Err(error) => {
                let receiver_gone = match command.receipt.take() {
                    Some(receipt) => receipt.send(Err(error.to_string())).is_err(),
                    None => true,
                };
                // 有接收方且已收到失败回执时由调用方决定是否重试；接收方消失或原本
                // 就是 fire-and-forget 时保留命令，避免存储瞬断造成静默丢失。
                if receiver_gone {
                    self.abort_requests.push_front(command);
                }
            }
        }
        result
    }

    fn flush_abort_requests(&self) -> Result<(), StoreError> {
        while let Some(command) = self.abort_requests.pop() {
            let result = self.abort(&command.id);
            self.settle_abort_command(command, result)?;
        }
        Ok(())
    }

    /// 与 [`drain_ready_with_cancellation`] 相同，但在每次事务之间释放共享借用，
    /// 允许同一线程的命令 future 在执行器 await 期间调用 [`Self::abort`]。
    pub async fn drain_ready<E: TaskExecutor>(
        &self,
        executor: &mut E,
        clock: &impl Clock,
    ) -> Result<DrainReport, StoreError> {
        let mut report = DrainReport::default();
        let mut discovery = discovery_interval();
        let mut reserve_conflicts = HashSet::new();
        loop {
            self.flush_abort_requests()?;
            let reservation = self.transact_reserve(|tasks| tasks.reserve_next(clock.now_ms()));
            let task = match reservation {
                Ok(task) => task,
                Err(error) => {
                    let Some(id) = error.conflict_task_id() else {
                        return Err(error);
                    };
                    let id = id.to_string();
                    // 同一 id 重载后仍在认领时冲突，说明外部写入仍在推进；
                    // 返回错误，避免在持续争用中无界忙循环。
                    if !reserve_conflicts.insert(id.clone()) {
                        return Err(error);
                    }
                    let _ = self.reload_task(&id);
                    continue;
                }
            };
            let Some(task) = task else { break };
            reserve_conflicts.clear();
            report.reserved += 1;
            let id = task.id.clone();
            let attempt = task.attempt;
            let task_cell = self.tasks.clone();
            let store_cell = self.store.clone();
            let query = self.query.clone();
            let checkpoint_id = id.clone();
            let startup_abort = {
                let mut tasks = borrow_runtime(&self.tasks)?;
                table_mut(&mut *tasks).startup_abort(&task.kind)
            };
            let mut progress = TaskProgress::with_commit(Box::new(move |checkpoint| {
                let mut tasks = borrow_runtime(&task_cell)?;
                let mut store = borrow_runtime(&store_cell)?;
                let result = table_mut(&mut *tasks).transact_for_attempt(
                    &mut *store,
                    &checkpoint_id,
                    attempt,
                    |table| {
                        table.commit_checkpoint_for_attempt(&checkpoint_id, attempt, checkpoint)
                    },
                );
                if result.is_ok() {
                    query.replace(table_mut(&mut *tasks));
                }
                result
            }));
            progress.startup_abort = startup_abort;
            let mut abort_error = None;
            let mut discovery_error = None;
            let execution = {
                let _active = self
                    .cancellation
                    .activate(id.clone(), executor.cancellation_token());
                let mut execution = Box::pin(executor.execute(task, &mut progress));
                loop {
                    if abort_error.is_some() || discovery_error.is_some() {
                        break execution.await;
                    }
                    let events = async {
                        tokio::select! {
                            command = self.abort_requests.wait() => {
                                futures_util::future::Either::Left(command)
                            }
                            _ = discovery.tick() => {
                                futures_util::future::Either::Right(self.discover_external())
                            }
                        }
                    };
                    match futures_util::future::select(execution, Box::pin(events)).await {
                        futures_util::future::Either::Left((outcome, _)) => break outcome,
                        futures_util::future::Either::Right((event, remaining)) => {
                            execution = remaining;
                            match event {
                                futures_util::future::Either::Left(command) => {
                                    let result = self.abort(&command.id);
                                    if let Err(error) = self.settle_abort_command(command, result) {
                                        abort_error = Some(error);
                                    }
                                }
                                futures_util::future::Either::Right(result) => {
                                    if let Err(error) = result {
                                        discovery_error = Some(error);
                                    }
                                }
                            }
                        }
                    }
                }
            };
            if let Some(error) = progress.failure.take() {
                if matches!(error, StoreError::Conflict { .. }) {
                    let _ = self.reload_task(&id);
                }
                return Err(error);
            }
            if let Some(error) = abort_error {
                return Err(error);
            }
            if let Some(error) = discovery_error {
                return Err(error);
            }
            drop(progress);

            let mut tasks = borrow_runtime(&self.tasks)?;
            let mut store = borrow_runtime(&self.store)?;
            let mut requeued = false;
            let receipt = commit_execution(
                table_mut(&mut *tasks),
                &mut *store,
                &id,
                attempt,
                execution,
                &mut report,
                &mut requeued,
            );
            if let Err(error) = receipt {
                drop(store);
                drop(tasks);
                if matches!(error, StoreError::Conflict { .. }) {
                    let _ = self.reload_task(&id);
                }
                if requeued {
                    self.requeue_wake.notify_one();
                }
                return Err(error);
            }
            self.query.replace(table_mut(&mut *tasks));
        }
        Ok(report)
    }
}

fn borrow_runtime<'a, T>(cell: &'a RefCell<T>) -> Result<RefMut<'a, T>, StoreError> {
    cell.try_borrow_mut()
        .map_err(|_| StoreError::Backend("任务运行时正在执行同步事务或被只读借用".to_string()))
}

fn table_mut<T: std::borrow::BorrowMut<TaskTable>>(tasks: &mut T) -> &mut TaskTable {
    tasks.borrow_mut()
}

/// 串行认领并执行当前全部可运行任务，直到没有可立即认领的候选。
///
/// 每次认领和回执分别提交，避免在用户执行器运行期间占用数据库事务。每轮认领前重新读取
/// 时钟，因此执行期间到期的 Sleep 不必等下一次外部 drain。认领事务若同时终结达到重启
/// 上限的候选，也会由 `transact` 一并保存。回执不被接受时返回 [`StoreError::Backend`]，
/// 不再继续认领后续任务。
pub async fn drain_ready<E: TaskExecutor>(
    tasks: &mut TaskTable,
    store: &mut impl TaskStore,
    executor: &mut E,
    clock: &impl Clock,
) -> Result<DrainReport, StoreError> {
    drain_ready_with_cancellation(
        tasks,
        store,
        executor,
        clock,
        &TaskInvocationCancellation::default(),
    )
    .await
}

/// 与 [`drain_ready`] 相同，并把执行器的 invocation 取消 token 登记到共享表。
pub async fn drain_ready_with_cancellation<E: TaskExecutor>(
    tasks: &mut TaskTable,
    store: &mut impl TaskStore,
    executor: &mut E,
    clock: &impl Clock,
    cancellation: &TaskInvocationCancellation,
) -> Result<DrainReport, StoreError> {
    let runtime =
        SharedTaskRuntime::with_cancellation(tasks, BorrowedTasks(store), cancellation.clone());
    runtime.drain_ready(executor, clock).await
}

// 让旧排空入口继续借用调用方的存储。直接为 &mut S 实现 TaskStore 会和
// 已有组合存储的通用实现重叠，因此仅在此处转发借用。
struct BorrowedTasks<'a, S>(&'a mut S);

impl<S: TaskStore> TaskStore for BorrowedTasks<'_, S> {
    fn task_snapshot(&self) -> Result<TaskSnapshot, StoreError> {
        self.0.task_snapshot()
    }

    fn task_by_id(&self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        self.0.task_by_id(id)
    }

    fn commit_tasks<R>(
        &mut self,
        work: impl FnOnce(&mut dyn TaskTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        self.0.commit_tasks(work)
    }
}

fn prepare_wait_graph<S: TaskStore>(
    tasks: &mut TaskTable,
    store: &mut S,
    on: &[String],
) -> Result<Vec<String>, StoreError> {
    // 当前没有 pi 的 owned index；每次 Wait 用一次持久快照补反向 owner 候选。
    // 已知记录不在这里整体覆盖，它们由 CAS 比较旧值并在冲突后窄重载。
    let persisted = store
        .task_snapshot()?
        .tasks
        .into_iter()
        .map(|record| (record.id.clone(), record))
        .collect::<HashMap<_, _>>();
    let mut local_children = HashMap::<String, Vec<String>>::new();
    for record in tasks.records() {
        if let Some(owner) = &record.owner {
            local_children
                .entry(owner.clone())
                .or_default()
                .push(record.id.clone());
        }
    }
    let mut persisted_children = HashMap::<String, Vec<String>>::new();
    for record in persisted.values() {
        if let Some(owner) = &record.owner {
            persisted_children
                .entry(owner.clone())
                .or_default()
                .push(record.id.clone());
        }
    }

    let mut pending = on.to_vec();
    let mut visited = HashSet::new();
    let mut owner_walked = HashSet::new();
    let mut read_ids = Vec::new();
    let mut read_set = HashSet::new();
    while let Some(id) = pending.pop() {
        if !visited.insert(id.clone()) {
            continue;
        }
        if read_set.insert(id.clone()) {
            read_ids.push(id.clone());
        }
        if tasks.get(&id).is_none() {
            if let Some(record) = persisted.get(&id) {
                tasks.import_record(record.clone());
            }
        }
        let Some(record) = tasks.get(&id) else {
            continue;
        };
        if record.status == TaskStatus::Terminal {
            continue;
        }
        // 与 wait_cycle 一致：只有非 abort 的 Waiting 记录沿普通显式依赖边前进。
        if record.status == TaskStatus::Waiting && !record.abort_requested {
            pending.extend(record.waiting_on.iter().cloned());
        }

        // 对应 pi #walkDown：后台 child 不进入；终态中间 owner 可继续向下，
        // 但只有 live child 自身加入 wait-for 节点队列。
        let mut owner_pending = vec![id.clone()];
        while let Some(owner) = owner_pending.pop() {
            if !owner_walked.insert(owner.clone()) {
                continue;
            }
            let mut child_ids = local_children
                .get(&owner)
                .into_iter()
                .flatten()
                .chain(persisted_children.get(&owner).into_iter().flatten())
                .cloned()
                .collect::<HashSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            child_ids.sort_unstable();
            for child_id in child_ids {
                if tasks.get(&child_id).is_none() {
                    if let Some(record) = persisted.get(&child_id) {
                        tasks.import_record(record.clone());
                    }
                }
                let Some(child) = tasks.get(&child_id) else {
                    continue;
                };
                if child.background {
                    continue;
                }
                if read_set.insert(child_id.clone()) {
                    read_ids.push(child_id.clone());
                }
                owner_pending.push(child_id.clone());
                if child.status != TaskStatus::Terminal {
                    pending.push(child_id);
                }
            }
        }
    }
    Ok(read_ids)
}

fn commit_execution<S: TaskStore>(
    tasks: &mut TaskTable,
    store: &mut S,
    id: &str,
    attempt: u64,
    execution: TaskExecution,
    report: &mut DrainReport,
    requeued: &mut bool,
) -> Result<(), StoreError> {
    *requeued = false;
    let wait_on = match &execution {
        TaskExecution::Wait { on, .. } => Some(on.clone()),
        _ => None,
    };
    let mut wait_read_ids = wait_on.clone().unwrap_or_default();
    // 本仓没有 pi 的 session line/gate；三次只是无全局行锁时的有界初始上限，
    // 不代表高争用下保证收敛，也不是退避或公平调度。
    const MAX_RECEIPT_ATTEMPTS: usize = 3;
    for attempt_index in 0..MAX_RECEIPT_ATTEMPTS {
        if let Some(on) = &wait_on {
            // pi #validateWait / #waitCycle 会读取决策遍历到的依赖边。这里窄导入
            // 传递 waiting_on，并把遍历到的 id（包括持久不存在）交给同一 CAS 读集。
            wait_read_ids = prepare_wait_graph(tasks, store, on)?;
        }
        let result = (|| -> Result<(), StoreError> {
            match execution.clone() {
                TaskExecution::Complete(outcome) => {
                    let accepted = tasks.transact_for_attempt(store, id, attempt, |table| {
                        table.complete_for_attempt(id, attempt, outcome)
                    })?;
                    if !accepted {
                        return Err(StoreError::Backend(format!(
                            "任务 {id} 的完成回执无法被当前状态接受"
                        )));
                    }
                }
                TaskExecution::Sleep {
                    until_ms,
                    checkpoint,
                } => {
                    let accepted = tasks.transact_for_attempt(store, id, attempt, |table| {
                        table.commit_checkpoint_for_attempt(id, attempt, checkpoint)
                            && table.mark_sleeping(id, Some(until_ms))
                    })?;
                    if !accepted {
                        return Err(StoreError::Backend(format!(
                            "任务 {id} 的睡眠回执无法被当前 Running 状态接受"
                        )));
                    }
                }
                TaskExecution::Wait {
                    on,
                    mode,
                    checkpoint,
                } => {
                    let accepted = tasks.transact_wait_for_attempt(
                        store,
                        id,
                        attempt,
                        &wait_read_ids,
                        |table| {
                            table.commit_wait_for_attempt(
                                id,
                                attempt,
                                checkpoint,
                                on.iter().cloned(),
                                mode,
                            )
                        },
                    )?;
                    if !accepted {
                        return Err(StoreError::Backend(format!(
                            "任务 {id} 的等待回执无法被当前 Running 状态、checkpoint 或依赖图接受"
                        )));
                    }
                }
            }
            Ok(())
        })();
        if attempt_index + 1 == MAX_RECEIPT_ATTEMPTS
            && matches!(&result, Err(error) if error.conflict_task_id().is_some())
        {
            // 持久化失败不能把已执行任务自动重跑；只有明确的 CAS 冲突耗尽预算后，
            // 才把仍属于本次 attempt 的 Running 退回 Pending。若外部已改 owner、状态
            // 或 attempt，事务 guard 会拒绝，绝不覆盖新写者。原冲突仍返回给调用方。
            let recovered = tasks.transact_for_attempt(store, id, attempt, |table| {
                table.recover_running_attempt(id, attempt)
            })?;
            if recovered {
                *requeued = true;
            }
        }
        match result {
            Err(error) if attempt_index + 1 < MAX_RECEIPT_ATTEMPTS => {
                let Some(conflict_id) = error.conflict_task_id() else {
                    return Err(error);
                };
                let mut reload_ids = HashSet::new();
                reload_ids.insert(conflict_id.to_string());
                reload_ids.extend(wait_read_ids.iter().cloned());
                let mut visited = HashSet::new();
                let mut next = Some(id.to_string());
                while let Some(current_id) = next {
                    if !visited.insert(current_id.clone()) {
                        break;
                    }
                    next = tasks
                        .get(&current_id)
                        .and_then(|record| record.owner.clone());
                    reload_ids.insert(current_id);
                }
                let Ok(TaskSnapshot { tasks: records }) = store.task_snapshot() else {
                    return Err(error);
                };
                let mut found_conflict = false;
                for record in records {
                    found_conflict |= record.id == conflict_id;
                    if reload_ids.contains(&record.id) {
                        tasks.replace_known(record);
                    }
                }
                if !found_conflict {
                    return Err(error);
                }
            }
            result => {
                if result.is_ok() {
                    // 只有存储事务成功返回后才计数，CAS 冲突的回滚尝试不能重复累计。
                    match execution {
                        TaskExecution::Complete(_) => report.receipts += 1,
                        TaskExecution::Sleep { .. } => report.sleeps += 1,
                        TaskExecution::Wait { .. } => report.waits += 1,
                    }
                }
                return result;
            }
        }
    }
    unreachable!("回执重试循环最多三次")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::{FakeClock, TaskStatus, WakeReason, DEFAULT_RESTART_LIMIT};
    use crate::store::{DurableStore, MemoryStore, Snapshot, StoreTx};
    use serde_json::json;

    #[test]
    fn stale_invocation_drop_does_not_unregister_current_cancellation() {
        let cancellation = TaskInvocationCancellation::new();
        let old_token = CancelToken::default();
        let new_token = CancelToken::default();
        let old = cancellation
            .activate("job".to_string(), Some(old_token.clone()))
            .unwrap();
        let new = cancellation
            .activate("job".to_string(), Some(new_token.clone()))
            .unwrap();

        drop(old);
        assert!(
            cancellation.abort_running("job"),
            "旧 invocation 注销后，新 invocation 仍必须可接收 abort"
        );
        assert!(new_token.is_cancelled());
        assert!(!old_token.is_cancelled());

        drop(new);
        assert!(!cancellation.abort_running("job"));
    }

    #[derive(Default)]
    struct FakeExecutor {
        calls: Vec<(String, u32)>,
    }

    impl TaskExecutor for FakeExecutor {
        async fn execute(
            &mut self,
            task: TaskRecord,
            _progress: &mut TaskProgress<'_>,
        ) -> TaskExecution {
            self.calls.push((task.id, task.restarts));
            TaskExecution::Complete(TaskOutcome::Completed {
                result: json!({"ok": true}),
            })
        }
    }

    #[derive(Default)]
    struct CheckpointExecutor {
        checkpoints: Vec<Value>,
        error: Option<StoreError>,
    }

    impl TaskExecutor for CheckpointExecutor {
        async fn execute(
            &mut self,
            task: TaskRecord,
            progress: &mut TaskProgress<'_>,
        ) -> TaskExecution {
            assert_eq!(task.id, "job");
            for checkpoint in self.checkpoints.clone() {
                match progress.checkpoint(checkpoint) {
                    Ok(true) => {}
                    Ok(false) => panic!("valid running checkpoint was rejected"),
                    Err(error) => {
                        self.error = Some(error);
                        break;
                    }
                }
            }
            TaskExecution::Complete(TaskOutcome::Completed {
                result: json!({"ok": true}),
            })
        }
    }

    #[derive(Default)]
    struct SleepOnceExecutor {
        until_ms: u64,
        checkpoint: Value,
        resumed_with: Vec<Option<Value>>,
        wakes: Vec<Option<WakeReason>>,
    }

    impl TaskExecutor for SleepOnceExecutor {
        async fn execute(
            &mut self,
            task: TaskRecord,
            _progress: &mut TaskProgress<'_>,
        ) -> TaskExecution {
            self.resumed_with.push(task.checkpoint);
            self.wakes.push(task.wake);
            if self.resumed_with.len() == 1 {
                TaskExecution::Sleep {
                    until_ms: self.until_ms,
                    checkpoint: self.checkpoint.clone(),
                }
            } else {
                TaskExecution::Complete(TaskOutcome::Completed {
                    result: json!({"resumed": true}),
                })
            }
        }
    }

    struct WaitOnceExecutor {
        on: Vec<String>,
        mode: WaitMode,
        checkpoint: Value,
        resumed_with: Vec<Option<Value>>,
        wakes: Vec<Option<WakeReason>>,
    }

    impl TaskExecutor for WaitOnceExecutor {
        async fn execute(
            &mut self,
            task: TaskRecord,
            _progress: &mut TaskProgress<'_>,
        ) -> TaskExecution {
            self.resumed_with.push(task.checkpoint);
            self.wakes.push(task.wake);
            if self.resumed_with.len() == 1 {
                TaskExecution::Wait {
                    on: self.on.clone(),
                    mode: self.mode,
                    checkpoint: self.checkpoint.clone(),
                }
            } else {
                TaskExecution::Complete(TaskOutcome::Completed {
                    result: json!({"resumed": true}),
                })
            }
        }
    }

    struct InvalidWaitExecutor {
        on: Vec<String>,
        checkpoint: Value,
    }

    impl TaskExecutor for InvalidWaitExecutor {
        async fn execute(
            &mut self,
            _task: TaskRecord,
            _progress: &mut TaskProgress<'_>,
        ) -> TaskExecution {
            TaskExecution::Wait {
                on: self.on.clone(),
                mode: WaitMode::All,
                checkpoint: self.checkpoint.clone(),
            }
        }
    }

    struct ArmOnExecute<E> {
        inner: E,
        armed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl<E: TaskExecutor> TaskExecutor for ArmOnExecute<E> {
        async fn execute(
            &mut self,
            task: TaskRecord,
            progress: &mut TaskProgress<'_>,
        ) -> TaskExecution {
            self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
            self.inner.execute(task, progress).await
        }
    }

    struct ConflictFirstReceipts {
        inner: MemoryStore,
        armed: std::sync::Arc<std::sync::atomic::AtomicBool>,
        remaining: usize,
        injections: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        conflict_id: &'static str,
        fail_recovery: bool,
        fail_next_commit: bool,
    }

    impl DurableStore for ConflictFirstReceipts {
        fn commit<R>(
            &mut self,
            work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
        ) -> Result<R, StoreError> {
            if self.fail_next_commit {
                self.fail_next_commit = false;
                return Err(StoreError::Conflict {
                    task_id: Some("a".to_string()),
                    message: "injected recovery conflict".to_string(),
                });
            }
            if self.armed.load(std::sync::atomic::Ordering::SeqCst) && self.remaining > 0 {
                self.remaining -= 1;
                self.injections
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if self.remaining == 0 && self.fail_recovery {
                    self.fail_next_commit = true;
                }
                return Err(StoreError::Conflict {
                    task_id: Some(self.conflict_id.to_string()),
                    message: "injected repeated dependency conflict".to_string(),
                });
            }
            self.inner.commit(work)
        }

        fn replay(&self) -> Snapshot {
            self.inner.replay()
        }

        fn task_records(&self) -> Result<Vec<TaskRecord>, StoreError> {
            self.inner.task_records()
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
                return Err(StoreError::Backend("injected commit failure".into()));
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

        let report = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
            .await
            .expect("drain");
        assert_eq!(
            report,
            DrainReport {
                reserved: 1,
                receipts: 1,
                sleeps: 0,
                waits: 0,
            }
        );
        assert_eq!(executor.calls, vec![("job".to_string(), 0)]);
        let ended = tasks.get("job").expect("job record");
        assert_eq!(ended.status, TaskStatus::Terminal);
        let ended_outcome = Some(TaskOutcome::Completed {
            result: json!({"ok": true}),
        });
        assert_eq!(ended.outcome, ended_outcome);

        let again = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
            .await
            .expect("idle drain");
        assert_eq!(again, DrainReport::default());
        assert_eq!(executor.calls.len(), 1);

        let mut reopened = open_table(&mut store);
        let after_reopen =
            drain_ready(&mut reopened, &mut store, &mut executor, &FakeClock::new(0))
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
        let report = drain_ready(
            &mut recovered,
            &mut store,
            &mut executor,
            &FakeClock::new(0),
        )
        .await
        .expect("reexecute");
        assert_eq!(
            report,
            DrainReport {
                reserved: 1,
                receipts: 1,
                sleeps: 0,
                waits: 0,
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
        let report = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
            .await
            .expect("drain");
        assert_eq!(
            report,
            DrainReport {
                reserved: 1,
                receipts: 1,
                sleeps: 0,
                waits: 0,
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

        let error = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
            .await
            .expect_err("receipt commit must fail");
        assert!(
            matches!(error, StoreError::Backend(message) if message == "injected commit failure")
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
        let report = drain_ready(
            &mut recovered,
            &mut store,
            &mut executor,
            &FakeClock::new(0),
        )
        .await
        .expect("retry after recovery");
        assert_eq!(
            report,
            DrainReport {
                reserved: 1,
                receipts: 1,
                sleeps: 0,
                waits: 0,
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

    #[tokio::test]
    async fn storage_receipt_failure_does_not_notify_requeue() {
        let mut memory = MemoryStore::new();
        let mut table = TaskTable::open(&mut memory).unwrap();
        table.register_task("task", 1);
        table.add_pending_kind("job", "task", None, true);
        let store = FailCommitAt {
            inner: memory,
            fail_at: 2,
            commits: 0,
        };
        let runtime = SharedTaskRuntime::new(table, store);
        let wake = std::sync::Arc::clone(runtime.requeue_wake());
        let mut executor = FakeExecutor::default();

        let error = runtime
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect_err("receipt commit must fail");
        assert!(matches!(error, StoreError::Backend(_)));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), wake.notified(),)
                .await
                .is_err(),
            "普通存储失败仍需等待外部驱动，不得进入立即重排循环"
        );
    }

    #[tokio::test]
    async fn same_checkpoint_keeps_restart_count_and_completes() {
        let mut store = MemoryStore::new();
        let mut tasks = open_table(&mut store);
        add_job(&mut tasks, &mut store, "job");
        let checkpoint = json!({"phase": "request", "attempt": 1});
        tasks
            .transact(&mut store, |table| {
                let record = table.get_mut("job").expect("job");
                record.checkpoint = Some(checkpoint.clone());
                record.restarts = 4;
            })
            .expect("seed checkpoint and restarts");
        let mut executor = CheckpointExecutor {
            checkpoints: vec![checkpoint],
            error: None,
        };

        let report = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
            .await
            .expect("drain");
        assert_eq!(
            report,
            DrainReport {
                reserved: 1,
                receipts: 1,
                sleeps: 0,
                waits: 0,
            }
        );
        assert!(executor.error.is_none());
        let ended = tasks.get("job").expect("ended");
        assert_eq!(ended.status, TaskStatus::Terminal);
        assert_eq!(ended.restarts, 4, "相同 checkpoint 不算新进展");
        assert_eq!(ended.checkpoint, None, "终态清空 checkpoint");
    }

    #[tokio::test]
    async fn checkpoint_is_persisted_before_a_later_commit_failure_blocks_receipt() {
        let mut memory = MemoryStore::new();
        let mut tasks = open_table(&mut memory);
        add_job(&mut tasks, &mut memory, "job");
        let first = json!({"phase": "request", "attempt": 1});
        let second = json!({"phase": "poll", "attempt": 1});
        let mut store = FailCommitAt {
            inner: memory,
            fail_at: 3,
            commits: 0,
        };
        let mut executor = CheckpointExecutor {
            checkpoints: vec![first.clone(), second],
            error: None,
        };

        let error = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
            .await
            .expect_err("second checkpoint commit must fail");
        assert!(
            matches!(error, StoreError::Backend(message) if message == "injected commit failure")
        );
        assert!(executor.error.is_some(), "执行器应收到持久化错误");
        let running = tasks.get("job").expect("job remains running");
        assert_eq!(running.status, TaskStatus::Running);
        assert_eq!(running.checkpoint, Some(first.clone()));
        assert_eq!(running.restarts, 0, "首个不同 checkpoint 已算进展");
        assert_eq!(running.outcome, None, "checkpoint 失败后不得写 complete");
        let persisted = store
            .inner
            .replay()
            .tasks
            .into_iter()
            .find(|task| task.id == "job")
            .expect("persisted job");
        assert_eq!(persisted.status, TaskStatus::Running);
        assert_eq!(persisted.checkpoint, Some(first.clone()));
        assert_eq!(persisted.outcome, None);

        drop(tasks);
        let recovered = TaskTable::open(&mut store).expect("reopen after checkpoint failure");
        let pending = recovered.get("job").expect("recovered job");
        assert_eq!(pending.status, TaskStatus::Pending);
        assert_eq!(pending.restarts, 1);
        assert_eq!(pending.checkpoint, Some(first));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn create_pending_reloads_external_same_id_before_classifying() {
        use crate::store::DurableStore;

        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-create-race-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let first =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let second =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();

        second
            .create_pending("race-same", "kind-a")
            .expect("第二写者先创建同 kind 任务");
        let outcome = first
            .create_pending("race-same", "kind-a")
            .expect("插入冲突应窄重载后重试");
        assert!(matches!(
            outcome,
            CreateTaskOutcome::Existing(record) if record.id == "race-same" && record.kind == "kind-a"
        ));

        second
            .create_pending("race-different", "kind-b")
            .expect("第二写者先创建异 kind 任务");
        let before = second.task("race-different").unwrap().unwrap();
        let outcome = first.create_pending("race-different", "kind-a");
        assert!(matches!(
            outcome,
            Ok(CreateTaskOutcome::KindConflict(record))
                if record.id == "race-different" && record.kind == "kind-b"
        ));

        let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let persisted = verifier
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "race-different")
            .unwrap();
        assert_eq!(persisted, before, "kind 冲突不得改写外部任务");
        drop(verifier);
        let _ = std::fs::remove_file(&db);
        let _ = std::fs::remove_file(format!("{}-wal", db.display()));
        let _ = std::fs::remove_file(format!("{}-shm", db.display()));
    }

    #[test]
    fn owned_create_rejects_unknown_terminal_completing_and_aborted_owner() {
        let tasks = SharedTaskRuntime::open(MemoryStore::new()).unwrap();
        let completed = || TaskOutcome::Completed {
            result: json!({"ok": true}),
        };

        let outcome = tasks
            .create_pending_owned("orphan", "kind", Some("missing"))
            .unwrap();
        assert!(matches!(
            outcome,
            CreateTaskOutcome::OwnerRejected {
                ref owner,
                reason: OwnerRejection::Unknown
            } if owner == "missing"
        ));
        assert!(tasks.task("orphan").unwrap().is_none());

        tasks.create_pending("terminal-root", "kind").unwrap();
        tasks
            .transact_checked(|table| table.complete("terminal-root", completed()))
            .unwrap();
        let outcome = tasks
            .create_pending_owned("after-terminal", "kind", Some("terminal-root"))
            .unwrap();
        assert!(matches!(
            outcome,
            CreateTaskOutcome::OwnerRejected {
                reason: OwnerRejection::Terminal,
                ..
            }
        ));
        assert!(tasks.task("after-terminal").unwrap().is_none());

        // 已存在的同 id 记录先比较创建身份；显式不同 owner 冲突且不校验新 owner，
        // 省略 owner 的普通重试仍幂等返回原记录。
        let outcome = tasks
            .create_pending_owned("terminal-root", "kind", Some("missing"))
            .unwrap();
        assert!(matches!(
            outcome,
            CreateTaskOutcome::OwnerConflict(record)
                if record.id == "terminal-root" && record.owner.is_none()
        ));
        let outcome = tasks.create_pending("terminal-root", "kind").unwrap();
        assert!(matches!(
            outcome,
            CreateTaskOutcome::Existing(record)
                if record.id == "terminal-root" && record.owner.is_none()
        ));

        tasks.create_pending("completing-root", "kind").unwrap();
        assert!(matches!(
            tasks
                .create_pending_owned("first-child", "kind", Some("completing-root"))
                .unwrap(),
            CreateTaskOutcome::Created(_)
        ));
        tasks
            .transact_checked(|table| table.complete("completing-root", completed()))
            .unwrap();
        assert_eq!(
            tasks.task("completing-root").unwrap().unwrap().status,
            TaskStatus::Completing
        );
        let outcome = tasks
            .create_pending_owned("second-child", "kind", Some("completing-root"))
            .unwrap();
        assert!(matches!(
            outcome,
            CreateTaskOutcome::OwnerRejected {
                reason: OwnerRejection::Completing,
                ..
            }
        ));
        assert!(tasks.task("second-child").unwrap().is_none());

        tasks.create_pending("abort-root", "kind").unwrap();
        assert!(tasks.abort("abort-root").unwrap());
        let outcome = tasks
            .create_pending_owned("after-abort", "kind", Some("abort-root"))
            .unwrap();
        assert!(matches!(
            outcome,
            CreateTaskOutcome::OwnerRejected {
                reason: OwnerRejection::AbortRequested,
                ..
            }
        ));
        assert!(tasks.task("after-abort").unwrap().is_none());
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn owned_create_imports_external_owner_and_reloads_its_abort_mark() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-create-owner-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let first =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let second =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();

        second.create_pending("external-live", "kind").unwrap();
        let outcome = first
            .create_pending_owned("external-child", "kind", Some("external-live"))
            .unwrap();
        assert!(matches!(outcome, CreateTaskOutcome::Created(_)));
        let child = first.task("external-child").unwrap().unwrap();
        assert_eq!(child.owner.as_deref(), Some("external-live"));
        assert!(!child.background);

        second.create_pending("external-abort", "kind").unwrap();
        assert!(first.discover_external().unwrap() >= 1);
        assert!(second.abort("external-abort").unwrap());
        let outcome = first
            .create_pending_owned("rejected-child", "kind", Some("external-abort"))
            .unwrap();
        assert!(matches!(
            outcome,
            CreateTaskOutcome::OwnerRejected {
                reason: OwnerRejection::AbortRequested,
                ..
            }
        ));
        assert!(first.task("rejected-child").unwrap().is_none());

        drop(first);
        drop(second);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn waiting_create_imports_external_dependency_before_cas() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-create-wait-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let first =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let second =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();

        second
            .create_pending("external-dependency", "kind")
            .unwrap();
        assert!(first.task("external-dependency").unwrap().is_none());
        let outcome = first
            .create_task_wait_owned(
                "initial-waiter",
                "kind",
                None,
                None,
                &["external-dependency".to_string()],
                WaitMode::All,
            )
            .unwrap();
        assert!(matches!(outcome, CreateTaskOutcome::Created(_)));
        assert_eq!(
            first.task("external-dependency").unwrap().unwrap().id,
            "external-dependency"
        );
        let waiter = first.task("initial-waiter").unwrap().unwrap();
        assert_eq!(waiter.status, TaskStatus::Waiting);
        assert_eq!(waiter.waiting_on, vec!["external-dependency"]);
        assert_eq!(waiter.checkpoint, None);

        drop(first);
        drop(second);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn waiting_create_retries_through_two_dependency_cas_conflicts() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-create-wait-conflict-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let first_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let first_table = TaskTable::from_records(first_store.replay().tasks).unwrap();
        let external =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        external
            .create_pending("external-dependency", "kind")
            .unwrap();

        struct ConflictTwiceCreateStore {
            inner: crate::sqlite_store::SqliteStore,
            external: SharedTaskRuntime<crate::sqlite_store::SqliteStore>,
            injections: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        }

        impl DurableStore for ConflictTwiceCreateStore {
            fn commit<R>(
                &mut self,
                work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
            ) -> Result<R, StoreError> {
                let commit_index = self
                    .injections
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if commit_index < 2 {
                    let revision = commit_index + 1;
                    self.external
                        .transact_checked(|table| {
                            table.get_mut("external-dependency").unwrap().checkpoint =
                                Some(json!({"external_revision": revision}));
                        })
                        .unwrap();
                }
                self.inner.commit(work)
            }

            fn replay(&self) -> Snapshot {
                self.inner.replay()
            }

            fn task_records(&self) -> Result<Vec<TaskRecord>, StoreError> {
                self.inner.task_records()
            }
        }

        let injections = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let store = ConflictTwiceCreateStore {
            inner: first_store,
            external,
            injections: injections.clone(),
        };
        let first = SharedTaskRuntime::new(first_table, store);
        let outcome = first
            .create_task_wait_owned(
                "conflicted-waiter",
                "kind",
                None,
                None,
                &["external-dependency".to_string()],
                WaitMode::All,
            )
            .expect("连续两次依赖 CAS 冲突后，第三次应窄重载并创建成功");
        assert!(matches!(outcome, CreateTaskOutcome::Created(_)));
        assert_eq!(
            injections.load(std::sync::atomic::Ordering::SeqCst),
            3,
            "前两次创建提交前各推进一次外部依赖"
        );
        let dependency = first.task("external-dependency").unwrap().unwrap();
        assert_eq!(dependency.checkpoint, Some(json!({"external_revision": 2})));
        let waiter = first.task("conflicted-waiter").unwrap().unwrap();
        assert_eq!(waiter.status, TaskStatus::Waiting);
        assert_eq!(waiter.waiting_on, vec!["external-dependency"]);
        assert_eq!(waiter.checkpoint, None);

        drop(first);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[tokio::test]
    async fn owned_parent_abort_reaches_grandchildren_without_reversing_direction() {
        let tasks = SharedTaskRuntime::open(MemoryStore::new()).unwrap();
        tasks.register_task("agent", 1).unwrap();
        for (id, owner) in [
            ("parent", None),
            ("child", Some("parent")),
            ("grandchild", Some("child")),
            ("other-parent", None),
            ("up-child", Some("other-parent")),
        ] {
            let outcome = tasks
                .create_pending_owned(id, "agent", owner)
                .expect("create owned task");
            assert!(matches!(outcome, CreateTaskOutcome::Created(_)));
        }
        assert!(tasks.task("parent").unwrap().unwrap().background);
        assert!(!tasks.task("child").unwrap().unwrap().background);
        assert!(!tasks.task("grandchild").unwrap().unwrap().background);

        assert!(tasks.abort("parent").unwrap());
        assert!(tasks.abort("up-child").unwrap());
        assert!(!tasks.task("other-parent").unwrap().unwrap().abort_requested);

        struct AbortAwareExecutor {
            executed: Vec<String>,
        }

        impl TaskExecutor for AbortAwareExecutor {
            async fn execute(
                &mut self,
                task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                self.executed.push(task.id);
                if task.abort_requested {
                    TaskExecution::Complete(TaskOutcome::Aborted {
                        reason: Some(format!("{:?}", CancelSource::Parent)),
                        result: None,
                    })
                } else {
                    TaskExecution::Complete(TaskOutcome::Completed {
                        result: json!({"ok": true}),
                    })
                }
            }
        }

        let mut executor = AbortAwareExecutor {
            executed: Vec::new(),
        };
        let report = tasks
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert!(report.receipts >= 4);
        for id in ["parent", "child", "grandchild"] {
            let record = tasks.task(id).unwrap().unwrap();
            assert_eq!(record.status, TaskStatus::Terminal, "{id}");
            assert!(matches!(record.outcome, Some(TaskOutcome::Aborted { .. })));
        }
        let position = |id: &str| {
            executor
                .executed
                .iter()
                .position(|executed| executed == id)
                .unwrap()
        };
        assert!(position("grandchild") < position("child"));
        assert!(position("child") < position("parent"));
        let other_parent = tasks.task("other-parent").unwrap().unwrap();
        assert!(!other_parent.abort_requested);
        let up_child = tasks.task("up-child").unwrap().unwrap();
        assert_eq!(up_child.status, TaskStatus::Terminal);
        assert!(matches!(
            up_child.outcome,
            Some(TaskOutcome::Aborted { .. })
        ));
    }

    #[tokio::test]
    async fn owner_abort_cancels_running_child_invocation() {
        tokio::task::LocalSet::new()
            .run_until(async {
                let tasks = SharedTaskRuntime::open(MemoryStore::new()).unwrap();
                tasks.register_task("blocking", 1).unwrap();
                tasks
                    .transact(|table| {
                        table.add_pending_kind("a-parent", "blocking", None, true);
                        assert!(table.mark_running("a-parent"));
                        table.add_pending_kind("b-child", "blocking", Some("a-parent"), false);
                        assert!(table.complete(
                            "a-parent",
                            TaskOutcome::Completed {
                                result: json!({"parent": true}),
                            }
                        ));
                        assert_eq!(
                            table.get("a-parent").unwrap().status,
                            TaskStatus::Completing
                        );
                    })
                    .unwrap();

                struct BlockingExecutor {
                    token: CancelToken,
                    started: Option<oneshot::Sender<()>>,
                }

                impl TaskExecutor for BlockingExecutor {
                    fn cancellation_token(&self) -> Option<CancelToken> {
                        Some(self.token.clone())
                    }

                    async fn execute(
                        &mut self,
                        task: TaskRecord,
                        _progress: &mut TaskProgress<'_>,
                    ) -> TaskExecution {
                        if task.id == "b-child" {
                            self.started.take().unwrap().send(()).unwrap();
                        }
                        self.token.cancelled().await;
                        TaskExecution::Complete(TaskOutcome::Aborted {
                            reason: Some(format!("{:?}", CancelSource::Parent)),
                            result: None,
                        })
                    }
                }

                let token = CancelToken::default();
                let (started_tx, started_rx) = oneshot::channel();
                let mut executor = BlockingExecutor {
                    token: token.clone(),
                    started: Some(started_tx),
                };
                let runtime = tasks.clone();
                let mut drain = tokio::task::spawn_local(async move {
                    runtime.drain_ready(&mut executor, &FakeClock::new(0)).await
                });
                started_rx.await.unwrap();

                assert!(tasks.abort("a-parent").unwrap());
                assert!(token.is_cancelled());
                assert!(tasks.task("b-child").unwrap().unwrap().abort_requested);

                let report = tokio::time::timeout(std::time::Duration::from_secs(1), &mut drain)
                    .await
                    .expect("父 abort 必须级联中断正在运行的子 invocation")
                    .unwrap()
                    .unwrap();
                assert_eq!(report.reserved, 1);
                assert_eq!(report.receipts, 1);
                let child = tasks.task("b-child").unwrap().unwrap();
                assert!(child.abort_requested);
                assert_eq!(child.status, TaskStatus::Terminal);
                assert!(matches!(child.outcome, Some(TaskOutcome::Aborted { .. })));
                let parent = tasks.task("a-parent").unwrap().unwrap();
                assert!(parent.abort_requested);
                assert_eq!(parent.status, TaskStatus::Terminal);
            })
            .await;
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn external_abort_cancels_running_executor_during_await() {
        tokio::task::LocalSet::new()
            .run_until(async {
                use crate::store::DurableStore;

                let unique = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos();
                let db = std::env::temp_dir().join(format!(
                    "fasti-running-abort-{}-{unique}.sqlite3",
                    std::process::id()
                ));
                let store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
                let tasks = SharedTaskRuntime::open(store).unwrap();
                tasks.register_task("blocking", 1).unwrap();
                tasks
                    .transact(|table| {
                        table.add_pending_kind("job", "blocking", None, true);
                    })
                    .unwrap();

                struct BlockingExecutor {
                    token: CancelToken,
                    started: Option<oneshot::Sender<()>>,
                }

                impl TaskExecutor for BlockingExecutor {
                    fn cancellation_token(&self) -> Option<CancelToken> {
                        Some(self.token.clone())
                    }

                    async fn execute(
                        &mut self,
                        _task: TaskRecord,
                        _progress: &mut TaskProgress<'_>,
                    ) -> TaskExecution {
                        self.started.take().unwrap().send(()).unwrap();
                        self.token.cancelled().await;
                        TaskExecution::Complete(TaskOutcome::Aborted {
                            reason: Some(format!("{:?}", CancelSource::Parent)),
                            result: None,
                        })
                    }
                }

                let token = CancelToken::default();
                let (started_tx, started_rx) = oneshot::channel();
                let mut executor = BlockingExecutor {
                    token,
                    started: Some(started_tx),
                };
                let runtime = tasks.clone();
                let drain = tokio::task::spawn_local(async move {
                    runtime.drain_ready(&mut executor, &FakeClock::new(0)).await
                });
                started_rx.await.unwrap();

                let mut external = crate::sqlite_store::SqliteStore::open(&db).unwrap();
                let mut record = external
                    .task_records()
                    .unwrap()
                    .into_iter()
                    .find(|record| record.id == "job")
                    .unwrap();
                assert_eq!(record.status, TaskStatus::Running);
                record.abort_requested = true;
                record.abort_reason = None;
                external.commit(|tx| tx.put_task(record)).unwrap();
                drop(external);

                let report = tokio::time::timeout(std::time::Duration::from_secs(5), drain)
                    .await
                    .expect("外部 abort 应在发现后轮询并取消执行器")
                    .unwrap()
                    .unwrap();
                assert_eq!(report.reserved, 1);
                assert_eq!(report.receipts, 1);
                let ended = tasks.task("job").unwrap().unwrap();
                assert_eq!(ended.status, TaskStatus::Terminal);
                assert!(ended.abort_requested);
                assert!(matches!(ended.outcome, Some(TaskOutcome::Aborted { .. })));

                drop(tasks);
                for suffix in ["", "-wal", "-shm"] {
                    let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
                    let _ = std::fs::remove_file(path);
                }
            })
            .await;
    }

    #[tokio::test]
    async fn stale_attempt_cannot_checkpoint_or_complete_after_recovery_and_rereserve() {
        let tasks = SharedTaskRuntime::open(MemoryStore::new()).unwrap();
        tasks.register_task("blocking", 1).unwrap();
        tasks
            .transact(|table| {
                table.add_pending_kind("job", "blocking", None, true);
            })
            .unwrap();

        struct RecoveringExecutor {
            runtime: SharedTaskRuntime<MemoryStore>,
        }

        impl TaskExecutor for RecoveringExecutor {
            async fn execute(
                &mut self,
                task: TaskRecord,
                progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                assert_eq!(task.attempt, 1);
                assert!(progress
                    .checkpoint(json!({"phase": "request", "attempt": 1}))
                    .unwrap());

                let replacement = self
                    .runtime
                    .transact(|table| {
                        assert_eq!(table.recover_running(), vec!["job".to_string()]);
                        table.reserve_next(0)
                    })
                    .unwrap()
                    .expect("recovered task can be reserved again");
                assert_eq!(replacement.attempt, 2);

                let stale_checkpoint = self
                    .runtime
                    .transact(|table| {
                        table.commit_checkpoint_for_attempt(
                            "job",
                            1,
                            json!({"phase": "stale-poll", "attempt": 1}),
                        )
                    })
                    .unwrap();
                assert!(!stale_checkpoint);
                TaskExecution::Complete(TaskOutcome::Completed {
                    result: json!({"stale": true}),
                })
            }
        }

        let mut executor = RecoveringExecutor {
            runtime: tasks.clone(),
        };
        let error = tasks
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect_err("旧 attempt 的完成回执必须被拒绝");
        assert!(
            matches!(error, StoreError::Conflict { message, .. } if message.contains("attempt=1"))
        );

        let current = tasks.task("job").unwrap().unwrap();
        assert_eq!(current.status, TaskStatus::Running);
        assert_eq!(current.attempt, 2);
        assert_eq!(
            tasks.query_handle().get("job").unwrap().attempt,
            2,
            "Conflict 后应自动刷新查询快照"
        );
        assert_eq!(
            current.checkpoint,
            Some(json!({"phase": "request", "attempt": 1}))
        );
        assert_eq!(current.outcome, None);
        assert!(current.waiting_on.is_empty());

        let stale_wait = tasks
            .transact(|table| {
                table.commit_wait_for_attempt(
                    "job",
                    1,
                    json!({"phase": "stale-wait"}),
                    Vec::<String>::new(),
                    WaitMode::All,
                )
            })
            .unwrap();
        assert!(!stale_wait);
        assert_eq!(
            tasks.task("job").unwrap().unwrap().status,
            TaskStatus::Running
        );

        let completed = tasks
            .transact(|table| {
                table.complete_for_attempt(
                    "job",
                    2,
                    TaskOutcome::Completed {
                        result: json!({"current": true}),
                    },
                )
            })
            .unwrap();
        assert!(completed);
        let ended = tasks.task("job").unwrap().unwrap();
        assert_eq!(ended.status, TaskStatus::Terminal);
        assert_eq!(ended.attempt, 2);
        assert!(matches!(
            ended.outcome,
            Some(TaskOutcome::Completed { result }) if result == json!({"current": true})
        ));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn persisted_attempt_guard_rejects_old_host_after_second_host_rereserves() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-attempt-fence-{}-{unique}.sqlite3",
            std::process::id()
        ));

        let first =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        first.register_task("blocking", 1).unwrap();
        first
            .transact(|table| {
                table.add_pending_kind("job", "blocking", None, true);
            })
            .unwrap();
        let first_claim = first
            .transact(|table| table.reserve_next(0))
            .unwrap()
            .unwrap();
        assert_eq!(first_claim.attempt, 1);

        let second =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        second.register_task("blocking", 1).unwrap();
        let second_claim = second
            .transact(|table| table.reserve_next(0))
            .unwrap()
            .unwrap();
        assert_eq!(second_claim.attempt, 2);
        assert_eq!(first.task("job").unwrap().unwrap().attempt, 1);

        let mut tasks = first.tasks.try_borrow_mut().unwrap();
        let mut store = first.store.try_borrow_mut().unwrap();
        let error = tasks
            .transact_for_attempt(&mut *store, "job", 1, |table| {
                table.complete_for_attempt(
                    "job",
                    1,
                    TaskOutcome::Completed {
                        result: json!({"stale": true}),
                    },
                )
            })
            .expect_err("旧 Host 不得用未同步的本地记录覆盖持久 attempt=2");
        assert!(
            matches!(error, StoreError::Conflict { message, .. } if message.contains("attempt=1"))
        );
        drop(store);
        drop(tasks);

        assert!(!first.reload_task("unknown").unwrap());
        assert!(first.reload_task("job").unwrap());
        let reloaded = first.task("job").unwrap().unwrap();
        assert_eq!(reloaded.status, TaskStatus::Running);
        assert_eq!(reloaded.attempt, 2);
        assert_eq!(first.query_handle().get("job"), Some(reloaded));

        let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let persisted = verifier
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "job")
            .unwrap();
        assert_eq!(persisted.status, TaskStatus::Running);
        assert_eq!(persisted.attempt, 2);
        assert_eq!(persisted.outcome, None);

        assert!(second
            .transact(|table| {
                table.complete_for_attempt(
                    "job",
                    2,
                    TaskOutcome::Completed {
                        result: json!({"current": true}),
                    },
                )
            })
            .unwrap());
        assert_eq!(
            second.task("job").unwrap().unwrap().status,
            TaskStatus::Terminal
        );

        drop(first);
        drop(second);
        drop(verifier);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn reserve_cas_reloads_winner_and_does_not_execute_same_pending_twice() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-reserve-cas-{}-{unique}.sqlite3",
            std::process::id()
        ));

        let first =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        first.register_task("blocking", 1).unwrap();
        first
            .transact(|table| {
                table.add_pending_kind("job", "blocking", None, true);
            })
            .unwrap();
        let second =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        second.register_task("blocking", 1).unwrap();

        let claim = first
            .transact_reserve(|table| table.reserve_next(0))
            .unwrap()
            .unwrap();
        assert_eq!(claim.attempt, 1);

        let error = second
            .transact_reserve(|table| table.reserve_next(0))
            .expect_err("旧 Pending 快照不得覆盖第一个 Host 的 Running");
        assert_eq!(error.conflict_task_id(), Some("job"));
        assert!(matches!(error, StoreError::Conflict { .. }));
        assert_eq!(
            second.task("job").unwrap().unwrap().status,
            TaskStatus::Pending
        );

        let mut executor = FakeExecutor::default();
        let report = second
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert_eq!(report.reserved, 0);
        assert_eq!(report.receipts, 0);
        assert!(executor.calls.is_empty());
        let reloaded = second.task("job").unwrap().unwrap();
        assert_eq!(reloaded.status, TaskStatus::Running);
        assert_eq!(reloaded.attempt, 1);
        assert_eq!(second.query_handle().get("job"), Some(reloaded));

        drop(first);
        drop(second);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn reserve_cas_does_not_overwrite_external_abort_mark() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-reserve-abort-cas-{}-{unique}.sqlite3",
            std::process::id()
        ));

        let first =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        first.register_task("blocking", 1).unwrap();
        first
            .transact(|table| {
                table.add_pending_kind("job", "blocking", None, true);
            })
            .unwrap();
        let second =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        second.register_task("blocking", 1).unwrap();

        assert!(first.abort("job").unwrap());
        let error = second
            .transact_reserve(|table| table.reserve_next(0))
            .expect_err("外部 abort 不得被旧认领快照覆盖");
        assert_eq!(error.conflict_task_id(), Some("job"));

        let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let persisted = verifier
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "job")
            .unwrap();
        assert_eq!(persisted.status, TaskStatus::Pending);
        assert!(persisted.abort_requested);
        assert_eq!(persisted.attempt, 0);
        assert_eq!(
            second.task("job").unwrap().unwrap().status,
            TaskStatus::Pending
        );
        assert!(!second.task("job").unwrap().unwrap().abort_requested);
        assert!(second.reload_task("job").unwrap());
        assert!(second.task("job").unwrap().unwrap().abort_requested);

        drop(first);
        drop(second);
        drop(verifier);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn abort_cas_reloads_external_checkpoint_and_preserves_it_on_retry() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-abort-cas-{}-{unique}.sqlite3",
            std::process::id()
        ));

        let first =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        first.register_task("blocking", 1).unwrap();
        first
            .transact(|table| {
                table.add_pending_kind("job", "blocking", None, true);
            })
            .unwrap();
        let second =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        second.register_task("blocking", 1).unwrap();
        second
            .transact(|table| {
                table.get_mut("job").unwrap().checkpoint =
                    Some(json!({"phase": "external-progress"}));
            })
            .unwrap();

        let error = first
            .abort("job")
            .expect_err("旧快照 abort 不得整记录覆盖外部 checkpoint");
        assert_eq!(error.conflict_task_id(), Some("job"));
        let reloaded = first.task("job").unwrap().unwrap();
        assert!(!reloaded.abort_requested);
        assert_eq!(
            reloaded.checkpoint,
            Some(json!({"phase": "external-progress"}))
        );

        let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let persisted = verifier
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "job")
            .unwrap();
        assert!(!persisted.abort_requested);
        assert_eq!(
            persisted.checkpoint,
            Some(json!({"phase": "external-progress"}))
        );

        assert!(first.abort("job").unwrap(), "窄重载后重试应成功");
        let persisted = verifier
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "job")
            .unwrap();
        assert!(persisted.abort_requested);
        assert_eq!(
            persisted.checkpoint,
            Some(json!({"phase": "external-progress"}))
        );

        drop(first);
        drop(second);
        drop(verifier);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn wait_imports_missing_external_dependency_and_resumes_after_terminal() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-wait-import-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let first =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let second =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        first.register_task("wait-kind", 1).unwrap();
        first.create_pending("waiter", "wait-kind").unwrap();
        second
            .create_pending("external-dep", "external-kind")
            .unwrap();

        let checkpoint = json!({"phase": "join", "attempt": 1});
        let mut executor = WaitOnceExecutor {
            on: vec!["external-dep".to_string()],
            mode: WaitMode::All,
            checkpoint: checkpoint.clone(),
            resumed_with: Vec::new(),
            wakes: Vec::new(),
        };
        let report = first
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect("外部已存在的依赖应先从持久存储导入");
        assert_eq!(report.waits, 1);
        let waiting = first.task("waiter").unwrap().unwrap();
        assert_eq!(waiting.status, TaskStatus::Waiting);
        assert_eq!(waiting.waiting_on, vec!["external-dep".to_string()]);
        assert_eq!(waiting.checkpoint, Some(checkpoint));
        assert!(first.task("external-dep").unwrap().is_some());

        second
            .transact_checked(|table| {
                table.complete(
                    "external-dep",
                    TaskOutcome::Completed {
                        result: json!({"ok": true}),
                    },
                )
            })
            .unwrap();
        assert!(first.discover_external().unwrap() >= 1);
        let resumed = first
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert_eq!(resumed.receipts, 1);
        let waiter = first.task("waiter").unwrap().unwrap();
        assert_eq!(waiter.status, TaskStatus::Terminal);
        assert_eq!(
            executor.wakes[1],
            Some(WakeReason::Tasks {
                ended: vec!["external-dep".to_string()]
            })
        );

        drop(first);
        drop(second);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn wait_detects_phantom_owned_child_after_graph_snapshot() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-wait-phantom-child-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let old_checkpoint = json!({"phase": "old-checkpoint"});
        {
            let mut store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
            let mut table = TaskTable::open(&mut store).unwrap();
            table
                .transact(&mut store, |table| {
                    table.add_pending_kind("a", "wait-kind", None, true);
                    table.add_pending_kind("b", "external-kind", None, true);
                    table.get_mut("a").unwrap().checkpoint = Some(old_checkpoint.clone());
                })
                .unwrap();
        }

        let second_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let second_table = TaskTable::from_records(second_store.replay().tasks).unwrap();
        let second = SharedTaskRuntime::new(second_table, second_store);

        struct PhantomChildStore {
            inner: crate::sqlite_store::SqliteStore,
            external: SharedTaskRuntime<crate::sqlite_store::SqliteStore>,
            inject: std::cell::Cell<bool>,
        }

        impl DurableStore for PhantomChildStore {
            fn commit<R>(
                &mut self,
                work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
            ) -> Result<R, StoreError> {
                self.inner.commit(work)
            }

            fn replay(&self) -> Snapshot {
                self.inner.replay()
            }

            fn task_records(&self) -> Result<Vec<TaskRecord>, StoreError> {
                let records = self.inner.task_records()?;
                if self.inject.replace(false) {
                    self.external
                        .transact_checked(|table| {
                            table.add_pending_kind("c", "external-kind", Some("b"), false);
                            assert!(table.mark_running("c"));
                            assert!(table.commit_wait(
                                "c",
                                json!({"phase": "c-wait"}),
                                vec!["a".to_string()],
                                WaitMode::All,
                            ));
                        })
                        .unwrap();
                }
                Ok(records)
            }
        }

        let first_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let first_table = TaskTable::from_records(first_store.replay().tasks).unwrap();
        let wrapper = PhantomChildStore {
            inner: first_store,
            external: second,
            inject: std::cell::Cell::new(true),
        };
        let first = SharedTaskRuntime::new(first_table, wrapper);
        first.register_task("wait-kind", 1).unwrap();

        let mut executor = WaitOnceExecutor {
            on: vec!["b".to_string()],
            mode: WaitMode::All,
            checkpoint: json!({"phase": "new-wait"}),
            resumed_with: Vec::new(),
            wakes: Vec::new(),
        };
        let error = first
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect_err("快照后新建的 B 前台 child C 正在等待 A，A→B 必须被 CAS 阻止");
        assert!(error.to_string().contains("依赖图"), "{error}");
        assert_eq!(executor.resumed_with.len(), 1);
        let a = first.task("a").unwrap().unwrap();
        assert_eq!(a.status, TaskStatus::Running);
        assert_eq!(a.checkpoint, Some(old_checkpoint));
        assert!(a.waiting_on.is_empty());
        assert_eq!(first.task("c").unwrap().unwrap().waiting_on, vec!["a"]);

        drop(first);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn wait_imports_external_owned_child_and_rejects_cycle() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-wait-owned-child-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let first =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        first.register_task("wait-kind", 1).unwrap();
        first.create_pending("a", "wait-kind").unwrap();
        first.create_pending("b", "external-kind").unwrap();
        let old_checkpoint = json!({"phase": "old-checkpoint"});
        first
            .transact_checked(|table| {
                table.get_mut("a").unwrap().checkpoint = Some(old_checkpoint.clone());
            })
            .unwrap();
        let second =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        second
            .transact_checked(|table| {
                table.add_pending_kind("c", "external-kind", Some("b"), false);
                assert!(table.mark_running("c"));
                assert!(table.commit_wait(
                    "c",
                    json!({"phase": "c-wait"}),
                    vec!["a".to_string()],
                    WaitMode::All,
                ));
            })
            .unwrap();

        let mut executor = WaitOnceExecutor {
            on: vec!["b".to_string()],
            mode: WaitMode::All,
            checkpoint: json!({"phase": "new-wait"}),
            resumed_with: Vec::new(),
            wakes: Vec::new(),
        };
        let error = first
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect_err("B 的 owned child C 已在等待 A，A -> B -> C -> A 必须被拒绝");
        assert!(error.to_string().contains("依赖图"), "{error}");
        assert_eq!(executor.resumed_with.len(), 1);
        let a = first.task("a").unwrap().unwrap();
        assert_eq!(a.status, TaskStatus::Running);
        assert_eq!(a.checkpoint, Some(old_checkpoint));
        assert!(a.waiting_on.is_empty());
        let c = first.task("c").unwrap().unwrap();
        assert_eq!(c.owner.as_deref(), Some("b"));
        assert_eq!(c.waiting_on, vec!["a"]);

        let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let persisted_a = verifier
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "a")
            .unwrap();
        assert_eq!(persisted_a.status, TaskStatus::Running);
        assert!(persisted_a.waiting_on.is_empty());

        drop(first);
        drop(second);
        drop(verifier);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn wait_cas_reloads_owned_child_before_cycle_retry() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-wait-owned-cas-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let old_checkpoint = json!({"phase": "old-checkpoint"});
        {
            let mut store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
            let mut table = TaskTable::open(&mut store).unwrap();
            table
                .transact(&mut store, |table| {
                    table.add_pending_kind("a", "wait-kind", None, true);
                    table.add_pending_kind("b", "external-kind", None, true);
                    table.add_pending_kind("c", "external-kind", Some("b"), false);
                    table.get_mut("a").unwrap().checkpoint = Some(old_checkpoint.clone());
                    assert!(table.mark_running("c"));
                })
                .unwrap();
        }

        let first_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let first_table = TaskTable::from_records(first_store.replay().tasks).unwrap();
        let first = SharedTaskRuntime::new(first_table, first_store);
        first.register_task("wait-kind", 1).unwrap();
        let second_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let second_table = TaskTable::from_records(second_store.replay().tasks).unwrap();
        let second = SharedTaskRuntime::new(second_table, second_store);

        struct ChangeOwnedChildThenWait {
            external: SharedTaskRuntime<crate::sqlite_store::SqliteStore>,
            calls: usize,
        }

        impl TaskExecutor for ChangeOwnedChildThenWait {
            async fn execute(
                &mut self,
                _task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                self.calls += 1;
                if self.calls == 1 {
                    self.external
                        .transact_checked(|table| {
                            assert!(table.commit_wait(
                                "c",
                                json!({"phase": "c-wait"}),
                                vec!["a".to_string()],
                                WaitMode::All,
                            ));
                        })
                        .unwrap();
                }
                TaskExecution::Wait {
                    on: vec!["b".to_string()],
                    mode: WaitMode::All,
                    checkpoint: json!({"phase": "new-wait"}),
                }
            }
        }

        let mut executor = ChangeOwnedChildThenWait {
            external: second,
            calls: 0,
        };
        let error = first
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect_err("owned child C 的新等待边必须触发 CAS，重载后拒绝成环");
        assert!(error.to_string().contains("依赖图"), "{error}");
        assert_eq!(executor.calls, 1);
        let a = first.task("a").unwrap().unwrap();
        assert_eq!(a.status, TaskStatus::Running);
        assert_eq!(a.checkpoint, Some(old_checkpoint));
        assert!(a.waiting_on.is_empty());
        assert_eq!(
            first.task("c").unwrap().unwrap().status,
            TaskStatus::Waiting
        );

        drop(first);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn wait_imports_transitive_dependencies_and_rejects_cycle() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-wait-transitive-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let first =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        first.register_task("wait-kind", 1).unwrap();
        first.create_pending("a", "wait-kind").unwrap();
        let second =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        second
            .transact_checked(|table| {
                table.add_pending_kind("b", "external-kind", None, true);
                table.add_pending_kind("c", "external-kind", None, true);
                assert!(table.mark_running("b"));
                assert!(table.mark_running("c"));
                assert!(table.commit_wait(
                    "b",
                    json!({"phase": "b-wait"}),
                    vec!["c".to_string()],
                    WaitMode::All,
                ));
                assert!(table.commit_wait(
                    "c",
                    json!({"phase": "c-wait"}),
                    vec!["a".to_string()],
                    WaitMode::All,
                ));
            })
            .unwrap();

        struct WaitFromA {
            calls: usize,
        }

        impl TaskExecutor for WaitFromA {
            async fn execute(
                &mut self,
                _task: TaskRecord,
                progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                self.calls += 1;
                assert!(progress
                    .checkpoint(json!({"phase": "old-checkpoint"}))
                    .unwrap());
                TaskExecution::Wait {
                    on: vec!["b".to_string()],
                    mode: WaitMode::All,
                    checkpoint: json!({"phase": "new-wait"}),
                }
            }
        }

        let mut executor = WaitFromA { calls: 0 };
        let error = first
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect_err("传递等待边 C -> A 已存在，A -> B 必须成环并被拒绝");
        assert!(error.to_string().contains("依赖图"), "{error}");
        assert_eq!(executor.calls, 1, "回执重试不得重新调用执行器");
        let a = first.task("a").unwrap().unwrap();
        assert_eq!(a.status, TaskStatus::Running);
        assert_eq!(a.checkpoint, Some(json!({"phase": "old-checkpoint"})));
        assert!(a.waiting_on.is_empty());
        assert_eq!(first.task("c").unwrap().unwrap().waiting_on, vec!["a"]);

        let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let persisted_a = verifier
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "a")
            .unwrap();
        assert_eq!(persisted_a.status, TaskStatus::Running);
        assert_eq!(
            persisted_a.checkpoint,
            Some(json!({"phase": "old-checkpoint"}))
        );
        assert!(persisted_a.waiting_on.is_empty());

        drop(first);
        drop(second);
        drop(verifier);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn wait_cas_reloads_transitive_dependency_before_cycle_retry() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-wait-transitive-cas-{}-{unique}.sqlite3",
            std::process::id()
        ));
        {
            let mut store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
            let mut table = TaskTable::open(&mut store).unwrap();
            table
                .transact(&mut store, |table| {
                    table.add_pending_kind("a", "wait-kind", None, true);
                    table.add_pending_kind("b", "external-kind", None, true);
                    table.add_pending_kind("c", "external-kind", None, true);
                    assert!(table.mark_running("b"));
                    assert!(table.mark_running("c"));
                    assert!(table.commit_wait(
                        "b",
                        json!({"phase": "b-wait"}),
                        vec!["c".to_string()],
                        WaitMode::All,
                    ));
                })
                .unwrap();
        }

        let first_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let first_table = TaskTable::from_records(first_store.replay().tasks).unwrap();
        let first = SharedTaskRuntime::new(first_table, first_store);
        first.register_task("wait-kind", 1).unwrap();
        let second_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let second_table = TaskTable::from_records(second_store.replay().tasks).unwrap();
        let second = SharedTaskRuntime::new(second_table, second_store);

        struct ChangeTransitiveEdgeThenWait {
            external: SharedTaskRuntime<crate::sqlite_store::SqliteStore>,
            calls: usize,
        }

        impl TaskExecutor for ChangeTransitiveEdgeThenWait {
            async fn execute(
                &mut self,
                _task: TaskRecord,
                progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                self.calls += 1;
                assert!(progress
                    .checkpoint(json!({"phase": "old-checkpoint"}))
                    .unwrap());
                if self.calls == 1 {
                    self.external
                        .transact_checked(|table| {
                            assert!(table.commit_wait(
                                "c",
                                json!({"phase": "c-wait"}),
                                vec!["a".to_string()],
                                WaitMode::All,
                            ));
                        })
                        .unwrap();
                }
                TaskExecution::Wait {
                    on: vec!["b".to_string()],
                    mode: WaitMode::All,
                    checkpoint: json!({"phase": "new-wait"}),
                }
            }
        }

        let mut executor = ChangeTransitiveEdgeThenWait {
            external: second,
            calls: 0,
        };
        let error = first
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect_err("C 的新等待边必须触发 CAS，并在重载后识别 A -> B -> C -> A");
        assert!(error.to_string().contains("依赖图"), "{error}");
        assert_eq!(executor.calls, 1, "冲突重试不得再次执行执行器");
        let a = first.task("a").unwrap().unwrap();
        assert_eq!(a.status, TaskStatus::Running);
        assert_eq!(a.checkpoint, Some(json!({"phase": "old-checkpoint"})));
        assert!(a.waiting_on.is_empty());
        assert_eq!(
            first.task("c").unwrap().unwrap().status,
            TaskStatus::Waiting
        );

        drop(first);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn wait_retries_after_two_consecutive_dependency_conflicts() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-wait-three-attempts-{}-{unique}.sqlite3",
            std::process::id()
        ));
        {
            let mut store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
            let mut table = TaskTable::open(&mut store).unwrap();
            table
                .transact(&mut store, |table| {
                    table.add_pending_kind("a", "wait-kind", None, true);
                    table.add_pending_kind("b", "external-kind", None, true);
                })
                .unwrap();
        }

        let second_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let second_table = TaskTable::from_records(second_store.replay().tasks).unwrap();
        let second = SharedTaskRuntime::new(second_table, second_store);
        let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));

        struct ConflictTwiceStore {
            inner: crate::sqlite_store::SqliteStore,
            external: SharedTaskRuntime<crate::sqlite_store::SqliteStore>,
            armed: std::sync::Arc<std::sync::atomic::AtomicBool>,
            injections: usize,
        }

        impl DurableStore for ConflictTwiceStore {
            fn commit<R>(
                &mut self,
                work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
            ) -> Result<R, StoreError> {
                if self.armed.load(std::sync::atomic::Ordering::SeqCst) && self.injections < 2 {
                    self.injections += 1;
                    assert!(self.external.reload_task("b").unwrap());
                    let revision = self.injections;
                    self.external
                        .transact_checked(|table| {
                            table.get_mut("b").unwrap().checkpoint =
                                Some(json!({"external_revision": revision}));
                        })
                        .unwrap();
                }
                self.inner.commit(work)
            }

            fn replay(&self) -> Snapshot {
                self.inner.replay()
            }

            fn task_records(&self) -> Result<Vec<TaskRecord>, StoreError> {
                self.inner.task_records()
            }
        }

        let first_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let first_table = TaskTable::from_records(first_store.replay().tasks).unwrap();
        let wrapper = ConflictTwiceStore {
            inner: first_store,
            external: second,
            armed: armed.clone(),
            injections: 0,
        };
        let first = SharedTaskRuntime::new(first_table, wrapper);
        first.register_task("wait-kind", 1).unwrap();

        struct ArmingWaitExecutor {
            armed: std::sync::Arc<std::sync::atomic::AtomicBool>,
            calls: usize,
        }

        impl TaskExecutor for ArmingWaitExecutor {
            async fn execute(
                &mut self,
                _task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                self.calls += 1;
                self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
                TaskExecution::Wait {
                    on: vec!["b".to_string()],
                    mode: WaitMode::All,
                    checkpoint: json!({"phase": "wait"}),
                }
            }
        }

        let mut executor = ArmingWaitExecutor { armed, calls: 0 };
        let report = first
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect("前两次冲突后，第三次应使用最新 B 快照提交无环等待");
        assert_eq!(
            report,
            DrainReport {
                reserved: 1,
                receipts: 0,
                sleeps: 0,
                waits: 1,
            }
        );
        assert_eq!(executor.calls, 1);
        assert_eq!(
            first.task("a").unwrap().unwrap().status,
            TaskStatus::Waiting
        );
        assert_eq!(
            first.task("b").unwrap().unwrap().checkpoint,
            Some(json!({"external_revision": 2}))
        );

        drop(first);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[tokio::test]
    async fn exhausted_receipt_conflict_requeues_only_same_attempt() {
        let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let injections = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let store = ConflictFirstReceipts {
            inner: MemoryStore::new(),
            armed: armed.clone(),
            remaining: 3,
            injections: injections.clone(),
            conflict_id: "b",
            fail_recovery: false,
            fail_next_commit: false,
        };
        let runtime = SharedTaskRuntime::open(store).unwrap();
        runtime.register_task("task", 1).unwrap();
        runtime
            .transact(|table| {
                table.add_pending_kind("a", "task", None, true);
                table.add_pending_kind("b", "task", None, true);
                assert!(table.mark_sleeping("b", Some(u64::MAX)));
            })
            .unwrap();
        let mut executor = ArmOnExecute {
            inner: WaitOnceExecutor {
                on: vec!["b".to_string()],
                mode: WaitMode::All,
                checkpoint: json!({"phase": "wait"}),
                resumed_with: Vec::new(),
                wakes: Vec::new(),
            },
            armed: armed.clone(),
        };
        let requeue_wake = std::sync::Arc::clone(runtime.requeue_wake());

        let error = runtime
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect_err("三次回执冲突后仍应向调用方返回原冲突");
        assert_eq!(error.conflict_task_id(), Some("b"));
        let requeued = runtime.task("a").unwrap().unwrap();
        assert_eq!(requeued.status, TaskStatus::Pending);
        assert_eq!(requeued.attempt, 1, "重新认领前保留旧 fencing token");
        assert_eq!(requeued.restarts, 1);
        assert_eq!(injections.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert_eq!(executor.inner.resumed_with.len(), 1);
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            requeue_wake.notified(),
        )
        .await
        .expect("成功重排后应留下 Host 唤醒许可");

        armed.store(false, std::sync::atomic::Ordering::SeqCst);
        let report = runtime
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect("撤除冲突后下一轮应重新认领");
        assert_eq!(
            report,
            DrainReport {
                reserved: 1,
                receipts: 1,
                sleeps: 0,
                waits: 0,
            }
        );
        assert_eq!(executor.inner.resumed_with.len(), 2);
        let ended = runtime.task("a").unwrap().unwrap();
        assert_eq!(ended.status, TaskStatus::Terminal);
        assert_eq!(ended.attempt, 2);
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(20),
                requeue_wake.notified(),
            )
            .await
            .is_err(),
            "正常完成回执不得发出重排唤醒"
        );
    }

    #[tokio::test]
    async fn failed_requeue_recovery_does_not_notify() {
        let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let injections = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let store = ConflictFirstReceipts {
            inner: MemoryStore::new(),
            armed: armed.clone(),
            remaining: 3,
            injections: injections.clone(),
            conflict_id: "a",
            fail_recovery: true,
            fail_next_commit: false,
        };
        let runtime = SharedTaskRuntime::open(store).unwrap();
        runtime.register_task("task", 1).unwrap();
        runtime
            .transact(|table| table.add_pending_kind("a", "task", None, true))
            .unwrap();
        let mut executor = ArmOnExecute {
            inner: FakeExecutor::default(),
            armed,
        };
        let wake = std::sync::Arc::clone(runtime.requeue_wake());

        let error = runtime
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect_err("恢复事务本身失败时必须返回错误");
        assert!(matches!(
            error,
            StoreError::Conflict { message, .. } if message == "injected recovery conflict"
        ));
        assert_eq!(injections.load(std::sync::atomic::Ordering::SeqCst), 3);
        let task = runtime.task("a").unwrap().unwrap();
        assert_eq!(task.status, TaskStatus::Running);
        assert_eq!(task.restarts, 0);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), wake.notified(),)
                .await
                .is_err(),
            "恢复未提交时不得发出立即重跑信号"
        );
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn wait_cas_reloads_external_dependency_terminal_before_retry() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-wait-cas-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let first =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let second =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        first.register_task("wait-kind", 1).unwrap();
        first.create_pending("waiter", "wait-kind").unwrap();
        second.create_pending("dep", "external-kind").unwrap();
        assert!(first.discover_external().unwrap() >= 1);

        struct CompleteDepThenWait {
            external: SharedTaskRuntime<crate::sqlite_store::SqliteStore>,
            calls: usize,
        }

        impl TaskExecutor for CompleteDepThenWait {
            async fn execute(
                &mut self,
                task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                assert_eq!(task.id, "waiter");
                self.calls += 1;
                if self.calls == 1 {
                    self.external
                        .transact_checked(|table| {
                            table.complete(
                                "dep",
                                TaskOutcome::Completed {
                                    result: json!({"ok": true}),
                                },
                            )
                        })
                        .unwrap();
                    TaskExecution::Wait {
                        on: vec!["dep".to_string()],
                        mode: WaitMode::All,
                        checkpoint: json!({"phase": "join"}),
                    }
                } else {
                    TaskExecution::Complete(TaskOutcome::Completed {
                        result: json!({"resumed": true}),
                    })
                }
            }
        }

        let mut executor = CompleteDepThenWait {
            external: second.clone(),
            calls: 0,
        };
        let report = first
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .expect("依赖 CAS 冲突后应窄重载并用同一 Wait 回执重试");
        assert_eq!(report.waits, 1);
        assert_eq!(report.receipts, 1);
        assert_eq!(executor.calls, 2, "Wait 成功后依赖已 Terminal，应重新调度");
        assert_eq!(
            first.task("dep").unwrap().unwrap().status,
            TaskStatus::Terminal
        );
        assert_eq!(
            first.task("waiter").unwrap().unwrap().status,
            TaskStatus::Terminal
        );

        drop(first);
        drop(second);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn external_terminal_dependency_releases_waiting_task() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-external-terminal-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        tasks.register_task("blocking", 1).unwrap();
        tasks
            .transact(|table| {
                table.add_pending_kind("dep", "blocking", None, true);
                table.add_pending_kind("join", "blocking", None, true);
                assert!(table.mark_running("dep"));
                assert!(table.mark_running("join"));
                assert!(table.commit_wait(
                    "join",
                    json!({"phase": "wait"}),
                    vec!["dep".to_string()],
                    WaitMode::All,
                ));
            })
            .unwrap();

        let external_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let external_table = TaskTable::from_records(external_store.replay().tasks).unwrap();
        let external = SharedTaskRuntime::new(external_table, external_store);
        external
            .transact_checked(|table| {
                assert!(table.complete(
                    "dep",
                    TaskOutcome::Completed {
                        result: json!({"ok": true}),
                    }
                ));
            })
            .unwrap();

        assert_eq!(
            tasks.discover_external().unwrap(),
            1,
            "已知依赖的外部 Terminal 变化也应被发现"
        );
        assert_eq!(
            tasks.task("dep").unwrap().unwrap().status,
            TaskStatus::Terminal
        );

        struct JoinExecutor {
            calls: Vec<(String, Vec<String>)>,
        }

        impl TaskExecutor for JoinExecutor {
            async fn execute(
                &mut self,
                task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                let ended = match task.wake {
                    Some(WakeReason::Tasks { ended }) => ended,
                    _ => Vec::new(),
                };
                self.calls.push((task.id, ended));
                TaskExecution::Complete(TaskOutcome::Completed {
                    result: json!({"ok": true}),
                })
            }
        }

        let mut executor = JoinExecutor { calls: Vec::new() };
        let report = tasks
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert_eq!(report.reserved, 1);
        assert_eq!(report.receipts, 1);
        assert_eq!(
            executor.calls,
            vec![("join".to_string(), vec!["dep".to_string()])]
        );

        drop(tasks);
        drop(external);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn external_failed_dependency_persists_fail_fast_abort_and_drains() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-external-fail-fast-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        tasks.register_task("blocking", 1).unwrap();
        tasks
            .transact(|table| {
                table.add_pending_kind("dep", "blocking", Some("join"), true);
                table.add_pending_kind("sibling", "blocking", Some("join"), true);
                table.add_pending_kind("join", "blocking", None, true);
                assert!(table.mark_running("dep"));
                assert!(table.mark_running("join"));
                assert!(table.commit_wait(
                    "join",
                    json!({"phase": "wait"}),
                    vec!["dep".to_string(), "sibling".to_string()],
                    WaitMode::FailFast,
                ));
            })
            .unwrap();

        let mut external_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let mut external_dep = external_store
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "dep")
            .unwrap();
        external_dep.status = TaskStatus::Terminal;
        external_dep.outcome = Some(TaskOutcome::Failed {
            error: crate::scheduler::TaskOutcomeError {
                message: "expected failure".to_string(),
                detail: None,
            },
            result: None,
        });
        external_dep.checkpoint = None;
        external_dep.until = None;
        external_dep.waiting_on.clear();
        external_dep.wake = None;
        external_store
            .commit(|tx| tx.put_task(external_dep))
            .unwrap();

        assert_eq!(tasks.discover_external().unwrap(), 1);
        let sibling = tasks.task("sibling").unwrap().unwrap();
        assert!(sibling.abort_requested);
        let join = tasks.task("join").unwrap().unwrap();
        assert_eq!(join.status, TaskStatus::Waiting);
        assert_eq!(join.waiting_on, vec!["dep", "sibling"]);
        assert_eq!(join.checkpoint, Some(json!({"phase": "wait"})));

        {
            let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
            let records = verifier.task_records().unwrap();
            let persisted_sibling = records
                .iter()
                .find(|record| record.id == "sibling")
                .unwrap();
            assert!(persisted_sibling.abort_requested);
            let persisted_join = records.iter().find(|record| record.id == "join").unwrap();
            assert_eq!(persisted_join.waiting_on, vec!["dep", "sibling"]);
            assert_eq!(persisted_join.checkpoint, Some(json!({"phase": "wait"})));
        }

        struct FailFastExecutor {
            calls: Vec<(String, bool, Vec<String>)>,
        }

        impl TaskExecutor for FailFastExecutor {
            async fn execute(
                &mut self,
                task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                let ended = match task.wake {
                    Some(WakeReason::Tasks { ended }) => ended,
                    _ => Vec::new(),
                };
                let aborted = task.abort_requested;
                self.calls.push((task.id, aborted, ended));
                if aborted {
                    TaskExecution::Complete(TaskOutcome::Aborted {
                        reason: Some("fail-fast".to_string()),
                        result: None,
                    })
                } else {
                    TaskExecution::Complete(TaskOutcome::Completed {
                        result: json!({"ok": true}),
                    })
                }
            }
        }

        let mut executor = FailFastExecutor { calls: Vec::new() };
        let report = tasks
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert_eq!(report.reserved, 2);
        assert_eq!(report.receipts, 2);
        assert_eq!(
            executor.calls,
            vec![
                ("sibling".to_string(), true, Vec::new()),
                (
                    "join".to_string(),
                    false,
                    vec!["dep".to_string(), "sibling".to_string()]
                ),
            ]
        );

        drop(tasks);
        drop(external_store);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn external_terminal_child_finalizes_completing_owner() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-external-finalize-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        tasks.register_task("blocking", 1).unwrap();
        let root_outcome = TaskOutcome::Completed {
            result: json!({"root": true}),
        };
        tasks
            .transact(|table| {
                table.add_pending_kind("root", "blocking", None, true);
                table.add_pending_kind("child", "blocking", Some("root"), false);
                assert!(table.mark_running("root"));
                assert!(table.commit_checkpoint("root", json!({"phase": "root"})));
                assert!(table.mark_running("child"));
                assert!(table.complete("root", root_outcome.clone()));
                assert_eq!(table.get("root").unwrap().status, TaskStatus::Completing);
            })
            .unwrap();

        let mut external_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let mut external_child = external_store
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "child")
            .unwrap();
        external_child.status = TaskStatus::Terminal;
        external_child.outcome = Some(TaskOutcome::Completed {
            result: json!({"child": true}),
        });
        external_child.checkpoint = None;
        external_child.until = None;
        external_child.waiting_on.clear();
        external_child.wake = None;
        external_store
            .commit(|tx| tx.put_task(external_child))
            .unwrap();

        assert_eq!(tasks.discover_external().unwrap(), 1);
        let child = tasks.task("child").unwrap().unwrap();
        assert_eq!(child.status, TaskStatus::Terminal);
        let root = tasks.task("root").unwrap().unwrap();
        assert_eq!(root.status, TaskStatus::Terminal);
        assert_eq!(root.outcome, Some(root_outcome));
        assert_eq!(root.checkpoint, None);

        {
            let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
            let records = verifier.task_records().unwrap();
            let persisted_root = records.iter().find(|record| record.id == "root").unwrap();
            assert_eq!(persisted_root.status, TaskStatus::Terminal);
            assert_eq!(persisted_root.outcome, root.outcome);
            assert_eq!(persisted_root.checkpoint, None);
        }

        struct NoExecution;

        impl TaskExecutor for NoExecution {
            async fn execute(
                &mut self,
                task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                panic!("已终结的 owner 不应再次执行: {}", task.id);
            }
        }

        let mut executor = NoExecution;
        let report = tasks
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert_eq!(report.reserved, 0);
        assert_eq!(report.receipts, 0);

        drop(tasks);
        drop(external_store);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn discover_external_imports_unknown_terminal_record() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-external-unseen-terminal-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let query = tasks.query_handle();
        let external =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        external
            .transact_checked(|table| {
                table.add_pending_kind("external-done", "blocking", None, true);
                assert!(table.mark_running("external-done"));
                assert!(table.complete(
                    "external-done",
                    TaskOutcome::Completed {
                        result: json!({"external": true}),
                    }
                ));
            })
            .unwrap();

        assert!(
            tasks.task("external-done").unwrap().is_none(),
            "前置条件：本地从未见过该任务"
        );
        assert_eq!(tasks.discover_external().unwrap(), 1);
        let record = tasks.task("external-done").unwrap().unwrap();
        assert_eq!(record.status, TaskStatus::Terminal);
        assert!(matches!(
            record.outcome,
            Some(TaskOutcome::Completed { result })
                if result == json!({"external": true})
        ));
        let queried = query
            .get("external-done")
            .expect("HTTP 查询快照也应看到终态");
        assert_eq!(queried.status, TaskStatus::Terminal);
        assert!(matches!(
            queried.outcome,
            Some(TaskOutcome::Completed { result })
                if result == json!({"external": true})
        ));

        drop(query);
        drop(tasks);
        drop(external);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn discover_imports_waiting_with_loaded_direct_dependencies() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-external-waiting-deps-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        tasks.register_task("blocking", 1).unwrap();
        let external =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();

        external
            .transact_checked(|table| {
                table.add_pending_kind("z-dep", "blocking", None, true);
                table.add_pending_kind("a-wait", "blocking", None, true);
                assert!(table.mark_running("a-wait"));
                assert!(table.commit_wait(
                    "a-wait",
                    json!({"phase": "wait"}),
                    ["z-dep".to_string()],
                    WaitMode::All,
                ));

                // 绕过登记校验，模拟另一个写者留下的、本地尚未加载依赖的 Waiting。
                let mut unknown = TaskRecord::pending_with_kind("m-missing", "blocking");
                unknown.status = TaskStatus::Waiting;
                unknown.waiting_on = vec!["x-never-loaded".to_string()];
                table.import_record(unknown);
            })
            .unwrap();

        assert_eq!(
            tasks.discover_external().unwrap(),
            2,
            "同批 z-dep 与依赖它的 a-wait 都应导入；缺直接依赖的 m-missing 不导入"
        );
        assert_eq!(
            tasks.task("a-wait").unwrap().unwrap().status,
            TaskStatus::Waiting
        );
        assert!(tasks.task("m-missing").unwrap().is_none());

        struct RecordingExecutor {
            calls: Vec<(String, Option<WakeReason>)>,
        }

        impl TaskExecutor for RecordingExecutor {
            async fn execute(
                &mut self,
                task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                self.calls.push((task.id.clone(), task.wake));
                TaskExecution::Complete(TaskOutcome::Completed {
                    result: json!({"ok": true}),
                })
            }
        }

        let mut executor = RecordingExecutor { calls: Vec::new() };
        let report = tasks
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert_eq!(report.reserved, 2);
        assert_eq!(report.receipts, 2);
        assert_eq!(
            executor
                .calls
                .iter()
                .map(|(id, _)| id.as_str())
                .collect::<Vec<_>>(),
            vec!["z-dep", "a-wait"]
        );
        assert!(matches!(
            &executor.calls[1].1,
            Some(WakeReason::Tasks { ended }) if ended == &vec!["z-dep".to_string()]
        ));
        assert!(tasks.task("m-missing").unwrap().is_none());

        drop(tasks);
        drop(external);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn discover_converges_transitive_waiting_chain_in_one_pass() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-external-waiting-chain-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let external =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();

        external
            .transact_checked(|table| {
                table.add_pending_kind("z-dep", "blocking", None, true);
                for id in ["b-wait", "a-wait"] {
                    table.add_pending_kind(id, "blocking", None, true);
                    assert!(table.mark_running(id));
                }
                assert!(table.commit_wait(
                    "b-wait",
                    json!({"phase": "wait-b"}),
                    ["z-dep".to_string()],
                    WaitMode::All,
                ));
                assert!(table.commit_wait(
                    "a-wait",
                    json!({"phase": "wait-a"}),
                    ["b-wait".to_string()],
                    WaitMode::All,
                ));

                table.add_pending_kind("r-running", "blocking", None, true);
                assert!(table.mark_running("r-running"));
                table.add_pending_kind("n-running-wait", "blocking", None, true);
                assert!(table.mark_running("n-running-wait"));
                assert!(table.commit_wait(
                    "n-running-wait",
                    json!({"phase": "wait-running"}),
                    ["r-running".to_string()],
                    WaitMode::All,
                ));

                let mut unknown = TaskRecord::pending_with_kind("m-missing", "blocking");
                unknown.status = TaskStatus::Waiting;
                unknown.waiting_on = vec!["x-never-loaded".to_string()];
                table.import_record(unknown);
            })
            .unwrap();

        // SQLite 按 id 读取：a-wait 先于 b-wait；单趟第二遍会漏掉 a。
        assert_eq!(tasks.discover_external().unwrap(), 3);
        for id in ["z-dep", "b-wait", "a-wait"] {
            assert!(tasks.task(id).unwrap().is_some(), "{id} 应在同一轮导入");
        }
        assert_eq!(
            tasks.task("b-wait").unwrap().unwrap().status,
            TaskStatus::Waiting
        );
        assert_eq!(
            tasks.task("a-wait").unwrap().unwrap().status,
            TaskStatus::Waiting
        );
        assert!(tasks.task("m-missing").unwrap().is_none());
        assert!(
            tasks.task("n-running-wait").unwrap().is_none(),
            "依赖仍是未导入的 Running 时，不能把 waiter 当成依赖已加载"
        );

        drop(tasks);
        drop(external);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn discover_new_fail_fast_waiter_reconciles_existing_failed_dependency() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-external-failfast-waiter-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let external =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();

        external
            .transact_checked(|table| {
                table.add_pending_kind("w-new", "blocking", None, true);
                table.add_pending_kind("d-fail", "blocking", Some("w-new"), false);
                table.add_pending_kind("p-peer", "blocking", Some("w-new"), false);
                assert!(table.mark_running("w-new"));
            })
            .unwrap();

        // w-new 作为 d-fail / p-peer 的缺失 owner 一并加载，但仅是图节点，不是本地
        // invocation；它转为 Waiting 后仍须在后续发现中窄升级，才能参与 FailFast。
        assert_eq!(tasks.discover_external().unwrap(), 3);
        assert_eq!(
            tasks.task("w-new").unwrap().unwrap().status,
            TaskStatus::Running
        );
        assert_eq!(
            tasks.task("d-fail").unwrap().unwrap().status,
            TaskStatus::Pending
        );
        assert!(!tasks.task("p-peer").unwrap().unwrap().abort_requested);

        external
            .transact_checked(|table| {
                assert!(table.commit_wait(
                    "w-new",
                    json!({"phase": "wait-fail-fast"}),
                    ["d-fail".to_string(), "p-peer".to_string()],
                    WaitMode::FailFast,
                ));
            })
            .unwrap();

        // 失败发生时 w-new 尚未导入；本地没有 waiter，无法在终结事务里传播 FailFast。
        tasks
            .transact_checked(|table| {
                assert!(table.mark_running("d-fail"));
                assert!(table.complete(
                    "d-fail",
                    TaskOutcome::Failed {
                        error: crate::scheduler::TaskOutcomeError {
                            message: "expected failure".to_string(),
                            detail: None,
                        },
                        result: None,
                    }
                ));
                assert_eq!(table.get("d-fail").unwrap().status, TaskStatus::Terminal);
            })
            .unwrap();

        // 本次只有未知 Waiting 被导入，没有新的 Terminal 记录；导入本身也必须触发图对账。
        assert_eq!(tasks.discover_external().unwrap(), 1);
        assert_eq!(
            tasks.task("w-new").unwrap().unwrap().status,
            TaskStatus::Waiting
        );
        assert!(
            tasks.task("p-peer").unwrap().unwrap().abort_requested,
            "新 FailFast waiter 见到既有失败依赖后，必须立即 abort 其余依赖"
        );
        external.reload_task("p-peer").unwrap();
        assert!(
            external.task("p-peer").unwrap().unwrap().abort_requested,
            "FailFast abort 必须已持久化，而不是只改查询快照"
        );

        drop(tasks);
        drop(external);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn discover_failed_completing_dependency_triggers_fail_fast_before_terminal() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-external-failfast-completing-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let external =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();

        external
            .transact_checked(|table| {
                table.add_pending_kind("w-fail-fast", "blocking", None, true);
                table.add_pending_kind("d-fail", "blocking", Some("w-fail-fast"), false);
                table.add_pending_kind("p-peer", "blocking", Some("w-fail-fast"), false);
                table.add_pending_kind("d-child", "blocking", Some("d-fail"), false);
                assert!(table.mark_running("w-fail-fast"));
            })
            .unwrap();
        tasks.discover_external().unwrap();

        external
            .transact_checked(|table| {
                assert!(table.commit_wait(
                    "w-fail-fast",
                    json!({"phase": "wait-fail-fast"}),
                    ["d-fail".to_string(), "p-peer".to_string()],
                    WaitMode::FailFast,
                ));
            })
            .unwrap();
        tasks.discover_external().unwrap();
        assert_eq!(
            tasks.task("w-fail-fast").unwrap().unwrap().status,
            TaskStatus::Waiting
        );

        external
            .transact_checked(|table| {
                assert!(table.mark_running("d-fail"));
                assert!(table.complete(
                    "d-fail",
                    TaskOutcome::Failed {
                        error: crate::scheduler::TaskOutcomeError {
                            message: "expected completing failure".to_string(),
                            detail: None,
                        },
                        result: None,
                    }
                ));
                assert_eq!(
                    table.get("d-fail").unwrap().status,
                    TaskStatus::Completing,
                    "live child 使失败依赖先停在 Completing"
                );
            })
            .unwrap();

        tasks.discover_external().unwrap();
        let dependency = tasks.task("d-fail").unwrap().unwrap();
        assert_eq!(dependency.status, TaskStatus::Completing);
        assert!(matches!(
            dependency.outcome,
            Some(TaskOutcome::Failed { .. })
        ));
        assert!(
            tasks.task("p-peer").unwrap().unwrap().abort_requested,
            "失败依赖在 Completing 时就必须 abort 其余 FailFast 依赖，不能等 Terminal"
        );
        external.reload_task("p-peer").unwrap();
        assert!(
            external.task("p-peer").unwrap().unwrap().abort_requested,
            "FailFast abort 必须已持久化"
        );

        drop(tasks);
        drop(external);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn discover_graph_only_running_failed_completing_triggers_fail_fast() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-external-failfast-graph-running-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let external =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();

        external
            .transact_checked(|table| {
                table.add_pending_kind("w-fail-fast", "blocking", None, true);
                table.add_pending_kind("d-fail", "blocking", Some("w-fail-fast"), false);
                table.add_pending_kind("p-peer", "blocking", Some("w-fail-fast"), false);
                table.add_pending_kind("d-child", "blocking", Some("d-fail"), false);
                assert!(table.mark_running("w-fail-fast"));
                assert!(table.mark_running("d-fail"));
            })
            .unwrap();
        tasks.discover_external().unwrap();

        external
            .transact_checked(|table| {
                assert!(table.commit_wait(
                    "w-fail-fast",
                    json!({"phase": "wait-fail-fast"}),
                    ["d-fail".to_string(), "p-peer".to_string()],
                    WaitMode::FailFast,
                ));
            })
            .unwrap();
        tasks.discover_external().unwrap();
        assert_eq!(
            tasks.task("w-fail-fast").unwrap().unwrap().status,
            TaskStatus::Waiting
        );
        assert_eq!(
            tasks.task("d-fail").unwrap().unwrap().status,
            TaskStatus::Running,
            "d-fail 是随 d-child owner 链导入的图节点，不是本地执行 invocation"
        );

        external
            .transact_checked(|table| {
                assert!(table.complete(
                    "d-fail",
                    TaskOutcome::Failed {
                        error: crate::scheduler::TaskOutcomeError {
                            message: "expected graph-only completing failure".to_string(),
                            detail: None,
                        },
                        result: None,
                    }
                ));
                assert_eq!(table.get("d-fail").unwrap().status, TaskStatus::Completing);
            })
            .unwrap();

        tasks.discover_external().unwrap();
        let dependency = tasks.task("d-fail").unwrap().unwrap();
        assert_eq!(dependency.status, TaskStatus::Completing);
        assert!(matches!(
            dependency.outcome,
            Some(TaskOutcome::Failed { .. })
        ));
        assert!(
            tasks.task("p-peer").unwrap().unwrap().abort_requested,
            "无本地 invocation 的 Running 图节点也应在失败 Completing 时触发 FailFast"
        );
        external.reload_task("p-peer").unwrap();
        assert!(
            external.task("p-peer").unwrap().unwrap().abort_requested,
            "FailFast abort 必须已持久化"
        );

        drop(tasks);
        drop(external);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn discover_completed_completing_owner_finalizes_after_terminal_child() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-external-completed-owner-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let external =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();

        external
            .transact_checked(|table| {
                table.add_pending_kind("root", "blocking", None, true);
            })
            .unwrap();
        assert_eq!(tasks.discover_external().unwrap(), 1);
        external
            .create_pending_owned("child", "blocking", Some("root"))
            .unwrap();

        let root_outcome = TaskOutcome::Completed {
            result: json!({"root": true}),
        };
        external
            .transact_checked(|table| {
                assert!(table.mark_running("root"));
                assert!(table.mark_running("child"));
                assert!(table.complete("root", root_outcome.clone()));
                assert_eq!(table.get("root").unwrap().status, TaskStatus::Completing);
            })
            .unwrap();

        // 直接写入 child Terminal，模拟另一个提交只发布 child 终态、尚未替 root 做收尾。
        let mut external_child = external.task("child").unwrap().unwrap();
        external_child.status = TaskStatus::Terminal;
        external_child.outcome = Some(TaskOutcome::Completed {
            result: json!({"child": true}),
        });
        external_child.checkpoint = None;
        external_child.until = None;
        external_child.waiting_on.clear();
        external_child.wake = None;
        external
            .transact_checked(|table| table.import_record(external_child))
            .unwrap();

        assert_eq!(
            tasks.task("root").unwrap().unwrap().status,
            TaskStatus::Pending,
            "前置条件：本地没有手动 reload root 的 Completing 快照"
        );
        tasks.discover_external().unwrap();
        assert_eq!(
            tasks.task("child").unwrap().unwrap().status,
            TaskStatus::Terminal
        );
        let root = tasks.task("root").unwrap().unwrap();
        assert_eq!(root.status, TaskStatus::Terminal);
        assert_eq!(root.outcome, Some(root_outcome));
        assert_eq!(root.checkpoint, None);
        external.reload_task("root").unwrap();
        assert_eq!(
            external.task("root").unwrap().unwrap().status,
            TaskStatus::Terminal,
            "本地 finalize 必须已持久化，而不是只改查询快照"
        );

        drop(tasks);
        drop(external);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn discover_terminal_child_loads_missing_completing_owner_and_finalizes() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-external-terminal-owner-chain-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let external =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();

        let root_outcome = TaskOutcome::Completed {
            result: json!({"root": true}),
        };
        external
            .transact_checked(|table| {
                table.add_pending_kind("root", "blocking", None, true);
                table.add_pending_kind("child", "blocking", Some("root"), false);
                assert!(table.mark_running("root"));
                assert!(table.mark_running("child"));
                assert!(table.complete("root", root_outcome.clone()));
                assert_eq!(table.get("root").unwrap().status, TaskStatus::Completing);
            })
            .unwrap();
        let mut external_child = external.task("child").unwrap().unwrap();
        external_child.status = TaskStatus::Terminal;
        external_child.outcome = Some(TaskOutcome::Completed {
            result: json!({"child": true}),
        });
        external_child.checkpoint = None;
        external_child.until = None;
        external_child.waiting_on.clear();
        external_child.wake = None;
        external
            .transact_checked(|table| table.import_record(external_child))
            .unwrap();

        assert!(tasks.task("root").unwrap().is_none());
        assert!(tasks.task("child").unwrap().is_none());
        tasks.discover_external().unwrap();

        assert_eq!(
            tasks.task("child").unwrap().unwrap().status,
            TaskStatus::Terminal
        );
        let root = tasks.task("root").unwrap().unwrap();
        assert_eq!(
            root.status,
            TaskStatus::Terminal,
            "补载的 Completing owner 应在 child Terminal 后由同一 reconcile 收尾"
        );
        assert_eq!(root.outcome, Some(root_outcome));
        external.reload_task("root").unwrap();
        assert_eq!(
            external.task("root").unwrap().unwrap().status,
            TaskStatus::Terminal,
            "owner 收尾必须已持久化"
        );

        drop(tasks);
        drop(external);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn discover_unknown_terminal_child_finalizes_known_completing_owner() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-external-unseen-child-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        let external =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();

        external
            .transact_checked(|table| {
                table.add_pending_kind("root", "blocking", None, true);
            })
            .unwrap();
        assert_eq!(tasks.discover_external().unwrap(), 1);
        external
            .create_pending_owned("child", "blocking", Some("root"))
            .unwrap();

        let root_outcome = TaskOutcome::Completed {
            result: json!({"root": true}),
        };
        external
            .transact_checked(|table| {
                assert!(table.mark_running("root"));
                assert!(table.mark_running("child"));
                assert!(table.complete("root", root_outcome.clone()));
                assert_eq!(table.get("root").unwrap().status, TaskStatus::Completing);
            })
            .unwrap();

        let mut external_child = external.task("child").unwrap().unwrap();
        external_child.status = TaskStatus::Terminal;
        external_child.outcome = Some(TaskOutcome::Completed {
            result: json!({"child": true}),
        });
        external_child.checkpoint = None;
        external_child.until = None;
        external_child.waiting_on.clear();
        external_child.wake = None;
        external
            .transact_checked(|table| table.import_record(external_child))
            .unwrap();

        assert!(tasks.reload_task("root").unwrap());
        assert_eq!(
            tasks.task("root").unwrap().unwrap().status,
            TaskStatus::Completing
        );
        assert!(
            tasks.task("child").unwrap().is_none(),
            "前置条件：本地只窄重载了 root，从未见过 child"
        );

        assert_eq!(tasks.discover_external().unwrap(), 1);
        assert_eq!(
            tasks.task("child").unwrap().unwrap().status,
            TaskStatus::Terminal
        );
        let root = tasks.task("root").unwrap().unwrap();
        assert_eq!(root.status, TaskStatus::Terminal);
        assert_eq!(root.outcome, Some(root_outcome));
        assert_eq!(root.checkpoint, None);

        drop(tasks);
        drop(external);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn discover_reconcile_conflict_remains_pending_for_next_discovery() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-reconcile-pending-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        tasks.register_task("blocking", 1).unwrap();
        let root_outcome = TaskOutcome::Completed {
            result: json!({"root": true}),
        };
        tasks
            .transact(|table| {
                table.add_pending_kind("root", "blocking", None, true);
                table.add_pending_kind("child", "blocking", Some("root"), false);
                assert!(table.mark_running("root"));
                assert!(table.mark_running("child"));
                assert!(table.complete("root", root_outcome.clone()));
            })
            .unwrap();

        let mut external_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let records = external_store.task_records().unwrap();
        let mut external_root = records
            .iter()
            .find(|record| record.id == "root")
            .unwrap()
            .clone();
        let mut external_child = records
            .iter()
            .find(|record| record.id == "child")
            .unwrap()
            .clone();
        external_root.version = 2;
        external_child.status = TaskStatus::Terminal;
        external_child.outcome = Some(TaskOutcome::Completed {
            result: json!({"child": true}),
        });
        external_child.checkpoint = None;
        external_child.until = None;
        external_child.waiting_on.clear();
        external_child.wake = None;
        external_store
            .commit(|tx| {
                tx.put_task(external_root)?;
                tx.put_task(external_child)
            })
            .unwrap();

        let error = tasks.discover_external().unwrap_err();
        assert_eq!(error.conflict_task_id(), Some("root"));
        let root = tasks.task("root").unwrap().unwrap();
        assert_eq!(root.status, TaskStatus::Completing);
        assert_eq!(root.version, 2);

        // child 已在上一轮导入；没有新 Terminal 时，pending 对账仍必须重试。
        assert_eq!(tasks.discover_external().unwrap(), 0);
        let root = tasks.task("root").unwrap().unwrap();
        assert_eq!(root.status, TaskStatus::Terminal);
        assert_eq!(root.version, 2);
        assert_eq!(root.outcome, Some(root_outcome));

        let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let persisted_root = verifier
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "root")
            .unwrap();
        assert_eq!(persisted_root.status, TaskStatus::Terminal);
        assert_eq!(persisted_root.version, 2);

        drop(tasks);
        drop(external_store);
        drop(verifier);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn external_abort_marks_completing_owner_and_cascades() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-completing-abort-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        tasks.register_task("blocking", 1).unwrap();
        let root_outcome = TaskOutcome::Completed {
            result: json!({"root": true}),
        };
        tasks
            .transact(|table| {
                table.add_pending_kind("root", "blocking", None, true);
                table.add_pending_kind("child", "blocking", Some("root"), false);
                assert!(table.mark_running("root"));
                assert!(table.complete("root", root_outcome.clone()));
                assert_eq!(table.get("root").unwrap().status, TaskStatus::Completing);
            })
            .unwrap();

        let mut external_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let mut external_root = external_store
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "root")
            .unwrap();
        external_root.abort_requested = true;
        external_root.abort_reason = None;
        external_store
            .commit(|tx| tx.put_task(external_root))
            .unwrap();

        assert_eq!(tasks.discover_external().unwrap(), 1);
        assert!(tasks.task("root").unwrap().unwrap().abort_requested);
        assert!(tasks.task("child").unwrap().unwrap().abort_requested);
        {
            let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
            let records = verifier.task_records().unwrap();
            let persisted_root = records.iter().find(|record| record.id == "root").unwrap();
            assert!(persisted_root.abort_requested);
            let persisted_child = records.iter().find(|record| record.id == "child").unwrap();
            assert!(persisted_child.abort_requested);
        }

        struct AbortChildExecutor {
            calls: Vec<(String, bool)>,
        }

        impl TaskExecutor for AbortChildExecutor {
            async fn execute(
                &mut self,
                task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                let aborted = task.abort_requested;
                self.calls.push((task.id, aborted));
                if aborted {
                    TaskExecution::Complete(TaskOutcome::Aborted {
                        reason: Some("cascaded".to_string()),
                        result: None,
                    })
                } else {
                    TaskExecution::Complete(TaskOutcome::Completed {
                        result: json!({"child": true}),
                    })
                }
            }
        }

        let mut executor = AbortChildExecutor { calls: Vec::new() };
        let report = tasks
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert_eq!(report.reserved, 1);
        assert_eq!(report.receipts, 1);
        assert_eq!(executor.calls, vec![("child".to_string(), true)]);
        let root = tasks.task("root").unwrap().unwrap();
        assert_eq!(root.status, TaskStatus::Terminal);
        assert_eq!(root.outcome, Some(root_outcome));

        drop(tasks);
        drop(external_store);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn completion_does_not_overwrite_external_owner_progress() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-receipt-owner-cas-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        tasks.register_task("blocking", 1).unwrap();
        let root_outcome = TaskOutcome::Completed {
            result: json!({"root": true}),
        };
        tasks
            .transact(|table| {
                table.add_pending_kind("root", "blocking", None, true);
                table.add_pending_kind("child", "blocking", Some("root"), false);
                assert!(table.mark_running("root"));
                assert!(table.complete("root", root_outcome));
            })
            .unwrap();

        let mut external_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let mut external_root = external_store
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "root")
            .unwrap();
        external_root.version = 2;
        external_store
            .commit(|tx| tx.put_task(external_root))
            .unwrap();

        struct CompleteChild {
            calls: usize,
        }

        impl TaskExecutor for CompleteChild {
            async fn execute(
                &mut self,
                _task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                self.calls += 1;
                TaskExecution::Complete(TaskOutcome::Completed {
                    result: json!({"child": true}),
                })
            }
        }

        let mut executor = CompleteChild { calls: 0 };
        let report = tasks
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert_eq!(report.reserved, 1);
        assert_eq!(report.receipts, 1);
        assert_eq!(executor.calls, 1);

        let root = tasks.task("root").unwrap().unwrap();
        assert_eq!(root.status, TaskStatus::Terminal);
        assert_eq!(root.version, 2);
        let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let records = verifier.task_records().unwrap();
        let persisted_root = records.iter().find(|record| record.id == "root").unwrap();
        assert_eq!(persisted_root.status, TaskStatus::Terminal);
        assert_eq!(persisted_root.version, 2);
        let persisted_child = records.iter().find(|record| record.id == "child").unwrap();
        assert_eq!(persisted_child.status, TaskStatus::Terminal);

        drop(tasks);
        drop(external_store);
        drop(verifier);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn receipt_conflict_reloads_all_completing_owners() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-receipt-owner-chain-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let tasks =
            SharedTaskRuntime::open(crate::sqlite_store::SqliteStore::open(&db).unwrap()).unwrap();
        tasks.register_task("blocking", 1).unwrap();
        tasks
            .transact(|table| {
                table.add_pending_kind("root", "blocking", None, true);
                table.add_pending_kind("mid", "blocking", Some("root"), false);
                table.add_pending_kind("child", "blocking", Some("mid"), false);
                assert!(table.mark_running("root"));
                assert!(table.complete(
                    "root",
                    TaskOutcome::Completed {
                        result: json!({"root": true}),
                    }
                ));
                assert!(table.mark_running("mid"));
                assert!(table.complete(
                    "mid",
                    TaskOutcome::Completed {
                        result: json!({"mid": true}),
                    }
                ));
                assert_eq!(table.get("root").unwrap().status, TaskStatus::Completing);
                assert_eq!(table.get("mid").unwrap().status, TaskStatus::Completing);
            })
            .unwrap();

        let mut external_store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let records = external_store.task_records().unwrap();
        let mut external_root = records
            .iter()
            .find(|record| record.id == "root")
            .unwrap()
            .clone();
        let mut external_mid = records
            .iter()
            .find(|record| record.id == "mid")
            .unwrap()
            .clone();
        external_root.version = 2;
        external_mid.version = 2;
        external_store
            .commit(|tx| {
                tx.put_task(external_root)?;
                tx.put_task(external_mid)
            })
            .unwrap();

        struct CompleteChild {
            calls: usize,
        }

        impl TaskExecutor for CompleteChild {
            async fn execute(
                &mut self,
                _task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                self.calls += 1;
                TaskExecution::Complete(TaskOutcome::Completed {
                    result: json!({"child": true}),
                })
            }
        }

        let mut executor = CompleteChild { calls: 0 };
        let report = tasks
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert_eq!(report.reserved, 1);
        assert_eq!(report.receipts, 1);
        assert_eq!(executor.calls, 1);

        let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let records = verifier.task_records().unwrap();
        for id in ["root", "mid", "child"] {
            let record = records.iter().find(|record| record.id == id).unwrap();
            assert_eq!(record.status, TaskStatus::Terminal, "{id}");
        }
        for id in ["root", "mid"] {
            let record = records.iter().find(|record| record.id == id).unwrap();
            assert_eq!(record.version, 2, "{id}");
        }

        drop(tasks);
        drop(external_store);
        drop(verifier);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn external_abort_releases_waiting_without_importing_dependency_changes() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let db = std::env::temp_dir().join(format!(
            "fasti-waiting-abort-{}-{unique}.sqlite3",
            std::process::id()
        ));
        let store = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let tasks = SharedTaskRuntime::open(store).unwrap();
        tasks.register_task("blocking", 1).unwrap();
        tasks
            .transact(|table| {
                table.add_pending_kind("dep", "blocking", None, true);
                table.add_pending_kind("join", "blocking", None, true);
                assert!(table.mark_running("dep"));
                assert!(table.mark_running("join"));
                assert!(table.commit_wait(
                    "join",
                    json!({"phase": "wait"}),
                    vec!["dep".to_string()],
                    WaitMode::All,
                ));
            })
            .unwrap();

        let mut external = crate::sqlite_store::SqliteStore::open(&db).unwrap();
        let mut join = external
            .task_records()
            .unwrap()
            .into_iter()
            .find(|record| record.id == "join")
            .unwrap();
        assert_eq!(join.status, TaskStatus::Waiting);
        join.abort_requested = true;
        join.abort_reason = None;
        join.waiting_on = vec!["forged-external-dependency".to_string()];
        join.wait_mode = WaitMode::Any;
        join.checkpoint = Some(json!({"phase": "external-must-not-merge"}));
        external.commit(|tx| tx.put_task(join)).unwrap();
        drop(external);

        assert_eq!(tasks.discover_external().unwrap(), 1);
        let joined = tasks.task("join").unwrap().unwrap();
        assert!(joined.abort_requested);
        assert_eq!(joined.waiting_on, vec!["dep".to_string()]);
        assert_eq!(joined.wait_mode, WaitMode::All);
        assert_eq!(joined.checkpoint, Some(json!({"phase": "wait"})));
        assert_eq!(joined.status, TaskStatus::Waiting);
        {
            let verifier = crate::sqlite_store::SqliteStore::open(&db).unwrap();
            let persisted = verifier
                .task_records()
                .unwrap()
                .into_iter()
                .find(|record| record.id == "join")
                .unwrap();
            assert_eq!(
                persisted.checkpoint,
                Some(json!({"phase": "external-must-not-merge"})),
                "外部 abort 合并不得把本地旧 checkpoint 整行写回"
            );
            assert_eq!(persisted.waiting_on, vec!["forged-external-dependency"]);
        }
        assert_eq!(
            tasks.task("dep").unwrap().unwrap().status,
            TaskStatus::Running
        );

        struct AbortAwareExecutor {
            executed: Vec<String>,
        }

        impl TaskExecutor for AbortAwareExecutor {
            async fn execute(
                &mut self,
                task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                self.executed.push(task.id);
                if task.abort_requested {
                    TaskExecution::Complete(TaskOutcome::Aborted {
                        reason: Some(format!("{:?}", CancelSource::Parent)),
                        result: None,
                    })
                } else {
                    TaskExecution::Complete(TaskOutcome::Completed {
                        result: json!({"ok": true}),
                    })
                }
            }
        }

        let mut executor = AbortAwareExecutor {
            executed: Vec::new(),
        };
        let report = tasks
            .drain_ready(&mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert_eq!(report.reserved, 1);
        assert_eq!(report.receipts, 1);
        assert_eq!(executor.executed, vec!["join".to_string()]);
        let ended = tasks.task("join").unwrap().unwrap();
        assert_eq!(ended.status, TaskStatus::Terminal);
        assert!(matches!(ended.outcome, Some(TaskOutcome::Aborted { .. })));
        assert_eq!(
            tasks.task("dep").unwrap().unwrap().status,
            TaskStatus::Running
        );

        drop(tasks);
        for suffix in ["", "-wal", "-shm"] {
            let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
            let _ = std::fs::remove_file(path);
        }
    }

    #[tokio::test]
    async fn sleep_is_persisted_until_due_and_resumes_with_checkpoint_after_reopen() {
        let mut store = MemoryStore::new();
        let mut tasks = open_table(&mut store);
        add_job(&mut tasks, &mut store, "job");
        let checkpoint = json!({"phase": "poll", "attempt": 2});
        let mut executor = SleepOnceExecutor {
            until_ms: 100,
            checkpoint: checkpoint.clone(),
            resumed_with: Vec::new(),
            wakes: Vec::new(),
        };

        let slept = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
            .await
            .expect("sleep receipt");
        assert_eq!(
            slept,
            DrainReport {
                reserved: 1,
                receipts: 0,
                sleeps: 1,
                waits: 0,
            }
        );
        let sleeping = tasks.get("job").expect("sleeping job");
        assert_eq!(sleeping.status, TaskStatus::Sleeping);
        assert_eq!(sleeping.until, Some(100));
        assert_eq!(sleeping.checkpoint, Some(checkpoint.clone()));
        assert_eq!(sleeping.outcome, None);

        drop(tasks);
        let mut recovered = open_table(&mut store);
        let before_due = drain_ready(
            &mut recovered,
            &mut store,
            &mut executor,
            &FakeClock::new(99),
        )
        .await
        .expect("not due");
        assert_eq!(before_due, DrainReport::default());
        assert_eq!(executor.resumed_with.len(), 1);
        assert_eq!(
            recovered.get("job").expect("still sleeping").status,
            TaskStatus::Sleeping
        );

        let due = drain_ready(
            &mut recovered,
            &mut store,
            &mut executor,
            &FakeClock::new(100),
        )
        .await
        .expect("due wake");
        assert_eq!(
            due,
            DrainReport {
                reserved: 1,
                receipts: 1,
                sleeps: 0,
                waits: 0,
            }
        );
        assert_eq!(
            executor.resumed_with,
            vec![None, Some(checkpoint)],
            "到期重跑必须带着睡眠时持久化的 checkpoint"
        );
        assert_eq!(
            executor.wakes,
            vec![None, Some(WakeReason::Time)],
            "只有到期后的认领应给出 time wake"
        );
        let ended = recovered.get("job").expect("ended");
        assert_eq!(ended.status, TaskStatus::Terminal);
        assert_eq!(ended.until, None);
        assert_eq!(ended.checkpoint, None);
    }

    #[tokio::test]
    async fn drain_rereads_clock_before_each_claim() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::Arc;

        #[derive(Clone)]
        struct SharedClock(Arc<AtomicU64>);

        impl Clock for SharedClock {
            fn now_ms(&self) -> u64 {
                self.0.load(Ordering::SeqCst)
            }
        }

        struct AdvanceClockExecutor {
            clock: SharedClock,
            calls: Vec<String>,
        }

        impl TaskExecutor for AdvanceClockExecutor {
            async fn execute(
                &mut self,
                task: TaskRecord,
                _progress: &mut TaskProgress<'_>,
            ) -> TaskExecution {
                self.calls.push(task.id.clone());
                if task.id == "first" {
                    self.clock.0.store(100, Ordering::SeqCst);
                }
                TaskExecution::Complete(TaskOutcome::Completed {
                    result: json!({"ok": true}),
                })
            }
        }

        let mut store = MemoryStore::new();
        let mut tasks = open_table(&mut store);
        add_job(&mut tasks, &mut store, "first");
        add_job(&mut tasks, &mut store, "sleeper");
        assert!(tasks
            .transact(&mut store, |table| table
                .mark_sleeping("sleeper", Some(100)))
            .expect("persist sleeping task"));
        let clock = SharedClock(Arc::new(AtomicU64::new(0)));
        let mut executor = AdvanceClockExecutor {
            clock: clock.clone(),
            calls: Vec::new(),
        };

        let report = drain_ready(&mut tasks, &mut store, &mut executor, &clock)
            .await
            .expect("drain with advancing clock");

        assert_eq!(report.reserved, 2);
        assert_eq!(report.receipts, 2);
        assert_eq!(executor.calls, vec!["first", "sleeper"]);
    }

    #[tokio::test]
    async fn wait_survives_reopen_and_resumes_after_dependency_terminal() {
        let mut store = MemoryStore::new();
        let mut tasks = open_table(&mut store);
        add_job(&mut tasks, &mut store, "dep");
        add_job(&mut tasks, &mut store, "waiter");
        tasks
            .transact(&mut store, |table| table.mark_sleeping("dep", Some(1_000)))
            .expect("persist live dependency");
        let checkpoint = json!({"phase": "join", "attempt": 2});
        let mut executor = WaitOnceExecutor {
            on: vec!["dep".to_string()],
            mode: WaitMode::All,
            checkpoint: checkpoint.clone(),
            resumed_with: Vec::new(),
            wakes: Vec::new(),
        };

        let waited = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
            .await
            .expect("wait receipt");
        assert_eq!(
            waited,
            DrainReport {
                reserved: 1,
                receipts: 0,
                sleeps: 0,
                waits: 1,
            }
        );
        let waiting = tasks.get("waiter").expect("waiting job");
        assert_eq!(waiting.status, TaskStatus::Waiting);
        assert_eq!(waiting.waiting_on, vec!["dep".to_string()]);
        assert_eq!(waiting.wait_mode, WaitMode::All);
        assert_eq!(waiting.checkpoint, Some(checkpoint.clone()));
        assert_eq!(waiting.outcome, None);

        drop(tasks);
        let mut recovered = open_table(&mut store);
        let replayed = recovered.get("waiter").expect("replayed waiter");
        assert_eq!(replayed.status, TaskStatus::Waiting);
        assert_eq!(replayed.waiting_on, vec!["dep".to_string()]);
        assert_eq!(replayed.checkpoint, Some(checkpoint.clone()));

        let blocked = drain_ready(
            &mut recovered,
            &mut store,
            &mut executor,
            &FakeClock::new(0),
        )
        .await
        .expect("dependency still live");
        assert_eq!(blocked, DrainReport::default());
        assert_eq!(executor.resumed_with.len(), 1);

        recovered
            .transact(&mut store, |table| {
                table.complete(
                    "dep",
                    TaskOutcome::Completed {
                        result: json!({"done": true}),
                    },
                )
            })
            .expect("persist dependency outcome");
        let resumed = drain_ready(
            &mut recovered,
            &mut store,
            &mut executor,
            &FakeClock::new(0),
        )
        .await
        .expect("dependency terminal");
        assert_eq!(
            resumed,
            DrainReport {
                reserved: 1,
                receipts: 1,
                sleeps: 0,
                waits: 0,
            }
        );
        assert_eq!(executor.resumed_with, vec![None, Some(checkpoint)]);
        assert_eq!(
            executor.wakes,
            vec![
                None,
                Some(WakeReason::Tasks {
                    ended: vec!["dep".to_string()]
                })
            ]
        );
        let ended = recovered.get("waiter").expect("ended waiter");
        assert_eq!(ended.status, TaskStatus::Terminal);
        assert!(ended.waiting_on.is_empty());
        assert_eq!(ended.checkpoint, None);
    }

    #[tokio::test]
    async fn any_wait_wake_lists_only_ended_dependencies_and_survives_reopen() {
        let mut store = MemoryStore::new();
        let mut tasks = open_table(&mut store);
        add_job(&mut tasks, &mut store, "a");
        add_job(&mut tasks, &mut store, "b");
        add_job(&mut tasks, &mut store, "waiter");
        tasks
            .transact(&mut store, |table| {
                table.mark_sleeping("a", Some(1_000));
                table.mark_sleeping("b", Some(1_000));
            })
            .expect("persist dependencies");
        let mut executor = WaitOnceExecutor {
            on: vec!["a".to_string(), "b".to_string()],
            mode: WaitMode::Any,
            checkpoint: json!({"phase": "any-join"}),
            resumed_with: Vec::new(),
            wakes: Vec::new(),
        };

        let waited = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
            .await
            .expect("register any wait");
        assert_eq!(waited.waits, 1);
        tasks
            .transact(&mut store, |table| {
                table.complete(
                    "a",
                    TaskOutcome::Completed {
                        result: json!({"first": true}),
                    },
                )
            })
            .expect("finish only a");
        let claimed = tasks
            .transact(&mut store, |table| table.reserve_next(0))
            .expect("persist wake claim")
            .expect("any waiter is ready");
        let ended = vec!["a".to_string()];
        assert_eq!(claimed.status, TaskStatus::Running);
        assert_eq!(
            claimed.wake,
            Some(WakeReason::Tasks {
                ended: ended.clone()
            })
        );

        drop(tasks);
        let mut recovered = open_table(&mut store);
        let replayed = recovered.get("waiter").expect("recovered waiter");
        assert_eq!(replayed.status, TaskStatus::Pending);
        assert_eq!(replayed.restarts, 1);
        assert_eq!(
            replayed.wake,
            Some(WakeReason::Tasks {
                ended: ended.clone()
            })
        );

        let report = drain_ready(
            &mut recovered,
            &mut store,
            &mut executor,
            &FakeClock::new(0),
        )
        .await
        .expect("resume with wake");
        assert_eq!(report.reserved, 1);
        assert_eq!(report.receipts, 1);
        assert_eq!(
            executor.wakes,
            vec![None, Some(WakeReason::Tasks { ended })]
        );
        assert_eq!(recovered.get("b").expect("b").status, TaskStatus::Sleeping);
        assert_eq!(recovered.get("waiter").expect("waiter").wake, None);
    }

    #[tokio::test]
    async fn invalid_wait_receipt_does_not_replace_checkpoint_or_register_dependencies() {
        let old_checkpoint = json!({"phase": "before", "attempt": 1});
        let cases = vec![
            (
                vec!["missing".to_string()],
                json!({"phase": "join", "attempt": 1}),
            ),
            (vec!["dep".to_string()], json!({"attempt": 1})),
        ];

        for (on, new_checkpoint) in cases {
            let mut store = MemoryStore::new();
            let mut tasks = open_table(&mut store);
            add_job(&mut tasks, &mut store, "dep");
            add_job(&mut tasks, &mut store, "job");
            tasks
                .transact(&mut store, |table| {
                    table.mark_sleeping("dep", Some(1_000));
                    let job = table.get_mut("job").expect("job");
                    job.checkpoint = Some(old_checkpoint.clone());
                    job.restarts = 4;
                })
                .expect("seed task state");
            let mut executor = InvalidWaitExecutor {
                on,
                checkpoint: new_checkpoint,
            };

            let error = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
                .await
                .expect_err("invalid wait must be rejected");
            assert!(matches!(error, StoreError::Backend(message) if message.contains("等待回执")));
            let running = tasks.get("job").expect("job remains running");
            assert_eq!(running.status, TaskStatus::Running);
            assert!(running.waiting_on.is_empty());
            assert_eq!(running.checkpoint, Some(old_checkpoint.clone()));
            assert_eq!(running.restarts, 4);
            assert_eq!(running.outcome, None);

            let persisted = store
                .replay()
                .tasks
                .into_iter()
                .find(|task| task.id == "job")
                .expect("persisted job");
            assert_eq!(persisted.status, TaskStatus::Running);
            assert!(persisted.waiting_on.is_empty());
            assert_eq!(persisted.checkpoint, Some(old_checkpoint.clone()));
            assert_eq!(persisted.restarts, 4);
        }
    }

    fn runtime_with_abort_commit_failure() -> SharedTaskRuntime<FailCommitAt> {
        let store = FailCommitAt {
            inner: MemoryStore::new(),
            fail_at: 2,
            commits: 0,
        };
        let runtime = SharedTaskRuntime::open(store).unwrap();
        runtime.register_task("task", 1).unwrap();
        runtime.transact(|table| table.add_pending("job")).unwrap();
        runtime
    }

    #[tokio::test]
    async fn abort_receipt_error_does_not_requeue_and_fire_and_forget_retries() {
        let runtime = runtime_with_abort_commit_failure();
        let mut executor = FakeExecutor::default();
        let clock = FakeClock::new(0);
        let mut receipt = runtime.abort_handle().request_abort_with_receipt("job");

        let first = runtime.drain_ready(&mut executor, &clock).await;
        assert!(first.is_err(), "注入的 abort 事务失败必须中止本轮 drain");
        assert!(
            receipt.try_recv().expect("应有回执").is_err(),
            "有回执命令应收到持久提交错误"
        );
        runtime.store.borrow_mut().fail_at = usize::MAX;

        let second = runtime.drain_ready(&mut executor, &clock).await.unwrap();
        assert_eq!(second.reserved, 1);
        let record = runtime.task("job").unwrap().unwrap();
        assert_eq!(record.status, TaskStatus::Terminal);
        assert!(
            !record.abort_requested,
            "有回执命令失败后由调用方决定重试，不得暗中再次提交"
        );

        let runtime = runtime_with_abort_commit_failure();
        let mut executor = FakeExecutor::default();
        runtime.abort_handle().request_abort("job");
        let first = runtime.drain_ready(&mut executor, &clock).await;
        assert!(first.is_err());
        runtime.store.borrow_mut().fail_at = usize::MAX;

        let second = runtime.drain_ready(&mut executor, &clock).await.unwrap();
        assert_eq!(second.reserved, 1);
        let record = runtime.task("job").unwrap().unwrap();
        assert_eq!(record.status, TaskStatus::Terminal);
        assert!(
            record.abort_requested,
            "无回执命令失败后必须保留在队首并在下一轮成功提交"
        );
    }
}
