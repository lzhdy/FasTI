//! 任务记录及独立事务端口。无需打开会话历史或接触会话队列。
pub use crate::storage_error::StoreError;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// 任务所处的调度阶段（对齐 pi `TaskState.status`：pending/running/waiting/sleeping/
/// completing/terminal）。此处只描述记录在内存表中的调度阶段，不绑定 Agent 运行状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    /// 已入表、等待被调度（pi pending）。
    Pending,
    /// 正在执行中（pi running）。
    Running,
    /// 等待其它任务 / 信号（pi waiting），不按时间到期。
    Waiting,
    /// 睡眠到 `until` 或只等信号（pi sleeping）。
    Sleeping,
    /// 结果已决定，但仍在等普通前台 owned work 清空；不再执行代码或参与认领。
    Completing,
    /// 已终结，保留持久结果回执，不再参与排空。
    Terminal,
}

/// 持久化的任务错误快照，对齐 pi `TaskOutcomeError`：不保存运行时异常对象。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskOutcomeError {
    pub message: String,
    pub detail: Option<Value>,
}

/// 非用户主动 abort 的原因。当前只有 pi 的 `restart`：任务在重启后被遗弃并等待
/// abort handler；它与普通 abort 的调度差别是不能绕过任务定义 fit。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AbortReason {
    /// 任务因宿主重启 / 崩溃恢复被遗弃，而不是收到普通取消请求。
    Restart,
}

/// 任务结束时决定的持久结果，对齐 pi `TaskOutcome` 五种状态。结果使用 JSON 值，
/// 与整条任务记录一起序列化进持久存储。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskOutcome {
    /// 正常完成，`result` 为任务实现给出的 JSON 结果（显式 null 与无结果不同）。
    Completed { result: Value },
    /// 任务实现明确提交的可预期失败，可携带部分结果。
    Failed {
        error: TaskOutcomeError,
        result: Option<Value>,
    },
    /// 任务 abort 协议已显式处理取消，可携带原因与部分结果。
    Aborted {
        reason: Option<String>,
        result: Option<Value>,
    },
    /// 定义或迁移不可用，无法恢复执行。
    Orphaned { reason: String },
    /// 运行时检测到的契约失败，例如未捕获异常或没有持久进展。
    Faulted { error: TaskOutcomeError },
}

/// 等待依赖的满足方式。对齐 pi `state.policy`：`All` 对应 `allSettled`，全部依赖离开
/// live 后才唤醒；`Any` 任一依赖结束即唤醒；`FailFast` 同样等全部依赖收尾，但任一依赖
/// 的 outcome 不是 `completed` 时，会 abort 其余仍 live 的依赖。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitMode {
    /// 所有列出的依赖都不再处于非终态时才可运行。
    #[default]
    All,
    /// 任一依赖不再处于非终态即可运行；全部仍存活时才阻塞。
    Any,
    /// 像 All 一样等待全部依赖，但失败结果会触发其余依赖的取消级联。
    FailFast,
}

/// 本次运行从持久等待中恢复的原因。`Tasks` 对应依赖等待；`Time` 对应没有 signal
/// 的 Sleep 在绝对 `until` 到期后被认领。普通 abort 不伪造唤醒原因。该信息随
/// Running / Pending 记录保留，任务提交不同 checkpoint、再次 park 或终结时清除。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum WakeReason {
    Time,
    Tasks { ended: Vec<String> },
}

/// 显式创建请求中的初始调度约束。与运行态 `until` / `waiting_on` 不同，任务进入
/// Running / Terminal 后也不清空，供同 id 重放核对。旧记录和非创建入口产生的记录为 None。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskCreationSchedule {
    pub until_ms: Option<u64>,
    pub waiting_on: Vec<String>,
    #[serde(default)]
    pub wait_mode: WaitMode,
}

/// 调度任务记录。字段覆盖依赖等待、abort / restart、checkpoint、outcome 与 owner 边；
/// `restarts` 对齐 pi `TaskRecord.restarts`
///（`types.ts:781`）：连续被切断且状态未推进的次数，重开时累加，到上限由调度终结。
/// `kind` 对齐 pi `TaskRecord.kind`：任务种类，供 `limitsRestarts` 回调判断该种类到上限
/// 时是否由自身收尾（`scheduler.ts:2032,250`），并作为 `task_versions` 注册表 fit 的
/// 查找键；缺省 `"task"`。`outcome` 从进入
/// [`TaskStatus::Completing`] 起保留，到 [`TaskStatus::Terminal`] 不变；其他状态为 `None`。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskRecord {
    pub id: String,
    pub status: TaskStatus,
    pub kind: String,
    /// 创建 / 最近一次迁移时的定义版本。注册版本必须与之相等才可在当前精简内核直接
    /// 接管；更新版本的迁移尚不可用。对齐 pi `TaskRecord.version` 与 `#fit`。
    pub version: u32,
    /// 仅 [`TaskStatus::Sleeping`] 有意义；`None` 表示只等信号、不按时间到期。
    pub until: Option<u64>,
    /// 连续被切断重启的次数；新入表为 0。
    pub restarts: u32,
    /// 每次新的 Running 认领单调递增的执行 fencing token；旧记录缺省为 0。
    /// 执行器提交进展 / 回执时必须携带本次认领拿到的值，避免旧执行覆盖新认领。
    #[serde(default)]
    pub attempt: u64,
    /// 已决定的结果；仅 [`TaskStatus::Completing`] / [`TaskStatus::Terminal`] 有值。
    pub outcome: Option<TaskOutcome>,
    /// [`TaskStatus::Waiting`] 时等待的依赖任务 id；离开等待态后清空。
    pub waiting_on: Vec<String>,
    /// 依赖满足方式；仅 [`TaskStatus::Waiting`] 且 `waiting_on` 非空时有意义。
    pub wait_mode: WaitMode,
    /// 创建请求的初始 until / waiting 约束；离开 Sleeping / Waiting 不清空。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creation_schedule: Option<TaskCreationSchedule>,
    /// 最近一次从 Waiting 被认领时的唤醒原因；Pending 恢复与 Running 重执行期间保留。
    /// 旧记录缺字段时按 `None` 反序列化。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake: Option<WakeReason>,
    /// 用户 / 父级请求中止。置位后任务以 abort 模式优先运行：绕过普通睡眠与 `waiting_on`
    /// 依赖，但必须等其普通前台后代均离开 live，以实现自底向上的取消收尾。
    /// 对齐 pi `TaskRecord.abortRequested` 与 `#waitingOn` 的 abort 分支。
    pub abort_requested: bool,
    /// abort 标记的非普通来源；`None` 表示用户 / 父级普通取消。对齐 pi
    /// `TaskRecordBase.abortReason`，当前仅建模 `restart`。普通 abort 请求会清除它。
    pub abort_reason: Option<AbortReason>,
    /// 不可变任务输入，与可恢复 checkpoint 分开；对齐 pi `TaskRecord.input`。
    /// 旧记录与未携带输入的创建请求缺省为 Null，由具体 kind 解释。
    #[serde(default)]
    pub input: Value,
    /// 完整的可恢复阶段状态。pi 要求 Pending/Running/Waiting/Sleeping 都携带 checkpoint，
    /// Completing/Terminal 不携带；本仓用 `Option` 兼容尚未接入初始 checkpoint 的
    /// 内存任务与旧记录。通用 JSON 至少必须有字符串 `phase`，`attempt` 等字段由具体
    /// 任务定义解释，调度器不虚构各 kind 的阶段结构。
    pub checkpoint: Option<Value>,
    /// 所属父任务；`None` 表示会话根任务。创建后不变，对齐 pi `TaskRecordBase.owner`。
    /// 当前只建模任务间拥有关系，未建模 conversation / fork 边。
    pub owner: Option<String>,
    /// 是否为后台任务。后台任务自身不参与祖先取消级联，也会阻断取消向其后代传播，
    /// 对齐 pi `TaskRecordBase.background` 与 `#cancellingOwner` 的 background 边界。
    pub background: bool,
    /// 创建者只在内存中等待、不能在新 Harness 重启后继续的任务。重开时仍 live 的该类
    /// 任务获得 `abort_reason=Restart`，再按 owner 图级联；不可变，旧记录缺省 false。
    #[serde(default)]
    pub abandon_on_restart: bool,
    /// 普通前台 child 的创建代次。Wait 决策已读取 owner 记录，因此新 child 即使尚未
    /// 被逐 id 读集发现，也会通过 owner 的旧值 CAS 暴露。它是 pi `ownedKey` 集合的
    /// 粗粒度替代，不是 child 列表本身；旧记录缺省为 0，import/replay 不递增。
    #[serde(default)]
    pub owned_child_version: u64,
}

impl TaskRecord {
    pub fn pending(id: impl Into<String>) -> Self {
        Self::pending_with_kind(id, "task")
    }

    /// 以指定任务种类入表；种类标识由调度 / 编排层在创建任务时给出。
    pub fn pending_with_kind(id: impl Into<String>, kind: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            status: TaskStatus::Pending,
            kind: kind.into(),
            version: 1,
            until: None,
            restarts: 0,
            attempt: 0,
            outcome: None,
            waiting_on: Vec::new(),
            wait_mode: WaitMode::All,
            creation_schedule: None,
            wake: None,
            abort_requested: false,
            abort_reason: None,
            input: Value::Null,
            checkpoint: None,
            owner: None,
            background: false,
            abandon_on_restart: false,
            owned_child_version: 0,
        }
    }
}

/// 一个一致读取的任务集合，不含会话投影。
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TaskSnapshot {
    pub tasks: Vec<TaskRecord>,
}

/// 在同一事务内核对旧值并写入新记录。
pub trait TaskTx {
    fn task_record(&mut self, id: &str) -> Result<Option<TaskRecord>, StoreError>;
    fn put_task(&mut self, record: TaskRecord) -> Result<(), StoreError>;
}

/// 任务运行时只需要一致的快照与原子任务事务。旧组合存储由兼容实现自动接入。
pub trait TaskStore {
    fn task_snapshot(&self) -> Result<TaskSnapshot, StoreError>;

    /// 单任务查询可由后端按主键实现。只提供快照的后端无需额外实现。
    fn task_by_id(&self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        Ok(self
            .task_snapshot()?
            .tasks
            .into_iter()
            .find(|task| task.id == id))
    }

    /// 仅当闭包和提交都成功时才使整批变更可见，失败时回滚。
    fn commit_tasks<R>(
        &mut self,
        work: impl FnOnce(&mut dyn TaskTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError>;
}
