//! 005 持久调度内核的最小骨架（对齐 pi durable scheduler 的时钟、睡眠到期判定与内存任务表）。
//!
//! 本模块只放与具体循环、模型、前端解耦的调度基础件：可注入时钟、“睡眠任务是否到期”
//! 的纯函数，以及纯内存任务表与睡眠专用索引。重启计数、abort、owner 级联、abort 后等待
//! 普通前台子工作退出，outcome 先 held 在 completing、子工作清空后再 terminal 的
//! 两阶段收尾，以及 kind/version 注册表 fit 已接入候选 / 认领判定；checkpoint（phase/attempt）
//! 与完整记录的 Serde 格式已落地，可经 [`crate::store::StoreTx::put_task`] 随事务保存；
//! [`TaskTable::open`] 恢复被切断的 Running 任务，[`TaskTable::transact`] 在存储提交成功后
//! 才替换内存草稿。直接调用各状态转移方法仍只改内存，宿主 / Agent 尚未统一接入 transact；
//! failFast / Completing 的完整 open 重扫、到期排空唤醒执行仍未接线，不依赖真实模型。
//!
//! 出处：pi `packages/durable/src/harness/scheduler.ts`——`wake()` 经 `#now()` 取当前
//! 毫秒、`#runsNow(now)` / `#asleep(record, now)` 判定睡眠是否到期；`#sleeping` 集合只
//! 持有睡眠任务 id（到期扫描不遍历全表）；任务 `until` 缺省表示只等信号、不按时间到期
//! （`#asleep` 分支注释，HEAD `ce06562`）。任务状态 `pending/running/waiting/sleeping/
//! terminal`、`restarts`、checkpoint 见 `packages/durable/src/types.ts`。

use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::store::{DurableStore, StoreError};

/// 可注入时钟：生产实现取墙上时钟毫秒，测试注入固定值以离线锁定到期判定。
pub trait Clock {
    /// 当前 Unix 毫秒；重开后不用于排序或证明事件先后，只服务到期比较。
    fn now_ms(&self) -> u64;
}

/// 生产时钟：墙上时钟距 UNIX 纪元的毫秒，取不到时回退 0（与账本 `now_ms` 同一口径）。
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
}

/// 测试用固定时钟：可显式设值或向前推进，不读真实时间。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FakeClock {
    ms: u64,
}

impl FakeClock {
    pub fn new(ms: u64) -> Self {
        Self { ms }
    }

    pub fn set(&mut self, ms: u64) {
        self.ms = ms;
    }

    /// 向前推进 `by` 毫秒；溢出钳位到 u64 上限，不回绕。
    pub fn advance(&mut self, by: u64) {
        self.ms = self.ms.saturating_add(by);
    }
}

impl Clock for FakeClock {
    fn now_ms(&self) -> u64 {
        self.ms
    }
}

/// 睡眠任务是否按时间到期。
///
/// `until` 为 `None` 时该任务只等信号 / 外部提交唤醒，不依据时间到期；`Some(until)`
/// 时 `now_ms >= until` 即到期。时间相等视为到期（到点即可被排空）。
pub fn sleep_due(now_ms: u64, until: Option<u64>) -> bool {
    matches!(until, Some(until) if now_ms >= until)
}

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

/// 连续被崩溃 / 驱逐 / 复位切断的次数上限默认值。对齐 pi `DEFAULT_RESTART_LIMIT = 5`
///（`packages/durable/src/harness/agent.ts:61`）；配置非法时由调用方回退到此值，纯判定函数
/// 本身不做配置校验。
pub const DEFAULT_RESTART_LIMIT: u32 = 5;

/// 是否已达到重启上限：`restarts >= limit` 即不可再被保留运行。对齐 pi `#reserve()`
/// 的 `record.restarts >= this.#restartLimit()` 判定（`scheduler.ts:2030`）。
pub fn restart_limit_reached(restarts: u32, limit: u32) -> bool {
    restarts >= limit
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

/// 当前注册版本不能接管任务的原因。对齐 pi `BlockedReason` 的 `missing_task` /
/// `task_too_old` / `migration_failed`（`scheduler.ts:102,2200-2207`）；本仓尚未实现
/// 输入 / checkpoint 迁移，因此“定义更新但记录更旧”先明确报 `MigrationUnavailable`，
/// 不把它误报成已经尝试并失败的 `MigrationFailed`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskBlockReason {
    /// 注册表没有该 kind 的定义。
    MissingTask,
    /// 注册定义比任务记录更旧，不能安全接管新状态。
    TaskTooOld,
    /// 注册定义更新，但当前调度内核没有可用的迁移端口。
    MigrationUnavailable,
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

/// 调度决策快照（对齐 pi `wake()` 返回的 `{ active, at }`）：现在是否有可运行任务，
/// 以及最早仍未到期睡眠的唤醒时刻；`next_wake` 为 `None` 表示没有按时间等待的睡眠。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeDecision {
    pub active: bool,
    pub next_wake: Option<u64>,
}

/// 调度表：内存状态机 + 睡眠索引；通过 [`TaskTable::transact`] 可把一次草稿上的全部
/// 记录变更原子写回 DurableStore。到期排空只遍历睡眠索引，不扫全表。
#[derive(Clone)]
pub struct TaskTable {
    tasks: HashMap<String, TaskRecord>,
    sleeping: HashSet<String>,
    /// 仅作为缺失 owner 链导入的外部 Running 节点。它们没有本地 invocation，不能被当成
    /// 本地活跃快照整体覆盖；但远端转为 Waiting 且依赖已加载时，允许在 `import_new` 中
    /// 做一次图状态窄升级。该集合只存在于本次进程，不写入任务记录。
    graph_only_running: HashSet<String>,
    /// 本次启动重放时，同 kind 恰好只有一个被切断的 Running，且它已持久普通 abort。
    /// 共享 Agent 的首个恢复入口据此使用 aborted 结算；多个 Running 时不猜测归属。
    /// 该提示只存在于内存，不写入任务记录，也不表示其他 task 已被 abort。
    startup_user_abort_kinds: HashSet<String>,
    /// 本次启动重放时，同 kind 恰好只有一个被切断的 Running，且它带 Restart abort。
    startup_restart_abort_kinds: HashSet<String>,
    /// 当前注册表中各 kind 的定义版本；只保存调度 fit 所需元数据，不是可执行任务表。
    task_versions: HashMap<String, u32>,
    restart_limit: u32,
    /// 按任务种类判断到上限时是否由该种类自行收尾（对齐 pi `limitsRestarts(kind)`，
    /// `scheduler.ts:250`）。返回 `true` 的种类到上限仍可被认领、由其自身收尾；返回
    /// `false`（默认）的种类到上限由调度终结。
    limits_restarts: fn(&str) -> bool,
}

impl TaskTable {
    pub fn new() -> Self {
        Self {
            tasks: HashMap::new(),
            sleeping: HashSet::new(),
            graph_only_running: HashSet::new(),
            startup_user_abort_kinds: HashSet::new(),
            startup_restart_abort_kinds: HashSet::new(),
            task_versions: HashMap::new(),
            restart_limit: DEFAULT_RESTART_LIMIT,
            limits_restarts: |_: &str| false,
        }
    }

    /// 从持久存储重放的记录重建内存索引。重复 id 是存储损坏，返回错误而不是静默覆盖；
    /// kind 定义版本、restart limit 与 `limits_restarts` 仍由宿主按本次启动配置注册。
    /// 本函数只重建 sleeping 索引，不自动把 Running 计为重启，也不执行 failFast /
    /// completing 恢复扫描；Running 恢复由 [`TaskTable::open`] 显式完成。
    pub fn from_records(records: impl IntoIterator<Item = TaskRecord>) -> Result<Self, String> {
        let mut table = Self::new();
        for record in records {
            if table.tasks.contains_key(&record.id) {
                return Err(format!("重复任务 id：{}", record.id));
            }
            if record.status == TaskStatus::Sleeping {
                table.sleeping.insert(record.id.clone());
            }
            table.tasks.insert(record.id.clone(), record);
        }
        Ok(table)
    }

    /// 导入其他写入者已经持久化、但本进程尚未见过的新任务。第一趟接受 Pending /
    /// Sleeping；随后迭代接受全部直接 `waiting_on` id 均已在本地表中的 Waiting。每个候选
    /// 都会先沿不可变 `owner` 链加载尚缺的祖先，因此不会单独执行或对账一个缺少父边的
    /// 子任务；只加载这些祖先，不整体导入无关 Running / Completing。缺少 owner 或遇到
    /// 异常 owner 环的候选暂时不可见。仅作为 owner 链导入的外部 Running 节点，在远端
    /// 已变成 Waiting 且依赖齐全时允许一次窄升级；本地真实 Running 不被此路径覆盖。
    /// 返回实际导入或图状态升级数；这不是多写者冲突解决。
    pub fn import_new(&mut self, records: impl IntoIterator<Item = TaskRecord>) -> usize {
        let records: Vec<_> = records.into_iter().collect();
        let by_id: HashMap<_, _> = records
            .iter()
            .map(|record| (record.id.clone(), record))
            .collect();
        let mut imported = 0;
        let mut visiting = HashSet::new();
        for record in &records {
            if self.tasks.contains_key(&record.id)
                || !matches!(record.status, TaskStatus::Pending | TaskStatus::Sleeping)
            {
                continue;
            }
            self.import_with_owner_chain(&record.id, &by_id, &mut visiting, &mut imported);
        }
        loop {
            let mut progress = false;
            for record in &records {
                let graph_only_upgrade = self.graph_only_running.contains(&record.id)
                    && self
                        .tasks
                        .get(&record.id)
                        .is_some_and(|local| local.status == TaskStatus::Running);
                if (self.tasks.contains_key(&record.id) && !graph_only_upgrade)
                    || record.status != TaskStatus::Waiting
                    || !record
                        .waiting_on
                        .iter()
                        .all(|dependency| self.tasks.contains_key(dependency))
                {
                    continue;
                }
                if graph_only_upgrade {
                    self.import_record((*record).clone());
                    imported += 1;
                    progress = true;
                } else if self.import_with_owner_chain(
                    &record.id,
                    &by_id,
                    &mut visiting,
                    &mut imported,
                ) {
                    progress = true;
                }
            }
            if !progress {
                break;
            }
        }
        imported
    }

    /// 递归安装一个候选及其缺失 owner。Waiting 祖先也必须已满足“直接依赖均已加载”的
    /// 同一安全条件，避免未知依赖被 `dependency_is_live` 当成已结束。成功返回 true；
    /// 祖先已在本地时也返回 true，但不增加 `imported` 计数。
    fn import_with_owner_chain(
        &mut self,
        id: &str,
        records: &HashMap<String, &TaskRecord>,
        visiting: &mut HashSet<String>,
        imported: &mut usize,
    ) -> bool {
        if self.tasks.contains_key(id) {
            return true;
        }
        if !visiting.insert(id.to_string()) {
            return false;
        }
        let Some(record) = records.get(id) else {
            visiting.remove(id);
            return false;
        };
        if record.status == TaskStatus::Waiting
            && !record
                .waiting_on
                .iter()
                .all(|dependency| self.tasks.contains_key(dependency))
        {
            visiting.remove(id);
            return false;
        }
        let owner_ready = record
            .owner
            .as_ref()
            .is_none_or(|owner| self.import_with_owner_chain(owner, records, visiting, imported));
        if !owner_ready {
            visiting.remove(id);
            return false;
        }
        let record = (*record).clone();
        if record.status == TaskStatus::Sleeping {
            self.sleeping.insert(record.id.clone());
        }
        self.tasks.insert(record.id.clone(), record);
        if self
            .tasks
            .get(id)
            .is_some_and(|record| record.status == TaskStatus::Running)
        {
            self.graph_only_running.insert(id.to_string());
        }
        *imported += 1;
        visiting.remove(id);
        true
    }

    /// 导入未知 Terminal，并尝试补齐它的缺失 owner 链。Terminal 是已结束依赖，即使 owner
    /// 链暂时不完整也必须保留；owner 递归失败只表示本次没有补全祖先。返回 Terminal 与实际
    /// 补载祖先的总数。调用方负责提供同一存储快照的全部记录。
    pub(crate) fn import_terminal_with_owner_chain(
        &mut self,
        record: TaskRecord,
        records: &[TaskRecord],
    ) -> usize {
        if self.tasks.contains_key(&record.id) {
            return 0;
        }
        let by_id: HashMap<_, _> = records
            .iter()
            .map(|record| (record.id.clone(), record))
            .collect();
        let mut visiting = HashSet::new();
        let mut imported = 0;
        if let Some(owner) = record.owner.as_ref() {
            let _ = self.import_with_owner_chain(owner, &by_id, &mut visiting, &mut imported);
        }
        self.import_record(record);
        imported + 1
    }

    /// 用外部已经提交的同 id 记录替换本地已知任务，只重建该 id 的 Sleeping 索引。
    /// 未知 id 不导入，其他任务与等待 / owner 图不变；调用方应仅在持久 attempt 冲突后
    /// 使用这条窄重载路径，不能把它当成完整跨进程状态同步。本方法不写存储。
    pub fn replace_known(&mut self, record: TaskRecord) -> bool {
        if !self.tasks.contains_key(&record.id) {
            return false;
        }
        self.import_record(record);
        true
    }

    /// 本地哪些快照允许被远端 Completing 窄替换。Pending / Sleeping / Waiting 没有
    /// 活动 invocation；Running 只有经 owner 链导入、明确没有本地执行的图节点才允许。
    /// 调用方仍须检查远端记录已经持有 outcome，避免导入残缺的 Completing 快照。
    pub(crate) fn can_apply_completing(&self, id: &str) -> bool {
        let Some(record) = self.tasks.get(id) else {
            return false;
        };
        match record.status {
            TaskStatus::Pending | TaskStatus::Sleeping | TaskStatus::Waiting => true,
            TaskStatus::Running => self.graph_only_running.contains(id),
            TaskStatus::Completing | TaskStatus::Terminal => false,
        }
    }

    /// 将已从持久存储窄读取的指定记录放入内存表，并同步睡眠索引。
    /// 调用方必须只用于明确的发现 / 创建冲突目标，而不是全量覆盖活跃快照。
    pub fn import_record(&mut self, record: TaskRecord) {
        if record.status != TaskStatus::Running {
            self.graph_only_running.remove(&record.id);
        }
        self.sleeping.remove(&record.id);
        if record.status == TaskStatus::Sleeping {
            self.sleeping.insert(record.id.clone());
        }
        self.tasks.insert(record.id.clone(), record);
    }

    /// 从持久存储打开调度表，并在一个事务里恢复上次进程留下的图状态。
    /// 对齐 pi `open`：只对 Running 增加 restart 计数并退回 Pending，Sleeping / Waiting
    /// 本身不被改写；`abandon_on_restart` 的 live 任务先获得 Restart abort 标记。随后执行
    /// 与 pi reconcile 对应的 owner abort 下传、FailFast 取消和 Completing 终态化。
    /// 到上限仍等下一次 reserve 终结，普通 abort 标记和 checkpoint 保留。
    /// 尚未实现 pi 的 withdrawn queued inputs、未知依赖补边、parked tool owner 的
    /// keepsAbandoned 例外与 extension cleanup 回调。
    ///
    /// 当前假设单个可写宿主；`replay` 与恢复 commit 之间没有跨进程锁。
    pub fn open(store: &mut impl DurableStore) -> Result<Self, StoreError> {
        let records = store.replay().tasks;
        let mut running_counts = HashMap::<String, usize>::new();
        let mut abort_candidates = HashSet::<String>::new();
        let mut restart_candidates = HashSet::<String>::new();
        for record in &records {
            if record.status != TaskStatus::Running {
                continue;
            }
            *running_counts.entry(record.kind.clone()).or_default() += 1;
            if record.abort_requested && record.abort_reason.is_none() {
                abort_candidates.insert(record.kind.clone());
            }
            if record.abort_requested && matches!(record.abort_reason, Some(AbortReason::Restart)) {
                restart_candidates.insert(record.kind.clone());
            }
        }
        let startup_user_abort_kinds = abort_candidates
            .into_iter()
            .filter(|kind| running_counts.get(kind) == Some(&1))
            .collect();
        let startup_restart_abort_kinds = restart_candidates
            .into_iter()
            .filter(|kind| running_counts.get(kind) == Some(&1))
            .collect();
        let mut table = Self::from_records(records).map_err(StoreError::Backend)?;
        table.startup_user_abort_kinds = startup_user_abort_kinds;
        table.startup_restart_abort_kinds = startup_restart_abort_kinds;
        table.transact(store, |draft| {
            draft.recover_running();
            draft.recover_abandoned();
            draft.reconcile();
        })?;
        Ok(table)
    }

    /// 该 kind 启动时是否存在唯一被切断且带普通 abort 的 Running task。
    /// 仅供共享 Agent 的执行适配器决定首次崩溃结算口径；不是通用调度优先级。
    pub fn startup_user_abort_recovery(&self, kind: &str) -> bool {
        self.startup_user_abort_kinds.contains(kind)
    }

    /// 该 kind 启动时是否存在唯一被切断且带 Restart 标记的 Running task。
    pub fn startup_restart_recovery(&self, kind: &str) -> bool {
        self.startup_restart_abort_kinds.contains(kind)
    }

    /// 幂等修复已持久化记录所蕴含的图效果：先把 owner 的取消意图派生到后代，再传播
    /// FailFast 失败取消，最后把已无普通前台 live 后代的 Completing 转为 Terminal。
    /// [`finalize_ready`](Self::finalize_ready) 末尾还会再扫一次 FailFast，以处理新释放的
    /// 失败依赖。通常在 open 或一批依赖 / outcome 变更后通过 [`TaskTable::transact`] 调用。
    pub fn reconcile(&mut self) {
        self.cascade_abort_marks();
        self.reconcile_fail_fast();
        self.finalize_ready();
    }

    /// 在内存草稿上执行一次任务状态转移，只把发生变化的记录交给存储事务；commit 成功后
    /// 才替换当前表，失败时 self 保持调用前状态。新任务、取消级联和终态化产生的多处修改
    /// 会同属一个事务。闭包只应修改任务记录；kind 注册表和 restart 配置不随事务持久化。
    ///
    /// 这是调用方获得自动落盘的推荐入口；直接调用 `reserve_next` 等方法仍只改内存，
    /// 便于既有纯状态机测试和尚未接线的宿主渐进迁移。
    pub fn transact<R>(
        &mut self,
        store: &mut impl DurableStore,
        work: impl FnOnce(&mut Self) -> R,
    ) -> Result<R, StoreError> {
        self.transact_inner(store, None, false, &[], None, work)
    }

    /// 写入前 CAS：对本次草稿实际修改的每条记录，确认持久值仍等于本地旧快照。
    /// abort 级联等整记录写回同样需要它，避免用陈旧 JSON 覆盖外部 checkpoint / outcome。
    pub fn transact_checked<R>(
        &mut self,
        store: &mut impl DurableStore,
        work: impl FnOnce(&mut Self) -> R,
    ) -> Result<R, StoreError> {
        self.transact_inner(store, None, true, &[], None, work)
    }

    /// 认领事务：写入前逐条确认持久记录仍等于本次内存草稿所基于的旧记录。
    /// 这会检查本次 reserve 产生的 Running、重启上限终结及级联修改，避免两个
    /// Host 用同一份旧 Pending / Sleeping 快照互相覆盖。它不是租约或选举。
    pub fn transact_reserve<R>(
        &mut self,
        store: &mut impl DurableStore,
        work: impl FnOnce(&mut Self) -> R,
    ) -> Result<R, StoreError> {
        self.transact_checked(store, work)
    }

    /// 合并“其他写者已经提交”的普通 abort：目标行不再整记录回写，避免覆盖其同时
    /// 写入的 checkpoint / 依赖字段；存储事务只验证目标 abort 标记仍在，并对本地
    /// owner 级联产生的其他修改执行旧记录 CAS 后落盘。
    pub fn transact_external_abort<R>(
        &mut self,
        store: &mut impl DurableStore,
        id: &str,
        work: impl FnOnce(&mut Self) -> R,
    ) -> Result<R, StoreError> {
        self.transact_inner(store, None, true, &[], Some(id), work)
    }

    /// 创建或按 id 回放前，对目标 id 的“旧记录（可能不存在）”额外做一次持久比较。
    /// 真正新建且指定 owner 时，owner 旧值也进入同一读集；同 id 已存在的幂等回放不
    /// 受本次请求所带 owner 的影响。即使没有字段写入，也能发现外部刚提交的变化。
    pub fn transact_create<R>(
        &mut self,
        store: &mut impl DurableStore,
        id: &str,
        owner: Option<&str>,
        wait_read_ids: &[String],
        work: impl FnOnce(&mut Self) -> R,
    ) -> Result<R, StoreError> {
        let owner = owner.filter(|_| !self.tasks.contains_key(id));
        let mut guarded_ids = vec![id];
        if let Some(owner) = owner {
            guarded_ids.push(owner);
        }
        guarded_ids.extend(wait_read_ids.iter().map(String::as_str));
        self.transact_inner(store, None, true, &guarded_ids, None, work)
    }

    /// 执行器专用事务：除本地状态检查外，还在同一存储事务内确认持久记录仍为
    /// 相同 attempt 的 Running，并对本次所有 changed 记录逐一比较旧快照，然后才允许
    /// 写入。可拒绝其他进程已恢复 / 重新认领，或回执顺带 finalize 的 owner 已被外部
    /// 推进后，旧 Host 用未同步的旧本地表覆盖新记录。它不是多写者互斥或租约。
    pub fn transact_for_attempt<R>(
        &mut self,
        store: &mut impl DurableStore,
        id: &str,
        attempt: u64,
        work: impl FnOnce(&mut Self) -> R,
    ) -> Result<R, StoreError> {
        self.transact_inner(store, Some((id, attempt)), true, &[], None, work)
    }

    /// Wait 回执额外把等待图决策遍历到的记录旧值（包括“本地和持久都不存在”）
    /// 纳入同一 CAS 读集。直接/传递 waiting_on 与已发现的 owned children 由调用方提供。
    pub fn transact_wait_for_attempt<R>(
        &mut self,
        store: &mut impl DurableStore,
        id: &str,
        attempt: u64,
        wait_read_ids: &[String],
        work: impl FnOnce(&mut Self) -> R,
    ) -> Result<R, StoreError> {
        let guarded_ids = wait_read_ids.iter().map(String::as_str).collect::<Vec<_>>();
        self.transact_inner(store, Some((id, attempt)), true, &guarded_ids, None, work)
    }

    fn transact_inner<R>(
        &mut self,
        store: &mut impl DurableStore,
        guard: Option<(&str, u64)>,
        compare_before: bool,
        guarded_ids: &[&str],
        external_abort_id: Option<&str>,
        work: impl FnOnce(&mut Self) -> R,
    ) -> Result<R, StoreError> {
        let mut draft = self.clone();
        let result = work(&mut draft);
        let changed: Vec<TaskRecord> = draft
            .tasks
            .iter()
            .filter(|(id, record)| self.tasks.get(*id) != Some(*record))
            .map(|(_, record)| record.clone())
            .collect();
        let persisted_changes: Vec<TaskRecord> = changed
            .into_iter()
            .filter(|record| Some(record.id.as_str()) != external_abort_id)
            .collect();
        let mut before = if compare_before {
            persisted_changes
                .iter()
                .map(|record| {
                    let id = record.id.clone();
                    let previous = self.tasks.get(&id).cloned();
                    (id, previous)
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        for id in guarded_ids {
            let id = *id;
            if !before.iter().any(|(guarded, _)| guarded == id) {
                before.push((id.to_string(), self.tasks.get(id).cloned()));
            }
        }

        if !persisted_changes.is_empty()
            || guard.is_some()
            || !guarded_ids.is_empty()
            || external_abort_id.is_some()
        {
            store.commit(move |tx| {
                if let Some(id) = external_abort_id {
                    let current = tx.task_record(id)?;
                    let valid = current.as_ref().is_some_and(|record| {
                        record.abort_requested && record.abort_reason.is_none()
                    });
                    if !valid {
                        return Err(StoreError::Conflict {
                            task_id: Some(id.to_string()),
                            message: format!(
                                "任务 {id} 的外部普通 abort 标记在合并前已不存在"
                            ),
                        });
                    }
                }
                if compare_before {
                    for (id, expected) in &before {
                        let current = tx.task_record(id)?;
                        if current.as_ref() != expected.as_ref() {
                            let describe = |record: Option<&TaskRecord>| {
                                record.map_or_else(
                                    || "不存在".to_string(),
                                    |record| {
                                        format!(
                                            "{:?}/attempt={}",
                                            record.status, record.attempt
                                        )
                                    },
                                )
                            };
                            return Err(StoreError::Conflict {
                                task_id: Some(id.clone()),
                                message: format!(
                                    "任务 {id} 在本次写入前已被其他写入者推进（本地快照：{}；持久记录：{}）",
                                    describe(expected.as_ref()),
                                    describe(current.as_ref())
                                ),
                            });
                        }
                    }
                }
                if let Some((id, attempt)) = guard {
                    let current = tx.task_record(id)?;
                    let valid = current.as_ref().is_some_and(|record| {
                        record.status == TaskStatus::Running && record.attempt == attempt
                    });
                    if !valid {
                        let actual = current.map(|record| {
                            format!("{:?}/attempt={}", record.status, record.attempt)
                        });
                        return Err(StoreError::Conflict {
                            task_id: Some(id.to_string()),
                            message: format!(
                                "任务 {id} 的执行 attempt={attempt} 已失去持久 Running 身份（当前：{}）",
                                actual.unwrap_or_else(|| "不存在".to_string())
                            ),
                        });
                    }
                }
                for record in persisted_changes {
                    tx.put_task(record)?;
                }
                Ok(())
            })?;
        }
        *self = draft;
        Ok(result)
    }

    /// 覆盖重启上限；配置合法性（`>= 1`）由调用方保证，纯判定函数不校验。
    pub fn set_restart_limit(&mut self, limit: u32) {
        self.restart_limit = limit;
    }

    /// 覆盖“可自行收尾”种类判定回调。
    pub fn set_limits_restarts(&mut self, f: fn(&str) -> bool) {
        self.limits_restarts = f;
    }

    /// 注册或替换一个 kind 的当前定义版本，返回旧版本。注册表发布后下一次
    /// `runnable_now` / `wake` / reserve 会立即按新版本重算；常驻宿主应在发布时主动
    /// 请求一次 drain，本仓尚未实现 pi 的 `subscribeBlocked` 监听器。
    pub fn register_task(&mut self, kind: impl Into<String>, version: u32) -> Option<u32> {
        self.task_versions.insert(kind.into(), version)
    }

    /// 移除一个 kind 的注册定义，返回被移除的版本。已存在的未终结记录随后按
    /// [`TaskBlockReason::MissingTask`] 阻塞，普通 abort 清理模式除外。
    pub fn unregister_task(&mut self, kind: &str) -> Option<u32> {
        self.task_versions.remove(kind)
    }

    /// 返回记录当前的定义阻塞原因。Running / Completing / Terminal 已被执行或已有结果，
    /// 不再做 fit；普通 abort（`abortReason=None`）需要进入 abort handler 或 orphan 收尾，
    /// 因此绕过注册表；`abortReason=Restart` 仍等待定义，不能借 abort 名义绕过迁移。
    /// 对齐 pi `blockedReason`（`scheduler.ts:544-559`）。
    pub fn blocked_reason(&self, record: &TaskRecord) -> Option<TaskBlockReason> {
        if matches!(
            record.status,
            TaskStatus::Running | TaskStatus::Completing | TaskStatus::Terminal
        ) {
            return None;
        }
        if record.abort_requested && record.abort_reason.is_none() {
            return None;
        }
        let Some(&definition_version) = self.task_versions.get(&record.kind) else {
            return Some(TaskBlockReason::MissingTask);
        };
        if definition_version < record.version {
            return Some(TaskBlockReason::TaskTooOld);
        }
        if definition_version > record.version {
            return Some(TaskBlockReason::MigrationUnavailable);
        }
        None
    }

    /// 入表一个 Pending 根任务；已存在则保持既有状态（幂等，不覆盖）。
    pub fn add_pending(&mut self, id: impl Into<String>) {
        self.add_pending_scoped(id, None, false);
    }

    /// 入表一个带创建期作用域的 Pending 任务：`owner` 为父任务 id，`background` 表示是否
    /// 为后台任务。已存在的 id 不覆盖原 owner / background。若创建时已有可波及的取消祖先，
    /// 新的前台后代立即继承 abort 标记，对齐 pi 提交观察器对“取消 owner 下后来新建工作”
    /// 的补标记（`scheduler.ts:909-912`）。
    pub fn add_pending_scoped(
        &mut self,
        id: impl Into<String>,
        owner: Option<&str>,
        background: bool,
    ) {
        self.add_pending_kind(id, "task", owner, background);
    }

    /// 以指定 kind 入表一个 Pending 任务，创建版本取当前注册版本；kind 尚未注册时先
    /// 保留版本 1，之后可由注册表或恢复记录重新判定。owner / background 与 abort 继承
    /// 规则和 [`add_pending_scoped`](Self::add_pending_scoped) 相同。
    pub fn add_pending_kind(
        &mut self,
        id: impl Into<String>,
        kind: impl Into<String>,
        owner: Option<&str>,
        background: bool,
    ) {
        let id = id.into();
        let kind = kind.into();
        if self.tasks.contains_key(&id) {
            return;
        }
        let version = self.task_versions.get(&kind).copied().unwrap_or(1);
        let mut record = TaskRecord::pending_with_kind(id.clone(), kind);
        record.version = version;
        record.owner = owner.map(str::to_string);
        record.background = background;
        if !background {
            // 必须在插入前查找 owner：owner == 新 id 时不能把新任务自己当父任务。
            if let Some(parent) = owner.and_then(|owner| self.tasks.get_mut(owner)) {
                parent.owned_child_version = parent.owned_child_version.saturating_add(1);
            }
        }
        self.tasks.insert(id.clone(), record);
        if !background {
            if let Some(reason) = self.abort_ancestor_reason(&id) {
                if let Some(record) = self.tasks.get_mut(&id) {
                    record.abort_requested = true;
                    record.abort_reason = reason;
                }
            }
        }
    }

    pub fn get(&self, id: &str) -> Option<&TaskRecord> {
        self.tasks.get(id)
    }

    /// 当前已加载的全部任务；调用方不得据此绕过事务直接修改。
    pub fn records(&self) -> impl Iterator<Item = &TaskRecord> {
        self.tasks.values()
    }

    pub fn get_mut(&mut self, id: &str) -> Option<&mut TaskRecord> {
        self.tasks.get_mut(id)
    }

    /// 请求普通中止一个非终态任务，保留当前 Sleeping / Waiting / Pending 状态与依赖信息，
    /// 由候选判定按 abort 模式提前放行；重复请求幂等。若目标带有 `abortReason=Restart`，
    /// 普通请求会清除该原因，并把它覆盖到级联范围内的 restart 后代。随后把取消意图级联
    /// 到普通前台后代。终态或未知 id 返回 `false`。对齐 pi `abort()` 对 restart 标记的
    /// 升级与发布后的 reason 变化（`scheduler.ts:649-670,871-872,1168-1187`）。
    pub fn request_abort(&mut self, id: &str) -> bool {
        let Some(record) = self.tasks.get_mut(id) else {
            return false;
        };
        if record.status == TaskStatus::Terminal {
            return false;
        }
        record.abort_requested = true;
        record.abort_reason = None;
        self.cascade_abort_marks();
        true
    }

    /// 为恢复时确定遗弃的任务打 `restart` abort 标记。只给尚未普通取消的记录补该原因；
    /// 已有普通 abort 的更强语义不被降级，已有 restart 标记保持幂等。随后按 owner 图传播
    /// 同一原因。对齐 pi `withAbortMark(record, "restart")` 与 `#planMarks` 的
    /// `reason="restart"` 分支（`scheduler.ts:1172-1186,3225-3228`）。
    pub fn mark_restart_abort(&mut self, id: &str) -> bool {
        let Some(record) = self.tasks.get_mut(id) else {
            return false;
        };
        if record.status == TaskStatus::Terminal {
            return false;
        }
        if !record.abort_requested {
            record.abort_requested = true;
            record.abort_reason = Some(AbortReason::Restart);
        }
        self.cascade_abort_marks();
        true
    }

    /// 把现存取消 owner 的意图派生到所有可达的非终态前台后代。后台任务本身不参与普通
    /// 祖先传播，且其 owner 边界阻止继续向更高祖先寻找取消；终态 owner 不贡献取消意图，
    /// 但遍历可继续穿过它。restart 只能给未标记后代补原因；更高祖先的普通 abort 可把
    /// restart 升级为 `None`，但不能把已有普通标记降级为 restart。对齐 pi
    /// `#cancellingOwner`（`scheduler.ts:1778-1799`）与 `#planMarks` 的 mark 合并规则
    /// （`:1172-1187`）。
    fn cascade_abort_marks(&mut self) {
        let ids: Vec<String> = self.tasks.keys().cloned().collect();
        for id in ids {
            let should_visit = self
                .tasks
                .get(&id)
                .is_some_and(|record| record.status != TaskStatus::Terminal && !record.background);
            if !should_visit {
                continue;
            }
            let Some(reason) = self.abort_ancestor_reason(&id) else {
                continue;
            };
            let upgrade_to_ordinary = reason.is_none()
                && self.tasks.get(&id).is_some_and(|record| {
                    record.abort_requested && record.abort_reason == Some(AbortReason::Restart)
                });
            let unmarked = self
                .tasks
                .get(&id)
                .is_some_and(|record| !record.abort_requested);
            if unmarked || upgrade_to_ordinary {
                if let Some(record) = self.tasks.get_mut(&id) {
                    record.abort_requested = true;
                    record.abort_reason = reason;
                }
            }
        }
    }

    /// 沿 owner 链寻找仍存活且已请求 abort 的最近祖先，返回其原因；`Some(None)` 是普通
    /// abort，`Some(Some(Restart))` 是 restart。遇到后台 owner 即停止向更高祖先查找。
    /// 未知 owner 与环都视为当前没有已加载的取消链，避免全内存表遍历死循环；接持久化
    /// 未加载边后，“未知”必须按 pi 的 unknown edge 语义返回“暂不能判定”，不能等同无取消。
    fn abort_ancestor_reason(&self, id: &str) -> Option<Option<AbortReason>> {
        let mut owner_id = self.tasks.get(id).and_then(|record| record.owner.clone());
        let mut visited = HashSet::new();
        while let Some(id) = owner_id {
            if !visited.insert(id.clone()) {
                return None;
            }
            let owner = self.tasks.get(&id)?;
            if owner.status != TaskStatus::Terminal && owner.abort_requested {
                let reason = if owner.abort_reason == Some(AbortReason::Restart)
                    && Self::failed_outcome(owner)
                {
                    // pi 只让未持有失败 outcome 的 restart owner 把 restart 原因传下去；
                    // 失败 outcome 的取消意图按普通 mark 处理（`scheduler.ts:1182-1185`）。
                    None
                } else {
                    owner.abort_reason
                };
                return Some(reason);
            }
            if owner.background {
                return None;
            }
            owner_id = owner.owner.clone();
        }
        None
    }

    /// 标记任务为 Sleeping 并登记到睡眠索引。`until` 为 `None` 只等信号。
    /// 未知 id 返回 `false`，不静默新建记录。
    pub fn mark_sleeping(&mut self, id: &str, until: Option<u64>) -> bool {
        let Some(record) = self.tasks.get_mut(id) else {
            return false;
        };
        if matches!(record.status, TaskStatus::Completing | TaskStatus::Terminal) {
            return false;
        }
        let was_running = record.status == TaskStatus::Running;
        record.status = TaskStatus::Sleeping;
        record.until = until;
        record.outcome = None;
        record.waiting_on.clear();
        record.wake = None;
        if was_running {
            // Running -> Sleeping 本身就是一次新的持久状态提交，即使 checkpoint 没变。
            record.restarts = 0;
        }
        self.sleeping.insert(id.to_string());
        true
    }

    /// 把任务移出睡眠索引并置为给定状态；`until`、outcome 与等待依赖一并清空。
    /// 未知 id，或任务已处于 Completing / Terminal 时返回 `false`。
    fn leave_sleeping(&mut self, id: &str, status: TaskStatus) -> bool {
        let Some(previous) = self.tasks.get(id) else {
            return false;
        };
        if matches!(
            previous.status,
            TaskStatus::Completing | TaskStatus::Terminal
        ) {
            return false;
        }
        let previous_status = previous.status;
        let next_attempt = if previous_status == TaskStatus::Running {
            previous.attempt
        } else {
            let Some(next) = previous.attempt.checked_add(1) else {
                return false;
            };
            next
        };
        let tasks_wake = (previous_status == TaskStatus::Waiting && !previous.abort_requested)
            .then(|| {
                let ended = previous
                    .waiting_on
                    .iter()
                    .filter(|dependency| {
                        previous.wait_mode != WaitMode::Any || !self.dependency_is_live(dependency)
                    })
                    .cloned()
                    .collect();
                WakeReason::Tasks { ended }
            });

        let record = self.tasks.get_mut(id).expect("前面已确认任务存在");
        record.status = status;
        if status == TaskStatus::Running {
            record.attempt = next_attempt;
        }
        record.until = None;
        record.outcome = None;
        record.waiting_on.clear();
        match previous_status {
            TaskStatus::Waiting => record.wake = tasks_wake,
            TaskStatus::Sleeping => record.wake = None,
            // Pending 保留上次 wake，供启动恢复后重跑；Running 的重复认领也不清空。
            _ => {}
        }
        self.sleeping.remove(id);
        true
    }

    pub fn mark_running(&mut self, id: &str) -> bool {
        self.leave_sleeping(id, TaskStatus::Running)
    }

    /// 执行中的任务提交一个新 checkpoint。只接受 Running 记录，且 checkpoint 必须是含
    /// 字符串 `phase` 的 JSON object；`attempt` 等其余字段完全由 kind 自己解释。checkpoint
    /// 会在 Pending / Running / Waiting / Sleeping 状态转移与 `bump_restart` 中保留，进入
    /// Completing/Terminal 时由 [`complete`](Self::complete) 清空。
    ///
    /// 与上一 checkpoint 不同视为已取得持久进展，`restarts` 清零；重复提交相同值保留计数。
    /// 对齐 pi `#commitState` 对 current/next 的状态比较与 `progressed()`（
    /// `scheduler.ts:2609-2614,3313-3318`）；Running→Waiting/Sleeping 的状态转换由
    /// [`mark_waiting`](Self::mark_waiting) / [`mark_sleeping`](Self::mark_sleeping) 清零。
    pub fn commit_checkpoint(&mut self, id: &str, checkpoint: Value) -> bool {
        if !Self::valid_checkpoint(&checkpoint) {
            return false;
        }
        let Some(record) = self.tasks.get_mut(id) else {
            return false;
        };
        if record.status != TaskStatus::Running {
            return false;
        }
        let changed = record.checkpoint.as_ref() != Some(&checkpoint);
        record.checkpoint = Some(checkpoint);
        if changed {
            record.restarts = 0;
            record.wake = None;
        }
        true
    }

    fn running_attempt_matches(&self, id: &str, attempt: u64) -> bool {
        self.tasks
            .get(id)
            .is_some_and(|record| record.status == TaskStatus::Running && record.attempt == attempt)
    }

    /// 只允许持有本次 Running 认领 fencing token 的执行器提交 checkpoint。
    pub fn commit_checkpoint_for_attempt(
        &mut self,
        id: &str,
        attempt: u64,
        checkpoint: Value,
    ) -> bool {
        self.running_attempt_matches(id, attempt) && self.commit_checkpoint(id, checkpoint)
    }

    fn valid_checkpoint(checkpoint: &Value) -> bool {
        checkpoint.get("phase").and_then(Value::as_str).is_some()
    }

    /// 校验一次等待登记；终端依赖可以存在，但从未写入任务表的 id 不能作为新等待边。
    /// FailFast 还要求每个依赖都由 waiter 拥有。等待图 DFS 覆盖非 abort 显式依赖边与
    /// ordinary owned work；未加载的 owner 链和 conversation / fork 边尚未纳入。
    fn wait_allowed(&self, id: &str, on: &[String], mode: WaitMode) -> bool {
        let Some(record) = self.tasks.get(id) else {
            return false;
        };
        if matches!(record.status, TaskStatus::Completing | TaskStatus::Terminal) {
            return false;
        }
        self.wait_graph_allowed(id, on, mode)
    }

    /// 创建时尚未有 waiter 记录；只校验依赖图。`wait_cycle` 在遍历到目标 id 时先于
    /// 记录查询判定成环，因此不需要为了预检而提前写入一条 Pending。
    pub fn new_wait_allowed(&self, id: &str, on: &[String], mode: WaitMode) -> bool {
        self.wait_graph_allowed(id, on, mode)
    }

    fn wait_graph_allowed(&self, id: &str, on: &[String], mode: WaitMode) -> bool {
        if on
            .iter()
            .any(|dependency| !self.tasks.contains_key(dependency))
        {
            return false;
        }
        if mode == WaitMode::FailFast
            && on.iter().any(|dependency| {
                !self
                    .tasks
                    .get(dependency)
                    .is_some_and(|member| member.owner.as_deref() == Some(id))
            })
        {
            return false;
        }
        !self.wait_cycle(id, on)
    }

    /// 检查本次等待是否会沿“未 abort 的 waiting_on”或“ordinary owned work”回到 waiter。
    /// 直接由 waiter 拥有的 live child 不增加新边：owner 关系本来就在阻止 waiter 收尾。
    /// abort-marked Waiting 只保留 owner 边；visited 同时容忍旧数据中已有的异常环。
    fn wait_cycle(&self, waiter: &str, on: &[String]) -> bool {
        let mut visited = HashSet::new();
        let mut pending = on
            .iter()
            .filter(|id| {
                self.tasks.get(*id).is_some_and(|record| {
                    record.status != TaskStatus::Terminal && record.owner.as_deref() != Some(waiter)
                })
            })
            .cloned()
            .collect::<Vec<_>>();
        while let Some(id) = pending.pop() {
            if id == waiter {
                return true;
            }
            if !visited.insert(id.clone()) {
                continue;
            }
            let Some(record) = self.tasks.get(&id) else {
                continue;
            };
            if record.status == TaskStatus::Terminal {
                continue;
            }
            if record.status == TaskStatus::Waiting && !record.abort_requested {
                pending.extend(record.waiting_on.iter().cloned());
            }
            self.walk_owned_live(&id, |child| {
                pending.push(child.id.clone());
                true
            });
        }
        false
    }

    /// 原子地提交 Running checkpoint 并登记等待。任何一项预检失败都在修改记录前返回
    /// `false`，因此调用方经 `transact` 提交时不会只留下 checkpoint 或半截依赖列表。
    pub fn commit_wait<I, S>(&mut self, id: &str, checkpoint: Value, on: I, mode: WaitMode) -> bool
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let on: Vec<String> = on.into_iter().map(Into::into).collect();
        if !Self::valid_checkpoint(&checkpoint)
            || !self.wait_allowed(id, &on, mode)
            || self
                .tasks
                .get(id)
                .is_none_or(|record| record.status != TaskStatus::Running)
        {
            return false;
        }
        self.commit_checkpoint(id, checkpoint) && self.mark_waiting(id, on, mode)
    }

    /// 只允许当前 Running attempt 的执行器登记等待。
    pub fn commit_wait_for_attempt<I, S>(
        &mut self,
        id: &str,
        attempt: u64,
        checkpoint: Value,
        on: I,
        mode: WaitMode,
    ) -> bool
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.running_attempt_matches(id, attempt) && self.commit_wait(id, checkpoint, on, mode)
    }

    /// 标记为 Waiting 并登记依赖；未知 waiter / 依赖、已结束 waiter 或 FailFast 非自有
    /// 依赖返回 `false` 且不修改记录。依赖是否结束由
    /// [`runnable_now`](Self::runnable_now) 按 [`WaitMode`] 动态判定，不要求调用方在依赖
    /// 终结时手动唤醒。FailFast 对齐 pi `#checkWait`：每个依赖都必须是当前 waiter 已拥有
    /// 的、已加载任务，否则拒绝登记，避免对非自有任务发起失败取消（`scheduler.ts:2675-2680`）。
    pub fn mark_waiting<I, S>(&mut self, id: &str, on: I, mode: WaitMode) -> bool
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let on: Vec<String> = on.into_iter().map(Into::into).collect();
        if !self.wait_allowed(id, &on, mode) {
            return false;
        }
        let record = self.tasks.get_mut(id).expect("前面已确认任务存在");
        let was_running = record.status == TaskStatus::Running;
        record.status = TaskStatus::Waiting;
        record.until = None;
        record.outcome = None;
        record.waiting_on = on;
        record.wait_mode = mode;
        record.wake = None;
        if was_running {
            // 与 Sleep 相同，Running -> Waiting 是新的调度状态，属于持久进展。
            record.restarts = 0;
        }
        self.sleeping.remove(id);
        if mode == WaitMode::FailFast {
            self.reconcile_fail_fast();
        }
        true
    }

    /// 写入执行器或调度器已经决定的 outcome。若仍有普通前台 owned work，则先进入
    /// [`TaskStatus::Completing`] 并保留结果；否则直接 [`TaskStatus::Terminal`]。随后自动
    /// 收尾因此释放的祖先。重复结束 Completing / Terminal 或未知 id 返回 `false`。
    ///
    /// 对齐 pi `#commitState` / `#terminate`：terminal next 在 `#hasOwnedLive` 非空时改写为
    /// completing，outcome 不变（`scheduler.ts:2577-2607`）；completing 不再被 reservation
    /// 认领（`:2128-2135`）。本仓尚未执行 pi 的 faulted / orphaned Harness cleanup 回调。
    pub fn complete(&mut self, id: &str, outcome: TaskOutcome) -> bool {
        if !self.set_outcome(id, outcome) {
            return false;
        }
        self.finalize_ready();
        true
    }

    /// 只允许当前 Running attempt 的执行器提交 outcome，拒绝旧执行的延迟回执。
    pub fn complete_for_attempt(&mut self, id: &str, attempt: u64, outcome: TaskOutcome) -> bool {
        self.running_attempt_matches(id, attempt) && self.complete(id, outcome)
    }

    fn set_outcome(&mut self, id: &str, outcome: TaskOutcome) -> bool {
        let Some(record) = self.tasks.get(id) else {
            return false;
        };
        if matches!(record.status, TaskStatus::Completing | TaskStatus::Terminal) {
            return false;
        }
        let held = self.has_owned_live(id);
        let record = self.tasks.get_mut(id).expect("前面已确认任务存在");
        record.status = if held {
            TaskStatus::Completing
        } else {
            TaskStatus::Terminal
        };
        record.outcome = Some(outcome);
        record.checkpoint = None;
        record.until = None;
        record.waiting_on.clear();
        record.wake = None;
        self.sleeping.remove(id);
        true
    }

    /// 把已经没有普通前台 owned work 的 Completing 任务转为 Terminal，并重复扫描以释放
    /// 其祖先。返回本次由 Completing 新转为 Terminal 的 id（顺序不保证稳定）。
    ///
    /// 对齐 pi `#finalize` / `#planRound`：每轮只检查 candidates，无 live ordinary owned
    /// work 时写 `{status:"terminal", outcome}`，再把上方被释放的 completing owner 作为下一轮
    /// candidates（`scheduler.ts:1221-1285`）。当前是全量内存表上的同步循环；接持久化后
    /// 还需由 open / reconcile 恢复 `finalizeChecks`，并在最终 commit 执行结果清理。
    pub fn finalize_ready(&mut self) -> Vec<String> {
        let mut finalized = Vec::new();
        loop {
            let candidates: Vec<String> = self
                .tasks
                .values()
                .filter(|record| record.status == TaskStatus::Completing)
                .map(|record| record.id.clone())
                .collect();
            if candidates.is_empty() {
                break;
            }
            let mut changed = false;
            for id in candidates {
                if self.has_owned_live(&id) {
                    continue;
                }
                let Some(record) = self.tasks.get_mut(&id) else {
                    continue;
                };
                if record.status != TaskStatus::Completing {
                    continue;
                }
                record.status = TaskStatus::Terminal;
                record.checkpoint = None;
                record.until = None;
                record.waiting_on.clear();
                record.wake = None;
                self.sleeping.remove(&id);
                finalized.push(id);
                changed = true;
            }
            if !changed {
                break;
            }
        }
        self.reconcile_fail_fast();
        finalized
    }

    /// 启动恢复：只把 Running 视为上次进程切断的执行，逐项增加 restart 计数并退回 Pending。
    /// 返回按 id 排序的恢复集合；其他状态完全不动。通常由 [`TaskTable::open`] 在持久事务中调用。
    pub fn recover_running(&mut self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .tasks
            .iter()
            .filter(|(_, record)| record.status == TaskStatus::Running)
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        for id in &ids {
            let recovered = self.bump_restart(id);
            debug_assert!(recovered, "刚扫描到的 Running 任务必须可恢复");
        }
        ids
    }

    /// 新 Harness 打开后，给创建者已不在、声明 `abandon_on_restart` 的 live 任务补
    /// Restart 标记；已有普通 abort 不降级，已有 Restart 保持幂等。随后立即向普通前台
    /// 后代级联。Terminal 不改。出处：pi `open` 收集该集合（`scheduler.ts:497-520`），
    /// 首轮 reserve 调 `withAbortMark(record, "restart")`（`:1995-2008,3225-3228`）。
    /// 当前没有 parked tool owner，因此未实现 `keepsAbandoned` 的保留例外。
    pub fn recover_abandoned(&mut self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .tasks
            .iter()
            .filter(|(_, record)| {
                record.abandon_on_restart && record.status != TaskStatus::Terminal
            })
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        for id in &ids {
            if let Some(record) = self.tasks.get_mut(id) {
                if !record.abort_requested {
                    record.abort_requested = true;
                    record.abort_reason = Some(AbortReason::Restart);
                }
            }
        }
        self.cascade_abort_marks();
        ids
    }

    /// 只恢复仍由当前 `attempt` 持有的 Running 记录，供本进程回执冲突耗尽后重新排队。
    /// 不扫描其他任务，避免把其他活跃写者的 Running 误当成进程切断；CAS 与 attempt
    /// guard 仍由调用方的 `transact_for_attempt` 在存储事务内复核。
    pub fn recover_running_attempt(&mut self, id: &str, attempt: u64) -> bool {
        let holds_attempt = self.tasks.get(id).is_some_and(|record| {
            record.status == TaskStatus::Running && record.attempt == attempt
        });
        holds_attempt && self.bump_restart(id)
    }

    /// 通用重启原语：`restarts` 饱和加 1，并回到 [`TaskStatus::Pending`] 重新参与排空，
    /// 同时退出睡眠索引。启动切断恢复应使用只筛选 Running 的 [`TaskTable::recover_running`]；
    /// Completing / Terminal 任务与未知 id 不改动，返回 `false`。是否到上限终结由后续
    /// reserve 相位结合 [`restart_limit_reached`] 判定。
    pub fn bump_restart(&mut self, id: &str) -> bool {
        let Some(record) = self.tasks.get_mut(id) else {
            return false;
        };
        if matches!(record.status, TaskStatus::Completing | TaskStatus::Terminal) {
            return false;
        }
        record.restarts = record.restarts.saturating_add(1);
        record.status = TaskStatus::Pending;
        record.until = None;
        record.outcome = None;
        record.waiting_on.clear();
        self.sleeping.remove(id);
        true
    }

    /// 遍历睡眠索引，返回 `now_ms` 已到期的任务 id（`until` 缺省只等信号，不计入）。
    /// 返回顺序按集合迭代，不保证稳定；排空阶段再定出队顺序。
    pub fn due_sleeping(&self, now_ms: u64) -> Vec<&str> {
        self.sleeping
            .iter()
            .filter_map(|id| self.tasks.get(id))
            .filter(|r| matches!(r.status, TaskStatus::Sleeping) && sleep_due(now_ms, r.until))
            .map(|r| r.id.as_str())
            .collect()
    }

    /// 依赖是否仍存活：表内非 Terminal 为存活；Terminal 与当前表中不存在的 id 都视为已结束。
    /// 对齐 pi `#live.has(id)`：依赖终结后离开 live 集合。当前表保留 Terminal 记录，未知 id
    /// 按“已不在 live”处理；接入持久化 / 未加载任务链后，需另行区分“从未存在”和“未加载”。
    fn dependency_is_live(&self, id: &str) -> bool {
        self.tasks
            .get(id)
            .is_some_and(|record| record.status != TaskStatus::Terminal)
    }

    /// 遍历 ordinary owned live work。遇到后台任务不回报、也不进入其子树；终态中间 owner
    /// 本身不回报，但仍继续向下。visitor 返回 false 时立即停止。用 visited 防止异常 owner
    /// 环死循环；只遍历当前内存表，runtime 的 Wait 回执会先窄导入持久可见的候选 children。
    /// 对齐 pi `#walkDown` / `#ownedLive`（`scheduler.ts:1668-1695,1733-1749`）。
    fn walk_owned_live(&self, owner: &str, mut visit: impl FnMut(&TaskRecord) -> bool) {
        let mut pending = vec![owner.to_string()];
        let mut visited = HashSet::new();
        while let Some(current) = pending.pop() {
            if !visited.insert(current.clone()) {
                continue;
            }
            for child in self
                .tasks
                .values()
                .filter(|record| record.owner.as_deref() == Some(current.as_str()))
            {
                if child.background {
                    continue;
                }
                if child.status != TaskStatus::Terminal && !visit(child) {
                    return;
                }
                pending.push(child.id.clone());
            }
        }
    }

    fn has_owned_live(&self, owner: &str) -> bool {
        let mut found = false;
        self.walk_owned_live(owner, |_| {
            found = true;
            false
        });
        found
    }

    /// Waiting 记录是否仍被依赖阻塞。对齐 pi `#waitingOn(record, true)`：All / FailFast
    /// 任一依赖仍 live 即等待；Any 只要有一个依赖已结束就不再等待；空依赖列表不阻塞。
    fn waiting_blocked(&self, record: &TaskRecord) -> bool {
        if record.waiting_on.is_empty() {
            return false;
        }
        let live = record
            .waiting_on
            .iter()
            .filter(|id| self.dependency_is_live(id))
            .count();
        match record.wait_mode {
            WaitMode::All | WaitMode::FailFast => live > 0,
            WaitMode::Any => live == record.waiting_on.len(),
        }
    }

    /// pi `failedOutcome`：Completing / Terminal 已持有非 completed 结果即算失败；
    /// 因此失败的 owner 还在等 owned children 收尾时，failFast 已可取消其他依赖。
    /// 未知 / 非终态记录与 `Completed` 都不触发（`scheduler.ts:3248-3252`）。
    fn failed_outcome(record: &TaskRecord) -> bool {
        matches!(record.status, TaskStatus::Completing | TaskStatus::Terminal)
            && record
                .outcome
                .as_ref()
                .is_some_and(|outcome| !matches!(outcome, TaskOutcome::Completed { .. }))
    }

    /// 检查所有 FailFast waiter；只要任一依赖已有非 completed outcome，就对 `on` 中
    /// 其余尚未失败、仍 live 且未取消的依赖调用 [`request_abort`](Self::request_abort)，
    /// 由既有 owner 级联传播。waiter 自身不被直接 abort，仍按 All 口径等全部依赖离开
    /// live。返回本次直接打上 abort 标记的依赖 id（不含级联后代），顺序不保证稳定。
    ///
    /// 对齐 pi `#planMarks` 的 failFast 分支（`scheduler.ts:1188-1205`）。当前是全量内存
    /// 同步扫描，没有 `#failFastChecks` 集合、异步 Storage 补边或 wait-for 环检测；
    /// 但登记时已强制 FailFast 依赖为 waiter 自有，正常路径不会形成跨 owner 等待环。
    pub fn reconcile_fail_fast(&mut self) -> Vec<String> {
        let waiters: Vec<Vec<String>> = self
            .tasks
            .values()
            .filter(|record| {
                record.status == TaskStatus::Waiting && record.wait_mode == WaitMode::FailFast
            })
            .map(|record| record.waiting_on.clone())
            .collect();
        let mut aborted = Vec::new();
        for on in waiters {
            let failed = on
                .iter()
                .any(|id| self.tasks.get(id).is_some_and(Self::failed_outcome));
            if !failed {
                continue;
            }
            let targets: Vec<String> = on
                .iter()
                .filter(|id| {
                    self.tasks.get(id.as_str()).is_some_and(|member| {
                        member.status != TaskStatus::Terminal
                            && !Self::failed_outcome(member)
                            && !member.abort_requested
                    })
                })
                .cloned()
                .collect();
            for id in targets {
                if self.request_abort(&id) {
                    aborted.push(id);
                }
            }
        }
        aborted.sort();
        aborted.dedup();
        aborted
    }

    /// 现在可被接管运行的任务 id：`Pending` 全部可跑，`Sleeping` 中已到期或已请求 abort
    /// 的可跑，`Waiting` 中依赖已满足或已请求 abort 的可跑；`Running` / `Completing` /
    /// `Terminal`、依赖未满足的普通 Waiting 与仍在睡眠的普通任务不计入。abort 绕过普通
    /// 睡眠 / `waiting_on` 依赖，但若仍有普通前台后代处于 live，则继续等待其收尾；随后
    /// 还要通过注册表版本 fit（普通 abort 清理除外）。对齐 pi `asleep()` 的
    /// `!abortRequested`、`#waitingOn(record, true)` 的 abort 分支及 `#fit` 过滤
    /// （`scheduler.ts:593-615,2167-2169,2200-2207,3368-3375`）。owner 取消级联已在
    /// [`request_abort`](Self::request_abort) 与新建后代时派生；conversation / fork 边、
    /// 真正迁移执行与注册表变更订阅留待后续切片。
    pub fn runnable_now(&self, now_ms: u64) -> Vec<&str> {
        self.tasks
            .values()
            .filter(|record| {
                let time_or_dependency_ready = match record.status {
                    TaskStatus::Pending => true,
                    TaskStatus::Sleeping => {
                        record.abort_requested || sleep_due(now_ms, record.until)
                    }
                    TaskStatus::Waiting => record.abort_requested || !self.waiting_blocked(record),
                    _ => false,
                };
                time_or_dependency_ready
                    && (!record.abort_requested || !self.has_owned_live(&record.id))
                    && self.blocked_reason(record).is_none()
            })
            .map(|record| record.id.as_str())
            .collect()
    }

    /// 最早仍未到期睡眠的时刻；只遍历睡眠索引，`until` 缺省只等信号不计入，已到期的也不计入。
    /// 对齐 pi `wake()` 汇总的 `at`：取未到期睡眠 `until` 的最小值。
    pub fn next_wake(&self, now_ms: u64) -> Option<u64> {
        let mut at: Option<u64> = None;
        for id in &self.sleeping {
            let Some(record) = self.tasks.get(id) else {
                continue;
            };
            if record.status != TaskStatus::Sleeping || record.abort_requested {
                continue;
            }
            let Some(until) = record.until else { continue };
            if sleep_due(now_ms, Some(until)) {
                continue;
            }
            at = Some(match at {
                None => until,
                Some(current) => current.min(until),
            });
        }
        at
    }

    /// 排空决策：`active` 表示现在有可运行任务；`next_wake` 为下次按时间唤醒的最早时刻。
    pub fn wake(&self, now_ms: u64) -> WakeDecision {
        WakeDecision {
            active: !self.runnable_now(now_ms).is_empty(),
            next_wake: self.next_wake(now_ms),
        }
    }

    /// 是否因达到重启上限而应由调度终结：到上限，且处于 abort 模式或该种类不在
    /// “可自行收尾”名单内。对齐 pi `cutOff && (mode === "abort" ||
    /// !this.#limitsRestarts(record.kind))`（`scheduler.ts:2030-2032`）。
    fn should_fail_limit(&self, record: &TaskRecord) -> bool {
        restart_limit_reached(record.restarts, self.restart_limit)
            && (record.abort_requested || !(self.limits_restarts)(&record.kind))
    }

    /// 到上限终结：若仍有普通前台 owned work，先进入 Completing，否则置 Terminal；
    /// outcome 为 `Faulted`，错误明细保留 `reason="restart_limit"`。退出睡眠索引。
    /// 对齐 pi `#terminate(tx, record, { status: "faulted", error: { message, detail:
    /// { reason: "restart_limit" } } })`（`scheduler.ts:2032-2039,2577-2585`）。
    fn terminate_limit(&mut self, id: &str) -> bool {
        let message = self
            .tasks
            .get(id)
            .map(|record| format!("task {} was cut off at the restart limit", record.id))
            .unwrap_or_else(|| "task was cut off at the restart limit".to_string());
        let outcome = TaskOutcome::Faulted {
            error: TaskOutcomeError {
                message,
                detail: Some(json!({ "reason": "restart_limit" })),
            },
        };
        if !self.set_outcome(id, outcome) {
            return false;
        }
        self.finalize_ready();
        true
    }

    /// 认领单个候选：先跑上限终结判定，命中则终结且**不认领**；否则置 Running 返回副本。
    /// 未知 id 返回 `None`。
    fn claim_or_fail(&mut self, id: &str, now_ms: u64) -> Option<TaskRecord> {
        let record = self.tasks.get(id)?;
        let fail = self.should_fail_limit(record);
        if fail {
            self.terminate_limit(id);
            return None;
        }
        let time_wake = record.status == TaskStatus::Sleeping
            && !record.abort_requested
            && record.until.is_some_and(|until| until <= now_ms);
        if self.mark_running(id) {
            if time_wake {
                self.tasks.get_mut(id).expect("刚认领的任务仍存在").wake = Some(WakeReason::Time);
            }
            self.tasks.get(id).cloned()
        } else {
            None
        }
    }

    /// 一次认领现在可运行的全部任务：候选取自 [`runnable_now`](Self::runnable_now)，
    /// 先快照候选 id；命中上限终结的任务被终结排除，其余逐个置为 [`TaskStatus::Running`]
    /// 并退出睡眠索引，返回认领到的记录副本；无候选返回空 Vec。对齐 pi `#reserve()`
    /// 一次遍历 `plan.ready` 批量认领（`scheduler.ts:2024-2062`，逐条 `reserved(record,
    /// woke)` 置 running 后 push 进 reservations；到上限者 `faulted.push` 后 `continue`，
    /// `scheduler.ts:2036-2040`）。pi 的 invocation 在跑去重、异步 cascade reconcile 与
    /// 注册表解析仍未建模；本仓以 Running 状态覆盖单进程在跑去重。候选按任务 id 排序，
    /// 认领顺序稳定。
    pub fn reserve_all(&mut self, now_ms: u64) -> Vec<TaskRecord> {
        self.reconcile_fail_fast();
        let mut ids: Vec<String> = self
            .runnable_now(now_ms)
            .iter()
            .map(|id| id.to_string())
            .collect();
        ids.sort();
        let mut taken = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(record) = self.claim_or_fail(&id, now_ms) {
                taken.push(record);
            }
        }
        taken
    }

    /// 认领一个现在可运行的任务：候选按 id 排序，跳过因达到重启上限而被直接终结的记录，
    /// 直到认领一个可执行任务或候选耗尽。对齐 pi `#reserve()` 对 faulted 候选 `continue`
    /// 的分流（`scheduler.ts:2030-2040`）与 `reserved()` 置 running（`:2056,3382`）。
    /// 本方法一次只认领一个，[`reserve_all`](Self::reserve_all) 批量处理全部就绪候选。
    pub fn reserve_next(&mut self, now_ms: u64) -> Option<TaskRecord> {
        self.reconcile_fail_fast();
        let mut ids: Vec<String> = self
            .runnable_now(now_ms)
            .into_iter()
            .map(str::to_string)
            .collect();
        ids.sort();
        for id in ids {
            if let Some(record) = self.claim_or_fail(&id, now_ms) {
                return Some(record);
            }
        }
        None
    }
}

impl Default for TaskTable {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_table() -> TaskTable {
        let mut table = TaskTable::new();
        table.register_task("task", 1);
        table
    }

    fn finish(table: &mut TaskTable, id: &str) -> bool {
        table.complete(
            id,
            TaskOutcome::Completed {
                result: Value::Null,
            },
        )
    }

    fn assert_restart_limit(record: &TaskRecord) {
        let Some(TaskOutcome::Faulted { error }) = &record.outcome else {
            panic!("restart limit must be a faulted outcome");
        };
        assert_eq!(error.detail, Some(json!({ "reason": "restart_limit" })));
    }

    #[test]
    fn open_persists_running_recovery_and_transact_saves_new_tasks() {
        let mut store = crate::store::MemoryStore::new();
        let mut running = TaskRecord::pending("running");
        running.status = TaskStatus::Running;
        running.restarts = 4;
        running.checkpoint = Some(json!({"phase": "generate"}));
        let mut sleeping = TaskRecord::pending("sleeping");
        sleeping.status = TaskStatus::Sleeping;
        sleeping.until = Some(50);
        let mut waiting = TaskRecord::pending("waiting");
        waiting.status = TaskStatus::Waiting;
        waiting.waiting_on = vec!["other".into()];
        store
            .commit(|tx| {
                tx.put_task(running)?;
                tx.put_task(sleeping)?;
                tx.put_task(waiting)?;
                Ok(())
            })
            .unwrap();

        let mut table = TaskTable::open(&mut store).unwrap();
        let recovered = table.get("running").unwrap();
        assert_eq!(recovered.status, TaskStatus::Pending);
        assert_eq!(recovered.restarts, 5);
        assert_eq!(recovered.checkpoint, Some(json!({"phase": "generate"})));
        assert_eq!(table.get("sleeping").unwrap().status, TaskStatus::Sleeping);
        assert_eq!(table.get("waiting").unwrap().status, TaskStatus::Waiting);

        let replayed = store.replay();
        let running = replayed
            .tasks
            .iter()
            .find(|record| record.id == "running")
            .unwrap();
        assert_eq!(running.status, TaskStatus::Pending);
        assert_eq!(running.restarts, 5);
        assert!(replayed
            .tasks
            .iter()
            .find(|record| record.id == "sleeping")
            .unwrap()
            .until
            .is_some());

        table
            .transact(&mut store, |draft| draft.add_pending("created"))
            .unwrap();
        assert_eq!(store.replay().tasks.len(), 4);
    }

    #[test]
    fn open_reconciles_cascade_fail_fast_and_completing_records() {
        let mut store = crate::store::MemoryStore::new();

        let mut completing = TaskRecord::pending("completing");
        completing.status = TaskStatus::Completing;
        completing.outcome = Some(TaskOutcome::Completed {
            result: json!(null),
        });

        let mut root = TaskRecord::pending("root");
        root.abort_requested = true;
        let mut child = TaskRecord::pending("child");
        child.owner = Some("root".into());

        let mut failed = TaskRecord::pending("failed");
        failed.status = TaskStatus::Terminal;
        failed.outcome = Some(TaskOutcome::Failed {
            error: TaskOutcomeError {
                message: "boom".into(),
                detail: None,
            },
            result: None,
        });

        let mut peer = TaskRecord::pending("peer");
        peer.owner = Some("waiter".into());
        let mut waiter = TaskRecord::pending("waiter");
        waiter.status = TaskStatus::Waiting;
        waiter.wait_mode = WaitMode::FailFast;
        waiter.waiting_on = vec!["failed".into(), "peer".into()];

        store
            .commit(|tx| {
                for record in [completing, root, child, failed, peer, waiter] {
                    tx.put_task(record)?;
                }
                Ok(())
            })
            .unwrap();

        let table = TaskTable::open(&mut store).unwrap();
        assert_eq!(
            table.get("completing").unwrap().status,
            TaskStatus::Terminal
        );
        assert!(table.get("child").unwrap().abort_requested);
        assert!(table.get("peer").unwrap().abort_requested);
        assert!(!table.get("waiter").unwrap().abort_requested);

        let snapshot = store.replay();
        assert_eq!(snapshot.tasks.len(), 6);
        for (id, status, aborted) in [
            ("completing", TaskStatus::Terminal, false),
            ("child", TaskStatus::Pending, true),
            ("peer", TaskStatus::Pending, true),
        ] {
            let record = snapshot
                .tasks
                .iter()
                .find(|record| record.id == id)
                .unwrap();
            assert_eq!(record.status, status, "{id}");
            assert_eq!(record.abort_requested, aborted, "{id}");
        }

        let reopened = TaskTable::open(&mut store).unwrap();
        assert_eq!(
            reopened.get("completing").unwrap().status,
            TaskStatus::Terminal
        );
        assert!(reopened.get("child").unwrap().abort_requested);
        assert!(reopened.get("peer").unwrap().abort_requested);
        assert_eq!(store.replay().tasks.len(), 6);
    }

    #[test]
    fn restore_rebuilds_sleep_index_and_rejects_duplicate_ids() {
        let mut sleeping = TaskRecord::pending("sleep");
        sleeping.status = TaskStatus::Sleeping;
        sleeping.until = Some(50);
        let table = TaskTable::from_records([sleeping.clone()]).unwrap();
        assert_eq!(table.due_sleeping(50), vec!["sleep"]);
        assert_eq!(table.next_wake(40), Some(50));

        let error = match TaskTable::from_records([sleeping.clone(), sleeping]) {
            Err(error) => error,
            Ok(_) => panic!("重复任务 id 必须拒绝"),
        };
        assert!(error.contains("重复任务 id"));
    }

    #[test]
    fn fake_clock_set_and_advance_is_monotonic() {
        let mut clock = FakeClock::new(1_000);
        assert_eq!(clock.now_ms(), 1_000);
        clock.advance(500);
        assert_eq!(clock.now_ms(), 1_500);
        clock.set(2_000);
        assert_eq!(clock.now_ms(), 2_000);
        // 极大推进饱和到上限，不回绕。
        clock.advance(u64::MAX);
        assert_eq!(clock.now_ms(), u64::MAX);
    }

    #[test]
    fn sleep_due_requires_until_and_reaches_at_or_after() {
        // 缺省 until：只等信号，永远不按时间到期。
        assert!(!sleep_due(10_000, None));
        // 未到点：不到期。
        assert!(!sleep_due(9_999, Some(10_000)));
        // 到点相等：到期。
        assert!(sleep_due(10_000, Some(10_000)));
        // 超过到点：到期。
        assert!(sleep_due(10_001, Some(10_000)));
    }

    #[test]
    fn system_clock_is_forward_only_with_fallback_zero() {
        // 生产时钟可调用且不 panic；单调只在两次真实读取之间近似成立，此处不固化差值。
        let a = SystemClock.now_ms();
        let b = SystemClock.now_ms();
        assert!(b >= a);
        let _ = SystemClock;
    }

    #[test]
    fn add_pending_is_idempotent_and_keeps_existing_status() {
        let mut table = test_table();
        table.add_pending("a");
        assert_eq!(table.get("a").unwrap().status, TaskStatus::Pending);
        table.mark_running("a");
        // 重复入队不把 Running 退回 Pending。
        table.add_pending("a");
        assert_eq!(table.get("a").unwrap().status, TaskStatus::Running);
        // 未知 id 查询为 None。
        assert!(table.get("nope").is_none());
    }

    #[test]
    fn legacy_task_record_without_new_fields_uses_defaults() {
        let mut value = serde_json::to_value(TaskRecord::pending("legacy")).unwrap();
        let object = value.as_object_mut().unwrap();
        object.remove("owned_child_version");
        object.remove("creation_schedule");
        object.remove("abandon_on_restart");
        let record: TaskRecord = serde_json::from_value(value).unwrap();
        assert_eq!(record.owned_child_version, 0);
        assert_eq!(record.creation_schedule, None);
        assert!(!record.abandon_on_restart);
    }

    #[test]
    fn foreground_child_creation_bumps_only_direct_owner_generation() {
        let mut table = test_table();
        table.add_pending("owner");
        table.add_pending_scoped("child", Some("owner"), false);
        assert_eq!(table.get("owner").unwrap().owned_child_version, 1);

        table.add_pending_scoped("child", Some("owner"), false);
        assert_eq!(table.get("owner").unwrap().owned_child_version, 1);
        table.add_pending_scoped("background", Some("owner"), true);
        assert_eq!(table.get("owner").unwrap().owned_child_version, 1);

        table.add_pending_scoped("grandchild", Some("child"), false);
        assert_eq!(table.get("owner").unwrap().owned_child_version, 1);
        assert_eq!(table.get("child").unwrap().owned_child_version, 1);

        table.add_pending_scoped("orphan", Some("missing"), false);
        assert_eq!(table.get("orphan").unwrap().owned_child_version, 0);
    }

    #[test]
    fn mark_sleeping_registers_index_and_due_sleeping_filters_by_until() {
        let mut table = test_table();
        for id in ["early", "later", "signal"] {
            table.add_pending(id);
        }
        assert!(table.mark_sleeping("early", Some(5_000)));
        assert!(table.mark_sleeping("later", Some(10_000)));
        assert!(table.mark_sleeping("signal", None));
        // 未知 id 标记返回 false，不建记录。
        assert!(!table.mark_sleeping("ghost", Some(1)));

        // 4_999：均未到点；信号任务永远不按时间到期。
        assert!(table.due_sleeping(4_999).is_empty());
        // 5_000：early 到点。
        assert_eq!(table.due_sleeping(5_000), vec!["early"]);
        // 9_999：early 已到、later 未到。
        assert_eq!(table.due_sleeping(9_999), vec!["early"]);
        // 10_000：early、later 到点；signal 仍不在内。
        let mut due = table.due_sleeping(10_000);
        due.sort_unstable();
        assert_eq!(due, vec!["early", "later"]);
    }

    #[test]
    fn leaving_sleeping_removes_from_index_and_unknown_mark_fails() {
        let mut table = test_table();
        table.add_pending("a");
        table.add_pending("b");
        table.mark_sleeping("a", Some(1_000));
        table.mark_sleeping("b", Some(1_000));
        // a 被接管执行，退出睡眠索引。
        assert!(table.mark_running("a"));
        assert_eq!(table.due_sleeping(2_000), vec!["b"]);
        // 未知 id 的各状态转移返回 false。
        assert!(!table.mark_running("ghost"));
        assert!(!table.mark_waiting("ghost", ["dep"], WaitMode::All));
        assert!(!finish(&mut table, "ghost"));
        // b 终结后也退出索引。
        assert!(finish(&mut table, "b"));
        assert!(table.due_sleeping(2_000).is_empty());
        assert_eq!(table.get("b").unwrap().status, TaskStatus::Terminal);
    }

    #[test]
    fn runnable_now_includes_pending_and_due_sleeping_only() {
        let mut table = test_table();
        for id in ["p", "r", "w", "t", "sd", "sn", "ss"] {
            table.add_pending(id);
        }
        table.mark_running("r");
        table.mark_waiting("w", ["r"], WaitMode::All);
        finish(&mut table, "t");
        table.mark_sleeping("sd", Some(5_000));
        table.mark_sleeping("sn", Some(10_000));
        table.mark_sleeping("ss", None);

        let mut runnable = table.runnable_now(5_000);
        runnable.sort_unstable();
        assert_eq!(runnable, vec!["p", "sd"]);
    }

    #[test]
    fn next_wake_picks_earliest_until_skips_due_and_signal() {
        let mut table = test_table();
        for id in ["later", "far", "signal", "due"] {
            table.add_pending(id);
        }
        table.mark_sleeping("later", Some(10_000));
        table.mark_sleeping("far", Some(20_000));
        table.mark_sleeping("signal", None);
        table.mark_sleeping("due", Some(3_000));
        // now=5_000：due 已到期不计入，signal 只等信号不计入，取 later/far 最早 10_000。
        assert_eq!(table.next_wake(5_000), Some(10_000));
        // 10_000 时 later 也到期，只剩 far 未到期。
        assert_eq!(table.next_wake(10_000), Some(20_000));
        // 全部到期或只等信号：无按时间等待的睡眠。
        assert_eq!(table.next_wake(20_000), None);
    }

    #[test]
    fn wake_reports_active_and_next_wake() {
        let table = test_table();
        let idle = table.wake(0);
        assert!(!idle.active);
        assert_eq!(idle.next_wake, None);

        let mut table = test_table();
        table.add_pending("p");
        let with_pending = table.wake(1_000);
        assert!(with_pending.active);
        assert_eq!(with_pending.next_wake, None);

        table.add_pending("s");
        table.mark_sleeping("s", Some(8_000));
        let decision = table.wake(1_000);
        assert!(decision.active);
        assert_eq!(decision.next_wake, Some(8_000));
    }

    #[test]
    fn restart_limit_reached_compares_at_or_above_limit() {
        assert!(!restart_limit_reached(0, DEFAULT_RESTART_LIMIT));
        assert!(!restart_limit_reached(4, 5));
        // 相等即达到上限（pi `>=` 判定）。
        assert!(restart_limit_reached(5, 5));
        assert!(restart_limit_reached(6, 5));
        // 上限为 0 时非负计数恒达到；调用方应保证 limit >= 1。
        assert!(restart_limit_reached(0, 0));
    }

    #[test]
    fn bump_restart_counts_moves_back_to_pending_and_skips_terminal() {
        let mut table = test_table();
        table.add_pending("run");
        table.add_pending("nap");
        table.add_pending("dead");
        table.mark_running("run");
        table.mark_sleeping("nap", Some(1_000));
        finish(&mut table, "dead");

        // 运行中被切断：计数 +1 并回到 Pending。
        assert!(table.bump_restart("run"));
        let run = table.get("run").unwrap();
        assert_eq!(run.status, TaskStatus::Pending);
        assert_eq!(run.restarts, 1);

        // 睡眠中被切断：退出睡眠索引并回到 Pending，计数累加。
        assert!(table.bump_restart("nap"));
        let nap = table.get("nap").unwrap();
        assert_eq!(nap.status, TaskStatus::Pending);
        assert_eq!(nap.until, None);
        assert_eq!(nap.restarts, 1);
        assert!(table.due_sleeping(2_000).is_empty());

        // 连续累加，到上限前不终结。
        assert!(table.bump_restart("run"));
        assert_eq!(table.get("run").unwrap().restarts, 2);

        // 终态任务不计数、不回退；未知 id 返回 false。
        assert!(!table.bump_restart("dead"));
        assert_eq!(table.get("dead").unwrap().restarts, 0);
        assert!(!table.bump_restart("ghost"));
    }

    #[test]
    fn bump_restart_saturates_at_max() {
        let mut table = test_table();
        table.add_pending("m");
        {
            let record = table.get_mut("m").unwrap();
            record.restarts = u32::MAX;
        }
        // 已到上限再累加不回绕。
        assert!(table.bump_restart("m"));
        assert_eq!(table.get("m").unwrap().restarts, u32::MAX);
    }

    #[test]
    fn reserve_next_pending_marks_running_and_then_no_candidate() {
        let mut table = test_table();
        // 空表无候选。
        assert!(table.reserve_next(1_000).is_none());

        table.add_pending("p");
        let taken = table.reserve_next(1_000).expect("应有候选");
        assert_eq!(taken.id, "p");
        assert_eq!(taken.status, TaskStatus::Running);
        // 认领后状态落表，Running 不再进候选，再次认领为空。
        assert_eq!(table.get("p").unwrap().status, TaskStatus::Running);
        assert!(table.reserve_next(1_000).is_none());
    }

    #[test]
    fn reserve_next_due_sleeping_leaves_index_undue_skips() {
        let mut table = test_table();
        table.add_pending("due");
        table.add_pending("undue");
        table.mark_sleeping("due", Some(5_000));
        table.mark_sleeping("undue", Some(10_000));

        // 5_000：只有 due 到期可认领。
        let taken = table.reserve_next(5_000).expect("到期睡眠可认领");
        assert_eq!(taken.id, "due");
        assert_eq!(taken.status, TaskStatus::Running);
        // 认领后退出睡眠索引。
        assert!(table.due_sleeping(5_000).is_empty());
        // 未到期睡眠仍不可认领。
        assert!(table.reserve_next(5_000).is_none());
        assert_eq!(table.get("undue").unwrap().status, TaskStatus::Sleeping);
    }

    #[test]
    fn reserve_next_picks_one_of_multiple_candidates() {
        let mut table = test_table();
        for id in ["a", "b"] {
            table.add_pending(id);
        }
        let first = table.reserve_next(0).expect("首个候选").id;
        let second = table.reserve_next(0).expect("次个候选").id;
        // 顺序不保证稳定，但两次认领应覆盖两个不同 id。
        let mut seen = [first.as_str(), second.as_str()];
        seen.sort_unstable();
        assert_eq!(seen, ["a", "b"]);
        assert!(table.reserve_next(0).is_none());
    }

    #[test]
    fn reserve_all_claims_every_candidate_and_then_empty() {
        let mut table = test_table();
        for id in ["p1", "p2", "due", "undue", "running"] {
            table.add_pending(id);
        }
        table.mark_sleeping("due", Some(5_000));
        table.mark_sleeping("undue", Some(10_000));
        table.mark_running("running");

        // 5_000：候选为两个 Pending + 到期睡眠；Running 与未到期睡眠不计入。
        let mut taken: Vec<String> = table.reserve_all(5_000).into_iter().map(|r| r.id).collect();
        taken.sort_unstable();
        assert_eq!(taken, ["due", "p1", "p2"]);

        // 认领到的记录全部落表 Running 并退出睡眠索引。
        assert_eq!(table.get("p1").unwrap().status, TaskStatus::Running);
        assert_eq!(table.get("p2").unwrap().status, TaskStatus::Running);
        assert_eq!(table.get("due").unwrap().status, TaskStatus::Running);
        assert!(table.due_sleeping(5_000).is_empty());
        // 未到期睡眠保持 Sleeping，Running 仍是 Running；再次批量为空。
        assert_eq!(table.get("undue").unwrap().status, TaskStatus::Sleeping);
        assert!(table.reserve_all(5_000).is_empty());
    }

    #[test]
    fn reserve_all_empty_table_returns_empty_vec() {
        let mut table = test_table();
        assert!(table.reserve_all(0).is_empty());
    }

    #[test]
    fn reserve_next_fails_task_at_default_limit() {
        let mut table = test_table();
        table.add_pending("a");
        {
            let record = table.get_mut("a").unwrap();
            record.restarts = DEFAULT_RESTART_LIMIT;
        }
        // 到上限且默认种类不可自收尾：认领时终结，不返回运行副本。
        assert!(table.reserve_next(0).is_none());
        let ended = table.get("a").unwrap();
        assert_eq!(ended.status, TaskStatus::Terminal);
        assert_restart_limit(ended);
        // 终态不再进候选，再次认领仍为空。
        assert!(table.reserve_next(0).is_none());
    }

    #[test]
    fn reserve_next_skips_limit_fault_and_claims_later_candidate() {
        let mut table = test_table();
        table.add_pending("a-limit");
        table.add_pending("b-runnable");
        table.get_mut("a-limit").unwrap().restarts = DEFAULT_RESTART_LIMIT;

        let claimed = table
            .reserve_next(0)
            .expect("应跳过 a-limit 并认领 b-runnable");
        assert_eq!(claimed.id, "b-runnable");
        assert_eq!(table.get("a-limit").unwrap().status, TaskStatus::Terminal);
        assert_eq!(table.get("b-runnable").unwrap().status, TaskStatus::Running);
    }

    #[test]
    fn reserve_next_keeps_limit_task_when_kind_self_ends() {
        let mut table = test_table();
        table.add_pending("b");
        {
            let record = table.get_mut("b").unwrap();
            record.kind = "builtin".to_string();
            record.restarts = DEFAULT_RESTART_LIMIT;
        }
        // 该种类到上限由自身收尾：调度不终结，照常认领运行。
        table.register_task("builtin", 1);
        table.set_limits_restarts(|kind| kind == "builtin");
        let taken = table.reserve_next(0).expect("可自收尾种类应被认领");
        assert_eq!(taken.id, "b");
        assert_eq!(taken.status, TaskStatus::Running);
        assert_eq!(taken.outcome, None);
    }

    #[test]
    fn reserve_all_filters_failed_task_and_keeps_runnable() {
        let mut table = test_table();
        table.add_pending("fail");
        table.add_pending("ok");
        {
            let record = table.get_mut("fail").unwrap();
            record.restarts = DEFAULT_RESTART_LIMIT;
        }
        let mut taken: Vec<String> = table.reserve_all(0).into_iter().map(|r| r.id).collect();
        taken.sort_unstable();
        assert_eq!(taken, vec!["ok"]);
        let failed = table.get("fail").unwrap();
        assert_eq!(failed.status, TaskStatus::Terminal);
        assert_restart_limit(failed);
        assert_eq!(table.get("ok").unwrap().status, TaskStatus::Running);
    }

    #[test]
    fn set_restart_limit_controls_threshold() {
        let mut table = test_table();
        table.set_restart_limit(2);
        table.add_pending("near");
        table.add_pending("hit");
        {
            let near = table.get_mut("near").unwrap();
            near.restarts = 1;
            let hit = table.get_mut("hit").unwrap();
            hit.restarts = 2;
        }
        let mut taken: Vec<String> = table.reserve_all(0).into_iter().map(|r| r.id).collect();
        taken.sort_unstable();
        // 1 < 2 不到上限照常认领；2 >= 2 到上限终结排除。
        assert_eq!(taken, vec!["near"]);
        assert_eq!(table.get("near").unwrap().status, TaskStatus::Running);
        assert_eq!(table.get("hit").unwrap().status, TaskStatus::Terminal);
        assert_restart_limit(table.get("hit").unwrap());
    }

    #[test]
    fn all_wait_releases_only_after_every_dependency_is_terminal() {
        let mut table = test_table();
        for id in ["a", "b", "join"] {
            table.add_pending(id);
        }
        table.mark_running("a");
        table.mark_running("b");
        assert!(table.mark_waiting("join", ["a", "b"], WaitMode::All));

        // 两个依赖仍 Running：join 不可运行。
        assert!(table.runnable_now(0).is_empty());
        finish(&mut table, "a");
        assert!(table.runnable_now(0).is_empty());
        finish(&mut table, "b");

        // 全部依赖离开 live 后自动成为候选，无需手工改 join 状态。
        assert_eq!(table.runnable_now(0), vec!["join"]);
        let taken = table.reserve_next(0).expect("join 应可认领");
        assert_eq!(taken.id, "join");
        assert_eq!(taken.status, TaskStatus::Running);
        assert!(taken.waiting_on.is_empty());
    }

    #[test]
    fn any_wait_releases_when_one_dependency_ends() {
        let mut table = test_table();
        for id in ["a", "b", "join"] {
            table.add_pending(id);
        }
        table.mark_running("a");
        table.mark_running("b");
        assert!(table.mark_waiting("join", ["a", "b"], WaitMode::Any));
        assert!(table.runnable_now(0).is_empty());

        // 任一依赖终结即满足 Any，即使另一个仍 Running。
        finish(&mut table, "a");
        assert_eq!(table.runnable_now(0), vec!["join"]);
        assert_eq!(table.get("b").unwrap().status, TaskStatus::Running);
    }

    #[test]
    fn empty_wait_releases_immediately_but_unknown_dependency_is_rejected() {
        let mut table = test_table();
        table.add_pending("empty");
        table.add_pending("unknown");
        assert!(table.mark_waiting("empty", Vec::<String>::new(), WaitMode::All));
        assert!(!table.mark_waiting("unknown", ["never-added"], WaitMode::All));
        assert!(table.get("unknown").is_some_and(|task| {
            task.status == TaskStatus::Pending && task.waiting_on.is_empty()
        }));

        let mut runnable = table.runnable_now(0);
        runnable.sort_unstable();
        assert_eq!(runnable, vec!["empty", "unknown"]);
    }

    #[test]
    fn commit_wait_rejects_self_and_explicit_cycles_without_mutation() {
        let mut table = test_table();
        table.add_pending("a");
        table.add_pending("b");

        assert_eq!(table.reserve_next(0).expect("claim a").id, "a");
        assert!(table.commit_wait("a", json!({"phase": "wait-a"}), ["b"], WaitMode::All));
        assert_eq!(table.reserve_next(0).expect("claim b").id, "b");
        let old_checkpoint = json!({"phase": "before-cycle", "attempt": 1});
        assert!(table.commit_checkpoint("b", old_checkpoint));
        {
            let b = table.get_mut("b").expect("b");
            b.restarts = 3;
            b.wake = Some(WakeReason::Tasks {
                ended: vec!["a".to_string()],
            });
        }
        let before_a = table.get("a").expect("a").clone();
        let before_b = table.get("b").expect("b").clone();
        let rejected_checkpoint = json!({"phase": "cycle", "attempt": 2});

        assert!(!table.commit_wait("b", rejected_checkpoint.clone(), ["b"], WaitMode::All));
        assert_eq!(table.get("a"), Some(&before_a));
        assert_eq!(table.get("b"), Some(&before_b));

        assert!(!table.commit_wait("b", rejected_checkpoint.clone(), ["a"], WaitMode::All));
        assert_eq!(table.get("a"), Some(&before_a));
        assert_eq!(table.get("b"), Some(&before_b));

        // abort-marked Waiting 不再沿普通 waiting_on 边等待，因此 a->b 的旧边
        // 不参与这次 DFS；这与 pi #waitCycle 的 abort 分支一致。
        table.get_mut("a").expect("a").abort_requested = true;
        assert!(table.commit_wait("b", rejected_checkpoint, ["a"], WaitMode::All));
        assert_eq!(table.get("b").expect("b").status, TaskStatus::Waiting);
    }

    #[test]
    fn commit_wait_rejects_owned_work_cycles_but_skips_background_subtrees() {
        let mut table = test_table();
        table.add_pending("a");
        table.add_pending_scoped("middle", Some("a"), false);
        table.add_pending_scoped("b", Some("middle"), false);
        table.add_pending("c");
        // 持久图可能由恢复得到“中间 owner 已终结、live 后代仍在”的形态；
        // owner DFS 必须穿过 middle，而不是只看直接孩子。
        table.get_mut("middle").expect("middle").status = TaskStatus::Terminal;

        assert!(table.mark_running("b"));
        assert!(table.commit_wait("b", json!({"phase": "b-waits-c"}), ["c"], WaitMode::All));
        assert!(table.mark_running("c"));
        let before_a = table.get("a").expect("a").clone();
        let before_b = table.get("b").expect("b").clone();
        let before_c = table.get("c").expect("c").clone();
        let checkpoint = json!({"phase": "c-waits-a"});

        // 新边 c -> a；a 的 ordinary owned work 中有 b，而 b 正等 c，形成回路。
        assert!(!table.commit_wait("c", checkpoint.clone(), ["a"], WaitMode::All));
        assert_eq!(table.get("a"), Some(&before_a));
        assert_eq!(table.get("b"), Some(&before_b));
        assert_eq!(table.get("c"), Some(&before_c));

        // b 成为后台任务后，a 的 owner walk 不回报也不进入 b；同一条 c -> a 可登记。
        table.get_mut("b").expect("b").background = true;
        assert!(table.commit_wait("c", checkpoint, ["a"], WaitMode::All));
        assert_eq!(table.get("c").expect("c").status, TaskStatus::Waiting);
        assert_eq!(table.get("c").expect("c").waiting_on, vec!["a"]);
    }

    #[test]
    fn abort_request_wakes_sleeping_task_before_deadline() {
        let mut table = test_table();
        table.add_pending("s");
        table.mark_sleeping("s", Some(10_000));
        let sleeping = table.wake(0);
        assert!(!sleeping.active);
        assert_eq!(sleeping.next_wake, Some(10_000));

        assert!(table.request_abort("s"));
        assert!(table.get("s").unwrap().abort_requested);
        // abort 后立即活跃，且不再按原截止时间安排下一次普通唤醒。
        let aborted = table.wake(0);
        assert!(aborted.active);
        assert_eq!(aborted.next_wake, None);

        let taken = table.reserve_next(0).expect("abort 任务应可认领");
        assert_eq!(taken.status, TaskStatus::Running);
        assert!(taken.abort_requested);
        assert_eq!(taken.wake, None, "abort 提前唤醒不是 deadline wake");
        // 重复请求幂等；终态与未知 id 不再接受 abort。
        assert!(table.request_abort("s"));
        assert!(finish(&mut table, "s"));
        assert!(!table.request_abort("s"));
        assert!(!table.request_abort("ghost"));
    }

    #[test]
    fn due_sleep_claim_records_time_without_marking_early_manual_wake() {
        let mut table = test_table();
        table.add_pending("due");
        table.mark_sleeping("due", Some(100));
        assert!(table.reserve_next(99).is_none());

        let taken = table.reserve_next(100).expect("到期任务应可认领");
        assert_eq!(taken.wake, Some(WakeReason::Time));
        assert_eq!(
            serde_json::to_value(taken.wake.as_ref().unwrap()).unwrap(),
            json!({"reason": "time"})
        );

        table.add_pending("early");
        table.mark_sleeping("early", Some(200));
        assert!(table.mark_running("early"));
        assert_eq!(
            table.get("early").unwrap().wake,
            None,
            "未到期的显式状态转换不能伪报 time wake"
        );
    }

    #[test]
    fn import_new_adds_waiting_only_with_loaded_direct_dependencies() {
        let mut table = test_table();
        table.add_pending("local");
        assert!(table.mark_running("local"));

        let duplicate = TaskRecord::pending_with_kind("local", "task");
        let mut sleeping = TaskRecord::pending_with_kind("new-sleep", "task");
        sleeping.status = TaskStatus::Sleeping;
        sleeping.until = Some(100);
        let mut running = TaskRecord::pending_with_kind("new-running", "task");
        running.status = TaskStatus::Running;
        let mut waiting = TaskRecord::pending_with_kind("new-wait", "task");
        waiting.status = TaskStatus::Waiting;
        waiting.waiting_on = vec!["new-pending".to_string()];
        let mut missing_wait = TaskRecord::pending_with_kind("missing-wait", "task");
        missing_wait.status = TaskStatus::Waiting;
        missing_wait.waiting_on = vec!["never-loaded".to_string()];
        let imported = table.import_new([
            duplicate,
            waiting,
            missing_wait,
            TaskRecord::pending_with_kind("new-pending", "task"),
            sleeping,
            running,
        ]);

        assert_eq!(imported, 3);
        assert_eq!(table.get("local").unwrap().status, TaskStatus::Running);
        assert!(table.get("new-pending").is_some());
        assert!(table.get("new-running").is_none());
        assert!(table.get("new-wait").is_some());
        assert!(table.get("missing-wait").is_none());
        let mut ready = table.runnable_now(100);
        ready.sort();
        assert_eq!(ready, vec!["new-pending", "new-sleep"]);
    }

    #[test]
    fn import_new_loads_owner_chain_but_not_unrelated_running_tasks() {
        let mut table = test_table();
        let owned = |id: &str, owner: Option<&str>| {
            let mut record = TaskRecord::pending_with_kind(id, "task");
            record.owner = owner.map(str::to_string);
            record
        };
        let mut root = owned("root", None);
        root.status = TaskStatus::Running;
        let mid = owned("mid", Some("root"));
        let child = owned("child", Some("mid"));
        let mut unrelated = owned("unrelated-running", None);
        unrelated.status = TaskStatus::Running;
        let missing = owned("missing-owner-child", Some("not-present"));

        let imported = table.import_new([child, mid, root, unrelated, missing]);

        assert_eq!(imported, 3);
        assert_eq!(table.get("root").unwrap().status, TaskStatus::Running);
        assert!(table.can_apply_completing("root"));
        assert_eq!(table.get("mid").unwrap().owner.as_deref(), Some("root"));
        assert_eq!(table.get("child").unwrap().owner.as_deref(), Some("mid"));
        assert!(table.get("unrelated-running").is_none());
        assert!(table.get("missing-owner-child").is_none());

        table.add_pending("real-running");
        assert!(table.mark_running("real-running"));
        assert!(
            !table.can_apply_completing("real-running"),
            "非 owner 链导入的 Running 可能有本地 invocation，不得被 discovery 覆盖"
        );

        assert!(table.request_abort("root"));
        assert!(table.get("mid").unwrap().abort_requested);
        assert!(table.get("child").unwrap().abort_requested);

        let mut late_root = owned("late-root", None);
        late_root.status = TaskStatus::Running;
        let late_child = owned("late-child", Some("late-root"));
        assert_eq!(table.import_new([late_child, late_root]), 2);
        assert_eq!(
            table.get("late-child").unwrap().owner.as_deref(),
            Some("late-root")
        );
    }

    #[test]
    fn abort_request_bypasses_live_dependency_wait() {
        let mut table = test_table();
        for id in ["dep", "join"] {
            table.add_pending(id);
        }
        table.mark_running("dep");
        table.mark_waiting("join", ["dep"], WaitMode::All);
        assert!(table.runnable_now(0).is_empty());

        assert!(table.request_abort("join"));
        assert_eq!(table.runnable_now(0), vec!["join"]);
        let taken = table.reserve_next(0).expect("abort 应绕过普通依赖");
        assert_eq!(taken.id, "join");
        assert!(taken.abort_requested);
        assert!(taken.waiting_on.is_empty());
        assert_eq!(table.get("dep").unwrap().status, TaskStatus::Running);
    }

    #[test]
    fn abort_mode_at_restart_limit_faults_even_for_self_ending_kind() {
        let mut table = test_table();
        table.register_task("builtin", 1);
        table.set_limits_restarts(|kind| kind == "builtin");
        table.add_pending("a");
        {
            let record = table.get_mut("a").unwrap();
            record.kind = "builtin".to_string();
            record.restarts = DEFAULT_RESTART_LIMIT;
        }
        table.request_abort("a");

        assert!(table.reserve_next(0).is_none());
        let ended = table.get("a").unwrap();
        assert_eq!(ended.status, TaskStatus::Terminal);
        assert_restart_limit(ended);
    }

    #[test]
    fn abort_cascades_to_foreground_descendants_but_not_through_background_owner() {
        let mut table = test_table();
        table.add_pending("root");
        table.add_pending_scoped("child", Some("root"), false);
        table.add_pending_scoped("grandchild", Some("child"), false);
        table.add_pending_scoped("background", Some("root"), true);
        table.add_pending_scoped("background-child", Some("background"), false);
        table.add_pending("other-root");

        table.mark_sleeping("child", Some(10_000));
        table.mark_running("other-root");
        table.add_pending("dep");
        table.mark_running("dep");
        table.mark_waiting("grandchild", ["dep"], WaitMode::All);
        assert!(!table.runnable_now(0).contains(&"child"));
        assert!(!table.runnable_now(0).contains(&"grandchild"));

        assert!(table.request_abort("root"));
        assert!(table.get("root").unwrap().abort_requested);
        assert!(table.get("child").unwrap().abort_requested);
        assert!(table.get("grandchild").unwrap().abort_requested);
        assert!(!table.get("background").unwrap().abort_requested);
        // 即使 background-child 自身是前台，也不能越过其后台 owner 被根取消。
        assert!(!table.get("background-child").unwrap().abort_requested);
        assert!(!table.get("other-root").unwrap().abort_requested);
        // abort 先落到没有后代的 grandchild；child 需等 grandchild 终结后才进入收尾。
        assert!(!table.runnable_now(0).contains(&"child"));
        assert!(table.runnable_now(0).contains(&"grandchild"));
        assert_eq!(table.get("child").unwrap().owner.as_deref(), Some("root"));
    }

    #[test]
    fn child_abort_does_not_reach_parent_or_sibling_and_late_child_inherits() {
        let mut table = test_table();
        table.add_pending("root");
        table.add_pending_scoped("child", Some("root"), false);
        table.add_pending_scoped("sibling", Some("root"), false);

        assert!(table.request_abort("child"));
        assert!(table.get("child").unwrap().abort_requested);
        assert!(!table.get("root").unwrap().abort_requested);
        assert!(!table.get("sibling").unwrap().abort_requested);

        // 取消后才创建的前台后代也要继承；兄弟分支新建任务不受影响。
        table.add_pending_scoped("late-grandchild", Some("child"), false);
        table.add_pending_scoped("late-nephew", Some("sibling"), false);
        assert!(table.get("late-grandchild").unwrap().abort_requested);
        assert!(!table.get("late-nephew").unwrap().abort_requested);
    }

    #[test]
    fn abort_runs_owner_cleanup_bottom_up_after_foreground_descendants_end() {
        let mut table = test_table();
        table.add_pending("root");
        table.add_pending_scoped("child", Some("root"), false);
        table.add_pending_scoped("grandchild", Some("child"), false);

        assert!(table.request_abort("root"));
        // 只有没有普通前台后代的 grandchild 可以先运行；root / child 继续等待。
        assert_eq!(table.runnable_now(0), vec!["grandchild"]);
        let taken = table.reserve_next(0).expect("最深层子任务应先认领");
        assert_eq!(taken.id, "grandchild");
        assert!(table.reserve_next(0).is_none());

        assert!(finish(&mut table, "grandchild"));
        assert_eq!(table.runnable_now(0), vec!["child"]);
        assert!(table.reserve_next(0).is_some());
        assert!(table.reserve_next(0).is_none());

        // child 终结后 root 才进入 abort 收尾。
        assert!(finish(&mut table, "child"));
        assert_eq!(table.runnable_now(0), vec!["root"]);
        let root = table.reserve_next(0).expect("root 应在后代清空后可认领");
        assert_eq!(root.id, "root");
        assert!(root.abort_requested);
    }

    #[test]
    fn owned_wait_skips_background_but_looks_through_terminal_intermediate_owner() {
        let mut table = test_table();
        table.add_pending("root");
        table.add_pending_scoped("background", Some("root"), true);
        table.add_pending_scoped("background-child", Some("background"), false);
        table.add_pending_scoped("closed-middle", Some("root"), false);
        table.add_pending_scoped("leaf", Some("closed-middle"), false);
        assert!(finish(&mut table, "closed-middle"));
        // 本用例专门构造“中间 owner 已 terminal、其下仍有已加载 live leaf”的持久图；
        // 正常 complete 会先让有 live 后代的 middle 留在 completing，因此这里显式置位。
        table.get_mut("closed-middle").unwrap().status = TaskStatus::Terminal;

        assert!(table.request_abort("root"));
        assert!(!table.get("background").unwrap().abort_requested);
        assert!(!table.get("background-child").unwrap().abort_requested);
        assert!(table.get("leaf").unwrap().abort_requested);
        // 已终结的中间 owner 不计数，但它下面的 live leaf 仍要阻挡 root；后台分支不阻挡。
        assert!(!table.runnable_now(0).contains(&"root"));

        assert!(finish(&mut table, "leaf"));
        assert!(table.runnable_now(0).contains(&"root"));
        assert_eq!(table.get("background").unwrap().status, TaskStatus::Pending);
        assert_eq!(
            table.get("background-child").unwrap().status,
            TaskStatus::Pending
        );
    }

    #[test]
    fn complete_holds_outcome_until_last_owned_child_ends() {
        let mut table = test_table();
        table.add_pending("root");
        table.add_pending_scoped("child", Some("root"), false);
        assert!(table.mark_running("root"));
        let outcome = TaskOutcome::Completed {
            result: json!({ "answer": 42 }),
        };

        assert!(table.complete("root", outcome.clone()));
        let completing = table.get("root").unwrap();
        assert_eq!(completing.status, TaskStatus::Completing);
        assert_eq!(completing.outcome, Some(outcome.clone()));
        assert!(!table.runnable_now(0).contains(&"root"));
        // outcome 已决定：不能重新运行、累加重启或被另一份回执覆盖。
        assert!(!table.mark_running("root"));
        assert!(!table.bump_restart("root"));
        assert!(!table.complete(
            "root",
            TaskOutcome::Aborted {
                reason: Some("duplicate".into()),
                result: None,
            }
        ));

        // root 退出候选后，child 仍可被认领并结束。
        let child = table.reserve_next(0).expect("child 应可认领");
        assert_eq!(child.id, "child");
        assert!(finish(&mut table, "child"));

        // child 的 terminal 释放 root；原 outcome 原样保留。
        let root = table.get("root").unwrap();
        assert_eq!(root.status, TaskStatus::Terminal);
        assert_eq!(root.outcome, Some(outcome));
        assert!(root.waiting_on.is_empty());
        assert_eq!(root.until, None);
        assert!(!table.request_abort("root"));
    }

    #[test]
    fn finalize_cascades_bottom_up_and_ignores_background_work() {
        let mut table = test_table();
        table.add_pending("root");
        table.add_pending_scoped("middle", Some("root"), false);
        table.add_pending_scoped("leaf", Some("middle"), false);
        table.add_pending_scoped("background", Some("root"), true);
        for id in ["root", "middle", "leaf"] {
            assert!(table.mark_running(id));
        }

        assert!(finish(&mut table, "root"));
        assert!(table.complete(
            "middle",
            TaskOutcome::Failed {
                error: TaskOutcomeError {
                    message: "expected failure".into(),
                    detail: None,
                },
                result: Some(json!("partial")),
            }
        ));
        assert_eq!(table.get("root").unwrap().status, TaskStatus::Completing);
        assert_eq!(table.get("middle").unwrap().status, TaskStatus::Completing);

        assert!(finish(&mut table, "leaf"));
        // leaf 终结后，middle 与 root 在后续扫描中依次释放；
        // background 仍 Pending，但按 pi 的边界不阻挡普通 owner 收尾。
        assert_eq!(table.get("middle").unwrap().status, TaskStatus::Terminal);
        assert!(matches!(
            table.get("middle").unwrap().outcome,
            Some(TaskOutcome::Failed { .. })
        ));
        assert_eq!(table.get("root").unwrap().status, TaskStatus::Terminal);
        assert_eq!(table.get("background").unwrap().status, TaskStatus::Pending);
    }

    #[test]
    fn finalize_ready_rechecks_loaded_completing_records() {
        let mut table = test_table();
        table.add_pending("root");
        table.add_pending_scoped("child", Some("root"), false);
        assert!(table.mark_running("root"));
        assert!(finish(&mut table, "root"));
        assert_eq!(table.get("root").unwrap().status, TaskStatus::Completing);

        // 模拟重开后已加载的后代 terminal 事实：本轮没有新的 complete 回执，
        // open/reconcile 仍可通过显式扫描释放遗留的 completing owner。
        table.get_mut("child").expect("child 应存在").status = TaskStatus::Terminal;
        let finalized = table.finalize_ready();
        assert_eq!(finalized, vec!["root"]);
        assert_eq!(table.get("root").unwrap().status, TaskStatus::Terminal);
        assert!(table.finalize_ready().is_empty());
    }

    #[test]
    fn registry_fit_blocks_missing_old_and_unmigrated_versions() {
        let mut table = TaskTable::new();
        table.add_pending_kind("restore", "report", None, false);
        table.get_mut("restore").unwrap().version = 7;

        let blocked = |table: &TaskTable| table.blocked_reason(table.get("restore").unwrap());
        assert_eq!(blocked(&table), Some(TaskBlockReason::MissingTask));
        assert!(table.runnable_now(0).is_empty());
        assert_eq!(table.reserve_next(0), None);
        assert!(!table.wake(0).active);

        assert_eq!(table.register_task("report", 6), None);
        assert_eq!(blocked(&table), Some(TaskBlockReason::TaskTooOld));
        assert!(table.runnable_now(0).is_empty());

        assert_eq!(table.register_task("report", 8), Some(6));
        assert_eq!(blocked(&table), Some(TaskBlockReason::MigrationUnavailable));
        assert!(table.runnable_now(0).is_empty());

        assert_eq!(table.register_task("report", 7), Some(8));
        assert_eq!(blocked(&table), None);
        assert!(table.wake(0).active);
        assert_eq!(table.runnable_now(0), vec!["restore"]);

        assert_eq!(table.unregister_task("report"), Some(7));
        assert_eq!(blocked(&table), Some(TaskBlockReason::MissingTask));
        assert!(table.runnable_now(0).is_empty());
        table.register_task("report", 7);
        assert_eq!(table.reserve_next(0).unwrap().id, "restore");
        table.add_pending_kind("new-task", "report", None, false);
        assert_eq!(table.get("new-task").unwrap().version, 7);
    }

    #[test]
    fn ordinary_abort_bypasses_missing_definition_for_cleanup() {
        let mut table = TaskTable::new();
        table.add_pending_kind("orphan", "removed", None, false);
        assert_eq!(
            table.blocked_reason(table.get("orphan").unwrap()),
            Some(TaskBlockReason::MissingTask)
        );

        assert!(table.request_abort("orphan"));
        assert_eq!(
            table.blocked_reason(table.get("orphan").unwrap()),
            None,
            "尚无 abortReason 的普通取消应进入 abort handler / orphan 收尾"
        );
        assert_eq!(table.runnable_now(0), vec!["orphan"]);
        let claimed = table.reserve_next(0).expect("abort 清理应可认领");
        assert_eq!(claimed.id, "orphan");
        assert!(claimed.abort_requested);
        assert_eq!(claimed.status, TaskStatus::Running);
    }

    #[test]
    fn fail_fast_aborts_peers_but_waits_for_every_dependency() {
        let mut table = test_table();
        table.add_pending("waiter");
        table.add_pending_scoped("failed", Some("waiter"), false);
        table.add_pending_scoped("peer", Some("waiter"), false);
        table.add_pending_scoped("grandchild", Some("failed"), false);
        assert!(table.mark_running("waiter"));
        assert!(table.mark_waiting("waiter", ["failed", "peer"], WaitMode::FailFast));

        assert!(table.complete(
            "failed",
            TaskOutcome::Failed {
                error: TaskOutcomeError {
                    message: "boom".to_string(),
                    detail: None,
                },
                result: None,
            }
        ));
        assert_eq!(table.get("failed").unwrap().status, TaskStatus::Completing);
        assert!(
            table.get("peer").unwrap().abort_requested,
            "失败结果进入 Completing 时就应取消其他 live 依赖"
        );
        assert!(!table.get("waiter").unwrap().abort_requested);
        assert!(
            !table.runnable_now(0).contains(&"waiter"),
            "FailFast 不是 Any：失败后仍须等 peer 离开 live"
        );

        assert!(finish(&mut table, "grandchild"));
        assert_eq!(table.get("failed").unwrap().status, TaskStatus::Terminal);
        assert!(
            !table.runnable_now(0).contains(&"waiter"),
            "peer 尚未收尾，waiter 不能提前放行"
        );
        let peer = table.reserve_next(0).expect("被取消的 peer 应可认领");
        assert_eq!(peer.id, "peer");
        assert!(finish(&mut table, "peer"));
        assert_eq!(table.runnable_now(0), vec!["waiter"]);
    }

    #[test]
    fn completed_dependency_does_not_trigger_fail_fast_cancellation() {
        let mut table = test_table();
        table.add_pending("waiter");
        table.add_pending_scoped("a", Some("waiter"), false);
        table.add_pending_scoped("b", Some("waiter"), false);
        assert!(table.mark_running("waiter"));
        assert!(table.mark_waiting("waiter", ["a", "b"], WaitMode::FailFast));

        assert!(finish(&mut table, "a"));
        assert!(!table.get("b").unwrap().abort_requested);
        assert!(!table.runnable_now(0).contains(&"waiter"));
        assert!(finish(&mut table, "b"));
        assert_eq!(table.runnable_now(0), vec!["waiter"]);
    }

    #[test]
    fn fail_fast_only_accepts_existing_owned_dependencies() {
        let mut table = test_table();
        table.add_pending("waiter");
        table.add_pending("foreign");
        assert!(table.mark_running("waiter"));

        assert!(!table.mark_waiting("waiter", ["foreign"], WaitMode::FailFast));
        assert_eq!(table.get("waiter").unwrap().status, TaskStatus::Running);
        assert!(table.get("waiter").unwrap().waiting_on.is_empty());
        assert!(!table.mark_waiting("waiter", ["missing"], WaitMode::FailFast));

        table.add_pending_scoped("owned", Some("waiter"), false);
        assert!(table.mark_waiting("waiter", ["owned"], WaitMode::FailFast));
        assert_eq!(
            table.get("waiter").unwrap().waiting_on,
            vec!["owned".to_string()]
        );
    }

    #[test]
    fn restart_abort_waits_for_definition_until_ordinary_abort_upgrades_it() {
        let mut table = test_table();
        table.add_pending_kind("restore", "removed", None, false);
        table.unregister_task("removed");
        assert!(table.mark_restart_abort("restore"));
        assert_eq!(
            table.get("restore").unwrap().abort_reason,
            Some(AbortReason::Restart)
        );
        assert_eq!(
            table.blocked_reason(table.get("restore").unwrap()),
            Some(TaskBlockReason::MissingTask),
            "restart abort 不能像普通 abort 一样绕过定义"
        );
        assert!(table.runnable_now(0).is_empty());
        assert!(!table.wake(0).active);

        assert!(table.request_abort("restore"));
        assert_eq!(table.get("restore").unwrap().abort_reason, None);
        assert_eq!(table.blocked_reason(table.get("restore").unwrap()), None);
        assert_eq!(table.runnable_now(0), vec!["restore"]);
    }

    #[test]
    fn abort_reason_cascades_and_never_downgrades_ordinary_marks() {
        let mut table = test_table();
        table.add_pending("root");
        table.add_pending_scoped("child", Some("root"), false);
        table.add_pending_scoped("grandchild", Some("child"), false);

        assert!(table.mark_restart_abort("root"));
        for id in ["root", "child", "grandchild"] {
            let record = table.get(id).unwrap();
            assert!(record.abort_requested);
            assert_eq!(record.abort_reason, Some(AbortReason::Restart));
        }

        assert!(table.request_abort("child"));
        assert_eq!(table.get("child").unwrap().abort_reason, None);
        assert_eq!(table.get("grandchild").unwrap().abort_reason, None);
        assert!(table.mark_restart_abort("root"));
        assert_eq!(
            table.get("child").unwrap().abort_reason,
            None,
            "restart 不得把已有普通 abort 降级"
        );
        assert_eq!(table.get("grandchild").unwrap().abort_reason, None);

        table.add_pending_scoped("late", Some("root"), false);
        assert_eq!(
            table.get("late").unwrap().abort_reason,
            Some(AbortReason::Restart),
            "晚建后代应继承 restart 原因"
        );
        assert!(table.request_abort("root"));
        for id in ["root", "child", "grandchild", "late"] {
            assert_eq!(table.get(id).unwrap().abort_reason, None);
        }
    }

    #[test]
    fn changed_checkpoint_resets_restarts_and_reaches_the_next_reservation() {
        let mut table = test_table();
        table.set_restart_limit(2);
        table.add_pending("task");
        assert!(table.reserve_next(0).is_some());
        table.get_mut("task").unwrap().restarts = 2;
        table.get_mut("task").unwrap().wake = Some(WakeReason::Tasks {
            ended: vec!["dep".to_string()],
        });

        let checkpoint = json!({"phase": "request", "attempt": 1});
        assert!(table.commit_checkpoint("task", checkpoint.clone()));
        assert_eq!(table.get("task").unwrap().restarts, 0);
        assert_eq!(table.get("task").unwrap().wake, None);
        assert_eq!(
            table.get("task").unwrap().checkpoint,
            Some(checkpoint.clone())
        );

        assert!(table.bump_restart("task"));
        assert_eq!(table.get("task").unwrap().checkpoint, Some(checkpoint));
        let claimed = table.reserve_next(0).expect("进展后不应再被上限终结");
        assert_eq!(claimed.restarts, 1);
        assert_eq!(
            claimed.checkpoint,
            Some(json!({"phase": "request", "attempt": 1}))
        );
    }

    #[test]
    fn same_or_invalid_checkpoint_keeps_restarts_and_outcome_clears_progress() {
        let mut table = test_table();
        table.add_pending("task");
        let checkpoint = json!({"phase": "prepare", "attempt": 0});
        assert!(
            !table.commit_checkpoint("task", checkpoint.clone()),
            "Pending 不是执行中的 phase commit"
        );
        assert!(table.mark_running("task"));
        assert!(table.commit_checkpoint("task", checkpoint.clone()));
        table.get_mut("task").unwrap().restarts = 2;
        table.get_mut("task").unwrap().wake = Some(WakeReason::Tasks {
            ended: vec!["dep".to_string()],
        });

        assert!(table.commit_checkpoint("task", checkpoint.clone()));
        assert_eq!(
            table.get("task").unwrap().restarts,
            2,
            "重复提交同一检查点不算新进展"
        );
        assert!(table.get("task").unwrap().wake.is_some());
        assert!(!table.commit_checkpoint("task", json!({"attempt": 1})));
        assert!(!table.commit_checkpoint("task", json!({"phase": 1})));
        assert_eq!(
            table.get("task").unwrap().checkpoint,
            Some(checkpoint.clone())
        );

        assert!(table.mark_sleeping("task", Some(100)));
        assert_eq!(
            table.get("task").unwrap().checkpoint,
            Some(checkpoint.clone())
        );
        assert_eq!(
            table.get("task").unwrap().restarts,
            0,
            "Running -> Sleeping 即使 checkpoint 相同也属于状态进展"
        );
        assert!(table.mark_running("task"));
        table.get_mut("task").unwrap().restarts = 2;
        assert!(table.mark_waiting("task", Vec::<String>::new(), WaitMode::All));
        assert_eq!(table.get("task").unwrap().checkpoint, Some(checkpoint));
        assert_eq!(table.get("task").unwrap().restarts, 0);
        assert!(finish(&mut table, "task"));
        assert_eq!(table.get("task").unwrap().status, TaskStatus::Terminal);
        assert_eq!(table.get("task").unwrap().checkpoint, None);
        assert!(!table.commit_checkpoint("task", json!({"phase": "request"})));
    }
}
