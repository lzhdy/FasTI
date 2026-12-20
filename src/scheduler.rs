//! 005 持久调度内核的最小骨架（对齐 pi durable scheduler 的时钟、睡眠到期判定与内存任务表）。
//!
//! 本模块只放与具体循环、模型、前端解耦的调度基础件：可注入时钟、“睡眠任务是否到期”
//! 的纯函数，以及纯内存任务表与睡眠专用索引。重启计数、checkpoint（phase/attempt）、
//! 中止标记、到期排空唤醒执行与持久化留待后续相位，当前不接 [`crate::agent`]、不写账本、
//! 不依赖真实模型。
//!
//! 出处：pi `packages/durable/src/harness/scheduler.ts`——`wake()` 经 `#now()` 取当前
//! 毫秒、`#runsNow(now)` / `#asleep(record, now)` 判定睡眠是否到期；`#sleeping` 集合只
//! 持有睡眠任务 id（到期扫描不遍历全表）；任务 `until` 缺省表示只等信号、不按时间到期
//! （`#asleep` 分支注释，HEAD `ce06562`）。任务状态 `pending/running/waiting/sleeping/
//! terminal`、`restarts`、checkpoint 见 `packages/durable/src/types.ts`。

use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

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

/// 任务所处的调度阶段（对齐 pi `TaskState.status`：pending/running/waiting/sleeping，
/// terminal 为本仓终态汇总）。此处只描述记录在内存表中的调度阶段，不绑定 Agent 运行状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStatus {
    /// 已入表、等待被调度（pi pending）。
    Pending,
    /// 正在执行中（pi running）。
    Running,
    /// 等待其它任务 / 信号（pi waiting），不按时间到期。
    Waiting,
    /// 睡眠到 `until` 或只等信号（pi sleeping）。
    Sleeping,
    /// 已终结，不再参与排空。
    Terminal,
}

/// 内存调度任务记录。只保留当前被表与到期索引使用的字段；`restarts`、checkpoint
/// （phase/attempt）、abortReason 随重启计数与中止标记在后续相位补入。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRecord {
    pub id: String,
    pub status: TaskStatus,
    /// 仅 [`TaskStatus::Sleeping`] 有意义；`None` 表示只等信号、不按时间到期。
    pub until: Option<u64>,
}

impl TaskRecord {
    pub fn pending(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            status: TaskStatus::Pending,
            until: None,
        }
    }
}

/// 内存任务表：镜像非终结任务，并为睡眠任务维护专用索引（对齐 pi `#live` + `#sleeping`），
/// 到期排空只遍历睡眠索引，不扫全表。当前纯内存，不接账本与 Agent。
#[derive(Debug, Default)]
pub struct TaskTable {
    tasks: HashMap<String, TaskRecord>,
    sleeping: HashSet<String>,
}

impl TaskTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// 入表一个 Pending 任务；已存在则保持既有状态（幂等，不覆盖）。
    pub fn add_pending(&mut self, id: impl Into<String>) {
        let id = id.into();
        if !self.tasks.contains_key(&id) {
            self.tasks.insert(id.clone(), TaskRecord::pending(id));
        }
    }

    pub fn get(&self, id: &str) -> Option<&TaskRecord> {
        self.tasks.get(id)
    }

    /// 标记任务为 Sleeping 并登记到睡眠索引。`until` 为 `None` 只等信号。
    /// 未知 id 返回 `false`，不静默新建记录。
    pub fn mark_sleeping(&mut self, id: &str, until: Option<u64>) -> bool {
        let Some(record) = self.tasks.get_mut(id) else {
            return false;
        };
        record.status = TaskStatus::Sleeping;
        record.until = until;
        self.sleeping.insert(id.to_string());
        true
    }

    /// 把任务移出睡眠索引并置为给定非睡眠状态；`until` 一并清空。返回是否存在该任务。
    fn leave_sleeping(&mut self, id: &str, status: TaskStatus) -> bool {
        let Some(record) = self.tasks.get_mut(id) else {
            return false;
        };
        record.status = status;
        record.until = None;
        self.sleeping.remove(id);
        true
    }

    pub fn mark_running(&mut self, id: &str) -> bool {
        self.leave_sleeping(id, TaskStatus::Running)
    }

    pub fn mark_waiting(&mut self, id: &str) -> bool {
        self.leave_sleeping(id, TaskStatus::Waiting)
    }

    pub fn mark_terminal(&mut self, id: &str) -> bool {
        self.leave_sleeping(id, TaskStatus::Terminal)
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
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let mut table = TaskTable::new();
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
    fn mark_sleeping_registers_index_and_due_sleeping_filters_by_until() {
        let mut table = TaskTable::new();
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
        let mut table = TaskTable::new();
        table.add_pending("a");
        table.add_pending("b");
        table.mark_sleeping("a", Some(1_000));
        table.mark_sleeping("b", Some(1_000));
        // a 被接管执行，退出睡眠索引。
        assert!(table.mark_running("a"));
        assert_eq!(table.due_sleeping(2_000), vec!["b"]);
        // 未知 id 的各状态转移返回 false。
        assert!(!table.mark_running("ghost"));
        assert!(!table.mark_waiting("ghost"));
        assert!(!table.mark_terminal("ghost"));
        // b 终结后也退出索引。
        assert!(table.mark_terminal("b"));
        assert!(table.due_sleeping(2_000).is_empty());
        assert_eq!(table.get("b").unwrap().status, TaskStatus::Terminal);
    }
}
