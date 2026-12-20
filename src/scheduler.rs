//! 005 持久调度内核的最小骨架（对齐 pi durable scheduler 的时钟与睡眠到期判定）。
//!
//! 本模块只放与具体循环、模型、前端解耦的调度基础件：可注入时钟与“睡眠任务是否
//! 到期”的纯函数。任务记录表、重启计数、中止标记、到期排空唤醒与持久化留待后续
//! 相位，当前不接 [`crate::agent`]、不写账本、不依赖真实模型。
//!
//! 出处：pi `packages/durable/src/harness/scheduler.ts`——`wake()` 经 `#now()` 取当前
//! 毫秒、`#runsNow(now)` / `#asleep(record, now)` 判定睡眠是否到期；`sleeping` 集合只
//! 持有睡眠任务；任务 `until` 缺省表示只等信号、不按时间到期（`#asleep` 分支注释，
//! HEAD `ce06562`）。任务记录的 `restarts`、`state.status`（running/waiting/sleeping/
//! terminal）、checkpoint 见 `packages/durable/src/types.ts`。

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
}
