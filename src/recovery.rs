//! 模型请求的错误恢复策略（模型调用层的一部分）。
//!
//! 对应 DSH 的独立包 `dsh-llm-retry`，以及 pi 落在 `pi-ai` 各厂商适配里的重试：
//! agent 循环不内置退避算法，只在请求失败时按本层给出的动作（等待后重发 / 放弃）
//! 机械执行。默认 [`BoundedRetry`] 是有界瞬时错误重试；以后可替换成插件或模型
//! 决策（DSH 的 `agent/request-error` 恢复链），循环无需改动。
//!
//! 厂商协议适配、流式、鉴权是同一模型层的接入部分，不改变这里与循环的边界。

use std::time::Duration;

use crate::ledger::{Event, Ledger};
use crate::ports::{CancelToken, Model, Sleeper};
use crate::types::{AssistantReply, ErrorCode, ModelError, ModelRequest};

/// 有界重试参数，默认参考 DSH normal：最多 5 次重试、退避 500ms–10s。
/// `jitter_ratio` 是 DSH 比例抖动幅度：实际间隔落在指数值的
/// `[1-r, 1+r]` 倍内（最后再由 `max_delay_ms` 封顶）。
/// DSH 该值由各 provider 策略下发；这里的 0.5 是本内核默认可配值。
#[derive(Debug, Clone, Copy)]
pub struct RetryConfig {
    pub max_retries: u32,
    pub base_delay_ms: u64,
    pub max_delay_ms: u64,
    pub jitter_ratio: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 5,
            base_delay_ms: 500,
            max_delay_ms: 10_000,
            jitter_ratio: 0.5,
        }
    }
}

/// 一次请求失败后，恢复策略给出的动作。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryAction {
    /// 等待 `delay_ms` 后进行第 `attempt` 次重试（attempt 从 1 开始）。
    Retry { attempt: u32, delay_ms: u64 },
    /// 不再重试，把原错误交回循环结束本轮。
    GiveUp,
}

/// 请求错误恢复决策口。循环只依赖它的决定，不关心退避与抖动怎么算。
pub trait RecoveryPolicy {
    /// `retries_done` 为此前已经完成的重试次数（首次请求失败时为 0）。
    fn recover(&mut self, error: &ModelError, retries_done: u32) -> RecoveryAction;
}

/// DSH normal 式有界重试：只重试可重试的瞬时错误，指数退避叠加比例抖动，
/// 服务端 `Retry-After` 优先；等待可被取消。
///
/// 这里只决定“本次运行内要不要再试、等多久”。超过内联上限的长等待、
/// 跨重启退避与到点唤醒属于持久化运行时 / 调度层（问题 004、005），
/// 本策略不占线程长睡、不持有持久定时器。
pub struct BoundedRetry {
    cfg: RetryConfig,
    rng: Jitter,
}

impl BoundedRetry {
    pub fn new(cfg: RetryConfig) -> Self {
        Self {
            cfg,
            rng: Jitter::from_clock(),
        }
    }
}

impl Default for BoundedRetry {
    fn default() -> Self {
        Self::new(RetryConfig::default())
    }
}

impl RecoveryPolicy for BoundedRetry {
    fn recover(&mut self, error: &ModelError, retries_done: u32) -> RecoveryAction {
        if error.code == ErrorCode::Aborted
            || !error.code.retryable()
            || retries_done >= self.cfg.max_retries
        {
            return RecoveryAction::GiveUp;
        }

        let attempt = retries_done + 1;

        // 对齐 DSH：正的 Retry-After 不抖动，未超上限原样采用；超过上限不在
        // 重试层长等，交还错误下游 / 运行时（延迟重排与唤醒归 004、005）。
        // 未给 Retry-After（或给了 0）时，用指数值乘比例抖动，再封顶。
        let delay_ms = match error.retry_after_ms.filter(|wait| *wait > 0) {
            Some(wait) if wait <= self.cfg.max_delay_ms => wait,
            Some(_) => return RecoveryAction::GiveUp,
            None => {
                let exponential =
                    backoff_cap_ms(attempt, self.cfg.base_delay_ms, self.cfg.max_delay_ms) as f64;
                let factor =
                    1.0 - self.cfg.jitter_ratio + 2.0 * self.cfg.jitter_ratio * self.rng.unit();
                (exponential * factor).min(self.cfg.max_delay_ms as f64) as u64
            }
        };

        RecoveryAction::Retry { attempt, delay_ms }
    }
}

/// 按恢复策略跑完一次模型调用（含重试）。
///
/// 每次等待前先把 `RetryScheduled` 落账，崩溃后不留内存里的孤儿等待；
/// 等待期间被取消则返回 [`ErrorCode::Aborted`]。同一轮重试不重复写用户消息。
pub fn complete_with_retry(
    model: &dyn Model,
    request: &ModelRequest,
    policy: &mut dyn RecoveryPolicy,
    ledger: &mut Ledger,
    sleeper: &dyn Sleeper,
    cancel: &CancelToken,
) -> Result<AssistantReply, ModelError> {
    let mut retries_done = 0u32;

    loop {
        if cancel.is_cancelled() {
            return Err(ModelError::new(ErrorCode::Aborted, "调用前已取消"));
        }

        match model.complete(request) {
            Ok(reply) => return Ok(reply),
            Err(error) => match policy.recover(&error, retries_done) {
                RecoveryAction::GiveUp => return Err(error),
                RecoveryAction::Retry { attempt, delay_ms } => {
                    retries_done = attempt;
                    ledger.append(Event::RetryScheduled {
                        attempt,
                        delay_ms,
                        code: error.code,
                    });
                    if !sleeper.sleep(Duration::from_millis(delay_ms), cancel) {
                        return Err(ModelError::new(ErrorCode::Aborted, "重试等待被取消"));
                    }
                }
            },
        }
    }
}

/// 第 `attempt` 次重试的指数退避上界：base * 2^(n-1)，封顶到 max。
fn backoff_cap_ms(attempt: u32, base_ms: u64, max_ms: u64) -> u64 {
    let shift = attempt.saturating_sub(1).min(10);
    base_ms.saturating_mul(1u64 << shift).min(max_ms)
}

/// 零依赖 xorshift64 伪随机源，只用于退避抖动，不用于安全场景。
struct Jitter(u64);

impl Jitter {
    fn from_clock() -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9e37_79b9_7f4a_7c15);
        Self(nanos | 1)
    }

    /// 返回 `[0, 1)` 内的伪随机浮点值，仅用于退避抖动。
    fn unit(&mut self) -> f64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        // 取高 53 位映射到 [0,1)，足够抖动使用。
        (x >> 11) as f64 / (1u64 << 53) as f64
    }
}
