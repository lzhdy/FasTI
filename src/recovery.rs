//! 模型请求的错误恢复策略（模型调用层的一部分）。
//!
//! 对应 DSH 的独立包 `dsh-llm-retry`，以及 pi 落在 `pi-ai` 各厂商适配里的重试：
//! agent 循环不内置退避算法，只在请求失败时按本层给出的动作（等待后重发 / 放弃）
//! 机械执行。默认 [`BoundedRetry`] 是有界瞬时错误重试；以后可替换成插件或模型
//! 决策（DSH 的 `agent/request-error` 恢复链），循环无需改动。
//!
//! 厂商协议适配、流式、鉴权是同一模型层的接入部分，不改变这里与循环的边界。

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures_util::StreamExt;

use crate::assembler::Assembler;
use crate::contracts::{
    AssistantReply, ErrorCode, ErrorTerm, ModelAttemptEnd, ModelError, ModelEvent, ModelRequest,
    Stop, Usage,
};
use crate::ledger::{Event, Ledger};
use crate::ports::{CancelToken, LoopEvent, LoopRecorder, LoopSink, Model, Sleeper, StreamSink};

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
            || !error.should_retry()
            || retries_done >= self.cfg.max_retries
        {
            return RecoveryAction::GiveUp;
        }

        let attempt = retries_done + 1;

        // 对齐 pi：服务端显式给出的 Retry-After（含 0）不抖动，未超上限原样采用；
        // 超过上限不在重试层长等，交还错误下游 / 运行时（延迟重排与唤醒归 004、005）。
        // 只有未给 Retry-After 时，才用指数值乘比例抖动，再封顶。
        let delay_ms = match error.retry_after_ms {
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

/// 一次成功模型流的聚合结果与用量。用量不进入正式 Assistant 账本事件，
/// 但恢复层需要它判断 length 是否值得做一次压缩重试。
pub struct ModelCompletion {
    pub reply: AssistantReply,
    pub usage: Option<Usage>,
}

/// 发起并消费一次模型流；成功返回聚合后的完整回复。
///
/// 每收到一个事件就外发给 `sink` 并喂给聚合器；块间检查取消，取消时返回已聚合的
/// 半截回复（[`crate::contracts::Stop::Aborted`]）而不是错误。
///
/// `output_started` 在收到 `Start` 或任何内容事件后置真。出字 / 出工具分片之后的
/// 失败不能安全重发（内容可能已外发、参数可能已拼一半），因此直接把错误上交；
/// 只有建立阶段（`stream()` 同步错误，或 `Start` 之前的错误事件）的可重试错误
/// 才进入退避重试。
/// 参数由调用方显式传入，避免把模型、账本和两类出口藏进全局状态；仅多一个上下文
/// 窗口配置，故与 `complete_with_retry` 一样局部允许参数数量检查。
#[allow(clippy::too_many_arguments)]
async fn consume_once(
    model: &dyn Model,
    request: &ModelRequest,
    context_window: Option<u64>,
    cancel: &CancelToken,
    sink: &mut dyn StreamSink,
    loop_sink: &mut dyn LoopSink,
    turn: u64,
    step: u64,
) -> (Result<ModelCompletion, ModelError>, bool) {
    // 同步配置 / 建连前错误：尚未开始出流，可按策略重试。
    let mut stream = match model.stream(request, cancel) {
        Ok(stream) => stream,
        Err(error) => return (Err(error), false),
    };

    let mut assembler = Assembler::default();
    let mut output_started = false;
    let mut failure: Option<ModelError> = None;

    while let Some(event) = stream.next().await {
        // 错误终态：先外发，再区分中止与普通失败。
        if let ModelEvent::Error { term, error } = event {
            sink.on_event(&ModelEvent::Error {
                term,
                error: error.clone(),
            });
            if cancel.is_cancelled() || term == ErrorTerm::Aborted {
                return (
                    Ok(ModelCompletion {
                        reply: assembler.aborted(),
                        usage: None,
                    }),
                    output_started,
                );
            }
            failure = Some(error);
            break;
        }

        let is_done = matches!(event, ModelEvent::Done { .. });
        output_started = true;
        match &event {
            ModelEvent::TextDelta { index, delta } => {
                loop_sink.on_loop_event(&LoopEvent::ModelTextDelta {
                    turn,
                    step,
                    index: *index,
                    delta: delta.clone(),
                });
            }
            ModelEvent::ThinkingDelta { index, delta } => {
                loop_sink.on_loop_event(&LoopEvent::ModelThinkingDelta {
                    turn,
                    step,
                    index: *index,
                    delta: delta.clone(),
                });
            }
            ModelEvent::ToolCallStart { index, id, name } => {
                loop_sink.on_loop_event(&LoopEvent::ModelToolCallStart {
                    turn,
                    step,
                    index: *index,
                    call_id: id.clone(),
                    name: name.clone(),
                });
            }
            ModelEvent::ToolCallDelta {
                index,
                arguments_delta,
            } => {
                loop_sink.on_loop_event(&LoopEvent::ModelToolCallArgumentsDelta {
                    turn,
                    step,
                    index: *index,
                    arguments_delta: arguments_delta.clone(),
                });
            }
            ModelEvent::ToolCallEnd { index, call } => {
                loop_sink.on_loop_event(&LoopEvent::ModelToolCallEnd {
                    turn,
                    step,
                    index: *index,
                    call: call.clone(),
                });
            }
            _ => {}
        }
        sink.on_event(&event);
        assembler.push(event);

        if is_done {
            break;
        }
        if cancel.is_cancelled() {
            return (
                Ok(ModelCompletion {
                    reply: assembler.aborted(),
                    usage: None,
                }),
                output_started,
            );
        }
    }

    // 流被取消但没有错误事件：半截内容仍要保留。
    if cancel.is_cancelled() {
        return (
            Ok(ModelCompletion {
                reply: assembler.aborted(),
                usage: None,
            }),
            output_started,
        );
    }

    let result = match failure {
        Some(error) => Err(error),
        None => {
            let usage = assembler.usage().cloned();
            match assembler.finish() {
                Ok(reply) => {
                    if is_usage_context_overflow(&reply, usage.as_ref(), context_window) {
                        Err(ModelError::new(
                            ErrorCode::ContextTooLong,
                            "模型返回成功，但 token 用量表明上下文已耗尽或输入被截断",
                        ))
                    } else {
                        Ok(ModelCompletion { reply, usage })
                    }
                }
                Err(error) => Err(error),
            }
        }
    };
    (result, output_started)
}

/// 参考 pi `isContextOverflow` 的静默用量判定，并按 FasTI 的净输入口径补回缓存写：
/// - 正常结束时，`input + cacheRead + cacheWrite` 必须严格大于窗口；
/// - `length` 且输出为 0 时，输入达到窗口 99% 即视为 provider 截断输入后没有输出空间。
///
/// pi 只加 `cacheRead`；FasTI 的 Responses 适配同时从 `input_tokens` 扣除
/// `cache_write_tokens`，因此这里也必须加回，否则会漏判缓存写占比较高的请求。
/// 用 u128 计算百分比，避免极大 token 数相乘溢出；缺少 usage / 窗口时不猜测。
fn is_usage_context_overflow(
    reply: &AssistantReply,
    usage: Option<&Usage>,
    context_window: Option<u64>,
) -> bool {
    let Some(window) = context_window.filter(|limit| *limit > 0) else {
        return false;
    };
    let Some(usage) = usage else {
        return false;
    };
    let input = u128::from(usage.input_tokens)
        + u128::from(usage.cache_read_tokens.unwrap_or(0))
        + u128::from(usage.cache_write_tokens.unwrap_or(0));
    let window = u128::from(window);

    match reply.stop {
        Stop::Completed => input > window,
        Stop::MaxTokens if usage.output_tokens == 0 => input * 100 >= window * 99,
        _ => false,
    }
}

/// pi `isRecoverableLength`：只有 length 确实早于期望输出上限结束，才值得做一次
/// 压缩后重试。缺少期望上限或 usage 时不猜测，避免把正常 provider 默认上限误判为异常。
pub(crate) fn is_recoverable_length(
    reply: &AssistantReply,
    usage: Option<&Usage>,
    desired_max_output: Option<u64>,
) -> bool {
    let Some(limit) = desired_max_output.filter(|limit| *limit > 0) else {
        return false;
    };
    reply.stop == Stop::MaxTokens && usage.is_some_and(|usage| usage.output_tokens < limit)
}

/// 在独立可写账本上按恢复策略完成一次模型流式调用（含建立阶段重试）。
/// 事务会话由 Agent 驱动，直接向其只读缓存写入重试计划会失败。
///
/// 每次等待前先把 `RetryScheduled` 落账，崩溃后不留内存里的孤儿等待；
/// 等待期间被取消则返回 [`ErrorCode::Aborted`]。同一轮重试不重复写用户消息。
///
/// 参数虽多，但都是循环显式注入的并列端口 / 事实源（模型、策略、账本、等待口、
/// 两类事件出口、取消信号）；在此处收口比再包一层参数结构更直白，故局部允许。
#[allow(clippy::too_many_arguments)]
pub async fn complete_with_retry(
    model: &dyn Model,
    request: &ModelRequest,
    context_window: Option<u64>,
    turn: u64,
    step: u64,
    policy: &mut dyn RecoveryPolicy,
    ledger: &mut Ledger,
    sleeper: &dyn Sleeper,
    sink: &mut dyn StreamSink,
    loop_sink: &mut dyn LoopSink,
    cancel: &CancelToken,
) -> Result<ModelCompletion, ModelError> {
    let recorder = LoopRecorder::standalone(ledger, loop_sink);
    complete_with_recorder(
        model,
        request,
        context_window,
        turn,
        step,
        policy,
        recorder,
        sleeper,
        sink,
        cancel,
    )
    .await
    .map_err(|error| match error {
        CompletionError::Model(error) => error,
        // 保持独立 Ledger 调用者原有的公开返回类型及错误信息。
        CompletionError::Storage(error) => ModelError::new(
            ErrorCode::Server,
            format!("重试计划未能写入账本（{:?}），停止模型重试", error.kind()),
        ),
    })
}

/// 账本出错必须沿 Agent 的存储错误路径退出，不能继续结算或写入轮次结束事件。
pub(crate) enum CompletionError {
    Model(ModelError),
    Storage(std::io::Error),
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn complete_with_recorder(
    model: &dyn Model,
    request: &ModelRequest,
    context_window: Option<u64>,
    turn: u64,
    step: u64,
    policy: &mut dyn RecoveryPolicy,
    mut recorder: LoopRecorder<'_>,
    sleeper: &dyn Sleeper,
    sink: &mut dyn StreamSink,
    cancel: &CancelToken,
) -> Result<ModelCompletion, CompletionError> {
    let mut retries_done = 0u32;
    static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);
    let request_id = NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed);

    loop {
        if cancel.is_cancelled() {
            return Err(CompletionError::Model(ModelError::new(
                ErrorCode::Aborted,
                "调用前已取消",
            )));
        }

        let attempt_no = retries_done.saturating_add(1);
        let started = Instant::now();
        recorder.sink.on_model_attempt_started(
            turn,
            step,
            request_id,
            attempt_no,
            model.model_id(),
        );
        let (attempt, output_started) = consume_once(
            model,
            request,
            context_window,
            cancel,
            sink,
            recorder.sink,
            turn,
            step,
        )
        .await;
        let end = match &attempt {
            Ok(completion) => ModelAttemptEnd {
                duration_ms: started.elapsed().as_millis() as u64,
                output_started,
                stop: Some(completion.reply.stop.clone()),
                usage: completion.usage.clone(),
                error: None,
            },
            Err(error) => ModelAttemptEnd {
                duration_ms: started.elapsed().as_millis() as u64,
                output_started,
                stop: None,
                usage: None,
                error: Some(error.clone()),
            },
        };
        recorder.sink.on_model_attempt_ended(
            turn,
            step,
            request_id,
            attempt_no,
            &end,
        );

        match attempt {
            Ok(completion) => return Ok(completion),
            // 已开始出流后的错误不自动重发，避免重复文本 / 残缺工具调用。
            Err(error) if output_started => return Err(CompletionError::Model(error)),
            Err(error) => match policy.recover(&error, retries_done) {
                RecoveryAction::GiveUp => return Err(CompletionError::Model(error)),
                RecoveryAction::Retry { attempt, delay_ms } => {
                    recorder
                        .record_batch(vec![Event::RetryScheduled {
                            attempt,
                            delay_ms,
                            code: error.code,
                        }])
                        .map_err(CompletionError::Storage)?;
                    retries_done = attempt;
                    if !sleeper.sleep(Duration::from_millis(delay_ms), cancel).await {
                        return Err(CompletionError::Model(ModelError::new(
                            ErrorCode::Aborted,
                            "重试等待被取消",
                        )));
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

#[cfg(test)]
mod tests {
    use super::*;

    fn reply(stop: Stop) -> AssistantReply {
        AssistantReply {
            text: None,
            calls: Vec::new(),
            stop,
            reasoning: Vec::new(),
        }
    }

    fn usage(input: u64, output: u64, cache_read: Option<u64>) -> Usage {
        Usage {
            input_tokens: input,
            output_tokens: output,
            reasoning_tokens: None,
            cache_read_tokens: cache_read,
            cache_write_tokens: None,
        }
    }

    #[test]
    fn explicit_zero_retry_after_requests_immediate_retry() {
        let mut policy = BoundedRetry::new(RetryConfig {
            base_delay_ms: 500,
            jitter_ratio: 0.0,
            ..RetryConfig::default()
        });
        let error = ModelError::new(ErrorCode::RateLimit, "slow down").with_retry_after(0);
        assert_eq!(
            policy.recover(&error, 0),
            RecoveryAction::Retry {
                attempt: 1,
                delay_ms: 0,
            }
        );
    }

    #[test]
    fn non_retryable_hard_class_gives_up() {
        let mut policy = BoundedRetry::default();
        let error = ModelError::new(ErrorCode::Quota, "套餐 / 额度耗尽");
        assert_eq!(policy.recover(&error, 0), RecoveryAction::GiveUp);
    }

    #[test]
    fn aborted_gives_up_even_when_override_allows() {
        let mut policy = BoundedRetry::default();
        let error =
            ModelError::new(ErrorCode::Aborted, "调用已取消").with_retry_override(Some(true));
        assert_eq!(policy.recover(&error, 0), RecoveryAction::GiveUp);
    }

    #[test]
    fn retry_after_beyond_max_delay_gives_up_at_boundary() {
        let mut policy = BoundedRetry::new(RetryConfig {
            base_delay_ms: 500,
            max_delay_ms: 10_000,
            jitter_ratio: 0.0,
            ..RetryConfig::default()
        });
        let over = ModelError::new(ErrorCode::RateLimit, "429").with_retry_after(10_001);
        assert_eq!(policy.recover(&over, 0), RecoveryAction::GiveUp);

        let at_limit = ModelError::new(ErrorCode::RateLimit, "429").with_retry_after(10_000);
        assert_eq!(
            policy.recover(&at_limit, 0),
            RecoveryAction::Retry {
                attempt: 1,
                delay_ms: 10_000,
            }
        );
    }

    #[test]
    fn first_exponential_backoff_uses_base_delay_without_retry_after() {
        let mut policy = BoundedRetry::new(RetryConfig {
            base_delay_ms: 500,
            jitter_ratio: 0.0,
            ..RetryConfig::default()
        });
        let error = ModelError::new(ErrorCode::Server, "503");
        assert_eq!(
            policy.recover(&error, 0),
            RecoveryAction::Retry {
                attempt: 1,
                delay_ms: 500,
            }
        );
    }

    #[test]
    fn backoff_cap_doubles_caps_and_saturates_overflow() {
        // 档位倍增：base * 2^(attempt-1)，对齐 pi `0.5 * 2 ** retryIndex`。
        assert_eq!(backoff_cap_ms(1, 500, 10_000), 500);
        assert_eq!(backoff_cap_ms(2, 500, 10_000), 1_000);
        assert_eq!(backoff_cap_ms(3, 500, 10_000), 2_000);
        // 档位超过 max_delay 时封顶到 max，不取放大后的值。
        assert_eq!(backoff_cap_ms(6, 500, 10_000), 10_000);
        // base 本身已超 max 时直接取 max。
        assert_eq!(backoff_cap_ms(1, 50_000, 10_000), 10_000);
        // 极大 attempt：shift 钳位 10、saturating_mul 防溢出，仍封顶不 panic。
        assert_eq!(backoff_cap_ms(u32::MAX, 500, 10_000), 10_000);
    }

    #[test]
    fn exhausted_retries_give_up_without_more_backoff() {
        let mut policy = BoundedRetry::new(RetryConfig {
            max_retries: 2,
            jitter_ratio: 0.0,
            ..RetryConfig::default()
        });
        let error = ModelError::new(ErrorCode::Server, "503");
        // 已用满 max_retries=2，再失败直接 GiveUp，不再进入退避计算。
        assert_eq!(policy.recover(&error, 2), RecoveryAction::GiveUp);
        // 未到上限仍重试，attempt 为 retries_done+1。
        assert_eq!(
            policy.recover(&error, 1),
            RecoveryAction::Retry {
                attempt: 2,
                delay_ms: 1_000,
            }
        );
    }

    #[test]
    fn usage_overflow_uses_pi_strict_and_99_percent_thresholds() {
        let normal = reply(Stop::Completed);
        let exactly_full = usage(90, 4, Some(10));
        assert!(!is_usage_context_overflow(
            &normal,
            Some(&exactly_full),
            Some(100)
        ));
        let over_full = usage(90, 4, Some(11));
        assert!(is_usage_context_overflow(
            &normal,
            Some(&over_full),
            Some(100)
        ));

        let mut cache_write_over_full = usage(80, 4, Some(10));
        cache_write_over_full.cache_write_tokens = Some(11);
        assert!(
            is_usage_context_overflow(&normal, Some(&cache_write_over_full), Some(100)),
            "Responses 的 input 已扣除 cache_write，总输入必须把它加回"
        );
        cache_write_over_full.cache_write_tokens = Some(10);
        assert!(!is_usage_context_overflow(
            &normal,
            Some(&cache_write_over_full),
            Some(100)
        ));

        let length = reply(Stop::MaxTokens);
        let at_99_percent = usage(99, 0, None);
        assert!(is_usage_context_overflow(
            &length,
            Some(&at_99_percent),
            Some(100)
        ));
        let below_99_percent = usage(98, 0, None);
        assert!(!is_usage_context_overflow(
            &length,
            Some(&below_99_percent),
            Some(100)
        ));
        let produced_output = usage(99, 1, None);
        assert!(!is_usage_context_overflow(
            &length,
            Some(&produced_output),
            Some(100)
        ));

        assert!(!is_usage_context_overflow(&normal, Some(&over_full), None));
        assert!(!is_usage_context_overflow(&normal, None, Some(100)));
    }

    #[test]
    fn recoverable_length_requires_early_output_and_known_positive_limit() {
        let length = reply(Stop::MaxTokens);
        let early = usage(10, 99, None);
        assert!(is_recoverable_length(&length, Some(&early), Some(100)));

        for output in [100, 101] {
            let reached_limit = usage(10, output, None);
            assert!(!is_recoverable_length(
                &length,
                Some(&reached_limit),
                Some(100)
            ));
        }
        assert!(!is_recoverable_length(&length, None, Some(100)));
        assert!(!is_recoverable_length(&length, Some(&early), None));
        assert!(!is_recoverable_length(&length, Some(&early), Some(0)));
        assert!(!is_recoverable_length(
            &reply(Stop::Completed),
            Some(&early),
            Some(100)
        ));
    }
}
