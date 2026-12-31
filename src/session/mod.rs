//! 会话记录、只读历史及提交契约。会话不持有调度任务。

use crate::contracts::{Actor, Audience, InputSource, QueueMode, Record, SettleOutcome};
use crate::contracts::{CancelSource, Event, TurnEnd, UserInput};
use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

/// 一条提交的生命周期状态。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubmissionStatus {
    /// 已入队，等待认领。
    Queued,
    /// 已被认领、尚未结算（入账窗口 / 处理中）。
    Placed,
    /// 已到终态。
    Settled(SettleOutcome),
}

/// 一条幂等提交：输入内容、入队模式、来源定向与状态。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Submission {
    /// 存储内部连续 id。
    pub id: u64,
    /// 调用方提供的幂等键；同一键重试返回同一条，不重复入队 / 执行。
    pub request_id: String,
    pub input: UserInput,
    pub mode: QueueMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<InputSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<Audience>,
    pub status: SubmissionStatus,
    /// 认领后入账的用户 Entry 序号；入账前为 `None`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_seq: Option<u64>,
}

/// 只追加条目：连续序号 + 账本事实 + 可选作者。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub seq: u64,
    pub event: Event,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<Actor>,
}

/// 认领目标：先取空插队，再取本 turn 队首。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimTarget {
    NextStep,
    NextTurn,
}

/// 一次成功认领的提交。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claimed {
    pub id: u64,
    pub request_id: String,
    pub mode: QueueMode,
    pub input: UserInput,
}

/// 循环当前所处阶段（RunState 检查点的一部分）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    Idle,
    Claimed,
    Requesting,
    ExecutingTools,
    Waiting,
}

/// 跨重启的运行状态与检查点（问题 004）。
///
/// 长等待的绝对到期、重启计数、中止请求与结束原因随事务提交；调度 / 唤醒执行
/// 归 005，本对象只保证这些字段有一致的落盘位置。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunState {
    pub turn: u64,
    pub step: u64,
    pub phase: Phase,
    /// 当前步的模型请求尝试次数（重试是同一步内的再次尝试）。
    pub attempt: u32,
    /// 退避 / 睡眠的绝对到期毫秒时间戳；`None` 表示没有持久等待。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due_ms: Option<u64>,
    /// 反复在检查点前崩溃的重启计数（上限策略待定，参考 pi 默认 5）。
    pub restart_count: u32,
    /// 已持久化的中止请求来源；`None` 表示未请求中止。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel: Option<CancelSource>,
    /// 最近一轮的结束原因；运行中为 `None`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_reason: Option<TurnEnd>,
}

impl Default for RunState {
    fn default() -> Self {
        Self {
            turn: 0,
            step: 0,
            phase: Phase::Idle,
            attempt: 0,
            due_ms: None,
            restart_count: 0,
            cancel: None,
            end_reason: None,
        }
    }
}

mod fold;
mod history;
pub(crate) mod projection;
pub(crate) mod recovery;
pub(crate) mod tool_calls;
pub use fold::fold_inbox_records;
#[cfg(feature = "sqlite")]
pub(crate) use fold::fold_records;
pub use history::{History, TurnHistory};

/// 按调用方的预期序号追加一批事件，成功后才返回可发布的记录。
/// 回执必须从 next_seq 连续编号，事件内容与顺序必须与请求逐条一致，时间戳由写入器分配。
/// 失败时不能发布确认，文件后端须重开核实完整前缀。
pub trait SessionJournal {
    type Error;
    fn commit_batch(
        &mut self,
        next_seq: u64,
        events: Vec<Event>,
    ) -> Result<Vec<Record>, Self::Error>;
}

/// 在 I/O 之前为整个批次分配序号，耗尽时不写入半批。
pub(crate) fn prepare_batch(mut next_seq: u64, events: Vec<Event>) -> std::io::Result<Vec<Record>> {
    events
        .into_iter()
        .map(|event| {
            let seq = next_seq;
            next_seq = seq.checked_add(1).ok_or_else(|| {
                std::io::Error::other("账本序号空间已耗尽：u64::MAX 不能作为下一条记录序号")
            })?;
            Ok(Record {
                seq,
                ts_ms: now_ms(),
                event,
            })
        })
        .collect()
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
