//! 账本：只追加、带递增序号的完整事实，是唯一事实源。
//! 压缩 / 裁剪不删原文，只追加压缩检查点；上下文由投影得到。

use crate::types::{ErrorCode, Msg, Stop, ToolCall};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// 用户消息（claim 到任务后才入账，重试不重复写）。
    User(String),
    /// 模型一次完整回复。
    Assistant {
        text: Option<String>,
        calls: Vec<ToolCall>,
        stop: Stop,
    },
    /// 工具已开始执行，用于崩溃后区分“结果未知”和“根本没启动”。
    ToolStarted { call_id: String },
    /// 工具结果（含错误结果），必须按 call_id 与调用配对。
    ToolResult {
        call_id: String,
        is_error: bool,
        content: String,
    },
    /// 重试计划：退避等待前先落账，崩溃后不留内存孤儿定时器。
    RetryScheduled {
        attempt: u32,
        delay_ms: u64,
        code: ErrorCode,
    },
    /// 请求错误到顶或不可重试，本轮失败结束。
    TurnFailed { code: ErrorCode, message: String },
    /// 用户中止，保留半截输出。
    TurnAborted { partial: String },
    /// 压缩检查点：`up_to_seq`（含）之前的事件由 `summary` 替代投影。
    Compaction { up_to_seq: u64, summary: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub seq: u64,
    pub event: Event,
}

#[derive(Debug, Default)]
pub struct Ledger {
    records: Vec<Record>,
    next_seq: u64,
}

impl Ledger {
    pub fn append(&mut self, event: Event) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.records.push(Record { seq, event });
        seq
    }

    pub fn records(&self) -> &[Record] {
        &self.records
    }

    /// 由账本投影出当前上下文。若存在压缩检查点，最早的那个生效区间用摘要替代。
    pub fn project(&self) -> Vec<Msg> {
        let checkpoint = self.records.iter().rev().find_map(|r| match &r.event {
            Event::Compaction {
                up_to_seq,
                summary,
            } => Some((*up_to_seq, summary.clone())),
            _ => None,
        });

        let mut out = Vec::new();
        if let Some((up_to_seq, summary)) = checkpoint {
            out.push(Msg::Summary(summary));
            for r in &self.records {
                if r.seq <= up_to_seq {
                    continue;
                }
                Self::map_event(&r.event, &mut out);
            }
        } else {
            for r in &self.records {
                Self::map_event(&r.event, &mut out);
            }
        }
        out
    }

    fn map_event(event: &Event, out: &mut Vec<Msg>) {
        match event {
            Event::User(text) => out.push(Msg::User(text.clone())),
            Event::Assistant { text, calls, .. } => out.push(Msg::Assistant {
                text: text.clone(),
                calls: calls.clone(),
            }),
            Event::ToolResult {
                call_id,
                is_error,
                content,
            } => out.push(Msg::Tool {
                call_id: call_id.clone(),
                is_error: *is_error,
                content: content.clone(),
            }),
            // 控制类事件不直接作为对话消息投影。
            Event::ToolStarted { .. }
            | Event::RetryScheduled { .. }
            | Event::TurnFailed { .. }
            | Event::TurnAborted { .. }
            | Event::Compaction { .. } => {}
        }
    }
}
