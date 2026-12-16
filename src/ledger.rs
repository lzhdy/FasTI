//! 账本：只追加、带递增序号的完整事实，是唯一事实源。
//! 压缩 / 裁剪不删原文，只追加压缩检查点；上下文由投影得到。

use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::types::{ErrorCode, ImagePart, Msg, ReasoningBlock, Stop, ToolCall, TurnEnd};

/// 账本文件格式版本；将来事件结构不兼容时按此迁移。
const JOURNAL_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Event {
    /// 用户消息（claim 到任务后才入账，重试不重复写）。
    User(String),
    /// 带内联图片的用户消息；旧账本无此变体，反序列化不受影响。
    UserParts {
        text: String,
        #[serde(default)]
        images: Vec<ImagePart>,
    },
    /// 模型一次完整回复。
    Assistant {
        text: Option<String>,
        calls: Vec<ToolCall>,
        stop: Stop,
        /// 需在后续多轮请求中回放的思考块；旧账本缺该字段时按空处理。
        #[serde(default)]
        reasoning: Vec<ReasoningBlock>,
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
    /// 一轮开始（先于认领消息入账），与 `TurnEnded` 按 `turn` 配对。
    TurnStarted { turn: u64 },
    /// 一轮结束及原因（完成 / 失败 / 中止）；崩溃未闭合的轮在恢复时补 `Interrupted`。
    TurnEnded { turn: u64, reason: TurnEnd },
    /// 一步开始：模型一次开口及其触发的工具批次，与 `StepEnded` 配对。
    /// 重试是同一步内的尝试，不另开步。
    StepStarted { turn: u64, step: u64 },
    /// 一步结束（只表边界）；本轮成败 / 中止原因统一看 `TurnEnded`，不重复记录。
    StepEnded { turn: u64, step: u64 },
    /// 压缩检查点：`up_to_seq`（含）之前的事件由 `summary` 替代投影。
    Compaction { up_to_seq: u64, summary: String },
    /// 运行时上下文（时间、目录、环境等），每个 turn 首次入账一次。
    RuntimeContext { turn: u64, text: String },
    /// 内核钩子（prepareNextTurn 等）注入的上下文，区别于用户原话，投影为 Context。
    InjectedContext { turn: u64, text: String },
    /// 可执行工具集相对上次请求发生增删；投影成一条 Context 告知模型（对齐 pi
    /// declareToolChanges），工具清单本身仍走请求的 tools 字段。
    ToolCatalogChanged {
        turn: u64,
        step: u64,
        added: Vec<String>,
        removed: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub seq: u64,
    pub event: Event,
}

/// 落盘的一行：带格式版本、全局序号、时间与来源运行的事件信封。
/// 反序列化时 `E = Event`；追加写时借用 `&Event`，避免克隆。
#[derive(Debug, Serialize, Deserialize)]
struct JournalLine<E> {
    v: u32,
    seq: u64,
    ts_ms: u64,
    run: String,
    event: E,
}

#[derive(Debug, Default)]
pub struct Ledger {
    records: Vec<Record>,
    next_seq: u64,
    /// 追加文件句柄；`None` 是纯内存账本（单元测试用）。
    sink: Option<BufWriter<std::fs::File>>,
    /// 本次打开账本的运行标识；新追加的事件都带它，重放的旧行保留原 run。
    run_id: String,
}

impl Ledger {
    /// 打开（或创建）一个 JSONL 账本：先把已有行全部读回，再以追加方式打开。
    ///
    /// 这是当前阶段的结构化文件桩 / 追加事件日志，可重放、可接冷恢复；
    /// 不是 004 的原子事务存储：撕裂尾行修复、fsync 策略、认领结算原子性由持久运行时负责。
    pub fn open(path: impl AsRef<Path>, run_id: impl Into<String>) -> std::io::Result<Self> {
        let path = path.as_ref();
        let mut records = Vec::new();
        let mut next_seq = 0u64;

        if path.exists() {
            let text = fs::read_to_string(path)?;
            for (idx, raw) in text.lines().enumerate() {
                if raw.trim().is_empty() {
                    continue;
                }
                let line: JournalLine<Event> = serde_json::from_str(raw).map_err(|e| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("{} 第 {} 行无法解析：{e}", path.display(), idx + 1),
                    )
                })?;
                next_seq = next_seq.max(line.seq + 1);
                records.push(Record {
                    seq: line.seq,
                    event: line.event,
                });
            }
        }

        let file = OpenOptions::new().create(true).append(true).open(path)?;

        Ok(Self {
            records,
            next_seq,
            sink: Some(BufWriter::new(file)),
            run_id: run_id.into(),
        })
    }

    pub fn append(&mut self, event: Event) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;

        if let Some(writer) = self.sink.as_mut() {
            let line: JournalLine<&Event> = JournalLine {
                v: JOURNAL_VERSION,
                seq,
                ts_ms: now_ms(),
                run: self.run_id.clone(),
                event: &event,
            };
            // 序列化失败属于程序缺陷；写盘 / flush 失败按存储致命错误处理，不静默丢账。
            serde_json::to_writer(writer.by_ref(), &line).expect("账本事件序列化失败");
            writer.write_all(b"\n").expect("账本追加写盘失败");
            writer.flush().expect("账本 flush 失败");
        }

        self.records.push(Record { seq, event });
        seq
    }

    pub fn records(&self) -> &[Record] {
        &self.records
    }

    /// 由账本投影出当前上下文。若存在压缩检查点，最早的那个生效区间用摘要替代。
    pub fn project(&self) -> Vec<Msg> {
        let checkpoint = self.records.iter().rev().find_map(|r| match &r.event {
            Event::Compaction { up_to_seq, summary } => Some((*up_to_seq, summary.clone())),
            _ => None,
        });

        // 流出中断的助手消息里，未派发的残片工具调用不进模型历史；
        // 对应结果（正常不会产生）也一并隐藏，避免出现没有请求配对的工具消息。
        let hidden_calls: HashSet<&str> = self
            .records
            .iter()
            .filter_map(|r| match &r.event {
                Event::Assistant {
                    calls,
                    stop: Stop::Aborted,
                    ..
                } => Some(calls.iter().map(|c| c.id.as_str())),
                _ => None,
            })
            .flatten()
            .collect();

        let mut out = Vec::new();
        if let Some((up_to_seq, summary)) = checkpoint {
            out.push(Msg::Summary(summary));
            for r in &self.records {
                if r.seq <= up_to_seq {
                    continue;
                }
                Self::map_event(&r.event, &mut out, &hidden_calls);
            }
        } else {
            for r in &self.records {
                Self::map_event(&r.event, &mut out, &hidden_calls);
            }
        }
        out
    }

    fn map_event(event: &Event, out: &mut Vec<Msg>, hidden_calls: &HashSet<&str>) {
        match event {
            Event::User(text) => out.push(Msg::User(text.clone())),
            Event::UserParts { text, images } => out.push(Msg::UserParts {
                text: text.clone(),
                images: images.clone(),
            }),
            Event::RuntimeContext { text, .. } => out.push(Msg::Context(text.clone())),
            Event::InjectedContext { text, .. } => out.push(Msg::Context(text.clone())),
            Event::ToolCatalogChanged { added, removed, .. } => {
                let mut text = String::from("可用工具集已变更。");
                if !added.is_empty() {
                    text.push_str(&format!("新增：{}。", added.join(", ")));
                }
                if !removed.is_empty() {
                    text.push_str(&format!("移除：{}。", removed.join(", ")));
                }
                out.push(Msg::Context(text));
            }
            // 中止的回复只保留文本：其工具参数可能残缺、也不会执行，
            // 投影出 tool_calls 却没有配对结果会让模型接口报错。原始 calls 仍留在账本事件里。
            Event::Assistant {
                text,
                calls,
                stop,
                reasoning,
            } => out.push(Msg::Assistant {
                text: text.clone(),
                calls: if *stop == Stop::Aborted {
                    Vec::new()
                } else {
                    calls.clone()
                },
                // 思考回放与正文同生命周期：中止回复的正文仍保留，思考块也保留；
                // 残的是工具调用参数（已在上面清空 calls），不是思考文本。
                reasoning: reasoning.clone(),
            }),
            Event::ToolResult {
                call_id,
                is_error,
                content,
            } => {
                if hidden_calls.contains(call_id.as_str()) {
                    return;
                }
                out.push(Msg::Tool {
                    call_id: call_id.clone(),
                    is_error: *is_error,
                    content: content.clone(),
                })
            }
            // 控制类事件不直接作为对话消息投影。
            Event::ToolStarted { .. }
            | Event::RetryScheduled { .. }
            | Event::TurnStarted { .. }
            | Event::TurnEnded { .. }
            | Event::StepStarted { .. }
            | Event::StepEnded { .. }
            | Event::Compaction { .. } => {}
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_parts_projects_to_message_with_images() {
        let event = Event::UserParts {
            text: "看图".into(),
            images: vec![ImagePart::new("QUJD", "image/png")],
        };
        let mut out = Vec::new();
        Ledger::map_event(&event, &mut out, &HashSet::new());
        assert_eq!(
            out[0],
            Msg::UserParts {
                text: "看图".into(),
                images: vec![ImagePart::new("QUJD", "image/png")],
            }
        );
    }

    #[test]
    fn user_parts_json_roundtrip_and_legacy_user_still_reads() {
        let event = Event::UserParts {
            text: "看图".into(),
            images: vec![ImagePart::new("QUJD", "image/png")],
        };
        let json = serde_json::to_string(&event).unwrap();
        let back: Event = serde_json::from_str(&json).unwrap();
        assert_eq!(back, event);

        // 旧账本的纯字符串用户事件仍可反序列化。
        let legacy: Event = serde_json::from_str(r#"{"User":"你好"}"#).unwrap();
        assert_eq!(legacy, Event::User("你好".into()));

        // 缺 images 字段的 UserParts 按空图片读取（向前兼容）。
        let minimal: Event = serde_json::from_str(r#"{"UserParts":{"text":"无图"}}"#).unwrap();
        assert_eq!(
            minimal,
            Event::UserParts {
                text: "无图".into(),
                images: vec![]
            }
        );
    }
}
