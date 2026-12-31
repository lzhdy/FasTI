//! 已确认记录的只读视图与上下文投影。
use super::fold_inbox_records;
use super::projection::ModelProjection;
use crate::contracts::{Event, Msg, Record, StepCheckpoint, Stop};
use crate::inbox_flow::{FlowError, InboxFlow};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// 某条用户入账所属 turn 的只读历史切片（含 turn 边界内的原始账本记录）。
///
/// 同一 turn 的多条用户输入共享同一份历史；HTTP 等外层可据此投影工具链路，
/// 不需要给每条 Assistant / Tool 事件硬加 request_id。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnHistory {
    pub turn: u64,
    pub text: Option<String>,
    pub records: Vec<Record>,
}

impl TurnHistory {
    /// 从已知 turn 的原始记录构造可发布历史；文本取最后一条非空助手消息。
    pub(crate) fn from_records(turn: u64, records: Vec<Record>) -> Self {
        let text = final_assistant_text(&records);
        Self {
            turn,
            text,
            records,
        }
    }
}

fn final_assistant_text(records: &[Record]) -> Option<String> {
    records.iter().rev().find_map(|record| match &record.event {
        Event::Assistant {
            text: Some(text), ..
        } if !text.is_empty() => Some(text.clone()),
        _ => None,
    })
}

/// turn 在账本数组中的半开区间与区间内用户事件序号。
struct TurnRange {
    turn: u64,
    start: usize,
    end: usize,
    user_seqs: Vec<u64>,
}

impl TurnRange {
    fn final_text(&self, records: &[Record]) -> Option<String> {
        final_assistant_text(&records[self.start..self.end])
    }

    fn history(&self, records: &[Record]) -> TurnHistory {
        TurnHistory::from_records(self.turn, records[self.start..self.end].to_vec())
    }
}

/// 落盘的一行：带格式版本、全局序号、时间与来源运行的事件信封。
#[derive(Debug, Default)]
pub struct History {
    records: Vec<Record>,
    /// User / UserParts 序号到所属 TurnStarted 在 records 中的下标。
    /// 打开旧账本时重建，追加时增量维护；只服务外层历史定位，不改变事件语义。
    user_turn_start: HashMap<u64, usize>,
    /// 当前未闭轮的起点；遇到 TurnEnded 或下一个 TurnStarted 时切换 / 清空。
    active_turn_start: Option<usize>,
}

impl History {
    pub(crate) fn from_records(records: Vec<Record>) -> Self {
        let mut state = Self::default();
        state.accept(records);
        state
    }

    pub(crate) fn accept(&mut self, records: Vec<Record>) {
        let first = self.records.len();
        self.records.extend(records);
        for index in first..self.records.len() {
            self.note_turn_event(index);
        }
    }

    pub fn next_seq(&self) -> u64 {
        self.records.last().map_or(0, |r| r.seq + 1)
    }

    pub fn records(&self) -> &[Record] {
        &self.records
    }

    /// 最近一次已提交的 step 安全点。重开后只依据完整重放出的记录返回，撕裂尾行不计入。
    pub fn last_step_checkpoint(&self) -> Option<StepCheckpoint> {
        self.records
            .iter()
            .rev()
            .find_map(|record| match record.event {
                Event::StepCheckpoint(checkpoint) => Some(checkpoint),
                _ => None,
            })
    }

    fn note_turn_event(&mut self, index: usize) {
        let seq = self.records[index].seq;
        match &self.records[index].event {
            Event::TurnStarted { .. } => self.active_turn_start = Some(index),
            Event::TurnEnded { .. } => self.active_turn_start = None,
            Event::User(_) | Event::UserParts { .. } => {
                if let Some(start) = self.active_turn_start {
                    // 与 turn_ranges 一样，异常重复 seq 时后出现的归属覆盖先前值。
                    self.user_turn_start.insert(seq, start);
                }
            }
            _ => {}
        }
    }

    /// 从已知 turn 起点找到半开结束下标：包含首个 TurnEnded；若先遇到下一个
    /// TurnStarted，则不包含后者；未闭轮延伸到当前账本末尾。
    fn turn_end_from(&self, start: usize) -> usize {
        let mut end = start + 1;
        while end < self.records.len() {
            match &self.records[end].event {
                Event::TurnEnded { .. } => return end + 1,
                Event::TurnStarted { .. } => break,
                _ => end += 1,
            }
        }
        end
    }

    /// 从账本中的收件箱控制事件重放当前队列 / 认领 / 结算投影（问题 004）。
    ///
    /// 只取 [`Event::Inbox`]，对话与工具事件不影响收件箱；非法状态流转由 fold
    /// 返回 [`FlowError`]，重放 fail-closed。当前为全量重放，含历史运行已结算
    /// 提交；按 turn / 崩溃边界截断与真正检查点 resume 尚未实现。开步后未结算
    /// 提交由 Agent 启动恢复补 `interrupted`，这不等于从模型 / 工具检查点续跑。
    pub fn inbox_flow(&self) -> Result<InboxFlow, FlowError> {
        fold_inbox_records(&self.records)
    }

    /// 建立“用户入账序号 → 其所属 turn 最后一条非空助手文本”的只读映射。
    ///
    /// `Assistant` 事件本身不带 turn 号，但事件按全局序号追加，且
    /// `TurnStarted` 先于该轮任何 User 入账、`TurnEnded` 在轮末写入，因此用 turn
    /// 边界把同一轮内的所有 `User` / `UserParts` 序号映射到该轮最终助手文本。
    /// 同一批共享一次模型回复的多条提交（各自关联首条 User 序号）由此得到相同
    /// result，而不是按 request_id 伪造各自独立回答。
    ///
    /// 中止 / 失败轮若已流出半截文本也会进入映射；是否对外返回由上层按结算状态
    /// 决定（HTTP 宿主只对 answered/done 暴露）。未闭合的末轮同样参与，便于驱动
    /// 结束后的只读投影；调用方应自行确认其结算态。
    pub fn reply_text_by_user_seq(&self) -> HashMap<u64, String> {
        let mut out = HashMap::new();
        for range in self.turn_ranges() {
            let Some(text) = range.final_text(&self.records) else {
                continue;
            };
            for seq in range.user_seqs {
                out.insert(seq, text.clone());
            }
        }
        out
    }

    /// 建立指定“用户入账序号 → 所属 turn 历史”的只读映射，供宿主按需重放。
    ///
    /// 通过 `user_turn_start` 直接定位轮次起点，只向后读取命中的 turn，不扫描
    /// 无关旧轮；未闭合的末轮也包含。只复制 `wanted` 命中的 turn 记录，同一轮
    /// 多个 User 序号共享一个 `Arc<TurnHistory>`。返回原始记录而不是 HTTP JSON。
    pub fn turn_histories_for_user_seqs(
        &self,
        wanted: &HashSet<u64>,
    ) -> HashMap<u64, Arc<TurnHistory>> {
        let mut by_start: HashMap<usize, Vec<u64>> = HashMap::new();
        for seq in wanted {
            if let Some(start) = self.user_turn_start.get(seq) {
                by_start.entry(*start).or_default().push(*seq);
            }
        }

        let mut out = HashMap::new();
        for (start, matched) in by_start {
            let turn = match &self.records[start].event {
                Event::TurnStarted { turn } => *turn,
                _ => continue,
            };
            let history = Arc::new(
                TurnRange {
                    turn,
                    start,
                    end: self.turn_end_from(start),
                    user_seqs: Vec::new(),
                }
                .history(&self.records),
            );
            for seq in matched {
                out.insert(seq, history.clone());
            }
        }
        out
    }

    /// 从调用方在 `TurnStarted` 前记录的 `start` 位置构造刚结束 turn 的历史。
    /// 只复制这一轮记录，供轮末发布使用；不扫描或重建此前全部 turn。
    pub(crate) fn turn_history_from(&self, turn: u64, start: usize) -> TurnHistory {
        debug_assert!(matches!(
            self.records.get(start).map(|record| &record.event),
            Some(Event::TurnStarted { turn: started }) if *started == turn
        ));
        TurnRange {
            turn,
            start,
            end: self.records.len(),
            user_seqs: Vec::new(),
        }
        .history(&self.records)
    }

    fn turn_ranges(&self) -> Vec<TurnRange> {
        let mut out = Vec::new();
        let mut current: Option<TurnRange> = None;

        for (index, record) in self.records.iter().enumerate() {
            match &record.event {
                Event::TurnStarted { turn } => {
                    // 异常未闭合就开新一轮：先交出上一轮，不丢已入账事实。
                    if let Some(mut previous) = current.take() {
                        previous.end = index;
                        out.push(previous);
                    }
                    current = Some(TurnRange {
                        turn: *turn,
                        start: index,
                        end: index + 1,
                        user_seqs: Vec::new(),
                    });
                }
                Event::User(_) | Event::UserParts { .. } => {
                    if let Some(range) = current.as_mut() {
                        range.user_seqs.push(record.seq);
                    }
                }
                Event::TurnEnded { .. } => {
                    if let Some(mut range) = current.take() {
                        range.end = index + 1;
                        out.push(range);
                    }
                }
                _ => {}
            }
        }
        if let Some(mut range) = current.take() {
            range.end = self.records.len();
            out.push(range);
        }
        out
    }

    /// 由账本投影出当前上下文。若存在压缩检查点，最早的那个生效区间用摘要替代。
    pub fn project(&self) -> Vec<Msg> {
        self.project_inner(false, None)
    }

    /// 构造发给模型的历史。中止回复仍由 `project()` 保留给界面 / 账本读模型，
    /// 但整个 Assistant 不进入后续请求。工具调用在所属回复和步骤内关联，只有可唯一配对的调用与结果进入工具消息。
    pub fn project_for_model(&self) -> Vec<Msg> {
        self.project_inner(true, None)
    }

    /// 只投影 `up_to_seq`（含）之前的记录，并应用当前账本中覆盖该前缀的最新压缩检查点。
    /// 检查点事件本身可能晚于 `up_to_seq` 落账，因此选择检查点时不要求其事件序号也不超过前缀。
    /// 供压缩器选择“当前轮之前”的摘要素材；不是跨轮 HTTP 分页接口。
    pub(crate) fn project_for_model_through(&self, up_to_seq: u64) -> Vec<Msg> {
        self.project_inner(true, Some(up_to_seq))
    }

    fn project_inner(&self, skip_aborted_assistant: bool, end_seq: Option<u64>) -> Vec<Msg> {
        let checkpoint = self.records.iter().rev().find_map(|r| match &r.event {
            Event::Compaction { up_to_seq, summary }
                if end_seq.is_none_or(|end| *up_to_seq <= end) =>
            {
                Some((*up_to_seq, summary.clone()))
            }
            Event::Compaction { .. } => None,
            _ => None,
        });

        let start = checkpoint.as_ref().map(|(seq, _)| *seq);
        let records = self.records.iter().filter(|record| {
            start.is_none_or(|start| record.seq > start)
                && end_seq.is_none_or(|end| record.seq <= end)
        });
        let mut out = Vec::new();
        if let Some((_, summary)) = checkpoint {
            out.push(Msg::Summary(summary));
        }
        if skip_aborted_assistant {
            let mut projection = ModelProjection::new(true);
            projection.messages = out;
            let mut mapped = Vec::new();
            for record in records {
                match &record.event {
                    Event::TurnStarted { .. }
                    | Event::TurnEnded { .. }
                    | Event::StepStarted { .. }
                    | Event::StepEnded { .. }
                    | Event::Assistant {
                        stop: Stop::Aborted,
                        ..
                    } => projection.flush(),
                    Event::ToolStarted { call_id } => projection.started(call_id),
                    event => {
                        Self::map_event(event, &mut mapped);
                        for message in mapped.drain(..) {
                            projection.push(message);
                        }
                    }
                }
            }
            projection.flush();
            projection.messages
        } else {
            let mut aborted = false;
            for record in records {
                match &record.event {
                    Event::Assistant { stop, .. } => aborted = *stop == Stop::Aborted,
                    Event::TurnStarted { .. }
                    | Event::TurnEnded { .. }
                    | Event::StepStarted { .. }
                    | Event::StepEnded { .. } => aborted = false,
                    Event::ToolResult { .. } if aborted => continue,
                    _ => {}
                }
                Self::map_event(&record.event, &mut out);
            }
            out
        }
    }

    pub(crate) fn map_event(event: &Event, out: &mut Vec<Msg>) {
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
            // 普通读模型保留中止文本但清空 calls，避免孤立工具请求；原始 calls 仍留在账本。
            // 发给模型时，上方分支跳过整个事件（包括 reasoning），不回放未完成轮次。
            Event::Assistant {
                text,
                calls,
                stop,
                reasoning,
            } => {
                out.push(Msg::Assistant {
                    text: text.clone(),
                    calls: if *stop == Stop::Aborted {
                        Vec::new()
                    } else {
                        calls.clone()
                    },
                    // 普通读模型让思考块与中止正文一起保留；模型出站已在上方整体跳过。
                    reasoning: reasoning.clone(),
                });
            }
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
            | Event::TurnStarted { .. }
            | Event::TurnEnded { .. }
            | Event::StepStarted { .. }
            | Event::StepEnded { .. }
            | Event::StepCheckpoint(_)
            | Event::Compaction { .. }
            | Event::ModelUsage { .. }
            | Event::Inbox(_)
            | Event::RunState(_) => {}
        }
    }
}
