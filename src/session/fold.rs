//! 按提交顺序校验事件边界、引用关系及收件箱状态。无存储操作。
use super::tool_calls::CallIds;
use crate::contracts::{Event, InboxEvent, Record, Stop};
use crate::inbox_flow::{FlowError, InboxFlow};
use std::collections::{HashMap, HashSet};

pub fn fold_inbox_records(records: &[Record]) -> Result<InboxFlow, FlowError> {
    fold_records(records.iter())
}

// 写入时可拼接已确认前缀与候选批次，沿用重开的所有跨记录约束。
pub(crate) fn fold_records<'a>(
    records: impl Iterator<Item = &'a Record> + Clone,
) -> Result<InboxFlow, FlowError> {
    let mut flow = InboxFlow::new();
    let mut user_events: HashMap<u64, &Event> = HashMap::new();
    let mut entry_owners = HashMap::new();
    let mut user_turns = HashMap::new();
    let mut active_turn = None;
    let mut active_step = None;
    let mut last_started_step: Option<u64> = None;
    let mut step_lifecycle_seen = false;
    let mut last_started_turn = None;
    let mut runtime_context_turns = HashSet::new();
    let mut latest_compaction_target = None;
    // 工具事件本身没有 turn/step 字段，只能跟随最近的 Assistant 与步骤边界。
    // 声明计数保留重复 id：正式 Agent 会持久化重复调用的 Assistant 作为失败证据，
    // 但不会执行其中任何一个；因此一旦出现对应工具事件就必须拒绝。
    let mut declared_calls = CallIds::default();
    let mut started_calls = HashSet::new();
    let mut answered_calls = HashSet::new();
    let mut tool_scope_closed = false;
    let mut previous_assistant = None;
    for (index, record) in records.clone().enumerate() {
        match &record.event {
            Event::TurnStarted { turn } => {
                if let Some(open) = active_turn {
                    return Err(FlowError::TurnBoundary(format!(
                        "上一轮 {open} 尚未结束，不能开始 turn {turn}"
                    )));
                }
                if let Some(previous) = last_started_turn {
                    if *turn <= previous {
                        return Err(FlowError::TurnBoundary(format!(
                            "turn {turn} 必须大于上一轮 {previous}"
                        )));
                    }
                }
                last_started_turn = Some(*turn);
                active_turn = Some(*turn);
                active_step = None;
                last_started_step = None;
                declared_calls.clear();
                started_calls.clear();
                answered_calls.clear();
                tool_scope_closed = false;
            }
            Event::TurnEnded { turn, .. } => match active_turn {
                None => {
                    return Err(FlowError::TurnBoundary(format!(
                        "turn {turn} 结束时没有活动 turn"
                    )));
                }
                Some(open) if open != *turn => {
                    return Err(FlowError::TurnBoundary(format!(
                        "活动 turn {open} 收到 turn {turn} 的结束事件"
                    )));
                }
                Some(_) => {
                    if let Some((step_turn, step)) = active_step {
                        return Err(FlowError::TurnBoundary(format!(
                            "turn {turn} 结束时步骤 ({step_turn}, {step}) 尚未结束"
                        )));
                    }
                    active_turn = None;
                    tool_scope_closed = true;
                }
            },
            Event::StepStarted { turn, step } => {
                if active_turn != Some(*turn) {
                    return Err(FlowError::TurnBoundary(format!(
                        "步骤 ({turn}, {step}) 启动时活动 turn 为 {active_turn:?}"
                    )));
                }
                if let Some((open_turn, open_step)) = active_step {
                    return Err(FlowError::TurnBoundary(format!(
                        "上一步 ({open_turn}, {open_step}) 尚未结束，不能开始步骤 ({turn}, {step})"
                    )));
                }
                let expected = match last_started_step {
                    None => 1,
                    Some(previous) => previous.checked_add(1).ok_or_else(|| {
                        FlowError::TurnBoundary(format!("turn {turn} 的 step 号已耗尽"))
                    })?,
                };
                if *step != expected {
                    return Err(FlowError::TurnBoundary(format!(
                        "turn {turn} 的 step 号不连续：应为 {expected}，实际为 {step}"
                    )));
                }
                last_started_step = Some(*step);
                step_lifecycle_seen = true;
                active_step = Some((*turn, *step));
                declared_calls.clear();
                started_calls.clear();
                answered_calls.clear();
                tool_scope_closed = false;
            }
            Event::StepCheckpoint(checkpoint) => {
                if active_step != Some((checkpoint.turn, checkpoint.step)) {
                    return Err(FlowError::TurnBoundary(format!(
                        "检查点 ({}, {}) 不在活动步骤内（active_step={active_step:?}）",
                        checkpoint.turn, checkpoint.step
                    )));
                }
            }
            Event::StepEnded { turn, step } => match active_step {
                None => {
                    return Err(FlowError::TurnBoundary(format!(
                        "步骤 ({turn}, {step}) 结束时没有活动步骤"
                    )));
                }
                Some(open) if open != (*turn, *step) => {
                    return Err(FlowError::TurnBoundary(format!(
                        "活动步骤 ({}, {}) 收到结束 ({turn}, {step})",
                        open.0, open.1
                    )));
                }
                Some(_) => {
                    // Rejected batches may still contain unique valid IDs. Any call
                    // that actually started still needs a result before the step closes.
                    let rejected = declared_calls.issue().is_some();
                    let missing = declared_calls
                        .usable_ids()
                        .filter(|id| {
                            !answered_calls.contains(*id)
                                && (!rejected || started_calls.contains(*id))
                        })
                        .min();
                    if let Some(call_id) = missing {
                        return Err(FlowError::ToolBoundary(format!(
                                "步骤 ({turn}, {step}) 的工具调用 {call_id} 在闭步前尚未收到 ToolResult（序号 {}）",
                                record.seq
                            )));
                    }
                    active_step = None;
                    // 保留本步声明与结果集合到下一步开始，以便识别闭步后的迟到事件。
                    tool_scope_closed = true;
                }
            },
            Event::Assistant { calls, stop, .. } => {
                // 早期账本没有 step 生命周期；一旦使用 StepStarted，模型消息就
                // 必须属于当前活动步骤，不能在 StepEnded / TurnEnded 后补写。
                if step_lifecycle_seen && active_step.is_none() {
                    return Err(FlowError::TurnBoundary(format!(
                        "序号 {} 的 Assistant 出现在活动步骤之外（active_turn={active_turn:?}）",
                        record.seq
                    )));
                }
                if !step_lifecycle_seen {
                    declared_calls.clear();
                    started_calls.clear();
                    answered_calls.clear();
                    tool_scope_closed = false;
                }
                if *stop != Stop::Aborted {
                    declared_calls.add(calls);
                }
            }
            Event::RuntimeContext { turn, .. } => {
                // 写侧只在每轮首个主输入前落一次；未配置 runtime_context 时允许缺失。
                if !runtime_context_turns.insert(*turn) {
                    return Err(FlowError::TurnBoundary(format!(
                        "turn {turn} 出现重复 RuntimeContext，每轮最多一次（序号 {}）",
                        record.seq
                    )));
                }
                // 运行时上下文随首个用户输入在步骤内写入，不能在闭步后补写。
                if step_lifecycle_seen
                    && !matches!(active_step, Some((active_turn, _)) if active_turn == *turn)
                {
                    return Err(FlowError::TurnBoundary(format!(
                            "序号 {} 的 RuntimeContext 引用 turn {turn}，但当前活动步骤为 {active_step:?}",
                            record.seq
                        )));
                }
            }
            Event::InjectedContext { turn, .. } => {
                // prepare_next_step 在 StepEnded 后、下一 StepStarted 前返回 notes。
                // 它是下一步的准备消息，因此允许位于步骤间隙，但不能跨出当前
                // 活动 turn；从未使用 StepStarted 的早期账本继续兼容。
                if step_lifecycle_seen && active_turn != Some(*turn) {
                    return Err(FlowError::TurnBoundary(format!(
                            "序号 {} 的 InjectedContext 引用 turn {turn}，但当前活动 turn 为 {active_turn:?}",
                            record.seq
                        )));
                }
            }
            Event::ToolCatalogChanged { turn, step, .. } => {
                if step_lifecycle_seen && active_step != Some((*turn, *step)) {
                    return Err(FlowError::TurnBoundary(format!(
                            "序号 {} 的 ToolCatalogChanged 引用步骤 ({turn}, {step})，但当前活动步骤为 {active_step:?}",
                            record.seq
                        )));
                }
            }
            Event::Compaction { up_to_seq, summary } => {
                if summary.trim().is_empty() {
                    return Err(FlowError::CompactionBoundary(format!(
                        "序号 {} 的 Compaction 摘要不能为空白",
                        record.seq
                    )));
                }
                let target_index = records
                    .clone()
                    .take(index)
                    .position(|target| target.seq == *up_to_seq);
                let Some(target_index) = target_index else {
                    let message = if *up_to_seq >= record.seq {
                        format!("up_to_seq={up_to_seq} 必须早于压缩事件 seq={}", record.seq)
                    } else {
                        format!("找不到 up_to_seq={up_to_seq} 对应的历史记录")
                    };
                    return Err(FlowError::CompactionBoundary(message));
                };
                // pi 的切点不落在 ToolResult 上。摘要已吞掉调用、却把首个保留的
                // 对话消息留成工具结果，会让后续模型请求出现无调用的孤立结果。
                let starts_with_orphan_result = records
                    .clone()
                    .skip(target_index + 1)
                    .find_map(|following| match &following.event {
                        Event::ToolResult { .. } => Some(true),
                        Event::User(_)
                        | Event::UserParts { .. }
                        | Event::Assistant { .. }
                        | Event::RuntimeContext { .. }
                        | Event::InjectedContext { .. } => Some(false),
                        _ => None,
                    })
                    .unwrap_or(false);
                if starts_with_orphan_result {
                    return Err(FlowError::CompactionBoundary(format!(
                        "up_to_seq={up_to_seq} 会把首个保留对话消息变成孤立 ToolResult"
                    )));
                }
                if let Some(previous) = latest_compaction_target {
                    if *up_to_seq <= previous {
                        return Err(FlowError::CompactionBoundary(format!(
                            "序号 {} 的检查点 up_to_seq={up_to_seq} 必须晚于上一检查点 {previous}",
                            record.seq
                        )));
                    }
                }
                latest_compaction_target = Some(*up_to_seq);
            }
            Event::ModelUsage { assistant_seq, .. } => {
                if previous_assistant != Some(*assistant_seq) {
                    return Err(FlowError::UsageBoundary(format!(
                            "序号 {} 的 ModelUsage 必须紧跟其 assistant_seq={assistant_seq} 的 Assistant，且每个 Assistant 至多一条用量",
                            record.seq
                        )));
                }
            }
            Event::ToolStarted { call_id } | Event::ToolResult { call_id, .. } => {
                if tool_scope_closed {
                    return Err(FlowError::ToolBoundary(format!(
                        "序号 {} 的工具事件 {call_id} 出现在步骤 / 轮次已结束之后",
                        record.seq
                    )));
                }
                if !declared_calls.declares_once(call_id) {
                    return Err(FlowError::ToolBoundary(format!(
                        "序号 {} 的工具事件引用了当前步骤未唯一声明的 call_id {call_id}",
                        record.seq
                    )));
                }
                let is_started = matches!(&record.event, Event::ToolStarted { .. });
                if is_started {
                    if answered_calls.contains(call_id) {
                        return Err(FlowError::ToolBoundary(format!(
                            "call_id {call_id} 已记录结果，不能再次 ToolStarted"
                        )));
                    }
                    if !started_calls.insert(call_id.clone()) {
                        return Err(FlowError::ToolBoundary(format!(
                            "call_id {call_id} 出现重复的 ToolStarted"
                        )));
                    }
                } else if !answered_calls.insert(call_id.clone()) {
                    return Err(FlowError::ToolBoundary(format!(
                        "call_id {call_id} 出现重复的工具结果"
                    )));
                }
            }
            Event::User(_) | Event::UserParts { .. } => {
                // 主输入、steer 和步骤附加消息都在已打开步骤内入账。没有 step
                // 字段的 User/UserParts 借此避免在闭步后被补进旧 turn；早期
                // 完全没有 StepStarted 的账本仍按原格式重放。
                if step_lifecycle_seen && active_step.is_none() {
                    return Err(FlowError::TurnBoundary(format!(
                            "序号 {} 的 User/UserParts 出现在活动步骤之外（active_turn={active_turn:?}）",
                            record.seq
                        )));
                }
                user_events.insert(record.seq, &record.event);
                if let Some(turn) = active_turn {
                    user_turns.insert(record.seq, turn);
                }
            }
            Event::Inbox(event) => {
                if let InboxEvent::Submitted { id, draft } = event {
                    // Agent 从首次提交起就把同一 id 写入 UserInput；开步后
                    // record_claimed_input 靠它决定是否写 EntryLinked。缺失或
                    // 错号会让重开后的外部提交退化成无关联的内部 User。
                    if draft.input.flow_id != Some(*id) {
                        return Err(FlowError::Invalid(
                            *id,
                            format!(
                                "Submitted 草稿的 flow_id 必须等于提交 id {id}，实际为 {:?}",
                                draft.input.flow_id
                            ),
                        ));
                    }
                }
                let linked = match event {
                    InboxEvent::EntryLinked { id, entry_seq, .. } => Some((*id, *entry_seq)),
                    InboxEvent::Settled {
                        id,
                        entry_seq: Some(entry_seq),
                        ..
                    } => Some((*id, *entry_seq)),
                    _ => None,
                };
                if let Some((id, entry_seq)) = linked {
                    // User 与 EntryLinked 同批且 User 在前；恢复补结算也只能引用
                    // 已存在的 User。缺失通常意味着错行、损坏或旧实现关联错位。
                    let Some(user_event) = user_events.get(&entry_seq) else {
                        return Err(FlowError::Invalid(
                            id,
                            format!("关联的用户条目 {entry_seq} 不存在或不是 User/UserParts"),
                        ));
                    };
                    if let InboxEvent::EntryLinked {
                        turn: Some(declared_turn),
                        ..
                    } = event
                    {
                        if Some(*declared_turn) != active_turn {
                            return Err(FlowError::Invalid(
                                    id,
                                    format!(
                                        "EntryLinked 声明 turn {declared_turn}，但活动 turn 为 {active_turn:?}"
                                    ),
                                ));
                        }
                    }
                    if matches!(event, InboxEvent::EntryLinked { .. }) {
                        let user_turn = user_turns.get(&entry_seq);
                        if user_turn != active_turn.as_ref() {
                            return Err(FlowError::Invalid(
                                    id,
                                    format!(
                                        "用户条目 {entry_seq} 所属 turn {user_turn:?} 与关联时的活动 turn {active_turn:?} 不一致"
                                    ),
                                ));
                        }
                    }
                    if let Some(owner) = entry_owners.get(&entry_seq) {
                        if *owner != id {
                            return Err(FlowError::Invalid(
                                    id,
                                    format!(
                                        "用户条目 {entry_seq} 已关联提交 {owner}，不能重复关联到提交 {id}"
                                    ),
                                ));
                        }
                    } else {
                        entry_owners.insert(entry_seq, id);
                    }
                    if let Some(submission) = flow.submissions.get(&id) {
                        let input = &submission.draft.input;
                        let matches = match (*user_event, input.images.is_empty()) {
                            (Event::User(text), true) => text == &input.text,
                            (Event::UserParts { text, images }, false) => {
                                text == &input.text && images == &input.images
                            }
                            _ => false,
                        };
                        if !matches {
                            return Err(FlowError::Invalid(
                                id,
                                format!("用户条目 {entry_seq} 与提交草稿的文本或图片不一致"),
                            ));
                        }
                    }
                }
                flow.apply_at(event, Some(record.ts_ms))?;
            }
            _ => {}
        }
        previous_assistant = matches!(record.event, Event::Assistant { .. }).then_some(record.seq);
    }
    Ok(flow)
}
