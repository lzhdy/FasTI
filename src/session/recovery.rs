//! 从已校验的会话事实推导恢复事件。这里不调用模型、工具或存储。
#[cfg(feature = "sqlite")]
use super::{Phase, RunState};
#[cfg(feature = "sqlite")]
use crate::contracts::StepCheckpointPhase;
use crate::contracts::{
    Event, InboxEvent, Record, RunRecovery, RunStateEvent, SettleOutcome, Stop, TurnEnd,
};
use crate::inbox_flow::{InboxFlow, UnsettledKind};
use std::collections::HashSet;

/// 最后的安全检查点是历史事实。中断收尾也结束活动步骤，但不能补造 Closed。
#[cfg(feature = "sqlite")]
pub(crate) fn advance_run(run: &mut RunState, event: &Event) {
    match event {
        Event::StepCheckpoint(point) => {
            run.turn = point.turn;
            run.step = point.step;
            run.phase = match point.phase {
                StepCheckpointPhase::Claimed => Phase::Claimed,
                StepCheckpointPhase::Closed => Phase::Idle,
            };
            run.end_reason = None;
        }
        Event::StepEnded { turn, step }
            if run.phase == Phase::Claimed && (run.turn, run.step) == (*turn, *step) =>
        {
            run.phase = Phase::Idle
        }
        _ => {}
    }
}

/// 旧版可能已落 StepEnded 却仍显示 Claimed。只修复与最后检查点完全匹配的残留。
#[cfg(feature = "sqlite")]
pub(crate) fn repair_closed_claim(run: &mut RunState, records: &[Record]) {
    if run.phase != Phase::Claimed {
        return;
    }
    let Some(index) = records
        .iter()
        .rposition(|r| matches!(r.event, Event::StepCheckpoint(_)))
    else {
        return;
    };
    if let Event::StepCheckpoint(point) = records[index].event {
        if point.phase == StepCheckpointPhase::Claimed
            && (point.turn, point.step) == (run.turn, run.step)
        {
            for record in &records[index + 1..] {
                advance_run(run, &record.event);
            }
        }
    }
}

pub(crate) fn pending_request(records: &[Record]) -> Option<RunRecovery> {
    for record in records.iter().rev() {
        match record.event {
            Event::RunState(RunStateEvent::Requested(request)) => return Some(request),
            Event::RunState(RunStateEvent::Recovered(_)) => break,
            _ => {}
        }
    }
    None
}

/// 恢复时沿用会话最大轮号。返回值依次为工具结果、步结束和轮结束。
pub(crate) fn close_open_calls(
    records: &[Record],
    recovery: Option<RunRecovery>,
) -> (u64, Vec<Event>) {
    let mut events = Vec::new();
    let mut order = Vec::new();
    let mut started = HashSet::new();
    let mut answered = HashSet::new();
    let mut open_turn: Option<u64> = None;
    let mut open_step: Option<(u64, u64)> = None;
    let mut max_turn = 0u64;

    for record in records {
        match &record.event {
            // 流出中断的残片调用从未派发，不补闭合结果；
            // 只有进入工具批次或已开始执行的调用才需要恢复。
            Event::Assistant { calls, stop, .. } if *stop != Stop::Aborted => {
                for call in calls {
                    if !order.contains(&call.id) {
                        order.push(call.id.clone());
                    }
                }
            }
            Event::ToolStarted { call_id } if order.contains(call_id) => {
                started.insert(call_id.clone());
            }
            Event::ToolResult { call_id, .. } if order.contains(call_id) => {
                answered.insert(call_id.clone());
            }
            Event::TurnStarted { turn } => {
                max_turn = max_turn.max(*turn);
                open_turn = Some(*turn);
                open_step = None;
                order.clear();
                started.clear();
                answered.clear();
            }
            Event::StepStarted { turn, step } if open_turn == Some(*turn) => {
                open_step = Some((*turn, *step));
            }
            Event::StepEnded { turn, step } if open_step == Some((*turn, *step)) => {
                open_step = None;
                // 已闭合 step 的调用不再参与尾部恢复；否则跨 step 复用的
                // call_id 会让 answered 集合误吞当前未闭合调用。
                order.clear();
                started.clear();
                answered.clear();
            }
            Event::TurnEnded { turn, .. } => {
                max_turn = max_turn.max(*turn);
                open_turn = None;
                open_step = None;
                order.clear();
                started.clear();
                answered.clear();
            }
            _ => {}
        }
    }

    for call_id in order {
        if answered.contains(&call_id) {
            continue;
        }
        let (code, message) = if started.contains(&call_id) {
            (
                "TOOL_OUTCOME_UNKNOWN",
                "工具可能已执行，但结果在中断中丢失；不自动重放，交由模型或用户确认",
            )
        } else {
            ("TOOL_NOT_STARTED", "工具未启动即中断，可安全重试")
        };
        events.push(Event::ToolResult {
            call_id,
            is_error: true,
            content: format!("[{code}] {message}"),
        });
    }

    // 工具结果先闭合，再补步边界，最后结束崩溃时仍打开的轮次。顺序对齐 DSH
    // step/end 的 finally 先于 turn/end 的外层 finally（agent.ts:373-375,407-410，
    // 参考源码 HEAD d87fa15）。
    if let Some((turn, step)) = open_step {
        events.push(Event::StepEnded { turn, step });
    }
    if let Some(turn) = open_turn {
        let reason = match recovery {
            Some(RunRecovery::Abort(source)) => TurnEnd::Aborted { source },
            Some(RunRecovery::Restart) => TurnEnd::Restarted,
            None => TurnEnd::Interrupted,
        };
        events.push(Event::TurnEnded { turn, reason });
    }

    (max_turn, events)
}

/// 未开步的认领按原序退回，已开步的只做保守结算，不能重复外部副作用。
pub(crate) fn restore_inbox(
    flow: &InboxFlow,
    recovery: Option<RunRecovery>,
    events: &mut Vec<Event>,
) {
    if flow.has_unopened_claim() {
        events.push(Event::Inbox(InboxEvent::ReturnClaimed));
    }
    let reason = match recovery {
        Some(RunRecovery::Abort(_)) => "aborted",
        Some(RunRecovery::Restart) => "restarted",
        None => "interrupted",
    };
    for (id, kind) in flow.unsettled() {
        if kind == UnsettledKind::ClaimAfterStep {
            events.push(Event::Inbox(InboxEvent::Settled {
                id,
                outcome: SettleOutcome::Unanswered {
                    reason: reason.into(),
                },
                entry_seq: flow.submissions[&id].entry_seq,
            }));
        }
    }
}
