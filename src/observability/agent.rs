//! Agent LoopSink 到开放事实契约的映射。每个 Agent 独占一份可变运行位置，
//! 多 Agent / 并发工具不共享“当前 Step”。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value};

use crate::contracts::{
    Event, InboxEvent, LoopEvent, ModelAttemptEnd, QueueMode, RunOrigin, StepCheckpointPhase, Stop,
    ToolExecutionEnd, ToolFact, TurnEnd,
};
use crate::inbox_flow::InboxFlow;
use crate::ledger::TurnHistory;
use crate::ports::LoopSink;

use super::facts::ErrorDetail;
use super::{new_operation_id, FactEvent, Observation, Source};

#[derive(Default)]
struct TurnState {
    operation_id: String,
    submission_ids: Vec<u64>,
    origin: Option<RunOrigin>,
}

#[derive(Default)]
struct StepState {
    operation_id: String,
    requests: HashMap<u64, String>,
    active_request: Option<u64>,
    tools: HashMap<String, String>,
}

#[derive(Default)]
struct RunState {
    run_id: String,
    origin: Option<RunOrigin>,
    turns: HashMap<u64, TurnState>,
    steps: HashMap<(u64, u64), StepState>,
    active_turn: Option<u64>,
    active_step: Option<(u64, u64)>,
}

#[derive(Clone)]
struct SubmissionCausation {
    request_id: String,
    origin: Option<RunOrigin>,
}

#[derive(Default)]
struct TraceState {
    run: Option<RunState>,
    submissions: HashMap<u64, SubmissionCausation>,
}

struct Sources {
    observation: Observation,
    instance: String,
    sources: Mutex<HashMap<String, Source>>,
}

impl Sources {
    fn get(&self, module: &str) -> Source {
        let mut sources = self.sources.lock().expect("观察来源锁中毒");
        sources
            .entry(module.to_string())
            .or_insert_with(|| self.observation.source(module, self.instance.clone()))
            .clone()
    }
}

/// 一个 Agent 实例的观察出口；可 Clone 给工具目录等生命周期来源。
#[derive(Clone)]
pub struct AgentObservation {
    observation: Observation,
    session_id: String,
    instance: String,
    trace: Arc<Mutex<TraceState>>,
    sources: Arc<Sources>,
}

/// 语义明确的别名：可直接装入 `Agent::add_loop_sink`。
pub type ObservedLoopSink = AgentObservation;

impl AgentObservation {
    pub(crate) fn new(observation: Observation, session_id: String) -> Self {
        let instance = new_operation_id("agent-instance");
        let sources = Arc::new(Sources {
            observation: observation.clone(),
            instance: instance.clone(),
            sources: Mutex::new(HashMap::new()),
        });
        Self {
            observation,
            session_id,
            instance,
            trace: Arc::new(Mutex::new(TraceState::default())),
            sources,
        }
    }

    pub fn into_sink(self) -> Box<dyn LoopSink> {
        Box::new(self)
    }

    pub(crate) fn emit(
        &self,
        module: &str,
        mut event: FactEvent,
        turn: Option<u64>,
        step: Option<u64>,
    ) {
        event.session_id = Some(self.session_id.clone());
        let trace = self.trace.lock().expect("观察运行轨迹锁中毒");
        if let Some(run) = trace.run.as_ref() {
            event.run_id = Some(run.run_id.clone());
            if let Some(turn_no) = turn {
                event.turn = Some(turn_no);
            }
            if let Some(step_no) = step {
                event.step = Some(step_no);
            }
            if event.parent_id.is_none() {
                if let Some(step_no) = step {
                    let turn_no = turn.unwrap_or_default();
                    event.parent_id = run
                        .steps
                        .get(&(turn_no, step_no))
                        .map(|step| step.operation_id.clone())
                        .or_else(|| {
                            turn.and_then(|turn| run.turns.get(&turn))
                                .map(|turn| turn.operation_id.clone())
                        });
                } else if let Some(turn_no) = turn {
                    event.parent_id = run
                        .turns
                        .get(&turn_no)
                        .map(|turn| turn.operation_id.clone());
                }
            }
            if let Some(turn_no) = turn {
                if let Some(turn_state) = run.turns.get(&turn_no) {
                    if !turn_state.submission_ids.is_empty() {
                        event
                            .data
                            .entry("submission_ids".to_string())
                            .or_insert_with(|| {
                                Value::Array(
                                    turn_state
                                        .submission_ids
                                        .iter()
                                        .map(|id| Value::from(*id))
                                        .collect(),
                                )
                            });
                    }
                    if event.caused_by.is_none() {
                        if let Some(origin) = &turn_state.origin {
                            event.caused_by = Some(origin.caused_by.clone());
                        }
                    }
                }
            }
        }
        drop(trace);
        self.sources.get(module).emit(event);
    }

    fn start_run(&self, origin: Option<&RunOrigin>) {
        let run_id = new_operation_id("run");
        let state = RunState {
            run_id: run_id.clone(),
            origin: origin.cloned(),
            ..RunState::default()
        };
        {
            let mut trace = self.trace.lock().expect("观察运行轨迹锁中毒");
            trace.run = Some(state);
        }
        let mut event = FactEvent::new("run.started", "started")
            .operation(run_id.clone())
            .data("agent_instance", self.instance.clone());
        event.run_id = Some(run_id);
        event.session_id = Some(self.session_id.clone());
        if let Some(origin) = origin {
            event.caused_by = Some(origin.caused_by.clone());
            event.parent_id = origin.parent_id.clone();
        }
        self.sources.get("agent").emit(event);
    }

    fn end_run(&self, reason: &TurnEnd) {
        let (run_id, origin) = {
            let mut trace = self.trace.lock().expect("观察运行轨迹锁中毒");
            let Some(run) = trace.run.take() else {
                return;
            };
            (run.run_id, run.origin)
        };
        let (status, error) = turn_end(reason);
        let mut event = FactEvent::new("run.ended", status)
            .operation(run_id.clone())
            .data("reason", status);
        event.run_id = Some(run_id);
        event.session_id = Some(self.session_id.clone());
        event.caused_by = origin.map(|origin| origin.caused_by);
        event.error = error;
        self.sources.get("agent").emit(event);
    }

    fn ensure_turn(run: &mut RunState, turn: u64) -> String {
        run.turns
            .entry(turn)
            .or_insert_with(|| TurnState {
                operation_id: format!("{}:turn:{turn}", run.run_id),
                ..TurnState::default()
            })
            .operation_id
            .clone()
    }

    fn ensure_step(run: &mut RunState, turn: u64, step: u64) -> String {
        let turn_op = Self::ensure_turn(run, turn);
        run.steps
            .entry((turn, step))
            .or_insert_with(|| StepState {
                operation_id: format!("{turn_op}:step:{step}"),
                ..StepState::default()
            })
            .operation_id
            .clone()
    }

    fn on_recorded(&self, seq: u64, event: &Event) {
        let explicit = event_position(event);
        let (turn, step): (Option<u64>, Option<u64>) = match explicit {
            Some(position) => position,
            None => {
                let trace = self.trace.lock().expect("观察运行轨迹锁中毒");
                trace
                    .run
                    .as_ref()
                    .and_then(|run| {
                        run.active_step
                            .map(|(turn, step)| (Some(turn), Some(step)))
                            .or_else(|| run.active_turn.map(|turn| (Some(turn), None)))
                    })
                    .unwrap_or((None, None))
            }
        };

        // 先维护状态并取得稳定操作 id，再发具体事实。
        let mut operation = None;
        let mut parent = None;
        let mut call_id = None;
        let mut request_id = None;
        let mut attempt = None;
        {
            let mut trace = self.trace.lock().expect("观察运行轨迹锁中毒");
            if let Event::Inbox(InboxEvent::Submitted { id, draft }) = event {
                trace.submissions.insert(
                    *id,
                    SubmissionCausation {
                        request_id: draft.request_id.clone(),
                        origin: submission_origin(&draft.input),
                    },
                );
            }
            if let Some(run) = trace.run.as_mut() {
                if let Some(turn_no) = turn {
                    let turn_op = Self::ensure_turn(run, turn_no);
                    operation = Some(turn_op.clone());
                    parent = Some(run.run_id.clone());
                    if let Some(step_no) = step.filter(|_| {
                        !matches!(event, Event::TurnStarted { .. } | Event::TurnEnded { .. })
                    }) {
                        let step_op = Self::ensure_step(run, turn_no, step_no);
                        operation = Some(step_op.clone());
                        parent = Some(turn_op);
                        if let Some(step_state) = run.steps.get(&(turn_no, step_no)) {
                            request_id = step_state.active_request;
                        }
                    }
                }
                match event {
                    Event::TurnStarted { turn } => run.active_turn = Some(*turn),
                    Event::StepStarted { turn, step } => {
                        Self::ensure_step(run, *turn, *step);
                        run.active_step = Some((*turn, *step));
                    }
                    Event::StepEnded { turn, step } => {
                        run.active_step = None;
                        if let Some(state) = run.steps.get_mut(&(*turn, *step)) {
                            state.active_request = None;
                        }
                    }
                    Event::TurnEnded { .. } => {
                        run.active_step = None;
                        run.active_turn = None;
                    }
                    Event::ToolStarted { call_id: id } | Event::ToolResult { call_id: id, .. } => {
                        call_id = Some(id.clone());
                        if let Some((turn_no, step_no)) = run.active_step {
                            if let Some(step_state) = run.steps.get_mut(&(turn_no, step_no)) {
                                let tool_op = step_state
                                    .tools
                                    .entry(id.clone())
                                    .or_insert_with(|| {
                                        format!("{}:tool:{id}", step_state.operation_id)
                                    })
                                    .clone();
                                operation = Some(tool_op);
                                parent = Some(step_state.operation_id.clone());
                            }
                        }
                    }
                    Event::RetryScheduled { attempt: n, .. } => attempt = Some(*n),
                    _ => {}
                }
            }
        }

        let variant = event_variant(event);
        let generic = FactEvent::new("ledger.record.committed", "committed")
            .operation(format!(
                "{}:ledger:{seq}",
                operation.clone().unwrap_or_else(|| "run".into())
            ))
            .data("ledger_seq", seq)
            .data("event", variant);
        let mut generic = generic;
        generic.parent_id = parent.clone();
        generic.call_id = call_id.clone();
        generic.request_id = request_id;
        generic.attempt = attempt;
        self.emit("session", generic, turn, step);

        match event {
            Event::Inbox(inbox) => self.on_inbox(inbox, seq),
            Event::User(text) => {
                let event = FactEvent::new("session.user_input.committed", "committed")
                    .data("ledger_seq", seq)
                    .data("text_bytes", text.len());
                self.emit("session", event, turn, step);
            }
            Event::UserParts { text, images } => {
                let event = FactEvent::new("session.user_input.committed", "committed")
                    .data("ledger_seq", seq)
                    .data("text_bytes", text.len())
                    .data("image_count", images.len());
                self.emit("session", event, turn, step);
            }
            Event::Assistant { calls, stop, .. } => {
                let status = match stop {
                    Stop::Completed => "committed",
                    Stop::MaxTokens => "length",
                    Stop::ToolCalls => "tool_calls",
                    Stop::Aborted => "aborted",
                };
                let calls: Vec<Value> = calls
                    .iter()
                    .map(|call| serde_json::json!({"call_id": call.id, "name": call.name}))
                    .collect();
                let event = FactEvent::new("model.reply.committed", status)
                    .data("ledger_seq", seq)
                    .data("stop", format!("{stop:?}"))
                    .data("calls", calls);
                self.emit("model", event, turn, step);
            }
            Event::ModelUsage {
                assistant_seq,
                usage,
            } => {
                let usage = serde_json::to_value(usage).unwrap_or(Value::Null);
                let event = FactEvent::new("model.usage.committed", "committed")
                    .data("ledger_seq", seq)
                    .data("assistant_seq", *assistant_seq)
                    .data("usage", usage);
                self.emit("model", event, turn, step);
            }
            Event::ToolStarted { call_id } => {
                let event = FactEvent::new("tool.call.started", "started")
                    .operation(
                        operation
                            .clone()
                            .unwrap_or_else(|| format!("tool:{call_id}")),
                    )
                    .parent(parent.clone().unwrap_or_default())
                    .data("ledger_seq", seq);
                let mut event = event;
                event.call_id = Some(call_id.clone());
                self.emit("tool", event, turn, step);
            }
            Event::ToolResult {
                call_id, is_error, ..
            } => {
                let status = if *is_error { "error" } else { "ok" };
                let event = FactEvent::new("tool.call.committed", status)
                    .operation(
                        operation
                            .clone()
                            .unwrap_or_else(|| format!("tool:{call_id}")),
                    )
                    .parent(parent.clone().unwrap_or_default())
                    .data("ledger_seq", seq);
                let mut event = event;
                event.call_id = Some(call_id.clone());
                if *is_error {
                    event.error = Some(ErrorDetail::message("工具返回错误；正文未纳入观察记录"));
                }
                self.emit("tool", event, turn, step);
                self.close_tool(call_id);
            }
            Event::RetryScheduled {
                attempt,
                delay_ms,
                code,
            } => {
                let event = FactEvent::new("model.retry_scheduled", "waiting")
                    .data("ledger_seq", seq)
                    .data("attempt", *attempt)
                    .data("delay_ms", *delay_ms)
                    .data("code", format!("{code:?}"));
                let mut event = event;
                event.request_id = request_id;
                self.emit("model", event, turn, step);
            }
            Event::TurnStarted { turn: turn_no } => {
                let event = FactEvent::new("turn.started", "started")
                    .operation(operation.clone().unwrap_or_default())
                    .parent(parent.clone().unwrap_or_default())
                    .data("turn", *turn_no)
                    .data("ledger_seq", seq);
                self.emit("agent", event, Some(*turn_no), None);
            }
            Event::TurnEnded {
                turn: turn_no,
                reason,
            } => {
                let (status, error) = turn_end(reason);
                let mut event = FactEvent::new("turn.ended", status)
                    .operation(operation.clone().unwrap_or_default())
                    .parent(parent.clone().unwrap_or_default())
                    .data("turn", *turn_no)
                    .data("reason", status)
                    .data("ledger_seq", seq);
                event.error = error;
                self.emit("agent", event, Some(*turn_no), None);
            }
            Event::StepStarted {
                turn: turn_no,
                step: step_no,
            } => {
                let event = FactEvent::new("step.started", "started")
                    .operation(operation.clone().unwrap_or_default())
                    .parent(parent.clone().unwrap_or_default())
                    .data("ledger_seq", seq);
                self.emit("agent", event, Some(*turn_no), Some(*step_no));
            }
            Event::StepEnded {
                turn: turn_no,
                step: step_no,
            } => {
                let event = FactEvent::new("step.ended", "committed")
                    .operation(operation.clone().unwrap_or_default())
                    .parent(parent.clone().unwrap_or_default())
                    .data("ledger_seq", seq);
                self.emit("agent", event, Some(*turn_no), Some(*step_no));
                self.clear_step(*turn_no, *step_no, false);
            }
            Event::Compaction { up_to_seq, .. } => {
                let event = FactEvent::new("context.compaction.committed", "committed")
                    .data("ledger_seq", seq)
                    .data("up_to_seq", *up_to_seq);
                self.emit("context", event, turn, step);
            }
            Event::ToolCatalogChanged { added, removed, .. } => {
                let event = FactEvent::new("tool.catalog.changed", "committed")
                    .data("ledger_seq", seq)
                    .data("added", added.clone())
                    .data("removed", removed.clone());
                self.emit("tool", event, turn, step);
            }
            Event::RuntimeContext { .. } | Event::InjectedContext { .. } => {
                let event = FactEvent::new("context.projection.committed", "committed")
                    .data("ledger_seq", seq);
                self.emit("context", event, turn, step);
            }
            Event::StepCheckpoint(checkpoint) => {
                let phase = match checkpoint.phase {
                    StepCheckpointPhase::Claimed => "claimed",
                    StepCheckpointPhase::Closed => "closed",
                };
                let event = FactEvent::new("step.checkpoint.committed", "committed")
                    .data("ledger_seq", seq)
                    .data("phase", phase);
                self.emit("agent", event, turn, step);
            }
            Event::RunState(run_state) => {
                let event = FactEvent::new("run.state.committed", "committed")
                    .data("ledger_seq", seq)
                    .data(
                        "state",
                        format!("{run_state:?}")
                            .split('(')
                            .next()
                            .unwrap_or("run_state"),
                    );
                self.emit("agent", event, None, None);
            }
        }
    }

    fn on_inbox(&self, inbox: &InboxEvent, seq: u64) {
        let (kind, status, data, submission_id, request_id) = match inbox {
            InboxEvent::Submitted { id, draft } => {
                let mut data = Map::new();
                data.insert("submission_id".into(), Value::from(*id));
                data.insert("ledger_seq".into(), Value::from(seq));
                data.insert(
                    "mode".into(),
                    Value::from(match draft.mode {
                        QueueMode::Steer => "steer",
                        QueueMode::FollowUp => "follow_up",
                    }),
                );
                if let Some(source) = &draft.source {
                    data.insert("source".into(), Value::from(source.clone()));
                }
                data.insert("text_bytes".into(), Value::from(draft.input.text.len()));
                data.insert("image_count".into(), Value::from(draft.input.images.len()));
                (
                    "session.submission.submitted",
                    "committed",
                    data,
                    Some(*id),
                    Some(draft.request_id.clone()),
                )
            }
            InboxEvent::Claimed { ids } => (
                "session.submission.claimed",
                "claimed",
                serde_json::json!({"ids": ids, "ledger_seq": seq})
                    .as_object()
                    .expect("object")
                    .clone(),
                ids.first().copied(),
                None,
            ),
            InboxEvent::StepOpened => (
                "session.submission.step_opened",
                "opened",
                Map::from_iter([("ledger_seq".into(), Value::from(seq))]),
                None,
                None,
            ),
            InboxEvent::ReturnClaimed => (
                "session.submission.returned",
                "returned",
                Map::from_iter([("ledger_seq".into(), Value::from(seq))]),
                None,
                None,
            ),
            InboxEvent::EntryLinked { id, entry_seq, .. } => (
                "session.submission.entry_linked",
                "linked",
                serde_json::json!({"submission_id": id, "entry_seq": entry_seq, "ledger_seq": seq})
                    .as_object()
                    .expect("object")
                    .clone(),
                Some(*id),
                None,
            ),
            InboxEvent::Settled {
                id,
                outcome,
                entry_seq,
            } => {
                let outcome_name = match outcome {
                    crate::contracts::SettleOutcome::Answered => "answered",
                    crate::contracts::SettleOutcome::Done => "done",
                    crate::contracts::SettleOutcome::Unanswered { .. } => "unanswered",
                };
                (
                    "session.submission.settled",
                    outcome_name,
                    serde_json::json!({
                        "submission_id": id,
                        "outcome": outcome_name,
                        "entry_seq": entry_seq,
                        "ledger_seq": seq,
                    })
                    .as_object()
                    .expect("object")
                    .clone(),
                    Some(*id),
                    None,
                )
            }
            InboxEvent::Withdrawn { id, .. } => (
                "session.submission.withdrawn",
                "withdrawn",
                serde_json::json!({"submission_id": id, "ledger_seq": seq})
                    .as_object()
                    .expect("object")
                    .clone(),
                Some(*id),
                None,
            ),
        };
        let operation_id = submission_id
            .map(|id| format!("submission:{id}"))
            .unwrap_or_else(|| format!("inbox:{seq}"));
        let mut event = FactEvent::new(kind, status)
            .operation(operation_id)
            .data("ledger_seq", seq);
        event.data = data;
        let saved = submission_id.and_then(|id| {
            self.trace
                .lock()
                .expect("观察运行轨迹锁中毒")
                .submissions
                .get(&id)
                .cloned()
        });
        let request_id =
            request_id.or_else(|| saved.as_ref().map(|saved| saved.request_id.clone()));
        if event.caused_by.is_none() {
            if let Some(origin) = saved.as_ref().and_then(|saved| saved.origin.as_ref()) {
                event.caused_by = Some(origin.caused_by.clone());
            }
        }
        if let Some(request_id) = request_id {
            event.data.insert("request_id".into(), request_id.into());
        }
        self.emit("session", event, None, None);
    }

    fn close_tool(&self, call_id: &str) {
        let mut trace = self.trace.lock().expect("观察运行轨迹锁中毒");
        if let Some(run) = trace.run.as_mut() {
            if let Some((turn, step)) = run.active_step {
                if let Some(state) = run.steps.get_mut(&(turn, step)) {
                    state.tools.remove(call_id);
                }
            }
        }
    }

    fn clear_step(&self, turn: u64, step: u64, remove: bool) {
        let mut trace = self.trace.lock().expect("观察运行轨迹锁中毒");
        if let Some(run) = trace.run.as_mut() {
            if remove {
                run.steps.remove(&(turn, step));
            } else if let Some(state) = run.steps.get_mut(&(turn, step)) {
                state.active_request = None;
            }
        }
    }

    fn request_operation(
        &self,
        turn: u64,
        step: u64,
        request_id: u64,
        attempt: u32,
        model: Option<&str>,
    ) -> (String, String, bool) {
        let mut trace = self.trace.lock().expect("观察运行轨迹锁中毒");
        let run = trace.run.as_mut().expect("model callback requires run");
        let step_op = Self::ensure_step(run, turn, step);
        let state = run.steps.get_mut(&(turn, step)).expect("step inserted");
        let new_request = !state.requests.contains_key(&request_id);
        let request_op = state
            .requests
            .entry(request_id)
            .or_insert_with(|| format!("{step_op}:request:{request_id}"))
            .clone();
        state.active_request = Some(request_id);
        let attempt_op = format!("{request_op}:attempt:{attempt}");
        let _ = model;
        (request_op, attempt_op, new_request)
    }

    fn tool_operation(&self, turn: u64, step: u64, call_id: &str) -> String {
        let mut trace = self.trace.lock().expect("观察运行轨迹锁中毒");
        let run = trace.run.as_mut().expect("tool callback requires run");
        let step_op = Self::ensure_step(run, turn, step);
        let state = run.steps.get_mut(&(turn, step)).expect("step inserted");
        state
            .tools
            .entry(call_id.to_string())
            .or_insert_with(|| format!("{step_op}:tool:{call_id}"))
            .clone()
    }
}

impl LoopSink for AgentObservation {
    fn on_loop_event(&mut self, event: &LoopEvent) {
        match event {
            LoopEvent::RunStarted => {
                if self.trace.lock().expect("观察运行轨迹锁中毒").run.is_none() {
                    self.start_run(None);
                }
            }
            LoopEvent::RunEnded { reason } => self.end_run(reason),
            LoopEvent::Recorded { seq, event, .. } => self.on_recorded(*seq, event),
            LoopEvent::ModelToolCallStart {
                turn,
                step,
                index,
                call_id,
                name,
            } => {
                let event = FactEvent::new("model.tool_call.started", "streaming")
                    .data("index", *index)
                    .data("call_id", call_id.clone())
                    .data("name", name.clone());
                let mut event = event;
                event.call_id = call_id.clone();
                self.emit("model", event, Some(*turn), Some(*step));
            }
            LoopEvent::ModelToolCallEnd {
                turn,
                step,
                index,
                call,
            } => {
                let event = FactEvent::new("model.tool_call.complete", "complete")
                    .data("index", *index)
                    .data("name", call.name.clone());
                let mut event = event;
                event.call_id = Some(call.id.clone());
                self.emit("model", event, Some(*turn), Some(*step));
            }
            // 文本、思考和参数增量可能包含会话正文，默认完全不记录。
            LoopEvent::ModelTextDelta { .. }
            | LoopEvent::ModelThinkingDelta { .. }
            | LoopEvent::ModelToolCallArgumentsDelta { .. }
            | LoopEvent::ToolProgress { .. } => {}
        }
    }

    fn on_turn_started(&mut self, turn: u64, flow: &InboxFlow, claimed_ids: &[u64]) {
        let mut single_origin = None;
        if claimed_ids.len() == 1 {
            if let Some(id) = claimed_ids.first() {
                if let Some(submission) = flow.submissions.get(id) {
                    let origin = submission_origin(&submission.draft.input);
                    self.trace
                        .lock()
                        .expect("观察运行轨迹锁中毒")
                        .submissions
                        .insert(
                            *id,
                            SubmissionCausation {
                                request_id: submission.draft.request_id.clone(),
                                origin: origin.clone(),
                            },
                        );
                    single_origin = origin;
                }
            }
        } else {
            let mut trace = self.trace.lock().expect("观察运行轨迹锁中毒");
            for id in claimed_ids {
                if let Some(submission) = flow.submissions.get(id) {
                    trace.submissions.insert(
                        *id,
                        SubmissionCausation {
                            request_id: submission.draft.request_id.clone(),
                            origin: submission_origin(&submission.draft.input),
                        },
                    );
                }
            }
        }
        let mut trace = self.trace.lock().expect("观察运行轨迹锁中毒");
        if let Some(run) = trace.run.as_mut() {
            let turn_op = Self::ensure_turn(run, turn);
            let _ = turn_op;
            let state = run.turns.get_mut(&turn).expect("turn inserted");
            state.submission_ids = claimed_ids.to_vec();
            state.origin = single_origin.clone();
            if run.origin.is_none() {
                run.origin = single_origin;
            }
        }
    }

    fn on_turn_ended(&mut self, _flow: &InboxFlow, claimed_ids: &[u64], _history: &TurnHistory) {
        let event =
            FactEvent::new("turn.settled", "settled").data("claimed_ids", claimed_ids.to_vec());
        self.emit("agent", event, None, None);
    }

    fn on_run_started(&mut self, origin: Option<&RunOrigin>) {
        self.start_run(origin);
    }

    fn on_model_attempt_started(
        &mut self,
        turn: u64,
        step: u64,
        request_id: u64,
        attempt: u32,
        model: Option<&str>,
    ) {
        if self.trace.lock().expect("观察运行轨迹锁中毒").run.is_none() {
            self.start_run(None);
        }
        let (request_op, attempt_op, new_request) =
            self.request_operation(turn, step, request_id, attempt, model);
        if new_request {
            let request = FactEvent::new("model.request.started", "started")
                .operation(request_op.clone())
                .data("request_id", request_id)
                .data("model", model);
            let mut request = request;
            request.request_id = Some(request_id);
            self.emit("model", request, Some(turn), Some(step));
        }

        let mut event = FactEvent::new("model.attempt.started", "started")
            .operation(attempt_op)
            .parent(request_op)
            .data("request_id", request_id)
            .data("model", model);
        event.request_id = Some(request_id);
        event.attempt = Some(attempt);
        self.emit("model", event, Some(turn), Some(step));
    }

    fn on_model_attempt_ended(
        &mut self,
        turn: u64,
        step: u64,
        request_id: u64,
        attempt: u32,
        end: &ModelAttemptEnd,
    ) {
        let (request_op, attempt_op, _) =
            self.request_operation(turn, step, request_id, attempt, None);
        let (status, error) = match &end.error {
            Some(error) => (
                "error",
                Some(ErrorDetail::new(
                    format!("{:?}", error.code),
                    error.message.clone(),
                )),
            ),
            None => match end.stop.as_ref() {
                Some(Stop::Aborted) => ("aborted", None),
                Some(Stop::MaxTokens) => ("length", None),
                _ => ("ok", None),
            },
        };
        let usage = end
            .usage
            .as_ref()
            .and_then(|usage| serde_json::to_value(usage).ok());
        let mut event = FactEvent::new("model.attempt.ended", status)
            .operation(attempt_op)
            .parent(request_op)
            .data("request_id", request_id)
            .data("duration_ms", end.duration_ms)
            .data("output_started", end.output_started)
            .data("stop", end.stop.as_ref().map(|stop| format!("{stop:?}")))
            .data("usage", usage);
        event.request_id = Some(request_id);
        event.attempt = Some(attempt);
        event.error = error;
        self.emit("model", event, Some(turn), Some(step));
    }

    fn on_tool_execution_started(
        &mut self,
        turn: u64,
        step: u64,
        call_id: &str,
        name: &str,
        version: Option<&str>,
    ) {
        let operation = self.tool_operation(turn, step, call_id);
        let mut event = FactEvent::new("tool.execution.started", "started")
            .operation(operation)
            .data("name", name)
            .data("version", version);
        event.call_id = Some(call_id.to_string());
        self.emit("tool", event, Some(turn), Some(step));
    }

    fn on_tool_execution_ended(
        &mut self,
        turn: u64,
        step: u64,
        call_id: &str,
        end: &ToolExecutionEnd,
    ) {
        let operation = self.tool_operation(turn, step, call_id);
        let status = if end.outcome_unknown {
            "unknown"
        } else if end.is_error {
            "error"
        } else {
            "ok"
        };
        let mut event = FactEvent::new("tool.execution.ended", status)
            .operation(operation)
            .data("duration_ms", end.duration_ms)
            .data("terminate", end.terminate)
            .data("outcome_unknown", end.outcome_unknown)
            .data("output_bytes", end.output_bytes)
            .data("context_bytes", end.context_bytes);
        event.call_id = Some(call_id.to_string());
        event.error = end.error.clone().map(ErrorDetail::message);
        self.emit("tool", event, Some(turn), Some(step));
    }

    fn on_tool_prepare_failed(
        &mut self,
        turn: u64,
        step: u64,
        call_id: &str,
        name: &str,
        reason: &str,
    ) {
        let operation = self.tool_operation(turn, step, call_id);
        let mut event = FactEvent::new("tool.execution.skipped", "skipped")
            .operation(operation)
            .data("name", name);
        event.call_id = Some(call_id.to_string());
        event.error = Some(ErrorDetail::message(reason));
        self.emit("tool", event, Some(turn), Some(step));
    }

    fn on_tool_fact(&mut self, turn: u64, step: u64, call_id: &str, fact: &ToolFact) {
        let parent = self.tool_operation(turn, step, call_id);
        let internal_call_id = fact
            .data
            .get("call_id")
            .and_then(Value::as_str)
            .unwrap_or(call_id)
            .to_string();
        let mut event = FactEvent::new(fact.kind.clone(), fact.status.clone())
            .operation(self.tool_operation(turn, step, &internal_call_id))
            .parent(parent);
        event.data = fact.data.clone();
        event
            .data
            .insert("parent_call_id".into(), Value::from(call_id));
        event.call_id = Some(internal_call_id);
        event.error = fact.error.clone().map(ErrorDetail::message);
        self.emit("tool", event, Some(turn), Some(step));
    }

    fn on_session_read(&mut self, turn: u64, step: u64, kind: &str, count: usize) {
        if !self.observation.inner.config.record_session_reads {
            return;
        }
        let event = FactEvent::new("session.read", "ok")
            .operation(new_operation_id("session-read"))
            .data("kind", kind)
            .data("message_count", count);
        self.emit("session", event, Some(turn), Some(step));
    }

    fn on_storage_error(&mut self, error: &std::io::Error) {
        let event = FactEvent::new("session.commit.failed", "error").error(ErrorDetail::new(
            format!("{:?}", error.kind()),
            error.to_string(),
        ));
        let (turn, step) = self.active_position();
        self.emit("session", event, turn, step);
    }

    fn on_recovery_completed(
        &mut self,
        resume: bool,
        cold_start: bool,
        max_turn: u64,
        event_count: usize,
    ) {
        let event = FactEvent::new("session.recovery.completed", "ok")
            .operation(new_operation_id("recovery"))
            .data("resume", resume)
            .data("cold_start", cold_start)
            .data("max_turn", max_turn)
            .data("event_count", event_count);
        self.emit("session", event, None, None);
    }

    fn on_compaction_started(&mut self, turn: u64, step: u64, phase: &str) {
        let event = FactEvent::new("context.compaction.started", "started").data("phase", phase);
        self.emit("context", event, Some(turn), Some(step));
    }

    fn on_compaction_usage(
        &mut self,
        turn: u64,
        step: u64,
        phase: &str,
        usage: &crate::contracts::Usage,
    ) {
        let event = FactEvent::new("context.compaction.usage", "measured")
            .data("phase", phase)
            .data("usage", serde_json::to_value(usage).ok());
        self.emit("context", event, Some(turn), Some(step));
    }

    fn on_compaction(
        &mut self,
        turn: u64,
        step: u64,
        phase: &str,
        committed: bool,
        cancelled: bool,
        error: Option<String>,
    ) {
        let status = if cancelled {
            "cancelled"
        } else if error.is_some() {
            "error"
        } else if committed {
            "committed"
        } else {
            "no_checkpoint"
        };
        let mut event = FactEvent::new("context.compaction.finished", status)
            .data("phase", phase)
            .data("committed", committed)
            .data("cancelled", cancelled);
        if let Some(error) = error {
            event.error = Some(ErrorDetail::message(error));
        }
        self.emit("context", event, Some(turn), Some(step));
    }
}

impl AgentObservation {
    pub(crate) fn active_position(&self) -> (Option<u64>, Option<u64>) {
        let trace = self.trace.lock().expect("观察运行轨迹锁中毒");
        let run = trace.run.as_ref();
        (
            run.and_then(|run| run.active_turn),
            run.and_then(|run| run.active_step.map(|(_, step)| step)),
        )
    }
}

fn submission_origin(input: &crate::contracts::UserInput) -> Option<RunOrigin> {
    input.caused_by.as_ref().map(|caused_by| RunOrigin {
        caused_by: caused_by.clone(),
        parent_id: input.parent_id.clone(),
    })
}

fn explicit_position(event: &Event) -> Option<(Option<u64>, Option<u64>)> {
    match event {
        Event::TurnStarted { turn } => Some((Some(*turn), None)),
        Event::TurnEnded { turn, .. } => Some((Some(*turn), None)),
        Event::StepStarted { turn, step } | Event::StepEnded { turn, step } => {
            Some((Some(*turn), Some(*step)))
        }
        Event::ToolCatalogChanged { turn, step, .. } => Some((Some(*turn), Some(*step))),
        Event::RuntimeContext { turn, .. } | Event::InjectedContext { turn, .. } => {
            Some((Some(*turn), None))
        }
        _ => None,
    }
}

fn event_position(event: &Event) -> Option<(Option<u64>, Option<u64>)> {
    explicit_position(event).or(match event {
        Event::StepCheckpoint(checkpoint) => Some((Some(checkpoint.turn), Some(checkpoint.step))),
        _ => None,
    })
}

fn event_variant(event: &Event) -> &'static str {
    match event {
        Event::User(_) => "User",
        Event::UserParts { .. } => "UserParts",
        Event::Assistant { .. } => "Assistant",
        Event::ModelUsage { .. } => "ModelUsage",
        Event::ToolStarted { .. } => "ToolStarted",
        Event::ToolResult { .. } => "ToolResult",
        Event::RetryScheduled { .. } => "RetryScheduled",
        Event::TurnStarted { .. } => "TurnStarted",
        Event::TurnEnded { .. } => "TurnEnded",
        Event::StepStarted { .. } => "StepStarted",
        Event::StepEnded { .. } => "StepEnded",
        Event::StepCheckpoint(_) => "StepCheckpoint",
        Event::Compaction { .. } => "Compaction",
        Event::RuntimeContext { .. } => "RuntimeContext",
        Event::InjectedContext { .. } => "InjectedContext",
        Event::ToolCatalogChanged { .. } => "ToolCatalogChanged",
        Event::Inbox(_) => "Inbox",
        Event::RunState(_) => "RunState",
    }
}

fn turn_end(reason: &TurnEnd) -> (&'static str, Option<ErrorDetail>) {
    match reason {
        TurnEnd::Completed => ("completed", None),
        TurnEnd::MaxTokens => ("max_tokens", None),
        TurnEnd::Failed { code, message } => (
            "failed",
            Some(ErrorDetail::new(format!("{code:?}"), message.clone())),
        ),
        TurnEnd::Aborted { source } => match source {
            crate::contracts::CancelSource::User => ("aborted_user", None),
            crate::contracts::CancelSource::Parent => ("aborted_parent", None),
            crate::contracts::CancelSource::Disposed => ("aborted_disposed", None),
            crate::contracts::CancelSource::Hook => ("aborted_hook", None),
        },
        TurnEnd::Blocked { reason } => ("blocked", Some(ErrorDetail::message(reason.clone()))),
        TurnEnd::Interrupted => ("interrupted", None),
        TurnEnd::Restarted => ("restarted", None),
    }
}

#[cfg(feature = "decision-authority")]
impl crate::decision_authority::DecisionObserver for AgentObservation {
    fn references(&self, call_id: Option<&str>) -> crate::decision_authority::References {
        let trace = self.trace.lock().expect("观察运行轨迹锁中毒");
        let Some(run) = trace.run.as_ref() else {
            return Default::default();
        };
        let operation_id = run
            .active_step
            .and_then(|position| run.steps.get(&position))
            .map(|step| {
                call_id
                    .and_then(|id| step.tools.get(id).cloned())
                    .unwrap_or_else(|| step.operation_id.clone())
            });
        crate::decision_authority::References {
            run_id: Some(run.run_id.clone()),
            operation_id,
            ..Default::default()
        }
    }

    fn record(&self, fact: crate::decision_authority::DecisionFact<'_>) {
        let (turn, step) = self.active_position();
        let mut event = FactEvent::new(format!("decision.{}", fact.kind), fact.status)
            .operation(fact.id)
            .data("decision_id", fact.id)
            .data("action", fact.operation)
            .data("target_kind", fact.target.kind.as_str())
            .data("target", fact.target.id.as_str())
            .data("version", fact.target.version);
        event.call_id = fact.references.call_id.clone();
        event.run_id = fact.references.run_id.clone();
        event.caused_by = fact.references.operation_id.clone();
        self.emit("decision", event, turn, step);
    }
}
