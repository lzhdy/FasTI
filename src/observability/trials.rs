//! Adapter from authorized candidate trials to open observation facts.

use serde_json::{Map, Value};

use crate::observability::agent::AgentObservation;
use crate::observability::{ErrorDetail, FactEvent};
use crate::tool_management::{TrialContext, TrialEvent, TrialObserver};

fn trial_data(context: &TrialContext) -> Map<String, Value> {
    let mut data = Map::new();
    data.insert(
        "application_id".into(),
        Value::from(context.application_id.clone()),
    );
    data.insert(
        "decision_id".into(),
        Value::from(context.decision_id.clone()),
    );
    data.insert("tool".into(), Value::from(context.tool_name.clone()));
    data.insert("name".into(), Value::from(context.tool_name.clone()));
    data.insert("executor".into(), Value::from(context.executor.clone()));
    data.insert(
        "implementation_version".into(),
        Value::from(context.implementation_version.clone()),
    );
    data.insert(
        "digest".into(),
        context
            .digest
            .clone()
            .map(Value::from)
            .unwrap_or(Value::Null),
    );
    data.insert(
        "target_version".into(),
        context
            .target_version
            .map(Value::from)
            .unwrap_or(Value::Null),
    );
    data
}

impl TrialObserver for AgentObservation {
    fn on_trial_event(&self, context: &TrialContext, event: TrialEvent) {
        let (turn, step) = self.active_position();
        match event {
            TrialEvent::Started(identity) => {
                let mut fact = FactEvent::new("tool.trial.started", "started")
                    .operation(context.decision_id.clone());
                fact.data = trial_data(context);
                fact.data
                    .insert("name".into(), Value::from(identity.tool.clone()));
                fact.data
                    .insert("call_id".into(), Value::from(identity.call_id.clone()));
                fact.data.insert(
                    "version".into(),
                    identity
                        .version
                        .clone()
                        .map(Value::from)
                        .unwrap_or(Value::Null),
                );
                fact.call_id = Some(identity.call_id);
                self.emit("tool", fact, turn, step);
            }
            TrialEvent::Ended(identity, end) => {
                let status = if end.outcome_unknown {
                    "unknown"
                } else if end.is_error {
                    "error"
                } else {
                    "ok"
                };
                let mut fact = FactEvent::new("tool.trial.ended", status)
                    .operation(context.decision_id.clone());
                fact.data = trial_data(context);
                fact.data
                    .insert("name".into(), Value::from(identity.tool.clone()));
                fact.data
                    .insert("call_id".into(), Value::from(identity.call_id.clone()));
                fact.data.insert(
                    "version".into(),
                    identity
                        .version
                        .clone()
                        .map(Value::from)
                        .unwrap_or(Value::Null),
                );
                fact.data
                    .insert("duration_ms".into(), end.duration_ms.into());
                fact.data
                    .insert("outcome_unknown".into(), end.outcome_unknown.into());
                fact.data.insert("is_error".into(), end.is_error.into());
                fact.data.insert("terminate".into(), end.terminate.into());
                fact.data
                    .insert("output_bytes".into(), end.output_bytes.into());
                fact.data
                    .insert("context_bytes".into(), end.context_bytes.into());
                fact.call_id = Some(identity.call_id);
                fact.error = end.error.map(ErrorDetail::message);
                self.emit("tool", fact, turn, step);
            }
            TrialEvent::Skipped(identity, reason) => {
                let mut fact = FactEvent::new("tool.trial.skipped", "skipped")
                    .operation(context.decision_id.clone());
                fact.data = trial_data(context);
                fact.data
                    .insert("name".into(), Value::from(identity.tool.clone()));
                fact.data
                    .insert("call_id".into(), Value::from(identity.call_id.clone()));
                fact.data.insert(
                    "version".into(),
                    identity.version.map(Value::from).unwrap_or(Value::Null),
                );
                fact.data.insert("reason".into(), Value::from(reason));
                fact.call_id = Some(identity.call_id);
                fact.error = Some(ErrorDetail::message(reason));
                self.emit("tool", fact, turn, step);
            }
            TrialEvent::Fact(tool_fact) => {
                let call_id = tool_fact
                    .data
                    .get("call_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let status = tool_fact.status;
                let error = tool_fact.error.map(ErrorDetail::message);
                let mut fact = FactEvent::new("tool.trial.fact", status)
                    .operation(context.decision_id.clone());
                fact.data = tool_fact.data;
                fact.data
                    .insert("fact_kind".into(), Value::from(tool_fact.kind));
                for (key, value) in trial_data(context) {
                    fact.data.insert(key, value);
                }
                fact.call_id = call_id;
                fact.error = error;
                self.emit("tool", fact, turn, step);
            }
        }
    }
}
