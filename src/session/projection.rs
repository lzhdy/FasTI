//! Turn raw assistant declarations into complete, model-visible exchanges.
use super::recovery::interrupted_tool_result;
use super::tool_calls::CallIds;
use crate::contracts::{
    Msg, ReasoningBlock, ToolCall, ToolIdentity, ToolOutput, ToolResult, ToolStage, ToolStatus,
};
use std::collections::{HashMap, HashSet};

struct Exchange {
    text: Option<String>,
    reasoning: Vec<ReasoningBlock>,
    calls: Vec<ToolCall>,
    started: HashSet<String>,
    results: HashMap<String, Option<Msg>>,
}

pub(super) struct ModelProjection {
    pub messages: Vec<Msg>,
    exchange: Option<Exchange>,
    records_tool_starts: bool,
}

impl ModelProjection {
    pub(super) fn new(records_tool_starts: bool) -> Self {
        Self {
            messages: Vec::new(),
            exchange: None,
            records_tool_starts,
        }
    }

    pub(super) fn started(&mut self, id: &str) {
        if let Some(exchange) = &mut self.exchange {
            exchange.started.insert(id.to_owned());
        }
    }

    pub(super) fn push(&mut self, message: Msg) {
        match message {
            Msg::Assistant {
                text,
                calls,
                reasoning,
            } => {
                self.flush();
                self.exchange = Some(Exchange {
                    text,
                    calls,
                    reasoning,
                    started: HashSet::new(),
                    results: HashMap::new(),
                });
            }
            tool @ Msg::Tool { .. } => {
                if let Some(exchange) = &mut self.exchange {
                    let Msg::Tool { call_id, .. } = &tool else {
                        unreachable!()
                    };
                    exchange
                        .results
                        .entry(call_id.clone())
                        .and_modify(|result| *result = None)
                        .or_insert(Some(tool));
                }
            }
            other => {
                self.flush();
                self.messages.push(other);
            }
        }
    }

    pub(super) fn flush(&mut self) {
        let Some(mut exchange) = self.exchange.take() else {
            return;
        };
        let mut ids = CallIds::default();
        ids.add(&exchange.calls);
        let rejected = ids.issue().is_some();
        let mut calls = Vec::new();
        let mut results = Vec::new();
        let mut diagnostics = Vec::new();
        for call in &exchange.calls {
            let started = exchange.started.contains(&call.id);
            let issue = ids.issue_for(&call.id);
            let result = exchange.results.remove(&call.id);
            if issue.is_none() {
                if let Some(Some(message)) = result {
                    calls.push(call.clone());
                    results.push(message);
                    continue;
                }
            }
            // Without a journal, an unmatched result of a valid batch is unknown.
            // A malformed batch is rejected before dispatch by the Agent.
            let ambiguous_result = matches!(result, Some(None));
            if started || ambiguous_result || (!self.records_tool_starts && !rejected) {
                diagnostics.push(interrupted_tool_result(call, true));
            } else if let Some(issue) = issue {
                diagnostics.push(not_dispatched(call, issue.code(), issue.message()));
            } else if rejected {
                diagnostics.push(not_dispatched(
                    call, "invalid_batch_call_id",
                    "同一批次含空白或重复的工具调用 call_id，本调用未执行。可使用有效且唯一的 ID 重新发起",
                ));
            } else {
                diagnostics.push(interrupted_tool_result(call, false));
            }
        }
        // Provider replay data may contain parts belonging to a removed call.
        let reasoning = if diagnostics.is_empty() {
            exchange.reasoning
        } else {
            Vec::new()
        };
        if diagnostics.is_empty()
            || !calls.is_empty()
            || exchange
                .text
                .as_ref()
                .is_some_and(|text| !text.trim().is_empty())
        {
            self.messages.push(Msg::Assistant {
                text: exchange.text,
                calls,
                reasoning,
            });
        }
        self.messages.extend(results);
        if !diagnostics.is_empty() {
            self.messages.push(Msg::Context(format!(
                "历史工具调用诊断：{}",
                serde_json::to_string(&diagnostics).expect("tool diagnostics serialize")
            )));
        }
    }
}

fn not_dispatched(call: &ToolCall, code: &'static str, message: &str) -> ToolResult {
    ToolResult::failed(
        ToolIdentity::new(call, None, None),
        call,
        ToolStage::Validation,
        code,
        ToolStatus::Skipped,
        ToolOutput::error(message),
    )
}

pub(crate) fn project_messages(messages: Vec<Msg>) -> Vec<Msg> {
    let mut projection = ModelProjection::new(false);
    for message in messages {
        projection.push(message);
    }
    projection.flush();
    projection.messages
}
