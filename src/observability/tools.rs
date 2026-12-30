//! 工具目录生命周期到开放事实的适配。

use crate::observability::agent::AgentObservation;
use crate::observability::{new_operation_id, ErrorDetail, FactEvent};
use crate::tool_management::{ToolLifecycleEvent, ToolLifecycleSink};

impl ToolLifecycleSink for AgentObservation {
    fn on_tool_lifecycle(&self, lifecycle: ToolLifecycleEvent) {
        let (turn, step) = self.active_position();
        let mut event = FactEvent::new(
            format!("tool.lifecycle.{}", lifecycle.operation),
            lifecycle.status,
        )
        .operation(new_operation_id("tool-lifecycle"))
        .data("name", lifecycle.name)
        .data("version", lifecycle.version);
        event.call_id = lifecycle.call_id;
        event.error = lifecycle.error.map(ErrorDetail::message);
        self.emit("tool", event, turn, step);
    }
}
