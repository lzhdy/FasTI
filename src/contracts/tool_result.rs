//! Structured results shared by execution, recovery and model projection.
use super::{Tool, ToolCall, ToolIdentity, ToolOutput};
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolStage {
    Resolution,
    Validation,
    BeforeHook,
    Execution,
    AfterHook,
    Result,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolStatus {
    Ok,
    Error,
    Skipped,
    Unknown,
}

impl ToolIdentity {
    pub(crate) fn new(call: &ToolCall, tool: Option<&dyn Tool>, parent: Option<&str>) -> Self {
        Self {
            call_id: call.id.clone(),
            parent_call_id: parent.map(str::to_owned),
            tool: call.name.clone(),
            version: tool.and_then(Tool::version),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ToolFailure {
    pub stage: ToolStage,
    pub code: &'static str,
    pub message: String,
    /// Names only. Never echo arbitrary payloads such as file contents or secrets.
    pub parameters: Vec<String>,
    pub outcome_unknown: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ToolResult {
    #[serde(flatten)]
    pub identity: ToolIdentity,
    pub status: ToolStatus,
    pub data: Option<serde_json::Value>,
    pub error: Option<ToolFailure>,
    #[serde(skip)]
    pub output: ToolOutput,
}

impl ToolResult {
    pub(crate) fn failed(
        identity: ToolIdentity,
        call: &ToolCall,
        stage: ToolStage,
        code: &'static str,
        status: ToolStatus,
        output: ToolOutput,
    ) -> Self {
        let parameters = serde_json::from_str::<serde_json::Value>(&call.arguments)
            .ok()
            .and_then(|v| {
                v.as_object().map(|obj| {
                    obj.keys()
                        .take(32)
                        .map(|key| key.chars().take(96).collect())
                        .collect()
                })
            })
            .unwrap_or_default();
        let error = ToolFailure {
            stage,
            code,
            message: output.content.clone(),
            parameters,
            outcome_unknown: status == ToolStatus::Unknown,
        };
        let mut output = output;
        output.is_error = true;
        Self {
            identity,
            status,
            data: None,
            error: Some(error),
            output,
        }
    }

    /// The common envelope for model feedback, with the tool payload in data.
    pub fn model_content(&self) -> String {
        serde_json::to_string(self).expect("tool result serializes")
    }
}
