//! Optional per-agent tool management. Applications choose executors and authorize host tools.
//! Registry instances are snapshots, never the source of tool state.

mod catalog;
#[cfg(feature = "codemode")]
mod codemode;
mod growth;
#[cfg(feature = "decision-authority")]
mod growth_application;
#[cfg(feature = "decision-authority")]
mod managed;
#[cfg(feature = "quickjs")]
mod quickjs;
#[cfg(all(feature = "script-executor", any(unix, windows)))]
mod script;
mod store;
#[cfg(test)]
mod tests;

pub use catalog::{ToolCatalog, ToolInfo, ToolSource};
#[cfg(feature = "codemode")]
pub use codemode::DataLimits;
pub use growth::Growth;
#[cfg(feature = "model-growth-review")]
pub(crate) use growth_application::trial_change;
#[cfg(feature = "model-growth-review")]
pub use growth_application::ReviewTrialRuntime;
#[cfg(feature = "decision-authority")]
pub use growth_application::{
    tool_growth_screening, tool_growth_screening_with_script_executor, ToolApplicationContract,
};
#[cfg(all(feature = "decision-authority", feature = "execution-authority"))]
pub use growth_application::{GrowthTrial, TrialContext, TrialEvent, TrialObserver};
#[cfg(feature = "decision-authority")]
pub use managed::ToolChange;
#[cfg(feature = "quickjs")]
pub use quickjs::QuickJs;
#[cfg(all(feature = "script-executor", any(unix, windows)))]
pub use script::{
    script_digest, PowerShell, ScriptExecutor, ScriptExecutorConfig, ScriptLanguage,
    MAX_SCRIPT_BYTES, MAX_SCRIPT_TIMEOUT_MS,
};
pub use store::{JsonToolStore, ToolStore};

/// 工具目录主动暴露的生命周期事实；不含工具实现、定义正文或调用参数。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolLifecycleEvent {
    pub operation: String,
    pub name: String,
    pub version: Option<u64>,
    pub status: String,
    pub call_id: Option<String>,
    pub error: Option<String>,
}

pub trait ToolLifecycleSink: Send + Sync {
    fn on_tool_lifecycle(&self, event: ToolLifecycleEvent);
}

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::{Tool, ToolCtx, ToolOutput};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const CREATE: &str = "create_tool";
const UPDATE: &str = "update_tool";
const GROWTH_SUBMIT: &str = "submit_growth_application";
const GROWTH_CANDIDATES: &str = "growth_candidates";

fn is_reserved_tool_name(name: &str) -> bool {
    matches!(name, CREATE | UPDATE | GROWTH_SUBMIT | GROWTH_CANDIDATES)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    pub executor: String,
    pub implementation: Value,
}

/// The executor validates its own implementation payload and assembles an immutable revision.
pub trait Executor: Send + Sync {
    fn assemble(&self, implementation: &Value) -> Result<Box<dyn Executable>, String>;

    fn implementation_help(&self) -> &str {
        "implementation 的字段由该执行器定义。"
    }
}

pub trait Executable: Send + Sync {
    fn run(&self, input: &Value) -> Result<Value, String>;

    /// Effective execution limit of the assembled implementation.
    #[cfg(feature = "execution-ipc")]
    fn execution_budget(&self) -> Option<std::time::Duration> {
        None
    }

    /// Run one call with the tool context, allowing structured error and
    /// outcome-unknown reporting while keeping `run` compatible.
    fn run_with_context(&self, input: &Value, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        self.run(input)
            .map(|value| ToolOutput::ok(value.to_string()))
    }

    fn outcome_unknown(&self, _output: &ToolOutput) -> bool {
        false
    }

    fn failure_message(&self, output: &ToolOutput) -> String {
        output.content.clone()
    }

    #[cfg(feature = "codemode")]
    /// Return serialized JSON so the caller can meter it before importing it into the script.
    fn run_in_script(
        &self,
        _input: &Value,
        _deadline: std::time::Instant,
        _ctx: &ToolCtx,
    ) -> Result<String, String> {
        Err("该执行器未启用脚本内调用".into())
    }
}

#[derive(Default)]
pub struct Executors(BTreeMap<String, Box<dyn Executor>>);

impl Executors {
    pub fn register(&mut self, id: &str, executor: impl Executor + 'static) {
        self.0.insert(id.to_owned(), Box::new(executor));
    }

    fn definition_schema(&self) -> String {
        let implementations = self
            .0
            .iter()
            .map(|(name, executor)| format!("{name}：{}", executor.implementation_help()))
            .collect::<Vec<_>>()
            .join(" ");
        let executor = if self.0.is_empty() {
            json!({"type": "string", "description": "宿主当前未注册执行器"})
        } else {
            json!({
                "type": "string",
                "description": "当前已注册的执行器标识",
                "enum": self.0.keys().collect::<Vec<_>>(),
            })
        };
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "name": {"type": "string", "description":"工具名，使用 ASCII 字母、数字、下划线或连字符"},
                "description": {"type": "string", "description":"向模型说明用途、输入与结果"},
                "input_schema": {"type": "object", "description":"完整的工具参数 JSON Schema，type 须为 object"},
                "executor": executor,
                "implementation": {"type": "object", "description": implementations}
            },
            "required": ["name", "description", "input_schema", "executor", "implementation"]
        }).to_string()
    }
}

#[derive(Clone)]
struct Revision {
    definition: ToolDefinition,
    schema: String,
    validator: Arc<jsonschema::Validator>,
    executable: Arc<dyn Executable>,
    version: Option<u64>,
}

impl Revision {
    fn assemble(definition: ToolDefinition, executors: &Executors) -> Result<Self, String> {
        let name = &definition.name;
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
            || is_reserved_tool_name(name)
        {
            return Err(
                "工具名须为 1–64 个 ASCII 字母、数字、下划线或连字符，且不能使用管理工具名".into(),
            );
        }
        if definition.description.trim().is_empty() || definition.input_schema["type"] != "object" {
            return Err("工具描述不能为空，input_schema 须声明 type=object".into());
        }
        let validator = jsonschema::options()
            .should_validate_formats(true)
            .build(&definition.input_schema)
            .map_err(|error| {
                format!(
                    "工具 {name} 的 input_schema 无效（{}）：{}",
                    error.instance_path(),
                    error.masked()
                )
            })?;
        let executor = executors
            .0
            .get(&definition.executor)
            .ok_or_else(|| {
                let available = executors.0.keys().map(String::as_str).collect::<Vec<_>>().join("、");
                if available.is_empty() {
                    format!("未注册执行器 {}。请由宿主先注册执行器。", definition.executor)
                } else {
                    format!("未注册执行器 {}。请选择已注册执行器 {available}，并按其 implementation 约定提交。", definition.executor)
                }
            })?;
        let executable = executor
            .assemble(&definition.implementation)
            .map_err(|e| format!("装配 {name}（{}）失败：{e}", definition.executor))?;
        Ok(Self {
            schema: definition.input_schema.to_string(),
            definition,
            validator: Arc::new(validator),
            executable: Arc::from(executable),
            version: None,
        })
    }

    fn arguments(&self, arguments: &str, ctx: &ToolCtx) -> Result<Value, String> {
        if ctx.remaining_time().is_none() && arguments.len() > 16 * 1024 {
            return Err("工具输入超过 16 KiB".into());
        }
        self.parse_arguments(arguments)
    }

    fn parse_arguments(&self, arguments: &str) -> Result<Value, String> {
        let input: Value =
            serde_json::from_str(arguments).map_err(|e| format!("无效的工具输入 JSON：{e}"))?;
        if let Err(error) = self.validator.validate(&input) {
            let path = error.instance_path().to_string();
            if let jsonschema::error::ValidationErrorKind::Required { property } = error.kind() {
                return Err(format!(
                    "工具 {} 缺少必填参数：{}{}",
                    self.name(),
                    if path.is_empty() {
                        String::new()
                    } else {
                        format!("{path}/")
                    },
                    property.as_str().unwrap_or_default()
                ));
            }
            let field = if path.is_empty() {
                "<根对象>"
            } else {
                &path
            };
            return Err(format!(
                "工具 {} 参数 {field} 不符合声明的 {} 约束：{}",
                self.name(),
                error.kind().keyword(),
                error.masked()
            ));
        }
        Ok(input)
    }
}

impl Tool for Revision {
    fn name(&self) -> &str {
        &self.definition.name
    }

    fn description(&self) -> &str {
        &self.definition.description
    }

    fn json_schema(&self) -> &str {
        &self.schema
    }

    fn version(&self) -> Option<String> {
        self.version.map(|version| version.to_string())
    }

    fn validate_arguments(&self, arguments: &str, ctx: &ToolCtx) -> Result<(), String> {
        self.arguments(arguments, ctx).map(|_| ())
    }

    fn result_data(&self, output: &ToolOutput) -> Option<Value> {
        if output.is_error {
            None
        } else {
            serde_json::from_str(&output.content).ok()
        }
    }

    fn failure_message(&self, output: &ToolOutput) -> String {
        self.executable.failure_message(output)
    }

    fn outcome_unknown(&self, output: &ToolOutput) -> bool {
        self.executable.outcome_unknown(output)
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        let input = self.arguments(arguments, ctx)?;
        #[cfg(feature = "codemode")]
        if let Some(deadline) = ctx.deadline() {
            return self
                .executable
                .run_in_script(&input, deadline, ctx)
                .map(ToolOutput::ok);
        }
        self.executable.run_with_context(&input, ctx)
    }
}
