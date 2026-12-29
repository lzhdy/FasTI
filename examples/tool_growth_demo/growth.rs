use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use fasthi_loop::{
    HookUpdate, Registry, StepDecision, StepInfo, Tool, ToolCtx, ToolExecutionMode, ToolOutput,
    ToolOutputLimits, TurnHooks,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[cfg(feature = "codemode-demo")]
#[path = "codemode.rs"]
mod codemode;
#[cfg(feature = "codemode-demo")]
pub use codemode::DataLimits;

const CREATE: &str = "create_tool";
const UPDATE: &str = "update_tool";

#[cfg(feature = "llm")]
pub const SYSTEM_PROMPT: &str =
    "使用宿主已授权的工具完成用户任务，并根据实际结果回答。发现可复用的能力缺口时可以创建工具，已有工具有缺陷时可以更新。根据错误诊断修正调用，避免重复相同的失败。";

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ToolDefinition {
    pub name: String,
    description: String,
    input_schema: Value,
    executor: String,
    implementation: Value,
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

    #[cfg(feature = "codemode-demo")]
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
    required: Vec<String>,
    executable: Arc<dyn Executable>,
}

impl Revision {
    fn assemble(definition: ToolDefinition, executors: &Executors) -> Result<Self, String> {
        let name = &definition.name;
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
            || matches!(name.as_str(), CREATE | UPDATE)
        {
            return Err(
                "工具名须为 1–64 个 ASCII 字母、数字、下划线或连字符，且不能使用管理工具名".into(),
            );
        }
        if definition.description.trim().is_empty() || definition.input_schema["type"] != "object" {
            return Err("工具描述不能为空，input_schema 须声明 type=object".into());
        }
        let required = definition
            .input_schema
            .get("required")
            .map(|value| serde_json::from_value::<Vec<String>>(value.clone()))
            .transpose()
            .map_err(|_| "input_schema.required 必须是字符串数组")?
            .unwrap_or_default();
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
            required,
            executable: Arc::from(executable),
        })
    }

    fn parse_arguments(&self, arguments: &str) -> Result<Value, String> {
        let input: Value =
            serde_json::from_str(arguments).map_err(|e| format!("无效的工具输入 JSON：{e}"))?;
        let fields = input.as_object().ok_or("工具输入必须是 JSON 对象")?;
        let missing: Vec<_> = self
            .required
            .iter()
            .filter(|field| !fields.contains_key(*field))
            .map(String::as_str)
            .collect();
        if !missing.is_empty() {
            return Err(format!(
                "工具 {} 缺少必填参数：{}",
                self.name(),
                missing.join(", ")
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

    fn run(&self, arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        if arguments.len() > 16 * 1024 {
            return Err("工具输入超过 16 KiB".into());
        }
        let output = self.executable.run(&self.parse_arguments(arguments)?)?;
        Ok(ToolOutput::ok(output.to_string()))
    }
}

type Pending = Arc<Mutex<BTreeMap<String, Revision>>>;

struct EditTool {
    name: &'static str,
    published: Vec<String>,
    executors: Arc<Executors>,
    pending: Pending,
    host_names: Vec<String>,
    schema: String,
}

impl Tool for EditTool {
    fn name(&self) -> &str {
        self.name
    }

    fn description(&self) -> &str {
        if self.name == CREATE {
            "为当前会话创建可复用工具。提交完整定义，根据参数 Schema 选择已注册的执行器并填写对应 implementation。成功后可在下一次模型请求中按工具名调用。"
        } else {
            "用完整定义替换当前会话中已有的动态工具，下一次模型请求生效。提交全部字段，局部补丁无效。工具不存在时使用 create_tool。宿主工具不可覆盖。"
        }
    }

    fn json_schema(&self) -> &str {
        &self.schema
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        if arguments.len() > 16 * 1024 {
            return Err("工具定义超过 16 KiB".into());
        }
        let definition: ToolDefinition =
            serde_json::from_str(arguments).map_err(|e| format!("无效的工具定义：{e}"))?;
        let name = &definition.name;
        if self.host_names.contains(name) {
            return Err(format!(
                "工具 {name} 由宿主提供，不能由会话修改。请另选工具名创建动态工具。"
            ));
        }
        let exists = self.published.contains(name);
        if (self.name == CREATE) == exists {
            return Err(if exists {
                format!("工具 {name} 已存在。请用 update_tool 提交完整定义，或换一个名称创建工具。")
            } else {
                format!("工具 {name} 不存在，请先使用 create_tool")
            });
        }
        let revision = Revision::assemble(definition, &self.executors)?;
        let name = revision.name();
        if ctx.is_cancelled() {
            return Err("工具变更已取消".into());
        }

        let mut pending = self.pending.lock().map_err(|_| "工具变更队列无法访问")?;
        if pending.values().any(|tool| tool.name() == name) {
            return Err(format!("工具 {name} 本步已有待生效的变更"));
        }
        let result = format!("{} 已接受 {name}，下一个模型请求可用", self.name);
        pending.insert(ctx.call_id().to_owned(), revision);
        Ok(ToolOutput::ok(result))
    }
}

/// Access to published definitions between turns for the interactive CLI.
#[derive(Clone, Default)]
pub struct ToolCatalog(Rc<RefCell<PublishedTools>>);

#[derive(Default)]
struct PublishedTools {
    revisions: BTreeMap<String, Revision>,
    needs_refresh: bool,
}

impl ToolCatalog {
    #[allow(dead_code)] // The standalone growth demo has no persistence commands.
    pub fn definition(&self, name: &str) -> Option<ToolDefinition> {
        self.0
            .borrow()
            .revisions
            .get(name)
            .map(|revision| revision.definition.clone())
    }

    #[allow(dead_code)] // The standalone growth demo has no unload command.
    pub fn unload(&self, name: &str) -> bool {
        let mut published = self.0.borrow_mut();
        let removed = published.revisions.remove(name).is_some();
        published.needs_refresh |= removed;
        removed
    }
}

/// Create one instance per Agent. Each advertised registry keeps its own revisions alive.
pub struct Growth {
    executors: Arc<Executors>,
    catalog: ToolCatalog,
    pending: Pending,
    host_tools: BTreeMap<String, Arc<dyn Tool>>,
    #[cfg(feature = "codemode-demo")]
    codemode: Option<DataLimits>,
}

impl Growth {
    pub fn new(executors: Executors) -> Self {
        Self {
            executors: Arc::new(executors),
            catalog: ToolCatalog::default(),
            pending: Pending::default(),
            host_tools: BTreeMap::new(),
            #[cfg(feature = "codemode-demo")]
            codemode: None,
        }
    }

    #[cfg(feature = "codemode-demo")]
    #[allow(dead_code)] // Only the interactive CLI enables codemode.
    pub fn enable_codemode(&mut self, limits: DataLimits) -> Result<(), String> {
        if self.host_tools.contains_key("codemode") || self.catalog.definition("codemode").is_some()
        {
            return Err("工具名 codemode 已被占用".into());
        }
        self.codemode = Some(limits);
        Ok(())
    }

    fn host_names(&self) -> Vec<String> {
        let names = self.host_tools.keys().cloned();
        #[cfg(feature = "codemode-demo")]
        let names = names.chain(self.codemode.map(|_| "codemode".into()));
        names.collect()
    }

    #[allow(dead_code)] // Used when assembling the interactive CLI.
    pub fn with_host_tools(mut self, tools: Vec<Arc<dyn Tool>>) -> Result<Self, String> {
        for tool in tools {
            let name = tool.name().to_owned();
            if matches!(name.as_str(), CREATE | UPDATE)
                || self.catalog.definition(&name).is_some()
                || self.host_tools.insert(name.clone(), tool).is_some()
            {
                return Err(format!("宿主工具名冲突：{name}"));
            }
        }
        Ok(self)
    }

    #[allow(dead_code)] // Used when assembling the interactive CLI.
    pub fn restore(&mut self, definitions: Vec<ToolDefinition>) -> Result<(), String> {
        let mut restored = BTreeMap::new();
        let host_names = self.host_names();
        for definition in definitions {
            let name = definition.name.clone();
            if host_names.contains(&name) {
                return Err(format!("固化工具 {name} 与宿主工具同名"));
            }
            let revision = Revision::assemble(definition, &self.executors)
                .map_err(|error| format!("无法恢复工具 {name}：{error}"))?;
            if restored.insert(name.clone(), revision).is_some() {
                return Err(format!("重复的工具定义：{name}"));
            }
        }
        self.catalog.0.borrow_mut().revisions = restored;
        Ok(())
    }

    #[allow(dead_code)] // Used when assembling the interactive CLI.
    pub fn catalog(&self) -> ToolCatalog {
        self.catalog.clone()
    }

    pub fn registry(&self) -> Registry {
        let published = self.catalog.0.borrow();
        let published = &published.revisions;
        let mut registry = Registry::new();
        for tool in self.host_tools.values() {
            registry.register(Box::new(HostTool(tool.clone())));
        }
        #[cfg(feature = "codemode-demo")]
        if let Some(limits) = self.codemode {
            registry.register(Box::new(codemode::Codemode::new(
                self.host_tools.get("read_file").cloned(),
                published,
                limits,
            )));
        }
        let host_names = self.host_names();
        let schema = self.executors.definition_schema();
        for name in [CREATE, UPDATE] {
            registry.register(Box::new(EditTool {
                name,
                published: published.keys().cloned().collect(),
                executors: self.executors.clone(),
                pending: self.pending.clone(),
                host_names: host_names.clone(),
                schema: schema.clone(),
            }));
        }
        for revision in published.values() {
            registry.register(Box::new(revision.clone()));
        }
        registry
    }
}

// A registry is replaced at request boundaries. Keep the same host instances
// across replacements, including their execution preferences and output limits.
struct HostTool(Arc<dyn Tool>);

impl Tool for HostTool {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn description(&self) -> &str {
        self.0.description()
    }

    fn json_schema(&self) -> &str {
        self.0.json_schema()
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        self.0.run(arguments, ctx)
    }

    fn execution_mode(&self) -> Option<ToolExecutionMode> {
        self.0.execution_mode()
    }

    fn output_limits(&self) -> ToolOutputLimits {
        self.0.output_limits()
    }
}

#[async_trait::async_trait(?Send)]
impl TurnHooks for Growth {
    async fn prepare_request(&mut self, _info: &fasthi_loop::RequestInfo) -> Option<HookUpdate> {
        // Discard an interrupted batch that never made it to after_step.
        self.pending.lock().expect("growth pending").clear();
        let needs_refresh = std::mem::take(&mut self.catalog.0.borrow_mut().needs_refresh);
        needs_refresh.then(|| HookUpdate {
            tools: Some(self.registry()),
            ..HookUpdate::default()
        })
    }

    async fn after_step(&mut self, info: &StepInfo) -> (StepDecision, Option<HookUpdate>) {
        let mut pending = std::mem::take(&mut *self.pending.lock().expect("growth pending"));
        let mut changed = false;
        for (id, is_error, _) in &info.tool_results {
            if !is_error {
                if let Some(revision) = pending.remove(id) {
                    self.catalog
                        .0
                        .borrow_mut()
                        .revisions
                        .insert(revision.name().to_owned(), revision);
                    changed = true;
                }
            }
        }
        (
            StepDecision::Default,
            changed.then(|| HookUpdate {
                tools: Some(self.registry()),
                ..HookUpdate::default()
            }),
        )
    }
}
