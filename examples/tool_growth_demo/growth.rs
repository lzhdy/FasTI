use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use fasthi_loop::{
    HookUpdate, Registry, StepDecision, StepInfo, Tool, ToolCtx, ToolOutput, TurnHooks,
};
use serde::Deserialize;
use serde_json::Value;

const CREATE: &str = "create_tool";
const UPDATE: &str = "update_tool";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolDefinition {
    name: String,
    description: String,
    input_schema: Value,
    executor: String,
    implementation: Value,
}

/// The executor validates its own implementation payload and assembles an immutable revision.
pub trait Executor: Send + Sync {
    fn assemble(&self, implementation: &Value) -> Result<Box<dyn Executable>, String>;
}

pub trait Executable: Send + Sync {
    fn run(&self, input: &Value) -> Result<Value, String>;
}

#[derive(Default)]
pub struct Executors(BTreeMap<String, Box<dyn Executor>>);

impl Executors {
    pub fn register(&mut self, id: &str, executor: impl Executor + 'static) {
        self.0.insert(id.to_owned(), Box::new(executor));
    }
}

#[derive(Clone)]
struct Revision {
    name: String,
    description: String,
    schema: String,
    required: Vec<String>,
    executable: Arc<dyn Executable>,
}

impl Tool for Revision {
    fn name(&self) -> &str {
        &self.name
    }

    fn description(&self) -> &str {
        &self.description
    }

    fn json_schema(&self) -> &str {
        &self.schema
    }

    fn run(&self, arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        if arguments.len() > 16 * 1024 {
            return Err("工具输入超过 16 KiB".into());
        }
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
                self.name,
                missing.join(", ")
            ));
        }
        let output = self.executable.run(&input)?;
        Ok(ToolOutput::ok(output.to_string()))
    }
}

type Pending = Arc<Mutex<BTreeMap<String, Revision>>>;

struct EditTool {
    name: &'static str,
    published: Vec<String>,
    executors: Arc<Executors>,
    pending: Pending,
}

impl Tool for EditTool {
    fn name(&self) -> &str {
        self.name
    }

    fn description(&self) -> &str {
        if self.name == CREATE {
            "为当前会话创建一个工具，下一步可用"
        } else {
            "替换当前会话已有工具的完整定义，下一步生效"
        }
    }

    fn json_schema(&self) -> &str {
        r#"{
            "type":"object","additionalProperties":false,
            "properties":{
                "name":{"type":"string"},
                "description":{"type":"string"},
                "input_schema":{"type":"object","description":"工具参数的 JSON Schema"},
                "executor":{"type":"string","description":"已注册执行器标识"},
                "implementation":{"type":"object","description":"由执行器定义的实现内容"}
            },
            "required":["name","description","input_schema","executor","implementation"]
        }"#
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        if arguments.len() > 16 * 1024 {
            return Err("工具定义超过 16 KiB".into());
        }
        let definition: ToolDefinition =
            serde_json::from_str(arguments).map_err(|e| format!("无效的工具定义：{e}"))?;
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
        let exists = self.published.contains(name);
        if (self.name == CREATE) == exists {
            return Err(if exists {
                format!("工具 {name} 已存在，请使用 update_tool")
            } else {
                format!("工具 {name} 不存在，请先使用 create_tool")
            });
        }
        let executor = self
            .executors
            .0
            .get(&definition.executor)
            .ok_or_else(|| format!("未注册执行器 {}", definition.executor))?;
        let executable = executor
            .assemble(&definition.implementation)
            .map_err(|e| format!("装配 {name}（{}）失败：{e}", definition.executor))?;
        if ctx.is_cancelled() {
            return Err("工具变更已取消".into());
        }

        let mut pending = self.pending.lock().map_err(|_| "工具变更队列无法访问")?;
        if pending.values().any(|tool| tool.name == *name) {
            return Err(format!("工具 {name} 本步已有待生效的变更"));
        }
        let result = format!("{} 已接受 {name}，下一个模型请求可用", self.name);
        pending.insert(
            ctx.call_id().to_owned(),
            Revision {
                name: definition.name,
                description: definition.description,
                schema: definition.input_schema.to_string(),
                required,
                executable: Arc::from(executable),
            },
        );
        Ok(ToolOutput::ok(result))
    }
}

/// Create one instance per Agent. Each advertised registry keeps its own revisions alive.
pub struct Growth {
    executors: Arc<Executors>,
    published: BTreeMap<String, Revision>,
    pending: Pending,
}

impl Growth {
    pub fn new(executors: Executors) -> Self {
        Self {
            executors: Arc::new(executors),
            published: BTreeMap::new(),
            pending: Pending::default(),
        }
    }

    pub fn registry(&self) -> Registry {
        let mut registry = Registry::new();
        for name in [CREATE, UPDATE] {
            registry.register(Box::new(EditTool {
                name,
                published: self.published.keys().cloned().collect(),
                executors: self.executors.clone(),
                pending: self.pending.clone(),
            }));
        }
        for revision in self.published.values() {
            registry.register(Box::new(revision.clone()));
        }
        registry
    }
}

#[async_trait::async_trait(?Send)]
impl TurnHooks for Growth {
    async fn prepare_request(&mut self, _info: &fasthi_loop::RequestInfo) -> Option<HookUpdate> {
        // Discard an interrupted batch that never made it to after_step.
        self.pending.lock().expect("growth pending").clear();
        None
    }

    async fn after_step(&mut self, info: &StepInfo) -> (StepDecision, Option<HookUpdate>) {
        let mut pending = std::mem::take(&mut *self.pending.lock().expect("growth pending"));
        let mut changed = false;
        for (id, is_error, _) in &info.tool_results {
            if !is_error {
                if let Some(revision) = pending.remove(id) {
                    self.published.insert(revision.name.clone(), revision);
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
