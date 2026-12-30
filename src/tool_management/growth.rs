use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use super::catalog::{prepare, Entry, StaticTool};
use super::{Executors, Revision, ToolCatalog, ToolDefinition, ToolSource, ToolStore, CREATE};
use crate::{
    HookUpdate, Registry, StepDecision, StepInfo, Tool, ToolCtx, ToolExecutionMode, ToolOutput,
    ToolOutputLimits, TurnHooks,
};

struct PendingEdit {
    revision: Revision,
    #[cfg(feature = "decision-authority")]
    operation: &'static str,
    #[cfg(feature = "decision-authority")]
    authorization: Option<crate::decision_authority::Authorization>,
}

type Pending = Arc<Mutex<BTreeMap<String, PendingEdit>>>;

struct EditTool {
    name: &'static str,
    sources: Arc<BTreeMap<String, ToolSource>>,
    executors: Arc<Executors>,
    pending: Pending,
    schema: String,
    #[cfg(feature = "decision-authority")]
    gate: Option<super::managed::Gate>,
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
        let source = self.sources.get(&definition.name).copied();
        let revision = prepare(self.name, definition, source, &self.executors)?;
        let name = revision.name();
        if ctx.is_cancelled() {
            return Err("工具变更已取消".into());
        }

        let mut pending = self.pending.lock().map_err(|_| "工具变更队列无法访问")?;
        if pending.values().any(|edit| edit.revision.name() == name) {
            return Err(format!("工具 {name} 本步已有待生效的变更"));
        }
        #[cfg(feature = "decision-authority")]
        let authorization = self
            .gate
            .as_ref()
            .map(|gate| {
                let change = gate.change(
                    name,
                    self.name,
                    super::managed::definition_payload(&revision.definition)?,
                );
                gate.authorize(
                    change,
                    crate::decision_authority::Principal::new("model", "agent-model"),
                    Some(ctx.call_id().into()),
                )
            })
            .transpose()?;
        let result = format!("{} 已接受 {name}，下一个模型请求可用", self.name);
        #[cfg(feature = "decision-authority")]
        let result = if let Some(grant) = &authorization {
            format!(
                "{} 已接受 {name}。决策 {} 已批准，待步边界核验并发布。",
                self.name,
                grant.decision_id()
            )
        } else {
            result
        };
        pending.insert(
            ctx.call_id().to_owned(),
            PendingEdit {
                revision,
                #[cfg(feature = "decision-authority")]
                operation: self.name,
                #[cfg(feature = "decision-authority")]
                authorization,
            },
        );
        Ok(ToolOutput::ok(result))
    }
}

/// Per-agent publication hook. Give the agent an initial registry and install
/// this hook to refresh its view after accepted edits or host changes.
pub struct Growth {
    catalog: ToolCatalog,
    pending: Pending,
}

impl Growth {
    pub fn new(executors: Executors) -> Self {
        Self {
            catalog: ToolCatalog::new(executors),
            pending: Pending::default(),
        }
    }

    #[cfg(feature = "decision-authority")]
    pub fn managed(
        executors: Executors,
        authority: Option<Arc<crate::decision_authority::Authority>>,
    ) -> Self {
        let growth = Self::new(executors);
        growth.catalog.state.borrow_mut().gate = Some(super::managed::Gate::new(authority));
        growth
    }

    #[cfg(feature = "codemode")]
    pub fn enable_codemode(&mut self, limits: super::DataLimits) -> Result<(), String> {
        self.catalog
            .register_static("codemode".into(), StaticTool::CodeMode(limits), true)
    }

    /// Register and authorize this application-selected set in one step.
    pub fn with_host_tools(self, tools: Vec<Arc<dyn Tool>>) -> Result<Self, String> {
        for tool in tools {
            self.catalog
                .register_static(tool.name().to_owned(), StaticTool::Host(tool), true)?;
        }
        Ok(self)
    }

    /// Assemble all saved tools before exposing any of them to this session.
    pub fn restore(&mut self, store: Box<dyn ToolStore>) -> Result<(), String> {
        self.catalog.restore(store)
    }

    pub fn catalog(&self) -> ToolCatalog {
        self.catalog.clone()
    }

    pub fn registry(&self) -> Registry {
        #[cfg(feature = "decision-authority")]
        if let Some(gate) = &mut self.catalog.state.borrow_mut().gate {
            gate.sealed = true;
        }
        let state = self.catalog.state.borrow();
        let entries = &state.entries;
        let sources = Arc::new(
            entries
                .iter()
                .filter_map(|(name, entry)| {
                    entry.reserved_source().map(|source| (name.clone(), source))
                })
                .collect::<BTreeMap<_, _>>(),
        );
        let schema = self.catalog.executors.definition_schema();
        let mut registry = Registry::new();
        for entry in entries.values().filter(|entry| entry.active()) {
            let tool: Box<dyn Tool> = match entry {
                Entry::Static { tool, .. } => match tool {
                    StaticTool::Host(tool) => Box::new(HostTool(tool.clone())),
                    StaticTool::Edit(name) => Box::new(EditTool {
                        name,
                        sources: sources.clone(),
                        executors: self.catalog.executors.clone(),
                        pending: self.pending.clone(),
                        schema: schema.clone(),
                        #[cfg(feature = "decision-authority")]
                        gate: state.gate.clone(),
                    }),
                    #[cfg(feature = "codemode")]
                    StaticTool::CodeMode(limits) => {
                        let read = match entries.get("read_file") {
                            Some(Entry::Static {
                                tool: StaticTool::Host(tool),
                                active: true,
                            }) => Some(tool.clone()),
                            _ => None,
                        };
                        let published = entries.iter().filter_map(|(name, entry)| {
                            entry.revision().map(|revision| (name, revision))
                        });
                        Box::new(super::codemode::Codemode::new(read, published, *limits))
                    }
                },
                Entry::Dynamic {
                    current: Some(revision),
                    ..
                } => revision.clone(),
                Entry::Dynamic { current: None, .. } => continue,
            };
            registry.register(tool);
        }
        registry
    }

    fn publish_edit(&self, edit: PendingEdit) -> Result<(), String> {
        #[cfg(feature = "decision-authority")]
        if let Some(gate) = self.catalog.gate() {
            let authorization = edit.authorization.as_ref().ok_or("缺少发布授权")?;
            let actual = gate.change(
                edit.revision.name(),
                edit.operation,
                super::managed::definition_payload(&edit.revision.definition)?,
            );
            return gate.execute(&self.catalog, authorization, actual, || {
                self.catalog.publish(edit.revision)
            });
        }
        self.catalog.publish(edit.revision)
    }

    fn refresh(&self) -> Option<HookUpdate> {
        let dirty = std::mem::take(&mut self.catalog.state.borrow_mut().needs_refresh);
        dirty.then(|| HookUpdate {
            tools: Some(self.registry()),
            ..HookUpdate::default()
        })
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
    async fn prepare_request(&mut self, _info: &crate::RequestInfo) -> Option<HookUpdate> {
        // Discard an interrupted batch that never made it to after_step.
        self.pending.lock().expect("growth pending").clear();
        self.refresh()
    }

    async fn after_step(&mut self, info: &StepInfo) -> (StepDecision, Option<HookUpdate>) {
        let mut pending = std::mem::take(&mut *self.pending.lock().expect("growth pending"));
        let mut notes = Vec::new();
        for (id, is_error, _) in &info.tool_results {
            if !is_error {
                if let Some(edit) = pending.remove(id) {
                    let name = edit.revision.name().to_owned();
                    #[cfg(feature = "decision-authority")]
                    let name = edit
                        .authorization
                        .as_ref()
                        .map(|grant| format!("{name}（决策 {}）", grant.decision_id()))
                        .unwrap_or(name);
                    if let Err(error) = self.publish_edit(edit) {
                        notes.push(format!("工具 {name} 的发布失败：{error}"));
                    }
                }
            }
        }
        let mut update = self.refresh();
        if !notes.is_empty() {
            update.get_or_insert_with(HookUpdate::default).notes = notes;
        }
        (StepDecision::Default, update)
    }
}
