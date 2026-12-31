use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use crate::Tool;

use super::{
    Executors, Revision, ToolDefinition, ToolLifecycleEvent, ToolLifecycleSink, ToolStore, CREATE,
    UPDATE,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolSource {
    Host,
    Management,
    #[cfg(feature = "codemode")]
    CodeMode,
    Dynamic,
}

/// A registered name. The current definition and the restart definition may differ.
#[derive(Debug, Clone)]
pub struct ToolInfo {
    pub name: String,
    pub source: ToolSource,
    pub active: bool,
    /// Session-local publication number for the active dynamic definition only.
    pub version: Option<u64>,
    pub definition: Option<ToolDefinition>,
    pub pinned_definition: Option<ToolDefinition>,
}

pub(super) enum StaticTool {
    Host(Arc<dyn Tool>),
    Edit(&'static str),
    #[cfg(feature = "decision-authority")]
    Growth(super::growth::GrowthToolKind),
    #[cfg(feature = "codemode")]
    CodeMode(super::DataLimits),
}

pub(super) enum Entry {
    Static {
        tool: StaticTool,
        active: bool,
    },
    Dynamic {
        current: Option<Box<Revision>>,
        version: u64,
        pinned: Option<Box<ToolDefinition>>,
    },
}

impl Entry {
    pub(super) fn active(&self) -> bool {
        match self {
            Self::Static { active, .. } => *active,
            Self::Dynamic { current, .. } => current.is_some(),
        }
    }

    pub(super) fn source(&self) -> ToolSource {
        match self {
            Self::Static { tool, .. } => match tool {
                StaticTool::Host(_) => ToolSource::Host,
                StaticTool::Edit(_) => ToolSource::Management,
                #[cfg(feature = "decision-authority")]
                StaticTool::Growth(_) => ToolSource::Management,
                #[cfg(feature = "codemode")]
                StaticTool::CodeMode(_) => ToolSource::CodeMode,
            },
            Self::Dynamic { .. } => ToolSource::Dynamic,
        }
    }

    pub(super) fn revision(&self) -> Option<&Revision> {
        match self {
            Self::Dynamic { current, .. } => current.as_deref(),
            _ => None,
        }
    }

    fn info(&self, name: &str) -> ToolInfo {
        let (version, pinned_definition) = match self {
            Self::Dynamic {
                version, pinned, ..
            } => (
                self.active().then_some(*version),
                pinned.as_deref().cloned(),
            ),
            _ => (None, None),
        };
        ToolInfo {
            name: name.to_owned(),
            source: self.source(),
            active: self.active(),
            version,
            definition: self.revision().map(|r| r.definition.clone()),
            pinned_definition,
        }
    }

    // Inactive host names remain protected. An unloaded dynamic tool can be recreated.
    pub(super) fn reserved_source(&self) -> Option<ToolSource> {
        (self.active() || self.source() != ToolSource::Dynamic).then(|| self.source())
    }
}

#[derive(Default)]
pub(super) struct State {
    pub entries: BTreeMap<String, Entry>,
    pub needs_refresh: bool,
    #[cfg(feature = "decision-authority")]
    pub(super) gate: Option<super::managed::Gate>,
    store: Option<Box<dyn ToolStore>>,
    lifecycle: Option<Arc<dyn ToolLifecycleSink>>,
}

/// Session handle for the application. Make changes between turns. A registry already
/// handed to the agent remains immutable until the next request boundary.
#[derive(Clone)]
pub struct ToolCatalog {
    pub(super) state: Rc<RefCell<State>>,
    pub(super) executors: Arc<Executors>,
}

impl ToolCatalog {
    pub(super) fn new(executors: Executors) -> Self {
        let mut state = State::default();
        for name in [CREATE, UPDATE] {
            state.entries.insert(
                name.into(),
                Entry::Static {
                    tool: StaticTool::Edit(name),
                    active: true,
                },
            );
        }
        Self {
            state: Rc::new(RefCell::new(state)),
            executors: Arc::new(executors),
        }
    }

    /// 安装公开生命周期出口；重复设置会替换此前出口。
    pub fn set_lifecycle_sink(&self, sink: Arc<dyn ToolLifecycleSink>) {
        self.state.borrow_mut().lifecycle = Some(sink);
    }

    fn emit_lifecycle(
        &self,
        operation: &str,
        name: &str,
        version: Option<u64>,
        status: &str,
        error: Option<String>,
    ) {
        let sink = self.state.borrow().lifecycle.clone();
        if let Some(sink) = sink {
            sink.on_tool_lifecycle(ToolLifecycleEvent {
                operation: operation.into(),
                name: name.into(),
                version,
                status: status.into(),
                call_id: None,
                error,
            });
        }
    }

    pub fn get(&self, name: &str) -> Option<ToolInfo> {
        self.state
            .borrow()
            .entries
            .get(name)
            .map(|entry| entry.info(name))
    }

    pub fn entries(&self) -> Vec<ToolInfo> {
        self.state
            .borrow()
            .entries
            .iter()
            .map(|(name, entry)| entry.info(name))
            .collect()
    }

    pub fn definition(&self, name: &str) -> Option<ToolDefinition> {
        self.state
            .borrow()
            .entries
            .get(name)?
            .revision()
            .map(|r| r.definition.clone())
    }

    /// Registration alone grants no access. Activate explicitly with set_active.
    pub fn register_host(&self, tool: Arc<dyn Tool>) -> Result<(), String> {
        self.register_static(tool.name().to_owned(), StaticTool::Host(tool), false)
    }

    pub(super) fn register_static(
        &self,
        name: String,
        tool: StaticTool,
        active: bool,
    ) -> Result<(), String> {
        let mut state = self.state.borrow_mut();
        #[cfg(feature = "decision-authority")]
        if state.gate.as_ref().is_some_and(|gate| gate.sealed) {
            return Err("受管理目录已开始运行，宿主工具只能在初始装配时注册".into());
        }
        if state.entries.contains_key(&name) {
            let error = format!("宿主工具名冲突：{name}");
            drop(state);
            self.emit_lifecycle("register", &name, None, "error", Some(error.clone()));
            return Err(error);
        }
        state
            .entries
            .insert(name.clone(), Entry::Static { tool, active });
        state.needs_refresh = true;
        drop(state);
        self.emit_lifecycle("register", &name, None, "ok", None);
        Ok(())
    }

    /// Only the application can change authorization of non-dynamic tools.
    pub fn set_active(&self, name: &str, enabled: bool) -> Result<(), String> {
        let mut state = self.state.borrow_mut();
        #[cfg(feature = "decision-authority")]
        if state.gate.as_ref().is_some_and(|gate| gate.sealed) {
            return Err("宿主能力范围只能在可信初始装配时配置".into());
        }
        let Some(Entry::Static { active, .. }) = state.entries.get_mut(name) else {
            let error = format!("找不到宿主管理的工具 {name}");
            drop(state);
            self.emit_lifecycle("set_active", name, None, "error", Some(error.clone()));
            return Err(error);
        };
        if *active != enabled {
            *active = enabled;
            state.needs_refresh = true;
        }
        drop(state);
        self.emit_lifecycle(
            if enabled { "activate" } else { "deactivate" },
            name,
            None,
            "ok",
            None,
        );
        Ok(())
    }

    pub fn create(&self, definition: ToolDefinition) -> Result<(), String> {
        #[cfg(feature = "decision-authority")]
        if self.gate().is_some() {
            return self
                .request_change(
                    super::ToolChange::Create(definition),
                    super::managed::direct_caller(),
                )
                .map(|_| ());
        }
        self.edit(CREATE, definition)
    }

    pub fn update(&self, definition: ToolDefinition) -> Result<(), String> {
        #[cfg(feature = "decision-authority")]
        if self.gate().is_some() {
            return self
                .request_change(
                    super::ToolChange::Update(definition),
                    super::managed::direct_caller(),
                )
                .map(|_| ());
        }
        self.edit(UPDATE, definition)
    }

    pub(super) fn edit(&self, operation: &str, definition: ToolDefinition) -> Result<(), String> {
        let name = definition.name.clone();
        let source = self
            .state
            .borrow()
            .entries
            .get(&definition.name)
            .and_then(Entry::reserved_source);
        let revision = match prepare(operation, definition, source, &self.executors) {
            Ok(revision) => revision,
            Err(error) => {
                self.emit_lifecycle(operation, &name, None, "error", Some(error.clone()));
                return Err(error);
            }
        };
        self.publish(revision)
    }

    pub(super) fn publish(&self, mut revision: Revision) -> Result<(), String> {
        let mut state = self.state.borrow_mut();
        let entry = state
            .entries
            .entry(revision.definition.name.clone())
            .or_insert_with(|| Entry::Dynamic {
                current: None,
                version: 0,
                pinned: None,
            });
        if let Entry::Dynamic {
            current, version, ..
        } = entry
        {
            *version = version.checked_add(1).ok_or("工具版本已耗尽")?;
            let published_version = *version;
            revision.version = Some(published_version);
            let name = revision.definition.name.clone();
            *current = Some(Box::new(revision));
            state.needs_refresh = true;
            drop(state);
            self.emit_lifecycle("publish", &name, Some(published_version), "ok", None);
            Ok(())
        } else {
            Err("目标已被宿主工具占用".into())
        }
    }

    pub fn has_store(&self) -> bool {
        self.state.borrow().store.is_some()
    }

    pub fn pin(&self, name: &str) -> Result<(), String> {
        #[cfg(feature = "decision-authority")]
        if self.gate().is_some() {
            return self
                .request_change(
                    super::ToolChange::Pin(name.into()),
                    super::managed::direct_caller(),
                )
                .map(|_| ());
        }
        self.pin_inner(name)
    }

    pub(super) fn pin_inner(&self, name: &str) -> Result<(), String> {
        let definition = self
            .definition(name)
            .ok_or_else(|| format!("找不到已发布的工具 {name}"))?;
        let result = self
            .state
            .borrow()
            .store
            .as_ref()
            .ok_or_else(|| "未配置工具存储".to_string())
            .and_then(|store| store.save(&definition));
        if let Err(error) = result {
            self.emit_lifecycle("pin", name, None, "error", Some(error.clone()));
            return Err(error);
        }
        if let Some(Entry::Dynamic { pinned, .. }) = self.state.borrow_mut().entries.get_mut(name) {
            *pinned = Some(Box::new(definition));
        }
        let version = self.get(name).and_then(|info| info.version);
        self.emit_lifecycle("pin", name, version, "ok", None);
        Ok(())
    }

    pub fn unpin(&self, name: &str) -> Result<bool, String> {
        #[cfg(feature = "decision-authority")]
        if self.gate().is_some() {
            return self.request_change(
                super::ToolChange::Unpin(name.into()),
                super::managed::direct_caller(),
            );
        }
        self.unpin_inner(name)
    }

    pub(super) fn unpin_inner(&self, name: &str) -> Result<bool, String> {
        let result = self
            .state
            .borrow()
            .store
            .as_ref()
            .ok_or_else(|| "未配置工具存储".to_string())
            .and_then(|store| store.remove(name));
        let removed = match result {
            Ok(removed) => removed,
            Err(error) => {
                self.emit_lifecycle("unpin", name, None, "error", Some(error.clone()));
                return Err(error);
            }
        };
        #[cfg(feature = "decision-authority")]
        if !removed && self.is_managed() {
            self.emit_lifecycle(
                "unpin",
                name,
                None,
                "error",
                Some("工具存储未移除定义".into()),
            );
            return Ok(false);
        }
        let mut state = self.state.borrow_mut();
        if let Some(Entry::Dynamic {
            current, pinned, ..
        }) = state.entries.get_mut(name)
        {
            *pinned = None;
            if current.is_none() {
                state.entries.remove(name);
            }
        }
        drop(state);
        self.emit_lifecycle("unpin", name, None, "ok", None);
        Ok(removed)
    }

    pub fn unload(&self, name: &str) -> bool {
        #[cfg(feature = "decision-authority")]
        if self.gate().is_some() {
            return self
                .request_change(
                    super::ToolChange::Unload(name.into()),
                    super::managed::direct_caller(),
                )
                .unwrap_or(false);
        }
        self.unload_inner(name)
    }

    pub(super) fn unload_inner(&self, name: &str) -> bool {
        let mut state = self.state.borrow_mut();
        let Some(Entry::Dynamic {
            current,
            pinned,
            version,
            ..
        }) = state.entries.get_mut(name)
        else {
            return false;
        };
        if current.take().is_none() {
            return false;
        }
        let unloaded_version = *version;
        if pinned.is_none() {
            state.entries.remove(name);
        }
        state.needs_refresh = true;
        drop(state);
        self.emit_lifecycle("unload", name, Some(unloaded_version), "ok", None);
        true
    }

    pub(super) fn restore(&self, store: Box<dyn ToolStore>) -> Result<(), String> {
        #[cfg(feature = "decision-authority")]
        if self
            .state
            .borrow()
            .gate
            .as_ref()
            .is_some_and(|gate| gate.sealed)
        {
            return Err("已授权状态只能在初始装配时恢复".into());
        }
        if self.has_store() {
            return Err("当前会话已配置工具存储".into());
        }
        let mut restored = BTreeMap::new();
        let definitions = match store.load() {
            Ok(definitions) => definitions,
            Err(error) => {
                self.emit_lifecycle("restore", "*", None, "error", Some(error.clone()));
                return Err(error);
            }
        };
        for definition in definitions {
            let name = definition.name.clone();
            if self.state.borrow().entries.contains_key(&name) {
                let error = format!("固化工具 {name} 与宿主工具同名或已注册");
                self.emit_lifecycle("restore", &name, None, "error", Some(error.clone()));
                return Err(error);
            }
            let mut revision = Revision::assemble(definition, &self.executors)
                .map_err(|error| format!("无法恢复工具 {name}：{error}"))?;
            revision.version = Some(1);
            let entry = Entry::Dynamic {
                pinned: Some(Box::new(revision.definition.clone())),
                current: Some(Box::new(revision)),
                version: 1,
            };
            if restored.insert(name.clone(), entry).is_some() {
                return Err(format!("重复的工具定义：{name}"));
            }
        }
        let restored_names: Vec<String> = restored.keys().cloned().collect();
        let mut state = self.state.borrow_mut();
        #[cfg(feature = "decision-authority")]
        if let Some(gate) = &mut state.gate {
            gate.restored(&restored_names);
        }
        state.store = Some(store);
        state.entries.extend(restored);
        state.needs_refresh = true;
        drop(state);
        for name in restored_names {
            self.emit_lifecycle("restore", &name, Some(1), "ok", None);
        }
        Ok(())
    }
}

/// Both the application and model edits use these rules. Model edits validate
/// against the request snapshot and publish only after a successful tool result.
pub(super) fn prepare(
    operation: &str,
    definition: ToolDefinition,
    source: Option<ToolSource>,
    executors: &Executors,
) -> Result<Revision, String> {
    check_edit(operation, &definition.name, source)?;
    Revision::assemble(definition, executors)
}

/// Validate the requested operation without loading or running any executor.
pub(super) fn check_edit(
    operation: &str,
    name: &str,
    source: Option<ToolSource>,
) -> Result<(), String> {
    if source.is_some_and(|source| source != ToolSource::Dynamic) {
        return Err(format!(
            "工具 {name} 由宿主提供，不能由会话修改。请另选工具名创建动态工具。"
        ));
    }
    if (operation == CREATE) == source.is_some() {
        return Err(if source.is_some() {
            format!("工具 {name} 已存在。请用 update_tool 提交完整定义，或换一个名称创建工具。")
        } else {
            format!("工具 {name} 不存在，请先使用 create_tool")
        });
    }
    Ok(())
}
