use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use crate::Tool;

use super::{Executors, Revision, ToolDefinition, ToolStore, CREATE, UPDATE};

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
    store: Option<Box<dyn ToolStore>>,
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
        if state.entries.contains_key(&name) {
            return Err(format!("宿主工具名冲突：{name}"));
        }
        state.entries.insert(name, Entry::Static { tool, active });
        state.needs_refresh = true;
        Ok(())
    }

    /// Only the application can change authorization of non-dynamic tools.
    pub fn set_active(&self, name: &str, enabled: bool) -> Result<(), String> {
        let mut state = self.state.borrow_mut();
        let Some(Entry::Static { active, .. }) = state.entries.get_mut(name) else {
            return Err(format!("找不到宿主管理的工具 {name}"));
        };
        if *active != enabled {
            *active = enabled;
            state.needs_refresh = true;
        }
        Ok(())
    }

    pub fn create(&self, definition: ToolDefinition) -> Result<(), String> {
        self.edit(CREATE, definition)
    }

    pub fn update(&self, definition: ToolDefinition) -> Result<(), String> {
        self.edit(UPDATE, definition)
    }

    fn edit(&self, operation: &str, definition: ToolDefinition) -> Result<(), String> {
        let source = self
            .state
            .borrow()
            .entries
            .get(&definition.name)
            .and_then(Entry::reserved_source);
        let revision = prepare(operation, definition, source, &self.executors)?;
        self.publish(revision);
        Ok(())
    }

    pub(super) fn publish(&self, revision: Revision) {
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
            *version += 1;
            *current = Some(Box::new(revision));
            state.needs_refresh = true;
        }
    }

    pub fn has_store(&self) -> bool {
        self.state.borrow().store.is_some()
    }

    pub fn pin(&self, name: &str) -> Result<(), String> {
        let definition = self
            .definition(name)
            .ok_or_else(|| format!("找不到已发布的工具 {name}"))?;
        self.state
            .borrow()
            .store
            .as_ref()
            .ok_or("未配置工具存储")?
            .save(&definition)?;
        if let Some(Entry::Dynamic { pinned, .. }) = self.state.borrow_mut().entries.get_mut(name) {
            *pinned = Some(Box::new(definition));
        }
        Ok(())
    }

    pub fn unpin(&self, name: &str) -> Result<bool, String> {
        let removed = self
            .state
            .borrow()
            .store
            .as_ref()
            .ok_or("未配置工具存储")?
            .remove(name)?;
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
        Ok(removed)
    }

    pub fn unload(&self, name: &str) -> bool {
        let mut state = self.state.borrow_mut();
        let Some(Entry::Dynamic {
            current, pinned, ..
        }) = state.entries.get_mut(name)
        else {
            return false;
        };
        if current.take().is_none() {
            return false;
        }
        if pinned.is_none() {
            state.entries.remove(name);
        }
        state.needs_refresh = true;
        true
    }

    pub(super) fn restore(&self, store: Box<dyn ToolStore>) -> Result<(), String> {
        if self.has_store() {
            return Err("当前会话已配置工具存储".into());
        }
        let mut restored = BTreeMap::new();
        for definition in store.load()? {
            let name = definition.name.clone();
            if self.state.borrow().entries.contains_key(&name) {
                return Err(format!("固化工具 {name} 与宿主工具同名或已注册"));
            }
            let revision = Revision::assemble(definition, &self.executors)
                .map_err(|error| format!("无法恢复工具 {name}：{error}"))?;
            let entry = Entry::Dynamic {
                pinned: Some(Box::new(revision.definition.clone())),
                current: Some(Box::new(revision)),
                version: 1,
            };
            if restored.insert(name.clone(), entry).is_some() {
                return Err(format!("重复的工具定义：{name}"));
            }
        }
        let mut state = self.state.borrow_mut();
        state.store = Some(store);
        state.entries.extend(restored);
        state.needs_refresh = true;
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
    let name = &definition.name;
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
    Revision::assemble(definition, executors)
}
