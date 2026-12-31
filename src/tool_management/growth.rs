use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use super::catalog::{prepare, Entry, StaticTool};
use super::{Executors, Revision, ToolCatalog, ToolDefinition, ToolSource, ToolStore, CREATE};
#[cfg(feature = "decision-authority")]
use crate::authority_contracts::{
    ApplicationRelation, ApplicationStatus, GrowthApplicationFields, GrowthDependency,
    GrowthPermission, Principal,
};
use crate::{
    HookUpdate, Registry, StepDecision, StepInfo, Tool, ToolCtx, ToolExecutionMode, ToolOutput,
    ToolOutputLimits, TurnHooks,
};

enum PendingEdit {
    Prepared(Revision),
    #[cfg(feature = "decision-authority")]
    Authorized {
        operation: &'static str,
        definition: ToolDefinition,
        authorization: crate::decision_authority::Authorization,
    },
}

impl PendingEdit {
    fn name(&self) -> &str {
        match self {
            Self::Prepared(revision) => revision.name(),
            #[cfg(feature = "decision-authority")]
            Self::Authorized { definition, .. } => &definition.name,
        }
    }
}

type Pending = Arc<Mutex<BTreeMap<String, PendingEdit>>>;

#[cfg(feature = "model-growth-review")]
type ReviewRequests = Arc<Mutex<BTreeMap<String, String>>>;
#[cfg(feature = "model-growth-review")]
type ReviewHandler =
    Box<dyn FnMut(Arc<super::ReviewTrialRuntime>, &str) -> Result<bool, String> + Send>;

#[cfg(feature = "model-growth-review")]
struct ReviewResult {
    application_id: String,
    outcome: Result<bool, String>,
}

#[cfg(feature = "model-growth-review")]
struct PendingReviews {
    requests: ReviewRequests,
    sender: std::sync::mpsc::Sender<String>,
    completed: Arc<Mutex<Vec<ReviewResult>>>,
}

struct EditTool {
    name: &'static str,
    sources: Arc<BTreeMap<String, ToolSource>>,
    executors: Arc<Executors>,
    pending: Pending,
    schema: String,
    #[cfg(feature = "decision-authority")]
    gate: Option<super::managed::Gate>,
}

impl EditTool {
    fn pending_for(
        &self,
        name: &str,
    ) -> Result<MutexGuard<'_, BTreeMap<String, PendingEdit>>, String> {
        let pending = self.pending.lock().map_err(|_| "工具变更队列无法访问")?;
        if pending.values().any(|edit| edit.name() == name) {
            return Err(format!("工具 {name} 本步已有待生效的变更"));
        }
        Ok(pending)
    }
}

fn edit_arguments(arguments: &str) -> Result<ToolDefinition, String> {
    if arguments.len() > 16 * 1024 {
        return Err("工具定义超过 16 KiB".into());
    }
    serde_json::from_str(arguments).map_err(|e| format!("无效的工具定义：{e}"))
}

impl Tool for EditTool {
    fn validate_arguments(&self, arguments: &str, _: &ToolCtx) -> Result<(), String> {
        edit_arguments(arguments).map(|_| ())
    }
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
        let definition = edit_arguments(arguments)?;
        let name = &definition.name;
        let source = self.sources.get(name).copied();
        if ctx.is_cancelled() {
            return Err("工具变更已取消".into());
        }

        #[cfg(feature = "decision-authority")]
        if let Some(gate) = &self.gate {
            super::catalog::check_edit(self.name, name, source)?;
            let mut pending = self.pending_for(name)?;
            let change = gate.change(
                name,
                self.name,
                super::managed::definition_payload(&definition)?,
            );
            let authorization = gate.authorize(
                change,
                crate::decision_authority::Principal::new("model", "agent-model"),
                Some(ctx.call_id().into()),
            )?;
            let result = format!(
                "{} 已接受 {name}。决策 {} 已批准，待步边界核验、装配并发布。",
                self.name,
                authorization.decision_id()
            );
            pending.insert(
                ctx.call_id().to_owned(),
                PendingEdit::Authorized {
                    operation: self.name,
                    definition,
                    authorization,
                },
            );
            return Ok(ToolOutput::ok(result));
        }
        let revision = prepare(self.name, definition, source, &self.executors)?;
        if ctx.is_cancelled() {
            return Err("工具变更已取消".into());
        }
        let mut pending = self.pending_for(revision.name())?;
        let result = format!(
            "{} 已接受 {}，下一个模型请求可用",
            self.name,
            revision.name()
        );
        pending.insert(ctx.call_id().to_owned(), PendingEdit::Prepared(revision));
        Ok(ToolOutput::ok(result))
    }
}

/// Per-agent publication hook. Give the agent an initial registry and install
/// this hook to refresh its view after accepted edits or host changes.
pub struct Growth {
    catalog: ToolCatalog,
    pending: Pending,
    #[cfg(feature = "model-growth-review")]
    reviews: Option<PendingReviews>,
}

impl Growth {
    pub fn new(executors: Executors) -> Self {
        Self {
            catalog: ToolCatalog::new(executors),
            pending: Pending::default(),
            #[cfg(feature = "model-growth-review")]
            reviews: None,
        }
    }

    #[cfg(feature = "decision-authority")]
    pub fn managed(
        executors: Executors,
        authority: Option<Arc<dyn crate::authority_contracts::DecisionService>>,
    ) -> Self {
        let growth = Self::new(executors);
        {
            let mut state = growth.catalog.state.borrow_mut();
            state.gate = Some(super::managed::Gate::new(authority));
            for kind in [GrowthToolKind::Submit, GrowthToolKind::Candidates] {
                let name = kind.name().to_owned();
                state.entries.insert(
                    name,
                    Entry::Static {
                        tool: StaticTool::Growth(kind),
                        active: true,
                    },
                );
            }
        }
        growth
    }

    /// Host-supplied applicant and session injected into model growth
    /// applications. Model tool arguments cannot override either value.
    #[cfg(feature = "decision-authority")]
    pub fn with_growth_context(self, applicant: Principal, session_id: Option<String>) -> Self {
        if let Some(gate) = &mut self.catalog.state.borrow_mut().gate {
            gate.growth_applicant = applicant;
            gate.growth_session_id = session_id;
        }
        self
    }

    /// Arrange review off the Agent loop. Completed approvals are published at
    /// the next request/step boundary, never from the reviewer thread.
    #[cfg(feature = "model-growth-review")]
    pub fn with_model_review(
        mut self,
        handle: impl FnMut(Arc<super::ReviewTrialRuntime>, &str) -> Result<bool, String>
            + Send
            + 'static,
    ) -> Self {
        let (sender, receiver) = std::sync::mpsc::channel::<String>();
        let completed = Arc::new(Mutex::new(Vec::<ReviewResult>::new()));
        let worker_completed = completed.clone();
        let runtime = self.catalog.review_trial_runtime().map(Arc::new);
        let mut handle: ReviewHandler = Box::new(handle);
        std::thread::Builder::new()
            .name("fasti-growth-review".into())
            .spawn(move || {
                for application_id in receiver {
                    let outcome = match &runtime {
                        Ok(runtime) => handle(runtime.clone(), &application_id),
                        Err(error) => Err(error.clone()),
                    };
                    if let Ok(mut results) = worker_completed.lock() {
                        results.push(ReviewResult {
                            application_id,
                            outcome,
                        });
                    }
                }
            })
            .expect("spawn growth review worker");
        self.reviews = Some(PendingReviews {
            requests: ReviewRequests::default(),
            sender,
            completed,
        });
        self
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
                    #[cfg(feature = "decision-authority")]
                    StaticTool::Growth(kind) => Box::new(GrowthTool {
                        kind: *kind,
                        gate: state.gate.clone().expect("成长工具只能出现在受管理目录"),
                        #[cfg(feature = "model-growth-review")]
                        reviews: self.reviews.as_ref().map(|review| review.requests.clone()),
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

    fn publish_edit(&self, edit: PendingEdit, notes: &mut Vec<String>) {
        let name = edit.name().to_owned();
        let result = match edit {
            PendingEdit::Prepared(revision) => self.catalog.publish(revision),
            #[cfg(feature = "decision-authority")]
            PendingEdit::Authorized {
                operation,
                definition,
                authorization,
            } => {
                let id = authorization.decision_id();
                let request = match operation {
                    CREATE => super::ToolChange::Create(definition),
                    super::UPDATE => super::ToolChange::Update(definition),
                    _ => unreachable!("only edit tools enqueue definitions"),
                };
                self.catalog.execute_authorized(request, &authorization).and_then(|execution| {
                    if let Some(error) = execution.record_error {
                        let actual = if execution.result.is_ok() { "已发布" } else { "未发布" };
                        notes.push(format!(
                            "工具 {name} {actual}。决策 {id} 的终态记录异常，后续工具变更已暂停：{error}"
                        ));
                    }
                    execution.result
                }).map_err(|error| format!("决策 {id}：{error}"))
            }
        };
        if let Err(error) = result {
            notes.push(format!("工具 {name} 的发布失败：{error}"));
        }
    }

    #[cfg(feature = "model-growth-review")]
    fn poll_model_reviews(&self, notes: &mut Vec<String>) {
        let Some(review) = &self.reviews else {
            return;
        };
        let results = std::mem::take(&mut *review.completed.lock().expect("growth reviews"));
        for result in results {
            let id = result.application_id;
            match result.outcome {
                Err(error) => notes.push(format!("成长申请 {id} 评审未完成：{error}")),
                Ok(false) => notes.push(format!("成长申请 {id} 已退回，详见成长评审反馈")),
                Ok(true) => {
                    let published = self
                        .catalog
                        .load_approved_growth_candidate(&id)
                        .and_then(|execution| execution.result);
                    match published {
                        Ok(()) => notes.push(format!("成长申请 {id} 已批准并发布到当前会话")),
                        Err(error) => {
                            notes.push(format!("成长申请 {id} 已批准，但在步边界发布失败：{error}"))
                        }
                    }
                }
            }
        }
    }

    fn refresh(&self) -> Option<HookUpdate> {
        let dirty = std::mem::take(&mut self.catalog.state.borrow_mut().needs_refresh);
        dirty.then(|| HookUpdate {
            tools: Some(self.registry()),
            ..HookUpdate::default()
        })
    }
}

#[cfg(feature = "decision-authority")]
#[derive(Clone, Copy)]
pub(super) enum GrowthToolKind {
    Submit,
    Candidates,
}

#[cfg(feature = "decision-authority")]
impl GrowthToolKind {
    fn name(self) -> &'static str {
        match self {
            Self::Submit => super::GROWTH_SUBMIT,
            Self::Candidates => super::GROWTH_CANDIDATES,
        }
    }
}

#[cfg(feature = "decision-authority")]
const SUBMIT_SCHEMA: &str = r#"{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "operation": {"type": "string", "enum": ["create_tool", "update_tool"]},
    "definition": {"type": "object", "description": "完整工具定义：name、description、input_schema、executor、implementation"},
    "goal": {"type": "string", "description": "期望达成的成长目标"},
    "implementation_version": {"type": "string", "description": "待评审的实现版本标识"},
    "evidence_ids": {"type": "array", "items": {"type": "string"}, "description": "观察证据引用"},
    "acceptance": {"description": "非空验收条件 JSON"},
    "dependencies": {"type": "array", "items": {"type": "object"}},
    "permissions": {"type": "array", "items": {"type": "object"}},
    "extension": {"type": "object", "description": "成长对象专属扩展"},
    "relation": {"type": "object", "description": "关联原申请：application_id 与 kind"}
  },
  "required": ["operation", "definition", "goal", "implementation_version", "evidence_ids", "acceptance"]
}"#;

#[cfg(feature = "decision-authority")]
const CANDIDATES_SCHEMA: &str = r#"{
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "limit": {"type": "integer", "minimum": 1, "maximum": 100, "description": "返回候选数量上限，默认 20"}
  }
}"#;

#[cfg(feature = "decision-authority")]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmitGrowthArguments {
    operation: String,
    definition: ToolDefinition,
    goal: String,
    implementation_version: String,
    #[serde(default)]
    evidence_ids: Vec<String>,
    acceptance: serde_json::Value,
    #[serde(default)]
    dependencies: Vec<GrowthDependency>,
    #[serde(default)]
    permissions: Vec<GrowthPermission>,
    #[serde(default = "empty_object")]
    extension: serde_json::Value,
    #[serde(default)]
    relation: Option<ApplicationRelation>,
}

#[cfg(feature = "decision-authority")]
fn empty_object() -> serde_json::Value {
    serde_json::json!({})
}

#[cfg(feature = "decision-authority")]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CandidatesArguments {
    #[serde(default)]
    limit: Option<usize>,
}

#[cfg(feature = "decision-authority")]
struct GrowthTool {
    kind: GrowthToolKind,
    gate: super::managed::Gate,
    #[cfg(feature = "model-growth-review")]
    reviews: Option<ReviewRequests>,
}

#[cfg(feature = "decision-authority")]
impl GrowthTool {
    fn submit(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        if arguments.len() > 16 * 1024 {
            return Err("成长申请参数超过 16 KiB".into());
        }
        if ctx.is_cancelled() {
            return Err("成长申请已取消".into());
        }
        let args: SubmitGrowthArguments = serde_json::from_str(arguments)
            .map_err(|error| format!("无效的成长申请参数：{error}"))?;
        let operation = match args.operation.as_str() {
            super::CREATE => super::CREATE,
            super::UPDATE => super::UPDATE,
            _ => return Err("operation 仅支持 create_tool 或 update_tool".into()),
        };
        let payload = super::managed::definition_payload(&args.definition)?;
        let change = self.gate.change(&args.definition.name, operation, payload);
        let mut references = self.gate.references(Some(ctx.call_id()));
        references.evidence_ids = args.evidence_ids;
        let fields = GrowthApplicationFields {
            applicant: self.gate.growth_applicant.clone(),
            goal: args.goal,
            implementation_version: args.implementation_version,
            references,
            dependencies: args.dependencies,
            permissions: args.permissions,
            acceptance: args.acceptance,
            extension: args.extension,
            session_id: self.gate.growth_session_id.clone(),
            relation: args.relation,
        };
        let authority = self.gate.authority_arc()?;
        let receipt = authority.submit_growth_application(fields.into_application(change))?;
        if receipt.status == ApplicationStatus::PendingReview {
            self.schedule_review(authority, ctx.call_id(), &receipt.application_id)?;
        }
        serde_json::to_string(&receipt)
            .map(ToolOutput::ok)
            .map_err(|error| format!("成长申请回执无法序列化：{error}"))
    }

    fn schedule_review(
        &self,
        authority: Arc<dyn crate::authority_contracts::DecisionService>,
        _call_id: &str,
        application_id: &str,
    ) -> Result<(), String> {
        #[cfg(feature = "model-growth-review")]
        if let Some(queue) = &self.reviews {
            queue
                .lock()
                .map_err(|_| "成长评审队列不可用")?
                .insert(_call_id.into(), application_id.into());
            return Ok(());
        }
        let application_id = application_id.to_owned();
        let _ = std::thread::Builder::new()
            .name("growth-review".into())
            .spawn(move || {
                let _ = authority.review_growth_application(&application_id);
                let _ = authority.deliver_pending_growth_feedback();
            });
        Ok(())
    }

    fn candidates(&self, arguments: &str) -> Result<ToolOutput, String> {
        let args: CandidatesArguments = serde_json::from_str(arguments)
            .map_err(|error| format!("无效的候选查询参数：{error}"))?;
        let limit = args.limit.unwrap_or(20).min(100);
        let authority = self.gate.authority_arc()?;
        let candidates = authority.growth_candidates(limit)?;
        serde_json::to_string(&candidates)
            .map(ToolOutput::ok)
            .map_err(|error| format!("成长候选无法序列化：{error}"))
    }
}

#[cfg(feature = "decision-authority")]
impl Tool for GrowthTool {
    fn name(&self) -> &str {
        self.kind.name()
    }

    fn description(&self) -> &str {
        match self.kind {
            GrowthToolKind::Submit => {
                #[cfg(feature = "model-growth-review")]
                if self.reviews.is_some() {
                    return "提交工具成长申请。宿主注入发起者与会话身份。初筛通过后在步边界评审，需要时通过授权试用。批准后发布到当前会话，固化须单独授权。";
                }
                "提交工具成长申请。宿主注入发起者与会话身份；初筛通过后异步评审，不阻塞当前步骤，评审结果通过会话反馈回传。"
            }
            GrowthToolKind::Candidates => {
                "查询已持久化的成长候选，包括待评审、已退回（含退回证据）与已获准但尚未加载的候选。"
            }
        }
    }

    fn json_schema(&self) -> &str {
        match self.kind {
            GrowthToolKind::Submit => SUBMIT_SCHEMA,
            GrowthToolKind::Candidates => CANDIDATES_SCHEMA,
        }
    }

    fn validate_arguments(&self, arguments: &str, _: &ToolCtx) -> Result<(), String> {
        match self.kind {
            GrowthToolKind::Submit => {
                if arguments.len() > 16 * 1024 {
                    return Err("成长申请参数超过 16 KiB".into());
                }
                serde_json::from_str::<SubmitGrowthArguments>(arguments)
                    .map(|_| ())
                    .map_err(|error| format!("无效的成长申请参数：{error}"))
            }
            GrowthToolKind::Candidates => serde_json::from_str::<CandidatesArguments>(arguments)
                .map(|_| ())
                .map_err(|error| format!("无效的候选查询参数：{error}")),
        }
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        match self.kind {
            GrowthToolKind::Submit => self.submit(arguments, ctx),
            GrowthToolKind::Candidates => self.candidates(arguments),
        }
    }
}

// A registry is replaced at request boundaries. Keep the same host instances
// across replacements, including their execution preferences and output limits.
struct HostTool(Arc<dyn Tool>);

impl Tool for HostTool {
    fn version(&self) -> Option<String> {
        self.0.version()
    }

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

    fn validate_arguments(&self, arguments: &str, ctx: &ToolCtx) -> Result<(), String> {
        self.0.validate_arguments(arguments, ctx)
    }

    fn result_data(&self, output: &ToolOutput) -> Option<serde_json::Value> {
        self.0.result_data(output)
    }
    fn failure_message(&self, output: &ToolOutput) -> String {
        self.0.failure_message(output)
    }
    fn outcome_unknown(&self, output: &ToolOutput) -> bool {
        self.0.outcome_unknown(output)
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
        #[cfg(not(feature = "model-growth-review"))]
        let notes = Vec::<String>::new();
        #[cfg(feature = "model-growth-review")]
        let mut notes = Vec::<String>::new();
        #[cfg(feature = "model-growth-review")]
        self.poll_model_reviews(&mut notes);
        // Discard an interrupted batch that never made it to after_step.
        self.pending.lock().expect("growth pending").clear();
        #[cfg(feature = "model-growth-review")]
        if let Some(review) = &self.reviews {
            review.requests.lock().expect("growth reviews").clear();
        }
        let mut update = self.refresh();
        if !notes.is_empty() {
            update.get_or_insert_with(HookUpdate::default).notes = notes;
        }
        update
    }

    async fn after_step(&mut self, info: &StepInfo) -> (StepDecision, Option<HookUpdate>) {
        let mut pending = std::mem::take(&mut *self.pending.lock().expect("growth pending"));
        let mut notes = Vec::new();
        for (id, is_error, _) in &info.tool_results {
            if !is_error {
                if let Some(edit) = pending.remove(id) {
                    self.publish_edit(edit, &mut notes);
                }
            }
        }
        #[cfg(feature = "model-growth-review")]
        if let Some(review) = &self.reviews {
            let mut requests =
                std::mem::take(&mut *review.requests.lock().expect("growth reviews"));
            for (call_id, is_error, _) in &info.tool_results {
                if let Some(id) = requests.remove(call_id).filter(|_| !is_error) {
                    if review.sender.send(id.clone()).is_err() {
                        notes.push(format!("成长申请 {id} 评审工作线程不可用，尚未裁决"));
                    }
                }
            }
        }
        #[cfg(feature = "model-growth-review")]
        self.poll_model_reviews(&mut notes);
        let mut update = self.refresh();
        if !notes.is_empty() {
            update.get_or_insert_with(HookUpdate::default).notes = notes;
        }
        (StepDecision::Default, update)
    }
}
