#[cfg(feature = "execution-authority")]
use std::sync::{Arc, Mutex};

#[cfg(any(feature = "execution-authority", feature = "model-growth-review"))]
use serde::{Deserialize, Serialize};
#[cfg(feature = "execution-authority")]
use serde_json::json;
#[cfg(any(feature = "execution-authority", feature = "model-growth-review"))]
use serde_json::Value;

#[cfg(any(feature = "execution-authority", feature = "model-growth-review"))]
use crate::authority_contracts::Change;
use crate::authority_contracts::{
    ApplicationReceipt, ApplicationStatus, Execution, GrowthApplication, GrowthApplicationFields,
    GrowthApplicationRecord, GrowthCandidate, GrowthFeedback, ScreeningIssue,
};
#[cfg(feature = "execution-authority")]
use crate::authority_contracts::{Authorization, DecisionService, Principal};
use crate::decision_authority::{GrowthApplicationValidator, GrowthScreening};

use super::{ToolCatalog, ToolChange, ToolDefinition, CREATE, UPDATE};

/// Target contract for tool growth. The common screening has already checked
/// stable fields; this validator enforces the exact tool contract and payload.
pub struct ToolApplicationContract {
    script_executor: bool,
}

impl ToolApplicationContract {
    pub fn new(script_executor: bool) -> Self {
        Self { script_executor }
    }
}

impl Default for ToolApplicationContract {
    fn default() -> Self {
        Self::new(false)
    }
}

fn is_external_script_executor(id: &str) -> bool {
    id == "powershell"
}

impl GrowthApplicationValidator for ToolApplicationContract {
    fn validate(&self, application: &GrowthApplication) -> Vec<ScreeningIssue> {
        let mut issues = Vec::new();
        let change = &application.change;
        if change.target.kind != "tool" {
            issues.push(ScreeningIssue::invalid_contract(
                "change.target.kind",
                "工具成长的目标类别必须是 tool",
            ));
        }
        match change.operation.as_str() {
            CREATE => {
                if change.target.version.is_some() {
                    issues.push(ScreeningIssue::invalid_contract(
                        "change.target.version",
                        "创建工具时目标版本必须为空",
                    ));
                }
            }
            UPDATE => {
                if change.target.version.is_none() {
                    issues.push(ScreeningIssue::invalid_contract(
                        "change.target.version",
                        "更新工具时必须绑定当前目标版本",
                    ));
                }
            }
            _ => issues.push(ScreeningIssue::invalid_contract(
                "change.operation",
                "工具成长仅支持 create_tool 或 update_tool",
            )),
        }
        let definition = match serde_json::from_value::<ToolDefinition>(change.payload.clone()) {
            Ok(definition) => Some(definition),
            Err(error) => {
                issues.push(ScreeningIssue::invalid_contract(
                    "change.payload",
                    format!("工具定义契约无效：{error}"),
                ));
                None
            }
        };
        if let Some(definition) = definition {
            if definition.name != change.target.id {
                issues.push(ScreeningIssue::invalid_contract(
                    "change.payload.name",
                    "工具定义名称必须与变更目标一致",
                ));
            }
            let name = definition.name.as_str();
            if name.is_empty()
                || name.len() > 64
                || !name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
                || super::is_reserved_tool_name(name)
            {
                issues.push(ScreeningIssue::invalid_contract(
                    "change.payload.name",
                    "工具名须为 1–64 个 ASCII 字母、数字、下划线或连字符，且不能使用管理工具名",
                ));
            }
            if definition.description.trim().is_empty() {
                issues.push(ScreeningIssue::invalid_contract(
                    "change.payload.description",
                    "工具描述不能为空",
                ));
            }
            if definition.input_schema["type"] != "object" {
                issues.push(ScreeningIssue::invalid_contract(
                    "change.payload.input_schema",
                    "input_schema 须声明 type=object",
                ));
            }
            if definition.executor.trim().is_empty() {
                issues.push(ScreeningIssue::invalid_contract(
                    "change.payload.executor",
                    "必须指定执行器",
                ));
            }
            if !definition.executor.trim().is_empty()
                && is_external_script_executor(&definition.executor)
            {
                if !self.script_executor {
                    issues.push(ScreeningIssue::invalid_contract(
                        "change.payload.executor",
                        format!(
                            "宿主未启用外部脚本执行器 {}，禁止运行具有完整宿主权限的脚本",
                            definition.executor
                        ),
                    ));
                } else {
                    #[cfg(all(feature = "script-executor", any(unix, windows)))]
                    for (field, message) in super::script::validate_script_payload(
                        &definition.implementation,
                        &application.implementation_version,
                    ) {
                        issues.push(ScreeningIssue::invalid_contract(field, message));
                    }
                    #[cfg(not(all(feature = "script-executor", any(unix, windows))))]
                    issues.push(ScreeningIssue::invalid_contract(
                        "change.payload.executor",
                        format!(
                            "当前宿主构建不支持外部脚本执行器 {}，禁止运行具有完整宿主权限的脚本",
                            definition.executor
                        ),
                    ));
                }
            }
        }
        issues
    }
}

/// Standard host screening for tool growth. External script executors stay
/// disabled unless the trusted host explicitly enables them.
pub fn tool_growth_screening() -> GrowthScreening {
    tool_growth_screening_with_script_executor(false)
}

/// Host screening that also validates external script payloads when the trusted
/// host has explicitly enabled a script executor.
pub fn tool_growth_screening_with_script_executor(script_executor: bool) -> GrowthScreening {
    GrowthScreening::new().with_validator("tool", ToolApplicationContract::new(script_executor))
}

impl ToolCatalog {
    /// Submit a unified growth application for a tool create/update change.
    /// The change snapshots the current scope and target generation.
    pub fn submit_growth_application(
        &self,
        request: ToolChange,
        fields: GrowthApplicationFields,
    ) -> Result<ApplicationReceipt, String> {
        let gate = self.gate().ok_or("需要受管理目录")?;
        let change = self.intent(&request, &gate)?;
        gate.authority()?
            .submit_growth_application(fields.into_application(change))
    }

    pub fn growth_application(&self, id: &str) -> Result<Option<GrowthApplicationRecord>, String> {
        let gate = self.gate().ok_or("需要受管理目录")?;
        gate.authority()?.get_growth_application(id)
    }

    pub fn growth_applications(
        &self,
        limit: usize,
    ) -> Result<Vec<GrowthApplicationRecord>, String> {
        let gate = self.gate().ok_or("需要受管理目录")?;
        gate.authority()?.growth_applications(limit)
    }

    pub fn growth_candidates(&self, limit: usize) -> Result<Vec<GrowthCandidate>, String> {
        let gate = self.gate().ok_or("需要受管理目录")?;
        gate.authority()?.growth_candidates(limit)
    }

    pub fn growth_feedback(&self, limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        let gate = self.gate().ok_or("需要受管理目录")?;
        gate.authority()?.growth_feedback(limit)
    }

    pub fn pending_growth_feedback(&self, limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        let gate = self.gate().ok_or("需要受管理目录")?;
        gate.authority()?.pending_growth_feedback(limit)
    }

    pub fn deliver_pending_growth_feedback(&self) -> Result<Vec<GrowthFeedback>, String> {
        let gate = self.gate().ok_or("需要受管理目录")?;
        gate.authority()?.deliver_pending_growth_feedback()
    }

    /// Load an approved candidate only through the existing authorization and
    /// version-bound execution boundary. Pending, rejected, unapproved or stale
    /// candidates return an error and never enter the catalog.
    pub fn load_approved_growth_candidate(
        &self,
        application_id: &str,
    ) -> Result<Execution, String> {
        let gate = self.gate().ok_or("需要受管理目录")?;
        let authority = gate.authority()?;
        let record = authority
            .get_growth_application(application_id)?
            .ok_or_else(|| format!("找不到成长候选 {application_id}"))?;
        if record.status != ApplicationStatus::Approved {
            return Err(format!("成长候选 {application_id} 尚未获准，禁止加载"));
        }
        let application = record.application.ok_or("成长候选缺少申请内容")?;
        if application.change.target.kind != "tool"
            || application.change.target.id.trim().is_empty()
        {
            return Err("成长候选不是工具变更".into());
        }
        let definition: ToolDefinition = serde_json::from_value(application.change.payload.clone())
            .map_err(|_| "成长候选工具定义无效".to_string())?;
        let request = match application.change.operation.as_str() {
            CREATE => ToolChange::Create(definition),
            UPDATE => ToolChange::Update(definition),
            _ => return Err("成长候选操作不是工具创建或更新".into()),
        };
        let grant = authority
            .growth_application_grant(application_id)?
            .ok_or_else(|| format!("成长候选 {application_id} 授权无效、已过期或尚未签发"))?;
        if grant.change != application.change
            || record.decision_id.as_deref() != Some(grant.decision_id())
        {
            return Err("成长候选授权与申请不匹配".into());
        }
        self.execute_authorized(request, &grant)
    }

    /// Load the most recent approved candidate whose change targets this tool
    /// name. Rejected or stale candidates are skipped with their errors kept
    /// when nothing can be loaded.
    pub fn load_approved_growth_candidate_by_tool(&self, name: &str) -> Result<Execution, String> {
        let gate = self.gate().ok_or("需要受管理目录")?;
        let authority = gate.authority()?;
        let candidates = authority.growth_candidates(10_000)?;
        let mut last_error = None;
        for candidate in candidates.iter().rev() {
            if candidate.status != ApplicationStatus::Approved
                || candidate.application.change.target.id != name
            {
                continue;
            }
            match self.load_approved_growth_candidate(&candidate.application_id) {
                Ok(execution) => return Ok(execution),
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| format!("找不到工具 {name} 已获准的成长候选")))
    }
}

/// Result of one authorized trial. Trial execution never publishes the
/// candidate, pins it or writes the tool store. It is not an OS sandbox: an
/// authorized script keeps the host account's full filesystem and network access.
#[cfg(feature = "execution-authority")]
#[derive(Debug, Clone)]
pub struct GrowthTrial {
    pub application_id: String,
    pub implementation_version: String,
    pub decision_id: String,
    pub output: crate::ToolOutput,
    pub outcome_unknown: bool,
    pub record_error: Option<String>,
}

/// Exact trial identity attached to every trial observation event.
#[cfg(feature = "execution-authority")]
#[derive(Debug, Clone)]
pub struct TrialContext {
    pub application_id: String,
    pub decision_id: String,
    pub tool_name: String,
    pub executor: String,
    pub implementation_version: String,
    pub digest: Option<String>,
    pub target_version: Option<u64>,
}

/// Events from the shared tool execution pipeline exposed for an authorized trial.
#[cfg(feature = "execution-authority")]
#[derive(Debug)]
pub enum TrialEvent {
    Started(crate::contracts::ToolIdentity),
    Ended(
        crate::contracts::ToolIdentity,
        crate::contracts::ToolExecutionEnd,
    ),
    Skipped(crate::contracts::ToolIdentity, &'static str),
    Fact(crate::contracts::ToolFact),
}

/// Host observation outlet for authorized trials. A trial never runs without one.
#[cfg(feature = "execution-authority")]
pub trait TrialObserver: Send + Sync {
    fn on_trial_event(&self, context: &TrialContext, event: TrialEvent);
}

#[cfg(any(feature = "execution-authority", feature = "model-growth-review"))]
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TrialPayload {
    application_id: String,
    implementation_version: String,
    definition: ToolDefinition,
    input: Value,
}

#[cfg(feature = "execution-authority")]
struct TrialOutcome {
    output: crate::ToolOutput,
    outcome_unknown: bool,
}

#[cfg(any(feature = "execution-authority", feature = "model-growth-review"))]
pub(crate) fn trial_change(
    record: &GrowthApplicationRecord,
    input: &Value,
) -> Result<Change, String> {
    if record.status == ApplicationStatus::ScreeningRejected {
        return Err("成长候选未通过初筛，禁止试用".into());
    }
    let application = record.application.as_ref().ok_or("成长候选缺少申请内容")?;
    if application.change.target.kind != "tool" || application.change.target.id.trim().is_empty() {
        return Err("成长候选不是工具变更".into());
    }
    if application.change.operation != CREATE && application.change.operation != UPDATE {
        return Err("成长候选操作不是工具创建或更新".into());
    }
    let payload = TrialPayload {
        application_id: record.id.clone(),
        implementation_version: application.implementation_version.clone(),
        definition: serde_json::from_value(application.change.payload.clone())
            .map_err(|_| "成长候选工具定义无效".to_string())?,
        input: input.clone(),
    };
    let payload = serde_json::to_value(payload).map_err(|error| error.to_string())?;
    Ok(Change {
        scope: application.change.scope.clone(),
        operation: "trial_tool".into(),
        target: application.change.target.clone(),
        payload,
    })
}

#[cfg(feature = "execution-authority")]
struct TrialCapability {
    executors: Arc<super::Executors>,
    authority: Arc<dyn DecisionService>,
    application_id: String,
    input: Value,
    outcome: Arc<Mutex<Option<TrialOutcome>>>,
    context: TrialContext,
    observer: Arc<dyn TrialObserver>,
    #[cfg(feature = "model-growth-review")]
    model_review: bool,
    #[cfg(feature = "execution-ipc")]
    apply_budget: Option<std::time::Duration>,
}

#[cfg(feature = "execution-authority")]
impl crate::execution_authority::Capability for TrialCapability {
    #[cfg(feature = "execution-ipc")]
    fn apply_budget(&self) -> Option<std::time::Duration> {
        self.apply_budget
    }

    fn supports(&self, change: &Change) -> bool {
        change.target.kind == "tool" && change.operation == "trial_tool"
    }

    fn current(&self, _: &Change) -> Result<Change, String> {
        let record = self
            .authority
            .get_growth_application(&self.application_id)?
            .ok_or_else(|| format!("找不到成长候选 {}", self.application_id))?;
        trial_change(&record, &self.input)
    }

    fn apply(&self, actual: &Change, acceptance: &Value) -> Result<(), String> {
        if &self.current(actual)? != actual {
            return Err("消费期间成长候选已变化".into());
        }
        if acceptance != &json!({"status": "applied"}) {
            return Err("不支持或无法满足试用验收条件".into());
        }
        let payload: TrialPayload = serde_json::from_value(actual.payload.clone())
            .map_err(|_| "成长候选试用载荷无效".to_string())?;
        if payload.application_id != self.application_id {
            return Err("成长候选试用载荷与申请不匹配".into());
        }
        let revision = super::Revision::assemble(payload.definition, &self.executors)?;
        let arguments = serde_json::to_string(&payload.input).map_err(|e| e.to_string())?;
        revision.parse_arguments(&arguments)?;
        let call = crate::contracts::ToolCall {
            id: format!("trial-{}", actual.target.id),
            name: actual.target.id.clone(),
            arguments,
            thought_signature: None,
        };
        let fact_observer = self.observer.clone();
        let fact_context = self.context.clone();
        let ctx = crate::ToolCtx::new(
            call.id.clone(),
            crate::contracts::CancelToken::default(),
            Arc::new(|_| {}),
        )
        .with_fact_reporter(Arc::new(move |fact| {
            fact_observer.on_trial_event(&fact_context, TrialEvent::Fact(fact));
        }));
        let observer = self.observer.clone();
        let context = self.context.clone();
        let observe = Arc::new(move |event: crate::contracts::ExecutionEvent| {
            let event = match event {
                crate::contracts::ExecutionEvent::Started(identity) => {
                    TrialEvent::Started(identity)
                }
                crate::contracts::ExecutionEvent::Ended(identity, end) => {
                    TrialEvent::Ended(identity, end)
                }
                crate::contracts::ExecutionEvent::Skipped(identity, reason) => {
                    TrialEvent::Skipped(identity, reason)
                }
            };
            observer.on_trial_event(&context, event);
        });
        let mut hook = crate::ports::NoHook;
        let result = crate::tool_execution::invoke_tool(
            Some(&revision),
            &call,
            &ctx,
            Arc::new(crate::ports::InProcessRunner),
            &mut hook,
            observe,
        );
        let outcome_unknown = result.status == crate::contracts::ToolStatus::Unknown;
        #[cfg(feature = "model-growth-review")]
        if self.model_review {
            let status = if outcome_unknown {
                "unknown"
            } else if result.output.is_error {
                "error"
            } else {
                "ok"
            };
            ctx.report_fact(
                crate::contracts::ToolFact::new("tool.trial.result", status).data(
                    "output_digest",
                    crate::decision_authority::model_review::digest(
                        result.output.content.as_bytes(),
                    ),
                ),
            );
        }
        *self.outcome.lock().map_err(|_| "试用结果锁不可用")? = Some(TrialOutcome {
            output: result.output,
            outcome_unknown,
        });
        Ok(())
    }
}

#[cfg(feature = "execution-authority")]
impl ToolCatalog {
    /// Authorize and run one candidate snapshot in isolation through the
    /// existing decision and execution boundary. The candidate never enters the
    /// catalog, pinned store or model registry; a tool error stays a trial result.
    pub fn trial_growth_candidate(
        &self,
        application_id: &str,
        input: Value,
        proposer: Principal,
    ) -> Result<GrowthTrial, String> {
        self.run_growth_trial(application_id, input, proposer, None)
    }

    #[cfg(feature = "model-growth-review")]
    pub fn run_authorized_growth_review_trial(
        &self,
        grant: Authorization,
    ) -> Result<GrowthTrial, String> {
        let payload: TrialPayload = serde_json::from_value(grant.change.payload.clone())
            .map_err(|_| "评审试用授权载荷无效")?;
        self.run_growth_trial(
            &payload.application_id,
            payload.input,
            Principal::new("system", "growth_review"),
            Some(grant),
        )
    }

    fn run_growth_trial(
        &self,
        application_id: &str,
        input: Value,
        proposer: Principal,
        authorization: Option<Authorization>,
    ) -> Result<GrowthTrial, String> {
        let gate = self.gate().ok_or("需要受管理目录")?.clone();
        Self::run_growth_trial_with_gate(
            &self.executors,
            &gate,
            application_id,
            input,
            proposer,
            authorization,
        )
    }

    fn run_growth_trial_with_gate(
        executors: &Arc<super::Executors>,
        gate: &super::managed::Gate,
        application_id: &str,
        input: Value,
        proposer: Principal,
        authorization: Option<Authorization>,
    ) -> Result<GrowthTrial, String> {
        let authority = gate.authority_arc()?;
        let record = authority
            .get_growth_application(application_id)?
            .ok_or_else(|| format!("找不到成长候选 {application_id}"))?;
        let change = trial_change(&record, &input)?;
        let application = record.application.as_ref().ok_or("成长候选缺少申请内容")?;
        let payload: TrialPayload = serde_json::from_value(change.payload.clone())
            .map_err(|_| "成长候选工具定义无效".to_string())?;
        let executor = payload.definition.executor.clone();
        let digest = payload
            .definition
            .implementation
            .get("digest")
            .and_then(Value::as_str)
            .map(str::to_owned);
        #[cfg(feature = "model-growth-review")]
        let digest = if authorization.is_some() {
            Some(
                crate::decision_authority::model_review::implementation_digest(
                    &application.change.payload,
                ),
            )
        } else {
            digest
        };
        let target_version = change.target.version;
        let tool_name = application.change.target.id.clone();
        let revision = super::Revision::assemble(payload.definition, executors)?;
        let arguments = serde_json::to_string(&payload.input).map_err(|e| e.to_string())?;
        revision.parse_arguments(&arguments)?;

        let observer = gate
            .trial_observer
            .clone()
            .ok_or("未配置候选试用观察出口，禁止运行候选试用")?;
        #[cfg(feature = "model-growth-review")]
        let model_review = authorization.is_some();
        let authorization = match authorization {
            Some(grant) if grant.change == change => grant,
            Some(_) => return Err("评审试用授权与精确候选不匹配".into()),
            None => gate.authorize(change, proposer, None)?,
        };
        let decision_id = authorization.decision_id().to_owned();
        let context = TrialContext {
            application_id: application_id.to_owned(),
            decision_id: decision_id.clone(),
            tool_name,
            executor,
            implementation_version: application.implementation_version.clone(),
            digest,
            target_version,
        };
        let outcome = Arc::new(Mutex::new(None));
        let capability = TrialCapability {
            executors: executors.clone(),
            authority: authority.clone(),
            application_id: application_id.to_owned(),
            input,
            outcome: outcome.clone(),
            context,
            observer,
            #[cfg(feature = "model-growth-review")]
            model_review,
            #[cfg(feature = "execution-ipc")]
            apply_budget: revision.executable.execution_budget(),
        };
        let execution = ToolCatalog::execute_capability_with_gate(
            gate,
            &authorization,
            "tool_trial",
            &capability,
        )?;
        if let Err(error) = execution.result {
            return Err(format!("成长候选试用执行失败：{error}"));
        }
        let captured = outcome
            .lock()
            .map_err(|_| "试用结果锁不可用")?
            .take()
            .ok_or("试用能力未返回结果")?;
        Ok(GrowthTrial {
            application_id: application_id.to_owned(),
            implementation_version: application.implementation_version.clone(),
            decision_id,
            output: captured.output,
            outcome_unknown: captured.outcome_unknown,
            record_error: execution.record_error,
        })
    }
}

#[cfg(feature = "model-growth-review")]
#[derive(Clone)]
pub struct ReviewTrialRuntime {
    #[cfg(feature = "execution-authority")]
    executors: Arc<super::Executors>,
    #[cfg(feature = "execution-authority")]
    gate: super::managed::Gate,
}

#[cfg(feature = "model-growth-review")]
impl ReviewTrialRuntime {
    #[cfg(feature = "execution-authority")]
    pub fn run_authorized_growth_review_trial(
        &self,
        grant: Authorization,
    ) -> Result<GrowthTrial, String> {
        let payload: TrialPayload = serde_json::from_value(grant.change.payload.clone())
            .map_err(|_| "评审试用授权载荷无效")?;
        ToolCatalog::run_growth_trial_with_gate(
            &self.executors,
            &self.gate,
            &payload.application_id,
            payload.input,
            Principal::new("system", "growth_review"),
            Some(grant),
        )
    }
}

#[cfg(feature = "model-growth-review")]
impl ToolCatalog {
    #[cfg(feature = "execution-authority")]
    pub fn review_trial_runtime(&self) -> Result<ReviewTrialRuntime, String> {
        let gate = self.gate().ok_or("需要受管理目录")?.clone();
        Ok(ReviewTrialRuntime {
            executors: self.executors.clone(),
            gate,
        })
    }

    #[cfg(not(feature = "execution-authority"))]
    pub fn review_trial_runtime(&self) -> Result<ReviewTrialRuntime, String> {
        self.gate().ok_or("需要受管理目录")?;
        Ok(ReviewTrialRuntime {})
    }
}

#[cfg(feature = "execution-authority")]
impl ToolCatalog {
    /// Install the mandatory observation outlet for authorized candidate trials.
    pub fn set_trial_observer(&self, observer: Arc<dyn TrialObserver>) {
        if let Some(gate) = &mut self.state.borrow_mut().gate {
            gate.trial_observer = Some(observer);
        }
    }
}
