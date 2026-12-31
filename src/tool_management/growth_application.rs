use crate::authority_contracts::{
    ApplicationReceipt, ApplicationStatus, Execution, GrowthApplication, GrowthApplicationFields,
    GrowthApplicationRecord, GrowthCandidate, GrowthFeedback, ScreeningIssue,
};
use crate::decision_authority::{GrowthApplicationValidator, GrowthScreening};

use super::{ToolCatalog, ToolChange, ToolDefinition, CREATE, UPDATE};

/// Target contract for tool growth. The common screening has already checked
/// stable fields; this validator enforces the exact tool contract and payload.
pub struct ToolApplicationContract;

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
        }
        issues
    }
}

/// Standard host screening for tool growth. Additional requestable permissions
/// can be chained with `GrowthScreening::with_permission`.
pub fn tool_growth_screening() -> GrowthScreening {
    GrowthScreening::new().with_validator("tool", ToolApplicationContract)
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
