//! Submission screening and active-session feedback routing for growth applications.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde_json::{Map, Value};

use crate::agent::{SteerHandle, Turn};
use crate::authority_contracts::{
    ApplicationStatus, GrowthApplication, GrowthFeedback, GrowthPermission, ScreeningIssue,
    GROWTH_APPLICATION_SCHEMA_VERSION,
};

/// Target-specific contract validation registered by the host. The common
/// fields are checked by [`GrowthScreening`]; a validator may inspect the exact
/// implementation payload, target-specific extension and version binding.
pub trait GrowthApplicationValidator: Send + Sync {
    fn validate(&self, application: &GrowthApplication) -> Vec<ScreeningIssue>;
}

/// Host-configured programmatic screening. Passing screening only accepts the
/// application for asynchronous review; it never approves a change.
#[derive(Default)]
pub struct GrowthScreening {
    requestable_permissions: Vec<GrowthPermission>,
    validators: BTreeMap<String, Box<dyn GrowthApplicationValidator>>,
}

impl GrowthScreening {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_permission(mut self, permission: GrowthPermission) -> Self {
        self.requestable_permissions.push(permission);
        self
    }

    pub fn with_validator(
        mut self,
        target_kind: impl Into<String>,
        validator: impl GrowthApplicationValidator + 'static,
    ) -> Self {
        self.validators
            .insert(target_kind.into(), Box::new(validator));
        self
    }

    pub fn is_requestable(&self, permission: &GrowthPermission) -> bool {
        self.requestable_permissions.contains(permission)
    }

    pub fn validate(&self, application: &GrowthApplication) -> Vec<ScreeningIssue> {
        let mut issues = Vec::new();
        if application.schema_version != GROWTH_APPLICATION_SCHEMA_VERSION {
            issues.push(ScreeningIssue::unsupported_schema(
                "schema_version",
                format!(
                    "只支持成长申请契约版本 {GROWTH_APPLICATION_SCHEMA_VERSION}，收到 {}",
                    application.schema_version
                ),
            ));
        }
        require_text(&mut issues, "applicant.kind", &application.applicant.kind);
        require_text(&mut issues, "applicant.id", &application.applicant.id);
        require_text(&mut issues, "goal", &application.goal);
        require_text(
            &mut issues,
            "change.target.kind",
            &application.change.target.kind,
        );
        require_text(
            &mut issues,
            "change.target.id",
            &application.change.target.id,
        );
        require_text(
            &mut issues,
            "change.operation",
            &application.change.operation,
        );
        require_text(&mut issues, "change.scope", &application.change.scope);
        require_text(
            &mut issues,
            "implementation_version",
            &application.implementation_version,
        );
        if application.implementation_version.len() > 128 {
            issues.push(ScreeningIssue::invalid_contract(
                "implementation_version",
                "implementation_version 不能超过 128 个字节",
            ));
        }
        if !application.change.payload.is_object() {
            issues.push(ScreeningIssue::invalid_contract(
                "change.payload",
                "具体实现必须是 JSON 对象",
            ));
        } else if application
            .change
            .payload
            .as_object()
            .is_some_and(Map::is_empty)
        {
            issues.push(ScreeningIssue::missing(
                "change.payload",
                "具体实现不能为空",
            ));
        }
        if application.references.evidence_ids.is_empty() {
            issues.push(ScreeningIssue::missing(
                "references.evidence_ids",
                "至少需要一条观察证据引用",
            ));
        }
        for (index, evidence) in application.references.evidence_ids.iter().enumerate() {
            if evidence.trim().is_empty() {
                issues.push(ScreeningIssue::invalid_contract(
                    format!("references.evidence_ids[{index}]"),
                    "观察证据引用不能为空",
                ));
            }
        }
        for (index, dependency) in application.dependencies.iter().enumerate() {
            require_text(
                &mut issues,
                format!("dependencies[{index}].kind"),
                &dependency.kind,
            );
            require_text(
                &mut issues,
                format!("dependencies[{index}].id"),
                &dependency.id,
            );
            if dependency
                .version
                .as_deref()
                .is_some_and(|version| version.trim().is_empty())
            {
                issues.push(ScreeningIssue::invalid_contract(
                    format!("dependencies[{index}].version"),
                    "依赖版本不能为空字符串",
                ));
            }
        }
        for (index, permission) in application.permissions.iter().enumerate() {
            require_text(
                &mut issues,
                format!("permissions[{index}].resource"),
                &permission.resource,
            );
            require_text(
                &mut issues,
                format!("permissions[{index}].action"),
                &permission.action,
            );
            if !permission.resource.trim().is_empty()
                && !permission.action.trim().is_empty()
                && !self.is_requestable(permission)
            {
                issues.push(ScreeningIssue::permission_not_requestable(
                    format!("permissions[{index}]"),
                    format!(
                        "权限 {}:{} 不可申请",
                        permission.resource, permission.action
                    ),
                ));
            }
        }
        if !meaningful_value(&application.acceptance) {
            issues.push(ScreeningIssue::missing(
                "acceptance",
                "必须声明非空的验收条件",
            ));
        }
        if !application.extension.is_object() {
            issues.push(ScreeningIssue::invalid_contract(
                "extension",
                "成长对象专属扩展必须是 JSON 对象",
            ));
        }
        if application
            .session_id
            .as_deref()
            .is_some_and(|session| session.trim().is_empty())
        {
            issues.push(ScreeningIssue::invalid_contract(
                "session_id",
                "会话关联不能为空字符串",
            ));
        }
        if let Some(relation) = &application.relation {
            if relation.application_id.trim().is_empty() {
                issues.push(ScreeningIssue::missing(
                    "relation.application_id",
                    "关联原申请必须指定申请 ID",
                ));
            }
        }
        if application.change.target.kind == "decision_authority" {
            issues.push(ScreeningIssue::invalid_contract(
                "change.target.kind",
                "决策权限只能由可信宿主配置",
            ));
        }
        if let Some(validator) = self.validators.get(&application.change.target.kind) {
            issues.extend(validator.validate(application));
        } else if application.change.target.kind != "decision_authority" {
            issues.push(ScreeningIssue::invalid_contract(
                "change.target.kind",
                format!("未注册成长对象契约 {}", application.change.target.kind),
            ));
        }
        issues
    }
}

fn require_text(issues: &mut Vec<ScreeningIssue>, field: impl Into<String>, value: &str) {
    if value.trim().is_empty() {
        let field = field.into();
        issues.push(ScreeningIssue::missing(
            field.clone(),
            format!("缺少必填字段 {field}"),
        ));
    }
}

fn meaningful_value(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(_) => true,
        Value::Number(_) => true,
        Value::String(text) => !text.trim().is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

const TOP_FIELDS: [&str; 10] = [
    "schema_version",
    "applicant",
    "goal",
    "change",
    "implementation_version",
    "references",
    "dependencies",
    "permissions",
    "acceptance",
    "extension",
];

fn missing_field(
    object: &Map<String, Value>,
    key: &str,
    path: &str,
    issues: &mut Vec<ScreeningIssue>,
) {
    if !object.get(key).is_some_and(|value| !value.is_null()) {
        issues.push(ScreeningIssue::missing(
            path,
            format!("缺少必填字段 {path}"),
        ));
    }
}

fn check_object_fields(value: &Value, path: &str, keys: &[&str], issues: &mut Vec<ScreeningIssue>) {
    let Some(object) = value.as_object() else {
        issues.push(ScreeningIssue::invalid_contract(
            path,
            format!("{path} 必须是 JSON 对象"),
        ));
        return;
    };
    for key in keys {
        missing_field(object, key, &format!("{path}.{key}"), issues);
    }
}

/// Parse a submitted JSON document and report missing fields with stable field
/// paths before deserializing the typed contract.
pub fn parse_growth_application(
    document: &Value,
) -> Result<GrowthApplication, Vec<ScreeningIssue>> {
    let Some(object) = document.as_object() else {
        return Err(vec![ScreeningIssue::invalid_contract(
            "$",
            "成长申请必须是 JSON 对象",
        )]);
    };
    let mut issues = Vec::new();
    for key in TOP_FIELDS {
        missing_field(object, key, key, &mut issues);
    }
    if let Some(applicant) = object.get("applicant").filter(|value| !value.is_null()) {
        check_object_fields(applicant, "applicant", &["kind", "id"], &mut issues);
    }
    if let Some(change) = object.get("change").filter(|value| !value.is_null()) {
        check_object_fields(
            change,
            "change",
            &["target", "operation", "scope", "payload"],
            &mut issues,
        );
        if let Some(target) = change
            .as_object()
            .and_then(|change| change.get("target"))
            .filter(|value| !value.is_null())
        {
            check_object_fields(target, "change.target", &["kind", "id"], &mut issues);
        }
    }
    if let Some(references) = object.get("references").filter(|value| !value.is_null()) {
        check_object_fields(references, "references", &["evidence_ids"], &mut issues);
    }
    if let Some(dependencies) = object.get("dependencies").filter(|value| !value.is_null()) {
        if let Some(items) = dependencies.as_array() {
            for (index, item) in items.iter().enumerate() {
                check_object_fields(
                    item,
                    &format!("dependencies[{index}]"),
                    &["kind", "id"],
                    &mut issues,
                );
            }
        } else {
            issues.push(ScreeningIssue::invalid_contract(
                "dependencies",
                "dependencies 必须是数组",
            ));
        }
    }
    if let Some(permissions) = object.get("permissions").filter(|value| !value.is_null()) {
        if let Some(items) = permissions.as_array() {
            for (index, item) in items.iter().enumerate() {
                check_object_fields(
                    item,
                    &format!("permissions[{index}]"),
                    &["resource", "action"],
                    &mut issues,
                );
            }
        } else {
            issues.push(ScreeningIssue::invalid_contract(
                "permissions",
                "permissions 必须是数组",
            ));
        }
    }
    if !issues.is_empty() {
        return Err(issues);
    }
    serde_json::from_value::<GrowthApplication>(document.clone()).map_err(|error| {
        vec![ScreeningIssue::invalid_contract(
            "$",
            format!("成长申请契约无效：{error}"),
        )]
    })
}

/// Routes decision feedback to an active session through its existing
/// `SteerHandle`. Detaching a session leaves later feedback pending; the
/// router never starts a run or wakes a model.
#[derive(Clone, Default)]
pub struct SessionFeedbackRouter {
    sessions: Arc<Mutex<BTreeMap<String, SteerHandle>>>,
}

impl SessionFeedbackRouter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn attach(&self, session_id: impl Into<String>, steer: SteerHandle) {
        self.sessions
            .lock()
            .expect("成长反馈会话锁中毒")
            .insert(session_id.into(), steer);
    }

    /// Mark a session as ended. Returns whether it was active.
    pub fn detach(&self, session_id: &str) -> bool {
        self.sessions
            .lock()
            .expect("成长反馈会话锁中毒")
            .remove(session_id)
            .is_some()
    }

    pub fn is_active(&self, session_id: &str) -> bool {
        self.sessions
            .lock()
            .expect("成长反馈会话锁中毒")
            .contains_key(session_id)
    }

    pub fn active_sessions(&self) -> Vec<String> {
        self.sessions
            .lock()
            .expect("成长反馈会话锁中毒")
            .keys()
            .cloned()
            .collect()
    }
}

/// Delivery adapter for decision feedback. An adapter returns `true` only when
/// the feedback was handed to an active session's existing message/steer path;
/// otherwise the decision service keeps the feedback pending.
pub trait GrowthFeedbackDelivery: Send + Sync {
    fn deliver(&self, feedback: &GrowthFeedback) -> bool;
}

impl GrowthFeedbackDelivery for SessionFeedbackRouter {
    fn deliver(&self, feedback: &GrowthFeedback) -> bool {
        let Some(session_id) = feedback.session_id.as_deref() else {
            return false;
        };
        let steer = self
            .sessions
            .lock()
            .expect("成长反馈会话锁中毒")
            .get(session_id)
            .cloned();
        let Some(steer) = steer else {
            return false;
        };
        let turn = Turn::new(feedback.message())
            .steer()
            .request_id(format!("growth-feedback-{}", feedback.id));
        steer.send(turn);
        true
    }
}

/// Helper used by adapters to expose candidate status without treating it as a
/// formal catalog entry.
pub fn candidate_is_loadable(status: ApplicationStatus) -> bool {
    status == ApplicationStatus::Approved
}
