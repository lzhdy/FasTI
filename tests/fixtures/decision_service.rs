//! 仅用于 `decision_ipc` 集成测试的独立决策进程。持有策略与 SQLite 决策库，
//! 通过受认证的本地 Unix 域套接字提供服务。不是产品入口，也不回显凭据。

use std::path::PathBuf;
use std::time::Duration;

use fasthi_loop::decision_authority::ipc::{DecisionServer, ServerCredential};
use fasthi_loop::decision_authority::{
    AdmissionBinding, ApplicationStatus, Authority, BindAdmissionOutcome, ConsumeOutcome,
    DecisionRecord, DecisionStore, Evaluation, GrowthApplication, GrowthApplicationRecord,
    GrowthFeedback, GrowthFeedbackStatus, GrowthPermission, Policy, Principal, Proposal,
    ResumeAdmissionOutcome, SqliteDecisionStore, Status,
};

struct FixturePolicy;

impl Policy for FixturePolicy {
    fn decider(&self) -> Principal {
        Principal::new("policy", "ipc-fixture")
    }

    fn version(&self) -> &str {
        "ipc-fixture-1"
    }

    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String> {
        let change = &proposal.change;
        let execution_switch = proposal.proposer == Principal::new("system", "execution_authority")
            && change.target.kind == "execution_domain"
            && change.target.id == "executor"
            && change.operation == "activate_instance";
        let approved = execution_switch
            || (change.target.kind == "tool"
                && match proposal.proposer.kind.as_str() {
                    "model" => {
                        matches!(change.operation.as_str(), "create_tool" | "update_tool")
                            && change.target.id == "scale"
                    }
                    "system" => change.operation == "create_tool" && change.target.id == "scale",
                    "user" => matches!(change.operation.as_str(), "pin" | "unpin" | "unload"),
                    _ => false,
                });
        Ok(Evaluation {
            approved,
            reason: if approved {
                "fixture approved"
            } else {
                "fixture denied"
            }
            .into(),
        })
    }

    fn evaluate_growth_application(
        &self,
        application: &GrowthApplication,
    ) -> Result<Evaluation, String> {
        let approved = application.implementation_version == "approve"
            && application.change.target.kind == "tool"
            && application.change.target.id == "scale";
        Ok(Evaluation {
            approved,
            reason: if approved {
                "fixture growth approved"
            } else {
                "fixture growth rejected"
            }
            .into(),
        })
    }

    fn acceptance_growth_application(&self, application: &GrowthApplication) -> serde_json::Value {
        let next = application.change.target.version.unwrap_or(0) + 1;
        serde_json::json!({"generation": next})
    }
}

#[derive(Clone, Copy)]
enum CrashMode {
    Consume,
    GrowthReview,
}

/// 测试用故障注入：在指定的持久化提交成功后立即退出进程，模拟结果不明。
struct CrashStore {
    inner: SqliteDecisionStore,
    mode: CrashMode,
}

impl DecisionStore for CrashStore {
    fn insert(&self, record: &DecisionRecord) -> Result<(), String> {
        self.inner.insert(record)
    }

    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String> {
        self.inner.get(id)
    }

    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String> {
        self.inner.recent(limit)
    }

    fn execution_instance(
        &self,
    ) -> Result<Option<fasthi_loop::authority_contracts::ExecutionInstance>, String> {
        self.inner.execution_instance()
    }

    fn activate_execution_instance(
        &self,
        decision_id: &str,
        expected_current: Option<&fasthi_loop::authority_contracts::ExecutionInstance>,
        next: &fasthi_loop::authority_contracts::ExecutionInstance,
    ) -> Result<bool, String> {
        self.inner
            .activate_execution_instance(decision_id, expected_current, next)
    }

    fn execution_admission_paused(&self) -> Result<bool, String> {
        self.inner.execution_admission_paused()
    }

    fn set_execution_admission_paused(&self, paused: bool) -> Result<(), String> {
        self.inner.set_execution_admission_paused(paused)
    }

    fn has_consumed_execution(
        &self,
        instance: &fasthi_loop::authority_contracts::ExecutionInstance,
    ) -> Result<bool, String> {
        self.inner.has_consumed_execution(instance)
    }

    fn consume_ready(
        &self,
        decision_id: &str,
        expected_instance: Option<&fasthi_loop::authority_contracts::ExecutionInstance>,
        independent: bool,
    ) -> Result<ConsumeOutcome, String> {
        let outcome = self
            .inner
            .consume_ready(decision_id, expected_instance, independent)?;
        if outcome == ConsumeOutcome::Consumed && matches!(self.mode, CrashMode::Consume) {
            std::process::exit(23);
        }
        Ok(outcome)
    }

    fn bind_handover_admission(
        &self,
        decision_id: &str,
        expected: &fasthi_loop::authority_contracts::ExecutionInstance,
    ) -> Result<BindAdmissionOutcome, String> {
        self.inner.bind_handover_admission(decision_id, expected)
    }

    fn resume_handover_admission(
        &self,
        decision_id: &str,
        expected: &fasthi_loop::authority_contracts::ExecutionInstance,
        target: &fasthi_loop::authority_contracts::ExecutionInstance,
    ) -> Result<ResumeAdmissionOutcome, String> {
        self.inner
            .resume_handover_admission(decision_id, expected, target)
    }

    fn execution_admission_binding(&self) -> Result<Option<AdmissionBinding>, String> {
        self.inner.execution_admission_binding()
    }

    fn clear_generic_execution_admission(&self) -> Result<bool, String> {
        self.inner.clear_generic_execution_admission()
    }

    fn transition(
        &self,
        id: &str,
        from: Status,
        to: Status,
        error: Option<&str>,
    ) -> Result<bool, String> {
        let changed = self.inner.transition(id, from, to, error)?;
        if changed && from == Status::Ready && to == Status::Consumed {
            if matches!(self.mode, CrashMode::Consume) {
                std::process::exit(23);
            }
        }
        Ok(changed)
    }

    fn insert_growth_application(&self, record: &GrowthApplicationRecord) -> Result<(), String> {
        self.inner.insert_growth_application(record)
    }

    fn update_growth_application(
        &self,
        record: &GrowthApplicationRecord,
        expected: ApplicationStatus,
    ) -> Result<bool, String> {
        self.inner.update_growth_application(record, expected)
    }

    fn get_growth_application(&self, id: &str) -> Result<Option<GrowthApplicationRecord>, String> {
        self.inner.get_growth_application(id)
    }

    fn list_growth_applications(
        &self,
        limit: usize,
    ) -> Result<Vec<GrowthApplicationRecord>, String> {
        self.inner.list_growth_applications(limit)
    }

    fn insert_growth_feedback(&self, feedback: &GrowthFeedback) -> Result<(), String> {
        self.inner.insert_growth_feedback(feedback)
    }

    fn update_growth_feedback(
        &self,
        feedback: &GrowthFeedback,
        expected: GrowthFeedbackStatus,
    ) -> Result<bool, String> {
        self.inner.update_growth_feedback(feedback, expected)
    }

    fn list_growth_feedback(&self, limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        self.inner.list_growth_feedback(limit)
    }

    fn commit_growth_review(
        &self,
        decision: &DecisionRecord,
        application: &GrowthApplicationRecord,
        expected: ApplicationStatus,
        feedback: &GrowthFeedback,
    ) -> Result<bool, String> {
        let committed =
            self.inner
                .commit_growth_review(decision, application, expected, feedback)?;
        if committed && matches!(self.mode, CrashMode::GrowthReview) {
            std::process::exit(23);
        }
        Ok(committed)
    }
}

fn required(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("决策测试夹具缺少 {name}"))
}

fn decode_token(value: &str) -> Result<[u8; 32], String> {
    if value.len() != 64 {
        return Err("FASTI_DECISION_TOKEN 格式无效".into());
    }
    let mut bytes = [0u8; 32];
    for (index, pair) in value.as_bytes().chunks_exact(2).enumerate() {
        let high = hex(*pair.first().ok_or("FASTI_DECISION_TOKEN 格式无效")?)?;
        let low = hex(*pair.get(1).ok_or("FASTI_DECISION_TOKEN 格式无效")?)?;
        bytes[index] = (high << 4) | low;
    }
    Ok(bytes)
}

fn hex(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err("FASTI_DECISION_TOKEN 格式无效".into()),
    }
}

fn parse_proposers(value: &str) -> Result<Vec<Principal>, String> {
    let mut proposers = Vec::new();
    for item in value.split(',').filter(|item| !item.is_empty()) {
        let (kind, id) = item
            .split_once(':')
            .ok_or("FASTI_DECISION_PROPOSERS 格式无效")?;
        proposers.push(Principal::new(kind, id));
    }
    if proposers.is_empty() {
        return Err("FASTI_DECISION_PROPOSERS 不能为空".into());
    }
    Ok(proposers)
}

fn main() {
    if let Err(error) = run() {
        eprintln!("decision-service-fixture: {error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), String> {
    let database = PathBuf::from(required("FASTI_DECISION_DB")?);
    let socket = PathBuf::from(required("FASTI_DECISION_SOCKET")?);
    let client_id = required("FASTI_DECISION_CLIENT_ID")?;
    let token = decode_token(&required("FASTI_DECISION_TOKEN")?)?;
    let proposers = parse_proposers(&required("FASTI_DECISION_PROPOSERS")?)?;
    let ttl = match std::env::var("FASTI_DECISION_TTL_SECS") {
        Ok(value) => value
            .parse::<u64>()
            .map_err(|_| "FASTI_DECISION_TTL_SECS 格式无效".to_string())?,
        Err(_) => 30,
    };
    let crash_after = match std::env::var("FASTI_DECISION_CRASH_AFTER") {
        Ok(mode) if mode == "consume" => Some(CrashMode::Consume),
        Ok(mode) if mode == "growth-review" => Some(CrashMode::GrowthReview),
        Ok(_) => return Err("FASTI_DECISION_CRASH_AFTER 只支持 consume 或 growth-review".into()),
        Err(_) => None,
    };
    let store = SqliteDecisionStore::open(&database)
        .map_err(|error| format!("打开决策数据库失败：{error}"))?;
    let screening = fasthi_loop::tool_management::tool_growth_screening()
        .with_permission(GrowthPermission::new("tool", "create"))
        .with_permission(GrowthPermission::new("tool", "update"));
    let authority = if let Some(mode) = crash_after {
        Authority::new(
            CrashStore { inner: store, mode },
            FixturePolicy,
            Duration::from_secs(ttl),
        )
    } else {
        Authority::new(store, FixturePolicy, Duration::from_secs(ttl))
    }
    .with_growth_screening(screening);
    let server = DecisionServer::bind(
        &socket,
        authority,
        vec![ServerCredential {
            id: client_id,
            token,
            proposers,
        }],
    )?;
    if let Ok(ready) = std::env::var("FASTI_DECISION_READY_FILE") {
        std::fs::write(&ready, b"ready").map_err(|error| format!("写入就绪标记失败：{error}"))?;
    }
    server.serve()
}
