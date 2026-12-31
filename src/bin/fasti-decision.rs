//! Standalone decision authority. The policy file is mandatory and unmatched
//! proposals are denied. Credentials are read from a protected file or environment
//! variable and are never printed.

use std::path::PathBuf;
#[cfg(feature = "observability")]
use std::sync::Arc;
use std::time::Duration;

use fasthi_loop::decision_authority::ipc::{DecisionServer, ServerCredential};
use fasthi_loop::decision_authority::{
    Authority, ConfiguredPolicy, Principal, SqliteDecisionStore,
};

fn main() {
    if let Err(error) = run() {
        eprintln!("fasti-decision: {error}");
        std::process::exit(2);
    }
}

fn required(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("缺少 {name}"))
}

fn token() -> Result<[u8; 32], String> {
    let from_file = std::env::var("FASTI_DECISION_TOKEN_FILE").ok();
    let from_env = std::env::var("FASTI_DECISION_TOKEN").ok();
    let encoded = match (from_file, from_env) {
        (Some(path), None) => {
            std::fs::read_to_string(path).map_err(|_| "无法读取决策服务令牌文件".to_string())?
        }
        (None, Some(value)) => value,
        (None, None) => return Err("缺少 FASTI_DECISION_TOKEN_FILE 或 FASTI_DECISION_TOKEN".into()),
        (Some(_), Some(_)) => {
            return Err("FASTI_DECISION_TOKEN_FILE 与 FASTI_DECISION_TOKEN 只能配置一个".into())
        }
    };
    decode_token(encoded.trim())
}

fn decode_token(value: &str) -> Result<[u8; 32], String> {
    if value.len() != 64 {
        return Err("决策服务令牌格式无效".into());
    }
    let mut bytes = [0u8; 32];
    for (index, pair) in value.as_bytes().chunks_exact(2).enumerate() {
        let high = hex(*pair.first().ok_or("决策服务令牌格式无效")?)?;
        let low = hex(*pair.get(1).ok_or("决策服务令牌格式无效")?)?;
        bytes[index] = (high << 4) | low;
    }
    Ok(bytes)
}

fn hex(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err("决策服务令牌格式无效".into()),
    }
}

fn parse_proposers(value: &str) -> Result<Vec<Principal>, String> {
    let mut proposers = Vec::new();
    for item in value.split(',').filter(|item| !item.is_empty()) {
        let (kind, id) = item
            .split_once(':')
            .ok_or("FASTI_DECISION_PROPOSERS 格式无效")?;
        if kind.is_empty() || id.is_empty() {
            return Err("FASTI_DECISION_PROPOSERS 包含空身份".into());
        }
        proposers.push(Principal::new(kind, id));
    }
    if proposers.is_empty() {
        return Err("FASTI_DECISION_PROPOSERS 不能为空".into());
    }
    Ok(proposers)
}

fn run() -> Result<(), String> {
    let database = PathBuf::from(required("FASTI_DECISION_DB")?);
    let endpoint = PathBuf::from(required("FASTI_DECISION_SOCKET")?);
    let client_id = required("FASTI_DECISION_CLIENT_ID")?;
    let token = token()?;
    let proposers = parse_proposers(&required("FASTI_DECISION_PROPOSERS")?)?;
    let policy = ConfiguredPolicy::load(required("FASTI_DECISION_POLICY")?)?;
    let ttl = match std::env::var("FASTI_DECISION_TTL_SECS") {
        Ok(value) => value
            .parse::<u64>()
            .map_err(|_| "FASTI_DECISION_TTL_SECS 格式无效".to_string())?,
        Err(_) => 30,
    };

    let store = SqliteDecisionStore::open(&database)
        .map_err(|error| format!("打开决策数据库失败：{error}"))?;
    let script_executor = match std::env::var("FASTI_DECISION_SCRIPT_EXECUTOR").as_deref() {
        Ok("1") => true,
        Ok("0") | Err(std::env::VarError::NotPresent) => false,
        _ => return Err("FASTI_DECISION_SCRIPT_EXECUTOR 只接受 0 或 1".into()),
    };
    if script_executor && cfg!(not(all(feature = "script-executor", any(unix, windows)))) {
        return Err(
            "FASTI_DECISION_SCRIPT_EXECUTOR=1 需要 script-executor 特性及受支持平台".into(),
        );
    }
    let screening =
        fasthi_loop::tool_management::tool_growth_screening_with_script_executor(script_executor)
            .with_permission(fasthi_loop::decision_authority::GrowthPermission::new(
                "tool", "create",
            ))
            .with_permission(fasthi_loop::decision_authority::GrowthPermission::new(
                "tool", "update",
            ));
    let mut authority =
        Authority::new(store, policy, Duration::from_secs(ttl)).with_growth_screening(screening);

    #[cfg(feature = "model-growth-review")]
    if fasthi_loop::decision_authority::model_review::enabled_from_env()? {
        authority = authority.with_model_growth_review(model_growth_review()?);
    }
    #[cfg(not(feature = "model-growth-review"))]
    if std::env::var_os("FASTI_MODEL_GROWTH_REVIEW").is_some_and(|value| value != "0") {
        return Err("模型成长评审需要 model-growth-review 特性".into());
    }

    #[cfg(feature = "observability")]
    let _observation = {
        if let Ok(address) = std::env::var("FASTI_DECISION_OBSERVER") {
            use fasthi_loop::observability::Observation;
            let observation = Observation::connect(address, Default::default())
                .unwrap_or_else(Observation::unavailable);
            let observer = Arc::new(observation.agent(format!("decision-{}", std::process::id())));
            authority = authority.with_observer(observer);
            Some(observation)
        } else {
            None
        }
    };
    #[cfg(not(feature = "observability"))]
    if std::env::var("FASTI_DECISION_OBSERVER").is_ok() {
        return Err("观察出口需要 observability 特性".into());
    }

    let server = DecisionServer::bind(
        &endpoint,
        authority,
        vec![ServerCredential {
            id: client_id,
            token,
            proposers,
        }],
    )?;
    #[cfg(all(any(unix, windows), feature = "observability"))]
    let server = if let Some(path) = std::env::var_os("FASTI_EVIDENCE_RULE") {
        use fasthi_loop::decision_authority::evidence::{EvidenceChecks, ReplacementRule};
        use fasthi_loop::observability::TcpFactTransport;

        let session = required("FASTI_EVIDENCE_SESSION")?;
        if session.trim().is_empty() {
            return Err("FASTI_EVIDENCE_SESSION 不能为空".into());
        }
        server.with_evidence(EvidenceChecks::new(
            session,
            TcpFactTransport::new(required("FASTI_DECISION_OBSERVER")?),
            ReplacementRule::load(path)?,
        ))
    } else {
        server
    };
    if let Ok(ready) = std::env::var("FASTI_DECISION_READY_FILE") {
        std::fs::write(&ready, b"ready").map_err(|error| format!("写入就绪标记失败：{error}"))?;
    }
    println!("fasti-decision listening {}", endpoint.display());
    server.serve()
}

#[cfg(feature = "model-growth-review")]
fn model_growth_review(
) -> Result<fasthi_loop::decision_authority::model_review::ModelReview, String> {
    use fasthi_loop::decision_authority::model_review::{ModelReview, ModelReviewer};
    use fasthi_loop::llm::{build_static, Protocol, ProviderInfo, ReqwestTransport, StaticBuild};
    use fasthi_loop::observability::TcpFactTransport;

    fn nonempty(name: &str) -> Result<String, String> {
        let value = required(name)?;
        if value.trim().is_empty() {
            return Err(format!("{name} 不能为空"));
        }
        Ok(value)
    }

    let session = nonempty("FASTI_GROWTH_REVIEW_SESSION")?;
    let model = nonempty("FASTI_GROWTH_REVIEW_MODEL")?;
    let key = nonempty("FASTI_GROWTH_REVIEW_API_KEY")?;
    let provider = ProviderInfo {
        id: "growth-review-openai-compat".into(),
        name: None,
        base_url: Some(nonempty("FASTI_GROWTH_REVIEW_BASE_URL")?),
        env: Vec::new(),
        api: Some("openAICompletions".into()),
        apis: Vec::new(),
        auth_kind: "env_api_key".into(),
        source: "trusted-decision-host".into(),
    };
    let reviewer = ModelReviewer::new(move || {
        let transport = ReqwestTransport::new().map_err(|_| "无法创建评审模型传输")?;
        build_static(
            StaticBuild::new(&provider, &model)
                .api_key(key.clone())
                .protocol(Protocol::OpenAiCompletions),
            transport,
        )
        .map_err(|_| "无法装配评审模型".into())
    });
    Ok(ModelReview::new(
        session,
        reviewer,
        TcpFactTransport::new(nonempty("FASTI_DECISION_OBSERVER")?),
    ))
}
