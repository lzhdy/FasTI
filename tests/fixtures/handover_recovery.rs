//! 仅用于 `execution_handover` 的双进程竞争测试。持有独立决策库的只读视图，
//! 同步后调用 `HandoverController::start` 恢复同一陈旧执行域，成功时保持控制器
//! 存活直到宿主通知退出。不是产品入口，也不输出凭据或原始配置。

use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fasthi_loop::decision_authority::{
    Authority, Evaluation, Policy, Principal, Proposal, SqliteDecisionStore,
};
use fasthi_loop::execution_authority::handover::{
    FileHandoverStore, HandoverConfig, HandoverController, WorkerProgram,
};

struct RecoveryPolicy;

impl Policy for RecoveryPolicy {
    fn decider(&self) -> Principal {
        Principal::new("policy", "handover-recovery-fixture")
    }

    fn version(&self) -> &str {
        "handover-recovery-fixture-1"
    }

    fn evaluate(&self, _proposal: &Proposal) -> Result<Evaluation, String> {
        Ok(Evaluation {
            approved: false,
            reason: "fixture only reads durable state".into(),
        })
    }
}

fn required(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("交接恢复夹具缺少 {name}"))
}

fn run() -> Result<(), String> {
    let state_path = PathBuf::from(required("FASTI_RECOVERY_STATE")?);
    let database = PathBuf::from(required("FASTI_RECOVERY_DB")?);
    let worker = PathBuf::from(required("FASTI_RECOVERY_WORKER")?);
    let identity = required("FASTI_RECOVERY_IDENTITY")?;
    let version = required("FASTI_RECOVERY_VERSION")?;
    let store = SqliteDecisionStore::open(&database)
        .map_err(|error| format!("打开决策数据库失败：{error}"))?;
    let decisions = Authority::new(store, RecoveryPolicy, Duration::from_secs(60));
    let mut programs = BTreeMap::new();
    programs.insert(
        version.clone(),
        WorkerProgram {
            identity,
            path: worker,
        },
    );
    let config = HandoverConfig {
        startup_timeout: Duration::from_secs(15),
        ..HandoverConfig::default()
    };

    println!("ready");
    std::io::stdout()
        .flush()
        .map_err(|error| error.to_string())?;
    let mut line = String::new();
    std::io::stdin()
        .read_line(&mut line)
        .map_err(|error| error.to_string())?;

    let result = HandoverController::start(
        &decisions,
        Arc::new(FileHandoverStore::new(&state_path)),
        programs,
        &version,
        config,
    );
    match result {
        Ok(controller) => {
            let state = controller.state();
            println!(
                "ok {} {} {}",
                state.active_pid, state.generation, state.version
            );
            std::io::stdout()
                .flush()
                .map_err(|error| error.to_string())?;
            let mut line = String::new();
            let _ = std::io::stdin().read_line(&mut line);
            if line.trim() == "exit-without-drop" {
                std::process::exit(0);
            }
            drop(controller);
        }
        Err(error) => {
            println!("error {}", error.replace(['\n', '\r'], " "));
            std::io::stdout()
                .flush()
                .map_err(|error| error.to_string())?;
        }
    }
    Ok(())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("handover-recovery-fixture: {error}");
        std::process::exit(2);
    }
}
