use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use fasthi_loop::authority_contracts::{DecisionService, ExecutionActivation, Principal, Proposal};
use fasthi_loop::decision_authority::model_review::{
    enabled_from_env, ReviewProgress, ReviewTrialReply,
};
use fasthi_loop::decision_authority::{
    evidence::Check, ipc::DecisionClient, DecisionObserver, SessionFeedbackRouter,
};
use fasthi_loop::execution_authority::handover::{
    FileHandoverStore, HandoverConfig, HandoverController, HandoverStore, ObservationHandover,
    WorkerProgram,
};
use fasthi_loop::observability::{ErrorDetail, FactEvent, Observation};
use fasthi_loop::tool_management::{
    Executors, Growth, JsonToolStore, PowerShell, QuickJs, ScriptExecutor, ScriptExecutorConfig,
    ToolCatalog,
};
use fasthi_loop::{Agent, Tool};

const CLIENT: &str = "interactive-runtime";
const VERSION: &str = "v1";

struct Service(Child);

impl Service {
    fn start(mut command: Command, prefix: &'static str) -> Result<(Self, String), String> {
        let mut process = Service(
            command
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .map_err(|error| format!("无法启动 {prefix}：{error}"))?,
        );
        let stdout = process.0.stdout.take().ok_or("服务缺少就绪输出")?;
        let (send, receive) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            let result = BufReader::new(stdout).read_line(&mut line);
            let _ = send.send(result.map(|_| line));
        });
        let line = receive
            .recv_timeout(Duration::from_secs(10))
            .map_err(|_| format!("等待 {prefix} 就绪超时"))?
            .map_err(|_| format!("无法读取 {prefix} 就绪输出"))?;
        let Some(ready) = line
            .trim_end()
            .strip_prefix(prefix)
            .filter(|value| !value.is_empty())
        else {
            let _ = process.0.kill();
            let _ = process.0.wait();
            let mut diagnostic = String::new();
            if let Some(stderr) = process.0.stderr.take() {
                let _ = stderr.take(4096).read_to_string(&mut diagnostic);
            }
            return Err(format!("{prefix}服务在就绪前退出。{}", diagnostic.trim()));
        };
        Ok((process, ready.into()))
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn service_command(bin_dir: &Path, name: &str) -> Command {
    let mut command = Command::new(bin_dir.join(format!("{name}{}", std::env::consts::EXE_SUFFIX)));
    command.env_clear();
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    command
}

struct Endpoint(PathBuf);

impl Endpoint {
    fn new(dir: &Path) -> Result<Self, String> {
        // A fresh endpoint avoids adopting a stale socket or named pipe after restart.
        let suffix = random_hex()?;
        #[cfg(windows)]
        let path = {
            let _ = dir;
            PathBuf::from(format!(r"\\.\pipe\fasti-chat-{}", &suffix[..24]))
        };
        #[cfg(unix)]
        let path = dir.join(format!("decision-{}.sock", &suffix[..16]));
        Ok(Self(path))
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        #[cfg(unix)]
        let _ = fs::remove_file(&self.0);
    }
}

fn random_key() -> Result<[u8; 32], String> {
    let mut key = [0; 32];
    getrandom::fill(&mut key).map_err(|_| "无法生成治理服务凭据")?;
    Ok(key)
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(encoded, "{byte:02x}");
    }
    encoded
}

fn random_hex() -> Result<String, String> {
    Ok(hex(&random_key()?))
}

struct ObservedRuntime {
    observation: Observation,
    address: String,
    instance: String,
    _observer: Service,
}

impl ObservedRuntime {
    fn start(dir: &Path, bin_dir: &Path) -> Result<Self, String> {
        let mut observer = service_command(bin_dir, "fasti-observer");
        observer
            .args(["serve", "--listen", "127.0.0.1:0", "--sync-each"])
            .arg("--dir")
            .arg(dir.join("facts"));
        let (observer, address) = Service::start(observer, "fasti-observer listening ")?;
        let observation = Observation::connect(&address, Default::default())?;

        let instance = format!("interactive-agent-{}", random_hex()?);
        eprintln!("观察服务 {address}");
        Ok(Self {
            observation,
            address,
            instance,
            _observer: observer,
        })
    }

    fn startup_failed(&self, service: &str, summary: &str) {
        self.observation.source("runtime", &self.instance).emit(
            FactEvent::new("runtime.governance.start_failed", "error")
                .data("service", service)
                .error(ErrorDetail::message(summary)),
        );
    }
}

struct Decisions {
    client: Arc<DecisionClient>,
    _decision: Service,
    _endpoint: Endpoint,
}

impl Decisions {
    fn start(
        dir: &Path,
        bin_dir: &Path,
        observed: &ObservedRuntime,
        powershell: bool,
    ) -> Result<Self, String> {
        let policy =
            std::env::var_os("FASTI_DECISION_POLICY").ok_or("请设置 FASTI_DECISION_POLICY")?;
        fasthi_loop::decision_authority::ConfiguredPolicy::load(&policy)?;

        let endpoint = Endpoint::new(dir)?;
        let key = random_key()?;
        let mut decision = service_command(bin_dir, "fasti-decision");
        let mut proposers =
            "model:agent-model,user:local_cli,system:execution_authority".to_owned();
        if let Some(rule) = std::env::var_os("FASTI_EVIDENCE_RULE") {
            decision
                .env("FASTI_EVIDENCE_RULE", rule)
                .env("FASTI_EVIDENCE_SESSION", &observed.instance);
            proposers.push_str(",system:evidence_growth");
        }
        decision
            .env("FASTI_DECISION_DB", dir.join("decisions.sqlite"))
            .env("FASTI_DECISION_SOCKET", &endpoint.0)
            .env("FASTI_DECISION_CLIENT_ID", CLIENT)
            .env("FASTI_DECISION_TOKEN", hex(&key))
            .env("FASTI_DECISION_POLICY", policy)
            .env("FASTI_DECISION_OBSERVER", &observed.address)
            .env("FASTI_DECISION_PROPOSERS", proposers)
            .env(
                "FASTI_DECISION_SCRIPT_EXECUTOR",
                if powershell { "1" } else { "0" },
            );
        if enabled_from_env()? {
            decision
                .env("FASTI_MODEL_GROWTH_REVIEW", "1")
                .env("FASTI_GROWTH_REVIEW_SESSION", &observed.instance);
            for name in [
                "FASTI_GROWTH_REVIEW_MODEL",
                "FASTI_GROWTH_REVIEW_BASE_URL",
                "FASTI_GROWTH_REVIEW_API_KEY",
            ] {
                let value = std::env::var_os(name).ok_or_else(|| format!("缺少 {name}"))?;
                decision.env(name, value);
            }
        }
        let (decision, _) = Service::start(decision, "fasti-decision listening ")?;
        let decisions = Arc::new(DecisionClient::new(&endpoint.0, CLIENT, key));
        Ok(Self {
            client: decisions,
            _decision: decision,
            _endpoint: endpoint,
        })
    }
}

fn run_model_growth_review(
    catalog: &ToolCatalog,
    decisions: &DecisionClient,
    observation: &Observation,
    application_id: &str,
) -> Result<String, String> {
    observation.flush()?;
    let mut review = decisions.advance_model_growth_review(application_id, None)?;
    if let ReviewProgress::Trial { grant } = review {
        let decision_id = grant.id.clone();
        let reply = match catalog.run_authorized_growth_review_trial(grant) {
            Ok(trial) if trial.record_error.is_none() => ReviewTrialReply {
                decision_id: trial.decision_id,
                is_error: trial.output.is_error,
                outcome_unknown: trial.outcome_unknown,
                output: trial.output.content,
            },
            _ => ReviewTrialReply {
                decision_id,
                is_error: true,
                outcome_unknown: true,
                output: String::new(),
            },
        };
        observation.flush()?;
        review = decisions.advance_model_growth_review(application_id, Some(reply))?;
    }
    let result = match review {
        ReviewProgress::Finished { approved: true } => catalog
            .load_approved_growth_candidate(application_id)
            .and_then(|execution| execution.result)
            .map(|_| format!("成长申请 {application_id} 已批准并发布到当前会话")),
        ReviewProgress::Finished { approved: false } => Ok(format!(
            "成长申请 {application_id} 已退回，详见成长评审反馈"
        )),
        ReviewProgress::Trial { .. } => Err("成长评审未完成裁决".into()),
    };
    let _ = decisions.deliver_pending_growth_feedback();
    result
}

struct Governance {
    controller: HandoverController,
    decisions: Decisions,
}

impl Governance {
    fn start(
        dir: &Path,
        bin_dir: &Path,
        observed: &ObservedRuntime,
        powershell: bool,
    ) -> Result<Self, String> {
        let decisions = Decisions::start(dir, bin_dir, observed, powershell).inspect_err(|_| {
            observed.startup_failed("fasti-decision", "无法启动决策服务");
        })?;
        let controller = Self::start_execution(dir, bin_dir, observed, decisions.client.as_ref())
            .inspect_err(|_| {
            observed.startup_failed("fasti-executor", "无法启动或恢复执行域")
        })?;
        eprintln!("执行代次 {}", controller.state().generation);
        Ok(Self {
            controller,
            decisions,
        })
    }

    fn start_execution(
        dir: &Path,
        bin_dir: &Path,
        observed: &ObservedRuntime,
        decisions: &dyn DecisionService,
    ) -> Result<HandoverController, String> {
        let store = Arc::new(FileHandoverStore::new(dir.join("execution.json")));
        if decisions.execution_instance()?.is_none() {
            if store.load_existing()?.is_some() {
                return Err("存在执行交接记录，决策库缺少对应实例，须核对状态".into());
            }
            let activation = ExecutionActivation {
                identity: "fasti-executor".into(),
                version: VERSION.into(),
                expected_generation: 0,
            };
            let decision = decisions.decide(Proposal {
                proposer: Principal::new("system", "execution_authority"),
                change: activation.change(),
                references: Default::default(),
            })?;
            let grant = decision.authorization.ok_or_else(|| {
                format!(
                    "初始执行实例激活被拒绝：{}",
                    decision.record.evaluation.reason
                )
            })?;
            decisions.activate_execution_instance(&grant)?;
        }

        HandoverController::start(
            decisions,
            store,
            BTreeMap::from([(
                VERSION.into(),
                WorkerProgram {
                    identity: "fasti-executor".into(),
                    path: bin_dir.join(format!("fasti-executor{}", std::env::consts::EXE_SUFFIX)),
                },
            )]),
            VERSION,
            HandoverConfig {
                observer: Some(Arc::new(ObservationHandover::new(
                    &observed.observation,
                    observed.instance.clone(),
                ))),
                worker_observer_address: Some(observed.address.clone()),
                ..Default::default()
            },
        )
    }
}

fn service_bin_dir() -> Result<PathBuf, String> {
    let bin_dir =
        std::env::var_os("FASTI_SERVICE_BIN_DIR").ok_or("请设置 FASTI_SERVICE_BIN_DIR")?;
    PathBuf::from(bin_dir)
        .canonicalize()
        .map_err(|error| format!("服务目录不可用：{error}"))
}

fn check_evidence(
    line: &str,
    catalog: &ToolCatalog,
    observed: Option<&ObservedRuntime>,
    governance: Option<&Governance>,
) -> Option<Result<String, String>> {
    let mut args = line.split_whitespace();
    if args.next()? != "/check" {
        return None;
    }
    Some((|| {
        let name = args
            .next()
            .filter(|_| args.next().is_none())
            .ok_or("用法：/check <工具名>")?;
        if std::env::var_os("FASTI_EVIDENCE_RULE").is_none() {
            return Err("未配置 FASTI_EVIDENCE_RULE".into());
        }
        let observed = observed.ok_or("观察不可用，证据检查已暂停")?;
        let services = governance.ok_or("治理不可用，工具变更已暂停")?;
        if services.controller.is_paused() {
            return Err("执行已暂停".into());
        }
        let (current, published_version) = catalog.current_update(name)?;
        observed.observation.flush()?;
        let Some(decision) = services.decisions.client.check_evidence(Check {
            current,
            published_version,
        })?
        else {
            return Ok("没有可用的失败证据".into());
        };
        let grant = decision.authorization.ok_or_else(|| {
            format!(
                "证据提案被拒绝：{}（{}）",
                decision.record.evaluation.reason, decision.record.id,
            )
        })?;
        let outcome = catalog.apply_approved_update(&grant)?;
        outcome.result?;
        let (_, updated_version) = catalog.current_update(name)?;
        let mut fact = FactEvent::new("runtime.evidence.updated", "ok")
            .operation(grant.decision_id())
            .data("decision_id", grant.decision_id())
            .data("tool", name)
            .data("from_version", published_version)
            .data("to_version", updated_version)
            .data(
                "evidence_ids",
                serde_json::json!(decision.record.proposal.references.evidence_ids),
            );
        fact.session_id = Some(observed.instance.clone());
        observed
            .observation
            .source("runtime", &observed.instance)
            .emit(fact);
        Ok(match outcome.record_error {
            Some(error) => {
                format!("工具 {name} 已更新至 v{updated_version}，决策回报异常：{error}")
            }
            None => format!(
                "工具 {name} 已更新至 v{updated_version}（{}）",
                grant.decision_id()
            ),
        })
    })())
}

pub(super) async fn run(
    dir: PathBuf,
    tools: Vec<Arc<dyn Tool>>,
    codemode: bool,
) -> Result<(), String> {
    if dir.as_os_str().is_empty() {
        return Err("FASTI_GOVERNED_DIR 不能为空".into());
    }
    fs::create_dir_all(&dir).map_err(|e| format!("无法创建治理状态目录：{e}"))?;
    let dir = dir
        .canonicalize()
        .map_err(|e| format!("治理状态目录不可用：{e}"))?;
    let owner = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(dir.join("runtime.lock"))
        .map_err(|e| format!("无法打开运行目录锁：{e}"))?;
    fs2::FileExt::try_lock_exclusive(&owner).map_err(|e| format!("无法独占治理状态目录：{e}"))?;

    let mut agent = Agent::new(super::chat::openai_model(
        "interactive_agent governed runtime",
    )?);
    match std::env::var("FASTI_PERSIST_SESSION").as_deref() {
        Ok("1") => {
            agent = agent
                .journal(dir.join("session.jsonl"), "interactive-agent")
                .map_err(|e| format!("无法恢复会话：{e}"))?
        }
        Ok("0") | Err(std::env::VarError::NotPresent) => {}
        _ => return Err("FASTI_PERSIST_SESSION 只接受 0 或 1".into()),
    }
    let powershell = match std::env::var("FASTI_ENABLE_POWERSHELL").as_deref() {
        Ok("1") => true,
        Ok("0") | Err(std::env::VarError::NotPresent) => false,
        _ => return Err("FASTI_ENABLE_POWERSHELL 只接受 0 或 1".into()),
    };
    let powershell_executor = if powershell {
        let path = std::env::var_os("FASTI_POWERSHELL_PATH")
            .filter(|value| !value.is_empty())
            .ok_or("启用 PowerShell 执行器时必须设置 FASTI_POWERSHELL_PATH")?;
        let config = ScriptExecutorConfig::new(PathBuf::from(path)).enable();
        Some(ScriptExecutor::new(config, PowerShell)?)
    } else {
        None
    };
    let services = service_bin_dir().and_then(|bin_dir| {
        ObservedRuntime::start(&dir, &bin_dir).map(|observed| (bin_dir, observed))
    });
    let (observed, governance) = match services {
        Ok((bin_dir, observed)) => {
            let governance = Governance::start(&dir, &bin_dir, &observed, powershell)
                .map_err(|error| eprintln!("工具成长已暂停：{error}"))
                .ok();
            (Some(observed), governance)
        }
        Err(error) => {
            eprintln!("观察服务不可用，工具成长已暂停：{error}");
            (None, None)
        }
    };
    let mut executors = Executors::default();
    executors.register("quickjs", QuickJs);
    if let Some(executor) = powershell_executor {
        executors.register("powershell", executor);
    }
    let feedback = Arc::new(SessionFeedbackRouter::new());
    let model_review = enabled_from_env()?;
    if let Some(observed) = &observed {
        feedback.attach(observed.instance.clone(), agent.steer_handle());
    }
    if let Some(services) = &governance {
        services
            .decisions
            .client
            .set_growth_feedback_delivery(feedback.clone());
        let client = &services.decisions.client;
        let recovered = if model_review {
            client.deliver_pending_growth_feedback()
        } else {
            client
                .review_pending_growth_applications(100)
                .and_then(|_| client.deliver_pending_growth_feedback())
        };
        match recovered {
            Ok(delivered) if !delivered.is_empty() => {
                eprintln!("恢复成长反馈 {} 条", delivered.len());
            }
            Ok(_) => {}
            Err(error) => eprintln!("成长评审恢复失败：{error}"),
        }
    }
    let growth = Growth::managed(
        executors,
        governance
            .as_ref()
            .map(|g| -> Arc<dyn DecisionService> { g.decisions.client.clone() }),
    )
    .with_growth_context(
        Principal::new("model", "agent-model"),
        observed.as_ref().map(|observed| observed.instance.clone()),
    );
    let growth = if model_review {
        if let Some((services, observed)) = governance.as_ref().zip(observed.as_ref()) {
            let decisions = services.decisions.client.clone();
            let observation = observed.observation.clone();
            growth.with_model_review(move |catalog, application_id| {
                run_model_growth_review(catalog, &decisions, &observation, application_id)
            })
        } else {
            growth
        }
    } else {
        growth
    };
    let catalog = growth.catalog();
    if let Some(services) = &governance {
        catalog.set_execution_entry(services.controller.execution_entry())?;
    }
    let trace = observed
        .as_ref()
        .map(|observed| observed.observation.agent(&observed.instance));
    if let Some(trace) = &trace {
        catalog.set_lifecycle_sink(Arc::new(trace.clone()));
        catalog.set_execution_observer(Arc::new(trace.clone()));
        catalog.set_trial_observer(Arc::new(trace.clone()));
        let correlation = trace.clone();
        catalog.set_decision_references(move |call_id| correlation.references(call_id))?;
        agent = agent.add_loop_sink(trace.clone().into_sink());
    }
    let recovery_enabled = match std::env::var("FASTI_GOVERN_RECOVERY").as_deref() {
        Ok("1") => true,
        Ok("0") | Err(std::env::VarError::NotPresent) => false,
        _ => return Err("FASTI_GOVERN_RECOVERY 只接受 0 或 1".into()),
    };
    let recovery_observer = observed.as_ref().zip(trace).map(|(observed, trace)| {
        (
            observed.observation.source("module", &observed.instance),
            trace,
        )
    });
    let recovery =
        super::recovery_module::RecoveryModule::open(&dir, recovery_enabled, recovery_observer)?;
    if let Some(recovery) = &recovery {
        agent = agent.recovery_policy(recovery.policy());
    }

    drop(catalog);
    eprintln!("会话工具命令：/pin <工具名>、/unpin <工具名>、/unload <工具名>、/growth-load <申请 ID 或工具名>、/growth-trial <申请 ID 或工具名> <JSON 输入>");
    let result = {
        let (agent, catalog) = super::assemble_with_agent(
            agent,
            Some(Box::new(JsonToolStore(dir.join("tools.json")))),
            tools,
            codemode,
            growth,
        )?;
        super::run_cli(agent, &catalog, |line| {
            recovery
                .as_ref()
                .and_then(|recovery| {
                    recovery.command(
                        line,
                        governance.as_ref().map(|services| {
                            (
                                &services.controller,
                                services.decisions.client.as_ref() as &dyn DecisionService,
                            )
                        }),
                    )
                })
                .or_else(|| check_evidence(line, &catalog, observed.as_ref(), governance.as_ref()))
        })
        .await
    };
    if let Some(observed) = &observed {
        feedback.detach(&observed.instance);
    }
    drop(governance);
    if let Some(observed) = &observed {
        if let Err(error) = observed.observation.flush() {
            eprintln!("刷新运行观察事实失败：{error}");
        }
    }
    result
}
