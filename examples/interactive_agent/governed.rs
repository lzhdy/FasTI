use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use fasthi_loop::authority_contracts::{DecisionService, ExecutionActivation, Principal, Proposal};
use fasthi_loop::decision_authority::{ipc::DecisionClient, DecisionObserver};
use fasthi_loop::execution_authority::handover::{
    FileHandoverStore, HandoverConfig, HandoverController, HandoverStore, ObservationHandover,
    WorkerProgram,
};
use fasthi_loop::observability::Observation;
use fasthi_loop::tool_management::{Executors, Growth, JsonToolStore, QuickJs};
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

struct Governance {
    // Field order keeps the observation service alive while the worker and
    // decision process shut down. The execution entry is held by the Agent.
    controller: HandoverController,
    decisions: Arc<DecisionClient>,
    observation: Observation,
    _decision: Service,
    _observer: Service,
    _endpoint: Endpoint,
}

impl Governance {
    fn start(dir: &Path) -> Result<Self, String> {
        let bin_dir = std::env::var_os("FASTI_SERVICE_BIN_DIR")
            .map(PathBuf::from)
            .ok_or("请设置 FASTI_SERVICE_BIN_DIR")?;
        let bin_dir = bin_dir
            .canonicalize()
            .map_err(|e| format!("服务目录不可用：{e}"))?;
        let policy =
            std::env::var_os("FASTI_DECISION_POLICY").ok_or("请设置 FASTI_DECISION_POLICY")?;
        // Check the same policy format as the formal server, before starting children.
        fasthi_loop::decision_authority::ConfiguredPolicy::load(&policy)?;

        let mut observer = service_command(&bin_dir, "fasti-observer");
        observer
            .args(["serve", "--listen", "127.0.0.1:0", "--sync-each"])
            .arg("--dir")
            .arg(dir.join("facts"));
        let (observer, address) = Service::start(observer, "fasti-observer listening ")?;
        let observation = Observation::connect(&address, Default::default())?;

        let endpoint = Endpoint::new(dir)?;
        let key = random_key()?;
        let mut decision = service_command(&bin_dir, "fasti-decision");
        decision
            .env("FASTI_DECISION_DB", dir.join("decisions.sqlite"))
            .env("FASTI_DECISION_SOCKET", &endpoint.0)
            .env("FASTI_DECISION_CLIENT_ID", CLIENT)
            .env("FASTI_DECISION_TOKEN", hex(&key))
            .env("FASTI_DECISION_POLICY", policy)
            .env("FASTI_DECISION_OBSERVER", &address)
            .env(
                "FASTI_DECISION_PROPOSERS",
                "model:agent-model,user:local_cli,system:execution_authority",
            );
        let (decision, _) = Service::start(decision, "fasti-decision listening ")?;
        let decisions = Arc::new(DecisionClient::new(&endpoint.0, CLIENT, key));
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

        let controller = HandoverController::start(
            decisions.as_ref(),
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
                    &observation,
                    format!("interactive-agent-{}", random_hex()?),
                ))),
                worker_observer_address: Some(address.clone()),
                ..Default::default()
            },
        )?;
        eprintln!(
            "观察服务 {address}，执行代次 {}",
            controller.state().generation
        );
        Ok(Self {
            controller,
            decisions,
            observation,
            _decision: decision,
            _observer: observer,
            _endpoint: endpoint,
        })
    }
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
    let governance = Governance::start(&dir)
        .map_err(|error| eprintln!("工具成长已暂停：{error}"))
        .ok();
    let mut executors = Executors::default();
    executors.register("quickjs", QuickJs);
    let growth = Growth::managed(
        executors,
        governance
            .as_ref()
            .map(|g| -> Arc<dyn DecisionService> { g.decisions.clone() }),
    );
    if let Some(services) = &governance {
        let trace = services.observation.agent("interactive-agent");
        let catalog = growth.catalog();
        catalog.set_execution_entry(services.controller.execution_entry())?;
        catalog.set_lifecycle_sink(Arc::new(trace.clone()));
        catalog.set_execution_observer(Arc::new(trace.clone()));
        let correlation = trace.clone();
        catalog.set_decision_references(move |call_id| correlation.references(call_id))?;
        agent = agent.add_loop_sink(trace.into_sink());
    }

    eprintln!("会话工具命令：/pin <工具名>、/unpin <工具名>、/unload <工具名>");
    let result = {
        let (agent, catalog) = super::assemble_with_agent(
            agent,
            Some(Box::new(JsonToolStore(dir.join("tools.json")))),
            tools,
            codemode,
            growth,
        )?;
        super::run_cli(agent, &catalog).await
    };
    if let Some(services) = &governance {
        if let Err(error) = services.observation.flush() {
            eprintln!("刷新运行观察事实失败：{error}");
        }
    }
    result
}
