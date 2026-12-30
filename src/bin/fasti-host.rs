//! FasTI 最小常驻 HTTP 宿主（OpenAI 兼容协议，静态 API key）。
//!
//! 配置（全部通过环境变量，不把密钥写进命令行参数或账本）：
//! - `FASTI_API_KEY`：必填；缺失 / 空白时明确报错并以状态码 2 退出。
//! - `FASTI_MODEL`：必填，模型 id。
//! - `FASTI_BASE_URL`：可选，默认 `https://api.openai.com/v1`；DeepSeek / Kimi /
//!   中转 / vLLM 等按各自 OpenAI 兼容根地址设置。
//! - `FASTI_ADDR`：可选，默认 `127.0.0.1:8080`。
//! - `FASTI_JOURNAL`：可选 JSONL 账本路径；设置后重开可回放事件并恢复 Queued。
//!   `Ledger::open` 会在 `<账本路径>.lock` 上持有 OS 排他锁，阻止两个写入者同时打开；
//!   锁文件可保留，`Ledger` 释放或进程退出 / 被 kill 后锁由 OS 释放。
//! - `FASTI_TASKS_DB`：可选 SQLite 任务库路径；设置后 Host 唤醒经持久
//!   `fasthi.agent-drain` task 驱动同一个 Agent。未设置时保留直接排空的旧路径。
//!   已由 Host 唤醒与最早 Sleep 到期定时器驱动，尚无跨进程定时选举 / 全局扫描、
//!   HTTP task 管理或跨进程 abort watch。
//! - `FASTI_OBSERVABILITY_ADDR`：可选独立观察进程地址（如 `127.0.0.1:4317`）；
//!   设置后通过 TCP 传输事实，观察进程暂不可达不会阻止 Host 启动。与 DIR 同时设置时优先。
//! - `FASTI_OBSERVABILITY_DIR`：可选本地观察日志目录；未设置 ADDR 时追加写入
//!   `facts.jsonl`，记录运行因果骨架、状态、消耗与错误摘要，不记录会话正文。
//!   两者都未设置时完全不启用观察器。
//! - `FASTI_CONTEXT_WINDOW_TOKENS`：可选正整数；显式声明输入上下文窗口后，启用请求前
//!   投影估算阈值压缩，并按响应 usage 识别静默超长 / 零输出 length 截断、触发一次压缩重试。
//!   自定义兼容端点的模型 id 不足以可靠推断窗口，因此未设置时关闭这些窗口相关判定。
//! - `FASTI_DESIRED_MAX_OUTPUT_TOKENS`：可选正整数；正常请求的期望输出上限，仅用于
//!   判断“输出明显提前撞顶”的 length 是否可压缩重试，不会作为 max_tokens 自动下发。
//!   未知时关闭 recoverable-length 恢复。
//! - `FASTI_MODEL_TIMEOUT_SECS`：可选正整数，默认 600；同时作为等待模型响应头和
//!   响应体相邻数据块的超时。持续有数据的长流不受单一总截止时间限制。
//! - `FASTI_ENABLE_READ_FILE`：可选 `1/true/0/false`，默认 `0`。设为真值时向模型
//!   注册 `read_file`。
//! - `FASTI_READ_FILE_ROOT`：可选目录；设置后，已启用的 `read_file` 只能读取规范化
//!   后位于该目录内的文件，相对路径以该目录为基准，并拒绝越界 `..` / 符号链接。
//!   未设置时保持进程权限内的无目录限制读取；两种模式都不是完整沙箱。
//!
//! 运行：
//! ```bash
//! FASTI_API_KEY=... FASTI_MODEL=deepseek-chat \
//! FASTI_BASE_URL=https://api.deepseek.com/v1 \
//! cargo run --offline --bin fasti-host
//! ```
//!
//! 本入口只装配 OpenAI Chat Completions 兼容协议，不是全 provider 网关；未做 TLS、
//! 鉴权；可选 SQLite task 驱动已接线，但不等于完整的定时 / 多写者持久调度。
//! 自动推进阶段不提供真实 key，因此只验证编译与缺配置退出，
//! 不声称已完成真机模型联调。

use std::fs::{File, OpenOptions};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fs2::FileExt;

use fasthi_loop::compaction::DEFAULT_COMPACTION_RESERVE_TOKENS;
use fasthi_loop::llm::{build_static, Protocol, ProviderInfo, ReqwestTransport, StaticBuild};
use fasthi_loop::sqlite_store::SqliteStore;
use fasthi_loop::{Agent, Host, ModelCompactor, ReadFile, Registry};
use tokio::net::TcpListener;
use tokio::task::LocalSet;

struct Config {
    api_key: String,
    model: String,
    base_url: String,
    addr: String,
    journal: Option<String>,
    tasks_db: Option<String>,
    context_window: Option<u64>,
    desired_max_output: Option<u64>,
    model_timeout: Duration,
    enable_read_file: bool,
    read_file_root: Option<String>,
}

impl Config {
    fn from_env() -> Result<Self, String> {
        let api_key = required_env("FASTI_API_KEY")?;
        let model = required_env("FASTI_MODEL")?;
        let base_url = optional_nonempty("FASTI_BASE_URL")?
            .unwrap_or_else(|| "https://api.openai.com/v1".to_string());
        let addr = optional_nonempty("FASTI_ADDR")?.unwrap_or_else(|| "127.0.0.1:8080".to_string());
        let journal = optional_nonempty("FASTI_JOURNAL")?;
        let tasks_db = optional_nonempty("FASTI_TASKS_DB")?;
        let context_window = positive_u64_env("FASTI_CONTEXT_WINDOW_TOKENS")?;
        let desired_max_output = positive_u64_env("FASTI_DESIRED_MAX_OUTPUT_TOKENS")?;
        let model_timeout =
            Duration::from_secs(positive_u64_env("FASTI_MODEL_TIMEOUT_SECS")?.unwrap_or(600));
        let enable_read_file = bool_env("FASTI_ENABLE_READ_FILE")?.unwrap_or(false);
        let read_file_root = optional_nonempty("FASTI_READ_FILE_ROOT")?;
        Ok(Self {
            api_key,
            model,
            base_url,
            addr,
            journal,
            tasks_db,
            context_window,
            desired_max_output,
            model_timeout,
            enable_read_file,
            read_file_root,
        })
    }
}

fn required_env(name: &str) -> Result<String, String> {
    optional_nonempty(name)?.ok_or_else(|| {
        format!("缺少环境变量 {name}；请显式配置后再启动（本程序不会读取或打印密钥内容）")
    })
}

fn optional_nonempty(name: &str) -> Result<Option<String>, String> {
    match std::env::var(name) {
        Ok(value) if value.trim().is_empty() => {
            Err(format!("环境变量 {name} 为空；请移除它或提供非空值"))
        }
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(format!("环境变量 {name} 不是合法 Unicode 文本"))
        }
    }
}

fn acquire_task_db_lock(path: &str) -> Result<Option<File>, String> {
    if path == ":memory:" {
        return Ok(None);
    }
    let db_path = std::path::Path::new(path);
    // 先确保目标存在，才能 canonicalize 后覆盖同一 DB 的相对路径变体；不读写数据库内容。
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(db_path)
        .map_err(|error| format!("打开 SQLite 任务库失败：{error}"))?;
    let canonical = std::fs::canonicalize(db_path)
        .map_err(|error| format!("解析 SQLite 任务库路径失败：{error}"))?;
    let mut lock_path = canonical.into_os_string();
    lock_path.push(".lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lock_path)
        .map_err(|error| format!("打开任务库锁文件失败：{error}"))?;
    if let Err(error) = file.try_lock_exclusive() {
        // Windows 的锁冲突可能映射为 Uncategorized，按 fs2 的平台错误码精确识别。
        if error.kind() == std::io::ErrorKind::WouldBlock
            || error
                .raw_os_error()
                .is_some_and(|code| Some(code) == fs2::lock_contended_error().raw_os_error())
        {
            return Err("SQLite 任务库已被其他 fasti-host 独占锁定".to_string());
        }
        return Err(format!("锁定 SQLite 任务库失败：{error}"));
    }
    Ok(Some(file))
}

fn positive_u64_env(name: &str) -> Result<Option<u64>, String> {
    optional_nonempty(name)?
        .map(|raw| {
            raw.parse::<u64>()
                .ok()
                .filter(|tokens| *tokens > 0)
                .ok_or_else(|| format!("{name} 必须是大于 0 的整数"))
        })
        .transpose()
}

fn bool_env(name: &str) -> Result<Option<bool>, String> {
    optional_nonempty(name)?
        .map(|raw| parse_bool(name, &raw))
        .transpose()
}

fn parse_bool(name: &str, raw: &str) -> Result<bool, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" => Ok(true),
        "0" | "false" => Ok(false),
        _ => Err(format!("{name} 必须是 1/true/0/false")),
    }
}

fn build_tools(enable_read_file: bool, read_file_root: Option<&str>) -> Result<Registry, String> {
    let mut tools = Registry::new();
    if enable_read_file {
        match read_file_root {
            Some(root) => {
                let tool = ReadFile::with_root(root)
                    .map_err(|error| format!("FASTI_READ_FILE_ROOT 不是可访问的目录：{error}"))?;
                tools.register(Box::new(tool));
            }
            None => {
                tools.register(Box::new(ReadFile));
            }
        }
    }
    Ok(tools)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(message) = run().await {
        eprintln!("fasti-host: {message}");
        std::process::exit(2);
    }
}

async fn run() -> Result<(), String> {
    let config = Config::from_env()?;

    // 与 examples/live_chat.rs 相同：显式构造 OpenAI 兼容 provider，避免让模型 id
    // 暗中决定协议或 baseURL。密钥只传给协议层，不进入 ProviderInfo / 日志。
    let provider = ProviderInfo {
        id: "fasti-openai-compat".to_string(),
        name: None,
        base_url: Some(config.base_url.clone()),
        env: Vec::new(),
        api: Some("openAICompletions".to_string()),
        apis: Vec::new(),
        auth_kind: "env_api_key".to_string(),
        source: "fasti-host binary".to_string(),
    };
    let transport = ReqwestTransport::new()
        .map_err(|e| format!("创建 HTTP 传输失败：{}", e.message))?
        .with_request_timeout(config.model_timeout)
        .with_stream_idle_timeout(Some(config.model_timeout));
    let model = build_static(
        StaticBuild::new(&provider, &config.model)
            .api_key(config.api_key.clone())
            .protocol(Protocol::OpenAiCompletions),
        transport.clone(),
    )
    .map_err(|e| format!("装配模型失败：{}", e.message))?;
    let compactor_model = build_static(
        StaticBuild::new(&provider, &config.model)
            .api_key(config.api_key)
            .protocol(Protocol::OpenAiCompletions),
        transport,
    )
    .map_err(|e| format!("装配压缩模型失败：{}", e.message))?;

    let compactor = ModelCompactor::new(compactor_model)
        .with_threshold(config.context_window, DEFAULT_COMPACTION_RESERVE_TOKENS);
    #[cfg(feature = "observability")]
    let observation = if let Some(address) = optional_nonempty("FASTI_OBSERVABILITY_ADDR")? {
        match fasthi_loop::observability::Observation::connect(
            &address,
            fasthi_loop::observability::ObservationConfig::default(),
        ) {
            Ok(observation) => Some(observation),
            Err(error) => {
                eprintln!("fasti-host: 远程观察不可用，继续启动并保留进程内缺口：{error}");
                Some(fasthi_loop::observability::Observation::unavailable(
                    format!("连接观察进程失败：{error}"),
                ))
            }
        }
    } else {
        match optional_nonempty("FASTI_OBSERVABILITY_DIR")? {
            Some(directory) => {
                match fasthi_loop::observability::Observation::open_dir(&directory) {
                    Ok(observation) => Some(observation),
                    Err(error) => {
                        eprintln!("fasti-host: 观察日志不可用，继续启动并保留进程内缺口：{error}");
                        Some(fasthi_loop::observability::Observation::unavailable(
                            format!("打开观察日志失败：{error}"),
                        ))
                    }
                }
            }
            None => None,
        }
    };
    let mut agent = Agent::new(model)
        .compactor(Box::new(compactor))
        .context_window(config.context_window)
        .desired_max_output(config.desired_max_output)
        .tools(build_tools(
            config.enable_read_file,
            config.read_file_root.as_deref(),
        )?);
    #[cfg(feature = "observability")]
    if let Some(observation) = &observation {
        agent = agent.add_loop_sink(observation.agent("http-host-default").into_sink());
    }
    let mut torn_tail_bytes = 0usize;
    if let Some(path) = config.journal.as_deref() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        agent = agent
            .journal(path, format!("host-{stamp}"))
            .map_err(|e| format!("打开 JSONL 账本失败：{e}"))?;
        torn_tail_bytes = agent.session.ledger().torn_tail_bytes();
    }

    // 先完成收件箱投影等启动校验，再占用端口或宣称已监听；损坏账本不应让
    // 运维先看到“已监听”后又立即退出。这里仍不执行会追加恢复事件的 Agent 冷恢复。
    // 必须在 SqliteStore::open 的 Running→Pending 恢复之前取得；guard 随 run 一直持有。
    let _tasks_db_lock = match config.tasks_db.as_deref() {
        Some(path) => acquire_task_db_lock(path)?,
        None => None,
    };
    let mut host;
    if let Some(path) = config.tasks_db.as_deref() {
        let store = SqliteStore::open(path).map_err(|e| format!("打开 SQLite 任务库失败：{e}"))?;
        #[cfg(feature = "observability")]
        {
            use fasthi_loop::observability::ObservedTaskStore;
            let store = match &observation {
                Some(observation) => ObservedTaskStore::new(store, observation),
                None => ObservedTaskStore::passthrough(store),
            };
            let tasks = fasthi_loop::SharedTaskRuntime::open(store)
                .map_err(|e| format!("初始化持久任务调度失败，拒绝启动：{e}"))?;
            host = Host::with_task_runtime(agent, tasks)
                .map_err(|e| format!("初始化持久任务调度失败，拒绝启动：{e}"))?;
        }
        #[cfg(not(feature = "observability"))]
        {
            host = Host::with_task_store(agent, store)
                .map_err(|e| format!("初始化持久任务调度失败，拒绝启动：{e}"))?;
        }
    } else {
        let built = Host::new(agent).map_err(|e| format!("恢复收件箱投影失败，拒绝启动：{e}"))?;
        host = built.cast_without_tasks();
    }
    #[cfg(feature = "observability")]
    if let Some(observation) = &observation {
        host.set_event_sink(std::sync::Arc::new(observation.host()));
        eprintln!("fasti-host 观察日志已启用：facts.jsonl（不记录会话正文）");
    }

    if torn_tail_bytes > 0 {
        // 不输出路径或残尾内容；启动日志写失败不能阻止只读查询与 Queued 恢复。
        let mut stderr = std::io::stderr().lock();
        let _ = std::io::Write::write_fmt(
            &mut stderr,
            format_args!(
                "fasti-host: 账本启动时修复 {torn_tail_bytes} 字节撕裂尾行（未闭合尾部已截断）；只有完整记录进入投影\n"
            ),
        );
    }

    let listener = TcpListener::bind(&config.addr)
        .await
        .map_err(|e| format!("监听 {} 失败：{e}", config.addr))?;
    eprintln!(
        "fasti-host 已监听 http://{}（OpenAI 兼容模型 {}；状态 / 事件轮询与 SSE，无 TLS/鉴权）",
        config.addr, config.model
    );
    if config.journal.is_some() {
        eprintln!("fasti-host 已配置 JSONL 账本；重启后的恢复语义以内核测试为准");
    }
    if config.tasks_db.is_some() {
        eprintln!(
            "fasti-host 已启用 SQLite agent-drain task；由输入唤醒与 Sleep 到期定时器驱动，尚无跨进程定时选举"
        );
    }

    let local = LocalSet::new();
    let shutdown_handle = host.handle();
    local
        .run_until(async move {
            let serve = host.serve(listener);
            tokio::pin!(serve);
            tokio::select! {
                result = &mut serve => result.map_err(|e| format!("HTTP 宿主结束：{e}")),
                signal = wait_for_shutdown_signal() => {
                    signal.map_err(|e| format!("注册退出信号失败：{e}"))?;
                    shutdown_handle.shutdown();
                    serve.await.map_err(|e| format!("HTTP 宿主结束：{e}"))
                }
            }
        })
        .await
}

#[cfg(unix)]
async fn wait_for_shutdown_signal() -> std::io::Result<()> {
    use tokio::signal::unix::{signal, SignalKind};

    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = terminate.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
async fn wait_for_shutdown_signal() -> std::io::Result<()> {
    tokio::signal::ctrl_c().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_file_registration_is_explicitly_opt_in() {
        assert!(build_tools(false, None).unwrap().names().is_empty());
        assert_eq!(build_tools(true, None).unwrap().names(), vec!["read_file"]);
        assert_eq!(
            build_tools(true, Some(".")).unwrap().names(),
            vec!["read_file"]
        );
        assert!(build_tools(true, Some("relative-path-that-does-not-exist")).is_err());
    }

    #[test]
    fn read_file_root_is_enforced_by_host_registration() {
        let base = std::env::temp_dir().join(format!(
            "fasti-host-read-root-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let root = base.join("root");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(base.join("outside.txt"), "outside").unwrap();
        let tools = build_tools(true, Some(root.to_str().unwrap())).unwrap();
        let ctx = fasthi_loop::ToolCtx::new(
            "root-test-call".into(),
            Default::default(),
            std::sync::Arc::new(|_progress| {}),
        );
        let error = tools
            .get("read_file")
            .unwrap()
            .run(
                &serde_json::json!({"path": "../outside.txt"}).to_string(),
                &ctx,
            )
            .unwrap_err();
        assert!(error.contains("超出 read_file 允许目录"), "{error}");
        std::fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn memory_task_db_does_not_create_database_file() {
        let path = std::path::Path::new(":memory:");
        let existed = path.exists();
        let guard = acquire_task_db_lock(":memory:").unwrap();
        assert!(guard.is_none(), "内存任务库没有可跨进程共享的文件锁");
        if !existed {
            assert!(!path.exists(), "内存任务库不得创建同名磁盘文件");
        }
        drop(guard);
    }

    #[test]
    fn boolean_config_accepts_explicit_values_only() {
        for raw in ["1", " true ", "TRUE"] {
            assert!(parse_bool("TEST_BOOL", raw).unwrap());
        }
        for raw in ["0", " false ", "FALSE"] {
            assert!(!parse_bool("TEST_BOOL", raw).unwrap());
        }
        assert!(parse_bool("TEST_BOOL", "yes").is_err());
    }
}
