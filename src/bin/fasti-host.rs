//! FasTI 最小常驻 HTTP 宿主（OpenAI 兼容协议，静态 API key）。
//!
//! 配置（全部通过环境变量，不把密钥写进命令行参数或账本）：
//! - `FASTI_API_KEY`：必填；缺失 / 空白时明确报错并以状态码 2 退出。
//! - `FASTI_MODEL`：必填，模型 id。
//! - `FASTI_BASE_URL`：可选，默认 `https://api.openai.com/v1`；DeepSeek / Kimi /
//!   中转 / vLLM 等按各自 OpenAI 兼容根地址设置。
//! - `FASTI_ADDR`：可选，默认 `127.0.0.1:8080`。
//! - `FASTI_JOURNAL`：可选 JSONL 账本路径；设置后重开可回放事件并恢复 Queued。
//!   同一进程入口会在 `<账本路径>.lock` 上持有 OS 排他锁，阻止两个宿主同时打开；
//!   锁文件可保留，进程退出 / 被 kill 后锁由 OS 释放。直接使用库 API 不受此入口锁约束。
//! - `FASTI_CONTEXT_WINDOW_TOKENS`：可选正整数；显式声明输入上下文窗口后，才按响应
//!   usage 识别静默超长 / 零输出 length 截断并触发一次压缩重试。自定义兼容端点的
//!   模型 id 不足以可靠推断窗口，因此未设置时关闭该判定。
//!
//! 运行：
//! ```bash
//! FASTI_API_KEY=... FASTI_MODEL=deepseek-chat \
//! FASTI_BASE_URL=https://api.deepseek.com/v1 \
//! cargo run --offline --bin fasti-host
//! ```
//!
//! 本入口只装配 OpenAI Chat Completions 兼容协议，不是全 provider 网关；未做 TLS、
//! 鉴权与持久调度。自动推进阶段不提供真实 key，因此只验证编译与缺配置退出，
//! 不声称已完成真机模型联调。

use std::fs::{File, OpenOptions};
use std::time::{SystemTime, UNIX_EPOCH};

use fs2::FileExt;

use fasthi_loop::llm::{build_static, Protocol, ProviderInfo, ReqwestTransport, StaticBuild};
use fasthi_loop::{Agent, Host};
use tokio::net::TcpListener;
use tokio::task::LocalSet;

struct Config {
    api_key: String,
    model: String,
    base_url: String,
    addr: String,
    journal: Option<String>,
    context_window: Option<u64>,
}

impl Config {
    fn from_env() -> Result<Self, String> {
        let api_key = required_env("FASTI_API_KEY")?;
        let model = required_env("FASTI_MODEL")?;
        let base_url = optional_nonempty("FASTI_BASE_URL")?
            .unwrap_or_else(|| "https://api.openai.com/v1".to_string());
        let addr = optional_nonempty("FASTI_ADDR")?.unwrap_or_else(|| "127.0.0.1:8080".to_string());
        let journal = optional_nonempty("FASTI_JOURNAL")?;
        let context_window = optional_nonempty("FASTI_CONTEXT_WINDOW_TOKENS")?
            .map(|raw| {
                raw.parse::<u64>()
                    .ok()
                    .filter(|tokens| *tokens > 0)
                    .ok_or_else(|| "FASTI_CONTEXT_WINDOW_TOKENS 必须是大于 0 的整数".to_string())
            })
            .transpose()?;
        Ok(Self {
            api_key,
            model,
            base_url,
            addr,
            journal,
            context_window,
        })
    }
}

/// 在打开/恢复账本前取得同路径旁的 OS 排他锁，并持有到进程退出。
/// 锁文件本身可长期保留；崩溃或 kill 后由 OS 自动释放，不能用文件是否存在判断占用。
fn lock_journal(path: &str) -> Result<File, String> {
    // 只确保目标文件存在，不在取锁前读取或截断；随后用 canonical 路径生成
    // sidecar，避免相对路径、不同工作目录或目录符号链接绕开同一把锁。
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|error| format!("打开 JSONL 账本失败：{error}"))?;
    let canonical =
        std::fs::canonicalize(path).map_err(|error| format!("解析 JSONL 账本路径失败：{error}"))?;
    let mut lock_path = canonical.into_os_string();
    lock_path.push(".lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)
        .map_err(|error| format!("打开账本锁失败：{error}"))?;
    file.try_lock_exclusive().map_err(|error| {
        if error.kind() == std::io::ErrorKind::WouldBlock {
            format!("账本已被另一 fasti-host 独占锁定：{path}")
        } else {
            format!("独占锁定 JSONL 账本失败：{error}")
        }
    })?;
    Ok(file)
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

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(message) = run().await {
        eprintln!("fasti-host: {message}");
        std::process::exit(2);
    }
}

async fn run() -> Result<(), String> {
    let config = Config::from_env()?;
    let _journal_lock = match config.journal.as_deref() {
        Some(path) => Some(lock_journal(path)?),
        None => None,
    };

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
    let transport =
        ReqwestTransport::new().map_err(|e| format!("创建 HTTP 传输失败：{}", e.message))?;
    let model = build_static(
        StaticBuild::new(&provider, &config.model)
            .api_key(config.api_key)
            .protocol(Protocol::OpenAiCompletions),
        transport,
    )
    .map_err(|e| format!("装配模型失败：{}", e.message))?;

    let mut agent = Agent::new(model).context_window(config.context_window);
    if let Some(path) = config.journal.as_deref() {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        agent = agent
            .journal(path, format!("host-{stamp}"))
            .map_err(|e| format!("打开 JSONL 账本失败：{e}"))?;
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

    let local = LocalSet::new();
    local
        .run_until(async move {
            let host =
                Host::new(agent).map_err(|e| format!("恢复收件箱投影失败，拒绝启动：{e}"))?;
            host.serve(listener)
                .await
                .map_err(|e| format!("HTTP 宿主结束：{e}"))
        })
        .await
}
