//! 仅用于 `host_bin` 的工具在途强杀测试：真实 HTTP 宿主 + 启动后永不返回的工具。
//! 不是产品入口；不访问真实模型，密钥由测试通过环境变量提供且不会写入日志。

use std::path::PathBuf;
use std::time::Duration;

use fasthi_loop::llm::{build_static, Protocol, ProviderInfo, ReqwestTransport, StaticBuild};
use fasthi_loop::{Agent, Host, Tool, ToolCtx, ToolOutput};
use tokio::net::TcpListener;
use tokio::task::LocalSet;

struct BlockingTool {
    marker: PathBuf,
}

impl Tool for BlockingTool {
    fn name(&self) -> &str {
        "crash_gate"
    }

    fn run(&self, _arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        std::fs::write(&self.marker, "started").map_err(|error| error.to_string())?;
        loop {
            std::thread::sleep(Duration::from_secs(60));
        }
    }
}

fn required(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("测试夹具缺少 {name}"))
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("tool-crash-fixture: {error}");
        std::process::exit(2);
    }
}

async fn run() -> Result<(), String> {
    let api_key = required("FASTI_API_KEY")?;
    let model = required("FASTI_MODEL")?;
    let base_url = required("FASTI_BASE_URL")?;
    let addr = required("FASTI_ADDR")?;
    let journal = required("FASTI_JOURNAL")?;
    let marker = PathBuf::from(required("FASTI_TOOL_MARKER")?);

    let provider = ProviderInfo {
        id: "fasti-offline-tool-crash".to_string(),
        name: None,
        base_url: Some(base_url),
        env: Vec::new(),
        api: Some("openAICompletions".to_string()),
        apis: Vec::new(),
        auth_kind: "env_api_key".to_string(),
        source: "offline-test-fixture".to_string(),
    };
    let transport = ReqwestTransport::new().map_err(|error| error.message)?;
    let model = build_static(
        StaticBuild::new(&provider, &model)
            .api_key(api_key)
            .protocol(Protocol::OpenAiCompletions),
        transport,
    )
    .map_err(|error| error.message)?;
    let agent = Agent::new(model)
        .tool(Box::new(BlockingTool { marker }))
        .journal(&journal, "tool-crash-fixture")
        .map_err(|error| format!("打开账本失败：{error}"))?;

    let listener = TcpListener::bind(&addr)
        .await
        .map_err(|error| format!("监听失败：{error}"))?;
    LocalSet::new()
        .run_until(async move {
            Host::new(agent)
                .map_err(|error| format!("恢复收件箱投影失败：{error}"))?
                .serve(listener)
                .await
                .map_err(|error| format!("HTTP 宿主结束：{error}"))
        })
        .await
}
