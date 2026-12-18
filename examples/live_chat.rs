//! 真实模型冒烟入口（OpenAI 兼容：OpenAI / DeepSeek / Kimi / 各类中转与 vLLM）。
//!
//! 运行：
//! ```bash
//! FASTI_API_KEY=sk-... \
//! FASTI_MODEL=deepseek-chat \
//! FASTI_BASE_URL=https://api.deepseek.com/v1 \
//! cargo run --example live_chat -- "读一下 a.txt 有多少行"
//! ```
//! 未给提问参数时从标准输入读一行。事件账本写到 `target/fasti-live/`（已被 git 忽略），
//! 不记录密钥与请求头。这是人工真调用入口，不是最终前端；无密钥 / 无网络时不能运行，
//! 离线可重复的链路验证见 `tests/http_tool_loop.rs`。

use std::io::{Read, Write};
use std::time::{SystemTime, UNIX_EPOCH};

use fasthi_loop::llm::{build_static, Protocol, ProviderInfo, StaticBuild};
use fasthi_loop::{Agent, LoopEvent, LoopSink, ModelEvent, RunOutcome, StreamSink};

struct PrintModelEvents;

impl StreamSink for PrintModelEvents {
    fn on_event(&mut self, event: &ModelEvent) {
        match event {
            ModelEvent::TextDelta { delta, .. } => {
                print!("{delta}");
                let _ = std::io::stdout().flush();
            }
            ModelEvent::ToolCallEnd { call, .. } => {
                eprintln!(
                    "\n[调用工具 {} {}]",
                    call.name,
                    compact_args(&call.arguments)
                );
            }
            ModelEvent::Error { error, .. } => {
                eprintln!("\n[模型错误 {:?}] {}", error.code, error.message);
            }
            _ => {}
        }
    }
}

struct PrintLoop;

impl LoopSink for PrintLoop {
    fn on_loop_event(&mut self, event: &LoopEvent) {
        if let LoopEvent::ToolProgress { name, text, .. } = event {
            eprintln!("  · {name}: {text}");
        }
    }
}

/// 参数可能很长（如写文件全文），终端只打印截断预览。
fn compact_args(args: &str) -> String {
    const MAX: usize = 120;
    let one_line: String = args
        .chars()
        .map(|c| if c == '\n' { ' ' } else { c })
        .collect();
    if one_line.chars().count() <= MAX {
        one_line
    } else {
        let head: String = one_line.chars().take(MAX).collect();
        format!("{head}…")
    }
}

fn read_prompt() -> Result<String, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if !args.is_empty() {
        return Ok(args.join(" "));
    }
    eprint!("请输入提问：");
    let _ = std::io::stderr().flush();
    let mut buf = String::new();
    std::io::stdin()
        .read_to_string(&mut buf)
        .map_err(|e| format!("读取标准输入失败：{e}"))?;
    let prompt = buf.trim().to_string();
    if prompt.is_empty() {
        return Err("没有输入内容".to_string());
    }
    Ok(prompt)
}

#[tokio::main]
async fn main() -> Result<(), String> {
    let api_key = std::env::var("FASTI_API_KEY").map_err(|_| "缺少环境变量 FASTI_API_KEY")?;
    let model = std::env::var("FASTI_MODEL").map_err(|_| "缺少环境变量 FASTI_MODEL（模型 id）")?;
    let base_url =
        std::env::var("FASTI_BASE_URL").unwrap_or_else(|_| "https://api.openai.com/v1".to_string());

    let prompt = read_prompt()?;

    let provider = ProviderInfo {
        id: "live-openai-compat".to_string(),
        name: None,
        base_url: Some(base_url),
        env: Vec::new(),
        api: Some("openAICompletions".to_string()),
        apis: Vec::new(),
        auth_kind: "env_api_key".to_string(),
        source: "live_chat example".to_string(),
    };
    let transport = fasthi_loop::llm::ReqwestTransport::new()
        .map_err(|e| format!("创建 HTTP 传输失败：{}", e.message))?;
    let model_gateway = build_static(
        StaticBuild::new(&provider, &model)
            .api_key(api_key)
            .protocol(Protocol::OpenAiCompletions),
        transport,
    )
    .map_err(|e| format!("装配模型失败：{}", e.message))?;

    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let dir = std::path::Path::new("target/fasti-live");
    std::fs::create_dir_all(dir).map_err(|e| format!("创建账本目录失败：{e}"))?;
    let journal = dir.join(format!("{stamp}.jsonl"));

    let mut agent = Agent::new(model_gateway)
        .tool(Box::new(fasthi_loop::ReadFile))
        .event_sink(Box::new(PrintModelEvents))
        .loop_sink(Box::new(PrintLoop))
        .system(
            "你是 FasTI 命令行助手。需要本地文件内容时调用 read_file，\
             工具返回的是事实；文件不存在或过大时按错误结果调整做法。",
        )
        .journal(&journal, format!("live-{stamp}"))
        .map_err(|e| format!("打开账本失败：{e}"))?;

    eprintln!("（账本：{}）", journal.display());
    let outcome = agent.run(prompt).await;
    println!();
    match outcome {
        RunOutcome::Completed => Ok(()),
        RunOutcome::MaxTokens => {
            eprintln!("（回答因输出长度上限截断）");
            Ok(())
        }
        RunOutcome::Failed { code, message } => Err(format!("运行失败（{code:?}）：{message}")),
        RunOutcome::Aborted { source, partial } => Err(format!("被中止（{source:?}）：{partial}")),
        RunOutcome::Blocked { reason } => Err(format!("被准入拦截：{reason}")),
    }
}
