//! 使用 OpenAI 兼容模型进行流式多轮对话。启动及人工验证见 docs/LIVE_CHAT.md。

use std::io::{self, Write};

use fasthi_loop::llm::{build_static, Protocol, ProviderInfo, ReqwestTransport, StaticBuild};
use fasthi_loop::{
    Agent, Event, LoopEvent, LoopSink, ModelEvent, RunOutcome, StreamSink, Tool, ToolCtx, ToolOutput,
};

struct PrintModelEvents;

impl StreamSink for PrintModelEvents {
    fn on_event(&mut self, event: &ModelEvent) {
        match event {
            ModelEvent::TextDelta { delta, .. } => {
                print!("{delta}");
                let _ = std::io::stdout().flush();
            }
            ModelEvent::ToolCallEnd { call, .. } => {
                eprintln!("\n[调用工具 {}，ID {}]", call.name, call.id);
            }
            _ => {}
        }
    }
}

struct PrintToolResults;

impl LoopSink for PrintToolResults {
    fn on_loop_event(&mut self, event: &LoopEvent) {
        if let LoopEvent::Recorded {
            event:
                Event::ToolResult {
                    call_id, content, ..
                },
            ..
        } = event
        {
            eprintln!("[工具结果 {call_id}] {content}");
        }
    }
}

struct DemoCode;

impl Tool for DemoCode {
    fn name(&self) -> &str {
        "demo_code"
    }

    fn description(&self) -> &str {
        "返回当前示例的固定演示码，无需参数"
    }

    fn json_schema(&self) -> &str {
        r#"{"type":"object","properties":{},"additionalProperties":false}"#
    }

    fn run(&self, _arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        Ok(ToolOutput::ok("73941"))
    }
}

fn required_env(name: &str) -> Result<String, String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("请设置环境变量 {name}"))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), String> {
    let api_key = required_env("FASTI_API_KEY")?;
    let model = required_env("FASTI_MODEL")?;
    let base_url = match std::env::var("FASTI_BASE_URL") {
        Ok(value) if !value.trim().is_empty() => value,
        Err(std::env::VarError::NotPresent) => "https://api.openai.com/v1".into(),
        _ => return Err("FASTI_BASE_URL 必须是非空 URL".into()),
    };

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
    let transport = ReqwestTransport::new()
        .map_err(|e| format!("创建 HTTP 传输失败：{}", e.message))?;
    let model_gateway = build_static(
        StaticBuild::new(&provider, &model)
            .api_key(api_key)
            .protocol(Protocol::OpenAiCompletions),
        transport,
    )
    .map_err(|e| format!("装配模型失败：{}", e.message))?;

    let mut agent = Agent::new(model_gateway)
        .tool(Box::new(DemoCode))
        .event_sink(Box::new(PrintModelEvents))
        .loop_sink(Box::new(PrintToolResults))
        .system("你是 FasTI 命令行助手。用户询问演示码时，调用 demo_code 并根据结果回答。");

    eprintln!("FasTI 对话，输入 /exit 或结束标准输入即可退出。");
    let mut line = String::new();
    loop {
        print!("你> ");
        io::stdout().flush().map_err(|e| e.to_string())?;
        line.clear();
        let bytes = io::stdin().read_line(&mut line).map_err(|e| e.to_string())?;
        let input = line.trim();
        if bytes == 0 || input == "/exit" {
            return Ok(());
        }
        if input.is_empty() {
            continue;
        }

        print!("助手> ");
        io::stdout().flush().map_err(|e| e.to_string())?;
        let outcome = agent.run(input).await;
        println!();
        match outcome {
            RunOutcome::Completed => {}
            RunOutcome::MaxTokens => eprintln!("回答因输出长度上限截断。"),
            RunOutcome::Failed { code, message } => eprintln!("运行失败（{code:?}）{message}"),
            RunOutcome::Aborted { source, .. } => eprintln!("已中止（{source:?}）。"),
            RunOutcome::Blocked { reason } => eprintln!("被准入拦截。{reason}"),
        }
    }
}
