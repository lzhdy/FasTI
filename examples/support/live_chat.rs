use std::io::{self, BufRead, Write};

use fasthi_loop::llm::{build_static, Protocol, ProviderInfo, ReqwestTransport, StaticBuild};
use fasthi_loop::{Agent, Event, LoopEvent, LoopSink, Model, ModelEvent, RunOutcome, StreamSink};

pub struct PrintModelEvents;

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

pub struct PrintToolResults;

impl LoopSink for PrintToolResults {
    fn on_compaction(
        &mut self,
        _: u64,
        _: u64,
        phase: &str,
        committed: bool,
        _: bool,
        error: Option<String>,
    ) {
        if let Some(error) = error {
            eprintln!("[上下文压缩 {phase}] {error}");
        } else if committed {
            eprintln!("[上下文压缩 {phase}] 已保存摘要检查点");
        }
    }

    fn on_compaction_usage(&mut self, _: u64, _: u64, phase: &str, usage: &fasthi_loop::Usage) {
        eprintln!(
            "[上下文压缩 {phase}] 输入 {}、输出 {} tokens",
            usage.input_tokens, usage.output_tokens
        );
    }

    fn on_loop_event(&mut self, event: &LoopEvent) {
        if let LoopEvent::Recorded {
            event: Event::ToolResult {
                call_id, content, ..
            },
            ..
        } = event
        {
            eprintln!("[工具结果 {call_id}] {content}");
        }
    }
}

fn required_env(name: &str) -> Result<String, String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("请设置环境变量 {name}"))
}

pub fn openai_model(source: &str) -> Result<Box<dyn Model>, String> {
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
        source: source.to_string(),
    };
    let transport =
        ReqwestTransport::new().map_err(|e| format!("创建 HTTP 传输失败：{}", e.message))?;
    build_static(
        StaticBuild::new(&provider, &model)
            .api_key(api_key)
            .protocol(Protocol::OpenAiCompletions),
        transport,
    )
    .map_err(|e| format!("装配模型失败：{}", e.message))
}

pub async fn run_chat(
    agent: &mut Agent,
    mut input: impl BufRead,
    mut output: impl Write,
    mut command: impl FnMut(&str) -> Option<Result<String, String>>,
) -> io::Result<()> {
    eprintln!("FasTI 对话，输入 /exit 或结束标准输入即可退出。");
    let mut line = String::new();
    loop {
        write!(output, "你> ")?;
        output.flush()?;
        line.clear();
        let bytes = input.read_line(&mut line)?;
        let input = line.trim();
        if bytes == 0 || input == "/exit" {
            return Ok(());
        }
        if input.is_empty() {
            continue;
        }

        if let Some(result) = command(input) {
            match result {
                Ok(message) => writeln!(output, "{message}")?,
                Err(error) => writeln!(output, "[命令错误] {error}")?,
            }
            continue;
        }
        write!(output, "助手> ")?;
        output.flush()?;
        let outcome = agent.run(input).await;
        writeln!(output)?;
        match outcome {
            RunOutcome::Completed => {}
            RunOutcome::MaxTokens => eprintln!("回答因输出长度上限截断。"),
            RunOutcome::Failed { code, message } => eprintln!("运行失败（{code:?}）{message}"),
            RunOutcome::Aborted { source, .. } => eprintln!("已中止（{source:?}）。"),
            RunOutcome::Blocked { reason } => eprintln!("被准入拦截。{reason}"),
        }
    }
}
