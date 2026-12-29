//! 使用 OpenAI 兼容模型进行流式多轮对话。启动及人工验证见 docs/LIVE_CHAT.md。

#[path = "support/live_chat.rs"]
mod chat;

use std::io;

use fasthi_loop::{Agent, Tool, ToolCtx, ToolOutput};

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

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), String> {
    let mut agent = Agent::new(chat::openai_model("live_chat example")?)
        .tool(Box::new(DemoCode))
        .event_sink(Box::new(chat::PrintModelEvents))
        .loop_sink(Box::new(chat::PrintToolResults))
        .system("你是 FasTI 命令行助手。用户询问演示码时，调用 demo_code 并根据结果回答。");

    chat::run_chat(&mut agent, io::stdin().lock(), io::stdout(), |_| None)
        .await
        .map_err(|e| e.to_string())
}
