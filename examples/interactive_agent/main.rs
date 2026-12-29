//! 支持会话内工具成长的交互式命令行。启动见 docs/LIVE_CHAT.md。

#[path = "../support/live_chat.rs"]
mod chat;
#[path = "../tool_growth_demo/growth.rs"]
mod growth;
#[path = "../tool_growth_demo/quickjs.rs"]
mod quickjs;
#[cfg(test)]
mod tests;

use std::io;

use fasthi_loop::{Agent, Model};
use growth::{Executors, Growth};
use quickjs::QuickJs;

fn interactive_agent(model: Box<dyn Model>) -> Agent {
    let mut executors = Executors::default();
    executors.register("quickjs", QuickJs);
    let growth = Growth::new(executors);
    Agent::new(model)
        .tools(growth.registry())
        .turn_hooks(Box::new(growth))
        .system(
            r#"你是交互式助手，请处理用户当前输入的任务。需要对合成数据做可复用的运算时，可以调用 create_tool，或用 update_tool 替换当前会话已有的工具定义。工具在本次进程的后续轮次仍可用。变更成功后，从下一步提供的工具列表中调用新版工具，并根据实际工具结果回答。executor 使用 quickjs，implementation 例如 {"source":"({n}) => n * 2"}。source 接收一个完整的 JSON 参数对象，同步返回 JSON 值。仅对合成 JSON 数据使用这些工具。"#,
        )
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), String> {
    let mut agent = interactive_agent(chat::openai_model("interactive_agent example")?)
        .event_sink(Box::new(chat::PrintModelEvents))
        .loop_sink(Box::new(chat::PrintToolResults));
    chat::run_chat(&mut agent, io::stdin().lock(), io::stdout())
        .await
        .map_err(|e| e.to_string())
}
