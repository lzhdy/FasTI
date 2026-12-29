//! 支持会话内工具成长的交互式命令行。启动见 docs/LIVE_CHAT.md。

#[path = "../support/live_chat.rs"]
mod chat;
#[path = "../tool_growth_demo/growth.rs"]
mod growth;
#[path = "../tool_growth_demo/quickjs.rs"]
mod quickjs;
#[cfg(test)]
mod tests;
mod tool_store;

use std::io::{self, BufRead, Write};

use fasthi_loop::{Agent, Model};
use growth::{Executors, Growth, ToolCatalog};
use quickjs::QuickJs;
use tool_store::{JsonToolStore, ToolStore};

fn interactive_agent(
    model: Box<dyn Model>,
    store: Option<&dyn ToolStore>,
) -> Result<(Agent, ToolCatalog), String> {
    let mut executors = Executors::default();
    executors.register("quickjs", QuickJs);
    let mut growth = Growth::new(executors);
    if let Some(store) = store {
        growth.restore(store.load()?)?;
    }
    let catalog = growth.catalog();
    let agent = Agent::new(model)
        .tools(growth.registry())
        .turn_hooks(Box::new(growth))
        .system(
            r#"你是交互式助手，请处理用户当前输入的任务。需要对合成数据做可复用的运算时，可以调用 create_tool，或用 update_tool 替换当前会话已有的工具定义。工具在本次进程的后续轮次仍可用。变更成功后，从下一步提供的工具列表中调用新版工具，并根据实际工具结果回答。executor 使用 quickjs，implementation 例如 {"source":"({n}) => n * 2"}。source 接收一个完整的 JSON 参数对象，同步返回 JSON 值。仅对合成 JSON 数据使用这些工具。"#,
        );
    Ok((agent, catalog))
}

async fn run_interactive(
    agent: &mut Agent,
    catalog: &ToolCatalog,
    store: Option<&dyn ToolStore>,
    input: impl BufRead,
    output: impl Write,
) -> io::Result<()> {
    chat::run_chat(agent, input, output, |line| {
        let mut args = line.split_whitespace();
        let command @ ("/pin" | "/unpin" | "/unload") = args.next()? else {
            return None;
        };
        let Some(name) = args.next().filter(|_| args.next().is_none()) else {
            return Some(Err(format!("用法：{command} <工具名>")));
        };
        Some((|| {
            if command == "/unload" {
                return if catalog.unload(name) {
                    Ok(format!("已从当前会话卸载工具 {name}"))
                } else {
                    Err(format!("找不到可卸载的会话工具 {name}"))
                };
            }

            let store = store.ok_or("请设置 FASTI_TOOL_STORE 启用工具固化")?;
            if command == "/unpin" {
                return if store.remove(name)? {
                    Ok(format!("已取消固化工具 {name}"))
                } else {
                    Err(format!("找不到已固化的工具 {name}"))
                };
            }

            let definition = catalog
                .definition(name)
                .ok_or_else(|| format!("找不到已发布的工具 {name}"))?;
            store.save(&definition)?;
            Ok(format!("已固化工具 {name}"))
        })())
    })
    .await
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), String> {
    let store = std::env::var_os("FASTI_TOOL_STORE")
        .filter(|path| !path.is_empty())
        .map(|path| JsonToolStore(path.into()));
    let store = store.as_ref().map(|store| store as &dyn ToolStore);
    if store.is_some() {
        eprintln!("工具固化命令：/pin <工具名>、/unpin <工具名>");
    }
    eprintln!("会话工具命令：/unload <工具名>");
    let (agent, catalog) =
        interactive_agent(chat::openai_model("interactive_agent example")?, store)?;
    let mut agent = agent
        .event_sink(Box::new(chat::PrintModelEvents))
        .loop_sink(Box::new(chat::PrintToolResults));
    run_interactive(
        &mut agent,
        &catalog,
        store,
        io::stdin().lock(),
        io::stdout(),
    )
    .await
    .map_err(|e| e.to_string())
}
