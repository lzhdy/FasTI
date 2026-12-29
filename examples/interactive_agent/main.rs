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
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fasthi_loop::{Agent, Model, Tool};
use growth::{Executors, Growth, ToolCatalog};
use quickjs::QuickJs;
use tool_store::{JsonToolStore, ToolStore};

fn interactive_agent(
    model: Box<dyn Model>,
    store: Option<&dyn ToolStore>,
    host_tools: Vec<Arc<dyn Tool>>,
    codemode: bool,
) -> Result<(Agent, ToolCatalog), String> {
    let mut executors = Executors::default();
    executors.register("quickjs", QuickJs);
    let mut growth = Growth::new(executors).with_host_tools(host_tools)?;
    if codemode {
        #[cfg(feature = "codemode-demo")]
        growth.enable_codemode()?;
        #[cfg(not(feature = "codemode-demo"))]
        return Err("启用 codemode 需要 codemode-demo 特性".into());
    }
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

fn host_tools(
    file_root: Option<&Path>,
    shell_cwd: Option<&Path>,
) -> Result<Vec<Arc<dyn Tool>>, String> {
    #[allow(unused_mut)] // The minimal build has neither feature.
    let mut tools = Vec::<Arc<dyn Tool>>::new();
    if let Some(root) = file_root {
        #[cfg(feature = "file-tools")]
        {
            use fasthi_loop::tools::{EditFile, ReadFile, WriteFile};
            let read = ReadFile::with_root(root).map_err(|e| format!("文件工具目录无效：{e}"))?;
            let write = WriteFile::with_root(root).map_err(|e| format!("文件工具目录无效：{e}"))?;
            let edit = EditFile::with_root(root).map_err(|e| format!("文件工具目录无效：{e}"))?;
            tools.extend([
                Arc::new(read) as Arc<dyn Tool>,
                Arc::new(write),
                Arc::new(edit),
            ]);
        }
        #[cfg(not(feature = "file-tools"))]
        return Err(format!(
            "启用目录 {} 的文件工具需要 file-tools 特性",
            root.display()
        ));
    }
    if let Some(cwd) = shell_cwd {
        #[cfg(all(feature = "shell-tool", any(unix, windows)))]
        {
            use fasthi_loop::shell::{Shell, ShellLimits, SystemShell};
            let shell = Shell::new(cwd, SystemShell, ShellLimits::default())
                .map_err(|e| format!("shell 工作目录无效：{e}"))?;
            tools.push(Arc::new(shell));
        }
        #[cfg(not(all(feature = "shell-tool", any(unix, windows))))]
        return Err(format!(
            "启用目录 {} 的 shell 需要受支持的平台及 shell-tool 特性",
            cwd.display()
        ));
    }
    Ok(tools)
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
    let file_root = std::env::var_os("FASTI_FILE_ROOT")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from);
    let shell_cwd = match std::env::var("FASTI_ENABLE_SHELL").as_deref() {
        Ok("1") => Some(
            match std::env::var_os("FASTI_SHELL_CWD").filter(|path| !path.is_empty()) {
                Some(path) => PathBuf::from(path),
                None => std::env::current_dir().map_err(|e| e.to_string())?,
            },
        ),
        Ok("0" | "") | Err(std::env::VarError::NotPresent) => None,
        _ => return Err("FASTI_ENABLE_SHELL 只接受 0 或 1".into()),
    };
    let tools = host_tools(file_root.as_deref(), shell_cwd.as_deref())?;
    let codemode = match std::env::var("FASTI_ENABLE_CODEMODE").as_deref() {
        Ok("1") => true,
        Ok("0" | "") | Err(std::env::VarError::NotPresent) => false,
        _ => return Err("FASTI_ENABLE_CODEMODE 只接受 0 或 1".into()),
    };
    let (agent, catalog) = interactive_agent(
        chat::openai_model("interactive_agent example")?,
        store,
        tools,
        codemode,
    )?;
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
