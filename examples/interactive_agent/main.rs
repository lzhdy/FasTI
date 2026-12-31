//! 支持会话内工具成长的交互式命令行。启动见 docs/LIVE_CHAT.md。

#[path = "../support/live_chat.rs"]
mod chat;
#[cfg(feature = "decision-authority")]
mod decisions;
#[cfg(feature = "governed-runtime")]
mod governed;
#[cfg(feature = "governed-runtime")]
mod recovery_module;
#[cfg(test)]
mod tests;
#[path = "../support/tool_prompt.rs"]
mod tool_prompt;

use std::io;
#[cfg(test)]
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[cfg(any(test, not(feature = "decision-authority")))]
use fasthi_loop::tool_management::{Executors, QuickJs};
use fasthi_loop::tool_management::{Growth, JsonToolStore, ToolCatalog, ToolStore};
use fasthi_loop::{Agent, Model, Tool};

#[cfg(any(test, not(feature = "decision-authority")))]
fn interactive_agent(
    model: Box<dyn Model>,
    store: Option<Box<dyn ToolStore>>,
    host_tools: Vec<Arc<dyn Tool>>,
    codemode: bool,
) -> Result<(Agent, ToolCatalog), String> {
    let mut executors = Executors::default();
    executors.register("quickjs", QuickJs);
    assemble_agent(model, store, host_tools, codemode, Growth::new(executors))
}

fn assemble_agent(
    model: Box<dyn Model>,
    store: Option<Box<dyn ToolStore>>,
    host_tools: Vec<Arc<dyn Tool>>,
    codemode: bool,
    growth: Growth,
) -> Result<(Agent, ToolCatalog), String> {
    assemble_with_agent(Agent::new(model), store, host_tools, codemode, growth)
}

fn assemble_with_agent(
    agent: Agent,
    store: Option<Box<dyn ToolStore>>,
    host_tools: Vec<Arc<dyn Tool>>,
    codemode: bool,
    growth: Growth,
) -> Result<(Agent, ToolCatalog), String> {
    let mut growth = growth.with_host_tools(host_tools)?;
    if codemode {
        #[cfg(feature = "codemode")]
        growth.enable_codemode(Default::default())?;
        #[cfg(not(feature = "codemode"))]
        return Err("启用 codemode 需要 codemode 特性".into());
    }
    if let Some(store) = store {
        growth.restore(store)?;
    }
    let catalog = growth.catalog();
    let agent = agent
        .tools(growth.registry())
        .add_turn_hooks(Box::new(growth))
        .system(tool_prompt::SYSTEM_PROMPT);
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
            let limits = ShellLimits {
                timeout: std::time::Duration::from_secs(120),
                ..ShellLimits::default()
            };
            let shell = Shell::new(cwd, SystemShell, limits)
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

#[cfg(test)]
async fn run_interactive(
    agent: &mut Agent,
    catalog: &ToolCatalog,
    input: impl BufRead,
    output: impl Write,
) -> io::Result<()> {
    chat::run_chat(agent, input, output, |line| tool_command(catalog, line)).await
}

fn tool_command(catalog: &ToolCatalog, line: &str) -> Option<Result<String, String>> {
    let trimmed = line.trim();
    if let Some(rest) = trimmed.strip_prefix("/growth-trial") {
        if rest.is_empty() || rest.starts_with(char::is_whitespace) {
            return Some((|| {
                let rest = rest.trim_start();
                let (target, input) = rest
                    .split_once(char::is_whitespace)
                    .map(|(target, input)| (target, input.trim()))
                    .filter(|(_, input)| !input.is_empty())
                    .ok_or("用法：/growth-trial <申请 ID 或工具名> <JSON 输入>")?;
                let input: serde_json::Value = serde_json::from_str(input)
                    .map_err(|error| format!("试用输入必须是有效 JSON：{error}"))?;
                #[cfg(all(feature = "decision-authority", feature = "execution-authority"))]
                {
                    if !catalog.is_managed() {
                        return Err("/growth-trial 需要受管理目录".into());
                    }
                    let application_id = match catalog.growth_application(target)? {
                        Some(record) => record.id,
                        None => catalog
                            .growth_applications(10_000)?
                            .into_iter()
                            .rev()
                            .find(|record| {
                                record.application.as_ref().is_some_and(|application| {
                                    application.change.target.kind == "tool"
                                        && application.change.target.id == target
                                })
                            })
                            .map(|record| record.id)
                            .ok_or_else(|| format!("找不到目标为 {target} 的成长申请"))?,
                    };
                    let trial = catalog.trial_growth_candidate(
                        &application_id,
                        input,
                        fasthi_loop::decision_authority::Principal::new("user", "local_cli"),
                    )?;
                    let is_error = trial.output.is_error;
                    let result = if is_error {
                        serde_json::Value::Null
                    } else {
                        serde_json::from_str(&trial.output.content).unwrap_or_else(|_| {
                            serde_json::Value::String(trial.output.content.clone())
                        })
                    };
                    let error = is_error.then(|| trial.output.content.clone());
                    let body = serde_json::json!({
                        "application_id": trial.application_id,
                        "decision_id": trial.decision_id,
                        "implementation_version": trial.implementation_version,
                        "is_error": is_error,
                        "outcome_unknown": trial.outcome_unknown,
                        "result": result,
                        "error": error,
                        "output": trial.output.content,
                        "record_error": trial.record_error,
                    });
                    return Ok(format!("成长候选试用结果 {body}"));
                }
                #[cfg(not(all(feature = "decision-authority", feature = "execution-authority")))]
                {
                    let _ = (catalog, target, input);
                    Err("/growth-trial 需要决策权和执行权特性".into())
                }
            })());
        }
    }
    let mut args = line.split_whitespace();
    let command @ ("/pin" | "/unpin" | "/unload" | "/growth-load") = args.next()? else {
        return None;
    };
    let Some(name) = args.next().filter(|_| args.next().is_none()) else {
        return Some(Err(format!(
            "用法：{command} <{}>",
            if command == "/growth-load" {
                "申请 ID 或工具名"
            } else {
                "工具名"
            }
        )));
    };
    Some((|| {
        #[cfg(feature = "decision-authority")]
        if command == "/growth-load" {
            if !catalog.is_managed() {
                return Err("/growth-load 需要受管理目录".into());
            }
            let execution = match catalog.growth_application(name)? {
                Some(record) => catalog.load_approved_growth_candidate(&record.id)?,
                None => catalog.load_approved_growth_candidate_by_tool(name)?,
            };
            execution.result?;
            return Ok(match execution.record_error {
                Some(error) => format!("已加载获准成长候选 {name}，但决策回报异常：{error}"),
                None => format!("已加载获准成长候选 {name}"),
            });
        }
        #[cfg(not(feature = "decision-authority"))]
        if command == "/growth-load" {
            let _ = name;
            return Err("/growth-load 需要受管理目录".into());
        }
        #[cfg(feature = "decision-authority")]
        if catalog.is_managed() {
            use fasthi_loop::decision_authority::Principal;
            use fasthi_loop::tool_management::ToolChange;
            let change = match command {
                "/pin" => ToolChange::Pin(name.into()),
                "/unpin" => ToolChange::Unpin(name.into()),
                _ => ToolChange::Unload(name.into()),
            };
            catalog.request_change(change, Principal::new("user", "local_cli"))?;
            return Ok(match command {
                "/pin" => format!("已固化工具 {name}"),
                "/unpin" => format!("已取消固化工具 {name}"),
                _ => format!("已从当前会话卸载工具 {name}"),
            });
        }
        if command == "/unload" {
            return if catalog.unload(name) {
                Ok(format!("已从当前会话卸载工具 {name}"))
            } else {
                Err(format!("找不到可卸载的会话工具 {name}"))
            };
        }

        if !catalog.has_store() {
            return Err("请设置 FASTI_TOOL_STORE 启用工具固化".into());
        }
        if command == "/unpin" {
            return if catalog.unpin(name)? {
                Ok(format!("已取消固化工具 {name}"))
            } else {
                Err(format!("找不到已固化的工具 {name}"))
            };
        }

        catalog.pin(name)?;
        Ok(format!("已固化工具 {name}"))
    })())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), String> {
    #[cfg(not(feature = "governed-runtime"))]
    if std::env::var_os("FASTI_GOVERNED_DIR").is_some() {
        return Err("FASTI_GOVERNED_DIR 需要 governed-runtime 特性".into());
    }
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
    #[cfg(feature = "governed-runtime")]
    if let Some(dir) = std::env::var_os("FASTI_GOVERNED_DIR") {
        return governed::run(dir.into(), tools, codemode).await;
    }
    let store = std::env::var_os("FASTI_TOOL_STORE")
        .filter(|path| !path.is_empty())
        .map(|path| Box::new(JsonToolStore(path.into())) as Box<dyn ToolStore>);
    if store.is_some() {
        eprintln!("工具固化命令：/pin <工具名>、/unpin <工具名>");
    }
    eprintln!("会话工具命令：/unload <工具名>");
    #[cfg(feature = "decision-authority")]
    let (agent, catalog) = decisions::assemble(
        chat::openai_model("interactive_agent example")?,
        store,
        tools,
        codemode,
    )?;
    #[cfg(not(feature = "decision-authority"))]
    let (agent, catalog) = interactive_agent(
        chat::openai_model("interactive_agent example")?,
        store,
        tools,
        codemode,
    )?;
    run_cli(agent, &catalog, |_| None).await
}

fn configure_context(mut agent: Agent) -> Result<Agent, String> {
    fn positive(name: &str) -> Result<Option<u64>, String> {
        match std::env::var(name) {
            Ok(value) => value
                .parse::<u64>()
                .ok()
                .filter(|value| *value > 0)
                .map(Some)
                .ok_or_else(|| format!("{name} 需要正整数")),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(_) => Err(format!("{name} 环境变量无效")),
        }
    }

    let window = positive("FASTI_CONTEXT_WINDOW_TOKENS")?;
    let reserve = positive("FASTI_CONTEXT_OUTPUT_RESERVE_TOKENS")?;
    if let Some(context_window) = window {
        agent = agent.request_budget(fasthi_loop::RequestBudget {
            context_window,
            output_reserve: reserve.unwrap_or_else(|| {
                (context_window / 4).clamp(
                    1,
                    fasthi_loop::compaction::DEFAULT_COMPACTION_RESERVE_TOKENS,
                )
            }),
        });
    }
    match std::env::var("FASTI_ENABLE_COMPACTION").as_deref() {
        Ok("1") => Ok(agent.compactor(Box::new(fasthi_loop::ModelCompactor::new(
            chat::openai_model("interactive_agent context compaction")?,
        )))),
        Ok("0" | "") | Err(std::env::VarError::NotPresent) => Ok(agent),
        _ => Err("FASTI_ENABLE_COMPACTION 只接受 0 或 1".into()),
    }
}

async fn run_cli(
    agent: Agent,
    catalog: &ToolCatalog,
    mut command: impl FnMut(&str) -> Option<Result<String, String>>,
) -> Result<(), String> {
    let mut agent = configure_context(agent)?
        .event_sink(Box::new(chat::PrintModelEvents))
        .add_loop_sink(Box::new(chat::PrintToolResults));
    chat::run_chat(&mut agent, io::stdin().lock(), io::stdout(), |line| {
        command(line).or_else(|| tool_command(catalog, line))
    })
    .await
    .map_err(|e| e.to_string())
}
