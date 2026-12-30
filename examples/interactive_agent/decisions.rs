use std::{sync::Arc, time::Duration};

use fasthi_loop::decision_authority::{
    Authority, Evaluation, Policy, Principal, Proposal, SqliteDecisionStore,
};
use fasthi_loop::tool_management::{Executors, Growth, QuickJs, ToolCatalog, ToolStore};
use fasthi_loop::{Agent, Model, Tool};

struct LocalPolicy;

impl Policy for LocalPolicy {
    fn decider(&self) -> Principal {
        Principal::new("policy", "interactive-tools")
    }
    fn version(&self) -> &str {
        "1"
    }

    fn evaluate(&self, proposal: &Proposal) -> Result<Evaluation, String> {
        let change = &proposal.change;
        let approved = change.target.kind == "tool"
            && match proposal.proposer.kind.as_str() {
                "model" => {
                    change.operation == "create_tool" && change.payload["executor"] == "quickjs"
                }
                "user" => matches!(change.operation.as_str(), "pin" | "unpin" | "unload"),
                _ => false,
            };
        Ok(Evaluation {
            approved,
            reason: if approved {
                "本地示例策略许可"
            } else {
                "本地示例策略拒绝"
            }
            .into(),
        })
    }
}

pub(super) fn assemble(
    model: Box<dyn Model>,
    tools: Option<Box<dyn ToolStore>>,
    host_tools: Vec<Arc<dyn Tool>>,
    codemode: bool,
) -> Result<(Agent, ToolCatalog), String> {
    #[cfg(feature = "observability")]
    let observation = std::env::var_os("FASTI_OBSERVATION_DIR")
        .filter(|path| !path.is_empty())
        .map(|path| {
            fasthi_loop::observability::Observation::open_dir(std::path::PathBuf::from(path))
                .unwrap_or_else(fasthi_loop::observability::Observation::unavailable)
        })
        .map(|observer| observer.agent("interactive-agent"));

    let authority = std::env::var_os("FASTI_DECISION_DB")
        .filter(|path| !path.is_empty())
        .map_or_else(
            || Err("请设置 FASTI_DECISION_DB".to_string()),
            |path| {
                SqliteDecisionStore::open(std::path::PathBuf::from(path))
                    .map(|store| Authority::new(store, LocalPolicy, Duration::from_secs(30)))
            },
        );
    let authority: Option<Arc<dyn fasthi_loop::authority_contracts::DecisionService>> =
        match authority {
            Ok(authority) => {
                #[cfg(feature = "observability")]
                let authority = if let Some(observer) = &observation {
                    authority.with_observer(Arc::new(observer.clone()))
                } else {
                    authority
                };
                Some(Arc::new(authority))
            }
            Err(error) => {
                eprintln!("工具成长已暂停：{error}");
                None
            }
        };
    let mut executors = Executors::default();
    executors.register("quickjs", QuickJs);
    let (agent, catalog) = super::assemble_agent(
        model,
        tools,
        host_tools,
        codemode,
        Growth::managed(executors, authority),
    )?;
    #[cfg(feature = "observability")]
    let agent = if let Some(observer) = observation {
        catalog.set_lifecycle_sink(Arc::new(observer.clone()));
        #[cfg(feature = "execution-authority")]
        catalog.set_execution_observer(Arc::new(observer.clone()));
        agent.add_loop_sink(observer.into_sink())
    } else {
        agent
    };
    Ok((agent, catalog))
}
