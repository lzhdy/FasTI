//! 以 QuickJS 演示会话内工具成长。运行说明见 docs/TOOL_GROWTH_DEMO.md。

#[cfg(any(test, feature = "llm"))]
mod growth;
#[cfg(any(test, feature = "llm"))]
mod quickjs;
#[cfg(test)]
mod tests;
#[cfg(any(test, feature = "llm"))]
mod trace;

#[cfg(not(feature = "llm"))]
fn main() {
    println!("离线验证请运行 cargo test --no-default-features --features tool-growth-demo --example tool_growth_demo");
}

#[cfg(feature = "llm")]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), String> {
    use std::io::{self, Write};

    use fasthi_loop::llm::{build_static, Protocol, ProviderInfo, ReqwestTransport, StaticBuild};
    use fasthi_loop::{Agent, LoopEvent, LoopSink, RunOutcome, ToolExecutionMode};

    #[derive(Default)]
    struct PrintModelText(Option<(u64, u64)>);

    impl LoopSink for PrintModelText {
        fn on_loop_event(&mut self, event: &LoopEvent) {
            if let LoopEvent::ModelTextDelta {
                turn, step, delta, ..
            } = event
            {
                if self.0 != Some((*turn, *step)) {
                    print!("\n[模型文本] ");
                    self.0 = Some((*turn, *step));
                }
                print!("{delta}");
                let _ = io::stdout().flush();
            }
        }
    }

    fn required(name: &str) -> Result<String, String> {
        std::env::var(name)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| format!("请设置 {name}"))
    }
    let key = required("FASTI_API_KEY")?;
    let model = required("FASTI_MODEL")?;
    let base_url =
        std::env::var("FASTI_BASE_URL").unwrap_or_else(|_| "https://api.openai.com/v1".into());
    let provider = ProviderInfo {
        id: "tool-growth-openai-compat".into(),
        name: None,
        base_url: Some(base_url),
        env: vec![],
        api: Some("openAICompletions".into()),
        apis: vec![],
        auth_kind: "env_api_key".into(),
        source: "tool_growth_demo example".into(),
    };
    let transport = ReqwestTransport::new().map_err(|e| format!("装配传输失败（{:?}）", e.code))?;
    let model = build_static(
        StaticBuild::new(&provider, &model)
            .api_key(key)
            .protocol(Protocol::OpenAiCompletions),
        transport,
    )
    .map_err(|e| format!("装配模型失败（{:?}）", e.code))?;
    let mut executors = growth::Executors::default();
    executors.register("quickjs", quickjs::QuickJs);
    let growth = growth::Growth::new(executors);
    let trace = trace::ExecutionTrace::default();
    let mut agent = Agent::new(model)
        .tools(growth.registry())
        .turn_hooks(Box::new(growth))
        .tool_execution(ToolExecutionMode::Sequential)
        .tool_hook(Box::new(trace.clone()))
        .loop_sink(Box::new(PrintModelText::default()))
        .system("本示例只操作合成数据。create_tool 和 update_tool 的 executor 使用 quickjs，implementation 形如 {\"source\":\"({n}) => n * 2\"}，接收一个 JSON 对象并同步返回可序列化的 JSON 值。更新须提交完整的新定义。每次变更后，调用刚发布的工具并核对结果。");

    let outcome = agent.run("请用合成输入演示工具成长。先创建名为 sample_scale 的工具，将 n 乘以 2，调用工具计算 n=7。接着更新同名工具，把 n 改为乘以 3，再次调用它计算 n=7。请逐步实际调用，最后报告两次工具返回的结果。").await;
    println!();
    match outcome {
        RunOutcome::Completed => {
            trace::verify_live_growth(&trace.executions())?;
            println!("已验证工具执行顺序及返回值 14 → 21。");
            Ok(())
        }
        RunOutcome::Failed { code, .. } => Err(format!("示例失败（{code:?}）")),
        RunOutcome::MaxTokens => Err("示例输出达到长度上限".into()),
        RunOutcome::Aborted { source, .. } => Err(format!("示例已中止（{source:?}）")),
        RunOutcome::Blocked { reason } => Err(reason),
    }
}
