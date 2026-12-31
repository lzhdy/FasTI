use super::*;
use crate::host_tools;

struct Compose(Rc<Cell<usize>>);

impl Model for Compose {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let step = self.0.get();
        self.0.set(step + 1);
        let codemode = request
            .tools
            .iter()
            .find(|spec| spec.name == "codemode")
            .unwrap();
        if step == 0 {
            for detail in [
                "JSON.parse(callTool('read_file', {path:'data.json'}))",
                "return data",
                "require/import",
                "200 ms",
                "calls",
            ] {
                assert!(
                    codemode.description.contains(detail),
                    "{}",
                    codemode.description
                );
            }
        }
        let mut events = vec![ModelEvent::Start];
        let last_tool = || match request.messages.last() {
            Some(Msg::Tool {
                content, is_error, ..
            }) => (*is_error, serde_json::from_str::<Value>(content).unwrap()),
            other => panic!("预期脚本结果，实际 {other:?}"),
        };
        let reason = match step {
            0 => call(&mut events, "create_tool", definition(2), step),
            1 => {
                assert!(request.tools.iter().any(|spec| spec.name == "scale"));
                call(
                    &mut events,
                    "codemode",
                    json!({"script": r#"
                    const values = JSON.parse(callTool("read_file", {path: "numbers.json"}));
                    const doubled = values.map(n => callTool("scale", {n}));
                    return {doubled, sum: doubled.reduce((a, b) => a + b, 0)};
                "#}),
                    step,
                )
            }
            2 => {
                let (failed, reply) = last_tool();
                assert!(!failed, "{reply}");
                assert_eq!(
                    reply["data"]["result"],
                    json!({"doubled": [4, 10], "sum": 14})
                );
                for (index, tool) in ["read_file", "scale", "scale"].iter().enumerate() {
                    let child = &reply["data"]["calls"][index];
                    assert_eq!(child["tool"], *tool);
                    assert_eq!(child["status"], "ok");
                    assert_eq!(child["call_id"], format!("call-1:internal:{index}"));
                    assert!(child["error"].is_null());
                }
                assert_eq!(reply["data"]["calls"][1]["version"], "1");
                DoneReason::Stop
            }
            3 => {
                assert!(!request.tools.iter().any(|spec| spec.name == "scale"));
                call(
                    &mut events,
                    "codemode",
                    json!({"script": r#"
                    for (const name of ["scale", "shell", "write_file", "edit_file", "create_tool", "codemode"]) {
                        try { callTool(name, {}); } catch (_) {}
                    }
                    return callTool("read_file", {path: "../outside.json"});
                "#}),
                    step,
                )
            }
            4 => {
                let (failed, reply) = last_tool();
                assert!(failed, "{reply}");
                let children = reply["data"]["calls"].as_array().unwrap();
                assert_eq!(children.len(), 7);
                for (child, tool) in children.iter().zip([
                    "scale",
                    "shell",
                    "write_file",
                    "edit_file",
                    "create_tool",
                    "codemode",
                ]) {
                    assert_eq!(child["tool"], tool);
                    assert_eq!(child["status"], "skipped");
                    assert_eq!(child["error"]["stage"], "resolution");
                }
                assert_eq!(children[6]["status"], "error");
                assert!(children[6]["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("超出 read_file 允许目录"));
                DoneReason::Stop
            }
            _ => panic!("中间步骤不应触发额外模型请求：{step}"),
        };
        events.push(ModelEvent::Done {
            reason,
            usage: None,
            replay: vec![],
        });
        Ok(Box::pin(stream::iter(events)))
    }
}

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let base = ScratchFile::new().0.with_extension("codemode");
        fs::create_dir_all(base.join("root")).unwrap();
        let workspace = Self(base);
        fs::write(workspace.0.join("outside.json"), "outside").unwrap();
        fs::write(workspace.0.join("root").join("numbers.json"), "[2, 5]").unwrap();
        workspace
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let root = self.0.join("root");
        let _ = fs::remove_file(root.join("numbers.json"));
        let _ = fs::remove_file(self.0.join("outside.json"));
        let _ = fs::remove_dir(root);
        let _ = fs::remove_dir(&self.0);
    }
}

#[tokio::test]
async fn reads_computes_and_aggregates_in_one_tool_call() {
    let workspace = Workspace::new();
    let requests = Rc::new(Cell::new(0));
    let tools = host_tools(Some(&workspace.0.join("root")), None).unwrap();
    let (mut agent, catalog) =
        interactive_agent(Box::new(Compose(requests.clone())), None, tools, true).unwrap();

    assert_eq!(
        agent.run("创建计算工具并汇总文件").await,
        fasthi_loop::RunOutcome::Completed
    );
    assert_eq!(requests.get(), 3); // Create, compose, then consume the result.
    assert!(catalog.unload("scale"));
    assert_eq!(
        agent.run("验证脚本调用范围").await,
        fasthi_loop::RunOutcome::Completed
    );
    assert_eq!(requests.get(), 5);
}
#[tokio::test]
async fn ordinary_and_nested_calls_share_validation_hooks_runner_and_observation() {
    use fasthi_loop::contracts::{ToolExecutionEnd, ToolFact};
    use fasthi_loop::{InProcessRunner, LoopSink, Tool, ToolCtx, ToolHook, ToolOutput, ToolRunner};
    use std::sync::{Arc, Mutex};

    struct Reader;
    impl Tool for Reader {
        fn name(&self) -> &str {
            "read_file"
        }
        fn version(&self) -> Option<String> {
            Some("reader-1".into())
        }
        fn validate_arguments(&self, arguments: &str, _: &ToolCtx) -> Result<(), String> {
            let args: Value = serde_json::from_str(arguments).map_err(|error| error.to_string())?;
            args["path"]
                .as_str()
                .map(|_| ())
                .ok_or_else(|| "path 必须是字符串".into())
        }
        fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
            assert!(ctx.call_id().starts_with("call-"));
            let args: Value = serde_json::from_str(arguments).unwrap();
            match args["path"].as_str().unwrap() {
                "missing" => Err("文件不存在".into()),
                "unknown" => panic!("模拟执行中断"),
                _ => Ok(ToolOutput::ok("完成")),
            }
        }
    }

    struct Runner(Arc<Mutex<Vec<String>>>);
    impl ToolRunner for Runner {
        fn execute(&self, tool: &dyn Tool, call: &ToolCall, ctx: &ToolCtx) -> ToolOutput {
            self.execute_report(tool, call, ctx).0
        }
        fn execute_report(
            &self,
            tool: &dyn Tool,
            call: &ToolCall,
            ctx: &ToolCtx,
        ) -> (ToolOutput, bool) {
            assert_eq!(call.id, ctx.call_id());
            self.0.lock().unwrap().push(call.id.clone());
            InProcessRunner.execute_report(tool, call, ctx)
        }
    }

    type Log = Rc<RefCell<Vec<(String, String)>>>;
    struct Hook(Log);
    impl ToolHook for Hook {
        fn before(&mut self, call: &ToolCall) -> Result<(), ToolOutput> {
            self.0.borrow_mut().push((call.id.clone(), "before".into()));
            Ok(())
        }
        fn after(&mut self, call: &ToolCall, mut output: ToolOutput) -> ToolOutput {
            self.0.borrow_mut().push((call.id.clone(), "after".into()));
            if call.name == "read_file" && output.is_error {
                // A hook cannot turn a confirmed failure into apparent success.
                output.is_error = false;
            }
            output
        }
    }
    struct Observe(Log);
    impl LoopSink for Observe {
        fn on_tool_execution_started(
            &mut self,
            _: u64,
            _: u64,
            id: &str,
            _: &str,
            _: Option<&str>,
        ) {
            self.0.borrow_mut().push((id.into(), "started".into()));
        }
        fn on_tool_execution_ended(&mut self, _: u64, _: u64, id: &str, end: &ToolExecutionEnd) {
            let status = if end.outcome_unknown {
                "unknown"
            } else if end.is_error {
                "error"
            } else {
                "ok"
            };
            self.0.borrow_mut().push((id.into(), status.into()));
        }
        fn on_tool_prepare_failed(&mut self, _: u64, _: u64, id: &str, _: &str, reason: &str) {
            self.0.borrow_mut().push((id.into(), reason.into()));
        }
        fn on_tool_fact(&mut self, _: u64, _: u64, parent: &str, fact: &ToolFact) {
            if fact.kind.starts_with("tool.execution.") {
                assert_eq!(parent, "call-4");
                let status = if fact.kind == "tool.execution.skipped" {
                    fact.error.as_deref().unwrap()
                } else {
                    if fact.status == "error" {
                        assert_eq!(fact.error.as_deref(), Some("文件不存在"));
                    }
                    &fact.status
                };
                self.0
                    .borrow_mut()
                    .push((fact.data["call_id"].as_str().unwrap().into(), status.into()));
            }
        }
    }

    struct Both(Cell<usize>);
    impl Model for Both {
        fn stream<'a>(
            &'a self,
            request: &'a ModelRequest,
            _: &'a CancelToken,
        ) -> Result<ModelStream<'a>, ModelError> {
            let step = self.0.get();
            self.0.set(step + 1);
            let mut events = vec![ModelEvent::Start];
            let reason = if step == 0 {
                for (i, path) in [json!(7), json!("missing"), json!("ok"), json!("unknown")]
                    .into_iter()
                    .enumerate()
                {
                    events.push(ModelEvent::ToolCallEnd {
                        index: i as u32,
                        call: ToolCall {
                            id: format!("call-{i}"),
                            name: "read_file".into(),
                            arguments: json!({"path":path}).to_string(),
                            thought_signature: None,
                        },
                    });
                }
                DoneReason::ToolUse
            } else if step == 1 {
                call(
                    &mut events,
                    "codemode",
                    json!({"script": r#"
                    for (const path of [7,'missing','ok','unknown']) {
                        try { callTool('read_file', {path}); } catch (_) {}
                    }
                    return 'script completed';
                "#}),
                    4,
                )
            } else {
                assert_eq!(step, 2);
                let results: Vec<_> = request
                    .messages
                    .iter()
                    .filter_map(|message| {
                        if let Msg::Tool {
                            content, is_error, ..
                        } = message
                        {
                            Some((*is_error, content))
                        } else {
                            None
                        }
                    })
                    .collect();
                assert_eq!(results.len(), 5);
                assert!(!results[2].0);
                let success: Value = serde_json::from_str(results[2].1).unwrap();
                assert_eq!(success["status"], "ok");
                assert_eq!(success["data"], "完成");
                assert!(success["error"].is_null());
                assert!(results[4].0);
                let aggregate: Value = serde_json::from_str(results[4].1).unwrap();
                assert_eq!(aggregate["data"]["result"], "script completed");
                let nested = aggregate["data"]["calls"].as_array().unwrap();
                assert_eq!(nested.len(), 4);
                for (index, child) in nested.iter().enumerate() {
                    assert_eq!(child["version"], "reader-1");
                    assert_eq!(child["parent_call_id"], "call-4");
                    if index != 2 {
                        assert!(results[index].0);
                        let ordinary: Value = serde_json::from_str(results[index].1).unwrap();
                        for field in ["tool", "version", "status", "error"] {
                            assert_eq!(ordinary[field], child[field], "{field} for call {index}");
                        }
                    } else {
                        assert_eq!(child["status"], "ok");
                    }
                }
                assert_eq!(nested[0]["error"]["stage"], "validation");
                assert_eq!(nested[0]["error"]["parameters"], json!(["path"]));
                assert_eq!(nested[1]["error"]["stage"], "execution");
                assert_eq!(nested[3]["error"]["outcome_unknown"], true);
                DoneReason::Stop
            };
            events.push(ModelEvent::Done {
                reason,
                usage: None,
                replay: vec![],
            });
            Ok(Box::pin(stream::iter(events)))
        }
    }

    let (agent, _) = interactive_agent(
        Box::new(Both(Cell::new(0))),
        None,
        vec![Arc::new(Reader)],
        true,
    )
    .unwrap();
    let hooks = Log::default();
    let observed = Log::default();
    let runs = Arc::new(Mutex::new(Vec::new()));
    let mut agent = agent
        .tool_hook(Box::new(Hook(hooks.clone())))
        .tool_runner(Box::new(Runner(runs.clone())))
        .loop_sink(Box::new(Observe(observed.clone())))
        .tool_execution(fasthi_loop::ToolExecutionMode::Parallel);
    assert_eq!(
        agent.run("验证工具执行").await,
        fasthi_loop::RunOutcome::Completed
    );
    for prefix in ["call-", "call-4:internal:"] {
        for (i, status) in ["invalid_arguments", "error", "ok", "unknown"]
            .into_iter()
            .enumerate()
        {
            let id = format!("{prefix}{i}");
            let matching = |log: &Log| {
                log.borrow()
                    .iter()
                    .filter(|(seen, _)| *seen == id)
                    .map(|(_, event)| event.clone())
                    .collect::<Vec<_>>()
            };
            let run_count = runs
                .lock()
                .unwrap()
                .iter()
                .filter(|seen| **seen == id)
                .count();
            if i == 0 {
                assert_eq!(run_count, 0);
                assert!(matching(&hooks).is_empty());
                assert_eq!(matching(&observed), [status]);
            } else {
                assert_eq!(run_count, 1);
                assert_eq!(matching(&hooks), ["before", "after"]);
                assert_eq!(matching(&observed), ["started", status]);
            }
        }
    }
}
