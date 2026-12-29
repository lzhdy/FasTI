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
                    reply,
                    json!({
                        "result": {"doubled": [4, 10], "sum": 14},
                        "calls": [
                            {"tool": "read_file", "status": "ok"},
                            {"tool": "scale", "status": "ok"},
                            {"tool": "scale", "status": "ok"}
                        ]
                    })
                );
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
                assert!(reply["error"]
                    .as_str()
                    .unwrap()
                    .contains("超出 read_file 允许目录"));
                assert_eq!(
                    reply["calls"],
                    json!([
                        {"tool": "scale", "status": "denied"},
                        {"tool": "shell", "status": "denied"},
                        {"tool": "write_file", "status": "denied"},
                        {"tool": "edit_file", "status": "denied"},
                        {"tool": "create_tool", "status": "denied"},
                        {"tool": "codemode", "status": "denied"},
                        {"tool": "read_file", "status": "error"}
                    ])
                );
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
