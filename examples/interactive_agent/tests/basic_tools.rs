use super::*;
use crate::host_tools;

const BUILT_INS: [&str; 6] = [
    "create_tool",
    "edit_file",
    "read_file",
    "shell",
    "update_tool",
    "write_file",
];

struct ScriptWithHostTools(Rc<Cell<usize>>);

impl Model for ScriptWithHostTools {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let step = self.0.get();
        self.0.set(step + 1);
        let names: Vec<_> = request
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect();
        if step == 8 || step == 9 {
            assert_eq!(
                names,
                [
                    "create_tool",
                    "edit_file",
                    "read_file",
                    "scale",
                    "shell",
                    "update_tool",
                    "write_file"
                ]
            );
        } else {
            assert_eq!(names, BUILT_INS);
        }
        if step == 0 {
            let system = request.system.as_deref().unwrap();
            assert!(system.contains("宿主已授权") && system.contains("错误诊断"));
            assert!(!system.contains("合成 JSON"));
            assert!(BUILT_INS.iter().all(|name| !system.contains(name)));
            let spec = |name| request.tools.iter().find(|tool| tool.name == name).unwrap();
            let read = &spec("read_file").description;
            for detail in ["UTF-8", "1 MiB", "从 1 开始", "提示不属于文件内容"] {
                assert!(read.contains(detail), "{read}");
            }
            let shell = &spec("shell").description;
            let backend = if cfg!(windows) {
                "PowerShell"
            } else {
                "/bin/sh"
            };
            for detail in [backend, "30", ".workspace", "工作目录不是沙箱"] {
                assert!(shell.contains(detail), "{shell}");
            }
            let schema: Value = serde_json::from_str(&spec("create_tool").json_schema).unwrap();
            assert_eq!(schema["properties"]["executor"]["enum"], json!(["quickjs"]));
            let help = schema["properties"]["implementation"]["description"]
                .as_str()
                .unwrap();
            assert!(help.contains("({n}) => n * 2") && help.contains("JSON 参数对象"));
            assert!(spec("update_tool").description.contains("完整定义"));
        }

        let last = request.messages.last();
        let result_json = || {
            let Some(Msg::Tool {
                is_error: false,
                content,
                ..
            }) = last
            else {
                panic!("预期工具成功返回 JSON，实际为 {last:?}");
            };
            serde_json::from_str::<Value>(content).unwrap()
        };
        let mut events = vec![ModelEvent::Start];
        let reason = match step {
            0 => call(
                &mut events,
                "write_file",
                json!({"path":"data.txt","content":"alpha\r\nrepeat repeat\r\n"}),
                step,
            ),
            1 => {
                assert_eq!(result_json(), json!({"path":"data.txt","status":"written"}));
                call(
                    &mut events,
                    "edit_file",
                    json!({"path":"data.txt","old_text":"repeat","new_text":"x"}),
                    step,
                )
            }
            2 => {
                assert!(
                    matches!(last, Some(Msg::Tool { is_error:true,content,.. }) if content.contains("匹配多处"))
                );
                call(
                    &mut events,
                    "edit_file",
                    json!({"path":"data.txt","old_text":"alpha","new_text":"beta"}),
                    step,
                )
            }
            3 => {
                assert_eq!(result_json(), json!({"path":"data.txt","replacements":1}));
                call(&mut events, "read_file", json!({"path":"data.txt"}), step)
            }
            4 => {
                assert!(
                    matches!(last, Some(Msg::Tool {is_error:false,content,..}) if content == "beta\r\nrepeat repeat\r\n")
                );
                #[cfg(windows)]
                let command = "Set-Content -NoNewline -LiteralPath marker.txt -Value 'done'; [Console]::Out.Write('ready')";
                #[cfg(unix)]
                let command = "printf done > marker.txt; printf ready";
                call(&mut events, "shell", json!({"command":command}), step)
            }
            5 => {
                let result = result_json();
                assert_eq!(result["exit_code"], 0);
                assert_eq!(result["stdout"], "ready");
                let mut collision = definition(2);
                collision["name"] = json!("read_file");
                call(&mut events, "create_tool", collision, step)
            }
            6 => {
                assert!(
                    matches!(last, Some(Msg::Tool {is_error:true,content,..}) if content.contains("由宿主提供"))
                );
                let mut collision = definition(2);
                collision["name"] = json!("write_file");
                call(&mut events, "update_tool", collision, step)
            }
            7 => {
                assert!(
                    matches!(last, Some(Msg::Tool {is_error:true,content,..}) if content.contains("由宿主提供"))
                );
                call(&mut events, "create_tool", definition(2), step)
            }
            8 => call(&mut events, "scale", json!({"n":7}), step),
            9 => {
                assert!(
                    matches!(last, Some(Msg::Tool {is_error:false,content,..}) if content == "14")
                );
                DoneReason::Stop
            }
            10 => call(
                &mut events,
                "write_file",
                json!({"path":"data.txt","content":"short"}),
                step,
            ),
            11 => DoneReason::Stop,
            _ => panic!("额外的模型请求 {step}"),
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
        let path = ScratchFile::new().0.with_extension("workspace");
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        for file in ["data.txt", "marker.txt"] {
            let _ = fs::remove_file(self.0.join(file));
        }
        let _ = fs::remove_dir(&self.0);
    }
}

#[tokio::test]
async fn basic_tools_work_in_a_temporary_directory_and_survive_growth() {
    let workspace = Workspace::new();
    let directory = &workspace.0;
    let requests = Rc::new(Cell::new(0));
    let (mut agent, catalog) = interactive_agent(
        Box::new(ScriptWithHostTools(requests.clone())),
        None,
        host_tools(Some(directory), Some(directory)).unwrap(),
        false,
    )
    .unwrap();
    let input = "运行基础和成长工具\n/unload read_file\n/unload scale\n检查卸载后的工具\n/exit\n";
    let mut output = Vec::new();
    run_interactive(&mut agent, &catalog, input.as_bytes(), &mut output)
        .await
        .unwrap();
    assert_eq!(requests.get(), 12);
    let output = String::from_utf8(output).unwrap();
    assert!(output.contains("[命令错误] 找不到可卸载的会话工具 read_file"));
    assert!(output.contains("已从当前会话卸载工具 scale"));
    assert_eq!(
        fs::read_to_string(directory.join("marker.txt")).unwrap(),
        "done"
    );
    assert_eq!(
        fs::read_to_string(directory.join("data.txt")).unwrap(),
        "short"
    );

    let path = ScratchFile::new();
    let store = JsonToolStore(path.0.clone());
    let mut collision = definition(2);
    collision["name"] = json!("read_file");
    store
        .save(&serde_json::from_value(collision).unwrap())
        .unwrap();
    let error = interactive_agent(
        Box::new(ScriptWithHostTools(requests)),
        Some(Box::new(store)),
        host_tools(Some(directory), None).unwrap(),
        false,
    )
    .err()
    .expect("固化工具不能覆盖宿主工具");
    assert!(error.contains("与宿主工具同名"));
}
