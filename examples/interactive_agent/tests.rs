use std::cell::{Cell, RefCell};
use std::fs;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use fasthi_loop::{
    CancelToken, DoneReason, Model, ModelError, ModelEvent, ModelRequest, ModelStream, Msg,
    ToolCall,
};
use futures_util::stream;
use serde_json::{json, Value};

use super::{interactive_agent, run_interactive};
use fasthi_loop::tool_management::{JsonToolStore, ToolStore};

#[cfg(all(feature = "file-tools", feature = "shell-tool", any(unix, windows)))]
mod basic_tools;
#[cfg(all(feature = "codemode", feature = "file-tools"))]
mod codemode;

const INPUTS: [&str; 4] = [
    "创建倍增工具，试算 n=7",
    "用已有工具计算 n=8",
    "将工具更新为三倍，再试算 n=7",
    "用更新后的工具计算 n=8",
];

struct Script(Rc<Cell<usize>>);

impl Model for Script {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let step = self.0.get();
        self.0.set(step + 1);
        let turn = match step {
            0..=2 => 1,
            3..=4 => 2,
            5..=7 => 3,
            8..=9 => 4,
            _ => panic!("额外的模型请求 {step}"),
        };
        let inputs: Vec<_> = request
            .messages
            .iter()
            .filter_map(|msg| match msg {
                Msg::User(text) => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(inputs, INPUTS[..turn]);

        let scale = request.tools.iter().find(|tool| tool.name == "scale");
        match step {
            0 => assert!(scale.is_none()),
            1..=5 => assert_eq!(scale.unwrap().description, "乘以 2"),
            _ => assert_eq!(scale.unwrap().description, "乘以 3"),
        }

        let mut events = vec![ModelEvent::Start];
        let reason = match step {
            0 => call(&mut events, "create_tool", definition(2), step),
            1 | 3 | 6 | 8 => {
                let n = if step == 1 || step == 6 { 7 } else { 8 };
                call(&mut events, "scale", json!({"n": n}), step)
            }
            5 => call(&mut events, "update_tool", definition(3), step),
            2 | 4 | 7 | 9 => {
                let expected = match step {
                    2 => "14",
                    4 => "16",
                    7 => "21",
                    _ => "24",
                };
                let previous = format!("call-{}", step - 1);
                assert!(
                    request.messages.iter().any(|msg| matches!(
                        msg,
                        Msg::Tool { call_id, content, is_error: false }
                            if call_id == &previous && serde_json::from_str::<Value>(content).unwrap()["data"].to_string() == expected
                    )),
                    "缺少调用 {previous} 的实际工具结果 {expected}"
                );
                events.push(ModelEvent::TextStart { index: 0 });
                events.push(ModelEvent::TextEnd {
                    index: 0,
                    content: "计算完成".into(),
                });
                DoneReason::Stop
            }
            _ => unreachable!(),
        };
        events.push(ModelEvent::Done {
            reason,
            usage: None,
            replay: vec![],
        });
        Ok(Box::pin(stream::iter(events)))
    }
}

fn definition(factor: u32) -> Value {
    json!({
        "name": "scale",
        "description": format!("乘以 {factor}"),
        "input_schema": {"type": "object", "properties": {"n": {"type": "integer"}}, "required": ["n"]},
        "executor": "quickjs",
        "implementation": {"source": format!("({{n}}) => n * {factor}")}
    })
}

fn call(events: &mut Vec<ModelEvent>, name: &str, arguments: Value, step: usize) -> DoneReason {
    let call = ToolCall {
        id: format!("call-{step}"),
        name: name.into(),
        arguments: arguments.to_string(),
        thought_signature: None,
    };
    events.push(ModelEvent::ToolCallStart {
        index: 0,
        id: Some(call.id.clone()),
        name: Some(call.name.clone()),
    });
    events.push(ModelEvent::ToolCallEnd { index: 0, call });
    DoneReason::ToolUse
}

#[tokio::test]
async fn repl_keeps_created_and_updated_tools_across_turns() {
    let requests = Rc::new(Cell::new(0));
    let (mut agent, catalog) =
        interactive_agent(Box::new(Script(requests.clone())), None, Vec::new(), false).unwrap();
    let input = format!("{}\n/exit\n不应提交\n", INPUTS.join("\n"));
    let mut output = Vec::new();

    run_interactive(&mut agent, &catalog, input.as_bytes(), &mut output)
        .await
        .unwrap();

    assert_eq!(requests.get(), 10);
    assert_eq!(
        String::from_utf8(output).unwrap().matches("助手> ").count(),
        4
    );
}

struct PersistenceScript {
    restarted: bool,
    steps: Rc<Cell<usize>>,
}

impl Model for PersistenceScript {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let step = self.steps.get();
        self.steps.set(step + 1);
        let tools: Vec<_> = request
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect();
        let users: Vec<_> = request
            .messages
            .iter()
            .filter_map(|msg| match msg {
                Msg::User(text) => Some(text.as_str()),
                _ => None,
            })
            .collect();
        let mut events = vec![ModelEvent::Start];
        let reason = if self.restarted {
            assert_eq!(users, ["直接用已有工具计算 n=7"]);
            assert_eq!(tools, ["create_tool", "scale", "update_tool"]);
            match step {
                0 => call(&mut events, "scale", json!({"n": 7}), step),
                1 => {
                    assert!(request.messages.iter().any(|msg| matches!(
                        msg,
                        Msg::Tool { call_id, content, is_error: false }
                            if call_id == "call-0" && serde_json::from_str::<Value>(content).unwrap()["data"] == 14
                    )));
                    DoneReason::Stop
                }
                _ => panic!("重启后多发了模型请求 {step}"),
            }
        } else {
            match step {
                0 => {
                    assert_eq!(tools, ["create_tool", "update_tool"]);
                    call(&mut events, "create_tool", definition(2), step)
                }
                1 => {
                    assert!(tools.contains(&"scale"));
                    let mut scratch = definition(4);
                    scratch["name"] = json!("scratch");
                    call(&mut events, "create_tool", scratch, step)
                }
                2 => {
                    assert!(tools.contains(&"scratch"));
                    DoneReason::Stop
                }
                3 => call(&mut events, "update_tool", definition(3), step),
                4 => {
                    let scale = request
                        .tools
                        .iter()
                        .find(|tool| tool.name == "scale")
                        .unwrap();
                    assert_eq!(scale.description, "乘以 3");
                    DoneReason::Stop
                }
                _ => panic!("首次会话多发了模型请求 {step}"),
            }
        };
        if !self.restarted {
            if step <= 2 {
                assert_eq!(users, ["创建两个工具"]);
            } else {
                assert_eq!(users, ["创建两个工具", "仅在当前会话更新 scale"]);
            }
        }
        events.push(ModelEvent::Done {
            reason,
            usage: None,
            replay: vec![],
        });
        Ok(Box::pin(stream::iter(events)))
    }
}

struct ScratchFile(PathBuf);

impl ScratchFile {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Self(std::env::temp_dir().join(format!(
            "fasti-tools-test-{}-{timestamp}-{sequence}.json",
            std::process::id()
        )))
    }
}

impl Drop for ScratchFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[tokio::test]
async fn only_explicitly_pinned_definitions_restore_on_restart() {
    let path = ScratchFile::new();
    {
        let store = JsonToolStore(path.0.clone());
        let steps = Rc::new(Cell::new(0));
        let (mut agent, catalog) = interactive_agent(
            Box::new(PersistenceScript {
                restarted: false,
                steps: steps.clone(),
            }),
            Some(Box::new(store)),
            Vec::new(),
            false,
        )
        .unwrap();
        let input = "创建两个工具
/pin scale
/pin scale
仅在当前会话更新 scale
/exit
";
        let mut output = Vec::new();
        run_interactive(&mut agent, &catalog, input.as_bytes(), &mut output)
            .await
            .unwrap();
        assert_eq!(steps.get(), 5);
        let info = catalog.get("scale").unwrap();
        assert!(info.active);
        assert_eq!(info.version, Some(2));
        assert_eq!(
            serde_json::to_value(info.definition).unwrap(),
            definition(3)
        );
        assert_eq!(
            serde_json::to_value(info.pinned_definition).unwrap(),
            definition(2)
        );
        // The second /pin replaces the existing file. The later update doesn't save itself.
        assert_eq!(
            String::from_utf8(output)
                .unwrap()
                .matches("已固化工具 scale")
                .count(),
            2
        );
        let persisted: Value = serde_json::from_slice(&fs::read(&path.0).unwrap()).unwrap();
        assert_eq!(persisted, json!([definition(2)]));
    }

    let store = JsonToolStore(path.0.clone());
    let steps = Rc::new(Cell::new(0));
    let (mut agent, catalog) = interactive_agent(
        Box::new(PersistenceScript {
            restarted: true,
            steps: steps.clone(),
        }),
        Some(Box::new(store)),
        Vec::new(),
        false,
    )
    .unwrap();
    assert!(catalog.definition("scratch").is_none());
    let info = catalog.get("scale").unwrap();
    assert_eq!(info.version, Some(1));
    assert_eq!(info.definition, info.pinned_definition);
    run_interactive(
        &mut agent,
        &catalog,
        "直接用已有工具计算 n=7
/exit
"
        .as_bytes(),
        Vec::new(),
    )
    .await
    .unwrap();
    assert_eq!(steps.get(), 2);
}

type CatalogSnapshots = Rc<RefCell<Vec<Vec<String>>>>;

struct ObserveTools(CatalogSnapshots);

impl Model for ObserveTools {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        self.0
            .borrow_mut()
            .push(request.tools.iter().map(|tool| tool.name.clone()).collect());
        Ok(Box::pin(stream::iter([
            ModelEvent::Start,
            ModelEvent::Done {
                reason: DoneReason::Stop,
                usage: None,
                replay: vec![],
            },
        ])))
    }
}

#[tokio::test]
async fn unpin_and_unload_are_independent_across_restart() {
    let path = ScratchFile::new();
    let store = JsonToolStore(path.0.clone());
    let mut keep = definition(5);
    keep["name"] = json!("keep");
    let mut scratch = definition(4);
    scratch["name"] = json!("scratch");
    for definition in [&definition(2), &keep, &scratch] {
        store
            .save(&serde_json::from_value(definition.clone()).unwrap())
            .unwrap();
    }
    let requests = CatalogSnapshots::default();
    {
        let (mut agent, catalog) = interactive_agent(
            Box::new(ObserveTools(requests.clone())),
            Some(Box::new(store)),
            Vec::new(),
            false,
        )
        .unwrap();
        let mut output = Vec::new();
        run_interactive(
            &mut agent,
            &catalog,
            "检查初始工具\n/unpin scale\n检查取消固化后\n/unload scratch\n/unload create_tool\n检查卸载后\n/exit\n".as_bytes(),
            &mut output,
        )
        .await
        .unwrap();
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("已取消固化工具 scale"));
        assert!(output.contains("已从当前会话卸载工具 scratch"));
        assert!(output.contains("[命令错误] 找不到可卸载的会话工具 create_tool"));
        assert!(catalog.definition("scale").is_some());
        assert!(catalog.definition("scratch").is_none());
        assert!(catalog.get("scale").unwrap().pinned_definition.is_none());
        let inactive = catalog.get("scratch").unwrap();
        assert!(!inactive.active);
        assert_eq!(inactive.version, None);
        assert_eq!(
            serde_json::to_value(inactive.pinned_definition).unwrap(),
            scratch
        );
        assert!(catalog.unload("scale"));
        assert!(catalog.get("scale").is_none());
    }
    let persisted: Value = serde_json::from_slice(&fs::read(&path.0).unwrap()).unwrap();
    assert_eq!(persisted, json!([keep, scratch]));
    let reopened = JsonToolStore(path.0.clone());
    let (mut agent, catalog) = interactive_agent(
        Box::new(ObserveTools(requests.clone())),
        Some(Box::new(reopened)),
        Vec::new(),
        false,
    )
    .unwrap();
    run_interactive(
        &mut agent,
        &catalog,
        "检查重启后\n/exit\n".as_bytes(),
        Vec::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        requests.borrow().as_slice(),
        &[
            vec!["create_tool", "keep", "scale", "scratch", "update_tool"],
            vec!["create_tool", "keep", "scale", "scratch", "update_tool"],
            vec!["create_tool", "keep", "scale", "update_tool"],
            vec!["create_tool", "keep", "scratch", "update_tool"],
        ]
    );
}
