use std::cell::Cell;
use std::rc::Rc;

use fasthi_loop::{
    CancelToken, DoneReason, Model, ModelError, ModelEvent, ModelRequest, ModelStream, Msg,
    ToolCall,
};
use futures_util::stream;
use serde_json::{json, Value};

use super::{chat, interactive_agent};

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
                            if call_id == &previous && content == expected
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
    let mut agent = interactive_agent(Box::new(Script(requests.clone())));
    let input = format!("{}\n/exit\n不应提交\n", INPUTS.join("\n"));
    let mut output = Vec::new();

    chat::run_chat(&mut agent, input.as_bytes(), &mut output)
        .await
        .unwrap();

    assert_eq!(requests.get(), 10);
    assert_eq!(
        String::from_utf8(output).unwrap().matches("助手> ").count(),
        4
    );
}
