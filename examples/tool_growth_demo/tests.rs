use std::cell::Cell;

use fasthi_loop::{
    Agent, CancelToken, DoneReason, Model, ModelError, ModelEvent, ModelRequest, ModelStream, Msg,
    RunOutcome, ToolCall,
};
use futures_util::stream;
use serde_json::{json, Value};

use super::growth::{Executable, Executor, Executors, Growth};
use super::quickjs::QuickJs;

struct Script {
    step: Cell<usize>,
    executor: &'static str,
    revisions: [Value; 2],
}

fn tool_result(request: &ModelRequest, id: &str) -> String {
    request
        .messages
        .iter()
        .rev()
        .find_map(|msg| match msg {
            Msg::Tool {
                call_id,
                content,
                is_error,
            } if call_id == id => {
                assert!(!is_error, "工具 {id} 失败：{content}");
                Some(content.clone())
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("缺少工具结果 {id}"))
}

impl Model for Script {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        // A restart or new user turn would change the input history.
        assert_eq!(
            request
                .messages
                .iter()
                .filter(|msg| matches!(msg, Msg::User(_)))
                .count(),
            1
        );
        let step = self.step.get();
        self.step.set(step + 1);
        let sample = request
            .tools
            .iter()
            .find(|spec| spec.name == "sample_scale");
        let definition = |revision: usize| {
            json!({
                "name": "sample_scale",
                "description": if revision == 0 { "乘以 2" } else { "乘以 3" },
                "input_schema": {"type": "object", "properties": {"n": {"type": "integer"}}, "required": ["n"]},
                "executor": self.executor,
                "implementation": self.revisions[revision]
            })
        };
        let (name, arguments) = match step {
            0 => {
                assert_eq!(
                    request
                        .tools
                        .iter()
                        .map(|tool| tool.name.as_str())
                        .collect::<Vec<_>>(),
                    ["create_tool", "update_tool"]
                );
                ("create_tool", definition(0))
            }
            1 => {
                assert_eq!(sample.unwrap().description, "乘以 2");
                assert!(tool_result(request, "call-0").contains("已接受 sample_scale"));
                ("sample_scale", json!({"n": 7}))
            }
            2 => {
                assert_eq!(tool_result(request, "call-1"), "14");
                ("update_tool", definition(1))
            }
            3 => {
                assert_eq!(sample.unwrap().description, "乘以 3");
                assert_eq!(tool_result(request, "old-in-update-batch"), "14");
                assert!(tool_result(request, "call-2").contains("已接受 sample_scale"));
                ("sample_scale", json!({"n": 7}))
            }
            4 => {
                assert_eq!(tool_result(request, "call-3"), "21");
                return Ok(Box::pin(stream::iter([
                    ModelEvent::Start,
                    ModelEvent::TextStart { index: 0 },
                    ModelEvent::TextEnd {
                        index: 0,
                        content: "14 → 21".into(),
                    },
                    ModelEvent::Done {
                        reason: DoneReason::Stop,
                        usage: None,
                        replay: vec![],
                    },
                ])));
            }
            _ => panic!("多余的模型请求 {step}"),
        };
        let call = ToolCall {
            id: format!("call-{step}"),
            name: name.into(),
            arguments: arguments.to_string(),
            thought_signature: None,
        };
        let mut events = vec![ModelEvent::Start];
        add_call(&mut events, 0, call);
        if step == 2 {
            // The update is staged before the old tool is invoked in this same batch.
            add_call(
                &mut events,
                1,
                ToolCall {
                    id: "old-in-update-batch".into(),
                    name: "sample_scale".into(),
                    arguments: json!({"n": 7}).to_string(),
                    thought_signature: None,
                },
            );
        }
        events.push(ModelEvent::Done {
            reason: DoneReason::ToolUse,
            usage: None,
            replay: vec![],
        });
        Ok(Box::pin(stream::iter(events)))
    }
}

fn add_call(events: &mut Vec<ModelEvent>, index: u32, call: ToolCall) {
    events.push(ModelEvent::ToolCallStart {
        index,
        id: Some(call.id.clone()),
        name: Some(call.name.clone()),
    });
    events.push(ModelEvent::ToolCallEnd { index, call });
}

async fn run_script(
    executor: &'static str,
    implementation: impl Executor + 'static,
    revisions: [Value; 2],
) {
    let mut executors = Executors::default();
    executors.register(executor, implementation);
    let growth = Growth::new(executors);
    let mut agent = Agent::new(Box::new(Script {
        step: Cell::new(0),
        executor,
        revisions,
    }))
    .tools(growth.registry())
    .turn_hooks(Box::new(growth));

    assert_eq!(
        agent.run("用同一轮任务演示工具成长").await,
        RunOutcome::Completed
    );
    assert!(matches!(
        agent.session.messages().last(),
        Some(Msg::Assistant { text: Some(text), .. }) if text == "14 → 21"
    ));
    assert!(!Growth::new(Executors::default())
        .registry()
        .has("sample_scale"));
}

#[tokio::test]
async fn creates_calls_updates_and_calls_quickjs_in_one_turn() {
    run_script(
        "quickjs",
        QuickJs,
        [
            json!({"source": "({n}) => n * 2"}),
            json!({"source": "({n}) => n * 3"}),
        ],
    )
    .await;
}

// A deliberately tiny substitute. Its implementation payload does not contain source code.
struct TestExecutor;
struct Multiply(i64);

impl Executor for TestExecutor {
    fn assemble(&self, implementation: &Value) -> Result<Box<dyn Executable>, String> {
        let multiplier = implementation["factor"].as_i64().ok_or("缺少整数 factor")?;
        Ok(Box::new(Multiply(multiplier)))
    }
}

impl Executable for Multiply {
    fn run(&self, input: &Value) -> Result<Value, String> {
        let value = input["n"].as_i64().ok_or("缺少整数 n")?;
        Ok(json!(value.checked_mul(self.0).ok_or("乘积溢出")?))
    }
}

#[tokio::test]
async fn same_growth_logic_accepts_an_injected_executor() {
    run_script(
        "test",
        TestExecutor,
        [json!({"factor": 2}), json!({"factor": 3})],
    )
    .await;
}

#[test]
fn quickjs_has_no_host_bindings_and_enforces_budgets() {
    let run = |source: &str| {
        QuickJs
            .assemble(&json!({"source": source}))
            .and_then(|tool| tool.run(&json!({})))
    };
    assert_eq!(
        run("() => [typeof require, typeof process, typeof fetch, typeof std, typeof os]").unwrap(),
        json!([
            "undefined",
            "undefined",
            "undefined",
            "undefined",
            "undefined"
        ])
    );
    for (source, expected) in [
        ("() => { while (true) {} }", "200 ms"),
        ("() => new ArrayBuffer(64 * 1024 * 1024)", "8 MiB"),
        ("() => 'x'.repeat(5000)", "4 KiB"),
        ("async () => 42", "同步"),
        ("42", "函数表达式"),
    ] {
        let error = run(source).unwrap_err();
        assert!(error.contains(expected), "{error}");
    }
}
