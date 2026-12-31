use std::cell::Cell;

use fasthi_loop::{
    Agent, CancelToken, DoneReason, Model, ModelError, ModelEvent, ModelRequest, ModelStream, Msg,
    RunOutcome, ToolCall, ToolExecutionMode,
};
use futures_util::stream;
use serde_json::{json, Value};

use super::trace::{verify_live_growth, ExecutionTrace};
use fasthi_loop::tool_management::{Executable, Executor, Executors, Growth, QuickJs};

struct Script {
    step: Cell<usize>,
    executor: &'static str,
    revisions: [Value; 2],
}

fn tool_result(request: &ModelRequest, id: &str, expected_error: bool) -> Value {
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
                assert_eq!(*is_error, expected_error, "工具 {id}：{content}");
                Some(serde_json::from_str(content).unwrap())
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
                assert!(tool_result(request, "call-0", false)["data"]
                    .as_str()
                    .unwrap()
                    .contains("已接受 sample_scale"));
                ("sample_scale", json!({"n": 7}))
            }
            2 => {
                assert_eq!(tool_result(request, "call-1", false)["data"], json!(14));
                let failure = tool_result(request, "missing-n", true);
                assert_eq!(failure["status"], "skipped");
                assert_eq!(failure["error"]["stage"], "validation");
                assert_eq!(
                    failure["error"]["message"],
                    "工具 sample_scale 缺少必填参数：n"
                );
                assert_eq!(failure["error"]["parameters"], json!(["n"]));
                ("update_tool", definition(1))
            }
            3 => {
                assert_eq!(sample.unwrap().description, "乘以 3");
                assert_eq!(
                    tool_result(request, "old-in-update-batch", false)["data"],
                    json!(14)
                );
                assert!(tool_result(request, "call-2", false)["data"]
                    .as_str()
                    .unwrap()
                    .contains("已接受 sample_scale"));
                ("sample_scale", json!({"n": 7}))
            }
            4 => {
                assert_eq!(tool_result(request, "call-3", false)["data"], json!(21));
                assert_eq!(
                    tool_result(request, "returns-null", false)["data"],
                    json!(null)
                );
                return Ok(model_text("示例执行结束。"));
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
        let extra = match step {
            1 => Some(("missing-n", json!({}))),
            // The update is staged before the old tool is invoked in this same batch.
            2 => Some(("old-in-update-batch", json!({"n": 7}))),
            3 => Some(("returns-null", json!({"n": 0}))),
            _ => None,
        };
        if let Some((id, arguments)) = extra {
            add_call(
                &mut events,
                1,
                ToolCall {
                    id: id.into(),
                    name: "sample_scale".into(),
                    arguments: arguments.to_string(),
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

fn model_text(text: &str) -> ModelStream<'static> {
    Box::pin(stream::iter([
        ModelEvent::Start,
        ModelEvent::TextStart { index: 0 },
        ModelEvent::TextEnd {
            index: 0,
            content: text.into(),
        },
        ModelEvent::Done {
            reason: DoneReason::Stop,
            usage: None,
            replay: vec![],
        },
    ]))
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
    let trace = ExecutionTrace::default();
    let mut agent = Agent::new(Box::new(Script {
        step: Cell::new(0),
        executor,
        revisions,
    }))
    .tools(growth.registry())
    .turn_hooks(Box::new(growth))
    .tool_execution(ToolExecutionMode::Sequential)
    .tool_hook(Box::new(trace.clone()));

    assert_eq!(
        agent.run("用同一轮任务演示工具成长").await,
        RunOutcome::Completed
    );
    let executions = trace.executions();
    let observed: Vec<_> = executions
        .iter()
        .map(|(call, result)| (call.id.as_str(), call.name.as_str(), result.is_error))
        .collect();
    assert_eq!(
        observed,
        [
            ("call-0", "create_tool", false),
            ("call-1", "sample_scale", false),
            ("call-2", "update_tool", false),
            ("old-in-update-batch", "sample_scale", false),
            ("call-3", "sample_scale", false),
            ("returns-null", "sample_scale", false),
        ]
    );
    for (index, input, output) in [
        (1, json!({"n": 7}), "14"),
        (3, json!({"n": 7}), "14"),
        (4, json!({"n": 7}), "21"),
        (5, json!({"n": 0}), "null"),
    ] {
        let (call, result) = &executions[index];
        assert_eq!(
            serde_json::from_str::<Value>(&call.arguments).unwrap(),
            input
        );
        assert_eq!(result.content, output);
    }
    let mut live_executions: Vec<_> = executions
        .into_iter()
        .filter(|(call, _)| matches!(call.id.as_str(), "call-0" | "call-1" | "call-2" | "call-3"))
        .collect();
    verify_live_growth(&live_executions).unwrap();
    live_executions[1].0.arguments = r#"{"n":8}"#.into();
    assert!(verify_live_growth(&live_executions).is_err());
    live_executions[1].0.arguments = r#"{"n":7}"#.into();
    live_executions[1].1.content = "21".into();
    assert!(verify_live_growth(&live_executions).is_err());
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
            json!({"source": "({n}) => n === 0 ? null : n * 2"}),
            json!({"source": "({n}) => n === 0 ? null : n * 3"}),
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
        if value == 0 {
            return Ok(Value::Null);
        }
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

#[tokio::test]
async fn completed_model_text_without_tool_execution_fails_acceptance() {
    struct TextOnly;

    impl Model for TextOnly {
        fn stream<'a>(
            &'a self,
            _request: &'a ModelRequest,
            _cancel: &'a CancelToken,
        ) -> Result<ModelStream<'a>, ModelError> {
            Ok(model_text("我得到了 14 和 21。"))
        }
    }

    let growth = Growth::new(Executors::default());
    let trace = ExecutionTrace::default();
    let mut agent = Agent::new(Box::new(TextOnly))
        .tools(growth.registry())
        .turn_hooks(Box::new(growth))
        .tool_hook(Box::new(trace.clone()));
    assert_eq!(agent.run("请执行成长示例").await, RunOutcome::Completed);
    assert!(verify_live_growth(&trace.executions()).is_err());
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
        (
            "() => new ArrayBuffer(64 * 1024 * 1024)",
            "InternalError: out of memory",
        ),
        (
            "function recurse() { return 1 + recurse(); }",
            "RangeError: Maximum call stack size exceeded",
        ),
        ("() => 'x'.repeat(5000)", "4 KiB"),
        ("async () => 42", "同步"),
        ("42", "函数表达式"),
    ] {
        let error = run(source).unwrap_err();
        assert!(error.contains(expected), "{error}");
    }
}
