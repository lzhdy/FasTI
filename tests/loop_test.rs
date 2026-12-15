//! 用脚本模型 + 假工具走查 loop。这些测试既是验证，也是最小使用示例。

use std::cell::RefCell;
use std::rc::Rc;

use fasthi_loop::*;

/// 按预设顺序返回结果的假模型，并记录每次收到的请求。
#[derive(Clone)]
struct ScriptedModel {
    steps: Rc<RefCell<Vec<Result<AssistantReply, ModelError>>>>,
    seen: Rc<RefCell<Vec<ModelRequest>>>,
}

impl ScriptedModel {
    fn new(steps: Vec<Result<AssistantReply, ModelError>>) -> Self {
        Self {
            steps: Rc::new(RefCell::new(steps)),
            seen: Rc::new(RefCell::new(Vec::new())),
        }
    }

    fn calls(&self) -> usize {
        self.seen.borrow().len()
    }
}

impl Model for ScriptedModel {
    fn complete(&self, request: &ModelRequest) -> Result<AssistantReply, ModelError> {
        self.seen.borrow_mut().push(request.clone());
        let mut steps = self.steps.borrow_mut();
        steps.remove(0)
    }
}

struct AlwaysFail;

impl Model for AlwaysFail {
    fn complete(&self, _request: &ModelRequest) -> Result<AssistantReply, ModelError> {
        Err(ModelError::new(ErrorCode::RateLimit, "429"))
    }
}

/// 假工具：参数里出现 missing 就返回错误，否则返回行数 3。
struct CountLines;

impl Tool for CountLines {
    fn name(&self) -> &str {
        "count_lines"
    }

    fn run(&self, arguments: &str) -> Result<ToolOutput, String> {
        if arguments.contains("missing") {
            Err("No such file: missing.txt".to_string())
        } else {
            Ok(ToolOutput::ok("3"))
        }
    }
}

fn call_reply(id: &str, name: &str, args: &str) -> AssistantReply {
    AssistantReply {
        text: None,
        calls: vec![ToolCall {
            id: id.to_string(),
            name: name.to_string(),
            arguments: args.to_string(),
        }],
        stop: Stop::ToolCalls,
    }
}

fn final_reply(text: &str) -> AssistantReply {
    AssistantReply {
        text: Some(text.to_string()),
        calls: vec![],
        stop: Stop::Completed,
    }
}

fn events(agent: &Agent) -> Vec<Event> {
    agent
        .ledger
        .records()
        .iter()
        .map(|r| r.event.clone())
        .collect()
}

#[test]
fn tool_call_runs_and_result_goes_back_with_id() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", r#"{"path":"a.txt"}"#)),
        Ok(final_reply("a.txt 有 3 行")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .sleeper(Box::new(NoSleep));

    let outcome = agent.run("看下 a.txt 多少行");
    assert_eq!(outcome, RunOutcome::Completed);

    let evs = events(&agent);
    assert!(matches!(evs[0], Event::User(_)));
    assert!(matches!(
        evs[1],
        Event::Assistant {
            stop: Stop::ToolCalls,
            ..
        }
    ));
    assert!(matches!(evs[2], Event::ToolStarted { ref call_id } if call_id == "c1"));
    assert!(matches!(
        evs[3],
        Event::ToolResult {
            ref call_id,
            is_error: false,
            ref content,
        } if call_id == "c1" && content == "3"
    ));

    // 第二次请求里，最后一条必须是带同一 id 的工具结果。
    let seen = model.seen.borrow();
    assert_eq!(seen.len(), 2);
    match seen[1].messages.last() {
        Some(Msg::Tool {
            call_id,
            is_error,
            content,
        }) => {
            assert_eq!(call_id, "c1");
            assert!(!is_error);
            assert_eq!(content, "3");
        }
        other => panic!("期望末尾是工具结果，实际 {other:?}"),
    }
}

#[test]
fn tool_error_is_fed_back_as_error_result_not_crash() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", r#"{"path":"missing.txt"}"#)),
        Ok(final_reply("文件不存在，我换个文件")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("看 missing.txt"), RunOutcome::Completed);

    let last_tool = events(&agent)
        .into_iter()
        .rev()
        .find_map(|e| match e {
            Event::ToolResult {
                call_id,
                is_error,
                content,
            } => Some((call_id, is_error, content)),
            _ => None,
        })
        .unwrap();
    assert_eq!(last_tool.0, "c1");
    assert!(last_tool.1);
    assert!(last_tool.2.contains("No such file"));
}

#[test]
fn retryable_error_retries_without_duplicating_user_message() {
    let model = ScriptedModel::new(vec![
        Err(ModelError::new(ErrorCode::RateLimit, "429")),
        Err(ModelError::new(ErrorCode::Server, "503")),
        Ok(final_reply("恢复了")),
    ]);
    let cfg = RetryConfig {
        max_retries: 5,
        ..RetryConfig::default()
    };
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .retry_config(cfg);

    assert_eq!(agent.run("你好"), RunOutcome::Completed);
    assert_eq!(model.calls(), 3);

    let evs = events(&agent);
    assert_eq!(
        evs.iter()
            .filter(|e| matches!(e, Event::RetryScheduled { .. }))
            .count(),
        2
    );
    // 重试在同一轮内重跑，用户消息只入账一次。
    assert_eq!(
        evs.iter()
            .filter(|e| matches!(e, Event::User(_)))
            .count(),
        1
    );
}

#[test]
fn retry_gives_up_at_limit_and_records_failure() {
    let cfg = RetryConfig {
        max_retries: 1,
        ..RetryConfig::default()
    };
    let mut agent = Agent::new(Box::new(AlwaysFail))
        .sleeper(Box::new(NoSleep))
        .retry_config(cfg);

    match agent.run("你好") {
        RunOutcome::Failed { code, .. } => assert_eq!(code, ErrorCode::RateLimit),
        other => panic!("期望失败退出，实际 {other:?}"),
    }

    let evs = events(&agent);
    assert_eq!(
        evs.iter()
            .filter(|e| matches!(e, Event::RetryScheduled { .. }))
            .count(),
        1
    );
    assert!(evs
        .iter()
        .any(|e| matches!(e, Event::TurnFailed { .. })));
}

#[test]
fn recovery_closes_dangling_calls_and_is_idempotent() {
    let mut agent = Agent::new(Box::new(AlwaysFail));
    agent.ledger.append(Event::Assistant {
        text: None,
        calls: vec![
            ToolCall {
                id: "not-started".into(),
                name: "count_lines".into(),
                arguments: "{}".into(),
            },
            ToolCall {
                id: "started-unknown".into(),
                name: "count_lines".into(),
                arguments: "{}".into(),
            },
        ],
        stop: Stop::ToolCalls,
    });
    agent.ledger.append(Event::ToolStarted {
        call_id: "started-unknown".into(),
    });

    agent.recover_open_calls();

    let results: Vec<(String, String)> = events(&agent)
        .into_iter()
        .filter_map(|e| match e {
            Event::ToolResult {
                call_id, content, ..
            } => Some((call_id, content)),
            _ => None,
        })
        .collect();

    assert_eq!(results.len(), 2);
    assert_eq!(results[0].0, "not-started");
    assert!(results[0].1.contains("TOOL_NOT_STARTED"));
    assert_eq!(results[1].0, "started-unknown");
    assert!(results[1].1.contains("TOOL_OUTCOME_UNKNOWN"));

    // 再恢复一次不得重复补结果。
    agent.recover_open_calls();
    let count = events(&agent)
        .iter()
        .filter(|e| matches!(e, Event::ToolResult { .. }))
        .count();
    assert_eq!(count, 2);
}
