//! 用脚本模型 + 假工具走查 loop。这些测试既是验证，也是最小使用示例。

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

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

fn count_interrupted(agent: &Agent) -> usize {
    events(agent)
        .iter()
        .filter(|e| {
            matches!(
                e,
                Event::TurnEnded {
                    reason: TurnEnd::Interrupted,
                    ..
                }
            )
        })
        .count()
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
    // 开轮、开步在前，认领的用户消息在第一步内入账（对齐 DSH 顺序）。
    assert!(matches!(evs[0], Event::TurnStarted { turn: 1 }));
    assert!(matches!(evs[1], Event::StepStarted { turn: 1, step: 1 }));
    assert!(matches!(evs[2], Event::User(_)));
    assert!(matches!(
        evs[3],
        Event::Assistant {
            stop: Stop::ToolCalls,
            ..
        }
    ));
    assert!(matches!(evs[4], Event::ToolStarted { ref call_id } if call_id == "c1"));
    assert!(matches!(
        evs[5],
        Event::ToolResult {
            ref call_id,
            is_error: false,
            ref content,
        } if call_id == "c1" && content == "3"
    ));
    assert!(matches!(evs[6], Event::StepEnded { turn: 1, step: 1 }));
    assert!(matches!(
        evs.last(),
        Some(Event::TurnEnded {
            reason: TurnEnd::Completed,
            ..
        })
    ));
    // 该轮模型开口两次（工具步 + 收尾步），故有两对步边界。
    assert_eq!(
        evs.iter()
            .filter(|e| matches!(e, Event::StepStarted { .. }))
            .count(),
        2
    );
    assert_eq!(
        evs.iter()
            .filter(|e| matches!(e, Event::StepEnded { .. }))
            .count(),
        2
    );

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
        evs.iter().filter(|e| matches!(e, Event::User(_))).count(),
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
    assert!(evs.iter().any(|e| matches!(
        e,
        Event::TurnEnded {
            reason: TurnEnd::Failed { .. },
            ..
        }
    )));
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

#[test]
fn recovery_closes_open_turn_as_interrupted_and_is_idempotent() {
    let mut agent = Agent::new(Box::new(AlwaysFail));
    agent.ledger.append(Event::TurnStarted { turn: 1 });

    agent.recover_open_calls();
    assert_eq!(count_interrupted(&agent), 1);

    // 已闭合的轮再恢复一次，不得重复补结束事件。
    agent.recover_open_calls();
    assert_eq!(count_interrupted(&agent), 1);
}

/// 第一次退避等待就触发取消的假等待口。
struct CancelOnWait;

impl Sleeper for CancelOnWait {
    fn sleep(&self, _duration: Duration, cancel: &CancelToken) -> bool {
        cancel.cancel();
        false
    }
}

#[test]
fn cancellation_interrupts_retry_wait_without_another_call() {
    // 只准备一个可重试错误：若取消没拦住第二次调用，脚本模型会因取空而 panic。
    let model = ScriptedModel::new(vec![Err(ModelError::new(ErrorCode::RateLimit, "429"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(CancelOnWait))
        .retry_config(RetryConfig {
            max_retries: 5,
            ..RetryConfig::default()
        });
    let token = agent.cancellation();

    match agent.run("你好") {
        RunOutcome::Aborted { .. } => {}
        other => panic!("期望中止退出，实际 {other:?}"),
    }

    assert!(token.is_cancelled());
    assert_eq!(model.calls(), 1);
    assert_eq!(
        events(&agent)
            .iter()
            .filter(|e| matches!(e, Event::User(_)))
            .count(),
        1
    );
    // 取消不是失败：轮次以 Aborted 结束，而不是 Failed。
    let evs = events(&agent);
    assert!(evs.iter().any(|e| matches!(
        e,
        Event::TurnEnded {
            reason: TurnEnd::Aborted { .. },
            ..
        }
    )));
    assert!(!evs.iter().any(|e| matches!(
        e,
        Event::TurnEnded {
            reason: TurnEnd::Failed { .. },
            ..
        }
    )));
}

#[test]
fn aborted_partial_is_projected_as_assistant_text() {
    let model = ScriptedModel::new(vec![Ok(AssistantReply {
        text: Some("说到一半".to_string()),
        calls: vec![],
        stop: Stop::Aborted,
    })]);
    let mut agent = Agent::new(Box::new(model)).sleeper(Box::new(NoSleep));

    assert!(matches!(agent.run("继续"), RunOutcome::Aborted { .. }));

    let projected = agent.ledger.project();
    assert!(projected.iter().any(|m| matches!(
        m,
        Msg::Assistant {
            text: Some(text),
            calls,
        } if text == "说到一半" && calls.is_empty()
    )));
}

#[test]
fn aborted_undispatched_calls_are_not_closed_by_recovery() {
    // 流出中断时可能带着残缺调用：它们从未派发，恢复时也不应补结果，
    // 否则投影会出现“有工具结果、没有工具请求”的孤立消息。
    let mut partial = call_reply("c1", "count_lines", "{残缺参数");
    partial.stop = Stop::Aborted;
    let model = ScriptedModel::new(vec![Ok(partial)]);
    let mut agent = Agent::new(Box::new(model)).sleeper(Box::new(NoSleep));

    assert!(matches!(agent.run("继续"), RunOutcome::Aborted { .. }));
    agent.recover_open_calls();

    assert!(!events(&agent)
        .iter()
        .any(|e| matches!(e, Event::ToolResult { .. })));
    assert!(!agent
        .ledger
        .project()
        .iter()
        .any(|m| matches!(m, Msg::Tool { .. })));
}

/// 记录压缩判定次数的假压缩器。
#[derive(Clone)]
struct CountCompaction(Rc<Cell<usize>>);

impl Compactor for CountCompaction {
    fn maybe_compact(&self, _ledger: &Ledger) -> Option<(u64, String)> {
        self.0.set(self.0.get() + 1);
        None
    }
}

#[test]
fn compactor_is_checked_before_each_model_request() {
    let checks = Rc::new(Cell::new(0));
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", "{}")),
        Ok(final_reply("done")),
    ]);
    let mut agent = Agent::new(Box::new(model))
        .tool(Box::new(CountLines))
        .compactor(Box::new(CountCompaction(checks.clone())))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("看下"), RunOutcome::Completed);
    // 两次模型请求（工具前、工具结果后）前各判定一次，而不是每轮仅一次。
    assert_eq!(checks.get(), 2);
}

/// 第一次执行就触发取消的工具。
struct CancelOnRun {
    cancel: CancelToken,
}

impl CancelOnRun {
    fn new(cancel: CancelToken) -> Self {
        Self { cancel }
    }
}

impl Tool for CancelOnRun {
    fn name(&self) -> &str {
        "cancel_on_run"
    }

    fn run(&self, _arguments: &str) -> Result<ToolOutput, String> {
        self.cancel.cancel();
        Ok(ToolOutput::ok("ran"))
    }
}

#[test]
fn cancellation_mid_tool_batch_closes_remaining_calls_without_running_them() {
    // 一条助手消息带两个调用；取消后不得再请求模型，所以只准备一个回复。
    let model = ScriptedModel::new(vec![Ok(AssistantReply {
        text: None,
        calls: vec![
            ToolCall {
                id: "c1".into(),
                name: "cancel_on_run".into(),
                arguments: "{}".into(),
            },
            ToolCall {
                id: "c2".into(),
                name: "cancel_on_run".into(),
                arguments: "{}".into(),
            },
        ],
        stop: Stop::ToolCalls,
    })]);
    let mut agent = Agent::new(Box::new(model.clone())).sleeper(Box::new(NoSleep));
    let token = agent.cancellation();
    agent = agent.tool(Box::new(CancelOnRun::new(token)));

    assert!(matches!(agent.run("执行两个"), RunOutcome::Aborted { .. }));
    assert_eq!(model.calls(), 1);

    let evs = events(&agent);
    let results: Vec<(String, bool, String)> = evs
        .iter()
        .filter_map(|e| match e {
            Event::ToolResult {
                call_id,
                is_error,
                content,
            } => Some((call_id.clone(), *is_error, content.clone())),
            _ => None,
        })
        .collect();

    assert_eq!(results.len(), 2);
    assert_eq!(results[0].0, "c1");
    assert!(!results[0].1);
    assert_eq!(results[1].0, "c2");
    assert!(results[1].1);
    assert!(results[1].2.contains("取消"));

    // c2 未启动：不得留下 ToolStarted（否则崩溃恢复会误判为“结果未知”）。
    let started: Vec<String> = evs
        .iter()
        .filter_map(|e| match e {
            Event::ToolStarted { call_id } => Some(call_id.clone()),
            _ => None,
        })
        .collect();
    assert!(started.contains(&"c1".to_string()));
    assert!(!started.contains(&"c2".to_string()));
}

/// before 钩子一律拦截：工具不得真正启动。
struct BlockHook;

impl ToolHook for BlockHook {
    fn before(&mut self, call: &ToolCall) -> Result<(), ToolOutput> {
        Err(ToolOutput::error(format!("禁止调用 {}", call.name)))
    }
}

#[test]
fn before_hook_blocks_tool_without_started_event() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", "{}")),
        Ok(final_reply("好吧，不调了")),
    ]);
    let mut agent = Agent::new(Box::new(model))
        .tool(Box::new(CountLines))
        .tool_hook(Box::new(BlockHook))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("看下"), RunOutcome::Completed);

    let evs = events(&agent);
    assert!(!evs.iter().any(|e| matches!(e, Event::ToolStarted { .. })));
    let blocked = evs.iter().any(|e| match e {
        Event::ToolResult {
            call_id,
            is_error,
            content,
        } => call_id == "c1" && *is_error && content.contains("禁止调用"),
        _ => false,
    });
    assert!(blocked, "拦截结果应带 call id 作为错误结果回灌");
}

/// 工具要求终止本轮。
struct TerminateTool;

impl Tool for TerminateTool {
    fn name(&self) -> &str {
        "finish"
    }

    fn run(&self, _arguments: &str) -> Result<ToolOutput, String> {
        Ok(ToolOutput::ok("收尾").terminate())
    }
}

#[test]
fn all_terminate_tools_end_turn_without_another_model_call() {
    // 只准备一个工具回复：若 terminate 没生效，loop 会再次请求模型并因脚本为空而 panic。
    let model = ScriptedModel::new(vec![Ok(call_reply("c1", "finish", "{}"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(TerminateTool))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("做完就停"), RunOutcome::Completed);
    assert_eq!(model.calls(), 1);
}

/// 工具附加上下文进入下一步请求。
struct ContextTool;

impl Tool for ContextTool {
    fn name(&self) -> &str {
        "note"
    }

    fn run(&self, _arguments: &str) -> Result<ToolOutput, String> {
        Ok(ToolOutput::ok("已记录").with_context("附加上下文：文件编码是 GBK"))
    }
}

#[test]
fn tool_additional_context_is_injected_into_next_step() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "note", "{}")),
        Ok(final_reply("知道编码了")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(ContextTool))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("记一下"), RunOutcome::Completed);

    let seen = model.seen.borrow();
    assert_eq!(seen.len(), 2);
    let injected = seen[1]
        .messages
        .iter()
        .any(|m| matches!(m, Msg::User(text) if text.contains("文件编码是 GBK")));
    assert!(injected, "工具附加上下文应作为下一步用户消息进入请求");
}

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_journal(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("fasthi_{tag}_{}_{nanos}.jsonl", std::process::id()))
}

#[test]
fn journal_writes_versioned_lines_and_replays_on_reopen() {
    let path = temp_journal("replay");

    {
        let model = ScriptedModel::new(vec![
            Ok(call_reply("c1", "count_lines", "{}")),
            Ok(final_reply("一共有 3 行")),
        ]);
        let mut agent = Agent::new(Box::new(model))
            .tool(Box::new(CountLines))
            .sleeper(Box::new(NoSleep))
            .journal(&path, "run-1")
            .unwrap();
        assert_eq!(agent.run("看下 a.txt"), RunOutcome::Completed);
    }

    let raw = std::fs::read_to_string(&path).unwrap();
    let line_count = raw.lines().count();
    assert!(
        line_count >= 10,
        "一轮工具调用应落一整组事件，实际 {line_count} 行"
    );
    assert!(raw.contains("\"v\":1"), "每行应带格式版本");
    assert!(raw.contains("\"run\":\"run-1\""), "每行应带来源运行标识");

    // 重开同一文件：事件全部读回、序号连续，并能以新的 run 继续追加。
    let model = ScriptedModel::new(vec![Ok(final_reply("好的"))]);
    let mut agent = Agent::new(Box::new(model))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "run-2")
        .unwrap();

    let count = agent.ledger.records().len();
    assert_eq!(count, line_count);
    assert_eq!(agent.ledger.records().last().unwrap().seq, count as u64 - 1);

    assert_eq!(agent.run("再问一句"), RunOutcome::Completed);
    let raw2 = std::fs::read_to_string(&path).unwrap();
    assert!(
        raw2.contains("\"run\":\"run-2\""),
        "新事件应标记为第二次运行"
    );

    let _ = std::fs::remove_file(&path);
}

#[test]
fn reopen_journal_runs_cold_recovery_once_and_persists() {
    let path = temp_journal("recover");

    // 模拟崩溃：工具已开始但没有结果，轮次也没有结束事件。
    {
        let mut agent = Agent::new(Box::new(ScriptedModel::new(vec![])))
            .journal(&path, "crashed")
            .unwrap();
        agent.ledger.append(Event::TurnStarted { turn: 1 });
        agent.ledger.append(Event::StepStarted { turn: 1, step: 1 });
        agent.ledger.append(Event::Assistant {
            text: None,
            calls: vec![ToolCall {
                id: "c9".to_string(),
                name: "count_lines".to_string(),
                arguments: "{}".to_string(),
            }],
            stop: Stop::ToolCalls,
        });
        agent.ledger.append(Event::ToolStarted {
            call_id: "c9".to_string(),
        });
    }

    // 重开并跑新任务：run 开头自动冷恢复，闭合旧工具与旧轮，再处理新输入。
    let model = ScriptedModel::new(vec![Ok(final_reply("恢复后作答"))]);
    let mut agent = Agent::new(Box::new(model))
        .tool(Box::new(CountLines))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "recovery")
        .unwrap();
    assert_eq!(agent.run("新任务"), RunOutcome::Completed);

    let c9_results = agent
        .ledger
        .records()
        .iter()
        .filter(|r| matches!(&r.event, Event::ToolResult { call_id, .. } if call_id == "c9"))
        .count();
    assert_eq!(c9_results, 1, "未闭合工具应补恰好一次结果");

    let interrupted = agent
        .ledger
        .records()
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                Event::TurnEnded {
                    turn: 1,
                    reason: TurnEnd::Interrupted,
                    ..
                }
            )
        })
        .count();
    assert_eq!(interrupted, 1, "打开的旧轮应补一次 Interrupted");

    // 再次重开并手动恢复：已闭合的不重复补。
    let mut again = Agent::new(Box::new(ScriptedModel::new(vec![])))
        .journal(&path, "again")
        .unwrap();
    again.recover_open_calls();
    let c9_after = again
        .ledger
        .records()
        .iter()
        .filter(|r| matches!(&r.event, Event::ToolResult { call_id, .. } if call_id == "c9"))
        .count();
    assert_eq!(c9_after, 1, "恢复必须幂等");

    let _ = std::fs::remove_file(&path);
}

/// 按顺序返回裁决；用完后默认停止，避免测试桩无限注入。
struct ScriptedDecider {
    decisions: RefCell<Vec<Decision>>,
}

impl ScriptedDecider {
    fn new(decisions: Vec<Decision>) -> Self {
        Self {
            decisions: RefCell::new(decisions),
        }
    }
}

impl Decider for ScriptedDecider {
    fn decide(&self, _last: &AssistantReply) -> Decision {
        let mut decisions = self.decisions.borrow_mut();
        if decisions.is_empty() {
            Decision::stop()
        } else {
            decisions.remove(0)
        }
    }
}

#[test]
fn bare_continue_is_honored_only_once_even_if_decider_keeps_asking() {
    let model = ScriptedModel::new(vec![
        Ok(final_reply("第一次说完")),
        Ok(final_reply("第二次说完")),
        // 若发起第三次请求，脚本为空会直接 panic，测试失败。
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .decider(Box::new(ScriptedDecider::new(vec![
            Decision::continue_once(),
            Decision::continue_once(),
        ])))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("继续试试"), RunOutcome::Completed);
    assert_eq!(model.calls(), 2, "无消息裸续步每轮最多兑现一次");
}

#[test]
fn decider_injected_message_enters_next_request() {
    let model = ScriptedModel::new(vec![
        Ok(final_reply("初步回答")),
        Ok(final_reply("补充后回答")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .decider(Box::new(ScriptedDecider::new(vec![Decision::inject(
            vec!["再确认一下文件编码".to_string()],
        )])))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("看下文件"), RunOutcome::Completed);

    let seen = model.seen.borrow();
    assert_eq!(seen.len(), 2);
    let injected = seen[1]
        .messages
        .iter()
        .any(|m| matches!(m, Msg::User(text) if text.contains("文件编码")));
    assert!(injected, "判官注入的内容应作为下一步用户消息进入请求");
}

#[test]
fn system_prompt_is_passed_with_every_request() {
    let model = ScriptedModel::new(vec![Ok(final_reply("好的"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .system("你是测试助手")
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("你好"), RunOutcome::Completed);
    assert_eq!(
        model.seen.borrow()[0].system.as_deref(),
        Some("你是测试助手")
    );
}

/// 步前准入一律拒绝。
struct DenyAdmission;

impl Admission for DenyAdmission {
    fn check(&mut self, inputs: &[String]) -> Result<(), String> {
        Err(format!("拒绝 {} 条输入", inputs.len()))
    }
}

/// 准入钩子里以指定来源触发取消，但放行准入。
struct CancelInAdmission {
    token: CancelToken,
    source: CancelSource,
}

impl Admission for CancelInAdmission {
    fn check(&mut self, _inputs: &[String]) -> Result<(), String> {
        self.token.cancel_by(self.source);
        Ok(())
    }
}

#[test]
fn admission_block_returns_turn_without_model_call() {
    let model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .admission(Box::new(DenyAdmission))
        .sleeper(Box::new(NoSleep));

    let outcome = agent.run("敏感操作");
    assert!(matches!(outcome, RunOutcome::Blocked { .. }));

    // 已认领但未入账的 turn 退回队列，不丢消息。
    assert_eq!(agent.inbox.pop_turn().as_deref(), Some("敏感操作"));
    assert_eq!(model.calls(), 0);

    let evs = events(&agent);
    assert!(!evs.iter().any(|e| matches!(e, Event::User(_))));
    assert!(
        !evs.iter().any(|e| matches!(e, Event::StepStarted { .. })),
        "准入拒绝不应开步"
    );
    assert!(evs.iter().any(|e| matches!(
        e,
        Event::TurnEnded {
            reason: TurnEnd::Blocked { .. },
            ..
        }
    )));
}

#[test]
fn cancel_before_claim_records_source_and_keeps_message() {
    let model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let token = CancelToken::default();
    token.cancel_by(CancelSource::Parent);

    let mut agent = Agent::new(Box::new(model.clone()))
        .cancel_token(token)
        .sleeper(Box::new(NoSleep));

    let outcome = agent.run("留在队列");
    assert_eq!(
        outcome,
        RunOutcome::Aborted {
            source: CancelSource::Parent,
            partial: String::new(),
        }
    );
    assert_eq!(agent.inbox.pop_turn().as_deref(), Some("留在队列"));
    assert_eq!(model.calls(), 0);
}

#[test]
fn cancel_after_claim_before_ledger_returns_turn_and_closes_aborted() {
    let model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let token = CancelToken::default();
    let mut agent = Agent::new(Box::new(model.clone()))
        .admission(Box::new(CancelInAdmission {
            token: token.clone(),
            source: CancelSource::Hook,
        }))
        .cancel_token(token)
        .sleeper(Box::new(NoSleep));

    let outcome = agent.run("入账前取消");
    assert_eq!(
        outcome,
        RunOutcome::Aborted {
            source: CancelSource::Hook,
            partial: String::new(),
        }
    );
    assert_eq!(agent.inbox.pop_turn().as_deref(), Some("入账前取消"));
    assert_eq!(model.calls(), 0);

    let evs = events(&agent);
    assert!(!evs.iter().any(|e| matches!(e, Event::User(_))));
    assert!(
        !evs.iter().any(|e| matches!(e, Event::StepStarted { .. })),
        "入账前取消不应开步"
    );
    assert!(evs.iter().any(|e| matches!(
        e,
        Event::TurnEnded {
            reason: TurnEnd::Aborted {
                source: CancelSource::Hook
            },
            ..
        }
    )));
}

#[test]
fn runtime_context_is_recorded_once_before_first_user() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", r#"{"path":"a.txt"}"#)),
        Ok(final_reply("3 行")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .runtime_context("工作目录：/tmp")
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("看下 a.txt"), RunOutcome::Completed);

    let evs = events(&agent);
    let ctx_count = evs
        .iter()
        .filter(|e| matches!(e, Event::RuntimeContext { .. }))
        .count();
    assert_eq!(ctx_count, 1, "运行时上下文每个 turn 只入账一次");

    let ctx_idx = evs
        .iter()
        .position(|e| matches!(e, Event::RuntimeContext { .. }))
        .unwrap();
    let user_idx = evs
        .iter()
        .position(|e| matches!(e, Event::User(_)))
        .unwrap();
    assert!(ctx_idx < user_idx, "上下文先于首条用户消息入账");

    // 投影后第一次请求即带该上下文。
    let seen = model.seen.borrow();
    assert!(seen[0]
        .messages
        .iter()
        .any(|m| matches!(m, Msg::Context(text) if text == "工作目录：/tmp")));
}

/// 首次被要求反应式压缩时，把当前账本整体压成一条固定摘要，并计数。
struct OverflowCompactor {
    forced: Rc<Cell<u32>>,
}

impl Compactor for OverflowCompactor {
    fn maybe_compact(&self, _ledger: &Ledger) -> Option<(u64, String)> {
        None
    }

    fn compact_on_overflow(&self, ledger: &Ledger) -> Option<(u64, String)> {
        self.forced.set(self.forced.get() + 1);
        let up_to_seq = ledger.records().last().map(|r| r.seq).unwrap_or(0);
        Some((up_to_seq, "旧对话摘要".to_string()))
    }
}

#[test]
fn context_too_long_triggers_reactive_compaction_then_retry() {
    let model = ScriptedModel::new(vec![
        Err(ModelError::new(ErrorCode::ContextTooLong, "context length")),
        Ok(final_reply("压缩后回答")),
    ]);
    let forced = Rc::new(Cell::new(0u32));

    let mut agent = Agent::new(Box::new(model.clone()))
        .compactor(Box::new(OverflowCompactor {
            forced: forced.clone(),
        }))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("很长的任务"), RunOutcome::Completed);
    assert_eq!(model.calls(), 2, "超长后应压缩并重试一次");
    assert_eq!(forced.get(), 1);

    let evs = events(&agent);
    assert!(evs.iter().any(|e| matches!(e, Event::Compaction { .. })));
    // 原始用户消息仍保留在账本，压缩只影响投影。
    assert!(evs
        .iter()
        .any(|e| matches!(e, Event::User(t) if t == "很长的任务")));

    // 重试请求的投影已被摘要替代。
    let seen = model.seen.borrow();
    assert_eq!(seen[1].messages.len(), 1);
    assert!(matches!(
        &seen[1].messages[0],
        Msg::Summary(text) if text == "旧对话摘要"
    ));
}

#[test]
fn returned_steps_keep_original_order() {
    let mut inbox = Inbox::default();
    inbox.push_step("a");
    inbox.push_step("b");
    let steps = inbox.drain_steps();
    inbox.return_steps_front(steps);
    assert_eq!(inbox.drain_steps(), vec!["a", "b"]);
}
