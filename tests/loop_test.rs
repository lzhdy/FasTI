//! 用脚本模型 + 假工具走查 loop。这些测试既是验证，也是最小使用示例。

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use futures_util::stream::{self, StreamExt};

use fasthi_loop::*;

#[cfg(any(feature = "sqlite", feature = "jsonl"))]
#[path = "loop_test/persistence.rs"]
mod persistence;
#[path = "loop_test/request_budget.rs"]
mod request_budget;
#[path = "loop_test/session.rs"]
mod session;

trait LedgerAppendExt {
    fn append(&mut self, event: Event) -> u64;
}

impl LedgerAppendExt for Ledger {
    fn append(&mut self, event: Event) -> u64 {
        self.try_append(event).expect("测试账本写入必须成功")
    }
}

/// 测试辅助：把一条完整回复还原成一次性事件流（start/增量/end/done）。
fn reply_events(reply: AssistantReply, usage: Option<Usage>) -> Vec<ModelEvent> {
    let mut events = vec![ModelEvent::Start];
    let mut index = 0u32;
    if let Some(text) = reply.text.filter(|t| !t.is_empty()) {
        events.push(ModelEvent::TextStart { index });
        events.push(ModelEvent::TextDelta {
            index,
            delta: text.clone(),
        });
        events.push(ModelEvent::TextEnd {
            index,
            content: text,
        });
        index += 1;
    }
    for call in reply.calls {
        events.push(ModelEvent::ToolCallStart {
            index,
            id: Some(call.id.clone()),
            name: Some(call.name.clone()),
        });
        events.push(ModelEvent::ToolCallDelta {
            index,
            arguments_delta: call.arguments.clone(),
        });
        events.push(ModelEvent::ToolCallEnd { index, call });
        index += 1;
    }
    // 中止在 pi 协议里是 error/aborted 终态，不是 done；前面的增量已进聚合器，
    // 消费侧据此保留半截内容。
    if reply.stop == Stop::Aborted {
        events.push(ModelEvent::Error {
            term: ErrorTerm::Aborted,
            error: ModelError::new(ErrorCode::Aborted, "脚本中止"),
        });
        return events;
    }

    let reason = match reply.stop {
        Stop::MaxTokens => DoneReason::Length,
        Stop::ToolCalls => DoneReason::ToolUse,
        _ => DoneReason::Stop,
    };
    events.push(ModelEvent::Done {
        reason,
        usage,
        replay: vec![],
    });
    events
}

/// 按预设顺序返回结果的假模型，并记录每次收到的请求。
#[derive(Clone)]
struct ScriptedModel {
    steps: Rc<RefCell<Vec<Result<AssistantReply, ModelError>>>>,
    usages: Rc<RefCell<Vec<Option<Usage>>>>,
    seen: Rc<RefCell<Vec<ModelRequest>>>,
}

impl ScriptedModel {
    fn new(steps: Vec<Result<AssistantReply, ModelError>>) -> Self {
        Self {
            steps: Rc::new(RefCell::new(steps)),
            usages: Rc::new(RefCell::new(Vec::new())),
            seen: Rc::new(RefCell::new(Vec::new())),
        }
    }

    fn with_usages(self, usages: Vec<Option<Usage>>) -> Self {
        *self.usages.borrow_mut() = usages;
        self
    }

    fn calls(&self) -> usize {
        self.seen.borrow().len()
    }
}

impl Model for ScriptedModel {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        self.seen.borrow_mut().push(request.clone());
        let next = self.steps.borrow_mut().remove(0);
        let usage = {
            let mut usages = self.usages.borrow_mut();
            if usages.is_empty() {
                None
            } else {
                usages.remove(0)
            }
        };
        match next {
            Ok(reply) => Ok(stream::iter(reply_events(reply, usage)).boxed_local()),
            Err(error) => Err(error),
        }
    }
}

struct AlwaysFail;

impl Model for AlwaysFail {
    fn stream<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        Err(ModelError::new(ErrorCode::RateLimit, "429"))
    }
}

/// 假工具：参数里出现 missing 就返回错误，否则返回行数 3。
struct CountLines;

impl Tool for CountLines {
    fn name(&self) -> &str {
        "count_lines"
    }

    fn run(&self, arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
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
            thought_signature: None,
        }],
        stop: Stop::ToolCalls,
        reasoning: vec![],
    }
}

fn final_reply(text: &str) -> AssistantReply {
    AssistantReply {
        text: Some(text.to_string()),
        calls: vec![],
        stop: Stop::Completed,
        reasoning: vec![],
    }
}

fn max_tokens_reply(text: &str) -> AssistantReply {
    AssistantReply {
        stop: Stop::MaxTokens,
        ..final_reply(text)
    }
}

fn output_usage(output_tokens: u64) -> Usage {
    Usage {
        input_tokens: 10,
        output_tokens,
        reasoning_tokens: None,
        cache_read_tokens: None,
        cache_write_tokens: None,
    }
}

fn events(agent: &Agent) -> Vec<Event> {
    agent
        .session
        .history()
        .records()
        .iter()
        .map(|r| r.event.clone())
        // 收件箱控制事件不投影为对话消息；既有断言只看对话 / 工具时序，
        // 提交生命周期由专门的 inbox_flow 接线测试核对。
        .filter(|e| !matches!(e, Event::Inbox(_) | Event::StepCheckpoint(_)))
        .collect()
}

/// 投影中仍在 turn 队列（Queued）的文本，按队列顺序；用于断言步前退回 / 认领前保留。
fn queued_turn_texts(agent: &Agent) -> Vec<String> {
    let flow = agent
        .session
        .history()
        .inbox_flow()
        .expect("收件箱投影重放");
    flow.turn
        .iter()
        .filter_map(|id| flow.submissions.get(id))
        .map(|sub| sub.draft.input.text.clone())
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

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn user_entry_and_submission_link_share_one_consecutive_batch() {
    let path = temp_journal("link-batch");
    let model = ScriptedModel::new(vec![Ok(final_reply("好的"))]);
    let mut agent = Agent::new(Box::new(model))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "link-batch")
        .unwrap();

    assert_eq!(agent.run("你好").await, RunOutcome::Completed);

    let records = agent.session.history().records();
    let user_at = records
        .iter()
        .position(|r| matches!(r.event, Event::User(_)))
        .expect("首步应写入 User 入账事件");
    let user_seq = records[user_at].seq;

    // User 与 EntryLinked 在同一持久批次中连续写入：序号相邻、关联指向该 User。
    let link = records.get(user_at + 1).expect("User 后应紧跟 EntryLinked");
    assert_eq!(link.seq, user_seq + 1);
    match &link.event {
        Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::EntryLinked { entry_seq, .. }) => {
            assert_eq!(*entry_seq, user_seq)
        }
        other => panic!("期望 User 后紧邻 EntryLinked，实际为 {other:?}"),
    }

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn run_with_persists_source_and_audience_and_replays_after_reopen() {
    let path = temp_journal("source-audience");
    let model = ScriptedModel::new(vec![Ok(final_reply("在的"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "src-1")
        .unwrap();

    assert_eq!(
        agent
            .run(Turn::new("查状态").source("cli").audience("room-1"))
            .await,
        RunOutcome::Completed
    );
    assert_eq!(model.calls(), 1, "带来源 / 定向不应改变正常执行次数");

    let flow = agent.session.history().inbox_flow().expect("收件箱投影");
    let sub = flow
        .submissions
        .values()
        .find(|s| s.draft.input.text == "查状态")
        .expect("应有该提交");
    assert_eq!(sub.draft.source.as_deref(), Some("cli"));
    assert_eq!(sub.draft.audience, Some("room-1".into()));
    drop(agent);

    // 重开 JSONL：来源 / 定向随 Submitted 事件重放保留。
    let reopened_ledger = Ledger::open(&path, "src-2").unwrap();
    let reopened = reopened_ledger.inbox_flow().expect("重放收件箱");
    let again = reopened.submissions.values().next().expect("一条提交");
    assert_eq!(again.draft.source.as_deref(), Some("cli"));
    assert_eq!(again.draft.audience, Some("room-1".into()));

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn repeated_request_id_reuses_submission_without_rerun_and_survives_reopen() {
    let path = temp_journal("idempotent");
    let model = ScriptedModel::new(vec![Ok(final_reply("好的"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "idem-1")
        .unwrap();

    assert_eq!(
        agent.run(Turn::new("你好").request_id("req-1")).await,
        RunOutcome::Completed
    );
    // 同键重试：即使携带不同文本，也复用首次提交，不再调模型 / 重复 User 入账。
    assert_eq!(
        agent
            .run(Turn::new("被忽略的重试文本").request_id("req-1"))
            .await,
        RunOutcome::Completed
    );
    assert_eq!(model.calls(), 1, "已结算的同 request_id 不得再次执行");

    let count_submitted = |agent: &Agent| {
        agent
            .session
            .history()
            .records()
            .iter()
            .filter(|r| match &r.event {
                Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Submitted { draft, .. }) => {
                    draft.request_id == "req-1"
                }
                _ => false,
            })
            .count()
    };
    assert_eq!(
        count_submitted(&agent),
        1,
        "同一 request_id 只落一条 Submitted"
    );
    let user_count = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|r| matches!(r.event, Event::User(_)))
        .count();
    assert_eq!(user_count, 1, "首次 User 不重复入账");
    let records_before_reopen = agent.session.history().records().len();
    drop(agent);

    // 重开后投影由账本重建，同键仍命中且幂等路径不追加任何账本事件。
    let no_model = ScriptedModel::new(vec![]);
    let mut reopened = Agent::new(Box::new(no_model))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "idem-2")
        .unwrap();
    assert_eq!(
        reopened.run(Turn::new("你好").request_id("req-1")).await,
        RunOutcome::Completed
    );
    assert_eq!(count_submitted(&reopened), 1);
    assert_eq!(
        reopened.session.history().records().len(),
        records_before_reopen,
        "幂等命中不应追加账本事件"
    );

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[test]
fn automatic_request_id_avoids_collision_with_earlier_explicit_key() {
    let path = temp_journal("auto-request-id");
    let mut agent = Agent::new(Box::new(ScriptedModel::new(vec![])))
        .journal(&path, "auto-rid-1")
        .unwrap();
    // 第一条占用第二条即将生成的内部键；第二条未显式给键，不能因此被误判为重试。
    let trapped = format!("local-{}", agent.session.history().next_seq() + 1);

    let first_id = agent
        .enqueue(Turn::new("第一条").request_id(trapped))
        .unwrap();
    drop(agent);

    // 重开后幂等表从账本恢复，自动键同样必须避开上一进程留下的显式键。
    let mut agent = Agent::new(Box::new(ScriptedModel::new(vec![])))
        .journal(&path, "auto-rid-2")
        .unwrap();
    let second_id = agent.enqueue(Turn::new("第二条")).unwrap();

    assert_eq!(second_id, first_id + 1, "新输入应分配新的提交序号");
    assert_eq!(
        queued_turn_texts(&agent),
        vec!["第一条".to_string(), "第二条".to_string()],
        "自动生成的 request_id 撞键时必须换一个未使用值，而不是吞掉新输入"
    );

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[test]
fn blank_request_ids_are_generated_and_nonblank_whitespace_is_preserved() {
    let path = temp_journal("blank-request-id");
    let mut agent = Agent::new(Box::new(ScriptedModel::new(vec![])))
        .journal(&path, "blank-rid-1")
        .unwrap();

    let empty = agent.enqueue(Turn::new("空键").request_id("")).unwrap();
    let empty_again = agent.enqueue(Turn::new("再次空键").request_id("")).unwrap();
    assert_ne!(empty, empty_again, "重复空键不得被当成同一个幂等请求");
    drop(agent);

    let mut agent = Agent::new(Box::new(ScriptedModel::new(vec![])))
        .journal(&path, "blank-rid-2")
        .unwrap();
    let whitespace = agent
        .enqueue(Turn::new("重启后空白键").request_id(" \t "))
        .unwrap();
    let newline = agent.enqueue(Turn::new("换行键").request_id("\n")).unwrap();
    let preserved = agent
        .enqueue(Turn::new("非空但带空格").request_id(" keep "))
        .unwrap();
    assert_ne!(whitespace, empty);
    assert_ne!(newline, whitespace);
    assert_ne!(preserved, newline);

    let flow = agent.session.history().inbox_flow().unwrap();
    assert_eq!(flow.submissions.len(), 5);
    assert!(flow.id_for_request("").is_none());
    assert!(flow.id_for_request(" \t ").is_none());
    assert!(flow.id_for_request("\n").is_none());
    assert_eq!(flow.id_for_request(" keep "), Some(preserved));
    assert!(flow
        .submissions
        .values()
        .all(|sub| { sub.request_id == " keep " || sub.request_id.starts_with("local-") }));

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[test]
fn nul_request_id_only_rejects_new_bindings_and_keeps_legacy_idempotency() {
    use fasthi_loop::store::NewSubmission;

    let path = temp_journal("nul-request-id");
    let legacy_id;
    {
        let mut ledger = Ledger::open(&path, "nul-rid-seed").unwrap();
        legacy_id = ledger.next_seq();
        let draft =
            NewSubmission::user_text_for_submission(legacy_id, "legacy\0request", "旧 NUL 键提交");
        ledger.append(Event::Inbox(
            fasthi_loop::inbox_flow::InboxEvent::Submitted {
                id: legacy_id,
                draft,
            },
        ));
    }

    let mut agent = Agent::new(Box::new(ScriptedModel::new(vec![])))
        .journal(&path, "nul-rid-reopen")
        .unwrap();
    let error = agent
        .enqueue(Turn::new("新 NUL 键").request_id("new\0request"))
        .expect_err("新绑定不得接受 NUL");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);

    let reused = agent
        .enqueue(Turn::new("旧键重试正文以首次为准").request_id("legacy\0request"))
        .expect("旧账本已有 NUL 键仍须支持幂等重试");
    assert_eq!(reused, legacy_id);
    assert_eq!(
        agent
            .session
            .history()
            .inbox_flow()
            .unwrap()
            .submissions
            .len(),
        1
    );

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn tool_call_runs_and_result_goes_back_with_id() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", r#"{"path":"a.txt"}"#)),
        Ok(final_reply("a.txt 有 3 行")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .sleeper(Box::new(NoSleep));

    let outcome = agent.run("看下 a.txt 多少行").await;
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
        } if call_id == "c1" && serde_json::from_str::<serde_json::Value>(content).unwrap()["data"] == "3"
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
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(content).unwrap()["data"],
                "3"
            );
        }
        other => panic!("期望末尾是工具结果，实际 {other:?}"),
    }
}

struct LargeOutputTool;

impl Tool for LargeOutputTool {
    fn name(&self) -> &str {
        "large_output"
    }

    fn run(&self, _arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        let lines = (0..2500)
            .map(|line| format!("line-{line:04}"))
            .collect::<Vec<_>>()
            .join("\n");
        let context = (0..2500)
            .map(|line| format!("context-{line:04}"))
            .collect::<Vec<_>>()
            .join("\n");
        Ok(ToolOutput::ok(lines).with_context(context))
    }
}

#[tokio::test]
async fn large_custom_tool_output_and_context_are_bounded_before_ledger_and_model() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c-large", "large_output", "{}")),
        Ok(final_reply("已读取摘要")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(LargeOutputTool))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("跑一个大输出工具").await, RunOutcome::Completed);

    let ledger_content = events(&agent)
        .into_iter()
        .rev()
        .find_map(|event| match event {
            Event::ToolResult { content, .. } => Some(content),
            _ => None,
        })
        .expect("应有工具结果");
    assert!(ledger_content.contains("line-0000"));
    assert!(ledger_content.contains("line-1999"));
    assert!(!ledger_content.contains("line-2000"));
    assert!(ledger_content.contains("工具输出已截断"));

    let seen = model.seen.borrow();
    let model_tool_content = seen[1]
        .messages
        .iter()
        .rev()
        .find_map(|message| match message {
            Msg::Tool { content, .. } => Some(content),
            _ => None,
        })
        .expect("第二次请求应包含工具结果");
    assert_eq!(
        model_tool_content, &ledger_content,
        "模型回灌与账本必须是同一份截断文本"
    );

    let ledger_context = events(&agent)
        .into_iter()
        .rev()
        .find_map(|event| match event {
            Event::User(text) if text.contains("context-") => Some(text),
            _ => None,
        })
        .expect("工具 context 应作为下一步用户输入入账");
    assert!(ledger_context.contains("context-0000"));
    assert!(ledger_context.contains("context-1999"));
    assert!(!ledger_context.contains("context-2000"));
    assert!(ledger_context.contains("工具输出已截断"));

    let model_context = seen[1].messages.iter().find_map(|message| match message {
        Msg::User(text) if text.contains("context-") => Some(text),
        _ => None,
    });
    assert_eq!(
        model_context,
        Some(&ledger_context),
        "下一步模型上下文必须与已落账的截断 context 一致"
    );
}

#[tokio::test]
async fn tool_error_is_fed_back_as_error_result_not_crash() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", r#"{"path":"missing.txt"}"#)),
        Ok(final_reply("文件不存在，我换个文件")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("看 missing.txt").await, RunOutcome::Completed);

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

#[tokio::test]
async fn retryable_error_retries_without_duplicating_user_message() {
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

    assert_eq!(agent.run("你好").await, RunOutcome::Completed);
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

#[tokio::test]
async fn retry_gives_up_at_limit_and_records_failure() {
    let cfg = RetryConfig {
        max_retries: 1,
        ..RetryConfig::default()
    };
    let mut agent = Agent::new(Box::new(AlwaysFail))
        .sleeper(Box::new(NoSleep))
        .retry_config(cfg);

    match agent.run("你好").await {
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

#[tokio::test]
async fn recovery_closes_dangling_calls_and_is_idempotent() {
    let mut ledger = Ledger::default();
    ledger.append(Event::Assistant {
        text: None,
        calls: vec![
            ToolCall {
                id: "not-started".into(),
                name: "count_lines".into(),
                arguments: "{}".into(),
                thought_signature: None,
            },
            ToolCall {
                id: "started-unknown".into(),
                name: "count_lines".into(),
                arguments: "{}".into(),
                thought_signature: None,
            },
        ],
        stop: Stop::ToolCalls,
        reasoning: vec![],
    });
    ledger.append(Event::ToolStarted {
        call_id: "started-unknown".into(),
    });

    let mut agent = Agent::new(Box::new(AlwaysFail));
    agent.session = session_state::SessionState::from_ledger(ledger);
    agent.recover_open_calls().unwrap();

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
    agent.recover_open_calls().unwrap();
    let count = events(&agent)
        .iter()
        .filter(|e| matches!(e, Event::ToolResult { .. }))
        .count();
    assert_eq!(count, 2);
}

#[tokio::test]
async fn recovery_does_not_let_answered_call_id_from_closed_step_hide_new_pending_call() {
    let mut ledger = Ledger::default();
    let call = || ToolCall {
        id: "shared-call-id".into(),
        name: "count_lines".into(),
        arguments: "{}".into(),
        thought_signature: None,
    };
    ledger.append(Event::TurnStarted { turn: 1 });

    // 第一轮和第二轮第一步都完整闭合，并复用同一个调用 ID。
    for turn in 1..=2 {
        if turn == 2 {
            ledger.append(Event::TurnStarted { turn: 2 });
        }
        ledger.append(Event::StepStarted { turn, step: 1 });
        ledger.append(Event::Assistant {
            text: None,
            calls: vec![call()],
            stop: Stop::ToolCalls,
            reasoning: Vec::new(),
        });
        ledger.append(Event::ToolStarted {
            call_id: "shared-call-id".into(),
        });
        ledger.append(Event::ToolResult {
            call_id: "shared-call-id".into(),
            is_error: false,
            content: "已有结果".into(),
        });
        ledger.append(Event::StepEnded { turn, step: 1 });
        if turn == 1 {
            ledger.append(Event::TurnEnded {
                turn: 1,
                reason: TurnEnd::Completed,
            });
        }
    }

    // 第二轮第二步崩溃在工具启动后；不能因为前两个 Step 已有同 ID 结果而跳过。
    ledger.append(Event::StepStarted { turn: 2, step: 2 });
    ledger.append(Event::Assistant {
        text: None,
        calls: vec![call()],
        stop: Stop::ToolCalls,
        reasoning: Vec::new(),
    });
    ledger.append(Event::ToolStarted {
        call_id: "shared-call-id".into(),
    });

    let mut agent = Agent::new(Box::new(AlwaysFail));
    agent.session = session_state::SessionState::from_ledger(ledger);
    agent.recover_open_calls().unwrap();
    let recovery_results: Vec<(String, String)> = events(&agent)
        .into_iter()
        .filter_map(|event| match event {
            Event::ToolResult {
                call_id, content, ..
            } if content.contains("TOOL_OUTCOME_UNKNOWN") => Some((call_id, content)),
            _ => None,
        })
        .collect();
    assert_eq!(recovery_results.len(), 1, "只应补当前未闭 step 的调用");
    assert_eq!(recovery_results[0].0, "shared-call-id");
    let unknown: serde_json::Value = serde_json::from_str(&recovery_results[0].1).unwrap();
    assert_eq!(unknown["tool"], "count_lines");
    assert_eq!(unknown["status"], "unknown");
    assert_eq!(unknown["error"]["outcome_unknown"], true);

    agent.recover_open_calls().unwrap();
    let repeated = events(&agent)
        .into_iter()
        .filter(|event| matches!(event, Event::ToolResult { content, .. } if content.contains("TOOL_OUTCOME_UNKNOWN")))
        .count();
    assert_eq!(repeated, 1, "重复恢复必须幂等");
}

#[tokio::test]
async fn recovery_closes_open_turn_as_interrupted_and_is_idempotent() {
    let mut ledger = Ledger::default();
    ledger.append(Event::TurnStarted { turn: 1 });

    let mut agent = Agent::new(Box::new(AlwaysFail));
    agent.session = session_state::SessionState::from_ledger(ledger);
    agent.recover_open_calls().unwrap();
    assert_eq!(count_interrupted(&agent), 1);

    // 已闭合的轮再恢复一次，不得重复补结束事件。
    agent.recover_open_calls().unwrap();
    assert_eq!(count_interrupted(&agent), 1);
}

/// 第一次退避等待就触发取消的假等待口。
struct CancelOnWait;

#[async_trait::async_trait(?Send)]
impl Sleeper for CancelOnWait {
    async fn sleep(&self, _duration: Duration, cancel: &CancelToken) -> bool {
        cancel.cancel();
        false
    }
}

#[tokio::test]
async fn cancellation_interrupts_retry_wait_without_another_call() {
    // 只准备一个可重试错误：若取消没拦住第二次调用，脚本模型会因取空而 panic。
    let model = ScriptedModel::new(vec![Err(ModelError::new(ErrorCode::RateLimit, "429"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(CancelOnWait))
        .retry_config(RetryConfig {
            max_retries: 5,
            ..RetryConfig::default()
        });
    let token = agent.cancellation();

    match agent.run("你好").await {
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

#[tokio::test]
async fn aborted_partial_is_projected_as_assistant_text() {
    let model = ScriptedModel::new(vec![Ok(AssistantReply {
        text: Some("说到一半".to_string()),
        calls: vec![],
        stop: Stop::Aborted,
        reasoning: vec![],
    })]);
    let mut agent = Agent::new(Box::new(model)).sleeper(Box::new(NoSleep));

    assert!(matches!(
        agent.run("继续").await,
        RunOutcome::Aborted { .. }
    ));

    let projected = agent.session.history().project();
    assert!(projected.iter().any(|m| matches!(
        m,
        Msg::Assistant {
            text: Some(text),
            calls,
            ..
        } if text == "说到一半" && calls.is_empty()
    )));
}

#[tokio::test]
async fn next_model_request_skips_aborted_assistant_but_ledger_projection_keeps_it() {
    let model = ScriptedModel::new(vec![
        Ok(AssistantReply {
            text: Some("中止的半截回复".to_string()),
            calls: vec![],
            stop: Stop::Aborted,
            reasoning: vec![],
        }),
        Ok(AssistantReply {
            text: Some("已恢复".to_string()),
            calls: vec![],
            stop: Stop::Completed,
            reasoning: vec![],
        }),
    ]);
    let seen = model.clone();
    let mut agent = Agent::new(Box::new(model)).sleeper(Box::new(NoSleep));

    assert!(matches!(
        agent.run("第一条").await,
        RunOutcome::Aborted { .. }
    ));
    assert!(matches!(agent.run("第二条").await, RunOutcome::Completed));

    let requests = seen.seen.borrow();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].messages.iter().any(|message| matches!(
        message,
        Msg::User(text) if text == "第二条"
    )));
    assert!(!requests[1].messages.iter().any(|message| matches!(
        message,
        Msg::Assistant {
            text: Some(text), ..
        } if text == "中止的半截回复"
    )));
    assert!(agent
        .session
        .history()
        .project()
        .iter()
        .any(|message| matches!(
            message,
            Msg::Assistant {
                text: Some(text), ..
            } if text == "中止的半截回复"
        )));
}

#[tokio::test]
async fn aborted_undispatched_calls_are_not_closed_by_recovery() {
    // 流出中断时可能带着残缺调用：它们从未派发，恢复时也不应补结果，
    // 否则投影会出现“有工具结果、没有工具请求”的孤立消息。
    let mut partial = call_reply("c1", "count_lines", "{残缺参数");
    partial.stop = Stop::Aborted;
    let model = ScriptedModel::new(vec![Ok(partial)]);
    let mut agent = Agent::new(Box::new(model)).sleeper(Box::new(NoSleep));

    assert!(matches!(
        agent.run("继续").await,
        RunOutcome::Aborted { .. }
    ));
    agent.recover_open_calls().unwrap();

    assert!(!events(&agent)
        .iter()
        .any(|e| matches!(e, Event::ToolResult { .. })));
    assert!(!agent
        .session
        .history()
        .project()
        .iter()
        .any(|m| matches!(m, Msg::Tool { .. })));
}

/// 记录压缩判定次数的假压缩器。
#[derive(Clone)]
struct CountCompaction(Rc<Cell<usize>>);

#[async_trait::async_trait(?Send)]
impl Compactor for CountCompaction {
    async fn maybe_compact(
        &self,
        _ledger: &Ledger,
        _fixed_context_tokens: u64,
        _cancel: &CancelToken,
    ) -> Option<(u64, String)> {
        self.0.set(self.0.get() + 1);
        None
    }
}

#[tokio::test]
async fn compactor_is_checked_before_each_model_request() {
    let checks = Rc::new(Cell::new(0));
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", "{}")),
        Ok(final_reply("done")),
    ]);
    let mut agent = Agent::new(Box::new(model))
        .tool(Box::new(CountLines))
        .compactor(Box::new(CountCompaction(checks.clone())))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("看下").await, RunOutcome::Completed);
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

    fn run(&self, _arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        self.cancel.cancel();
        Ok(ToolOutput::ok("ran"))
    }
}

#[tokio::test]
async fn cancellation_mid_tool_batch_closes_remaining_calls_without_running_them() {
    // 一条助手消息带两个调用；取消后不得再请求模型，所以只准备一个回复。
    let model = ScriptedModel::new(vec![Ok(AssistantReply {
        text: None,
        calls: vec![
            ToolCall {
                id: "c1".into(),
                name: "cancel_on_run".into(),
                arguments: "{}".into(),
                thought_signature: None,
            },
            ToolCall {
                id: "c2".into(),
                name: "cancel_on_run".into(),
                arguments: "{}".into(),
                thought_signature: None,
            },
        ],
        stop: Stop::ToolCalls,
        reasoning: vec![],
    })]);
    let mut agent = Agent::new(Box::new(model.clone())).sleeper(Box::new(NoSleep));
    let token = agent.cancellation();
    agent = agent.tool(Box::new(CancelOnRun::new(token)));

    assert!(matches!(
        agent.run("执行两个").await,
        RunOutcome::Aborted { .. }
    ));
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

#[tokio::test]
async fn opened_then_cancelled_turn_is_settled_and_not_replayed_after_reset() {
    // 模型发起一个工具调用，工具执行中触发用户取消：属于“开步后”中止。
    let model = ScriptedModel::new(vec![Ok(AssistantReply {
        text: None,
        calls: vec![ToolCall {
            id: "c1".into(),
            name: "cancel_on_run".into(),
            arguments: "{}".into(),
            thought_signature: None,
        }],
        stop: Stop::ToolCalls,
        reasoning: vec![],
    })]);
    let mut agent = Agent::new(Box::new(model.clone())).sleeper(Box::new(NoSleep));
    let token = agent.cancellation();
    agent = agent.tool(Box::new(CancelOnRun::new(token)));

    let first = agent.run("做一半停掉").await;
    assert!(matches!(
        first,
        RunOutcome::Aborted {
            source: CancelSource::User,
            ..
        }
    ));
    assert_eq!(model.calls(), 1);
    // 开步后中止已结算，消息不在 Queued 队列，也不退回重放。
    assert!(queued_turn_texts(&agent).is_empty());

    // 取消位在下次驱动复位，但没有 Queued 可跑：run_pending 不再调用模型、不重复 User。
    let second = agent.run_pending().await;
    assert_eq!(second, RunOutcome::Completed);
    assert_eq!(model.calls(), 1);

    let settled_aborted = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Settled {
                    outcome: fasthi_loop::store::SettleOutcome::Unanswered { .. },
                    ..
                })
            )
        })
        .count();
    assert_eq!(settled_aborted, 1);
    let user_count = events(&agent)
        .iter()
        .filter(|e| matches!(e, Event::User(_)))
        .count();
    assert_eq!(user_count, 1);
}

/// before 钩子一律拦截：工具不得真正启动。
struct BlockHook;

impl ToolHook for BlockHook {
    fn before(&mut self, call: &ToolCall) -> Result<(), ToolOutput> {
        Err(ToolOutput::error(format!("禁止调用 {}", call.name)))
    }
}

#[tokio::test]
async fn before_hook_blocks_tool_without_started_event() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", "{}")),
        Ok(final_reply("好吧，不调了")),
    ]);
    let mut agent = Agent::new(Box::new(model))
        .tool(Box::new(CountLines))
        .tool_hook(Box::new(BlockHook))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("看下").await, RunOutcome::Completed);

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

    fn run(&self, _arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        Ok(ToolOutput::ok("收尾").terminate())
    }
}

#[tokio::test]
async fn all_terminate_tools_end_turn_without_another_model_call() {
    // 只准备一个工具回复：若 terminate 没生效，loop 会再次请求模型并因脚本为空而 panic。
    let model = ScriptedModel::new(vec![Ok(call_reply("c1", "finish", "{}"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(TerminateTool))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("做完就停").await, RunOutcome::Completed);
    assert_eq!(model.calls(), 1);
}

/// 工具附加上下文进入下一步请求。
struct ContextTool;

impl Tool for ContextTool {
    fn name(&self) -> &str {
        "note"
    }

    fn run(&self, _arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        Ok(ToolOutput::ok("已记录").with_context("附加上下文：文件编码是 GBK"))
    }
}

#[tokio::test]
async fn tool_additional_context_is_injected_into_next_step() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "note", "{}")),
        Ok(final_reply("知道编码了")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(ContextTool))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("记一下").await, RunOutcome::Completed);

    let seen = model.seen.borrow();
    assert_eq!(seen.len(), 2);
    let injected = seen[1]
        .messages
        .iter()
        .any(|m| matches!(m, Msg::User(text) if text.contains("文件编码是 GBK")));
    assert!(injected, "工具附加上下文应作为下一步用户消息进入请求");
}

#[cfg(any(feature = "jsonl", feature = "sqlite"))]
use std::path::PathBuf;
#[cfg(any(feature = "jsonl", feature = "sqlite"))]
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(any(feature = "jsonl", feature = "sqlite"))]
fn temp_journal(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("fasthi_{tag}_{}_{nanos}.jsonl", std::process::id()))
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn journal_writes_versioned_lines_and_replays_on_reopen() {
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
        assert_eq!(agent.run("看下 a.txt").await, RunOutcome::Completed);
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

    let count = agent.session.history().records().len();
    assert_eq!(count, line_count);
    assert_eq!(
        agent.session.history().records().last().unwrap().seq,
        count as u64 - 1
    );

    assert_eq!(agent.run("再问一句").await, RunOutcome::Completed);
    let raw2 = std::fs::read_to_string(&path).unwrap();
    assert!(
        raw2.contains("\"run\":\"run-2\""),
        "新事件应标记为第二次运行"
    );

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn reopen_journal_runs_cold_recovery_once_and_persists() {
    let path = temp_journal("recover");

    // 模拟崩溃：工具已开始但没有结果，轮次也没有结束事件。
    {
        let mut ledger = Ledger::open(&path, "crashed").unwrap();
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::StepStarted { turn: 1, step: 1 });
        ledger.append(Event::Assistant {
            text: None,
            calls: vec![ToolCall {
                id: "c9".to_string(),
                name: "count_lines".to_string(),
                arguments: "{}".to_string(),
                thought_signature: None,
            }],
            stop: Stop::ToolCalls,
            reasoning: vec![],
        });
        ledger.append(Event::ToolStarted {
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
    assert_eq!(agent.run("新任务").await, RunOutcome::Completed);

    let c9_results = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|r| matches!(&r.event, Event::ToolResult { call_id, .. } if call_id == "c9"))
        .count();
    assert_eq!(c9_results, 1, "未闭合工具应补恰好一次结果");

    let interrupted = agent
        .session
        .history()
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

    let step_ended_positions: Vec<usize> = agent
        .session
        .history()
        .records()
        .iter()
        .enumerate()
        .filter_map(|(index, record)| {
            matches!(&record.event, Event::StepEnded { turn: 1, step: 1 }).then_some(index)
        })
        .collect();
    assert_eq!(
        step_ended_positions.len(),
        1,
        "崩溃步应补恰好一次 StepEnded"
    );
    let turn_ended_position = agent
        .session
        .history()
        .records()
        .iter()
        .position(|record| {
            matches!(
                &record.event,
                Event::TurnEnded {
                    turn: 1,
                    reason: TurnEnd::Interrupted
                }
            )
        })
        .expect("应有恢复补出的 TurnEnded");
    assert!(
        step_ended_positions[0] < turn_ended_position,
        "StepEnded 必须先于 TurnEnded，实际 step={} turn={turn_ended_position}",
        step_ended_positions[0]
    );

    // 再次重开并手动恢复：已闭合的不重复补。
    drop(agent);
    let mut again = Agent::new(Box::new(ScriptedModel::new(vec![])))
        .journal(&path, "again")
        .unwrap();
    again.recover_open_calls().unwrap();
    let c9_after = again
        .session
        .history()
        .records()
        .iter()
        .filter(|r| matches!(&r.event, Event::ToolResult { call_id, .. } if call_id == "c9"))
        .count();
    assert_eq!(c9_after, 1, "恢复必须幂等");
    let step_after = again
        .session
        .history()
        .records()
        .iter()
        .filter(|r| matches!(&r.event, Event::StepEnded { turn: 1, step: 1 }))
        .count();
    assert_eq!(step_after, 1, "StepEnded 恢复也必须幂等");

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn aborted_turn_with_partial_text_reopens_without_interrupted_recovery() {
    let path = temp_journal("abort-reopen");

    // 干净中止：流出半截后收到 Aborted 终态，Agent 落 Assistant(Aborted) 与 TurnEnded(Aborted)。
    {
        let partial = AssistantReply {
            text: Some("说到一半".to_string()),
            calls: vec![],
            stop: Stop::Aborted,
            reasoning: vec![],
        };
        let model = ScriptedModel::new(vec![Ok(partial)]);
        let mut agent = Agent::new(Box::new(model))
            .sleeper(Box::new(NoSleep))
            .journal(&path, "abort")
            .unwrap();
        assert!(matches!(
            agent.run("继续").await,
            RunOutcome::Aborted { .. }
        ));
    }

    // 重开并手动冷恢复：半截文本仍可投影；该轮已由 TurnEnded(Aborted) 闭合，
    // 不能像崩溃轮那样再补一个 TurnEnded(Interrupted)。
    let mut reopened = Agent::new(Box::new(ScriptedModel::new(vec![])))
        .journal(&path, "recovery")
        .unwrap();
    reopened.recover_open_calls().unwrap();

    let has_partial = reopened.session.history().project().iter().any(|m| {
        matches!(
            m,
            Msg::Assistant {
                text: Some(text),
                calls,
                ..
            } if text == "说到一半" && calls.is_empty()
        )
    });
    assert!(has_partial, "中止半截助手文本应跨重开保留在模型投影中");

    let aborted_ends = reopened
        .session
        .history()
        .records()
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                Event::TurnEnded {
                    reason: TurnEnd::Aborted { .. },
                    ..
                }
            )
        })
        .count();
    assert_eq!(aborted_ends, 1, "中止轮应保留恰好一个 Aborted 结束事件");

    let interrupted = reopened
        .session
        .history()
        .records()
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                Event::TurnEnded {
                    reason: TurnEnd::Interrupted,
                    ..
                }
            )
        })
        .count();
    assert_eq!(
        interrupted, 0,
        "已 Aborted 闭合的轮重开不应被误判为崩溃中断"
    );

    let _ = std::fs::remove_file(&path);
}

struct StepHook<F>(F);

#[async_trait::async_trait(?Send)]
impl<F> TurnHooks for StepHook<F>
where
    F: FnMut(&StepInfo) -> (StepDecision, Option<HookUpdate>),
{
    async fn after_step(&mut self, info: &StepInfo) -> (StepDecision, Option<HookUpdate>) {
        (self.0)(info)
    }
}

fn step_hook(
    f: impl FnMut(&StepInfo) -> (StepDecision, Option<HookUpdate>) + 'static,
) -> Box<dyn TurnHooks> {
    Box::new(StepHook(f))
}

#[tokio::test]
async fn after_step_bare_continue_is_honored_only_once_per_turn() {
    let model = ScriptedModel::new(vec![
        Ok(final_reply("第一次说完")),
        Ok(final_reply("第二次说完")),
        // 若发起第三次请求，脚本为空会直接 panic，测试失败。
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .turn_hooks(step_hook(|_| (StepDecision::ContinueOnce, None)))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("继续试试").await, RunOutcome::Completed);
    assert_eq!(model.calls(), 2, "无消息裸续步每轮最多兑现一次");
}

#[tokio::test]
async fn max_tokens_without_tool_calls_is_visible_but_partial_answer_is_settled() {
    let truncated = AssistantReply {
        text: Some("半截回答".into()),
        calls: Vec::new(),
        stop: Stop::MaxTokens,
        reasoning: Vec::new(),
    };
    let model = ScriptedModel::new(vec![Ok(truncated)]);
    let mut agent = Agent::new(Box::new(model)).sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("说长一点").await, RunOutcome::MaxTokens);
    assert!(events(&agent).iter().any(|event| matches!(
        event,
        Event::TurnEnded {
            reason: TurnEnd::MaxTokens,
            ..
        }
    )));
    let flow = agent.session.history().inbox_flow().expect("收件箱投影");
    assert!(flow.submissions.values().any(|sub| matches!(
        sub.status,
        fasthi_loop::inbox_flow::FlowStatus::Settled(fasthi_loop::store::SettleOutcome::Answered)
    )));
}

#[tokio::test]
async fn max_tokens_remains_sticky_after_forced_later_completed_step() {
    let truncated = AssistantReply {
        text: Some("前半步".into()),
        calls: Vec::new(),
        stop: Stop::MaxTokens,
        reasoning: Vec::new(),
    };
    let model = ScriptedModel::new(vec![Ok(truncated), Ok(final_reply("后半步"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .turn_hooks(step_hook(|info| match info.reply.stop {
            Stop::MaxTokens => (StepDecision::ContinueOnce, None),
            _ => (StepDecision::End, None),
        }))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("继续说完").await, RunOutcome::MaxTokens);
    assert_eq!(model.calls(), 2);
    let event_list = events(&agent);
    let ends = event_list
        .iter()
        .filter_map(|event| match event {
            Event::TurnEnded { reason, .. } => Some(reason),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(ends, vec![&TurnEnd::MaxTokens]);
}

#[tokio::test]
async fn max_tokens_turn_does_not_block_next_queued_submission() {
    let truncated = AssistantReply {
        text: Some("第一条被截断".into()),
        calls: Vec::new(),
        stop: Stop::MaxTokens,
        reasoning: Vec::new(),
    };
    let model = ScriptedModel::new(vec![Ok(truncated), Ok(final_reply("第二条完成"))]);
    let mut agent = Agent::new(Box::new(model.clone())).sleeper(Box::new(NoSleep));
    agent.enqueue(Turn::new("第一条")).unwrap();
    agent.enqueue(Turn::new("第二条")).unwrap();

    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 2, "后续 Queued 不应被长度截断阻断");
    let event_list = events(&agent);
    let ends = event_list
        .iter()
        .filter_map(|event| match event {
            Event::TurnEnded { reason, .. } => Some(reason),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(ends, vec![&TurnEnd::MaxTokens, &TurnEnd::Completed]);
}

#[tokio::test]
async fn after_step_injected_message_enters_next_request() {
    let model = ScriptedModel::new(vec![
        Ok(final_reply("初步回答")),
        Ok(final_reply("补充后回答")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .turn_hooks(step_hook(|info| match info.step {
            1 => (
                StepDecision::Inject(vec!["再确认一下文件编码".into()]),
                None,
            ),
            _ => (StepDecision::Default, None),
        }))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("看下文件").await, RunOutcome::Completed);

    let seen = model.seen.borrow();
    assert_eq!(seen.len(), 2);
    let injected = seen[1]
        .messages
        .iter()
        .any(|m| matches!(m, Msg::User(text) if text.contains("文件编码")));
    assert!(injected, "钩子注入的内容应作为下一步用户消息进入请求");
}

#[tokio::test]
async fn system_prompt_is_passed_with_every_request() {
    let model = ScriptedModel::new(vec![Ok(final_reply("好的"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .system("你是测试助手")
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("你好").await, RunOutcome::Completed);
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

#[tokio::test]
async fn admission_block_returns_turn_without_model_call() {
    let model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .admission(Box::new(DenyAdmission))
        .sleeper(Box::new(NoSleep));

    let outcome = agent.run("敏感操作").await;
    assert!(matches!(outcome, RunOutcome::Blocked { .. }));

    // 已认领但未入账的 turn 退回投影队首，不丢消息。
    assert_eq!(queued_turn_texts(&agent), vec!["敏感操作".to_string()]);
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

/// 前 `deny` 次准入拒绝、之后放行：模拟同进程内首次被拒、条件解除后重跑。
struct DenyFirst {
    deny: usize,
}

impl Admission for DenyFirst {
    fn check(&mut self, _inputs: &[String]) -> Result<(), String> {
        if self.deny > 0 {
            self.deny -= 1;
            return Err("暂时拒绝".to_string());
        }
        Ok(())
    }
}

#[tokio::test]
async fn blocked_turn_is_reclaimed_from_projection_on_next_run() {
    let model = ScriptedModel::new(vec![Ok(final_reply("ok1")), Ok(final_reply("ok2"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .admission(Box::new(DenyFirst { deny: 1 }))
        .sleeper(Box::new(NoSleep));

    let first = agent.run("敏感操作").await;
    assert!(matches!(first, RunOutcome::Blocked { .. }));
    assert_eq!(queued_turn_texts(&agent), vec!["敏感操作".to_string()]);
    assert_eq!(model.calls(), 0);

    // 同一进程再次 run：恢复只在首次执行，退回消息靠增量投影留在队首，
    // 先于本次新提交被重新认领；被拒期间未入账，因此不重复 User。
    let second = agent.run("第二条").await;
    assert!(matches!(second, RunOutcome::Completed));
    assert_eq!(model.calls(), 2);

    let user_texts: Vec<String> = events(&agent)
        .iter()
        .filter_map(|e| match e {
            Event::User(text) => Some(text.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        user_texts,
        vec!["敏感操作".to_string(), "第二条".to_string()]
    );
    assert!(queued_turn_texts(&agent).is_empty());
}

#[tokio::test]
async fn cancel_before_claim_records_source_and_keeps_message() {
    let model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let token = CancelToken::default();
    token.cancel_by(CancelSource::Parent);

    let mut agent = Agent::new(Box::new(model.clone()))
        .cancel_token(token)
        .sleeper(Box::new(NoSleep));

    let outcome = agent.run("留在队列").await;
    assert_eq!(
        outcome,
        RunOutcome::Aborted {
            source: CancelSource::Parent,
            partial: String::new(),
        }
    );
    assert_eq!(queued_turn_texts(&agent), vec!["留在队列".to_string()]);
    assert_eq!(model.calls(), 0);
}

/// 仅第一次准入检查时以用户停止取消，之后放行：模拟“停止当前生成”。
struct CancelOnceInAdmission {
    token: CancelToken,
    fired: bool,
}

impl Admission for CancelOnceInAdmission {
    fn check(&mut self, _inputs: &[String]) -> Result<(), String> {
        if !self.fired {
            self.fired = true;
            self.token.cancel();
        }
        Ok(())
    }
}

#[tokio::test]
async fn user_stop_resets_on_next_drive_and_reclaims_queued_turn() {
    let model = ScriptedModel::new(vec![Ok(final_reply("继续完成"))]);
    let mut agent = Agent::new(Box::new(model.clone())).sleeper(Box::new(NoSleep));
    // 运行中拿到的是本次驱动的易失子层句柄（pi 每次 invocation 的 controller）。
    let token = agent.cancellation();
    agent = agent.admission(Box::new(CancelOnceInAdmission {
        token,
        fired: false,
    }));

    let first = agent.run("停一下").await;
    assert_eq!(
        first,
        RunOutcome::Aborted {
            source: CancelSource::User,
            partial: String::new(),
        }
    );
    // 开步前停止：消息退回队列，未调用模型。
    assert_eq!(queued_turn_texts(&agent), vec!["停一下".to_string()]);
    assert_eq!(model.calls(), 0);

    // 同一实例再次驱动：易失运行层已在新驱动开始时复位，退回的消息被重新认领并完成。
    let second = agent.run_pending().await;
    assert_eq!(second, RunOutcome::Completed);
    assert_eq!(model.calls(), 1);
    assert!(queued_turn_texts(&agent).is_empty());
}

#[tokio::test]
async fn parent_cancel_is_not_reset_by_later_drives() {
    let model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let parent = CancelToken::default();
    parent.cancel_by(CancelSource::Parent);

    let mut agent = Agent::new(Box::new(model.clone()))
        .cancel_token(parent)
        .sleeper(Box::new(NoSleep));

    assert!(matches!(
        agent.run("第一次").await,
        RunOutcome::Aborted {
            source: CancelSource::Parent,
            ..
        }
    ));
    // 父 / 宿主级取消跨驱动粘滞，run_pending 也不会复位；消息始终留在队列。
    assert!(matches!(
        agent.run_pending().await,
        RunOutcome::Aborted {
            source: CancelSource::Parent,
            ..
        }
    ));
    assert_eq!(model.calls(), 0);
    assert_eq!(queued_turn_texts(&agent), vec!["第一次".to_string()]);
}

/// 第一次被模型调用时，经撤回命令句柄投递一个撤回动作；之后每步正常回复。
#[cfg(feature = "jsonl")]
#[derive(Clone)]
struct WithdrawOnFirstCall {
    handle: WithdrawHandle,
    /// `Some(rid)` 只撤回该键；`None` 请求清空全部排队。
    target: Option<String>,
    calls: Rc<Cell<usize>>,
}

#[cfg(feature = "jsonl")]
impl WithdrawOnFirstCall {
    fn one(handle: WithdrawHandle, request_id: &str) -> Self {
        Self {
            handle,
            target: Some(request_id.to_string()),
            calls: Rc::new(Cell::new(0)),
        }
    }

    fn all(handle: WithdrawHandle) -> Self {
        Self {
            handle,
            target: None,
            calls: Rc::new(Cell::new(0)),
        }
    }

    fn calls(&self) -> usize {
        self.calls.get()
    }
}

#[cfg(feature = "jsonl")]
impl Model for WithdrawOnFirstCall {
    fn stream<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let n = self.calls.get();
        self.calls.set(n + 1);
        if n == 0 {
            // 此刻 drain 正持有 &mut Agent 执行当前 turn：只能投递跨线程意图，
            // 真正的 Withdrawn 由下一个 turn 边界的单写者安全点落账。
            match &self.target {
                Some(request_id) => self.handle.request_queued(request_id.clone()),
                None => self.handle.request_all_queued(),
            }
        }
        Ok(stream::iter(reply_events(final_reply("完成"), None)).boxed_local())
    }
}

/// 用粘滞 Parent 取消连续提交 m1/m2/m3：三条都在步前退回 Queued、模型 0 调用并落盘，
/// 供重开后验证运行中撤回。调用方负责删除 `path`。
#[cfg(feature = "jsonl")]
async fn seed_three_queued(path: &std::path::Path) {
    let parent = CancelToken::default();
    parent.cancel_by(CancelSource::Parent);
    let blocked = ScriptedModel::new(vec![]);
    let agent = Agent::new(Box::new(blocked.clone()))
        .cancel_token(parent)
        .sleeper(Box::new(NoSleep))
        .journal(path, "wdr-block")
        .unwrap();
    let mut agent = agent;
    for (rid, text) in [("m1", "第一条"), ("m2", "第二条"), ("m3", "第三条")] {
        let outcome = agent.run(Turn::new(text).request_id(rid)).await;
        assert!(matches!(
            outcome,
            RunOutcome::Aborted {
                source: CancelSource::Parent,
                ..
            }
        ));
    }
    assert_eq!(
        queued_turn_texts(&agent),
        vec![
            "第一条".to_string(),
            "第二条".to_string(),
            "第三条".to_string()
        ]
    );
    assert_eq!(blocked.calls(), 0);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn withdraw_request_during_run_applies_at_next_turn_boundary() {
    let path = temp_journal("withdraw-during-run");
    seed_three_queued(&path).await;

    // 重开正常驱动：第一条执行期间请求撤回第二条；turn 边界落 Withdrawn，第三条续跑。
    let handle = WithdrawHandle::default();
    let model = WithdrawOnFirstCall::one(handle.clone(), "m2");
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .withdraw_bus(handle)
        .journal(&path, "wdr-run")
        .unwrap();

    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 2, "第二条认领前被撤回，只调用第一、三条");
    assert!(queued_turn_texts(&agent).is_empty());

    // 第二条开步前撤回，从未入账 User；第一、三条按序各入账一次。
    let user_texts: Vec<String> = agent
        .session
        .history()
        .records()
        .iter()
        .filter_map(|r| match &r.event {
            Event::User(text) => Some(text.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(user_texts, vec!["第一条".to_string(), "第三条".to_string()]);

    let withdrawn: Vec<u64> = agent
        .session
        .history()
        .records()
        .iter()
        .filter_map(|r| match &r.event {
            Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Withdrawn { id, .. }) => Some(*id),
            _ => None,
        })
        .collect();
    assert_eq!(withdrawn.len(), 1, "恰好落一条 Withdrawn");

    // m2 在投影中为撤回终态，外部 request_id 仍可反查到该提交。
    let flow = agent
        .session
        .history()
        .inbox_flow()
        .expect("收件箱投影重放");
    let m2 = flow.id_for_request("m2").expect("m2 提交仍在投影");
    assert!(matches!(
        flow.submissions.get(&m2).map(|s| &s.status),
        Some(fasthi_loop::inbox_flow::FlowStatus::Settled(
            fasthi_loop::store::SettleOutcome::Unanswered { reason }
        )) if reason == "aborted"
    ));

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn withdraw_all_request_during_run_keeps_current_turn_and_clears_rest() {
    let path = temp_journal("withdraw-all-during-run");
    seed_three_queued(&path).await;

    // 第一条执行期间请求清空全部排队：当前 turn 不被中止，m2/m3 在 turn 边界一批撤回。
    let handle = WithdrawHandle::default();
    let model = WithdrawOnFirstCall::all(handle.clone());
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .withdraw_bus(handle)
        .journal(&path, "wdr-all-run")
        .unwrap();

    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 1, "当前第一条跑完，其余两条认领前被批量撤回");
    assert!(queued_turn_texts(&agent).is_empty());

    let user_texts: Vec<String> = agent
        .session
        .history()
        .records()
        .iter()
        .filter_map(|r| match &r.event {
            Event::User(text) => Some(text.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        user_texts,
        vec!["第一条".to_string()],
        "m2/m3 撤回前未入账 User"
    );

    let withdrawn: Vec<u64> = agent
        .session
        .history()
        .records()
        .iter()
        .filter_map(|r| match &r.event {
            Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Withdrawn { id, .. }) => Some(*id),
            _ => None,
        })
        .collect();
    assert_eq!(withdrawn.len(), 2, "m2/m3 各一条 Withdrawn");

    let flow = agent
        .session
        .history()
        .inbox_flow()
        .expect("收件箱投影重放");
    for rid in ["m2", "m3"] {
        let id = flow.id_for_request(rid).expect("提交仍在投影");
        assert!(
            matches!(
                flow.submissions.get(&id).map(|s| &s.status),
                Some(fasthi_loop::inbox_flow::FlowStatus::Settled(
                    fasthi_loop::store::SettleOutcome::Unanswered { reason }
                )) if reason == "aborted"
            ),
            "{rid} 应为撤回终态"
        );
    }
    let m1 = flow.id_for_request("m1").expect("m1 仍在投影");
    assert!(
        matches!(
            flow.submissions.get(&m1).map(|s| &s.status),
            Some(fasthi_loop::inbox_flow::FlowStatus::Settled(
                fasthi_loop::store::SettleOutcome::Answered
            ))
        ),
        "当前 turn 正常答复，不被批量撤回牵连"
    );

    let _ = std::fs::remove_file(&path);
}

/// 首次准入时同时请求清空排队并取消：模拟“停止当前轮 + 撤回全部排队”一起到达。
#[cfg(feature = "jsonl")]
struct CancelAndWithdrawAllInAdmission {
    token: CancelToken,
    handle: WithdrawHandle,
    fired: bool,
}

#[cfg(feature = "jsonl")]
impl Admission for CancelAndWithdrawAllInAdmission {
    fn check(&mut self, _inputs: &[String]) -> Result<(), String> {
        if !self.fired {
            self.fired = true;
            // 撤回意图先进易失句柄；取消让本 turn 在开步前中止并退回队首。
            self.handle.request_all_queued();
            self.token.cancel();
        }
        Ok(())
    }
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn withdraw_all_flushes_before_drain_exits_when_turn_aborts() {
    // 当前轮步前中止会让 drain 提前 break；已投递的批量撤回必须在退出安全点落账，
    // 而不是滞留到下一次 run_pending（区别于“单纯取消保留队列”和“驱动间隙投递”）。
    let path = temp_journal("withdraw-all-on-abort");
    seed_three_queued(&path).await;

    let handle = WithdrawHandle::default();
    let model = ScriptedModel::new(vec![]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .withdraw_bus(handle.clone())
        .journal(&path, "wdr-abort-flush")
        .unwrap();
    let token = agent.cancellation();
    agent = agent.admission(Box::new(CancelAndWithdrawAllInAdmission {
        token,
        handle: handle.clone(),
        fired: false,
    }));

    let outcome = agent.run_pending().await;
    assert!(matches!(
        outcome,
        RunOutcome::Aborted {
            source: CancelSource::User,
            ..
        }
    ));
    // 未再驱动第二次：退出 drain 时撤回已消费，步前退回的 m1 与 m2/m3 一并清空。
    assert!(queued_turn_texts(&agent).is_empty());
    assert_eq!(model.calls(), 0);

    let withdrawn = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|r| {
            matches!(
                r.event,
                Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Withdrawn { .. })
            )
        })
        .count();
    assert_eq!(withdrawn, 3, "m1 步前退回后与 m2/m3 一批撤回");

    let user_count = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|r| matches!(r.event, Event::User(_)))
        .count();
    assert_eq!(user_count, 0, "三条均未开步入账");

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn withdraw_request_between_drives_applies_before_reclaim_on_next_drive() {
    // 驱动完全停下、消息步前退回 Queued 后，在两次驱动之间（无 drain 持有 &mut）
    // 投递撤回意图：句柄只写内存，跨下一次 begin_run（复位运行取消 + 幂等恢复）滞留，
    // 由下次 drain 认领前安全点落 Withdrawn，不重新认领、不调模型、不入 User。
    let model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let mut agent = Agent::new(Box::new(model.clone())).sleeper(Box::new(NoSleep));
    let token = agent.cancellation();
    let handle = agent.withdraw_handle();
    agent = agent.admission(Box::new(CancelOnceInAdmission {
        token,
        fired: false,
    }));

    let first = agent.run(Turn::new("停一下").request_id("m1")).await;
    assert!(matches!(
        first,
        RunOutcome::Aborted {
            source: CancelSource::User,
            ..
        }
    ));
    assert_eq!(queued_turn_texts(&agent), vec!["停一下".to_string()]);
    assert_eq!(model.calls(), 0);

    // 空闲期投递：意图只在句柄内存，尚未到 turn 安全点，账本不写 Withdrawn。
    handle.request_queued("m1");
    let withdrawn_before = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|r| {
            matches!(
                r.event,
                Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Withdrawn { .. })
            )
        })
        .count();
    assert_eq!(withdrawn_before, 0, "消费前不得落 Withdrawn");

    // 再次驱动：begin_run 复位易失取消，drain 顶先消费滞留撤回，队列空后 Completed。
    let second = agent.run_pending().await;
    assert_eq!(second, RunOutcome::Completed);
    assert_eq!(model.calls(), 0, "撤回先于认领，消息不再执行");
    assert!(queued_turn_texts(&agent).is_empty());

    let user_count = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|r| matches!(r.event, Event::User(_)))
        .count();
    assert_eq!(user_count, 0, "步前退回后撤回，User 从未入账");

    let withdrawn: Vec<u64> = agent
        .session
        .history()
        .records()
        .iter()
        .filter_map(|r| match &r.event {
            Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Withdrawn { id, .. }) => Some(*id),
            _ => None,
        })
        .collect();
    assert_eq!(withdrawn.len(), 1, "恰好落一条 Withdrawn");

    let flow = agent.session.history().inbox_flow().expect("收件箱投影");
    let m1 = flow.id_for_request("m1").expect("m1 提交仍在投影");
    assert!(matches!(
        flow.submissions.get(&m1).map(|s| &s.status),
        Some(fasthi_loop::inbox_flow::FlowStatus::Settled(
            fasthi_loop::store::SettleOutcome::Unanswered { reason }
        )) if reason == "aborted"
    ));
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn run_pending_resumes_queued_turn_after_reopen_without_new_submission() {
    let path = temp_journal("pending-resume");

    // 首次运行在认领前取消：提交已持久化，消息保持 Queued，模型不被调用。
    let aborted_model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let token = CancelToken::default();
    token.cancel_by(CancelSource::Parent);
    let mut first = Agent::new(Box::new(aborted_model))
        .cancel_token(token)
        .sleeper(Box::new(NoSleep))
        .journal(&path, "pend-1")
        .unwrap();
    assert_eq!(
        first.run("重启后续跑").await,
        RunOutcome::Aborted {
            source: CancelSource::Parent,
            partial: String::new(),
        }
    );
    assert_eq!(queued_turn_texts(&first), vec!["重启后续跑".to_string()]);
    drop(first);

    // 重开后不提交新文本，仅由调度 / 恢复驱动入口消费既有 Queued。
    let model = ScriptedModel::new(vec![Ok(final_reply("在的"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "pend-2")
        .unwrap();
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 1);
    assert!(queued_turn_texts(&agent).is_empty());

    let submitted = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Submitted { .. })
            )
        })
        .count();
    assert_eq!(submitted, 1, "run_pending 不得新增提交");
    let user_count = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|r| matches!(r.event, Event::User(_)))
        .count();
    assert_eq!(user_count, 1, "首步 User 只在真正开跑时入账一次");

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn run_pending_on_empty_queue_writes_nothing_and_is_idempotent() {
    // 调度器 / 唤醒循环可能在没有工作时反复调用 run_pending：不得调模型或追加账本。
    let model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let mut agent = Agent::new(Box::new(model.clone())).sleeper(Box::new(NoSleep));

    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 0);
    assert!(
        agent.session.history().records().is_empty(),
        "空队列驱动只广播内存事件，不写账本"
    );
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn withdraw_queued_before_claim_persists_and_skips_after_reopen() {
    let path = temp_journal("withdraw-queued");

    // 认领前取消：提交保持 Queued、模型 0 调用；随后显式撤回这条排队输入。
    let aborted_model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let token = CancelToken::default();
    token.cancel_by(CancelSource::Parent);
    let mut first = Agent::new(Box::new(aborted_model))
        .cancel_token(token)
        .sleeper(Box::new(NoSleep))
        .journal(&path, "wd-1")
        .unwrap();
    assert_eq!(
        first.run(Turn::new("撤回我").request_id("wd-req-1")).await,
        RunOutcome::Aborted {
            source: CancelSource::Parent,
            partial: String::new(),
        }
    );
    assert_eq!(queued_turn_texts(&first), vec!["撤回我".to_string()]);

    assert!(first.withdraw_queued("wd-req-1").unwrap());
    assert!(
        !first.withdraw_queued("wd-req-1").unwrap(),
        "已撤回的提交不能重复追加撤回事件"
    );
    assert!(queued_turn_texts(&first).is_empty());

    let withdrawn_count = first
        .session
        .history()
        .records()
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Withdrawn { .. })
            )
        })
        .count();
    assert_eq!(withdrawn_count, 1);

    let flow = first.session.history().inbox_flow().unwrap();
    let id = flow
        .submissions
        .values()
        .find(|s| s.request_id == "wd-req-1")
        .map(|s| s.id)
        .expect("提交存在");
    assert!(matches!(
        &flow.submissions[&id].status,
        fasthi_loop::inbox_flow::FlowStatus::Settled(
            fasthi_loop::store::SettleOutcome::Unanswered { reason }
        ) if reason == "aborted"
    ));
    drop(first);

    // 重开后调度驱动不得重新执行已撤回的提交（取消标记本身不持久，靠撤回终态挡住）。
    let model = ScriptedModel::new(vec![Ok(final_reply("也不该被调用"))]);
    let mut reopened = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "wd-2")
        .unwrap();
    assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 0);
    assert!(queued_turn_texts(&reopened).is_empty());

    let submitted = reopened
        .session
        .history()
        .records()
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Submitted { .. })
            )
        })
        .count();
    let user_count = reopened
        .session
        .history()
        .records()
        .iter()
        .filter(|r| matches!(r.event, Event::User(_)))
        .count();
    let claimed = reopened
        .session
        .history()
        .records()
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Claimed { .. })
            )
        })
        .count();
    assert_eq!(submitted, 1, "撤回不新增提交");
    assert_eq!(claimed, 0, "撤回发生在认领前，不应写 Claimed");
    assert_eq!(user_count, 0, "撤回的消息从未入账为 User");

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn withdraw_queued_rejects_started_or_unknown_without_event() {
    let model = ScriptedModel::new(vec![Ok(final_reply("在的"))]);
    let mut agent = Agent::new(Box::new(model.clone())).sleeper(Box::new(NoSleep));

    assert_eq!(
        agent
            .run(Turn::new("已回答").request_id("done-req-1"))
            .await,
        RunOutcome::Completed
    );
    assert!(
        !agent.withdraw_queued("done-req-1").unwrap(),
        "已结算轮次不可撤回"
    );
    assert!(
        !agent.withdraw_queued("missing-req").unwrap(),
        "未知 request_id 返回 false"
    );

    let withdrawn_count = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Withdrawn { .. })
            )
        })
        .count();
    assert_eq!(withdrawn_count, 0, "非法撤回不得写事件");
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn withdraw_after_reopen_without_drive_restores_and_skips() {
    let path = temp_journal("withdraw-before-drive");

    // 首轮认领前取消，消息以 Queued 落盘后关闭。
    let aborted_model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let token = CancelToken::default();
    token.cancel_by(CancelSource::Parent);
    let mut first = Agent::new(Box::new(aborted_model))
        .cancel_token(token)
        .sleeper(Box::new(NoSleep))
        .journal(&path, "wd-r1")
        .unwrap();
    assert_eq!(
        first
            .run(Turn::new("重启后先撤回").request_id("wd-rid"))
            .await,
        RunOutcome::Aborted {
            source: CancelSource::Parent,
            partial: String::new(),
        }
    );
    drop(first);

    // 重开后不调用 run/run_pending（不排空队列），直接执行管理撤回命令：
    // 撤回内部应先完成一次性恢复并从账本找到该 Queued 提交。
    let model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let mut reopened = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "wd-r2")
        .unwrap();
    assert!(
        reopened.withdraw_queued("wd-rid").unwrap(),
        "重开后、驱动前应能经惰性恢复撤回残留 Queued"
    );
    assert!(queued_turn_texts(&reopened).is_empty());

    // 之后调度驱动也不会执行已撤回消息。
    assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 0);
    let user_count = reopened
        .session
        .history()
        .records()
        .iter()
        .filter(|r| matches!(r.event, Event::User(_)))
        .count();
    assert_eq!(user_count, 0);

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn withdraw_all_queued_clears_pending_and_skips_after_reopen() {
    let path = temp_journal("withdraw-all");

    // 预置会话级取消：每条 run 都在认领前中止，两条提交保持 Queued、模型 0 调用。
    let token = CancelToken::default();
    token.cancel_by(CancelSource::Parent);
    let mut first = Agent::new(Box::new(ScriptedModel::new(vec![])))
        .cancel_token(token)
        .sleeper(Box::new(NoSleep))
        .journal(&path, "wa-1")
        .unwrap();

    for (rid, text) in [("wa-r1", "排队一"), ("wa-r2", "排队二")] {
        assert_eq!(
            first.run(Turn::new(text).request_id(rid)).await,
            RunOutcome::Aborted {
                source: CancelSource::Parent,
                partial: String::new(),
            }
        );
    }
    assert_eq!(
        queued_turn_texts(&first),
        vec!["排队一".to_string(), "排队二".to_string()]
    );

    // 一次批量撤回两条；重复清空返回 0 且不追加事件。
    assert_eq!(first.withdraw_all_queued().unwrap(), 2);
    assert!(queued_turn_texts(&first).is_empty());
    assert_eq!(first.withdraw_all_queued().unwrap(), 0);

    let withdrawn_count = first
        .session
        .history()
        .records()
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Withdrawn { .. })
            )
        })
        .count();
    assert_eq!(withdrawn_count, 2, "每条排队提交各落一条 Withdrawn");
    let claimed_count = first
        .session
        .history()
        .records()
        .iter()
        .filter(|r| {
            matches!(
                &r.event,
                Event::Inbox(fasthi_loop::inbox_flow::InboxEvent::Claimed { .. })
            )
        })
        .count();
    let user_count = first
        .session
        .history()
        .records()
        .iter()
        .filter(|r| matches!(r.event, Event::User(_)))
        .count();
    assert_eq!(claimed_count, 0, "认领前批量撤回不写 Claimed");
    assert_eq!(user_count, 0, "被撤回消息从未入账为 User");
    drop(first);

    // 重开后调度驱动不得重跑已批量撤回的提交（撤回终态持久，取消标记不持久）。
    let model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let mut reopened = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "wa-2")
        .unwrap();
    assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 0);
    assert!(queued_turn_texts(&reopened).is_empty());

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn turn_numbers_continue_across_reopen_without_duplicate() {
    let path = temp_journal("turn-seq");

    {
        let model = ScriptedModel::new(vec![Ok(final_reply("第一答"))]);
        let mut first = Agent::new(Box::new(model))
            .sleeper(Box::new(NoSleep))
            .journal(&path, "tn-r1")
            .unwrap();
        assert_eq!(first.run("第一条").await, RunOutcome::Completed);
        drop(first);
    }

    // 重开后续跑：turn 是同一会话日志内的序号，应从历史最大值续号而非归零重复。
    let model = ScriptedModel::new(vec![Ok(final_reply("第二答"))]);
    let mut reopened = Agent::new(Box::new(model))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "tn-r2")
        .unwrap();
    assert_eq!(reopened.run("第二条").await, RunOutcome::Completed);

    let started: Vec<u64> = reopened
        .session
        .history()
        .records()
        .iter()
        .filter_map(|r| match r.event {
            Event::TurnStarted { turn } => Some(turn),
            _ => None,
        })
        .collect();
    assert_eq!(
        started,
        vec![1, 2],
        "重开后 TurnStarted 不得与历史 turn 撞号"
    );

    let ended: Vec<u64> = reopened
        .session
        .history()
        .records()
        .iter()
        .filter_map(|r| match r.event {
            Event::TurnEnded { turn, .. } => Some(turn),
            _ => None,
        })
        .collect();
    assert_eq!(ended, vec![1, 2], "TurnEnded 应与 TurnStarted 按 turn 配对");

    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn cancel_after_claim_before_ledger_returns_turn_and_closes_aborted() {
    let model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let token = CancelToken::default();
    let mut agent = Agent::new(Box::new(model.clone()))
        .admission(Box::new(CancelInAdmission {
            token: token.clone(),
            source: CancelSource::Hook,
        }))
        .cancel_token(token)
        .sleeper(Box::new(NoSleep));

    let outcome = agent.run("入账前取消").await;
    assert_eq!(
        outcome,
        RunOutcome::Aborted {
            source: CancelSource::Hook,
            partial: String::new(),
        }
    );
    assert_eq!(queued_turn_texts(&agent), vec!["入账前取消".to_string()]);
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

#[tokio::test]
async fn runtime_context_is_recorded_once_before_first_user() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", r#"{"path":"a.txt"}"#)),
        Ok(final_reply("3 行")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .runtime_context("工作目录：/tmp")
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("看下 a.txt").await, RunOutcome::Completed);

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

#[async_trait::async_trait(?Send)]
impl Compactor for OverflowCompactor {
    async fn maybe_compact(
        &self,
        _ledger: &Ledger,
        _fixed_context_tokens: u64,
        _cancel: &CancelToken,
    ) -> Option<(u64, String)> {
        None
    }

    async fn compact_on_overflow(
        &self,
        ledger: &Ledger,
        _cancel: &CancelToken,
    ) -> Option<(u64, String)> {
        self.forced.set(self.forced.get() + 1);
        let up_to_seq = ledger.records().last().map(|r| r.seq).unwrap_or(0);
        Some((up_to_seq, "旧对话摘要".to_string()))
    }
}

#[tokio::test]
async fn context_too_long_triggers_reactive_compaction_then_retry() {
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

    assert_eq!(agent.run("很长的任务").await, RunOutcome::Completed);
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

#[tokio::test]
async fn successful_reply_with_overflow_usage_compacts_and_does_not_record_bogus_answer() {
    let first_usage = Usage {
        input_tokens: 95,
        output_tokens: 3,
        reasoning_tokens: None,
        cache_read_tokens: Some(6),
        cache_write_tokens: None,
    };
    let second_usage = Usage {
        input_tokens: 10,
        output_tokens: 5,
        reasoning_tokens: None,
        cache_read_tokens: None,
        cache_write_tokens: None,
    };
    let model = ScriptedModel::new(vec![
        Ok(final_reply("静默超长不应入账")),
        Ok(final_reply("压缩后回答")),
    ])
    .with_usages(vec![Some(first_usage), Some(second_usage)]);
    let forced = Rc::new(Cell::new(0u32));

    let mut agent = Agent::new(Box::new(model.clone()))
        .context_window(Some(100))
        .compactor(Box::new(OverflowCompactor {
            forced: forced.clone(),
        }))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("很长的任务").await, RunOutcome::Completed);
    assert_eq!(model.calls(), 2, "用量溢出后应压缩并重试一次");
    assert_eq!(forced.get(), 1);

    let evs = events(&agent);
    assert!(!evs.iter().any(
        |e| matches!(e, Event::Assistant { text: Some(text), .. } if text == "静默超长不应入账")
    ));
    assert!(evs
        .iter()
        .any(|e| matches!(e, Event::Assistant { text: Some(text), .. } if text == "压缩后回答")));

    let seen = model.seen.borrow();
    assert!(matches!(
        &seen[1].messages[0],
        Msg::Summary(text) if text == "旧对话摘要"
    ));
}

#[tokio::test]
async fn recoverable_length_compacts_once_and_omits_truncated_attempt_from_ledger() {
    let model = ScriptedModel::new(vec![
        Ok(max_tokens_reply("提前撞顶不应入账")),
        Ok(final_reply("压缩后完整回答")),
    ])
    .with_usages(vec![Some(output_usage(4)), Some(output_usage(5))]);
    let forced = Rc::new(Cell::new(0u32));

    let mut agent = Agent::new(Box::new(model.clone()))
        .desired_max_output(Some(100))
        .compactor(Box::new(OverflowCompactor {
            forced: forced.clone(),
        }))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("很长的任务").await, RunOutcome::Completed);
    assert_eq!(model.calls(), 2);
    assert_eq!(forced.get(), 1);

    let evs = events(&agent);
    assert!(!evs.iter().any(
        |e| matches!(e, Event::Assistant { text: Some(text), .. } if text == "提前撞顶不应入账")
    ));
    assert!(evs.iter().any(
        |e| matches!(e, Event::Assistant { text: Some(text), .. } if text == "压缩后完整回答")
    ));
    assert!(evs.iter().any(|e| matches!(e, Event::Compaction { .. })));
    let usage_events = evs
        .iter()
        .filter(|e| matches!(e, Event::ModelUsage { .. }))
        .collect::<Vec<_>>();
    assert_eq!(
        usage_events.len(),
        1,
        "只有第二次正式入账的回复应持久化 usage，首次截断尝试不入账"
    );
    assert!(matches!(
        usage_events[0],
        Event::ModelUsage { usage, .. } if usage.output_tokens == 5
    ));
    let seen = model.seen.borrow();
    assert!(matches!(
        &seen[1].messages[0],
        Msg::Summary(text) if text == "旧对话摘要"
    ));
}

#[tokio::test]
async fn second_recoverable_length_is_recorded_without_another_compaction_or_retry() {
    let model = ScriptedModel::new(vec![
        Ok(max_tokens_reply("第一次提前撞顶")),
        Ok(max_tokens_reply("第二次仍提前撞顶")),
    ])
    .with_usages(vec![Some(output_usage(4)), Some(output_usage(5))]);
    let forced = Rc::new(Cell::new(0u32));

    let mut agent = Agent::new(Box::new(model.clone()))
        .desired_max_output(Some(100))
        .compactor(Box::new(OverflowCompactor {
            forced: forced.clone(),
        }))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("很长的任务").await, RunOutcome::MaxTokens);
    assert_eq!(model.calls(), 2, "每个 step 只允许一次压缩恢复");
    assert_eq!(forced.get(), 1);

    let evs = events(&agent);
    assert!(!evs.iter().any(
        |e| matches!(e, Event::Assistant { text: Some(text), .. } if text == "第一次提前撞顶")
    ));
    assert!(evs.iter().any(
        |e| matches!(e, Event::Assistant { text: Some(text), stop: Stop::MaxTokens, .. } if text == "第二次仍提前撞顶")
    ));
}

#[tokio::test]
async fn duplicate_tool_call_ids_fail_closed_without_starting_either_call() {
    let mut duplicate = call_reply("call_same", "count_lines", "{}");
    duplicate.calls.push(duplicate.calls[0].clone());
    let model = ScriptedModel::new(vec![
        Ok(duplicate),
        Ok(final_reply("重复 id 不应继续模型步")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone())).tool(Box::new(CountLines));

    let outcome = agent.run("执行两个同 id 工具").await;
    assert!(
        matches!(
            &outcome,
            RunOutcome::Failed {
                code: ErrorCode::Server,
                message,
                ..
            } if message.contains("重复的工具调用 call_id")
        ),
        "重复 call_id 应失败关闭：{outcome:?}"
    );
    assert_eq!(model.calls(), 1, "不得把同 id 批次执行后继续下一步");

    let evs = events(&agent);
    assert!(
        !evs.iter()
            .any(|event| matches!(event, Event::ToolStarted { .. })),
        "重复 id 的任何一个调用都不得开始"
    );
    assert!(
        !evs.iter()
            .any(|event| matches!(event, Event::ToolResult { .. })),
        "不得写入无法唯一配对的 ToolResult"
    );
    assert!(evs.iter().any(|event| matches!(
        event,
        Event::TurnEnded {
            reason: TurnEnd::Failed { .. },
            ..
        }
    )));
}

#[tokio::test]
async fn blank_tool_call_id_fails_closed_without_starting_the_call() {
    for call_id in ["", " \t\n"] {
        let model = ScriptedModel::new(vec![
            Ok(call_reply(call_id, "count_lines", "{}")),
            Ok(final_reply("空白 id 不应继续模型步")),
        ]);
        let mut agent = Agent::new(Box::new(model.clone())).tool(Box::new(CountLines));

        let outcome = agent.run("执行一个空白 id 工具").await;
        assert!(
            matches!(
                &outcome,
                RunOutcome::Failed {
                    code: ErrorCode::Server,
                    message,
                    ..
                } if message.contains("空的工具调用 call_id")
            ),
            "call_id={call_id:?} 应失败关闭：{outcome:?}"
        );
        assert_eq!(model.calls(), 1, "不得执行后继续下一步");

        let evs = events(&agent);
        assert!(!evs
            .iter()
            .any(|event| matches!(event, Event::ToolStarted { .. })));
        assert!(!evs
            .iter()
            .any(|event| matches!(event, Event::ToolResult { .. })));
        assert!(evs.iter().any(|event| matches!(
            event,
            Event::TurnEnded {
                reason: TurnEnd::Failed { .. },
                ..
            }
        )));
    }
}

#[tokio::test]
async fn returned_steps_keep_original_order() {
    let mut inbox = Inbox::default();
    inbox.push_step("a");
    inbox.push_step("b");
    let steps = inbox.drain_steps();
    inbox.return_steps_front(steps);
    let steps = inbox.drain_steps();
    assert_eq!(
        steps.iter().map(|i| i.text.as_str()).collect::<Vec<_>>(),
        vec!["a", "b"]
    );
}

/// 先吐出正文增量、再报可重试错误的模型；记录流被发起的次数。
struct FailAfterDelta {
    calls: Rc<Cell<u32>>,
}

impl Model for FailAfterDelta {
    fn stream<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        self.calls.set(self.calls.get() + 1);
        let items = vec![
            ModelEvent::Start,
            ModelEvent::TextDelta {
                index: 0,
                delta: "已外发的半截".into(),
            },
            ModelEvent::Error {
                term: ErrorTerm::Error,
                error: ModelError::new(ErrorCode::RateLimit, "流出中断"),
            },
        ];
        Ok(stream::iter(items).boxed_local())
    }
}

#[tokio::test]
async fn error_after_any_delta_is_not_retried_to_avoid_duplicate_output() {
    let calls = Rc::new(Cell::new(0));
    let mut agent = Agent::new(Box::new(FailAfterDelta {
        calls: calls.clone(),
    }))
    .sleeper(Box::new(NoSleep))
    .retry_config(RetryConfig {
        max_retries: 5,
        ..RetryConfig::default()
    });

    // 即使错误码本身可重试，只要已经开始出流，就不再发起第二次请求。
    match agent.run("你好").await {
        RunOutcome::Failed { code, .. } => assert_eq!(code, ErrorCode::RateLimit),
        other => panic!("期望失败结束，实际 {other:?}"),
    }
    assert_eq!(calls.get(), 1, "已出字后的流错误不得自动重发");
}

/// 收集正文增量的界面出口。
#[derive(Clone, Default)]
struct CollectSink {
    texts: Rc<RefCell<Vec<String>>>,
}

impl StreamSink for CollectSink {
    fn on_event(&mut self, event: &ModelEvent) {
        if let ModelEvent::TextDelta { delta, .. } = event {
            self.texts.borrow_mut().push(delta.clone());
        }
    }
}

#[tokio::test]
async fn text_deltas_are_forwarded_to_sink_in_order() {
    let sink = CollectSink::default();
    let model = ScriptedModel::new(vec![Ok(final_reply("完整回答"))]);
    let mut agent = Agent::new(Box::new(model))
        .sleeper(Box::new(NoSleep))
        .event_sink(Box::new(sink.clone()));

    assert_eq!(agent.run("你好").await, RunOutcome::Completed);
    assert_eq!(sink.texts.borrow().join(""), "完整回答");
}

// ---------- 工具并发、进度与 loop 生命周期事件 ----------

use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;

/// 记录执行期最大同时在跑的工具数，并回报一次进度。
struct ConcurrencyTool {
    active: Arc<AtomicI32>,
    max_active: Arc<AtomicI32>,
}

impl Tool for ConcurrencyTool {
    fn name(&self) -> &str {
        "concurrency_tool"
    }

    fn run(&self, _arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        ctx.progress("halfway");
        let current = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(current, Ordering::SeqCst);
        // 留出重叠窗口，让串行 / 并行的最大并发差异稳定显现。
        std::thread::sleep(Duration::from_millis(200));
        self.active.fetch_sub(1, Ordering::SeqCst);
        Ok(ToolOutput::ok("done"))
    }
}

/// 收集 loop 生命周期事件的粗粒度标签。
#[derive(Default)]
struct LoopCollect {
    tags: Rc<RefCell<Vec<String>>>,
}

fn event_tag(event: &LoopEvent) -> String {
    match event {
        LoopEvent::RunStarted => "run_start".to_string(),
        LoopEvent::RunEnded { .. } => "run_end".to_string(),
        LoopEvent::ModelTextDelta { .. } => "model_delta".to_string(),
        LoopEvent::ModelThinkingDelta { .. } => "thinking_delta".to_string(),
        LoopEvent::ModelToolCallStart { .. } => "tool_call_start".to_string(),
        LoopEvent::ModelToolCallArgumentsDelta { .. } => "tool_call_arguments_delta".to_string(),
        LoopEvent::ModelToolCallEnd { .. } => "tool_call_end".to_string(),
        LoopEvent::ToolProgress { call_id, text, .. } => {
            format!("progress:{call_id}:{text}")
        }
        LoopEvent::Recorded { event, .. } => match event {
            Event::TurnStarted { .. } => "turn_started".to_string(),
            Event::StepStarted { .. } => "step_started".to_string(),
            Event::ToolStarted { call_id } => format!("started:{call_id}"),
            Event::ToolResult { call_id, .. } => format!("result:{call_id}"),
            Event::StepEnded { .. } => "step_ended".to_string(),
            Event::TurnEnded { .. } => "turn_ended".to_string(),
            _ => "record_other".to_string(),
        },
    }
}

impl LoopSink for LoopCollect {
    fn on_loop_event(&mut self, event: &LoopEvent) {
        if matches!(
            event,
            LoopEvent::ModelTextDelta { .. }
                | LoopEvent::ModelThinkingDelta { .. }
                | LoopEvent::ModelToolCallStart { .. }
                | LoopEvent::ModelToolCallArgumentsDelta { .. }
                | LoopEvent::ModelToolCallEnd { .. }
        ) {
            return;
        }
        self.tags.borrow_mut().push(event_tag(event));
    }
}

#[tokio::test]
async fn parallel_tools_run_concurrently_keep_order_and_emit_progress() {
    let active = Arc::new(AtomicI32::new(0));
    let max_active = Arc::new(AtomicI32::new(0));
    let loop_sink = LoopCollect::default();
    let tags = loop_sink.tags.clone();

    let model = ScriptedModel::new(vec![
        Ok(AssistantReply {
            text: None,
            calls: vec![
                ToolCall {
                    id: "c1".into(),
                    name: "concurrency_tool".into(),
                    arguments: "{}".into(),
                    thought_signature: None,
                },
                ToolCall {
                    id: "c2".into(),
                    name: "concurrency_tool".into(),
                    arguments: "{}".into(),
                    thought_signature: None,
                },
            ],
            stop: Stop::ToolCalls,
            reasoning: vec![],
        }),
        Ok(final_reply("都完成了")),
    ]);

    let mut agent = Agent::new(Box::new(model))
        .tool(Box::new(ConcurrencyTool {
            active: active.clone(),
            max_active: max_active.clone(),
        }))
        .tool_execution(ToolExecutionMode::Parallel)
        .loop_sink(Box::new(loop_sink))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("并发跑两个").await, RunOutcome::Completed);
    assert!(
        max_active.load(Ordering::SeqCst) >= 2,
        "并行模式下两个工具应同时在跑，实际最大并发 {}",
        max_active.load(Ordering::SeqCst)
    );

    let tags = tags.borrow();
    // 进度按调用实时外发。
    assert!(tags.iter().any(|t| t == "progress:c1:halfway"));
    assert!(tags.iter().any(|t| t == "progress:c2:halfway"));

    // 结果仍按模型给出的原始顺序落账。
    let result_pos = |id: &str| {
        tags.iter()
            .position(|t| t == &format!("result:{id}"))
            .unwrap_or_else(|| panic!("缺少 {id} 结果事件"))
    };
    assert!(result_pos("c1") < result_pos("c2"));
}

#[tokio::test]
async fn loop_sink_emits_full_lifecycle_in_order() {
    let loop_sink = LoopCollect::default();
    let tags = loop_sink.tags.clone();

    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", "{}")),
        Ok(final_reply("3 行")),
    ]);
    let mut agent = Agent::new(Box::new(model))
        .tool(Box::new(CountLines))
        .loop_sink(Box::new(loop_sink))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("看下").await, RunOutcome::Completed);

    let tags = tags.borrow();
    let seq = [
        "run_start",
        "turn_started",
        "step_started",
        "started:c1",
        "result:c1",
        "step_ended",
        "step_started",
        "step_ended",
        "turn_ended",
        "run_end",
    ];
    let mut cursor = 0;
    for expected in seq {
        let pos = tags[cursor..]
            .iter()
            .position(|t| t == expected)
            .unwrap_or_else(|| panic!("在 {cursor} 之后找不到 {expected}；实际 {tags:?}"));
        cursor += pos + 1;
    }
}

// ---------- prepare_request / after_step 钩子 ----------

/// 每次请求前把思考档统一改成 High。
struct ForceHighThinking;

#[async_trait::async_trait(?Send)]
impl TurnHooks for ForceHighThinking {
    async fn prepare_request(&mut self, _info: &RequestInfo) -> Option<HookUpdate> {
        Some(HookUpdate {
            options: Some(CallOptions {
                thinking: Some(ThinkingLevel::High),
                ..Default::default()
            }),
            ..Default::default()
        })
    }
}

#[tokio::test]
async fn prepare_request_can_override_thinking_level() {
    let model = ScriptedModel::new(vec![Ok(final_reply("好的"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .turn_hooks(Box::new(ForceHighThinking))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("你好").await, RunOutcome::Completed);
    assert_eq!(
        model.seen.borrow()[0].options.thinking,
        Some(ThinkingLevel::High)
    );
}

/// 被 after_step 换上的新工具。
struct NewTool;

impl Tool for NewTool {
    fn name(&self) -> &str {
        "new_tool"
    }
    fn run(&self, _arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        Ok(ToolOutput::ok("new"))
    }
}

#[tokio::test]
async fn after_step_swaps_tools_and_records_notes_between_steps() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", "{}")),
        Ok(final_reply("换完工具后收尾")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .turn_hooks(step_hook(|info| {
            if info.step != 1 {
                return (StepDecision::Default, None);
            }
            let mut tools = Registry::new();
            tools.register(Box::new(NewTool));
            let update = HookUpdate {
                system: Some("新提示".into()),
                tools: Some(tools),
                notes: vec!["下一步启用新工具".into()],
                ..Default::default()
            };
            (StepDecision::Default, Some(update))
        }))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("先旧工具").await, RunOutcome::Completed);

    let seen = model.seen.borrow();
    assert_eq!(seen.len(), 2);

    assert_eq!(seen[0].system, None);
    assert_eq!(seen[1].system.as_deref(), Some("新提示"));

    // 第二次请求的可执行工具集已被整体替换。
    let names: Vec<String> = seen[1].tools.iter().map(|t| t.name.clone()).collect();
    assert_eq!(names, vec!["new_tool".to_string()]);

    // 变更声明与钩子 notes 都作为 Context 进入第二次请求。
    let contexts: Vec<&str> = seen[1]
        .messages
        .iter()
        .filter_map(|m| match m {
            Msg::Context(text) => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        contexts
            .iter()
            .any(|t| t.contains("新增") && t.contains("new_tool")),
        "应声明新增工具：{contexts:?}"
    );
    assert!(
        contexts
            .iter()
            .any(|t| t.contains("移除") && t.contains("count_lines")),
        "应声明移除工具：{contexts:?}"
    );
    assert!(
        contexts.iter().any(|t| t.contains("下一步启用新工具")),
        "钩子 notes 应作为上下文入账：{contexts:?}"
    );

    assert!(events(&agent).windows(3).any(|window| matches!(
        window,
        [
            Event::StepEnded { step: 1, .. },
            Event::InjectedContext { text, .. },
            Event::StepStarted { step: 2, .. }
        ] if text == "下一步启用新工具"
    )));

    // 同一份真实生产序列必须能通过冷恢复前的收件箱 fold。
    agent
        .session
        .history()
        .inbox_flow()
        .expect("两步之间的钩子上下文应可重放");
}

// ---------- 每工具 executionMode 与工具批次后裁决 ----------

/// 即使全局开并行，只要工具自报串行，整批也不得并发。
struct SerialAwareTool {
    active: std::sync::Arc<std::sync::atomic::AtomicI32>,
    max_active: std::sync::Arc<std::sync::atomic::AtomicI32>,
}

impl Tool for SerialAwareTool {
    fn name(&self) -> &str {
        "serial_aware"
    }

    fn execution_mode(&self) -> Option<ToolExecutionMode> {
        Some(ToolExecutionMode::Sequential)
    }

    fn run(&self, _arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        use std::sync::atomic::Ordering;
        let current = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(current, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(150));
        self.active.fetch_sub(1, Ordering::SeqCst);
        Ok(ToolOutput::ok("done"))
    }
}

#[tokio::test]
async fn tool_declaring_sequential_forces_whole_batch_serial() {
    use std::sync::atomic::{AtomicI32, Ordering};
    use std::sync::Arc;

    let active = Arc::new(AtomicI32::new(0));
    let max_active = Arc::new(AtomicI32::new(0));

    let model = ScriptedModel::new(vec![
        Ok(AssistantReply {
            text: None,
            calls: vec![
                ToolCall {
                    id: "c1".into(),
                    name: "serial_aware".into(),
                    arguments: "{}".into(),
                    thought_signature: None,
                },
                ToolCall {
                    id: "c2".into(),
                    name: "serial_aware".into(),
                    arguments: "{}".into(),
                    thought_signature: None,
                },
            ],
            stop: Stop::ToolCalls,
            reasoning: vec![],
        }),
        Ok(final_reply("收尾")),
    ]);

    let mut agent = Agent::new(Box::new(model))
        .tool(Box::new(SerialAwareTool {
            active: active.clone(),
            max_active: max_active.clone(),
        }))
        .tool_execution(ToolExecutionMode::Parallel)
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("跑两个").await, RunOutcome::Completed);
    assert_eq!(
        max_active.load(Ordering::SeqCst),
        1,
        "自报串行的工具必须逐个执行"
    );
}

fn pending_step_update() -> HookUpdate {
    HookUpdate {
        system: Some("不应生效".into()),
        notes: vec!["不应写入".into()],
        ..Default::default()
    }
}

#[tokio::test]
async fn after_step_end_discards_update_without_another_request() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", "{}")),
        Ok(final_reply("自然结束")),
        Ok(final_reply("检查配置")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .system("原提示")
        .tool(Box::new(CountLines))
        .turn_hooks(step_hook(|info| {
            let decision = if info.reply.calls.is_empty() {
                StepDecision::Default
            } else {
                let [(id, failed, content)] = info.tool_results.as_slice() else {
                    panic!("预期一个工具结果")
                };
                assert_eq!(id, "c1");
                assert!(!failed);
                assert_eq!(
                    serde_json::from_str::<serde_json::Value>(content).unwrap(),
                    serde_json::json!({
                        "call_id":"c1","tool":"count_lines","parent_call_id":null,"version":null,
                        "status":"ok","data":"3","error":null
                    })
                );
                StepDecision::End
            };
            (decision, Some(pending_step_update()))
        }));

    for (index, input) in ["调完工具就停", "直接回答", "检查配置"].iter().enumerate()
    {
        assert_eq!(agent.run(*input).await, RunOutcome::Completed);
        assert_eq!(model.calls(), index + 1);
        assert_eq!(model.seen.borrow()[index].system.as_deref(), Some("原提示"));
    }
    assert!(!events(&agent)
        .iter()
        .any(|e| matches!(e, Event::InjectedContext { .. })));
}

#[tokio::test]
async fn after_step_cancellation_at_step_end_discards_pending_update() {
    struct CancelOnClose(CancelToken);

    impl LoopSink for CancelOnClose {
        fn on_loop_event(&mut self, event: &LoopEvent) {
            if matches!(
                event,
                LoopEvent::Recorded {
                    event: Event::StepEnded { turn: 1, .. },
                    ..
                }
            ) {
                self.0.cancel();
            }
        }
    }

    let model = ScriptedModel::new(vec![Ok(final_reply("第一步")), Ok(final_reply("下一轮"))]);
    let agent = Agent::new(Box::new(model.clone())).system("原提示");
    let cancel = agent.cancellation();
    let mut agent = agent
        .loop_sink(Box::new(CancelOnClose(cancel)))
        .turn_hooks(step_hook(|info| match info.turn {
            1 => (StepDecision::ContinueOnce, Some(pending_step_update())),
            _ => (StepDecision::Default, None),
        }));

    assert!(matches!(
        agent.run("取消").await,
        RunOutcome::Aborted { .. }
    ));
    assert_eq!(model.calls(), 1);
    assert_eq!(agent.run("再来").await, RunOutcome::Completed);
    assert_eq!(model.seen.borrow()[1].system.as_deref(), Some("原提示"));
    assert!(!events(&agent)
        .iter()
        .any(|e| matches!(e, Event::InjectedContext { .. })));
}

#[tokio::test]
async fn after_step_injection_forces_another_step_even_when_terminated() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "finish", "{}")),
        Ok(final_reply("看到补充后收尾")),
    ]);

    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(TerminateTool))
        .turn_hooks(step_hook(|info| {
            if info.reply.calls.is_empty() {
                (StepDecision::Default, None)
            } else {
                (StepDecision::Inject(vec!["批次后补充".into()]), None)
            }
        }))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("终止工具").await, RunOutcome::Completed);
    assert_eq!(model.seen.borrow().len(), 2);

    let has_injected = model.seen.borrow()[1]
        .messages
        .iter()
        .any(|m| matches!(m, Msg::User(text) if text == "批次后补充"));
    assert!(has_injected, "注入消息应作为下一步用户输入进入第二次请求");
}

#[tokio::test]
async fn after_step_tool_feedback_does_not_consume_bare_continue() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", "{}")),
        Ok(final_reply("第一次回答")),
        Ok(final_reply("第二次回答")),
    ]);
    let observed = Rc::new(RefCell::new(Vec::new()));
    let steps = observed.clone();
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .turn_hooks(step_hook(move |info| {
            steps
                .borrow_mut()
                .push((info.step, info.tool_results.len()));
            (StepDecision::ContinueOnce, None)
        }));

    assert_eq!(agent.run("统计行数").await, RunOutcome::Completed);
    assert_eq!(model.calls(), 3);
    assert_eq!(*observed.borrow(), [(1, 1), (2, 0), (3, 0)]);
}

#[tokio::test]
async fn after_step_empty_injection_keeps_default_behavior() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", "{}")),
        Ok(final_reply("完成")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .turn_hooks(step_hook(|_| {
            (StepDecision::Inject(vec![" ".into()]), None)
        }));

    assert_eq!(agent.run("统计行数").await, RunOutcome::Completed);
    assert_eq!(model.calls(), 2);
    assert!(!model.seen.borrow()[1]
        .messages
        .iter()
        .any(|m| matches!(m, Msg::User(text) if text.trim().is_empty())));
}

#[tokio::test]
async fn after_step_end_preserves_truncation_and_closes_incomplete_tool_call() {
    let model = ScriptedModel::new(vec![Ok(AssistantReply {
        stop: Stop::MaxTokens,
        ..call_reply("c1", "count_lines", "{")
    })]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .turn_hooks(step_hook(|info| {
            assert!(matches!(&info.tool_results[..], [(id, true, _)] if id == "c1"));
            (StepDecision::End, None)
        }));

    assert_eq!(agent.run("统计行数").await, RunOutcome::MaxTokens);
    assert_eq!(model.calls(), 1);
    assert!(!events(&agent)
        .iter()
        .any(|e| matches!(e, Event::ToolStarted { .. })));
}

#[tokio::test]
async fn after_step_is_skipped_on_abort_failure_and_missing_calls() {
    let model = ScriptedModel::new(vec![
        Ok(AssistantReply {
            stop: Stop::Aborted,
            ..final_reply("半截")
        }),
        Err(ModelError::new(ErrorCode::Auth, "拒绝访问")),
        Ok(AssistantReply {
            stop: Stop::ToolCalls,
            ..final_reply("缺少调用")
        }),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .turn_hooks(step_hook(|_| panic!("异常不能进入正常裁决")));

    assert!(matches!(
        agent.run("中止").await,
        RunOutcome::Aborted { .. }
    ));
    for code in [ErrorCode::Auth, ErrorCode::Server] {
        assert!(matches!(
            agent.run("失败").await,
            RunOutcome::Failed { code: actual, .. } if actual == code
        ));
    }
    assert_eq!(model.calls(), 3);
}

#[tokio::test]
async fn after_step_cancellation_takes_precedence_over_end() {
    let model = ScriptedModel::new(vec![Ok(final_reply("已生成"))]);
    let agent = Agent::new(Box::new(model.clone()));
    let cancel = agent.cancellation();
    let mut agent = agent.turn_hooks(step_hook(move |_| {
        cancel.cancel_by(CancelSource::Hook);
        (StepDecision::End, Some(pending_step_update()))
    }));

    assert_eq!(
        agent.run("停止").await,
        RunOutcome::Aborted {
            source: CancelSource::Hook,
            partial: "已生成".into(),
        }
    );
    assert!(events(&agent).iter().any(|e| matches!(
        e,
        Event::TurnEnded {
            reason: TurnEnd::Aborted {
                source: CancelSource::Hook
            },
            ..
        }
    )));
    assert_eq!(model.calls(), 1);
    assert!(!events(&agent)
        .iter()
        .any(|e| matches!(e, Event::InjectedContext { .. })));
}

// ---------- transform_messages 请求期投影 ----------

/// 只在第一次请求追加一条临时上下文；不写账本，因此第二步不应再出现。
struct EphemeralTransform {
    first: Cell<bool>,
}

#[async_trait::async_trait(?Send)]
impl TurnHooks for EphemeralTransform {
    async fn transform_messages(
        &mut self,
        phase: MessagePhase,
        messages: &[Msg],
        _cancel: &CancelToken,
    ) -> Option<Vec<Msg>> {
        if phase != MessagePhase::BeforeRequest || !self.first.replace(false) {
            return None;
        }
        let mut messages = messages.to_vec();
        messages.push(Msg::Context("EPHEMERAL_ONLY".to_string()));
        Some(messages)
    }
}

#[tokio::test]
async fn transform_messages_affects_only_outbound_request_not_ledger() {
    let model = ScriptedModel::new(vec![
        Ok(call_reply("c1", "count_lines", "{}")),
        Ok(final_reply("第二步")),
    ]);

    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .turn_hooks(Box::new(EphemeralTransform {
            first: Cell::new(true),
        }))
        .sleeper(Box::new(NoSleep));

    assert_eq!(agent.run("触发两步").await, RunOutcome::Completed);

    let seen = model.seen.borrow();
    assert_eq!(seen.len(), 2);

    let first_has = seen[0]
        .messages
        .iter()
        .any(|m| matches!(m, Msg::Context(t) if t == "EPHEMERAL_ONLY"));
    assert!(first_has, "变换应作用于第一次出站请求");

    let second_has = seen[1]
        .messages
        .iter()
        .any(|m| matches!(m, Msg::Context(t) if t == "EPHEMERAL_ONLY"));
    assert!(
        !second_has,
        "变换产物不得回写账本；第二次投影不应携带临时消息：{:?}",
        seen[1].messages
    );
}

#[tokio::test]
async fn turn_submission_lifecycle_folds_to_settled_answered() {
    use fasthi_loop::inbox_flow::FlowStatus;
    use fasthi_loop::store::SettleOutcome;

    let model = ScriptedModel::new(vec![Ok(final_reply("好的"))]);
    let mut agent = Agent::new(Box::new(model));

    assert_eq!(agent.run("你好").await, RunOutcome::Completed);

    // 控制事件与对话共用账本；fold 出的提交走完认领 / 开步 / 结算。
    let flow = agent.session.history().inbox_flow().unwrap();
    assert!(flow.turn.is_empty() && flow.step.is_empty());
    assert_eq!(flow.submissions.len(), 1);
    let sub = flow.submissions.values().next().unwrap();
    assert!(sub.request_id.starts_with("local-"));
    assert_eq!(sub.draft.input.text, "你好");
    assert!(matches!(
        sub.status,
        FlowStatus::Settled(SettleOutcome::Answered)
    ));
    let entry_seq = sub.entry_seq.expect("首条 User 入账序号应回填到结算");
    let entry_event = &agent
        .session
        .history()
        .records()
        .iter()
        .find(|r| r.seq == entry_seq)
        .unwrap()
        .event;
    assert!(
        matches!(entry_event, Event::User(text) if text == "你好"),
        "entry_seq 应指向本 turn 的 User 入账事件，实际 {entry_event:?}"
    );

    // 关联应在 User 入账后立即落账、早于结算，而不是只在 Settled 才出现。
    use fasthi_loop::inbox_flow::InboxEvent;
    let links: Vec<(u64, u64)> = agent
        .session
        .history()
        .records()
        .iter()
        .filter_map(|r| match &r.event {
            Event::Inbox(InboxEvent::EntryLinked { id, entry_seq, .. }) if *id == sub.id => {
                Some((r.seq, *entry_seq))
            }
            _ => None,
        })
        .collect();
    assert_eq!(links.len(), 1, "首条 User 入账后应恰好写一条 EntryLinked");
    let (link_seq, linked_entry_seq) = links[0];
    assert_eq!(linked_entry_seq, entry_seq);
    assert!(link_seq > entry_seq, "关联事件应在 User 入账之后");
    let settled_seq = agent
        .session
        .history()
        .records()
        .iter()
        .rfind(|r| {
            matches!(
                &r.event,
                Event::Inbox(InboxEvent::Settled { id, .. }) if *id == sub.id
            )
        })
        .map(|r| r.seq)
        .expect("应有 Settled 事件");
    assert!(link_seq < settled_seq, "关联应早于结算以缩小崩溃窗口");
}

#[tokio::test]
async fn blocked_turn_returns_claim_and_stays_queued_in_flow() {
    use fasthi_loop::inbox_flow::FlowStatus;

    let model = ScriptedModel::new(vec![Ok(final_reply("不该被调用"))]);
    let mut agent = Agent::new(Box::new(model)).admission(Box::new(DenyAdmission));

    assert!(matches!(
        agent.run("敏感操作").await,
        RunOutcome::Blocked { .. }
    ));

    // 步前拒绝：Submitted → Claimed → ReturnClaimed，提交回到 Queued，未结算。
    let flow = agent.session.history().inbox_flow().unwrap();
    assert_eq!(flow.submissions.len(), 1);
    let sub = flow.submissions.values().next().unwrap();
    assert!(matches!(sub.status, FlowStatus::Queued));
    assert_eq!(sub.entry_seq, None, "未开步入账不应有 entry_seq");
    assert_eq!(flow.turn, vec![sub.id]);
}

#[tokio::test]
async fn aborted_after_step_opens_settles_unanswered_without_return_claim() {
    use fasthi_loop::inbox_flow::{FlowStatus, InboxEvent};
    use fasthi_loop::store::SettleOutcome;

    // 模型流出半截后以 Aborted 终态结束：此时第一步已开步、User 已入账。
    let partial = AssistantReply {
        text: Some("说到一半".to_string()),
        calls: vec![],
        stop: Stop::Aborted,
        reasoning: vec![],
    };
    let model = ScriptedModel::new(vec![Ok(partial)]);
    let mut agent = Agent::new(Box::new(model));

    assert!(matches!(
        agent.run("继续").await,
        RunOutcome::Aborted { .. }
    ));

    // 对齐 DSH：开步后的中止不把认领批次退回队列，而是结算为未答复并保留入账关联。
    let flow = agent.session.history().inbox_flow().unwrap();
    assert!(flow.turn.is_empty() && flow.step.is_empty());
    assert_eq!(flow.submissions.len(), 1);
    let sub = flow.submissions.values().next().unwrap();
    assert!(
        matches!(
            &sub.status,
            FlowStatus::Settled(SettleOutcome::Unanswered { reason })
                if reason == "aborted"
        ),
        "开步后中止应结算为 unanswered/aborted，实际 {:?}",
        sub.status
    );
    let entry_seq = sub
        .entry_seq
        .expect("开步后中止已写入 User，应回填 entry_seq");
    let entry_event = &agent
        .session
        .history()
        .records()
        .iter()
        .find(|r| r.seq == entry_seq)
        .unwrap()
        .event;
    assert!(
        matches!(entry_event, Event::User(text) if text == "继续"),
        "entry_seq 应指向本 turn 的 User 入账事件，实际 {entry_event:?}"
    );

    let returned = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|r| matches!(&r.event, Event::Inbox(InboxEvent::ReturnClaimed)))
        .count();
    assert_eq!(returned, 0, "已开步批次不得写 ReturnClaimed 退回事件");
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn reopen_rebuilds_queued_turns_before_new_submission() {
    use fasthi_loop::inbox_flow::{FlowStatus, InboxEvent};
    use fasthi_loop::store::{NewSubmission, SettleOutcome};

    let path = temp_journal("rebuild-queued");

    // 模拟崩溃：两条 turn 已 Submitted 落账但从未认领，内存队列随进程消失。
    {
        let mut ledger = Ledger::open(&path, "crashed").unwrap();
        for text in ["旧一", "旧二"] {
            let id = ledger.next_seq();
            let mut draft = NewSubmission::user_text(format!("local-{id}"), text);
            draft.input.flow_id = Some(id);
            ledger.append(Event::Inbox(InboxEvent::Submitted { id, draft }));
        }
    }

    let model = ScriptedModel::new(vec![
        Ok(final_reply("答旧一")),
        Ok(final_reply("答旧二")),
        Ok(final_reply("答新")),
        Ok(final_reply("答再一句")),
    ]);
    let mut agent = Agent::new(Box::new(model))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "recovery")
        .unwrap();

    assert_eq!(agent.run("新任务").await, RunOutcome::Completed);

    let user_texts = |agent: &Agent| {
        agent
            .session
            .history()
            .records()
            .iter()
            .filter_map(|r| match &r.event {
                Event::User(text) => Some(text.clone()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(user_texts(&agent), vec!["旧一", "旧二", "新任务"]);

    // 同实例第二次 run：一次性恢复不再全量灌队，已结算旧消息不重复入账。
    assert_eq!(agent.run("再一句").await, RunOutcome::Completed);
    assert_eq!(user_texts(&agent), vec!["旧一", "旧二", "新任务", "再一句"]);

    let flow = agent.session.history().inbox_flow().unwrap();
    assert!(flow.turn.is_empty() && flow.step.is_empty());
    assert_eq!(flow.submissions.len(), 4);
    for sub in flow.submissions.values() {
        assert!(matches!(
            &sub.status,
            FlowStatus::Settled(SettleOutcome::Answered)
        ));
    }

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn invalid_inbox_is_rejected_before_open_turn_recovery_writes() {
    use fasthi_loop::inbox_flow::InboxEvent;

    let path = temp_journal("invalid-inbox-before-recovery");
    {
        let mut ledger = Ledger::open(&path, "crashed").unwrap();
        // 不存在的提交 id 会让 inbox fold 返回 UnknownId(999)。
        ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![999] }));
        // 同时留下未闭合步 / 轮；旧恢复顺序会先追加 StepEnded、TurnEnded，再 fold 并 panic。
        ledger.append(Event::TurnStarted { turn: 7 });
        ledger.append(Event::StepStarted { turn: 7, step: 1 });
    }

    let model = ScriptedModel::new(vec![]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .journal(&path, "recovery")
        .unwrap();
    let before = agent.session.history().records().len();

    let outcome = agent.run_pending().await;
    assert!(
        matches!(
            outcome,
            RunOutcome::Failed {
                code: ErrorCode::Server,
                ..
            }
        ),
        "非法收件箱应显式失败，实际为 {outcome:?}"
    );
    assert_eq!(model.calls(), 0);
    assert_eq!(
        agent.session.history().records().len(),
        before,
        "投影校验失败前不得写入 StepEnded / TurnEnded 等冷恢复事件"
    );
    assert!(
        !agent
            .session
            .history()
            .records()
            .iter()
            .any(|record| matches!(
                record.event,
                Event::StepEnded { .. } | Event::TurnEnded { .. }
            )),
        "不得先修补打开轮"
    );

    let error = agent
        .enqueue(Turn::new("不应入队"))
        .expect_err("非法投影也必须阻止管理命令继续提交");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(agent.session.history().records().len(), before);

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn reopen_returns_unopened_claim_and_executes_without_duplicate_user() {
    use fasthi_loop::inbox_flow::{FlowStatus, InboxEvent};
    use fasthi_loop::store::{NewSubmission, SettleOutcome};

    let path = temp_journal("rebuild-claim");

    // 崩溃在 Claimed 之后、StepOpened / 首条 User 入账之前。
    {
        let mut ledger = Ledger::open(&path, "crashed").unwrap();
        let id = ledger.next_seq();
        let mut draft = NewSubmission::user_text(format!("local-{id}"), "认领后崩溃");
        draft.input.flow_id = Some(id);
        ledger.append(Event::Inbox(InboxEvent::Submitted { id, draft }));
        ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![id] }));
    }

    let model = ScriptedModel::new(vec![Ok(final_reply("答旧")), Ok(final_reply("答新"))]);
    let mut agent = Agent::new(Box::new(model))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "recovery")
        .unwrap();

    assert_eq!(agent.run("新任务").await, RunOutcome::Completed);

    let user_texts: Vec<String> = agent
        .session
        .history()
        .records()
        .iter()
        .filter_map(|r| match &r.event {
            Event::User(text) => Some(text.clone()),
            _ => None,
        })
        .collect();
    // 未开步崩溃时 User 尚未入账；退回重跑只入账一次，且先于本次新输入。
    assert_eq!(user_texts, vec!["认领后崩溃", "新任务"]);

    let return_count = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|r| matches!(&r.event, Event::Inbox(InboxEvent::ReturnClaimed)))
        .count();
    assert_eq!(return_count, 1, "启动恢复应恰好退回一次未开步认领");

    let flow = agent.session.history().inbox_flow().unwrap();
    assert!(flow.turn.is_empty() && flow.step.is_empty());
    let sub = flow
        .submissions
        .values()
        .find(|s| s.draft.input.text == "认领后崩溃")
        .unwrap();
    assert!(matches!(
        &sub.status,
        FlowStatus::Settled(SettleOutcome::Answered)
    ));
    assert!(
        sub.entry_seq.is_some(),
        "重跑入账并结算后应保留 entry_seq 关联"
    );

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn reopen_settles_opened_claim_as_interrupted_without_replay() {
    use fasthi_loop::inbox_flow::InboxEvent;
    use fasthi_loop::store::{NewSubmission, SettleOutcome};

    let path = temp_journal("opened-crash");
    let old_id: u64;
    let old_user_seq: u64;

    // 崩溃在 StepOpened、User 与 EntryLinked 落账之后，但 Settled / TurnEnded 之前。
    {
        let mut ledger = Ledger::open(&path, "crashed").unwrap();
        let id = ledger.next_seq();
        let mut draft = NewSubmission::user_text(format!("local-{id}"), "开步后崩溃");
        draft.input.flow_id = Some(id);
        ledger.append(Event::Inbox(InboxEvent::Submitted { id, draft }));
        ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![id] }));
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::StepStarted { turn: 1, step: 1 });
        ledger.append(Event::Inbox(InboxEvent::StepOpened));
        let user_seq = ledger.append(Event::User("开步后崩溃".to_string()));
        ledger.append(Event::Inbox(InboxEvent::EntryLinked {
            id,
            entry_seq: user_seq,
            turn: None,
        }));
        old_id = id;
        old_user_seq = user_seq;
    }

    let settlements_for = |agent: &Agent, id: u64| {
        agent
            .session
            .history()
            .records()
            .iter()
            .filter_map(|r| match &r.event {
                Event::Inbox(InboxEvent::Settled {
                    id: settled_id,
                    outcome,
                    entry_seq,
                }) if *settled_id == id => Some((outcome.clone(), *entry_seq)),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let user_texts = |agent: &Agent| {
        agent
            .session
            .history()
            .records()
            .iter()
            .filter_map(|r| match &r.event {
                Event::User(text) => Some(text.clone()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };

    let mut agent = Agent::new(Box::new(ScriptedModel::new(vec![Ok(final_reply("答新"))])))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "recovery-1")
        .unwrap();
    assert_eq!(agent.run("新任务").await, RunOutcome::Completed);

    // 已开步旧提交补恰好一条 interrupted 结算，保留入账关联；旧 User 不重复入账。
    let first = settlements_for(&agent, old_id);
    assert_eq!(first.len(), 1, "启动应补一条中断结算: {first:?}");
    assert!(
        matches!(&first[0].0, SettleOutcome::Unanswered { reason } if reason == "interrupted"),
        "实际结算: {:?}",
        first[0].0
    );
    assert_eq!(first[0].1, Some(old_user_seq));
    assert_eq!(user_texts(&agent), vec!["开步后崩溃", "新任务"]);
    drop(agent);

    // 再次重开：已结算提交不得重复补结算，旧消息仍不退回重放。
    let mut agent2 = Agent::new(Box::new(ScriptedModel::new(vec![Ok(final_reply(
        "答再开",
    ))])))
    .sleeper(Box::new(NoSleep))
    .journal(&path, "recovery-2")
    .unwrap();
    assert_eq!(agent2.run("再开").await, RunOutcome::Completed);
    assert_eq!(settlements_for(&agent2, old_id).len(), 1);
    assert_eq!(user_texts(&agent2), vec!["开步后崩溃", "新任务", "再开"]);

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn mainline_a2_resume_persistent_abort_keeps_multiple_queued_claims() {
    use fasthi_loop::types::{RunRecovery, RunStateEvent};

    let path = temp_journal("mainline-a2-abort-queued");
    {
        let mut agent = Agent::new(Box::new(ScriptedModel::new(vec![])))
            .journal(&path, "before-abort")
            .unwrap();
        agent
            .enqueue(Turn::new("排队一").request_id("a2-q1"))
            .unwrap();
        agent
            .enqueue(Turn::new("排队二").request_id("a2-q2"))
            .unwrap();
        agent
            .request_run_state(RunRecovery::Abort(CancelSource::User))
            .unwrap();
    }

    let model = ScriptedModel::new(vec![Ok(final_reply("答一")), Ok(final_reply("答二"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "abort-reopen")
        .unwrap();

    assert_eq!(
        agent.run_pending().await,
        RunOutcome::Aborted {
            source: CancelSource::User,
            partial: String::new(),
        }
    );
    assert_eq!(model.calls(), 0, "恢复 abort 当轮不得认领 Queued");
    assert_eq!(queued_turn_texts(&agent), vec!["排队一", "排队二"]);
    assert!(
        agent
            .session
            .history()
            .records()
            .iter()
            .any(|record| matches!(
                record.event,
                Event::RunState(RunStateEvent::Recovered(RunRecovery::Abort(
                    CancelSource::User
                )))
            )),
        "abort RunState 必须被持久消费"
    );

    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 2, "下一轮应从持久队列继续，不遗漏不重复");
    let flow = agent.session.history().inbox_flow().unwrap();
    assert!(flow.turn.is_empty());
    assert_eq!(flow.submissions.len(), 2);
    assert!(flow.submissions.values().all(|sub| matches!(
        sub.status,
        fasthi_loop::inbox_flow::FlowStatus::Settled(fasthi_loop::store::SettleOutcome::Answered)
    )));

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn mainline_a2_resume_crash_classifies_open_turn_interrupted_without_replay() {
    use fasthi_loop::inbox_flow::InboxEvent;
    use fasthi_loop::store::{NewSubmission, SettleOutcome};

    let path = temp_journal("mainline-a2-crash");
    let old_id;
    {
        let mut ledger = Ledger::open(&path, "crashed").unwrap();
        let id = ledger.next_seq();
        let mut draft = NewSubmission::user_text(format!("local-{id}"), "崩溃旧任务");
        draft.input.flow_id = Some(id);
        ledger.append(Event::Inbox(InboxEvent::Submitted { id, draft }));
        ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![id] }));
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::StepStarted { turn: 1, step: 1 });
        ledger.append(Event::Inbox(InboxEvent::StepOpened));
        ledger.append(Event::User("崩溃旧任务".to_string()));
        old_id = id;
    }

    let model = ScriptedModel::new(vec![Ok(final_reply("答新任务"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "crash-reopen")
        .unwrap();
    assert_eq!(agent.run("新任务").await, RunOutcome::Completed);
    assert_eq!(model.calls(), 1);

    assert!(agent
        .session
        .history()
        .records()
        .iter()
        .any(|record| matches!(
            record.event,
            Event::TurnEnded {
                turn: 1,
                reason: TurnEnd::Interrupted
            }
        )));
    let old = agent.session.history().inbox_flow().unwrap().submissions[&old_id].clone();
    assert!(matches!(
        old.status,
        fasthi_loop::inbox_flow::FlowStatus::Settled(SettleOutcome::Unanswered { reason })
            if reason == "interrupted"
    ));
    let user_texts = |agent: &Agent| {
        agent
            .session
            .history()
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                Event::User(text) => Some(text.clone()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(user_texts(&agent), vec!["崩溃旧任务", "新任务"]);

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn mainline_a2_resume_restart_classifies_open_turn_and_keeps_queued() {
    use fasthi_loop::inbox_flow::InboxEvent;
    use fasthi_loop::store::{NewSubmission, SettleOutcome};
    use fasthi_loop::types::{RunRecovery, RunStateEvent};

    let path = temp_journal("mainline-a2-restart");
    let old_id;
    let queued_id;
    {
        let mut ledger = Ledger::open(&path, "before-restart").unwrap();
        let id = ledger.next_seq();
        let mut draft = NewSubmission::user_text(format!("local-{id}"), "重启旧任务");
        draft.input.flow_id = Some(id);
        ledger.append(Event::Inbox(InboxEvent::Submitted { id, draft }));
        ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![id] }));
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::StepStarted { turn: 1, step: 1 });
        ledger.append(Event::Inbox(InboxEvent::StepOpened));
        ledger.append(Event::User("重启旧任务".to_string()));
        old_id = id;

        queued_id = ledger.next_seq();
        let mut queued = NewSubmission::user_text(format!("local-{queued_id}"), "重启后排队");
        queued.input.flow_id = Some(queued_id);
        ledger.append(Event::Inbox(InboxEvent::Submitted {
            id: queued_id,
            draft: queued,
        }));
        ledger.append(Event::RunState(RunStateEvent::Requested(
            RunRecovery::Restart,
        )));
    }

    let model = ScriptedModel::new(vec![Ok(final_reply("恢复后回答"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "restart-reopen")
        .unwrap();

    assert!(matches!(
        agent.run_pending().await,
        RunOutcome::Aborted {
            source: CancelSource::Parent,
            ..
        }
    ));
    assert_eq!(model.calls(), 0);
    assert!(agent
        .session
        .history()
        .records()
        .iter()
        .any(|record| matches!(
            record.event,
            Event::TurnEnded {
                turn: 1,
                reason: TurnEnd::Restarted
            }
        )));
    let old = agent.session.history().inbox_flow().unwrap().submissions[&old_id].clone();
    assert!(matches!(
        old.status,
        fasthi_loop::inbox_flow::FlowStatus::Settled(SettleOutcome::Unanswered { reason })
            if reason == "restarted"
    ));

    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 1, "Restart 不重放可能已有副作用的旧开步任务");
    let flow = agent.session.history().inbox_flow().unwrap();
    assert!(matches!(
        flow.submissions[&queued_id].status,
        fasthi_loop::inbox_flow::FlowStatus::Settled(fasthi_loop::store::SettleOutcome::Answered)
    ));

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn mainline_a2_resume_multiple_queued_submissions_keep_ownership_and_order() {
    use fasthi_loop::inbox_flow::InboxEvent;
    use fasthi_loop::store::NewSubmission;

    let path = temp_journal("mainline-a2-multi-queued");
    let mut queued_ids = Vec::new();
    {
        let mut ledger = Ledger::open(&path, "crashed").unwrap();
        let opened_id = ledger.next_seq();
        let mut opened = NewSubmission::user_text(format!("local-{opened_id}"), "已开步旧任务");
        opened.input.flow_id = Some(opened_id);
        ledger.append(Event::Inbox(InboxEvent::Submitted {
            id: opened_id,
            draft: opened,
        }));
        ledger.append(Event::Inbox(InboxEvent::Claimed {
            ids: vec![opened_id],
        }));
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::StepStarted { turn: 1, step: 1 });
        ledger.append(Event::Inbox(InboxEvent::StepOpened));
        ledger.append(Event::User("已开步旧任务".to_string()));

        for text in ["排队一", "排队二"] {
            let id = ledger.next_seq();
            let mut draft = NewSubmission::user_text(format!("local-{id}"), text);
            draft.input.flow_id = Some(id);
            ledger.append(Event::Inbox(InboxEvent::Submitted { id, draft }));
            queued_ids.push(id);
        }
    }

    let model = ScriptedModel::new(vec![
        Ok(final_reply("答排队一")),
        Ok(final_reply("答排队二")),
    ]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "reopen")
        .unwrap();
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 2);

    let user_texts = |agent: &Agent| {
        agent
            .session
            .history()
            .records()
            .iter()
            .filter_map(|record| match &record.event {
                Event::User(text) => Some(text.clone()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(user_texts(&agent), vec!["已开步旧任务", "排队一", "排队二"]);
    let flow = agent.session.history().inbox_flow().unwrap();
    for id in queued_ids {
        assert!(matches!(
            flow.submissions[&id].status,
            fasthi_loop::inbox_flow::FlowStatus::Settled(
                fasthi_loop::store::SettleOutcome::Answered
            )
        ));
    }

    let _ = std::fs::remove_file(&path);
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[tokio::test]
async fn task_recovery_uses_persisted_abort_reason_for_opened_claim() {
    use fasthi_loop::inbox_flow::InboxEvent;
    use fasthi_loop::store::{NewSubmission, SettleOutcome};

    for restart in [false, true] {
        let label = if restart {
            "task-restart-recovery"
        } else {
            "task-user-abort-recovery"
        };
        let journal_path = temp_journal(label);
        let db_path = journal_path.with_extension("tasks.sqlite");
        let old_id: u64;

        {
            let mut ledger = Ledger::open(&journal_path, "crashed").unwrap();
            let id = ledger.next_seq();
            let mut draft = NewSubmission::user_text(format!("local-{id}"), "持久中止前已开步");
            draft.input.flow_id = Some(id);
            ledger.append(Event::Inbox(InboxEvent::Submitted { id, draft }));
            ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![id] }));
            ledger.append(Event::TurnStarted { turn: 1 });
            ledger.append(Event::StepStarted { turn: 1, step: 1 });
            ledger.append(Event::Inbox(InboxEvent::StepOpened));
            ledger.append(Event::User("持久中止前已开步".to_string()));
            old_id = id;
        }

        {
            let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
            let mut tasks = TaskTable::open(&mut store).unwrap();
            tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
            tasks
                .transact(&mut store, |table| {
                    // 共享 Agent 中，另一个普通 task 可能按 id 先认领并触发首次恢复。
                    table.add_pending_kind("000-empty-before-abort", AGENT_DRAIN_KIND, None, false);
                    table.add_pending_kind("abort-recovery", AGENT_DRAIN_KIND, None, false);
                    assert!(table.mark_running("abort-recovery"));
                    if restart {
                        assert!(table.mark_restart_abort("abort-recovery"));
                    } else {
                        assert!(table.request_abort("abort-recovery"));
                    }
                })
                .unwrap();
        }

        let model = ScriptedModel::new(vec![]);
        let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
        let mut tasks = TaskTable::open(&mut store).unwrap();
        tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
        let agent = Agent::new(Box::new(model.clone()))
            .sleeper(Box::new(NoSleep))
            .journal(&journal_path, "reopened")
            .unwrap();
        let mut executor = AgentDrainExecutor::new(agent);

        let report = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
            .await
            .unwrap();
        assert_eq!(report.receipts, 2, "{label}");
        assert_eq!(model.calls(), 0, "{label}");
        assert!(
            matches!(
                tasks.get("000-empty-before-abort").unwrap().outcome,
                Some(TaskOutcome::Aborted { .. })
            ),
            "{label}: 首个空 drain 负责消费冷启动中止 / 重启状态"
        );
        assert!(matches!(
            tasks.get("abort-recovery").unwrap().outcome,
            Some(TaskOutcome::Aborted { .. })
        ));

        let records = executor.agent().session.history().records();
        let settlements: Vec<_> = records
            .iter()
            .filter_map(|record| match &record.event {
                Event::Inbox(InboxEvent::Settled { id, outcome, .. }) if *id == old_id => {
                    Some(outcome)
                }
                _ => None,
            })
            .collect();
        let expected = if restart { "restarted" } else { "aborted" };
        assert_eq!(settlements.len(), 1, "{label}: {settlements:?}");
        assert!(
            matches!(
                settlements[0],
                SettleOutcome::Unanswered { reason } if reason == expected
            ),
            "{label}: {settlements:?}"
        );

        let turn_end = records.iter().find_map(|record| match &record.event {
            Event::TurnEnded { turn: 1, reason } => Some(reason),
            _ => None,
        });
        if restart {
            assert_eq!(turn_end, Some(&TurnEnd::Restarted), "{label}");
        } else {
            assert!(
                matches!(turn_end, Some(TurnEnd::Aborted { .. })),
                "{label}: {turn_end:?}"
            );
        }

        drop(executor);
        drop(tasks);
        drop(store);
        let _ = std::fs::remove_file(&journal_path);
        let _ = std::fs::remove_file(&db_path);
        let _ = std::fs::remove_file(format!("{}-wal", db_path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", db_path.display()));
    }
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn reopen_without_entry_link_settles_opened_claim_with_none_seq() {
    use fasthi_loop::inbox_flow::InboxEvent;
    use fasthi_loop::store::{NewSubmission, SettleOutcome};

    let path = temp_journal("opened-no-link");
    let old_id: u64;

    // 崩溃窗口：StepOpened 与 User 已落账，但 EntryLinked 尚未追加（两次 fsync 之间），
    // 也没有 Settled / TurnEnded。恢复不得因缺少关联序号而报错或重放该 User。
    {
        let mut ledger = Ledger::open(&path, "crashed").unwrap();
        let id = ledger.next_seq();
        let mut draft = NewSubmission::user_text(format!("local-{id}"), "关联前崩溃");
        draft.input.flow_id = Some(id);
        ledger.append(Event::Inbox(InboxEvent::Submitted { id, draft }));
        ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![id] }));
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::StepStarted { turn: 1, step: 1 });
        ledger.append(Event::Inbox(InboxEvent::StepOpened));
        ledger.append(Event::User("关联前崩溃".to_string()));
        old_id = id;
    }

    let mut agent = Agent::new(Box::new(ScriptedModel::new(vec![Ok(final_reply("答新"))])))
        .sleeper(Box::new(NoSleep))
        .journal(&path, "recovery")
        .unwrap();
    assert_eq!(agent.run("新任务").await, RunOutcome::Completed);

    let settled: Vec<_> = agent
        .session
        .history()
        .records()
        .iter()
        .filter_map(|r| match &r.event {
            Event::Inbox(InboxEvent::Settled {
                id,
                outcome,
                entry_seq,
            }) if *id == old_id => Some((outcome.clone(), *entry_seq)),
            _ => None,
        })
        .collect();
    assert_eq!(
        settled.len(),
        1,
        "缺关联的已开步提交也应补一条结算: {settled:?}"
    );
    assert!(
        matches!(&settled[0].0, SettleOutcome::Unanswered { reason } if reason == "interrupted"),
        "实际结算: {:?}",
        settled[0].0
    );
    assert_eq!(settled[0].1, None, "没有 EntryLinked 时不得编造关联序号");

    let user_texts: Vec<_> = agent
        .session
        .history()
        .records()
        .iter()
        .filter_map(|r| match &r.event {
            Event::User(text) => Some(text.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        user_texts,
        vec!["关联前崩溃", "新任务"],
        "旧 User 保留且不重复入账"
    );

    let _ = std::fs::remove_file(&path);
}

// ---------- 007-S1：外部 steer 与 turn 同批认领 / 入账 / 结算 ----------

fn ledger_user_texts(agent: &Agent) -> Vec<String> {
    agent
        .session
        .history()
        .records()
        .iter()
        .filter_map(|r| match &r.event {
            Event::User(text) => Some(text.clone()),
            Event::UserParts { text, .. } => Some(text.clone()),
            _ => None,
        })
        .collect()
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn queued_steer_claims_with_turn_links_entries_and_settles_together() {
    use fasthi_loop::inbox_flow::FlowStatus;
    use fasthi_loop::store::SettleOutcome;

    let path = temp_journal("steer-batch");
    let model = ScriptedModel::new(vec![Ok(final_reply("好的"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .journal(path.clone(), "steer-batch")
        .unwrap();

    let main_id = agent
        .enqueue(Turn::new("主任务").request_id("main"))
        .unwrap();
    let steer_id = agent
        .enqueue(Turn::new("补充插话").steer().request_id("s1"))
        .unwrap();

    let outcome = agent.run_pending().await;
    assert!(matches!(outcome, RunOutcome::Completed));
    assert_eq!(model.calls(), 1, "turn 与同批 steer 只发起一次模型请求");
    assert_eq!(
        ledger_user_texts(&agent),
        vec!["主任务".to_string(), "补充插话".to_string()],
        "主输入先入账，steer 作为本步补充随后入账"
    );

    let flow = agent.session.history().inbox_flow().unwrap();
    for (rid, id) in [("main", main_id), ("s1", steer_id)] {
        let sub = flow.submissions.get(&id).expect(rid);
        assert!(
            matches!(&sub.status, FlowStatus::Settled(SettleOutcome::Answered)),
            "{rid} 应随 turn 结束结算为 Answered，实际 {:?}",
            sub.status
        );
        assert!(sub.entry_seq.is_some(), "{rid} 应关联 User 条目序号");
    }
    assert_ne!(
        flow.submissions[&main_id].entry_seq, flow.submissions[&steer_id].entry_seq,
        "两条输入关联到不同 User 条目"
    );

    // 重开后已结算提交不重放、不重复入账、不调用模型。
    drop(agent);
    let replay = ScriptedModel::new(vec![]);
    let mut reopened = Agent::new(Box::new(replay.clone()))
        .journal(path.clone(), "steer-batch")
        .unwrap();
    let again = reopened.run_pending().await;
    assert!(matches!(again, RunOutcome::Completed));
    assert_eq!(replay.calls(), 0);
    assert_eq!(ledger_user_texts(&reopened).len(), 2);

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
struct RejectFirstAdmission {
    reject_next: bool,
}

#[cfg(feature = "jsonl")]
impl fasthi_loop::ports::Admission for RejectFirstAdmission {
    fn check(&mut self, _inputs: &[String]) -> Result<(), String> {
        if self.reject_next {
            self.reject_next = false;
            Err("首次准入拒绝".to_string())
        } else {
            Ok(())
        }
    }
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn steer_returned_before_open_then_withdrawn_leaves_turn_to_run() {
    use fasthi_loop::inbox_flow::FlowStatus;
    use fasthi_loop::store::SettleOutcome;

    let path = temp_journal("steer-return");
    let model = ScriptedModel::new(vec![Ok(final_reply("完成"))]);
    let mut agent = Agent::new(Box::new(model.clone()))
        .admission(Box::new(RejectFirstAdmission { reject_next: true }))
        .journal(path.clone(), "steer-return")
        .unwrap();

    agent
        .enqueue(Turn::new("主任务").request_id("main"))
        .unwrap();
    agent
        .enqueue(Turn::new("待撤插话").steer().request_id("s1"))
        .unwrap();

    let blocked = agent.run_pending().await;
    assert!(matches!(blocked, RunOutcome::Blocked { .. }));
    assert_eq!(model.calls(), 0, "准入拒绝不得调用模型");
    assert!(
        ledger_user_texts(&agent).is_empty(),
        "开步前拒绝不得写入任何 User"
    );

    let flow = agent.session.history().inbox_flow().unwrap();
    let main_id = flow.id_for_request("main").unwrap();
    let steer_id = flow.id_for_request("s1").unwrap();
    assert!(matches!(
        flow.submissions[&main_id].status,
        FlowStatus::Queued
    ));
    assert!(matches!(
        flow.submissions[&steer_id].status,
        FlowStatus::Queued
    ));

    // 步前退回后显式撤回 steer；准入已放行，再次驱动只跑主 turn。
    assert!(agent.withdraw_queued("s1").unwrap());
    let outcome = agent.run_pending().await;
    assert!(matches!(outcome, RunOutcome::Completed));
    assert_eq!(model.calls(), 1);
    assert_eq!(
        ledger_user_texts(&agent),
        vec!["主任务".to_string()],
        "被撤回的 steer 不入账"
    );

    let flow = agent.session.history().inbox_flow().unwrap();
    assert!(matches!(
        flow.submissions[&main_id].status,
        FlowStatus::Settled(SettleOutcome::Answered)
    ));
    assert!(matches!(
        flow.submissions[&steer_id].status,
        FlowStatus::Settled(SettleOutcome::Unanswered { ref reason })
            if reason == "aborted"
    ));

    let _ = std::fs::remove_file(&path);
}

/// 首次模型调用期间经运行中 steer 句柄投递插话，其余请求委托给脚本模型。
#[cfg(any(feature = "jsonl", feature = "task-runtime"))]
#[derive(Clone)]
struct SteerOnFirstCall {
    handle: SteerHandle,
    inner: ScriptedModel,
    text: String,
    rid: String,
    /// 首次调用时用同一 request_id 再投一条，验证跨线程重复投递幂等。
    duplicate_same_id: bool,
    /// 投到 next-turn 而非 next-step，用于验证 task 的 turn 快照边界。
    follow_up: bool,
    fired: Cell<bool>,
}

#[cfg(any(feature = "jsonl", feature = "task-runtime"))]
impl SteerOnFirstCall {
    fn new(
        handle: SteerHandle,
        text: &str,
        rid: &str,
        steps: Vec<Result<AssistantReply, ModelError>>,
    ) -> Self {
        Self {
            handle,
            inner: ScriptedModel::new(steps),
            text: text.to_string(),
            rid: rid.to_string(),
            duplicate_same_id: false,
            follow_up: false,
            fired: Cell::new(false),
        }
    }

    #[cfg(feature = "jsonl")]
    fn duplicate(mut self) -> Self {
        self.duplicate_same_id = true;
        self
    }

    #[cfg(feature = "task-runtime")]
    fn into_follow_up(mut self) -> Self {
        self.follow_up = true;
        self
    }

    fn calls(&self) -> usize {
        self.inner.calls()
    }
}

#[cfg(any(feature = "jsonl", feature = "task-runtime"))]
impl Model for SteerOnFirstCall {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        if !self.fired.get() {
            self.fired.set(true);
            let turn = Turn::new(self.text.clone()).request_id(self.rid.clone());
            let turn = if self.follow_up { turn } else { turn.steer() };
            self.handle.send(turn);
            if self.duplicate_same_id {
                // 同 rid 但不同文本：以首次提交为准，第二条不得入账。
                self.handle.send(
                    Turn::new("重复提交不应保留")
                        .steer()
                        .request_id(self.rid.clone()),
                );
            }
        }
        self.inner.stream(request, cancel)
    }
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn steer_during_overflow_compaction_enters_retry_request_without_next_step() {
    use fasthi_loop::inbox_flow::FlowStatus;
    use fasthi_loop::store::SettleOutcome;

    let path = temp_journal("steer-before-retry");
    let handle = SteerHandle::default();
    let model = SteerOnFirstCall::new(
        handle.clone(),
        "压缩期补充",
        "live-retry",
        vec![
            Err(ModelError::new(ErrorCode::ContextTooLong, "context length")),
            Ok(final_reply("合并回答")),
        ],
    );
    let forced = Rc::new(Cell::new(0u32));
    let mut agent = Agent::new(Box::new(model.clone()))
        .compactor(Box::new(OverflowCompactor {
            forced: forced.clone(),
        }))
        .sleeper(Box::new(NoSleep))
        .steer_bus(handle)
        .journal(path.clone(), "steer-before-retry")
        .unwrap();

    let main_id = agent
        .enqueue(Turn::new("主任务").request_id("main"))
        .unwrap();
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 2, "第二次是压缩后的同一步重试");
    assert_eq!(forced.get(), 1);
    assert_eq!(
        ledger_user_texts(&agent),
        vec!["主任务".to_string(), "压缩期补充".to_string()]
    );
    let step_count = agent
        .session
        .history()
        .records()
        .iter()
        .filter(|record| matches!(record.event, Event::StepStarted { .. }))
        .count();
    assert_eq!(step_count, 1, "不得为这条 steer 另开下一步");

    let seen = model.inner.seen.borrow();
    assert!(seen[1]
        .messages
        .iter()
        .any(|message| matches!(message, Msg::Summary(text) if text == "旧对话摘要")));
    assert!(seen[1].messages.iter().any(|message| match message {
        Msg::User(text) => text.contains("压缩期补充"),
        Msg::UserParts { text, .. } => text.contains("压缩期补充"),
        _ => false,
    }));

    let flow = agent.session.history().inbox_flow().unwrap();
    let live_id = flow.id_for_request("live-retry").unwrap();
    for id in [main_id, live_id] {
        let submission = &flow.submissions[&id];
        assert!(
            matches!(
                submission.status,
                FlowStatus::Settled(SettleOutcome::Answered)
            ),
            "{:?}",
            submission.status
        );
        assert!(submission.entry_seq.is_some());
        assert_eq!(submission.turn, Some(1));
    }

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn live_steer_between_tool_steps_enters_next_request_and_settles_with_turn() {
    use fasthi_loop::inbox_flow::FlowStatus;
    use fasthi_loop::store::SettleOutcome;

    let path = temp_journal("steer-live-tool");
    let handle = SteerHandle::default();
    let model = SteerOnFirstCall::new(
        handle.clone(),
        "运行中补充",
        "live1",
        vec![
            Ok(call_reply("c1", "count_lines", r#"{"path":"a.txt"}"#)),
            Ok(final_reply("收尾")),
        ],
    );
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .sleeper(Box::new(NoSleep))
        .steer_bus(handle)
        .journal(path.clone(), "steer-live-tool")
        .unwrap();

    let main_id = agent
        .enqueue(Turn::new("主任务").request_id("main"))
        .unwrap();
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(
        model.calls(),
        2,
        "工具后续步发起第二次请求，插话在其之前并入"
    );

    assert_eq!(
        ledger_user_texts(&agent),
        vec!["主任务".to_string(), "运行中补充".to_string()],
        "插话在第二步入账一次"
    );

    // 第二次请求（工具结果之后）的投影必须包含运行中插话。
    let has_steer = {
        let seen = model.inner.seen.borrow();
        seen[1].messages.iter().any(|m| match m {
            Msg::User(text) => text.contains("运行中补充"),
            Msg::UserParts { text, .. } => text.contains("运行中补充"),
            _ => false,
        })
    };
    assert!(has_steer, "第二步模型请求应包含运行中插话");

    let flow = agent.session.history().inbox_flow().unwrap();
    let live_id = flow.id_for_request("live1").unwrap();
    for (rid, id) in [("main", main_id), ("live1", live_id)] {
        let sub = flow.submissions.get(&id).expect(rid);
        assert!(
            matches!(&sub.status, FlowStatus::Settled(SettleOutcome::Answered)),
            "{rid} 应随同一轮结束结算，实际 {:?}",
            sub.status
        );
        assert!(sub.entry_seq.is_some(), "{rid} 应关联 User 条目");
    }
    assert_ne!(
        flow.submissions[&main_id].entry_seq,
        flow.submissions[&live_id].entry_seq
    );

    // 重开后已结算输入不重放、不重复调用模型。
    drop(agent);
    let replay = ScriptedModel::new(vec![]);
    let mut reopened = Agent::new(Box::new(replay.clone()))
        .journal(path.clone(), "steer-live-tool")
        .unwrap();
    assert_eq!(reopened.run_pending().await, RunOutcome::Completed);
    assert_eq!(replay.calls(), 0);
    assert_eq!(ledger_user_texts(&reopened).len(), 2);

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn steer_arriving_on_final_call_waits_for_next_drain_boundary_and_dedupes() {
    use fasthi_loop::inbox_flow::FlowStatus;
    use fasthi_loop::store::SettleOutcome;

    // 插话在主 turn 唯一一次（最终）模型调用期间到达：当前轮已到 End，不强行把
    // Completed 改成续步；意图在 turn 结束后的 drain 安全点落账，并由同一次
    // run_pending 的下一轮（空闲 steer 开轮）认领执行，不静默丢失。
    let path = temp_journal("steer-final-boundary");
    let handle = SteerHandle::default();
    let model = SteerOnFirstCall::new(
        handle.clone(),
        "末轮插话",
        "live1",
        vec![Ok(final_reply("主回答")), Ok(final_reply("插话回答"))],
    )
    .duplicate();
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .steer_bus(handle)
        .journal(path.clone(), "steer-final-boundary")
        .unwrap();

    let main_id = agent
        .enqueue(Turn::new("主任务").request_id("main"))
        .unwrap();
    assert_eq!(agent.run_pending().await, RunOutcome::Completed);
    assert_eq!(model.calls(), 2, "末轮插话由紧随的下一 drain 批次处理");

    assert_eq!(
        ledger_user_texts(&agent),
        vec!["主任务".to_string(), "末轮插话".to_string()],
        "重复 request_id 只保留首次提交文本"
    );

    let flow = agent.session.history().inbox_flow().unwrap();
    let live_id = flow.id_for_request("live1").unwrap();
    for (rid, id) in [("main", main_id), ("live1", live_id)] {
        assert!(
            matches!(
                flow.submissions[&id].status,
                FlowStatus::Settled(SettleOutcome::Answered)
            ),
            "{rid} 应为 Answered，实际 {:?}",
            flow.submissions[&id].status
        );
    }
    let live_count = flow
        .submissions
        .values()
        .filter(|s| s.request_id == "live1")
        .count();
    assert_eq!(live_count, 1, "相同 request_id 不得产生第二条提交");

    let _ = std::fs::remove_file(&path);
}

/// 第 `reject_at` 次准入检查（从 1 计数）拒绝，其余放行；用于卡在工具后续步之前。
#[cfg(feature = "jsonl")]
struct RejectNthAdmission {
    reject_at: usize,
    calls: Cell<usize>,
}

#[cfg(feature = "jsonl")]
impl fasthi_loop::ports::Admission for RejectNthAdmission {
    fn check(&mut self, _inputs: &[String]) -> Result<(), String> {
        let n = self.calls.get() + 1;
        self.calls.set(n);
        if n == self.reject_at {
            Err(format!("第 {n} 步准入拒绝"))
        } else {
            Ok(())
        }
    }
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn opened_turn_settles_when_later_step_blocked_while_new_steer_returns_to_queue() {
    use fasthi_loop::inbox_flow::FlowStatus;
    use fasthi_loop::store::SettleOutcome;

    // 第一步是工具调用（已开步、工具已执行）；第一次模型调用期间经句柄投递一条 steer。
    // 第二步准入拒绝：旧的已开步主提交不能悬挂到重开，应在运行期当场结算 blocked；
    // 第二步才认领、尚未开步的 steer 则整批退回 Queued 且不写 User，可撤回。
    let path = temp_journal("steer-midblock");
    let handle = SteerHandle::default();
    let model = SteerOnFirstCall::new(
        handle.clone(),
        "工具后插话",
        "s1",
        vec![Ok(call_reply("c1", "count_lines", r#"{"path":"a.txt"}"#))],
    );
    let mut agent = Agent::new(Box::new(model.clone()))
        .tool(Box::new(CountLines))
        .sleeper(Box::new(NoSleep))
        .admission(Box::new(RejectNthAdmission {
            reject_at: 2,
            calls: Cell::new(0),
        }))
        .steer_bus(handle)
        .journal(path.clone(), "steer-midblock")
        .unwrap();

    let main_id = agent
        .enqueue(Turn::new("主任务").request_id("main"))
        .unwrap();
    let outcome = agent.run_pending().await;
    assert!(
        matches!(outcome, RunOutcome::Blocked { .. }),
        "第二步准入拒绝应结束本轮，实际 {outcome:?}"
    );
    assert_eq!(model.calls(), 1, "收尾模型请求被准入拦截，不再调用模型");

    let flow = agent.session.history().inbox_flow().unwrap();
    let main = flow.submissions.get(&main_id).expect("主提交存在");
    assert!(
        matches!(
            &main.status,
            FlowStatus::Settled(SettleOutcome::Unanswered { reason }) if reason == "blocked"
        ),
        "已开步主提交应在步前拒绝时当场结算 blocked，实际 {:?}",
        main.status
    );
    assert!(main.entry_seq.is_some(), "主 User 已入账并关联 entry");

    let steer_id = flow.id_for_request("s1").expect("steer 已提交");
    assert!(
        matches!(flow.submissions[&steer_id].status, FlowStatus::Queued),
        "尚未开步的新 steer 应退回 Queued，实际 {:?}",
        flow.submissions[&steer_id].status
    );
    assert_eq!(
        ledger_user_texts(&agent),
        vec!["主任务".to_string()],
        "被拦在开步前的 steer 不得写入 User"
    );
    assert!(
        agent.withdraw_queued("s1").unwrap(),
        "退回 Queued 的 steer 应可撤回"
    );

    let _ = std::fs::remove_file(&path);
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn steer_claimed_before_compaction_retry_is_returned_when_late_admission_blocks() {
    use fasthi_loop::inbox_flow::FlowStatus;
    use fasthi_loop::store::SettleOutcome;

    let path = temp_journal("steer-retry-blocked");
    let handle = SteerHandle::default();
    let model = SteerOnFirstCall::new(
        handle.clone(),
        "压缩期被拒插话",
        "s1",
        vec![Err(ModelError::new(
            ErrorCode::ContextTooLong,
            "context length",
        ))],
    );
    let forced = Rc::new(Cell::new(0u32));
    let mut agent = Agent::new(Box::new(model.clone()))
        .compactor(Box::new(OverflowCompactor {
            forced: forced.clone(),
        }))
        .sleeper(Box::new(NoSleep))
        .admission(Box::new(RejectNthAdmission {
            reject_at: 2,
            calls: Cell::new(0),
        }))
        .steer_bus(handle)
        .journal(path.clone(), "steer-retry-blocked")
        .unwrap();

    let main_id = agent
        .enqueue(Turn::new("主任务").request_id("main"))
        .unwrap();
    let outcome = agent.run_pending().await;
    assert!(matches!(outcome, RunOutcome::Blocked { .. }), "{outcome:?}");
    assert_eq!(model.calls(), 1, "准入拒绝后不得发起压缩重试");
    assert_eq!(forced.get(), 1);

    let flow = agent.session.history().inbox_flow().unwrap();
    assert!(matches!(
        flow.submissions[&main_id].status,
        FlowStatus::Settled(SettleOutcome::Unanswered { ref reason }) if reason == "blocked"
    ));
    let steer_id = flow.id_for_request("s1").unwrap();
    assert!(
        matches!(flow.submissions[&steer_id].status, FlowStatus::Queued),
        "晚到批次尚未开步，应整批退回，实际 {:?}",
        flow.submissions[&steer_id].status
    );
    assert_eq!(ledger_user_texts(&agent), vec!["主任务".to_string()]);
    assert!(agent.withdraw_queued("s1").unwrap());

    let _ = std::fs::remove_file(&path);
}

/// 在指定 steer 的 Claimed 已落账、StepOpened 尚未写入时触发取消。
#[cfg(feature = "jsonl")]
struct CancelOnLateSteerClaim {
    cancel: CancelToken,
    fired: bool,
}

#[cfg(feature = "jsonl")]
impl fasthi_loop::ports::LoopSink for CancelOnLateSteerClaim {
    fn on_inbox_changed(
        &mut self,
        flow: &fasthi_loop::inbox_flow::InboxFlow,
        _changed_ids: &[u64],
    ) {
        if self.fired {
            return;
        }
        let claimed = flow.submissions.values().any(|submission| {
            submission.request_id == "s1"
                && matches!(
                    submission.status,
                    fasthi_loop::inbox_flow::FlowStatus::Claimed { opened: false }
                )
        });
        if claimed {
            self.fired = true;
            self.cancel.cancel();
        }
    }
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn late_steer_claimed_then_cancelled_before_open_is_returned_to_queue() {
    use fasthi_loop::inbox_flow::FlowStatus;
    use fasthi_loop::store::SettleOutcome;

    let path = temp_journal("steer-retry-cancelled");
    let handle = SteerHandle::default();
    let model = SteerOnFirstCall::new(
        handle.clone(),
        "压缩期取消插话",
        "s1",
        vec![
            Err(ModelError::new(ErrorCode::ContextTooLong, "context length")),
            Ok(final_reply("取消后不应发起重试")),
        ],
    );
    let forced = Rc::new(Cell::new(0u32));
    let cancel = CancelToken::default();
    let mut agent = Agent::new(Box::new(model.clone()))
        .cancel_token(cancel.clone())
        .loop_sink(Box::new(CancelOnLateSteerClaim {
            cancel,
            fired: false,
        }))
        .compactor(Box::new(OverflowCompactor {
            forced: forced.clone(),
        }))
        .sleeper(Box::new(NoSleep))
        .steer_bus(handle)
        .journal(path.clone(), "steer-retry-cancelled")
        .unwrap();

    let main_id = agent
        .enqueue(Turn::new("主任务").request_id("main"))
        .unwrap();
    let outcome = agent.run_pending().await;
    assert!(
        matches!(outcome, RunOutcome::Aborted { .. }),
        "晚到认领后取消应结束本轮，实际 {outcome:?}"
    );
    assert_eq!(model.calls(), 1, "取消后不得发起压缩重试");
    assert_eq!(forced.get(), 1);

    let flow = agent.session.history().inbox_flow().unwrap();
    assert!(matches!(
        flow.submissions[&main_id].status,
        FlowStatus::Settled(SettleOutcome::Unanswered { ref reason }) if reason == "aborted"
    ));
    let steer_id = flow.id_for_request("s1").unwrap();
    assert!(
        matches!(flow.submissions[&steer_id].status, FlowStatus::Queued),
        "新认领但未开步的 steer 应退回 Queued，实际 {:?}",
        flow.submissions[&steer_id].status
    );
    assert_eq!(
        ledger_user_texts(&agent),
        vec!["主任务".to_string()],
        "退回的 steer 不得写 User 或进入重试请求"
    );
    assert!(agent.withdraw_queued("s1").unwrap());

    let _ = std::fs::remove_file(&path);
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[tokio::test]
async fn agent_drain_task_recovers_running_claim_and_persists_terminal_outcome() {
    let journal_path = temp_journal("agent-task-drain");
    let db_path = journal_path.with_extension("agent-tasks.sqlite");

    // 只持久化 Queued 输入，再把 task 推成 Running，模拟“认领后、执行前”崩溃。
    let enqueue_model = ScriptedModel::new(vec![]);
    let mut agent = Agent::new(Box::new(enqueue_model))
        .sleeper(Box::new(NoSleep))
        .journal(&journal_path, "task-enqueue")
        .unwrap();
    agent.enqueue(Turn::new("由持久任务驱动")).unwrap();
    drop(agent);

    {
        let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
        let mut tasks = TaskTable::open(&mut store).unwrap();
        tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
        tasks
            .transact(&mut store, |table| {
                table.add_pending_kind("agent-1", AGENT_DRAIN_KIND, None, false);
            })
            .unwrap();
        let claimed = tasks
            .transact(&mut store, |table| table.reserve_next(0))
            .unwrap();
        assert_eq!(claimed.map(|task| task.id).as_deref(), Some("agent-1"));
    }

    let model = ScriptedModel::new(vec![Ok(final_reply("任务完成"))]);
    let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
    assert_eq!(tasks.get("agent-1").unwrap().restarts, 1);
    let agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&journal_path, "task-recover")
        .unwrap();
    let mut executor = AgentDrainExecutor::new(agent);

    let report = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
        .await
        .unwrap();
    assert_eq!(report.reserved, 1);
    assert_eq!(report.receipts, 1);
    assert_eq!(model.calls(), 1);
    assert_eq!(tasks.get("agent-1").unwrap().status, TaskStatus::Terminal);
    assert!(matches!(
        tasks.get("agent-1").unwrap().outcome.as_ref(),
        Some(TaskOutcome::Completed { result }) if result["end"] == "completed"
    ));

    let second = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
        .await
        .unwrap();
    assert_eq!(second.reserved, 0);
    assert_eq!(model.calls(), 1, "成功回执后的 terminal task 不得重跑");
    drop(executor);
    drop(tasks);
    drop(store);

    let mut reopened_store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
    let reopened = TaskTable::open(&mut reopened_store).unwrap();
    let record = reopened.get("agent-1").unwrap();
    assert_eq!(record.status, TaskStatus::Terminal);
    assert!(matches!(
        record.outcome,
        Some(TaskOutcome::Completed { .. })
    ));

    let _ = std::fs::remove_file(&journal_path);
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-wal", db_path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db_path.display()));
}

#[cfg(feature = "task-runtime")]
#[tokio::test]
async fn agent_task_keeps_follow_up_arriving_during_run_for_the_next_task() {
    let handle = SteerHandle::default();
    let model = SteerOnFirstCall::new(
        handle.clone(),
        "运行中新增后续",
        "late-turn",
        vec![Ok(final_reply("第一条完成")), Ok(final_reply("第二条完成"))],
    )
    .into_follow_up();
    let mut agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .steer_bus(handle);
    agent
        .enqueue(Turn::new("固定第一条").request_id("fixed-1"))
        .unwrap();
    let mut executor = AgentDrainExecutor::new(agent);
    let mut store = fasthi_loop::store::MemoryStore::new();
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
    tasks
        .transact(&mut store, |table| {
            table.add_pending_kind("agent-1", AGENT_DRAIN_KIND, None, false);
        })
        .unwrap();

    let first = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
        .await
        .unwrap();
    assert_eq!(first.reserved, 1);
    assert_eq!(model.calls(), 1);
    assert_eq!(
        queued_turn_texts(executor.agent()),
        vec!["运行中新增后续".to_string()]
    );
    assert_eq!(
        ledger_user_texts(executor.agent()),
        vec!["固定第一条".to_string()]
    );
    let first_record = tasks.get("agent-1").unwrap();
    assert!(matches!(
        first_record.outcome.as_ref(),
        Some(TaskOutcome::Completed { result })
            if result["request_ids"] == serde_json::json!(["fixed-1"])
    ));

    tasks
        .transact(&mut store, |table| {
            table.add_pending_kind("agent-2", AGENT_DRAIN_KIND, None, false);
        })
        .unwrap();
    let second = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
        .await
        .unwrap();
    assert_eq!(second.reserved, 1);
    assert_eq!(model.calls(), 2);
    assert!(queued_turn_texts(executor.agent()).is_empty());
    assert_eq!(
        ledger_user_texts(executor.agent()),
        vec!["固定第一条".to_string(), "运行中新增后续".to_string()]
    );
    let second_record = tasks.get("agent-2").unwrap();
    assert!(matches!(
        second_record.outcome.as_ref(),
        Some(TaskOutcome::Completed { result })
            if result["request_ids"] == serde_json::json!(["late-turn"])
    ));
}

#[cfg(feature = "task-runtime")]
#[tokio::test]
async fn agent_task_rejects_invalid_bind_before_calling_model() {
    let model = ScriptedModel::new(vec![]);
    let agent = Agent::new(Box::new(model.clone())).sleeper(Box::new(NoSleep));
    let mut executor = AgentDrainExecutor::new(agent);
    let mut store = fasthi_loop::store::MemoryStore::new();
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
    let cases = [
        (
            "wrong-phase",
            serde_json::json!({"phase": "poll"}),
            "不是 phase=bind",
        ),
        (
            "unknown-turn",
            serde_json::json!({"phase": "bind", "turn_ids": [999]}),
            "不在当前 Agent 账本投影",
        ),
        (
            "duplicate-turn",
            serde_json::json!({"phase": "bind", "turn_ids": [1, 1]}),
            "含重复 id",
        ),
        (
            "invalid-id",
            serde_json::json!({"phase": "bind", "turn_ids": ["1"]}),
            "必须全是无符号整数",
        ),
    ];
    tasks
        .transact(&mut store, |table| {
            for (id, checkpoint, _) in &cases {
                table.add_pending_kind(*id, AGENT_DRAIN_KIND, None, false);
                table.get_mut(id).unwrap().checkpoint = Some(checkpoint.clone());
            }
        })
        .unwrap();

    let report = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
        .await
        .unwrap();
    assert_eq!(report.reserved, cases.len());
    assert_eq!(report.receipts, cases.len());
    assert_eq!(model.calls(), 0);
    for (id, _, message) in cases {
        let record = tasks.get(id).unwrap();
        assert_eq!(record.status, TaskStatus::Terminal);
        let Some(TaskOutcome::Failed { error, .. }) = record.outcome.as_ref() else {
            panic!("{id} 应为失败回执：{:?}", record.outcome);
        };
        assert!(error.message.contains(message), "{error:?}");
        assert_eq!(error.detail.as_ref().unwrap()["code"], "InvalidRequest");
    }
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[tokio::test]
async fn agent_task_input_enqueue_survives_bind_checkpoint_retry() {
    let journal_path = temp_journal("agent-task-input-bind-retry");
    let db_path = journal_path.with_extension("agent-tasks.sqlite");
    let task_id = "agent-input-retry";

    {
        let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
        let mut tasks = TaskTable::open(&mut store).unwrap();
        tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
        tasks
            .transact(&mut store, |table| {
                table.add_pending_kind(task_id, AGENT_DRAIN_KIND, None, false);
                table.get_mut(task_id).unwrap().input =
                    serde_json::json!({"text": "任务输入只入账一次"});
            })
            .unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER reject_input_first_bind
             BEFORE UPDATE ON tasks
             WHEN json_extract(NEW.record_json, '$.checkpoint.phase') = 'bind'
               AND json_extract(OLD.record_json, '$.checkpoint') IS NULL
             BEGIN
                 SELECT RAISE(ABORT, 'forced input bind failure');
             END;",
        )
        .unwrap();
    }

    let first_model = ScriptedModel::new(vec![Ok(final_reply("不应在绑定前执行"))]);
    let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
    let agent = Agent::new(Box::new(first_model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&journal_path, "input-bind-first")
        .unwrap();
    let mut executor = AgentDrainExecutor::new(agent);
    let first = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0)).await;
    assert!(first.is_err(), "bind 写失败必须向上返回");
    assert_eq!(first_model.calls(), 0);
    assert_eq!(
        queued_turn_texts(executor.agent()),
        vec!["任务输入只入账一次".to_string()]
    );
    drop(executor);
    drop(tasks);
    drop(store);

    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch("DROP TRIGGER reject_input_first_bind;")
            .unwrap();
    }

    let retry_model = ScriptedModel::new(vec![Ok(final_reply("重试完成"))]);
    let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
    assert_eq!(tasks.get(task_id).unwrap().restarts, 1);
    let agent = Agent::new(Box::new(retry_model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&journal_path, "input-bind-retry")
        .unwrap();
    let mut executor = AgentDrainExecutor::new(agent);
    let retry = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(1))
        .await
        .unwrap();
    assert_eq!(retry.reserved, 1);
    assert_eq!(retry.receipts, 1);
    assert_eq!(retry_model.calls(), 1);
    assert_eq!(
        ledger_user_texts(executor.agent()),
        vec!["任务输入只入账一次".to_string()],
        "重试的确定性 request_id 必须复用首次提交"
    );
    let record = tasks.get(task_id).unwrap();
    assert_eq!(record.status, TaskStatus::Terminal);
    assert!(matches!(
        record.outcome.as_ref(),
        Some(TaskOutcome::Completed { result })
            if result["request_ids"] == serde_json::json!(["fasthi-agent-task-input:agent-input-retry"])
    ));

    drop(executor);
    drop(tasks);
    drop(store);
    let _ = std::fs::remove_file(&journal_path);
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-wal", db_path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db_path.display()));
}

#[cfg(feature = "task-runtime")]
#[tokio::test]
async fn agent_task_input_rejects_request_id_collision() {
    let model = ScriptedModel::new(vec![Ok(final_reply("不应执行错误输入"))]);
    let mut agent = Agent::new(Box::new(model.clone())).sleeper(Box::new(NoSleep));
    agent
        .enqueue(Turn::new("外部先占").request_id("fasthi-agent-task-input:agent-input-collision"))
        .unwrap();
    let mut executor = AgentDrainExecutor::new(agent);
    let mut store = fasthi_loop::store::MemoryStore::new();
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
    tasks
        .transact(&mut store, |table| {
            table.add_pending_kind("agent-input-collision", AGENT_DRAIN_KIND, None, false);
            table.get_mut("agent-input-collision").unwrap().input =
                serde_json::json!({"text": "任务期望输入"});
        })
        .unwrap();

    let report = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
        .await
        .unwrap();
    assert_eq!(report.receipts, 1);
    assert_eq!(model.calls(), 0, "request_id 碰撞不得执行首次占用者的文本");
    assert_eq!(
        queued_turn_texts(executor.agent()),
        vec!["外部先占".to_string()]
    );
    let record = tasks.get("agent-input-collision").unwrap();
    let Some(TaskOutcome::Failed { error, .. }) = record.outcome.as_ref() else {
        panic!("碰撞应使 task 失败：{record:?}");
    };
    assert!(error.message.contains("幂等提交不匹配"), "{error:?}");
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[tokio::test]
async fn agent_task_bind_checkpoint_failure_blocks_model_and_complete() {
    let journal_path = temp_journal("agent-task-bind-failure");
    let db_path = journal_path.with_extension("agent-tasks.sqlite");

    let enqueue_model = ScriptedModel::new(vec![]);
    let mut agent = Agent::new(Box::new(enqueue_model))
        .sleeper(Box::new(NoSleep))
        .journal(&journal_path, "bind-failure-enqueue")
        .unwrap();
    agent
        .enqueue(Turn::new("绑定失败不能执行").request_id("bind-failure-1"))
        .unwrap();
    drop(agent);

    {
        let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
        let mut tasks = TaskTable::open(&mut store).unwrap();
        tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
        tasks
            .transact(&mut store, |table| {
                table.add_pending_kind("agent-bind-failure", AGENT_DRAIN_KIND, None, false);
            })
            .unwrap();
    }

    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER reject_first_agent_bind
             BEFORE UPDATE ON tasks
             WHEN json_extract(NEW.record_json, '$.checkpoint.phase') = 'bind'
               AND json_extract(OLD.record_json, '$.checkpoint') IS NULL
             BEGIN
                 SELECT RAISE(ABORT, 'forced bind checkpoint failure');
             END;",
        )
        .unwrap();
    }

    let model = ScriptedModel::new(vec![Ok(final_reply("不应执行"))]);
    let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
    let agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&journal_path, "bind-failure-first-run")
        .unwrap();
    let mut executor = AgentDrainExecutor::new(agent);

    let result = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0)).await;
    assert!(result.is_err(), "bind 写失败必须阻止最终回执");
    assert_eq!(model.calls(), 0, "bind 持久化前不得调用模型");
    assert!(ledger_user_texts(executor.agent()).is_empty());
    assert_eq!(
        queued_turn_texts(executor.agent()),
        vec!["绑定失败不能执行".to_string()],
        "未认领 turn 必须保持 Queued"
    );
    let record = tasks.get("agent-bind-failure").unwrap();
    assert_eq!(record.status, TaskStatus::Running);
    assert_eq!(record.attempt, 1);
    assert_eq!(record.checkpoint, None);
    assert!(record.outcome.is_none());
    drop(executor);
    drop(tasks);
    drop(store);

    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let (status, checkpoint, outcome): (String, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT json_extract(record_json, '$.status'),
                        json_extract(record_json, '$.checkpoint'),
                        json_extract(record_json, '$.outcome')
                 FROM tasks WHERE id = 'agent-bind-failure'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(status, "running");
        assert_eq!(checkpoint, None);
        assert_eq!(outcome, None);
        conn.execute_batch("DROP TRIGGER reject_first_agent_bind;")
            .unwrap();
    }

    let retry_model = ScriptedModel::new(vec![Ok(final_reply("恢复后执行"))]);
    let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
    assert_eq!(tasks.get("agent-bind-failure").unwrap().restarts, 1);
    let agent = Agent::new(Box::new(retry_model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&journal_path, "bind-failure-retry")
        .unwrap();
    let mut retry_executor = AgentDrainExecutor::new(agent);
    let report = drain_ready(
        &mut tasks,
        &mut store,
        &mut retry_executor,
        &FakeClock::new(1),
    )
    .await
    .unwrap();
    assert_eq!(report.reserved, 1);
    assert_eq!(report.receipts, 1);
    assert_eq!(retry_model.calls(), 1);
    assert_eq!(
        ledger_user_texts(retry_executor.agent()),
        vec!["绑定失败不能执行"]
    );
    let record = tasks.get("agent-bind-failure").unwrap();
    assert_eq!(record.status, TaskStatus::Terminal);
    assert!(record.checkpoint.is_none());
    assert!(matches!(
        record.outcome.as_ref(),
        Some(TaskOutcome::Completed { result })
            if result["request_ids"] == serde_json::json!(["bind-failure-1"])
    ));

    drop(retry_executor);
    drop(tasks);
    drop(store);
    let _ = std::fs::remove_file(&journal_path);
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-wal", db_path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db_path.display()));
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[tokio::test]
async fn agent_task_lost_terminal_receipt_reuses_turn_bind_on_retry() {
    let journal_path = temp_journal("agent-task-lost-receipt");
    let db_path = journal_path.with_extension("agent-tasks.sqlite");

    let enqueue_model = ScriptedModel::new(vec![]);
    let mut agent = Agent::new(Box::new(enqueue_model))
        .sleeper(Box::new(NoSleep))
        .journal(&journal_path, "lost-receipt-enqueue")
        .unwrap();
    let fixed_id = agent
        .enqueue(Turn::new("只执行一次").request_id("fixed-1"))
        .unwrap();
    drop(agent);

    {
        let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
        let mut tasks = TaskTable::open(&mut store).unwrap();
        tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
        tasks
            .transact(&mut store, |table| {
                table.add_pending_kind("agent-lost-receipt", AGENT_DRAIN_KIND, None, false);
            })
            .unwrap();
    }

    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER reject_agent_terminal_receipt
             BEFORE UPDATE ON tasks
             WHEN json_extract(NEW.record_json, '$.status') = 'terminal'
             BEGIN
                 SELECT RAISE(ABORT, 'forced terminal receipt failure');
             END;",
        )
        .unwrap();
    }

    let steer_handle = SteerHandle::default();
    let model = SteerOnFirstCall::new(
        steer_handle.clone(),
        "崩溃重试前到达的后续",
        "late-turn",
        vec![Ok(final_reply("已经回答"))],
    )
    .into_follow_up();
    let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
    let agent = Agent::new(Box::new(model.clone()))
        .sleeper(Box::new(NoSleep))
        .steer_bus(steer_handle)
        .journal(&journal_path, "lost-receipt-first-run")
        .unwrap();
    let mut executor = AgentDrainExecutor::new(agent);

    let result = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0)).await;
    assert!(result.is_err(), "故障 trigger 必须让终态回执事务失败");
    assert_eq!(model.calls(), 1);
    assert_eq!(ledger_user_texts(executor.agent()), vec!["只执行一次"]);
    assert_eq!(
        tasks.get("agent-lost-receipt").unwrap().status,
        TaskStatus::Running,
        "回执失败后内存表也必须保留 Running"
    );
    assert_eq!(
        tasks.get("agent-lost-receipt").unwrap().checkpoint,
        Some(serde_json::json!({
            "phase": "bind",
            "turn_ids": [fixed_id],
        })),
        "模型执行前必须持久化首批 next-turn 绑定"
    );
    assert_eq!(
        queued_turn_texts(executor.agent()),
        vec!["崩溃重试前到达的后续".to_string()]
    );
    drop(executor);
    drop(tasks);
    drop(store);

    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch("DROP TRIGGER reject_agent_terminal_receipt;")
            .unwrap();
    }

    let retry_model = ScriptedModel::new(vec![Ok(final_reply("后续任务才执行"))]);
    let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
    assert_eq!(tasks.get("agent-lost-receipt").unwrap().restarts, 1);
    let agent = Agent::new(Box::new(retry_model.clone()))
        .sleeper(Box::new(NoSleep))
        .journal(&journal_path, "lost-receipt-retry")
        .unwrap();
    let mut retry_executor = AgentDrainExecutor::new(agent);

    let report = drain_ready(
        &mut tasks,
        &mut store,
        &mut retry_executor,
        &FakeClock::new(1),
    )
    .await
    .unwrap();
    assert_eq!(report.reserved, 1);
    assert_eq!(report.receipts, 1);
    assert_eq!(retry_model.calls(), 0, "已完成 turn 不得再次请求模型");
    assert_eq!(model.calls(), 1);
    assert_eq!(
        ledger_user_texts(retry_executor.agent()),
        vec!["只执行一次"],
        "恢复不得重复写 User"
    );
    assert_eq!(
        tasks.get("agent-lost-receipt").unwrap().status,
        TaskStatus::Terminal
    );
    assert!(matches!(
        tasks.get("agent-lost-receipt").unwrap().outcome.as_ref(),
        Some(TaskOutcome::Completed { result })
            if result["request_ids"] == serde_json::json!(["fixed-1"])
    ));
    assert_eq!(
        queued_turn_texts(retry_executor.agent()),
        vec!["崩溃重试前到达的后续".to_string()],
        "重试必须复用旧 bind，不能把崩溃后新增的 turn 纳入旧 task"
    );

    tasks
        .transact(&mut store, |table| {
            table.add_pending_kind("agent-next", AGENT_DRAIN_KIND, None, false);
        })
        .unwrap();
    let next = drain_ready(
        &mut tasks,
        &mut store,
        &mut retry_executor,
        &FakeClock::new(2),
    )
    .await
    .unwrap();
    assert_eq!(next.reserved, 1);
    assert_eq!(retry_model.calls(), 1);
    assert!(queued_turn_texts(retry_executor.agent()).is_empty());
    assert_eq!(
        ledger_user_texts(retry_executor.agent()),
        vec!["只执行一次".to_string(), "崩溃重试前到达的后续".to_string()]
    );
    assert!(matches!(
        tasks.get("agent-next").unwrap().outcome.as_ref(),
        Some(TaskOutcome::Completed { result })
            if result["request_ids"] == serde_json::json!(["late-turn"])
    ));

    drop(retry_executor);
    drop(tasks);
    drop(store);
    let _ = std::fs::remove_file(&journal_path);
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-wal", db_path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db_path.display()));
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[tokio::test]
async fn agent_task_conflict_exhaustion_requeues_and_reuses_bind_in_same_process() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    use fasthi_loop::store::{DurableStore, Snapshot, StoreTx};

    const TASK_ID: &str = "agent-conflict-receipt";

    struct ArmAfterFirstRequest<M> {
        inner: M,
        armed: Arc<AtomicBool>,
    }

    impl<M: Model> Model for ArmAfterFirstRequest<M> {
        fn stream<'a>(
            &'a self,
            request: &'a ModelRequest,
            cancel: &'a CancelToken,
        ) -> Result<ModelStream<'a>, ModelError> {
            self.armed.store(true, Ordering::SeqCst);
            self.inner.stream(request, cancel)
        }
    }

    struct ConflictReceipts {
        inner: fasthi_loop::sqlite_store::SqliteStore,
        armed: Arc<AtomicBool>,
        remaining: usize,
        injections: Arc<AtomicUsize>,
    }

    impl DurableStore for ConflictReceipts {
        fn commit<R>(
            &mut self,
            work: impl FnOnce(&mut dyn StoreTx) -> Result<R, fasthi_loop::store::StoreError>,
        ) -> Result<R, fasthi_loop::store::StoreError> {
            if self.armed.load(Ordering::SeqCst) && self.remaining > 0 {
                self.remaining -= 1;
                self.injections.fetch_add(1, Ordering::SeqCst);
                return Err(fasthi_loop::store::StoreError::Conflict {
                    task_id: Some(TASK_ID.to_string()),
                    message: "injected agent terminal receipt conflict".to_string(),
                });
            }
            self.inner.commit(work)
        }

        fn replay(&self) -> Snapshot {
            self.inner.replay()
        }

        fn task_records(&self) -> Result<Vec<TaskRecord>, fasthi_loop::store::StoreError> {
            self.inner.task_records()
        }
    }

    let journal_path = temp_journal("agent-task-conflict-receipt");
    let db_path = journal_path.with_extension("agent-tasks.sqlite");

    let enqueue_model = ScriptedModel::new(vec![]);
    let mut agent = Agent::new(Box::new(enqueue_model))
        .sleeper(Box::new(NoSleep))
        .journal(&journal_path, "conflict-receipt-enqueue")
        .unwrap();
    let fixed_id = agent
        .enqueue(Turn::new("只执行一次").request_id("fixed-conflict-1"))
        .unwrap();
    drop(agent);

    {
        let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
        let mut tasks = TaskTable::open(&mut store).unwrap();
        tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
        tasks
            .transact(&mut store, |table| {
                table.add_pending_kind(TASK_ID, AGENT_DRAIN_KIND, None, false);
            })
            .unwrap();
    }

    let armed = Arc::new(AtomicBool::new(false));
    let injections = Arc::new(AtomicUsize::new(0));
    let steer_handle = SteerHandle::default();
    let model = SteerOnFirstCall::new(
        steer_handle.clone(),
        "重排前到达的后续",
        "late-conflict-turn",
        vec![
            Ok(final_reply("已经回答")),
            Ok(final_reply("后续任务才回答")),
        ],
    )
    .into_follow_up();
    let mut store = ConflictReceipts {
        inner: fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap(),
        armed: armed.clone(),
        remaining: 3,
        injections: injections.clone(),
    };
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
    let agent = Agent::new(Box::new(ArmAfterFirstRequest {
        inner: model.clone(),
        armed: armed.clone(),
    }))
    .sleeper(Box::new(NoSleep))
    .steer_bus(steer_handle)
    .journal(&journal_path, "conflict-receipt-same-process")
    .unwrap();
    let mut executor = AgentDrainExecutor::new(agent);

    let error = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
        .await
        .expect_err("三次 Complete 回执冲突后应返回原 Conflict");
    assert_eq!(error.conflict_task_id(), Some(TASK_ID));
    assert_eq!(injections.load(Ordering::SeqCst), 3);
    assert_eq!(model.calls(), 1);
    assert_eq!(ledger_user_texts(executor.agent()), vec!["只执行一次"]);
    assert_eq!(
        queued_turn_texts(executor.agent()),
        vec!["重排前到达的后续".to_string()]
    );
    let requeued = tasks.get(TASK_ID).unwrap();
    assert_eq!(requeued.status, TaskStatus::Pending);
    assert_eq!(requeued.attempt, 1);
    assert_eq!(requeued.restarts, 1);
    assert_eq!(
        requeued.checkpoint,
        Some(serde_json::json!({
            "phase": "bind",
            "turn_ids": [fixed_id],
        }))
    );

    armed.store(false, Ordering::SeqCst);
    store.remaining = 0;
    let report = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(1))
        .await
        .unwrap();
    assert_eq!(
        report,
        DrainReport {
            reserved: 1,
            receipts: 1,
            sleeps: 0,
            waits: 0,
        }
    );
    assert_eq!(model.calls(), 1, "同一 Agent 重试不得再次请求模型");
    assert_eq!(
        ledger_user_texts(executor.agent()),
        vec!["只执行一次"],
        "同一 Agent 重试不得重复写 User"
    );
    assert_eq!(
        queued_turn_texts(executor.agent()),
        vec!["重排前到达的后续".to_string()],
        "旧 task 必须继续使用原 bind，不得纳入新到的 follow-up"
    );
    let ended = tasks.get(TASK_ID).unwrap();
    assert_eq!(ended.status, TaskStatus::Terminal);
    assert_eq!(ended.attempt, 2);
    assert!(matches!(
        ended.outcome.as_ref(),
        Some(TaskOutcome::Completed { result })
            if result["request_ids"] == serde_json::json!(["fixed-conflict-1"])
    ));

    drop(executor);
    drop(tasks);
    drop(store);
    let _ = std::fs::remove_file(&journal_path);
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-wal", db_path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db_path.display()));
}

#[cfg(feature = "task-runtime")]
#[tokio::test]
async fn abort_marked_agent_task_skips_claim_and_does_not_cancel_next_task() {
    let model = ScriptedModel::new(vec![Ok(final_reply("下一任务正常"))]);
    let mut agent = Agent::new(Box::new(model.clone())).sleeper(Box::new(NoSleep));
    agent.enqueue(Turn::new("保留到下一任务")).unwrap();
    let mut executor = AgentDrainExecutor::new(agent);
    let mut store = fasthi_loop::store::MemoryStore::new();
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);

    tasks
        .transact(&mut store, |table| {
            table.add_pending_kind("abort-agent", AGENT_DRAIN_KIND, None, false);
            table.get_mut("abort-agent").unwrap().input =
                serde_json::json!({"text": "已中止任务的输入不得入队"});
            assert!(table.request_abort("abort-agent"));
        })
        .unwrap();

    let aborted = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
        .await
        .unwrap();
    assert_eq!(aborted.reserved, 1);
    assert_eq!(model.calls(), 0);
    assert_eq!(
        queued_turn_texts(executor.agent()),
        vec!["保留到下一任务".to_string()]
    );
    assert!(matches!(
        tasks.get("abort-agent").unwrap().outcome.as_ref(),
        Some(TaskOutcome::Aborted { .. })
    ));

    tasks
        .transact(&mut store, |table| {
            table.add_pending_kind("normal-agent", AGENT_DRAIN_KIND, None, false);
        })
        .unwrap();
    let normal = drain_ready(&mut tasks, &mut store, &mut executor, &FakeClock::new(0))
        .await
        .unwrap();

    assert_eq!(normal.reserved, 1);
    assert_eq!(model.calls(), 1, "下一 task 必须清除上一轮 local cancel");
    assert!(queued_turn_texts(executor.agent()).is_empty());
    assert!(matches!(
        tasks.get("normal-agent").unwrap().outcome.as_ref(),
        Some(TaskOutcome::Completed { .. })
    ));
}

/// 首次模型流启动后一直等待取消；第二次调用交给脚本模型，验证下一 task 的正常驱动。
#[cfg(feature = "task-runtime")]
struct CancelDuringFirstModelCall {
    started: Rc<Cell<bool>>,
    calls: Rc<Cell<usize>>,
    token: Rc<RefCell<Option<CancelToken>>>,
    reply: ScriptedModel,
}

#[cfg(feature = "task-runtime")]
impl Model for CancelDuringFirstModelCall {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let call = self.calls.get() + 1;
        self.calls.set(call);
        if call > 1 {
            return self.reply.stream(request, cancel);
        }

        let started = self.started.clone();
        *self.token.borrow_mut() = Some(cancel.clone());
        let cancel = cancel.clone();
        Ok(stream::once(async move {
            started.set(true);
            cancel.cancelled().await;
            ModelEvent::Error {
                term: ErrorTerm::Aborted,
                error: ModelError::new(ErrorCode::Aborted, "执行中取消"),
            }
        })
        .boxed_local())
    }
}

#[cfg(feature = "task-runtime")]
#[tokio::test]
async fn agent_task_invocation_cancellation_stops_running_model_and_is_removed_afterwards() {
    let started = Rc::new(Cell::new(false));
    let calls = Rc::new(Cell::new(0));
    let model = CancelDuringFirstModelCall {
        started: started.clone(),
        calls: calls.clone(),
        token: Rc::new(RefCell::new(None)),
        reply: ScriptedModel::new(vec![Ok(final_reply("下一任务正常"))]),
    };
    let mut agent = Agent::new(Box::new(model)).sleeper(Box::new(NoSleep));
    agent.enqueue(Turn::new("执行中取消")).unwrap();
    agent.enqueue(Turn::new("下一任务正常")).unwrap();
    let mut executor = AgentDrainExecutor::new(agent);
    let aborts = TaskInvocationCancellation::new();
    let signal = aborts.clone();
    let mut store = fasthi_loop::store::MemoryStore::new();
    let mut tasks = TaskTable::open(&mut store).unwrap();
    tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
    tasks
        .transact(&mut store, |table| {
            table.add_pending_kind("running-agent", AGENT_DRAIN_KIND, None, false);
        })
        .unwrap();

    let (first, ()) = futures_util::join!(
        async {
            drain_ready_with_cancellation(
                &mut tasks,
                &mut store,
                &mut executor,
                &FakeClock::new(0),
                &aborts,
            )
            .await
            .unwrap()
        },
        async move {
            while !started.get() {
                tokio::task::yield_now().await;
            }
            assert!(signal.abort_running("running-agent"));
        }
    );

    assert_eq!(first.reserved, 1);
    assert_eq!(calls.get(), 1);
    assert!(matches!(
        tasks.get("running-agent").unwrap().outcome.as_ref(),
        Some(TaskOutcome::Aborted { .. })
    ));
    assert_eq!(
        queued_turn_texts(executor.agent()),
        vec!["下一任务正常".to_string()]
    );
    assert!(
        !aborts.abort_running("running-agent"),
        "invocation 结束后必须移除登记"
    );

    tasks
        .transact(&mut store, |table| {
            table.add_pending_kind("next-agent", AGENT_DRAIN_KIND, None, false);
        })
        .unwrap();
    assert!(
        !aborts.abort_running("next-agent"),
        "未运行 task 的取消请求不得预取消下一次 drive"
    );
    let second = drain_ready_with_cancellation(
        &mut tasks,
        &mut store,
        &mut executor,
        &FakeClock::new(0),
        &aborts,
    )
    .await
    .unwrap();

    assert_eq!(second.reserved, 1);
    assert_eq!(calls.get(), 2, "下一 task 必须清除上一轮 local cancel");
    assert!(queued_turn_texts(executor.agent()).is_empty());
    assert!(matches!(
        tasks.get("next-agent").unwrap().outcome.as_ref(),
        Some(TaskOutcome::Completed { .. })
    ));
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn shared_runtime_abort_commits_before_signalling_running_invocation() {
    let db_path = temp_journal("agent-persistent-abort").with_extension("agent-tasks.sqlite");
    {
        let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
        let mut tasks = TaskTable::open(&mut store).unwrap();
        tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
        tasks
            .transact(&mut store, |table| {
                table.add_pending_kind("persistent-abort-agent", AGENT_DRAIN_KIND, None, false);
            })
            .unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER reject_first_abort_mark
             BEFORE UPDATE ON tasks
             WHEN json_extract(NEW.record_json, '$.abort_requested') = 1
              AND json_extract(OLD.record_json, '$.abort_requested') = 0
             BEGIN
                 SELECT RAISE(ABORT, 'forced abort mark failure');
             END;",
        )
        .unwrap();
    }

    let started = Rc::new(Cell::new(false));
    let calls = Rc::new(Cell::new(0));
    let cancel_token = Rc::new(RefCell::new(None));
    let model = CancelDuringFirstModelCall {
        started: started.clone(),
        calls: calls.clone(),
        token: cancel_token.clone(),
        reply: ScriptedModel::new(vec![]),
    };
    let mut agent = Agent::new(Box::new(model)).sleeper(Box::new(NoSleep));
    agent.enqueue(Turn::new("持久取消先提交")).unwrap();
    let mut executor = AgentDrainExecutor::new(agent);
    let store = fasthi_loop::sqlite_store::SqliteStore::open(&db_path).unwrap();
    let runtime = SharedTaskRuntime::open(store).unwrap();
    runtime
        .register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION)
        .unwrap();
    let commands = runtime.clone();
    let command_calls = calls.clone();
    let command_db_path = db_path.clone();
    let clock = FakeClock::new(0);

    let (report, ()) =
        futures_util::join!(runtime.drain_ready(&mut executor, &clock), async move {
            while !started.get() {
                tokio::task::yield_now().await;
            }

            let failed = commands.abort("persistent-abort-agent");
            assert!(failed.is_err(), "trigger 必须拒绝 abort mark 提交");
            assert!(
                !commands
                    .task("persistent-abort-agent")
                    .unwrap()
                    .unwrap()
                    .abort_requested,
                "失败事务不得替换内存任务表"
            );
            assert_eq!(command_calls.get(), 1);
            assert!(
                !cancel_token
                    .borrow()
                    .as_ref()
                    .expect("模型已经取得取消令牌")
                    .is_cancelled(),
                "abort 事务失败时不得向活动 invocation 发信号"
            );

            let conn = rusqlite::Connection::open(&command_db_path).unwrap();
            conn.execute_batch("DROP TRIGGER reject_first_abort_mark;")
                .unwrap();
            drop(conn);

            assert!(commands.abort("persistent-abort-agent").unwrap());
            assert!(
                cancel_token
                    .borrow()
                    .as_ref()
                    .expect("模型已经取得取消令牌")
                    .is_cancelled(),
                "abort 事务成功后必须立即同步发出取消信号"
            );
            assert!(
                commands
                    .task("persistent-abort-agent")
                    .unwrap()
                    .unwrap()
                    .abort_requested,
                "发出运行中信号前必须已能读到持久 abort mark"
            );
        });

    let report = report.unwrap();
    assert_eq!(report.reserved, 1);
    assert_eq!(report.receipts, 1);
    assert_eq!(calls.get(), 1);
    let record = runtime.task("persistent-abort-agent").unwrap().unwrap();
    assert_eq!(record.status, TaskStatus::Terminal);
    assert!(matches!(
        record.outcome.as_ref(),
        Some(TaskOutcome::Aborted { .. })
    ));

    drop(executor);
    drop(runtime);
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(format!("{}-wal", db_path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", db_path.display()));
}

#[cfg(feature = "task-runtime")]
#[tokio::test]
async fn cross_thread_abort_handle_cancels_only_target_invocation() {
    let runtime = SharedTaskRuntime::open(fasthi_loop::store::MemoryStore::new()).unwrap();
    runtime
        .register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION)
        .unwrap();
    runtime
        .transact(|table| {
            table.add_pending_kind("thread-abort-agent", AGENT_DRAIN_KIND, None, false);
        })
        .unwrap();

    let started = Rc::new(Cell::new(false));
    let calls = Rc::new(Cell::new(0));
    let cancel_token = Rc::new(RefCell::new(None));
    let model = CancelDuringFirstModelCall {
        started: started.clone(),
        calls: calls.clone(),
        token: cancel_token.clone(),
        reply: ScriptedModel::new(vec![Ok(final_reply("下一任务正常"))]),
    };
    let mut agent = Agent::new(Box::new(model)).sleeper(Box::new(NoSleep));
    agent.enqueue(Turn::new("跨线程取消当前")).unwrap();
    agent.enqueue(Turn::new("保留给下一任务")).unwrap();
    let mut executor = AgentDrainExecutor::new(agent);
    let abort_handle = runtime.abort_handle();
    let commands = runtime.clone();
    let clock = FakeClock::new(0);

    let (report, ()) =
        futures_util::join!(runtime.drain_ready(&mut executor, &clock), async move {
            while !started.get() {
                tokio::task::yield_now().await;
            }
            let producer = std::thread::spawn(move || {
                abort_handle.request_abort("thread-abort-agent");
            });
            producer.join().unwrap();

            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let cancelled = cancel_token
                        .borrow()
                        .as_ref()
                        .is_some_and(CancelToken::is_cancelled);
                    if cancelled {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("跨线程 abort 应在模型等待期间取消活动 invocation");

            let record = commands.task("thread-abort-agent").unwrap().unwrap();
            assert!(record.abort_requested, "发信号前已提交 abort mark");
        });

    let report = report.unwrap();
    assert_eq!(report.reserved, 1);
    assert_eq!(report.receipts, 1);
    assert_eq!(calls.get(), 1);
    let record = runtime.task("thread-abort-agent").unwrap().unwrap();
    assert!(matches!(
        record.outcome.as_ref(),
        Some(TaskOutcome::Aborted { .. })
    ));

    assert!(!runtime.abort("thread-abort-agent").unwrap());
    assert!(!runtime.abort("unknown-task").unwrap());
    runtime
        .transact(|table| {
            table.add_pending_kind("next-agent", AGENT_DRAIN_KIND, None, false);
        })
        .unwrap();

    let next = runtime.drain_ready(&mut executor, &clock).await.unwrap();
    assert_eq!(next.reserved, 1);
    assert_eq!(next.receipts, 1);
    assert_eq!(calls.get(), 2, "旧 id 的 false 结果不得预取消下一任务");
    assert!(matches!(
        runtime
            .task("next-agent")
            .unwrap()
            .unwrap()
            .outcome
            .as_ref(),
        Some(TaskOutcome::Completed { .. })
    ));
}
