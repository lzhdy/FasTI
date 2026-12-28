//! 端到端冒烟（不联网、不要密钥）：
//! 脚本 HTTP 传输按请求次数回放两段 OpenAI 兼容 SSE——
//! 第一次模型要求调用 `read_file`，内核真的执行工具并把结果回灌，
//! 第二次模型基于文件内容给出最终答复；全程落 JSONL 账本并可重放。
//!
//! 这验证的是“协议解码 → agent 工具批次 → 上下文投影 → 线上请求体 → 账本”
//! 整条装配，而不只是单个翻译函数。

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::stream;

use fasthi_loop::llm::{
    build_static, HttpTransport, Protocol, ProviderInfo, StaticBuild, WireRequest, WireResponse,
};
use fasthi_loop::*;

const MARKER: &str = "FASTI_E2E_MARKER_7f3a";

/// 按调用次序返回预制 SSE；同时记录每次请求体，供断言工具结果确实回灌。
struct ScriptTransport {
    call: AtomicUsize,
    bodies: Rc<RefCell<Vec<String>>>,
    first: Vec<u8>,
    second: Vec<u8>,
}

#[async_trait::async_trait(?Send)]
impl HttpTransport for ScriptTransport {
    async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
        let index = self.call.fetch_add(1, Ordering::SeqCst);
        self.bodies.borrow_mut().push(request.body);
        let bytes = if index == 0 {
            self.first.clone()
        } else {
            self.second.clone()
        };
        Ok(WireResponse {
            status: 200,
            retry_after_ms: None,
            retry_override: None,
            body: Box::pin(stream::iter(vec![Ok(bytes)])),
        })
    }
}

fn sse(frames: &[serde_json::Value]) -> Vec<u8> {
    let mut raw = String::new();
    for frame in frames {
        raw.push_str("data: ");
        raw.push_str(&frame.to_string());
        raw.push_str("\n\n");
    }
    raw.push_str("data: [DONE]\n\n");
    raw.into_bytes()
}

fn tool_call_sse(path: &str) -> Vec<u8> {
    let arguments = serde_json::json!({ "path": path }).to_string();
    sse(&[
        serde_json::json!({
            "choices": [{
                "delta": {
                    "role": "assistant",
                    "tool_calls": [{
                        "index": 0,
                        "id": "call_1",
                        "type": "function",
                        "function": { "name": "read_file", "arguments": arguments }
                    }]
                },
                "finish_reason": null
            }]
        }),
        serde_json::json!({
            "choices": [{ "delta": {}, "finish_reason": "tool_calls" }]
        }),
    ])
}

fn final_text_sse(text: &str) -> Vec<u8> {
    sse(&[
        serde_json::json!({
            "choices": [{
                "delta": { "role": "assistant", "content": text },
                "finish_reason": null
            }]
        }),
        serde_json::json!({
            "choices": [{ "delta": {}, "finish_reason": "stop" }]
        }),
    ])
}

fn early_length_text_sse(text: &str, completion_tokens: u64) -> Vec<u8> {
    sse(&[
        serde_json::json!({
            "choices": [{
                "delta": { "role": "assistant", "content": text },
                "finish_reason": null
            }]
        }),
        serde_json::json!({
            "choices": [{ "delta": {}, "finish_reason": "length" }],
            "usage": {
                "prompt_tokens": 10,
                "completion_tokens": completion_tokens
            }
        }),
    ])
}

fn static_model(transport: impl HttpTransport + 'static) -> Box<dyn Model> {
    // 手工构造一个 OpenAI 兼容 provider 目录条目（不读 pi-providers.json）。
    let provider = ProviderInfo {
        id: "mock-openai".to_string(),
        name: None,
        base_url: Some("http://mock.local/v1".to_string()),
        env: Vec::new(),
        api: Some("openAICompletions".to_string()),
        apis: Vec::new(),
        auth_kind: "env_api_key".to_string(),
        source: "e2e-test".to_string(),
    };
    build_static(
        StaticBuild::new(&provider, "mock-model")
            .api_key("test-key")
            .protocol(Protocol::OpenAiCompletions),
        transport,
    )
    .expect("装配 OpenAI 兼容模型")
}

fn unique_journal(label: &str) -> std::path::PathBuf {
    let unique = format!(
        "fasti_{label}_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    std::env::temp_dir().join(format!("{unique}.jsonl"))
}

#[tokio::test]
async fn http_model_runs_real_read_file_tool_and_replays_journal() {
    let dir = std::env::temp_dir();
    let unique = format!(
        "fasti_e2e_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let file_path = dir.join(format!("{unique}.txt"));
    let journal_path = unique_journal("e2e");
    std::fs::write(&file_path, format!("{MARKER} 第一行\n第二行\n")).unwrap();

    let bodies = Rc::new(RefCell::new(Vec::new()));
    let transport = ScriptTransport {
        call: AtomicUsize::new(0),
        bodies: bodies.clone(),
        first: tool_call_sse(file_path.to_str().unwrap()),
        second: final_text_sse("LINES=2"),
    };

    let model = static_model(transport);

    let mut agent = Agent::new(model)
        .tool(Box::new(ReadFile))
        .journal(&journal_path, "e2e-run")
        .expect("打开账本");

    let outcome = agent.run("读一下这个文件有几行").await;
    assert!(
        matches!(outcome, RunOutcome::Completed),
        "预期正常完成，实际 {outcome:?}"
    );

    // 第二次请求体必须把 read_file 的工具结果按 tool 消息回灌给模型。
    let sent = bodies.borrow();
    assert_eq!(sent.len(), 2, "应发生两次模型请求（工具前 + 工具后）");
    assert!(
        sent[1].contains(MARKER),
        "第二轮请求体应包含文件内容作为工具结果：{}",
        sent[1]
    );
    assert!(
        sent[1].contains("\"role\":\"tool\""),
        "工具结果应为 tool 角色消息"
    );
    drop(sent);
    drop(agent);

    // 账本可重放，且工具开始 / 结果 / 最终答复成对落账。
    let ledger = Ledger::open(&journal_path, "verify").expect("重开账本");
    let mut started = false;
    let mut result_ok = false;
    let mut final_answer = false;
    for record in ledger.records() {
        match &record.event {
            Event::ToolStarted { call_id } if call_id == "call_1" => started = true,
            Event::ToolResult {
                call_id,
                is_error,
                content,
            } if call_id == "call_1" => {
                assert!(!is_error, "读文件不应是错误结果：{content}");
                assert!(content.contains(MARKER));
                result_ok = true;
            }
            Event::Assistant {
                text: Some(text), ..
            } if text.contains("LINES=2") => final_answer = true,
            _ => {}
        }
    }
    assert!(started, "缺少 ToolStarted");
    assert!(result_ok, "缺少配对的成功 ToolResult");
    assert!(final_answer, "缺少模型最终答复");

    let _ = std::fs::remove_file(&file_path);
    let _ = std::fs::remove_file(&journal_path);
}

/// 第一次返回 HTTP 400 状态与 JSON 错误体，第二次返回正常最终答复。
struct ErrorThenSuccessTransport {
    calls: AtomicUsize,
    bodies: Rc<RefCell<Vec<String>>>,
    first_status: u16,
    first_body: &'static [u8],
}

#[async_trait::async_trait(?Send)]
impl HttpTransport for ErrorThenSuccessTransport {
    async fn send(&self, request: WireRequest) -> Result<WireResponse, ModelError> {
        let index = self.calls.fetch_add(1, Ordering::SeqCst);
        self.bodies.borrow_mut().push(request.body);
        let (status, bytes) = if index == 0 {
            (self.first_status, self.first_body.to_vec())
        } else {
            (200, final_text_sse("压缩后回答"))
        };
        Ok(WireResponse {
            status,
            retry_after_ms: None,
            retry_override: None,
            body: Box::pin(stream::iter(vec![Ok(bytes)])),
        })
    }
}

struct SummaryCompactor {
    calls: Rc<Cell<u32>>,
}

#[async_trait::async_trait(?Send)]
impl Compactor for SummaryCompactor {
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
        self.calls.set(self.calls.get() + 1);
        let up_to_seq = ledger
            .records()
            .last()
            .map(|record| record.seq)
            .unwrap_or(0);
        Some((up_to_seq, "旧对话摘要".to_string()))
    }
}

#[tokio::test]
async fn http_context_overflow_compacts_and_retries_once() {
    let bodies = Rc::new(RefCell::new(Vec::new()));
    let transport = ErrorThenSuccessTransport {
        calls: AtomicUsize::new(0),
        bodies: bodies.clone(),
        first_status: 400,
        first_body: br#"{"error":{"type":"invalid_request_error","code":"context_length_exceeded","message":"maximum context length exceeded"}}"#,
    };
    let compactions = Rc::new(Cell::new(0));
    let journal_path = unique_journal("overflow");

    let mut agent = Agent::new(static_model(transport))
        .compactor(Box::new(SummaryCompactor {
            calls: compactions.clone(),
        }))
        .journal(&journal_path, "overflow-e2e")
        .expect("打开账本");

    let outcome = agent.run("很长的任务").await;
    assert_eq!(outcome, RunOutcome::Completed, "实际结果：{outcome:?}");
    assert_eq!(compactions.get(), 1, "超长后只压缩一次");

    let sent = bodies.borrow();
    assert_eq!(sent.len(), 2, "HTTP 400 后应压缩并重发一次");
    assert!(sent[0].contains("很长的任务"), "首次请求应携带原用户输入");
    assert!(
        sent[1].contains("旧对话摘要"),
        "重试请求应使用压缩摘要：{}",
        sent[1]
    );
    assert!(
        !sent[1].contains("很长的任务"),
        "压缩检查点之后不应再次投影原用户输入：{}",
        sent[1]
    );
    drop(sent);
    drop(agent);

    let ledger = Ledger::open(&journal_path, "verify").expect("重开账本");
    assert!(
        ledger
            .records()
            .iter()
            .any(|record| matches!(&record.event, Event::Compaction { summary, .. } if summary == "旧对话摘要")),
        "压缩事件必须落账"
    );

    let _ = std::fs::remove_file(journal_path);
}

#[tokio::test]
async fn http_early_length_compacts_and_retries_once() {
    let bodies = Rc::new(RefCell::new(Vec::new()));
    let transport = ScriptTransport {
        call: AtomicUsize::new(0),
        bodies: bodies.clone(),
        first: early_length_text_sse("HTTP 提前撞顶不应入账", 4),
        second: final_text_sse("HTTP 压缩后完整回答"),
    };
    let compactions = Rc::new(Cell::new(0));
    let journal_path = unique_journal("length-recovery");

    let mut agent = Agent::new(static_model(transport))
        .desired_max_output(Some(100))
        .compactor(Box::new(SummaryCompactor {
            calls: compactions.clone(),
        }))
        .journal(&journal_path, "length-recovery-e2e")
        .expect("打开账本");

    let outcome = agent.run("很长的任务").await;
    assert_eq!(outcome, RunOutcome::Completed, "实际结果：{outcome:?}");
    assert_eq!(compactions.get(), 1, "提前 length 后只压缩一次");

    let sent = bodies.borrow();
    assert_eq!(sent.len(), 2, "提前 length 后应压缩并重发一次");
    assert!(
        sent[1].contains("旧对话摘要"),
        "重试请求应携带摘要：{}",
        sent[1]
    );
    assert!(
        !sent[1].contains("很长的任务"),
        "重试请求不应再投影已压缩的原用户输入：{}",
        sent[1]
    );
    drop(sent);

    assert!(agent
        .session
        .history()
        .records()
        .iter()
        .any(|record| matches!(
            &record.event,
            Event::Assistant { text: Some(text), .. } if text == "HTTP 压缩后完整回答"
        )));
    assert!(!agent
        .session
        .history()
        .records()
        .iter()
        .any(|record| matches!(
            &record.event,
            Event::Assistant { text: Some(text), .. } if text == "HTTP 提前撞顶不应入账"
        )));

    drop(agent);
    let _ = std::fs::remove_file(journal_path);
}

#[tokio::test]
async fn model_compactor_summarizes_previous_turn_and_retries_without_old_user() {
    let journal_path = unique_journal("production-compactor");
    {
        let mut ledger = Ledger::open(&journal_path, "seed").expect("创建种子账本");
        ledger.try_append(Event::TurnStarted { turn: 1 }).unwrap();
        ledger
            .try_append(Event::User("需要被摘要的旧任务".into()))
            .unwrap();
        ledger
            .try_append(Event::Assistant {
                text: Some("旧回答".into()),
                calls: Vec::new(),
                stop: Stop::Completed,
                reasoning: Vec::new(),
            })
            .unwrap();
        ledger
            .try_append(Event::TurnEnded {
                turn: 1,
                reason: TurnEnd::Completed,
            })
            .unwrap();
    }

    let main_bodies = Rc::new(RefCell::new(Vec::new()));
    let main_transport = ErrorThenSuccessTransport {
        calls: AtomicUsize::new(0),
        bodies: main_bodies.clone(),
        first_status: 400,
        first_body: br#"{"error":{"code":"context_length_exceeded","message":"context too long"}}"#,
    };
    let summary_bodies = Rc::new(RefCell::new(Vec::new()));
    let summary_transport = ScriptTransport {
        call: AtomicUsize::new(0),
        bodies: summary_bodies.clone(),
        first: final_text_sse("生产摘要内容"),
        second: final_text_sse("生产摘要内容"),
    };
    let compactor = ModelCompactor::new(static_model(summary_transport));

    let mut agent = Agent::new(static_model(main_transport))
        .compactor(Box::new(compactor))
        .journal(&journal_path, "production-compactor")
        .expect("重开账本");
    let outcome = agent.run("当前轮必须保留").await;
    assert_eq!(outcome, RunOutcome::Completed, "实际结果：{outcome:?}");

    assert_eq!(main_bodies.borrow().len(), 2);
    assert_eq!(summary_bodies.borrow().len(), 1, "应真实请求一次摘要模型");
    assert!(summary_bodies.borrow()[0].contains("需要被摘要的旧任务"));
    assert!(!summary_bodies.borrow()[0].contains("当前轮必须保留"));

    let retried = &main_bodies.borrow()[1];
    assert!(retried.contains("生产摘要内容"), "{retried}");
    assert!(retried.contains("当前轮必须保留"), "{retried}");
    assert!(!retried.contains("需要被摘要的旧任务"), "{retried}");
    assert!(agent
        .session
        .history()
        .records()
        .iter()
        .any(|record| matches!(
            &record.event,
            Event::Compaction { summary, .. } if summary == "生产摘要内容"
        )));

    drop(agent);
    let _ = std::fs::remove_file(journal_path);
}

#[tokio::test]
async fn longer_request_too_large_code_does_not_trigger_compaction() {
    let bodies = Rc::new(RefCell::new(Vec::new()));
    let transport = ErrorThenSuccessTransport {
        calls: AtomicUsize::new(0),
        bodies: bodies.clone(),
        first_status: 400,
        first_body: br#"{"error":{"type":"invalid_request_error","code":"plugin_request_too_large","message":"plugin rejected request"}}"#,
    };
    let compactions = Rc::new(Cell::new(0));
    let journal_path = unique_journal("not-overflow");

    let mut agent = Agent::new(static_model(transport))
        .compactor(Box::new(SummaryCompactor {
            calls: compactions.clone(),
        }))
        .journal(&journal_path, "not-overflow-e2e")
        .expect("打开账本");

    let outcome = agent.run("普通输入").await;
    assert!(
        matches!(
            outcome,
            RunOutcome::Failed {
                code: ErrorCode::InvalidRequest,
                ..
            }
        ),
        "更长的插件错误码不应被识别为上下文超长：{outcome:?}"
    );
    assert_eq!(compactions.get(), 0, "不得触发上下文压缩");
    assert_eq!(bodies.borrow().len(), 1, "不可重试错误不应自动重发");
    assert!(
        !agent
            .session
            .history()
            .records()
            .iter()
            .any(|record| matches!(record.event, Event::Compaction { .. })),
        "不得写入压缩事件"
    );

    drop(agent);
    let _ = std::fs::remove_file(journal_path);
}
