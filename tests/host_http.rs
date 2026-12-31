//! 005-H1 第一刀：最小 HTTP 宿主端到端测试（离线脚本模型，无真实 key / 外网）。
//!
//! 绑定临时端口，用原始 TCP 发 HTTP/1.1 请求，验证：
//! - POST /v1/turns 返回 202 与 request_id，并真正唤醒单写者驱动调用模型；
//! - 相同 request_id 重试不重复调用模型（内核幂等）；
//! - 非法 source 在入队前被拒为 400，不触发模型。

use std::cell::Cell;
#[cfg(feature = "jsonl")]
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{self, StreamExt};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::LocalSet;

use fasthi_loop::host::Host;
use fasthi_loop::*;

/// 每次被调用都回一段固定文本，并累计模型请求次数（?Send 单线程，用 Rc<Cell>）。
#[derive(Clone)]
struct CountModel {
    calls: Rc<Cell<usize>>,
}

impl CountModel {
    fn ok_events() -> Vec<ModelEvent> {
        vec![
            ModelEvent::Start,
            ModelEvent::TextStart { index: 0 },
            ModelEvent::TextDelta {
                index: 0,
                delta: "ok".to_string(),
            },
            ModelEvent::TextEnd {
                index: 0,
                content: "ok".to_string(),
            },
            ModelEvent::Done {
                reason: DoneReason::Stop,
                usage: None,
                replay: vec![],
            },
        ]
    }
}

impl Model for CountModel {
    fn stream<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        self.calls.set(self.calls.get() + 1);
        Ok(stream::iter(Self::ok_events()).boxed_local())
    }
}

#[cfg(feature = "sqlite")]
#[derive(Clone)]
struct FollowUpOnFirstCall {
    calls: Rc<Cell<usize>>,
    handle: SteerHandle,
    fail_first: bool,
}

#[cfg(feature = "sqlite")]
impl Model for FollowUpOnFirstCall {
    fn stream<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let call = self.calls.get() + 1;
        self.calls.set(call);
        if call == 1 {
            self.handle
                .send(Turn::new("执行中新增后续").request_id("late-turn"));
            if self.fail_first {
                return Err(ModelError::new(ErrorCode::InvalidRequest, "脚本失败"));
            }
        }
        Ok(stream::iter(CountModel::ok_events()).boxed_local())
    }
}

#[cfg(feature = "jsonl")]
#[derive(Clone)]
struct CapturingModel {
    requests: Rc<RefCell<Vec<ModelRequest>>>,
}

#[cfg(feature = "jsonl")]
impl Model for CapturingModel {
    fn stream<'a>(
        &'a self,
        request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        self.requests.borrow_mut().push(request.clone());
        let events = vec![
            ModelEvent::Start,
            ModelEvent::TextStart { index: 0 },
            ModelEvent::TextDelta {
                index: 0,
                delta: "ok".to_string(),
            },
            ModelEvent::TextEnd {
                index: 0,
                content: "ok".to_string(),
            },
            ModelEvent::Done {
                reason: DoneReason::Stop,
                usage: None,
                replay: vec![],
            },
        ];
        Ok(stream::iter(events).boxed_local())
    }
}

async fn spawn_agent(agent: Agent) -> u16 {
    let host = Host::new(agent).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::task::spawn_local(host.serve(listener));
    port
}

async fn spawn_host() -> (u16, Rc<Cell<usize>>) {
    let calls = Rc::new(Cell::new(0));
    let agent = Agent::new(Box::new(CountModel {
        calls: calls.clone(),
    }));
    let port = spawn_agent(agent).await;
    (port, calls)
}

/// 指定若干次模型调用阻塞在 release 上，用于确定性制造某一轮仍在运行的窗口；
/// 其他调用立即返回，避免无关用例因额外阻塞而挂死。
struct BlockNthModel {
    calls: Rc<Cell<usize>>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    block_calls: Vec<usize>,
}

impl Model for BlockNthModel {
    fn stream<'a>(
        &'a self,
        _request: &'a ModelRequest,
        cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let n = self.calls.get() + 1;
        self.calls.set(n);
        let entered = self.entered.clone();
        let release = self.release.clone();
        let block_calls = self.block_calls.clone();
        let fut = async move {
            if block_calls.contains(&n) {
                entered.notify_one();
                release.notified().await;
            }
            // 释放后按取消令牌决定终态，模拟真实适配器在网络等待结束时响应中止。
            if cancel.is_cancelled() {
                vec![ModelEvent::Error {
                    term: ErrorTerm::Aborted,
                    error: ModelError::new(ErrorCode::Aborted, "用户停止"),
                }]
            } else {
                vec![
                    ModelEvent::Start,
                    ModelEvent::ThinkingStart { index: 0 },
                    ModelEvent::ThinkingDelta {
                        index: 0,
                        delta: "think".to_string(),
                    },
                    ModelEvent::ThinkingEnd {
                        index: 0,
                        content: "think".to_string(),
                    },
                    ModelEvent::TextStart { index: 0 },
                    ModelEvent::TextDelta {
                        index: 0,
                        delta: "done".to_string(),
                    },
                    ModelEvent::TextEnd {
                        index: 0,
                        content: "done".to_string(),
                    },
                    ModelEvent::Done {
                        reason: DoneReason::Stop,
                        usage: None,
                        replay: vec![],
                    },
                ]
            }
        };
        Ok(stream::once(fut).flat_map(stream::iter).boxed_local())
    }
}

struct ToolThenTextModel {
    calls: Rc<Cell<usize>>,
    /// 可选：第一次工具调用先阻塞，用于在同轮 steer 入账前制造确定窗口。
    first_gate: Option<(Arc<Notify>, Arc<Notify>)>,
    /// 可选：第二次文本模型调用先阻塞，用于观察第一步工具完成后的运行中历史。
    second_gate: Option<(Arc<Notify>, Arc<Notify>)>,
}

impl Model for ToolThenTextModel {
    fn stream<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let n = self.calls.get() + 1;
        self.calls.set(n);
        if n == 1 {
            let call = ToolCall {
                id: "call-1".to_string(),
                name: "echo".to_string(),
                arguments: "{\"text\":\"hi\"}".to_string(),
                thought_signature: None,
            };
            let events = vec![
                ModelEvent::Start,
                ModelEvent::ToolCallStart {
                    index: 0,
                    id: Some(call.id.clone()),
                    name: Some(call.name.clone()),
                },
                ModelEvent::ToolCallDelta {
                    index: 0,
                    arguments_delta: "{\"text\":".to_string(),
                },
                ModelEvent::ToolCallEnd { index: 0, call },
                ModelEvent::Done {
                    reason: DoneReason::ToolUse,
                    usage: None,
                    replay: vec![],
                },
            ];
            if let Some((entered, release)) = self.first_gate.clone() {
                return Ok(stream::once(async move {
                    entered.notify_one();
                    release.notified().await;
                    events
                })
                .flat_map(stream::iter)
                .boxed_local());
            }
            return Ok(stream::iter(events).boxed_local());
        }
        let text = "tool done";
        let events = vec![
            ModelEvent::Start,
            ModelEvent::TextStart { index: 0 },
            ModelEvent::TextDelta {
                index: 0,
                delta: text.to_string(),
            },
            ModelEvent::TextEnd {
                index: 0,
                content: text.to_string(),
            },
            ModelEvent::Done {
                reason: DoneReason::Stop,
                usage: None,
                replay: vec![],
            },
        ];
        if let Some((entered, release)) = self.second_gate.clone() {
            return Ok(stream::once(async move {
                entered.notify_one();
                release.notified().await;
                events
            })
            .flat_map(stream::iter)
            .boxed_local());
        }
        Ok(stream::iter(events).boxed_local())
    }
}

struct EchoTool;

impl Tool for EchoTool {
    fn name(&self) -> &str {
        "echo"
    }

    fn run(&self, arguments: &str, _ctx: &ToolCtx) -> Result<ToolOutput, String> {
        Ok(ToolOutput::ok(format!("echo:{arguments}")))
    }
}

struct LongTool {
    finished: Arc<AtomicBool>,
}

impl Tool for LongTool {
    fn name(&self) -> &str {
        "echo"
    }

    fn run(&self, arguments: &str, ctx: &ToolCtx) -> Result<ToolOutput, String> {
        ctx.progress("halfway");
        std::thread::sleep(Duration::from_millis(1500));
        self.finished.store(true, Ordering::SeqCst);
        Ok(ToolOutput::ok(format!("echo:{arguments}")))
    }
}

fn sse_json_events(raw: &str) -> Vec<(String, Value)> {
    raw.split("\n\n")
        .filter_map(|frame| {
            let event = frame
                .lines()
                .find_map(|line| line.strip_prefix("event: "))?;
            let data = frame.lines().find_map(|line| line.strip_prefix("data: "))?;
            Some((event.to_string(), serde_json::from_str(data).ok()?))
        })
        .collect()
}

async fn raw_http_get(port: u16, target: &str, extra_headers: &str) -> String {
    let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let request = format!(
        "GET {target} HTTP/1.1\r\n\
         host: local\r\n\
         connection: close\r\n\
         {extra_headers}\r\n"
    );
    sock.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
        .await
        .expect("HTTP 响应应结束")
        .expect("读取 HTTP 响应失败");
    String::from_utf8(raw).expect("HTTP 响应应为 UTF-8")
}

async fn raw_http_request(port: u16, request: &str) -> String {
    let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    sock.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
        .await
        .expect("HTTP 响应应结束")
        .expect("读取 HTTP 响应失败");
    String::from_utf8_lossy(&raw).into_owned()
}

async fn post_json(port: u16, path: &str, body: &str) -> (u16, String) {
    let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let request = format!(
        "POST {path} HTTP/1.1\r\n\
         host: local\r\n\
         content-type: application/json\r\n\
         content-length: {len}\r\n\
         connection: close\r\n\r\n\
         {body}",
        len = body.len(),
        body = body
    );
    sock.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    sock.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status = text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .unwrap_or(0);
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status, body)
}

async fn raw_post_with_headers(port: u16, headers: &str, body: &str) -> String {
    let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let request = format!(
        "POST /v1/withdraw HTTP/1.1\r\n\
         host: local\r\n\
         content-type: application/json\r\n\
         {headers}\
         connection: close\r\n\r\n\
         {body}"
    );
    sock.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
        .await
        .expect("HTTP 响应应结束")
        .expect("读取 HTTP 响应失败");
    String::from_utf8_lossy(&raw).into_owned()
}

async fn wait_calls(calls: &Rc<Cell<usize>>, expected: usize) {
    for _ in 0..100 {
        if calls.get() >= expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("模型调用未达到 {expected} 次，实际 {}", calls.get());
}

#[cfg(feature = "observability")]
#[tokio::test]
async fn http_connection_request_and_output_are_observed_without_url_or_body_secrets() {
    LocalSet::new()
        .run_until(async {
            use fasthi_loop::observability::{
                FactQuery, MemoryFactStore, Observation, ObservationConfig,
            };

            let observation = Observation::with_store(
                Box::new(MemoryFactStore::new()),
                ObservationConfig::default(),
            )
            .unwrap();
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }))
            .add_loop_sink(observation.agent("http-observation-test").into_sink());
            let mut host = Host::new(agent).unwrap();
            host.set_event_sink(Arc::new(observation.host()));
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"HTTP_BODY_MUST_NOT_BE_RECORDED","request_id":"obs-http-r1"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");
            wait_calls(&calls, 1).await;
            let (status, replay_body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"REPLAY_MUST_NOT_OVERWRITE_ORIGIN","request_id":"obs-http-r1"}"#,
            )
            .await;
            assert_eq!(status, 200, "重放应返回原提交：{replay_body}");
            let (status, _) = post_json(
                port,
                "/v1/turns?access_token=QUERY_SECRET_MUST_NOT_BE_RECORDED",
                r#"{"text":"HTTP_BODY_MUST_NOT_BE_RECORDED","request_id":"obs-http-r2"}"#,
            )
            .await;
            assert_eq!(status, 400);

            let mut facts = Vec::new();
            for _ in 0..100 {
                facts = observation
                    .query(&FactQuery::new().limit(1000))
                    .unwrap()
                    .facts;
                if facts
                    .iter()
                    .filter(|fact| fact.kind == "http.connection.closed")
                    .count()
                    >= 3
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            for kind in [
                "http.connection.accepted",
                "http.request.received",
                "http.response.headers_written",
                "http.output.closed",
                "http.connection.closed",
            ] {
                assert!(facts.iter().any(|fact| fact.kind == kind), "缺少 {kind}");
            }
            let request = facts
                .iter()
                .find(|fact| fact.kind == "http.request.received")
                .unwrap();
            assert_eq!(request.data["route"], "/v1/turns");
            assert_eq!(request.data["method"], "POST");

            let accepted = facts
                .iter()
                .find(|fact| {
                    fact.kind == "http.submission.accepted"
                        && fact.data.get("request_id").and_then(Value::as_str)
                            == Some("obs-http-r1")
                })
                .unwrap();
            let original_operation = accepted.operation_id.clone();
            let replayed = facts
                .iter()
                .find(|fact| fact.kind == "http.submission.replayed")
                .unwrap();
            assert_ne!(replayed.operation_id, original_operation);
            let submitted: Vec<_> = facts
                .iter()
                .filter(|fact| {
                    fact.kind == "session.submission.submitted"
                        && fact.data.get("request_id").and_then(Value::as_str)
                            == Some("obs-http-r1")
                })
                .collect();
            assert_eq!(submitted.len(), 1, "幂等重放不得产生第二次首次提交");
            assert_eq!(
                submitted[0].caused_by.as_deref(),
                Some(original_operation.as_str())
            );
            let turn = facts
                .iter()
                .find(|fact| fact.kind == "turn.started")
                .unwrap();
            assert_eq!(turn.caused_by.as_deref(), Some(original_operation.as_str()));
            let output = facts
                .iter()
                .find(|fact| {
                    fact.kind == "http.output.closed" && fact.operation_id == original_operation
                })
                .unwrap();
            assert_eq!(
                output.data.get("request_id").and_then(Value::as_str),
                Some("obs-http-r1")
            );

            let serialized = serde_json::to_string(&facts).unwrap();
            assert!(!serialized.contains("HTTP_BODY_MUST_NOT_BE_RECORDED"));
            assert!(!serialized.contains("REPLAY_MUST_NOT_OVERWRITE_ORIGIN"));
            assert!(!serialized.contains("QUERY_SECRET_MUST_NOT_BE_RECORDED"));
        })
        .await;
}

#[tokio::test]
async fn http_submit_drives_agent_and_dedupes_request_id() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;

            // 合法的来源 / 定向 / 模式字段应被接受。
            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"你好","request_id":"r1","source":"user_text","audience":"all","mode":"follow_up"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");
            assert!(body.contains("r1"), "响应应回显 request_id：{body}");
            wait_calls(&calls, 1).await;
            let first = wait_status(port, "r1", "answered").await;
            assert!(first.contains("\"result\":\"ok\""), "{first}");

            // 相同 request_id 的已完成重试：直接回放既有状态与结果，不再入队。
            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"你好（重试）","request_id":"r1"}"#,
            )
            .await;
            assert_eq!(status, 200, "已知提交应返回当前快照：{body}");
            let replay: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(replay["request_id"], "r1");
            assert_eq!(replay["status"], "answered");
            assert_eq!(replay["result"], "ok");

            // 已知键的重试不要求重复首次正文，也不重新校验其它提交字段。
            for retry_body in [
                r#"{"request_id":"r1"}"#,
                r#"{"text":"应忽略","request_id":"r1","source":42,"audience":{"persona":7},"mode":"bad"}"#,
                r#"{"text":"应忽略","request_id":"r1","source":"bad-source","mode":"bad-mode","future_option":true}"#,
            ] {
                let (status, body) = post_json(port, "/v1/turns", retry_body).await;
                assert_eq!(status, 200, "已知提交应优先回放：{body}");
                let replay: serde_json::Value = serde_json::from_str(&body).unwrap();
                assert_eq!(replay["request_id"], "r1");
                assert_eq!(replay["status"], "answered");
                assert_eq!(replay["result"], "ok");
            }

            // 用一个新 request_id 作为驱动同步点，确认重复 r1 没有产生第二次模型调用。
            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"第二条","request_id":"r2"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");
            wait_calls(&calls, 2).await;
            wait_status(port, "r2", "answered").await;

            assert_eq!(calls.get(), 2, "重复 request_id 不得触发额外模型调用");
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_task_host_drives_http_turn_through_persistent_agent_task() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let store = fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap();
            let tasks = fasthi_loop::SharedTaskRuntime::open(store).unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"走任务表","request_id":"task-host-1"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");
            let snapshot = wait_status(port, "task-host-1", "answered").await;
            assert!(snapshot.contains("\"result\":\"ok\""), "{snapshot}");
            assert_eq!(calls.get(), 1);

            let mut record = None;
            for _ in 0..100 {
                for n in 0..16 {
                    let Some(candidate) = tasks.task(&format!("host-agent-drain-{n}")).unwrap()
                    else {
                        continue;
                    };
                    let contains_request = matches!(
                        candidate.outcome.as_ref(),
                        Some(fasthi_loop::TaskOutcome::Completed { result })
                            if result["request_ids"] == serde_json::json!(["task-host-1"])
                    );
                    if contains_request {
                        record = Some(candidate);
                        break;
                    }
                }
                if record.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let record = record.expect("应能通过 request_id 找到实际处理它的 drain task");
            assert_eq!(record.kind, "fasthi.agent-drain");
            let Some(fasthi_loop::TaskOutcome::Completed { result }) = record.outcome else {
                panic!("应为 Completed outcome：{record:?}");
            };
            assert_eq!(result["end"], "completed");
            assert_eq!(result["request_ids"], serde_json::json!(["task-host-1"]));
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_task_host_creates_agent_input_and_replays_idempotently() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let store = fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap();
            let tasks = fasthi_loop::SharedTaskRuntime::open(store).unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let body = r#"{"id":"task-with-input","kind":"fasthi.agent-drain","input":{"text":"由任务输入驱动"}}"#;
            let (status, response) = post_json(port, "/v1/tasks", body).await;
            assert_eq!(status, 202, "body={response}");

            let mut terminal = None;
            for _ in 0..100 {
                if let Some(record) = tasks.task("task-with-input").unwrap() {
                    if record.status == fasthi_loop::scheduler::TaskStatus::Terminal {
                        terminal = Some(record);
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let record = terminal.expect("带 input 的任务应执行到 Terminal");
            let Some(fasthi_loop::TaskOutcome::Completed { result }) = record.outcome else {
                panic!("任务应 Completed：{record:?}");
            };
            assert_eq!(
                result["request_ids"].as_array().map(Vec::len),
                Some(1),
                "任务 input 应形成一条 Agent 提交：{result}"
            );
            assert_eq!(calls.get(), 1, "空 Agent 队列也必须由 task.input 驱动模型");

            let (status, replay) = post_json(port, "/v1/tasks", body).await;
            assert_eq!(status, 200, "同输入创建应幂等回放：{replay}");
            assert_eq!(calls.get(), 1, "Terminal 任务回放不得再次执行");

            let (status, conflict) = post_json(
                port,
                "/v1/tasks",
                r#"{"id":"task-with-input","kind":"fasthi.agent-drain","input":{"text":"不同输入"}}"#,
            )
            .await;
            assert_eq!(status, 409, "同 id 不同 input 不得静默复用：{conflict}");
            assert_eq!(calls.get(), 1);
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_task_host_background_create_controls_abort_cascade() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            use fasthi_loop::scheduler::{Clock, SystemClock, TaskStatus};
            let until = SystemClock.now_ms() + 60_000;
            let parent = format!(
                r#"{{"id":"bg-parent","kind":"fasthi.agent-drain","until_ms":{until}}}"#
            );
            let (status, body) = post_json(port, "/v1/tasks", &parent).await;
            assert_eq!(status, 202, "body={body}");

            let background = format!(
                r#"{{"id":"bg-child","kind":"fasthi.agent-drain","owner":"bg-parent","until_ms":{until},"background":true}}"#
            );
            let (status, body) = post_json(port, "/v1/tasks", &background).await;
            assert_eq!(status, 202, "后台子任务创建应被接受：{body}");
            let record: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(record["background"], true, "{record}");

            let foreground = format!(
                r#"{{"id":"fg-child","kind":"fasthi.agent-drain","owner":"bg-parent","until_ms":{until},"background":false}}"#
            );
            let (status, body) = post_json(port, "/v1/tasks", &foreground).await;
            assert_eq!(status, 202, "body={body}");
            let record: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(record["background"], false, "{record}");

            let (status, body) = post_json(port, "/v1/tasks/bg-parent/abort", "").await;
            assert_eq!(status, 200, "body={body}");

            let mut parent_terminal = false;
            let mut foreground_terminal = false;
            for _ in 0..250 {
                parent_terminal = tasks
                    .task("bg-parent")
                    .unwrap()
                    .is_some_and(|record| record.status == TaskStatus::Terminal);
                foreground_terminal = tasks
                    .task("fg-child")
                    .unwrap()
                    .is_some_and(|record| record.status == TaskStatus::Terminal);
                if parent_terminal && foreground_terminal {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(parent_terminal, "owner 应完成前台 abort 收尾");
            assert!(foreground_terminal, "前台子任务应被级联中止");

            let background_record = tasks.task("bg-child").unwrap().expect("后台子任务应保留");
            assert!(!background_record.abort_requested);
            assert_eq!(background_record.status, TaskStatus::Sleeping);
            assert_eq!(calls.get(), 0, "未到期 Sleeping 任务不应调用模型");

            let (status, replay) = post_json(port, "/v1/tasks", &background).await;
            assert_eq!(status, 200, "相同 background 回放应幂等：{replay}");
            let changed = background.replace(
                "\"background\":true",
                "\"background\":false",
            );
            let (status, conflict) = post_json(port, "/v1/tasks", &changed).await;
            assert_eq!(status, 409, "不同 background 不得静默复用：{conflict}");
            assert_eq!(conflict, r#"{"error":"task_background_conflict"}"#);
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_task_host_input_source_and_audience_reach_submission() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let input = r#"{"text":"定时任务定向输入","source":"scheduled","audience":{"persona":"alice"}}"#;
            let body = format!(
                r#"{{"id":"task-meta","kind":"fasthi.agent-drain","input":{input}}}"#
            );
            let (status, response) = post_json(port, "/v1/tasks", &body).await;
            assert_eq!(status, 202, "source/audience 应被任务输入接受：{response}");

            use fasthi_loop::scheduler::TaskStatus;
            let mut terminal = false;
            for _ in 0..250 {
                terminal = tasks
                    .task("task-meta")
                    .unwrap()
                    .is_some_and(|record| record.status == TaskStatus::Terminal);
                if terminal {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(terminal, "任务应完成");
            assert_eq!(calls.get(), 1);

            let (status, submission) = get_json(
                port,
                "/v1/submissions/fasthi-agent-task-input%3Atask-meta",
            )
            .await;
            assert_eq!(status, 200, "确定性 request_id 应可查询：{submission}");
            let submission: serde_json::Value = serde_json::from_str(&submission).unwrap();
            assert_eq!(submission["source"], "scheduled", "{submission}");
            assert_eq!(submission["audience"]["persona"], "alice", "{submission}");

            for (input, expected_error) in [
                (r#"{"text":"x","source":"bad-source"}"#, "未知 source"),
                (r#"{"text":"x","audience":"nobody"}"#, "未知 audience"),
                (
                    r#"{"text":"x","audience":{"persona":"  "}}"#,
                    "persona 不能为空",
                ),
                (
                    r#"{"text":"x","audience":{"persona":"alice","extra":true}}"#,
                    "audience",
                ),
            ] {
                let body = format!(
                    r#"{{"id":"bad-meta","kind":"fasthi.agent-drain","input":{input}}}"#
                );
                let (status, response) = post_json(port, "/v1/tasks", &body).await;
                assert_eq!(status, 400, "非法元数据应在创建前拒绝：{response}");
                assert!(response.contains(expected_error), "{response}");
                assert!(tasks.task("bad-meta").unwrap().is_none());
            }
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_task_host_abandon_on_restart_create_replay_conflict() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let until = {
                use fasthi_loop::scheduler::Clock;
                fasthi_loop::scheduler::SystemClock.now_ms() + 60_000
            };
            let body = format!(
                r#"{{"id":"abandon-http","kind":"fasthi.agent-drain","until_ms":{until},"abandon_on_restart":true}}"#
            );
            let (status, response) = post_json(port, "/v1/tasks", &body).await;
            assert_eq!(status, 202, "body={response}");
            let record: serde_json::Value = serde_json::from_str(&response).unwrap();
            assert_eq!(record["abandon_on_restart"], true, "{record}");
            assert!(tasks.task("abandon-http").unwrap().unwrap().abandon_on_restart);

            let (status, replay) = post_json(port, "/v1/tasks", &body).await;
            assert_eq!(status, 200, "相同创建约束应幂等：{replay}");
            let omitted = body.replace(",\"abandon_on_restart\":true", "");
            let (status, replay) = post_json(port, "/v1/tasks", &omitted).await;
            assert_eq!(status, 200, "省略显式约束的旧调用方仍应兼容：{replay}");

            let changed = body.replace(
                "\"abandon_on_restart\":true",
                "\"abandon_on_restart\":false",
            );
            let (status, conflict) = post_json(port, "/v1/tasks", &changed).await;
            assert_eq!(status, 409, "不同 abandon_on_restart 不得静默复用：{conflict}");
            assert_eq!(
                conflict,
                r#"{"error":"task_abandon_on_restart_conflict"}"#
            );
            assert_eq!(calls.get(), 0, "未到期任务不应调用模型");
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_task_host_get_reads_external_commit_before_discovery() {
    LocalSet::new()
        .run_until(async {
            use fasthi_loop::store::DurableStore;

            let unique = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let db = std::env::temp_dir().join(format!(
                "fasti-task-get-fresh-{}-{unique}.sqlite3",
                std::process::id()
            ));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap(),
            )
            .unwrap();
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let handle = host.handle();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::task::spawn_local(host.serve(listener));

            let until = {
                use fasthi_loop::scheduler::Clock;
                fasthi_loop::scheduler::SystemClock.now_ms() + 60_000
            };
            let body =
                format!(r#"{{"id":"fresh-http","kind":"fasthi.agent-drain","until_ms":{until}}}"#);
            let (status, response) = post_json(port, "/v1/tasks", &body).await;
            assert_eq!(status, 202, "body={response}");

            let mut external = fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap();
            let mut persisted = tasks.task("fresh-http").unwrap().unwrap();
            persisted.abort_requested = true;
            external
                .commit(|tx| tx.put_task(persisted))
                .expect("外部写者应能提交任务记录");
            drop(external);

            let (status, response) = get_json(port, "/v1/tasks/fresh-http").await;
            assert_eq!(status, 200, "body={response}");
            let record: serde_json::Value = serde_json::from_str(&response).unwrap();
            assert_eq!(
                record["abort_requested"], true,
                "单任务 GET 应读取已提交的最新持久行，而不是等低频 discovery：{response}"
            );
            assert!(
                !tasks.task("fresh-http").unwrap().unwrap().abort_requested,
                "只读 GET 不得把外部记录合并进本地调度表"
            );
            assert_eq!(calls.get(), 0);

            handle.shutdown();
            tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .expect("Host 应及时停止")
                .unwrap()
                .unwrap();
            for suffix in ["", "-wal", "-shm"] {
                let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
                let _ = std::fs::remove_file(path);
            }
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_task_host_list_projects_external_commit_before_discovery() {
    LocalSet::new()
        .run_until(async {
            let unique = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let db = std::env::temp_dir().join(format!(
                "fasti-task-list-fresh-{}-{unique}.sqlite3",
                std::process::id()
            ));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap(),
            )
            .unwrap();
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let handle = host.handle();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::task::spawn_local(host.serve(listener));

            let until = fasthi_loop::scheduler::SystemClock.now_ms() + 60_000;
            for id in ["list-a-abort", "list-b-terminal"] {
                let body =
                    format!(r#"{{"id":"{id}","kind":"fasthi.agent-drain","until_ms":{until}}}"#);
                let (status, response) = post_json(port, "/v1/tasks", &body).await;
                assert_eq!(status, 202, "body={response}");
            }

            let mut external = fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap();
            let mut table = TaskTable::open(&mut external).unwrap();
            table
                .transact(&mut external, |table| {
                    assert!(table.request_abort("list-a-abort"));
                    assert!(table.complete(
                        "list-b-terminal",
                        TaskOutcome::Completed {
                            result: serde_json::Value::Null,
                        },
                    ));
                })
                .unwrap();
            drop(table);
            drop(external);

            let (status, response) =
                get_json(port, "/v1/tasks?status=terminal&after_id=list-a-abort").await;
            assert_eq!(status, 200, "body={response}");
            let body: Value = serde_json::from_str(&response).unwrap();
            let ids: Vec<_> = body["tasks"]
                .as_array()
                .unwrap()
                .iter()
                .map(|task| task["id"].as_str().unwrap())
                .collect();
            assert_eq!(
                ids,
                vec!["list-b-terminal"],
                "列表必须先应用持久 Terminal 投影再过滤 status：{response}"
            );

            let (status, response) = get_json(port, "/v1/tasks?status=sleeping").await;
            assert_eq!(status, 200, "body={response}");
            let body: Value = serde_json::from_str(&response).unwrap();
            let listed = body["tasks"].as_array().unwrap();
            assert_eq!(listed.len(), 1, "{response}");
            assert_eq!(listed[0]["id"], "list-a-abort", "{response}");
            assert_eq!(listed[0]["abort_requested"], true, "{response}");
            assert_eq!(body["has_more"], false, "{response}");

            assert!(
                !tasks.task("list-a-abort").unwrap().unwrap().abort_requested,
                "列表读投影不得修改本地调度表"
            );
            assert_eq!(
                tasks.task("list-b-terminal").unwrap().unwrap().status,
                TaskStatus::Sleeping
            );
            assert_eq!(calls.get(), 0);

            handle.shutdown();
            tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .expect("Host 应及时停止")
                .unwrap()
                .unwrap();
            for suffix in ["", "-wal", "-shm"] {
                let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
                let _ = std::fs::remove_file(path);
            }
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_task_host_image_input_reaches_submission() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let input = r#"{"images":[{"data_b64":"iVBORw0KGgoAAAANSUhEUg==","mime_type":"IMAGE/PNG; charset=binary"}]}"#;
            let body = format!(
                r#"{{"id":"task-image","kind":"fasthi.agent-drain","input":{input}}}"#
            );
            let (status, response) = post_json(port, "/v1/tasks", &body).await;
            assert_eq!(status, 202, "纯图片任务输入应被接受：{response}");

            use fasthi_loop::scheduler::TaskStatus;
            let mut terminal = false;
            for _ in 0..250 {
                terminal = tasks
                    .task("task-image")
                    .unwrap()
                    .is_some_and(|record| record.status == TaskStatus::Terminal);
                if terminal {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(terminal, "图片输入任务应完成");
            assert_eq!(calls.get(), 1);

            let (status, submission) = get_json(
                port,
                "/v1/submissions/fasthi-agent-task-input%3Atask-image",
            )
            .await;
            assert_eq!(status, 200, "确定性 request_id 应可查询：{submission}");
            let submission: serde_json::Value = serde_json::from_str(&submission).unwrap();
            assert_eq!(submission["image_count"], 1, "{submission}");
            assert_eq!(submission["text_preview"], "", "{submission}");

            for (input, expected_error) in [
                (
                    r#"{"text":"看图","images":[{"data_b64":"not base64!","mime_type":"image/png"}]}"#,
                    "images",
                ),
                (
                    r#"{"text":"看图","images":[{"data_b64":"iVBORw0KGgoAAAANSUhEUg==","mime_type":"image/png","width":1}]}"#,
                    "images",
                ),
            ] {
                let body = format!(
                    r#"{{"id":"bad-image-task","kind":"fasthi.agent-drain","input":{input}}}"#
                );
                let (status, response) = post_json(port, "/v1/tasks", &body).await;
                assert_eq!(status, 400, "非法图片应在创建前拒绝：{response}");
                assert!(response.contains(expected_error), "{response}");
                assert!(tasks.task("bad-image-task").unwrap().is_none());
            }
            assert_eq!(calls.get(), 1, "非法输入不得调用模型");
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_task_host_rejects_changed_initial_schedule_on_replay() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            use fasthi_loop::scheduler::{Clock, SystemClock, TaskStatus};
            let until = SystemClock.now_ms() + 60_000;
            let sleep_body = format!(
                r#"{{"id":"sleep-create-once","kind":"fasthi.agent-drain","until_ms":{until}}}"#
            );
            let (status, body) = post_json(port, "/v1/tasks", &sleep_body).await;
            assert_eq!(status, 202, "body={body}");
            let (status, body) = post_json(port, "/v1/tasks/sleep-create-once/abort", "").await;
            assert_eq!(status, 200, "body={body}");
            let mut terminal = false;
            for _ in 0..250 {
                terminal = tasks
                    .task("sleep-create-once")
                    .unwrap()
                    .is_some_and(|record| record.status == TaskStatus::Terminal);
                if terminal {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(terminal, "abort 后应清空当前 until 并进入 Terminal");

            let (status, replay) = post_json(port, "/v1/tasks", &sleep_body).await;
            assert_eq!(status, 200, "相同创建期 until 应幂等：{replay}");
            let changed_until = sleep_body.replace(
                &format!("\"until_ms\":{until}"),
                &format!("\"until_ms\":{}", until + 1),
            );
            let (status, conflict) = post_json(port, "/v1/tasks", &changed_until).await;
            assert_eq!(status, 409, "终态后也不能把不同 until 静默视为同一创建：{conflict}");
            assert_eq!(conflict, r#"{"error":"task_creation_schedule_conflict"}"#);

            let dependency = format!(
                r#"{{"id":"wait-dep","kind":"fasthi.agent-drain","until_ms":{until}}}"#
            );
            let (status, body) = post_json(port, "/v1/tasks", &dependency).await;
            assert_eq!(status, 202, "body={body}");
            let wait_body = r#"{"id":"wait-create-once","kind":"fasthi.agent-drain","waiting_on":["wait-dep"],"wait_mode":"any"}"#;
            let (status, body) = post_json(port, "/v1/tasks", wait_body).await;
            assert_eq!(status, 202, "body={body}");
            let (status, replay) = post_json(port, "/v1/tasks", wait_body).await;
            assert_eq!(status, 200, "相同等待图应幂等：{replay}");
            let changed_mode = wait_body.replace("\"wait_mode\":\"any\"", "\"wait_mode\":\"all\"");
            let (status, conflict) = post_json(port, "/v1/tasks", &changed_mode).await;
            assert_eq!(status, 409, "不同 wait_mode 不得静默复用：{conflict}");
            assert_eq!(conflict, r#"{"error":"task_creation_schedule_conflict"}"#);
            let changed_dependencies =
                wait_body.replace("\"wait-dep\"", "\"not-loaded-dep\"");
            let (status, conflict) = post_json(port, "/v1/tasks", &changed_dependencies).await;
            assert_eq!(status, 409, "不同 waiting_on 不得静默复用：{conflict}");
            assert_eq!(conflict, r#"{"error":"task_creation_schedule_conflict"}"#);
            assert_eq!(calls.get(), 0);
        })
        .await;
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[tokio::test(start_paused = true)]
async fn task_host_requeue_wake_finishes_before_discovery_tick() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use fasthi_loop::scheduler::{TaskOutcome, TaskStatus};
    use fasthi_loop::store::{DurableStore, Snapshot, StoreError, StoreTx};

    const TASK_ID: &str = "host-agent-drain-0";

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
            work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
        ) -> Result<R, StoreError> {
            if self.armed.load(Ordering::SeqCst) && self.remaining > 0 {
                self.remaining -= 1;
                self.injections.fetch_add(1, Ordering::SeqCst);
                return Err(StoreError::Conflict {
                    task_id: Some(TASK_ID.to_string()),
                    message: "injected host terminal receipt conflict".to_string(),
                });
            }
            self.inner.commit(work)
        }

        fn replay(&self) -> Snapshot {
            self.inner.replay()
        }

        fn task_records(&self) -> Result<Vec<fasthi_loop::TaskRecord>, StoreError> {
            self.inner.task_records()
        }
    }

    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let armed = Arc::new(AtomicBool::new(false));
            let injections = Arc::new(AtomicUsize::new(0));
            let unique = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let journal = std::env::temp_dir().join(format!(
                "fasti-host-requeue-{}-{unique}.jsonl",
                std::process::id()
            ));
            let mut agent = Agent::new(Box::new(ArmAfterFirstRequest {
                inner: CountModel {
                    calls: calls.clone(),
                },
                armed: armed.clone(),
            }))
            .journal(&journal, "host-requeue-e2e")
            .unwrap();
            agent
                .enqueue(Turn::new("冲突后立即续跑").request_id("host-requeue-1"))
                .unwrap();

            let store = ConflictReceipts {
                inner: fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
                armed,
                remaining: 3,
                injections: injections.clone(),
            };
            let tasks = fasthi_loop::SharedTaskRuntime::open(store).unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let host_handle = host.handle();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let server = tokio::task::spawn_local(host.serve(listener));

            let started_at = tokio::time::Instant::now();
            let record = tokio::time::timeout(Duration::from_millis(500), async {
                loop {
                    if let Some(record) = tasks.task(TASK_ID).unwrap() {
                        if record.status == TaskStatus::Terminal {
                            break record;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("重排通知应在一秒 discovery tick 前完成第二次 drain");

            assert!(started_at.elapsed() < Duration::from_millis(500));
            assert_eq!(injections.load(Ordering::SeqCst), 3);
            assert_eq!(calls.get(), 1, "第二次 drain 必须复用已完成的模型步骤");
            assert_eq!(record.attempt, 2);
            assert_eq!(record.restarts, 1);
            assert!(matches!(
                record.outcome.as_ref(),
                Some(TaskOutcome::Completed { result })
                    if result["request_ids"] == serde_json::json!(["host-requeue-1"])
            ));

            host_handle.shutdown();
            tokio::time::timeout(Duration::from_secs(1), server)
                .await
                .expect("Host 应在终结后及时停止")
                .expect("Host 驱动任务不应崩溃")
                .expect("Host 正常关闭");
            let ledger = Ledger::open_readonly(&journal).unwrap();
            let user_records = ledger
                .records()
                .iter()
                .filter(|record| matches!(record.event, Event::User(_)))
                .count();
            assert_eq!(user_records, 1, "重排不得重复写入 User");
            drop(ledger);
            let _ = std::fs::remove_file(journal);
        })
        .await;
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[tokio::test(start_paused = true)]
async fn task_host_reopens_and_reuses_interrupted_agent_drain() {
    use fasthi_loop::scheduler::{TaskOutcome, TaskStatus, TaskTable};

    const TASK_ID: &str = "host-agent-drain-0";

    LocalSet::new()
        .run_until(async {
            let unique = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let journal = std::env::temp_dir().join(format!(
                "fasti-host-restart-{}-{unique}.jsonl",
                std::process::id()
            ));
            let db = journal.with_extension("tasks.sqlite");

            {
                let mut agent = Agent::new(Box::new(CountModel {
                    calls: Rc::new(Cell::new(0)),
                }))
                .journal(&journal, "host-restart-enqueue")
                .unwrap();
                agent
                    .enqueue(Turn::new("崩溃后继续").request_id("host-restart-1"))
                    .unwrap();
            }
            {
                let mut store = fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap();
                let mut table = TaskTable::open(&mut store).unwrap();
                table.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION);
                table
                    .transact(&mut store, |table| {
                        table.add_pending_kind(TASK_ID, AGENT_DRAIN_KIND, None, true);
                    })
                    .unwrap();
                let claimed = table
                    .transact(&mut store, |table| table.reserve_next(0))
                    .unwrap();
                assert_eq!(claimed.map(|task| task.id).as_deref(), Some(TASK_ID));
            }

            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }))
            .journal(&journal, "host-restart-recover")
            .unwrap();
            let store = fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap();
            let tasks = fasthi_loop::SharedTaskRuntime::open(store).unwrap();
            let recovered = tasks.task(TASK_ID).unwrap().unwrap();
            assert_eq!(recovered.status, TaskStatus::Pending);
            assert_eq!(recovered.restarts, 1);

            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let host_handle = host.handle();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let server = tokio::task::spawn_local(host.serve(listener));

            let record = tokio::time::timeout(Duration::from_millis(500), async {
                loop {
                    if let Some(record) = tasks.task(TASK_ID).unwrap() {
                        if record.status == TaskStatus::Terminal {
                            break record;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("Host 应在启动唤醒后完成恢复的 drain task");

            assert_eq!(record.attempt, 2);
            assert_eq!(record.restarts, 0, "首次 bind 进展会清零重启计数");
            assert_eq!(calls.get(), 1);
            assert!(matches!(
                record.outcome.as_ref(),
                Some(TaskOutcome::Completed { result })
                    if result["request_ids"] == serde_json::json!(["host-restart-1"])
            ));
            assert!(tasks.task("host-agent-drain-1").unwrap().is_none());

            host_handle.shutdown();
            tokio::time::timeout(Duration::from_secs(1), server)
                .await
                .expect("Host 应及时停止")
                .expect("Host 驱动任务不应崩溃")
                .expect("Host 正常关闭");
            drop(tasks);

            let ledger = Ledger::open_readonly(&journal).unwrap();
            let user_records = ledger
                .records()
                .iter()
                .filter(|record| matches!(record.event, Event::User(_)))
                .count();
            assert_eq!(user_records, 1);
            drop(ledger);

            for path in [
                journal,
                db.clone(),
                std::path::PathBuf::from(format!("{}-wal", db.display())),
                std::path::PathBuf::from(format!("{}-shm", db.display())),
            ] {
                let _ = std::fs::remove_file(path);
            }
        })
        .await;
}

#[cfg(all(feature = "sqlite", feature = "jsonl"))]
#[tokio::test(start_paused = true)]
async fn task_host_reopens_after_lost_terminal_receipt_without_model_replay() {
    use std::sync::atomic::AtomicUsize;

    use fasthi_loop::scheduler::{TaskOutcome, TaskStatus};
    use fasthi_loop::store::{DurableStore, Snapshot, StoreError, StoreTx};

    const TASK_ID: &str = "host-agent-drain-0";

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

    struct FailReceiptAfterModel {
        inner: fasthi_loop::sqlite_store::SqliteStore,
        armed: Arc<AtomicBool>,
        injected: Arc<AtomicBool>,
        injections: Arc<AtomicUsize>,
        failed: Arc<Notify>,
    }

    impl DurableStore for FailReceiptAfterModel {
        fn commit<R>(
            &mut self,
            work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
        ) -> Result<R, StoreError> {
            // bind 与 reserve 都发生在模型调用前；模型返回后的首个任务提交
            // 就是本次 drain 的终态回执。测试末尾的 Running / bind 断言守住这个前提。
            if self.armed.load(Ordering::SeqCst) && !self.injected.swap(true, Ordering::SeqCst) {
                self.injections.fetch_add(1, Ordering::SeqCst);
                self.failed.notify_one();
                return Err(StoreError::Backend(
                    "injected host terminal receipt failure".to_string(),
                ));
            }
            self.inner.commit(work)
        }

        fn replay(&self) -> Snapshot {
            self.inner.replay()
        }

        fn task_records(&self) -> Result<Vec<fasthi_loop::TaskRecord>, StoreError> {
            self.inner.task_records()
        }
    }

    LocalSet::new()
        .run_until(async {
            let unique = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let journal = std::env::temp_dir().join(format!(
                "fasti-host-lost-receipt-{}-{unique}.jsonl",
                std::process::id()
            ));
            let db = journal.with_extension("tasks.sqlite");

            {
                let mut agent = Agent::new(Box::new(CountModel {
                    calls: Rc::new(Cell::new(0)),
                }))
                .journal(&journal, "host-lost-receipt-enqueue")
                .unwrap();
                agent
                    .enqueue(Turn::new("回执丢失不重放").request_id("host-lost-receipt-1"))
                    .unwrap();
            }

            let first_calls = Rc::new(Cell::new(0));
            let armed = Arc::new(AtomicBool::new(false));
            let injected = Arc::new(AtomicBool::new(false));
            let injections = Arc::new(AtomicUsize::new(0));
            let failed = Arc::new(Notify::new());
            let first_agent = Agent::new(Box::new(ArmAfterFirstRequest {
                inner: CountModel {
                    calls: first_calls.clone(),
                },
                armed: armed.clone(),
            }))
            .journal(&journal, "host-lost-receipt-first")
            .unwrap();
            let first_store = FailReceiptAfterModel {
                inner: fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap(),
                armed,
                injected: injected.clone(),
                injections: injections.clone(),
                failed: failed.clone(),
            };
            let first_tasks = fasthi_loop::SharedTaskRuntime::open(first_store).unwrap();
            let first_host = Host::with_task_runtime(first_agent, first_tasks.clone()).unwrap();
            let first_handle = first_host.handle();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let first_server = tokio::task::spawn_local(first_host.serve(listener));

            tokio::time::timeout(Duration::from_secs(1), failed.notified())
                .await
                .expect("首次模型完成后应精确注入一次终态回执失败");
            assert_eq!(injections.load(Ordering::SeqCst), 1);
            assert_eq!(first_calls.get(), 1);
            let interrupted = first_tasks.task(TASK_ID).unwrap().unwrap();
            assert_eq!(interrupted.status, TaskStatus::Running);
            assert!(interrupted.outcome.is_none());
            assert_eq!(
                interrupted.checkpoint.as_ref().unwrap()["phase"],
                serde_json::json!("bind")
            );

            first_handle.shutdown();
            tokio::time::timeout(Duration::from_secs(1), first_server)
                .await
                .expect("第一个 Host 应在回执失败后正常停止")
                .expect("第一个 Host 驱动任务不应崩溃")
                .expect("第一个 Host 正常关闭");
            drop(first_handle);
            drop(first_tasks);

            let second_calls = Rc::new(Cell::new(0));
            let second_agent = Agent::new(Box::new(CountModel {
                calls: second_calls.clone(),
            }))
            .journal(&journal, "host-lost-receipt-reopen")
            .unwrap();
            let second_store = fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap();
            let second_tasks = fasthi_loop::SharedTaskRuntime::open(second_store).unwrap();
            let recovered = second_tasks.task(TASK_ID).unwrap().unwrap();
            assert_eq!(recovered.status, TaskStatus::Pending);
            assert_eq!(recovered.restarts, 1);
            assert_eq!(recovered.attempt, 1);

            let second_host = Host::with_task_runtime(second_agent, second_tasks.clone()).unwrap();
            let second_handle = second_host.handle();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let second_server = tokio::task::spawn_local(second_host.serve(listener));

            let record = tokio::time::timeout(Duration::from_millis(500), async {
                loop {
                    if let Some(record) = second_tasks.task(TASK_ID).unwrap() {
                        if record.status == TaskStatus::Terminal {
                            break record;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("第二个 Host 应复用恢复的 drain task 并完成终态回执");

            assert_eq!(record.attempt, 2);
            assert_eq!(second_calls.get(), 0, "已完成 turn 不得再次请求模型");
            assert_eq!(first_calls.get() + second_calls.get(), 1);
            assert!(matches!(
                record.outcome.as_ref(),
                Some(TaskOutcome::Completed { result })
                    if result["request_ids"] == serde_json::json!(["host-lost-receipt-1"])
            ));
            assert!(second_tasks.task("host-agent-drain-1").unwrap().is_none());

            second_handle.shutdown();
            tokio::time::timeout(Duration::from_secs(1), second_server)
                .await
                .expect("第二个 Host 应及时停止")
                .expect("第二个 Host 驱动任务不应崩溃")
                .expect("第二个 Host 正常关闭");
            drop(second_handle);
            drop(second_tasks);

            let ledger = Ledger::open_readonly(&journal).unwrap();
            let user_records = ledger
                .records()
                .iter()
                .filter(|record| matches!(record.event, Event::User(_)))
                .count();
            assert_eq!(user_records, 1, "重开与 bind 复用不得重复写 User");
            drop(ledger);

            for path in [
                journal,
                db.clone(),
                std::path::PathBuf::from(format!("{}-wal", db.display())),
                std::path::PathBuf::from(format!("{}-shm", db.display())),
            ] {
                let _ = std::fs::remove_file(path);
            }
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn post_tasks_creates_idempotent_agent_drain_without_overwriting_kind() {
    LocalSet::new()
        .run_until(async {
            use fasthi_loop::scheduler::TaskStatus;

            let calls = Rc::new(Cell::new(0));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let agent = Agent::new(Box::new(BlockNthModel {
                calls: calls.clone(),
                entered: entered.clone(),
                release: release.clone(),
                block_calls: vec![1],
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            tasks
                .transact(|table| {
                    table.add_pending_kind("external-kind-conflict", "other-kind", None, true);
                })
                .unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"第一条保持运行","request_id":"external-task-turn-1"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .expect("首个内部 task 应进入阻塞模型调用");

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"第二条交给显式 task","request_id":"external-task-turn-2"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");

            let create_body = serde_json::json!({
                "id": "external-agent-1",
                "kind": fasthi_loop::AGENT_DRAIN_KIND,
            })
            .to_string();
            let (status, body) = post_json(port, "/v1/tasks", &create_body).await;
            assert_eq!(status, 202, "body={body}");
            let created: fasthi_loop::TaskRecord =
                serde_json::from_str(&body).expect("创建响应应为任务记录");
            assert_eq!(created.id, "external-agent-1");
            assert_eq!(created.kind, fasthi_loop::AGENT_DRAIN_KIND);

            let conflict_body = serde_json::json!({
                "id": "external-kind-conflict",
                "kind": fasthi_loop::AGENT_DRAIN_KIND,
            })
            .to_string();
            let (status, body) = post_json(port, "/v1/tasks", &conflict_body).await;
            assert_eq!(status, 409, "body={body}");
            let unchanged = tasks.task("external-kind-conflict").unwrap().unwrap();
            assert_eq!(unchanged.kind, "other-kind");
            assert_eq!(unchanged.status, TaskStatus::Pending);

            let unsupported = serde_json::json!({
                "id": "external-unsupported",
                "kind": "other-kind",
            })
            .to_string();
            let (status, _) = post_json(port, "/v1/tasks", &unsupported).await;
            assert_eq!(status, 400);
            assert!(tasks.task("external-unsupported").unwrap().is_none());

            release.notify_one();
            wait_status(port, "external-task-turn-2", "answered").await;
            assert_eq!(calls.get(), 2);

            let mut external = None;
            for _ in 0..1000 {
                let record = tasks.task("external-agent-1").unwrap().unwrap();
                if record.status == TaskStatus::Terminal {
                    external = Some(record);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let record = external.expect("显式创建的 task 应完成第二条 turn");
            let Some(fasthi_loop::TaskOutcome::Completed { result }) = record.outcome else {
                panic!("显式 task 应为 Completed：{record:?}");
            };
            assert_eq!(
                result["request_ids"],
                serde_json::json!(["external-task-turn-2"])
            );

            let (status, body) = post_json(port, "/v1/tasks", &create_body).await;
            assert_eq!(status, 200, "终态同 id 同 kind 应幂等回放");
            let replayed: fasthi_loop::TaskRecord = serde_json::from_str(&body).unwrap();
            assert_eq!(replayed.status, TaskStatus::Terminal);
            assert_eq!(calls.get(), 2, "重复创建不得再次执行 task 或模型");
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn post_tasks_accepts_absolute_until_and_uses_existing_sleep_scheduler() {
    LocalSet::new()
        .run_until(async {
            use fasthi_loop::scheduler::{SystemClock, TaskStatus};

            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let future_until = SystemClock.now_ms() + 60_000;
            let future_body = serde_json::json!({
                "id": "external-future-task",
                "kind": fasthi_loop::AGENT_DRAIN_KIND,
                "until_ms": future_until,
            })
            .to_string();
            let (status, body) = post_json(port, "/v1/tasks", &future_body).await;
            assert_eq!(status, 202, "body={body}");
            let created: fasthi_loop::TaskRecord = serde_json::from_str(&body).unwrap();
            assert_eq!(created.status, TaskStatus::Sleeping);
            assert_eq!(created.until, Some(future_until));
            assert_eq!(
                tasks.next_wake(SystemClock.now_ms()).unwrap(),
                Some(future_until)
            );

            let (status, replay_body) = post_json(port, "/v1/tasks", &future_body).await;
            assert_eq!(status, 200, "body={replay_body}");
            let replayed: fasthi_loop::TaskRecord = serde_json::from_str(&replay_body).unwrap();
            assert_eq!(replayed.until, Some(future_until));

            let due_body = serde_json::json!({
                "id": "external-due-task",
                "kind": fasthi_loop::AGENT_DRAIN_KIND,
                "until_ms": 0,
            })
            .to_string();
            let (status, body) = post_json(port, "/v1/tasks", &due_body).await;
            assert_eq!(status, 202, "body={body}");
            let created: fasthi_loop::TaskRecord = serde_json::from_str(&body).unwrap();
            assert_eq!(created.status, TaskStatus::Sleeping);
            assert_eq!(created.until, Some(0));

            let mut terminal = false;
            for _ in 0..500 {
                if tasks
                    .task("external-due-task")
                    .unwrap()
                    .is_some_and(|record| record.status == TaskStatus::Terminal)
                {
                    terminal = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(terminal, "已到期的新建 Sleeping task 应在同一轮 drain 执行");
            assert_eq!(calls.get(), 0, "空收件箱不应调用模型");
            assert_eq!(
                tasks.task("external-future-task").unwrap().unwrap().status,
                TaskStatus::Sleeping
            );
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn post_tasks_creates_waiting_task_and_rejects_unknown_or_self_dependency() {
    LocalSet::new()
        .run_until(async {
            use fasthi_loop::scheduler::{SystemClock, TaskStatus};

            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let dep_body = serde_json::json!({
                "id": "wait-dep",
                "kind": fasthi_loop::AGENT_DRAIN_KIND,
                "until_ms": SystemClock.now_ms() + 60_000,
            })
            .to_string();
            let (status, body) = post_json(port, "/v1/tasks", &dep_body).await;
            assert_eq!(status, 202, "body={body}");

            let waiter_body = serde_json::json!({
                "id": "wait-created",
                "kind": fasthi_loop::AGENT_DRAIN_KIND,
                "waiting_on": ["wait-dep"],
                "wait_mode": "all",
            })
            .to_string();
            let (status, body) = post_json(port, "/v1/tasks", &waiter_body).await;
            assert_eq!(status, 202, "body={body}");
            let created: fasthi_loop::TaskRecord = serde_json::from_str(&body).unwrap();
            assert_eq!(created.status, TaskStatus::Waiting);
            assert_eq!(created.waiting_on, vec!["wait-dep"]);
            assert_eq!(created.wait_mode, fasthi_loop::WaitMode::All);
            assert_eq!(created.checkpoint, None);

            let (status, replay_body) = post_json(port, "/v1/tasks", &waiter_body).await;
            assert_eq!(status, 200, "body={replay_body}");

            for (id, dependency) in [("missing-wait", "not-created"), ("self-wait", "self-wait")] {
                let body = serde_json::json!({
                    "id": id,
                    "kind": fasthi_loop::AGENT_DRAIN_KIND,
                    "waiting_on": [dependency],
                })
                .to_string();
                let (status, response) = post_json(port, "/v1/tasks", &body).await;
                assert_eq!(status, 400, "id={id}, body={response}");
                let error: serde_json::Value = serde_json::from_str(&response).unwrap();
                assert_eq!(error["error"], "task_wait_rejected");
                assert!(
                    tasks.task(id).unwrap().is_none(),
                    "非法创建不能留下 Pending"
                );
            }

            let rejected = [
                (
                    "fail-fast-create",
                    serde_json::json!({
                        "id": "fail-fast-create",
                        "kind": fasthi_loop::AGENT_DRAIN_KIND,
                        "waiting_on": ["wait-dep"],
                        "wait_mode": "fail_fast",
                    }),
                    "task_wait_rejected",
                ),
                (
                    "sleep-wait-create",
                    serde_json::json!({
                        "id": "sleep-wait-create",
                        "kind": fasthi_loop::AGENT_DRAIN_KIND,
                        "until_ms": 0,
                        "waiting_on": ["wait-dep"],
                    }),
                    "invalid_task_wait",
                ),
            ];
            for (id, payload, expected_code) in rejected {
                let (status, response) = post_json(port, "/v1/tasks", &payload.to_string()).await;
                assert_eq!(status, 400, "id={id}, body={response}");
                let error: serde_json::Value = serde_json::from_str(&response).unwrap();
                assert_eq!(error["error"], expected_code);
                assert!(tasks.task(id).unwrap().is_none());
            }

            let (status, _) = post_json(port, "/v1/tasks/wait-dep/abort", "{}").await;
            assert_eq!(status, 200);
            let mut both_terminal = false;
            for _ in 0..500 {
                let terminal = |id| {
                    tasks
                        .task(id)
                        .unwrap()
                        .is_some_and(|record| record.status == TaskStatus::Terminal)
                };
                if terminal("wait-dep") && terminal("wait-created") {
                    both_terminal = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(both_terminal, "依赖 abort 后 waiter 应被释放并执行");
            assert_eq!(calls.get(), 0, "空收件箱不应调用模型");
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn post_tasks_validates_owner_and_rejects_conflicting_idempotent_owner() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            tasks
                .transact(|table| {
                    for id in ["http-live-owner", "http-terminal-owner", "http-abort-owner"] {
                        table.add_pending_kind(id, "other-kind", None, true);
                    }
                    table.register_task("other-kind", 1);
                    assert!(table.complete(
                        "http-terminal-owner",
                        fasthi_loop::TaskOutcome::Completed {
                            result: serde_json::json!({"ok": true}),
                        },
                    ));
                    let reserved = table.reserve_all(0);
                    assert!(reserved.iter().any(|task| task.id == "http-live-owner"));
                    assert!(reserved.iter().any(|task| task.id == "http-abort-owner"));
                    assert!(table.request_abort("http-abort-owner"));
                })
                .unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let create_body = serde_json::json!({
                "id": "http-owned-child",
                "kind": fasthi_loop::AGENT_DRAIN_KIND,
                "owner": "http-live-owner",
            })
            .to_string();
            let (status, body) = post_json(port, "/v1/tasks", &create_body).await;
            assert_eq!(status, 202, "body={body}");
            let created: fasthi_loop::TaskRecord = serde_json::from_str(&body).unwrap();
            assert_eq!(created.owner.as_deref(), Some("http-live-owner"));
            assert!(!created.background);

            let replay_body = serde_json::json!({
                "id": "http-owned-child",
                "kind": fasthi_loop::AGENT_DRAIN_KIND,
                "owner": "missing-owner",
            })
            .to_string();
            let (status, body) = post_json(port, "/v1/tasks", &replay_body).await;
            assert_eq!(status, 409, "body={body}");
            assert_eq!(body, r#"{"error":"task_owner_conflict"}"#);
            let unchanged = tasks.task("http-owned-child").unwrap().unwrap();
            assert_eq!(unchanged.owner.as_deref(), Some("http-live-owner"));

            let ownerless_replay = serde_json::json!({
                "id": "http-owned-child",
                "kind": fasthi_loop::AGENT_DRAIN_KIND,
            })
            .to_string();
            let (status, body) = post_json(port, "/v1/tasks", &ownerless_replay).await;
            assert_eq!(status, 200, "body={body}");
            let replayed: fasthi_loop::TaskRecord = serde_json::from_str(&body).unwrap();
            assert_eq!(replayed.owner.as_deref(), Some("http-live-owner"));

            for (owner, expected_status, expected_error, id) in [
                (
                    "missing-owner",
                    400,
                    "task_owner_not_found",
                    "http-no-owner",
                ),
                (
                    "http-terminal-owner",
                    409,
                    "task_owner_not_live",
                    "http-terminal-child",
                ),
                (
                    "http-abort-owner",
                    409,
                    "task_owner_abort_requested",
                    "http-abort-child",
                ),
            ] {
                let request = serde_json::json!({
                    "id": id,
                    "kind": fasthi_loop::AGENT_DRAIN_KIND,
                    "owner": owner,
                })
                .to_string();
                let (status, body) = post_json(port, "/v1/tasks", &request).await;
                assert_eq!(status, expected_status, "body={body}");
                assert_eq!(body, format!(r#"{{"error":"{expected_error}"}}"#));
                assert!(tasks.task(id).unwrap().is_none(), "拒绝后不得落 task");
            }

            let blank_owner = serde_json::json!({
                "id": "http-blank-owner-child",
                "kind": fasthi_loop::AGENT_DRAIN_KIND,
                "owner": "  ",
            })
            .to_string();
            let (status, _) = post_json(port, "/v1/tasks", &blank_owner).await;
            assert_eq!(status, 400);
            assert!(tasks.task("http-blank-owner-child").unwrap().is_none());
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn task_query_returns_record_and_distinguishes_disabled_or_missing() {
    LocalSet::new()
        .run_until(async {
            use fasthi_loop::scheduler::{Clock, SystemClock};

            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            let until = SystemClock.now_ms() + 60_000;
            tasks
                .transact(|table| {
                    table.add_pending_kind(
                        "host-query-sleep",
                        fasthi_loop::AGENT_DRAIN_KIND,
                        None,
                        true,
                    );
                    assert!(table.mark_sleeping("host-query-sleep", Some(until)));
                    table.add_pending_kind(
                        "host-query-done",
                        fasthi_loop::AGENT_DRAIN_KIND,
                        None,
                        true,
                    );
                    assert!(table.complete(
                        "host-query-done",
                        fasthi_loop::scheduler::TaskOutcome::Completed {
                            result: serde_json::json!({"ok": true}),
                        },
                    ));
                })
                .unwrap();

            let host = Host::with_task_runtime(agent, tasks).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let (status, body) = get_json(port, "/v1/tasks/host-query-sleep").await;
            assert_eq!(status, 200, "body={body}");
            let record: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(record["id"], "host-query-sleep");
            assert_eq!(record["kind"], fasthi_loop::AGENT_DRAIN_KIND);
            assert_eq!(record["status"], "sleeping");
            assert_eq!(record["until"], until);
            assert_eq!(record["abort_requested"], false);

            let (status, body) = get_json(port, "/v1/tasks/host-query-done").await;
            assert_eq!(status, 200, "body={body}");
            let done: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(done["status"], "terminal");
            assert_eq!(done["outcome"]["completed"]["result"]["ok"], true);

            let (status, body) = get_json(port, "/v1/tasks/missing-task").await;
            assert_eq!(status, 404, "body={body}");
            assert_eq!(body, r#"{"error":"task_not_found"}"#);

            let mut startup_agent = None;
            for _ in 0..100 {
                let (status, body) = get_json(port, "/v1/tasks/host-agent-drain-0").await;
                if status == 200 {
                    let value: serde_json::Value = serde_json::from_str(&body).unwrap();
                    if value["status"] == "terminal" {
                        startup_agent = Some(value);
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let startup_agent = startup_agent.expect("查询快照应刷新启动 task 的最终回执");
            assert!(startup_agent["outcome"].is_object());

            let head = raw_http_request(
                port,
                "HEAD /v1/tasks/host-query-sleep HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
            )
            .await;
            let (head_lines, head_body) = head.split_once("\r\n\r\n").unwrap();
            assert!(head_lines.starts_with("HTTP/1.1 200"), "{head_lines}");
            assert!(head_body.is_empty(), "HEAD 不应返回任务 JSON：{head_body}");

            let disabled_agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let disabled_host = Host::new(disabled_agent).unwrap();
            let disabled_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let disabled_port = disabled_listener.local_addr().unwrap().port();
            tokio::task::spawn_local(disabled_host.serve(disabled_listener));
            let (status, body) = get_json(disabled_port, "/v1/tasks/host-query-sleep").await;
            assert_eq!(status, 503, "body={body}");
            assert_eq!(body, r#"{"error":"tasks_disabled"}"#);
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn host_discovers_external_pending_task_without_http_wake() {
    LocalSet::new()
        .run_until(async {
            let unique = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let db = std::env::temp_dir().join(format!(
                "fasti-external-task-discovery-{}-{unique}.sqlite3",
                std::process::id()
            ));
            let store = fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap();
            let tasks = fasthi_loop::SharedTaskRuntime::open(store).unwrap();
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let handle = host.handle();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::task::spawn_local(host.serve(listener));

            for _ in 0..100 {
                if tasks
                    .task("host-agent-drain-0")
                    .unwrap()
                    .is_some_and(|record| {
                        record.status == fasthi_loop::scheduler::TaskStatus::Terminal
                    })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                tasks.task("host-agent-drain-0").unwrap().unwrap().status,
                fasthi_loop::scheduler::TaskStatus::Terminal
            );

            let mut external = fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap();
            use fasthi_loop::store::DurableStore;
            let record = fasthi_loop::scheduler::TaskRecord::pending_with_kind(
                "external-new",
                fasthi_loop::AGENT_DRAIN_KIND,
            );
            external.commit(|tx| tx.put_task(record)).unwrap();
            drop(external);

            let mut terminal = None;
            for _ in 0..100 {
                let (status, body) = get_json(port, "/v1/tasks/external-new").await;
                if status == 200 {
                    let value: serde_json::Value = serde_json::from_str(&body).unwrap();
                    if value["status"] == "terminal" {
                        terminal = Some(value);
                        break;
                    }
                } else {
                    assert_eq!(status, 404, "发现前只允许未知任务：{body}");
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let task = terminal.expect("1 秒发现轮询应导入并执行外部 Pending 任务");
            assert_eq!(task["kind"], fasthi_loop::AGENT_DRAIN_KIND);
            assert_eq!(task["outcome"]["completed"]["result"]["end"], "completed");
            assert_eq!(calls.get(), 0, "空 agent drain 不应调用模型");
            assert!(
                tasks.task("host-agent-drain-1").unwrap().is_none(),
                "纯外部任务发现不应在本地无 Queued turn 时新建空 host drain"
            );

            handle.shutdown();
            tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .expect("Host 应及时停止")
                .unwrap()
                .unwrap();
            for suffix in ["", "-wal", "-shm"] {
                let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
                let _ = std::fs::remove_file(path);
            }
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn host_discovers_external_abort_without_merging_other_fields() {
    LocalSet::new()
        .run_until(async {
            use fasthi_loop::store::DurableStore;

            let unique = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let db = std::env::temp_dir().join(format!(
                "fasti-external-abort-discovery-{}-{unique}.sqlite3",
                std::process::id()
            ));
            let store = fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap();
            let tasks = fasthi_loop::SharedTaskRuntime::open(store).unwrap();
            let until = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
                + 60_000;
            tasks
                .transact(|table| {
                    for id in ["external-abort", "external-restart", "external-preserve"] {
                        table.add_pending_kind(id, fasthi_loop::AGENT_DRAIN_KIND, None, true);
                        table.get_mut(id).unwrap().checkpoint = if id == "external-abort" {
                            Some(serde_json::json!({"phase": "bind", "turn_ids": []}))
                        } else {
                            Some(serde_json::json!({"phase": "local"}))
                        };
                        assert!(table.mark_sleeping(id, Some(until)));
                    }
                })
                .unwrap();

            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let host = Host::with_task_runtime(agent, tasks).unwrap();
            let handle = host.handle();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::task::spawn_local(host.serve(listener));

            let mut external = fasthi_loop::sqlite_store::SqliteStore::open(&db).unwrap();
            let mut records = external.task_records().unwrap();
            for record in &mut records {
                match record.id.as_str() {
                    "external-abort" => {
                        record.abort_requested = true;
                        record.abort_reason = None;
                    }
                    "external-restart" => {
                        record.abort_requested = true;
                        record.abort_reason = Some(fasthi_loop::scheduler::AbortReason::Restart);
                    }
                    "external-preserve" => {
                        record.version = 99;
                        record.checkpoint =
                            Some(serde_json::json!({"phase": "external-must-not-merge"}));
                    }
                    _ => {}
                }
            }
            external
                .commit(|tx| {
                    for record in records {
                        tx.put_task(record)?;
                    }
                    Ok(())
                })
                .unwrap();
            drop(external);

            let mut aborted = None;
            for _ in 0..100 {
                let (status, body) = get_json(port, "/v1/tasks/external-abort").await;
                assert_eq!(status, 200, "body={body}");
                let value: serde_json::Value = serde_json::from_str(&body).unwrap();
                if value["status"] == "terminal" {
                    aborted = Some(value);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let aborted = aborted.expect("外部普通 abort 应在原截止时间前被发现并执行");
            assert_eq!(aborted["outcome"]["aborted"]["reason"], "Parent");
            assert_eq!(calls.get(), 0);

            for id in ["external-restart", "external-preserve"] {
                let (status, body) = get_json(port, &format!("/v1/tasks/{id}")).await;
                assert_eq!(status, 200, "body={body}");
                let task: serde_json::Value = serde_json::from_str(&body).unwrap();
                assert_eq!(
                    task["status"], "sleeping",
                    "未允许的外部更新不得放行：{task}"
                );
                assert_eq!(task["abort_requested"], false);
                assert_eq!(task["version"], 1);
                assert_eq!(task["checkpoint"]["phase"], "local");
            }

            handle.shutdown();
            tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .expect("Host 应及时停止")
                .unwrap()
                .unwrap();
            for suffix in ["", "-wal", "-shm"] {
                let path = std::path::PathBuf::from(format!("{}{suffix}", db.display()));
                let _ = std::fs::remove_file(path);
            }
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn task_list_filters_sorts_and_paginates_snapshot() {
    LocalSet::new()
        .run_until(async {
            use fasthi_loop::scheduler::{Clock, SystemClock};

            let agent = Agent::new(Box::new(CountModel {
                calls: Rc::new(Cell::new(0)),
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            let until = SystemClock.now_ms() + 60_000;
            tasks
                .transact(|table| {
                    for id in ["list-c", "list-a", "list-b"] {
                        table.add_pending_kind(id, "list-kind", None, true);
                        assert!(table.mark_sleeping(id, Some(until)));
                    }
                    table.add_pending_kind("list-terminal", "list-kind", None, true);
                    assert!(table.complete(
                        "list-terminal",
                        fasthi_loop::scheduler::TaskOutcome::Completed {
                            result: serde_json::json!({"listed": true}),
                        },
                    ));
                })
                .unwrap();

            let host = Host::with_task_runtime(agent, tasks).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let (status, body) = get_json(
                port,
                "/v1/tasks?kind=list-kind&status=sleeping&limit=2",
            )
            .await;
            assert_eq!(status, 200, "body={body}");
            let page: serde_json::Value = serde_json::from_str(&body).unwrap();
            let ids: Vec<&str> = page["tasks"]
                .as_array()
                .unwrap()
                .iter()
                .map(|task| task["id"].as_str().unwrap())
                .collect();
            assert_eq!(ids, ["list-a", "list-b"]);
            assert_eq!(page["next_after_id"], "list-b");
            assert_eq!(page["has_more"], true);

            let (status, body) = get_json(
                port,
                "/v1/tasks?kind=list-kind&status=sleeping&after_id=list-b&limit=2",
            )
            .await;
            assert_eq!(status, 200, "body={body}");
            let page: serde_json::Value = serde_json::from_str(&body).unwrap();
            let ids: Vec<&str> = page["tasks"]
                .as_array()
                .unwrap()
                .iter()
                .map(|task| task["id"].as_str().unwrap())
                .collect();
            assert_eq!(ids, ["list-c"]);
            assert_eq!(page["next_after_id"], "list-c");
            assert_eq!(page["has_more"], false);

            let (status, body) =
                get_json(port, "/v1/tasks?kind=list-kind&status=terminal").await;
            assert_eq!(status, 200, "body={body}");
            let page: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(page["tasks"][0]["id"], "list-terminal");
            assert_eq!(page["tasks"][0]["status"], "terminal");

            let (status, _) = get_json(port, "/v1/tasks?status=unknown").await;
            assert_eq!(status, 400);
            let (status, _) = get_json(port, "/v1/tasks?kind=list-kind&kind=other").await;
            assert_eq!(status, 400);
            let (status, _) = get_json(port, "/v1/tasks?unknown=1").await;
            assert_eq!(status, 400);

            let head = raw_http_request(
                port,
                "HEAD /v1/tasks?kind=list-kind&limit=1 HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
            )
            .await;
            let (head_lines, head_body) = head.split_once("\r\n\r\n").unwrap();
            assert!(head_lines.starts_with("HTTP/1.1 200"), "{head_lines}");
            assert!(head_body.is_empty(), "HEAD 不应返回任务列表：{head_body}");

            let disabled_agent = Agent::new(Box::new(CountModel {
                calls: Rc::new(Cell::new(0)),
            }));
            let disabled_host = Host::new(disabled_agent).unwrap();
            let disabled_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let disabled_port = disabled_listener.local_addr().unwrap().port();
            tokio::task::spawn_local(disabled_host.serve(disabled_listener));
            let (status, body) = get_json(disabled_port, "/v1/tasks").await;
            assert_eq!(status, 503, "body={body}");
            assert_eq!(body, r#"{"error":"tasks_disabled"}"#);
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn task_abort_http_wakes_sleep_and_persists_aborted_outcome() {
    LocalSet::new()
        .run_until(async {
            use fasthi_loop::scheduler::{Clock, SystemClock};

            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            let until = SystemClock.now_ms() + 60_000;
            tasks
                .transact(|table| {
                    table.add_pending_kind(
                        "host-abort-sleep",
                        fasthi_loop::AGENT_DRAIN_KIND,
                        None,
                        true,
                    );
                    assert!(table.mark_sleeping("host-abort-sleep", Some(until)));
                })
                .unwrap();

            let host = Host::with_task_runtime(agent, tasks).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let (status, body) = post_json(port, "/v1/tasks/host-abort-sleep/abort", "").await;
            assert_eq!(status, 200, "body={body}");
            let queued: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(queued["status"], "abort_committed");
            assert_eq!(queued["id"], "host-abort-sleep");

            let mut terminal = None;
            for _ in 0..250 {
                let (status, body) = get_json(port, "/v1/tasks/host-abort-sleep").await;
                assert_eq!(status, 200, "body={body}");
                let record: serde_json::Value = serde_json::from_str(&body).unwrap();
                if record["status"] == "terminal" {
                    terminal = Some(record);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let record = terminal.expect("abort 应提前唤醒 Sleeping task 并终结");
            assert_eq!(record["abort_requested"], true, "{record}");
            assert!(
                record["outcome"]["aborted"].is_object(),
                "应为 Aborted outcome：{record}"
            );
            assert_eq!(calls.get(), 0, "空收件箱的 abort 不应调用模型");

            let (status, body) = get_json(port, "/v1/tasks/host-abort-sleep/abort").await;
            assert_eq!(status, 405, "body={body}");

            let (status, body) = post_json(port, "/v1/tasks/host-abort-sleep/abort", "").await;
            assert_eq!(status, 409, "body={body}");
            assert_eq!(body, r#"{"error":"task_terminal"}"#);

            let (status, body) = post_json(port, "/v1/tasks/missing-task/abort", "").await;
            assert_eq!(status, 404, "body={body}");
            assert_eq!(body, r#"{"error":"task_not_found"}"#);

            let disabled_agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let disabled_host = Host::new(disabled_agent).unwrap();
            let disabled_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let disabled_port = disabled_listener.local_addr().unwrap().port();
            tokio::task::spawn_local(disabled_host.serve(disabled_listener));
            let (status, body) =
                post_json(disabled_port, "/v1/tasks/host-abort-sleep/abort", "").await;
            assert_eq!(status, 503, "body={body}");
            assert_eq!(body, r#"{"error":"tasks_disabled"}"#);
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn task_host_cancel_maps_to_running_task_persistent_abort() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let agent = Agent::new(Box::new(BlockNthModel {
                calls: calls.clone(),
                entered: entered.clone(),
                release: release.clone(),
                block_calls: vec![1],
            }));
            let tasks = fasthi_loop::SharedTaskRuntime::open(
                fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap(),
            )
            .unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            tokio::task::spawn_local(host.serve(listener));

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"长回复","request_id":"task-cancel-1"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .expect("模型应进入阻塞");
            let running_id = tasks
                .query_handle()
                .running_id(fasthi_loop::AGENT_DRAIN_KIND)
                .expect("模型运行时应有 Running agent-drain task");

            let (status, body) = post_json(port, "/v1/cancel", "{}").await;
            assert_eq!(status, 202, "body={body}");
            assert!(body.contains("cancel_requested"), "{body}");

            let mut marked = false;
            for _ in 0..100 {
                let record = tasks.task(&running_id).unwrap().unwrap();
                if record.abort_requested {
                    assert_eq!(record.status, fasthi_loop::scheduler::TaskStatus::Running);
                    marked = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(marked, "普通 cancel 应持久设置当前 task 的 abort mark");
            release.notify_one();

            wait_status(port, "task-cancel-1", "unanswered").await;
            let mut aborted = None;
            for _ in 0..250 {
                let record = tasks.task(&running_id).unwrap().unwrap();
                if record.status == fasthi_loop::scheduler::TaskStatus::Terminal {
                    aborted = Some(record);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let record = aborted.expect("cancel 后 task 应终结");
            assert!(record.abort_requested);
            let Some(fasthi_loop::TaskOutcome::Aborted {
                result: Some(result),
                ..
            }) = &record.outcome
            else {
                panic!("应为带结果的 Aborted outcome：{record:?}");
            };
            assert_eq!(result["request_ids"], serde_json::json!(["task-cancel-1"]));
            assert_eq!(calls.get(), 1);

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"下一轮","request_id":"task-cancel-2"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");
            let answered = wait_status(port, "task-cancel-2", "answered").await;
            assert!(answered.contains("\"result\":\"done\""), "{answered}");
            assert_eq!(calls.get(), 2, "下一轮应重置取消并正常执行");
        })
        .await;
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn host_cancel_without_task_runtime_persists_run_state() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let unique = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let journal = std::env::temp_dir().join(format!(
                "fasti-host-run-state-{}-{unique}.jsonl",
                std::process::id()
            ));
            LocalSet::new()
                .run_until(async {
                    let agent = Agent::new(Box::new(CountModel {
                        calls: calls.clone(),
                    }))
                    .journal(&journal, "host-run-state-cancel")
                    .unwrap();
                    let host = Host::new(agent).unwrap();
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let port = listener.local_addr().unwrap().port();
                    tokio::task::spawn_local(host.serve(listener));

                    let (status, body) = post_json(port, "/v1/cancel", "{}").await;
                    assert_eq!(status, 202, "body={body}");
                    let body: Value = serde_json::from_str(&body).unwrap();
                    assert_eq!(body["status"], "cancel_requested");
                    assert_eq!(body["run_state_persisted"], true);
                })
                .await;
            let persisted = std::fs::read_to_string(&journal).unwrap();
            assert!(persisted.contains("RunState"), "{persisted}");
            assert!(persisted.contains("Requested"), "{persisted}");
            assert!(persisted.contains("User"), "{persisted}");

            assert_eq!(calls.get(), 0, "空闲 cancel 不应调用模型");
            let _ = std::fs::remove_file(&journal);
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn task_host_timer_wakes_due_sleep_without_http_submission() {
    LocalSet::new()
        .run_until(async {
            use fasthi_loop::scheduler::{Clock, SystemClock, TaskStatus};

            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }));
            let store = fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap();
            let tasks = fasthi_loop::SharedTaskRuntime::open(store).unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();

            let now = SystemClock.now_ms();
            let until = now + 5_000;
            tasks
                .transact(|table| {
                    table.add_pending_kind(
                        "host-sleep-0",
                        fasthi_loop::AGENT_DRAIN_KIND,
                        None,
                        true,
                    );
                    assert!(table.mark_sleeping("host-sleep-0", Some(until)));
                })
                .unwrap();

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            tokio::task::spawn_local(host.serve(listener));

            // 先等启动排空结束，确认它看到未到期 Sleep 后仍保持 Sleeping。
            let mut initial_drain_terminal = false;
            for _ in 0..200 {
                if let Some(record) = tasks.task("host-agent-drain-0").unwrap() {
                    if record.status == TaskStatus::Terminal {
                        initial_drain_terminal = true;
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(initial_drain_terminal, "启动 agent-drain 应先正常终结");
            let sleeping = tasks.task("host-sleep-0").unwrap().unwrap();
            assert_eq!(sleeping.status, TaskStatus::Sleeping);
            assert!(
                SystemClock.now_ms() < until,
                "启动排空不应耗尽 5 秒测试窗口"
            );

            let mut due_terminal = false;
            for _ in 0..600 {
                let record = tasks.task("host-sleep-0").unwrap().unwrap();
                if record.status == TaskStatus::Terminal {
                    due_terminal = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(due_terminal, "到期 Sleep 应由 Host 定时器自动认领并终结");
            assert_eq!(calls.get(), 0, "空收件箱不应触发模型请求");
            assert!(
                tasks.task("host-agent-drain-1").unwrap().is_none(),
                "外部 Sleep 到期只应执行已有任务，不得再合成空 agent drain"
            );
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn task_host_creates_successor_for_follow_up_left_by_completed_bind() {
    LocalSet::new()
        .run_until(async {
            use fasthi_loop::scheduler::{TaskOutcome, TaskStatus};

            let calls = Rc::new(Cell::new(0));
            let handle = SteerHandle::default();
            let mut agent = Agent::new(Box::new(FollowUpOnFirstCall {
                calls: calls.clone(),
                handle: handle.clone(),
                fail_first: false,
            }))
            .steer_bus(handle);
            agent
                .enqueue(Turn::new("固定首条").request_id("fixed-1"))
                .unwrap();
            let store = fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap();
            let tasks = fasthi_loop::SharedTaskRuntime::open(store).unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            tokio::task::spawn_local(host.serve(listener));

            let mut second_terminal = false;
            for _ in 0..1000 {
                if let Some(record) = tasks.task("host-agent-drain-1").unwrap() {
                    if record.status == TaskStatus::Terminal {
                        second_terminal = true;
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                second_terminal,
                "被旧 bind 排除的 follow-up 应获得后继 task"
            );
            assert_eq!(calls.get(), 2);

            let first = tasks.task("host-agent-drain-0").unwrap().unwrap();
            let second = tasks.task("host-agent-drain-1").unwrap().unwrap();
            assert!(matches!(
                first.outcome.as_ref(),
                Some(TaskOutcome::Completed { result })
                    if result["request_ids"] == serde_json::json!(["fixed-1"])
            ));
            assert!(matches!(
                second.outcome.as_ref(),
                Some(TaskOutcome::Completed { result })
                    if result["request_ids"] == serde_json::json!(["late-turn"])
            ));
            assert!(
                tasks.task("host-agent-drain-2").unwrap().is_none(),
                "队列清空后不得继续创建空转 task"
            );
        })
        .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn failed_task_does_not_auto_retry_follow_up_left_in_turn_queue() {
    LocalSet::new()
        .run_until(async {
            use fasthi_loop::scheduler::{TaskOutcome, TaskStatus};

            let calls = Rc::new(Cell::new(0));
            let handle = SteerHandle::default();
            let mut agent = Agent::new(Box::new(FollowUpOnFirstCall {
                calls: calls.clone(),
                handle: handle.clone(),
                fail_first: true,
            }))
            .steer_bus(handle);
            agent
                .enqueue(Turn::new("固定首条").request_id("fixed-1"))
                .unwrap();
            let store = fasthi_loop::sqlite_store::SqliteStore::open_in_memory().unwrap();
            let tasks = fasthi_loop::SharedTaskRuntime::open(store).unwrap();
            let host = Host::with_task_runtime(agent, tasks.clone()).unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            tokio::task::spawn_local(host.serve(listener));

            let mut failed = false;
            for _ in 0..1000 {
                if let Some(record) = tasks.task("host-agent-drain-0").unwrap() {
                    if record.status == TaskStatus::Terminal {
                        assert!(matches!(
                            record.outcome.as_ref(),
                            Some(TaskOutcome::Failed { .. })
                        ));
                        failed = true;
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(failed, "脚本模型失败应让首个 task 终结");

            // 至少跨过一次 quiet discovery：后台轮询也不得把 Failed 自动变成重试。
            tokio::time::sleep(Duration::from_millis(1_200)).await;
            assert_eq!(calls.get(), 1, "Failed 不得因遗留 follow-up 自动重试");
            assert!(
                tasks.task("host-agent-drain-1").unwrap().is_none(),
                "Failed 不得自动创建后继 task"
            );
        })
        .await;
}

#[tokio::test]
async fn automatic_request_id_new_submission_returns_202_and_runs() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let (status, body) = post_json(port, "/v1/turns", r#"{"text":"auto-rid"}"#).await;
            assert_eq!(status, 202, "新提交应返回 202：{body}");
            let accepted: serde_json::Value = serde_json::from_str(&body).unwrap();
            let rid = accepted["request_id"]
                .as_str()
                .expect("响应应带 request_id");
            assert_eq!(accepted["status"], "accepted");

            wait_calls(&calls, 1).await;
            let state = wait_status(port, rid, "answered").await;
            assert!(state.contains("\"result\":\"ok\""), "{state}");
            assert_eq!(calls.get(), 1);
        })
        .await;
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn http_image_parts_reach_model_and_ledger() {
    LocalSet::new()
        .run_until(async {
            let requests = Rc::new(RefCell::new(Vec::new()));
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let journal = std::env::temp_dir().join(format!(
                "fasthi_http_images_{}_{nanos}.jsonl",
                std::process::id()
            ));
            let agent = Agent::new(Box::new(CapturingModel {
                requests: requests.clone(),
            }))
            .journal(&journal, "http-image-test")
            .unwrap();
            let port = spawn_agent(agent).await;

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"request_id":"bad-image","text":"看图","images":[{"data_b64":"not base64!","mime_type":"image/png"}]}"#,
            )
            .await;
            assert_eq!(status, 400, "非法 base64 应在入队前拒绝：{body}");
            let (status, _) = get_json(port, "/v1/submissions/bad-image").await;
            assert_eq!(status, 404, "被拒绝的图片提交不应留下 accepted 状态");
            assert!(requests.borrow().is_empty(), "被拒绝的提交不应调用模型");

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"request_id":"img-1","text":"看图","images":[{"data_b64":"iVBORw0KGgoAAAANSUhEUg==","mime_type":"IMAGE/PNG; charset=binary"}]}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");
            let snapshot = wait_status(port, "img-1", "answered").await;
            let snapshot: Value = serde_json::from_str(&snapshot).unwrap();
            assert_eq!(snapshot["image_count"], 1);

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"request_id":"img-only","images":[{"data_b64":"iVBORw0KGgoAAAANSUhEUg==","mime_type":"image/png"}]}"#,
            )
            .await;
            assert_eq!(status, 202, "有图片时应允许省略正文：{body}");
            wait_status(port, "img-only", "answered").await;

            let requests = requests.borrow();
            assert_eq!(requests.len(), 2);
            assert!(requests[0].messages.iter().any(|message| matches!(
                message,
                Msg::UserParts { text, images }
                    if text == "看图"
                        && images == &vec![ImagePart::new("iVBORw0KGgoAAAANSUhEUg==", "image/png")]
            )));
            assert!(requests[1].messages.iter().any(|message| matches!(
                message,
                Msg::UserParts { text, images }
                    if text.is_empty()
                        && images == &vec![ImagePart::new("iVBORw0KGgoAAAANSUhEUg==", "image/png")]
            )));
            drop(requests);

            let ledger = Ledger::open_readonly(&journal).unwrap();
            assert!(ledger.records().iter().any(|record| matches!(
                &record.event,
                Event::UserParts { text, images }
                    if text == "看图"
                        && images == &vec![ImagePart::new("iVBORw0KGgoAAAANSUhEUg==", "image/png")]
            )));
            assert!(ledger.records().iter().any(|record| matches!(
                &record.event,
                Event::UserParts { text, images }
                    if text.is_empty()
                        && images == &vec![ImagePart::new("iVBORw0KGgoAAAANSUhEUg==", "image/png")]
            )));
            let _ = std::fs::remove_file(journal);
        })
        .await;
}

#[tokio::test]
async fn request_framing_is_validated_before_body_json() {
    LocalSet::new()
        .run_until(async {
            let (port, _calls) = spawn_host().await;
            let body = r#"{"all":true}"#;
            let len = body.len();

            let invalid =
                raw_post_with_headers(port, "content-length: not-a-number\r\n", body).await;
            assert!(invalid.starts_with("HTTP/1.1 400"), "{invalid}");
            assert!(invalid.contains("Content-Length"), "{invalid}");

            let overflow = raw_post_with_headers(
                port,
                "content-length: 999999999999999999999999999999999999\r\n",
                body,
            )
            .await;
            assert!(overflow.starts_with("HTTP/1.1 400"), "{overflow}");
            assert!(overflow.contains("Content-Length"), "{overflow}");

            let conflicting = raw_post_with_headers(
                port,
                &format!("content-length: 0\r\ncontent-length: {len}\r\n"),
                body,
            )
            .await;
            assert!(conflicting.starts_with("HTTP/1.1 400"), "{conflicting}");
            assert!(conflicting.contains("Content-Length"), "{conflicting}");

            let zero_length = raw_post_with_headers(port, "content-length: 0\r\n", body).await;
            assert!(zero_length.starts_with("HTTP/1.1 400"), "{zero_length}");
            assert!(zero_length.contains("JSON"), "{zero_length}");

            let transfer_encoding = raw_post_with_headers(
                port,
                &format!("transfer-encoding: chunked\r\ncontent-length: {len}\r\n"),
                body,
            )
            .await;
            assert!(
                transfer_encoding.starts_with("HTTP/1.1 501"),
                "{transfer_encoding}"
            );
            assert!(
                transfer_encoding.contains("Transfer-Encoding"),
                "{transfer_encoding}"
            );

            let identical = raw_post_with_headers(
                port,
                &format!("content-length: {len}\r\ncontent-length: {len}, {len}\r\n"),
                body,
            )
            .await;
            assert!(identical.starts_with("HTTP/1.1 202"), "{identical}");
        })
        .await;
}

#[tokio::test]
async fn truncated_content_length_is_rejected_before_body_slice() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let body = r#"{"text":"truncated","request_id":"truncated"}"#;
            let declared = body.len() + 32;
            let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let request = format!(
                "POST /v1/turns HTTP/1.1\r\n\
                 host: local\r\n\
                 content-type: application/json\r\n\
                 content-length: {declared}\r\n\
                 connection: close\r\n\r\n\
                 {body}"
            );
            sock.write_all(request.as_bytes()).await.unwrap();
            // 半关闭写端，让服务端在收满声明长度前读到 EOF。
            sock.shutdown().await.unwrap();

            let mut raw = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                .await
                .expect("服务器不应因越界 panic 而无响应或挂起")
                .expect("读取截断请求响应失败");
            let response = String::from_utf8_lossy(&raw);
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            assert!(response.contains("不完整"), "{response}");
            assert_eq!(calls.get(), 0, "截断请求不得入队或调用模型");
        })
        .await;
}

#[tokio::test]
async fn expect_100_continue_is_answered_before_waiting_for_body() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let body = r#"{"text":"continue","request_id":"continue"}"#;
            let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let headers = format!(
                "POST /v1/turns HTTP/1.1\r\n\
                 host: local\r\n\
                 content-type: application/json\r\n\
                 content-length: {}\r\n\
                 expect: 100-continue\r\n\
                 connection: close\r\n\r\n",
                body.len()
            );
            sock.write_all(headers.as_bytes()).await.unwrap();

            let mut interim = [0u8; 128];
            let n = tokio::time::timeout(Duration::from_secs(2), sock.read(&mut interim))
                .await
                .expect("等待 100 Continue 时不应先等待请求体")
                .expect("读取 100 Continue 失败");
            let interim = String::from_utf8_lossy(&interim[..n]);
            assert!(interim.starts_with("HTTP/1.1 100 Continue"), "{interim}");

            sock.write_all(body.as_bytes()).await.unwrap();
            let mut raw = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                .await
                .expect("最终响应应结束")
                .expect("读取最终响应失败");
            let final_response = String::from_utf8_lossy(&raw);
            assert!(
                final_response.starts_with("HTTP/1.1 202"),
                "{final_response}"
            );
            wait_calls(&calls, 1).await;
        })
        .await;
}

#[tokio::test]
async fn unsupported_expectation_gets_417_without_waiting_for_body() {
    LocalSet::new()
        .run_until(async {
            let (port, _calls) = spawn_host().await;
            let raw = raw_post_with_headers(
                port,
                "content-length: 0\r\nexpect: something-unsupported\r\n",
                "",
            )
            .await;
            assert!(raw.starts_with("HTTP/1.1 417"), "{raw}");
        })
        .await;
}

#[tokio::test]
async fn http11_requires_exactly_one_host_but_http10_may_omit_it() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let cases = [
                (
                    "GET /v1/submissions/no-host HTTP/1.1\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 400",
                ),
                (
                    "GET /v1/submissions/two-hosts HTTP/1.1\r\nhost: one\r\nHost: two\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 400",
                ),
                (
                    "GET /v1/submissions/http10-without-host HTTP/1.0\r\n\r\n",
                    "HTTP/1.1 404",
                ),
                (
                    "GET /v1/submissions/http10-two-hosts HTTP/1.0\r\nhost: one\r\nHost: two\r\n\r\n",
                    "HTTP/1.1 400",
                ),
            ];

            for (request, expected) in cases {
                let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                sock.write_all(request.as_bytes()).await.unwrap();
                let mut raw = Vec::new();
                tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                    .await
                    .expect("服务器应返回最终响应并关闭")
                    .expect("读取 Host 校验响应失败");
                let response = String::from_utf8_lossy(&raw);
                assert!(response.starts_with(expected), "期望 {expected}，实际 {response}");
            }
            assert_eq!(calls.get(), 0, "只读请求不得调用模型");
        })
        .await;
}

#[tokio::test]
async fn host_authority_value_syntax_is_validated() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let invalid_hosts = [
                "",
                "example.com:http",
                "user@example.com",
                "example.com/path",
                "exa mple.com",
                "[::1",
                "::1",
                "example.com:8080:9090",
                "example.com:65536",
                "[::1]:65536",
                "example.com:999999999999999999999",
            ];

            for host in invalid_hosts {
                let request = format!(
                    "GET /v1/submissions/invalid-host HTTP/1.1\r\nhost: {host}\r\nconnection: close\r\n\r\n"
                );
                let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                sock.write_all(request.as_bytes()).await.unwrap();
                let mut raw = Vec::new();
                tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                    .await
                    .expect("服务器应返回 400 并关闭")
                    .expect("读取非法 Host 响应失败");
                let response = String::from_utf8_lossy(&raw);
                assert!(
                    response.starts_with("HTTP/1.1 400"),
                    "Host {host:?} 应返回 400，实际 {response}"
                );
            }

            let valid_hosts = [
                "example.com",
                "LOCAL",
                "127.0.0.1:8080",
                "[::1]:8080",
                "[v1.fe80]",
                " example.com:8080\t",
            ];
            for host in valid_hosts {
                let request = format!(
                    "GET /v1/submissions/valid-host HTTP/1.1\r\nhost:{host}\r\nconnection: close\r\n\r\n"
                );
                let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                sock.write_all(request.as_bytes()).await.unwrap();
                let mut raw = Vec::new();
                tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                    .await
                    .expect("服务器应返回最终响应并关闭")
                    .expect("读取合法 Host 响应失败");
                let response = String::from_utf8_lossy(&raw);
                assert!(
                    response.starts_with("HTTP/1.1 404"),
                    "Host {host:?} 应通过语法校验并进入路由，实际 {response}"
                );
            }
            assert_eq!(calls.get(), 0, "Host 语法校验不得调用模型");
        })
        .await;
}

#[tokio::test]
async fn request_target_forms_are_validated_and_absolute_form_is_normalized() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let cases = [
                (
                    "GET v1/submissions/relative HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 400",
                    None,
                ),
                (
                    "GET /v1/%ZZ HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 400",
                    None,
                ),
                (
                    "GET /v1/submissions/raw[bracket] HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 400",
                    None,
                ),
                (
                    "GET /v1/submissions/fragment#bad HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 400",
                    None,
                ),
                (
                    "GET * HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 400",
                    None,
                ),
                (
                    "CONNECT example.com:443 HTTP/1.1\r\nhost: example.com\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 501",
                    None,
                ),
                (
                    "OPTIONS * HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 501",
                    None,
                ),
                (
                    "GET ftp://example.com/v1/submissions/rid HTTP/1.1\r\nhost: example.com\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 501",
                    None,
                ),
                (
                    "GET /v1/submissions/valid%20id HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 404",
                    Some("未知 request_id"),
                ),
                (
                    "GET http://example.com/v1/submissions/absolute-rid HTTP/1.1\r\nhost: different.example\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 404",
                    Some("未知 request_id"),
                ),
                (
                    "GET HTTP://EXAMPLE.COM HTTP/1.1\r\nhost: different.example\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 404",
                    Some("未知路径"),
                ),
                (
                    "GET http://example.com?x=1 HTTP/1.1\r\nhost: different.example\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 404",
                    Some("未知路径"),
                ),
            ];

            for (request, expected, body_fragment) in cases {
                let response = raw_http_request(port, request).await;
                assert!(
                    response.starts_with(expected),
                    "期望 {expected}，实际 {response}"
                );
                if let Some(fragment) = body_fragment {
                    assert!(response.contains(fragment), "响应应进入对应路由：{response}");
                }
            }
            assert_eq!(calls.get(), 0, "请求目标校验与只读路由不得调用模型");
        })
        .await;
}

#[tokio::test]
async fn malformed_header_field_lines_are_rejected() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let requests = [
                "GET /v1/submissions/space-before-colon HTTP/1.1\r\nhost : local\r\nconnection: close\r\n\r\n",
                "GET /v1/submissions/obs-fold HTTP/1.1\r\nhost: local\r\nx-test: one\r\n continued\r\nconnection: close\r\n\r\n",
            ];

            for request in requests {
                let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                sock.write_all(request.as_bytes()).await.unwrap();
                let mut raw = Vec::new();
                tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                    .await
                    .expect("服务器应返回 400 并关闭")
                    .expect("读取畸形请求头响应失败");
                let response = String::from_utf8_lossy(&raw);
                assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            }
            assert_eq!(calls.get(), 0, "畸形请求头不得调用模型");
        })
        .await;
}

#[tokio::test]
async fn control_characters_in_header_values_are_rejected() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let invalid_requests = [
                "GET /v1/submissions/nul-value HTTP/1.1\r\nhost: local\r\nx-test: bad\0value\r\nconnection: close\r\n\r\n",
                "GET /v1/submissions/bell-value HTTP/1.1\r\nhost: local\r\nx-test: bad\x07value\r\nconnection: close\r\n\r\n",
                "GET /v1/submissions/cr-value HTTP/1.1\r\nhost: local\r\nx-test: bad\rvalue\r\nconnection: close\r\n\r\n",
                "GET /v1/submissions/del-value HTTP/1.1\r\nhost: local\r\nx-test: bad\x7fvalue\r\nconnection: close\r\n\r\n",
            ];

            for request in invalid_requests {
                let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                sock.write_all(request.as_bytes()).await.unwrap();
                let mut raw = Vec::new();
                tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                    .await
                    .expect("服务器应返回 400 并关闭")
                    .expect("读取非法字段值响应失败");
                let response = String::from_utf8_lossy(&raw);
                assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            }

            let valid_requests = [
                "GET /v1/submissions/empty-value HTTP/1.1\r\nhost: local\r\nx-empty:\r\nconnection: close\r\n\r\n",
                "GET /v1/submissions/tab-value HTTP/1.1\r\nhost: local\r\nx-test: visible\tvalue\r\nconnection: close\r\n\r\n",
            ];
            for request in valid_requests {
                let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                sock.write_all(request.as_bytes()).await.unwrap();
                let mut raw = Vec::new();
                tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                    .await
                    .expect("服务器应返回最终响应并关闭")
                    .expect("读取合法字段值响应失败");
                let response = String::from_utf8_lossy(&raw);
                assert!(response.starts_with("HTTP/1.1 404"), "{response}");
            }
            assert_eq!(calls.get(), 0, "字段值校验用例不得调用模型");
        })
        .await;
}

#[tokio::test]
async fn malformed_request_line_is_rejected_instead_of_ignoring_extra_tokens() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let requests = [
                "GET /v1/submissions/extra HTTP/1.1 ignored\r\nhost: local\r\nconnection: close\r\n\r\n",
                "POS(T /v1/turns HTTP/1.1\r\nhost: local\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                "GET /v1/submissions/missing-version\r\nhost: local\r\nconnection: close\r\n\r\n",
            ];

            for request in requests {
                let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                sock.write_all(request.as_bytes()).await.unwrap();
                let mut raw = Vec::new();
                tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                    .await
                    .expect("服务器应返回 400 并关闭")
                    .expect("读取畸形请求行响应失败");
                let response = String::from_utf8_lossy(&raw);
                assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            }
            assert_eq!(calls.get(), 0, "畸形请求行不得调用模型");
        })
        .await;
}

#[tokio::test]
async fn http_version_syntax_and_major_support_are_enforced() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let cases = [
                (
                    "GET /v1/submissions/bad-version HTTP/1.10\r\nhost: local\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 400",
                ),
                (
                    "GET /v1/submissions/bad-version HTTP/1.a\r\nhost: local\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 400",
                ),
                (
                    "GET /v1/submissions/lowercase-version http/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 400",
                ),
                (
                    "GET /v1/submissions/unsupported-major HTTP/2.0\r\nhost: local\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 505",
                ),
                (
                    "GET /v1/submissions/higher-minor-without-host HTTP/1.2\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 400",
                ),
                (
                    "GET /v1/submissions/higher-minor HTTP/1.2\r\nhost: local\r\nconnection: close\r\n\r\n",
                    "HTTP/1.1 404",
                ),
            ];

            for (request, expected) in cases {
                let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                sock.write_all(request.as_bytes()).await.unwrap();
                let mut raw = Vec::new();
                tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                    .await
                    .expect("服务器应返回最终响应并关闭")
                    .expect("读取 HTTP 版本校验响应失败");
                let response = String::from_utf8_lossy(&raw);
                assert!(response.starts_with(expected), "期望 {expected}，实际 {response}");
            }
            assert_eq!(calls.get(), 0, "版本错误或只读请求不得调用模型");
        })
        .await;
}

#[tokio::test]
async fn invalid_submit_fields_are_rejected_before_enqueue() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;

            let cases = [
                (r#"{"text":"x","requestId":"typo"}"#, "requestId"),
                (
                    r#"{"text":"x","audience":{"persona":"alice","target":"bob"}}"#,
                    "AudienceWire",
                ),
                (r#"{"text":"x","source":"not-a-source"}"#, "source"),
                (r#"{"text":"x","request_id":"r\u0000"}"#, "request_id"),
                (
                    r#"{"text":"x","audience":{"persona":"alice\u0000"}}"#,
                    "persona",
                ),
            ];
            for (request, expected_field) in cases {
                let (status, body) = post_json(port, "/v1/turns", request).await;
                assert_eq!(status, 400, "未知或非法字段应在入队前拒绝：{body}");
                assert!(
                    body.contains(expected_field),
                    "错误应指出字段 {expected_field}：{body}"
                );
            }

            // 400 发生在入队前，驱动不会被唤醒执行模型；稍等以排除异步误调用。
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(calls.get(), 0);
        })
        .await;
}

#[tokio::test]
async fn unknown_image_field_is_rejected_before_enqueue() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"看图","images":[{"data_b64":"iVBORw0KGgoAAAANSUhEUg==","mime_type":"image/png","width":100}]}"#,
            )
            .await;
            assert_eq!(status, 400, "图片未知字段应在入队前拒绝：{body}");
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(calls.get(), 0);
        })
        .await;
}

#[tokio::test]
async fn too_many_images_are_rejected_before_enqueue() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let images = (0..21)
                .map(|_| r#"{"data_b64":"iVBORw0KGgoAAAANSUhEUg==","mime_type":"image/png"}"#)
                .collect::<Vec<_>>()
                .join(",");
            let body = format!(r#"{{"text":"看图","images":[{images}]}}"#);
            let (status, body) = post_json(port, "/v1/turns", &body).await;
            assert_eq!(status, 400, "图片数量超限时应在入队前拒绝：{body}");
            assert!(body.contains("images"), "{body}");
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(calls.get(), 0, "超限图片提交不得唤醒模型");
        })
        .await;
}

#[tokio::test]
async fn blank_image_mime_type_is_rejected_before_enqueue() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            for rid in ["blank-mime", "whitespace-mime"] {
                let mime = if rid == "blank-mime" { "" } else { "   " };
                let body = format!(
                    r#"{{"request_id":"{rid}","text":"看图","images":[{{"data_b64":"QUJD","mime_type":"{mime}"}}]}}"#
                );
                let (status, body) = post_json(port, "/v1/turns", &body).await;
                assert_eq!(status, 400, "空白图片 MIME 应在入队前拒绝：{body}");
                assert!(body.contains("images"), "{body}");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(calls.get(), 0, "被拒绝的图片提交不得唤醒模型");
        })
        .await;
}

#[tokio::test]
async fn non_image_mime_type_is_rejected_before_enqueue() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let body =
                r#"{"text":"看图","images":[{"data_b64":"QUJD","mime_type":"application/pdf"}]}"#;
            let (status, body) = post_json(port, "/v1/turns", body).await;
            assert_eq!(status, 400, "非图片 MIME 应在入队前拒绝：{body}");
            assert!(body.contains("images"), "{body}");
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(calls.get(), 0, "被拒绝的图片提交不得唤醒模型");
        })
        .await;
}

#[tokio::test]
async fn invalid_image_mime_subtype_is_rejected_before_enqueue() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let body = r#"{"text":"看图","images":[{"data_b64":"YQ==","mime_type":"image/a,b"}]}"#;
            let (status, body) = post_json(port, "/v1/turns", body).await;
            assert_eq!(status, 400, "非法图片 MIME 子类型应在入队前拒绝：{body}");
            assert!(body.contains("images"), "{body}");
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(calls.get(), 0, "被拒绝的图片提交不得唤醒模型");
        })
        .await;
}

#[tokio::test]
async fn invalid_image_mime_parameter_is_rejected_before_enqueue() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let body = r#"{"text":"看图","images":[{"data_b64":"YQ==","mime_type":"image/svg+xml; charset"}]}"#;
            let (status, body) = post_json(port, "/v1/turns", body).await;
            assert_eq!(status, 400, "非法图片 MIME 参数应在入队前拒绝：{body}");
            assert!(body.contains("images"), "{body}");
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(calls.get(), 0, "被拒绝的图片提交不得唤醒模型");
        })
        .await;
}

#[tokio::test]
async fn unknown_withdraw_field_is_rejected_before_command() {
    LocalSet::new()
        .run_until(async {
            let (port, _calls) = spawn_host().await;
            let (status, body) =
                post_json(port, "/v1/withdraw", r#"{"all":true,"future_option":true}"#).await;
            assert_eq!(status, 400, "未知撤回字段应在命令入队前拒绝：{body}");
        })
        .await;
}

#[tokio::test]
async fn withdraw_all_and_target_cannot_be_provided_together() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let (status, body) =
                post_json(port, "/v1/withdraw", r#"{"request_id":"r1","all":true}"#).await;
            assert_eq!(status, 400, "互斥撤回意图应在命令入队前拒绝：{body}");
            assert!(body.contains("all 与 request_id"), "{body}");

            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(calls.get(), 0, "拒绝的撤回请求不得唤醒模型");

            let (status, body) = post_json(port, "/v1/withdraw", r#"{"all":true}"#).await;
            assert_eq!(status, 202, "批量撤回仍应被接受：{body}");
        })
        .await;
}

#[tokio::test]
async fn unknown_cancel_field_is_rejected_before_signal() {
    LocalSet::new()
        .run_until(async {
            let (port, _calls) = spawn_host().await;
            let (status, body) = post_json(port, "/v1/cancel", r#"{"request_id":"k1"}"#).await;
            assert_eq!(status, 400, "未知取消字段应在置取消信号前拒绝：{body}");

            let (status, body) = post_json(port, "/v1/cancel", "{}").await;
            assert_eq!(status, 202, "空取消体应被接受：{body}");
            assert!(body.contains("cancel_requested"), "{body}");
        })
        .await;
}

#[tokio::test]
async fn unknown_query_parameter_is_rejected_before_read() {
    LocalSet::new()
        .run_until(async {
            let (port, _calls) = spawn_host().await;
            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"查询参数","request_id":"q1"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");
            wait_status(port, "q1", "answered").await;

            for target in [
                "/v1/ready?future=1",
                "/v1/events?future=1",
                "/v1/events/stream?future=1",
                "/v1/submissions?future=1",
                "/v1/submissions/q1?future=1",
                "/v1/submissions/q1/events?future=1",
                "/v1/submissions/q1/stream?future=1",
            ] {
                let (status, body) = get_json(port, target).await;
                assert_eq!(status, 400, "未知查询参数应拒绝：{target}，body={body}");
            }

            for target in [
                "/v1/ready",
                "/v1/events?limit=1",
                "/v1/submissions?limit=1",
                "/v1/submissions/q1",
                "/v1/submissions/q1/events?limit=1",
            ] {
                let (status, body) = get_json(port, target).await;
                assert_eq!(status, 200, "已知查询参数应通过：{target}，body={body}");
            }
        })
        .await;
}

#[tokio::test]
async fn unknown_post_query_parameter_is_rejected_before_command() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;

            let (status, body) = post_json(
                port,
                "/v1/turns?future=1",
                r#"{"text":"POST 查询参数","request_id":"p1"}"#,
            )
            .await;
            assert_eq!(status, 400, "未知 POST 查询参数应在入队前拒绝：{body}");

            let (status, body) = post_json(port, "/v1/withdraw?future=1", r#"{"all":true}"#).await;
            assert_eq!(status, 400, "未知撤回查询参数应在命令前拒绝：{body}");

            let (status, body) = post_json(port, "/v1/cancel?future=1", "{}").await;
            assert_eq!(status, 400, "未知取消查询参数应在信号前拒绝：{body}");

            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(calls.get(), 0, "未知 POST 查询参数不得唤醒模型");

            let (status, body) = post_json(port, "/v1/withdraw", r#"{"all":true}"#).await;
            assert_eq!(status, 202, "无查询参数的批量撤回应被接受：{body}");
            assert!(body.contains("withdraw_requested"), "{body}");

            let (status, body) = post_json(port, "/v1/cancel", "{}").await;
            assert_eq!(status, 202, "无查询参数的取消应被接受：{body}");
            assert!(body.contains("cancel_requested"), "{body}");
        })
        .await;
}

#[tokio::test]
async fn nul_request_id_is_400_but_path_lookup_keeps_legacy_encoding() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let body = serde_json::json!({
                "text": "x",
                "request_id": "bad\0rid",
            })
            .to_string();

            let (status, response) = post_json(port, "/v1/turns", &body).await;
            assert_eq!(status, 400, "body={response}");
            assert!(
                response.contains("request_id"),
                "错误应指出 request_id：{response}"
            );

            let (status, _) = get_json(port, "/v1/submissions/legacy%00rid").await;
            assert_eq!(status, 404, "查询旧 NUL 键不应被当成非法路径");
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(calls.get(), 0, "400 不得唤醒模型");
        })
        .await;
}

async fn get_json(port: u16, path: &str) -> (u16, String) {
    let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n");
    sock.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    sock.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status = text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .unwrap_or(0);
    let body = text
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status, body)
}

fn encode_path_segment(raw: &str) -> String {
    let mut encoded = String::new();
    for byte in raw.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

async fn wait_status(port: u16, request_id: &str, expected: &str) -> String {
    let needle = format!("\"status\":\"{expected}\"");
    let encoded_id = encode_path_segment(request_id);
    for _ in 0..100 {
        let (status, body) = get_json(port, &format!("/v1/submissions/{encoded_id}")).await;
        assert_eq!(status, 200, "查询 {request_id} 应返回 200：{body}");
        if body.contains(&needle) {
            return body;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("{request_id} 状态未在超时内变为 {expected}");
}

#[tokio::test]
async fn get_submission_reports_progress_and_unknown_is_404() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;

            let (status, _) = get_json(port, "/v1/submissions/does-not-exist").await;
            assert_eq!(status, 404);

            let (status, accepted) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"查状态","request_id":"g1","source":"voice","audience":{"persona":"p1"}}"#,
            )
            .await;
            assert_eq!(status, 202, "body={accepted}");

            // 落账前可能是 accepted，落账后可能已在队列 / 运行 / 完成；GET 都应能按 rid 命中。
            let (status, immediate) = get_json(port, "/v1/submissions/g1").await;
            assert_eq!(status, 200, "body={immediate}");
            assert!(immediate.contains("g1"), "响应应回显 request_id：{immediate}");

            let answered = wait_status(port, "g1", "answered").await;
            assert!(
                !answered.contains("\"entry_seq\":null"),
                "answered 提交应关联 User entry_seq：{answered}"
            );
            assert!(
                answered.contains("\"result\":\"ok\""),
                "answered 提交应返回所属 turn 的最终助手文本：{answered}"
            );
            assert!(answered.contains("\"source\":\"voice\""), "{answered}");
            assert!(
                answered.contains("\"audience\":{\"persona\":\"p1\"}"),
                "{answered}"
            );

            // 完成后重复 POST 同一 rid：直接返回 answered 快照，GET 状态不得回退为 accepted。
            let (status, replay) =
                post_json(port, "/v1/turns", r#"{"text":"重试","request_id":"g1"}"#).await;
            assert_eq!(status, 200, "{replay}");
            assert!(replay.contains("\"status\":\"answered\""), "{replay}");
            let again = wait_status(port, "g1", "answered").await;
            assert!(again.contains("\"status\":\"answered\""), "{again}");
            assert_eq!(calls.get(), 1);
        })
        .await;
}

#[tokio::test]
async fn request_id_path_segment_is_percent_decoded() {
    LocalSet::new()
        .run_until(async {
            let (port, _calls) = spawn_host().await;
            let rid = "rid/a b?中文%+";
            let body = serde_json::json!({
                "text": "特殊请求标识",
                "request_id": rid,
            })
            .to_string();
            let (status, accepted) = post_json(port, "/v1/turns", &body).await;
            assert_eq!(status, 202, "body={accepted}");

            let status_body = wait_status(port, rid, "answered").await;
            let status_json: serde_json::Value = serde_json::from_str(&status_body).unwrap();
            assert_eq!(status_json["request_id"], rid);

            let encoded = encode_path_segment(rid);
            let (status, events_body) = get_json(
                port,
                &format!("/v1/submissions/{encoded}/events?limit=1000"),
            )
            .await;
            assert_eq!(status, 200, "body={events_body}");
            let events: serde_json::Value = serde_json::from_str(&events_body).unwrap();
            assert_eq!(events["request_id"], rid);
            assert!(events["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["type"] == "user"));

            // 原始路径先分段，再解码：%2F 是 ID 内容，不是路由分隔符。
            let (status, _) = get_json(port, "/v1/submissions/%2F").await;
            assert_eq!(status, 404);
            for path in [
                "/v1/submissions/%ZZ",
                "/v1/submissions/%FF",
                "/v1/submissions/%ZZ/events",
            ] {
                let (status, body) = get_json(port, path).await;
                assert_eq!(status, 400, "非法路径编码应返回 400：{path}，body={body}");
            }
        })
        .await;
}

#[tokio::test]
async fn withdraw_while_first_turn_running_settles_queued_followup_without_model_call() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let agent = Agent::new(Box::new(BlockNthModel {
                calls: calls.clone(),
                entered: entered.clone(),
                release: release.clone(),
                block_calls: vec![1],
            }));
            let port = spawn_agent(agent).await;

            // r1 进入第一次模型调用并阻塞，制造第一轮运行窗口。
            let (status, _) =
                post_json(port, "/v1/turns", r#"{"text":"第一轮","request_id":"r1"}"#).await;
            assert_eq!(status, 202);
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("第一次模型调用应进入阻塞");

            // r2 在 r1 运行期间提交（follow-up），随后立即请求撤回。request_id 的
            // 首尾空格是身份的一部分，撤回时不能 trim 成另一个键。
            let (status, _) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"第二轮","request_id":" r2 "}"#,
            )
            .await;
            assert_eq!(status, 202);
            let (status, body) = post_json(port, "/v1/withdraw", r#"{"request_id":" r2 "}"#).await;
            assert_eq!(status, 202, "body={body}");

            // 释放 r1；drain 安全点先落账 r2、再消费撤回，r2 不得触发第二次模型调用。
            release.notify_one();
            let r1 = wait_status(port, "r1", "answered").await;
            assert!(r1.contains("\"status\":\"answered\""), "{r1}");
            let r2 = wait_status(port, " r2 ", "unanswered").await;
            assert!(r2.contains("aborted"), "撤回原因应落账：{r2}");
            assert!(
                r2.contains("\"result\":null"),
                "未成功应答的提交不得返回结果文本：{r2}"
            );
            assert_eq!(calls.get(), 1, "被撤回的排队 follow-up 不应调用模型");

            // 既无 request_id、给纯空白键，也未 all=true：参数错误，且不影响已结束状态。
            for body in [r#"{}"#, r#"{"request_id":"  "}"#] {
                let (status, _) = post_json(port, "/v1/withdraw", body).await;
                assert_eq!(status, 400, "body={body}");
            }
        })
        .await;
}

#[tokio::test]
async fn cancel_aborts_running_turn_and_next_submission_runs_after_reset() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let agent = Agent::new(Box::new(BlockNthModel {
                calls: calls.clone(),
                entered: entered.clone(),
                release: release.clone(),
                block_calls: vec![1],
            }));
            let port = spawn_agent(agent).await;

            let (status, _) =
                post_json(port, "/v1/turns", r#"{"text":"长回复","request_id":"k1"}"#).await;
            assert_eq!(status, 202);
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("第一次模型调用应进入阻塞");

            // 取消只置协作式信号；测试释放阻塞模型后，它按取消终态结束。
            let (status, body) = post_json(port, "/v1/cancel", "{}").await;
            assert_eq!(status, 202, "body={body}");
            assert!(body.contains("cancel_requested"), "{body}");
            release.notify_one();

            let k1 = wait_status(port, "k1", "unanswered").await;
            assert!(k1.contains("aborted"), "已开步 turn 应按中止结算：{k1}");
            assert_eq!(calls.get(), 1);

            // 运行层取消在下一次驱动自动复位：停止后新输入必须能正常执行，不被粘滞拦截。
            let (status, _) =
                post_json(port, "/v1/turns", r#"{"text":"下一轮","request_id":"k2"}"#).await;
            assert_eq!(status, 202);
            let k2 = wait_status(port, "k2", "answered").await;
            assert!(k2.contains("\"status\":\"answered\""), "{k2}");
            assert_eq!(calls.get(), 2, "复位后应再次调用模型");

            // 错误方法不允许。
            let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            sock.write_all(b"GET /v1/cancel HTTP/1.1\r\nhost: local\r\n\r\n")
                .await
                .unwrap();
            let mut buf = String::new();
            sock.read_to_string(&mut buf).await.unwrap();
            assert!(buf.starts_with("HTTP/1.1 405"), "{buf}");
            let headers = buf.split("\r\n\r\n").next().unwrap().to_ascii_lowercase();
            assert!(
                headers.lines().any(|line| line.trim() == "allow: post"),
                "405 必须通过 Allow 声明该资源支持的方法：{buf}"
            );
        })
        .await;
}

#[tokio::test]
async fn head_requests_return_get_metadata_without_content() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let (status, _) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"HEAD 元数据","request_id":"head-1"}"#,
            )
            .await;
            assert_eq!(status, 202);
            wait_status(port, "head-1", "answered").await;
            assert_eq!(calls.get(), 1);

            let get = raw_http_get(port, "/v1/submissions/head-1", "").await;
            let head = raw_http_request(
                port,
                "HEAD /v1/submissions/head-1 HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
            )
            .await;
            let (get_headers, get_body) = get.split_once("\r\n\r\n").unwrap();
            let (head_headers, head_body) = head.split_once("\r\n\r\n").unwrap();
            assert!(head.starts_with("HTTP/1.1 200"), "{head}");
            assert_eq!(head_body, "", "HEAD 不得返回 JSON 内容：{head}");
            let header_value = |headers: &str, name: &str| {
                headers
                    .lines()
                    .find_map(|line| {
                        let (key, value) = line.split_once(':')?;
                        key.eq_ignore_ascii_case(name).then(|| value.trim())
                    })
                    .unwrap_or("")
                    .to_string()
            };
            assert_eq!(
                header_value(head_headers, "content-length"),
                get_body.len().to_string(),
                "HEAD 的 Content-Length 必须等于 GET 内容长度：{head}"
            );
            assert_eq!(
                header_value(head_headers, "content-type"),
                header_value(get_headers, "content-type")
            );

            let events = raw_http_request(
                port,
                "HEAD /v1/submissions/head-1/events?limit=2 HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
            )
            .await;
            assert!(events.starts_with("HTTP/1.1 200"), "{events}");
            assert!(events.ends_with("\r\n\r\n"), "events HEAD 不得带内容：{events}");

            let stream = raw_http_request(
                port,
                "HEAD /v1/submissions/head-1/stream HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
            )
            .await;
            assert!(stream.starts_with("HTTP/1.1 200"), "{stream}");
            let stream_headers = stream.split("\r\n\r\n").next().unwrap();
            assert!(
                stream_headers
                    .lines()
                    .any(|line| line.eq_ignore_ascii_case("content-type: text/event-stream; charset=utf-8")),
                "SSE HEAD 应保留 GET 的内容类型：{stream}"
            );
            assert!(stream.ends_with("\r\n\r\n"), "SSE HEAD 不得发送 retry/event 内容：{stream}");

            let assert_uncached_response = |raw: &str| {
                let headers = raw.split_once("\r\n\r\n").map_or(raw, |(heads, _)| heads);
                let value = header_value(headers, "date");
                httpdate::parse_http_date(&value)
                    .unwrap_or_else(|_| panic!("响应缺少合法 HTTP Date：{raw}"));
                assert_eq!(
                    header_value(headers, "cache-control"),
                    "no-store",
                    "会话状态 / 事件不得被共享或私有缓存存储：{raw}"
                );
            };
            assert_uncached_response(&get);
            assert_uncached_response(&head);
            assert_uncached_response(&events);
            assert_uncached_response(&stream);

            for (target, expected_status) in [
                ("/v1/submissions/missing", "404"),
                ("/v1/submissions/head-1/events?limit=0", "400"),
                ("/v1/cancel", "405"),
            ] {
                let raw = raw_http_request(
                    port,
                    &format!(
                        "HEAD {target} HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n"
                    ),
                )
                .await;
                assert!(raw.starts_with(&format!("HTTP/1.1 {expected_status}")), "{raw}");
                assert!(raw.ends_with("\r\n\r\n"), "HEAD 错误响应同样不得带内容：{raw}");
                assert_uncached_response(&raw);
            }

            let wrong_method = raw_http_request(
                port,
                "POST /v1/submissions/head-1 HTTP/1.1\r\nhost: local\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            )
            .await;
            assert!(wrong_method.starts_with("HTTP/1.1 405"), "{wrong_method}");
            assert_uncached_response(&wrong_method);
            let headers = wrong_method.split("\r\n\r\n").next().unwrap().to_ascii_lowercase();
            assert!(
                headers.lines().any(|line| line.trim() == "allow: get, head"),
                "GET 资源的 Allow 应同时声明 HEAD：{wrong_method}"
            );
        })
        .await;
}

#[tokio::test]
async fn submission_events_replay_tool_chain_with_call_id() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(ToolThenTextModel {
                calls: calls.clone(),
                first_gate: None,
                second_gate: None,
            }))
            .tool(Box::new(EchoTool));
            let port = spawn_agent(agent).await;

            let (status, accepted) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"调用工具","request_id":"trace-1","source":"voice","audience":"all"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={accepted}");
            let answered = wait_status(port, "trace-1", "answered").await;
            assert!(answered.contains("\"result\":\"tool done\""), "{answered}");
            assert_eq!(calls.get(), 2);

            let (status, body) = get_json(port, "/v1/submissions/trace-1/events").await;
            assert_eq!(status, 200, "body={body}");
            assert!(body.contains("\"request_id\":\"trace-1\""), "{body}");
            assert!(body.contains("\"turn\":1"), "{body}");
            assert!(body.contains("\"source\":\"voice\""), "{body}");
            assert!(body.contains("\"audience\":\"all\""), "{body}");
            assert!(body.contains("\"type\":\"step_started\""), "{body}");
            assert!(body.contains("\"type\":\"assistant\""), "{body}");
            assert!(
                body.contains("\"call_id\":\"call-1\"") && body.contains("\"name\":\"echo\""),
                "助手调用应保留 call_id 与工具名：{body}"
            );
            assert!(body.contains("\"type\":\"tool_started\""), "{body}");
            assert!(
                body.contains("\"type\":\"tool_result\"")
                    && body.contains("\"is_error\":false")
                    && body.contains("echo:"),
                "工具结果应按同一 call_id 回放：{body}"
            );
            assert!(body.contains("\"type\":\"turn_ended\""), "{body}");

            let (status, _) = get_json(port, "/v1/submissions/no-such-rid/events").await;
            assert_eq!(status, 404);
        })
        .await;
}

#[tokio::test]
async fn same_turn_steer_shares_event_log_with_main_submission() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let agent = Agent::new(Box::new(ToolThenTextModel {
                calls: calls.clone(),
                first_gate: Some((entered.clone(), release.clone())),
                second_gate: None,
            }))
            .tool(Box::new(EchoTool));
            let port = spawn_agent(agent).await;

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"主输入","request_id":"shared-main","source":"user_text","audience":"all"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("第一次工具模型调用应进入阻塞");

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"同轮插话","request_id":"shared-steer","mode":"steer","source":"voice","audience":{"persona":"p1"}}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");
            release.notify_one();

            let main = wait_status(port, "shared-main", "answered").await;
            let steer = wait_status(port, "shared-steer", "answered").await;
            let main: serde_json::Value = serde_json::from_str(&main).unwrap();
            let steer: serde_json::Value = serde_json::from_str(&steer).unwrap();
            assert_eq!(main["mode"], "follow_up");
            assert_eq!(main["source"], "user_text");
            assert_eq!(main["result"], "tool done");
            assert_eq!(steer["mode"], "steer");
            assert_eq!(steer["source"], "voice");
            assert_eq!(steer["audience"]["persona"], "p1");
            assert_eq!(steer["result"], "tool done");
            assert_ne!(main["entry_seq"], steer["entry_seq"]);
            assert!(main["turn"].as_u64().is_some_and(|turn| turn > 0));
            assert_eq!(main["turn"], steer["turn"]);
            assert_eq!(calls.get(), 2);

            let turn = main["turn"].as_u64().unwrap();
            let main_id = main["id"].as_u64().unwrap();
            let steer_id = steer["id"].as_u64().unwrap();
            assert!(main_id < steer_id);
            let (status, body) =
                get_json(port, &format!("/v1/submissions?turn={turn}&limit=1")).await;
            assert_eq!(status, 200, "{body}");
            let first: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(first["turn"], turn);
            assert_eq!(first["submissions"].as_array().unwrap().len(), 1);
            assert_eq!(first["submissions"][0]["id"], main_id);
            assert_eq!(first["next_after_id"], main_id);
            assert_eq!(first["has_more"], true, "limit 只应计算匹配 turn 的提交");

            let (status, body) = get_json(
                port,
                &format!("/v1/submissions?turn={turn}&after_id={main_id}&limit=1"),
            )
            .await;
            assert_eq!(status, 200, "{body}");
            let second: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(second["submissions"].as_array().unwrap().len(), 1);
            assert_eq!(second["submissions"][0]["id"], steer_id);
            assert_eq!(second["next_after_id"], steer_id);
            assert_eq!(second["has_more"], false);

            let (status, body) = get_json(
                port,
                &format!("/v1/submissions?turn={turn}&after_id={steer_id}"),
            )
            .await;
            assert_eq!(status, 200, "{body}");
            let empty: Value = serde_json::from_str(&body).unwrap();
            assert!(empty["submissions"].as_array().unwrap().is_empty());
            assert_eq!(empty["next_after_id"], steer_id);
            assert_eq!(empty["has_more"], false);

            let (status, body) = get_json(port, "/v1/submissions?turn=999").await;
            assert_eq!(status, 200, "{body}");
            let missing: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(missing["turn"], 999);
            assert!(missing["submissions"].as_array().unwrap().is_empty());

            let mut pages = Vec::new();
            for rid in ["shared-main", "shared-steer"] {
                let encoded = encode_path_segment(rid);
                let (status, body) = get_json(
                    port,
                    &format!("/v1/submissions/{encoded}/events?limit=1000"),
                )
                .await;
                assert_eq!(status, 200, "body={body}");
                let page: serde_json::Value = serde_json::from_str(&body).unwrap();
                assert_eq!(page["request_id"], rid);
                pages.push(page);
            }
            assert_eq!(pages[0]["turn"], pages[1]["turn"], "steer 应与主输入同轮");
            assert_eq!(pages[0]["turn"], main["turn"]);
            assert_eq!(pages[0]["events"], pages[1]["events"]);
            let user_texts: Vec<_> = pages[0]["events"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|event| event["type"] == "user")
                .map(|event| event["text"].as_str().unwrap())
                .collect();
            assert_eq!(user_texts, ["主输入", "同轮插话"]);
        })
        .await;
}

#[tokio::test]
async fn running_turn_events_include_completed_tool_before_next_model_call() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let agent = Agent::new(Box::new(ToolThenTextModel {
                calls: calls.clone(),
                first_gate: None,
                second_gate: Some((entered.clone(), release.clone())),
            }))
            .tool(Box::new(EchoTool));
            let port = spawn_agent(agent).await;

            let (status, accepted) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"调用工具","request_id":"live-trace"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={accepted}");
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("第二次模型调用应进入阻塞");

            let (status, running) = get_json(port, "/v1/submissions/live-trace").await;
            assert_eq!(status, 200, "body={running}");
            assert!(running.contains("\"status\":\"running\""), "{running}");

            // 第一步的 assistant/tool 事实均已 fsync；第二次模型调用尚未返回，
            // 因此 turn 未结束，也必须能从 GET events 看到已完成的工具链路。
            let (status, body) = get_json(port, "/v1/submissions/live-trace/events").await;
            assert_eq!(status, 200, "body={body}");
            let json: serde_json::Value = serde_json::from_str(&body).unwrap();
            let types: Vec<&str> = json["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| event["type"].as_str().unwrap())
                .collect();
            assert!(types.contains(&"user"), "{types:?}");
            assert!(types.contains(&"assistant"), "{types:?}");
            assert!(types.contains(&"tool_started"), "{types:?}");
            assert!(types.contains(&"tool_result"), "{types:?}");
            assert!(!types.contains(&"turn_ended"), "{types:?}");
            let live_cursor = json["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| event["seq"].as_u64().unwrap())
                .max()
                .expect("至少已有 User 事件");

            // 运行中游标同样走增量读模型：已读位置之后暂时没有新可见事件。
            let (status, tail) = get_json(
                port,
                &format!("/v1/submissions/live-trace/events?after_seq={live_cursor}"),
            )
            .await;
            assert_eq!(status, 200, "body={tail}");
            let tail: serde_json::Value = serde_json::from_str(&tail).unwrap();
            assert_eq!(tail["events"].as_array().unwrap().len(), 0, "{tail}");
            assert_eq!(tail["next_after_seq"], live_cursor, "{tail}");

            release.notify_one();
            wait_status(port, "live-trace", "answered").await;
            let (_, body) = get_json(port, "/v1/submissions/live-trace/events").await;
            assert!(body.contains("\"type\":\"turn_ended\""), "{body}");

            let (_, incremental) = get_json(
                port,
                &format!("/v1/submissions/live-trace/events?after_seq={live_cursor}"),
            )
            .await;
            let incremental: serde_json::Value = serde_json::from_str(&incremental).unwrap();
            let new_events = incremental["events"].as_array().unwrap();
            assert!(!new_events.is_empty(), "轮末应能读到游标后的事实");
            assert!(new_events
                .iter()
                .all(|event| event["seq"].as_u64().unwrap() > live_cursor));
            assert!(
                new_events.iter().any(|event| event["type"] == "turn_ended"),
                "{incremental}"
            );
            assert_eq!(calls.get(), 2);
        })
        .await;
}

#[tokio::test]
async fn submission_events_page_by_ledger_seq() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(ToolThenTextModel {
                calls: calls.clone(),
                first_gate: None,
                second_gate: None,
            }))
            .tool(Box::new(EchoTool));
            let port = spawn_agent(agent).await;

            let (status, accepted) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"分页读取","request_id":"page-1"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={accepted}");
            wait_status(port, "page-1", "answered").await;

            let (status, full_body) =
                get_json(port, "/v1/submissions/page-1/events?limit=1000").await;
            assert_eq!(status, 200, "body={full_body}");
            let full: serde_json::Value = serde_json::from_str(&full_body).unwrap();
            let all_seqs: Vec<u64> = full["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| event["seq"].as_u64().unwrap())
                .collect();
            assert!(all_seqs.len() > 2, "工具轮应产生足够事件：{full_body}");

            // 百分号编码的字段名和值必须与裸写法等价；旧解析器会把它们当未知参数，
            // 从而忽略 limit=2 并返回整页事件。
            let (status, encoded_body) = get_json(
                port,
                "/v1/submissions/page-1/events?after%5Fseq=%30&lim%69t=%32",
            )
            .await;
            assert_eq!(status, 200, "body={encoded_body}");
            let encoded: serde_json::Value = serde_json::from_str(&encoded_body).unwrap();
            let encoded_events = encoded["events"].as_array().unwrap();
            assert_eq!(
                encoded_events.len(),
                2,
                "编码后的 limit 应生效：{encoded_body}"
            );
            assert_eq!(
                encoded_events[0]["seq"], all_seqs[0],
                "编码后的 after_seq 应生效"
            );

            let mut after_seq = 0;
            let mut seen_seqs = Vec::new();
            loop {
                let (status, body) = get_json(
                    port,
                    &format!("/v1/submissions/page-1/events?after_seq={after_seq}&limit=2"),
                )
                .await;
                assert_eq!(status, 200, "body={body}");
                let page: serde_json::Value = serde_json::from_str(&body).unwrap();
                let events = page["events"].as_array().unwrap();
                assert!(events.len() <= 2, "limit 必须限制本页可见事件：{body}");
                for event in events {
                    let seq = event["seq"].as_u64().unwrap();
                    assert!(seq > after_seq, "只返回游标之后的事件：{body}");
                    seen_seqs.push(seq);
                }
                let expected_next = events
                    .last()
                    .map(|event| event["seq"].as_u64().unwrap())
                    .unwrap_or(after_seq);
                assert_eq!(page["next_after_seq"], expected_next, "{body}");
                let has_more = page["has_more"].as_bool().unwrap();
                if has_more {
                    assert_eq!(events.len(), 2, "有下一页时本页应填满：{body}");
                    assert!(expected_next > after_seq);
                }
                after_seq = expected_next;
                if !has_more {
                    break;
                }
            }
            assert_eq!(seen_seqs, all_seqs, "翻页不得遗漏、重复或乱序");

            let (status, tail_body) = get_json(
                port,
                &format!("/v1/submissions/page-1/events?after_seq={after_seq}"),
            )
            .await;
            assert_eq!(status, 200, "body={tail_body}");
            let tail: serde_json::Value = serde_json::from_str(&tail_body).unwrap();
            assert_eq!(tail["events"].as_array().unwrap().len(), 0);
            assert_eq!(tail["has_more"], false);
            assert_eq!(tail["next_after_seq"], after_seq);

            for query in [
                "after_seq",
                "after%5Fseq",
                "limit",
                "after_seq=nope",
                "after_seq=-1",
                "after_seq=1&after_seq=2",
                "after_seq=1&after%5Fseq=2",
                "limit=0",
                "limit=1001",
                "limit=1&limit=2",
            ] {
                let (status, body) =
                    get_json(port, &format!("/v1/submissions/page-1/events?{query}")).await;
                assert_eq!(status, 400, "非法查询参数应拒绝：{query}，body={body}");
            }
        })
        .await;
}

#[tokio::test]
async fn completed_turn_is_published_before_later_turn_finishes() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let agent = Agent::new(Box::new(BlockNthModel {
                calls: calls.clone(),
                entered: entered.clone(),
                release: release.clone(),
                block_calls: vec![1, 2],
            }));
            let port = spawn_agent(agent).await;

            let (status, accepted) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"第一轮","request_id":"batch-a"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={accepted}");
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("第一轮模型调用应进入阻塞");

            let (status, accepted) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"第二轮","request_id":"batch-b"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={accepted}");
            // 第二条已在第一条阻塞时提交；释放第一条后，它会在同一次排空里被认领。
            release.notify_one();
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("第二轮模型调用应进入阻塞");

            // 第二轮仍在模型等待中；第一轮已经 TurnEnded + Settled，必须先发布，
            // 不能等整个 run_pending 把后续队列全部排空。
            let (status, first) = get_json(port, "/v1/submissions/batch-a").await;
            assert_eq!(status, 200, "body={first}");
            assert!(first.contains("\"status\":\"answered\""), "{first}");
            assert!(first.contains("\"result\":\"done\""), "{first}");
            let (status, events) = get_json(port, "/v1/submissions/batch-a/events").await;
            assert_eq!(status, 200, "body={events}");
            assert!(events.contains("\"turn\":1"), "{events}");
            assert!(events.contains("\"type\":\"turn_ended\""), "{events}");

            release.notify_one();
            let second = wait_status(port, "batch-b", "answered").await;
            assert!(second.contains("\"result\":\"done\""), "{second}");
            assert_eq!(calls.get(), 2);
        })
        .await;
}

#[tokio::test]
async fn existing_submission_is_visible_and_live_running_while_first_run_blocked() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let mut agent = Agent::new(Box::new(BlockNthModel {
                calls: calls.clone(),
                entered: entered.clone(),
                release: release.clone(),
                block_calls: vec![1],
            }));
            // 模拟宿主启动前账本里已有一条 Queued；此时尚未进入模型调用。
            agent
                .enqueue(Turn::new("已有输入").request_id("existing-1"))
                .unwrap();
            let port = spawn_agent(agent).await;

            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("首次模型调用应进入阻塞");

            // run_pending 尚未返回：启动快照保证可查，落账后的 LoopSink 还应实时
            // 把 queued 推进为 running，并回填 EntryLinked 已持久化的 User 序号。
            let (status, body) = get_json(port, "/v1/submissions/existing-1").await;
            assert_eq!(status, 200, "启动时应立即从账本恢复可读状态：{body}");
            assert!(body.contains("\"request_id\":\"existing-1\""), "{body}");
            assert!(
                body.contains("\"status\":\"running\""),
                "模型执行中应立即显示 running：{body}"
            );
            assert!(
                !body.contains("\"entry_seq\":null"),
                "开步后应实时关联 User 序号：{body}"
            );

            release.notify_one();
            let answered = wait_status(port, "existing-1", "answered").await;
            assert!(answered.contains("\"result\":\"done\""), "{answered}");
            assert_eq!(calls.get(), 1);
        })
        .await;
}

async fn read_sse_until(sock: &mut TcpStream, raw: &mut Vec<u8>, needle: &[u8]) {
    read_sse_until_within(sock, raw, needle, Duration::from_secs(2)).await;
}

async fn read_sse_until_within(
    sock: &mut TcpStream,
    raw: &mut Vec<u8>,
    needle: &[u8],
    wait: Duration,
) {
    let mut chunk = [0u8; 2048];
    while !raw.windows(needle.len()).any(|window| window == needle) {
        let n = tokio::time::timeout(wait, sock.read(&mut chunk))
            .await
            .expect("等待 SSE 数据超时")
            .expect("读取 SSE 失败");
        assert!(n > 0, "SSE 在等待目标数据前关闭");
        raw.extend_from_slice(&chunk[..n]);
    }
}

#[tokio::test]
async fn sse_streams_live_events_and_closes_after_complete_terminal_snapshot() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let agent = Agent::new(Box::new(BlockNthModel {
                calls: calls.clone(),
                entered: entered.clone(),
                release: release.clone(),
                block_calls: vec![1],
            }));
            let port = spawn_agent(agent).await;

            let (status, _) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"流式输入","request_id":"sse-1"}"#,
            )
            .await;
            assert_eq!(status, 202);
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("模型应进入阻塞");

            let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let request = "GET /v1/submissions/sse-1/stream?after_seq=0 HTTP/1.1\r\n\
                           host: local\r\nconnection: close\r\n\r\n";
            sock.write_all(request.as_bytes()).await.unwrap();
            let mut raw = Vec::new();
            read_sse_until(&mut sock, &mut raw, b"\"status\":\"running\"").await;
            let initial = String::from_utf8_lossy(&raw);
            assert!(initial.starts_with("HTTP/1.1 200 OK"), "{initial}");
            assert!(
                initial.contains("content-type: text/event-stream"),
                "{initial}"
            );

            release.notify_one();
            tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                .await
                .expect("SSE 应在完整终态后关闭")
                .expect("读取 SSE 结束失败");
            let text = String::from_utf8_lossy(&raw);
            assert!(text.contains("event: ledger"), "{text}");
            assert!(text.contains("\"type\":\"user\""), "{text}");
            assert!(text.contains("\"type\":\"turn_ended\""), "{text}");
            assert!(text.contains("\"status\":\"answered\""), "{text}");
            assert!(text.contains("event: model_delta"), "{text}");
            assert!(text.contains("\"delta\":\"done\""), "{text}");
            assert!(text.contains("event: thinking_delta"), "{text}");
            assert!(text.contains("\"delta\":\"think\""), "{text}");
            assert!(text.contains("\"result\":\"done\""), "{text}");
            assert!(text.contains("event: done"), "{text}");

            let (status, history) =
                get_json(port, "/v1/submissions/sse-1/events?after_seq=0").await;
            assert_eq!(status, 200, "{history}");
            assert!(!history.contains("model_delta"), "增量不得混入账本历史");
            assert!(
                !history.contains("thinking_delta"),
                "思考增量不得混入账本历史"
            );
            assert_eq!(history.matches("\"type\":\"assistant\"").count(), 1);

            // 已超过最大账本 seq 的重连只补发当前状态与 done，不重复 ledger 事件。
            let (status, body) = get_json(
                port,
                "/v1/submissions/sse-1/stream?after_seq=18446744073709551615",
            )
            .await;
            assert_eq!(status, 200, "{body}");
            assert!(body.contains("event: status"), "{body}");
            assert!(body.contains("event: done"), "{body}");
            assert!(!body.contains("event: ledger"), "{body}");

            let (status, _) = get_json(port, "/v1/submissions/missing/stream").await;
            assert_eq!(status, 404);
            let (status, _) = get_json(port, "/v1/submissions/sse-1/stream?after_seq=nope").await;
            assert_eq!(status, 400);
        })
        .await;
}

#[tokio::test]
async fn sse_writes_tool_started_while_long_tool_is_still_running() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let finished = Arc::new(AtomicBool::new(false));
            let agent = Agent::new(Box::new(ToolThenTextModel {
                calls: calls.clone(),
                first_gate: Some((entered.clone(), release.clone())),
                second_gate: None,
            }))
            .tool(Box::new(LongTool {
                finished: finished.clone(),
            }));
            let port = spawn_agent(agent).await;

            let (status, _) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"执行长工具","request_id":"sse-tool-live"}"#,
            )
            .await;
            assert_eq!(status, 202);
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("模型应进入阻塞");

            let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let request = "GET /v1/submissions/sse-tool-live/stream?after_seq=0 HTTP/1.1\r\n\
                           host: local\r\nconnection: close\r\n\r\n";
            sock.write_all(request.as_bytes()).await.unwrap();
            let mut raw = Vec::new();
            read_sse_until(&mut sock, &mut raw, b"\"status\":\"running\"").await;

            release.notify_one();
            read_sse_until(&mut sock, &mut raw, b"\"type\":\"tool_started\"").await;
            assert!(
                !finished.load(Ordering::SeqCst),
                "工具尚未结束时，宿主应已调度并写出 tool_started：{}",
                String::from_utf8_lossy(&raw)
            );
            read_sse_until(&mut sock, &mut raw, b"event: tool_progress").await;
            read_sse_until(&mut sock, &mut raw, b"\"text\":\"halfway\"").await;
            assert!(
                !finished.load(Ordering::SeqCst),
                "长工具的中途进度必须在 finished 前到达：{}",
                String::from_utf8_lossy(&raw)
            );
            assert!(String::from_utf8_lossy(&raw).contains("\"call_id\":\"call-1\""));

            tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                .await
                .expect("SSE 应在工具与后续模型完成后关闭")
                .expect("读取 SSE 结束失败");
            assert!(finished.load(Ordering::SeqCst));
            let text = String::from_utf8_lossy(&raw);
            assert!(text.contains("\"type\":\"tool_result\""), "{text}");

            let events = sse_json_events(&text);
            let start = events
                .iter()
                .find_map(|(name, data)| (name == "tool_call_start").then_some(data))
                .unwrap_or_else(|| panic!("缺少 tool_call_start：{text}"));
            assert_eq!(start["call_id"], "call-1");
            assert_eq!(start["name"], "echo");
            assert_eq!(start["step"], 1);
            assert_eq!(start["index"], 0);

            let argument_deltas: Vec<_> = events
                .iter()
                .filter_map(|(name, data)| (name == "tool_call_arguments_delta").then_some(data))
                .collect();
            assert_eq!(argument_deltas.len(), 1, "{text}");
            assert_eq!(argument_deltas[0]["arguments_delta"], r#"{"text":"#);

            let end = events
                .iter()
                .find_map(|(name, data)| (name == "tool_call_end").then_some(data))
                .unwrap_or_else(|| panic!("缺少 tool_call_end：{text}"));
            assert_eq!(end["call_id"], "call-1");
            assert_eq!(end["name"], "echo");
            assert_eq!(end["arguments"], r#"{"text":"hi"}"#);

            let (status, history) =
                get_json(port, "/v1/submissions/sse-tool-live/events?after_seq=0").await;
            assert_eq!(status, 200, "{history}");
            assert!(!history.contains("tool_progress"), "进度不得写入账本");
            assert!(
                !history.contains("tool_call_start"),
                "调用开始不得写入事件历史"
            );
            assert!(
                !history.contains("tool_call_arguments_delta"),
                "参数增量不得写入事件历史"
            );
            assert!(
                !history.contains("tool_call_end"),
                "调用结束不得写入事件历史"
            );
        })
        .await;
}

#[tokio::test(start_paused = true)]
async fn sse_sends_comment_heartbeat_while_turn_is_still_running() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let entered = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let agent = Agent::new(Box::new(BlockNthModel {
                calls,
                entered: entered.clone(),
                release: release.clone(),
                block_calls: vec![1],
            }));
            let port = spawn_agent(agent).await;

            let (status, _) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"等待心跳","request_id":"sse-heartbeat"}"#,
            )
            .await;
            assert_eq!(status, 202);
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("模型应进入阻塞");

            let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let request = "GET /v1/submissions/sse-heartbeat/stream?after_seq=0 HTTP/1.1\r\n\
                           host: local\r\nconnection: close\r\n\r\n";
            sock.write_all(request.as_bytes()).await.unwrap();
            let mut raw = Vec::new();
            read_sse_until_within(
                &mut sock,
                &mut raw,
                b"\"status\":\"running\"",
                Duration::from_secs(20),
            )
            .await;
            read_sse_until_within(
                &mut sock,
                &mut raw,
                b": keep-alive\n\n",
                Duration::from_secs(20),
            )
            .await;

            let text = String::from_utf8_lossy(&raw);
            assert_eq!(text.matches(": keep-alive\n\n").count(), 1, "{text}");
            assert!(!text.contains("event: heartbeat"), "{text}");
            assert!(text.ends_with(": keep-alive\n\n"), "{text}");

            release.notify_one();
            tokio::time::timeout(Duration::from_secs(20), sock.read_to_end(&mut raw))
                .await
                .expect("SSE 应在释放模型后关闭")
                .expect("读取 SSE 结束失败");
            let text = String::from_utf8_lossy(&raw);
            assert!(text.contains("event: done"), "{text}");
        })
        .await;
}

#[tokio::test]
async fn duplicate_last_event_id_header_is_rejected() {
    LocalSet::new()
        .run_until(async {
            let (port, _calls) = spawn_host().await;
            let response = raw_http_request(
                port,
                "GET /v1/events HTTP/1.1\r\n\
                 host: local\r\n\
                 connection: close\r\n\
                 last-event-id: 1\r\n\
                 Last-Event-ID: 2\r\n\r\n",
            )
            .await;
            assert!(
                response.starts_with("HTTP/1.1 400"),
                "重复 Last-Event-ID 应在路由前拒绝：{response}"
            );
            assert!(response.contains("Last-Event-ID"), "{response}");

            let single = raw_http_get(port, "/v1/events?after_seq=0", "last-event-id: 0\r\n").await;
            assert!(
                single.starts_with("HTTP/1.1 200"),
                "单个 Last-Event-ID 不应被误判为重复：{single}"
            );
        })
        .await;
}

#[tokio::test]
async fn sse_uses_last_event_id_header_when_after_seq_is_absent() {
    LocalSet::new()
        .run_until(async {
            let (port, _calls) = spawn_host().await;
            let (status, _) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"重连","request_id":"sse-last-event-id"}"#,
            )
            .await;
            assert_eq!(status, 202);

            let first = raw_http_get(
                port,
                "/v1/submissions/sse-last-event-id/stream?after_seq=0",
                "",
            )
            .await;
            assert!(first.starts_with("HTTP/1.1 200"), "{first}");
            let resume_after = first
                .lines()
                .filter_map(|line| line.strip_prefix("id: "))
                .map(|id| id.parse::<u64>().expect("SSE id 应为账本序号"))
                .max()
                .expect("首轮 SSE 应有账本事件 id");

            let reconnected = raw_http_get(
                port,
                "/v1/submissions/sse-last-event-id/stream",
                &format!("last-event-id: {resume_after}\r\n"),
            )
            .await;
            assert!(reconnected.starts_with("HTTP/1.1 200"), "{reconnected}");
            assert!(
                !reconnected.contains("event: ledger"),
                "Last-Event-ID 之后的旧账本事件不应重放：{reconnected}"
            );
            assert!(reconnected.contains("event: done"), "{reconnected}");

            let invalid = raw_http_get(
                port,
                "/v1/submissions/sse-last-event-id/stream",
                "Last-Event-ID: not-a-seq\r\n",
            )
            .await;
            assert!(invalid.starts_with("HTTP/1.1 400"), "{invalid}");
            assert!(invalid.contains("Last-Event-ID"), "{invalid}");
        })
        .await;
}

#[tokio::test(start_paused = true)]
async fn incomplete_requests_time_out_even_when_slowly_trickling_bytes() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;
            let started = tokio::time::Instant::now();

            let mut header_sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            header_sock
                .write_all(b"GET /v1/submissions/slow-header/stream HTTP/1.1\r\n")
                .await
                .unwrap();

            let mut body_sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            body_sock
                .write_all(
                    b"POST /v1/turns HTTP/1.1\r\nhost: local\r\ncontent-type: application/json\r\ncontent-length: 100\r\n\r\n{",
                )
                .await
                .unwrap();

            // 在总期限内继续发字节；若每次 read 都重置超时，两个请求都会被续期。
            tokio::time::sleep(Duration::from_secs(8)).await;
            header_sock.write_all(b"x: y\r\n").await.unwrap();
            body_sock.write_all(b" ").await.unwrap();

            let mut buf = [0u8; 1024];
            let n = tokio::time::timeout(Duration::from_secs(30), header_sock.read(&mut buf))
                .await
                .expect("不完整请求头不应无限等待")
                .expect("读取 408 响应失败");
            let response = String::from_utf8_lossy(&buf[..n]);
            assert!(response.starts_with("HTTP/1.1 408"), "{response}");
            assert!(response.contains("请求头接收超时"), "{response}");
            assert!(
                started.elapsed() < Duration::from_secs(20),
                "逐字节 trickle 不应把请求总超时续期"
            );

            let n = tokio::time::timeout(Duration::from_secs(5), body_sock.read(&mut buf))
                .await
                .expect("不完整请求体应在同一总期限内超时")
                .expect("读取请求体 408 响应失败");
            let response = String::from_utf8_lossy(&buf[..n]);
            assert!(response.starts_with("HTTP/1.1 408"), "{response}");
            assert!(response.contains("请求体接收超时"), "{response}");
            assert_eq!(calls.get(), 0, "不完整请求不得进入模型驱动");
        })
        .await;
}

#[cfg(feature = "jsonl")]
struct ShutdownAwareModel {
    entered: Arc<Notify>,
}

#[cfg(feature = "jsonl")]
impl Model for ShutdownAwareModel {
    fn stream<'a>(
        &'a self,
        _request: &'a ModelRequest,
        cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        self.entered.notify_one();
        Ok(stream::iter(vec![ModelEvent::Start])
            .chain(stream::once(async move {
                cancel.cancelled().await;
                ModelEvent::Error {
                    term: ErrorTerm::Aborted,
                    error: ModelError::new(ErrorCode::Aborted, "宿主停止"),
                }
            }))
            .boxed_local())
    }
}

#[cfg(feature = "jsonl")]
#[tokio::test]
async fn graceful_shutdown_settles_active_turn_and_persists_next_queued_without_running_it() {
    LocalSet::new()
        .run_until(async move {
            let unique = format!(
                "fasti_host_graceful_shutdown_{}_{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            );
            let dir = std::env::temp_dir().join(unique);
            std::fs::create_dir(&dir).unwrap();
            let journal = dir.join("journal.jsonl");
            let entered = Arc::new(Notify::new());
            let agent = Agent::new(Box::new(ShutdownAwareModel {
                entered: entered.clone(),
            }))
            .journal(&journal, "test-graceful-shutdown")
            .unwrap();
            let host = Host::new(agent).unwrap();
            let handle = host.handle();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::task::spawn_local(host.serve(listener));

            let body = serde_json::json!({
                "text": "active",
                "request_id": "shutdown-active",
                "source": "user_text",
                "audience": "all"
            })
            .to_string();
            let (status, _) = post_json(port, "/v1/turns", &body).await;
            assert_eq!(status, 202);
            tokio::time::timeout(Duration::from_secs(5), entered.notified())
                .await
                .expect("模型应已开始");

            let next_body = serde_json::json!({
                "text": "still-queued",
                "request_id": "shutdown-next",
                "source": "user_text",
                "audience": "all"
            })
            .to_string();
            let (status, _) = post_json(port, "/v1/turns", &next_body).await;
            assert_eq!(status, 202);

            // 排队请求没有终态；它的 SSE 必须在宿主完成停止收尾后 EOF，而不是等到连接超时。
            let mut queued_sse = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            queued_sse
                .write_all(
                    b"GET /v1/submissions/shutdown-next/stream?after_seq=0 HTTP/1.1\r\n\
                      host: local\r\n\
                      connection: close\r\n\r\n",
                )
                .await
                .unwrap();
            let mut queued_stream = Vec::new();
            tokio::time::timeout(
                Duration::from_secs(5),
                read_sse_until(&mut queued_sse, &mut queued_stream, b"event: status"),
            )
            .await
            .expect("应先收到排队提交的状态帧");

            handle.shutdown();
            tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .expect("宿主应在取消后及时停止")
                .expect("serve 任务不应 panic")
                .expect("serve 不应返回 listener 错误");

            // listener 已随 serve 返回关闭，停止后不能再建立新连接。
            assert!(TcpStream::connect(("127.0.0.1", port)).await.is_err());

            let mut tail = Vec::new();
            tokio::time::timeout(Duration::from_secs(2), queued_sse.read_to_end(&mut tail))
                .await
                .expect("driver_done 后非终态 SSE 应及时 EOF")
                .expect("读取停止后的 SSE EOF 不应失败");
            queued_stream.extend_from_slice(&tail);
            assert!(
                !String::from_utf8_lossy(&queued_stream).contains("event: done"),
                "Queued 未被结算，停止 EOF 不得伪造终态 done"
            );

            let ledger = Ledger::open_readonly(&journal).unwrap();
            let flow = ledger.inbox_flow().unwrap();
            let active_id = flow.id_for_request("shutdown-active").unwrap();
            let next_id = flow.id_for_request("shutdown-next").unwrap();
            let active_aborted = ledger.records().iter().any(|record| {
                matches!(
                    &record.event,
                    Event::Inbox(inbox_flow::InboxEvent::Settled {
                        id,
                        outcome: store::SettleOutcome::Unanswered { reason },
                        ..
                    }) if *id == active_id && reason == "aborted"
                )
            });
            assert!(active_aborted, "当前 turn 应完成 aborted 结算");
            assert_eq!(
                flow.unsettled(),
                vec![(next_id, inbox_flow::UnsettledKind::Queued)],
                "下一条只能持久保留为 Queued，不能在停止后继续执行"
            );
            let turn_aborted = ledger.records().iter().any(|record| {
                matches!(
                    &record.event,
                    Event::TurnEnded {
                        reason: TurnEnd::Aborted { .. },
                        ..
                    }
                )
            });
            assert!(turn_aborted, "应先持久写入 TurnEnded::Aborted");

            drop(ledger);
            let _ = std::fs::remove_dir_all(dir);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn submission_index_pages_persisted_ids_and_supports_head_and_validation() {
    LocalSet::new()
        .run_until(async {
            let (port, _) = spawn_host().await;
            let mut ids = Vec::new();
            for rid in ["index-a", "index-b", "index-c"] {
                let (status, _) = post_json(
                    port,
                    "/v1/turns",
                    &format!(r#"{{"text":"hello","request_id":"{rid}"}}"#),
                )
                .await;
                assert_eq!(status, 202);
                let body = wait_status(port, rid, "answered").await;
                let snapshot: Value = serde_json::from_str(&body).unwrap();
                ids.push(snapshot["id"].as_u64().unwrap());
            }
            assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));

            let (status, first_body) = get_json(port, "/v1/submissions?limit=2").await;
            assert_eq!(status, 200);
            let first: Value = serde_json::from_str(&first_body).unwrap();
            let first_items = first["submissions"].as_array().unwrap();
            assert_eq!(first_items.len(), 2);
            assert_eq!(first_items[0]["id"], ids[0]);
            assert_eq!(first_items[1]["id"], ids[1]);
            assert_eq!(first_items[0]["text_preview"], "hello");
            assert_eq!(first_items[0]["text_truncated"], false);
            assert_eq!(first_items[0]["image_count"], 0);
            assert_eq!(first["has_more"], true);
            assert_eq!(first["next_after_id"], ids[1]);
            assert!(first_items.iter().all(|item| item.get("result").is_none()));

            let (status, second_body) = get_json(
                port,
                &format!("/v1/submissions?after_id={}&limit=2", ids[1]),
            )
            .await;
            assert_eq!(status, 200);
            let second: Value = serde_json::from_str(&second_body).unwrap();
            let second_items = second["submissions"].as_array().unwrap();
            assert_eq!(second_items.len(), 1);
            assert_eq!(second_items[0]["id"], ids[2]);
            assert_eq!(second["has_more"], false);
            assert_eq!(second["next_after_id"], ids[2]);

            let (status, empty_body) = get_json(
                port,
                &format!("/v1/submissions?after_id={}", ids[2]),
            )
            .await;
            assert_eq!(status, 200);
            let empty: Value = serde_json::from_str(&empty_body).unwrap();
            assert_eq!(empty["submissions"].as_array().unwrap().len(), 0);
            assert_eq!(empty["has_more"], false);
            assert_eq!(empty["next_after_id"], ids[2]);

            let (status, turn_body) = get_json(port, "/v1/submissions?turn=2").await;
            assert_eq!(status, 200, "{turn_body}");
            let by_turn: Value = serde_json::from_str(&turn_body).unwrap();
            assert_eq!(by_turn["turn"], 2);
            let turn_items = by_turn["submissions"].as_array().unwrap();
            assert_eq!(turn_items.len(), 1);
            assert_eq!(turn_items[0]["id"], ids[1]);
            assert_eq!(turn_items[0]["turn"], 2);
            assert_eq!(by_turn["has_more"], false);

            for target in [
                "/v1/submissions?after_id=-1",
                "/v1/submissions?after_id=1.5",
                "/v1/submissions?after_id",
                "/v1/submissions?after_id=1&after_id=2",
                "/v1/submissions?turn=-1",
                "/v1/submissions?turn",
                "/v1/submissions?turn=1&turn=2",
                "/v1/submissions?limit=0",
                "/v1/submissions?limit=1001",
                "/v1/submissions?limit=1&limit=2",
            ] {
                let (status, body) = get_json(port, target).await;
                assert_eq!(status, 400, "{target} 应返回 400：{body}");
            }

            let head = raw_http_request(
                port,
                "HEAD /v1/submissions?limit=2 HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
            )
            .await;
            let (head_headers, head_body) = head.split_once("\r\n\r\n").unwrap();
            assert!(head_headers.starts_with("HTTP/1.1 200 OK"));
            assert!(head_body.is_empty());
            let content_length = head_headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().unwrap())
                })
                .unwrap();
            assert_eq!(content_length, first_body.len());

            let post = raw_http_request(
                port,
                "POST /v1/submissions HTTP/1.1\r\nhost: local\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            )
            .await;
            assert!(post.starts_with("HTTP/1.1 405 "));
            assert!(
                post.lines()
                    .any(|line| line.eq_ignore_ascii_case("allow: GET, HEAD")),
                "405 应声明 Allow: GET, HEAD"
            );
        })
        .await;
}

#[cfg(feature = "jsonl")]
#[tokio::test(flavor = "current_thread")]
async fn global_events_page_across_turns_with_turn_ids_and_validation() {
    LocalSet::new()
        .run_until(async {
            let unique = format!(
                "fasti_host_global_events_{}_{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            );
            let dir = std::env::temp_dir().join(unique);
            std::fs::create_dir(&dir).unwrap();
            let journal = dir.join("journal.jsonl");
            let calls = Rc::new(Cell::new(0));
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }))
            .journal(&journal, "test-global-events")
            .unwrap();
            let host = Host::new(agent).unwrap();
            let handle = host.handle();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::task::spawn_local(host.serve(listener));

            for rid in ["global-a", "global-b"] {
                let (status, body) = post_json(
                    port,
                    "/v1/turns",
                    &format!(r#"{{"text":"{rid}","request_id":"{rid}","source":"voice","audience":{{"persona":"{rid}"}}}}"#),
                )
                .await;
                assert_eq!(status, 202, "{body}");
                wait_status(port, rid, "answered").await;
            }

            let (status, first_body) = get_json(port, "/v1/events?limit=2").await;
            assert_eq!(status, 200, "{first_body}");
            let first: Value = serde_json::from_str(&first_body).unwrap();
            let first_items = first["events"].as_array().unwrap();
            assert_eq!(first_items.len(), 2);
            assert!(first_items.iter().all(|event| event["turn"] == 1));
            assert_eq!(first["has_more"], true);
            let first_cursor = first["next_after_seq"].as_u64().unwrap();

            let mut all = first_items.clone();
            let mut cursor = first_cursor;
            for _ in 0..20 {
                let (status, body) = get_json(
                    port,
                    &format!("/v1/events?after_seq={cursor}&limit=2"),
                )
                .await;
                assert_eq!(status, 200, "{body}");
                let page: Value = serde_json::from_str(&body).unwrap();
                let items = page["events"].as_array().unwrap();
                assert!(items.len() <= 2);
                all.extend(items.iter().cloned());
                cursor = page["next_after_seq"].as_u64().unwrap();
                if !page["has_more"].as_bool().unwrap() {
                    break;
                }
            }

            let seqs: Vec<u64> = all
                .iter()
                .map(|event| event["seq"].as_u64().unwrap())
                .collect();
            assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]), "{seqs:?}");
            let live_timestamps: Vec<(u64, u64)> = all
                .iter()
                .map(|event| {
                    (
                        event["seq"].as_u64().unwrap(),
                        event["ts_ms"].as_u64().unwrap(),
                    )
                })
                .collect();
            assert!(live_timestamps.iter().all(|(_, ts)| *ts > 0));
            let user_turns: Vec<(String, u64)> = all
                .iter()
                .filter(|event| event["type"] == "user")
                .map(|event| {
                    (
                        event["text"].as_str().unwrap().to_string(),
                        event["turn"].as_u64().unwrap(),
                    )
                })
                .collect();
            assert!(user_turns.contains(&("global-a".to_string(), 1)));
            assert!(user_turns.contains(&("global-b".to_string(), 2)));
            for event in all.iter().filter(|event| event["type"] == "user") {
                let rid = event["text"].as_str().unwrap();
                assert_eq!(event["request_id"], rid, "{event}");
                assert_eq!(event["source"], "voice", "{event}");
                assert_eq!(event["mode"], "follow_up", "{event}");
                assert_eq!(event["audience"]["persona"], rid, "{event}");
            }

            let (status, empty_body) = get_json(
                port,
                &format!("/v1/events?after_seq={cursor}&limit=2"),
            )
            .await;
            assert_eq!(status, 200, "{empty_body}");
            let empty: Value = serde_json::from_str(&empty_body).unwrap();
            assert_eq!(empty["events"].as_array().unwrap().len(), 0);
            assert_eq!(empty["next_after_seq"], cursor);
            assert_eq!(empty["has_more"], false);

            let (mut status, mut turn_page_body) =
                get_json(port, "/v1/events?turn=2&limit=2").await;
            assert_eq!(status, 200, "{turn_page_body}");
            let mut turn_page: Value = serde_json::from_str(&turn_page_body).unwrap();
            let mut turn_events = turn_page["events"].as_array().unwrap().clone();
            assert_eq!(turn_events.len(), 2, "limit 应只计算匹配 turn 的事件");
            assert!(turn_events.iter().all(|event| event["turn"] == 2));
            assert_eq!(turn_page["has_more"], true);
            let mut turn_cursor = turn_page["next_after_seq"].as_u64().unwrap();
            for _ in 0..10 {
                if !turn_page["has_more"].as_bool().unwrap() {
                    break;
                }
                (status, turn_page_body) = get_json(
                    port,
                    &format!("/v1/events?turn=2&after_seq={turn_cursor}&limit=2"),
                )
                .await;
                assert_eq!(status, 200, "{turn_page_body}");
                turn_page = serde_json::from_str(&turn_page_body).unwrap();
                let items = turn_page["events"].as_array().unwrap();
                assert!(!items.is_empty(), "has_more 后不应返回空匹配页");
                assert!(items.iter().all(|event| event["turn"] == 2));
                turn_events.extend(items.iter().cloned());
                turn_cursor = turn_page["next_after_seq"].as_u64().unwrap();
            }
            assert_eq!(turn_page["has_more"], false);
            assert!(turn_events.len() > 2);
            assert!(turn_events.iter().any(|event| {
                event["type"] == "user" && event["text"] == "global-b"
            }));
            assert!(!turn_events.iter().any(|event| {
                event["type"] == "user" && event["text"] == "global-a"
            }));
            let (status, missing_turn_body) = get_json(port, "/v1/events?turn=999").await;
            assert_eq!(status, 200, "{missing_turn_body}");
            let missing_turn: Value = serde_json::from_str(&missing_turn_body).unwrap();
            assert_eq!(missing_turn["turn"], 999);
            assert!(missing_turn["events"].as_array().unwrap().is_empty());
            assert_eq!(missing_turn["has_more"], false);

            for target in [
                "/v1/events?after_seq=-1",
                "/v1/events?after_seq",
                "/v1/events?after_seq=1&after_seq=2",
                "/v1/events?limit=0",
                "/v1/events?limit=1001",
                "/v1/events?limit=1&limit=2",
                "/v1/events?turn=-1",
                "/v1/events?turn",
                "/v1/events?turn=1&turn=2",
            ] {
                let (status, body) = get_json(port, target).await;
                assert_eq!(status, 400, "{target} 应返回 400：{body}");
            }

            let head = raw_http_request(
                port,
                "HEAD /v1/events?limit=2 HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
            )
            .await;
            let (head_headers, head_body) = head.split_once("\r\n\r\n").unwrap();
            assert!(head_headers.starts_with("HTTP/1.1 200 OK"));
            assert!(head_body.is_empty());
            let content_length = head_headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().unwrap())
                })
                .unwrap();
            assert_eq!(content_length, first_body.len());

            let post = raw_http_request(
                port,
                "POST /v1/events HTTP/1.1\r\nhost: local\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            )
            .await;
            assert!(post.starts_with("HTTP/1.1 405 "));
            assert!(
                post.lines()
                    .any(|line| line.eq_ignore_ascii_case("allow: GET, HEAD"))
            );

            handle.shutdown();
            tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .expect("宿主应及时停止")
                .expect("serve 任务不应 panic")
                .expect("serve 不应返回 listener 错误");
            let agent = Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            }))
            .journal(&journal, "test-global-events")
            .unwrap();
            let restored_port = spawn_agent(agent).await;
            let (status, restored_body) = get_json(
                restored_port,
                "/v1/events?limit=1000",
            )
            .await;
            assert_eq!(status, 200, "{restored_body}");
            let restored: Value = serde_json::from_str(&restored_body).unwrap();
            for event in restored["events"].as_array().unwrap() {
                let seq = event["seq"].as_u64().unwrap();
                let expected = live_timestamps
                    .iter()
                    .find_map(|(live_seq, ts)| (*live_seq == seq).then_some(*ts))
                    .unwrap_or_else(|| panic!("重启后出现首次运行未见过的事件 {seq}"));
                assert_eq!(event["ts_ms"], expected, "seq={seq} 的时间不得在重开后变化");
            }
            let restored_users: Vec<&Value> = restored["events"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|event| event["type"] == "user")
                .collect();
            assert_eq!(restored_users.len(), 2, "{restored_body}");
            for event in restored_users {
                let rid = event["text"].as_str().unwrap();
                assert_eq!(event["request_id"], rid);
                assert_eq!(event["source"], "voice");
                assert_eq!(event["audience"]["persona"], rid);
                assert!(event["turn"].as_u64().is_some());
            }
            assert_eq!(calls.get(), 2, "已完成 turn 不应在重开后重跑");
            let _ = std::fs::remove_dir_all(dir);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn global_sse_replays_after_last_event_id_streams_live_and_closes_on_shutdown() {
    LocalSet::new()
        .run_until(async {
            let calls = Rc::new(Cell::new(0));
            let host = Host::new(Agent::new(Box::new(CountModel {
                calls: calls.clone(),
            })))
            .unwrap();
            let handle = host.handle();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::task::spawn_local(host.serve(listener));

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"global-sse-a","request_id":"global-sse-a","source":"voice","audience":{"persona":"global-sse-a"}}"#,
            )
            .await;
            assert_eq!(status, 202, "{body}");
            wait_status(port, "global-sse-a", "answered").await;
            let (status, history) = get_json(port, "/v1/events?limit=1000").await;
            assert_eq!(status, 200, "{history}");
            let history: Value = serde_json::from_str(&history).unwrap();
            let user_seq = history["events"]
                .as_array()
                .unwrap()
                .iter()
                .find(|event| event["type"] == "user" && event["text"] == "global-sse-a")
                .unwrap()["seq"]
                .as_u64()
                .unwrap();

            let mut sock = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            let request = format!(
                "GET /v1/events/stream?limit=1000 HTTP/1.1\r\n\
                 host: local\r\nconnection: close\r\nLast-Event-ID: {user_seq}\r\n\r\n"
            );
            sock.write_all(request.as_bytes()).await.unwrap();
            let mut raw = Vec::new();
            read_sse_until(&mut sock, &mut raw, b"\"type\":\"turn_ended\"").await;
            let initial = String::from_utf8_lossy(&raw);
            assert!(initial.starts_with("HTTP/1.1 200 OK"), "{initial}");
            let initial_body = initial.split_once("\r\n\r\n").unwrap().1;
            let replayed = sse_json_events(initial_body);
            assert!(!replayed.is_empty(), "{initial}");
            assert!(
                replayed
                    .iter()
                    .filter(|(name, _)| name == "ledger")
                    .all(|(_, data)| data["seq"].as_u64().unwrap() > user_seq),
                "Last-Event-ID 必须排他：{initial}"
            );

            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"global-sse-b","request_id":"global-sse-b","source":"voice","audience":{"persona":"global-sse-b"}}"#,
            )
            .await;
            assert_eq!(status, 202, "{body}");
            read_sse_until(&mut sock, &mut raw, b"\"text\":\"global-sse-b\"").await;
            let all_text = String::from_utf8_lossy(&raw);
            let events = sse_json_events(all_text.split_once("\r\n\r\n").unwrap().1);
            let live_user = events.iter().find_map(|(name, data)| {
                (name == "ledger" && data["type"] == "user" && data["text"] == "global-sse-b")
                    .then_some(data)
            });
            let live_user = live_user.unwrap_or_else(|| panic!("缺少实时 User：{all_text}"));
            assert_eq!(live_user["request_id"], "global-sse-b");
            assert_eq!(live_user["source"], "voice");
            assert_eq!(live_user["audience"]["persona"], "global-sse-b");
            assert_eq!(live_user["turn"], 2);

            let (status, bad) = get_json(port, "/v1/events/stream?after_seq=nope").await;
            assert_eq!(status, 400, "{bad}");
            let head = raw_http_request(
                port,
                "HEAD /v1/events/stream HTTP/1.1\r\nhost: local\r\nconnection: close\r\n\r\n",
            )
            .await;
            let (headers, body) = head.split_once("\r\n\r\n").unwrap();
            assert!(headers.starts_with("HTTP/1.1 200 OK"), "{headers}");
            assert!(headers.contains("content-type: text/event-stream"));
            assert!(body.is_empty());
            let post = raw_http_request(
                port,
                "POST /v1/events/stream HTTP/1.1\r\nhost: local\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            )
            .await;
            assert!(post.starts_with("HTTP/1.1 405 "));
            assert!(
                post.lines()
                    .any(|line| line.eq_ignore_ascii_case("allow: GET, HEAD"))
            );

            let mut filtered = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
            filtered
                .write_all(
                    b"GET /v1/events/stream?turn=2&after_seq=0&limit=2 HTTP/1.1\r\n\
                      host: local\r\nconnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            let mut filtered_raw = Vec::new();
            read_sse_until(
                &mut filtered,
                &mut filtered_raw,
                b"\"text\":\"global-sse-b\"",
            )
            .await;
            let filtered_text = String::from_utf8_lossy(&filtered_raw);
            let filtered_events =
                sse_json_events(filtered_text.split_once("\r\n\r\n").unwrap().1);
            assert!(!filtered_events.is_empty(), "{filtered_text}");
            assert!(
                filtered_events
                    .iter()
                    .filter(|(name, _)| name == "ledger")
                    .all(|(_, data)| data["turn"] == 2),
                "SSE turn 过滤不能混入第一轮：{filtered_text}"
            );
            drop(filtered);

            handle.shutdown();
            tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut raw))
                .await
                .expect("驱动完成收尾后全局 SSE 应关闭")
                .expect("读取全局 SSE EOF 失败");
            tokio::time::timeout(Duration::from_secs(5), server)
                .await
                .expect("宿主应及时停止")
                .expect("serve 任务不应 panic")
                .expect("serve 不应返回 listener 错误");
        })
        .await;
}
