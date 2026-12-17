//! 005-H1 第一刀：最小 HTTP 宿主端到端测试（离线脚本模型，无真实 key / 外网）。
//!
//! 绑定临时端口，用原始 TCP 发 HTTP/1.1 请求，验证：
//! - POST /v1/turns 返回 202 与 request_id，并真正唤醒单写者驱动调用模型；
//! - 相同 request_id 重试不重复调用模型（内核幂等）；
//! - 非法 source 在入队前被拒为 400，不触发模型。

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use futures_util::stream::{self, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::LocalSet;

use fasthi_loop::host::Host;
use fasthi_loop::*;

/// 每次被调用都回一段固定文本，并累计模型请求次数（?Send 单线程，用 Rc<Cell>）。
#[derive(Clone)]
struct CountModel {
    calls: Rc<Cell<usize>>,
}

impl Model for CountModel {
    fn stream<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        self.calls.set(self.calls.get() + 1);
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

async fn spawn_host() -> (u16, Rc<Cell<usize>>) {
    let calls = Rc::new(Cell::new(0));
    let agent = Agent::new(Box::new(CountModel {
        calls: calls.clone(),
    }));
    let host = Host::new(agent);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::task::spawn_local(host.serve(listener));
    (port, calls)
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

async fn wait_calls(calls: &Rc<Cell<usize>>, expected: usize) {
    for _ in 0..100 {
        if calls.get() >= expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("模型调用未达到 {expected} 次，实际 {}", calls.get());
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

            // 相同 request_id 重试：幂等去重，不再次调用模型。
            let (status, _) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"你好（重试）","request_id":"r1"}"#,
            )
            .await;
            assert_eq!(status, 202);

            // 用一个新 request_id 作为驱动同步点：它被处理时，更早的重复 r1 必已 flush 去重。
            let (status, body) = post_json(
                port,
                "/v1/turns",
                r#"{"text":"第二条","request_id":"r2"}"#,
            )
            .await;
            assert_eq!(status, 202, "body={body}");
            wait_calls(&calls, 2).await;

            assert_eq!(calls.get(), 2, "重复 request_id 不得触发额外模型调用");
        })
        .await;
}

#[tokio::test]
async fn invalid_source_is_rejected_before_enqueue() {
    LocalSet::new()
        .run_until(async {
            let (port, calls) = spawn_host().await;

            let (status, body) =
                post_json(port, "/v1/turns", r#"{"text":"x","source":"not-a-source"}"#).await;
            assert_eq!(status, 400, "body={body}");
            assert!(body.contains("source"), "错误应指出 source 字段：{body}");

            // 400 发生在入队前，驱动不会被唤醒执行模型；稍等以排除异步误调用。
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(calls.get(), 0);
        })
        .await;
}
