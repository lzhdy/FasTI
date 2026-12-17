//! 最小 HTTP 宿主的离线可运行装配（005-H1）。
//!
//! 用固定脚本模型启动 `POST /v1/turns` 服务，**不需要真实模型 key**，仅用于本地
//! 走查宿主驱动与 HTTP 接线；不是生产模型网关（对应问题 006 未做）。
//!
//! 运行：
//!   cargo run --example host_http -- 127.0.0.1:8080
//! 提交：
//!   curl -X POST http://127.0.0.1:8080/v1/turns \
//!     -H 'content-type: application/json' \
//!     -d '{"text":"你好","request_id":"demo-1"}'
//!
//! 本示例不持久化账本（内存）；已支持 `GET /v1/submissions/:request_id` 状态与
//! `result` 纯文本、`POST /v1/withdraw`、`POST /v1/cancel`，但无流式输出 / 鉴权。
//! 需要 OpenAI 兼容真实模型与可选 JSONL 账本时用 `cargo run --bin fasti-host`。

use futures_util::stream::{self, StreamExt};
use tokio::net::TcpListener;
use tokio::task::LocalSet;

use fasthi_loop::host::Host;
use fasthi_loop::*;

struct EchoModel;

impl Model for EchoModel {
    fn stream<'a>(
        &'a self,
        _request: &'a ModelRequest,
        _cancel: &'a CancelToken,
    ) -> Result<ModelStream<'a>, ModelError> {
        let text = "（离线脚本宿主）已收到，当前未接真实模型。";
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
        Ok(stream::iter(events).boxed_local())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8080".to_string());

    let listener = TcpListener::bind(&addr)
        .await
        .unwrap_or_else(|e| panic!("无法监听 {addr}：{e}"));
    eprintln!("FasTI 离线脚本宿主监听于 http://{addr}（提交 / 状态 / 撤回 / 取消，无模型 key）");

    let local = LocalSet::new();
    local
        .run_until(async move {
            let agent = Agent::new(Box::new(EchoModel));
            let host = Host::new(agent).expect("空账本启动投影应合法");
            if let Err(e) = host.serve(listener).await {
                eprintln!("accept 循环结束：{e}");
            }
        })
        .await;
}
