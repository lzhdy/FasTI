//! 最小常驻 HTTP 宿主（问题 005-H1 第一刀）。
//!
//! 外层装配，不属于 agent-loop 内核：把跨线程 [`SteerHandle`] 与一个“唤醒后排空”的
//! 单写者驱动循环接成 HTTP 入口，供未来的桌宠 / 圆桌 / 工作三屏与定时器共用。
//! 对齐 pi durable scheduler 的幂等 kick + draining 思路（新输入提交后唤醒，调度核
//! 不并发排空），但本模块**不是**持久调度器：没有绝对到期、跨重启命令或退避状态。
//!
//! 所有权模型（见 `docs/问题清单.md` 卡 005-H1）：
//! - [`Model`] 是 `?Send` 本地流，[`Agent`] 不能进多线程 runtime；[`Host::serve`] 必须
//!   跑在 current-thread runtime 的 `LocalSet` 里，驱动任务独占 `&mut Agent`。
//! - HTTP 连接任务只持有可 Clone 的 [`HostHandle`]，经既有易失 [`SteerHandle`] 投递
//!   [`Turn`] 并 [`tokio::sync::Notify`] 唤醒，不直接碰 `Agent` / 账本。
//!
//! 诚实边界（本刀**未做**）：
//! - 只有 `POST /v1/turns` 写入口；没有 GET 状态 / 结果重放、撤回 / 停止 / steer 专用
//!   路由、SSE 流、鉴权、TLS、多租户与房间 / actor 分流。
//! - 响应 `202 accepted` 只表示输入进入**进程内易失意图通道并已唤醒驱动**，不代表已
//!   落账；驱动安全点才 `Submitted`，落账前崩溃等同该请求从未提交（与 [`SteerHandle`]
//!   既有边界一致）。已落账提交的幂等由内核 `request_id` 保证。
//! - 每个连接只处理一个 HTTP/1.1 请求后关闭（无 keep-alive 流水线）；请求体上限 1 MiB。
//! - 未提供可执行 `bin/`；离线脚本模型的可运行装配见 `examples/host_http.rs`。

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

use crate::agent::{Agent, SteerHandle, Turn};
use crate::store::{Audience, InputSource, QueueMode};

/// 单次请求体上限（字节），同时用于请求头与 `Content-Length` 校验。
const MAX_BODY: usize = 1024 * 1024;

/// 可跨连接任务 Clone 的提交句柄：投递输入并唤醒单写者驱动。
#[derive(Clone)]
pub struct HostHandle {
    bus: SteerHandle,
    wake: Arc<Notify>,
    seq: Arc<AtomicU64>,
}

impl HostHandle {
    /// 提交一条输入并唤醒驱动，返回其幂等 `request_id`。
    ///
    /// 调用方已在 [`Turn::request_id`] 设置键时原样使用；否则生成进程内 id
    /// （`http-<启动后毫秒时间戳>-<计数>`，非加密唯一、不保证时钟回拨下全局不撞；
    /// 内核幂等表本身也只在当前进程 / 已重放账本范围内去重）。
    ///
    /// 输入先进入易失通道，见模块文档“诚实边界”。
    pub fn submit(&self, mut turn: Turn) -> String {
        let request_id = match turn.request_id.take() {
            Some(id) => id,
            None => self.generated_id(),
        };
        turn.request_id = Some(request_id.clone());
        // FollowUp 与 Steer 都经同一跨线程 Turn 通道：flush 时按 Turn.mode 落账，
        // 空闲时 FollowUp 也会在本次 drain 作为新 turn 认领（不另造提交通道 / RPC 枚举）。
        self.bus.send(turn);
        self.wake.notify_one();
        request_id
    }

    /// 显式唤醒一次驱动（撤回 / 取消后或未来外部事件需要补一次排空时使用）。
    pub fn kick(&self) {
        self.wake.notify_one();
    }

    fn generated_id(&self) -> String {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let n = self.seq.fetch_add(1, Ordering::Relaxed);
        format!("http-{millis}-{n}")
    }
}

/// 独占 Agent 的常驻宿主；在 `LocalSet` 内 [`Host::serve`] 运行。
pub struct Host {
    agent: Agent,
    wake: Arc<Notify>,
    handle: HostHandle,
}

impl Host {
    /// 用一个已装配模型 / 工具 / 账本的 [`Agent`] 构造宿主。
    pub fn new(agent: Agent) -> Self {
        let wake = Arc::new(Notify::new());
        let handle = HostHandle {
            bus: agent.steer_handle(),
            wake: wake.clone(),
            seq: Arc::new(AtomicU64::new(0)),
        };
        Self {
            agent,
            wake,
            handle,
        }
    }

    /// 取得可 Clone 给连接 / 定时任务的提交句柄。
    pub fn handle(&self) -> HostHandle {
        self.handle.clone()
    }

    /// 接受 HTTP 连接并运行单写者驱动，直到 listener accept 出错。
    ///
    /// 必须在 current-thread runtime 的 `tokio::task::LocalSet` 中调用：内部
    /// `spawn_local` 要求 `Agent` 的 `?Send` 模型留在同一工作线程。
    pub async fn serve(self, listener: TcpListener) -> std::io::Result<()> {
        let Host {
            mut agent,
            wake,
            handle,
        } = self;

        // 初始许可：重开 / 装配前账本里可能已有持久 Queued，启动即排空一次。
        wake.notify_one();
        let driver_wake = wake.clone();
        tokio::task::spawn_local(async move {
            loop {
                driver_wake.notified().await;
                // 一次排空到无 turn / step。若因取消 / 失败提前结束，不在这里忙等
                // 自动重跑：未开步提交已退回 Queued，等下一次 submit/kick 或未来
                // 005 持久调度的退避 / 到期唤醒（对齐“停止不自动重放同一条消息”）。
                let _outcome = agent.run_pending().await;
            }
        });

        loop {
            let (stream, _peer) = listener.accept().await?;
            let handle = handle.clone();
            tokio::task::spawn_local(async move {
                // 单连接错误（对端提前断开、超长等）只影响该连接；响应已尽量写出。
                let _ = handle_connection(stream, handle).await;
            });
        }
    }
}

/// `POST /v1/turns` 请求体；HTTP 线格式独立于持久化枚举，避免改账本 JSON 命名。
#[derive(Debug, Deserialize)]
struct SubmitBody {
    text: String,
    /// `user_text` / `voice` / `scheduled` / `proactive` / `system`。
    #[serde(default)]
    source: Option<String>,
    /// `"default"` / `"all"` 或 `{"persona":"<id>"}`。
    #[serde(default)]
    audience: Option<AudienceWire>,
    #[serde(default)]
    request_id: Option<String>,
    /// `follow_up`（默认）/ `steer`。
    #[serde(default)]
    mode: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum AudienceWire {
    Flag(String),
    Persona { persona: String },
}

fn map_source(value: &str) -> Result<InputSource, String> {
    Ok(match value {
        "user_text" => InputSource::UserText,
        "voice" => InputSource::Voice,
        "scheduled" => InputSource::Scheduled,
        "proactive" => InputSource::Proactive,
        "system" => InputSource::System,
        other => return Err(format!("未知 source：{other}")),
    })
}

fn map_mode(value: &str) -> Result<QueueMode, String> {
    Ok(match value {
        "follow_up" => QueueMode::FollowUp,
        "steer" => QueueMode::Steer,
        other => return Err(format!("未知 mode：{other}")),
    })
}

fn map_audience(value: AudienceWire) -> Result<Audience, String> {
    Ok(match value {
        AudienceWire::Flag(flag) => match flag.as_str() {
            "default" => Audience::Default,
            "all" => Audience::All,
            other => return Err(format!("未知 audience：{other}")),
        },
        AudienceWire::Persona { persona } => {
            if persona.trim().is_empty() {
                return Err("audience.persona 不能为空".to_string());
            }
            Audience::Persona(persona)
        }
    })
}

async fn handle_connection(mut sock: TcpStream, handle: HostHandle) -> std::io::Result<()> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];

    // 读到请求头结束。
    let body_start = loop {
        if let Some(pos) = find_body_start(&buf) {
            break pos;
        }
        if buf.len() > MAX_BODY {
            return respond_json(
                &mut sock,
                413,
                "Payload Too Large",
                &error_json("请求头过大"),
            )
            .await;
        }
        let n = sock.read(&mut chunk).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
    };

    let header_text = String::from_utf8_lossy(&buf[..body_start.saturating_sub(4)]).to_string();
    let mut lines = header_text.lines();
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_path = parts.next().unwrap_or("");
    let path = raw_path.split('?').next().unwrap_or("");

    let mut content_length = 0usize;
    for line in lines {
        if let Some((key, value)) = line.split_once(':') {
            if key.eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().unwrap_or(0);
            }
        }
    }
    if content_length > MAX_BODY {
        return respond_json(
            &mut sock,
            413,
            "Payload Too Large",
            &error_json("请求体超过 1 MiB"),
        )
        .await;
    }

    let total = body_start + content_length;
    while buf.len() < total {
        let n = sock.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }

    if path != "/v1/turns" {
        return respond_json(&mut sock, 404, "Not Found", &error_json("未知路径")).await;
    }
    if method != "POST" {
        return respond_json(
            &mut sock,
            405,
            "Method Not Allowed",
            &error_json("该路径仅支持 POST"),
        )
        .await;
    }

    let body = &buf[body_start..];
    let parsed: SubmitBody = match serde_json::from_slice(body) {
        Ok(parsed) => parsed,
        Err(e) => {
            return respond_json(
                &mut sock,
                400,
                "Bad Request",
                &error_json(&format!("JSON 解析失败：{e}")),
            )
            .await;
        }
    };

    if parsed.text.trim().is_empty() {
        return respond_json(&mut sock, 400, "Bad Request", &error_json("text 不能为空")).await;
    }

    let mut turn = Turn::new(parsed.text);
    if let Some(source) = parsed.source {
        match map_source(&source) {
            Ok(source) => turn = turn.source(source),
            Err(msg) => {
                return respond_json(&mut sock, 400, "Bad Request", &error_json(&msg)).await
            }
        }
    }
    if let Some(audience) = parsed.audience {
        match map_audience(audience) {
            Ok(audience) => turn = turn.audience(audience),
            Err(msg) => {
                return respond_json(&mut sock, 400, "Bad Request", &error_json(&msg)).await
            }
        }
    }
    if let Some(mode) = parsed.mode {
        match map_mode(&mode) {
            Ok(QueueMode::Steer) => turn = turn.steer(),
            Ok(QueueMode::FollowUp) => {}
            Err(msg) => {
                return respond_json(&mut sock, 400, "Bad Request", &error_json(&msg)).await
            }
        }
    }
    if let Some(request_id) = parsed.request_id {
        if !request_id.trim().is_empty() {
            turn = turn.request_id(request_id);
        }
    }

    let request_id = handle.submit(turn);
    let payload = serde_json::json!({ "request_id": request_id, "status": "accepted" }).to_string();
    respond_json(&mut sock, 202, "Accepted", &payload).await
}

fn find_body_start(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4)
}

fn error_json(message: &str) -> String {
    serde_json::json!({ "error": message }).to_string()
}

async fn respond_json(
    sock: &mut TcpStream,
    status: u16,
    reason: &str,
    body: &str,
) -> std::io::Result<()> {
    let bytes = body.as_bytes();
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\n\
         content-type: application/json; charset=utf-8\r\n\
         content-length: {len}\r\n\
         connection: close\r\n\r\n",
        len = bytes.len()
    );
    sock.write_all(head.as_bytes()).await?;
    sock.write_all(bytes).await?;
    sock.flush().await?;
    let _ = sock.shutdown().await;
    Ok(())
}
