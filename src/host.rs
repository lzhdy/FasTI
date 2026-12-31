//! 最小常驻 HTTP 宿主（问题 005-H1 第一刀）。
//!
//! 外层装配，不属于 agent-loop 内核：把跨线程 [`SteerHandle`] 与一个“唤醒后排空”的
//! 单写者驱动循环接成 HTTP 入口，供未来的桌宠 / 圆桌 / 工作三屏与定时器共用。
//! 对齐 pi durable scheduler 的幂等 kick + draining 思路（新输入提交后唤醒，调度核
//! 不并发排空）；任务记录、CAS、Sleep/Wait 与恢复由可选的持久 task runtime 负责。
//!
//! 所有权模型（见 `docs/问题清单.md` 卡 005-H1）：
//! - [`Model`](crate::contracts::Model) 返回本地流，[`Agent`] 不能进多线程 runtime；[`Host::serve`] 必须
//!   跑在 current-thread runtime 的 `LocalSet` 里，驱动任务独占 `&mut Agent`。
//! - HTTP 连接任务只持有可 Clone 的 [`HostHandle`]，经既有易失 [`SteerHandle`] 投递
//!   [`Turn`] 并 [`tokio::sync::Notify`] 唤醒，不直接碰 `Agent` / 账本。
//!
//! 读状态（GET）：连接任务不能跨模型 await 访问被驱动独占的 `Agent`，因此宿主维护一张
//! 短锁状态表——`POST` 接收时先记 `accepted`（易失、尚未落账），收件箱事件落账后由
//! `HostStatusSink` 立即刷新 queued / claimed / running / unanswered，并在当前 turn
//! 的账本事实落账后增量追加 events；每个 turn 结束后再按完整历史发布最终
//! answered/done 与 result，驱动收尾只对账本轮脏提交，已闭轮且未变化的快照不重复重建。
//! GET 仍是轮询只读快照；单 rid SSE 另推送 ledger/status/done、模型文本 / 思考 /
//! 工具调用流与工具执行进度。
//!
//! 路由：`GET|HEAD /v1/ready`（仅供就绪探针查看存储写能力）、
//! `GET|HEAD /v1/events`（跨 turn 可见账本事件的有界内存分页，支持 `after_seq` / `limit`）、
//! `POST /v1/turns`（提交 / steer）、`GET|HEAD /v1/submissions`（已落账提交的有界状态索引，
//! 支持 `after_id` / `limit` 与可选 `turn`）、`GET|HEAD /v1/submissions/:request_id`（状态快照）、
//! `GET|HEAD /v1/submissions/:request_id/events`（所属 turn 的用户 / 助手 / 步骤 / 工具链路
//! 历史重放，支持 `after_seq` / `limit` 递增分页）、
//! `GET|HEAD /v1/submissions/:request_id/stream`（单 rid SSE，`after_seq` 或重连请求的
//! `Last-Event-ID` 作为排他账本游标）、`GET|HEAD /v1/tasks`（可选 task runtime 的
//! 最近已发布记录列表，支持 kind / status / after_id / limit）、
//! `POST /v1/tasks`（仅接受显式 id、`fasthi.agent-drain` 与可选 owner；202 新建、
//! 200 同 id 同 kind 且 owner 兼容的幂等回放、409 同 id 异 kind / 显式异 owner 或 owner 已不可承接新后代，提交后唤醒）、
//! `GET|HEAD /v1/tasks/:task_id`（可选 task runtime 的
//! 最近已发布记录快照；未启用时 503）、`POST /v1/tasks/:task_id/abort`（投递易失 abort
//! 意图并等待持久 mark 回执；200 不等于任务已 Terminal）、`POST /v1/withdraw`（撤回排队）、
//! `POST /v1/cancel`（中止当前运行；task 模式映射到当前 Running agent-drain 的持久 abort）。
//!
//! 诚实边界（**未做**）：
//! - 结果字段只含所属轮次的最终纯文本；events 端点重放该轮已落账的用户 / 助手 /
//!   步骤 / 工具事实，但不含思考块、多模态与模型逐字增量；运行中只刷新已落账事实，
//!   尚未发生的助手文本 / 工具结果不会预造。无 WebSocket、TLS、鉴权、多租户与房间 /
//!   actor 分流；cancel / withdraw 均为进程内易失意图，不跨重启。
//! - 新输入的响应 `202 accepted` 只表示输入进入**进程内易失意图通道并已唤醒驱动**，不代表已
//!   落账；驱动安全点才 `Submitted`，落账前崩溃等同该请求从未提交（与 [`SteerHandle`]
//!   既有边界一致）。已知 request_id 不再入队，`200 OK` 直接返回当前提交快照（成功终态含
//!   result）；重启恢复的是已落账状态，毒化 / 停止期也只回放最后已发布快照。
//! - Ledger 捕获写入失败后立即点亮共享故障位，新提交 / steer 与撤回返回 503；已发布状态 / events / SSE
//!   读模型和 cancel 仍可用。底层错误发生到置位之间仍有极短窗口，检查前进入通道的请求仍可能
//!   得到 202。`GET|HEAD /v1/ready` 把该被动故障位暴露为就绪 / 未就绪，200 不是主动磁盘
//!   写测试；没有独立 liveness、指标、自动重开或宿主自动退出。首次毒化会向 stderr
//!   输出一条仅含错误类别的告警，日志自身写失败被忽略。
//! - [`HostHandle::shutdown`] 停止 accept、协作取消当前 turn，并尽力在退出前持久化
//!   易失提交 / 撤回；驱动与连接排空各有固定的 10 秒上限，超时仍可能丢失未确认响应，
//!   未闭合轮次由下次重开恢复。`fasti-host` 将 Unix SIGTERM / SIGINT 与非 Unix Ctrl-C
//!   接到该句柄；停止期间 `/v1/ready` 返回 503 `shutting_down`，新 turn 提交返回 503，
//!   状态 / 事件读取和撤回仍可使用。
//! - 每个连接只处理一个 HTTP/1.1 请求后关闭（无 keep-alive 流水线）；请求体上限 1 MiB，
//!   同时活动连接上限 64（含 SSE），超限直接关闭且暂不提供配置项。请求只支持
//!   Content-Length 帧：非法 / 冲突长度返回 400，Transfer-Encoding 返回 501，
//!   JSON 只解析长度头划定的精确区间；HTTP/1.1 的 `Expect: 100-continue` 在等待
//!   请求体前发送 100，未知 Expect 返回 417，HTTP/1.0 忽略该头。HTTP/1.1 必须恰好
//!   一个 Host，HTTP/1.0 可省略但不得重复；Host 值按 URI authority 语法校验。请求行 / 版本、字段名和字段值
//!   控制字节按 HTTP 语法严格校验；origin-form 与 http/https absolute-form 的
//!   path/query 会校验并归一化到既有路由，CONNECT 与 `OPTIONS *` 显式返回 501。
//!   GET 资源同时支持 HEAD：JSON 保留对应 GET 的 content-length 但不写内容，SSE 只写响应头；
//!   POST-only 路由的 HEAD 仍在产生副作用前返回 405 且不带内容。
//!   SSE 帧与普通 JSON 响应的写出 / flush 均有 15 秒超时，超时只断开该慢客户端；
//!   请求头与请求体共享开始读取后 15 秒总时限，超时返回 408。
//! - 可执行装配见 `src/bin/fasti-host.rs`（OpenAI 兼容静态 key，可选 JSONL 账本）；
//!   无 key 的固定脚本模型示例见 `examples/host_http.rs`。

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, watch, Notify, Semaphore};
use tokio::time::{timeout, timeout_at, MissedTickBehavior};

use crate::agent::{Agent, RunStateHandle, SteerHandle, Turn, WithdrawHandle};
use crate::agent_task::input_metadata::{
    audience_json, parse_audience_flag, parse_source, persona, source_name,
};
use crate::agent_task::{
    parse_agent_drain_input, AgentLifecycle, AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION,
};
use crate::contracts::RunOrigin;
use crate::inbox_flow::{FlowError, FlowStatus, FlowSubmission, InboxFlow};
use crate::ledger::{Event, Record, TurnHistory};
use crate::ports::{CancelToken, LoopEvent, LoopSink};
use crate::scheduler::{TaskStatus, WaitMode};
#[cfg(feature = "sqlite")]
use crate::sqlite_store::SqliteStore as DefaultHostStore;
#[cfg(not(feature = "sqlite"))]
use crate::store::MemoryStore as DefaultHostStore;
use crate::store::{Audience, QueueMode, SettleOutcome};
use crate::task_runtime::{
    CreateTaskOutcome, CreateTaskRequest, OwnerRejection, SharedTaskRuntime, TaskAbortHandle,
    TaskCreateHandle, TaskQueryHandle, TaskReadHandle,
};
use crate::task_store::{StoreError, TaskStore};
use crate::types::{CancelSource, ImagePart, RunRecovery};

/// request_id → 已序列化的 GET 响应 JSON；连接任务与驱动任务间的短锁共享表。
type StateTable = Arc<Mutex<HashMap<String, String>>>;
/// request_id → 所属 turn 的结构化事件读模型；同一 turn 的提交共享事件日志。
type ReplayTable = Arc<Mutex<HashMap<String, ReplaySnapshot>>>;
/// User 账本序号 → 已关联提交；全局时间线据此标注输入身份，不把共享助手事件硬归给单 rid。
type EntryTable = Arc<Mutex<HashMap<u64, FlowSubmission>>>;
/// 本次驱动后仍需对账的提交 id；启动首屏不使用该集合。
type DirtyTable = Arc<Mutex<HashSet<u64>>>;
type SharedEvents = Arc<Mutex<Vec<serde_json::Value>>>;

#[derive(Clone, Copy)]
enum ModelDeltaKind {
    Text,
    Thinking,
}

impl ModelDeltaKind {
    fn event_name(self) -> &'static str {
        match self {
            Self::Text => "model_delta",
            Self::Thinking => "thinking_delta",
        }
    }
}

#[derive(Clone)]
struct LiveModelDelta {
    turn: u64,
    step: u64,
    index: u32,
    delta: String,
    kind: ModelDeltaKind,
}

#[derive(Clone)]
struct LiveToolProgress {
    turn: u64,
    step: u64,
    call_id: String,
    name: String,
    text: String,
}

#[derive(Clone)]
enum LiveToolCallKind {
    Start {
        call_id: Option<String>,
        name: Option<String>,
    },
    ArgumentsDelta {
        arguments_delta: String,
    },
    End {
        call_id: String,
        name: String,
        arguments: String,
    },
}

#[derive(Clone)]
struct LiveToolCall {
    turn: u64,
    step: u64,
    index: u32,
    kind: LiveToolCallKind,
}

/// 一个提交的 events 快照。元数据按 request_id 保存，事件 Vec 由同一 turn 的
/// 主输入与 steer 共享，避免每个 rid 各复制一份用户 / 助手 / 工具事实。
struct ReplaySnapshot {
    sub: FlowSubmission,
    turn: u64,
    events: SharedEvents,
    /// 所属轮是否已有 TurnEnded。只有完整闭轮历史才能在后续收尾中安全跳过重建；
    /// 崩溃恢复可能向未闭轮追加 ToolResult / TurnEnded，不能只凭提交状态跳过。
    complete: bool,
}

impl ReplaySnapshot {
    fn events_from_history(history: &TurnHistory) -> SharedEvents {
        let events = history
            .records
            .iter()
            .filter_map(|record| replay_event(record.seq, record.ts_ms, &record.event))
            .collect();
        Arc::new(Mutex::new(events))
    }

    fn from_live(sub: &FlowSubmission, turn: u64, events: SharedEvents) -> Self {
        Self {
            sub: sub.clone(),
            turn,
            events,
            complete: false,
        }
    }

    fn page_json(&self, query: EventsQuery) -> String {
        // 可见事件保留账本序号且严格递增；partition_point 跳过游标前缀，
        // 不再为每次 GET 解析并过滤整轮 JSON。
        let (visible, next_after_seq, has_more) = {
            let events = self.events.lock().expect("宿主事件锁中毒");
            select_event_page(&events, query)
        };
        replay_page_json(
            &self.sub.request_id,
            Some(self.turn),
            Some(&self.sub),
            visible,
            query,
            next_after_seq,
            has_more,
        )
    }
}

/// 账本事件驱动的即时发布口。活动提交与当前 turn 记录只存在于宿主内存，
/// 用于在 TurnEnded 前刷新已落账的用户 / 助手 / 工具事实。
struct HostStatusSink {
    state: StateTable,
    replays: ReplayTable,
    /// 跨 turn 的可见账本事件，供 `/v1/events` 按全局 seq 轮询。
    global_events: SharedEvents,
    entries: EntryTable,
    dirty: DirtyTable,
    /// 账本 / 读模型变化的合并通知；SSE 连接收到后自行按 rid 取增量。
    changes: watch::Sender<u64>,
    /// 模型文本 / 思考块的易失广播；不进入账本，慢客户端丢块后由最终 Assistant 对齐。
    deltas: broadcast::Sender<LiveModelDelta>,
    /// 工具主动上报的中途进度；同样不落账本、不按 seq 重放。
    tool_progress: broadcast::Sender<LiveToolProgress>,
    tool_calls: broadcast::Sender<LiveToolCall>,
    /// 当前 turn 已认领且尚未清理的提交；含后续步边界加入的 steer。
    active: HashMap<u64, FlowSubmission>,
    live_turn: Option<u64>,
    /// 最近开始的 turn；崩溃恢复追加尾部事实时没有新的 TurnStarted，仍需标注归属。
    last_turn: Option<u64>,
    /// 当前 turn 所有活动 rid 共享的可见事件日志。
    live_events: Option<SharedEvents>,
}

impl HostStatusSink {
    fn notify_changes(&self) {
        self.changes
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    fn send_model_delta(
        &self,
        turn: u64,
        step: u64,
        index: u32,
        delta: &str,
        kind: ModelDeltaKind,
    ) {
        let _ = self.deltas.send(LiveModelDelta {
            turn,
            step,
            index,
            delta: delta.to_string(),
            kind,
        });
    }
}

impl LoopSink for HostStatusSink {
    fn on_inbox_changed(&mut self, flow: &InboxFlow, changed_ids: &[u64]) {
        let mut table = self.state.lock().expect("宿主状态锁中毒");
        let mut replay_table = self.replays.lock().expect("宿主重放锁中毒");
        let mut entries = self.entries.lock().expect("宿主输入索引锁中毒");
        self.dirty
            .lock()
            .expect("宿主脏 id 锁中毒")
            .extend(changed_ids.iter().copied());
        for id in changed_ids {
            let Some(sub) = flow.submissions.get(id) else {
                continue;
            };
            if let Some(seq) = sub.entry_seq {
                entries.insert(seq, sub.clone());
            }
            // events 响应也带提交状态；同步已有快照的元数据，避免收尾仅因
            // 状态滞后而把整段历史判定为“需要重建”。
            if let Some(snapshot) = replay_table.get_mut(&sub.request_id) {
                if snapshot.sub != *sub {
                    snapshot.sub = sub.clone();
                }
            }
            if matches!(sub.status, FlowStatus::Claimed { .. }) {
                self.active.insert(sub.id, sub.clone());
            } else if matches!(sub.status, FlowStatus::Queued) {
                // 步前退回的提交尚未入账，不能继续留在当前轮实时发布集合。
                self.active.remove(&sub.id);
            } else if matches!(sub.status, FlowStatus::Settled(_))
                && self.active.contains_key(&sub.id)
            {
                self.active.insert(sub.id, sub.clone());
            }
            let publish = matches!(
                &sub.status,
                FlowStatus::Queued
                    | FlowStatus::Claimed { .. }
                    | FlowStatus::Settled(SettleOutcome::Unanswered { .. })
            );
            if publish {
                let known_turn = sub.turn.or_else(|| {
                    replay_table
                        .get(&sub.request_id)
                        .map(|snapshot| snapshot.turn)
                });
                table.insert(
                    sub.request_id.clone(),
                    submission_json_with_turn(sub, None, known_turn),
                );
            }
        }
        self.notify_changes();
    }

    fn on_loop_event(&mut self, event: &LoopEvent) {
        match event {
            LoopEvent::ModelTextDelta {
                turn,
                step,
                index,
                delta,
            } => {
                self.send_model_delta(*turn, *step, *index, delta, ModelDeltaKind::Text);
                return;
            }
            LoopEvent::ModelThinkingDelta {
                turn,
                step,
                index,
                delta,
            } => {
                self.send_model_delta(*turn, *step, *index, delta, ModelDeltaKind::Thinking);
                return;
            }
            LoopEvent::ToolProgress {
                turn,
                step,
                call_id,
                name,
                text,
            } => {
                let _ = self.tool_progress.send(LiveToolProgress {
                    turn: *turn,
                    step: *step,
                    call_id: call_id.clone(),
                    name: name.clone(),
                    text: text.clone(),
                });
                return;
            }
            LoopEvent::ModelToolCallStart {
                turn,
                step,
                index,
                call_id,
                name,
            } => {
                let _ = self.tool_calls.send(LiveToolCall {
                    turn: *turn,
                    step: *step,
                    index: *index,
                    kind: LiveToolCallKind::Start {
                        call_id: call_id.clone(),
                        name: name.clone(),
                    },
                });
                return;
            }
            LoopEvent::ModelToolCallArgumentsDelta {
                turn,
                step,
                index,
                arguments_delta,
            } => {
                let _ = self.tool_calls.send(LiveToolCall {
                    turn: *turn,
                    step: *step,
                    index: *index,
                    kind: LiveToolCallKind::ArgumentsDelta {
                        arguments_delta: arguments_delta.clone(),
                    },
                });
                return;
            }
            LoopEvent::ModelToolCallEnd {
                turn,
                step,
                index,
                call,
            } => {
                let _ = self.tool_calls.send(LiveToolCall {
                    turn: *turn,
                    step: *step,
                    index: *index,
                    kind: LiveToolCallKind::End {
                        call_id: call.id.clone(),
                        name: call.name.clone(),
                        arguments: call.arguments.clone(),
                    },
                });
                return;
            }
            _ => {}
        }
        let LoopEvent::Recorded { seq, ts_ms, event } = event else {
            return;
        };
        self.notify_changes();
        if let Event::TurnStarted { turn } = event {
            self.live_turn = Some(*turn);
            self.last_turn = Some(*turn);
            self.live_events = Some(Arc::new(Mutex::new(Vec::new())));
        }
        let visible = replay_event(*seq, *ts_ms, event);
        if let Some(event) = &visible {
            if let Some(turn) = self.last_turn {
                let mut global_event = event.clone();
                if let Some(object) = global_event.as_object_mut() {
                    object.insert("turn".to_string(), serde_json::json!(turn));
                }
                self.global_events
                    .lock()
                    .expect("宿主全局事件锁中毒")
                    .push(global_event);
            }
        }
        let Some(turn) = self.live_turn else {
            return;
        };
        if let Some(event) = &visible {
            if let Some(events) = &self.live_events {
                events.lock().expect("宿主事件锁中毒").push(event.clone());
            }
        }
        // TurnEnded 的完整历史与最终状态由紧接着的 on_turn_ended 发布，
        // 避免同一同步安全点重复构造。
        if matches!(event, Event::TurnEnded { .. }) || self.active.is_empty() {
            return;
        }
        if !self.active.values().any(|sub| sub.entry_seq.is_some()) {
            return;
        }
        let Some(live_events) = self.live_events.clone() else {
            return;
        };

        let mut replay_table = self.replays.lock().expect("宿主重放锁中毒");
        for sub in self.active.values() {
            if sub.entry_seq.is_none() {
                continue;
            }
            match replay_table.get_mut(&sub.request_id) {
                Some(snapshot) if snapshot.turn == turn => {
                    // 同一 turn 的主输入与 steer 共用一份追加日志；不能按 rid
                    // 分别 push，否则第二个 rid 会重复追加同一条事件。
                    snapshot.events = live_events.clone();
                }
                _ => {
                    // User 与 EntryLinked 同批落账：关联事件到达时，User 已在
                    // 共享 live_events 中，因此新关联的 rid 能看到此前事实。
                    replay_table.insert(
                        sub.request_id.clone(),
                        ReplaySnapshot::from_live(sub, turn, live_events.clone()),
                    );
                }
            }
        }
    }

    fn on_turn_ended(&mut self, flow: &InboxFlow, claimed_ids: &[u64], history: &TurnHistory) {
        let mut table = self.state.lock().expect("宿主状态锁中毒");
        let mut replay_table = self.replays.lock().expect("宿主重放锁中毒");
        self.dirty
            .lock()
            .expect("宿主脏 id 锁中毒")
            .extend(claimed_ids.iter().copied());
        let turn_events = ReplaySnapshot::events_from_history(history);
        for id in claimed_ids {
            let Some(sub) = flow.submissions.get(id) else {
                continue;
            };
            // 步前退出的 id 已退回 Queued 且没有 entry_seq，不能把同轮历史
            // 错挂给尚未入账的提交；已开步提交在 TurnEnded 前均已结算。
            let history = (sub.entry_seq.is_some() && matches!(sub.status, FlowStatus::Settled(_)))
                .then_some(history);
            publish_submission(
                &mut table,
                &mut replay_table,
                sub,
                history,
                history.map(|_| turn_events.clone()),
            );
        }
        self.active.clear();
        self.live_turn = None;
        self.live_events = None;
        self.notify_changes();
    }
}

/// 单次请求体上限（字节），同时用于请求头与 `Content-Length` 校验。
const MAX_BODY: usize = 1024 * 1024;
/// 单条提交允许的内联图片数量；对齐 DSH 附件默认值 20。
const MAX_IMAGES_PER_MESSAGE: usize = 20;
/// 单张图片源图单边像素上限；对齐 DSH 附件默认边长 65,535。
const MAX_IMAGE_DIMENSION: u32 = 65_535;
/// 单张图片源图像素总数上限；对齐 DSH 附件默认像素预算 64,000,000。
const MAX_IMAGE_PIXELS: u64 = 64_000_000;
/// 单张 JPEG 允许的 SOS 数量；对齐 Go `maxScans`。
const MAX_JPEG_SCANS: u8 = 100;
/// 单张解码图片字节上限；对齐 DSH 附件默认 50 MiB。
const MAX_IMAGE_BYTES: usize = 50 * 1024 * 1024;
/// 单条提交内联图片解码字节聚合上限；对齐 DSH 附件默认 200 MiB。
const MAX_MESSAGE_IMAGE_BYTES: usize = 200 * 1024 * 1024;
/// 同时处理的 TCP 连接上限（含 SSE）；达到上限后直接关闭新连接。
const MAX_CONNECTIONS: usize = 64;
const SSE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
/// 从接受连接后开始读取请求起，接收完整请求头与请求体的总时限；逐字节 trickle 不续期。
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
/// 单个 HTTP 响应 / SSE 帧写净的最长阻塞时间；超时丢弃连接，避免慢客户端占住任务。
const HTTP_WRITE_TIMEOUT: Duration = Duration::from_secs(15);
/// 优雅停止时等待当前轮协作取消并完成账本收尾的上限；超时放弃等待，由进程退出走崩溃恢复。
const SHUTDOWN_DRIVER_TIMEOUT: Duration = Duration::from_secs(10);
/// 当前轮收尾后等待已有 HTTP / SSE 连接自行结束的上限，避免不读响应的客户端拖住退出。
const SHUTDOWN_CONNECTIONS_TIMEOUT: Duration = Duration::from_secs(10);
/// 可跨连接任务 Clone 的提交句柄：投递输入并唤醒单写者驱动。
#[derive(Clone)]
pub struct HostHandle {
    bus: SteerHandle,
    withdrawals: WithdrawHandle,
    run_state: RunStateHandle,
    cancel: CancelToken,
    /// 宿主级停止信号；位于 `cancel` 父链，不会在下次 run_pending 开头复位。
    shutdown_cancel: CancelToken,
    shutdown: watch::Sender<bool>,
    /// 驱动已完成停止前最后 flush 与读模型发布；全局 SSE 可在追平后关闭。
    driver_done: watch::Sender<bool>,
    /// 串行化外部命令入队与停止前最后一次 flush，避免成功发送恰好落在 flush 之后。
    command_gate: Arc<Mutex<()>>,
    /// 最后一次 flush 已结束；此后即使允许停止中收尾的撤回也没有消费者。
    external_commands_closed: Arc<AtomicBool>,
    wake: Arc<Notify>,
    seq: Arc<AtomicU64>,
    #[cfg(test)]
    submit_send_barriers: Option<Arc<(std::sync::Barrier, std::sync::Barrier)>>,
    /// 与账本共享的故障位；追加失败后立即拒绝新的持久写入意图，不影响已发布读模型。
    storage_failed: crate::ledger::StorageStatus,
    state: StateTable,
    task_query: Option<TaskQueryHandle>,
    task_abort: Option<TaskAbortHandle>,
    task_create: Option<TaskCreateHandle>,
    replays: ReplayTable,
    global_events: SharedEvents,
    entries: EntryTable,
    changes: watch::Sender<u64>,
    deltas: broadcast::Sender<LiveModelDelta>,
    tool_progress: broadcast::Sender<LiveToolProgress>,
    tool_calls: broadcast::Sender<LiveToolCall>,
    host_events: Arc<Mutex<Option<Arc<dyn HostEventSink>>>>,
    connection_seq: Arc<AtomicU64>,
    request_seq: Arc<AtomicU64>,
}

/// 一次 HTTP 连接 / 请求的公开事实。route 是归一化模板，不含路径里的提交 id 或查询值。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostEvent {
    pub connection_id: String,
    /// 连接级事件使用 connection_id；每个 HTTP 请求使用独立 request operation。
    pub operation_id: String,
    pub kind: String,
    pub status: String,
    pub method: Option<String>,
    pub route: Option<String>,
    pub http_status: Option<u16>,
    pub bytes: Option<u64>,
    /// 已校验的幂等提交键；只用于关联，不是会话正文。
    pub request_id: Option<String>,
    pub error: Option<String>,
}

pub trait HostEventSink: Send + Sync {
    fn on_host_event(&self, event: HostEvent);
}

/// 一次 POST 的接收结果：新输入进入易失命令通道；已知 request_id 直接回放当前快照。
#[derive(Debug)]
pub enum SubmitOutcome {
    Accepted {
        request_id: String,
    },
    Existing {
        request_id: String,
        submission: String,
    },
}

impl HostHandle {
    /// 安装宿主连接 / 请求 / 响应事实出口；替换此前出口。
    pub fn set_event_sink(&self, sink: Arc<dyn HostEventSink>) {
        *self.host_events.lock().expect("宿主事件锁中毒") = Some(sink);
    }

    fn emit_host_event(&self, event: HostEvent) {
        let sink = self
            .host_events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(sink) = sink {
            sink.on_host_event(event);
        }
    }

    fn next_connection_id(&self) -> String {
        format!(
            "http-conn-{}",
            self.connection_seq.fetch_add(1, Ordering::Relaxed)
        )
    }

    fn host_event_sink(&self) -> Option<Arc<dyn HostEventSink>> {
        self.host_events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// 读取已知 request_id 的最后发布快照；不检查停止或账本毒化状态。
    pub fn existing(&self, request_id: &str) -> Option<String> {
        self.state
            .lock()
            .expect("宿主状态锁中毒")
            .get(request_id)
            .cloned()
    }

    /// 提交一条输入并唤醒驱动，返回幂等键及“新接收 / 已有快照”。
    ///
    /// 调用方已在 [`Turn::request_id`] 设置键时原样使用；否则生成
    /// `http-<Unix 毫秒>-<计数>`，并在宿主状态表中原子预留一个未被已知提交占用的键。
    /// 这避免重启后计数归零 / 时钟回拨复用旧幂等键；不提供多宿主共享账本唯一性。
    ///
    /// 已知键不重复发送到驱动，也不比较或覆盖首次正文；在存储毒化 / 停止期间仍可
    /// 只读回放最后发布的状态。新输入先进入易失通道，见模块文档“诚实边界”。
    /// 若宿主已观察到账本毒化，新写入返回 [`std::io::ErrorKind::Other`]。
    pub fn submit(&self, mut turn: Turn) -> std::io::Result<SubmitOutcome> {
        // 已知提交是只读幂等回放，不应被新写入门控或停止门控拦住。
        if let Some(request_id) = turn.request_id.as_ref() {
            if let Some(submission) = self.existing(request_id) {
                return Ok(SubmitOutcome::Existing {
                    request_id: request_id.clone(),
                    submission,
                });
            }
            crate::agent::ensure_valid_new_request_id(request_id)?;
        }
        // 先做无锁快速检查：停止开始后的新请求不必等待最后一次磁盘 flush。
        self.ensure_storage_writable()?;
        self.ensure_accepting_new_work()?;
        let _command_guard = self.command_gate.lock().expect("宿主命令锁中毒");
        // 锁内复查才是与最后 flush 线性化的权威判断。
        self.ensure_storage_writable()?;
        self.ensure_accepting_new_work()?;
        let (request_id, generated) = match turn.request_id.take() {
            Some(id) => (id, false),
            // 生成时已在状态表原子预留，不能再把这条新记录当成既有提交回放。
            None => (self.generated_id(), true),
        };
        turn.request_id = Some(request_id.clone());
        // 先在状态表登记“宿主已接收、尚未落账”，使 POST 后立即 GET 不必等驱动；
        // 已存在的键（可能已被内核结算）不回退为 accepted，驱动投影随后权威覆盖。
        {
            let mut table = self.state.lock().expect("宿主状态锁中毒");
            if !generated {
                if let Some(submission) = table.get(&request_id).cloned() {
                    return Ok(SubmitOutcome::Existing {
                        request_id: request_id.clone(),
                        submission,
                    });
                }
                table.insert(request_id.clone(), accepted_json(&request_id));
            }
        }
        // FollowUp 与 Steer 都经同一跨线程 Turn 通道：flush 时按 Turn.mode 落账，
        // 空闲时 FollowUp 也会在本次 drain 作为新 turn 认领（不另造提交通道 / RPC 枚举）。
        #[cfg(test)]
        if let Some(barriers) = &self.submit_send_barriers {
            barriers.0.wait();
            barriers.1.wait();
        }
        self.bus.send(turn);
        self.wake.notify_one();
        Ok(SubmitOutcome::Accepted { request_id })
    }

    /// 请求在内核下一个 turn 安全点撤回一条仍在排队的提交，并唤醒空闲驱动。
    ///
    /// 仅投递易失意图（复用 [`WithdrawHandle`]）：HTTP 202 不代表已写 `Withdrawn`，
    /// 消费时已非 Queued（已认领 / 已结算 / 未知 id）均不产生事件；可用 GET 轮询终态。
    /// 账本毒化后不再接受撤回意图，因为它已不可能被持久执行。
    pub fn request_withdraw(&self, request_id: &str) -> std::io::Result<()> {
        self.ensure_storage_writable()?;
        self.ensure_external_commands_open()?;
        let _command_guard = self.command_gate.lock().expect("宿主命令锁中毒");
        self.ensure_storage_writable()?;
        self.ensure_external_commands_open()?;
        self.withdrawals.request_queued(request_id);
        self.wake.notify_one();
        Ok(())
    }

    /// 请求在下一个安全点一次性撤回全部仍在排队的提交，并唤醒驱动。
    pub fn request_withdraw_all(&self) -> std::io::Result<()> {
        self.ensure_storage_writable()?;
        self.ensure_external_commands_open()?;
        let _command_guard = self.command_gate.lock().expect("宿主命令锁中毒");
        self.ensure_storage_writable()?;
        self.ensure_external_commands_open()?;
        self.withdrawals.request_all_queued();
        self.wake.notify_one();
        Ok(())
    }

    fn ensure_storage_writable(&self) -> std::io::Result<()> {
        if self.storage_failed.failed() {
            return Err(std::io::Error::other(
                "账本此前持久化失败，需检查存储并重启宿主",
            ));
        }
        Ok(())
    }

    fn ensure_accepting_new_work(&self) -> std::io::Result<()> {
        if self.is_shutting_down() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "宿主正在停止，不再接受新提交",
            ));
        }
        self.ensure_external_commands_open()
    }

    fn ensure_external_commands_open(&self) -> std::io::Result<()> {
        if self.external_commands_closed.load(Ordering::Acquire) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "宿主停止收尾已结束，不再接受撤回",
            ));
        }
        Ok(())
    }

    /// 请求协作式中止当前正在执行的 turn（用户停止）。
    ///
    /// 直接置位内核“本次运行”取消令牌：模型流 / 步边界 / 退避等待在下个检查点结束当前
    /// turn，已开步提交按 `unanswered(aborted)` 结算，**不删除仍 Queued 的后续提交**。
    /// 该易失运行层在下次 `run_pending` 的 `begin_run` 自动复位，因此停止后可继续提交；
    /// 本方法本身只发易失信号，HTTP cancel 会另外等待 Agent RunState 落账。
    /// 驱动空闲时调用只置位，下次驱动开始即复位，无运行可中止。
    pub fn cancel_current(&self) {
        self.cancel.cancel();
    }

    /// 请求宿主停止接受新连接，并协作中止当前 turn。
    ///
    /// `Host::serve` 会等待驱动完成取消结算、发布终态，再限时等待已有连接结束。
    /// 忽略取消的工具或不读响应的慢客户端仍可能在超时后随进程退出被放弃；
    /// 这不是外部副作用回滚，也不保证所有在途 HTTP 响应都已写出。
    pub fn shutdown(&self) {
        self.shutdown.send_replace(true);
        // 不能只取消 `cancel`：驱动可能正处在 shutdown 检查与 begin_run 之间，
        // 后者会复位运行层。宿主层位于父链，停止后任何后续驱动都仍会在认领前停下。
        self.shutdown_cancel.cancel_by(CancelSource::Parent);
        self.wake.notify_one();
    }

    /// 是否已进入停止过程；只读连接可据此报告未就绪，提交入口拒绝新工作。
    pub fn is_shutting_down(&self) -> bool {
        *self.shutdown.borrow()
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
        self.reserve_generated_id_at(millis)
    }

    fn reserve_generated_id_at(&self, millis: u128) -> String {
        let mut table = self.state.lock().expect("宿主状态锁中毒");
        loop {
            let n = self.seq.fetch_add(1, Ordering::Relaxed);
            let request_id = format!("http-{millis}-{n}");
            if !table.contains_key(&request_id) {
                // 在同一把状态锁内完成查重与预留，避免并发显式提交抢用同一候选。
                table.insert(request_id.clone(), accepted_json(&request_id));
                return request_id;
            }
        }
    }
}

/// 独占 Agent 的常驻宿主；在 `LocalSet` 内 [`Host::serve`] 运行。
pub struct Host<S: TaskStore = DefaultHostStore> {
    agent: Agent,
    tasks: Option<SharedTaskRuntime<S>>,
    wake: Arc<Notify>,
    state: StateTable,
    replays: ReplayTable,
    dirty: DirtyTable,
    handle: HostHandle,
    /// 只能随 `serve` 留在单写者线程；不放进可移到其他线程的 [`HostHandle`]。
    task_read: Option<TaskReadHandle>,
}

/// 构造带 SQLite task runtime 的宿主时，账本投影或任务存储初始化失败。
#[derive(Debug)]
pub enum HostTaskError {
    Flow(FlowError),
    Task(StoreError),
}

impl std::fmt::Display for HostTaskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Flow(error) => write!(f, "恢复收件箱投影失败：{error}"),
            Self::Task(error) => write!(f, "任务存储初始化失败：{error}"),
        }
    }
}

impl std::error::Error for HostTaskError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Flow(error) => Some(error),
            Self::Task(error) => Some(error),
        }
    }
}

impl From<FlowError> for HostTaskError {
    fn from(error: FlowError) -> Self {
        Self::Flow(error)
    }
}

impl From<StoreError> for HostTaskError {
    fn from(error: StoreError) -> Self {
        Self::Task(error)
    }
}

/// 与所有 HostHandle 命令入队共用同一把锁：拿到锁时，此前成功返回的提交 / 撤回
/// 都已进入通道；flush 后置 closed，之后的撤回会得到 Interrupted，而不是静默丢失。
fn drain_external_commands_at_shutdown(
    agent: &mut Agent,
    handle: &HostHandle,
) -> std::io::Result<()> {
    let _command_guard = handle.command_gate.lock().expect("宿主命令锁中毒");
    let result = agent.flush_external_commands_at_shutdown();
    handle
        .external_commands_closed
        .store(true, Ordering::Release);
    result
}

impl Host<DefaultHostStore> {
    /// 用一个已装配模型 / 工具 / 账本的 [`Agent`] 构造宿主，沿用直接 `run_pending` 驱动。
    ///
    /// 启动投影损坏时返回 [`FlowError`]，而不是跳过首屏、把已有提交当成不存在。
    pub fn new(agent: Agent) -> Result<Self, FlowError> {
        Self::build(agent, None)
    }

    #[cfg(feature = "sqlite")]
    /// 启用 SQLite 持久 task runtime；每次唤醒经一个 agent-drain task 驱动同一 Agent。
    /// 构造时恢复被切断的 Running task 并注册当前 kind/version。
    pub fn with_task_store(
        agent: Agent,
        store: crate::sqlite_store::SqliteStore,
    ) -> Result<Self, HostTaskError> {
        let tasks = SharedTaskRuntime::open(store)?;
        Self::with_task_runtime(agent, tasks)
    }
}

impl<S: TaskStore + 'static> Host<S> {
    /// 同上，但允许调用方保留 runtime 句柄，用于同一进程内的命令或状态查询。
    pub fn with_task_runtime(
        agent: Agent,
        tasks: SharedTaskRuntime<S>,
    ) -> Result<Self, HostTaskError> {
        tasks.register_task(AGENT_DRAIN_KIND, AGENT_DRAIN_VERSION)?;
        Ok(Self::build(agent, Some(tasks))?)
    }

    #[doc(hidden)]
    /// 无 task runtime 的 Host 不实际持有 S；允许调用方统一外层装饰器类型。
    pub fn cast_without_tasks<T: TaskStore + 'static>(self) -> Host<T> {
        assert!(
            self.tasks.is_none(),
            "only a host without tasks can change store type"
        );
        Host {
            agent: self.agent,
            tasks: None,
            wake: self.wake,
            state: self.state,
            replays: self.replays,
            dirty: self.dirty,
            handle: self.handle,
            task_read: self.task_read,
        }
    }

    fn build(agent: Agent, tasks: Option<SharedTaskRuntime<S>>) -> Result<Self, FlowError> {
        // 在创建任何共享状态前 fail-closed；损坏的控制事件不能被静默忽略。
        let startup_flow = agent.session.history().inbox_flow()?;
        let wake = Arc::new(Notify::new());
        let state: StateTable = Arc::new(Mutex::new(HashMap::new()));
        let replays: ReplayTable = Arc::new(Mutex::new(HashMap::new()));
        let last_turn = agent
            .session
            .history()
            .records()
            .iter()
            .rev()
            .find_map(|record| match &record.event {
                Event::TurnStarted { turn } => Some(*turn),
                _ => None,
            });
        let global_events = Arc::new(Mutex::new(global_events_from_records(
            agent.session.history().records(),
        )));
        let entries: EntryTable = Arc::new(Mutex::new(
            startup_flow
                .submissions
                .values()
                .filter_map(|sub| sub.entry_seq.map(|seq| (seq, sub.clone())))
                .collect(),
        ));
        let dirty: DirtyTable = Arc::new(Mutex::new(HashSet::new()));
        let storage_failed = agent.session.ledger().storage_status();
        let (changes, _) = watch::channel(0);
        let (shutdown, _) = watch::channel(false);
        let (driver_done, _) = watch::channel(false);
        let command_gate = Arc::new(Mutex::new(()));
        let external_commands_closed = Arc::new(AtomicBool::new(false));
        let (deltas, _) = broadcast::channel(256);
        let (tool_progress, _) = broadcast::channel(256);
        let (tool_calls, _) = broadcast::channel(256);
        let shutdown_cancel = agent.host_cancellation();
        let agent = agent.add_loop_sink(Box::new(HostStatusSink {
            state: state.clone(),
            replays: replays.clone(),
            global_events: global_events.clone(),
            entries: entries.clone(),
            dirty: dirty.clone(),
            changes: changes.clone(),
            deltas: deltas.clone(),
            tool_progress: tool_progress.clone(),
            tool_calls: tool_calls.clone(),
            active: HashMap::new(),
            live_turn: None,
            last_turn,
            live_events: None,
        }));
        let handle = HostHandle {
            bus: agent.steer_handle(),
            withdrawals: agent.withdraw_handle(),
            run_state: agent.run_state_handle(),
            cancel: agent.cancellation(),
            shutdown_cancel,
            shutdown,
            driver_done,
            command_gate,
            external_commands_closed,
            wake: wake.clone(),
            seq: Arc::new(AtomicU64::new(0)),
            #[cfg(test)]
            submit_send_barriers: None,
            storage_failed,
            state: state.clone(),
            task_query: tasks.as_ref().map(|tasks| tasks.query_handle()),
            task_abort: tasks.as_ref().map(|tasks| tasks.abort_handle()),
            task_create: tasks.as_ref().map(|tasks| tasks.create_handle()),
            replays: replays.clone(),
            global_events,
            entries,
            changes,
            deltas,
            tool_progress,
            tool_calls,
            host_events: Arc::new(Mutex::new(None)),
            connection_seq: Arc::new(AtomicU64::new(1)),
            request_seq: Arc::new(AtomicU64::new(1)),
        };
        // 启动即从账本投影已有提交与历史，不等首次 run_pending 结束。否则重开后若
        // 模型调用长时间阻塞，连接任务对已落账 rid 仍会误报 404。此时 Agent 的
        // 一次性恢复尚未执行，不能直接使用它的空内存投影。
        publish_flow(&state, &replays, &startup_flow, &agent);
        Ok(Self {
            task_read: tasks.as_ref().map(|tasks| tasks.read_handle()),
            agent,
            tasks,
            wake,
            state,
            replays,
            dirty,
            handle,
        })
    }

    /// 取得可 Clone 给连接 / 定时任务的提交句柄。
    pub fn handle(&self) -> HostHandle {
        self.handle.clone()
    }

    /// 在 serve 前安装宿主事实出口；已 Clone 的 HostHandle 共享同一出口。
    pub fn set_event_sink(&mut self, sink: Arc<dyn HostEventSink>) {
        self.handle.set_event_sink(sink);
    }

    /// 接受 HTTP 连接并运行单写者驱动，直到 listener accept 出错或收到 [`HostHandle::shutdown`]。
    ///
    /// 必须在 current-thread runtime 的 `tokio::task::LocalSet` 中调用：内部
    /// `spawn_local` 要求 `Agent` 的 `?Send` 模型留在同一工作线程。
    pub async fn serve(self, listener: TcpListener) -> std::io::Result<()> {
        self.serve_with_semaphore(
            listener,
            Arc::new(Semaphore::new(MAX_CONNECTIONS)),
            MAX_CONNECTIONS as u32,
        )
        .await
    }

    async fn serve_with_semaphore(
        self,
        listener: TcpListener,
        connections: Arc<Semaphore>,
        connection_limit: u32,
    ) -> std::io::Result<()> {
        let Host {
            mut agent,
            tasks,
            wake,
            state,
            replays,
            dirty,
            handle,
            task_read,
        } = self;

        let driver_handle = handle.clone();
        let create_worker = match tasks.as_ref() {
            Some(tasks) => {
                let tasks = tasks.clone();
                let wake = driver_handle.wake.clone();
                let mut shutdown = driver_handle.shutdown.subscribe();
                Some(tokio::task::spawn_local(async move {
                    loop {
                        tokio::select! {
                            should_wake = tasks.process_next_create() => {
                                if should_wake {
                                    wake.notify_one();
                                }
                            }
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow_and_update() {
                                    break;
                                }
                            }
                        }
                    }
                }))
            }
            _ => None,
        };
        let mut storage_warning_emitted = false;
        let mut task_warning_emitted = false;
        let mut lifecycle = AgentLifecycle::new(tasks, wake, handle.shutdown.subscribe());
        let driver = tokio::task::spawn_local(async move {
            while let Some(result) = lifecycle.drive_next(&mut agent).await {
                if result.is_err() && !task_warning_emitted {
                    task_warning_emitted = true;
                    let mut stderr = std::io::stderr().lock();
                    let _ = std::io::Write::write_fmt(
                        &mut stderr,
                        format_args!(
                            "fasti-host: 持久任务调度失败；本轮未完成，等待唤醒或下次到期重试\n"
                        ),
                    );
                }
                // 只有账本毒化才关闭新写入；模型 / 取消导致的 Failed 不触发 503。
                if let Some(kind) = agent.storage_error_kind() {
                    // 故障位已由 Ledger 在失败瞬间置位；这里只负责每宿主一次的告警。
                    if !storage_warning_emitted {
                        storage_warning_emitted = true;
                        // 不用 eprintln!：stderr 自身写失败不能把只读宿主带崩。
                        let mut stderr = std::io::stderr().lock();
                        let _ = std::io::Write::write_fmt(
                            &mut stderr,
                            format_args!(
                                "fasti-host: 账本持久化失败（{kind:?}）；新提交与撤回将返回 503，请检查存储并重启宿主\n"
                            ),
                        );
                    }
                }
                // 启动首屏已全量发布；这里只对账本次驱动实际变化的提交，
                // 崩溃补结算所需的历史也只针对这些 rid 按需构建。
                publish_dirty_flow(&state, &replays, &dirty, agent.inbox_projection(), &agent);
            }

            // 停止后不再调用 run_pending（它会复位易失取消层并可能执行 Queued），
            // 但已通过 HTTP 进入通道的新提交 / 撤回应尽量在退出前持久化。
            if lifecycle.stopping() {
                let _ = drain_external_commands_at_shutdown(&mut agent, &driver_handle);
                publish_dirty_flow(&state, &replays, &dirty, agent.inbox_projection(), &agent);
            }
        });

        let mut accept_shutdown = handle.shutdown.subscribe();
        loop {
            if *accept_shutdown.borrow() {
                break;
            }
            let (stream, _peer) = tokio::select! {
                changed = accept_shutdown.changed() => {
                    if changed.is_err() || *accept_shutdown.borrow_and_update() {
                        break;
                    }
                    continue;
                }
                accepted = listener.accept() => accepted?,
            };
            let Ok(permit) = connections.clone().try_acquire_owned() else {
                // 对齐 Node maxConnections：超载时关闭新连接，而不是继续创建无界任务。
                drop(stream);
                continue;
            };
            let handle = handle.clone();
            let task_read = task_read.clone();
            let connection_id = handle.next_connection_id();
            handle.emit_host_event(HostEvent {
                connection_id: connection_id.clone(),
                operation_id: connection_id.clone(),
                kind: "http.connection.accepted".into(),
                status: "accepted".into(),
                method: None,
                route: None,
                http_status: None,
                bytes: None,
                request_id: None,
                error: None,
            });
            let observed_stream = ObservedStream::new(
                stream,
                connection_id.clone(),
                handle.host_event_sink(),
                handle.request_seq.clone(),
            );
            tokio::task::spawn_local(async move {
                let _permit = permit;
                // 单连接错误（对端提前断开、超长等）只影响该连接；响应已尽量写出。
                let result = handle_connection(observed_stream, handle.clone(), task_read).await;
                handle.emit_host_event(HostEvent {
                    connection_id: connection_id.clone(),
                    operation_id: connection_id,
                    kind: "http.connection.closed".into(),
                    status: if result.is_ok() { "closed" } else { "error" }.into(),
                    method: None,
                    route: None,
                    http_status: None,
                    bytes: None,
                    request_id: None,
                    error: result.err().map(|error| error.to_string()),
                });
            });
        }

        // 幂等：即使 accept 因 shutdown watch 关闭而退出，也确保当前运行层被取消。
        handle.shutdown();
        match tokio::time::timeout(SHUTDOWN_DRIVER_TIMEOUT, driver).await {
            Ok(_) => {}
            Err(_) => {
                handle.driver_done.send_replace(true);
                let mut stderr = std::io::stderr().lock();
                let _ = std::io::Write::write_fmt(
                    &mut stderr,
                    format_args!(
                        "fasti-host: 等待当前轮停止超过 {} 秒；放弃优雅收尾，未闭合事实由下次重开恢复\n",
                        SHUTDOWN_DRIVER_TIMEOUT.as_secs()
                    ),
                );
                return Ok(());
            }
        }
        if let Some(worker) = create_worker {
            let _ = worker.await;
        }
        handle.driver_done.send_replace(true);

        // accept 已停止，因此拿满全部名额就表示既有连接均已释放。超时后不再等待，
        // 由 LocalSet / 进程退出关闭剩余 socket；不把它宣称为所有响应均已送达。
        match tokio::time::timeout(
            SHUTDOWN_CONNECTIONS_TIMEOUT,
            connections.acquire_many_owned(connection_limit),
        )
        .await
        {
            Ok(Ok(permit)) => drop(permit),
            Ok(Err(_)) => {}
            Err(_) => {
                let mut stderr = std::io::stderr().lock();
                let _ = std::io::Write::write_fmt(
                    &mut stderr,
                    format_args!(
                        "fasti-host: 等待现有连接结束超过 {} 秒；关闭剩余连接并退出\n",
                        SHUTDOWN_CONNECTIONS_TIMEOUT.as_secs()
                    ),
                );
            }
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTaskBody {
    id: String,
    kind: String,
    #[serde(default)]
    owner: Option<String>,
    /// 绝对 Unix 毫秒到期时间；仅新建时用于直接进入 Sleeping，省略则为 Pending。
    #[serde(default)]
    until_ms: Option<u64>,
    /// 仅新建时登记的外部依赖；提供后任务直接进入 Waiting，回放不覆盖。
    #[serde(default)]
    waiting_on: Option<Vec<String>>,
    #[serde(default)]
    wait_mode: Option<WaitMode>,
    /// 不可变任务输入；agent-drain 接受 text/images 及可选 source / audience，省略或 null 排空既有队列。
    #[serde(default)]
    input: serde_json::Value,
    /// 是否退出普通 owner idle / abort 传播；省略沿用根后台、owned 前台的默认。
    #[serde(default)]
    background: Option<bool>,
    /// 创建者是否不能在新 Host 重启后继续等待；省略为 false，同 id 显式异值返回 409。
    #[serde(default)]
    abandon_on_restart: Option<bool>,
}

/// `POST /v1/turns` 请求体；HTTP 线格式独立于持久化枚举，避免改账本 JSON 命名。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmitBody {
    #[serde(default)]
    text: String,
    /// 与文本同批落账的内联图片，字段沿用账本 `ImagePart`。
    #[serde(default)]
    images: Vec<HttpImagePart>,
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

/// HTTP 图片元素只接受内联 base64 与 MIME；附件元数据等未来字段应显式进协议后再放开。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HttpImagePart {
    data_b64: String,
    mime_type: String,
}

impl From<HttpImagePart> for ImagePart {
    fn from(value: HttpImagePart) -> Self {
        ImagePart::new(value.data_b64, value.mime_type)
    }
}

/// 可由文件头识别的图片 MIME。未知格式不在这里臆测；带参数的声明只比较 `;` 前的主类型。
fn known_image_mime(mime_type: &str) -> Option<&'static str> {
    let base = mime_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match base.as_str() {
        "image/jpeg" | "image/jpg" => Some("image/jpeg"),
        "image/png" => Some("image/png"),
        "image/gif" => Some("image/gif"),
        "image/webp" => Some("image/webp"),
        "image/bmp" => Some("image/bmp"),
        _ => None,
    }
}

/// PNG 核对签名后的 IHDR chunk，并在首个 IDAT 前拒绝 APNG 的 acTL chunk；不解码像素。
fn looks_like_png(bytes: &[u8]) -> bool {
    bytes.len() >= 16
        && bytes.starts_with(b"\x89PNG\r\n\x1a\n")
        && bytes[8..12] == 13u32.to_be_bytes()
        && &bytes[12..16] == b"IHDR"
        && !png_has_actl_before_idat(bytes)
        && png_dimensions_within_limits(bytes)
        && png_ihdr_metadata_valid(bytes)
        && png_palette_valid(bytes)
        && png_hist_valid(bytes)
        && png_trns_valid(bytes)
        && png_idat_crc_valid(bytes)
        && png_iend_valid(bytes)
        && png_phys_valid(bytes)
        && png_gama_valid(bytes)
        && png_chrm_valid(bytes)
        && png_srgb_valid(bytes)
        && png_iccp_valid(bytes)
        && png_profile_exclusive_valid(bytes)
        && png_srgb_gama_valid(bytes)
        && png_srgb_chrm_valid(bytes)
        && png_time_valid(bytes)
        && png_text_valid(bytes)
        && png_ztxt_valid(bytes)
        && png_itxt_valid(bytes)
        && png_splt_valid(bytes)
        && png_bkgd_valid(bytes)
        && png_sbit_valid(bytes)
        && png_other_chunk_crc_valid(bytes)
}

fn png_declared_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.len() < 24 {
        return None;
    }
    let width = u32::from_be_bytes(bytes[16..20].try_into().ok()?);
    let height = u32::from_be_bytes(bytes[20..24].try_into().ok()?);
    Some((width, height))
}

fn png_chunk_crc32(data: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for byte in data {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            let polynomial = if crc & 1 != 0 { 0xedb8_8320 } else { 0 };
            crc = (crc >> 1) ^ polynomial;
        }
    }
    !crc
}

fn png_chunk_type_ascii(kind: &[u8]) -> bool {
    kind.len() == 4 && kind.iter().all(u8::is_ascii_alphabetic)
}

fn png_chunk_crc_matches(bytes: &[u8], chunk_offset: usize, data_end: usize) -> bool {
    let Some(crc_end) = data_end.checked_add(4) else {
        return false;
    };
    if crc_end > bytes.len() {
        return true;
    }
    let expected_crc = png_chunk_crc32(&bytes[chunk_offset + 4..data_end]);
    let actual_crc = u32::from_be_bytes(bytes[crc_end - 4..crc_end].try_into().unwrap());
    expected_crc == actual_crc
}

fn png_ihdr_metadata_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let bit_depth = bytes[24];
    let color_type = bytes[25];
    if bytes[26] != 0 || bytes[27] != 0 || !matches!(bytes[28], 0 | 1) {
        return false;
    }
    let metadata_valid = match color_type {
        0 => matches!(bit_depth, 1 | 2 | 4 | 8 | 16),
        2 | 4 | 6 => matches!(bit_depth, 8 | 16),
        3 => matches!(bit_depth, 1 | 2 | 4 | 8),
        _ => false,
    };
    if !metadata_valid {
        return false;
    }
    if bytes.len() < 33 {
        return true;
    }
    let expected_crc = png_chunk_crc32(&bytes[12..29]);
    let actual_crc = u32::from_be_bytes(bytes[29..33].try_into().unwrap());
    if expected_crc != actual_crc {
        return false;
    }
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
        if &bytes[offset + 4..offset + 8] == b"IHDR" {
            return false;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len as usize))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_dimensions_within_limits(bytes: &[u8]) -> bool {
    match png_declared_dimensions(bytes) {
        None => true,
        Some((width, height)) => {
            width != 0 && height != 0 && dimensions_within_limits(width, height)
        }
    }
}

fn png_palette_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let color_type = bytes[25];
    let bit_depth = bytes[24];
    let indexed = color_type == 3;
    let mut palette_seen = false;
    let mut idat_seen = false;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"PLTE" {
            if idat_seen || palette_seen || matches!(color_type, 0 | 4) {
                return false;
            }
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let Some(entries) =
                (chunk_len.is_multiple_of(3) && chunk_len != 0).then_some(chunk_len / 3)
            else {
                return false;
            };
            let max_entries = if indexed {
                1u32.checked_shl(bit_depth as u32).unwrap_or(0)
            } else {
                256
            };
            if entries as u32 > max_entries {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            palette_seen = true;
        }
        if kind == b"IDAT" {
            idat_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    !indexed || palette_seen
}

fn png_hist_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut palette_entries: Option<usize> = None;
    let mut idat_seen = false;
    let mut hist_seen = false;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"PLTE" && chunk_len != 0 && chunk_len.is_multiple_of(3) {
            palette_entries = Some(chunk_len / 3);
        }
        if kind == b"hIST" {
            if hist_seen || palette_entries.is_none() || idat_seen {
                return false;
            }
            let Some(entries) = palette_entries else {
                return false;
            };
            let Some(want_len) = entries.checked_mul(2) else {
                return false;
            };
            if chunk_len != want_len {
                return false;
            }
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            hist_seen = true;
        }
        if kind == b"IDAT" {
            idat_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_idat_crc_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut offset = 33usize;
    let mut idat_started = false;
    let mut idat_finished = false;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"IDAT" {
            if idat_finished {
                return false;
            }
            idat_started = true;
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
        } else if idat_started {
            idat_finished = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_iend_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut offset = 33usize;
    let mut idat_seen = false;
    let mut iend_seen = false;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if iend_seen {
            return false;
        }
        if kind == b"IDAT" {
            idat_seen = true;
        }
        if kind == b"IEND" {
            if !idat_seen || chunk_len != 0 {
                return false;
            }
            let Some(data_end) = offset.checked_add(8) else {
                return false;
            };
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            iend_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    !idat_seen || iend_seen
}

fn png_phys_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut idat_seen = false;
    let mut phys_seen = false;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"pHYs" {
            if phys_seen || idat_seen || chunk_len != 9 {
                return false;
            }
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let unit = bytes[data_end - 1];
            if !matches!(unit, 0 | 1) {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            phys_seen = true;
        }
        if kind == b"IDAT" {
            idat_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_gama_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut plte_seen = false;
    let mut idat_seen = false;
    let mut gama_seen = false;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"PLTE" {
            plte_seen = true;
        }
        if kind == b"IDAT" {
            idat_seen = true;
        }
        if kind == b"gAMA" {
            if gama_seen || plte_seen || idat_seen || chunk_len != 4 {
                return false;
            }
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            gama_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_chrm_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut plte_seen = false;
    let mut idat_seen = false;
    let mut chrm_seen = false;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"PLTE" {
            plte_seen = true;
        }
        if kind == b"IDAT" {
            idat_seen = true;
        }
        if kind == b"cHRM" {
            if chrm_seen || plte_seen || idat_seen || chunk_len != 32 {
                return false;
            }
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let data = &bytes[offset + 8..data_end];
            let mut values = [0u32; 8];
            for (slot, chunk) in values.iter_mut().zip(data.as_chunks::<4>().0) {
                *slot = u32::from_be_bytes(*chunk);
            }
            let coordinates_valid = values.iter().all(|value| *value <= 100_000)
                && values.as_chunks::<2>().0.iter().all(|pair| {
                    pair[0]
                        .checked_add(pair[1])
                        .is_some_and(|sum| sum <= 100_000)
                });
            if !coordinates_valid {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            chrm_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_srgb_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut plte_seen = false;
    let mut idat_seen = false;
    let mut srgb_seen = false;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"PLTE" {
            plte_seen = true;
        }
        if kind == b"IDAT" {
            idat_seen = true;
        }
        if kind == b"sRGB" {
            if srgb_seen || plte_seen || idat_seen || chunk_len != 1 {
                return false;
            }
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let intent = bytes[data_end - 1];
            if !(0..=3).contains(&intent) {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            srgb_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_text_name_valid(name: &[u8]) -> bool {
    if name.is_empty() || name.len() > 79 || name[0] == 32 || name[name.len() - 1] == 32 {
        return false;
    }
    let mut previous_space = false;
    for &byte in name {
        let is_space = byte == 32;
        if is_space && previous_space {
            return false;
        }
        if !is_space && !(33..=126).contains(&byte) && !(161..=255).contains(&byte) {
            return false;
        }
        previous_space = is_space;
    }
    true
}

fn png_language_tag_valid(tag: &[u8]) -> bool {
    if tag.is_empty() {
        return true;
    }
    tag.split(|&byte| byte == b'-')
        .all(|part| (1..=8).contains(&part.len()) && part.iter().all(u8::is_ascii_alphabetic))
}

fn png_utf8_valid(value: &[u8]) -> bool {
    std::str::from_utf8(value).is_ok()
}

fn png_iccp_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut plte_seen = false;
    let mut idat_seen = false;
    let mut iccp_seen = false;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"PLTE" {
            plte_seen = true;
        }
        if kind == b"IDAT" {
            idat_seen = true;
        }
        if kind == b"iCCP" {
            if iccp_seen || plte_seen || idat_seen {
                return false;
            }
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let data = &bytes[offset + 8..data_end];
            let Some(null_pos) = data.iter().position(|&b| b == 0) else {
                return false;
            };
            if !(1..=79).contains(&null_pos) || null_pos + 1 >= data.len() {
                return false;
            }
            if !png_text_name_valid(&data[..null_pos]) {
                return false;
            }
            if data[null_pos + 1] != 0 {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            iccp_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_profile_exclusive_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut srgb_seen = false;
    let mut iccp_seen = false;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
        if chunk_len > i32::MAX as u32 {
            return false;
        }
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"sRGB" {
            srgb_seen = true;
        }
        if kind == b"iCCP" {
            iccp_seen = true;
        }
        if srgb_seen && iccp_seen {
            return false;
        }
        let Some(data_end) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len as usize))
        else {
            return false;
        };
        if data_end > bytes.len() {
            return true;
        }
        let Some(next) = data_end.checked_add(4) else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return true;
        }
        offset = next;
    }
    true
}

fn png_srgb_gama_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut srgb_seen = false;
    let mut gama: Option<u32> = None;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
        if chunk_len > i32::MAX as u32 {
            return false;
        }
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"sRGB" {
            srgb_seen = true;
        }
        let Some(data_end) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len as usize))
        else {
            return false;
        };
        if data_end > bytes.len() {
            return true;
        }
        if kind == b"gAMA" && chunk_len == 4 {
            gama = Some(u32::from_be_bytes(
                bytes[offset + 8..data_end].try_into().unwrap(),
            ));
        }
        if srgb_seen && gama.is_some() && gama != Some(45_455) {
            return false;
        }
        let Some(next) = data_end.checked_add(4) else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return true;
        }
        offset = next;
    }
    true
}

fn png_srgb_chrm_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    const COMPAT_CHRM: [u32; 8] = [
        31_270, 32_900, 64_000, 33_000, 30_000, 60_000, 15_000, 6_000,
    ];
    let mut srgb_seen = false;
    let mut chrm: Option<[u32; 8]> = None;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
        if chunk_len > i32::MAX as u32 {
            return false;
        }
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"sRGB" {
            srgb_seen = true;
        }
        let Some(data_end) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len as usize))
        else {
            return false;
        };
        if data_end > bytes.len() {
            return true;
        }
        if kind == b"cHRM" && chunk_len == 32 {
            let values = bytes[offset + 8..data_end].as_chunks::<4>().0;
            if values.len() == 8 {
                let mut parsed = [0u32; 8];
                for (entry, value) in parsed.iter_mut().zip(values) {
                    *entry = u32::from_be_bytes(*value);
                }
                chrm = Some(parsed);
            }
        }
        if srgb_seen && chrm.is_some() && chrm != Some(COMPAT_CHRM) {
            return false;
        }
        let Some(next) = data_end.checked_add(4) else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return true;
        }
        offset = next;
    }
    true
}

fn png_time_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut time_seen = false;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"tIME" {
            if time_seen || chunk_len != 7 {
                return false;
            }
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let data = &bytes[offset + 8..data_end];
            let month = data[2];
            let day = data[3];
            let hour = data[4];
            let minute = data[5];
            let second = data[6];
            if !(1..=12).contains(&month)
                || !(1..=31).contains(&day)
                || hour > 23
                || minute > 59
                || second > 60
            {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            time_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_text_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"tEXt" {
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let data = &bytes[offset + 8..data_end];
            let Some(null_pos) = data.iter().position(|&b| b == 0) else {
                return false;
            };
            if !(1..=79).contains(&null_pos) || data[null_pos + 1..].contains(&0) {
                return false;
            }
            if !png_text_name_valid(&data[..null_pos]) {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_ztxt_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"zTXt" {
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let data = &bytes[offset + 8..data_end];
            let Some(null_pos) = data.iter().position(|&b| b == 0) else {
                return false;
            };
            if !(1..=79).contains(&null_pos)
                || null_pos + 1 >= data.len()
                || data[null_pos + 1] != 0
            {
                return false;
            }
            if !png_text_name_valid(&data[..null_pos]) {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_itxt_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"iTXt" {
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let data = &bytes[offset + 8..data_end];
            let Some(keyword_end) = data.iter().position(|&b| b == 0) else {
                return false;
            };
            if !(1..=79).contains(&keyword_end) || keyword_end + 2 >= data.len() {
                return false;
            }
            if !png_text_name_valid(&data[..keyword_end]) {
                return false;
            }
            let compression_flag = data[keyword_end + 1];
            let compression_method = data[keyword_end + 2];
            if !(0..=1).contains(&compression_flag) || compression_method != 0 {
                return false;
            }
            let Some(lang_end) = data[keyword_end + 3..].iter().position(|&b| b == 0) else {
                return false;
            };
            let lang_end = keyword_end + 3 + lang_end;
            if !png_language_tag_valid(&data[keyword_end + 3..lang_end]) {
                return false;
            }
            let Some(translate_end) = data[lang_end + 1..].iter().position(|&b| b == 0) else {
                return false;
            };
            let translate_end = lang_end + 1 + translate_end;
            if data[translate_end + 1..].contains(&0) {
                return false;
            }
            if !png_utf8_valid(&data[lang_end + 1..translate_end]) {
                return false;
            }
            if compression_flag == 0 && !png_utf8_valid(&data[translate_end + 1..]) {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_splt_frequency_ordered(entries: &[u8], depth: u8) -> bool {
    let entry_size = if depth == 8 { 6 } else { 10 };
    let mut previous: Option<u16> = None;
    for entry in entries.chunks_exact(entry_size) {
        let frequency = u16::from_be_bytes(entry[entry_size - 2..].try_into().unwrap());
        if previous.is_some_and(|previous_frequency| frequency > previous_frequency) {
            return false;
        }
        previous = Some(frequency);
    }
    true
}

fn png_splt_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut idat_seen = false;
    let mut names: Vec<Vec<u8>> = Vec::new();
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"sPLT" {
            if idat_seen {
                return false;
            }
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let data = &bytes[offset + 8..data_end];
            let Some(name_end) = data.iter().position(|&b| b == 0) else {
                return false;
            };
            if !(1..=79).contains(&name_end) {
                return false;
            }
            if !png_text_name_valid(&data[..name_end]) {
                return false;
            }
            let Some(depth_pos) = name_end.checked_add(1) else {
                return false;
            };
            if depth_pos >= data.len() {
                return false;
            }
            let depth = data[depth_pos];
            if !(depth == 8 || depth == 16) {
                return false;
            }
            let Some(entries_start) = depth_pos.checked_add(1) else {
                return false;
            };
            let Some(entry_len) = data.len().checked_sub(entries_start) else {
                return false;
            };
            let entry_size = if depth == 8 { 6 } else { 10 };
            if !entry_len.is_multiple_of(entry_size) {
                return false;
            }
            if !png_splt_frequency_ordered(&data[entries_start..], depth) {
                return false;
            }
            let name = &data[..name_end];
            if names.iter().any(|existing| existing.as_slice() == name) {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            names.push(name.to_vec());
        }
        if kind == b"IDAT" {
            idat_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_bkgd_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let color_type = bytes[25];
    let bit_depth = bytes[24];
    let Some(max_sample) = (match bit_depth {
        1 => Some(1u16),
        2 => Some(3u16),
        4 => Some(15u16),
        8 => Some(255u16),
        16 => Some(65535u16),
        _ => None,
    }) else {
        return false;
    };
    let expected_len = match color_type {
        0 | 4 => Some(2usize),
        2 | 6 => Some(6usize),
        3 => Some(1usize),
        _ => None,
    };
    let mut palette_seen = false;
    let mut palette_entries: Option<usize> = None;
    let mut bkgd_seen = false;
    let mut idat_seen = false;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"PLTE" {
            if bkgd_seen {
                return false;
            }
            if chunk_len != 0 && chunk_len.is_multiple_of(3) {
                palette_entries = Some(chunk_len / 3);
            }
            palette_seen = true;
        }
        if kind == b"bKGD" {
            if bkgd_seen || idat_seen || (color_type == 3 && !palette_seen) {
                return false;
            }
            let Some(want_len) = expected_len else {
                return false;
            };
            if chunk_len != want_len {
                return false;
            }
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let data = &bytes[offset + 8..data_end];
            match color_type {
                3 => {
                    let Some(entries) = palette_entries else {
                        return false;
                    };
                    if data[0] as usize >= entries {
                        return false;
                    }
                }
                0 | 4 | 2 | 6 => {
                    for sample in 0..(want_len / 2) {
                        let start = offset + 8 + sample * 2;
                        if start + 2 > data_end {
                            return false;
                        }
                        let value = u16::from_be_bytes(bytes[start..start + 2].try_into().unwrap());
                        if value > max_sample {
                            return false;
                        }
                    }
                }
                _ => return false,
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            bkgd_seen = true;
        }
        if kind == b"IDAT" {
            idat_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_sbit_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let color_type = bytes[25];
    let bit_depth = bytes[24];
    let expected_len = match color_type {
        0 => Some(1usize),
        4 => Some(2usize),
        2 | 3 => Some(3usize),
        6 => Some(4usize),
        _ => None,
    };
    let max_bits = if color_type == 3 { 8 } else { bit_depth as u32 };
    let mut plte_seen = false;
    let mut idat_seen = false;
    let mut sbit_seen = false;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"PLTE" {
            plte_seen = true;
        }
        if kind == b"IDAT" {
            idat_seen = true;
        }
        if kind == b"sBIT" {
            if sbit_seen || plte_seen || idat_seen {
                return false;
            }
            let Some(want_len) = expected_len else {
                return false;
            };
            if chunk_len != want_len {
                return false;
            }
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let data = &bytes[offset + 8..data_end];
            if data.iter().any(|&bits| bits == 0 || bits as u32 > max_bits) {
                return false;
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            sbit_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_trns_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let color_type = bytes[25];
    let bit_depth = bytes[24];
    let Some(max_sample) = (match bit_depth {
        1 => Some(1u16),
        2 => Some(3u16),
        4 => Some(15u16),
        8 => Some(255u16),
        16 => Some(65535u16),
        _ => None,
    }) else {
        return false;
    };
    let prohibited = matches!(color_type, 4 | 6);
    let expected_len = match color_type {
        0 => Some(2usize),
        2 => Some(6usize),
        _ => None,
    };
    let mut palette_entries: Option<usize> = None;
    let mut trns_seen = false;
    let mut idat_seen = false;
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"PLTE" {
            if trns_seen {
                return false;
            }
            if color_type == 3 && chunk_len.is_multiple_of(3) {
                palette_entries = Some(chunk_len / 3);
            }
        }
        if kind == b"tRNS" {
            if trns_seen || prohibited || idat_seen {
                return false;
            }
            let valid = match expected_len {
                Some(want) => chunk_len == want,
                None => match palette_entries {
                    Some(entries) => chunk_len <= entries,
                    None => false,
                },
            };
            if !valid {
                return false;
            }
            let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len))
            else {
                return false;
            };
            if data_end > bytes.len() {
                return false;
            }
            let sample_count = match color_type {
                0 => 1usize,
                2 => 3usize,
                _ => 0,
            };
            for sample in 0..sample_count {
                let start = offset + 8 + sample * 2;
                if start + 2 > data_end {
                    return false;
                }
                let value = u16::from_be_bytes(bytes[start..start + 2].try_into().unwrap());
                if value > max_sample {
                    return false;
                }
            }
            if !png_chunk_crc_matches(bytes, offset, data_end) {
                return false;
            }
            trns_seen = true;
        }
        if kind == b"IDAT" {
            idat_seen = true;
        }
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(chunk_len))
            .and_then(|v| v.checked_add(4))
        else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn png_other_chunk_crc_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 29 {
        return true;
    }
    let mut offset = 33usize;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
        if chunk_len > i32::MAX as u32 {
            return false;
        }
        let chunk_len = chunk_len as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if !png_chunk_type_ascii(kind) {
            return false;
        }
        let Some(data_end) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len)) else {
            return false;
        };
        if data_end > bytes.len() {
            return false;
        }
        let recognized = matches!(
            kind,
            b"IHDR"
                | b"PLTE"
                | b"tRNS"
                | b"hIST"
                | b"IDAT"
                | b"IEND"
                | b"pHYs"
                | b"gAMA"
                | b"cHRM"
                | b"sRGB"
                | b"iCCP"
                | b"tIME"
                | b"tEXt"
                | b"zTXt"
                | b"iTXt"
                | b"sPLT"
                | b"bKGD"
                | b"sBIT"
                | b"acTL"
        );
        if !recognized && !png_chunk_crc_matches(bytes, offset, data_end) {
            return false;
        }
        let Some(next) = data_end.checked_add(4) else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    true
}

fn dimensions_within_limits(width: u32, height: u32) -> bool {
    width <= MAX_IMAGE_DIMENSION
        && height <= MAX_IMAGE_DIMENSION
        && width as u64 * height as u64 <= MAX_IMAGE_PIXELS
}

fn jpeg_u16_be(bytes: &[u8], offset: usize) -> Option<u16> {
    bytes.get(offset..offset + 2)?;
    Some(u16::from_be_bytes(
        bytes[offset..offset + 2].try_into().ok()?,
    ))
}

fn jpeg_precision_valid(bytes: &[u8], offset: usize) -> bool {
    matches!(bytes.get(offset + 4), Some(8))
}

fn jpeg_sof_component_count_valid(component_count: u8) -> bool {
    matches!(component_count, 1 | 3 | 4)
}

fn jpeg_sampling_factors_valid(bytes: &[u8], offset: usize, component_count: u8) -> bool {
    (0..component_count as usize).all(|i| {
        let Some(sampling) = bytes.get(offset + 11 + 3 * i) else {
            return false;
        };
        let horizontal = (sampling >> 4) & 0x0f;
        let vertical = sampling & 0x0f;
        (1..=4).contains(&horizontal)
            && (1..=4).contains(&vertical)
            && horizontal != 3
            && vertical != 3
    })
}

fn jpeg_four_component_sampling_valid(bytes: &[u8], offset: usize, component_count: u8) -> bool {
    if component_count != 4 {
        return true;
    }
    let Some(first) = bytes.get(offset + 11).copied() else {
        return false;
    };
    let Some(second) = bytes.get(offset + 14).copied() else {
        return false;
    };
    let Some(third) = bytes.get(offset + 17).copied() else {
        return false;
    };
    let Some(fourth) = bytes.get(offset + 20).copied() else {
        return false;
    };
    matches!(first, 0x11 | 0x22) && second == 0x11 && third == 0x11 && fourth == first
}

fn jpeg_quant_selectors_valid(bytes: &[u8], offset: usize, component_count: u8) -> bool {
    (0..component_count as usize).all(|i| {
        let Some(selector) = bytes.get(offset + 12 + 3 * i) else {
            return false;
        };
        *selector <= 3
    })
}

fn jpeg_sof_component_ids_valid(bytes: &[u8], offset: usize, component_count: u8) -> bool {
    let mut seen = Vec::new();
    (0..component_count as usize).all(|i| {
        let Some(component_id) = bytes.get(offset + 10 + 3 * i).copied() else {
            return false;
        };
        if seen.contains(&component_id) {
            return false;
        }
        seen.push(component_id);
        true
    })
}

fn jpeg_sof_supported(marker: u8) -> bool {
    matches!(marker, 0xc0..=0xc2)
}

fn jpeg_segment_marker_allowed(marker: u8) -> bool {
    matches!(
        marker,
        0xc0..=0xc2 | 0xc4 | 0xdb | 0xda | 0xdd | 0xe0..=0xef | 0xfe
    )
}

fn jpeg_dri_segment_valid(segment_len: usize) -> bool {
    segment_len == 4
}

fn jpeg_dqt_table_index_valid(index_byte: u8) -> bool {
    (index_byte & 0x0f) < 4
}

fn jpeg_dqt_precision_valid(index_byte: u8) -> bool {
    index_byte >> 4 == 0
}

fn jpeg_dqt_coefficient_count(index_byte: u8) -> Option<usize> {
    match index_byte >> 4 {
        0 => Some(64),
        _ => None,
    }
}

fn jpeg_dqt_coefficients_nonzero(bytes: &[u8], start: usize, count: usize) -> bool {
    bytes
        .get(start..start + count)
        .is_some_and(|values| !values.contains(&0))
}

fn jpeg_dqt_table_ids(bytes: &[u8], offset: usize, segment_len: usize) -> Option<Vec<u8>> {
    let mut remaining = segment_len.checked_sub(2)?;
    let payload_start = offset.checked_add(4)?;
    let mut consumed = 0usize;
    let mut table_ids = Vec::new();
    while remaining > 0 {
        let index_byte = bytes.get(payload_start + consumed).copied()?;
        if !jpeg_dqt_table_index_valid(index_byte) || !jpeg_dqt_precision_valid(index_byte) {
            return None;
        }
        let coefficient_count = jpeg_dqt_coefficient_count(index_byte)?;
        let table_len = coefficient_count.checked_add(1)?;
        if remaining < table_len {
            return None;
        }
        let coefficient_start = payload_start.checked_add(consumed)?.checked_add(1)?;
        if !jpeg_dqt_coefficients_nonzero(bytes, coefficient_start, coefficient_count) {
            return None;
        }
        table_ids.push(index_byte & 0x0f);
        remaining -= table_len;
        consumed += table_len;
    }
    let payload_end = payload_start.checked_add(consumed)?;
    if payload_end > bytes.len() {
        return None;
    }
    Some(table_ids)
}

fn jpeg_dht_table_index_valid(index_byte: u8, baseline: bool) -> bool {
    let tc = index_byte >> 4;
    let th = index_byte & 0x0f;
    tc <= 1 && th <= 3 && (!baseline || th <= 1)
}

fn jpeg_dht_code_tree_valid(counts: &[u8]) -> bool {
    let mut code: u32 = 0;
    for (index, &count) in counts.iter().enumerate() {
        code <<= 1;
        let Some(next_code) = code.checked_add(u32::from(count)) else {
            return false;
        };
        code = next_code;
        let Some(capacity) = 1u32.checked_shl(index as u32 + 1) else {
            return false;
        };
        if code > capacity {
            return false;
        }
    }
    true
}

fn jpeg_dht_segment_valid(bytes: &[u8], offset: usize, segment_len: usize, baseline: bool) -> bool {
    let Some(mut remaining) = segment_len.checked_sub(2) else {
        return false;
    };
    if remaining == 0 {
        return false;
    }
    let Some(payload_start) = offset.checked_add(4) else {
        return false;
    };
    let mut consumed = 0usize;
    while remaining > 0 {
        let Some(index_byte) = bytes.get(payload_start + consumed).copied() else {
            return false;
        };
        if !jpeg_dht_table_index_valid(index_byte, baseline) {
            return false;
        }
        let Some(counts_start) = payload_start.checked_add(consumed + 1) else {
            return false;
        };
        let Some(counts_end) = counts_start.checked_add(16) else {
            return false;
        };
        let Some(counts) = bytes.get(counts_start..counts_end) else {
            return false;
        };
        let code_count: u32 = counts.iter().map(|count| u32::from(*count)).sum();
        if code_count == 0 || code_count > 256 || !jpeg_dht_code_tree_valid(counts) {
            return false;
        }
        let Some(vals_end) = counts_end.checked_add(code_count as usize) else {
            return false;
        };
        let Some(vals) = bytes.get(counts_end..vals_end) else {
            return false;
        };
        let table_class = index_byte >> 4;
        if table_class == 0 && vals.iter().any(|value| *value > 15) {
            return false;
        }
        let Some(table_len) = 17usize.checked_add(code_count as usize) else {
            return false;
        };
        if remaining < table_len {
            return false;
        }
        remaining -= table_len;
        consumed += table_len;
    }
    let Some(payload_end) = payload_start.checked_add(consumed) else {
        return false;
    };
    payload_end <= bytes.len()
}

fn jpeg_dht_header_valid(bytes: &[u8], offset: usize, segment_len: usize, baseline: bool) -> bool {
    jpeg_dht_segment_valid(bytes, offset, segment_len, baseline)
}

fn jpeg_sos_selectors_valid(
    bytes: &[u8],
    offset: usize,
    component_count: u8,
    baseline: bool,
) -> bool {
    (0..component_count as usize).all(|i| {
        let Some(selector) = bytes.get(offset + 6 + 2 * i) else {
            return false;
        };
        let dc_table = selector >> 4;
        let ac_table = selector & 0x0f;
        dc_table <= 3 && ac_table <= 3 && (!baseline || (dc_table <= 1 && ac_table <= 1))
    })
}

fn jpeg_sos_scan_params_valid(
    bytes: &[u8],
    offset: usize,
    component_count: u8,
    progressive: bool,
) -> bool {
    let Some(ss) = bytes
        .get(offset + 5 + 2 * component_count as usize)
        .copied()
    else {
        return false;
    };
    let Some(se) = bytes
        .get(offset + 6 + 2 * component_count as usize)
        .copied()
    else {
        return false;
    };
    let dc_scan = ss == 0;
    ss <= 63
        && se <= 63
        && ss <= se
        && (progressive || (ss == 0 && se == 63))
        && (!progressive || !dc_scan || se == 0)
        && (dc_scan || component_count == 1)
}

fn jpeg_sos_approximation_valid(
    bytes: &[u8],
    offset: usize,
    component_count: u8,
    progressive: bool,
) -> bool {
    let Some(approximation) = bytes
        .get(offset + 7 + 2 * component_count as usize)
        .copied()
    else {
        return false;
    };
    if !progressive {
        return approximation == 0;
    }
    let ah = approximation >> 4;
    let al = approximation & 0x0f;
    ah <= 13 && al <= 13 && (ah == 0 || ah == al + 1)
}

fn jpeg_sos_component_selectors_valid(
    sof_component_ids: &[u8],
    previous_scans: &[u8],
    bytes: &[u8],
    offset: usize,
    component_count: u8,
    progressive: bool,
) -> bool {
    let mut seen = Vec::new();
    (0..component_count as usize).all(|i| {
        let Some(selector) = bytes.get(offset + 5 + 2 * i).copied() else {
            return false;
        };
        if seen.contains(&selector)
            || !sof_component_ids.contains(&selector)
            || (!progressive && previous_scans.contains(&selector))
        {
            return false;
        }
        seen.push(selector);
        true
    })
}

fn jpeg_sos_component_selector_list(
    bytes: &[u8],
    offset: usize,
    component_count: u8,
) -> Option<Vec<u8>> {
    let mut selectors = Vec::with_capacity(component_count as usize);
    for index in 0..component_count as usize {
        selectors.push(bytes.get(offset + 5 + 2 * index).copied()?);
    }
    Some(selectors)
}

fn jpeg_sos_mcu_blocks_valid(
    sof_components: &[(u8, u8, u8)],
    bytes: &[u8],
    offset: usize,
    component_count: u8,
) -> bool {
    let mut total_blocks = 0u32;
    (0..component_count as usize).all(|i| {
        let Some(component) = bytes.get(offset + 5 + 2 * i).copied() else {
            return false;
        };
        let Some((_, horizontal, vertical)) =
            sof_components.iter().find(|(id, _, _)| *id == component)
        else {
            return false;
        };
        total_blocks += u32::from(*horizontal) * u32::from(*vertical);
        true
    }) && (sof_components.len() <= 1 || total_blocks <= 10)
}

fn jpeg_sos_header_valid(
    bytes: &[u8],
    offset: usize,
    progressive: bool,
    baseline: bool,
    sof_component_ids: &[u8],
    sof_components: &[(u8, u8, u8)],
    previous_scans: &[u8],
) -> bool {
    let Some(component_count) = bytes.get(offset + 4).copied() else {
        return false;
    };
    let Some(segment_len) = jpeg_u16_be(bytes, offset + 2) else {
        return false;
    };
    if !(1..=4).contains(&component_count) {
        return false;
    }
    segment_len as usize == component_count as usize * 2 + 6
        && jpeg_sos_component_selectors_valid(
            sof_component_ids,
            previous_scans,
            bytes,
            offset,
            component_count,
            progressive,
        )
        && jpeg_sos_mcu_blocks_valid(sof_components, bytes, offset, component_count)
        && jpeg_sos_selectors_valid(bytes, offset, component_count, baseline)
        && jpeg_sos_scan_params_valid(bytes, offset, component_count, progressive)
        && jpeg_sos_approximation_valid(bytes, offset, component_count, progressive)
}

/// 外层 `None`：未找到 SOF 或前缀损坏；内层 `None`：SOF 找到但头字段非法。
fn jpeg_sof_header(bytes: &[u8]) -> Option<Option<(u32, u32)>> {
    let mut offset = 2usize;
    let mut found: Option<(u32, u32)> = None;
    let mut progressive = false;
    let mut baseline = false;
    let mut sof_component_ids: Vec<u8> = Vec::new();
    let mut sof_sampling: Vec<(u8, u8, u8)> = Vec::new();
    let mut sof_quant_selectors: Vec<u8> = Vec::new();
    let mut declared_dqt: Vec<u8> = Vec::new();
    let mut seen_sos_components: Vec<u8> = Vec::new();
    let mut sos_count: u8 = 0;
    while offset + 4 <= bytes.len() {
        if bytes[offset] != 0xff {
            return None;
        }
        let marker = bytes[offset + 1];
        if marker == 0xff {
            offset += 1;
            continue;
        }
        if marker == 0x00 {
            offset += 2;
            continue;
        }
        if marker == 0xd9 {
            break;
        }
        if (0xd0..=0xd7).contains(&marker) {
            offset += 2;
            continue;
        }
        if jpeg_sof_supported(marker) {
            if found.is_some() {
                return Some(None);
            }
            let component_count = *bytes.get(offset + 9)?;
            if !jpeg_sof_component_count_valid(component_count) {
                return Some(None);
            }
            let Some(expected_segment_len) = 8usize.checked_add(component_count as usize * 3)
            else {
                return Some(None);
            };
            let segment_len = jpeg_u16_be(bytes, offset + 2)? as usize;
            let available = bytes.len().checked_sub(offset + 2)?;
            if segment_len != expected_segment_len || segment_len > available {
                return Some(None);
            }
            if !jpeg_precision_valid(bytes, offset) {
                return Some(None);
            }
            if !jpeg_sampling_factors_valid(bytes, offset, component_count) {
                return Some(None);
            }
            if !jpeg_four_component_sampling_valid(bytes, offset, component_count) {
                return Some(None);
            }
            if !jpeg_quant_selectors_valid(bytes, offset, component_count) {
                return Some(None);
            }
            if !jpeg_sof_component_ids_valid(bytes, offset, component_count) {
                return Some(None);
            }
            let mut component_ids = Vec::with_capacity(component_count as usize);
            let mut quant_selectors = Vec::with_capacity(component_count as usize);
            let mut sampling = Vec::with_capacity(component_count as usize);
            for index in 0..component_count as usize {
                let Some(component_id) = bytes.get(offset + 10 + 3 * index).copied() else {
                    return Some(None);
                };
                let Some(sampling_byte) = bytes.get(offset + 11 + 3 * index).copied() else {
                    return Some(None);
                };
                let Some(quant_selector) = bytes.get(offset + 12 + 3 * index).copied() else {
                    return Some(None);
                };
                let horizontal = (sampling_byte >> 4) & 0x0f;
                let vertical = sampling_byte & 0x0f;
                component_ids.push(component_id);
                quant_selectors.push(quant_selector);
                sampling.push((component_id, horizontal, vertical));
            }
            let height = jpeg_u16_be(bytes, offset + 5)?;
            let width = jpeg_u16_be(bytes, offset + 7)?;
            progressive = marker == 0xc2;
            baseline = marker == 0xc0;
            sof_component_ids = component_ids;
            sof_sampling = sampling;
            sof_quant_selectors = quant_selectors;
            found = Some((width as u32, height as u32));
        } else if ((0xc0..=0xcf).contains(&marker) && marker != 0xc4)
            || matches!(marker, 0xdc | 0xde | 0xdf)
            || !jpeg_segment_marker_allowed(marker)
        {
            return Some(None);
        }
        let segment_len = jpeg_u16_be(bytes, offset + 2)? as usize;
        if segment_len < 2 {
            return Some(None);
        }
        let remaining_after_length = bytes.len().checked_sub(offset + 2)?;
        if segment_len > remaining_after_length {
            return Some(None);
        }
        if marker == 0xda {
            if sos_count >= MAX_JPEG_SCANS {
                return Some(None);
            }
            let sos_valid = found.is_some()
                && jpeg_sos_header_valid(
                    bytes,
                    offset,
                    progressive,
                    baseline,
                    &sof_component_ids,
                    &sof_sampling,
                    &seen_sos_components,
                );
            if !sos_valid {
                return Some(None);
            }
            let Some(component_count) = bytes.get(offset + 4).copied() else {
                return Some(None);
            };
            sos_count += 1;
            if let Some(selectors) =
                jpeg_sos_component_selector_list(bytes, offset, component_count)
            {
                seen_sos_components.extend(selectors);
            }
        }
        if marker == 0xdd && !jpeg_dri_segment_valid(segment_len) {
            return Some(None);
        }
        if marker == 0xdb {
            match jpeg_dqt_table_ids(bytes, offset, segment_len) {
                Some(table_ids) => declared_dqt.extend(table_ids),
                None => return Some(None),
            }
        }
        if marker == 0xc4 && !jpeg_dht_header_valid(bytes, offset, segment_len, baseline) {
            return Some(None);
        }
        let next = offset
            .checked_add(2)
            .and_then(|v| v.checked_add(segment_len))?;
        if next <= offset || next > bytes.len() {
            return None;
        }
        offset = next;
    }
    if found.is_some()
        && !declared_dqt.is_empty()
        && !sof_quant_selectors
            .iter()
            .all(|selector| declared_dqt.contains(selector))
    {
        return Some(None);
    }
    found.map(Some)
}

fn jpeg_dimensions_within_limits(bytes: &[u8]) -> bool {
    match jpeg_sof_header(bytes) {
        None => true,
        Some(None) => false,
        Some(Some((width, height))) => {
            width != 0 && height != 0 && dimensions_within_limits(width, height)
        }
    }
}

fn gif_declared_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.len() < 10 {
        return None;
    }
    let width = u16::from_le_bytes(bytes[6..8].try_into().ok()?) as u32;
    let height = u16::from_le_bytes(bytes[8..10].try_into().ok()?) as u32;
    Some((width, height))
}

fn gif_dimensions_within_limits(bytes: &[u8]) -> bool {
    match gif_declared_dimensions(bytes) {
        None => true,
        Some((width, height)) => dimensions_within_limits(width, height),
    }
}

fn gif_global_color_table_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 13 {
        return true;
    }
    let packed = bytes[10];
    if packed & 0x80 == 0 {
        return true;
    }
    let entries = 1u32 << ((packed & 0x07) + 1);
    let Some(palette_len) = entries.checked_mul(3) else {
        return false;
    };
    bytes.len() >= 13 + palette_len as usize && u32::from(bytes[11]) < entries
}

fn webp_u24(bytes: &[u8], offset: usize) -> u32 {
    bytes[offset] as u32 + ((bytes[offset + 1] as u32) << 8) + ((bytes[offset + 2] as u32) << 16)
}

fn webp_riff_size(bytes: &[u8]) -> Option<u32> {
    if bytes.len() < 12 {
        return None;
    }
    Some(u32::from_le_bytes(bytes[4..8].try_into().ok()?))
}

fn webp_riff_header_valid(bytes: &[u8]) -> bool {
    match webp_riff_size(bytes) {
        None => true,
        Some(size) => {
            let available = u32::try_from(bytes.len().saturating_sub(8)).unwrap_or(u32::MAX);
            size >= 4 && size % 2 == 0 && size <= available
        }
    }
}

fn webp_minimum_riff_size(chunk_size: u32) -> Option<u32> {
    let padded_chunk_size = chunk_size.checked_add(chunk_size & 1)?;
    12u32.checked_add(padded_chunk_size)
}

fn webp_chunk_padding_valid(bytes: &[u8], chunk_size: u32) -> bool {
    if chunk_size.is_multiple_of(2) {
        return true;
    }
    let Ok(payload_start) = usize::try_from(chunk_size) else {
        return false;
    };
    let Some(padding_start) = payload_start.checked_add(20) else {
        return false;
    };
    bytes.get(padding_start).is_none_or(|padding| *padding == 0)
}

/// 外层 `None`：未知 chunk 或前缀不足；内层 `None`：已知 WebP 头字段非法。
fn webp_declared_dimensions(bytes: &[u8]) -> Option<Option<(u32, u32)>> {
    if bytes.len() < 30 {
        return None;
    }
    let riff_size = webp_riff_size(bytes)?;
    if !webp_riff_header_valid(bytes) {
        return Some(None);
    }
    let chunk = &bytes[12..16];
    if chunk == b"VP8 " {
        let chunk_size = u32::from_le_bytes(bytes[16..20].try_into().ok()?);
        let Some(minimum_riff_size) = webp_minimum_riff_size(chunk_size) else {
            return Some(None);
        };
        if riff_size < minimum_riff_size {
            return Some(None);
        }
        let data_len = bytes.len().saturating_sub(20);
        if chunk_size < 10
            || chunk_size as usize > data_len
            || !webp_chunk_padding_valid(bytes, chunk_size)
        {
            return Some(None);
        }
        let frame_tag =
            u32::from(bytes[20]) | (u32::from(bytes[21]) << 8) | (u32::from(bytes[22]) << 16);
        let first_partition_size = (frame_tag >> 5) & 0x7ffff;
        if (bytes[20] & 1) != 0
            || ((bytes[20] >> 1) & 0x07) > 3
            || (frame_tag >> 4) & 1 == 0
            || first_partition_size > chunk_size - 10
            || bytes[23..26] != [0x9d, 0x01, 0x2a]
        {
            return Some(None);
        }
        let width = u16::from_le_bytes(bytes[26..28].try_into().ok()?) as u32 & 0x3fff;
        let height = u16::from_le_bytes(bytes[28..30].try_into().ok()?) as u32 & 0x3fff;
        Some(Some((width, height)))
    } else if chunk == b"VP8L" {
        let chunk_size = u32::from_le_bytes(bytes[16..20].try_into().ok()?);
        let Some(minimum_riff_size) = webp_minimum_riff_size(chunk_size) else {
            return Some(None);
        };
        if riff_size < minimum_riff_size {
            return Some(None);
        }
        let data_len = bytes.len().saturating_sub(20);
        if chunk_size < 5
            || chunk_size as usize > data_len
            || !webp_chunk_padding_valid(bytes, chunk_size)
        {
            return Some(None);
        }
        if bytes[20] != 0x2f {
            return Some(None);
        }
        let bits = u32::from_le_bytes(bytes[21..25].try_into().ok()?);
        if (bits >> 29) & 0b111 != 0 {
            return Some(None);
        }
        Some(Some(((bits & 0x3fff) + 1, ((bits >> 14) & 0x3fff) + 1)))
    } else if chunk == b"VP8X" {
        let chunk_size = u32::from_le_bytes(bytes[16..20].try_into().ok()?);
        let Some(minimum_riff_size) = webp_minimum_riff_size(chunk_size) else {
            return Some(None);
        };
        if riff_size < minimum_riff_size {
            return Some(None);
        }
        if chunk_size != 10 {
            return Some(None);
        }
        let flags = bytes[20];
        // 保留位为 top 2 bits 与 bit 0；0x02/0x04/0x08/0x10/0x20 是功能位。
        if flags & 0b1100_0001 != 0 || bytes[21] != 0 || bytes[22] != 0 || bytes[23] != 0 {
            return Some(None);
        }
        Some(Some((webp_u24(bytes, 24) + 1, webp_u24(bytes, 27) + 1)))
    } else {
        None
    }
}

fn webp_dimensions_within_limits(bytes: &[u8]) -> bool {
    match webp_declared_dimensions(bytes) {
        None => true,
        Some(None) => false,
        Some(Some((width, height))) => {
            width != 0 && height != 0 && dimensions_within_limits(width, height)
        }
    }
}

/// 扩展格式的 `VP8X` 容器头在一个 RIFF 文件里只能出现一次；遍历 chunk 序列，
/// 第二次出现 `VP8X` 即拒绝。遍历遇到越界或非法长度时停止，按既有短前缀口径保守放行。
fn webp_vp8x_unique(bytes: &[u8]) -> bool {
    let mut offset = 12usize;
    let mut vp8x_count = 0u32;
    while offset + 8 <= bytes.len() {
        let fourcc = &bytes[offset..offset + 4];
        let Ok(size_bytes) = bytes[offset + 4..offset + 8].try_into() else {
            return true;
        };
        let size = u32::from_le_bytes(size_bytes);
        if fourcc == b"VP8X" {
            vp8x_count += 1;
            if vp8x_count > 1 {
                return false;
            }
        }
        let Some(payload_padded) = size.checked_add(size & 1) else {
            return true;
        };
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(payload_padded as usize))
        else {
            return true;
        };
        if next <= offset || next > bytes.len() {
            return true;
        }
        offset = next;
    }
    true
}

/// 读取顶层 `VP8 ` 帧头声明的宽高；负载不足或 start code 非法返回 `None`。
fn webp_vp8_frame_dim(payload: &[u8]) -> Option<(u32, u32)> {
    if payload.len() < 10 {
        return None;
    }
    if payload[3..6] != [0x9d, 0x01, 0x2a] {
        return None;
    }
    let width = u16::from_le_bytes(payload[6..8].try_into().ok()?) as u32 & 0x3fff;
    let height = u16::from_le_bytes(payload[8..10].try_into().ok()?) as u32 & 0x3fff;
    Some((width, height))
}

/// 读取顶层 `VP8L` 头声明的宽高；签名 / 版本位非法或负载不足返回 `None`。
fn webp_vp8l_frame_dim(payload: &[u8]) -> Option<(u32, u32)> {
    if payload.len() < 5 || payload[0] != 0x2f {
        return None;
    }
    let bits = u32::from_le_bytes(payload[1..5].try_into().ok()?);
    if (bits >> 29) & 0b111 != 0 {
        return None;
    }
    Some(((bits & 0x3fff) + 1, ((bits >> 14) & 0x3fff) + 1))
}

/// 存在 `VP8X` 画布头时，顶层位流 chunk（`VP8 `/`VP8L`）声明的帧尺寸必须与画布一致；
/// 遍历找不到顶层位流 chunk 或负载不可读时保守放行，动画 `ANMF` 帧不在本闸范围。
fn webp_frame_matches_canvas(bytes: &[u8]) -> bool {
    if bytes.len() < 30 || &bytes[12..16] != b"VP8X" {
        return true;
    }
    let canvas = (webp_u24(bytes, 24) + 1, webp_u24(bytes, 27) + 1);
    let mut offset = 30usize;
    while offset + 8 <= bytes.len() {
        let fourcc = &bytes[offset..offset + 4];
        let Ok(size_bytes) = bytes[offset + 4..offset + 8].try_into() else {
            return true;
        };
        let size = u32::from_le_bytes(size_bytes);
        let payload_start = offset + 8;
        if fourcc == b"VP8 " || fourcc == b"VP8L" {
            let Some(payload_end) = payload_start.checked_add(size as usize) else {
                return true;
            };
            let Some(payload) = bytes.get(payload_start..payload_end) else {
                return true;
            };
            let frame = if fourcc == b"VP8 " {
                webp_vp8_frame_dim(payload)
            } else {
                webp_vp8l_frame_dim(payload)
            };
            return match frame {
                Some(frame) => frame == canvas,
                None => true,
            };
        }
        let Some(payload_padded) = size.checked_add(size & 1) else {
            return true;
        };
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(payload_padded as usize))
        else {
            return true;
        };
        if next <= offset || next > bytes.len() {
            return true;
        }
        offset = next;
    }
    true
}

/// `ALPH` 副 chunk 只在 `VP8X` alpha 标志（bit 4）置位时出现，不能与 `VP8L` 位流共存；
/// alpha 标志置位后必须先见到 `ALPH`，再出现 `VP8 ` 才合法；`ALPH` 不能为空且压缩方法只取 0/1。
/// 遍历越界、长度溢出或前缀不足时保守放行，动画 `ANMF` 路径不在本闸范围。
fn webp_alpha_chunk_valid(bytes: &[u8]) -> bool {
    if bytes.len() < 12 || &bytes[..4] != b"RIFF" || &bytes[8..12] != b"WEBP" {
        return true;
    }
    let alpha_flagged = bytes.len() >= 30 && &bytes[12..16] == b"VP8X" && (bytes[20] & 0x10) != 0;
    let mut offset = 12usize;
    let mut seen_alph = false;
    while offset + 8 <= bytes.len() {
        let fourcc = &bytes[offset..offset + 4];
        let Ok(size_bytes) = bytes[offset + 4..offset + 8].try_into() else {
            return true;
        };
        let size = u32::from_le_bytes(size_bytes);
        if fourcc == b"ALPH" {
            // 扩展格式只允许一个 ALPH：Go 首见后即把 wantAlpha 置 false，第二个 ALPH
            // 命中 !wantAlpha 返回 errInvalidFormat。
            if seen_alph {
                return false;
            }
            if !alpha_flagged {
                return false;
            }
            // ALPH 首字节为 Rsv/P/F/C 标志位，Go 先 ReadFull 该字节，空 chunk 即畸形；
            // Compression(C，低 2 位) 只允许 0(无压缩)/1(lossless)，其余按 Go readAlpha 默认分支拒绝。
            // P(预处理) 为提示位、F(过滤) 四种取值全接受，Rsv 读者须忽略，均不拒绝。
            if size == 0 {
                return false;
            }
            if let Some(&flag) = bytes.get(offset + 8) {
                if (flag & 0x03) > 1 {
                    return false;
                }
            }
            seen_alph = true;
        } else if (fourcc == b"VP8L" && seen_alph)
            || (fourcc == b"VP8 " && alpha_flagged && !seen_alph)
        {
            return false;
        }
        let Some(payload_padded) = size.checked_add(size & 1) else {
            return true;
        };
        let Some(next) = offset
            .checked_add(8)
            .and_then(|v| v.checked_add(payload_padded as usize))
        else {
            return true;
        };
        if next <= offset || next > bytes.len() {
            return true;
        }
        offset = next;
    }
    true
}

fn png_has_actl_before_idat(bytes: &[u8]) -> bool {
    let mut offset = 33;
    while offset + 8 <= bytes.len() {
        let chunk_len = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let kind = &bytes[offset + 4..offset + 8];
        if kind == b"acTL" {
            return true;
        }
        if kind == b"IDAT" {
            return false;
        }
        let Some(next) = offset.checked_add(8).and_then(|v| v.checked_add(chunk_len)) else {
            return false;
        };
        let Some(next) = next.checked_add(4) else {
            return false;
        };
        if next <= offset || next > bytes.len() {
            return false;
        }
        offset = next;
    }
    false
}

fn bmp_declared_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.len() < 26 {
        return None;
    }
    let dib_header_size = u32::from_le_bytes(bytes[14..18].try_into().ok()?);
    match dib_header_size {
        12 => Some((
            u16::from_le_bytes(bytes[18..20].try_into().ok()?) as u32,
            u16::from_le_bytes(bytes[20..22].try_into().ok()?) as u32,
        )),
        40 | 108 | 124 => {
            let width = i32::from_le_bytes(bytes[18..22].try_into().ok()?);
            let height = i32::from_le_bytes(bytes[22..26].try_into().ok()?);
            if width < 0 {
                return None;
            }
            Some((width as u32, height.unsigned_abs()))
        }
        _ => None,
    }
}

fn bmp_dimensions_within_limits(bytes: &[u8]) -> bool {
    match bmp_declared_dimensions(bytes) {
        None => true,
        Some((width, height)) => {
            width != 0 && height != 0 && dimensions_within_limits(width, height)
        }
    }
}

fn bmp_compression_valid(bytes: &[u8], dib_header_size: u32, bit_depth: u16) -> bool {
    if dib_header_size == 12 || bytes.len() < 34 {
        return true;
    }
    let Ok(compression_bytes) = bytes[30..34].try_into() else {
        return false;
    };
    let compression = u32::from_le_bytes(compression_bytes);
    if !(0..=5).contains(&compression) {
        return false;
    }
    match compression {
        0 => true,
        1 => bit_depth == 8,
        2 => bit_depth == 4,
        3 => matches!(bit_depth, 16 | 32),
        _ => true,
    }
}

/// 自上而下 DIB（负 `biHeight`）按 Microsoft 口径只允许 `BI_RGB` 或 `BI_BITFIELDS`。
fn bmp_top_down_compression_valid(bytes: &[u8], dib_header_size: u32, compression: u32) -> bool {
    if dib_header_size == 12 || bytes.len() < 26 {
        return true;
    }
    let Ok(height_bytes) = bytes[22..26].try_into() else {
        return false;
    };
    let height = i32::from_le_bytes(height_bytes);
    height >= 0 || matches!(compression, 0 | 3)
}

fn bmp_color_used_valid(bytes: &[u8], bit_depth: u16) -> bool {
    if bytes.len() < 50 {
        return true;
    }
    let Ok(color_used_bytes) = bytes[46..50].try_into() else {
        return false;
    };
    let color_used = u32::from_le_bytes(color_used_bytes);
    match bit_depth {
        1 | 2 | 4 | 8 => color_used <= u32::from(1u16 << bit_depth),
        24 | 32 => color_used <= 256,
        _ => true,
    }
}

fn bmp_palette_offset_valid(
    bytes: &[u8],
    dib_header_size: u32,
    bit_depth: u16,
    compression: u32,
) -> bool {
    if dib_header_size == 12 || compression != 0 || bytes.len() < 50 {
        return true;
    }
    let Ok(pixel_offset_bytes) = bytes[10..14].try_into() else {
        return false;
    };
    let Ok(color_used_bytes) = bytes[46..50].try_into() else {
        return false;
    };
    let pixel_offset = u32::from_le_bytes(pixel_offset_bytes);
    let color_used = u32::from_le_bytes(color_used_bytes);
    let palette_entries = match bit_depth {
        1 | 2 | 4 | 8 if color_used == 0 => u32::from(1u16 << bit_depth),
        1 | 2 | 4 | 8 | 16 | 24 | 32 => color_used,
        _ => return false,
    };
    let Some(palette_size) = palette_entries.checked_mul(4) else {
        return false;
    };
    let Some(header_end) = dib_header_size.checked_add(14) else {
        return false;
    };
    let Some(expected_offset) = header_end.checked_add(palette_size) else {
        return false;
    };
    pixel_offset == expected_offset
}

/// `BI_BITFIELDS` 在 40 字节头后紧跟三个 DWORD 掩码；V4/V5 掩码已在扩展头内。
fn bmp_bitfields_offset_valid(bytes: &[u8], dib_header_size: u32, compression: u32) -> bool {
    if dib_header_size == 12 || compression != 3 {
        return true;
    }
    let Ok(pixel_offset_bytes) = bytes[10..14].try_into() else {
        return false;
    };
    let pixel_offset = u32::from_le_bytes(pixel_offset_bytes);
    let Some(header_end) = dib_header_size.checked_add(14) else {
        return false;
    };
    let mask_end = match dib_header_size {
        40 => header_end.checked_add(12),
        _ => Some(header_end),
    };
    let Some(mask_end) = mask_end else {
        return false;
    };
    pixel_offset >= mask_end
}

/// DIB 头段本身必须完整可读：前缀至少 14 字节文件头 + infoLen 字节 DIB 头；
/// 截断的头段按畸形拒绝，对齐成熟解码器先读完整个头段再解释字段的口径。
fn bmp_dib_header_prefix_valid(bytes: &[u8], dib_header_size: u32) -> bool {
    let Some(header_end) = dib_header_size.checked_add(14) else {
        return false;
    };
    u32::try_from(bytes.len()).unwrap_or(u32::MAX) >= header_end
}

/// `BI_BITFIELDS` 掩码必须落在可读前缀内：40 字节头后紧跟三个 DWORD 掩码，
/// V4/V5 掩码位于扩展头内，头段本身必须完整；前缀不足时拒绝，不按掩码缺失保守放行。
fn bmp_bitfields_prefix_valid(bytes: &[u8], dib_header_size: u32, compression: u32) -> bool {
    if dib_header_size == 12 || compression != 3 {
        return true;
    }
    let Some(header_end) = dib_header_size.checked_add(14) else {
        return false;
    };
    let Some(required_prefix) = (match dib_header_size {
        40 => header_end.checked_add(12),
        _ => Some(header_end),
    }) else {
        return false;
    };
    let declared_len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
    declared_len >= required_prefix
}

fn bmp_mask_is_contiguous(mask: u32) -> bool {
    if mask == 0 {
        return true;
    }
    let low = mask.trailing_zeros();
    let high = 31 - mask.leading_zeros();
    let span = high - low + 1;
    match (1u32).checked_shl(span) {
        Some(ones) => mask == (ones - 1) << low,
        None => mask == u32::MAX,
    }
}

/// 读取 BITFIELDS 的 RGB 掩码；40 字节头后接在 `bmiColors`，V4/V5 掩码位于扩展头内。
fn bmp_bitfields_masks(
    bytes: &[u8],
    dib_header_size: u32,
    compression: u32,
) -> Option<(u32, u32, u32)> {
    if dib_header_size == 12 || compression != 3 {
        return None;
    }
    let (red_off, green_off, blue_off, prefix_len) = match dib_header_size {
        40 => (54, 58, 62, 66),
        108 | 124 => (58, 62, 66, 70),
        _ => return None,
    };
    if bytes.len() < prefix_len {
        return None;
    }
    let red = u32::from_le_bytes(bytes[red_off..red_off + 4].try_into().unwrap());
    let green = u32::from_le_bytes(bytes[green_off..green_off + 4].try_into().unwrap());
    let blue = u32::from_le_bytes(bytes[blue_off..blue_off + 4].try_into().unwrap());
    Some((red, green, blue))
}

/// RGB 掩码不得互相占用同一像素位；前缀不足时仍按头结构保守放行。
fn bmp_bitfields_masks_disjoint(bytes: &[u8], dib_header_size: u32, compression: u32) -> bool {
    let Some((red, green, blue)) = bmp_bitfields_masks(bytes, dib_header_size, compression) else {
        return true;
    };
    red & green == 0 && red & blue == 0 && green & blue == 0
}

/// 单个颜色 / alpha 掩码占用的位必须连续；未使用的零掩码放行。
fn bmp_bitfields_masks_contiguous(bytes: &[u8], dib_header_size: u32, compression: u32) -> bool {
    let Some((red, green, blue)) = bmp_bitfields_masks(bytes, dib_header_size, compression) else {
        return true;
    };
    let Some(alpha) = bmp_v4_v5_alpha_mask(bytes, dib_header_size, compression) else {
        return bmp_mask_is_contiguous(red)
            && bmp_mask_is_contiguous(green)
            && bmp_mask_is_contiguous(blue);
    };
    bmp_mask_is_contiguous(red)
        && bmp_mask_is_contiguous(green)
        && bmp_mask_is_contiguous(blue)
        && bmp_mask_is_contiguous(alpha)
}

/// V4/V5 的 alpha 掩码位于扩展头内；40 字节标准头没有独立 alpha 掩码字段。
fn bmp_v4_v5_alpha_mask(bytes: &[u8], dib_header_size: u32, compression: u32) -> Option<u32> {
    if (dib_header_size != 108 && dib_header_size != 124) || compression != 3 || bytes.len() < 74 {
        return None;
    }
    Some(u32::from_le_bytes(bytes[70..74].try_into().unwrap()))
}

/// alpha 分量掩码不得与红 / 绿 / 蓝分量掩码占用同一像素位；前缀不足时保守放行。
fn bmp_bitfields_alpha_disjoint_rgb(bytes: &[u8], dib_header_size: u32, compression: u32) -> bool {
    let Some((red, green, blue)) = bmp_bitfields_masks(bytes, dib_header_size, compression) else {
        return true;
    };
    let Some(alpha) = bmp_v4_v5_alpha_mask(bytes, dib_header_size, compression) else {
        return true;
    };
    alpha & red == 0 && alpha & green == 0 && alpha & blue == 0
}

/// 16 bpp 像素是 `WORD`，RGB / alpha 掩码不得引用 16 位以上的不存在像素位；32 bpp 不做该上界限制。
fn bmp_bitfields_masks_within_pixel_bits(
    bytes: &[u8],
    dib_header_size: u32,
    compression: u32,
    bit_depth: u16,
) -> bool {
    let Some((red, green, blue)) = bmp_bitfields_masks(bytes, dib_header_size, compression) else {
        return true;
    };
    let Some(limit) = (match bit_depth {
        16 => Some(0xffff),
        32 => None,
        _ => return true,
    }) else {
        return true;
    };
    let Some(alpha) = bmp_v4_v5_alpha_mask(bytes, dib_header_size, compression) else {
        return red <= limit && green <= limit && blue <= limit;
    };
    red <= limit && green <= limit && blue <= limit && alpha <= limit
}

/// BMP 只核对文件头保留位、DIB 头大小、像素偏移、平面数、位深、压缩代码、非负宽度与声明宽高，不验证像素或压缩负载。
fn looks_like_bmp(bytes: &[u8]) -> bool {
    if bytes.len() < 26 || !bytes.starts_with(b"BM") || bytes[6..10] != [0, 0, 0, 0] {
        return false;
    }
    let file_size = u32::from_le_bytes(bytes[2..6].try_into().unwrap());
    let pixel_offset = u32::from_le_bytes(bytes[10..14].try_into().unwrap());
    let dib_header_size = u32::from_le_bytes(bytes[14..18].try_into().unwrap());
    if file_size != 0 && file_size < 26 {
        return false;
    }
    let Some(dib_header_end) = dib_header_size.checked_add(14) else {
        return false;
    };
    if pixel_offset < dib_header_end {
        return false;
    }
    if file_size != 0 && pixel_offset >= file_size {
        return false;
    }
    let bit_depth = match dib_header_size {
        12 => u16::from_le_bytes(bytes[24..26].try_into().unwrap()),
        40 | 108 | 124 => {
            if bytes.len() < 30 {
                return false;
            }
            u16::from_le_bytes(bytes[28..30].try_into().unwrap())
        }
        _ => return false,
    };
    let planes = match dib_header_size {
        12 => u16::from_le_bytes(bytes[22..24].try_into().unwrap()),
        40 | 108 | 124 => {
            let width = i32::from_le_bytes(bytes[18..22].try_into().unwrap());
            if width < 0 {
                return false;
            }
            u16::from_le_bytes(bytes[26..28].try_into().unwrap())
        }
        _ => return false,
    };
    let valid_bit_depth = match dib_header_size {
        12 => matches!(bit_depth, 1 | 4 | 8 | 24),
        40 | 108 | 124 => matches!(bit_depth, 1 | 2 | 4 | 8 | 16 | 24 | 32),
        _ => false,
    };
    let compression = if dib_header_size == 12 || bytes.len() < 34 {
        0
    } else {
        u32::from_le_bytes(bytes[30..34].try_into().unwrap())
    };
    planes == 1
        && valid_bit_depth
        && bmp_dib_header_prefix_valid(bytes, dib_header_size)
        && bmp_compression_valid(bytes, dib_header_size, bit_depth)
        && bmp_top_down_compression_valid(bytes, dib_header_size, compression)
        && bmp_color_used_valid(bytes, bit_depth)
        && bmp_palette_offset_valid(bytes, dib_header_size, bit_depth, compression)
        && bmp_bitfields_offset_valid(bytes, dib_header_size, compression)
        && bmp_bitfields_prefix_valid(bytes, dib_header_size, compression)
        && bmp_bitfields_masks_disjoint(bytes, dib_header_size, compression)
        && bmp_bitfields_masks_contiguous(bytes, dib_header_size, compression)
        && bmp_bitfields_alpha_disjoint_rgb(bytes, dib_header_size, compression)
        && bmp_bitfields_masks_within_pixel_bits(bytes, dib_header_size, compression, bit_depth)
        && bmp_dimensions_within_limits(bytes)
}

/// 只识别常见文件签名，不验证完整图片结构、像素或动画策略。
fn detected_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&[0xff, 0xd8, 0xff])
        && !(bytes.len() >= 4 && bytes[3] == 0xf7)
        && jpeg_dimensions_within_limits(bytes)
    {
        Some("image/jpeg")
    } else if looks_like_png(bytes) {
        Some("image/png")
    } else if (bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a"))
        && gif_dimensions_within_limits(bytes)
        && gif_global_color_table_valid(bytes)
    {
        Some("image/gif")
    } else if bytes.len() >= 12
        && &bytes[..4] == b"RIFF"
        && &bytes[8..12] == b"WEBP"
        && webp_vp8x_unique(bytes)
        && webp_frame_matches_canvas(bytes)
        && webp_alpha_chunk_valid(bytes)
        && webp_dimensions_within_limits(bytes)
    {
        Some("image/webp")
    } else if looks_like_bmp(bytes) {
        Some("image/bmp")
    } else {
        None
    }
}

/// 只接受可解码后再按标准编码回写仍逐字相同的 canonical base64。
fn decode_canonical_base64(data: &str) -> Option<Vec<u8>> {
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine as _;

    let bytes = STANDARD.decode(data).ok()?;
    if STANDARD.encode(&bytes) == data {
        Some(bytes)
    } else {
        None
    }
}

fn image_bytes_within_limits(bytes_len: usize, aggregate_len: usize) -> bool {
    bytes_len <= MAX_IMAGE_BYTES && aggregate_len <= MAX_MESSAGE_IMAGE_BYTES
}

/// HTTP 入口接受标准 base64；对能识别声明或文件头的常见格式，要求二者一致。
/// 校验通过后，可识别格式统一写回规范 MIME（小写、去参数、`jpg` 归一为 `jpeg`），
/// 避免只用于比较的归一化没有进入账本和模型出站请求。未知格式保持原字符串。
fn normalize_http_images(images: &mut [ImagePart]) -> bool {
    let mut aggregate_bytes: usize = 0;
    for image in images {
        if image.data_b64.is_empty() || image.mime_type.trim().is_empty() {
            return false;
        }
        let (base, parameters) = image
            .mime_type
            .split_once(';')
            .unwrap_or((&image.mime_type, ""));
        let mime_base = base.trim().to_ascii_lowercase();
        let Some(("image", subtype)) = mime_base.split_once('/') else {
            return false;
        };
        if !is_http_token(subtype) || !valid_mime_parameters(parameters) {
            return false;
        }
        let Some(bytes) = decode_canonical_base64(&image.data_b64) else {
            return false;
        };
        let Some(next_aggregate) = aggregate_bytes.checked_add(bytes.len()) else {
            return false;
        };
        if !image_bytes_within_limits(bytes.len(), next_aggregate) {
            return false;
        }
        aggregate_bytes = next_aggregate;
        match (
            known_image_mime(&image.mime_type),
            detected_image_mime(&bytes),
        ) {
            (None, None) => {}
            (Some(declared), Some(detected)) if declared == detected => {
                image.mime_type = detected.to_owned();
            }
            _ => return false,
        }
    }
    true
}

/// 幂等回放只需要 request_id；其它字段在确认是新提交前不做类型 / 必填校验。
#[derive(Debug, Deserialize)]
struct RequestIdOnly {
    #[serde(default)]
    request_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum AudienceWire {
    Flag(String),
    Persona { persona: String },
}

/// `POST /v1/withdraw` 请求体：单条 `request_id` 或 `{"all":true}` 批量清空排队。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WithdrawBody {
    #[serde(default)]
    request_id: Option<String>,
    #[serde(default)]
    all: Option<bool>,
}

/// `POST /v1/cancel` 无业务参数；空体或空对象合法，未来参数必须先进入协议字段。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CancelBody {}

fn map_mode(value: &str) -> Result<QueueMode, String> {
    Ok(match value {
        "follow_up" => QueueMode::FollowUp,
        "steer" => QueueMode::Steer,
        other => return Err(format!("未知 mode：{other}")),
    })
}

fn map_audience(value: AudienceWire) -> Result<Audience, String> {
    match value {
        AudienceWire::Flag(flag) => parse_audience_flag(&flag),
        AudienceWire::Persona { persona: id } => persona(&id),
    }
}

/// 任务 input 是 kind 自己解释的不可变 JSON；agent-drain 的图片在创建时复用
/// `/v1/turns` 的数量、base64、MIME、字节预算与文件头校验，并把规范 MIME 写回。
fn normalize_agent_drain_images(input: &mut serde_json::Value) -> Result<(), String> {
    let Some(value) = input.get_mut("images") else {
        return Ok(());
    };
    let raw: Vec<HttpImagePart> = serde_json::from_value(value.clone()).map_err(|error| {
        format!("invalid_task_input: agent-drain input.images 元素非法：{error}")
    })?;
    if raw.len() > MAX_IMAGES_PER_MESSAGE {
        return Err(format!(
            "invalid_task_input: images 数量不能超过 {MAX_IMAGES_PER_MESSAGE}"
        ));
    }
    let mut images: Vec<ImagePart> = raw.into_iter().map(ImagePart::from).collect();
    if !normalize_http_images(&mut images) {
        return Err(
            "invalid_task_input: images 的 data_b64 必须是非空标准 base64，且常见图片格式与文件头一致"
                .to_string(),
        );
    }
    *value = serde_json::to_value(images)
        .map_err(|error| format!("invalid_task_input: images 序列化失败：{error}"))?;
    Ok(())
}

/// 解析一个 Content-Length 字段；允许标准为兼容代理而重复的相同十进制值，
/// 但拒绝正负号、空项、溢出以及同一字段内不一致的逗号列表。
fn parse_content_length(value: &str) -> Option<usize> {
    let mut expected = None;
    for part in value.split(',') {
        let part = part.trim();
        if part.is_empty() || !part.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let length = part.parse::<usize>().ok()?;
        if let Some(previous) = expected {
            if previous != length {
                return None;
            }
        } else {
            expected = Some(length);
        }
    }
    expected
}

fn is_http_token(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn valid_mime_quoted_parameter(inner: &str) -> bool {
    let mut escaped = false;
    for byte in inner.bytes() {
        if escaped {
            if !(byte == b'\t' || byte == b' ' || (0x21..=0x7e).contains(&byte) || byte >= 0x80) {
                return false;
            }
            escaped = false;
            continue;
        }
        match byte {
            b'\\' => escaped = true,
            b'"' => return false,
            b'\t' | b' ' | 0x21 | 0x23..=0x5b | 0x5d..=0x7e | 0x80..=0xff => {}
            _ => return false,
        }
    }
    !escaped
}

fn split_mime_parameters(parameters: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut in_quote = false;
    let mut escaped = false;
    for (index, byte) in parameters.bytes().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        match byte {
            b'\\' if in_quote => escaped = true,
            b'"' => in_quote = !in_quote,
            b';' if !in_quote => {
                parts.push(&parameters[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    parts.push(&parameters[start..]);
    parts
}

/// RFC 9110：参数名为 token；参数值为 token 或合法 quoted-string。这里只做语法校验，
/// 不解码 quoted-string，也不解释参数语义。
fn valid_mime_parameters(parameters: &str) -> bool {
    if parameters.is_empty() {
        return true;
    }
    for part in split_mime_parameters(parameters) {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let Some((name, value)) = part.split_once('=') else {
            return false;
        };
        if !is_http_token(name.trim_start()) {
            return false;
        }
        if value.is_empty() {
            return false;
        }
        if let Some(quoted) = value.strip_prefix('"') {
            if quoted.len() < 2 || !quoted.ends_with('"') {
                return false;
            }
            if !valid_mime_quoted_parameter(&quoted[..quoted.len() - 1]) {
                return false;
            }
        } else if !is_http_token(value) {
            return false;
        }
    }
    true
}

/// RFC 9110 §5.5：field-value 只允许 SP / HTAB、VCHAR 与 obs-text。
/// 本项目选择拒绝其他控制字节（包括 DEL），而不是事后替换或继续传给具体字段解析器。
fn is_valid_field_value(value: &str) -> bool {
    value.bytes().all(|byte| {
        byte == b'\t'
            || byte == b' '
            || (0x21..=0x7e).contains(&byte)
            || (0x80..=0xff).contains(&byte)
    })
}

/// RFC 9112 §2.3：HTTP-version = HTTP-name "/" DIGIT "." DIGIT，且名称区分大小写。
fn parse_http_version(value: &str) -> Option<(u8, u8)> {
    let digits = value.strip_prefix("HTTP/")?.as_bytes();
    if digits.len() != 3 || digits[1] != b'.' {
        return None;
    }
    if !digits[0].is_ascii_digit() || !digits[2].is_ascii_digit() {
        return None;
    }
    Some((digits[0] - b'0', digits[2] - b'0'))
}

fn is_reg_name(host: &str) -> bool {
    let bytes = host.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    let mut i = 0;
    while i < bytes.len() {
        let byte = bytes[i];
        if byte == b'%' {
            let Some(encoded) = bytes.get(i + 1..i + 3) else {
                return false;
            };
            if !encoded.iter().all(u8::is_ascii_hexdigit) {
                return false;
            }
            i += 3;
            continue;
        }
        let allowed = byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'-' | b'.'
                    | b'_'
                    | b'~'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
            );
        if !allowed {
            return false;
        }
        i += 1;
    }
    true
}

fn is_ipv_future(literal: &str) -> bool {
    let Some(version) = literal.strip_prefix(['v', 'V']) else {
        return false;
    };
    let Some((version, tail)) = version.split_once('.') else {
        return false;
    };
    !version.is_empty()
        && version.bytes().all(|byte| byte.is_ascii_hexdigit())
        && !tail.is_empty()
        && tail.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'-' | b'.'
                        | b'_'
                        | b'~'
                        | b'!'
                        | b'$'
                        | b'&'
                        | b'\''
                        | b'('
                        | b')'
                        | b'*'
                        | b'+'
                        | b','
                        | b';'
                        | b'='
                        | b':'
                )
        })
}

/// RFC 3986 §3.2.2 的 uri-host，外加可选的 `:port`。HTTP 的 authority 不允许
/// userinfo；本服务也不把 Host 当作 DNS 名称解析或转发地址。TCP 端口仍是
/// 16 位端口号，非空端口必须能解析为 `u16`。
fn is_valid_host_authority(value: &str) -> bool {
    let value = value.trim_matches([' ', '\t']);
    let (valid_host, port) = if let Some(rest) = value.strip_prefix('[') {
        let Some(end) = rest.find(']') else {
            return false;
        };
        let literal = &rest[..end];
        let suffix = &rest[end + 1..];
        let port = if suffix.is_empty() {
            None
        } else {
            let Some(port) = suffix.strip_prefix(':') else {
                return false;
            };
            Some(port)
        };
        let valid_literal = literal.parse::<std::net::Ipv6Addr>().is_ok() || is_ipv_future(literal);
        (valid_literal, port)
    } else {
        if value.contains('[') || value.contains(']') {
            return false;
        }
        let (host, port) = match value.rsplit_once(':') {
            Some((host, port)) => {
                if host.contains(':') {
                    return false;
                }
                (host, Some(port))
            }
            None => (value, None),
        };
        (is_reg_name(host), port)
    };

    valid_host && port.is_none_or(|port| port.is_empty() || port.parse::<u16>().is_ok())
}

#[derive(Debug)]
struct ResourceTarget<'a> {
    path: &'a str,
    query: &'a str,
}

#[derive(Debug)]
enum ParsedTarget<'a> {
    Resource(ResourceTarget<'a>),
    Authority,
    Asterisk,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetError {
    Invalid,
    UnsupportedScheme,
}

/// RFC 3986 的 pchar；`/` 同时用于 path 分段，query 还允许 `/` 与 `?`。
fn is_valid_uri_component(value: &str, query: bool) -> bool {
    let bytes = value.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let Some(encoded) = bytes.get(i + 1..i + 3) else {
                return false;
            };
            if !encoded.iter().all(u8::is_ascii_hexdigit) {
                return false;
            }
            i += 3;
            continue;
        }
        let allowed = bytes[i].is_ascii_alphanumeric()
            || matches!(
                bytes[i],
                b'-' | b'.'
                    | b'_'
                    | b'~'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
                    | b':'
                    | b'@'
                    | b'/'
            )
            || (query && bytes[i] == b'?');
        if !allowed {
            return false;
        }
        i += 1;
    }
    true
}

fn parse_origin_form(target: &str) -> Option<ResourceTarget<'_>> {
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path, query),
        None => (target, ""),
    };
    if !path.starts_with('/')
        || !is_valid_uri_component(path, false)
        || !is_valid_uri_component(query, true)
    {
        return None;
    }
    Some(ResourceTarget { path, query })
}

fn parse_absolute_form(target: &str) -> Result<ResourceTarget<'_>, TargetError> {
    let (scheme, rest) = target.split_once("://").ok_or(TargetError::Invalid)?;
    let valid_scheme = scheme
        .as_bytes()
        .first()
        .is_some_and(|byte| byte.is_ascii_alphabetic())
        && scheme
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'));
    if !valid_scheme || rest.is_empty() {
        return Err(TargetError::Invalid);
    }
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return Err(TargetError::UnsupportedScheme);
    }

    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    if !is_valid_host_authority(&rest[..authority_end]) {
        return Err(TargetError::Invalid);
    }
    let suffix = &rest[authority_end..];
    if suffix.is_empty() {
        // RFC 9110 §4.1：非 OPTIONS 请求的空 path 等价于 "/"。
        return Ok(ResourceTarget {
            path: "/",
            query: "",
        });
    }
    if let Some(query) = suffix.strip_prefix('?') {
        if !is_valid_uri_component(query, true) {
            return Err(TargetError::Invalid);
        }
        return Ok(ResourceTarget { path: "/", query });
    }
    parse_origin_form(suffix).ok_or(TargetError::Invalid)
}

fn is_authority_form(target: &str) -> bool {
    if !is_valid_host_authority(target) {
        return false;
    }
    if let Some(rest) = target.strip_prefix('[') {
        return rest
            .split_once(']')
            .is_some_and(|(_, suffix)| suffix.starts_with(':'));
    }
    target
        .rsplit_once(':')
        .is_some_and(|(host, _)| !host.contains(':'))
}

fn parse_request_target<'a>(
    method: &str,
    target: &'a str,
) -> Result<ParsedTarget<'a>, TargetError> {
    // 方法专用形式不能被其他方法复用（RFC 9110 §4.1）。
    if target == "*" {
        return if method == "OPTIONS" {
            Ok(ParsedTarget::Asterisk)
        } else {
            Err(TargetError::Invalid)
        };
    }
    if method == "CONNECT" {
        return if is_authority_form(target) {
            Ok(ParsedTarget::Authority)
        } else {
            Err(TargetError::Invalid)
        };
    }
    if target.starts_with('/') {
        return parse_origin_form(target)
            .map(ParsedTarget::Resource)
            .ok_or(TargetError::Invalid);
    }
    parse_absolute_form(target).map(ParsedTarget::Resource)
}

struct ObservedStream {
    inner: TcpStream,
    connection_id: String,
    request_seq: Arc<AtomicU64>,
    operation_id: Option<String>,
    sink: Option<Arc<dyn HostEventSink>>,
    method: Option<String>,
    route: Option<String>,
    request_id: Option<String>,
    response_status: Option<u16>,
    bytes_written: u64,
}

impl ObservedStream {
    fn new(
        inner: TcpStream,
        connection_id: String,
        sink: Option<Arc<dyn HostEventSink>>,
        request_seq: Arc<AtomicU64>,
    ) -> Self {
        Self {
            inner,
            connection_id,
            request_seq,
            operation_id: None,
            sink,
            method: None,
            route: None,
            request_id: None,
            response_status: None,
            bytes_written: 0,
        }
    }

    fn begin_request(&mut self) {
        self.emit_output_closed();
        let sequence = self.request_seq.fetch_add(1, Ordering::Relaxed);
        self.operation_id = Some(format!("{}:request:{sequence}", self.connection_id));
        self.method = None;
        self.route = None;
        self.request_id = None;
        self.response_status = None;
        self.bytes_written = 0;
    }

    fn emit_output_closed(&self) {
        if self.response_status.is_none() {
            return;
        }
        if let Some(sink) = &self.sink {
            sink.on_host_event(HostEvent {
                connection_id: self.connection_id.clone(),
                operation_id: self
                    .operation_id
                    .clone()
                    .unwrap_or_else(|| self.connection_id.clone()),
                kind: "http.output.closed".into(),
                status: "closed".into(),
                method: self.method.clone(),
                route: self.route.clone(),
                http_status: self.response_status,
                bytes: Some(self.bytes_written),
                request_id: self.request_id.clone(),
                error: None,
            });
        }
    }

    fn set_request_id(&mut self, request_id: &str) {
        self.request_id = Some(request_id.chars().take(256).collect());
    }

    fn emit(&self, kind: &str, status: &str, http_status: Option<u16>, error: Option<String>) {
        if let Some(sink) = &self.sink {
            sink.on_host_event(HostEvent {
                connection_id: self.connection_id.clone(),
                operation_id: self
                    .operation_id
                    .clone()
                    .unwrap_or_else(|| self.connection_id.clone()),
                kind: kind.into(),
                status: status.into(),
                method: self.method.clone(),
                route: self.route.clone(),
                http_status,
                bytes: None,
                request_id: self.request_id.clone(),
                error,
            });
        }
    }
}

impl AsyncRead for ObservedStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for ObservedStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let poll = std::pin::Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(written)) = poll {
            self.bytes_written = self.bytes_written.saturating_add(written as u64);
            if self.response_status.is_none() && buf.starts_with(b"HTTP/") && written > 0 {
                let status = buf
                    .split(|byte| *byte == b' ')
                    .nth(1)
                    .and_then(|bytes| std::str::from_utf8(bytes).ok())
                    .and_then(|value| value.parse::<u16>().ok());
                self.response_status = status;
                self.emit(
                    "http.response.headers_written",
                    status
                        .map(|code| code.to_string())
                        .as_deref()
                        .unwrap_or("written"),
                    status,
                    None,
                );
            }
        }
        poll
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl Drop for ObservedStream {
    fn drop(&mut self) {
        self.emit_output_closed();
    }
}

fn normalize_host_route(target: &str) -> String {
    let without_query = target.split(['?', '#']).next().unwrap_or(target);
    let path = if let Some(scheme_end) = without_query.find("://") {
        let after_scheme = &without_query[scheme_end + 3..];
        after_scheme
            .find('/')
            .map(|index| &after_scheme[index..])
            .unwrap_or("/")
    } else {
        without_query
    };
    match path {
        "/v1/ready" | "/v1/events" | "/v1/turns" | "/v1/submissions" | "/v1/tasks"
        | "/v1/withdraw" | "/v1/cancel" => path.to_string(),
        _ if path.starts_with("/v1/submissions/") => {
            if path.ends_with("/stream") {
                "/v1/submissions/:request_id/stream".into()
            } else if path.ends_with("/events") {
                "/v1/submissions/:request_id/events".into()
            } else {
                "/v1/submissions/:request_id".into()
            }
        }
        _ if path.starts_with("/v1/tasks/") && path.ends_with("/abort") => {
            "/v1/tasks/:task_id/abort".into()
        }
        _ if path.starts_with("/v1/tasks/") => "/v1/tasks/:task_id".into(),
        _ => "unmatched".into(),
    }
}

trait HostConnection: AsyncRead + AsyncWrite + Unpin {
    fn observe_request(&mut self, _method: &str, _target: &str) {}
    fn observe_request_id(&mut self, _request_id: &str) {}
    fn observe_submission(&mut self, _request_id: &str, _accepted: bool) {}
    fn run_origin(&self) -> Option<RunOrigin> {
        None
    }
}

impl HostConnection for TcpStream {}

impl HostConnection for ObservedStream {
    fn observe_request(&mut self, method: &str, target: &str) {
        self.begin_request();
        self.method = Some(method.chars().take(16).collect());
        self.route = Some(normalize_host_route(target));
        self.emit("http.request.received", "received", None, None);
    }

    fn observe_request_id(&mut self, request_id: &str) {
        self.set_request_id(request_id);
    }

    fn run_origin(&self) -> Option<RunOrigin> {
        self.operation_id.as_ref().map(|operation| RunOrigin {
            caused_by: operation.clone(),
            parent_id: Some(self.connection_id.clone()),
        })
    }

    fn observe_submission(&mut self, request_id: &str, accepted: bool) {
        self.set_request_id(request_id);
        if let Some(sink) = &self.sink {
            sink.on_host_event(HostEvent {
                connection_id: self.connection_id.clone(),
                operation_id: self
                    .operation_id
                    .clone()
                    .unwrap_or_else(|| self.connection_id.clone()),
                kind: if accepted {
                    "http.submission.accepted".into()
                } else {
                    "http.submission.replayed".into()
                },
                status: if accepted { "accepted" } else { "existing" }.into(),
                method: self.method.clone(),
                route: self.route.clone(),
                http_status: None,
                bytes: None,
                request_id: Some(request_id.chars().take(256).collect()),
                error: None,
            });
        }
    }
}

async fn handle_connection<S>(
    mut sock: S,
    handle: HostHandle,
    task_read: Option<TaskReadHandle>,
) -> std::io::Result<()>
where
    S: HostConnection,
{
    let request_deadline = tokio::time::Instant::now() + HTTP_REQUEST_TIMEOUT;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];

    // 读到请求头结束。
    let body_start = loop {
        if let Some(pos) = find_body_start(&buf) {
            break pos;
        }
        if buf.len() > MAX_BODY {
            return respond_json(
                buf.starts_with(b"HEAD "),
                &mut sock,
                413,
                "Payload Too Large",
                &error_json("请求头过大"),
            )
            .await;
        }
        let n = match timeout_at(request_deadline, sock.read(&mut chunk)).await {
            Ok(read) => read?,
            Err(_) => {
                return respond_json(
                    buf.starts_with(b"HEAD "),
                    &mut sock,
                    408,
                    "Request Timeout",
                    &error_json("请求头接收超时"),
                )
                .await;
            }
        };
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
    sock.observe_request(method, raw_path);
    let version = parts.next().unwrap_or("");
    let head_request = method == "HEAD";
    if parts.next().is_some() || !is_http_token(method) || raw_path.is_empty() || version.is_empty()
    {
        // RFC 9112 §3：允许按空白分词，但不能静默忽略第四段，也不能接受空方法 / 目标 / 版本。
        return respond_json(
            head_request,
            &mut sock,
            400,
            "Bad Request",
            &error_json("请求行必须恰好包含方法、请求目标和 HTTP 版本"),
        )
        .await;
    }
    let Some((major, minor)) = parse_http_version(version) else {
        return respond_json(
            head_request,
            &mut sock,
            400,
            "Bad Request",
            &error_json("HTTP 版本必须形如 HTTP/1.1，且区分大小写"),
        )
        .await;
    };
    if major != 1 {
        return respond_json(
            head_request,
            &mut sock,
            505,
            "HTTP Version Not Supported",
            &error_json("仅支持 HTTP/1.x 文本消息语法"),
        )
        .await;
    }
    // RFC 9110 §6.2：同一主版本的更高次版本按已实现的最高次版本处理。
    let http_11 = minor >= 1;
    let request_target = parse_request_target(method, raw_path);

    let mut content_length: Option<usize> = None;
    let mut invalid_content_length = false;
    let mut unsupported_transfer_encoding = false;
    let mut host_count = 0usize;
    let mut invalid_host_authority = false;
    let mut invalid_header_syntax = false;
    let mut expect_continue = false;
    let mut unsupported_expectation = false;
    let mut invalid_last_event_id = false;
    let mut last_event_id = None;
    for line in lines {
        if line.starts_with([' ', '\t']) {
            // RFC 9112 §5.2：请求中的 obs-fold 必须拒绝或先替换为 SP；本项目选择拒绝，
            // 避免把续行忽略后造成上下游对同一组头的不同解释。
            invalid_header_syntax = true;
            continue;
        }
        let Some((key, value)) = line.split_once(':') else {
            invalid_header_syntax = true;
            continue;
        };
        if !is_http_token(key) {
            // 特别是 "Host : value"：冒号前空白不能被容忍或静默忽略。
            invalid_header_syntax = true;
            continue;
        }
        if !is_valid_field_value(value) {
            invalid_header_syntax = true;
            continue;
        }
        if key.eq_ignore_ascii_case("host") {
            host_count += 1;
            if !is_valid_host_authority(value) {
                invalid_host_authority = true;
            }
        } else if key.eq_ignore_ascii_case("content-length") {
            match parse_content_length(value) {
                Some(length) if content_length.is_some_and(|previous| previous != length) => {
                    invalid_content_length = true;
                }
                Some(length) => content_length = Some(length),
                None => invalid_content_length = true,
            }
        } else if key.eq_ignore_ascii_case("transfer-encoding") {
            // 当前只支持长度帧；不能忽略 TE 后按 Content-Length 或空体解析。
            unsupported_transfer_encoding = true;
        } else if key.eq_ignore_ascii_case("expect") && http_11 {
            for expectation in value.split(',') {
                if expectation.trim().eq_ignore_ascii_case("100-continue") {
                    expect_continue = true;
                } else {
                    unsupported_expectation = true;
                }
            }
        } else if key.eq_ignore_ascii_case("last-event-id") {
            if last_event_id.is_some() {
                invalid_last_event_id = true;
            }
            last_event_id = Some(value.trim().to_string());
        }
    }
    if invalid_header_syntax {
        return respond_json(
            head_request,
            &mut sock,
            400,
            "Bad Request",
            &error_json("请求头字段名、字段值或折叠行语法非法"),
        )
        .await;
    }
    if invalid_last_event_id {
        return respond_json(
            head_request,
            &mut sock,
            400,
            "Bad Request",
            &error_json("Last-Event-ID 字段不能重复"),
        )
        .await;
    }
    if invalid_host_authority {
        return respond_json(
            head_request,
            &mut sock,
            400,
            "Bad Request",
            &error_json("Host 字段值必须是有效的 URI authority"),
        )
        .await;
    }
    if host_count > 1 || (http_11 && host_count == 0) {
        return respond_json(
            head_request,
            &mut sock,
            400,
            "Bad Request",
            &error_json("Host 数量非法：HTTP/1.1 必须恰好一个，其他版本最多一个"),
        )
        .await;
    }
    let (path, raw_query) = match request_target {
        Ok(ParsedTarget::Resource(target)) => (target.path, target.query),
        Ok(ParsedTarget::Authority) => {
            return respond_json(
                head_request,
                &mut sock,
                501,
                "Not Implemented",
                &error_json("不支持 CONNECT 隧道"),
            )
            .await;
        }
        Ok(ParsedTarget::Asterisk) => {
            return respond_json(
                head_request,
                &mut sock,
                501,
                "Not Implemented",
                &error_json("尚未实现服务器范围的 OPTIONS *"),
            )
            .await;
        }
        Err(TargetError::UnsupportedScheme) => {
            return respond_json(
                head_request,
                &mut sock,
                501,
                "Not Implemented",
                &error_json("absolute-form 仅支持 http/https URI"),
            )
            .await;
        }
        Err(TargetError::Invalid) => {
            return respond_json(
                head_request,
                &mut sock,
                400,
                "Bad Request",
                &error_json("请求目标不符合其 origin/absolute/authority/asterisk 形式"),
            )
            .await;
        }
    };
    if unsupported_transfer_encoding {
        return respond_json(
            head_request,
            &mut sock,
            501,
            "Not Implemented",
            &error_json("不支持 Transfer-Encoding，请使用 Content-Length"),
        )
        .await;
    }
    if invalid_content_length {
        return respond_json(
            head_request,
            &mut sock,
            400,
            "Bad Request",
            &error_json("Content-Length 非法或前后不一致"),
        )
        .await;
    }
    if unsupported_expectation {
        return respond_json(
            head_request,
            &mut sock,
            417,
            "Expectation Failed",
            &error_json("仅支持 Expect: 100-continue"),
        )
        .await;
    }
    let content_length = content_length.unwrap_or(0);
    if content_length > MAX_BODY {
        return respond_json(
            head_request,
            &mut sock,
            413,
            "Payload Too Large",
            &error_json("请求体超过 1 MiB"),
        )
        .await;
    }

    let body_end = body_start + content_length;
    if expect_continue && buf.len() == body_start && body_end > body_start {
        // 客户端可能正等待 100 后才发 body；不能先进入 read 形成相互等待。
        // 已收到部分 / 全部 body、CL=0 或已有最终 framing 错误时不发 interim。
        write_http_frame(&mut sock, "HTTP/1.1 100 Continue\r\n\r\n").await?;
    }
    while buf.len() < body_end {
        let n = match timeout_at(request_deadline, sock.read(&mut chunk)).await {
            Ok(read) => read?,
            Err(_) => {
                return respond_json(
                    buf.starts_with(b"HEAD "),
                    &mut sock,
                    408,
                    "Request Timeout",
                    &error_json("请求体接收超时"),
                )
                .await;
            }
        };
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    if buf.len() < body_end {
        // 对端在声明长度收满前关闭连接。不能把短缓冲区按 body_end 切片，
        // 也不能把截断 JSON 当成完整请求处理。
        return respond_json(
            head_request,
            &mut sock,
            400,
            "Bad Request",
            &error_json("请求体不完整：连接在收满 Content-Length 前关闭"),
        )
        .await;
    }

    if path == "/v1/ready" {
        if method != "GET" && method != "HEAD" {
            return respond_method_not_allowed(
                head_request,
                &mut sock,
                "GET, HEAD",
                "该路径仅支持 GET、HEAD",
            )
            .await;
        }
        if let Err(message) = reject_unknown_query(raw_query, &[]) {
            return respond_json(
                head_request,
                &mut sock,
                400,
                "Bad Request",
                &error_json(&message),
            )
            .await;
        }
        let storage_failed = handle.storage_failed.failed();
        let shutting_down = handle.is_shutting_down();
        let (status, reason, body) = if storage_failed {
            (
                503,
                "Service Unavailable",
                r#"{"status":"not_ready","storage":"poisoned"}"#,
            )
        } else if shutting_down {
            (
                503,
                "Service Unavailable",
                r#"{"status":"not_ready","storage":"writable","reason":"shutting_down"}"#,
            )
        } else {
            (200, "OK", r#"{"status":"ready","storage":"writable"}"#)
        };
        return respond_json(head_request, &mut sock, status, reason, body).await;
    }

    if path == "/v1/events/stream" {
        if method != "GET" && method != "HEAD" {
            return respond_method_not_allowed(
                head_request,
                &mut sock,
                "GET, HEAD",
                "该路径仅支持 GET、HEAD",
            )
            .await;
        }
        return stream_global_events(
            &mut sock,
            &handle,
            raw_query,
            last_event_id.as_deref(),
            head_request,
        )
        .await;
    }

    if path == "/v1/events" {
        if method != "GET" && method != "HEAD" {
            return respond_method_not_allowed(
                head_request,
                &mut sock,
                "GET, HEAD",
                "该路径仅支持 GET、HEAD",
            )
            .await;
        }
        return get_global_events(&mut sock, &handle, raw_query, head_request).await;
    }

    if path == "/v1/submissions" {
        if method != "GET" && method != "HEAD" {
            return respond_method_not_allowed(
                head_request,
                &mut sock,
                "GET, HEAD",
                "该路径仅支持 GET、HEAD",
            )
            .await;
        }
        let query = match SubmissionsQuery::parse(raw_query) {
            Ok(query) => query,
            Err(message) => {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json(&message),
                )
                .await;
            }
        };
        let body = {
            let state = handle.state.lock().expect("宿主状态锁中毒");
            list_submissions_json(&state, query)
        };
        return respond_json(head_request, &mut sock, 200, "OK", &body).await;
    }

    if let Some(rest) = path.strip_prefix("/v1/submissions/") {
        let stream_path = rest
            .strip_suffix("/stream")
            .filter(|rid| !rid.is_empty() && !rid.contains('/'));
        if let Some(rid) = stream_path {
            if method != "GET" && method != "HEAD" {
                return respond_method_not_allowed(
                    head_request,
                    &mut sock,
                    "GET, HEAD",
                    "该路径仅支持 GET、HEAD",
                )
                .await;
            }
            let rid = match decode_path_segment(rid) {
                Ok(rid) => rid,
                Err(()) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        400,
                        "Bad Request",
                        &error_json("request_id 路径编码无效"),
                    )
                    .await;
                }
            };
            sock.observe_request_id(&rid);
            return stream_submission_events(
                &mut sock,
                &handle,
                &rid,
                raw_query,
                last_event_id.as_deref(),
                head_request,
            )
            .await;
        }
        let events_path = rest
            .strip_suffix("/events")
            .filter(|rid| !rid.is_empty() && !rid.contains('/'));
        if let Some(rid) = events_path {
            if method != "GET" && method != "HEAD" {
                return respond_method_not_allowed(
                    head_request,
                    &mut sock,
                    "GET, HEAD",
                    "该路径仅支持 GET、HEAD",
                )
                .await;
            }
            let rid = match decode_path_segment(rid) {
                Ok(rid) => rid,
                Err(()) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        400,
                        "Bad Request",
                        &error_json("request_id 路径编码无效"),
                    )
                    .await;
                }
            };
            sock.observe_request_id(&rid);
            return get_submission_events(&mut sock, &handle, &rid, raw_query, head_request).await;
        }
        if method != "GET" && method != "HEAD" {
            return respond_method_not_allowed(
                head_request,
                &mut sock,
                "GET, HEAD",
                "该路径仅支持 GET、HEAD",
            )
            .await;
        }
        if rest.is_empty() || rest.contains('/') {
            return respond_json(
                head_request,
                &mut sock,
                404,
                "Not Found",
                &error_json("未知子资源"),
            )
            .await;
        }
        let rid = match decode_path_segment(rest) {
            Ok(rid) => rid,
            Err(()) => {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json("request_id 路径编码无效"),
                )
                .await;
            }
        };
        sock.observe_request_id(&rid);
        if let Err(message) = reject_unknown_query(raw_query, &[]) {
            return respond_json(
                head_request,
                &mut sock,
                400,
                "Bad Request",
                &error_json(&message),
            )
            .await;
        }
        return get_submission(&mut sock, &handle, &rid, head_request).await;
    }

    if path == "/v1/tasks" {
        if method == "POST" {
            if let Err(message) = reject_unknown_query(raw_query, &[]) {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json(&message),
                )
                .await;
            }
            let mut parsed: CreateTaskBody =
                match serde_json::from_slice(&buf[body_start..body_end]) {
                    Ok(parsed) => parsed,
                    Err(error) => {
                        return respond_json(
                            head_request,
                            &mut sock,
                            400,
                            "Bad Request",
                            &error_json(&format!("JSON 解析失败：{error}")),
                        )
                        .await;
                    }
                };
            if parsed.id.trim().is_empty() || parsed.id.contains('\0') {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json("task_id 不能为空或包含 NUL"),
                )
                .await;
            }
            if parsed
                .owner
                .as_ref()
                .is_some_and(|owner| owner.trim().is_empty() || owner.contains('\0'))
            {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json("owner_id 不能为空或包含 NUL"),
                )
                .await;
            }
            if parsed.kind != AGENT_DRAIN_KIND {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json("unsupported_task_kind"),
                )
                .await;
            }
            if let Err(error) = normalize_agent_drain_images(&mut parsed.input) {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json(&error),
                )
                .await;
            }
            if let Err(error) = parse_agent_drain_input(&parsed.input) {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json(&format!("invalid_task_input: {error}")),
                )
                .await;
            }
            let waiting_requested = parsed.waiting_on.is_some();
            let waiting_on = parsed.waiting_on.unwrap_or_default();
            let wait_mode = parsed.wait_mode.unwrap_or_default();
            if (parsed.until_ms.is_some() && waiting_requested)
                || (waiting_requested && waiting_on.is_empty())
                || (parsed.wait_mode.is_some() && !waiting_requested)
                || waiting_on
                    .iter()
                    .any(|dependency| dependency.trim().is_empty() || dependency.contains('\0'))
            {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json("invalid_task_wait"),
                )
                .await;
            }
            let Some(create) = handle.task_create.as_ref() else {
                return respond_json(
                    head_request,
                    &mut sock,
                    503,
                    "Service Unavailable",
                    &error_json("tasks_disabled"),
                )
                .await;
            };
            let receipt = create.request_create(CreateTaskRequest {
                id: parsed.id,
                kind: parsed.kind,
                owner: parsed.owner,
                until_ms: parsed.until_ms,
                waiting_on,
                wait_mode,
                input: parsed.input,
                background: parsed.background,
                abandon_on_restart: parsed.abandon_on_restart,
            });
            let outcome = match tokio::time::timeout(Duration::from_secs(15), receipt).await {
                Ok(Ok(Ok(outcome))) => outcome,
                Ok(Ok(Err(_))) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        503,
                        "Service Unavailable",
                        &error_json("task_create_commit_failed"),
                    )
                    .await;
                }
                Ok(Err(_)) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        503,
                        "Service Unavailable",
                        &error_json("task_create_commit_unavailable"),
                    )
                    .await;
                }
                Err(_) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        503,
                        "Service Unavailable",
                        &error_json("task_create_commit_timeout"),
                    )
                    .await;
                }
            };
            let (status, status_text, record) = match outcome {
                CreateTaskOutcome::Created(record) => (202, "Accepted", record),
                CreateTaskOutcome::Existing(record) => (200, "OK", record),
                CreateTaskOutcome::KindConflict(_) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        409,
                        "Conflict",
                        &error_json("task_kind_conflict"),
                    )
                    .await;
                }
                CreateTaskOutcome::InputConflict(_) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        409,
                        "Conflict",
                        &error_json("task_input_conflict"),
                    )
                    .await;
                }
                CreateTaskOutcome::OwnerConflict(_) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        409,
                        "Conflict",
                        &error_json("task_owner_conflict"),
                    )
                    .await;
                }
                CreateTaskOutcome::BackgroundConflict(_) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        409,
                        "Conflict",
                        &error_json("task_background_conflict"),
                    )
                    .await;
                }
                CreateTaskOutcome::AbandonOnRestartConflict(_) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        409,
                        "Conflict",
                        &error_json("task_abandon_on_restart_conflict"),
                    )
                    .await;
                }
                CreateTaskOutcome::CreationScheduleConflict(_) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        409,
                        "Conflict",
                        &error_json("task_creation_schedule_conflict"),
                    )
                    .await;
                }
                CreateTaskOutcome::OwnerRejected { reason, .. } => {
                    let (status, status_text, code) = match reason {
                        OwnerRejection::Unknown => (400, "Bad Request", "task_owner_not_found"),
                        OwnerRejection::Completing | OwnerRejection::Terminal => {
                            (409, "Conflict", "task_owner_not_live")
                        }
                        OwnerRejection::AbortRequested => {
                            (409, "Conflict", "task_owner_abort_requested")
                        }
                    };
                    return respond_json(
                        head_request,
                        &mut sock,
                        status,
                        status_text,
                        &error_json(code),
                    )
                    .await;
                }
                CreateTaskOutcome::WaitRejected => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        400,
                        "Bad Request",
                        &error_json("task_wait_rejected"),
                    )
                    .await;
                }
            };
            let body = match serde_json::to_string(&record) {
                Ok(body) => body,
                Err(_) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        500,
                        "Internal Server Error",
                        &error_json("task_snapshot_serialize_failed"),
                    )
                    .await;
                }
            };
            return respond_json(head_request, &mut sock, status, status_text, &body).await;
        }
        if method != "GET" && method != "HEAD" {
            return respond_method_not_allowed(
                head_request,
                &mut sock,
                "GET, HEAD, POST",
                "该路径仅支持 GET、HEAD、POST",
            )
            .await;
        }
        let query = match TaskListQuery::parse(raw_query) {
            Ok(query) => query,
            Err(message) => {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json(&message),
                )
                .await;
            }
        };
        let Some(task_query) = handle.task_query.as_ref() else {
            return respond_json(
                head_request,
                &mut sock,
                503,
                "Service Unavailable",
                &error_json("tasks_disabled"),
            )
            .await;
        };
        let limit = query.limit;
        let mut tasks = if let Some(read) = task_read.as_ref() {
            match read.list() {
                Ok(tasks) => tasks,
                Err(_) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        503,
                        "Service Unavailable",
                        &error_json("task_read_failed"),
                    )
                    .await;
                }
            }
        } else {
            task_query.list(None, None, None, usize::MAX)
        };
        // 外部 Terminal / Completing 可能改变过滤字段，必须先读投影再过滤，
        // 否则 status、after_id、has_more 与分页游标会基于旧快照。
        tasks.retain(|task| {
            query
                .after_id
                .as_deref()
                .is_none_or(|after| task.id.as_str() > after)
                && query.kind.as_deref().is_none_or(|kind| task.kind == kind)
                && query.status.is_none_or(|status| task.status == status)
        });
        tasks.sort_unstable_by(|left, right| left.id.cmp(&right.id));
        let has_more = tasks.len() > limit;
        tasks.truncate(limit);
        let next_after_id = tasks.last().map(|task| task.id.clone()).or(query.after_id);
        let body = match serde_json::to_string(&serde_json::json!({
            "tasks": tasks,
            "next_after_id": next_after_id,
            "has_more": has_more,
        })) {
            Ok(body) => body,
            Err(_) => {
                return respond_json(
                    head_request,
                    &mut sock,
                    500,
                    "Internal Server Error",
                    &error_json("task_snapshot_serialize_failed"),
                )
                .await;
            }
        };
        return respond_json(head_request, &mut sock, 200, "OK", &body).await;
    }

    if let Some(rest) = path.strip_prefix("/v1/tasks/") {
        if let Some(task_id) = rest
            .strip_suffix("/abort")
            .filter(|id| !id.is_empty() && !id.contains('/'))
        {
            if method != "POST" {
                return respond_method_not_allowed(
                    head_request,
                    &mut sock,
                    "POST",
                    "该路径仅支持 POST",
                )
                .await;
            }
            let task_id = match decode_path_segment(task_id) {
                Ok(task_id) => task_id,
                Err(()) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        400,
                        "Bad Request",
                        &error_json("task_id 路径编码无效"),
                    )
                    .await;
                }
            };
            if let Err(message) = reject_unknown_query(raw_query, &[]) {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json(&message),
                )
                .await;
            }
            let Some(abort) = handle.task_abort.as_ref() else {
                return respond_json(
                    head_request,
                    &mut sock,
                    503,
                    "Service Unavailable",
                    &error_json("tasks_disabled"),
                )
                .await;
            };
            let receipt = abort.request_abort_with_receipt(task_id.clone());
            handle.wake.notify_one();
            let accepted = match tokio::time::timeout(Duration::from_secs(15), receipt).await {
                Ok(Ok(Ok(accepted))) => accepted,
                Ok(Ok(Err(_))) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        503,
                        "Service Unavailable",
                        &error_json("abort_commit_failed"),
                    )
                    .await;
                }
                Ok(Err(_)) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        503,
                        "Service Unavailable",
                        &error_json("abort_commit_unavailable"),
                    )
                    .await;
                }
                Err(_) => {
                    return respond_json(
                        head_request,
                        &mut sock,
                        503,
                        "Service Unavailable",
                        &error_json("abort_commit_timeout"),
                    )
                    .await;
                }
            };
            if !accepted {
                return match handle
                    .task_query
                    .as_ref()
                    .and_then(|query| query.get(&task_id))
                {
                    None => {
                        respond_json(
                            head_request,
                            &mut sock,
                            404,
                            "Not Found",
                            &error_json("task_not_found"),
                        )
                        .await
                    }
                    Some(record) if record.status == TaskStatus::Terminal => {
                        respond_json(
                            head_request,
                            &mut sock,
                            409,
                            "Conflict",
                            &error_json("task_terminal"),
                        )
                        .await
                    }
                    Some(_) => {
                        respond_json(
                            head_request,
                            &mut sock,
                            409,
                            "Conflict",
                            &error_json("abort_not_accepted"),
                        )
                        .await
                    }
                };
            }
            let body = serde_json::json!({
                "status": "abort_committed",
                "id": task_id,
            })
            .to_string();
            return respond_json(head_request, &mut sock, 200, "OK", &body).await;
        }
        if method != "GET" && method != "HEAD" {
            return respond_method_not_allowed(
                head_request,
                &mut sock,
                "GET, HEAD",
                "该路径仅支持 GET、HEAD",
            )
            .await;
        }
        if rest.is_empty() || rest.contains('/') {
            return respond_json(
                head_request,
                &mut sock,
                404,
                "Not Found",
                &error_json("未知任务子资源"),
            )
            .await;
        }
        let task_id = match decode_path_segment(rest) {
            Ok(task_id) => task_id,
            Err(()) => {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json("task_id 路径编码无效"),
                )
                .await;
            }
        };
        if let Err(message) = reject_unknown_query(raw_query, &[]) {
            return respond_json(
                head_request,
                &mut sock,
                400,
                "Bad Request",
                &error_json(&message),
            )
            .await;
        }
        let Some(read) = task_read.as_ref() else {
            return respond_json(
                head_request,
                &mut sock,
                503,
                "Service Unavailable",
                &error_json("tasks_disabled"),
            )
            .await;
        };
        let record = match read.get(&task_id) {
            Ok(Some(record)) => record,
            Ok(None) => {
                return respond_json(
                    head_request,
                    &mut sock,
                    404,
                    "Not Found",
                    &error_json("task_not_found"),
                )
                .await;
            }
            Err(_) => {
                return respond_json(
                    head_request,
                    &mut sock,
                    503,
                    "Service Unavailable",
                    &error_json("task_read_failed"),
                )
                .await;
            }
        };
        let body = match serde_json::to_string(&record) {
            Ok(body) => body,
            Err(_) => {
                return respond_json(
                    head_request,
                    &mut sock,
                    500,
                    "Internal Server Error",
                    &error_json("task_snapshot_serialize_failed"),
                )
                .await;
            }
        };
        return respond_json(head_request, &mut sock, 200, "OK", &body).await;
    }

    if path == "/v1/withdraw" {
        if method != "POST" {
            return respond_method_not_allowed(
                head_request,
                &mut sock,
                "POST",
                "该路径仅支持 POST",
            )
            .await;
        }
        if let Err(message) = reject_unknown_query(raw_query, &[]) {
            return respond_json(
                head_request,
                &mut sock,
                400,
                "Bad Request",
                &error_json(&message),
            )
            .await;
        }
        let parsed: WithdrawBody = match serde_json::from_slice(&buf[body_start..body_end]) {
            Ok(parsed) => parsed,
            Err(e) => {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json(&format!("JSON 解析失败：{e}")),
                )
                .await;
            }
        };
        // 批量清空与单条撤回是两个互斥意图；只用 trim 判断是否为空，不改写非空键：
        // 提交与状态查询都保留首尾空格，撤回必须定位同一身份。
        if parsed.all.unwrap_or(false)
            && parsed
                .request_id
                .as_deref()
                .is_some_and(|rid| !rid.trim().is_empty())
        {
            return respond_json(
                head_request,
                &mut sock,
                400,
                "Bad Request",
                &error_json("all 与 request_id 不能同时提供"),
            )
            .await;
        }
        if parsed.all.unwrap_or(false) {
            if let Err(error) = handle.request_withdraw_all() {
                return respond_withdraw_error(head_request, &mut sock, error).await;
            }
            return respond_json(
                head_request,
                &mut sock,
                202,
                "Accepted",
                &serde_json::json!({ "status": "withdraw_requested", "all": true }).to_string(),
            )
            .await;
        }
        let Some(rid) = parsed.request_id.filter(|s| !s.trim().is_empty()) else {
            return respond_json(
                head_request,
                &mut sock,
                400,
                "Bad Request",
                &error_json("需要 request_id，或显式 {\"all\":true}"),
            )
            .await;
        };
        if let Err(error) = handle.request_withdraw(&rid) {
            return respond_withdraw_error(head_request, &mut sock, error).await;
        }
        return respond_json(
            head_request,
            &mut sock,
            202,
            "Accepted",
            &serde_json::json!({ "status": "withdraw_requested", "request_id": rid }).to_string(),
        )
        .await;
    }

    if path == "/v1/cancel" {
        if method != "POST" {
            return respond_method_not_allowed(
                head_request,
                &mut sock,
                "POST",
                "该路径仅支持 POST",
            )
            .await;
        }
        if let Err(message) = reject_unknown_query(raw_query, &[]) {
            return respond_json(
                head_request,
                &mut sock,
                400,
                "Bad Request",
                &error_json(&message),
            )
            .await;
        }
        let body = &buf[body_start..body_end];
        let parsed: Result<CancelBody, serde_json::Error> = if body.is_empty() {
            Ok(CancelBody {})
        } else {
            serde_json::from_slice(body)
        };
        if let Err(e) = parsed {
            return respond_json(
                head_request,
                &mut sock,
                400,
                "Bad Request",
                &error_json(&format!("JSON 解析失败：{e}")),
            )
            .await;
        }
        let running_task = handle
            .task_query
            .as_ref()
            .and_then(|query| query.running_id(AGENT_DRAIN_KIND));
        if let (Some(task_id), Some(abort)) = (running_task, handle.task_abort.as_ref()) {
            // 不提前 cancel_current：运行时必须先成功持久化 abort mark，再发 invocation 信号。
            abort.request_abort(task_id);
            handle.wake.notify_one();
        } else {
            let receipt = handle
                .run_state
                .request(RunRecovery::Abort(CancelSource::User));
            handle.wake.notify_one();
            handle.cancel_current();
            let persisted = matches!(
                timeout(Duration::from_secs(15), receipt).await,
                Ok(Ok(Ok(())))
            );
            let body = serde_json::json!({
                "status": "cancel_requested",
                "run_state_persisted": persisted,
            })
            .to_string();
            return respond_json(head_request, &mut sock, 202, "Accepted", &body).await;
        }
        return respond_json(
            head_request,
            &mut sock,
            202,
            "Accepted",
            &serde_json::json!({ "status": "cancel_requested" }).to_string(),
        )
        .await;
    }

    if path != "/v1/turns" {
        return respond_json(
            head_request,
            &mut sock,
            404,
            "Not Found",
            &error_json("未知路径"),
        )
        .await;
    }
    if method != "POST" {
        return respond_method_not_allowed(head_request, &mut sock, "POST", "该路径仅支持 POST")
            .await;
    }
    if let Err(message) = reject_unknown_query(raw_query, &[]) {
        return respond_json(
            head_request,
            &mut sock,
            400,
            "Bad Request",
            &error_json(&message),
        )
        .await;
    }

    let body = &buf[body_start..body_end];
    let identity: RequestIdOnly = match serde_json::from_slice(body) {
        Ok(parsed) => parsed,
        Err(e) => {
            return respond_json(
                head_request,
                &mut sock,
                400,
                "Bad Request",
                &error_json(&format!("JSON 解析失败：{e}")),
            )
            .await;
        }
    };
    if let Some(request_id) = identity
        .request_id
        .as_deref()
        .filter(|request_id| !request_id.trim().is_empty())
    {
        if let Some(submission) = handle.existing(request_id) {
            sock.observe_submission(request_id, false);
            return respond_json(head_request, &mut sock, 200, "OK", &submission).await;
        }
    }

    let parsed: SubmitBody = match serde_json::from_slice(body) {
        Ok(parsed) => parsed,
        Err(e) => {
            return respond_json(
                head_request,
                &mut sock,
                400,
                "Bad Request",
                &error_json(&format!("JSON 解析失败：{e}")),
            )
            .await;
        }
    };

    if let Some(request_id) = parsed
        .request_id
        .as_deref()
        .filter(|request_id| !request_id.trim().is_empty())
    {
        if request_id.contains('\0') {
            return respond_json(
                head_request,
                &mut sock,
                400,
                "Bad Request",
                &error_json("request_id 不能包含 NUL"),
            )
            .await;
        }
    }

    if parsed.images.len() > MAX_IMAGES_PER_MESSAGE {
        return respond_json(
            head_request,
            &mut sock,
            400,
            "Bad Request",
            &error_json(&format!("images 数量不能超过 {MAX_IMAGES_PER_MESSAGE}")),
        )
        .await;
    }

    let mut images: Vec<ImagePart> = parsed.images.into_iter().map(ImagePart::from).collect();
    if !normalize_http_images(&mut images) {
        return respond_json(
            head_request,
            &mut sock,
            400,
            "Bad Request",
            &error_json("images 的 data_b64 必须是非空标准 base64，且常见图片格式与文件头一致"),
        )
        .await;
    }

    if images.is_empty() && parsed.text.trim().is_empty() {
        return respond_json(
            head_request,
            &mut sock,
            400,
            "Bad Request",
            &error_json("text 不能为空"),
        )
        .await;
    }

    let mut turn = Turn::new(parsed.text).images(images);
    if let Some(source) = parsed.source {
        match parse_source(&source) {
            Ok(source) => turn = turn.source(source),
            Err(msg) => {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json(&msg),
                )
                .await
            }
        }
    }
    if let Some(audience) = parsed.audience {
        match map_audience(audience) {
            Ok(audience) => turn = turn.audience(audience),
            Err(msg) => {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json(&msg),
                )
                .await
            }
        }
    }
    if let Some(mode) = parsed.mode {
        match map_mode(&mode) {
            Ok(QueueMode::Steer) => turn = turn.steer(),
            Ok(QueueMode::FollowUp) => {}
            Err(msg) => {
                return respond_json(
                    head_request,
                    &mut sock,
                    400,
                    "Bad Request",
                    &error_json(&msg),
                )
                .await
            }
        }
    }
    if let Some(request_id) = parsed.request_id {
        if !request_id.trim().is_empty() {
            turn = turn.request_id(request_id);
        }
    }

    if let Some(origin) = sock.run_origin() {
        turn = turn.origin(origin);
    }
    let outcome = match handle.submit(turn) {
        Ok(outcome) => outcome,
        Err(error) if error.kind() == std::io::ErrorKind::InvalidInput => {
            let body =
                r#"{"error":{"code":"invalid_request","message":"request_id 不能包含 NUL"}}"#;
            return respond_json(head_request, &mut sock, 400, "Bad Request", body).await;
        }
        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {
            return respond_stopping(head_request, &mut sock).await;
        }
        Err(_) => return respond_storage_unavailable(head_request, &mut sock).await,
    };
    match outcome {
        SubmitOutcome::Existing {
            request_id,
            submission,
        } => {
            sock.observe_submission(&request_id, false);
            respond_json(head_request, &mut sock, 200, "OK", &submission).await
        }
        SubmitOutcome::Accepted { request_id } => {
            sock.observe_submission(&request_id, true);
            let payload =
                serde_json::json!({ "request_id": request_id, "status": "accepted" }).to_string();
            respond_json(head_request, &mut sock, 202, "Accepted", &payload).await
        }
    }
}

/// 从已发布状态表生成提交索引。只纳入已分配内部提交 id 的记录；POST 刚接收、
/// 尚未落账的 accepted 快照没有稳定 id，混入会在落账换号后造成漏页 / 重复。
/// 列表不返回完整 result，避免一页状态索引被长回复放大；正文仍走单 rid 详情 / events。
fn list_submissions_json(state: &HashMap<String, String>, query: SubmissionsQuery) -> String {
    let mut items = Vec::new();
    for body in state.values() {
        let mut value =
            serde_json::from_str::<serde_json::Value>(body).expect("宿主提交状态必须是合法 JSON");
        let Some(id) = value.get("id").and_then(serde_json::Value::as_u64) else {
            continue;
        };
        if query.after_id.is_some_and(|after| id <= after) {
            continue;
        }
        if query
            .turn
            .is_some_and(|turn| value.get("turn").and_then(serde_json::Value::as_u64) != Some(turn))
        {
            continue;
        }
        value
            .as_object_mut()
            .expect("提交状态必须是 JSON 对象")
            .remove("result");
        items.push((id, value));
    }
    items.sort_unstable_by_key(|(id, _)| *id);
    let has_more = items.len() > query.limit;
    items.truncate(query.limit);
    let next_after_id = items.last().map(|(id, _)| *id).or(query.after_id);
    let submissions: Vec<serde_json::Value> = items.into_iter().map(|(_, value)| value).collect();
    serde_json::json!({
        "submissions": submissions,
        "next_after_id": next_after_id,
        "has_more": has_more,
        "turn": query.turn,
    })
    .to_string()
}

async fn get_submission(
    sock: &mut (impl AsyncRead + AsyncWrite + Unpin),
    handle: &HostHandle,
    request_id: &str,
    head: bool,
) -> std::io::Result<()> {
    // 锁只覆盖 HashMap 查找与 clone，不跨 await；连接任务不接触 Agent。
    let json = handle
        .state
        .lock()
        .expect("宿主状态锁中毒")
        .get(request_id)
        .cloned();
    match json {
        Some(body) => respond_json(head, sock, 200, "OK", &body).await,
        None => respond_json(head, sock, 404, "Not Found", &error_json("未知 request_id")).await,
    }
}

fn first_event_after(events: &[serde_json::Value], cursor: Option<u64>) -> usize {
    events.partition_point(|event| {
        cursor.is_some_and(|after| event["seq"].as_u64().is_some_and(|seq| seq <= after))
    })
}

/// 事件历史按账本序号递增分页：`after_seq` 为排他下界，`limit` 限制本页可见事件。
/// 未提供 `after_seq` / `Last-Event-ID` 时从第一条开始（本项目序号包含 0）；
/// 显式 `after_seq=0` 则按排他语义跳过序号 0。
/// 默认 200 条、最大 1000 条；`turn` 可选，按轮次过滤后再应用 limit。
/// 已知键在 + / 百分号解码后识别且不得重复，未知查询参数忽略，便于后续兼容扩展。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct EventsQuery {
    after_seq: Option<u64>,
    limit: usize,
    /// 可选的轮次过滤；`after_seq` 仍是全局账本序号，只返回匹配 turn 的事件。
    turn: Option<u64>,
}

#[derive(Clone, Copy)]
struct SubmissionsQuery {
    after_id: Option<u64>,
    limit: usize,
    /// 可选的轮次过滤；缺少 turn 的旧记录 / 未关联提交不匹配任何具体轮次。
    turn: Option<u64>,
}

struct TaskListQuery {
    after_id: Option<String>,
    kind: Option<String>,
    status: Option<TaskStatus>,
    limit: usize,
}

impl TaskListQuery {
    fn parse(raw: &str) -> Result<Self, String> {
        reject_unknown_query(raw, &["after_id", "kind", "status", "limit"])?;
        let mut after_id = None;
        let mut kind = None;
        let mut status = None;
        let mut limit = None;
        for pair in raw.split('&').filter(|pair| !pair.is_empty()) {
            let (raw_key, raw_value) = match pair.split_once('=') {
                Some((key, value)) => (key, Some(value)),
                None => (pair, None),
            };
            let key = decode_form_component(raw_key).map_err(|_| "查询参数名非法".to_string())?;
            let Some(raw_value) = raw_value else {
                return Err(format!("{key} 必须使用 key=value 形式"));
            };
            let value =
                decode_form_component(raw_value).map_err(|_| format!("{key} 参数值编码无效"))?;
            match key.as_str() {
                "after_id" => {
                    if after_id.is_some() {
                        return Err("after_id 不能重复".to_string());
                    }
                    if value.is_empty() {
                        return Err("after_id 不能为空".to_string());
                    }
                    after_id = Some(value);
                }
                "kind" => {
                    if kind.is_some() {
                        return Err("kind 不能重复".to_string());
                    }
                    if value.is_empty() {
                        return Err("kind 不能为空".to_string());
                    }
                    kind = Some(value);
                }
                "status" => {
                    if status.is_some() {
                        return Err("status 不能重复".to_string());
                    }
                    let parsed = match value.as_str() {
                        "pending" => TaskStatus::Pending,
                        "running" => TaskStatus::Running,
                        "waiting" => TaskStatus::Waiting,
                        "sleeping" => TaskStatus::Sleeping,
                        "completing" => TaskStatus::Completing,
                        "terminal" => TaskStatus::Terminal,
                        _ => {
                            return Err(
                                "status 必须是 pending/running/waiting/sleeping/completing/terminal"
                                    .to_string(),
                            );
                        }
                    };
                    status = Some(parsed);
                }
                "limit" => {
                    if limit.is_some() {
                        return Err("limit 不能重复".to_string());
                    }
                    let parsed = value
                        .parse::<usize>()
                        .map_err(|_| "limit 必须是 1..=1000 的整数".to_string())?;
                    if !(1..=1000).contains(&parsed) {
                        return Err("limit 必须在 1..=1000 之间".to_string());
                    }
                    limit = Some(parsed);
                }
                _ => return Err(format!("未知查询参数：{key}")),
            }
        }
        Ok(Self {
            after_id,
            kind,
            status,
            limit: limit.unwrap_or(200),
        })
    }
}

/// 封闭当前路由的查询参数表；未列入协议的拼写错误在读取状态 / 事件前返回 400。
fn reject_unknown_query(raw: &str, allowed: &[&str]) -> Result<(), String> {
    for pair in raw.split('&').filter(|pair| !pair.is_empty()) {
        let raw_key = pair.split_once('=').map_or(pair, |(key, _)| key);
        let key = decode_form_component(raw_key).map_err(|_| "查询参数名非法".to_string())?;
        if !allowed.contains(&key.as_str()) {
            return Err(format!("未知查询参数：{key}"));
        }
    }
    Ok(())
}

impl SubmissionsQuery {
    fn parse(raw: &str) -> Result<Self, String> {
        reject_unknown_query(raw, &["after_id", "limit", "turn"])?;
        let (after_id, limit) = parse_cursor_limit(raw, "after_id", "提交 id", 100, 1000)?;
        let turn = parse_turn_filter(raw)?;
        Ok(Self {
            after_id,
            limit,
            turn,
        })
    }
}

/// 解析单游标与 limit。未知参数沿用 events 端点的兼容策略忽略；已知参数必须
/// 使用 key=value、不可重复，值经 form-urlencoded 解码后再按 u64 / usize 解析。
fn parse_cursor_limit(
    raw: &str,
    cursor_key: &str,
    cursor_description: &str,
    default_limit: usize,
    max_limit: usize,
) -> Result<(Option<u64>, usize), String> {
    let mut after = None;
    let mut limit = None;
    for pair in raw.split('&').filter(|pair| !pair.is_empty()) {
        let (raw_key, raw_value) = match pair.split_once('=') {
            Some((key, value)) => (key, Some(value)),
            None => (pair, None),
        };
        // 查询采用 WHATWG form-urlencoded 的 + / percent 解码；无法形成 UTF-8
        // 的未知键按未知参数忽略，已知键的非法值在下面返回 400。
        let Ok(key) = decode_form_component(raw_key) else {
            continue;
        };
        let Some(value) = raw_value else {
            if key == cursor_key || key == "limit" {
                return Err(format!("{key} 必须使用 key=value 形式"));
            }
            continue;
        };
        if key == cursor_key {
            if after.is_some() {
                return Err(format!("{cursor_key} 不能重复"));
            }
            let value = decode_form_component(value)
                .map_err(|_| format!("{cursor_key} 必须是非负{cursor_description}"))?;
            let parsed = value
                .parse::<u64>()
                .map_err(|_| format!("{cursor_key} 必须是非负{cursor_description}"))?;
            after = Some(parsed);
            continue;
        }
        if key == "limit" {
            if limit.is_some() {
                return Err("limit 不能重复".to_string());
            }
            let value = decode_form_component(value)
                .map_err(|_| format!("limit 必须是 1..={max_limit} 的整数"))?;
            let parsed = value
                .parse::<usize>()
                .map_err(|_| format!("limit 必须是 1..={max_limit} 的整数"))?;
            if !(1..=max_limit).contains(&parsed) {
                return Err(format!("limit 必须在 1..={max_limit} 之间"));
            }
            limit = Some(parsed);
        }
    }
    Ok((after, limit.unwrap_or(default_limit)))
}

fn parse_turn_filter(raw: &str) -> Result<Option<u64>, String> {
    let mut turn = None;
    for pair in raw.split('&').filter(|pair| !pair.is_empty()) {
        let (raw_key, raw_value) = match pair.split_once('=') {
            Some((key, value)) => (key, Some(value)),
            None => (pair, None),
        };
        let Ok(key) = decode_form_component(raw_key) else {
            continue;
        };
        if key != "turn" {
            continue;
        }
        let Some(value) = raw_value else {
            return Err("turn 必须使用 key=value 形式".to_string());
        };
        if turn.is_some() {
            return Err("turn 不能重复".to_string());
        }
        let value =
            decode_form_component(value).map_err(|_| "turn 必须是非负轮次号".to_string())?;
        let parsed = value
            .parse::<u64>()
            .map_err(|_| "turn 必须是非负轮次号".to_string())?;
        turn = Some(parsed);
    }
    Ok(turn)
}

impl EventsQuery {
    fn parse(raw: &str, last_event_id: Option<&str>) -> Result<Self, String> {
        Self::parse_inner(raw, last_event_id, false)
    }

    fn parse_global(raw: &str, last_event_id: Option<&str>) -> Result<Self, String> {
        Self::parse_inner(raw, last_event_id, true)
    }

    fn parse_inner(
        raw: &str,
        last_event_id: Option<&str>,
        allow_turn_filter: bool,
    ) -> Result<Self, String> {
        let allowed = if allow_turn_filter {
            &["after_seq", "limit", "turn"][..]
        } else {
            &["after_seq", "limit"][..]
        };
        reject_unknown_query(raw, allowed)?;
        let (after_seq, limit) = parse_cursor_limit(raw, "after_seq", "账本序号", 200, 1000)?;
        let turn = if allow_turn_filter {
            parse_turn_filter(raw)?
        } else {
            None
        };
        let after_seq = match after_seq {
            Some(seq) => Some(seq),
            None => last_event_id
                .map(|value| {
                    value
                        .parse::<u64>()
                        .map_err(|_| "Last-Event-ID 必须是非负账本序号".to_string())
                })
                .transpose()?,
        };
        Ok(Self {
            after_seq,
            limit,
            turn,
        })
    }
}

async fn get_global_events(
    sock: &mut (impl AsyncRead + AsyncWrite + Unpin),
    handle: &HostHandle,
    raw_query: &str,
    head: bool,
) -> std::io::Result<()> {
    let query = match EventsQuery::parse_global(raw_query, None) {
        Ok(query) => query,
        Err(message) => {
            return respond_json(head, sock, 400, "Bad Request", &error_json(&message)).await;
        }
    };
    let (mut visible, next_after_seq, has_more) = {
        let events = handle.global_events.lock().expect("宿主全局事件锁中毒");
        select_event_page(&events, query)
    };
    {
        let entries = handle.entries.lock().expect("宿主输入索引锁中毒");
        annotate_global_user_events(&mut visible, &entries);
    }
    let body = global_replay_page_json(visible, query, next_after_seq, has_more);
    respond_json(head, sock, 200, "OK", &body).await
}

fn annotate_global_user_events(
    events: &mut [serde_json::Value],
    entries: &HashMap<u64, FlowSubmission>,
) {
    for event in events {
        if event["type"] != "user" {
            continue;
        }
        let Some(seq) = event["seq"].as_u64() else {
            continue;
        };
        let Some(sub) = entries.get(&seq) else {
            continue;
        };
        let Some(object) = event.as_object_mut() else {
            continue;
        };
        object.insert("request_id".to_string(), serde_json::json!(sub.request_id));
        object.insert(
            "source".to_string(),
            serde_json::json!(source_name(sub.draft.source.as_deref())),
        );
        object.insert(
            "mode".to_string(),
            serde_json::json!(mode_name(sub.draft.mode)),
        );
        object.insert(
            "audience".to_string(),
            audience_json(sub.draft.audience.as_ref()),
        );
    }
}

/// 全局账本事件 SSE：连接建立先补发 `after_seq` / `Last-Event-ID` 之后的事件，
/// 后续由共享 watch 唤醒。与单 rid 流不同，它不属于某个会结束的 turn，因此平时保持
/// 打开；宿主驱动完成停止前收尾后，追平当前日志并关闭，客户端可用最后事件 id 重连。
async fn stream_global_events(
    sock: &mut (impl AsyncRead + AsyncWrite + Unpin),
    handle: &HostHandle,
    raw_query: &str,
    last_event_id: Option<&str>,
    head: bool,
) -> std::io::Result<()> {
    let query = match EventsQuery::parse_global(raw_query, last_event_id) {
        Ok(query) => query,
        Err(message) => {
            return respond_json(head, sock, 400, "Bad Request", &error_json(&message)).await;
        }
    };
    let response_head = format!(
        "HTTP/1.1 200 OK\r\n\
         date: {date}\r\n\
         content-type: text/event-stream; charset=utf-8\r\n\
         cache-control: no-store\r\n\
         connection: close\r\n\
         x-accel-buffering: no\r\n\r\n",
        date = httpdate::fmt_http_date(SystemTime::now())
    );
    if head {
        write_http_frame(sock, &response_head).await?;
        let _ = sock.shutdown().await;
        return Ok(());
    }

    let mut changes = handle.changes.subscribe();
    let mut driver_done = handle.driver_done.subscribe();
    let mut driver_finished = *driver_done.borrow();
    let mut cursor = query.after_seq;
    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + SSE_HEARTBEAT_INTERVAL,
        SSE_HEARTBEAT_INTERVAL,
    );
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);

    write_http_frame(sock, &response_head).await?;
    write_http_frame(sock, "retry: 1000\n\n").await?;

    loop {
        let page_query = EventsQuery {
            after_seq: cursor,
            limit: query.limit,
            turn: query.turn,
        };
        let (mut batch, has_more) = {
            let events = handle.global_events.lock().expect("宿主全局事件锁中毒");
            let (batch, _, has_more) = select_event_page(&events, page_query);
            (batch, has_more)
        };
        if !batch.is_empty() {
            {
                let entries = handle.entries.lock().expect("宿主输入索引锁中毒");
                annotate_global_user_events(&mut batch, &entries);
            }
            for event in &batch {
                let seq = event["seq"].as_u64().unwrap_or(cursor.unwrap_or(0));
                let frame = format!("id: {seq}\nevent: ledger\ndata: {event}\n\n");
                write_http_frame(sock, &frame).await?;
            }
            if let Some(seq) = batch.last().and_then(|event| event["seq"].as_u64()) {
                cursor = Some(seq);
            }
        }
        // 首屏积压时连续排空，不为每一页等待一次新的账本变化。
        if has_more {
            continue;
        }
        if driver_finished || *driver_done.borrow() {
            break;
        }

        let mut discarded = [0u8; 256];
        let mut disconnected = false;
        tokio::select! {
            changed = changes.changed() => {
                if changed.is_err() {
                    break;
                }
            }
            done = driver_done.changed() => {
                if done.is_err() || *driver_done.borrow() {
                    driver_finished = true;
                }
            }
            _ = heartbeat.tick() => {
                write_http_frame(sock, ": keep-alive\n\n").await?;
            }
            read = sock.read(&mut discarded) => {
                match read {
                    Ok(0) | Err(_) => disconnected = true,
                    Ok(_) => {}
                }
            }
        }
        if disconnected {
            break;
        }
    }
    let _ = sock.shutdown().await;
    Ok(())
}

async fn get_submission_events(
    sock: &mut (impl AsyncRead + AsyncWrite + Unpin),
    handle: &HostHandle,
    request_id: &str,
    raw_query: &str,
    head: bool,
) -> std::io::Result<()> {
    let known = handle
        .state
        .lock()
        .expect("宿主状态锁中毒")
        .contains_key(request_id);
    if !known {
        return respond_json(head, sock, 404, "Not Found", &error_json("未知 request_id")).await;
    }
    let query = match EventsQuery::parse(raw_query, None) {
        Ok(query) => query,
        Err(message) => {
            return respond_json(head, sock, 400, "Bad Request", &error_json(&message)).await;
        }
    };
    // 已接收但尚未落账 / 尚未关联 entry_seq 时没有 turn 历史，返回空列表而不是 404：
    // rid 已被宿主接受，只是还没有可重放事实。只在锁内取结构化快照并序列化本页，
    // 不把整份 events JSON 克隆到锁外再解析。
    let body = {
        let replay_table = handle.replays.lock().expect("宿主重放锁中毒");
        match replay_table.get(request_id) {
            Some(snapshot) => snapshot.page_json(query),
            None => empty_replay_page_json(request_id, query),
        }
    };
    respond_json(head, sock, 200, "OK", &body).await
}

/// SSE 流只推送该 rid 所属 turn 的可见账本事件与状态变化。连接建立时先补发
/// `after_seq` 之后的现有事件，之后由 watch 合并唤醒；慢客户端不会撑大无界队列。
/// 有 entry_seq 的终态必须等完整 TurnEnded 快照，避免崩溃恢复补事件时提前关闭；
/// 无 entry_seq 的撤回 / 步前中止没有所属 turn，可在 unanswered 状态后结束。
async fn stream_submission_events(
    sock: &mut (impl AsyncRead + AsyncWrite + Unpin),
    handle: &HostHandle,
    request_id: &str,
    raw_query: &str,
    last_event_id: Option<&str>,
    head: bool,
) -> std::io::Result<()> {
    let known = handle
        .state
        .lock()
        .expect("宿主状态锁中毒")
        .contains_key(request_id);
    if !known {
        return respond_json(head, sock, 404, "Not Found", &error_json("未知 request_id")).await;
    }
    let query = match EventsQuery::parse(raw_query, last_event_id) {
        Ok(query) => query,
        Err(message) => {
            return respond_json(head, sock, 400, "Bad Request", &error_json(&message)).await;
        }
    };
    let response_head = format!(
        "HTTP/1.1 200 OK\r\n\
         date: {date}\r\n\
         content-type: text/event-stream; charset=utf-8\r\n\
         cache-control: no-store\r\n\
         connection: close\r\n\
         x-accel-buffering: no\r\n\r\n",
        date = httpdate::fmt_http_date(SystemTime::now())
    );
    if head {
        write_http_frame(sock, &response_head).await?;
        let _ = sock.shutdown().await;
        return Ok(());
    }
    let mut changes = handle.changes.subscribe();
    let mut driver_done = handle.driver_done.subscribe();
    let mut driver_finished = *driver_done.borrow();
    let mut deltas = handle.deltas.subscribe();
    let mut tool_progress = handle.tool_progress.subscribe();
    let mut tool_calls = handle.tool_calls.subscribe();
    let mut cursor = query.after_seq;
    let mut current_turn = None;
    let mut last_status = None;

    write_http_frame(sock, &response_head).await?;
    write_http_frame(sock, "retry: 1000\n\n").await?;

    // 首拍延后，避免连接刚建立就发送无意义注释；错过的心跳不补发一串。
    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + SSE_HEARTBEAT_INTERVAL,
        SSE_HEARTBEAT_INTERVAL,
    );
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        // watch 可能先于 delta 广播唤醒；处理终态前先排空已排队的文本块，
        // 否则连接可能在发送最后一个 delta 前就 done / close。
        loop {
            match deltas.try_recv() {
                Ok(delta) if current_turn == Some(delta.turn) => {
                    write_model_delta(sock, &delta).await?;
                }
                Ok(_) => {}
                Err(broadcast::error::TryRecvError::Lagged(_)) => {
                    write_resync(sock, "delta_lagged").await?;
                }
                Err(broadcast::error::TryRecvError::Empty) => break,
                Err(broadcast::error::TryRecvError::Closed) => break,
            }
        }

        loop {
            match tool_progress.try_recv() {
                Ok(progress) if current_turn == Some(progress.turn) => {
                    write_tool_progress(sock, &progress).await?;
                }
                Ok(_) => {}
                Err(broadcast::error::TryRecvError::Lagged(_)) => {
                    write_resync(sock, "tool_progress_lagged").await?;
                }
                Err(broadcast::error::TryRecvError::Empty) => break,
                Err(broadcast::error::TryRecvError::Closed) => break,
            }
        }

        loop {
            match tool_calls.try_recv() {
                Ok(call) if current_turn == Some(call.turn) => {
                    write_tool_call(sock, &call).await?;
                }
                Ok(_) => {}
                Err(broadcast::error::TryRecvError::Lagged(_)) => {
                    write_resync(sock, "tool_call_lagged").await?;
                }
                Err(broadcast::error::TryRecvError::Empty) => break,
                Err(broadcast::error::TryRecvError::Closed) => break,
            }
        }

        let (status, turn, events, complete) = {
            let table = handle.state.lock().expect("宿主状态锁中毒");
            let replay_table = handle.replays.lock().expect("宿主重放锁中毒");
            let Some(status) = table.get(request_id).cloned() else {
                break;
            };
            let snapshot = replay_table.get(request_id);
            let turn = snapshot.map(|snapshot| snapshot.turn);
            let events = snapshot.map(|snapshot| snapshot.events.clone());
            (
                status,
                turn,
                events,
                snapshot.is_some_and(|snapshot| snapshot.complete),
            )
        };
        current_turn = turn;

        let mut batch = Vec::new();
        if let Some(events) = events {
            let events = events.lock().expect("宿主事件锁中毒");
            let start = first_event_after(&events, cursor);
            batch.extend(events[start..].iter().cloned());
        }
        if let Some(seq) = batch.last().and_then(|event| event["seq"].as_u64()) {
            cursor = Some(seq);
        }
        for event in &batch {
            let seq = event["seq"].as_u64().unwrap_or(cursor.unwrap_or(0));
            let frame = format!("id: {seq}\nevent: ledger\ndata: {event}\n\n");
            write_http_frame(sock, &frame).await?;
        }

        if last_status.as_ref() != Some(&status) {
            let frame = format!("event: status\ndata: {status}\n\n");
            write_http_frame(sock, &frame).await?;
            last_status = Some(status.clone());
        }

        if stream_should_close(&status, complete) {
            let done = serde_json::json!({ "request_id": request_id }).to_string();
            let frame = format!("event: done\ndata: {done}\n\n");
            write_http_frame(sock, &frame).await?;
            break;
        }
        // 排队 / 未结算请求没有终态，不能等一个不会到来的 done。驱动已完成停止前
        // 最后一次发布后关闭连接；客户端可按 retry 重连，并用 Last-Event-ID 续读。
        if driver_finished || *driver_done.borrow() {
            break;
        }

        let mut discarded = [0u8; 256];
        let mut disconnected = false;
        let (delta, progress, call) = tokio::select! {
            changed = changes.changed() => {
                if changed.is_err() {
                    break;
                }
                (None, None, None)
            }
            done = driver_done.changed() => {
                if done.is_err() || *driver_done.borrow() {
                    driver_finished = true;
                }
                (None, None, None)
            }
            delta = deltas.recv() => (Some(delta), None, None),
            progress = tool_progress.recv() => (None, Some(progress), None),
            call = tool_calls.recv() => (None, None, Some(call)),
            _ = heartbeat.tick() => {
                write_http_frame(sock, ": keep-alive\n\n").await?;
                (None, None, None)
            }
            read = sock.read(&mut discarded) => {
                match read {
                    Ok(0) | Err(_) => disconnected = true,
                    Ok(_) => {}
                }
                (None, None, None)
            }
        };
        if disconnected {
            break;
        }
        if let Some(delta) = delta {
            match delta {
                Ok(delta) if current_turn == Some(delta.turn) => {
                    write_model_delta(sock, &delta).await?;
                }
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    write_resync(sock, "delta_lagged").await?;
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
        if let Some(progress) = progress {
            match progress {
                Ok(progress) if current_turn == Some(progress.turn) => {
                    write_tool_progress(sock, &progress).await?;
                }
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    write_resync(sock, "tool_progress_lagged").await?;
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
        if let Some(call) = call {
            match call {
                Ok(call) if current_turn == Some(call.turn) => {
                    write_tool_call(sock, &call).await?;
                }
                Ok(_) => {}
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    write_resync(sock, "tool_call_lagged").await?;
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    }
    let _ = sock.shutdown().await;
    Ok(())
}

/// 写净一段响应（完整 JSON 或单个 SSE 帧）并 flush。超时会取消本次写 future；调用方随即因错误结束连接并关闭 socket，
/// 因此不尝试在超时后复用已经写了一半的 HTTP 响应。
async fn write_http_frame<W>(writer: &mut W, frame: &str) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let write = async {
        writer.write_all(frame.as_bytes()).await?;
        writer.flush().await
    };
    match timeout(HTTP_WRITE_TIMEOUT, write).await {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "HTTP 响应写超时，关闭慢客户端连接",
        )),
    }
}

async fn write_model_delta(
    sock: &mut (impl AsyncRead + AsyncWrite + Unpin),
    delta: &LiveModelDelta,
) -> std::io::Result<()> {
    let data = serde_json::json!({
        "turn": delta.turn,
        "step": delta.step,
        "index": delta.index,
        "delta": delta.delta,
    });
    let event_name = delta.kind.event_name();
    let frame = format!("event: {event_name}\ndata: {data}\n\n");
    write_http_frame(sock, &frame).await
}

async fn write_tool_progress(
    sock: &mut (impl AsyncRead + AsyncWrite + Unpin),
    progress: &LiveToolProgress,
) -> std::io::Result<()> {
    let data = serde_json::json!({
        "turn": progress.turn,
        "step": progress.step,
        "call_id": progress.call_id,
        "name": progress.name,
        "text": progress.text,
    });
    let frame = format!("event: tool_progress\ndata: {data}\n\n");
    write_http_frame(sock, &frame).await
}

async fn write_tool_call(
    sock: &mut (impl AsyncRead + AsyncWrite + Unpin),
    call: &LiveToolCall,
) -> std::io::Result<()> {
    let (event_name, data) = match &call.kind {
        LiveToolCallKind::Start { call_id, name } => (
            "tool_call_start",
            serde_json::json!({
                "turn": call.turn,
                "step": call.step,
                "index": call.index,
                "call_id": call_id,
                "name": name,
            }),
        ),
        LiveToolCallKind::ArgumentsDelta { arguments_delta } => (
            "tool_call_arguments_delta",
            serde_json::json!({
                "turn": call.turn,
                "step": call.step,
                "index": call.index,
                "arguments_delta": arguments_delta,
            }),
        ),
        LiveToolCallKind::End {
            call_id,
            name,
            arguments,
        } => (
            "tool_call_end",
            serde_json::json!({
                "turn": call.turn,
                "step": call.step,
                "index": call.index,
                "call_id": call_id,
                "name": name,
                "arguments": arguments,
            }),
        ),
    };
    let frame = format!("event: {event_name}\ndata: {data}\n\n");
    write_http_frame(sock, &frame).await
}

async fn write_resync(
    sock: &mut (impl AsyncRead + AsyncWrite + Unpin),
    reason: &str,
) -> std::io::Result<()> {
    let data = serde_json::json!({ "reason": reason });
    let frame = format!("event: resync\ndata: {data}\n\n");
    write_http_frame(sock, &frame).await
}

fn stream_should_close(status_json: &str, complete: bool) -> bool {
    let Ok(status) = serde_json::from_str::<serde_json::Value>(status_json) else {
        return false;
    };
    let terminal = matches!(
        status["status"].as_str(),
        Some("answered" | "done" | "unanswered")
    );
    if !terminal {
        return false;
    }
    let has_entry = status
        .get("entry_seq")
        .is_some_and(|entry_seq| !entry_seq.is_null());
    !has_entry || complete
}

/// POST 接收后、内核落账前的临时状态；驱动投影发布后即被权威结果覆盖。
fn accepted_json(request_id: &str) -> String {
    serde_json::json!({
        "request_id": request_id,
        "status": "accepted",
        "detail": "已进入宿主易失通道，等待驱动落账",
        "entry_seq": null,
        "result": null,
        "source": null,
        "mode": null,
        "audience": null,
    })
    .to_string()
}

/// 启动首屏：把账本恢复出的全部提交发布到状态表。
fn publish_flow(state: &StateTable, replays: &ReplayTable, flow: &InboxFlow, agent: &Agent) {
    publish_selected_flow(state, replays, flow, agent, None);
}

/// 一次驱动结束后只对账本次变化的提交。集合先整体取出，发布期间不持有脏 id 锁；
/// 正常轮次已由 `on_turn_ended` 发布最终状态 / 历史，完整且未变的快照仍会跳过。
fn publish_dirty_flow(
    state: &StateTable,
    replays: &ReplayTable,
    dirty: &DirtyTable,
    flow: &InboxFlow,
    agent: &Agent,
) {
    let changed = std::mem::take(&mut *dirty.lock().expect("宿主脏 id 锁中毒"));
    if changed.is_empty() {
        return;
    }
    publish_selected_flow(state, replays, flow, agent, Some(&changed));
}

fn publish_selected_flow(
    state: &StateTable,
    replays: &ReplayTable,
    flow: &InboxFlow,
    agent: &Agent,
    only_ids: Option<&HashSet<u64>>,
) {
    let selected: Vec<&FlowSubmission> = match only_ids {
        Some(ids) => ids
            .iter()
            .filter_map(|id| flow.submissions.get(id))
            .collect(),
        None => flow.submissions.values().collect(),
    };
    let mut table = state.lock().expect("宿主状态锁中毒");
    let mut replay_table = replays.lock().expect("宿主重放锁中毒");
    let pending: Vec<&FlowSubmission> = selected
        .into_iter()
        .filter(|sub| {
            if table.contains_key(&sub.request_id)
                && replay_table
                    .get(&sub.request_id)
                    .is_some_and(|snapshot| snapshot.complete && snapshot.sub == **sub)
            {
                return false;
            }
            // 运行期 queued / claimed / unanswered 已由 on_inbox_changed 发布。
            // 没有 entry_seq 就没有 turn 历史需要补，收尾不必再生成一遍相同 JSON；
            // answered/done 与有历史的恢复提交仍走下面的最终发布 / 补事件路径。
            if only_ids.is_some()
                && sub.entry_seq.is_none()
                && table.contains_key(&sub.request_id)
                && matches!(
                    sub.status,
                    FlowStatus::Queued
                        | FlowStatus::Claimed { .. }
                        | FlowStatus::Settled(SettleOutcome::Unanswered { .. })
                )
            {
                return false;
            }
            true
        })
        .collect();
    let wanted: HashSet<u64> = pending.iter().filter_map(|sub| sub.entry_seq).collect();
    // 即使启动首屏需要全部 rid，也只物化它们实际命中的 turn；正常脏收尾通常只有
    // 当前恢复 / 结束轮，不再复制账本里所有旧 turn 的 records。
    let histories = agent
        .session
        .history()
        .turn_histories_for_user_seqs(&wanted);
    let mut projected_turns: HashMap<u64, SharedEvents> = HashMap::new();
    for sub in pending {
        let history = sub
            .entry_seq
            .and_then(|seq| histories.get(&seq))
            .map(|history| &**history);
        let events = history.map(|history| {
            projected_turns
                .entry(history.turn)
                .or_insert_with(|| ReplaySnapshot::events_from_history(history))
                .clone()
        });
        publish_submission(&mut table, &mut replay_table, sub, history, events);
    }
}

/// 发布一条提交的状态快照；有所属 turn 历史时同时刷新 events 重放表。
fn publish_submission(
    table: &mut HashMap<String, String>,
    replay_table: &mut HashMap<String, ReplaySnapshot>,
    sub: &FlowSubmission,
    history: Option<&TurnHistory>,
    events: Option<SharedEvents>,
) {
    // 仅成功终态返回共享回复；排队 / 运行中 / 撤回 / 中止 / 失败均为 null，
    // 不把中止残文或未完成输出当作该请求的最终结果。
    let result = if matches!(
        sub.status,
        FlowStatus::Settled(SettleOutcome::Answered | SettleOutcome::Done)
    ) {
        history.and_then(|history| history.text.as_deref())
    } else {
        None
    };
    let turn = sub.turn.or_else(|| history.map(|history| history.turn));
    table.insert(
        sub.request_id.clone(),
        submission_json_with_turn(sub, result, turn),
    );
    // events 与最终 result 不同：中止 / 失败轮也可重放已落账的部分工具链路，
    // 便于工作三屏排查；尚未关联 entry_seq 的提交继续沿用上一次空快照。
    if let Some(history) = history {
        let events = events.unwrap_or_else(|| ReplaySnapshot::events_from_history(history));
        let complete = history.records.iter().any(|record| {
            matches!(
                &record.event,
                Event::TurnEnded { turn, .. } if *turn == history.turn
            )
        });
        replay_table.insert(
            sub.request_id.clone(),
            ReplaySnapshot {
                sub: sub.clone(),
                turn: history.turn,
                events,
                complete,
            },
        );
    }
}

/// 启动时构造跨 turn 时间线。`TurnStarted` 本身与 Inbox 控制事件不进入 UI，
/// 但它会更新后续可见事件的 turn 归属。
fn global_events_from_records(records: &[Record]) -> Vec<serde_json::Value> {
    let mut turn = None;
    let mut events = Vec::new();
    for record in records {
        if let Event::TurnStarted { turn: started } = &record.event {
            turn = Some(*started);
        }
        let Some(mut event) = replay_event(record.seq, record.ts_ms, &record.event) else {
            continue;
        };
        if let (Some(turn), Some(object)) = (turn, event.as_object_mut()) {
            object.insert("turn".to_string(), serde_json::json!(turn));
        }
        events.push(event);
    }
    events
}

/// 把一条原始账本事实投影成稳定、精简的 UI 事件；不暴露系统上下文、Inbox 控制事件、
/// 思考签名 / reasoning 或厂商私有 replay 数据。工具链路统一使用 `call_id`。
fn replay_event(seq: u64, ts_ms: u64, event: &Event) -> Option<serde_json::Value> {
    let mut json = match event {
        Event::User(text) => serde_json::json!({
            "seq": seq, "type": "user", "text": text,
        }),
        Event::UserParts { text, .. } => serde_json::json!({
            "seq": seq, "type": "user", "text": text,
        }),
        Event::Assistant { text, calls, .. } => {
            let calls: Vec<serde_json::Value> = calls
                .iter()
                .map(|call| {
                    serde_json::json!({
                        "call_id": call.id,
                        "name": call.name,
                        "arguments": call.arguments,
                    })
                })
                .collect();
            serde_json::json!({
                "seq": seq,
                "type": "assistant",
                "text": text,
                "calls": calls,
            })
        }
        Event::ToolStarted { call_id } => serde_json::json!({
            "seq": seq, "type": "tool_started", "call_id": call_id,
        }),
        Event::ToolResult {
            call_id,
            is_error,
            content,
        } => serde_json::json!({
            "seq": seq,
            "type": "tool_result",
            "call_id": call_id,
            "is_error": is_error,
            "content": content,
        }),
        Event::StepStarted { step, .. } => serde_json::json!({
            "seq": seq, "type": "step_started", "step": step,
        }),
        Event::StepEnded { step, .. } => serde_json::json!({
            "seq": seq, "type": "step_ended", "step": step,
        }),
        Event::TurnEnded { reason, .. } => serde_json::json!({
            "seq": seq,
            "type": "turn_ended",
            "reason": serde_json::to_value(reason).unwrap_or(serde_json::Value::Null),
        }),
        _ => return None,
    };
    json.as_object_mut()
        .expect("所有可见账本事件都应是 JSON 对象")
        .insert("ts_ms".to_string(), serde_json::json!(ts_ms));
    Some(json)
}

fn empty_replay_page_json(request_id: &str, query: EventsQuery) -> String {
    replay_page_json(
        request_id,
        None,
        None,
        Vec::new(),
        query,
        query.after_seq.unwrap_or(0),
        false,
    )
}

fn select_event_page(
    events: &[serde_json::Value],
    query: EventsQuery,
) -> (Vec<serde_json::Value>, u64, bool) {
    let start = first_event_after(events, query.after_seq);
    let mut visible = Vec::with_capacity(query.limit.min(events.len() - start));
    let mut has_more = false;
    for event in &events[start..] {
        if query
            .turn
            .is_some_and(|turn| event["turn"].as_u64() != Some(turn))
        {
            continue;
        }
        if visible.len() == query.limit {
            has_more = true;
            break;
        }
        visible.push(event.clone());
    }
    let next_after_seq = visible
        .last()
        .and_then(|event| event["seq"].as_u64())
        .unwrap_or(query.after_seq.unwrap_or(0));
    (visible, next_after_seq, has_more)
}

fn replay_page_json(
    request_id: &str,
    turn: Option<u64>,
    sub: Option<&FlowSubmission>,
    events: Vec<serde_json::Value>,
    query: EventsQuery,
    next_after_seq: u64,
    has_more: bool,
) -> String {
    serde_json::json!({
        "request_id": request_id,
        "turn": turn,
        "entry_seq": sub.and_then(|sub| sub.entry_seq),
        "source": sub.map(|sub| source_name(sub.draft.source.as_deref())),
        "mode": sub.map(|sub| mode_name(sub.draft.mode)),
        "audience": sub.map(|sub| audience_json(sub.draft.audience.as_ref())),
        "events": events,
        "after_seq": query.after_seq.unwrap_or(0),
        "next_after_seq": next_after_seq,
        "has_more": has_more,
        "limit": query.limit,
    })
    .to_string()
}

fn global_replay_page_json(
    events: Vec<serde_json::Value>,
    query: EventsQuery,
    next_after_seq: u64,
    has_more: bool,
) -> String {
    serde_json::json!({
        "events": events,
        "after_seq": query.after_seq.unwrap_or(0),
        "next_after_seq": next_after_seq,
        "has_more": has_more,
        "limit": query.limit,
        "turn": query.turn,
    })
    .to_string()
}

const INPUT_PREVIEW_MAX_CHARS: usize = 160;

fn input_preview(text: &str) -> (String, bool) {
    let mut chars = text.chars();
    let mut preview: String = chars.by_ref().take(INPUT_PREVIEW_MAX_CHARS).collect();
    let truncated = chars.next().is_some();
    if truncated {
        preview.push('…');
    }
    (preview, truncated)
}

fn submission_json_with_turn(
    sub: &FlowSubmission,
    result: Option<&str>,
    turn: Option<u64>,
) -> String {
    let (status, detail) = match &sub.status {
        FlowStatus::Queued => ("queued", None),
        FlowStatus::Claimed { opened: false } => ("claimed", None),
        FlowStatus::Claimed { opened: true } => ("running", None),
        FlowStatus::Settled(SettleOutcome::Answered) => ("answered", None),
        FlowStatus::Settled(SettleOutcome::Done) => ("done", None),
        FlowStatus::Settled(SettleOutcome::Unanswered { reason }) => {
            ("unanswered", Some(reason.clone()))
        }
    };
    let draft = &sub.draft;
    let (text_preview, text_truncated) = input_preview(&draft.input.text);
    serde_json::json!({
        "id": sub.id,
        "request_id": sub.request_id,
        "status": status,
        "detail": detail,
        "entry_seq": sub.entry_seq,
        "turn": turn,
        "created_ts_ms": sub.created_ts_ms,
        "result": result,
        "source": source_name(draft.source.as_deref()),
        "mode": mode_name(draft.mode),
        "audience": audience_json(draft.audience.as_ref()),
        "text_preview": text_preview,
        "text_truncated": text_truncated,
        "image_count": draft.input.images.len(),
    })
    .to_string()
}

fn mode_name(mode: QueueMode) -> &'static str {
    match mode {
        QueueMode::FollowUp => "follow_up",
        QueueMode::Steer => "steer",
    }
}

fn find_body_start(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4)
}

/// 在原始路径段拆分完成后解码 request_id（RFC 3986：先拆组件再解码，避免 `%2F`
/// 被误当成路由分隔符）。本项目只把结果用于 HashMap 键，不拼文件路径；非法转义
/// 或解码后不是 UTF-8 时返回 400，而不是静默查另一个键。
fn decode_path_segment(raw: &str) -> Result<String, ()> {
    let bytes = raw.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'%' {
            decoded.push(bytes[i]);
            i += 1;
            continue;
        }
        let high = *bytes.get(i + 1).ok_or(())?;
        let low = *bytes.get(i + 2).ok_or(())?;
        let hex = |byte| match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        };
        decoded.push((hex(high).ok_or(())? << 4) | hex(low).ok_or(())?);
        i += 3;
    }
    String::from_utf8(decoded).map_err(|_| ())
}

/// 查询名 / 值按 application/x-www-form-urlencoded 解码：字面 `+` 表示空格，
/// `%2B` 经路径组件解码后仍为加号。这里复用严格 UTF-8 与非法转义检查；
/// 进入路由前的 request-target 校验已拒绝畸形 `%` 转义。
fn decode_form_component(raw: &str) -> Result<String, ()> {
    decode_path_segment(&raw.replace('+', " "))
}

fn error_json(message: &str) -> String {
    serde_json::json!({ "error": message }).to_string()
}

async fn respond_stopping(
    head: bool,
    sock: &mut (impl AsyncRead + AsyncWrite + Unpin),
) -> std::io::Result<()> {
    respond_json(
        head,
        sock,
        503,
        "Service Unavailable",
        &error_json("宿主正在停止，不再接受新提交"),
    )
    .await
}

async fn respond_withdraw_error(
    head: bool,
    sock: &mut (impl AsyncRead + AsyncWrite + Unpin),
    error: std::io::Error,
) -> std::io::Result<()> {
    if error.kind() == std::io::ErrorKind::Interrupted {
        respond_json(
            head,
            sock,
            503,
            "Service Unavailable",
            &error_json("宿主停止收尾已结束，不再接受撤回"),
        )
        .await
    } else {
        respond_storage_unavailable(head, sock).await
    }
}

async fn respond_storage_unavailable(
    head: bool,
    sock: &mut (impl AsyncRead + AsyncWrite + Unpin),
) -> std::io::Result<()> {
    respond_json(
        head,
        sock,
        503,
        "Service Unavailable",
        &error_json("账本存储不可写，需检查磁盘并重启宿主"),
    )
    .await
}

async fn respond_json<W>(
    head: bool,
    sock: &mut W,
    status: u16,
    reason: &str,
    body: &str,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    respond_json_with_allow_mode(sock, status, reason, body, None, head).await
}

async fn respond_method_not_allowed<W>(
    head: bool,
    sock: &mut W,
    allow: &str,
    message: &str,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    respond_json_with_allow_mode(
        sock,
        405,
        "Method Not Allowed",
        &error_json(message),
        Some(allow),
        head,
    )
    .await
}

async fn respond_json_with_allow_mode<W>(
    sock: &mut W,
    status: u16,
    reason: &str,
    body: &str,
    allow: Option<&str>,
    head: bool,
) -> std::io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let allow = allow
        .map(|methods| format!("allow: {methods}\r\n"))
        .unwrap_or_default();
    let headers = format!(
        "HTTP/1.1 {status} {reason}\r\n\
         date: {date}\r\n\
         cache-control: no-store\r\n\
         content-type: application/json; charset=utf-8\r\n\
         content-length: {len}\r\n\
         {allow}connection: close\r\n\r\n",
        date = httpdate::fmt_http_date(SystemTime::now()),
        len = body.len()
    );
    if head {
        write_http_frame(sock, &headers).await?;
    } else {
        write_http_frame(sock, &format!("{headers}{body}")).await?;
    }
    let _ = sock.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inbox_flow::InboxEvent;
    use crate::store::NewSubmission;

    struct UnusedModel;

    impl crate::ports::Model for UnusedModel {
        fn stream<'a>(
            &'a self,
            _request: &'a crate::types::ModelRequest,
            _cancel: &'a crate::ports::CancelToken,
        ) -> Result<crate::ports::ModelStream<'a>, crate::types::ModelError> {
            unreachable!("只读发布测试不应调用模型")
        }
    }

    async fn raw_roundtrip(addr: std::net::SocketAddr, request: &[u8]) -> String {
        let mut stream = TcpStream::connect(addr).await.expect("测试应能连接宿主");
        stream.write_all(request).await.expect("测试请求应能写出");
        let mut response = Vec::new();
        timeout(Duration::from_secs(2), stream.read_to_end(&mut response))
            .await
            .expect("宿主应在测试时限内响应")
            .expect("测试响应应能读完");
        String::from_utf8_lossy(&response).into_owned()
    }

    fn submitted_pair() -> InboxFlow {
        let mut flow = InboxFlow::default();
        for id in 1..=2 {
            let event = InboxEvent::Submitted {
                id,
                draft: NewSubmission::user_text(format!("rid-{id}"), "hello"),
            };
            flow.apply(&event).expect("测试提交应合法");
        }
        flow
    }

    fn claimed_pair() -> InboxFlow {
        let mut flow = submitted_pair();
        flow.apply(&InboxEvent::Claimed { ids: vec![1, 2] })
            .expect("测试认领批次应合法");
        flow
    }

    #[test]
    fn global_event_restore_tracks_turns_and_skips_control_records() {
        let records = vec![
            Record {
                seq: 0,
                ts_ms: 1000,
                event: Event::TurnStarted { turn: 1 },
            },
            Record {
                seq: 1,
                ts_ms: 1001,
                event: Event::User("第一轮".into()),
            },
            Record {
                seq: 2,
                ts_ms: 2000,
                event: Event::TurnStarted { turn: 2 },
            },
            Record {
                seq: 3,
                ts_ms: 2001,
                event: Event::User("第二轮".into()),
            },
        ];
        let events = global_events_from_records(&records);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["seq"], 1);
        assert_eq!(events[0]["ts_ms"], 1001);
        assert_eq!(events[0]["turn"], 1);
        assert_eq!(events[1]["seq"], 3);
        assert_eq!(events[1]["ts_ms"], 2001);
        assert_eq!(events[1]["turn"], 2);
    }

    #[test]
    fn default_event_page_includes_seq_zero_but_explicit_zero_cursor_is_exclusive() {
        let flow = submitted_pair();
        let snapshot = ReplaySnapshot {
            sub: flow.submissions[&1].clone(),
            turn: 1,
            events: Arc::new(Mutex::new(vec![
                serde_json::json!({ "seq": 0, "kind": "user" }),
                serde_json::json!({ "seq": 1, "kind": "assistant" }),
            ])),
            complete: true,
        };
        let seqs = |query| {
            let page: serde_json::Value = serde_json::from_str(&snapshot.page_json(query)).unwrap();
            page["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| event["seq"].as_u64().unwrap())
                .collect::<Vec<_>>()
        };

        let from_beginning = EventsQuery::parse("", None).unwrap();
        assert_eq!(seqs(from_beginning), vec![0, 1]);

        let explicit_zero = EventsQuery::parse("after_seq=0", None).unwrap();
        assert_eq!(seqs(explicit_zero), vec![1]);

        let reconnect_zero = EventsQuery::parse("", Some("0")).unwrap();
        assert_eq!(seqs(reconnect_zero), vec![1]);
    }

    #[test]
    fn http_image_validation_checks_base64_and_known_magic_bytes() {
        assert!(image_bytes_within_limits(0, 0));
        assert!(image_bytes_within_limits(
            MAX_IMAGE_BYTES,
            MAX_MESSAGE_IMAGE_BYTES
        ));
        assert!(!image_bytes_within_limits(MAX_IMAGE_BYTES + 1, 0));
        assert!(!image_bytes_within_limits(0, MAX_MESSAGE_IMAGE_BYTES + 1));

        for data in ["QUJD", "YQ=="] {
            assert!(normalize_http_images(&mut [ImagePart::new(
                data,
                "image/svg+xml"
            )]));
        }
        for data in ["", "not base64!", "QU JD", "QUJD\n", "_-8=", "YQ"] {
            assert!(!normalize_http_images(&mut [ImagePart::new(
                data,
                "image/png"
            )]));
        }
        for mime in ["application/pdf", "image/"] {
            assert!(!normalize_http_images(&mut [ImagePart::new("QUJD", mime)]));
        }
        for mime in ["image/png space", "image/a,b", "image/é"] {
            assert!(!normalize_http_images(&mut [ImagePart::new("YQ==", mime)]));
        }
        for mime in [
            "image/svg+xml; charset",
            "image/svg+xml; =basic",
            "image/svg+xml; charset=basic space",
            "image/svg+xml; charset=",
            "image/svg+xml; name=\"unterminated",
            "image/svg+xml; name=\"a\"b\"",
            "image/svg+xml; name=\"a\\\u{1}b\"",
        ] {
            assert!(!normalize_http_images(&mut [ImagePart::new("YQ==", mime)]));
        }
        assert!(normalize_http_images(&mut [ImagePart::new(
            "YQ==",
            "image/svg+xml; profile=basic"
        )]));
        assert!(normalize_http_images(&mut [ImagePart::new(
            "YQ==",
            "image/svg+xml; name=\"a\\\"b.jpg\""
        )]));
        assert!(normalize_http_images(&mut [ImagePart::new(
            "YQ==",
            "image/svg+xml; name=\"a;b\""
        )]));
        assert!(normalize_http_images(&mut [ImagePart::new(
            "iVBORw0KGgoAAAANSUhEUg==",
            "image/png; name=\"photo.jpg\""
        )]));
        for mime in ["", "   "] {
            assert!(!normalize_http_images(&mut [ImagePart::new("QUJD", mime)]));
        }
    }

    #[test]
    fn http_image_validation_png() {
        use base64::Engine as _;

        // 仅 PNG 签名、缺 IHDR chunk 的前缀不能通过。
        assert!(!normalize_http_images(&mut [ImagePart::new(
            "iVBORw0KGgo=",
            "image/png"
        )]));
        // 只验证 IHDR 头部前缀，不声称完整解码图片。
        assert!(normalize_http_images(&mut [ImagePart::new(
            "iVBORw0KGgoAAAANSUhEUg==",
            "image/png"
        )]));
        let mut large_edge_png = Vec::new();
        large_edge_png.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        large_edge_png.extend_from_slice(&13u32.to_be_bytes());
        large_edge_png.extend_from_slice(b"IHDR");
        large_edge_png.extend_from_slice(&65_536u32.to_be_bytes());
        large_edge_png.extend_from_slice(&1u32.to_be_bytes());
        let large_edge_b64 = base64::engine::general_purpose::STANDARD.encode(&large_edge_png);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            large_edge_b64,
            "image/png"
        )]));
        let mut large_pixels_png = Vec::new();
        large_pixels_png.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        large_pixels_png.extend_from_slice(&13u32.to_be_bytes());
        large_pixels_png.extend_from_slice(b"IHDR");
        large_pixels_png.extend_from_slice(&8_001u32.to_be_bytes());
        large_pixels_png.extend_from_slice(&8_001u32.to_be_bytes());
        let large_pixels_b64 = base64::engine::general_purpose::STANDARD.encode(&large_pixels_png);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            large_pixels_b64,
            "image/png"
        )]));
        for zero_dimensions in [[0u32, 1u32], [1u32, 0u32]] {
            let mut zero_dimension_png = Vec::new();
            zero_dimension_png.extend_from_slice(b"\x89PNG\r\n\x1a\n");
            zero_dimension_png.extend_from_slice(&13u32.to_be_bytes());
            zero_dimension_png.extend_from_slice(b"IHDR");
            zero_dimension_png.extend_from_slice(&zero_dimensions[0].to_be_bytes());
            zero_dimension_png.extend_from_slice(&zero_dimensions[1].to_be_bytes());
            let zero_dimension_b64 =
                base64::engine::general_purpose::STANDARD.encode(&zero_dimension_png);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                zero_dimension_b64,
                "image/png"
            )]));
        }
        let mut small_png = Vec::new();
        small_png.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        small_png.extend_from_slice(&13u32.to_be_bytes());
        small_png.extend_from_slice(b"IHDR");
        small_png.extend_from_slice(&1u32.to_be_bytes());
        small_png.extend_from_slice(&1u32.to_be_bytes());
        let small_png_b64 = base64::engine::general_purpose::STANDARD.encode(&small_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            small_png_b64,
            "image/png"
        )]));
        let mut valid_full_png = small_png.clone();
        valid_full_png.resize(29, 0);
        valid_full_png[24] = 8;
        valid_full_png[25] = 6;
        valid_full_png[26] = 0;
        valid_full_png[27] = 0;
        valid_full_png[28] = 0;
        let valid_full_png_b64 = base64::engine::general_purpose::STANDARD.encode(&valid_full_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            valid_full_png_b64,
            "image/png"
        )]));
        let finish_png_ihdr = |bytes: &mut Vec<u8>| {
            bytes.resize(33, 0);
            let crc = png_chunk_crc32(&bytes[12..29]);
            bytes[29..33].copy_from_slice(&crc.to_be_bytes());
        };
        let append_png_chunk = |bytes: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]| {
            bytes.extend_from_slice(&(data.len() as u32).to_be_bytes());
            bytes.extend_from_slice(kind);
            bytes.extend_from_slice(data);
            let crc = png_chunk_crc32(&bytes[bytes.len() - 4 - data.len()..]);
            bytes.extend_from_slice(&crc.to_be_bytes());
        };
        let mut short_crc_png = valid_full_png.clone();
        short_crc_png.resize(32, 0);
        let short_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&short_crc_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            short_crc_b64,
            "image/png"
        )]));
        let mut valid_crc_png = valid_full_png.clone();
        finish_png_ihdr(&mut valid_crc_png);
        assert_eq!(png_chunk_crc32(&valid_crc_png[12..29]), 0x1f15_c489);
        let valid_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&valid_crc_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            valid_crc_b64,
            "image/png"
        )]));
        let mut bad_ihdr_crc = valid_crc_png.clone();
        bad_ihdr_crc[29] ^= 0xff;
        let bad_ihdr_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_ihdr_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_ihdr_crc_b64,
            "image/png"
        )]));
        let mut duplicate_ihdr = valid_full_png.clone();
        finish_png_ihdr(&mut duplicate_ihdr);
        let duplicate_ihdr_data = duplicate_ihdr[16..29].to_vec();
        append_png_chunk(&mut duplicate_ihdr, b"IHDR", &duplicate_ihdr_data);
        append_png_chunk(&mut duplicate_ihdr, b"IDAT", &[]);
        append_png_chunk(&mut duplicate_ihdr, b"IEND", &[]);
        let duplicate_ihdr_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_ihdr);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_ihdr_b64,
            "image/png"
        )]));
        let mut bad_compression_png = valid_full_png.clone();
        bad_compression_png[26] = 1;
        let bad_compression_png_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_compression_png);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_compression_png_b64,
            "image/png"
        )]));
        let mut bad_depth_png = valid_full_png.clone();
        bad_depth_png[24] = 4;
        bad_depth_png[25] = 2;
        let bad_depth_png_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_depth_png);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_depth_png_b64,
            "image/png"
        )]));
        let mut bad_interlace_png = valid_full_png.clone();
        bad_interlace_png[28] = 2;
        let bad_interlace_png_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_interlace_png);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_interlace_png_b64,
            "image/png"
        )]));
        let mut indexed_without_plte = valid_full_png.clone();
        indexed_without_plte[24] = 8;
        indexed_without_plte[25] = 3;
        indexed_without_plte.extend_from_slice(&[0u8; 4]);
        indexed_without_plte.extend_from_slice(&0u32.to_be_bytes());
        indexed_without_plte.extend_from_slice(b"IDAT");
        indexed_without_plte.extend_from_slice(&[0u8; 4]);
        let indexed_without_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&indexed_without_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            indexed_without_plte_b64,
            "image/png"
        )]));
        let mut indexed_with_plte = valid_full_png.clone();
        indexed_with_plte[24] = 8;
        indexed_with_plte[25] = 3;
        finish_png_ihdr(&mut indexed_with_plte);
        append_png_chunk(&mut indexed_with_plte, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut indexed_with_plte, b"IDAT", &[]);
        append_png_chunk(&mut indexed_with_plte, b"IEND", &[]);
        let indexed_with_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&indexed_with_plte);
        assert_eq!(indexed_with_plte[44..48], 0x0d87_64d5u32.to_be_bytes());
        assert_eq!(indexed_with_plte[56..60], 0x35af_061eu32.to_be_bytes());
        assert_eq!(indexed_with_plte[68..72], 0xae42_6082u32.to_be_bytes());
        assert!(normalize_http_images(&mut [ImagePart::new(
            indexed_with_plte_b64,
            "image/png"
        )]));
        let mut bad_idat_crc = indexed_with_plte.clone();
        bad_idat_crc[56] ^= 0xff;
        let bad_idat_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_idat_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_idat_crc_b64,
            "image/png"
        )]));
        let mut consecutive_idat = valid_full_png.clone();
        consecutive_idat[24] = 8;
        consecutive_idat[25] = 6;
        finish_png_ihdr(&mut consecutive_idat);
        append_png_chunk(&mut consecutive_idat, b"IDAT", &[]);
        append_png_chunk(&mut consecutive_idat, b"IDAT", &[]);
        append_png_chunk(&mut consecutive_idat, b"IEND", &[]);
        let consecutive_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&consecutive_idat);
        assert!(normalize_http_images(&mut [ImagePart::new(
            consecutive_idat_b64,
            "image/png"
        )]));
        let mut other_chunk = valid_full_png.clone();
        other_chunk[24] = 8;
        other_chunk[25] = 6;
        finish_png_ihdr(&mut other_chunk);
        append_png_chunk(&mut other_chunk, b"tEST", &[1u8, 2, 3]);
        let other_chunk_crc = other_chunk.len() - 4;
        append_png_chunk(&mut other_chunk, b"IDAT", &[]);
        append_png_chunk(&mut other_chunk, b"IEND", &[]);
        let other_chunk_b64 = base64::engine::general_purpose::STANDARD.encode(&other_chunk);
        assert!(normalize_http_images(&mut [ImagePart::new(
            other_chunk_b64,
            "image/png"
        )]));
        let mut bad_other_chunk_crc = other_chunk.clone();
        bad_other_chunk_crc[other_chunk_crc] ^= 0xff;
        let bad_other_chunk_crc_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_other_chunk_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_other_chunk_crc_b64,
            "image/png"
        )]));
        let mut bad_other_chunk_type = valid_full_png.clone();
        bad_other_chunk_type[24] = 8;
        bad_other_chunk_type[25] = 6;
        finish_png_ihdr(&mut bad_other_chunk_type);
        append_png_chunk(
            &mut bad_other_chunk_type,
            &[0x80, b'E', b'S', b'T'],
            &[1u8, 2, 3],
        );
        append_png_chunk(&mut bad_other_chunk_type, b"IDAT", &[]);
        append_png_chunk(&mut bad_other_chunk_type, b"IEND", &[]);
        let bad_other_chunk_type_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_other_chunk_type);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_other_chunk_type_b64,
            "image/png"
        )]));
        let mut idat_gap = valid_full_png.clone();
        idat_gap[24] = 8;
        idat_gap[25] = 6;
        finish_png_ihdr(&mut idat_gap);
        append_png_chunk(&mut idat_gap, b"IDAT", &[]);
        append_png_chunk(&mut idat_gap, b"xYZW", &[]);
        append_png_chunk(&mut idat_gap, b"IDAT", &[]);
        append_png_chunk(&mut idat_gap, b"IEND", &[]);
        let idat_gap_b64 = base64::engine::general_purpose::STANDARD.encode(&idat_gap);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            idat_gap_b64,
            "image/png"
        )]));
        let mut missing_iend = valid_full_png.clone();
        missing_iend[24] = 8;
        missing_iend[25] = 6;
        finish_png_ihdr(&mut missing_iend);
        append_png_chunk(&mut missing_iend, b"IDAT", &[]);
        let missing_iend_b64 = base64::engine::general_purpose::STANDARD.encode(&missing_iend);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            missing_iend_b64,
            "image/png"
        )]));
        let mut bad_plte_crc = indexed_with_plte.clone();
        bad_plte_crc[44] ^= 0xff;
        let bad_plte_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_plte_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_plte_crc_b64,
            "image/png"
        )]));
        let mut bad_iend_crc = indexed_with_plte.clone();
        bad_iend_crc[68] ^= 0xff;
        let bad_iend_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_iend_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_iend_crc_b64,
            "image/png"
        )]));
        let mut bad_iend_length = indexed_with_plte.clone();
        bad_iend_length[60..64].copy_from_slice(&1u32.to_be_bytes());
        let bad_iend_length_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_iend_length);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_iend_length_b64,
            "image/png"
        )]));
        let mut duplicate_iend = indexed_with_plte.clone();
        append_png_chunk(&mut duplicate_iend, b"IEND", &[]);
        let duplicate_iend_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_iend);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_iend_b64,
            "image/png"
        )]));
        let mut iend_before_idat = valid_full_png.clone();
        finish_png_ihdr(&mut iend_before_idat);
        append_png_chunk(&mut iend_before_idat, b"IEND", &[]);
        append_png_chunk(&mut iend_before_idat, b"IDAT", &[]);
        append_png_chunk(&mut iend_before_idat, b"IEND", &[]);
        let iend_before_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&iend_before_idat);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            iend_before_idat_b64,
            "image/png"
        )]));
        let mut chunk_after_iend = indexed_with_plte.clone();
        append_png_chunk(&mut chunk_after_iend, b"xYZW", &[]);
        let chunk_after_iend_b64 =
            base64::engine::general_purpose::STANDARD.encode(&chunk_after_iend);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            chunk_after_iend_b64,
            "image/png"
        )]));
        let mut indexed_with_plte_and_trns = valid_full_png.clone();
        indexed_with_plte_and_trns[24] = 8;
        indexed_with_plte_and_trns[25] = 3;
        finish_png_ihdr(&mut indexed_with_plte_and_trns);
        append_png_chunk(&mut indexed_with_plte_and_trns, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut indexed_with_plte_and_trns, b"tRNS", &[0u8; 1]);
        append_png_chunk(&mut indexed_with_plte_and_trns, b"IDAT", &[]);
        append_png_chunk(&mut indexed_with_plte_and_trns, b"IEND", &[]);
        let indexed_with_plte_and_trns_b64 =
            base64::engine::general_purpose::STANDARD.encode(&indexed_with_plte_and_trns);
        assert!(normalize_http_images(&mut [ImagePart::new(
            indexed_with_plte_and_trns_b64,
            "image/png"
        )]));
        let mut indexed_with_excess_trns = valid_full_png.clone();
        indexed_with_excess_trns[24] = 8;
        indexed_with_excess_trns[25] = 3;
        indexed_with_excess_trns.extend_from_slice(&[0u8; 4]);
        indexed_with_excess_trns.extend_from_slice(&3u32.to_be_bytes());
        indexed_with_excess_trns.extend_from_slice(b"PLTE");
        indexed_with_excess_trns.extend_from_slice(&[1u8, 2, 3]);
        indexed_with_excess_trns.extend_from_slice(&[0u8; 4]);
        indexed_with_excess_trns.extend_from_slice(&2u32.to_be_bytes());
        indexed_with_excess_trns.extend_from_slice(b"tRNS");
        indexed_with_excess_trns.extend_from_slice(&[0u8; 2]);
        indexed_with_excess_trns.extend_from_slice(&[0u8; 4]);
        let indexed_with_excess_trns_b64 =
            base64::engine::general_purpose::STANDARD.encode(&indexed_with_excess_trns);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            indexed_with_excess_trns_b64,
            "image/png"
        )]));
        let mut bad_palette_length_png = valid_full_png.clone();
        bad_palette_length_png[24] = 8;
        bad_palette_length_png[25] = 3;
        bad_palette_length_png.extend_from_slice(&[0u8; 4]);
        bad_palette_length_png.extend_from_slice(&4u32.to_be_bytes());
        bad_palette_length_png.extend_from_slice(b"PLTE");
        bad_palette_length_png.extend_from_slice(&[1u8, 2, 3, 4]);
        bad_palette_length_png.extend_from_slice(&[0u8; 4]);
        let bad_palette_length_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_palette_length_png);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_palette_length_b64,
            "image/png"
        )]));
        let mut grayscale_with_plte = valid_full_png.clone();
        grayscale_with_plte[24] = 8;
        grayscale_with_plte[25] = 0;
        grayscale_with_plte.extend_from_slice(&[0u8; 4]);
        grayscale_with_plte.extend_from_slice(&3u32.to_be_bytes());
        grayscale_with_plte.extend_from_slice(b"PLTE");
        grayscale_with_plte.extend_from_slice(&[1u8, 2, 3]);
        grayscale_with_plte.extend_from_slice(&[0u8; 4]);
        let grayscale_with_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&grayscale_with_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            grayscale_with_plte_b64,
            "image/png"
        )]));
        let mut grayscale_alpha_with_plte = valid_full_png.clone();
        grayscale_alpha_with_plte[24] = 8;
        grayscale_alpha_with_plte[25] = 4;
        grayscale_alpha_with_plte.extend_from_slice(&[0u8; 4]);
        grayscale_alpha_with_plte.extend_from_slice(&3u32.to_be_bytes());
        grayscale_alpha_with_plte.extend_from_slice(b"PLTE");
        grayscale_alpha_with_plte.extend_from_slice(&[1u8, 2, 3]);
        grayscale_alpha_with_plte.extend_from_slice(&[0u8; 4]);
        let grayscale_alpha_with_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&grayscale_alpha_with_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            grayscale_alpha_with_plte_b64,
            "image/png"
        )]));
        let mut truecolor_with_suggested_plte = valid_full_png.clone();
        truecolor_with_suggested_plte[25] = 2;
        finish_png_ihdr(&mut truecolor_with_suggested_plte);
        append_png_chunk(&mut truecolor_with_suggested_plte, b"PLTE", &[1u8, 2, 3]);
        let truecolor_with_suggested_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&truecolor_with_suggested_plte);
        assert!(normalize_http_images(&mut [ImagePart::new(
            truecolor_with_suggested_plte_b64,
            "image/png"
        )]));
        let mut truecolor_plte_bad_length = valid_full_png.clone();
        truecolor_plte_bad_length[25] = 2;
        truecolor_plte_bad_length.extend_from_slice(&[0u8; 4]);
        truecolor_plte_bad_length.extend_from_slice(&4u32.to_be_bytes());
        truecolor_plte_bad_length.extend_from_slice(b"PLTE");
        truecolor_plte_bad_length.extend_from_slice(&[1u8, 2, 3, 4]);
        truecolor_plte_bad_length.extend_from_slice(&[0u8; 4]);
        let truecolor_plte_bad_length_b64 =
            base64::engine::general_purpose::STANDARD.encode(&truecolor_plte_bad_length);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            truecolor_plte_bad_length_b64,
            "image/png"
        )]));
        let mut truecolor_plte_after_idat = valid_full_png.clone();
        truecolor_plte_after_idat[25] = 2;
        truecolor_plte_after_idat.extend_from_slice(&[0u8; 4]);
        truecolor_plte_after_idat.extend_from_slice(&0u32.to_be_bytes());
        truecolor_plte_after_idat.extend_from_slice(b"IDAT");
        truecolor_plte_after_idat.extend_from_slice(&[0u8; 4]);
        truecolor_plte_after_idat.extend_from_slice(&3u32.to_be_bytes());
        truecolor_plte_after_idat.extend_from_slice(b"PLTE");
        truecolor_plte_after_idat.extend_from_slice(&[1u8, 2, 3]);
        truecolor_plte_after_idat.extend_from_slice(&[0u8; 4]);
        let truecolor_plte_after_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&truecolor_plte_after_idat);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            truecolor_plte_after_idat_b64,
            "image/png"
        )]));
        let mut rgba_with_trns = valid_full_png.clone();
        rgba_with_trns.extend_from_slice(&[0u8; 4]);
        rgba_with_trns.extend_from_slice(&0u32.to_be_bytes());
        rgba_with_trns.extend_from_slice(b"tRNS");
        rgba_with_trns.extend_from_slice(&[0u8; 4]);
        let rgba_with_trns_b64 = base64::engine::general_purpose::STANDARD.encode(&rgba_with_trns);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            rgba_with_trns_b64,
            "image/png"
        )]));
        let mut truecolor_with_trns = valid_full_png.clone();
        truecolor_with_trns[25] = 2;
        finish_png_ihdr(&mut truecolor_with_trns);
        append_png_chunk(&mut truecolor_with_trns, b"tRNS", &[0u8; 6]);
        append_png_chunk(&mut truecolor_with_trns, b"IDAT", &[]);
        append_png_chunk(&mut truecolor_with_trns, b"IEND", &[]);
        assert_eq!(truecolor_with_trns[47..51], 0x6ea6_0791u32.to_be_bytes());
        let truecolor_with_trns_b64 =
            base64::engine::general_purpose::STANDARD.encode(&truecolor_with_trns);
        assert!(normalize_http_images(&mut [ImagePart::new(
            truecolor_with_trns_b64,
            "image/png"
        )]));
        let mut bad_trns_crc = truecolor_with_trns.clone();
        bad_trns_crc[47] ^= 0xff;
        let bad_trns_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_trns_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_trns_crc_b64,
            "image/png"
        )]));
        let mut gray_depth1_with_trns = valid_full_png.clone();
        gray_depth1_with_trns[24] = 1;
        gray_depth1_with_trns[25] = 0;
        finish_png_ihdr(&mut gray_depth1_with_trns);
        append_png_chunk(&mut gray_depth1_with_trns, b"tRNS", &[0u8, 1]);
        let gray_depth1_with_trns_b64 =
            base64::engine::general_purpose::STANDARD.encode(&gray_depth1_with_trns);
        assert!(normalize_http_images(&mut [ImagePart::new(
            gray_depth1_with_trns_b64,
            "image/png"
        )]));
        let mut gray_depth16_with_trns = valid_full_png.clone();
        gray_depth16_with_trns[24] = 16;
        gray_depth16_with_trns[25] = 0;
        finish_png_ihdr(&mut gray_depth16_with_trns);
        append_png_chunk(&mut gray_depth16_with_trns, b"tRNS", &[0, 0]);
        append_png_chunk(&mut gray_depth16_with_trns, b"IDAT", &[]);
        append_png_chunk(&mut gray_depth16_with_trns, b"IEND", &[]);
        let gray_depth16_with_trns_b64 =
            base64::engine::general_purpose::STANDARD.encode(&gray_depth16_with_trns);
        assert!(normalize_http_images(&mut [ImagePart::new(
            gray_depth16_with_trns_b64,
            "image/png"
        )]));
        let mut truecolor_depth16_with_trns = valid_full_png.clone();
        truecolor_depth16_with_trns[24] = 16;
        truecolor_depth16_with_trns[25] = 2;
        finish_png_ihdr(&mut truecolor_depth16_with_trns);
        append_png_chunk(
            &mut truecolor_depth16_with_trns,
            b"tRNS",
            &[0x00, 0x80, 0x01, 0x00, 0xff, 0xff],
        );
        append_png_chunk(&mut truecolor_depth16_with_trns, b"IDAT", &[]);
        append_png_chunk(&mut truecolor_depth16_with_trns, b"IEND", &[]);
        let truecolor_depth16_with_trns_b64 =
            base64::engine::general_purpose::STANDARD.encode(&truecolor_depth16_with_trns);
        assert!(normalize_http_images(&mut [ImagePart::new(
            truecolor_depth16_with_trns_b64,
            "image/png"
        )]));
        let mut gray_depth1_trns_out_of_range = valid_full_png.clone();
        gray_depth1_trns_out_of_range[24] = 1;
        gray_depth1_trns_out_of_range[25] = 0;
        gray_depth1_trns_out_of_range.extend_from_slice(&[0u8; 4]);
        gray_depth1_trns_out_of_range.extend_from_slice(&2u32.to_be_bytes());
        gray_depth1_trns_out_of_range.extend_from_slice(b"tRNS");
        gray_depth1_trns_out_of_range.extend_from_slice(&[0u8, 2]);
        gray_depth1_trns_out_of_range.extend_from_slice(&[0u8; 4]);
        let gray_depth1_trns_out_of_range_b64 =
            base64::engine::general_purpose::STANDARD.encode(&gray_depth1_trns_out_of_range);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            gray_depth1_trns_out_of_range_b64,
            "image/png"
        )]));
        let mut truecolor_with_plte_and_trns = valid_full_png.clone();
        truecolor_with_plte_and_trns[25] = 2;
        finish_png_ihdr(&mut truecolor_with_plte_and_trns);
        append_png_chunk(&mut truecolor_with_plte_and_trns, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut truecolor_with_plte_and_trns, b"tRNS", &[0u8; 6]);
        let truecolor_with_plte_and_trns_b64 =
            base64::engine::general_purpose::STANDARD.encode(&truecolor_with_plte_and_trns);
        assert!(normalize_http_images(&mut [ImagePart::new(
            truecolor_with_plte_and_trns_b64,
            "image/png"
        )]));
        let mut truecolor_trns_before_plte = valid_full_png.clone();
        truecolor_trns_before_plte[25] = 2;
        truecolor_trns_before_plte.extend_from_slice(&[0u8; 4]);
        truecolor_trns_before_plte.extend_from_slice(&6u32.to_be_bytes());
        truecolor_trns_before_plte.extend_from_slice(b"tRNS");
        truecolor_trns_before_plte.extend_from_slice(&[0u8; 6]);
        truecolor_trns_before_plte.extend_from_slice(&[0u8; 4]);
        truecolor_trns_before_plte.extend_from_slice(&3u32.to_be_bytes());
        truecolor_trns_before_plte.extend_from_slice(b"PLTE");
        truecolor_trns_before_plte.extend_from_slice(&[1u8, 2, 3]);
        truecolor_trns_before_plte.extend_from_slice(&[0u8; 4]);
        let truecolor_trns_before_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&truecolor_trns_before_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            truecolor_trns_before_plte_b64,
            "image/png"
        )]));
        let mut bad_trns_length_png = valid_full_png.clone();
        bad_trns_length_png[25] = 2;
        bad_trns_length_png.extend_from_slice(&[0u8; 4]);
        bad_trns_length_png.extend_from_slice(&5u32.to_be_bytes());
        bad_trns_length_png.extend_from_slice(b"tRNS");
        bad_trns_length_png.extend_from_slice(&[0u8; 5]);
        bad_trns_length_png.extend_from_slice(&[0u8; 4]);
        let bad_trns_length_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_trns_length_png);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_trns_length_b64,
            "image/png"
        )]));
        let mut truecolor_trns_after_idat = valid_full_png.clone();
        truecolor_trns_after_idat[25] = 2;
        truecolor_trns_after_idat.extend_from_slice(&[0u8; 4]);
        truecolor_trns_after_idat.extend_from_slice(&0u32.to_be_bytes());
        truecolor_trns_after_idat.extend_from_slice(b"IDAT");
        truecolor_trns_after_idat.extend_from_slice(&[0u8; 4]);
        truecolor_trns_after_idat.extend_from_slice(&6u32.to_be_bytes());
        truecolor_trns_after_idat.extend_from_slice(b"tRNS");
        truecolor_trns_after_idat.extend_from_slice(&[0u8; 6]);
        truecolor_trns_after_idat.extend_from_slice(&[0u8; 4]);
        let truecolor_trns_after_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&truecolor_trns_after_idat);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            truecolor_trns_after_idat_b64,
            "image/png"
        )]));
        let mut duplicate_trns = valid_full_png.clone();
        duplicate_trns[25] = 2;
        for _ in 0..2 {
            duplicate_trns.extend_from_slice(&[0u8; 4]);
            duplicate_trns.extend_from_slice(&6u32.to_be_bytes());
            duplicate_trns.extend_from_slice(b"tRNS");
            duplicate_trns.extend_from_slice(&[0u8; 6]);
            duplicate_trns.extend_from_slice(&[0u8; 4]);
        }
        let duplicate_trns_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_trns);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_trns_b64,
            "image/png"
        )]));
        let mut indexed_with_hist = valid_full_png.clone();
        indexed_with_hist[24] = 8;
        indexed_with_hist[25] = 3;
        finish_png_ihdr(&mut indexed_with_hist);
        append_png_chunk(&mut indexed_with_hist, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut indexed_with_hist, b"hIST", &[0u8, 0]);
        append_png_chunk(&mut indexed_with_hist, b"IDAT", &[]);
        append_png_chunk(&mut indexed_with_hist, b"IEND", &[]);
        assert_eq!(indexed_with_hist[58..62], 0xb28b_308cu32.to_be_bytes());
        let indexed_with_hist_b64 =
            base64::engine::general_purpose::STANDARD.encode(&indexed_with_hist);
        assert!(normalize_http_images(&mut [ImagePart::new(
            indexed_with_hist_b64,
            "image/png"
        )]));
        let mut bad_hist_crc = indexed_with_hist.clone();
        bad_hist_crc[58] ^= 0xff;
        let bad_hist_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_hist_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_hist_crc_b64,
            "image/png"
        )]));
        let mut hist_without_plte = valid_full_png.clone();
        hist_without_plte[25] = 2;
        hist_without_plte.extend_from_slice(&[0u8; 4]);
        hist_without_plte.extend_from_slice(&2u32.to_be_bytes());
        hist_without_plte.extend_from_slice(b"hIST");
        hist_without_plte.extend_from_slice(&[0u8, 0]);
        hist_without_plte.extend_from_slice(&[0u8; 4]);
        let hist_without_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&hist_without_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            hist_without_plte_b64,
            "image/png"
        )]));
        let mut hist_mismatched_length = valid_full_png.clone();
        hist_mismatched_length[24] = 8;
        hist_mismatched_length[25] = 3;
        hist_mismatched_length.extend_from_slice(&[0u8; 4]);
        hist_mismatched_length.extend_from_slice(&3u32.to_be_bytes());
        hist_mismatched_length.extend_from_slice(b"PLTE");
        hist_mismatched_length.extend_from_slice(&[1u8, 2, 3]);
        hist_mismatched_length.extend_from_slice(&[0u8; 4]);
        hist_mismatched_length.extend_from_slice(&4u32.to_be_bytes());
        hist_mismatched_length.extend_from_slice(b"hIST");
        hist_mismatched_length.extend_from_slice(&[0u8; 4]);
        hist_mismatched_length.extend_from_slice(&[0u8; 4]);
        let hist_mismatched_length_b64 =
            base64::engine::general_purpose::STANDARD.encode(&hist_mismatched_length);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            hist_mismatched_length_b64,
            "image/png"
        )]));
        let mut hist_before_plte = valid_full_png.clone();
        hist_before_plte[24] = 8;
        hist_before_plte[25] = 3;
        hist_before_plte.extend_from_slice(&[0u8; 4]);
        hist_before_plte.extend_from_slice(&2u32.to_be_bytes());
        hist_before_plte.extend_from_slice(b"hIST");
        hist_before_plte.extend_from_slice(&[0u8, 0]);
        hist_before_plte.extend_from_slice(&[0u8; 4]);
        hist_before_plte.extend_from_slice(&3u32.to_be_bytes());
        hist_before_plte.extend_from_slice(b"PLTE");
        hist_before_plte.extend_from_slice(&[1u8, 2, 3]);
        hist_before_plte.extend_from_slice(&[0u8; 4]);
        let hist_before_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&hist_before_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            hist_before_plte_b64,
            "image/png"
        )]));
        let mut hist_after_idat = valid_full_png.clone();
        hist_after_idat[24] = 8;
        hist_after_idat[25] = 3;
        hist_after_idat.extend_from_slice(&[0u8; 4]);
        hist_after_idat.extend_from_slice(&3u32.to_be_bytes());
        hist_after_idat.extend_from_slice(b"PLTE");
        hist_after_idat.extend_from_slice(&[1u8, 2, 3]);
        hist_after_idat.extend_from_slice(&[0u8; 4]);
        hist_after_idat.extend_from_slice(&0u32.to_be_bytes());
        hist_after_idat.extend_from_slice(b"IDAT");
        hist_after_idat.extend_from_slice(&[0u8; 4]);
        hist_after_idat.extend_from_slice(&2u32.to_be_bytes());
        hist_after_idat.extend_from_slice(b"hIST");
        hist_after_idat.extend_from_slice(&[0u8, 0]);
        hist_after_idat.extend_from_slice(&[0u8; 4]);
        let hist_after_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&hist_after_idat);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            hist_after_idat_b64,
            "image/png"
        )]));
        let mut duplicate_hist = valid_full_png.clone();
        duplicate_hist[24] = 8;
        duplicate_hist[25] = 3;
        duplicate_hist.extend_from_slice(&[0u8; 4]);
        duplicate_hist.extend_from_slice(&3u32.to_be_bytes());
        duplicate_hist.extend_from_slice(b"PLTE");
        duplicate_hist.extend_from_slice(&[1u8, 2, 3]);
        duplicate_hist.extend_from_slice(&[0u8; 4]);
        for _ in 0..2 {
            duplicate_hist.extend_from_slice(&2u32.to_be_bytes());
            duplicate_hist.extend_from_slice(b"hIST");
            duplicate_hist.extend_from_slice(&[0u8, 0]);
            duplicate_hist.extend_from_slice(&[0u8; 4]);
        }
        let duplicate_hist_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_hist);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_hist_b64,
            "image/png"
        )]));
        let mut phys_png = valid_full_png.clone();
        phys_png[24] = 8;
        phys_png[25] = 6;
        finish_png_ihdr(&mut phys_png);
        append_png_chunk(&mut phys_png, b"pHYs", &[0u8, 0, 0, 0, 0, 0, 0, 0, 1]);
        append_png_chunk(&mut phys_png, b"IDAT", &[]);
        append_png_chunk(&mut phys_png, b"IEND", &[]);
        assert_eq!(phys_png[50..54], 0xea65_16a4u32.to_be_bytes());
        let phys_png_b64 = base64::engine::general_purpose::STANDARD.encode(&phys_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            phys_png_b64,
            "image/png"
        )]));
        let mut bad_phys_crc = phys_png.clone();
        bad_phys_crc[50] ^= 0xff;
        let bad_phys_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_phys_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_phys_crc_b64,
            "image/png"
        )]));
        let mut bad_phys_unit = phys_png.clone();
        bad_phys_unit[49] = 2;
        let bad_phys_unit_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_phys_unit);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_phys_unit_b64,
            "image/png"
        )]));
        let mut phys_after_idat = valid_full_png.clone();
        phys_after_idat[24] = 8;
        phys_after_idat[25] = 6;
        finish_png_ihdr(&mut phys_after_idat);
        append_png_chunk(&mut phys_after_idat, b"IDAT", &[]);
        append_png_chunk(
            &mut phys_after_idat,
            b"pHYs",
            &[0u8, 0, 0, 0, 0, 0, 0, 0, 1],
        );
        append_png_chunk(&mut phys_after_idat, b"IEND", &[]);
        let phys_after_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&phys_after_idat);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            phys_after_idat_b64,
            "image/png"
        )]));
        let mut duplicate_phys = valid_full_png.clone();
        duplicate_phys[24] = 8;
        duplicate_phys[25] = 6;
        finish_png_ihdr(&mut duplicate_phys);
        append_png_chunk(&mut duplicate_phys, b"pHYs", &[0u8, 0, 0, 0, 0, 0, 0, 0, 1]);
        append_png_chunk(&mut duplicate_phys, b"pHYs", &[0u8, 0, 0, 0, 0, 0, 0, 0, 1]);
        append_png_chunk(&mut duplicate_phys, b"IDAT", &[]);
        append_png_chunk(&mut duplicate_phys, b"IEND", &[]);
        let duplicate_phys_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_phys);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_phys_b64,
            "image/png"
        )]));
        let mut gama_png = valid_full_png.clone();
        gama_png[24] = 8;
        gama_png[25] = 6;
        finish_png_ihdr(&mut gama_png);
        append_png_chunk(&mut gama_png, b"gAMA", &[0u8, 1, 134, 160]);
        append_png_chunk(&mut gama_png, b"IDAT", &[]);
        append_png_chunk(&mut gama_png, b"IEND", &[]);
        assert_eq!(gama_png[45..49], 0x31e8_965fu32.to_be_bytes());
        let gama_png_b64 = base64::engine::general_purpose::STANDARD.encode(&gama_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            gama_png_b64,
            "image/png"
        )]));
        let mut bad_gama_crc = gama_png.clone();
        bad_gama_crc[45] ^= 0xff;
        let bad_gama_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_gama_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_gama_crc_b64,
            "image/png"
        )]));
        let mut bad_gama_len = gama_png.clone();
        bad_gama_len[36] = 3;
        let bad_gama_len_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_gama_len);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_gama_len_b64,
            "image/png"
        )]));
        let mut gama_after_plte = valid_full_png.clone();
        gama_after_plte[24] = 8;
        gama_after_plte[25] = 6;
        finish_png_ihdr(&mut gama_after_plte);
        append_png_chunk(&mut gama_after_plte, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut gama_after_plte, b"gAMA", &[0u8, 1, 134, 160]);
        append_png_chunk(&mut gama_after_plte, b"IDAT", &[]);
        append_png_chunk(&mut gama_after_plte, b"IEND", &[]);
        let gama_after_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&gama_after_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            gama_after_plte_b64,
            "image/png"
        )]));
        let mut gama_after_idat = valid_full_png.clone();
        gama_after_idat[24] = 8;
        gama_after_idat[25] = 6;
        finish_png_ihdr(&mut gama_after_idat);
        append_png_chunk(&mut gama_after_idat, b"IDAT", &[]);
        append_png_chunk(&mut gama_after_idat, b"gAMA", &[0u8, 1, 134, 160]);
        append_png_chunk(&mut gama_after_idat, b"IEND", &[]);
        let gama_after_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&gama_after_idat);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            gama_after_idat_b64,
            "image/png"
        )]));
        let mut duplicate_gama = gama_png.clone();
        append_png_chunk(&mut duplicate_gama, b"gAMA", &[0u8, 1, 134, 160]);
        let duplicate_gama_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_gama);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_gama_b64,
            "image/png"
        )]));
        let chrm_values = [
            31_270u32, 32_900, 64_000, 33_000, 30_000, 60_000, 15_000, 6_000,
        ];
        let chrm_data: Vec<u8> = chrm_values
            .iter()
            .flat_map(|value| value.to_be_bytes())
            .collect();
        let mut chrm_png = valid_full_png.clone();
        chrm_png[24] = 8;
        chrm_png[25] = 6;
        finish_png_ihdr(&mut chrm_png);
        append_png_chunk(&mut chrm_png, b"cHRM", &chrm_data);
        append_png_chunk(&mut chrm_png, b"IDAT", &[]);
        append_png_chunk(&mut chrm_png, b"IEND", &[]);
        assert_eq!(chrm_png[73..77], 0x9cba_513cu32.to_be_bytes());
        let chrm_png_b64 = base64::engine::general_purpose::STANDARD.encode(&chrm_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            chrm_png_b64,
            "image/png"
        )]));
        let mut bad_chrm_crc = chrm_png.clone();
        bad_chrm_crc[73] ^= 0xff;
        let bad_chrm_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_chrm_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_chrm_crc_b64,
            "image/png"
        )]));
        let mut bad_chrm_len = chrm_png.clone();
        bad_chrm_len[33] = 31;
        let bad_chrm_len_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_chrm_len);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_chrm_len_b64,
            "image/png"
        )]));
        let mut bad_chrm_range_data = chrm_data.clone();
        bad_chrm_range_data[0..4].copy_from_slice(&100_001u32.to_be_bytes());
        let mut bad_chrm_range_png = valid_full_png.clone();
        bad_chrm_range_png[24] = 8;
        bad_chrm_range_png[25] = 6;
        finish_png_ihdr(&mut bad_chrm_range_png);
        append_png_chunk(&mut bad_chrm_range_png, b"cHRM", &bad_chrm_range_data);
        append_png_chunk(&mut bad_chrm_range_png, b"IDAT", &[]);
        append_png_chunk(&mut bad_chrm_range_png, b"IEND", &[]);
        let bad_chrm_range_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_chrm_range_png);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_chrm_range_b64,
            "image/png"
        )]));
        let mut bad_chrm_sum_data = chrm_data.clone();
        bad_chrm_sum_data[0..4].copy_from_slice(&60_000u32.to_be_bytes());
        bad_chrm_sum_data[4..8].copy_from_slice(&50_000u32.to_be_bytes());
        let mut bad_chrm_sum_png = valid_full_png.clone();
        bad_chrm_sum_png[24] = 8;
        bad_chrm_sum_png[25] = 6;
        finish_png_ihdr(&mut bad_chrm_sum_png);
        append_png_chunk(&mut bad_chrm_sum_png, b"cHRM", &bad_chrm_sum_data);
        append_png_chunk(&mut bad_chrm_sum_png, b"IDAT", &[]);
        append_png_chunk(&mut bad_chrm_sum_png, b"IEND", &[]);
        let bad_chrm_sum_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_chrm_sum_png);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_chrm_sum_b64,
            "image/png"
        )]));
        let mut chrm_after_plte = valid_full_png.clone();
        chrm_after_plte[24] = 8;
        chrm_after_plte[25] = 6;
        finish_png_ihdr(&mut chrm_after_plte);
        append_png_chunk(&mut chrm_after_plte, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut chrm_after_plte, b"cHRM", &chrm_data);
        append_png_chunk(&mut chrm_after_plte, b"IDAT", &[]);
        append_png_chunk(&mut chrm_after_plte, b"IEND", &[]);
        let chrm_after_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&chrm_after_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            chrm_after_plte_b64,
            "image/png"
        )]));
        let mut chrm_after_idat = valid_full_png.clone();
        chrm_after_idat[24] = 8;
        chrm_after_idat[25] = 6;
        finish_png_ihdr(&mut chrm_after_idat);
        append_png_chunk(&mut chrm_after_idat, b"IDAT", &[]);
        append_png_chunk(&mut chrm_after_idat, b"cHRM", &chrm_data);
        append_png_chunk(&mut chrm_after_idat, b"IEND", &[]);
        let chrm_after_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&chrm_after_idat);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            chrm_after_idat_b64,
            "image/png"
        )]));
        let mut duplicate_chrm = chrm_png.clone();
        append_png_chunk(&mut duplicate_chrm, b"cHRM", &chrm_data);
        let duplicate_chrm_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_chrm);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_chrm_b64,
            "image/png"
        )]));
        let mut srgb_png = valid_full_png.clone();
        srgb_png[24] = 8;
        srgb_png[25] = 6;
        finish_png_ihdr(&mut srgb_png);
        append_png_chunk(&mut srgb_png, b"sRGB", &[0u8]);
        append_png_chunk(&mut srgb_png, b"IDAT", &[]);
        append_png_chunk(&mut srgb_png, b"IEND", &[]);
        assert_eq!(srgb_png[42..46], 0xaece_1ce9u32.to_be_bytes());
        let srgb_png_b64 = base64::engine::general_purpose::STANDARD.encode(&srgb_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            srgb_png_b64,
            "image/png"
        )]));
        let mut bad_srgb_crc = srgb_png.clone();
        bad_srgb_crc[42] ^= 0xff;
        let bad_srgb_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_srgb_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_srgb_crc_b64,
            "image/png"
        )]));
        let mut bad_srgb_len = srgb_png.clone();
        bad_srgb_len[36] = 0;
        let bad_srgb_len_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_srgb_len);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_srgb_len_b64,
            "image/png"
        )]));
        let mut bad_srgb_intent = srgb_png.clone();
        bad_srgb_intent[41] = 4;
        let bad_srgb_intent_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_srgb_intent);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_srgb_intent_b64,
            "image/png"
        )]));
        let mut srgb_after_plte = valid_full_png.clone();
        srgb_after_plte[24] = 8;
        srgb_after_plte[25] = 6;
        finish_png_ihdr(&mut srgb_after_plte);
        append_png_chunk(&mut srgb_after_plte, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut srgb_after_plte, b"sRGB", &[0u8]);
        append_png_chunk(&mut srgb_after_plte, b"IDAT", &[]);
        append_png_chunk(&mut srgb_after_plte, b"IEND", &[]);
        let srgb_after_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&srgb_after_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            srgb_after_plte_b64,
            "image/png"
        )]));
        let mut srgb_after_idat = valid_full_png.clone();
        srgb_after_idat[24] = 8;
        srgb_after_idat[25] = 6;
        finish_png_ihdr(&mut srgb_after_idat);
        append_png_chunk(&mut srgb_after_idat, b"IDAT", &[]);
        append_png_chunk(&mut srgb_after_idat, b"sRGB", &[0u8]);
        append_png_chunk(&mut srgb_after_idat, b"IEND", &[]);
        let srgb_after_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&srgb_after_idat);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            srgb_after_idat_b64,
            "image/png"
        )]));
        let mut duplicate_srgb = srgb_png.clone();
        append_png_chunk(&mut duplicate_srgb, b"sRGB", &[0u8]);
        let duplicate_srgb_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_srgb);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_srgb_b64,
            "image/png"
        )]));
        let iccp_data = b"x\x00\x00";
        let mut iccp_png = valid_full_png.clone();
        iccp_png[24] = 8;
        iccp_png[25] = 6;
        finish_png_ihdr(&mut iccp_png);
        append_png_chunk(&mut iccp_png, b"iCCP", iccp_data);
        append_png_chunk(&mut iccp_png, b"IDAT", &[]);
        append_png_chunk(&mut iccp_png, b"IEND", &[]);
        assert_eq!(iccp_png[44..48], 0x8432_ba59u32.to_be_bytes());
        let iccp_png_b64 = base64::engine::general_purpose::STANDARD.encode(&iccp_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            iccp_png_b64,
            "image/png"
        )]));
        let mut bad_iccp_crc = iccp_png.clone();
        bad_iccp_crc[44] ^= 0xff;
        let bad_iccp_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_iccp_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_iccp_crc_b64,
            "image/png"
        )]));
        let mut bad_iccp_method = iccp_png.clone();
        bad_iccp_method[43] = 1;
        let bad_iccp_method_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_iccp_method);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_iccp_method_b64,
            "image/png"
        )]));
        let mut bad_iccp_null = iccp_png.clone();
        bad_iccp_null[42] = b'x';
        let bad_iccp_null_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_iccp_null);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_iccp_null_b64,
            "image/png"
        )]));
        let mut iccp_after_plte = valid_full_png.clone();
        iccp_after_plte[24] = 8;
        iccp_after_plte[25] = 6;
        finish_png_ihdr(&mut iccp_after_plte);
        append_png_chunk(&mut iccp_after_plte, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut iccp_after_plte, b"iCCP", iccp_data);
        append_png_chunk(&mut iccp_after_plte, b"IDAT", &[]);
        append_png_chunk(&mut iccp_after_plte, b"IEND", &[]);
        let iccp_after_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&iccp_after_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            iccp_after_plte_b64,
            "image/png"
        )]));
        let mut iccp_after_idat = valid_full_png.clone();
        iccp_after_idat[24] = 8;
        iccp_after_idat[25] = 6;
        finish_png_ihdr(&mut iccp_after_idat);
        append_png_chunk(&mut iccp_after_idat, b"IDAT", &[]);
        append_png_chunk(&mut iccp_after_idat, b"iCCP", iccp_data);
        append_png_chunk(&mut iccp_after_idat, b"IEND", &[]);
        let iccp_after_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&iccp_after_idat);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            iccp_after_idat_b64,
            "image/png"
        )]));
        let mut duplicate_iccp = iccp_png.clone();
        append_png_chunk(&mut duplicate_iccp, b"iCCP", iccp_data);
        let duplicate_iccp_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_iccp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_iccp_b64,
            "image/png"
        )]));
        let iccp_png_with_name = |name: &[u8]| {
            let mut png = valid_full_png.clone();
            png[24] = 8;
            png[25] = 6;
            finish_png_ihdr(&mut png);
            let mut data = name.to_vec();
            data.push(0);
            data.push(0);
            append_png_chunk(&mut png, b"iCCP", &data);
            append_png_chunk(&mut png, b"IDAT", &[]);
            append_png_chunk(&mut png, b"IEND", &[]);
            base64::engine::general_purpose::STANDARD.encode(&png)
        };
        let iccp_name_space_b64 = iccp_png_with_name(b"ICC Profile");
        assert!(normalize_http_images(&mut [ImagePart::new(
            iccp_name_space_b64,
            "image/png"
        )]));
        let iccp_name_latin1_b64 = iccp_png_with_name(b"\xe9");
        assert!(normalize_http_images(&mut [ImagePart::new(
            iccp_name_latin1_b64,
            "image/png"
        )]));
        for bad_name in [
            b" Profile".as_ref(),
            b"Profile ".as_ref(),
            b"ICC  Profile".as_ref(),
            b"a\tb".as_ref(),
            b"a\xa0b".as_ref(),
        ] {
            let bad_iccp_name_b64 = iccp_png_with_name(bad_name);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                bad_iccp_name_b64,
                "image/png"
            )]));
        }
        let mut profile_conflict = valid_full_png.clone();
        profile_conflict[24] = 8;
        profile_conflict[25] = 6;
        finish_png_ihdr(&mut profile_conflict);
        append_png_chunk(&mut profile_conflict, b"sRGB", &[0u8]);
        append_png_chunk(&mut profile_conflict, b"iCCP", iccp_data);
        append_png_chunk(&mut profile_conflict, b"IDAT", &[]);
        append_png_chunk(&mut profile_conflict, b"IEND", &[]);
        let profile_conflict_b64 =
            base64::engine::general_purpose::STANDARD.encode(&profile_conflict);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            profile_conflict_b64,
            "image/png"
        )]));
        let srgb_compatible_gama = [0u8, 0, 0xb1, 0x8f];
        let mut srgb_compatible_gama_png = valid_full_png.clone();
        srgb_compatible_gama_png[24] = 8;
        srgb_compatible_gama_png[25] = 6;
        finish_png_ihdr(&mut srgb_compatible_gama_png);
        append_png_chunk(
            &mut srgb_compatible_gama_png,
            b"gAMA",
            &srgb_compatible_gama,
        );
        append_png_chunk(&mut srgb_compatible_gama_png, b"sRGB", &[0u8]);
        append_png_chunk(&mut srgb_compatible_gama_png, b"IDAT", &[]);
        append_png_chunk(&mut srgb_compatible_gama_png, b"IEND", &[]);
        let srgb_compatible_gama_b64 =
            base64::engine::general_purpose::STANDARD.encode(&srgb_compatible_gama_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            srgb_compatible_gama_b64,
            "image/png"
        )]));
        let mut srgb_incompatible_gama_png = valid_full_png.clone();
        srgb_incompatible_gama_png[24] = 8;
        srgb_incompatible_gama_png[25] = 6;
        finish_png_ihdr(&mut srgb_incompatible_gama_png);
        append_png_chunk(
            &mut srgb_incompatible_gama_png,
            b"gAMA",
            &[0u8, 1, 134, 160],
        );
        append_png_chunk(&mut srgb_incompatible_gama_png, b"sRGB", &[0u8]);
        append_png_chunk(&mut srgb_incompatible_gama_png, b"IDAT", &[]);
        append_png_chunk(&mut srgb_incompatible_gama_png, b"IEND", &[]);
        let srgb_incompatible_gama_b64 =
            base64::engine::general_purpose::STANDARD.encode(&srgb_incompatible_gama_png);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            srgb_incompatible_gama_b64,
            "image/png"
        )]));
        let mut srgb_compatible_chrm_png = valid_full_png.clone();
        srgb_compatible_chrm_png[24] = 8;
        srgb_compatible_chrm_png[25] = 6;
        finish_png_ihdr(&mut srgb_compatible_chrm_png);
        append_png_chunk(&mut srgb_compatible_chrm_png, b"cHRM", &chrm_data);
        append_png_chunk(&mut srgb_compatible_chrm_png, b"sRGB", &[0u8]);
        append_png_chunk(&mut srgb_compatible_chrm_png, b"IDAT", &[]);
        append_png_chunk(&mut srgb_compatible_chrm_png, b"IEND", &[]);
        let srgb_compatible_chrm_b64 =
            base64::engine::general_purpose::STANDARD.encode(&srgb_compatible_chrm_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            srgb_compatible_chrm_b64,
            "image/png"
        )]));
        let mut srgb_incompatible_chrm_data = chrm_data.clone();
        srgb_incompatible_chrm_data[0..4].copy_from_slice(&31_271u32.to_be_bytes());
        let mut srgb_incompatible_chrm_png = valid_full_png.clone();
        srgb_incompatible_chrm_png[24] = 8;
        srgb_incompatible_chrm_png[25] = 6;
        finish_png_ihdr(&mut srgb_incompatible_chrm_png);
        append_png_chunk(
            &mut srgb_incompatible_chrm_png,
            b"cHRM",
            &srgb_incompatible_chrm_data,
        );
        append_png_chunk(&mut srgb_incompatible_chrm_png, b"sRGB", &[0u8]);
        append_png_chunk(&mut srgb_incompatible_chrm_png, b"IDAT", &[]);
        append_png_chunk(&mut srgb_incompatible_chrm_png, b"IEND", &[]);
        let srgb_incompatible_chrm_b64 =
            base64::engine::general_purpose::STANDARD.encode(&srgb_incompatible_chrm_png);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            srgb_incompatible_chrm_b64,
            "image/png"
        )]));
        let time_data = [7u8, 195, 12, 31, 23, 59, 60];
        let mut time_png = valid_full_png.clone();
        time_png[24] = 8;
        time_png[25] = 6;
        finish_png_ihdr(&mut time_png);
        append_png_chunk(&mut time_png, b"tIME", &time_data);
        append_png_chunk(&mut time_png, b"IDAT", &[]);
        append_png_chunk(&mut time_png, b"IEND", &[]);
        assert_eq!(time_png[48..52], 0x9c96_4a38u32.to_be_bytes());
        let time_png_b64 = base64::engine::general_purpose::STANDARD.encode(&time_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            time_png_b64,
            "image/png"
        )]));
        let mut bad_time_crc = time_png.clone();
        bad_time_crc[48] ^= 0xff;
        let bad_time_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_time_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_time_crc_b64,
            "image/png"
        )]));
        let mut bad_time_month = time_png.clone();
        bad_time_month[42] = 13;
        let bad_time_month_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_time_month);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_time_month_b64,
            "image/png"
        )]));
        let mut bad_time_day = time_png.clone();
        bad_time_day[43] = 32;
        let bad_time_day_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_time_day);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_time_day_b64,
            "image/png"
        )]));
        let mut bad_time_hour = time_png.clone();
        bad_time_hour[44] = 24;
        let bad_time_hour_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_time_hour);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_time_hour_b64,
            "image/png"
        )]));
        let mut bad_time_minute = time_png.clone();
        bad_time_minute[45] = 60;
        let bad_time_minute_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_time_minute);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_time_minute_b64,
            "image/png"
        )]));
        let mut bad_time_second = time_png.clone();
        bad_time_second[46] = 61;
        let bad_time_second_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_time_second);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_time_second_b64,
            "image/png"
        )]));
        let mut duplicate_time = time_png.clone();
        append_png_chunk(&mut duplicate_time, b"tIME", &time_data);
        let duplicate_time_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_time);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_time_b64,
            "image/png"
        )]));
        let text_data = b"Comment\x00hello";
        let mut text_png = valid_full_png.clone();
        text_png[24] = 8;
        text_png[25] = 6;
        finish_png_ihdr(&mut text_png);
        append_png_chunk(&mut text_png, b"tEXt", text_data);
        append_png_chunk(&mut text_png, b"IDAT", &[]);
        append_png_chunk(&mut text_png, b"IEND", &[]);
        assert_eq!(text_png[54..58], 0xe6ff_ae24u32.to_be_bytes());
        let text_png_b64 = base64::engine::general_purpose::STANDARD.encode(&text_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            text_png_b64,
            "image/png"
        )]));
        let mut bad_text_crc = text_png.clone();
        bad_text_crc[54] ^= 0xff;
        let bad_text_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_text_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_text_crc_b64,
            "image/png"
        )]));
        let mut bad_text_null = text_png.clone();
        bad_text_null[48] = b'h';
        let bad_text_null_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_text_null);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_text_null_b64,
            "image/png"
        )]));
        let mut long_keyword_text = valid_full_png.clone();
        long_keyword_text[24] = 8;
        long_keyword_text[25] = 6;
        finish_png_ihdr(&mut long_keyword_text);
        let mut long_data = vec![b'a'; 80];
        long_data.push(0);
        long_data.push(b'x');
        append_png_chunk(&mut long_keyword_text, b"tEXt", &long_data);
        append_png_chunk(&mut long_keyword_text, b"IDAT", &[]);
        append_png_chunk(&mut long_keyword_text, b"IEND", &[]);
        let long_keyword_text_b64 =
            base64::engine::general_purpose::STANDARD.encode(&long_keyword_text);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            long_keyword_text_b64,
            "image/png"
        )]));
        let mut bad_text_body_null = text_png.clone();
        bad_text_body_null[49] = 0;
        let bad_text_body_null_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_text_body_null);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_text_body_null_b64,
            "image/png"
        )]));
        let empty_text_data = b"Comment\x00";
        let mut empty_text_png = valid_full_png.clone();
        empty_text_png[24] = 8;
        empty_text_png[25] = 6;
        finish_png_ihdr(&mut empty_text_png);
        append_png_chunk(&mut empty_text_png, b"tEXt", empty_text_data);
        append_png_chunk(&mut empty_text_png, b"IDAT", &[]);
        append_png_chunk(&mut empty_text_png, b"IEND", &[]);
        let empty_text_png_b64 = base64::engine::general_purpose::STANDARD.encode(&empty_text_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            empty_text_png_b64,
            "image/png"
        )]));
        let mut duplicate_text = valid_full_png.clone();
        duplicate_text[24] = 8;
        duplicate_text[25] = 6;
        finish_png_ihdr(&mut duplicate_text);
        append_png_chunk(&mut duplicate_text, b"tEXt", text_data);
        append_png_chunk(&mut duplicate_text, b"tEXt", text_data);
        append_png_chunk(&mut duplicate_text, b"IDAT", &[]);
        append_png_chunk(&mut duplicate_text, b"IEND", &[]);
        let duplicate_text_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_text);
        assert!(normalize_http_images(&mut [ImagePart::new(
            duplicate_text_b64,
            "image/png"
        )]));
        let ztxt_data = b"Comment\x00\x00\x78\x9c\x03\x00\x00\x00\x00\x01";
        let mut ztxt_png = valid_full_png.clone();
        ztxt_png[24] = 8;
        ztxt_png[25] = 6;
        finish_png_ihdr(&mut ztxt_png);
        append_png_chunk(&mut ztxt_png, b"zTXt", ztxt_data);
        append_png_chunk(&mut ztxt_png, b"IDAT", &[]);
        append_png_chunk(&mut ztxt_png, b"IEND", &[]);
        assert_eq!(ztxt_png[58..62], 0xa06d_e1e9u32.to_be_bytes());
        let ztxt_png_b64 = base64::engine::general_purpose::STANDARD.encode(&ztxt_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            ztxt_png_b64,
            "image/png"
        )]));
        let mut bad_ztxt_crc = ztxt_png.clone();
        bad_ztxt_crc[58] ^= 0xff;
        let bad_ztxt_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_ztxt_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_ztxt_crc_b64,
            "image/png"
        )]));
        let mut bad_ztxt_method = ztxt_png.clone();
        bad_ztxt_method[49] = 1;
        let bad_ztxt_method_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_ztxt_method);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_ztxt_method_b64,
            "image/png"
        )]));
        let mut bad_ztxt_null = ztxt_png.clone();
        bad_ztxt_null[48] = b'h';
        let bad_ztxt_null_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_ztxt_null);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_ztxt_null_b64,
            "image/png"
        )]));
        let missing_method_data = b"Comment\x00";
        let mut missing_method_png = valid_full_png.clone();
        missing_method_png[24] = 8;
        missing_method_png[25] = 6;
        finish_png_ihdr(&mut missing_method_png);
        append_png_chunk(&mut missing_method_png, b"zTXt", missing_method_data);
        append_png_chunk(&mut missing_method_png, b"IDAT", &[]);
        append_png_chunk(&mut missing_method_png, b"IEND", &[]);
        let missing_method_b64 =
            base64::engine::general_purpose::STANDARD.encode(&missing_method_png);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            missing_method_b64,
            "image/png"
        )]));
        let mut long_keyword_ztxt = valid_full_png.clone();
        long_keyword_ztxt[24] = 8;
        long_keyword_ztxt[25] = 6;
        finish_png_ihdr(&mut long_keyword_ztxt);
        let mut long_ztxt_data = vec![b'a'; 80];
        long_ztxt_data.push(0);
        long_ztxt_data.push(0);
        append_png_chunk(&mut long_keyword_ztxt, b"zTXt", &long_ztxt_data);
        append_png_chunk(&mut long_keyword_ztxt, b"IDAT", &[]);
        append_png_chunk(&mut long_keyword_ztxt, b"IEND", &[]);
        let long_keyword_ztxt_b64 =
            base64::engine::general_purpose::STANDARD.encode(&long_keyword_ztxt);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            long_keyword_ztxt_b64,
            "image/png"
        )]));
        let mut duplicate_ztxt = valid_full_png.clone();
        duplicate_ztxt[24] = 8;
        duplicate_ztxt[25] = 6;
        finish_png_ihdr(&mut duplicate_ztxt);
        append_png_chunk(&mut duplicate_ztxt, b"zTXt", ztxt_data);
        append_png_chunk(&mut duplicate_ztxt, b"zTXt", ztxt_data);
        append_png_chunk(&mut duplicate_ztxt, b"IDAT", &[]);
        append_png_chunk(&mut duplicate_ztxt, b"IEND", &[]);
        let duplicate_ztxt_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_ztxt);
        assert!(normalize_http_images(&mut [ImagePart::new(
            duplicate_ztxt_b64,
            "image/png"
        )]));
        let itxt_data = b"Comment\x00\x00\x00\x00\x00hello";
        let mut itxt_png = valid_full_png.clone();
        itxt_png[24] = 8;
        itxt_png[25] = 6;
        finish_png_ihdr(&mut itxt_png);
        append_png_chunk(&mut itxt_png, b"iTXt", itxt_data);
        append_png_chunk(&mut itxt_png, b"IDAT", &[]);
        append_png_chunk(&mut itxt_png, b"IEND", &[]);
        assert_eq!(itxt_png[58..62], 0xc6eb_f428u32.to_be_bytes());
        let itxt_png_b64 = base64::engine::general_purpose::STANDARD.encode(&itxt_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            itxt_png_b64,
            "image/png"
        )]));
        let mut bad_itxt_crc = itxt_png.clone();
        bad_itxt_crc[58] ^= 0xff;
        let bad_itxt_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_itxt_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_itxt_crc_b64,
            "image/png"
        )]));
        let mut bad_itxt_flag = itxt_png.clone();
        bad_itxt_flag[49] = 2;
        let bad_itxt_flag_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_itxt_flag);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_itxt_flag_b64,
            "image/png"
        )]));
        let mut bad_itxt_method = itxt_png.clone();
        bad_itxt_method[50] = 1;
        let bad_itxt_method_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_itxt_method);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_itxt_method_b64,
            "image/png"
        )]));
        let mut missing_itxt_translate_null = itxt_png.clone();
        missing_itxt_translate_null[52] = b'h';
        let missing_itxt_translate_null_b64 =
            base64::engine::general_purpose::STANDARD.encode(&missing_itxt_translate_null);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            missing_itxt_translate_null_b64,
            "image/png"
        )]));
        let mut bad_itxt_body_null = itxt_png.clone();
        bad_itxt_body_null[53] = 0;
        let bad_itxt_body_null_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_itxt_body_null);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_itxt_body_null_b64,
            "image/png"
        )]));
        let mut long_keyword_itxt = valid_full_png.clone();
        long_keyword_itxt[24] = 8;
        long_keyword_itxt[25] = 6;
        finish_png_ihdr(&mut long_keyword_itxt);
        let mut long_itxt_data = vec![b'a'; 80];
        long_itxt_data.extend_from_slice(&[0, 0, 0, 0, 0]);
        append_png_chunk(&mut long_keyword_itxt, b"iTXt", &long_itxt_data);
        append_png_chunk(&mut long_keyword_itxt, b"IDAT", &[]);
        append_png_chunk(&mut long_keyword_itxt, b"IEND", &[]);
        let long_keyword_itxt_b64 =
            base64::engine::general_purpose::STANDARD.encode(&long_keyword_itxt);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            long_keyword_itxt_b64,
            "image/png"
        )]));
        let mut duplicate_itxt = valid_full_png.clone();
        duplicate_itxt[24] = 8;
        duplicate_itxt[25] = 6;
        finish_png_ihdr(&mut duplicate_itxt);
        append_png_chunk(&mut duplicate_itxt, b"iTXt", itxt_data);
        append_png_chunk(&mut duplicate_itxt, b"iTXt", itxt_data);
        append_png_chunk(&mut duplicate_itxt, b"IDAT", &[]);
        append_png_chunk(&mut duplicate_itxt, b"IEND", &[]);
        let duplicate_itxt_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_itxt);
        assert!(normalize_http_images(&mut [ImagePart::new(
            duplicate_itxt_b64,
            "image/png"
        )]));
        let itxt_with_lang = |lang: &[u8]| {
            let mut data = Vec::new();
            data.extend_from_slice(b"Comment");
            data.push(0);
            data.extend_from_slice(&[0, 0]);
            data.extend_from_slice(lang);
            data.push(0);
            data.push(0);
            data.extend_from_slice(b"hello");
            let mut png = valid_full_png.clone();
            png[24] = 8;
            png[25] = 6;
            finish_png_ihdr(&mut png);
            append_png_chunk(&mut png, b"iTXt", &data);
            append_png_chunk(&mut png, b"IDAT", &[]);
            append_png_chunk(&mut png, b"IEND", &[]);
            base64::engine::general_purpose::STANDARD.encode(&png)
        };
        for legal_lang in [b"en-US".as_ref(), b"x-klingon".as_ref()] {
            let legal_b64 = itxt_with_lang(legal_lang);
            assert!(normalize_http_images(&mut [ImagePart::new(
                legal_b64,
                "image/png"
            )]));
        }
        for bad_lang in [
            b"en_US".as_ref(),
            b"en-".as_ref(),
            b"-en".as_ref(),
            b"en-123".as_ref(),
            b"en-aaaaaaaaa".as_ref(),
            b"en uk".as_ref(),
        ] {
            let bad_b64 = itxt_with_lang(bad_lang);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                bad_b64,
                "image/png"
            )]));
        }
        let itxt_utf8 = |translate: &[u8], body: &[u8], flag: u8| {
            let mut data = Vec::new();
            data.extend_from_slice(b"Comment");
            data.push(0);
            data.push(flag);
            data.push(0);
            data.extend_from_slice(b"en");
            data.push(0);
            data.extend_from_slice(translate);
            data.push(0);
            data.extend_from_slice(body);
            let mut png = valid_full_png.clone();
            png[24] = 8;
            png[25] = 6;
            finish_png_ihdr(&mut png);
            append_png_chunk(&mut png, b"iTXt", &data);
            append_png_chunk(&mut png, b"IDAT", &[]);
            append_png_chunk(&mut png, b"IEND", &[]);
            base64::engine::general_purpose::STANDARD.encode(&png)
        };
        let legal_utf8_b64 = itxt_utf8("标题".as_bytes(), "你好".as_bytes(), 0);
        assert!(normalize_http_images(&mut [ImagePart::new(
            legal_utf8_b64,
            "image/png"
        )]));
        let bad_translate_b64 = itxt_utf8(&[0xff], b"hello", 0);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_translate_b64,
            "image/png"
        )]));
        let bad_body_b64 = itxt_utf8(b"Title", &[0xff], 0);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_body_b64,
            "image/png"
        )]));
        let compressed_bad_body_b64 = itxt_utf8(b"Title", &[0xff], 1);
        assert!(normalize_http_images(&mut [ImagePart::new(
            compressed_bad_body_b64,
            "image/png"
        )]));

        let mut splt_data = Vec::new();
        splt_data.extend_from_slice(b"Color");
        splt_data.push(0);
        splt_data.push(8);
        splt_data.extend_from_slice(&[1u8, 2, 3, 4]);
        splt_data.extend_from_slice(&100u16.to_be_bytes());
        let mut splt_png = valid_full_png.clone();
        splt_png[24] = 8;
        splt_png[25] = 6;
        finish_png_ihdr(&mut splt_png);
        append_png_chunk(&mut splt_png, b"sPLT", &splt_data);
        append_png_chunk(&mut splt_png, b"IDAT", &[]);
        append_png_chunk(&mut splt_png, b"IEND", &[]);
        assert_eq!(splt_png[54..58], 0xa4d7_e8adu32.to_be_bytes());
        let splt_png_b64 = base64::engine::general_purpose::STANDARD.encode(&splt_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            splt_png_b64,
            "image/png"
        )]));

        let mut bad_splt_crc = splt_png.clone();
        bad_splt_crc[54] ^= 0xff;
        let bad_splt_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_splt_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_splt_crc_b64,
            "image/png"
        )]));

        let mut missing_splt_null = valid_full_png.clone();
        missing_splt_null[24] = 8;
        missing_splt_null[25] = 6;
        finish_png_ihdr(&mut missing_splt_null);
        let mut missing_null_data = splt_data.clone();
        missing_null_data[5] = b'r';
        append_png_chunk(&mut missing_splt_null, b"sPLT", &missing_null_data);
        append_png_chunk(&mut missing_splt_null, b"IDAT", &[]);
        append_png_chunk(&mut missing_splt_null, b"IEND", &[]);
        let missing_splt_null_b64 =
            base64::engine::general_purpose::STANDARD.encode(&missing_splt_null);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            missing_splt_null_b64,
            "image/png"
        )]));

        let mut bad_splt_depth = valid_full_png.clone();
        bad_splt_depth[24] = 8;
        bad_splt_depth[25] = 6;
        finish_png_ihdr(&mut bad_splt_depth);
        let mut bad_depth_data = splt_data.clone();
        bad_depth_data[6] = 1;
        append_png_chunk(&mut bad_splt_depth, b"sPLT", &bad_depth_data);
        append_png_chunk(&mut bad_splt_depth, b"IDAT", &[]);
        append_png_chunk(&mut bad_splt_depth, b"IEND", &[]);
        let bad_splt_depth_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_splt_depth);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_splt_depth_b64,
            "image/png"
        )]));

        let mut bad_splt_entry_len = valid_full_png.clone();
        bad_splt_entry_len[24] = 8;
        bad_splt_entry_len[25] = 6;
        finish_png_ihdr(&mut bad_splt_entry_len);
        let mut bad_entry_len_data = splt_data.clone();
        bad_entry_len_data.pop();
        append_png_chunk(&mut bad_splt_entry_len, b"sPLT", &bad_entry_len_data);
        append_png_chunk(&mut bad_splt_entry_len, b"IDAT", &[]);
        append_png_chunk(&mut bad_splt_entry_len, b"IEND", &[]);
        let bad_splt_entry_len_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_splt_entry_len);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_splt_entry_len_b64,
            "image/png"
        )]));

        let mut splt_after_idat = valid_full_png.clone();
        splt_after_idat[24] = 8;
        splt_after_idat[25] = 6;
        finish_png_ihdr(&mut splt_after_idat);
        append_png_chunk(&mut splt_after_idat, b"IDAT", &[]);
        append_png_chunk(&mut splt_after_idat, b"sPLT", &splt_data);
        append_png_chunk(&mut splt_after_idat, b"IEND", &[]);
        let splt_after_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&splt_after_idat);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            splt_after_idat_b64,
            "image/png"
        )]));

        let mut duplicate_splt_name = valid_full_png.clone();
        duplicate_splt_name[24] = 8;
        duplicate_splt_name[25] = 6;
        finish_png_ihdr(&mut duplicate_splt_name);
        append_png_chunk(&mut duplicate_splt_name, b"sPLT", &splt_data);
        append_png_chunk(&mut duplicate_splt_name, b"sPLT", &splt_data);
        append_png_chunk(&mut duplicate_splt_name, b"IDAT", &[]);
        append_png_chunk(&mut duplicate_splt_name, b"IEND", &[]);
        let duplicate_splt_name_b64 =
            base64::engine::general_purpose::STANDARD.encode(&duplicate_splt_name);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_splt_name_b64,
            "image/png"
        )]));

        let mut other_splt_data = Vec::new();
        other_splt_data.extend_from_slice(b"Gray");
        other_splt_data.push(0);
        other_splt_data.push(8);
        other_splt_data.extend_from_slice(&[5u8, 6, 7, 8]);
        other_splt_data.extend_from_slice(&300u16.to_be_bytes());
        let mut multiple_splt = valid_full_png.clone();
        multiple_splt[24] = 8;
        multiple_splt[25] = 6;
        finish_png_ihdr(&mut multiple_splt);
        append_png_chunk(&mut multiple_splt, b"sPLT", &splt_data);
        append_png_chunk(&mut multiple_splt, b"sPLT", &other_splt_data);
        append_png_chunk(&mut multiple_splt, b"IDAT", &[]);
        append_png_chunk(&mut multiple_splt, b"IEND", &[]);
        let multiple_splt_b64 = base64::engine::general_purpose::STANDARD.encode(&multiple_splt);
        assert!(normalize_http_images(&mut [ImagePart::new(
            multiple_splt_b64,
            "image/png"
        )]));

        let mut splt_16_data = Vec::new();
        splt_16_data.extend_from_slice(b"Wide");
        splt_16_data.push(0);
        splt_16_data.push(16);
        splt_16_data.extend_from_slice(
            &[1u16, 2, 3, 4]
                .iter()
                .flat_map(|v| v.to_be_bytes())
                .collect::<Vec<_>>(),
        );
        splt_16_data.extend_from_slice(&200u16.to_be_bytes());
        let mut splt_16_png = valid_full_png.clone();
        splt_16_png[24] = 8;
        splt_16_png[25] = 6;
        finish_png_ihdr(&mut splt_16_png);
        append_png_chunk(&mut splt_16_png, b"sPLT", &splt_16_data);
        append_png_chunk(&mut splt_16_png, b"IDAT", &[]);
        append_png_chunk(&mut splt_16_png, b"IEND", &[]);
        let splt_16_b64 = base64::engine::general_purpose::STANDARD.encode(&splt_16_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            splt_16_b64,
            "image/png"
        )]));

        let splt_two_entries = |frequencies: [u16; 2]| {
            let mut data = Vec::new();
            data.extend_from_slice(b"Color");
            data.push(0);
            data.push(8);
            for (index, frequency) in frequencies.iter().enumerate() {
                data.extend_from_slice(&[1 + index as u8, 2 + index as u8, 3 + index as u8, 4]);
                data.extend_from_slice(&frequency.to_be_bytes());
            }
            let mut png = valid_full_png.clone();
            png[24] = 8;
            png[25] = 6;
            finish_png_ihdr(&mut png);
            append_png_chunk(&mut png, b"sPLT", &data);
            append_png_chunk(&mut png, b"IDAT", &[]);
            append_png_chunk(&mut png, b"IEND", &[]);
            base64::engine::general_purpose::STANDARD.encode(&png)
        };
        assert!(normalize_http_images(&mut [ImagePart::new(
            splt_two_entries([100, 50]),
            "image/png"
        )]));
        assert!(normalize_http_images(&mut [ImagePart::new(
            splt_two_entries([100, 100]),
            "image/png"
        )]));
        assert!(!normalize_http_images(&mut [ImagePart::new(
            splt_two_entries([50, 100]),
            "image/png"
        )]));

        let splt_two_entries_16 = |frequencies: [u16; 2]| {
            let mut data = Vec::new();
            data.extend_from_slice(b"Color");
            data.push(0);
            data.push(16);
            for (index, frequency) in frequencies.iter().enumerate() {
                let rgb_alpha = [
                    1u16 + index as u16,
                    2u16 + index as u16,
                    3u16 + index as u16,
                    4u16,
                ];
                for sample in rgb_alpha {
                    data.extend_from_slice(&sample.to_be_bytes());
                }
                data.extend_from_slice(&frequency.to_be_bytes());
            }
            let mut png = valid_full_png.clone();
            png[24] = 8;
            png[25] = 6;
            finish_png_ihdr(&mut png);
            append_png_chunk(&mut png, b"sPLT", &data);
            append_png_chunk(&mut png, b"IDAT", &[]);
            append_png_chunk(&mut png, b"IEND", &[]);
            base64::engine::general_purpose::STANDARD.encode(&png)
        };
        assert!(normalize_http_images(&mut [ImagePart::new(
            splt_two_entries_16([100, 50]),
            "image/png"
        )]));
        assert!(normalize_http_images(&mut [ImagePart::new(
            splt_two_entries_16([100, 100]),
            "image/png"
        )]));
        assert!(!normalize_http_images(&mut [ImagePart::new(
            splt_two_entries_16([50, 100]),
            "image/png"
        )]));

        let text_name_payloads = |name: &[u8]| {
            let mut text = name.to_vec();
            text.push(0);
            text.extend_from_slice(b"hello");
            let mut ztxt = name.to_vec();
            ztxt.push(0);
            ztxt.push(0);
            ztxt.extend_from_slice(&ztxt_data[9..]);
            let mut itxt = name.to_vec();
            itxt.extend_from_slice(&[0, 0, 0, 0, 0]);
            itxt.extend_from_slice(b"hello");
            let mut splt = name.to_vec();
            splt.push(0);
            splt.push(8);
            splt.extend_from_slice(&[1u8, 2, 3, 4]);
            splt.extend_from_slice(&100u16.to_be_bytes());
            [
                (b"tEXt" as &[u8; 4], text),
                (b"zTXt", ztxt),
                (b"iTXt", itxt),
                (b"sPLT", splt),
            ]
        };
        let text_name_png = |kind: &[u8; 4], payload: &[u8]| {
            let mut png = valid_full_png.clone();
            png[24] = 8;
            png[25] = 6;
            finish_png_ihdr(&mut png);
            append_png_chunk(&mut png, kind, payload);
            append_png_chunk(&mut png, b"IDAT", &[]);
            append_png_chunk(&mut png, b"IEND", &[]);
            base64::engine::general_purpose::STANDARD.encode(&png)
        };
        for legal_name in [b"Cre ator".as_ref(), b"\xe9".as_ref()] {
            for (kind, payload) in text_name_payloads(legal_name) {
                let legal_b64 = text_name_png(kind, &payload);
                assert!(normalize_http_images(&mut [ImagePart::new(
                    legal_b64,
                    "image/png"
                )]));
            }
        }
        for bad_name in [
            b" Comment".as_ref(),
            b"Comment ".as_ref(),
            b"Com  ment".as_ref(),
            b"a\tb".as_ref(),
            b"a\xa0b".as_ref(),
        ] {
            for (kind, payload) in text_name_payloads(bad_name) {
                let bad_b64 = text_name_png(kind, &payload);
                assert!(!normalize_http_images(&mut [ImagePart::new(
                    bad_b64,
                    "image/png"
                )]));
            }
        }

        let bkgd_data = [0u8; 6];
        let mut bkgd_png = valid_full_png.clone();
        bkgd_png[24] = 8;
        bkgd_png[25] = 6;
        finish_png_ihdr(&mut bkgd_png);
        append_png_chunk(&mut bkgd_png, b"bKGD", &bkgd_data);
        append_png_chunk(&mut bkgd_png, b"IDAT", &[]);
        append_png_chunk(&mut bkgd_png, b"IEND", &[]);
        assert_eq!(bkgd_png[47..51], 0xf943_bb7fu32.to_be_bytes());
        let bkgd_png_b64 = base64::engine::general_purpose::STANDARD.encode(&bkgd_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            bkgd_png_b64,
            "image/png"
        )]));
        let mut bad_bkgd_crc = bkgd_png.clone();
        bad_bkgd_crc[47] ^= 0xff;
        let bad_bkgd_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_bkgd_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_bkgd_crc_b64,
            "image/png"
        )]));
        let bad_bkgd_len_data = [0u8; 2];
        let mut bad_bkgd_len = valid_full_png.clone();
        bad_bkgd_len[24] = 8;
        bad_bkgd_len[25] = 6;
        finish_png_ihdr(&mut bad_bkgd_len);
        append_png_chunk(&mut bad_bkgd_len, b"bKGD", &bad_bkgd_len_data);
        append_png_chunk(&mut bad_bkgd_len, b"IDAT", &[]);
        append_png_chunk(&mut bad_bkgd_len, b"IEND", &[]);
        let bad_bkgd_len_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_bkgd_len);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_bkgd_len_b64,
            "image/png"
        )]));
        let mut bad_bkgd_sample = bkgd_png.clone();
        bad_bkgd_sample[42] = 1;
        let bad_bkgd_sample_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_bkgd_sample);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_bkgd_sample_b64,
            "image/png"
        )]));
        let mut duplicate_bkgd = bkgd_png.clone();
        append_png_chunk(&mut duplicate_bkgd, b"bKGD", &bkgd_data);
        let duplicate_bkgd_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_bkgd);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_bkgd_b64,
            "image/png"
        )]));
        let mut bkgd_after_idat = valid_full_png.clone();
        bkgd_after_idat[24] = 8;
        bkgd_after_idat[25] = 6;
        finish_png_ihdr(&mut bkgd_after_idat);
        append_png_chunk(&mut bkgd_after_idat, b"IDAT", &[]);
        append_png_chunk(&mut bkgd_after_idat, b"bKGD", &bkgd_data);
        append_png_chunk(&mut bkgd_after_idat, b"IEND", &[]);
        let bkgd_after_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bkgd_after_idat);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bkgd_after_idat_b64,
            "image/png"
        )]));
        let mut indexed_bkgd = valid_full_png.clone();
        indexed_bkgd[24] = 8;
        indexed_bkgd[25] = 3;
        finish_png_ihdr(&mut indexed_bkgd);
        append_png_chunk(&mut indexed_bkgd, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut indexed_bkgd, b"bKGD", &[0]);
        append_png_chunk(&mut indexed_bkgd, b"IDAT", &[]);
        append_png_chunk(&mut indexed_bkgd, b"IEND", &[]);
        let indexed_bkgd_b64 = base64::engine::general_purpose::STANDARD.encode(&indexed_bkgd);
        assert!(normalize_http_images(&mut [ImagePart::new(
            indexed_bkgd_b64,
            "image/png"
        )]));
        let mut bkgd_before_plte = valid_full_png.clone();
        bkgd_before_plte[24] = 8;
        bkgd_before_plte[25] = 3;
        finish_png_ihdr(&mut bkgd_before_plte);
        append_png_chunk(&mut bkgd_before_plte, b"bKGD", &[0]);
        append_png_chunk(&mut bkgd_before_plte, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut bkgd_before_plte, b"IDAT", &[]);
        append_png_chunk(&mut bkgd_before_plte, b"IEND", &[]);
        let bkgd_before_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bkgd_before_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bkgd_before_plte_b64,
            "image/png"
        )]));
        let mut indexed_bkgd_out_of_range = valid_full_png.clone();
        indexed_bkgd_out_of_range[24] = 8;
        indexed_bkgd_out_of_range[25] = 3;
        finish_png_ihdr(&mut indexed_bkgd_out_of_range);
        append_png_chunk(&mut indexed_bkgd_out_of_range, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut indexed_bkgd_out_of_range, b"bKGD", &[3]);
        append_png_chunk(&mut indexed_bkgd_out_of_range, b"IDAT", &[]);
        append_png_chunk(&mut indexed_bkgd_out_of_range, b"IEND", &[]);
        let indexed_bkgd_out_of_range_b64 =
            base64::engine::general_purpose::STANDARD.encode(&indexed_bkgd_out_of_range);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            indexed_bkgd_out_of_range_b64,
            "image/png"
        )]));
        let mut gray_bkgd = valid_full_png.clone();
        gray_bkgd[24] = 8;
        gray_bkgd[25] = 0;
        finish_png_ihdr(&mut gray_bkgd);
        append_png_chunk(&mut gray_bkgd, b"bKGD", &[0, 128]);
        append_png_chunk(&mut gray_bkgd, b"IDAT", &[]);
        append_png_chunk(&mut gray_bkgd, b"IEND", &[]);
        let gray_bkgd_b64 = base64::engine::general_purpose::STANDARD.encode(&gray_bkgd);
        assert!(normalize_http_images(&mut [ImagePart::new(
            gray_bkgd_b64,
            "image/png"
        )]));
        let mut gray_alpha_bkgd = valid_full_png.clone();
        gray_alpha_bkgd[24] = 8;
        gray_alpha_bkgd[25] = 4;
        finish_png_ihdr(&mut gray_alpha_bkgd);
        append_png_chunk(&mut gray_alpha_bkgd, b"bKGD", &[0, 128]);
        append_png_chunk(&mut gray_alpha_bkgd, b"IDAT", &[]);
        append_png_chunk(&mut gray_alpha_bkgd, b"IEND", &[]);
        let gray_alpha_bkgd_b64 =
            base64::engine::general_purpose::STANDARD.encode(&gray_alpha_bkgd);
        assert!(normalize_http_images(&mut [ImagePart::new(
            gray_alpha_bkgd_b64,
            "image/png"
        )]));
        let mut truecolor_bkgd = valid_full_png.clone();
        truecolor_bkgd[24] = 8;
        truecolor_bkgd[25] = 2;
        finish_png_ihdr(&mut truecolor_bkgd);
        append_png_chunk(&mut truecolor_bkgd, b"bKGD", &[0, 128, 0, 128, 0, 128]);
        append_png_chunk(&mut truecolor_bkgd, b"IDAT", &[]);
        append_png_chunk(&mut truecolor_bkgd, b"IEND", &[]);
        let truecolor_bkgd_b64 = base64::engine::general_purpose::STANDARD.encode(&truecolor_bkgd);
        assert!(normalize_http_images(&mut [ImagePart::new(
            truecolor_bkgd_b64,
            "image/png"
        )]));
        let mut truecolor_16bit_bkgd = valid_full_png.clone();
        truecolor_16bit_bkgd[24] = 16;
        truecolor_16bit_bkgd[25] = 2;
        finish_png_ihdr(&mut truecolor_16bit_bkgd);
        append_png_chunk(
            &mut truecolor_16bit_bkgd,
            b"bKGD",
            &[255, 255, 255, 255, 255, 255],
        );
        append_png_chunk(&mut truecolor_16bit_bkgd, b"IDAT", &[]);
        append_png_chunk(&mut truecolor_16bit_bkgd, b"IEND", &[]);
        let truecolor_16bit_bkgd_b64 =
            base64::engine::general_purpose::STANDARD.encode(&truecolor_16bit_bkgd);
        assert!(normalize_http_images(&mut [ImagePart::new(
            truecolor_16bit_bkgd_b64,
            "image/png"
        )]));
        let sbit_data = [8u8, 8, 8, 8];
        let mut sbit_png = valid_full_png.clone();
        sbit_png[24] = 8;
        sbit_png[25] = 6;
        finish_png_ihdr(&mut sbit_png);
        append_png_chunk(&mut sbit_png, b"sBIT", &sbit_data);
        append_png_chunk(&mut sbit_png, b"IDAT", &[]);
        append_png_chunk(&mut sbit_png, b"IEND", &[]);
        assert_eq!(sbit_png[45..49], 0x7c08_6488u32.to_be_bytes());
        let sbit_png_b64 = base64::engine::general_purpose::STANDARD.encode(&sbit_png);
        assert!(normalize_http_images(&mut [ImagePart::new(
            sbit_png_b64,
            "image/png"
        )]));
        let mut bad_sbit_crc = sbit_png.clone();
        bad_sbit_crc[45] ^= 0xff;
        let bad_sbit_crc_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_sbit_crc);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_sbit_crc_b64,
            "image/png"
        )]));
        let bad_sbit_len_data = [8u8, 8, 8];
        let mut bad_sbit_len = valid_full_png.clone();
        bad_sbit_len[24] = 8;
        bad_sbit_len[25] = 6;
        finish_png_ihdr(&mut bad_sbit_len);
        append_png_chunk(&mut bad_sbit_len, b"sBIT", &bad_sbit_len_data);
        append_png_chunk(&mut bad_sbit_len, b"IDAT", &[]);
        append_png_chunk(&mut bad_sbit_len, b"IEND", &[]);
        let bad_sbit_len_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_sbit_len);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_sbit_len_b64,
            "image/png"
        )]));
        let mut bad_sbit_bits = sbit_png.clone();
        bad_sbit_bits[41] = 0;
        let bad_sbit_bits_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_sbit_bits);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_sbit_bits_b64,
            "image/png"
        )]));
        let mut duplicate_sbit = sbit_png.clone();
        append_png_chunk(&mut duplicate_sbit, b"sBIT", &sbit_data);
        let duplicate_sbit_b64 = base64::engine::general_purpose::STANDARD.encode(&duplicate_sbit);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_sbit_b64,
            "image/png"
        )]));
        let mut sbit_after_plte = valid_full_png.clone();
        sbit_after_plte[24] = 8;
        sbit_after_plte[25] = 6;
        finish_png_ihdr(&mut sbit_after_plte);
        append_png_chunk(&mut sbit_after_plte, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut sbit_after_plte, b"sBIT", &sbit_data);
        append_png_chunk(&mut sbit_after_plte, b"IDAT", &[]);
        append_png_chunk(&mut sbit_after_plte, b"IEND", &[]);
        let sbit_after_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&sbit_after_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            sbit_after_plte_b64,
            "image/png"
        )]));
        let mut sbit_after_idat = valid_full_png.clone();
        sbit_after_idat[24] = 8;
        sbit_after_idat[25] = 6;
        finish_png_ihdr(&mut sbit_after_idat);
        append_png_chunk(&mut sbit_after_idat, b"IDAT", &[]);
        append_png_chunk(&mut sbit_after_idat, b"sBIT", &sbit_data);
        append_png_chunk(&mut sbit_after_idat, b"IEND", &[]);
        let sbit_after_idat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&sbit_after_idat);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            sbit_after_idat_b64,
            "image/png"
        )]));
        let indexed_sbit_data = [8u8, 8, 8];
        let mut indexed_sbit = valid_full_png.clone();
        indexed_sbit[24] = 8;
        indexed_sbit[25] = 3;
        finish_png_ihdr(&mut indexed_sbit);
        append_png_chunk(&mut indexed_sbit, b"sBIT", &indexed_sbit_data);
        append_png_chunk(&mut indexed_sbit, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut indexed_sbit, b"IDAT", &[]);
        append_png_chunk(&mut indexed_sbit, b"IEND", &[]);
        assert_eq!(indexed_sbit[44..48], 0xdbe1_4fe0u32.to_be_bytes());
        let indexed_sbit_b64 = base64::engine::general_purpose::STANDARD.encode(&indexed_sbit);
        assert!(normalize_http_images(&mut [ImagePart::new(
            indexed_sbit_b64,
            "image/png"
        )]));
        let mut gray_sbit = valid_full_png.clone();
        gray_sbit[24] = 8;
        gray_sbit[25] = 0;
        finish_png_ihdr(&mut gray_sbit);
        append_png_chunk(&mut gray_sbit, b"sBIT", &[8]);
        append_png_chunk(&mut gray_sbit, b"IDAT", &[]);
        append_png_chunk(&mut gray_sbit, b"IEND", &[]);
        let gray_sbit_b64 = base64::engine::general_purpose::STANDARD.encode(&gray_sbit);
        assert!(normalize_http_images(&mut [ImagePart::new(
            gray_sbit_b64,
            "image/png"
        )]));
        let mut gray_alpha_sbit = valid_full_png.clone();
        gray_alpha_sbit[24] = 8;
        gray_alpha_sbit[25] = 4;
        finish_png_ihdr(&mut gray_alpha_sbit);
        append_png_chunk(&mut gray_alpha_sbit, b"sBIT", &[8, 8]);
        append_png_chunk(&mut gray_alpha_sbit, b"IDAT", &[]);
        append_png_chunk(&mut gray_alpha_sbit, b"IEND", &[]);
        let gray_alpha_sbit_b64 =
            base64::engine::general_purpose::STANDARD.encode(&gray_alpha_sbit);
        assert!(normalize_http_images(&mut [ImagePart::new(
            gray_alpha_sbit_b64,
            "image/png"
        )]));
        let mut truecolor_sbit = valid_full_png.clone();
        truecolor_sbit[24] = 8;
        truecolor_sbit[25] = 2;
        finish_png_ihdr(&mut truecolor_sbit);
        append_png_chunk(&mut truecolor_sbit, b"sBIT", &[8, 8, 8]);
        append_png_chunk(&mut truecolor_sbit, b"IDAT", &[]);
        append_png_chunk(&mut truecolor_sbit, b"IEND", &[]);
        let truecolor_sbit_b64 = base64::engine::general_purpose::STANDARD.encode(&truecolor_sbit);
        assert!(normalize_http_images(&mut [ImagePart::new(
            truecolor_sbit_b64,
            "image/png"
        )]));
        let mut indexed_sbit_after_plte = valid_full_png.clone();
        indexed_sbit_after_plte[24] = 8;
        indexed_sbit_after_plte[25] = 3;
        finish_png_ihdr(&mut indexed_sbit_after_plte);
        append_png_chunk(&mut indexed_sbit_after_plte, b"PLTE", &[1u8, 2, 3]);
        append_png_chunk(&mut indexed_sbit_after_plte, b"sBIT", &indexed_sbit_data);
        append_png_chunk(&mut indexed_sbit_after_plte, b"IDAT", &[]);
        append_png_chunk(&mut indexed_sbit_after_plte, b"IEND", &[]);
        let indexed_sbit_after_plte_b64 =
            base64::engine::general_purpose::STANDARD.encode(&indexed_sbit_after_plte);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            indexed_sbit_after_plte_b64,
            "image/png"
        )]));
    }

    #[test]
    fn http_image_validation_gif() {
        use base64::Engine as _;

        let mut large_pixels_gif = b"GIF89a".to_vec();
        large_pixels_gif.extend_from_slice(&8_001u16.to_le_bytes());
        large_pixels_gif.extend_from_slice(&8_001u16.to_le_bytes());
        let large_pixels_gif_b64 =
            base64::engine::general_purpose::STANDARD.encode(&large_pixels_gif);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            large_pixels_gif_b64,
            "image/gif"
        )]));
        let mut small_gif = b"GIF89a".to_vec();
        small_gif.extend_from_slice(&1u16.to_le_bytes());
        small_gif.extend_from_slice(&1u16.to_le_bytes());
        let small_gif_b64 = base64::engine::general_purpose::STANDARD.encode(&small_gif);
        assert!(normalize_http_images(&mut [ImagePart::new(
            small_gif_b64,
            "image/gif"
        )]));
        let mut missing_gct_gif = b"GIF89a".to_vec();
        missing_gct_gif.extend_from_slice(&1u16.to_le_bytes());
        missing_gct_gif.extend_from_slice(&1u16.to_le_bytes());
        missing_gct_gif.extend_from_slice(&[0x80, 0, 0]);
        let missing_gct_gif_b64 =
            base64::engine::general_purpose::STANDARD.encode(&missing_gct_gif);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            missing_gct_gif_b64,
            "image/gif"
        )]));
        let mut gct_gif = b"GIF89a".to_vec();
        gct_gif.extend_from_slice(&1u16.to_le_bytes());
        gct_gif.extend_from_slice(&1u16.to_le_bytes());
        gct_gif.extend_from_slice(&[0x80, 0, 0]);
        gct_gif.extend_from_slice(&[0, 0, 0, 255, 255, 255]);
        let gct_gif_b64 = base64::engine::general_purpose::STANDARD.encode(&gct_gif);
        assert!(normalize_http_images(&mut [ImagePart::new(
            gct_gif_b64,
            "image/gif"
        )]));
        let mut overflow_background_gif = gct_gif.clone();
        overflow_background_gif[11] = 2;
        let overflow_background_gif_b64 =
            base64::engine::general_purpose::STANDARD.encode(&overflow_background_gif);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            overflow_background_gif_b64,
            "image/gif"
        )]));
    }

    #[test]
    fn http_image_validation_webp() {
        use base64::Engine as _;

        let mut large_vp8_webp = Vec::new();
        large_vp8_webp.extend_from_slice(b"RIFF");
        large_vp8_webp.extend_from_slice(&22u32.to_le_bytes());
        large_vp8_webp.extend_from_slice(b"WEBP");
        large_vp8_webp.extend_from_slice(b"VP8 ");
        large_vp8_webp.extend_from_slice(&10u32.to_le_bytes());
        large_vp8_webp.resize(30, 0);
        large_vp8_webp[23..26].copy_from_slice(&[0x9d, 0x01, 0x2a]);
        large_vp8_webp[26..28].copy_from_slice(&8_001u16.to_le_bytes());
        large_vp8_webp[28..30].copy_from_slice(&8_001u16.to_le_bytes());
        let large_vp8_webp_b64 = base64::engine::general_purpose::STANDARD.encode(&large_vp8_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            large_vp8_webp_b64,
            "image/webp"
        )]));
        let mut small_vp8_webp = Vec::new();
        small_vp8_webp.extend_from_slice(b"RIFF");
        small_vp8_webp.extend_from_slice(&22u32.to_le_bytes());
        small_vp8_webp.extend_from_slice(b"WEBP");
        small_vp8_webp.extend_from_slice(b"VP8 ");
        small_vp8_webp.extend_from_slice(&10u32.to_le_bytes());
        small_vp8_webp.resize(30, 0);
        small_vp8_webp[20] = 0x10;
        small_vp8_webp[23..26].copy_from_slice(&[0x9d, 0x01, 0x2a]);
        small_vp8_webp[26..28].copy_from_slice(&1u16.to_le_bytes());
        small_vp8_webp[28..30].copy_from_slice(&1u16.to_le_bytes());
        let small_vp8_webp_b64 = base64::engine::general_purpose::STANDARD.encode(&small_vp8_webp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            small_vp8_webp_b64,
            "image/webp"
        )]));
        let mut zero_width_vp8_webp = small_vp8_webp.clone();
        zero_width_vp8_webp[26..28].copy_from_slice(&0u16.to_le_bytes());
        zero_width_vp8_webp[28..30].copy_from_slice(&1u16.to_le_bytes());
        let zero_width_vp8_b64 =
            base64::engine::general_purpose::STANDARD.encode(&zero_width_vp8_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            zero_width_vp8_b64,
            "image/webp"
        )]));
        let mut bad_size_vp8_webp = small_vp8_webp.clone();
        bad_size_vp8_webp[16..20].copy_from_slice(&9u32.to_le_bytes());
        let bad_size_vp8_b64 = base64::engine::general_purpose::STANDARD.encode(&bad_size_vp8_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_size_vp8_b64,
            "image/webp"
        )]));
        let mut oversized_vp8_webp = small_vp8_webp.clone();
        oversized_vp8_webp[16..20].copy_from_slice(&11u32.to_le_bytes());
        let oversized_vp8_b64 =
            base64::engine::general_purpose::STANDARD.encode(&oversized_vp8_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            oversized_vp8_b64,
            "image/webp"
        )]));
        let mut bad_start_code_vp8_webp = small_vp8_webp.clone();
        bad_start_code_vp8_webp[23] = 0x9c;
        let bad_start_code_vp8_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_start_code_vp8_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_start_code_vp8_b64,
            "image/webp"
        )]));
        let mut interframe_vp8_webp = small_vp8_webp.clone();
        interframe_vp8_webp[20] |= 1;
        let interframe_vp8_b64 =
            base64::engine::general_purpose::STANDARD.encode(&interframe_vp8_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            interframe_vp8_b64,
            "image/webp"
        )]));
        let mut invisible_vp8_webp = small_vp8_webp.clone();
        invisible_vp8_webp[20] = 0x00;
        let invisible_vp8_b64 =
            base64::engine::general_purpose::STANDARD.encode(&invisible_vp8_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            invisible_vp8_b64,
            "image/webp"
        )]));
        let mut bad_version_vp8_webp = small_vp8_webp.clone();
        bad_version_vp8_webp[20] = 0x0e;
        let bad_version_vp8_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_version_vp8_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_version_vp8_b64,
            "image/webp"
        )]));
        let mut version3_vp8_webp = small_vp8_webp.clone();
        version3_vp8_webp[20] = 0x16;
        let version3_vp8_b64 = base64::engine::general_purpose::STANDARD.encode(&version3_vp8_webp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            version3_vp8_b64,
            "image/webp"
        )]));
        let mut oversized_partition_vp8_webp = small_vp8_webp.clone();
        oversized_partition_vp8_webp[20] = 0x20;
        let oversized_partition_vp8_b64 =
            base64::engine::general_purpose::STANDARD.encode(&oversized_partition_vp8_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            oversized_partition_vp8_b64,
            "image/webp"
        )]));
        let mut partition_size1_vp8_webp = small_vp8_webp.clone();
        partition_size1_vp8_webp.resize(32, 0);
        partition_size1_vp8_webp[4..8].copy_from_slice(&24u32.to_le_bytes());
        partition_size1_vp8_webp[16..20].copy_from_slice(&11u32.to_le_bytes());
        partition_size1_vp8_webp[20] = 0x30;
        let partition_size1_vp8_b64 =
            base64::engine::general_purpose::STANDARD.encode(&partition_size1_vp8_webp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            partition_size1_vp8_b64,
            "image/webp"
        )]));
        let mut overstated_riff_vp8_webp = small_vp8_webp.clone();
        overstated_riff_vp8_webp[4..8].copy_from_slice(&100u32.to_le_bytes());
        let overstated_riff_vp8_b64 =
            base64::engine::general_purpose::STANDARD.encode(&overstated_riff_vp8_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            overstated_riff_vp8_b64,
            "image/webp"
        )]));
        let mut nonzero_padding_vp8_webp = partition_size1_vp8_webp.clone();
        nonzero_padding_vp8_webp[31] = 0x01;
        let nonzero_padding_vp8_b64 =
            base64::engine::general_purpose::STANDARD.encode(&nonzero_padding_vp8_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            nonzero_padding_vp8_b64,
            "image/webp"
        )]));
        let mut small_vp8l_webp = Vec::new();
        small_vp8l_webp.extend_from_slice(b"RIFF");
        small_vp8l_webp.extend_from_slice(&22u32.to_le_bytes());
        small_vp8l_webp.extend_from_slice(b"WEBP");
        small_vp8l_webp.extend_from_slice(b"VP8L");
        small_vp8l_webp.resize(30, 0);
        small_vp8l_webp[16..20].copy_from_slice(&10u32.to_le_bytes());
        small_vp8l_webp[20] = 0x2f;
        let small_vp8l_b64 = base64::engine::general_purpose::STANDARD.encode(&small_vp8l_webp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            small_vp8l_b64,
            "image/webp"
        )]));
        let mut large_vp8l_webp = small_vp8l_webp.clone();
        let vp8l_bits: u32 = 8_000 | (8_000 << 14);
        large_vp8l_webp[21..25].copy_from_slice(&vp8l_bits.to_le_bytes());
        let large_vp8l_b64 = base64::engine::general_purpose::STANDARD.encode(&large_vp8l_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            large_vp8l_b64,
            "image/webp"
        )]));
        let mut bad_version_vp8l_webp = small_vp8l_webp.clone();
        let bad_version_bits: u32 = 1 << 29;
        bad_version_vp8l_webp[21..25].copy_from_slice(&bad_version_bits.to_le_bytes());
        let bad_version_vp8l_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_version_vp8l_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_version_vp8l_b64,
            "image/webp"
        )]));
        let mut alpha_vp8l_webp = small_vp8l_webp.clone();
        let alpha_bits: u32 = 1 << 28;
        alpha_vp8l_webp[21..25].copy_from_slice(&alpha_bits.to_le_bytes());
        let alpha_vp8l_b64 = base64::engine::general_purpose::STANDARD.encode(&alpha_vp8l_webp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            alpha_vp8l_b64,
            "image/webp"
        )]));
        let mut bad_signature_vp8l_webp = small_vp8l_webp.clone();
        bad_signature_vp8l_webp[20] = 0x2e;
        let bad_signature_vp8l_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_signature_vp8l_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_signature_vp8l_b64,
            "image/webp"
        )]));
        let mut bad_size_vp8l_webp = small_vp8l_webp.clone();
        bad_size_vp8l_webp[16..20].copy_from_slice(&4u32.to_le_bytes());
        let bad_size_vp8l_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_size_vp8l_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_size_vp8l_b64,
            "image/webp"
        )]));
        let mut oversized_vp8l_webp = small_vp8l_webp.clone();
        oversized_vp8l_webp[16..20].copy_from_slice(&11u32.to_le_bytes());
        let oversized_vp8l_b64 =
            base64::engine::general_purpose::STANDARD.encode(&oversized_vp8l_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            oversized_vp8l_b64,
            "image/webp"
        )]));
        let mut small_vp8x_webp = Vec::new();
        small_vp8x_webp.extend_from_slice(b"RIFF");
        small_vp8x_webp.extend_from_slice(&22u32.to_le_bytes());
        small_vp8x_webp.extend_from_slice(b"WEBP");
        small_vp8x_webp.extend_from_slice(b"VP8X");
        small_vp8x_webp.extend_from_slice(&10u32.to_le_bytes());
        small_vp8x_webp.resize(30, 0);
        let small_vp8x_b64 = base64::engine::general_purpose::STANDARD.encode(&small_vp8x_webp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            small_vp8x_b64,
            "image/webp"
        )]));
        let mut duplicate_vp8x_webp = small_vp8x_webp.clone();
        duplicate_vp8x_webp.extend_from_slice(b"VP8X");
        duplicate_vp8x_webp.extend_from_slice(&10u32.to_le_bytes());
        duplicate_vp8x_webp.extend_from_slice(&[0u8; 10]);
        let duplicate_vp8x_b64 =
            base64::engine::general_purpose::STANDARD.encode(&duplicate_vp8x_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_vp8x_b64,
            "image/webp"
        )]));
        // VP8X 画布包裹同尺寸 VP8 帧：顶层静态图尺寸一致，放行。
        let mut vp8x_matching_vp8 = small_vp8x_webp.clone();
        vp8x_matching_vp8.extend_from_slice(b"VP8 ");
        vp8x_matching_vp8.extend_from_slice(&10u32.to_le_bytes());
        vp8x_matching_vp8.resize(vp8x_matching_vp8.len() + 10, 0);
        let matching_payload = vp8x_matching_vp8.len() - 10;
        vp8x_matching_vp8[matching_payload + 3..matching_payload + 6]
            .copy_from_slice(&[0x9d, 0x01, 0x2a]);
        vp8x_matching_vp8[matching_payload + 6..matching_payload + 8]
            .copy_from_slice(&1u16.to_le_bytes());
        vp8x_matching_vp8[matching_payload + 8..matching_payload + 10]
            .copy_from_slice(&1u16.to_le_bytes());
        let vp8x_matching_vp8_b64 =
            base64::engine::general_purpose::STANDARD.encode(&vp8x_matching_vp8);
        assert!(normalize_http_images(&mut [ImagePart::new(
            vp8x_matching_vp8_b64,
            "image/webp"
        )]));
        // VP8X 画布 1x1 包裹声明 2x2 的 VP8 帧：尺寸不一致，拒绝。
        let mut vp8x_mismatch_vp8 = vp8x_matching_vp8.clone();
        let mismatch_payload = vp8x_mismatch_vp8.len() - 10;
        vp8x_mismatch_vp8[mismatch_payload + 6..mismatch_payload + 8]
            .copy_from_slice(&2u16.to_le_bytes());
        vp8x_mismatch_vp8[mismatch_payload + 8..mismatch_payload + 10]
            .copy_from_slice(&2u16.to_le_bytes());
        let vp8x_mismatch_vp8_b64 =
            base64::engine::general_purpose::STANDARD.encode(&vp8x_mismatch_vp8);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            vp8x_mismatch_vp8_b64,
            "image/webp"
        )]));
        // VP8X 画布 1x1 包裹声明 2x2 的 VP8L 帧：尺寸不一致，拒绝。
        let mut vp8x_mismatch_vp8l = small_vp8x_webp.clone();
        vp8x_mismatch_vp8l.extend_from_slice(b"VP8L");
        vp8x_mismatch_vp8l.extend_from_slice(&5u32.to_le_bytes());
        vp8x_mismatch_vp8l.resize(vp8x_mismatch_vp8l.len() + 5, 0);
        let vp8l_payload = vp8x_mismatch_vp8l.len() - 5;
        vp8x_mismatch_vp8l[vp8l_payload] = 0x2f;
        let vp8l_bits = 1u32 | (1u32 << 14);
        vp8x_mismatch_vp8l[vp8l_payload + 1..vp8l_payload + 5]
            .copy_from_slice(&vp8l_bits.to_le_bytes());
        let vp8x_mismatch_vp8l_b64 =
            base64::engine::general_purpose::STANDARD.encode(&vp8x_mismatch_vp8l);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            vp8x_mismatch_vp8l_b64,
            "image/webp"
        )]));
        // VP8X alpha 标志置位 + ALPH + 同尺寸 VP8：lossy alpha 形态，前缀层放行。
        let mut alpha_vp8_webp = small_vp8x_webp.clone();
        alpha_vp8_webp[20] = 0x10;
        alpha_vp8_webp.extend_from_slice(b"ALPH");
        alpha_vp8_webp.extend_from_slice(&2u32.to_le_bytes());
        alpha_vp8_webp.extend_from_slice(&[0u8; 2]);
        alpha_vp8_webp.extend_from_slice(b"VP8 ");
        alpha_vp8_webp.extend_from_slice(&10u32.to_le_bytes());
        alpha_vp8_webp.resize(alpha_vp8_webp.len() + 10, 0);
        let alpha_vp8_payload = alpha_vp8_webp.len() - 10;
        alpha_vp8_webp[alpha_vp8_payload + 3..alpha_vp8_payload + 6]
            .copy_from_slice(&[0x9d, 0x01, 0x2a]);
        alpha_vp8_webp[alpha_vp8_payload + 6..alpha_vp8_payload + 8]
            .copy_from_slice(&1u16.to_le_bytes());
        alpha_vp8_webp[alpha_vp8_payload + 8..alpha_vp8_payload + 10]
            .copy_from_slice(&1u16.to_le_bytes());
        let alpha_vp8_b64 = base64::engine::general_purpose::STANDARD.encode(&alpha_vp8_webp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            alpha_vp8_b64,
            "image/webp"
        )]));
        // VP8X alpha 标志置位却缺 ALPH，直接出现 VP8 lossy 帧：拒绝。
        let mut vp8_without_alph_webp = small_vp8x_webp.clone();
        vp8_without_alph_webp[20] = 0x10;
        vp8_without_alph_webp.extend_from_slice(b"VP8 ");
        vp8_without_alph_webp.extend_from_slice(&10u32.to_le_bytes());
        vp8_without_alph_webp.resize(vp8_without_alph_webp.len() + 10, 0);
        let vp8_without_alph_payload = vp8_without_alph_webp.len() - 10;
        vp8_without_alph_webp[vp8_without_alph_payload + 3..vp8_without_alph_payload + 6]
            .copy_from_slice(&[0x9d, 0x01, 0x2a]);
        vp8_without_alph_webp[vp8_without_alph_payload + 6..vp8_without_alph_payload + 8]
            .copy_from_slice(&1u16.to_le_bytes());
        vp8_without_alph_webp[vp8_without_alph_payload + 8..vp8_without_alph_payload + 10]
            .copy_from_slice(&1u16.to_le_bytes());
        let vp8_without_alph_b64 =
            base64::engine::general_purpose::STANDARD.encode(&vp8_without_alph_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            vp8_without_alph_b64,
            "image/webp"
        )]));
        // ALPH 与 VP8L 位流共存：VP8L 自带 alpha，拒绝。
        let mut alph_vp8l_webp = small_vp8x_webp.clone();
        alph_vp8l_webp[20] = 0x10;
        alph_vp8l_webp.extend_from_slice(b"ALPH");
        alph_vp8l_webp.extend_from_slice(&2u32.to_le_bytes());
        alph_vp8l_webp.extend_from_slice(&[0u8; 2]);
        alph_vp8l_webp.extend_from_slice(b"VP8L");
        alph_vp8l_webp.extend_from_slice(&5u32.to_le_bytes());
        alph_vp8l_webp.resize(alph_vp8l_webp.len() + 5, 0);
        let alph_vp8l_payload = alph_vp8l_webp.len() - 5;
        alph_vp8l_webp[alph_vp8l_payload] = 0x2f;
        alph_vp8l_webp[alph_vp8l_payload + 1..alph_vp8l_payload + 5]
            .copy_from_slice(&0u32.to_le_bytes());
        let alph_vp8l_b64 = base64::engine::general_purpose::STANDARD.encode(&alph_vp8l_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            alph_vp8l_b64,
            "image/webp"
        )]));
        // 无 VP8X alpha 标志却出现 ALPH 副 chunk：拒绝。
        let mut alph_plain_webp = small_vp8_webp.clone();
        alph_plain_webp.extend_from_slice(b"ALPH");
        alph_plain_webp.extend_from_slice(&2u32.to_le_bytes());
        alph_plain_webp.extend_from_slice(&[0u8; 2]);
        let alph_plain_b64 = base64::engine::general_purpose::STANDARD.encode(&alph_plain_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            alph_plain_b64,
            "image/webp"
        )]));
        // VP8X alpha 置位但 ALPH chunk 长度为 0：缺首字节标志，拒绝。
        let mut alph_empty_webp = small_vp8x_webp.clone();
        alph_empty_webp[20] = 0x10;
        alph_empty_webp.extend_from_slice(b"ALPH");
        alph_empty_webp.extend_from_slice(&0u32.to_le_bytes());
        alph_empty_webp.extend_from_slice(b"VP8 ");
        alph_empty_webp.extend_from_slice(&10u32.to_le_bytes());
        alph_empty_webp.resize(alph_empty_webp.len() + 10, 0);
        let alph_empty_payload = alph_empty_webp.len() - 10;
        alph_empty_webp[alph_empty_payload + 3..alph_empty_payload + 6]
            .copy_from_slice(&[0x9d, 0x01, 0x2a]);
        alph_empty_webp[alph_empty_payload + 6..alph_empty_payload + 8]
            .copy_from_slice(&1u16.to_le_bytes());
        alph_empty_webp[alph_empty_payload + 8..alph_empty_payload + 10]
            .copy_from_slice(&1u16.to_le_bytes());
        let alph_empty_b64 = base64::engine::general_purpose::STANDARD.encode(&alph_empty_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            alph_empty_b64,
            "image/webp"
        )]));
        // ALPH 首字节压缩方法(C)为 3：Go 只接受 0/1，拒绝。
        let mut alph_bad_compression_webp = small_vp8x_webp.clone();
        alph_bad_compression_webp[20] = 0x10;
        alph_bad_compression_webp.extend_from_slice(b"ALPH");
        alph_bad_compression_webp.extend_from_slice(&2u32.to_le_bytes());
        alph_bad_compression_webp.extend_from_slice(&[0x03u8, 0x00]);
        alph_bad_compression_webp.extend_from_slice(b"VP8 ");
        alph_bad_compression_webp.extend_from_slice(&10u32.to_le_bytes());
        alph_bad_compression_webp.resize(alph_bad_compression_webp.len() + 10, 0);
        let alph_bad_compression_payload = alph_bad_compression_webp.len() - 10;
        alph_bad_compression_webp
            [alph_bad_compression_payload + 3..alph_bad_compression_payload + 6]
            .copy_from_slice(&[0x9d, 0x01, 0x2a]);
        alph_bad_compression_webp
            [alph_bad_compression_payload + 6..alph_bad_compression_payload + 8]
            .copy_from_slice(&1u16.to_le_bytes());
        alph_bad_compression_webp
            [alph_bad_compression_payload + 8..alph_bad_compression_payload + 10]
            .copy_from_slice(&1u16.to_le_bytes());
        let alph_bad_compression_b64 =
            base64::engine::general_purpose::STANDARD.encode(&alph_bad_compression_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            alph_bad_compression_b64,
            "image/webp"
        )]));
        // 第二个 ALPH 副 chunk：Go 首见后 wantAlpha 已置 false，重复 ALPH 拒绝。
        let mut dup_alph_webp = small_vp8x_webp.clone();
        dup_alph_webp[20] = 0x10;
        dup_alph_webp.extend_from_slice(b"ALPH");
        dup_alph_webp.extend_from_slice(&2u32.to_le_bytes());
        dup_alph_webp.extend_from_slice(&[0u8; 2]);
        dup_alph_webp.extend_from_slice(b"ALPH");
        dup_alph_webp.extend_from_slice(&2u32.to_le_bytes());
        dup_alph_webp.extend_from_slice(&[0u8; 2]);
        dup_alph_webp.extend_from_slice(b"VP8 ");
        dup_alph_webp.extend_from_slice(&10u32.to_le_bytes());
        dup_alph_webp.resize(dup_alph_webp.len() + 10, 0);
        let dup_alph_payload = dup_alph_webp.len() - 10;
        dup_alph_webp[dup_alph_payload + 3..dup_alph_payload + 6]
            .copy_from_slice(&[0x9d, 0x01, 0x2a]);
        dup_alph_webp[dup_alph_payload + 6..dup_alph_payload + 8]
            .copy_from_slice(&1u16.to_le_bytes());
        dup_alph_webp[dup_alph_payload + 8..dup_alph_payload + 10]
            .copy_from_slice(&1u16.to_le_bytes());
        let dup_alph_b64 = base64::engine::general_purpose::STANDARD.encode(&dup_alph_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            dup_alph_b64,
            "image/webp"
        )]));
        let mut understated_vp8x_webp = small_vp8x_webp.clone();
        understated_vp8x_webp[4..8].copy_from_slice(&4u32.to_le_bytes());
        let understated_vp8x_b64 =
            base64::engine::general_purpose::STANDARD.encode(&understated_vp8x_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            understated_vp8x_b64,
            "image/webp"
        )]));
        let mut odd_vp8x_webp = small_vp8x_webp.clone();
        odd_vp8x_webp[4..8].copy_from_slice(&25u32.to_le_bytes());
        let odd_vp8x_b64 = base64::engine::general_purpose::STANDARD.encode(&odd_vp8x_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            odd_vp8x_b64,
            "image/webp"
        )]));
        for feature_flag in [0x02u8, 0x04, 0x08, 0x10, 0x20] {
            let mut feature_vp8x_webp = small_vp8x_webp.clone();
            feature_vp8x_webp[20] = feature_flag;
            let feature_vp8x_b64 =
                base64::engine::general_purpose::STANDARD.encode(&feature_vp8x_webp);
            assert!(normalize_http_images(&mut [ImagePart::new(
                feature_vp8x_b64,
                "image/webp"
            )]));
        }
        let mut large_vp8x_webp = small_vp8x_webp.clone();
        large_vp8x_webp[24..26].copy_from_slice(&8_001u16.to_le_bytes());
        large_vp8x_webp[27..29].copy_from_slice(&8_001u16.to_le_bytes());
        let large_vp8x_b64 = base64::engine::general_purpose::STANDARD.encode(&large_vp8x_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            large_vp8x_b64,
            "image/webp"
        )]));
        for reserved_flag in [0x01u8, 0x40, 0x80] {
            let mut reserved_vp8x_webp = small_vp8x_webp.clone();
            reserved_vp8x_webp[20] = reserved_flag;
            let reserved_vp8x_b64 =
                base64::engine::general_purpose::STANDARD.encode(&reserved_vp8x_webp);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                reserved_vp8x_b64,
                "image/webp"
            )]));
        }
        let mut bad_reserved_vp8x_webp = small_vp8x_webp.clone();
        bad_reserved_vp8x_webp[21] = 0x01;
        let bad_reserved_vp8x_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_reserved_vp8x_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_reserved_vp8x_b64,
            "image/webp"
        )]));
        let mut bad_size_vp8x_webp = small_vp8x_webp.clone();
        bad_size_vp8x_webp[16..20].copy_from_slice(&9u32.to_le_bytes());
        let bad_size_vp8x_b64 =
            base64::engine::general_purpose::STANDARD.encode(&bad_size_vp8x_webp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bad_size_vp8x_b64,
            "image/webp"
        )]));
    }

    #[test]
    fn http_image_validation_jpeg() {
        use base64::Engine as _;

        let large_jpeg = [
            0xff, 0xd8, 0xff, 0xc0, 0x00, 0x0b, 0x08, 0x1f, 0x41, 0x1f, 0x41, 0x01, 0x01, 0x11,
            0x00,
        ];
        let large_jpeg_b64 = base64::engine::general_purpose::STANDARD.encode(large_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            large_jpeg_b64,
            "image/jpeg"
        )]));
        let small_jpeg = [
            0xff, 0xd8, 0xff, 0xc0, 0x00, 0x0b, 0x08, 0x00, 0x01, 0x00, 0x01, 0x01, 0x01, 0x11,
            0x00,
        ];
        let small_jpeg_b64 = base64::engine::general_purpose::STANDARD.encode(small_jpeg);
        assert!(normalize_http_images(&mut [ImagePart::new(
            small_jpeg_b64,
            "image/jpeg"
        )]));
        for unsupported_precision in [0x09u8, 0x0c] {
            let mut rejected_precision = small_jpeg.to_vec();
            rejected_precision[6] = unsupported_precision;
            let rejected_precision_b64 =
                base64::engine::general_purpose::STANDARD.encode(&rejected_precision);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                rejected_precision_b64,
                "image/jpeg"
            )]));
        }
        for supported_sof in [0xc1u8, 0xc2] {
            let mut accepted_sof = small_jpeg.to_vec();
            accepted_sof[3] = supported_sof;
            let accepted_sof_b64 = base64::engine::general_purpose::STANDARD.encode(accepted_sof);
            assert!(normalize_http_images(&mut [ImagePart::new(
                accepted_sof_b64,
                "image/jpeg"
            )]));
        }
        for unsupported_sof in [0xc3u8, 0xc5, 0xc6, 0xc7, 0xc9, 0xca, 0xcb, 0xcd, 0xce, 0xcf] {
            let mut rejected_sof = small_jpeg.to_vec();
            rejected_sof[3] = unsupported_sof;
            let rejected_sof_b64 = base64::engine::general_purpose::STANDARD.encode(rejected_sof);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                rejected_sof_b64,
                "image/jpeg"
            )]));
        }
        for unsupported_marker in [0xc8u8, 0xcc] {
            let mut rejected_marker = vec![0xff, 0xd8, 0xff, unsupported_marker, 0x00, 0x02];
            rejected_marker.extend_from_slice(&small_jpeg[2..]);
            let rejected_marker_b64 =
                base64::engine::general_purpose::STANDARD.encode(rejected_marker);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                rejected_marker_b64,
                "image/jpeg"
            )]));
        }
        for unsupported_segment_marker in [0xdcu8, 0xde, 0xdf] {
            let mut rejected_segment =
                vec![0xff, 0xd8, 0xff, unsupported_segment_marker, 0x00, 0x02];
            rejected_segment.extend_from_slice(&small_jpeg[2..]);
            let rejected_segment_b64 =
                base64::engine::general_purpose::STANDARD.encode(rejected_segment);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                rejected_segment_b64,
                "image/jpeg"
            )]));
        }
        let mut unknown_marker_jpeg = vec![0xff, 0xd8, 0xff, 0x01, 0x00, 0x02];
        unknown_marker_jpeg.extend_from_slice(&small_jpeg[2..]);
        assert_eq!(jpeg_sof_header(&unknown_marker_jpeg), Some(None));
        let unknown_marker_b64 =
            base64::engine::general_purpose::STANDARD.encode(&unknown_marker_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            unknown_marker_b64,
            "image/jpeg"
        )]));
        let mut comment_jpeg = vec![0xff, 0xd8, 0xff, 0xfe, 0x00, 0x02];
        comment_jpeg.extend_from_slice(&small_jpeg[2..]);
        assert_eq!(jpeg_sof_header(&comment_jpeg), Some(Some((1, 1))));
        let comment_b64 = base64::engine::general_purpose::STANDARD.encode(&comment_jpeg);
        assert!(normalize_http_images(&mut [ImagePart::new(
            comment_b64,
            "image/jpeg"
        )]));
        let mut short_segment_jpeg = vec![0xff, 0xd8, 0xff, 0xe0, 0x00, 0x01];
        short_segment_jpeg.extend_from_slice(&small_jpeg[2..]);
        assert_eq!(jpeg_sof_header(&short_segment_jpeg), Some(None));
        let short_segment_b64 =
            base64::engine::general_purpose::STANDARD.encode(&short_segment_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            short_segment_b64,
            "image/jpeg"
        )]));
        let mut truncated_app_jpeg = vec![0xff, 0xd8, 0xff, 0xe0, 0x00, 0x20];
        truncated_app_jpeg.extend_from_slice(&small_jpeg[2..]);
        assert_eq!(jpeg_sof_header(&truncated_app_jpeg), Some(None));
        let truncated_app_b64 =
            base64::engine::general_purpose::STANDARD.encode(&truncated_app_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            truncated_app_b64,
            "image/jpeg"
        )]));
        let mut duplicate_sof_jpeg = small_jpeg.to_vec();
        duplicate_sof_jpeg.extend_from_slice(&small_jpeg[2..]);
        let duplicate_sof_b64 =
            base64::engine::general_purpose::STANDARD.encode(&duplicate_sof_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_sof_b64,
            "image/jpeg"
        )]));
        let mut unique_components_jpeg = Vec::new();
        unique_components_jpeg.extend_from_slice(&[
            0xff, 0xd8, 0xff, 0xc0, 0x00, 0x11, 0x08, 0x00, 0x01, 0x00, 0x01, 0x03,
        ]);
        unique_components_jpeg
            .extend_from_slice(&[0x01, 0x11, 0x00, 0x02, 0x11, 0x00, 0x03, 0x11, 0x00]);
        let unique_components_b64 =
            base64::engine::general_purpose::STANDARD.encode(&unique_components_jpeg);
        assert!(normalize_http_images(&mut [ImagePart::new(
            unique_components_b64,
            "image/jpeg"
        )]));
        let mut repeated_component_jpeg = unique_components_jpeg.clone();
        repeated_component_jpeg[15] = 0x01;
        let repeated_component_b64 =
            base64::engine::general_purpose::STANDARD.encode(&repeated_component_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            repeated_component_b64,
            "image/jpeg"
        )]));
        let mut four_component_jpeg = Vec::new();
        four_component_jpeg.extend_from_slice(&[
            0xff, 0xd8, 0xff, 0xc0, 0x00, 0x14, 0x08, 0x00, 0x01, 0x00, 0x01, 0x04,
        ]);
        four_component_jpeg.extend_from_slice(&[
            0x01, 0x11, 0x00, 0x02, 0x11, 0x00, 0x03, 0x11, 0x00, 0x04, 0x11, 0x00,
        ]);
        let four_component_b64 =
            base64::engine::general_purpose::STANDARD.encode(&four_component_jpeg);
        assert!(normalize_http_images(&mut [ImagePart::new(
            four_component_b64,
            "image/jpeg"
        )]));
        let mut invalid_four_component_jpeg = four_component_jpeg.clone();
        invalid_four_component_jpeg[16] = 0x22;
        let invalid_four_component_b64 =
            base64::engine::general_purpose::STANDARD.encode(&invalid_four_component_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            invalid_four_component_b64,
            "image/jpeg"
        )]));
        let mut valid_dri_jpeg = Vec::new();
        valid_dri_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdd, 0x00, 0x04, 0x00, 0x00]);
        valid_dri_jpeg.extend_from_slice(&small_jpeg[2..]);
        let valid_dri_b64 = base64::engine::general_purpose::STANDARD.encode(&valid_dri_jpeg);
        assert!(normalize_http_images(&mut [ImagePart::new(
            valid_dri_b64,
            "image/jpeg"
        )]));
        for invalid_dri_len in [3u16, 5] {
            let mut invalid_dri_jpeg = Vec::new();
            invalid_dri_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdd]);
            invalid_dri_jpeg.extend_from_slice(&invalid_dri_len.to_be_bytes());
            invalid_dri_jpeg.extend_from_slice(&[0x00, 0x00]);
            invalid_dri_jpeg.extend_from_slice(&small_jpeg[2..]);
            let invalid_dri_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_dri_jpeg);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_dri_b64,
                "image/jpeg"
            )]));
        }
        let mut valid_dqt_jpeg = Vec::new();
        valid_dqt_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdb, 0x00, 0x43, 0x00]);
        valid_dqt_jpeg.extend_from_slice(&[1u8; 64]);
        valid_dqt_jpeg.extend_from_slice(&small_jpeg[2..]);
        let valid_dqt_b64 = base64::engine::general_purpose::STANDARD.encode(&valid_dqt_jpeg);
        assert!(normalize_http_images(&mut [ImagePart::new(
            valid_dqt_b64,
            "image/jpeg"
        )]));
        let mut zero_coefficient_dqt_jpeg = Vec::new();
        zero_coefficient_dqt_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdb, 0x00, 0x43, 0x00]);
        zero_coefficient_dqt_jpeg.extend_from_slice(&[0u8; 64]);
        zero_coefficient_dqt_jpeg.extend_from_slice(&small_jpeg[2..]);
        let zero_coefficient_dqt_b64 =
            base64::engine::general_purpose::STANDARD.encode(&zero_coefficient_dqt_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            zero_coefficient_dqt_b64,
            "image/jpeg"
        )]));
        let mut sixteen_bit_dqt_jpeg = Vec::new();
        sixteen_bit_dqt_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdb, 0x00, 0x83, 0x10]);
        sixteen_bit_dqt_jpeg.extend_from_slice(&[0u8; 128]);
        sixteen_bit_dqt_jpeg.extend_from_slice(&small_jpeg[2..]);
        let sixteen_bit_dqt_b64 =
            base64::engine::general_purpose::STANDARD.encode(&sixteen_bit_dqt_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            sixteen_bit_dqt_b64,
            "image/jpeg"
        )]));
        let mut valid_two_table_dqt_jpeg = Vec::new();
        valid_two_table_dqt_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdb, 0x00, 0x84, 0x00]);
        valid_two_table_dqt_jpeg.extend_from_slice(&[1u8; 64]);
        valid_two_table_dqt_jpeg.push(0x01);
        valid_two_table_dqt_jpeg.extend_from_slice(&[1u8; 64]);
        valid_two_table_dqt_jpeg.extend_from_slice(&small_jpeg[2..]);
        let valid_two_table_dqt_b64 =
            base64::engine::general_purpose::STANDARD.encode(&valid_two_table_dqt_jpeg);
        assert!(normalize_http_images(&mut [ImagePart::new(
            valid_two_table_dqt_b64,
            "image/jpeg"
        )]));
        let mut referenced_quant_jpeg = Vec::new();
        referenced_quant_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdb, 0x00, 0x43, 0x01]);
        referenced_quant_jpeg.extend_from_slice(&[1u8; 64]);
        let mut referenced_quant_sof = small_jpeg.to_vec();
        referenced_quant_sof[14] = 0x01;
        referenced_quant_jpeg.extend_from_slice(&referenced_quant_sof[2..]);
        let referenced_quant_b64 =
            base64::engine::general_purpose::STANDARD.encode(&referenced_quant_jpeg);
        assert!(normalize_http_images(&mut [ImagePart::new(
            referenced_quant_b64,
            "image/jpeg"
        )]));
        let mut unreferenced_quant_jpeg = Vec::new();
        unreferenced_quant_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdb, 0x00, 0x43, 0x01]);
        unreferenced_quant_jpeg.extend_from_slice(&[1u8; 64]);
        unreferenced_quant_jpeg.extend_from_slice(&small_jpeg[2..]);
        let unreferenced_quant_b64 =
            base64::engine::general_purpose::STANDARD.encode(&unreferenced_quant_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            unreferenced_quant_b64,
            "image/jpeg"
        )]));
        for invalid_dqt_index in [4u8, 0x0f] {
            let mut invalid_dqt_jpeg = Vec::new();
            invalid_dqt_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdb, 0x00, 0x03]);
            invalid_dqt_jpeg.extend_from_slice(&[invalid_dqt_index, 0x00]);
            invalid_dqt_jpeg.extend_from_slice(&small_jpeg[2..]);
            let invalid_dqt_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_dqt_jpeg);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_dqt_b64,
                "image/jpeg"
            )]));
        }
        for invalid_dqt_precision in [0x20u8, 0x31] {
            let mut invalid_dqt_jpeg = Vec::new();
            invalid_dqt_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdb, 0x00, 0x03]);
            invalid_dqt_jpeg.extend_from_slice(&[invalid_dqt_precision, 0x00]);
            invalid_dqt_jpeg.extend_from_slice(&small_jpeg[2..]);
            let invalid_dqt_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_dqt_jpeg);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_dqt_b64,
                "image/jpeg"
            )]));
        }
        for (invalid_slot_index, invalid_slot_len) in [(0x00u8, 3u16), (0x10u8, 67u16)] {
            let mut invalid_dqt_jpeg = Vec::new();
            invalid_dqt_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdb]);
            invalid_dqt_jpeg.extend_from_slice(&invalid_slot_len.to_be_bytes());
            invalid_dqt_jpeg.push(invalid_slot_index);
            let coefficient_bytes = usize::from(invalid_slot_len.saturating_sub(3));
            invalid_dqt_jpeg.extend_from_slice(&vec![0u8; coefficient_bytes]);
            invalid_dqt_jpeg.extend_from_slice(&small_jpeg[2..]);
            let invalid_dqt_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_dqt_jpeg);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_dqt_b64,
                "image/jpeg"
            )]));
        }
        let mut second_table_bad_precision = Vec::new();
        second_table_bad_precision.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdb, 0x00, 0x84, 0x00]);
        second_table_bad_precision.extend_from_slice(&[0u8; 64]);
        second_table_bad_precision.push(0x20);
        second_table_bad_precision.extend_from_slice(&[0u8; 64]);
        second_table_bad_precision.extend_from_slice(&small_jpeg[2..]);
        let second_table_bad_precision_b64 =
            base64::engine::general_purpose::STANDARD.encode(&second_table_bad_precision);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            second_table_bad_precision_b64,
            "image/jpeg"
        )]));
        let mut second_table_short_slots = Vec::new();
        second_table_short_slots.extend_from_slice(&[0xff, 0xd8, 0xff, 0xdb, 0x00, 0x46, 0x00]);
        second_table_short_slots.extend_from_slice(&[0u8; 64]);
        second_table_short_slots.push(0x00);
        second_table_short_slots.extend_from_slice(&[0u8; 2]);
        second_table_short_slots.extend_from_slice(&small_jpeg[2..]);
        let second_table_short_slots_b64 =
            base64::engine::general_purpose::STANDARD.encode(&second_table_short_slots);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            second_table_short_slots_b64,
            "image/jpeg"
        )]));
        let mut zero_code_dht = Vec::new();
        zero_code_dht.extend_from_slice(&[0xff, 0xd8, 0xff, 0xc4, 0x00, 0x13, 0x12]);
        zero_code_dht.extend_from_slice(&[0u8; 16]);
        zero_code_dht.extend_from_slice(&small_jpeg[2..]);
        let zero_code_dht_b64 = base64::engine::general_purpose::STANDARD.encode(&zero_code_dht);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            zero_code_dht_b64,
            "image/jpeg"
        )]));
        let mut baseline_th2_dht = small_jpeg.to_vec();
        baseline_th2_dht.extend_from_slice(&[0xff, 0xc4, 0x00, 0x14, 0x02]);
        let mut baseline_th2_counts = [0u8; 16];
        baseline_th2_counts[0] = 1;
        baseline_th2_dht.extend_from_slice(&baseline_th2_counts);
        baseline_th2_dht.push(0x00);
        let baseline_th2_b64 = base64::engine::general_purpose::STANDARD.encode(&baseline_th2_dht);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            baseline_th2_b64,
            "image/jpeg"
        )]));
        for invalid_dht_index in [4u8, 0x14, 0x22] {
            let mut invalid_dht_jpeg = Vec::new();
            invalid_dht_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xc4, 0x00, 0x13]);
            invalid_dht_jpeg.push(invalid_dht_index);
            invalid_dht_jpeg.extend_from_slice(&[0u8; 16]);
            invalid_dht_jpeg.extend_from_slice(&small_jpeg[2..]);
            let invalid_dht_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_dht_jpeg);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_dht_b64,
                "image/jpeg"
            )]));
        }
        let mut dc_high_symbol_dht = Vec::new();
        dc_high_symbol_dht.extend_from_slice(&[0xff, 0xd8, 0xff, 0xc4, 0x00, 0x14, 0x00]);
        let mut dc_high_counts = [0u8; 16];
        dc_high_counts[0] = 1;
        dc_high_symbol_dht.extend_from_slice(&dc_high_counts);
        dc_high_symbol_dht.push(0x10);
        dc_high_symbol_dht.extend_from_slice(&small_jpeg[2..]);
        let dc_high_symbol_b64 =
            base64::engine::general_purpose::STANDARD.encode(&dc_high_symbol_dht);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            dc_high_symbol_b64,
            "image/jpeg"
        )]));
        let mut invalid_prefix_dht = Vec::new();
        invalid_prefix_dht.extend_from_slice(&[0xff, 0xd8, 0xff, 0xc4, 0x00, 0x16, 0x11]);
        let mut invalid_prefix_counts = [0u8; 16];
        invalid_prefix_counts[0] = 2;
        invalid_prefix_counts[1] = 1;
        invalid_prefix_dht.extend_from_slice(&invalid_prefix_counts);
        invalid_prefix_dht.extend_from_slice(&[0x00, 0x01, 0x02]);
        invalid_prefix_dht.extend_from_slice(&small_jpeg[2..]);
        let invalid_prefix_b64 =
            base64::engine::general_purpose::STANDARD.encode(&invalid_prefix_dht);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            invalid_prefix_b64,
            "image/jpeg"
        )]));
        let mut valid_one_code_dht = Vec::new();
        valid_one_code_dht.extend_from_slice(&[0xff, 0xd8, 0xff, 0xc4, 0x00, 0x14, 0x11]);
        let mut one_code_counts = [0u8; 16];
        one_code_counts[0] = 1;
        valid_one_code_dht.extend_from_slice(&one_code_counts);
        valid_one_code_dht.push(0x00);
        valid_one_code_dht.extend_from_slice(&small_jpeg[2..]);
        let valid_one_code_b64 =
            base64::engine::general_purpose::STANDARD.encode(&valid_one_code_dht);
        assert!(normalize_http_images(&mut [ImagePart::new(
            valid_one_code_b64,
            "image/jpeg"
        )]));
        let mut missing_symbol_dht = Vec::new();
        missing_symbol_dht.extend_from_slice(&[0xff, 0xd8, 0xff, 0xc4, 0x00, 0x13, 0x12]);
        let mut missing_symbol_counts = [0u8; 16];
        missing_symbol_counts[0] = 1;
        missing_symbol_dht.extend_from_slice(&missing_symbol_counts);
        missing_symbol_dht.extend_from_slice(&small_jpeg[2..]);
        let missing_symbol_b64 =
            base64::engine::general_purpose::STANDARD.encode(&missing_symbol_dht);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            missing_symbol_b64,
            "image/jpeg"
        )]));
        let mut excessive_code_dht = Vec::new();
        excessive_code_dht.extend_from_slice(&[0xff, 0xd8, 0xff, 0xc4]);
        excessive_code_dht.extend_from_slice(&276u16.to_be_bytes());
        excessive_code_dht.push(0x12);
        let mut excessive_counts = [0u8; 16];
        excessive_counts[0] = 255;
        excessive_counts[1] = 2;
        excessive_code_dht.extend_from_slice(&excessive_counts);
        excessive_code_dht.extend_from_slice(&[0u8; 257]);
        excessive_code_dht.extend_from_slice(&small_jpeg[2..]);
        let excessive_code_b64 =
            base64::engine::general_purpose::STANDARD.encode(&excessive_code_dht);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            excessive_code_b64,
            "image/jpeg"
        )]));
        let mut valid_two_table_dht = Vec::new();
        valid_two_table_dht.extend_from_slice(&[0xff, 0xd8, 0xff, 0xc4, 0x00, 0x26, 0x00]);
        let mut two_table_counts = [0u8; 16];
        two_table_counts[0] = 1;
        valid_two_table_dht.extend_from_slice(&two_table_counts);
        valid_two_table_dht.push(0x00);
        valid_two_table_dht.push(0x11);
        valid_two_table_dht.extend_from_slice(&two_table_counts);
        valid_two_table_dht.push(0x00);
        valid_two_table_dht.extend_from_slice(&small_jpeg[2..]);
        let valid_two_table_dht_b64 =
            base64::engine::general_purpose::STANDARD.encode(&valid_two_table_dht);
        assert!(normalize_http_images(&mut [ImagePart::new(
            valid_two_table_dht_b64,
            "image/jpeg"
        )]));
        let mut empty_dht = Vec::new();
        empty_dht.extend_from_slice(&[0xff, 0xd8, 0xff, 0xc4, 0x00, 0x02]);
        empty_dht.extend_from_slice(&small_jpeg[2..]);
        let empty_dht_b64 = base64::engine::general_purpose::STANDARD.encode(&empty_dht);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            empty_dht_b64,
            "image/jpeg"
        )]));
        let mut second_table_bad_index = Vec::new();
        second_table_bad_index.extend_from_slice(&[0xff, 0xd8, 0xff, 0xc4, 0x00, 0x24, 0x00]);
        second_table_bad_index.extend_from_slice(&[0u8; 16]);
        second_table_bad_index.push(0x14);
        second_table_bad_index.extend_from_slice(&[0u8; 16]);
        second_table_bad_index.extend_from_slice(&small_jpeg[2..]);
        let second_table_bad_index_b64 =
            base64::engine::general_purpose::STANDARD.encode(&second_table_bad_index);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            second_table_bad_index_b64,
            "image/jpeg"
        )]));
        let mut second_table_missing_symbol = Vec::new();
        second_table_missing_symbol.extend_from_slice(&[0xff, 0xd8, 0xff, 0xc4, 0x00, 0x25, 0x12]);
        let mut first_counts = [0u8; 16];
        first_counts[0] = 1;
        second_table_missing_symbol.extend_from_slice(&first_counts);
        second_table_missing_symbol.push(0x00);
        second_table_missing_symbol.push(0x00);
        let mut second_counts = [0u8; 16];
        second_counts[0] = 1;
        second_table_missing_symbol.extend_from_slice(&second_counts);
        second_table_missing_symbol.extend_from_slice(&small_jpeg[2..]);
        let second_table_missing_symbol_b64 =
            base64::engine::general_purpose::STANDARD.encode(&second_table_missing_symbol);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            second_table_missing_symbol_b64,
            "image/jpeg"
        )]));
        let mut valid_sos_jpeg = small_jpeg.to_vec();
        valid_sos_jpeg
            .extend_from_slice(&[0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x00, 0x00, 0x3f, 0x00]);
        let valid_sos_b64 = base64::engine::general_purpose::STANDARD.encode(&valid_sos_jpeg);
        assert!(normalize_http_images(&mut [ImagePart::new(
            valid_sos_b64,
            "image/jpeg"
        )]));
        let mut high_mcu_sos_jpeg = Vec::new();
        high_mcu_sos_jpeg.extend_from_slice(&[
            0xff, 0xd8, 0xff, 0xc0, 0x00, 0x11, 0x08, 0x00, 0x01, 0x00, 0x01, 0x03, 0x01, 0x44,
            0x00, 0x02, 0x11, 0x00, 0x03, 0x11, 0x00,
        ]);
        high_mcu_sos_jpeg
            .extend_from_slice(&[0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x00, 0x00, 0x3f, 0x00]);
        let high_mcu_sos_b64 = base64::engine::general_purpose::STANDARD.encode(&high_mcu_sos_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            high_mcu_sos_b64,
            "image/jpeg"
        )]));
        for invalid_sos_selector in [0x40u8, 0x04] {
            let mut invalid_sos_jpeg = small_jpeg.to_vec();
            invalid_sos_jpeg.extend_from_slice(&[
                0xff,
                0xda,
                0x00,
                0x08,
                0x01,
                0x01,
                invalid_sos_selector,
                0x00,
                0x3f,
                0x00,
            ]);
            let invalid_sos_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_sos_jpeg);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_sos_b64,
                "image/jpeg"
            )]));
        }
        for invalid_baseline_table in [0x20u8, 0x02] {
            let mut invalid_baseline_sos = small_jpeg.to_vec();
            invalid_baseline_sos.extend_from_slice(&[
                0xff,
                0xda,
                0x00,
                0x08,
                0x01,
                0x01,
                invalid_baseline_table,
                0x00,
                0x3f,
                0x00,
            ]);
            let invalid_baseline_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_baseline_sos);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_baseline_b64,
                "image/jpeg"
            )]));
        }
        let mut extended_sequential_sos = small_jpeg.to_vec();
        extended_sequential_sos[3] = 0xc1;
        extended_sequential_sos
            .extend_from_slice(&[0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x22, 0x00, 0x3f, 0x00]);
        let extended_sequential_b64 =
            base64::engine::general_purpose::STANDARD.encode(&extended_sequential_sos);
        assert!(normalize_http_images(&mut [ImagePart::new(
            extended_sequential_b64,
            "image/jpeg"
        )]));
        let mut invalid_sos_component = small_jpeg.to_vec();
        invalid_sos_component
            .extend_from_slice(&[0xff, 0xda, 0x00, 0x08, 0x01, 0x02, 0x00, 0x00, 0x3f, 0x00]);
        let invalid_sos_component_b64 =
            base64::engine::general_purpose::STANDARD.encode(&invalid_sos_component);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            invalid_sos_component_b64,
            "image/jpeg"
        )]));
        let sequential_sos = [0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x00, 0x00, 0x3f, 0x00];
        let mut duplicate_sequential_sos = small_jpeg.to_vec();
        duplicate_sequential_sos.extend_from_slice(&sequential_sos);
        duplicate_sequential_sos.extend_from_slice(&sequential_sos);
        let duplicate_sequential_b64 =
            base64::engine::general_purpose::STANDARD.encode(&duplicate_sequential_sos);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            duplicate_sequential_b64,
            "image/jpeg"
        )]));
        let mut progressive_repeat_sos = small_jpeg.to_vec();
        progressive_repeat_sos[3] = 0xc2;
        progressive_repeat_sos
            .extend_from_slice(&[0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00]);
        progressive_repeat_sos
            .extend_from_slice(&[0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x00, 0x01, 0x3f, 0x00]);
        let progressive_repeat_b64 =
            base64::engine::general_purpose::STANDARD.encode(&progressive_repeat_sos);
        assert!(normalize_http_images(&mut [ImagePart::new(
            progressive_repeat_b64,
            "image/jpeg"
        )]));
        let repeated_dc_sos = [0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00];
        let mut hundred_scans = small_jpeg.to_vec();
        hundred_scans[3] = 0xc2;
        for _ in 0..MAX_JPEG_SCANS {
            hundred_scans.extend_from_slice(&repeated_dc_sos);
        }
        let hundred_scans_b64 = base64::engine::general_purpose::STANDARD.encode(&hundred_scans);
        assert!(normalize_http_images(&mut [ImagePart::new(
            hundred_scans_b64,
            "image/jpeg"
        )]));
        let mut too_many_scans = hundred_scans.clone();
        too_many_scans.extend_from_slice(&repeated_dc_sos);
        let too_many_scans_b64 = base64::engine::general_purpose::STANDARD.encode(&too_many_scans);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            too_many_scans_b64,
            "image/jpeg"
        )]));
        for (ss, se) in [(0x40u8, 0x3fu8), (0x00, 0x40), (0x01, 0x00), (0x01, 0x3f)] {
            let mut invalid_sos_range_jpeg = small_jpeg.to_vec();
            invalid_sos_range_jpeg
                .extend_from_slice(&[0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x00, ss, se, 0x00]);
            let invalid_sos_range_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_sos_range_jpeg);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_sos_range_b64,
                "image/jpeg"
            )]));
        }
        for invalid_approximation in [0x10u8, 0x01, 0x11] {
            let mut invalid_sos_approximation = small_jpeg.to_vec();
            invalid_sos_approximation.extend_from_slice(&[
                0xff,
                0xda,
                0x00,
                0x08,
                0x01,
                0x01,
                0x00,
                0x00,
                0x3f,
                invalid_approximation,
            ]);
            let invalid_sos_approximation_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_sos_approximation);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_sos_approximation_b64,
                "image/jpeg"
            )]));
        }
        for valid_progressive_approximation in [0x00u8, 0x10, 0x21] {
            let mut valid_progressive_sos = small_jpeg.to_vec();
            valid_progressive_sos[3] = 0xc2;
            valid_progressive_sos.extend_from_slice(&[
                0xff,
                0xda,
                0x00,
                0x08,
                0x01,
                0x01,
                0x00,
                0x00,
                0x00,
                valid_progressive_approximation,
            ]);
            let valid_progressive_sos_b64 =
                base64::engine::general_purpose::STANDARD.encode(&valid_progressive_sos);
            assert!(normalize_http_images(&mut [ImagePart::new(
                valid_progressive_sos_b64,
                "image/jpeg"
            )]));
        }
        for invalid_progressive_approximation in [0x11u8, 0x20, 0x0e, 0xee] {
            let mut invalid_progressive_sos = small_jpeg.to_vec();
            invalid_progressive_sos[3] = 0xc2;
            invalid_progressive_sos.extend_from_slice(&[
                0xff,
                0xda,
                0x00,
                0x08,
                0x01,
                0x01,
                0x00,
                0x00,
                0x00,
                invalid_progressive_approximation,
            ]);
            let invalid_progressive_sos_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_progressive_sos);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_progressive_sos_b64,
                "image/jpeg"
            )]));
        }
        let mut three_component_progressive_sof = small_jpeg.to_vec();
        three_component_progressive_sof.truncate(2);
        three_component_progressive_sof.extend_from_slice(&[
            0xff, 0xc2, 0x00, 0x11, 0x08, 0x00, 0x01, 0x00, 0x01, 0x03, 0x01, 0x11, 0x00, 0x02,
            0x11, 0x00, 0x03, 0x11, 0x00,
        ]);
        let mut interleaved_dc_sos = three_component_progressive_sof.clone();
        interleaved_dc_sos.extend_from_slice(&[
            0xff, 0xda, 0x00, 0x0a, 0x02, 0x01, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00,
        ]);
        let interleaved_dc_b64 =
            base64::engine::general_purpose::STANDARD.encode(&interleaved_dc_sos);
        assert!(normalize_http_images(&mut [ImagePart::new(
            interleaved_dc_b64,
            "image/jpeg"
        )]));
        let mut over_mcu_sos = three_component_progressive_sof.clone();
        over_mcu_sos[16] = 0x44;
        over_mcu_sos.extend_from_slice(&[
            0xff, 0xda, 0x00, 0x0a, 0x02, 0x01, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00,
        ]);
        let over_mcu_b64 = base64::engine::general_purpose::STANDARD.encode(&over_mcu_sos);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            over_mcu_b64,
            "image/jpeg"
        )]));
        let mut single_component_ac_sos = small_jpeg.to_vec();
        single_component_ac_sos[3] = 0xc2;
        single_component_ac_sos
            .extend_from_slice(&[0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x00, 0x01, 0x3f, 0x00]);
        let single_component_ac_b64 =
            base64::engine::general_purpose::STANDARD.encode(&single_component_ac_sos);
        assert!(normalize_http_images(&mut [ImagePart::new(
            single_component_ac_b64,
            "image/jpeg"
        )]));
        let mut dc_scan_nonzero_end = small_jpeg.to_vec();
        dc_scan_nonzero_end[3] = 0xc2;
        dc_scan_nonzero_end
            .extend_from_slice(&[0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x00, 0x00, 0x01, 0x00]);
        let dc_scan_nonzero_end_b64 =
            base64::engine::general_purpose::STANDARD.encode(&dc_scan_nonzero_end);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            dc_scan_nonzero_end_b64,
            "image/jpeg"
        )]));
        let mut interleaved_ac_sos = three_component_progressive_sof.clone();
        interleaved_ac_sos.extend_from_slice(&[
            0xff, 0xda, 0x00, 0x0a, 0x02, 0x01, 0x00, 0x02, 0x00, 0x01, 0x3f, 0x00,
        ]);
        let interleaved_ac_b64 =
            base64::engine::general_purpose::STANDARD.encode(&interleaved_ac_sos);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            interleaved_ac_b64,
            "image/jpeg"
        )]));
        let mut repeated_component_sos = three_component_progressive_sof.clone();
        repeated_component_sos.extend_from_slice(&[
            0xff, 0xda, 0x00, 0x0a, 0x02, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
        ]);
        let repeated_component_b64 =
            base64::engine::general_purpose::STANDARD.encode(&repeated_component_sos);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            repeated_component_b64,
            "image/jpeg"
        )]));
        let mut sos_before_sof = Vec::new();
        sos_before_sof
            .extend_from_slice(&[0xff, 0xda, 0x00, 0x08, 0x01, 0x01, 0x00, 0x00, 0x3f, 0x00]);
        sos_before_sof.extend_from_slice(&small_jpeg[2..]);
        let sos_before_sof_b64 = base64::engine::general_purpose::STANDARD.encode(&sos_before_sof);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            sos_before_sof_b64,
            "image/jpeg"
        )]));
        let mut too_many_sos_components = small_jpeg.to_vec();
        too_many_sos_components.extend_from_slice(&[0xff, 0xda, 0x00, 0x10, 0x05]);
        too_many_sos_components.extend_from_slice(&[0u8; 13]);
        let too_many_sos_b64 =
            base64::engine::general_purpose::STANDARD.encode(&too_many_sos_components);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            too_many_sos_b64,
            "image/jpeg"
        )]));
        let mut mismatched_sos_length = small_jpeg.to_vec();
        mismatched_sos_length
            .extend_from_slice(&[0xff, 0xda, 0x00, 0x09, 0x01, 0x01, 0x00, 0x00, 0x3f, 0x00]);
        let mismatched_sos_b64 =
            base64::engine::general_purpose::STANDARD.encode(&mismatched_sos_length);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            mismatched_sos_b64,
            "image/jpeg"
        )]));
        let mut empty_sos_in_baseline = small_jpeg.to_vec();
        empty_sos_in_baseline.extend_from_slice(&[0xff, 0xda, 0x00, 0x06, 0x00, 0x00, 0x3f, 0x00]);
        let empty_sos_b64 =
            base64::engine::general_purpose::STANDARD.encode(&empty_sos_in_baseline);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            empty_sos_b64,
            "image/jpeg"
        )]));
        let mut empty_sos_in_progressive = three_component_progressive_sof.clone();
        empty_sos_in_progressive
            .extend_from_slice(&[0xff, 0xda, 0x00, 0x06, 0x00, 0x00, 0x00, 0x00]);
        let empty_progressive_sos_b64 =
            base64::engine::general_purpose::STANDARD.encode(&empty_sos_in_progressive);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            empty_progressive_sos_b64,
            "image/jpeg"
        )]));
        for zero_dimensions in [[0u16, 1u16], [1u16, 0u16]] {
            let mut zero_dimension_jpeg = [
                0xff, 0xd8, 0xff, 0xc0, 0x00, 0x0b, 0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x11,
                0x00,
            ];
            zero_dimension_jpeg[7..9].copy_from_slice(&zero_dimensions[1].to_be_bytes());
            zero_dimension_jpeg[9..11].copy_from_slice(&zero_dimensions[0].to_be_bytes());
            let zero_dimension_b64 =
                base64::engine::general_purpose::STANDARD.encode(zero_dimension_jpeg);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                zero_dimension_b64,
                "image/jpeg"
            )]));
        }
        let zero_components_jpeg = [
            0xff, 0xd8, 0xff, 0xc0, 0x00, 0x08, 0x01, 0x00, 0x01, 0x00, 0x01, 0x00,
        ];
        let zero_components_b64 =
            base64::engine::general_purpose::STANDARD.encode(zero_components_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            zero_components_b64,
            "image/jpeg"
        )]));
        for too_many_component_count in [2u8, 5, 11] {
            let mut too_many_components_jpeg = Vec::new();
            too_many_components_jpeg.extend_from_slice(&[0xff, 0xd8, 0xff, 0xc0]);
            too_many_components_jpeg.extend_from_slice(
                &u16::try_from(8 + 3 * too_many_component_count as usize)
                    .unwrap()
                    .to_be_bytes(),
            );
            too_many_components_jpeg.extend_from_slice(&[
                0x08,
                0x00,
                0x01,
                0x00,
                0x01,
                too_many_component_count,
            ]);
            for component_id in 1..=too_many_component_count {
                too_many_components_jpeg.extend_from_slice(&[component_id, 0x11, 0x00]);
            }
            let too_many_components_b64 =
                base64::engine::general_purpose::STANDARD.encode(&too_many_components_jpeg);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                too_many_components_b64,
                "image/jpeg"
            )]));
        }
        let mismatched_segment_len_jpeg = [
            0xff, 0xd8, 0xff, 0xc0, 0x00, 0x08, 0x01, 0x00, 0x01, 0x00, 0x01, 0x01, 0x01, 0x11,
            0x00,
        ];
        let mismatched_segment_len_b64 =
            base64::engine::general_purpose::STANDARD.encode(mismatched_segment_len_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            mismatched_segment_len_b64,
            "image/jpeg"
        )]));
        let truncated_segment_tail_jpeg = [
            0xff, 0xd8, 0xff, 0xc0, 0x00, 0x0b, 0x01, 0x00, 0x01, 0x00, 0x01, 0x01, 0x01, 0x11,
        ];
        let truncated_segment_tail_b64 =
            base64::engine::general_purpose::STANDARD.encode(truncated_segment_tail_jpeg);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            truncated_segment_tail_b64,
            "image/jpeg"
        )]));
        for invalid_precision in [7u8, 13] {
            let mut invalid_precision_jpeg = small_jpeg.to_vec();
            invalid_precision_jpeg[6] = invalid_precision;
            let invalid_precision_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_precision_jpeg);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_precision_b64,
                "image/jpeg"
            )]));
        }
        for invalid_sampling in [0x01u8, 0x10, 0x31, 0x13, 0x51] {
            let mut invalid_sampling_jpeg = small_jpeg.to_vec();
            invalid_sampling_jpeg[13] = invalid_sampling;
            let invalid_sampling_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_sampling_jpeg);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_sampling_b64,
                "image/jpeg"
            )]));
        }
        for invalid_quant in [4u8, 17] {
            let mut invalid_quant_jpeg = small_jpeg.to_vec();
            invalid_quant_jpeg[14] = invalid_quant;
            let invalid_quant_b64 =
                base64::engine::general_purpose::STANDARD.encode(&invalid_quant_jpeg);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_quant_b64,
                "image/jpeg"
            )]));
        }
        let mut large_jpeg_after_app = Vec::new();
        large_jpeg_after_app.extend_from_slice(&[0xff, 0xd8, 0xff, 0xe0, 0x00, 0x08]);
        large_jpeg_after_app.extend_from_slice(&[0; 6]);
        large_jpeg_after_app.extend_from_slice(&[
            0xff, 0xc0, 0x00, 0x0b, 0x08, 0x1f, 0x41, 0x1f, 0x41, 0x01, 0x01, 0x11, 0x00,
        ]);
        let large_jpeg_after_app_b64 =
            base64::engine::general_purpose::STANDARD.encode(large_jpeg_after_app);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            large_jpeg_after_app_b64,
            "image/jpeg"
        )]));
        let mut small_jpeg_after_app = Vec::new();
        small_jpeg_after_app.extend_from_slice(&[0xff, 0xd8, 0xff, 0xe0, 0x00, 0x08]);
        small_jpeg_after_app.extend_from_slice(&[0; 6]);
        small_jpeg_after_app.extend_from_slice(&[
            0xff, 0xc0, 0x00, 0x0b, 0x08, 0x00, 0x01, 0x00, 0x01, 0x01, 0x11, 0x11, 0x00,
        ]);
        let small_jpeg_after_app_b64 =
            base64::engine::general_purpose::STANDARD.encode(small_jpeg_after_app);
        assert!(normalize_http_images(&mut [ImagePart::new(
            small_jpeg_after_app_b64,
            "image/jpeg"
        )]));
        let mut rst_then_app_jpeg = small_jpeg.to_vec();
        rst_then_app_jpeg
            .extend_from_slice(&[0xff, 0xd0, 0xff, 0xe0, 0x00, 0x08, 0, 0, 0, 0, 0, 0]);
        assert_eq!(jpeg_sof_header(&rst_then_app_jpeg), Some(Some((1, 1))));
        let mut eoi_then_garbage = small_jpeg.to_vec();
        eoi_then_garbage.extend_from_slice(&[0xff, 0xd9, 0, 0]);
        assert_eq!(jpeg_sof_header(&eoi_then_garbage), Some(Some((1, 1))));
        let mut filler_before_sof = vec![0xff, 0xd8, 0xff, 0x00];
        filler_before_sof.extend_from_slice(&small_jpeg[2..]);
        assert_eq!(jpeg_sof_header(&filler_before_sof), Some(Some((1, 1))));
        let filler_before_sof_b64 =
            base64::engine::general_purpose::STANDARD.encode(&filler_before_sof);
        assert!(normalize_http_images(&mut [ImagePart::new(
            filler_before_sof_b64,
            "image/jpeg"
        )]));
        let rst_then_app_b64 = base64::engine::general_purpose::STANDARD.encode(&rst_then_app_jpeg);
        assert!(normalize_http_images(&mut [ImagePart::new(
            rst_then_app_b64,
            "image/jpeg"
        )]));
        let mut apng = Vec::new();
        apng.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        apng.extend_from_slice(&13u32.to_be_bytes());
        apng.extend_from_slice(b"IHDR");
        apng.extend_from_slice(&[0; 13]);
        apng.extend_from_slice(&[0; 4]);
        apng.extend_from_slice(&8u32.to_be_bytes());
        apng.extend_from_slice(b"acTL");
        apng.extend_from_slice(&[0; 8]);
        apng.extend_from_slice(&[0; 4]);
        let apng_b64 = base64::engine::general_purpose::STANDARD.encode(&apng);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            apng_b64,
            "image/png"
        )]));
        let mut parameterized_png = [ImagePart::new(
            "iVBORw0KGgoAAAANSUhEUg==",
            "IMAGE/PNG; charset=binary",
        )];
        assert!(normalize_http_images(&mut parameterized_png));
        assert_eq!(parameterized_png[0].mime_type, "image/png");
        assert!(!normalize_http_images(&mut [ImagePart::new(
            "QUJD",
            "image/png"
        )]));
        assert!(!normalize_http_images(&mut [ImagePart::new(
            "iVBORw0KGgo=",
            "image/jpeg"
        )]));
    }

    #[test]
    fn http_image_validation_bmp_and_mime_aliases() {
        use base64::Engine as _;

        const BMP_HEADER: [u8; 54] = [
            b'B', b'M', 0, 0, 0, 0, 0, 0, 0, 0, 54, 0, 0, 0, 40, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            1, 0, 24, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        ];
        assert!(!normalize_http_images(&mut [ImagePart::new(
            "Qk0=",
            "image/bmp"
        )]));
        let mut large_bmp = BMP_HEADER;
        large_bmp[18..22].copy_from_slice(&8_001u32.to_le_bytes());
        large_bmp[22..26].copy_from_slice(&8_001u32.to_le_bytes());
        let large_bmp_b64 = base64::engine::general_purpose::STANDARD.encode(large_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            large_bmp_b64,
            "image/bmp"
        )]));
        let mut small_bmp = BMP_HEADER;
        small_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        small_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        let small_bmp_b64 = base64::engine::general_purpose::STANDARD.encode(small_bmp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            small_bmp_b64,
            "image/bmp"
        )]));
        let mut bpp2_bmp = vec![0u8; 74];
        bpp2_bmp[0..2].copy_from_slice(b"BM");
        bpp2_bmp[2..6].copy_from_slice(&74u32.to_le_bytes());
        bpp2_bmp[10..14].copy_from_slice(&70u32.to_le_bytes());
        bpp2_bmp[14..18].copy_from_slice(&40u32.to_le_bytes());
        bpp2_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        bpp2_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        bpp2_bmp[26..28].copy_from_slice(&1u16.to_le_bytes());
        bpp2_bmp[28..30].copy_from_slice(&2u16.to_le_bytes());
        bpp2_bmp[30..34].copy_from_slice(&0u32.to_le_bytes());
        let bpp2_b64 = base64::engine::general_purpose::STANDARD.encode(&bpp2_bmp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            bpp2_b64,
            "image/bmp"
        )]));
        let mut reserved_bmp = BMP_HEADER;
        reserved_bmp[6] = 0x01;
        reserved_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        reserved_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        let reserved_b64 = base64::engine::general_purpose::STANDARD.encode(reserved_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            reserved_b64,
            "image/bmp"
        )]));
        let mut negative_width_bmp = BMP_HEADER;
        negative_width_bmp[18..22].copy_from_slice(&(-1i32).to_le_bytes());
        negative_width_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        let negative_width_b64 =
            base64::engine::general_purpose::STANDARD.encode(negative_width_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            negative_width_b64,
            "image/bmp"
        )]));
        for zero_dimensions in [[0u32, 1u32], [1u32, 0u32]] {
            let mut zero_dimension_bmp = BMP_HEADER;
            zero_dimension_bmp[18..22].copy_from_slice(&zero_dimensions[0].to_le_bytes());
            zero_dimension_bmp[22..26].copy_from_slice(&zero_dimensions[1].to_le_bytes());
            let zero_dimension_b64 =
                base64::engine::general_purpose::STANDARD.encode(zero_dimension_bmp);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                zero_dimension_b64,
                "image/bmp"
            )]));
        }
        let mut oversized_dib_bmp = BMP_HEADER;
        oversized_dib_bmp[14..18].copy_from_slice(&u32::MAX.to_le_bytes());
        let oversized_dib_b64 = base64::engine::general_purpose::STANDARD.encode(oversized_dib_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            oversized_dib_b64,
            "image/bmp"
        )]));
        let mut top_down_bmp = BMP_HEADER;
        top_down_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        top_down_bmp[22..26].copy_from_slice(&(-1i32).to_le_bytes());
        let top_down_b64 = base64::engine::general_purpose::STANDARD.encode(top_down_bmp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            top_down_b64,
            "image/bmp"
        )]));
        let mut top_down_rle_bmp = BMP_HEADER;
        top_down_rle_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        top_down_rle_bmp[22..26].copy_from_slice(&(-1i32).to_le_bytes());
        top_down_rle_bmp[28..30].copy_from_slice(&8u16.to_le_bytes());
        top_down_rle_bmp[30..34].copy_from_slice(&1u32.to_le_bytes());
        let top_down_rle_b64 = base64::engine::general_purpose::STANDARD.encode(top_down_rle_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            top_down_rle_b64,
            "image/bmp"
        )]));
        let mut top_down_bitfields_bmp = BMP_HEADER.to_vec();
        top_down_bitfields_bmp.resize(66, 0);
        top_down_bitfields_bmp[10..14].copy_from_slice(&66u32.to_le_bytes());
        top_down_bitfields_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        top_down_bitfields_bmp[22..26].copy_from_slice(&(-1i32).to_le_bytes());
        top_down_bitfields_bmp[28..30].copy_from_slice(&32u16.to_le_bytes());
        top_down_bitfields_bmp[30..34].copy_from_slice(&3u32.to_le_bytes());
        top_down_bitfields_bmp[54..58].copy_from_slice(&0xff0000u32.to_le_bytes());
        top_down_bitfields_bmp[58..62].copy_from_slice(&0x00ff00u32.to_le_bytes());
        top_down_bitfields_bmp[62..66].copy_from_slice(&0x0000ffu32.to_le_bytes());
        let top_down_bitfields_b64 =
            base64::engine::general_purpose::STANDARD.encode(top_down_bitfields_bmp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            top_down_bitfields_b64,
            "image/bmp"
        )]));
        let mut bitfields_short_mask_bmp = BMP_HEADER;
        bitfields_short_mask_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        bitfields_short_mask_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        bitfields_short_mask_bmp[28..30].copy_from_slice(&16u16.to_le_bytes());
        bitfields_short_mask_bmp[30..34].copy_from_slice(&3u32.to_le_bytes());
        let bitfields_short_mask_b64 =
            base64::engine::general_purpose::STANDARD.encode(bitfields_short_mask_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bitfields_short_mask_b64,
            "image/bmp"
        )]));
        let mut bitfields_truncated_prefix_bmp = BMP_HEADER;
        bitfields_truncated_prefix_bmp[10..14].copy_from_slice(&66u32.to_le_bytes());
        bitfields_truncated_prefix_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        bitfields_truncated_prefix_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        bitfields_truncated_prefix_bmp[28..30].copy_from_slice(&16u16.to_le_bytes());
        bitfields_truncated_prefix_bmp[30..34].copy_from_slice(&3u32.to_le_bytes());
        let bitfields_truncated_prefix_b64 =
            base64::engine::general_purpose::STANDARD.encode(bitfields_truncated_prefix_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            bitfields_truncated_prefix_b64,
            "image/bmp"
        )]));
        let mut truncated_header_bmp = BMP_HEADER.to_vec();
        truncated_header_bmp.resize(40, 0);
        truncated_header_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        truncated_header_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        truncated_header_bmp[28..30].copy_from_slice(&24u16.to_le_bytes());
        truncated_header_bmp[30..34].copy_from_slice(&0u32.to_le_bytes());
        let truncated_header_b64 =
            base64::engine::general_purpose::STANDARD.encode(&truncated_header_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            truncated_header_b64,
            "image/bmp"
        )]));
        let mut overlapping_mask_bmp = BMP_HEADER.to_vec();
        overlapping_mask_bmp.resize(66, 0);
        overlapping_mask_bmp[10..14].copy_from_slice(&66u32.to_le_bytes());
        overlapping_mask_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        overlapping_mask_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        overlapping_mask_bmp[28..30].copy_from_slice(&16u16.to_le_bytes());
        overlapping_mask_bmp[30..34].copy_from_slice(&3u32.to_le_bytes());
        overlapping_mask_bmp[54..58].copy_from_slice(&0xffffu32.to_le_bytes());
        overlapping_mask_bmp[58..62].copy_from_slice(&0xffffu32.to_le_bytes());
        let overlapping_mask_b64 =
            base64::engine::general_purpose::STANDARD.encode(&overlapping_mask_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            overlapping_mask_b64,
            "image/bmp"
        )]));
        let mut noncontiguous_mask_bmp = BMP_HEADER.to_vec();
        noncontiguous_mask_bmp.resize(66, 0);
        noncontiguous_mask_bmp[10..14].copy_from_slice(&66u32.to_le_bytes());
        noncontiguous_mask_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        noncontiguous_mask_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        noncontiguous_mask_bmp[28..30].copy_from_slice(&16u16.to_le_bytes());
        noncontiguous_mask_bmp[30..34].copy_from_slice(&3u32.to_le_bytes());
        noncontiguous_mask_bmp[54..58].copy_from_slice(&0x0005u32.to_le_bytes());
        noncontiguous_mask_bmp[58..62].copy_from_slice(&0x0010u32.to_le_bytes());
        noncontiguous_mask_bmp[62..66].copy_from_slice(&0x0020u32.to_le_bytes());
        let noncontiguous_mask_b64 =
            base64::engine::general_purpose::STANDARD.encode(&noncontiguous_mask_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            noncontiguous_mask_b64,
            "image/bmp"
        )]));
        let mut contiguous_mask_bmp = BMP_HEADER.to_vec();
        contiguous_mask_bmp.resize(66, 0);
        contiguous_mask_bmp[10..14].copy_from_slice(&66u32.to_le_bytes());
        contiguous_mask_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        contiguous_mask_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        contiguous_mask_bmp[28..30].copy_from_slice(&16u16.to_le_bytes());
        contiguous_mask_bmp[30..34].copy_from_slice(&3u32.to_le_bytes());
        contiguous_mask_bmp[54..58].copy_from_slice(&0x7c00u32.to_le_bytes());
        contiguous_mask_bmp[58..62].copy_from_slice(&0x03e0u32.to_le_bytes());
        contiguous_mask_bmp[62..66].copy_from_slice(&0x001fu32.to_le_bytes());
        let contiguous_mask_b64 =
            base64::engine::general_purpose::STANDARD.encode(&contiguous_mask_bmp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            contiguous_mask_b64,
            "image/bmp"
        )]));
        let mut high_bit_mask_bmp = contiguous_mask_bmp.clone();
        high_bit_mask_bmp[54..58].copy_from_slice(&0x00010000u32.to_le_bytes());
        let high_bit_mask_b64 =
            base64::engine::general_purpose::STANDARD.encode(&high_bit_mask_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            high_bit_mask_b64,
            "image/bmp"
        )]));
        let mut v4_bitfields_bmp = vec![0u8; 122];
        v4_bitfields_bmp[0..2].copy_from_slice(b"BM");
        v4_bitfields_bmp[2..6].copy_from_slice(&126u32.to_le_bytes());
        v4_bitfields_bmp[10..14].copy_from_slice(&122u32.to_le_bytes());
        v4_bitfields_bmp[14..18].copy_from_slice(&108u32.to_le_bytes());
        v4_bitfields_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        v4_bitfields_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        v4_bitfields_bmp[26..28].copy_from_slice(&1u16.to_le_bytes());
        v4_bitfields_bmp[28..30].copy_from_slice(&32u16.to_le_bytes());
        v4_bitfields_bmp[30..34].copy_from_slice(&3u32.to_le_bytes());
        v4_bitfields_bmp[58..62].copy_from_slice(&0xff0000u32.to_le_bytes());
        v4_bitfields_bmp[62..66].copy_from_slice(&0x00ff00u32.to_le_bytes());
        v4_bitfields_bmp[66..70].copy_from_slice(&0x0000ffu32.to_le_bytes());
        v4_bitfields_bmp[70..74].copy_from_slice(&0xff000000u32.to_le_bytes());
        let v4_bitfields_b64 = base64::engine::general_purpose::STANDARD.encode(&v4_bitfields_bmp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            v4_bitfields_b64,
            "image/bmp"
        )]));
        let mut v4_overlap_mask_bmp = v4_bitfields_bmp.clone();
        v4_overlap_mask_bmp[66..70].copy_from_slice(&0xff0000u32.to_le_bytes());
        let v4_overlap_mask_b64 =
            base64::engine::general_purpose::STANDARD.encode(&v4_overlap_mask_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            v4_overlap_mask_b64,
            "image/bmp"
        )]));
        let mut v4_alpha_overlap_bmp = v4_bitfields_bmp.clone();
        v4_alpha_overlap_bmp[70..74].copy_from_slice(&0x0000ff00u32.to_le_bytes());
        let v4_alpha_overlap_b64 =
            base64::engine::general_purpose::STANDARD.encode(&v4_alpha_overlap_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            v4_alpha_overlap_b64,
            "image/bmp"
        )]));
        let mut v4_16_mask_bmp = v4_bitfields_bmp.clone();
        v4_16_mask_bmp[28..30].copy_from_slice(&16u16.to_le_bytes());
        v4_16_mask_bmp[58..62].copy_from_slice(&0x7c00u32.to_le_bytes());
        v4_16_mask_bmp[62..66].copy_from_slice(&0x03e0u32.to_le_bytes());
        v4_16_mask_bmp[66..70].copy_from_slice(&0x001fu32.to_le_bytes());
        v4_16_mask_bmp[70..74].copy_from_slice(&0u32.to_le_bytes());
        let v4_16_mask_b64 = base64::engine::general_purpose::STANDARD.encode(&v4_16_mask_bmp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            v4_16_mask_b64,
            "image/bmp"
        )]));
        let mut v4_high_alpha_mask_bmp = v4_16_mask_bmp.clone();
        v4_high_alpha_mask_bmp[70..74].copy_from_slice(&0x00010000u32.to_le_bytes());
        let v4_high_alpha_mask_b64 =
            base64::engine::general_purpose::STANDARD.encode(&v4_high_alpha_mask_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            v4_high_alpha_mask_b64,
            "image/bmp"
        )]));
        let mut v4_noncontiguous_alpha_bmp = v4_bitfields_bmp.clone();
        v4_noncontiguous_alpha_bmp[70..74].copy_from_slice(&0x05000000u32.to_le_bytes());
        let v4_noncontiguous_alpha_b64 =
            base64::engine::general_purpose::STANDARD.encode(&v4_noncontiguous_alpha_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            v4_noncontiguous_alpha_b64,
            "image/bmp"
        )]));
        let mut invalid_compression_bmp = BMP_HEADER;
        invalid_compression_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        invalid_compression_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        invalid_compression_bmp[30..34].copy_from_slice(&100u32.to_le_bytes());
        let invalid_compression_b64 =
            base64::engine::general_purpose::STANDARD.encode(invalid_compression_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            invalid_compression_b64,
            "image/bmp"
        )]));

        let mut unsupported_dib_bmp = BMP_HEADER.to_vec();
        unsupported_dib_bmp.resize(78, 0);
        unsupported_dib_bmp[10..14].copy_from_slice(&78u32.to_le_bytes());
        unsupported_dib_bmp[14..18].copy_from_slice(&64u32.to_le_bytes());
        unsupported_dib_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        unsupported_dib_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        let unsupported_dib_b64 =
            base64::engine::general_purpose::STANDARD.encode(&unsupported_dib_bmp);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            unsupported_dib_b64,
            "image/bmp"
        )]));
        let mut v4_bmp = BMP_HEADER.to_vec();
        v4_bmp.resize(122, 0);
        v4_bmp[10..14].copy_from_slice(&122u32.to_le_bytes());
        v4_bmp[14..18].copy_from_slice(&108u32.to_le_bytes());
        v4_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        v4_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        let v4_b64 = base64::engine::general_purpose::STANDARD.encode(&v4_bmp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            v4_b64,
            "image/bmp"
        )]));

        let mut compressed_bmp = BMP_HEADER;
        compressed_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        compressed_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        for invalid in [(1u32, 4u16), (2, 8), (3, 24)] {
            compressed_bmp[28..30].copy_from_slice(&invalid.1.to_le_bytes());
            compressed_bmp[30..34].copy_from_slice(&invalid.0.to_le_bytes());
            let invalid_b64 = base64::engine::general_purpose::STANDARD.encode(compressed_bmp);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_b64,
                "image/bmp"
            )]));
        }
        for valid in [(1u32, 8u16), (2, 4), (3, 16)] {
            let pixel_offset = if valid.0 == 3 { 66u32 } else { 54u32 };
            let mut valid_bmp = if valid.0 == 3 {
                let mut bitfields = BMP_HEADER.to_vec();
                bitfields.resize(66, 0);
                bitfields[18..22].copy_from_slice(&1u32.to_le_bytes());
                bitfields[22..26].copy_from_slice(&1u32.to_le_bytes());
                bitfields[54..58].copy_from_slice(&0x7c00u32.to_le_bytes());
                bitfields[58..62].copy_from_slice(&0x03e0u32.to_le_bytes());
                bitfields[62..66].copy_from_slice(&0x001fu32.to_le_bytes());
                bitfields
            } else {
                compressed_bmp.to_vec()
            };
            valid_bmp[28..30].copy_from_slice(&valid.1.to_le_bytes());
            valid_bmp[30..34].copy_from_slice(&valid.0.to_le_bytes());
            valid_bmp[10..14].copy_from_slice(&pixel_offset.to_le_bytes());
            let valid_b64 = base64::engine::general_purpose::STANDARD.encode(&valid_bmp);
            assert!(normalize_http_images(&mut [ImagePart::new(
                valid_b64,
                "image/bmp"
            )]));
        }
        let mut color_used_bmp = BMP_HEADER.to_vec();
        color_used_bmp.resize(54, 0);
        color_used_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        color_used_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        for (bit_depth, color_used) in [(8u16, 257u32), (24, 257), (4, 17)] {
            color_used_bmp[28..30].copy_from_slice(&bit_depth.to_le_bytes());
            color_used_bmp[30..34].copy_from_slice(&0u32.to_le_bytes());
            color_used_bmp[46..50].copy_from_slice(&color_used.to_le_bytes());
            let color_used_b64 = base64::engine::general_purpose::STANDARD.encode(&color_used_bmp);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                color_used_b64,
                "image/bmp"
            )]));
        }
        for (bit_depth, color_used, pixel_offset) in [(24u16, 0u32, 55u32), (8, 16, 54)] {
            color_used_bmp[10..14].copy_from_slice(&pixel_offset.to_le_bytes());
            color_used_bmp[28..30].copy_from_slice(&bit_depth.to_le_bytes());
            color_used_bmp[30..34].copy_from_slice(&0u32.to_le_bytes());
            color_used_bmp[46..50].copy_from_slice(&color_used.to_le_bytes());
            let offset_b64 = base64::engine::general_purpose::STANDARD.encode(&color_used_bmp);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                offset_b64,
                "image/bmp"
            )]));
        }
        color_used_bmp[10..14].copy_from_slice(&118u32.to_le_bytes());
        color_used_bmp[28..30].copy_from_slice(&8u16.to_le_bytes());
        color_used_bmp[46..50].copy_from_slice(&16u32.to_le_bytes());
        let valid_color_used_b64 =
            base64::engine::general_purpose::STANDARD.encode(&color_used_bmp);
        assert!(normalize_http_images(&mut [ImagePart::new(
            valid_color_used_b64,
            "image/bmp"
        )]));
        let mut bmp_core = [0u8; 26];
        bmp_core[0..2].copy_from_slice(b"BM");
        bmp_core[10..14].copy_from_slice(&26u32.to_le_bytes());
        bmp_core[14..18].copy_from_slice(&12u32.to_le_bytes());
        bmp_core[22..24].copy_from_slice(&1u16.to_le_bytes());
        bmp_core[24..26].copy_from_slice(&24u16.to_le_bytes());
        let mut large_bmp_core = bmp_core;
        large_bmp_core[18..20].copy_from_slice(&8_001u16.to_le_bytes());
        large_bmp_core[20..22].copy_from_slice(&8_001u16.to_le_bytes());
        let large_bmp_core_b64 = base64::engine::general_purpose::STANDARD.encode(large_bmp_core);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            large_bmp_core_b64,
            "image/bmp"
        )]));
        let mut small_bmp_core = bmp_core;
        small_bmp_core[18..20].copy_from_slice(&1u16.to_le_bytes());
        small_bmp_core[20..22].copy_from_slice(&1u16.to_le_bytes());
        let small_bmp_core_b64 = base64::engine::general_purpose::STANDARD.encode(small_bmp_core);
        assert!(normalize_http_images(&mut [ImagePart::new(
            small_bmp_core_b64,
            "image/bmp"
        )]));
        for zero_core_dimensions in [[0u16, 1u16], [1u16, 0u16]] {
            let mut zero_core_bmp = bmp_core;
            zero_core_bmp[18..20].copy_from_slice(&zero_core_dimensions[0].to_le_bytes());
            zero_core_bmp[20..22].copy_from_slice(&zero_core_dimensions[1].to_le_bytes());
            let zero_core_b64 = base64::engine::general_purpose::STANDARD.encode(zero_core_bmp);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                zero_core_b64,
                "image/bmp"
            )]));
        }
        for invalid_bit_depth in [16u16, 32] {
            let mut invalid_core_bmp = bmp_core;
            invalid_core_bmp[18..20].copy_from_slice(&1u16.to_le_bytes());
            invalid_core_bmp[20..22].copy_from_slice(&1u16.to_le_bytes());
            invalid_core_bmp[24..26].copy_from_slice(&invalid_bit_depth.to_le_bytes());
            let invalid_core_b64 =
                base64::engine::general_purpose::STANDARD.encode(invalid_core_bmp);
            assert!(!normalize_http_images(&mut [ImagePart::new(
                invalid_core_b64,
                "image/bmp"
            )]));
        }

        let rejected_jpeg =
            base64::engine::general_purpose::STANDARD.encode([0xff, 0xd8, 0xff, 0xf7]);
        assert!(!normalize_http_images(&mut [ImagePart::new(
            rejected_jpeg,
            "image/jpeg"
        )]));
        let mut valid_bmp = BMP_HEADER;
        valid_bmp[18..22].copy_from_slice(&1u32.to_le_bytes());
        valid_bmp[22..26].copy_from_slice(&1u32.to_le_bytes());
        let cases: &[(&str, &str, &[u8])] = &[
            ("image/jpeg", "image/jpeg", &[0xff, 0xd8, 0xff]),
            ("image/jpg", "image/jpeg", &[0xff, 0xd8, 0xff]),
            ("image/gif", "image/gif", b"GIF89a"),
            ("image/webp", "image/webp", b"RIFF\x00\x00\x00\x00WEBP"),
            ("image/bmp", "image/bmp", &valid_bmp),
        ];
        for (mime, canonical, bytes) in cases {
            let data = base64::engine::general_purpose::STANDARD.encode(bytes);
            let mut images = [ImagePart::new(data, *mime)];
            assert!(normalize_http_images(&mut images), "{mime} 文件头应通过");
            assert_eq!(images[0].mime_type, *canonical);
        }
        assert!(normalize_http_images(&mut []));
    }

    #[test]
    fn submission_json_bounds_text_preview_and_omits_image_bytes() {
        let exact = "界".repeat(INPUT_PREVIEW_MAX_CHARS);
        assert_eq!(input_preview(&exact), (exact.clone(), false));

        let flow = submitted_pair();
        let mut sub = flow.submissions[&2].clone();
        let long = "界".repeat(INPUT_PREVIEW_MAX_CHARS + 1);
        sub.draft.input.text = long.clone();
        sub.draft.input.images.push(crate::types::ImagePart::new(
            "image-base64-must-not-be-listed",
            "image/png",
        ));
        sub.created_ts_ms = Some(1_700_000_000_123);

        let body = submission_json_with_turn(&sub, None, sub.turn);
        let published: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(published["created_ts_ms"].as_u64(), Some(1_700_000_000_123));
        let expected = format!("{exact}…");
        assert_eq!(published["text_preview"].as_str(), Some(expected.as_str()));
        assert_eq!(published["text_truncated"], true);
        assert_eq!(published["image_count"], 1);
        assert!(!body.contains(&long));
        assert!(!body.contains("image-base64-must-not-be-listed"));
    }

    #[cfg(feature = "jsonl")]
    #[test]
    fn legacy_submission_turn_is_inferred_from_linked_user_history() {
        let unique = format!(
            "fasti-legacy-turn-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let dir = std::env::temp_dir().join(unique);
        std::fs::create_dir(&dir).unwrap();
        let journal = dir.join("journal.jsonl");
        let mut lock_path = journal.clone().into_os_string();
        lock_path.push(".lock");

        {
            let mut ledger = crate::ledger::Ledger::open(&journal, "legacy-writer").unwrap();
            ledger.append(Event::Inbox(InboxEvent::Submitted {
                id: 1,
                draft: NewSubmission::user_text_for_submission(1, "legacy-rid", "旧输入"),
            }));
            ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![1] }));
            ledger.append(Event::TurnStarted { turn: 7 });
            ledger.append(Event::StepStarted { turn: 7, step: 1 });
            ledger.append(Event::Inbox(InboxEvent::StepOpened));
            let user_seq = ledger.append(Event::User("旧输入".into()));
            ledger.append(Event::Inbox(InboxEvent::EntryLinked {
                id: 1,
                entry_seq: user_seq,
                turn: None,
            }));
            ledger.append(Event::StepEnded { turn: 7, step: 1 });
            ledger.append(Event::TurnEnded {
                turn: 7,
                reason: crate::types::TurnEnd::Interrupted,
            });
            ledger.append(Event::Inbox(InboxEvent::Settled {
                id: 1,
                outcome: SettleOutcome::Unanswered {
                    reason: "interrupted".into(),
                },
                entry_seq: Some(user_seq),
            }));
        }

        let agent = Agent::new(Box::new(UnusedModel))
            .journal(&journal, "legacy-recovery")
            .unwrap();
        let flow = agent.session.history().inbox_flow().unwrap();
        let state = StateTable::default();
        let replays = ReplayTable::default();
        publish_flow(&state, &replays, &flow, &agent);

        let table = state.lock().unwrap();
        let status: serde_json::Value =
            serde_json::from_str(table.get("legacy-rid").unwrap()).unwrap();
        assert_eq!(status["turn"], 7, "旧提交应从关联 User 推断所属轮次");

        let page = list_submissions_json(
            &table,
            SubmissionsQuery {
                after_id: None,
                limit: 100,
                turn: Some(7),
            },
        );
        let page: serde_json::Value = serde_json::from_str(&page).unwrap();
        let submissions = page["submissions"].as_array().unwrap();
        assert_eq!(submissions.len(), 1, "{page}");
        assert_eq!(submissions[0]["request_id"], "legacy-rid");

        let _ = std::fs::remove_file(&journal);
        let _ = std::fs::remove_file(lock_path);
        let _ = std::fs::remove_dir(dir);
    }

    #[test]
    fn submission_index_excludes_unpersisted_accepted() {
        let mut state = HashMap::new();
        state.insert("pending".to_string(), accepted_json("pending"));
        let body = list_submissions_json(
            &state,
            SubmissionsQuery {
                after_id: None,
                limit: 100,
                turn: None,
            },
        );
        let page: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(page["submissions"].as_array().unwrap().len(), 0);
        assert!(page["next_after_id"].is_null());
        assert_eq!(page["has_more"], false);
    }

    #[cfg(feature = "jsonl")]
    #[test]
    fn startup_rejects_invalid_inbox_projection_instead_of_serving_without_it() {
        let path = std::env::temp_dir().join(format!(
            "fasti-invalid-inbox-{}-{}.jsonl",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("系统时钟应晚于 Unix epoch")
                .as_nanos()
        ));
        let mut ledger =
            crate::ledger::Ledger::open(&path, "invalid-inbox-test").expect("临时账本应能打开");
        ledger.append(Event::Inbox(InboxEvent::Submitted {
            id: 1,
            draft: NewSubmission::user_text_for_submission(1, "rid-1", "hello"),
        }));
        ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![999] }));
        drop(ledger);

        let reopened = Agent::new(Box::new(UnusedModel))
            .journal(&path, "invalid-inbox-test-reopen")
            .expect("完整账本记录应能解析");
        let error = match Host::new(reopened) {
            Ok(_) => panic!("损坏的收件箱投影必须阻止宿主启动"),
            Err(error) => error,
        };
        std::fs::remove_file(path).expect("临时账本应能删除");
        assert_eq!(error, FlowError::UnknownId(999));
    }

    #[test]
    fn generated_http_request_id_skips_ids_known_after_restart() {
        let host = Host::new(Agent::new(Box::new(UnusedModel))).expect("空账本启动投影应合法");
        let handle = host.handle();
        // 模拟上一进程在同一毫秒留下的两个键；重启后原子计数从 0 重新开始。
        for n in 0..2 {
            handle
                .state
                .lock()
                .expect("状态锁中毒")
                .insert(format!("http-42-{n}"), "{}".to_string());
        }

        assert_eq!(handle.reserve_generated_id_at(42), "http-42-2");
    }

    #[test]
    fn inbox_callback_only_publishes_changed_ids() {
        let flow = submitted_pair();
        let state: StateTable = Arc::new(Mutex::new(HashMap::new()));
        let untouched = "{\"untouched\":true}".to_string();
        let dirty: DirtyTable = Arc::new(Mutex::new(HashSet::new()));
        let (changes, _) = watch::channel(0);
        let (deltas, _) = broadcast::channel(16);
        let (tool_progress, _) = broadcast::channel(16);
        let (tool_calls, _) = broadcast::channel(16);
        state
            .lock()
            .expect("状态锁中毒")
            .insert("rid-1".to_string(), untouched.clone());
        let mut sink = HostStatusSink {
            state: state.clone(),
            replays: Arc::new(Mutex::new(HashMap::new())),
            global_events: Arc::new(Mutex::new(Vec::new())),
            entries: Arc::new(Mutex::new(HashMap::new())),
            dirty: dirty.clone(),
            changes,
            deltas,
            tool_progress,
            tool_calls,
            active: HashMap::new(),
            live_turn: None,
            last_turn: None,
            live_events: None,
        };

        sink.on_inbox_changed(&flow, &[2]);

        assert_eq!(*dirty.lock().expect("脏 id 锁中毒"), HashSet::from([2]));
        let table = state.lock().expect("状态锁中毒");
        assert_eq!(table.get("rid-1"), Some(&untouched));
        let published: serde_json::Value =
            serde_json::from_str(table.get("rid-2").expect("变化 rid 应发布"))
                .expect("合法状态 JSON");
        assert_eq!(published["request_id"], "rid-2");
        assert_eq!(published["status"], "queued");
    }

    #[test]
    fn dirty_drain_skips_unselected_and_duplicate_status() {
        let flow = submitted_pair();
        let agent = Agent::new(Box::new(UnusedModel));
        let state: StateTable = Arc::new(Mutex::new(HashMap::new()));
        let replays: ReplayTable = Arc::new(Mutex::new(HashMap::new()));
        let dirty: DirtyTable = Arc::new(Mutex::new(HashSet::from([2])));
        let untouched = "{\"untouched\":true}".to_string();
        state
            .lock()
            .expect("状态锁中毒")
            .insert("rid-1".to_string(), untouched.clone());

        publish_dirty_flow(&state, &replays, &dirty, &flow, &agent);

        assert!(dirty.lock().expect("脏 id 锁中毒").is_empty());
        let mut table = state.lock().expect("状态锁中毒");
        assert_eq!(table.get("rid-1"), Some(&untouched));
        assert!(table.contains_key("rid-2"));
        table.insert("rid-2".to_string(), "{\"after\":true}".to_string());
        drop(table);
        dirty.lock().expect("脏 id 锁中毒").insert(2);

        publish_dirty_flow(&state, &replays, &dirty, &flow, &agent);
        let table = state.lock().expect("状态锁中毒");
        assert_eq!(table.get("rid-1"), Some(&untouched));
        assert_eq!(table.get("rid-2"), Some(&"{\"after\":true}".to_string()));
    }

    #[test]
    fn pending_events_expand_to_the_whole_claim_batch() {
        let opened = InboxEvent::StepOpened;
        assert_eq!(claimed_pair().affected_ids(&opened), vec![1, 2]);

        let returned = InboxEvent::ReturnClaimed;
        assert_eq!(claimed_pair().affected_ids(&returned), vec![1, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn sse_frame_write_times_out_when_peer_stops_reading() {
        let (mut writer, _reader) = tokio::io::duplex(1);
        let frame = "event: status\ndata: {\"status\":\"running\"}\n\n".repeat(1024);
        let outer = HTTP_WRITE_TIMEOUT + Duration::from_secs(1);

        let result = tokio::time::timeout(outer, write_http_frame(&mut writer, &frame))
            .await
            .expect("内部写超时必须结束连接任务，而不是无限等待");
        let error = result.expect_err("不读取数据的对端应触发写超时");
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn json_response_write_times_out_when_peer_stops_reading() {
        let (mut writer, _reader) = tokio::io::duplex(1);
        let body = format!(r#"{{"error":"{}"}}"#, "x".repeat(4096));
        let outer = HTTP_WRITE_TIMEOUT + Duration::from_secs(1);

        let result = tokio::time::timeout(
            outer,
            respond_json(false, &mut writer, 400, "Bad Request", &body),
        )
        .await
        .expect("JSON 响应写超时必须结束连接任务");
        let error = result.expect_err("不读取数据的对端应触发写超时");
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn connection_limit_drops_excess_and_releases_permit_after_disconnect() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let host =
                    Host::new(Agent::new(Box::new(UnusedModel))).expect("空账本启动投影应合法");
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let connections = Arc::new(Semaphore::new(2));
                tokio::task::spawn_local(host.serve_with_semaphore(
                    listener,
                    connections.clone(),
                    2,
                ));

                let first = TcpStream::connect(addr).await.unwrap();
                let _second = TcpStream::connect(addr).await.unwrap();
                tokio::time::timeout(Duration::from_secs(2), async {
                    while connections.available_permits() != 0 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("前两条连接应占满测试配额");

                let mut excess = TcpStream::connect(addr).await.unwrap();
                let mut byte = [0u8; 1];
                let read = tokio::time::timeout(Duration::from_secs(1), excess.read(&mut byte))
                    .await
                    .expect("第三条连接应被立即关闭，而不是进入请求读取");
                match read {
                    Ok(0) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
                    other => panic!("超限连接应关闭，实际为 {other:?}"),
                }

                drop(first);
                tokio::time::timeout(Duration::from_secs(2), async {
                    while connections.available_permits() == 0 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("断开后应释放连接配额");

                let mut fourth = TcpStream::connect(addr).await.unwrap();
                fourth
                    .write_all(
                        b"GET /v1/submissions/missing HTTP/1.1\r\n\
                          Host: local\r\n\
                          Connection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
                let mut response = Vec::new();
                tokio::time::timeout(Duration::from_secs(2), fourth.read_to_end(&mut response))
                    .await
                    .expect("释放配额后的新连接应正常响应")
                    .unwrap();
                let response = String::from_utf8_lossy(&response);
                assert!(response.starts_with("HTTP/1.1 404"), "实际响应：{response}");
            })
            .await;
    }

    #[tokio::test]
    async fn readiness_supports_get_head_and_method_allow() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let host = Host::new(Agent::new(Box::new(UnusedModel)))
                    .expect("空账本启动投影应合法");
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                tokio::task::spawn_local(host.serve(listener));

                let response = raw_roundtrip(
                    addr,
                    b"GET /v1/ready HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
                )
                .await;
                assert!(response.starts_with("HTTP/1.1 200 OK"), "实际响应：{response}");
                let (headers, body) = response
                    .split_once("\r\n\r\n")
                    .expect("HTTP 响应应含头体分隔");
                let body: serde_json::Value =
                    serde_json::from_str(body).expect("就绪响应应为 JSON");
                assert_eq!(body["status"], "ready");
                assert_eq!(body["storage"], "writable");
                let content_length = headers
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length: "))
                    .expect("响应应有 content-length")
                    .to_owned();

                let response = raw_roundtrip(
                    addr,
                    b"HEAD /v1/ready HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
                )
                .await;
                let (headers, body) = response
                    .split_once("\r\n\r\n")
                    .expect("HEAD 响应应含头部结束");
                assert!(response.starts_with("HTTP/1.1 200 OK"), "实际响应：{response}");
                assert!(body.is_empty(), "HEAD 不应返回响应体：{response}");
                assert!(
                    headers.contains(&format!("content-length: {content_length}\r\n")),
                    "HEAD 应保留 GET 长度：{response}"
                );

                let response = raw_roundtrip(
                    addr,
                    b"POST /v1/ready HTTP/1.1\r\nHost: local\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                )
                .await;
                assert!(
                    response.starts_with("HTTP/1.1 405 Method Not Allowed"),
                    "实际响应：{response}"
                );
                assert!(response.contains("allow: GET, HEAD\r\n"), "实际响应：{response}");
            })
            .await;
    }

    #[tokio::test]
    async fn shutting_down_rejects_new_turns_and_reports_not_ready() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let host = Host::new(Agent::new(Box::new(UnusedModel))).unwrap();
                let handle = host.handle();
                let state = handle.state.clone();
                handle.shutdown();

                // 模拟 shutdown 前已经建立、停止后才发来请求的连接。这里不经过
                // serve 的 accept 循环，以便确定性覆盖既有连接上的路由行为。
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let server = tokio::task::spawn_local(async move {
                    for _ in 0..2 {
                        let (stream, _) = listener.accept().await.unwrap();
                        let _ = handle_connection(stream, handle.clone(), None).await;
                    }
                });

                let body = r#"{"text":"too-late","request_id":"during-shutdown"}"#;
                let request = format!(
                    "POST /v1/turns HTTP/1.1\r\nHost: local\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                let response = raw_roundtrip(addr, request.as_bytes()).await;
                assert!(
                    response.starts_with("HTTP/1.1 503 Service Unavailable"),
                    "停止后新 turn 必须拒绝：{response}"
                );
                assert!(response.contains("不再接受新提交"), "{response}");
                assert!(
                    !state
                        .lock()
                        .expect("状态锁中毒")
                        .contains_key("during-shutdown"),
                    "拒绝前不得留下 accepted 快照"
                );

                let response = raw_roundtrip(
                    addr,
                    b"GET /v1/ready HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
                )
                .await;
                assert!(
                    response.starts_with("HTTP/1.1 503 Service Unavailable"),
                    "停止期间应未就绪：{response}"
                );
                assert!(response.contains("\"status\":\"not_ready\""), "{response}");
                assert!(response.contains("\"storage\":\"writable\""), "{response}");
                assert!(response.contains("\"reason\":\"shutting_down\""), "{response}");

                tokio::time::timeout(Duration::from_secs(5), server)
                    .await
                    .expect("两个连接都应结束")
                    .unwrap();
            })
            .await;
    }

    #[test]
    fn host_inherits_ledger_poison_before_first_driver_pass() {
        let mut agent = Agent::new(Box::new(UnusedModel));
        agent.session.fail_next_append_for_test();
        agent
            .enqueue(Turn::new("failed-before-host"))
            .expect_err("注入的首次提交必须失败并毒化账本");

        // 模拟写盘已失败、但驱动尚未从 run_pending 返回并观察到错误的窗口。
        let host = Host::new(agent).expect("失败的提交未发布，启动投影仍应合法");
        let handle = host.handle();
        assert!(
            handle.storage_failed.failed(),
            "Host 应直接继承账本已发生的毒化，而不是等首轮驱动结束"
        );
        handle
            .submit(Turn::new("must-not-register").request_id("early-reject"))
            .expect_err("驱动首次运行前也必须拒绝新写入");
        assert!(!handle
            .state
            .lock()
            .expect("状态锁中毒")
            .contains_key("early-reject"));
    }

    #[tokio::test]
    async fn poisoned_ledger_makes_new_writes_503_but_keeps_last_read_model() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let mut agent = Agent::new(Box::new(UnusedModel));
                agent
                    .enqueue(Turn::new("queued").request_id("rid-storage"))
                    .expect("测试提交应先成功");
                // 首次驱动在 Claimed 前失败；UnusedModel 若被调用会直接 panic。
                agent.session.fail_next_append_for_test();
                let host = Host::new(agent).expect("启动投影应合法");
                let handle = host.handle();
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                tokio::task::spawn_local(host.serve(listener));

                timeout(Duration::from_secs(2), async {
                    while !handle.storage_failed.failed() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("驱动应在写盘失败后发布存储故障位");

                let body = r#"{"text":"new"}"#;
                let request = format!(
                    "POST /v1/turns HTTP/1.1\r\nHost: local\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                let response = raw_roundtrip(addr, request.as_bytes()).await;
                assert!(
                    response.starts_with("HTTP/1.1 503 Service Unavailable"),
                    "实际响应：{response}"
                );

                let body = r#"{"request_id":"rid-storage"}"#;
                let request = format!(
                    "POST /v1/withdraw HTTP/1.1\r\nHost: local\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                let response = raw_roundtrip(addr, request.as_bytes()).await;
                assert!(
                    response.starts_with("HTTP/1.1 503 Service Unavailable"),
                    "撤回也必须拒绝：{response}"
                );

                let response = raw_roundtrip(
                    addr,
                    b"GET /v1/ready HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
                )
                .await;
                assert!(
                    response.starts_with("HTTP/1.1 503 Service Unavailable"),
                    "就绪检查应反映存储毒化：{response}"
                );
                assert!(response.contains("\"status\":\"not_ready\""));
                assert!(response.contains("\"storage\":\"poisoned\""));

                let response = raw_roundtrip(
                    addr,
                    b"GET /v1/submissions/rid-storage HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
                )
                .await;
                assert!(
                    response.starts_with("HTTP/1.1 200 OK"),
                    "最后已持久的读模型仍应可查：{response}"
                );
                assert!(response.contains("\"status\":\"queued\""), "实际响应：{response}");

                let body = r#"{"text":"retry","request_id":"rid-storage"}"#;
                let request = format!(
                    "POST /v1/turns HTTP/1.1\r\nHost: local\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                let response = raw_roundtrip(addr, request.as_bytes()).await;
                assert!(
                    response.starts_with("HTTP/1.1 200 OK"),
                    "已知提交的幂等回放不应被存储故障拦截：{response}"
                );
                assert!(response.contains("\"status\":\"queued\""), "实际响应：{response}");

                let response = raw_roundtrip(
                    addr,
                    b"POST /v1/cancel HTTP/1.1\r\nHost: local\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                )
                .await;
                assert!(
                    response.starts_with("HTTP/1.1 202 Accepted"),
                    "取消信号不应被存储故障位拦截：{response}"
                );

                let error = handle
                    .submit(Turn::new("blocked").request_id("must-not-register"))
                    .expect_err("故障后的直接库提交也必须失败");
                assert_eq!(error.kind(), std::io::ErrorKind::Other);
                assert!(!handle.state.lock().expect("状态锁中毒").contains_key("must-not-register"));
            })
            .await;
    }

    #[tokio::test]
    async fn shutdown_cancel_is_not_cleared_by_next_run_reset() {
        use crate::RunOutcome;

        let mut agent = Agent::new(Box::new(UnusedModel));
        agent
            .enqueue(Turn::new("must-not-run-after-shutdown"))
            .expect("测试提交应成功");
        let mut host = Host::new(agent).unwrap();
        let handle = host.handle();

        // 等价于驱动已通过 shutdown 检查、但尚未进入 run_pending 的窗口。
        handle.shutdown();
        let outcome = host.agent.run_pending().await;
        match outcome {
            RunOutcome::Aborted { source, .. } => {
                assert_eq!(source, CancelSource::Parent, "宿主停止应使用持久父层取消")
            }
            other => panic!("shutdown 后的 run_pending 不得复位取消并执行模型：{other:?}"),
        }
    }

    #[test]
    fn shutdown_drain_waits_for_in_flight_submit_and_closes_withdrawals() {
        let mut host = Host::new(Agent::new(Box::new(UnusedModel))).unwrap();
        let mut handle = host.handle();
        let barriers = Arc::new((std::sync::Barrier::new(2), std::sync::Barrier::new(2)));
        handle.submit_send_barriers = Some(barriers.clone());
        let sender = handle.clone();
        let worker = std::thread::spawn(move || {
            sender.submit(Turn::new("racing").request_id("racing-submit"))
        });

        barriers.0.wait();
        // 测试屏障位于“检查 shutdown 之后、bus.send 之前”；此时提交仍持有命令锁。
        assert!(handle.command_gate.try_lock().is_err());
        handle.shutdown();
        barriers.1.wait();
        match worker.join().unwrap().unwrap() {
            SubmitOutcome::Accepted { request_id } => assert_eq!(request_id, "racing-submit"),
            SubmitOutcome::Existing { .. } => panic!("新 request_id 不应命中已有提交"),
        }

        drain_external_commands_at_shutdown(&mut host.agent, &handle).expect("停止前 flush 应成功");
        assert!(
            host.agent
                .inbox_projection()
                .id_for_request("racing-submit")
                .is_some(),
            "与 shutdown 交叉但已返回 202 的提交必须进入最后一次 flush"
        );

        for result in [
            handle.request_withdraw("racing-submit"),
            handle.request_withdraw_all(),
        ] {
            let error = result.expect_err("最终 flush 后不应再接受无消费者的撤回");
            assert_eq!(error.kind(), std::io::ErrorKind::Interrupted);
        }
    }

    #[test]
    fn sse_terminal_close_waits_for_entry_history_completion() {
        let answered = r#"{"status":"answered","entry_seq":7}"#;
        assert!(!stream_should_close(answered, false));
        assert!(stream_should_close(answered, true));

        let withdrawn = r#"{"status":"unanswered","entry_seq":null}"#;
        assert!(stream_should_close(withdrawn, false));
        assert!(!stream_should_close(
            r#"{"status":"running","entry_seq":7}"#,
            true
        ));
        assert!(!stream_should_close("not-json", true));
    }
}
