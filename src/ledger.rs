//! 账本：只追加、带递增序号的完整事实，是唯一事实源。
//! 压缩 / 裁剪不删原文，只追加压缩检查点；上下文由投影得到。

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use fs2::FileExt;

use serde::{Deserialize, Serialize};

use crate::inbox_flow::{FlowError, InboxEvent, InboxFlow};
use crate::types::{
    ErrorCode, ImagePart, Msg, ReasoningBlock, RunStateEvent, StepCheckpoint, Stop, ToolCall,
    TurnEnd, Usage,
};

/// 账本文件格式版本；将来事件结构不兼容时按此迁移。
const JOURNAL_VERSION: u32 = 1;

#[cfg(not(test))]
type JournalFile = File;

#[cfg(test)]
#[derive(Debug, Clone, Copy)]
enum JournalFailure {
    PartialWrite,
    Flush,
    Sync,
}

#[cfg(test)]
#[derive(Debug)]
struct JournalFile {
    inner: File,
    fail_next: Option<JournalFailure>,
    reject_all_writes: bool,
}

#[cfg(test)]
impl JournalFile {
    fn new(inner: File) -> Self {
        Self {
            inner,
            fail_next: None,
            reject_all_writes: false,
        }
    }

    fn sync_all(&mut self) -> std::io::Result<()> {
        if matches!(self.fail_next, Some(JournalFailure::Sync)) {
            self.fail_next = None;
            return Err(std::io::Error::other("注入：fsync 失败"));
        }
        self.inner.sync_all()
    }
}

#[cfg(test)]
impl Write for JournalFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.reject_all_writes {
            return Err(std::io::Error::other("注入：拒绝残留缓冲继续写入"));
        }
        if matches!(self.fail_next, Some(JournalFailure::PartialWrite)) {
            if let Some(first_newline) = buf.iter().position(|byte| *byte == b'\n') {
                // 第一条记录完整落盘，第二条只写一个前缀；随后拒绝 BufWriter
                // 丢弃时的重试，模拟崩溃后不会再刷剩余缓冲。
                let prefix_end = first_newline + 1 + 8;
                if prefix_end < buf.len() {
                    self.inner.write_all(&buf[..prefix_end])?;
                    self.inner.flush()?;
                    self.fail_next = None;
                    self.reject_all_writes = true;
                    return Err(std::io::Error::other("注入：第二批记录写到一半失败"));
                }
            }
        }
        self.inner.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if matches!(self.fail_next, Some(JournalFailure::Flush)) {
            self.fail_next = None;
            return Err(std::io::Error::other("注入：flush 失败"));
        }
        self.inner.flush()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Event {
    /// 用户消息（claim 到任务后才入账，重试不重复写）。
    User(String),
    /// 带内联图片的用户消息；旧账本无此变体，反序列化不受影响。
    UserParts {
        text: String,
        #[serde(default)]
        images: Vec<ImagePart>,
    },
    /// 模型一次完整回复。
    Assistant {
        text: Option<String>,
        calls: Vec<ToolCall>,
        stop: Stop,
        /// 需在后续多轮请求中回放的厂商块；旧账本缺该字段时按空处理。
        #[serde(default)]
        reasoning: Vec<ReasoningBlock>,
    },
    /// 与 Assistant 同批持久化的模型用量；`assistant_seq` 指向对应回复。
    /// 这是上下文估算 / 计量事实，不进入对话投影，也不对前端历史冒充一条消息。
    ModelUsage { assistant_seq: u64, usage: Usage },
    /// 工具已开始执行，用于崩溃后区分“结果未知”和“根本没启动”。
    ToolStarted { call_id: String },
    /// 工具结果（含错误结果），必须按 call_id 与调用配对。
    ToolResult {
        call_id: String,
        is_error: bool,
        content: String,
    },
    /// 重试计划：退避等待前先落账，崩溃后不留内存孤儿定时器。
    RetryScheduled {
        attempt: u32,
        delay_ms: u64,
        code: ErrorCode,
    },
    /// 一轮开始（先于认领消息入账），与 `TurnEnded` 按 `turn` 配对。
    TurnStarted { turn: u64 },
    /// 一轮结束及原因（完成 / 失败 / 中止）；崩溃未闭合的轮在恢复时补 `Interrupted`。
    TurnEnded { turn: u64, reason: TurnEnd },
    /// 一步开始：模型一次开口及其触发的工具批次，与 `StepEnded` 配对。
    /// 重试是同一步内的尝试，不另开步。
    StepStarted { turn: u64, step: u64 },
    /// 一步结束（只表边界）；本轮成败 / 中止原因统一看 `TurnEnded`，不重复记录。
    StepEnded { turn: u64, step: u64 },
    /// step 派生投影已经到达的持久安全点；SQLite 模式下与关系投影、meta 同一事务提交。
    StepCheckpoint(StepCheckpoint),
    /// 压缩检查点：`up_to_seq`（含）之前的事件由 `summary` 替代投影。
    Compaction { up_to_seq: u64, summary: String },
    /// 运行时上下文（时间、目录、环境等），每个 turn 首次入账一次。
    RuntimeContext { turn: u64, text: String },
    /// 内核钩子（prepareNextTurn 等）注入的上下文，区别于用户原话，投影为 Context。
    InjectedContext { turn: u64, text: String },
    /// 可执行工具集相对上次请求发生增删；投影成一条 Context 告知模型（对齐 pi
    /// declareToolChanges），工具清单本身仍走请求的 tools 字段。
    ToolCatalogChanged {
        turn: u64,
        step: u64,
        added: Vec<String>,
        removed: Vec<String>,
    },
    /// 收件箱 / 提交状态机控制事实（问题 004）。不投影为对话消息，由
    /// [`Ledger::inbox_flow`] 从同一日志 fold 出队列、认领与结算态；对齐 DSH
    /// 把 `agent/inbox/*` 变更作为事件写进同一会话日志（而非另起存储）。
    Inbox(InboxEvent),
    /// 普通中止 / 重启遗弃的持久运行状态及启动消费回执。
    RunState(RunStateEvent),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub seq: u64,
    /// 账本信封中的 Unix 毫秒时间；重开时保留原值，不用于排序或证明先后。
    pub ts_ms: u64,
    pub event: Event,
}

/// 某条用户入账所属 turn 的只读历史切片（含 turn 边界内的原始账本记录）。
///
/// 同一 turn 的多条用户输入共享同一份历史；HTTP 等外层可据此投影工具链路，
/// 不需要给每条 Assistant / Tool 事件硬加 request_id。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnHistory {
    pub turn: u64,
    pub text: Option<String>,
    pub records: Vec<Record>,
}

impl TurnHistory {
    /// 从已知 turn 的原始记录构造可发布历史；文本取最后一条非空助手消息。
    pub(crate) fn from_records(turn: u64, records: Vec<Record>) -> Self {
        let text = final_assistant_text(&records);
        Self {
            turn,
            text,
            records,
        }
    }
}

fn final_assistant_text(records: &[Record]) -> Option<String> {
    records.iter().rev().find_map(|record| match &record.event {
        Event::Assistant {
            text: Some(text), ..
        } if !text.is_empty() => Some(text.clone()),
        _ => None,
    })
}

/// turn 在账本数组中的半开区间与区间内用户事件序号。
struct TurnRange {
    turn: u64,
    start: usize,
    end: usize,
    user_seqs: Vec<u64>,
}

impl TurnRange {
    fn final_text(&self, records: &[Record]) -> Option<String> {
        final_assistant_text(&records[self.start..self.end])
    }

    fn history(&self, records: &[Record]) -> TurnHistory {
        TurnHistory::from_records(self.turn, records[self.start..self.end].to_vec())
    }
}

/// 落盘的一行：带格式版本、全局序号、时间与来源运行的事件信封。
/// 反序列化时 `E = Event`；追加写时借用 `&Event`，避免克隆。
#[derive(Debug, Serialize, Deserialize)]
struct JournalLine<E> {
    v: u32,
    seq: u64,
    ts_ms: u64,
    run: String,
    event: E,
}

#[derive(Debug, Default)]
pub struct Ledger {
    records: Vec<Record>,
    next_seq: u64,
    /// User / UserParts 序号到所属 TurnStarted 在 records 中的下标。
    /// 打开旧账本时重建，追加时增量维护；只服务外层历史定位，不改变事件语义。
    user_turn_start: HashMap<u64, usize>,
    /// 当前未闭轮的起点；遇到 TurnEnded 或下一个 TurnStarted 时切换 / 清空。
    active_turn_start: Option<usize>,
    /// 追加文件句柄；`None` 是纯内存账本（单元测试用）。
    sink: Option<BufWriter<JournalFile>>,
    /// 首次写入失败后置位；此后拒绝所有追加，避免调用方把不确定的落盘状态当成成功。
    poisoned: Option<String>,
    /// 仅保留错误类别供宿主输出无路径的运维告警；详细原因不直接对外暴露。
    poison_kind: Option<std::io::ErrorKind>,
    /// 与 HTTP 写入门控共享；首次持久化失败的同一时刻置位，不必等驱动返回。
    storage_failed: Arc<AtomicBool>,
    #[cfg(test)]
    fail_next_append: Option<std::io::Error>,
    /// 与账本路径对应的 OS 排他锁；随 Ledger 释放，纯内存 / 只读账本为 `None`。
    _lock: Option<File>,
    /// 只读快照不取得写锁、不修复撕裂尾行，并在任何追加前直接拒绝。
    read_only: bool,
    /// 打开时发现的末尾无换行字节数；只读模式下即本次快照忽略的字节数。
    torn_tail_bytes: usize,
    /// 本次打开账本的运行标识；新追加的事件都带它，重放的旧行保留原 run。
    run_id: String,
}

impl Ledger {
    fn acquire_lock(path: &Path) -> std::io::Result<File> {
        // 只确保目标文件存在；取锁前不读取、不截断，避免两个恢复者同时修改尾行。
        OpenOptions::new().create(true).append(true).open(path)?;
        let canonical = fs::canonicalize(path)?;
        let mut lock_path = canonical.into_os_string();
        lock_path.push(".lock");
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)?;
        if let Err(error) = file.try_lock_exclusive() {
            if error.kind() == std::io::ErrorKind::WouldBlock {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    format!(
                        "JSONL 账本已被其他 Agent / fasti-host 独占锁定：{}",
                        path.display()
                    ),
                ));
            }
            return Err(error);
        }
        Ok(file)
    }

    #[cfg(unix)]
    fn sync_journal_directory(path: &Path) -> std::io::Result<()> {
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        File::open(parent)?.sync_all()
    }

    #[cfg(not(unix))]
    fn sync_journal_directory(_path: &Path) -> std::io::Result<()> {
        // Windows 目录句柄不能按普通文件直接 fsync；该平台尚未做实机验证。
        Ok(())
    }

    /// 用 SQLite 已提交事件构造纯内存缓存；SQLite 才是权威事实源。
    pub(crate) fn sqlite_cache(records: Vec<Record>) -> Self {
        let next_seq = records.last().map(|record| record.seq + 1).unwrap_or(0);
        let mut ledger = Self {
            records,
            next_seq,
            ..Self::default()
        };
        ledger.rebuild_turn_index();
        ledger
    }

    /// 接收一个已由 SQLite 事务提交的事件批次。
    pub(crate) fn adopt_sqlite_batch(&mut self, records: Vec<Record>) {
        let first = self.records.len();
        self.next_seq = records
            .last()
            .map(|record| record.seq + 1)
            .unwrap_or(self.next_seq);
        self.records.extend(records);
        for index in first..self.records.len() {
            self.note_turn_event(index);
        }
    }

    /// 打开（或创建）一个 JSONL 账本并取得同路径 `.lock` 的 OS 排他锁，
    /// 然后把已有行全部读回，再以追加方式打开。锁随返回的 `Ledger` 释放。
    ///
    /// 这是当前阶段的结构化文件桩 / 追加事件日志，可重放、可接冷恢复；
    /// 不是 004 的原子事务存储：撕裂尾行修复、fsync 策略、认领结算原子性由持久运行时负责。
    pub fn open(path: impl AsRef<Path>, run_id: impl Into<String>) -> std::io::Result<Self> {
        Self::open_file(path.as_ref(), run_id.into(), false)
    }

    /// 只读打开一个已存在的 JSONL 账本快照，供检查工具与写宿主并行读取。
    ///
    /// 不取得排他写锁、不创建账本或 `.lock` 文件，也不截断末尾未换行的撕裂行；
    /// 该行只在本次内存重放中忽略。完整行的解析 / 序号校验与可写打开同样严格。
    /// 返回实例不能追加，也不应交给会执行恢复写操作的 Agent。
    pub fn open_readonly(path: impl AsRef<Path>) -> std::io::Result<Self> {
        Self::open_file(path.as_ref(), String::new(), true)
    }

    fn open_file(path: &Path, run_id: String, read_only: bool) -> std::io::Result<Self> {
        let lock = if read_only {
            None
        } else {
            Some(Self::acquire_lock(path)?)
        };
        let mut records = Vec::new();
        let mut next_seq = 0u64;
        let mut previous_seq = None;
        let mut torn_tail_bytes = 0usize;

        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if !read_only && error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error),
        };
        if !bytes.is_empty() {
            // 换行是一行的提交边界：末尾没有换行说明最后一次写入在换行 / flush
            // 完成前崩溃。这里先只计算完整前缀；待全部完整行通过解析与序号校验后，
            // 可写打开才按 pi JSONL `readLines` 的口径截掉撕裂尾行。只读打开不修改文件。
            let valid_len = complete_prefix_len(&bytes);
            torn_tail_bytes = bytes.len() - valid_len;
            let text = std::str::from_utf8(&bytes[..valid_len]).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("{} 完整行不是合法 UTF-8：{e}", path.display()),
                )
            })?;
            for (idx, raw) in text.split('\n').enumerate() {
                if raw.trim().is_empty() {
                    continue;
                }
                let line: JournalLine<Event> = serde_json::from_str(raw).map_err(|e| {
                    // 能走到这里的行都以换行闭合；闭合行损坏属于更严重的问题，
                    // fail-closed 报错，不按撕裂尾行静默丢弃（对齐 pi JsonlCorruptionError）。
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("{} 第 {} 行无法解析：{e}", path.display(), idx + 1),
                    )
                })?;
                if line.v != JOURNAL_VERSION {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "{} 第 {} 行格式版本 {} 不受支持（当前仅支持 {JOURNAL_VERSION}）",
                            path.display(),
                            idx + 1,
                            line.v
                        ),
                    ));
                }
                if let Some(previous) = previous_seq {
                    if line.seq <= previous {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!(
                                "{} 第 {} 行序号 {} 未严格大于上一行 {previous}",
                                path.display(),
                                idx + 1,
                                line.seq
                            ),
                        ));
                    }
                }
                let successor = line.seq.checked_add(1).ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("{} 第 {} 行序号已达 u64 上限", path.display(), idx + 1),
                    )
                })?;
                previous_seq = Some(line.seq);
                next_seq = next_seq.max(successor);
                records.push(Record {
                    seq: line.seq,
                    ts_ms: line.ts_ms,
                    event: line.event,
                });
            }
            if !read_only && valid_len < bytes.len() {
                // 截断会永久丢弃未换行尾部，因此在修改文件前再验证收件箱状态机。
                // 没有尾行修复时仍保持原有职责划分：Ledger 可打开完整事件，Host / Agent
                // 在驱动或发布前对同一 fold 错误 fail-closed。
                Self::fold_inbox_records(&records).map_err(|error| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "{} 收件箱投影校验失败，暂不修复撕裂尾行：{error}",
                            path.display()
                        ),
                    )
                })?;
                let trunc = OpenOptions::new().write(true).open(path)?;
                trunc.set_len(valid_len as u64)?;
                trunc.sync_all()?;
            }
        }

        if !read_only {
            // 文件 sync_all 不保证新建文件的目录项已持久。每次可写打开都补一次，
            // 既覆盖本次创建，也会重试上次打开后未完成的目录项刷盘；只读快照不写目录。
            Self::sync_journal_directory(path)?;
        }

        let sink = if read_only {
            None
        } else {
            let file = OpenOptions::new().create(true).append(true).open(path)?;
            #[cfg(test)]
            let file = JournalFile::new(file);
            Some(BufWriter::new(file))
        };

        let mut ledger = Self {
            records,
            next_seq,
            user_turn_start: HashMap::new(),
            active_turn_start: None,
            sink,
            poisoned: None,
            poison_kind: None,
            storage_failed: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            fail_next_append: None,
            _lock: lock,
            read_only,
            torn_tail_bytes,
            run_id,
        };
        ledger.rebuild_turn_index();
        Ok(ledger)
    }

    /// 库内单元测试的追加入口；文件写入失败时让测试 panic。正式库只暴露
    /// [`Self::try_append`] / [`Self::try_append_batch`]，避免调用方忽略存储致命错误。
    #[cfg(test)]
    pub fn append(&mut self, event: Event) -> u64 {
        self.append_batch(vec![event])
            .pop()
            .expect("单事件批次必返回其序号")
    }

    /// 同 [`Self::append`]，仅供库内单元测试；正式库使用 fallible 版本。
    #[cfg(test)]
    pub fn append_batch(&mut self, events: Vec<Event>) -> Vec<u64> {
        self.try_append_batch(events)
            .expect("测试账本追加 / flush / fsync 失败")
    }

    pub fn try_append(&mut self, event: Event) -> std::io::Result<u64> {
        Ok(self.try_append_batch(vec![event])?[0])
    }

    fn mark_poisoned(&mut self, error: &std::io::Error) {
        self.poisoned = Some(error.to_string());
        self.poison_kind = Some(error.kind());
        self.storage_failed.store(true, Ordering::Release);
    }

    fn allocate_seq(next_seq: &mut u64) -> std::io::Result<u64> {
        let seq = *next_seq;
        let Some(following) = seq.checked_add(1) else {
            return Err(std::io::Error::other(
                "账本序号空间已耗尽：u64::MAX 不能作为下一条记录序号",
            ));
        };
        *next_seq = following;
        Ok(seq)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_append_for_test(&mut self) {
        self.fail_next_append = Some(std::io::Error::other("注入的账本写盘失败"));
    }

    /// 把多个事件作为一个持久批次追加：连续序号、全部写完后只 flush + fsync 一次。
    ///
    /// 用于必须同时落盘的相邻事实（当前是 User 入账与其提交关联 `EntryLinked`），
    /// 消除两次逐事件 fsync 之间“只留下 User、没有关联”的应用层崩溃窗口。
    /// 注意这不是关系数据库事务：跨步骤的认领 / 结算配对仍靠上层幂等恢复，
    /// 完整多对象原子提交留待 SQLite 事务（见问题 004；pi durable 由存储事务统一提交）。
    ///
    /// 任一步写盘 / flush / fsync 失败都会毒化账本：不发布本批 records，后续追加直接
    /// 返回错误。失败时操作系统实际保存了多少前缀并不确定，因此不能继续把内存状态
    /// 当成已持久事实；重开时只接受完整且序号严格递增的前缀。
    pub fn try_append_batch(&mut self, events: Vec<Event>) -> std::io::Result<Vec<u64>> {
        if self.read_only {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "只读账本快照不能追加；需要恢复或写入时请以可写模式重新打开",
            ));
        }
        if let Some(reason) = &self.poisoned {
            return Err(std::io::Error::other(format!(
                "账本此前写入失败，已停止追加：{reason}"
            )));
        }
        if events.iter().any(
            |event| matches!(event, Event::Compaction { summary, .. } if summary.trim().is_empty()),
        ) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "Compaction 摘要不能为空白",
            ));
        }
        #[cfg(test)]
        if let Some(error) = self.fail_next_append.take() {
            self.mark_poisoned(&error);
            return Err(error);
        }

        let mut seqs = Vec::with_capacity(events.len());
        let mut timestamps = Vec::with_capacity(events.len());
        let mut next_seq = self.next_seq;
        let write_result: std::io::Result<()> = (|| {
            if let Some(writer) = self.sink.as_mut() {
                for event in &events {
                    let seq = Self::allocate_seq(&mut next_seq)?;
                    let ts_ms = now_ms();
                    let line: JournalLine<&Event> = JournalLine {
                        v: JOURNAL_VERSION,
                        seq,
                        ts_ms,
                        run: self.run_id.clone(),
                        event,
                    };
                    serde_json::to_writer(writer.by_ref(), &line).map_err(|error| {
                        std::io::Error::new(std::io::ErrorKind::InvalidData, error)
                    })?;
                    writer.write_all(b"\n")?;
                    seqs.push(seq);
                    timestamps.push(ts_ms);
                }
                writer.flush()?;
                writer.get_mut().sync_all()?;
            } else {
                for _ in &events {
                    let seq = Self::allocate_seq(&mut next_seq)?;
                    seqs.push(seq);
                    timestamps.push(now_ms());
                }
            }
            Ok(())
        })();
        self.next_seq = next_seq;

        if let Err(error) = write_result {
            self.mark_poisoned(&error);
            return Err(error);
        }

        let first_new_index = self.records.len();
        for ((seq, ts_ms), event) in seqs.iter().copied().zip(timestamps).zip(events) {
            self.records.push(Record { seq, ts_ms, event });
        }
        for index in first_new_index..self.records.len() {
            self.note_turn_event(index);
        }
        Ok(seqs)
    }

    /// 首次持久化失败的错误类别；毒化后本实例不得继续追加，需重开账本。
    pub(crate) fn poison_kind(&self) -> Option<std::io::ErrorKind> {
        self.poison_kind
    }

    /// 宿主与账本共享的故障位；失败在 `try_append*` 返回前即可被其他线程看到。
    pub(crate) fn storage_failure_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.storage_failed)
    }

    /// 下一条追加事件的全局序号；重开时从日志最大 `seq+1` 恢复，可作提交 id。
    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// 打开时末尾无换行、未作为完整记录重放的字节数。
    /// 可写打开可能已截断并修复该尾行；只读打开则保留原文件且继续忽略它。
    pub fn torn_tail_bytes(&self) -> usize {
        self.torn_tail_bytes
    }

    pub fn records(&self) -> &[Record] {
        &self.records
    }

    /// 最近一次已提交的 step 安全点。重开后只依据完整重放出的记录返回，撕裂尾行不计入。
    pub fn last_step_checkpoint(&self) -> Option<StepCheckpoint> {
        self.records
            .iter()
            .rev()
            .find_map(|record| match record.event {
                Event::StepCheckpoint(checkpoint) => Some(checkpoint),
                _ => None,
            })
    }

    fn rebuild_turn_index(&mut self) {
        self.user_turn_start.clear();
        self.active_turn_start = None;
        for index in 0..self.records.len() {
            self.note_turn_event(index);
        }
    }

    fn note_turn_event(&mut self, index: usize) {
        let seq = self.records[index].seq;
        match &self.records[index].event {
            Event::TurnStarted { .. } => self.active_turn_start = Some(index),
            Event::TurnEnded { .. } => self.active_turn_start = None,
            Event::User(_) | Event::UserParts { .. } => {
                if let Some(start) = self.active_turn_start {
                    // 与 turn_ranges 一样，异常重复 seq 时后出现的归属覆盖先前值。
                    self.user_turn_start.insert(seq, start);
                }
            }
            _ => {}
        }
    }

    /// 从已知 turn 起点找到半开结束下标：包含首个 TurnEnded；若先遇到下一个
    /// TurnStarted，则不包含后者；未闭轮延伸到当前账本末尾。
    fn turn_end_from(&self, start: usize) -> usize {
        let mut end = start + 1;
        while end < self.records.len() {
            match &self.records[end].event {
                Event::TurnEnded { .. } => return end + 1,
                Event::TurnStarted { .. } => break,
                _ => end += 1,
            }
        }
        end
    }

    /// 从账本中的收件箱控制事件重放当前队列 / 认领 / 结算投影（问题 004）。
    ///
    /// 只取 [`Event::Inbox`]，对话与工具事件不影响收件箱；非法状态流转由 fold
    /// 返回 [`FlowError`]，重放 fail-closed。当前为全量重放，含历史运行已结算
    /// 提交；按 turn / 崩溃边界截断与真正检查点 resume 尚未实现。开步后未结算
    /// 提交由 Agent 启动恢复补 `interrupted`，这不等于从模型 / 工具检查点续跑。
    pub fn inbox_flow(&self) -> Result<InboxFlow, FlowError> {
        Self::fold_inbox_records(&self.records)
    }

    fn fold_inbox_records(records: &[Record]) -> Result<InboxFlow, FlowError> {
        let mut flow = InboxFlow::new();
        let mut user_events: HashMap<u64, &Event> = HashMap::new();
        let mut entry_owners = HashMap::new();
        let mut user_turns = HashMap::new();
        let mut active_turn = None;
        let mut active_step = None;
        let mut last_started_step: Option<u64> = None;
        let mut step_lifecycle_seen = false;
        let mut last_started_turn = None;
        let mut runtime_context_turns = HashSet::new();
        let mut latest_compaction_target = None;
        // 工具事件本身没有 turn/step 字段，只能跟随最近的 Assistant 与步骤边界。
        // 声明计数保留重复 id：正式 Agent 会持久化重复调用的 Assistant 作为失败证据，
        // 但不会执行其中任何一个；因此一旦出现对应工具事件就必须拒绝。
        let mut declared_calls: HashMap<String, usize> = HashMap::new();
        let mut started_calls = HashSet::new();
        let mut answered_calls = HashSet::new();
        let mut tool_scope_closed = false;
        for (index, record) in records.iter().enumerate() {
            match &record.event {
                Event::TurnStarted { turn } => {
                    if let Some(open) = active_turn {
                        return Err(FlowError::TurnBoundary(format!(
                            "上一轮 {open} 尚未结束，不能开始 turn {turn}"
                        )));
                    }
                    if let Some(previous) = last_started_turn {
                        if *turn <= previous {
                            return Err(FlowError::TurnBoundary(format!(
                                "turn {turn} 必须大于上一轮 {previous}"
                            )));
                        }
                    }
                    last_started_turn = Some(*turn);
                    active_turn = Some(*turn);
                    active_step = None;
                    last_started_step = None;
                    declared_calls.clear();
                    started_calls.clear();
                    answered_calls.clear();
                    tool_scope_closed = false;
                }
                Event::TurnEnded { turn, .. } => match active_turn {
                    None => {
                        return Err(FlowError::TurnBoundary(format!(
                            "turn {turn} 结束时没有活动 turn"
                        )));
                    }
                    Some(open) if open != *turn => {
                        return Err(FlowError::TurnBoundary(format!(
                            "活动 turn {open} 收到 turn {turn} 的结束事件"
                        )));
                    }
                    Some(_) => {
                        if let Some((step_turn, step)) = active_step {
                            return Err(FlowError::TurnBoundary(format!(
                                "turn {turn} 结束时步骤 ({step_turn}, {step}) 尚未结束"
                            )));
                        }
                        active_turn = None;
                        tool_scope_closed = true;
                    }
                },
                Event::StepStarted { turn, step } => {
                    if active_turn != Some(*turn) {
                        return Err(FlowError::TurnBoundary(format!(
                            "步骤 ({turn}, {step}) 启动时活动 turn 为 {active_turn:?}"
                        )));
                    }
                    if let Some((open_turn, open_step)) = active_step {
                        return Err(FlowError::TurnBoundary(format!(
                            "上一步 ({open_turn}, {open_step}) 尚未结束，不能开始步骤 ({turn}, {step})"
                        )));
                    }
                    let expected = match last_started_step {
                        None => 1,
                        Some(previous) => previous.checked_add(1).ok_or_else(|| {
                            FlowError::TurnBoundary(format!("turn {turn} 的 step 号已耗尽"))
                        })?,
                    };
                    if *step != expected {
                        return Err(FlowError::TurnBoundary(format!(
                            "turn {turn} 的 step 号不连续：应为 {expected}，实际为 {step}"
                        )));
                    }
                    last_started_step = Some(*step);
                    step_lifecycle_seen = true;
                    active_step = Some((*turn, *step));
                    declared_calls.clear();
                    started_calls.clear();
                    answered_calls.clear();
                    tool_scope_closed = false;
                }
                Event::StepCheckpoint(checkpoint) => {
                    if active_step != Some((checkpoint.turn, checkpoint.step)) {
                        return Err(FlowError::TurnBoundary(format!(
                            "检查点 ({}, {}) 不在活动步骤内（active_step={active_step:?}）",
                            checkpoint.turn, checkpoint.step
                        )));
                    }
                }
                Event::StepEnded { turn, step } => match active_step {
                    None => {
                        return Err(FlowError::TurnBoundary(format!(
                            "步骤 ({turn}, {step}) 结束时没有活动步骤"
                        )));
                    }
                    Some(open) if open != (*turn, *step) => {
                        return Err(FlowError::TurnBoundary(format!(
                            "活动步骤 ({}, {}) 收到结束 ({turn}, {step})",
                            open.0, open.1
                        )));
                    }
                    Some(_) => {
                        // 正常 Agent 会在 StepEnded 前为每个合法声明写入结果，包括未知工具、
                        // 步前拒绝、取消和残参。空 id 与同批重复 id 是拒绝执行整批的故障证据，
                        // 本来就没有可唯一闭合的结果，继续豁免。
                        let missing = declared_calls
                            .iter()
                            .filter(|(id, count)| {
                                **count == 1
                                    && !id.trim().is_empty()
                                    && !answered_calls.contains(*id)
                            })
                            .map(|(id, _)| id.as_str())
                            .min();
                        if let Some(call_id) = missing {
                            return Err(FlowError::ToolBoundary(format!(
                                "步骤 ({turn}, {step}) 的工具调用 {call_id} 在闭步前尚未收到 ToolResult（序号 {}）",
                                record.seq
                            )));
                        }
                        active_step = None;
                        // 保留本步声明与结果集合到下一步开始，以便识别闭步后的迟到事件。
                        tool_scope_closed = true;
                    }
                },
                Event::Assistant { calls, stop, .. } => {
                    // 早期账本没有 step 生命周期；一旦使用 StepStarted，模型消息就
                    // 必须属于当前活动步骤，不能在 StepEnded / TurnEnded 后补写。
                    if step_lifecycle_seen && active_step.is_none() {
                        return Err(FlowError::TurnBoundary(format!(
                            "序号 {} 的 Assistant 出现在活动步骤之外（active_turn={active_turn:?}）",
                            record.seq
                        )));
                    }
                    if *stop != Stop::Aborted {
                        for call in calls {
                            *declared_calls.entry(call.id.clone()).or_insert(0) += 1;
                        }
                    }
                }
                Event::RuntimeContext { turn, .. } => {
                    // 写侧只在每轮首个主输入前落一次；未配置 runtime_context 时允许缺失。
                    if !runtime_context_turns.insert(*turn) {
                        return Err(FlowError::TurnBoundary(format!(
                            "turn {turn} 出现重复 RuntimeContext，每轮最多一次（序号 {}）",
                            record.seq
                        )));
                    }
                    // 运行时上下文随首个用户输入在步骤内写入，不能在闭步后补写。
                    if step_lifecycle_seen
                        && !matches!(active_step, Some((active_turn, _)) if active_turn == *turn)
                    {
                        return Err(FlowError::TurnBoundary(format!(
                            "序号 {} 的 RuntimeContext 引用 turn {turn}，但当前活动步骤为 {active_step:?}",
                            record.seq
                        )));
                    }
                }
                Event::InjectedContext { turn, .. } => {
                    // prepare_next_step 在 StepEnded 后、下一 StepStarted 前返回 notes。
                    // 它是下一步的准备消息，因此允许位于步骤间隙，但不能跨出当前
                    // 活动 turn；从未使用 StepStarted 的早期账本继续兼容。
                    if step_lifecycle_seen && active_turn != Some(*turn) {
                        return Err(FlowError::TurnBoundary(format!(
                            "序号 {} 的 InjectedContext 引用 turn {turn}，但当前活动 turn 为 {active_turn:?}",
                            record.seq
                        )));
                    }
                }
                Event::ToolCatalogChanged { turn, step, .. } => {
                    if step_lifecycle_seen && active_step != Some((*turn, *step)) {
                        return Err(FlowError::TurnBoundary(format!(
                            "序号 {} 的 ToolCatalogChanged 引用步骤 ({turn}, {step})，但当前活动步骤为 {active_step:?}",
                            record.seq
                        )));
                    }
                }
                Event::Compaction { up_to_seq, summary } => {
                    if summary.trim().is_empty() {
                        return Err(FlowError::CompactionBoundary(format!(
                            "序号 {} 的 Compaction 摘要不能为空白",
                            record.seq
                        )));
                    }
                    let target_index = records[..index]
                        .iter()
                        .position(|target| target.seq == *up_to_seq);
                    let Some(target_index) = target_index else {
                        let message = if *up_to_seq >= record.seq {
                            format!("up_to_seq={up_to_seq} 必须早于压缩事件 seq={}", record.seq)
                        } else {
                            format!("找不到 up_to_seq={up_to_seq} 对应的历史记录")
                        };
                        return Err(FlowError::CompactionBoundary(message));
                    };
                    // pi 的切点不落在 ToolResult 上。摘要已吞掉调用、却把首个保留的
                    // 对话消息留成工具结果，会让后续模型请求出现无调用的孤立结果。
                    let starts_with_orphan_result = records[target_index + 1..]
                        .iter()
                        .find_map(|following| match &following.event {
                            Event::ToolResult { .. } => Some(true),
                            Event::User(_)
                            | Event::UserParts { .. }
                            | Event::Assistant { .. }
                            | Event::RuntimeContext { .. }
                            | Event::InjectedContext { .. } => Some(false),
                            _ => None,
                        })
                        .unwrap_or(false);
                    if starts_with_orphan_result {
                        return Err(FlowError::CompactionBoundary(format!(
                            "up_to_seq={up_to_seq} 会把首个保留对话消息变成孤立 ToolResult"
                        )));
                    }
                    if let Some(previous) = latest_compaction_target {
                        if *up_to_seq <= previous {
                            return Err(FlowError::CompactionBoundary(format!(
                                "序号 {} 的检查点 up_to_seq={up_to_seq} 必须晚于上一检查点 {previous}",
                                record.seq
                            )));
                        }
                    }
                    latest_compaction_target = Some(*up_to_seq);
                }
                Event::ModelUsage { assistant_seq, .. } => {
                    let previous = index.checked_sub(1).and_then(|i| records.get(i));
                    let valid = previous.is_some_and(|previous| {
                        previous.seq == *assistant_seq
                            && matches!(&previous.event, Event::Assistant { .. })
                    });
                    if !valid {
                        return Err(FlowError::UsageBoundary(format!(
                            "序号 {} 的 ModelUsage 必须紧跟其 assistant_seq={assistant_seq} 的 Assistant，且每个 Assistant 至多一条用量",
                            record.seq
                        )));
                    }
                }
                Event::ToolStarted { call_id } | Event::ToolResult { call_id, .. } => {
                    if tool_scope_closed {
                        return Err(FlowError::ToolBoundary(format!(
                            "序号 {} 的工具事件 {call_id} 出现在步骤 / 轮次已结束之后",
                            record.seq
                        )));
                    }
                    if declared_calls.get(call_id) != Some(&1) {
                        return Err(FlowError::ToolBoundary(format!(
                            "序号 {} 的工具事件引用了当前步骤未唯一声明的 call_id {call_id}",
                            record.seq
                        )));
                    }
                    let is_started = matches!(&record.event, Event::ToolStarted { .. });
                    if is_started {
                        if answered_calls.contains(call_id) {
                            return Err(FlowError::ToolBoundary(format!(
                                "call_id {call_id} 已记录结果，不能再次 ToolStarted"
                            )));
                        }
                        if !started_calls.insert(call_id.clone()) {
                            return Err(FlowError::ToolBoundary(format!(
                                "call_id {call_id} 出现重复的 ToolStarted"
                            )));
                        }
                    } else if !answered_calls.insert(call_id.clone()) {
                        return Err(FlowError::ToolBoundary(format!(
                            "call_id {call_id} 出现重复的工具结果"
                        )));
                    }
                }
                Event::User(_) | Event::UserParts { .. } => {
                    // 主输入、steer 和步骤附加消息都在已打开步骤内入账。没有 step
                    // 字段的 User/UserParts 借此避免在闭步后被补进旧 turn；早期
                    // 完全没有 StepStarted 的账本仍按原格式重放。
                    if step_lifecycle_seen && active_step.is_none() {
                        return Err(FlowError::TurnBoundary(format!(
                            "序号 {} 的 User/UserParts 出现在活动步骤之外（active_turn={active_turn:?}）",
                            record.seq
                        )));
                    }
                    user_events.insert(record.seq, &record.event);
                    if let Some(turn) = active_turn {
                        user_turns.insert(record.seq, turn);
                    }
                }
                Event::Inbox(event) => {
                    if let InboxEvent::Submitted { id, draft } = event {
                        // Agent 从首次提交起就把同一 id 写入 UserInput；开步后
                        // record_claimed_input 靠它决定是否写 EntryLinked。缺失或
                        // 错号会让重开后的外部提交退化成无关联的内部 User。
                        if draft.input.flow_id != Some(*id) {
                            return Err(FlowError::Invalid(
                                *id,
                                format!(
                                    "Submitted 草稿的 flow_id 必须等于提交 id {id}，实际为 {:?}",
                                    draft.input.flow_id
                                ),
                            ));
                        }
                    }
                    let linked = match event {
                        InboxEvent::EntryLinked { id, entry_seq, .. } => Some((*id, *entry_seq)),
                        InboxEvent::Settled {
                            id,
                            entry_seq: Some(entry_seq),
                            ..
                        } => Some((*id, *entry_seq)),
                        _ => None,
                    };
                    if let Some((id, entry_seq)) = linked {
                        // User 与 EntryLinked 同批且 User 在前；恢复补结算也只能引用
                        // 已存在的 User。缺失通常意味着错行、损坏或旧实现关联错位。
                        let Some(user_event) = user_events.get(&entry_seq) else {
                            return Err(FlowError::Invalid(
                                id,
                                format!("关联的用户条目 {entry_seq} 不存在或不是 User/UserParts"),
                            ));
                        };
                        if let InboxEvent::EntryLinked {
                            turn: Some(declared_turn),
                            ..
                        } = event
                        {
                            if Some(*declared_turn) != active_turn {
                                return Err(FlowError::Invalid(
                                    id,
                                    format!(
                                        "EntryLinked 声明 turn {declared_turn}，但活动 turn 为 {active_turn:?}"
                                    ),
                                ));
                            }
                        }
                        if matches!(event, InboxEvent::EntryLinked { .. }) {
                            let user_turn = user_turns.get(&entry_seq);
                            if user_turn != active_turn.as_ref() {
                                return Err(FlowError::Invalid(
                                    id,
                                    format!(
                                        "用户条目 {entry_seq} 所属 turn {user_turn:?} 与关联时的活动 turn {active_turn:?} 不一致"
                                    ),
                                ));
                            }
                        }
                        if let Some(owner) = entry_owners.get(&entry_seq) {
                            if *owner != id {
                                return Err(FlowError::Invalid(
                                    id,
                                    format!(
                                        "用户条目 {entry_seq} 已关联提交 {owner}，不能重复关联到提交 {id}"
                                    ),
                                ));
                            }
                        } else {
                            entry_owners.insert(entry_seq, id);
                        }
                        if let Some(submission) = flow.submissions.get(&id) {
                            let input = &submission.draft.input;
                            let matches = match (*user_event, input.images.is_empty()) {
                                (Event::User(text), true) => text == &input.text,
                                (Event::UserParts { text, images }, false) => {
                                    text == &input.text && images == &input.images
                                }
                                _ => false,
                            };
                            if !matches {
                                return Err(FlowError::Invalid(
                                    id,
                                    format!("用户条目 {entry_seq} 与提交草稿的文本或图片不一致"),
                                ));
                            }
                        }
                    }
                    flow.apply_at(event, Some(record.ts_ms))?;
                }
                _ => {}
            }
        }
        Ok(flow)
    }

    /// 建立“用户入账序号 → 其所属 turn 最后一条非空助手文本”的只读映射。
    ///
    /// `Assistant` 事件本身不带 turn 号，但事件按全局序号追加，且
    /// `TurnStarted` 先于该轮任何 User 入账、`TurnEnded` 在轮末写入，因此用 turn
    /// 边界把同一轮内的所有 `User` / `UserParts` 序号映射到该轮最终助手文本。
    /// 同一批共享一次模型回复的多条提交（各自关联首条 User 序号）由此得到相同
    /// result，而不是按 request_id 伪造各自独立回答。
    ///
    /// 中止 / 失败轮若已流出半截文本也会进入映射；是否对外返回由上层按结算状态
    /// 决定（HTTP 宿主只对 answered/done 暴露）。未闭合的末轮同样参与，便于驱动
    /// 结束后的只读投影；调用方应自行确认其结算态。
    pub fn reply_text_by_user_seq(&self) -> HashMap<u64, String> {
        let mut out = HashMap::new();
        for range in self.turn_ranges() {
            let Some(text) = range.final_text(&self.records) else {
                continue;
            };
            for seq in range.user_seqs {
                out.insert(seq, text.clone());
            }
        }
        out
    }

    /// 建立指定“用户入账序号 → 所属 turn 历史”的只读映射，供宿主按需重放。
    ///
    /// 通过 `user_turn_start` 直接定位轮次起点，只向后读取命中的 turn，不扫描
    /// 无关旧轮；未闭合的末轮也包含。只复制 `wanted` 命中的 turn 记录，同一轮
    /// 多个 User 序号共享一个 `Arc<TurnHistory>`。返回原始记录而不是 HTTP JSON。
    pub fn turn_histories_for_user_seqs(
        &self,
        wanted: &HashSet<u64>,
    ) -> HashMap<u64, Arc<TurnHistory>> {
        let mut by_start: HashMap<usize, Vec<u64>> = HashMap::new();
        for seq in wanted {
            if let Some(start) = self.user_turn_start.get(seq) {
                by_start.entry(*start).or_default().push(*seq);
            }
        }

        let mut out = HashMap::new();
        for (start, matched) in by_start {
            let turn = match &self.records[start].event {
                Event::TurnStarted { turn } => *turn,
                _ => continue,
            };
            let history = Arc::new(
                TurnRange {
                    turn,
                    start,
                    end: self.turn_end_from(start),
                    user_seqs: Vec::new(),
                }
                .history(&self.records),
            );
            for seq in matched {
                out.insert(seq, history.clone());
            }
        }
        out
    }

    /// 从调用方在 `TurnStarted` 前记录的 `start` 位置构造刚结束 turn 的历史。
    /// 只复制这一轮记录，供轮末发布使用；不扫描或重建此前全部 turn。
    pub(crate) fn turn_history_from(&self, turn: u64, start: usize) -> TurnHistory {
        debug_assert!(matches!(
            self.records.get(start).map(|record| &record.event),
            Some(Event::TurnStarted { turn: started }) if *started == turn
        ));
        TurnRange {
            turn,
            start,
            end: self.records.len(),
            user_seqs: Vec::new(),
        }
        .history(&self.records)
    }

    fn turn_ranges(&self) -> Vec<TurnRange> {
        let mut out = Vec::new();
        let mut current: Option<TurnRange> = None;

        for (index, record) in self.records.iter().enumerate() {
            match &record.event {
                Event::TurnStarted { turn } => {
                    // 异常未闭合就开新一轮：先交出上一轮，不丢已入账事实。
                    if let Some(mut previous) = current.take() {
                        previous.end = index;
                        out.push(previous);
                    }
                    current = Some(TurnRange {
                        turn: *turn,
                        start: index,
                        end: index + 1,
                        user_seqs: Vec::new(),
                    });
                }
                Event::User(_) | Event::UserParts { .. } => {
                    if let Some(range) = current.as_mut() {
                        range.user_seqs.push(record.seq);
                    }
                }
                Event::TurnEnded { .. } => {
                    if let Some(mut range) = current.take() {
                        range.end = index + 1;
                        out.push(range);
                    }
                }
                _ => {}
            }
        }
        if let Some(mut range) = current.take() {
            range.end = self.records.len();
            out.push(range);
        }
        out
    }

    /// 由账本投影出当前上下文。若存在压缩检查点，最早的那个生效区间用摘要替代。
    pub fn project(&self) -> Vec<Msg> {
        self.project_inner(false, None)
    }

    /// 构造发给模型的历史。中止回复仍由 `project()` 保留给界面 / 账本读模型，
    /// 但整个 Assistant 不进入后续请求，避免半截 reasoning / 文本破坏厂商前缀配对。
    pub fn project_for_model(&self) -> Vec<Msg> {
        self.project_inner(true, None)
    }

    /// 只投影 `up_to_seq`（含）之前的记录，并应用当前账本中覆盖该前缀的最新压缩检查点。
    /// 检查点事件本身可能晚于 `up_to_seq` 落账，因此选择检查点时不要求其事件序号也不超过前缀。
    /// 供压缩器选择“当前轮之前”的摘要素材；不是跨轮 HTTP 分页接口。
    pub(crate) fn project_for_model_through(&self, up_to_seq: u64) -> Vec<Msg> {
        self.project_inner(true, Some(up_to_seq))
    }

    fn project_inner(&self, skip_aborted_assistant: bool, end_seq: Option<u64>) -> Vec<Msg> {
        let checkpoint = self.records.iter().rev().find_map(|r| match &r.event {
            Event::Compaction { up_to_seq, summary }
                if end_seq.is_none_or(|end| *up_to_seq <= end) =>
            {
                Some((*up_to_seq, summary.clone()))
            }
            Event::Compaction { .. } => None,
            _ => None,
        });

        // 流出中断的助手消息里，未派发的残片工具调用不进模型历史；
        // 对应结果（正常不会产生）也一并隐藏，避免出现没有请求配对的工具消息。
        let hidden_calls: HashSet<&str> = self
            .records
            .iter()
            .filter(|r| end_seq.is_none_or(|end| r.seq <= end))
            .filter_map(|r| match &r.event {
                Event::Assistant {
                    calls,
                    stop: Stop::Aborted,
                    ..
                } => Some(calls.iter().map(|c| c.id.as_str())),
                _ => None,
            })
            .flatten()
            .collect();

        let mut out = Vec::new();
        if let Some((up_to_seq, summary)) = checkpoint {
            out.push(Msg::Summary(summary));
            for r in &self.records {
                if end_seq.is_some_and(|end| r.seq > end) || r.seq <= up_to_seq {
                    continue;
                }
                Self::map_event(&r.event, &mut out, &hidden_calls, skip_aborted_assistant);
            }
        } else {
            for r in &self.records {
                if end_seq.is_some_and(|end| r.seq > end) {
                    continue;
                }
                Self::map_event(&r.event, &mut out, &hidden_calls, skip_aborted_assistant);
            }
        }
        out
    }

    fn map_event(
        event: &Event,
        out: &mut Vec<Msg>,
        hidden_calls: &HashSet<&str>,
        skip_aborted_assistant: bool,
    ) {
        match event {
            Event::User(text) => out.push(Msg::User(text.clone())),
            Event::UserParts { text, images } => out.push(Msg::UserParts {
                text: text.clone(),
                images: images.clone(),
            }),
            Event::RuntimeContext { text, .. } => out.push(Msg::Context(text.clone())),
            Event::InjectedContext { text, .. } => out.push(Msg::Context(text.clone())),
            Event::ToolCatalogChanged { added, removed, .. } => {
                let mut text = String::from("可用工具集已变更。");
                if !added.is_empty() {
                    text.push_str(&format!("新增：{}。", added.join(", ")));
                }
                if !removed.is_empty() {
                    text.push_str(&format!("移除：{}。", removed.join(", ")));
                }
                out.push(Msg::Context(text));
            }
            // 普通读模型保留中止文本但清空 calls，避免孤立工具请求；原始 calls 仍留在账本。
            // 发给模型时，上方分支跳过整个事件（包括 reasoning），不回放未完成轮次。
            Event::Assistant {
                text,
                calls,
                stop,
                reasoning,
            } => {
                if skip_aborted_assistant && *stop == Stop::Aborted {
                    return;
                }
                out.push(Msg::Assistant {
                    text: text.clone(),
                    calls: if *stop == Stop::Aborted {
                        Vec::new()
                    } else {
                        calls.clone()
                    },
                    // 普通读模型让思考块与中止正文一起保留；模型出站已在上方整体跳过。
                    reasoning: reasoning.clone(),
                });
            }
            Event::ToolResult {
                call_id,
                is_error,
                content,
            } => {
                if hidden_calls.contains(call_id.as_str()) {
                    return;
                }
                out.push(Msg::Tool {
                    call_id: call_id.clone(),
                    is_error: *is_error,
                    content: content.clone(),
                })
            }
            // 控制类事件不直接作为对话消息投影。
            Event::ToolStarted { .. }
            | Event::RetryScheduled { .. }
            | Event::TurnStarted { .. }
            | Event::TurnEnded { .. }
            | Event::StepStarted { .. }
            | Event::StepEnded { .. }
            | Event::StepCheckpoint(_)
            | Event::Compaction { .. }
            | Event::ModelUsage { .. }
            | Event::Inbox(_)
            | Event::RunState(_) => {}
        }
    }
}

/// 返回以换行闭合的完整前缀长度。末尾若不是换行，最后一行视为未闭合的撕裂写入，
/// 回退到最后一个换行之后；整个文件没有换行时返回 0（全部是未完成尾行）。
fn complete_prefix_len(bytes: &[u8]) -> usize {
    if bytes.is_empty() || bytes[bytes.len() - 1] == b'\n' {
        return bytes.len();
    }
    bytes
        .iter()
        .rposition(|b| *b == b'\n')
        .map(|i| i + 1)
        .unwrap_or(0)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ledger_tool_call(id: &str) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            name: "echo".to_string(),
            arguments: "{}".to_string(),
            thought_signature: None,
        }
    }

    #[test]
    fn user_parts_projects_to_message_with_images() {
        let event = Event::UserParts {
            text: "看图".into(),
            images: vec![ImagePart::new("QUJD", "image/png")],
        };
        let mut out = Vec::new();
        Ledger::map_event(&event, &mut out, &HashSet::new(), false);
        assert_eq!(
            out[0],
            Msg::UserParts {
                text: "看图".into(),
                images: vec![ImagePart::new("QUJD", "image/png")],
            }
        );
    }

    #[test]
    fn user_parts_json_roundtrip_and_legacy_user_still_reads() {
        let event = Event::UserParts {
            text: "看图".into(),
            images: vec![ImagePart::new("QUJD", "image/png")],
        };
        let json = serde_json::to_string(&event).unwrap();
        let back: Event = serde_json::from_str(&json).unwrap();
        assert_eq!(back, event);

        // 旧账本的纯字符串用户事件仍可反序列化。
        let legacy: Event = serde_json::from_str(r#"{"User":"你好"}"#).unwrap();
        assert_eq!(legacy, Event::User("你好".into()));

        // 缺 images 字段的 UserParts 按空图片读取（向前兼容）。
        let minimal: Event = serde_json::from_str(r#"{"UserParts":{"text":"无图"}}"#).unwrap();
        assert_eq!(
            minimal,
            Event::UserParts {
                text: "无图".into(),
                images: vec![]
            }
        );
    }

    fn temp_journal(tag: &str) -> std::path::PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "fasti-ledger-{}-{nanos}-{tag}.jsonl",
            std::process::id()
        ));
        let _ = fs::remove_file(&path);
        path
    }

    #[test]
    fn file_ledger_is_exclusively_locked_until_drop() {
        let path = temp_journal("exclusive-lock");
        let first = Ledger::open(&path, "first").unwrap();
        let error = Ledger::open(&path, "second").unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
        assert!(error.to_string().contains("独占锁定"), "{error}");

        drop(first);
        let reopened = Ledger::open(&path, "reopened").unwrap();
        assert_eq!(reopened.next_seq(), 0);
        drop(reopened);

        let mut lock_path = path.into_os_string();
        lock_path.push(".lock");
        let _ = fs::remove_file(lock_path);
    }

    #[test]
    fn record_timestamp_is_retained_by_writable_and_readonly_reopen() {
        let path = temp_journal("record-timestamp");
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            ledger.append(Event::User("时间".into()));
        }
        let line: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let expected = line["ts_ms"].as_u64().expect("信封应含 u64 ts_ms");
        assert!(expected > 0);

        let reopened = Ledger::open(&path, "recovery").unwrap();
        assert_eq!(reopened.records()[0].ts_ms, expected);
        drop(reopened);
        let viewer = Ledger::open_readonly(&path).unwrap();
        assert_eq!(viewer.records()[0].ts_ms, expected);
        drop(viewer);

        let _ = fs::remove_file(&path);
        let mut lock_path = path.into_os_string();
        lock_path.push(".lock");
        let _ = fs::remove_file(lock_path);
    }

    #[test]
    fn model_usage_survives_reopen_without_entering_message_projection() {
        let path = temp_journal("model-usage");
        let mut ledger = Ledger::open(&path, "writer").unwrap();
        let assistant_seq = ledger
            .try_append(Event::Assistant {
                text: Some("回答".into()),
                calls: Vec::new(),
                stop: Stop::Completed,
                reasoning: Vec::new(),
            })
            .unwrap();
        ledger
            .try_append(Event::ModelUsage {
                assistant_seq,
                usage: Usage {
                    input_tokens: 11,
                    output_tokens: 7,
                    ..Usage::default()
                },
            })
            .unwrap();
        drop(ledger);

        let reopened = Ledger::open(&path, "reader").unwrap();
        assert!(reopened.records().iter().any(|record| matches!(
            &record.event,
            Event::ModelUsage { assistant_seq: actual, usage }
                if *actual == assistant_seq && usage.input_tokens == 11 && usage.output_tokens == 7
        )));
        assert_eq!(reopened.project().len(), 1);
        assert!(matches!(reopened.project()[0], Msg::Assistant { .. }));
        drop(reopened);

        let mut lock_path = path.clone().into_os_string();
        lock_path.push(".lock");
        let _ = fs::remove_file(path);
        let _ = fs::remove_file(lock_path);
    }

    #[test]
    fn model_usage_must_immediately_follow_its_assistant() {
        let usage = Usage {
            input_tokens: 11,
            output_tokens: 7,
            ..Usage::default()
        };

        let mut separated = Ledger::default();
        let assistant_seq = separated.append(Event::Assistant {
            text: Some("回答".into()),
            calls: Vec::new(),
            stop: Stop::Completed,
            reasoning: Vec::new(),
        });
        separated.append(Event::User("插在中间的记录".into()));
        separated.append(Event::ModelUsage {
            assistant_seq,
            usage: usage.clone(),
        });
        let error = separated.inbox_flow().unwrap_err();
        assert!(error.to_string().contains("必须紧跟"), "{error}");

        let mut duplicate = Ledger::default();
        let assistant_seq = duplicate.append(Event::Assistant {
            text: Some("回答".into()),
            calls: Vec::new(),
            stop: Stop::Completed,
            reasoning: Vec::new(),
        });
        for _ in 0..2 {
            duplicate.append(Event::ModelUsage {
                assistant_seq,
                usage: usage.clone(),
            });
        }
        let error = duplicate.inbox_flow().unwrap_err();
        assert!(error.to_string().contains("必须紧跟"), "{error}");
    }

    #[test]
    fn compaction_summary_must_not_be_blank_on_write_or_replay() {
        let mut ledger = Ledger::default();
        ledger.append(Event::TurnStarted { turn: 1 });
        let error = ledger
            .try_append(Event::Compaction {
                up_to_seq: 0,
                summary: " \n\t".into(),
            })
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("摘要不能为空白"), "{error}");
        assert_eq!(ledger.records().len(), 1, "非法检查点不得写入或分配序号");

        let mut records = ledger.records().to_vec();
        records.push(Record {
            seq: 1,
            ts_ms: 0,
            event: Event::Compaction {
                up_to_seq: 0,
                summary: String::new(),
            },
        });
        let error = Ledger::fold_inbox_records(&records).unwrap_err();
        assert!(error.to_string().contains("摘要不能为空白"), "{error}");
    }

    #[test]
    fn compaction_target_must_reference_an_earlier_record() {
        let mut missing = Ledger::default();
        missing.append(Event::TurnStarted { turn: 1 });
        missing.append(Event::Compaction {
            up_to_seq: 999,
            summary: "不存在的前缀".into(),
        });
        let error = missing.inbox_flow().unwrap_err();
        assert!(error.to_string().contains("up_to_seq=999"), "{error}");

        let mut self_reference = Ledger::default();
        self_reference.append(Event::Compaction {
            up_to_seq: 0,
            summary: "指向自己".into(),
        });
        let error = self_reference.inbox_flow().unwrap_err();
        assert!(error.to_string().contains("必须早于压缩事件"), "{error}");
    }

    #[test]
    fn compaction_cutoff_cannot_orphan_tool_results() {
        let mut valid = Ledger::default();
        valid.append(Event::TurnStarted { turn: 1 });
        valid.append(Event::User("旧任务".into()));
        valid.append(Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Completed,
        });
        valid.append(Event::TurnStarted { turn: 2 });
        valid.append(Event::Compaction {
            up_to_seq: 2,
            summary: "保留完整旧轮".into(),
        });
        valid.inbox_flow().unwrap();

        let mut orphan = Ledger::default();
        orphan.append(Event::TurnStarted { turn: 1 });
        orphan.append(Event::StepStarted { turn: 1, step: 1 });
        let assistant_seq = orphan.append(Event::Assistant {
            text: None,
            calls: vec![ledger_tool_call("call-1")],
            stop: Stop::ToolCalls,
            reasoning: Vec::new(),
        });
        orphan.append(Event::Compaction {
            up_to_seq: assistant_seq,
            summary: "把调用摘要掉，却留下工具结果".into(),
        });
        orphan.append(Event::ToolResult {
            call_id: "call-1".into(),
            is_error: false,
            content: "孤立结果".into(),
        });
        let error = orphan.inbox_flow().unwrap_err();
        assert!(error.to_string().contains("孤立 ToolResult"), "{error}");
    }

    #[test]
    fn compaction_checkpoints_must_advance() {
        let mut advancing = Ledger::default();
        for (turn, text) in [(1, "第一轮"), (2, "第二轮")] {
            advancing.append(Event::TurnStarted { turn });
            advancing.append(Event::User(text.into()));
            advancing.append(Event::TurnEnded {
                turn,
                reason: TurnEnd::Completed,
            });
            let target = advancing.records().len() as u64 - 1;
            advancing.append(Event::Compaction {
                up_to_seq: target,
                summary: format!("压缩第 {turn} 轮"),
            });
        }
        advancing.inbox_flow().unwrap();

        let mut repeated = Ledger::default();
        repeated.append(Event::TurnStarted { turn: 1 });
        repeated.append(Event::User("旧任务".into()));
        repeated.append(Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Completed,
        });
        repeated.append(Event::Compaction {
            up_to_seq: 2,
            summary: "第一次".into(),
        });
        repeated.append(Event::Compaction {
            up_to_seq: 2,
            summary: "重复同一前缀".into(),
        });
        let error = repeated.inbox_flow().unwrap_err();
        assert!(error.to_string().contains("必须晚于上一检查点"), "{error}");

        let mut regressing = Ledger::default();
        for turn in [1, 2] {
            regressing.append(Event::TurnStarted { turn });
            regressing.append(Event::User(format!("第 {turn} 轮")));
            regressing.append(Event::TurnEnded {
                turn,
                reason: TurnEnd::Completed,
            });
        }
        regressing.append(Event::Compaction {
            up_to_seq: 5,
            summary: "较新的检查点".into(),
        });
        regressing.append(Event::Compaction {
            up_to_seq: 2,
            summary: "倒退的检查点".into(),
        });
        let error = regressing.inbox_flow().unwrap_err();
        assert!(error.to_string().contains("必须晚于上一检查点"), "{error}");
    }

    #[test]
    fn readonly_snapshot_coexists_with_writer_and_rejects_append() {
        let path = temp_journal("readonly-live");
        let mut lock_path = path.clone().into_os_string();
        lock_path.push(".lock");

        let missing = Ledger::open_readonly(&path).unwrap_err();
        assert_eq!(missing.kind(), std::io::ErrorKind::NotFound);
        assert!(!path.exists(), "只读打开不得创建账本");
        assert!(
            !std::path::Path::new(&lock_path).exists(),
            "只读打开不得创建锁文件"
        );

        let mut writer = Ledger::open(&path, "writer").unwrap();
        writer.append(Event::User("一".into()));
        let mut viewer = Ledger::open_readonly(&path).unwrap();
        assert_eq!(viewer.records().len(), 1);
        assert_eq!(viewer.next_seq(), 1);
        let denied = viewer.try_append(Event::User("只读".into())).unwrap_err();
        assert_eq!(denied.kind(), std::io::ErrorKind::PermissionDenied);

        writer.append(Event::User("二".into()));
        assert_eq!(writer.records().len(), 2);
        drop(viewer);
        drop(writer);

        let _ = fs::remove_file(&path);
        let _ = fs::remove_file(lock_path);
    }

    #[test]
    fn readonly_snapshot_ignores_but_does_not_repair_torn_tail() {
        let path = temp_journal("readonly-torn");
        let mut lock_path = path.clone().into_os_string();
        lock_path.push(".lock");
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            ledger.append(Event::User("完整".into()));
        }
        let _ = fs::remove_file(&lock_path);
        {
            let mut file = OpenOptions::new().append(true).open(&path).unwrap();
            file.write_all(br#"{"v":1,"seq":1,"event":{"User":"torn"#)
                .unwrap();
        }
        let before = fs::read(&path).unwrap();

        let viewer = Ledger::open_readonly(&path).unwrap();
        assert_eq!(viewer.records().len(), 1);
        assert_eq!(viewer.next_seq(), 1);
        assert_eq!(fs::read(&path).unwrap(), before, "只读检查不得截断尾行");
        assert!(!std::path::Path::new(&lock_path).exists());

        drop(viewer);
        let _ = fs::remove_file(&path);
        let _ = fs::remove_file(lock_path);
    }

    #[test]
    fn reopened_journal_rejects_non_increasing_sequence() {
        let path = temp_journal("duplicate-seq");
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            ledger.append(Event::User("一".into()));
            ledger.append(Event::User("二".into()));
        }

        let text = fs::read_to_string(&path).unwrap();
        let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
        let first: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
        let mut second: serde_json::Value = serde_json::from_str(&lines[1]).unwrap();
        second["seq"] = first["seq"].clone();
        lines[1] = serde_json::to_string(&second).unwrap();
        fs::write(&path, format!("{}\n", lines.join("\n"))).unwrap();

        let error = Ledger::open(&path, "recovery").unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("严格大于"), "{error}");

        let _ = fs::remove_file(&path);
        let mut lock_path = path.into_os_string();
        lock_path.push(".lock");
        let _ = fs::remove_file(lock_path);
    }

    #[test]
    fn append_at_sequence_exhaustion_returns_error_without_overflow() {
        let path = temp_journal("sequence-exhaustion");
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            ledger.append(Event::User("旧记录".into()));
        }
        let mut line: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        line["seq"] = serde_json::json!(u64::MAX - 1);
        fs::write(
            &path,
            format!("{}\n", serde_json::to_string(&line).unwrap()),
        )
        .unwrap();
        let before = fs::read(&path).unwrap();

        let mut ledger = Ledger::open(&path, "recovery").unwrap();
        assert_eq!(ledger.next_seq(), u64::MAX);
        let error = ledger
            .try_append(Event::User("无法分配序号".into()))
            .unwrap_err();
        assert!(error.to_string().contains("序号空间已耗尽"), "{error}");
        assert_eq!(fs::read(&path).unwrap(), before, "不得写出回绕后的序号");

        drop(ledger);
        let reopened = Ledger::open(&path, "inspect").unwrap();
        assert_eq!(reopened.records().len(), 1);
        assert_eq!(reopened.next_seq(), u64::MAX);

        drop(reopened);
        let _ = fs::remove_file(&path);
        let mut lock_path = path.into_os_string();
        lock_path.push(".lock");
        let _ = fs::remove_file(lock_path);
    }

    #[test]
    fn reopened_journal_rejects_unsupported_format_version_in_any_complete_line() {
        let path = temp_journal("unsupported-version");
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            ledger.append(Event::User("一".into()));
            ledger.append(Event::User("二".into()));
        }

        let text = fs::read_to_string(&path).unwrap();
        let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
        let mut second: serde_json::Value = serde_json::from_str(&lines[1]).unwrap();
        second["v"] = serde_json::json!(JOURNAL_VERSION + 1);
        lines[1] = serde_json::to_string(&second).unwrap();
        let rewritten = format!("{}\n", lines.join("\n"));
        fs::write(&path, &rewritten).unwrap();

        let error = Ledger::open(&path, "recovery").unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("第 2 行格式版本 2"), "{error}");
        assert!(error.to_string().contains("当前仅支持 1"), "{error}");
        assert_eq!(fs::read_to_string(&path).unwrap(), rewritten);

        let readonly_error = Ledger::open_readonly(&path).unwrap_err();
        assert_eq!(readonly_error.kind(), std::io::ErrorKind::InvalidData);
        assert!(
            readonly_error.to_string().contains("格式版本 2"),
            "{readonly_error}"
        );

        let _ = fs::remove_file(&path);
        let mut lock_path = path.into_os_string();
        lock_path.push(".lock");
        let _ = fs::remove_file(lock_path);
    }

    #[test]
    fn invalid_complete_lines_are_rejected_before_torn_tail_repair() {
        for corruption in ["malformed", "version", "sequence", "inbox"] {
            let path = temp_journal(&format!("{corruption}-before-repair"));
            {
                let mut ledger = Ledger::open(&path, "writer").unwrap();
                ledger.append(Event::User("一".into()));
                if corruption == "inbox" {
                    ledger.append(Event::Inbox(crate::inbox_flow::InboxEvent::Claimed {
                        ids: vec![999],
                    }));
                } else {
                    ledger.append(Event::User("二".into()));
                }
            }

            let text = fs::read_to_string(&path).unwrap();
            let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
            let first: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
            if corruption == "malformed" {
                lines[1] = "{not-json".into();
            } else {
                let mut second: serde_json::Value = serde_json::from_str(&lines[1]).unwrap();
                if corruption == "version" {
                    second["v"] = serde_json::json!(JOURNAL_VERSION + 1);
                } else if corruption == "sequence" {
                    second["seq"] = first["seq"].clone();
                }
                // inbox 分支保留合法 JSON / 版本 / 序号，但 Claimed 引用不存在的 id。
                lines[1] = serde_json::to_string(&second).unwrap();
            }

            let mut original = format!("{}\n", lines.join("\n")).into_bytes();
            original.extend_from_slice(br#"{"v":1,"seq":2,"event":{"User":"half"#);
            fs::write(&path, &original).unwrap();

            let error = Ledger::open(&path, "recovery").unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
            if corruption == "inbox" {
                assert!(error.to_string().contains("999"), "{error}");
            }
            assert_eq!(
                fs::read(&path).unwrap(),
                original,
                "{corruption} 完整行非法时不得先截断撕裂尾行"
            );

            let _ = fs::remove_file(&path);
            let mut lock_path = path.into_os_string();
            lock_path.push(".lock");
            let _ = fs::remove_file(lock_path);
        }
    }

    #[test]
    fn torn_unterminated_tail_is_truncated_and_journal_continues() {
        let path = temp_journal("torn");
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            ledger.append(Event::User("一".into()));
            ledger.append(Event::User("二".into()));
        }
        // 崩溃在最后一行的换行 / flush 完成前：追加一段没有换行的残缺 JSON。
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            use std::io::Write;
            f.write_all(br#"{"v":1,"seq":2,"event":{"User":"half"#)
                .unwrap();
        }

        let mut recovered = Ledger::open(&path, "recovery").unwrap();
        assert_eq!(recovered.records().len(), 2);
        assert_eq!(recovered.records()[0].seq, 0);
        assert_eq!(recovered.records()[1].seq, 1);

        // 截断后续号从 2 继续，新行完整可解析。
        let seq = recovered.append(Event::User("三".into()));
        assert_eq!(seq, 2);
        drop(recovered);

        let text = fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3);
        for line in &lines {
            serde_json::from_str::<JournalLine<Event>>(line).unwrap();
        }
        assert!(lines[2].contains("三"));
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn append_batch_assigns_consecutive_seqs_and_reopens_all_lines() {
        let path = temp_journal("batch");
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            let seqs =
                ledger.append_batch(vec![Event::User("一".into()), Event::User("二".into())]);
            assert_eq!(seqs, vec![0, 1]);
            assert_eq!(ledger.records().len(), 2);
        }

        let reopened = Ledger::open(&path, "recovery").unwrap();
        assert_eq!(reopened.records().len(), 2);
        assert_eq!(reopened.records()[0].seq, 0);
        assert_eq!(reopened.records()[1].seq, 1);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn failed_batch_with_complete_first_line_and_torn_second_recovers_only_complete_prefix() {
        let path = temp_journal("partial-batch");
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            ledger.append(Event::User("已提交".into()));
            ledger.sink.as_mut().unwrap().get_mut().fail_next = Some(JournalFailure::PartialWrite);

            let error = ledger
                .try_append_batch(vec![
                    Event::User("第一批可能已落盘".into()),
                    Event::User("第二批只剩前缀".into()),
                ])
                .unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::Other);
            assert_eq!(ledger.records().len(), 1);
            assert_eq!(
                ledger.poison_kind(),
                Some(std::io::ErrorKind::Other),
                "失败批次不得发布到内存读模型"
            );
            assert!(ledger.try_append(Event::User("拒绝".into())).is_err());
            assert_eq!(ledger.records().len(), 1);
        }

        let bytes = fs::read(&path).unwrap();
        assert_eq!(bytes.iter().filter(|byte| **byte == b'\n').count(), 2);
        assert!(!bytes.ends_with(b"\n"), "第二条应是无换行的撕裂尾行");

        let mut recovered = Ledger::open(&path, "recovery").unwrap();
        assert_eq!(recovered.records().len(), 2);
        assert_eq!(recovered.records()[0].seq, 0);
        assert_eq!(recovered.records()[1].seq, 1);
        assert!(matches!(
            &recovered.records()[1].event,
            Event::User(text) if text == "第一批可能已落盘"
        ));
        assert_eq!(recovered.next_seq(), 2);
        assert_eq!(recovered.append(Event::User("重启后继续".into())), 2);
        drop(recovered);

        let text = fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().count(), 3);
        assert!(!text.contains("第二批只剩前缀"));
        for line in text.lines() {
            serde_json::from_str::<JournalLine<Event>>(line).unwrap();
        }

        let _ = fs::remove_file(&path);
        let mut lock_path = path.into_os_string();
        lock_path.push(".lock");
        let _ = fs::remove_file(lock_path);
    }

    #[test]
    fn flush_and_sync_failures_poison_instance_but_complete_lines_reopen() {
        for (failure, tag) in [
            (JournalFailure::Flush, "flush-failure"),
            (JournalFailure::Sync, "sync-failure"),
        ] {
            let path = temp_journal(tag);
            {
                let mut ledger = Ledger::open(&path, "writer").unwrap();
                ledger.append(Event::User("旧记录".into()));
                ledger.sink.as_mut().unwrap().get_mut().fail_next = Some(failure);

                let error = ledger
                    .try_append_batch(vec![
                        Event::User("新记录一".into()),
                        Event::User("新记录二".into()),
                    ])
                    .unwrap_err();
                assert_eq!(error.kind(), std::io::ErrorKind::Other, "{tag}");
                assert_eq!(ledger.records().len(), 1, "{tag}");
                assert_eq!(
                    ledger.poison_kind(),
                    Some(std::io::ErrorKind::Other),
                    "{tag} 必须毒化"
                );
                assert!(ledger.try_append(Event::User("拒绝".into())).is_err());
                assert_eq!(ledger.records().len(), 1, "{tag}");
            }

            let bytes = fs::read(&path).unwrap();
            assert!(bytes.ends_with(b"\n"), "{tag} 已写完所有行");
            assert_eq!(bytes.iter().filter(|byte| **byte == b'\n').count(), 3);

            let mut recovered = Ledger::open(&path, "recovery").unwrap();
            assert_eq!(recovered.records().len(), 3, "{tag}");
            assert_eq!(recovered.next_seq(), 3, "{tag}");
            assert_eq!(recovered.append(Event::User("重开后".into())), 3);
            drop(recovered);

            let text = fs::read_to_string(&path).unwrap();
            assert_eq!(text.lines().count(), 4, "{tag}");
            for line in text.lines() {
                serde_json::from_str::<JournalLine<Event>>(line).unwrap();
            }

            let _ = fs::remove_file(&path);
            let mut lock_path = path.into_os_string();
            lock_path.push(".lock");
            let _ = fs::remove_file(lock_path);
        }
    }

    #[test]
    fn file_without_any_newline_resets_to_empty_prefix() {
        let path = temp_journal("only-torn");
        fs::write(&path, br#"{"v":1,"seq":0"#).unwrap();

        let mut ledger = Ledger::open(&path, "recovery").unwrap();
        assert!(ledger.records().is_empty());
        assert_eq!(ledger.append(Event::User("新".into())), 0);
        drop(ledger);

        let lines: Vec<String> = fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(lines.len(), 1);
        assert!(lines[0].contains("新"));
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn corrupt_closed_line_fails_closed_instead_of_truncation() {
        let path = temp_journal("corrupt");
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            ledger.append(Event::User("好".into()));
        }
        // 已用换行闭合但内容损坏：不是撕裂尾行，必须报错而不是静默丢弃。
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            use std::io::Write;
            f.write_all(b"this-is-not-json-but-terminated\n").unwrap();
        }

        let err = Ledger::open(&path, "recovery").unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn inbox_events_persist_replay_and_stay_out_of_dialog_projection() {
        use crate::inbox_flow::{FlowStatus, InboxEvent};
        use crate::store::{NewSubmission, QueueMode, SettleOutcome};

        let path = temp_journal("inbox");
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            let mut follow = NewSubmission::user_text_for_submission(1, "t1", "后续");
            follow.mode = QueueMode::FollowUp;
            let mut steer = NewSubmission::user_text_for_submission(2, "s1", "插队");
            steer.mode = QueueMode::Steer;

            ledger.append(Event::Inbox(InboxEvent::Submitted {
                id: 1,
                draft: follow,
            }));
            ledger.append(Event::Inbox(InboxEvent::Submitted {
                id: 2,
                draft: steer,
            }));
            ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![2] }));
            ledger.append(Event::Inbox(InboxEvent::StepOpened));
            ledger.append(Event::Inbox(InboxEvent::Settled {
                id: 2,
                outcome: SettleOutcome::Done,
                entry_seq: None,
            }));
        }

        let mut reopened = Ledger::open(&path, "recovery").unwrap();
        let flow = reopened.inbox_flow().unwrap();
        assert_eq!(flow.turn, vec![1]);
        assert!(flow.step.is_empty());
        assert!(matches!(
            flow.submissions[&2].status,
            FlowStatus::Settled(SettleOutcome::Done)
        ));
        // 收件箱控制事件不产生给模型的对话消息。
        assert!(reopened.project().is_empty());

        // 重开后追加同 id、同 request_id 的重复事件，fold 按幂等重放忽略。
        reopened.append(Event::Inbox(InboxEvent::Submitted {
            id: 1,
            draft: NewSubmission::user_text_for_submission(1, "t1", "重复"),
        }));
        let flow = reopened.inbox_flow().unwrap();
        assert_eq!(flow.turn, vec![1]);
        assert_eq!(flow.submissions.len(), 2);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn submitted_draft_must_carry_its_own_flow_id() {
        use crate::inbox_flow::{FlowError, InboxEvent};
        use crate::store::NewSubmission;

        for flow_id in [None, Some(99)] {
            let mut ledger = Ledger::default();
            let mut draft = NewSubmission::user_text("request-a", "第一条");
            draft.input.flow_id = flow_id;
            ledger.append(Event::Inbox(InboxEvent::Submitted { id: 1, draft }));

            let error = ledger.inbox_flow().unwrap_err();
            assert!(matches!(error, FlowError::Invalid(1, _)), "{error:?}");
            assert!(error.to_string().contains("flow_id"), "{error}");
        }

        let mut ledger = Ledger::default();
        let draft = NewSubmission::user_text_for_submission(1, "request-a", "第一条");
        ledger.append(Event::Inbox(InboxEvent::Submitted { id: 1, draft }));
        assert!(ledger.inbox_flow().is_ok());
    }

    #[test]
    fn duplicate_submission_id_with_new_request_is_rejected_during_replay() {
        use crate::inbox_flow::{FlowError, InboxEvent};
        use crate::store::NewSubmission;

        let path = temp_journal("duplicate-submission-id");
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            ledger.append(Event::Inbox(InboxEvent::Submitted {
                id: 1,
                draft: NewSubmission::user_text_for_submission(1, "request-a", "第一条"),
            }));
            ledger.append(Event::Inbox(InboxEvent::Submitted {
                id: 1,
                draft: NewSubmission::user_text_for_submission(1, "request-b", "复用同一提交 id"),
            }));
        }

        let reopened = Ledger::open(&path, "recovery").unwrap();
        let error = reopened.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::Invalid(1, _)), "{error:?}");
        assert!(error.to_string().contains("提交 id 已存在"), "{error}");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn same_request_id_with_a_new_submission_id_is_rejected_during_replay() {
        use crate::inbox_flow::{FlowError, InboxEvent};
        use crate::store::NewSubmission;

        let path = temp_journal("duplicate-request-id");
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            ledger.append(Event::Inbox(InboxEvent::Submitted {
                id: 1,
                draft: NewSubmission::user_text_for_submission(1, "request-a", "第一条"),
            }));
            ledger.append(Event::Inbox(InboxEvent::Submitted {
                id: 2,
                draft: NewSubmission::user_text_for_submission(2, "request-a", "换号重试"),
            }));
        }

        let reopened = Ledger::open(&path, "recovery").unwrap();
        let error = reopened.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::Invalid(2, _)), "{error:?}");
        assert!(error.to_string().contains("已绑定提交 1"), "{error}");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn entry_links_and_settlements_reject_missing_user_entries() {
        use crate::inbox_flow::{FlowError, InboxEvent};
        use crate::store::{NewSubmission, SettleOutcome};

        for settle_only in [false, true] {
            let mut ledger = Ledger::default();
            ledger.append(Event::Inbox(InboxEvent::Submitted {
                id: 1,
                draft: NewSubmission::user_text_for_submission(1, "request-a", "第一条"),
            }));
            ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![1] }));
            ledger.append(Event::Inbox(InboxEvent::StepOpened));
            if settle_only {
                ledger.append(Event::Inbox(InboxEvent::Settled {
                    id: 1,
                    outcome: SettleOutcome::Done,
                    entry_seq: Some(999),
                }));
            } else {
                ledger.append(Event::Inbox(InboxEvent::EntryLinked {
                    id: 1,
                    entry_seq: 999,
                    turn: None,
                }));
            }

            let error = ledger.inbox_flow().unwrap_err();
            assert!(
                matches!(error, FlowError::Invalid(1, _)),
                "settle_only={settle_only}: {error:?}"
            );
            assert!(
                error.to_string().contains("不存在或不是 User/UserParts"),
                "{error}"
            );
        }
    }

    #[test]
    fn user_entry_cannot_be_linked_to_two_submissions() {
        use crate::inbox_flow::{FlowError, InboxEvent};
        use crate::store::NewSubmission;

        let mut ledger = Ledger::default();
        for (id, request_id) in [(1, "request-a"), (2, "request-b")] {
            ledger.append(Event::Inbox(InboxEvent::Submitted {
                id,
                draft: NewSubmission::user_text_for_submission(id, request_id, "只能属于一个提交"),
            }));
        }
        ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![1, 2] }));
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::Inbox(InboxEvent::StepOpened));
        let user_seq = ledger.append(Event::User("只能属于一个提交".into()));
        for id in [1, 2] {
            ledger.append(Event::Inbox(InboxEvent::EntryLinked {
                id,
                entry_seq: user_seq,
                turn: None,
            }));
        }

        let error = ledger.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::Invalid(2, _)), "{error:?}");
        assert!(error.to_string().contains("已关联提交 1"), "{error}");
    }

    #[test]
    fn linked_user_must_match_submission_draft_text_and_images() {
        use crate::inbox_flow::{FlowError, InboxEvent};
        use crate::store::NewSubmission;
        use crate::types::ImagePart;

        for with_images in [false, true] {
            for corrupt in [false, true] {
                let mut ledger = Ledger::default();
                let mut draft = NewSubmission::user_text_for_submission(1, "request-a", "原始提交");
                let images = vec![ImagePart::new("aW1n", "image/png")];
                if with_images {
                    draft.input.images = images.clone();
                }
                ledger.append(Event::Inbox(InboxEvent::Submitted { id: 1, draft }));
                ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![1] }));
                ledger.append(Event::TurnStarted { turn: 1 });
                ledger.append(Event::Inbox(InboxEvent::StepOpened));

                let text = if corrupt {
                    "被替换的用户内容"
                } else {
                    "原始提交"
                };
                let actual_images = if corrupt && with_images {
                    vec![ImagePart::new("b3RoZXI=", "image/jpeg")]
                } else if with_images {
                    images.clone()
                } else {
                    Vec::new()
                };
                let user_seq = if actual_images.is_empty() {
                    ledger.append(Event::User(text.into()))
                } else {
                    ledger.append(Event::UserParts {
                        text: text.into(),
                        images: actual_images,
                    })
                };
                ledger.append(Event::Inbox(InboxEvent::EntryLinked {
                    id: 1,
                    entry_seq: user_seq,
                    turn: None,
                }));

                let result = ledger.inbox_flow();
                if corrupt {
                    let error = result.unwrap_err();
                    assert!(matches!(error, FlowError::Invalid(1, _)), "{error:?}");
                    assert!(error.to_string().contains("文本或图片"), "{error}");
                } else {
                    assert!(result.is_ok(), "with_images={with_images}: {result:?}");
                }
            }
        }
    }

    #[test]
    fn entry_link_declared_turn_must_match_active_turn() {
        use crate::inbox_flow::{FlowError, InboxEvent};
        use crate::store::NewSubmission;

        let mut ledger = Ledger::default();
        ledger.append(Event::Inbox(InboxEvent::Submitted {
            id: 1,
            draft: NewSubmission::user_text_for_submission(1, "request-a", "第一条"),
        }));
        ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![1] }));
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::Inbox(InboxEvent::StepOpened));
        let user_seq = ledger.append(Event::User("第一条".into()));
        ledger.append(Event::Inbox(InboxEvent::EntryLinked {
            id: 1,
            entry_seq: user_seq,
            turn: Some(2),
        }));

        let error = ledger.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::Invalid(1, _)), "{error:?}");
        assert!(error.to_string().contains("声明 turn 2"), "{error}");
    }

    #[test]
    fn entry_link_must_reference_user_from_same_active_turn() {
        use crate::inbox_flow::{FlowError, InboxEvent};
        use crate::store::NewSubmission;

        let mut ledger = Ledger::default();
        ledger.append(Event::TurnStarted { turn: 1 });
        let old_user_seq = ledger.append(Event::User("上一轮内部输入".into()));
        ledger.append(Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Completed,
        });

        ledger.append(Event::Inbox(InboxEvent::Submitted {
            id: 1,
            draft: NewSubmission::user_text_for_submission(1, "request-a", "新一轮提交"),
        }));
        ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![1] }));
        ledger.append(Event::TurnStarted { turn: 2 });
        ledger.append(Event::Inbox(InboxEvent::StepOpened));
        ledger.append(Event::Inbox(InboxEvent::EntryLinked {
            id: 1,
            entry_seq: old_user_seq,
            turn: None,
        }));

        let error = ledger.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::Invalid(1, _)), "{error:?}");
        assert!(error.to_string().contains("所属 turn Some(1)"), "{error}");
        assert!(error.to_string().contains("活动 turn Some(2)"), "{error}");
    }

    #[test]
    fn nested_turn_start_is_rejected_before_the_previous_turn_ends() {
        use crate::inbox_flow::FlowError;

        let mut ledger = Ledger::default();
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::TurnStarted { turn: 2 });

        let error = ledger.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(error.to_string().contains("上一轮 1 尚未结束"), "{error}");
    }

    #[test]
    fn closed_turn_numbers_must_strictly_increase_but_may_skip() {
        use crate::inbox_flow::FlowError;

        let mut ledger = Ledger::default();
        ledger.append(Event::TurnStarted { turn: 4 });
        ledger.append(Event::TurnEnded {
            turn: 4,
            reason: TurnEnd::Completed,
        });
        ledger.append(Event::TurnStarted { turn: 9 });
        ledger.append(Event::TurnEnded {
            turn: 9,
            reason: TurnEnd::Completed,
        });
        assert!(ledger.inbox_flow().is_ok());

        ledger.append(Event::TurnStarted { turn: 9 });
        let error = ledger.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(error.to_string().contains("必须大于上一轮 9"), "{error}");
    }

    #[test]
    fn turn_end_requires_the_matching_active_turn() {
        use crate::inbox_flow::FlowError;

        let mut mismatched = Ledger::default();
        mismatched.append(Event::TurnStarted { turn: 1 });
        mismatched.append(Event::TurnEnded {
            turn: 2,
            reason: TurnEnd::Interrupted,
        });
        let error = mismatched.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(error.to_string().contains("活动 turn 1"), "{error}");
        assert!(error.to_string().contains("收到 turn 2"), "{error}");

        let mut without_start = Ledger::default();
        without_start.append(Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Completed,
        });
        let error = without_start.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(
            error.to_string().contains("turn 1 结束时没有活动 turn"),
            "{error}"
        );
    }

    #[test]
    fn step_boundaries_require_the_matching_active_turn_and_step() {
        use crate::inbox_flow::FlowError;

        let mut outside_turn = Ledger::default();
        outside_turn.append(Event::StepStarted { turn: 1, step: 1 });
        let error = outside_turn.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(error.to_string().contains("活动 turn 为 None"), "{error}");

        let mut nested = Ledger::default();
        nested.append(Event::TurnStarted { turn: 1 });
        nested.append(Event::StepStarted { turn: 1, step: 1 });
        nested.append(Event::StepStarted { turn: 1, step: 2 });
        let error = nested.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(
            error.to_string().contains("上一步 (1, 1) 尚未结束"),
            "{error}"
        );

        let mut wrong_end = Ledger::default();
        wrong_end.append(Event::TurnStarted { turn: 1 });
        wrong_end.append(Event::StepStarted { turn: 1, step: 1 });
        wrong_end.append(Event::StepEnded { turn: 1, step: 2 });
        let error = wrong_end.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(error.to_string().contains("活动步骤 (1, 1)"), "{error}");
        assert!(error.to_string().contains("收到结束 (1, 2)"), "{error}");

        let mut end_without_start = Ledger::default();
        end_without_start.append(Event::TurnStarted { turn: 1 });
        end_without_start.append(Event::StepEnded { turn: 1, step: 1 });
        let error = end_without_start.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(error.to_string().contains("没有活动步骤"), "{error}");
    }

    #[test]
    fn step_numbers_are_contiguous_within_a_turn() {
        use crate::inbox_flow::FlowError;

        let mut skipped = Ledger::default();
        skipped.append(Event::TurnStarted { turn: 1 });
        skipped.append(Event::StepStarted { turn: 1, step: 2 });
        let error = skipped.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(error.to_string().contains("应为 1"), "{error}");

        let mut reused = Ledger::default();
        reused.append(Event::TurnStarted { turn: 1 });
        for step in 1..=2 {
            reused.append(Event::StepStarted { turn: 1, step });
            reused.append(Event::StepEnded { turn: 1, step });
        }
        reused.append(Event::StepStarted { turn: 1, step: 1 });
        let error = reused.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(error.to_string().contains("应为 3"), "{error}");
    }

    #[test]
    fn model_context_events_must_belong_to_the_active_step() {
        use crate::inbox_flow::FlowError;

        let mut legacy = Ledger::default();
        legacy.append(Event::TurnStarted { turn: 1 });
        legacy.append(Event::RuntimeContext {
            turn: 1,
            text: "早期无 step 账本".into(),
        });
        legacy.append(Event::InjectedContext {
            turn: 1,
            text: "早期注入".into(),
        });
        legacy.append(Event::ToolCatalogChanged {
            turn: 1,
            step: 1,
            added: Vec::new(),
            removed: vec!["old".into()],
        });
        legacy.append(Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Completed,
        });
        assert!(legacy.inbox_flow().is_ok());

        let mut valid = Ledger::default();
        valid.append(Event::TurnStarted { turn: 1 });
        valid.append(Event::StepStarted { turn: 1, step: 1 });
        valid.append(Event::RuntimeContext {
            turn: 1,
            text: "运行时上下文".into(),
        });
        valid.append(Event::InjectedContext {
            turn: 1,
            text: "钩子注入".into(),
        });
        valid.append(Event::ToolCatalogChanged {
            turn: 1,
            step: 1,
            added: vec!["read_file".into()],
            removed: Vec::new(),
        });
        valid.append(Event::StepEnded { turn: 1, step: 1 });
        valid.append(Event::InjectedContext {
            turn: 1,
            text: "两步之间的下一步说明".into(),
        });
        assert!(valid.inbox_flow().is_ok());

        let cases = [
            (
                Event::RuntimeContext {
                    turn: 2,
                    text: "错 turn".into(),
                },
                "RuntimeContext",
            ),
            (
                Event::InjectedContext {
                    turn: 2,
                    text: "错 turn 的步骤间注入".into(),
                },
                "InjectedContext",
            ),
            (
                Event::ToolCatalogChanged {
                    turn: 1,
                    step: 2,
                    added: vec!["other".into()],
                    removed: Vec::new(),
                },
                "ToolCatalogChanged",
            ),
        ];

        for (event, name) in cases {
            let mut ledger = Ledger::default();
            ledger.append(Event::TurnStarted { turn: 1 });
            ledger.append(Event::StepStarted { turn: 1, step: 1 });
            if name == "InjectedContext" {
                ledger.append(Event::StepEnded { turn: 1, step: 1 });
            }
            ledger.append(event);
            let error = ledger.inbox_flow().unwrap_err();
            assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
            assert!(error.to_string().contains(name), "{error}");
            if name == "InjectedContext" {
                assert!(error.to_string().contains("活动 turn"), "{error}");
            } else {
                assert!(error.to_string().contains("活动步骤"), "{error}");
            }
        }

        let mut after_turn = Ledger::default();
        after_turn.append(Event::TurnStarted { turn: 1 });
        after_turn.append(Event::StepStarted { turn: 1, step: 1 });
        after_turn.append(Event::StepEnded { turn: 1, step: 1 });
        after_turn.append(Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Completed,
        });
        after_turn.append(Event::InjectedContext {
            turn: 1,
            text: "闭轮后的迟到注入".into(),
        });
        let error = after_turn.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(error.to_string().contains("InjectedContext"), "{error}");
        assert!(error.to_string().contains("活动 turn"), "{error}");
    }

    #[test]
    fn runtime_context_is_limited_to_one_per_turn() {
        let mut two_turns = Ledger::default();
        for turn in 1..=2 {
            two_turns.append(Event::TurnStarted { turn });
            two_turns.append(Event::StepStarted { turn, step: 1 });
            two_turns.append(Event::RuntimeContext {
                turn,
                text: format!("turn {turn} 的运行时上下文"),
            });
            two_turns.append(Event::StepEnded { turn, step: 1 });
            two_turns.append(Event::TurnEnded {
                turn,
                reason: TurnEnd::Completed,
            });
        }
        assert!(two_turns.inbox_flow().is_ok());

        let mut duplicate = Ledger::default();
        duplicate.append(Event::TurnStarted { turn: 1 });
        duplicate.append(Event::StepStarted { turn: 1, step: 1 });
        for text in ["第一次上下文", "重复上下文"] {
            duplicate.append(Event::RuntimeContext {
                turn: 1,
                text: text.into(),
            });
        }
        let error = duplicate.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(error.to_string().contains("turn 1 出现重复 RuntimeContext"));
    }

    #[test]
    fn user_entries_cannot_be_appended_outside_an_active_step() {
        use crate::inbox_flow::FlowError;

        let cases = [
            Event::User("迟到文本".into()),
            Event::UserParts {
                text: "迟到图片输入".into(),
                images: vec![ImagePart::new("QUJD", "image/png")],
            },
        ];
        for close_turn in [false, true] {
            for event in cases.clone() {
                let mut ledger = Ledger::default();
                ledger.append(Event::TurnStarted { turn: 1 });
                ledger.append(Event::StepStarted { turn: 1, step: 1 });
                ledger.append(Event::StepEnded { turn: 1, step: 1 });
                if close_turn {
                    ledger.append(Event::TurnEnded {
                        turn: 1,
                        reason: TurnEnd::Completed,
                    });
                }
                ledger.append(event);

                let error = ledger.inbox_flow().unwrap_err();
                assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
                assert!(error.to_string().contains("User/UserParts"), "{error}");
                assert!(error.to_string().contains("活动步骤之外"), "{error}");
            }
        }
    }

    #[test]
    fn assistant_cannot_appear_after_a_step_has_closed() {
        let assistant = || Event::Assistant {
            text: Some("迟到回复".into()),
            calls: Vec::new(),
            stop: Stop::Completed,
            reasoning: Vec::new(),
        };

        for close_turn in [false, true] {
            let mut ledger = Ledger::default();
            ledger.append(Event::TurnStarted { turn: 1 });
            ledger.append(Event::StepStarted { turn: 1, step: 1 });
            ledger.append(assistant());
            ledger.append(Event::StepEnded { turn: 1, step: 1 });
            if close_turn {
                ledger.append(Event::TurnEnded {
                    turn: 1,
                    reason: TurnEnd::Completed,
                });
            }
            ledger.append(assistant());

            let error = ledger.inbox_flow().unwrap_err();
            assert!(
                matches!(error, FlowError::TurnBoundary(_)),
                "close_turn={close_turn}: {error:?}"
            );
            assert!(error.to_string().contains("步骤之外"), "{error}");
        }

        // 早期没有 StepStarted 的账本不因本检查突然无法读取。
        let mut legacy = Ledger::default();
        legacy.append(assistant());
        assert!(legacy.inbox_flow().is_ok());
    }

    #[test]
    fn tool_events_must_reference_a_call_declared_in_the_current_step() {
        let mut ledger = Ledger::default();
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::StepStarted { turn: 1, step: 1 });
        ledger.append(Event::Assistant {
            text: None,
            calls: vec![ledger_tool_call("call-1")],
            stop: Stop::ToolCalls,
            reasoning: Vec::new(),
        });
        ledger.append(Event::ToolStarted {
            call_id: "unknown-call".to_string(),
        });

        let error = ledger.inbox_flow().unwrap_err();
        assert!(error.to_string().contains("未唯一声明"), "{error}");
    }

    #[test]
    fn tool_result_cannot_be_repeated_within_one_step() {
        let mut ledger = Ledger::default();
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::StepStarted { turn: 1, step: 1 });
        ledger.append(Event::Assistant {
            text: None,
            calls: vec![ledger_tool_call("call-1")],
            stop: Stop::ToolCalls,
            reasoning: Vec::new(),
        });
        for _ in 0..2 {
            ledger.append(Event::ToolResult {
                call_id: "call-1".to_string(),
                is_error: true,
                content: "closed".to_string(),
            });
        }

        let error = ledger.inbox_flow().unwrap_err();
        assert!(error.to_string().contains("重复的工具结果"), "{error}");
    }

    #[test]
    fn every_valid_declared_call_has_a_result_before_step_closes() {
        for close_all in [false, true] {
            let mut ledger = Ledger::default();
            ledger.append(Event::TurnStarted { turn: 1 });
            ledger.append(Event::StepStarted { turn: 1, step: 1 });
            ledger.append(Event::Assistant {
                text: None,
                calls: vec![ledger_tool_call("call-1"), ledger_tool_call("call-2")],
                stop: Stop::ToolCalls,
                reasoning: Vec::new(),
            });
            ledger.append(Event::ToolResult {
                call_id: "call-1".to_string(),
                is_error: false,
                content: "done".to_string(),
            });
            if close_all {
                ledger.append(Event::ToolResult {
                    call_id: "call-2".to_string(),
                    is_error: true,
                    content: "failed".to_string(),
                });
            }
            ledger.append(Event::StepEnded { turn: 1, step: 1 });

            let result = ledger.inbox_flow();
            if close_all {
                result.unwrap();
            } else {
                let error = result.unwrap_err();
                assert!(matches!(error, FlowError::ToolBoundary(_)), "{error:?}");
                assert!(error.to_string().contains("call-2"), "{error}");
                assert!(error.to_string().contains("尚未收到 ToolResult"), "{error}");
            }
        }
    }

    #[test]
    fn unstarted_results_and_undispatched_invalid_calls_remain_valid() {
        let mut rejected_before_start = Ledger::default();
        rejected_before_start.append(Event::TurnStarted { turn: 1 });
        rejected_before_start.append(Event::StepStarted { turn: 1, step: 1 });
        rejected_before_start.append(Event::Assistant {
            text: None,
            calls: vec![ledger_tool_call("call-1")],
            stop: Stop::ToolCalls,
            reasoning: Vec::new(),
        });
        rejected_before_start.append(Event::ToolResult {
            call_id: "call-1".to_string(),
            is_error: true,
            content: "工具未启动".to_string(),
        });
        rejected_before_start.append(Event::StepEnded { turn: 1, step: 1 });
        rejected_before_start.append(Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Completed,
        });
        rejected_before_start.inbox_flow().unwrap();

        let mut duplicate_declaration_without_execution = Ledger::default();
        duplicate_declaration_without_execution.append(Event::TurnStarted { turn: 1 });
        duplicate_declaration_without_execution.append(Event::StepStarted { turn: 1, step: 1 });
        duplicate_declaration_without_execution.append(Event::Assistant {
            text: None,
            calls: vec![ledger_tool_call("same"), ledger_tool_call("same")],
            stop: Stop::ToolCalls,
            reasoning: Vec::new(),
        });
        duplicate_declaration_without_execution.append(Event::StepEnded { turn: 1, step: 1 });
        duplicate_declaration_without_execution.append(Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Failed {
                code: ErrorCode::Server,
                message: "重复 call_id".to_string(),
            },
        });
        duplicate_declaration_without_execution
            .inbox_flow()
            .unwrap();

        let mut blank_declarations_without_execution = Ledger::default();
        blank_declarations_without_execution.append(Event::TurnStarted { turn: 1 });
        blank_declarations_without_execution.append(Event::StepStarted { turn: 1, step: 1 });
        blank_declarations_without_execution.append(Event::Assistant {
            text: None,
            calls: vec![ledger_tool_call(""), ledger_tool_call(" \t")],
            stop: Stop::ToolCalls,
            reasoning: Vec::new(),
        });
        blank_declarations_without_execution.append(Event::StepEnded { turn: 1, step: 1 });
        blank_declarations_without_execution.append(Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Failed {
                code: ErrorCode::Server,
                message: "空白 call_id".to_string(),
            },
        });
        blank_declarations_without_execution.inbox_flow().unwrap();
    }

    #[test]
    fn tool_events_cannot_arrive_after_step_has_closed() {
        let mut ledger = Ledger::default();
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::StepStarted { turn: 1, step: 1 });
        ledger.append(Event::Assistant {
            text: None,
            calls: vec![ledger_tool_call("call-1")],
            stop: Stop::ToolCalls,
            reasoning: Vec::new(),
        });
        ledger.append(Event::ToolResult {
            call_id: "call-1".to_string(),
            is_error: false,
            content: "done".to_string(),
        });
        ledger.append(Event::StepEnded { turn: 1, step: 1 });
        ledger.append(Event::ToolStarted {
            call_id: "call-1".to_string(),
        });

        let error = ledger.inbox_flow().unwrap_err();
        assert!(error.to_string().contains("步骤 / 轮次已结束"), "{error}");
    }

    #[test]
    fn turn_cannot_end_before_its_open_step() {
        use crate::inbox_flow::FlowError;

        let mut ledger = Ledger::default();
        ledger.append(Event::TurnStarted { turn: 1 });
        ledger.append(Event::StepStarted { turn: 1, step: 1 });
        ledger.append(Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Interrupted,
        });

        let error = ledger.inbox_flow().unwrap_err();
        assert!(matches!(error, FlowError::TurnBoundary(_)), "{error:?}");
        assert!(
            error.to_string().contains("步骤 (1, 1) 尚未结束"),
            "{error}"
        );
    }

    #[test]
    fn entry_link_before_settle_survives_reopen_for_crash_classification() {
        use crate::inbox_flow::{InboxEvent, UnsettledKind};
        use crate::store::{NewSubmission, QueueMode};

        let path = temp_journal("link-crash");
        let user_seq;
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            let id = ledger.next_seq();
            let mut draft = NewSubmission::user_text_for_submission(id, "t1", "结算前崩溃");
            draft.mode = QueueMode::FollowUp;

            ledger.append(Event::Inbox(InboxEvent::Submitted { id, draft }));
            ledger.append(Event::Inbox(InboxEvent::Claimed { ids: vec![id] }));
            ledger.append(Event::TurnStarted { turn: 1 });
            ledger.append(Event::Inbox(InboxEvent::StepOpened));
            user_seq = ledger.append(Event::User("结算前崩溃".to_string()));
            ledger.append(Event::Inbox(InboxEvent::EntryLinked {
                id,
                entry_seq: user_seq,
                turn: None,
            }));
            // 故意不写 Settled：模拟 User 与关联已 fsync、结算前进程崩溃。
        }

        let reopened = Ledger::open(&path, "recovery").unwrap();
        let flow = reopened.inbox_flow().unwrap();
        let unsettled = flow.unsettled();
        assert_eq!(unsettled.len(), 1);
        let (id, kind) = unsettled[0];
        assert_eq!(kind, UnsettledKind::ClaimAfterStep);
        assert_eq!(flow.submissions[&id].entry_seq, Some(user_seq));

        let user_event = &reopened
            .records()
            .iter()
            .find(|r| r.seq == user_seq)
            .unwrap()
            .event;
        assert!(matches!(user_event, Event::User(text) if text == "结算前崩溃"));

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn assistant_provider_replay_blocks_survive_reopen_and_projection() {
        let path = temp_journal("provider-message-replay");
        let block = ReasoningBlock {
            kind: "openai-response-message".to_string(),
            payload: serde_json::json!({"id": "msg_server_1", "phase": "final_answer"}),
        };
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            ledger.append(Event::User("问题".to_string()));
            ledger.append(Event::Assistant {
                text: Some("回答".to_string()),
                calls: Vec::new(),
                stop: Stop::Completed,
                reasoning: vec![block.clone()],
            });
        }

        let reopened = Ledger::open(&path, "reader").unwrap();
        let messages = reopened.project();
        let Some(Msg::Assistant { reasoning, .. }) = messages
            .iter()
            .find(|message| matches!(message, Msg::Assistant { .. }))
        else {
            panic!("重开后缺少 Assistant 投影");
        };
        assert_eq!(reasoning, &vec![block]);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn reply_map_groups_same_turn_users_under_final_text() {
        let mut ledger = Ledger::default();

        // 第一轮：同批两条用户输入共享一次模型回复。
        ledger.append(Event::TurnStarted { turn: 1 });
        let u1 = ledger.append(Event::User("第一条".to_string()));
        let u2 = ledger.append(Event::User("同批第二条".to_string()));
        ledger.append(Event::Assistant {
            text: Some("最终回复一".to_string()),
            calls: Vec::new(),
            stop: Stop::Completed,
            reasoning: Vec::new(),
        });
        ledger.append(Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Completed,
        });

        // 第二轮：UserParts 入账，文本不得与第一轮串。
        ledger.append(Event::TurnStarted { turn: 2 });
        let u3 = ledger.append(Event::UserParts {
            text: "第二轮".to_string(),
            images: Vec::new(),
        });
        ledger.append(Event::Assistant {
            text: Some("最终回复二".to_string()),
            calls: Vec::new(),
            stop: Stop::Completed,
            reasoning: Vec::new(),
        });
        ledger.append(Event::TurnEnded {
            turn: 2,
            reason: TurnEnd::Completed,
        });

        let map = ledger.reply_text_by_user_seq();
        assert_eq!(map.get(&u1).map(String::as_str), Some("最终回复一"));
        assert_eq!(
            map.get(&u2).map(String::as_str),
            Some("最终回复一"),
            "同 turn 多条输入必须共享同一最终回复，不按条伪造"
        );
        assert_eq!(map.get(&u3).map(String::as_str), Some("最终回复二"));
    }

    #[test]
    fn selected_turn_histories_only_materialize_wanted_user_entries() {
        let mut ledger = Ledger::default();

        ledger.append(Event::TurnStarted { turn: 1 });
        let old_user = ledger.append(Event::User("旧轮用户".to_string()));
        ledger.append(Event::Assistant {
            text: Some("旧轮回复".to_string()),
            calls: Vec::new(),
            stop: Stop::Completed,
            reasoning: Vec::new(),
        });
        ledger.append(Event::TurnEnded {
            turn: 1,
            reason: TurnEnd::Completed,
        });

        ledger.append(Event::TurnStarted { turn: 2 });
        let u1 = ledger.append(Event::User("同轮第一条".to_string()));
        let u2 = ledger.append(Event::User("同轮第二条".to_string()));
        ledger.append(Event::Assistant {
            text: Some("当前轮回复".to_string()),
            calls: Vec::new(),
            stop: Stop::Completed,
            reasoning: Vec::new(),
        });
        ledger.append(Event::TurnEnded {
            turn: 2,
            reason: TurnEnd::Completed,
        });

        let wanted = HashSet::from([u1, u2]);
        let histories = ledger.turn_histories_for_user_seqs(&wanted);
        assert_eq!(histories.len(), 2);
        assert!(!histories.contains_key(&old_user));
        let first = histories.get(&u1).expect("第一条用户历史");
        let second = histories.get(&u2).expect("第二条用户历史");
        assert!(Arc::ptr_eq(first, second), "同 turn 多输入必须共享历史");
        assert_eq!(first.turn, 2);
        assert_eq!(first.text.as_deref(), Some("当前轮回复"));
        assert!(first.records.iter().any(|record| {
            matches!(&record.event, Event::User(text) if text == "同轮第一条")
        }));
        assert!(!first.records.iter().any(|record| {
            matches!(&record.event, Event::User(text) if text == "旧轮用户")
        }));
        assert!(ledger
            .turn_histories_for_user_seqs(&HashSet::new())
            .is_empty());
    }

    #[test]
    fn turn_index_rebuilds_on_open_and_tracks_new_unclosed_turn() {
        let path = temp_journal("turn-index");
        let first_user;
        {
            let mut ledger = Ledger::open(&path, "writer").unwrap();
            ledger.append(Event::TurnStarted { turn: 1 });
            first_user = ledger.append(Event::User("已闭轮用户".to_string()));
            ledger.append(Event::Assistant {
                text: Some("已闭轮回复".to_string()),
                calls: Vec::new(),
                stop: Stop::Completed,
                reasoning: Vec::new(),
            });
            ledger.append(Event::TurnEnded {
                turn: 1,
                reason: TurnEnd::Completed,
            });
        }

        let mut ledger = Ledger::open(&path, "recovery").unwrap();
        let reopened = ledger.turn_histories_for_user_seqs(&HashSet::from([first_user]));
        assert_eq!(reopened[&first_user].turn, 1);
        assert!(reopened[&first_user]
            .records
            .iter()
            .any(|record| matches!(&record.event, Event::TurnEnded { .. })));

        ledger.append(Event::TurnStarted { turn: 2 });
        let second_user = ledger.append(Event::User("未闭轮用户".to_string()));
        ledger.append(Event::Assistant {
            text: Some("恢复后当前文本".to_string()),
            calls: Vec::new(),
            stop: Stop::Aborted,
            reasoning: Vec::new(),
        });

        let histories =
            ledger.turn_histories_for_user_seqs(&HashSet::from([first_user, second_user]));
        assert_eq!(histories.len(), 2);
        assert_eq!(histories[&first_user].turn, 1);
        assert_eq!(histories[&second_user].turn, 2);
        assert_eq!(
            histories[&second_user].text.as_deref(),
            Some("恢复后当前文本")
        );
        assert!(!histories[&second_user]
            .records
            .iter()
            .any(|record| matches!(&record.event, Event::TurnEnded { .. })));

        drop(ledger);
        let _ = fs::remove_file(&path);
    }
}
