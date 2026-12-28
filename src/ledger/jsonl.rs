//! JSONL 文件适配器。排他锁的生命周期覆盖重放、尾行修复和全部写入。
use fs2::FileExt;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;

use crate::contracts::{Event, Record};
use crate::ledger::Ledger;
use crate::session::{fold_inbox_records, prepare_batch, SessionJournal};
use serde::{Deserialize, Serialize};
/// 账本文件格式版本；将来事件结构不兼容时按此迁移。
pub(super) const JOURNAL_VERSION: u32 = 1;

#[cfg(not(test))]
type JournalFile = File;

#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(super) enum JournalFailure {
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

/// 反序列化时 `E = Event`；追加写时借用 `&Event`，避免克隆。
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct JournalLine<E> {
    v: u32,
    seq: u64,
    ts_ms: u64,
    run: String,
    event: E,
}

#[derive(Debug)]
pub(super) struct JsonlJournal {
    writer: BufWriter<JournalFile>,
    _lock: File,
    run_id: String,
}

pub(super) struct Replay {
    pub records: Vec<Record>,
    pub torn_tail_bytes: usize,
    pub journal: Option<JsonlJournal>,
}

impl JsonlJournal {
    #[cfg(test)]
    pub(super) fn inject(&mut self, failure: JournalFailure) {
        self.writer.get_mut().fail_next = Some(failure);
    }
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
            // Windows 的锁冲突可能映射为 Uncategorized，按 fs2 的平台错误码精确识别。
            if error.kind() == std::io::ErrorKind::WouldBlock
                || error
                    .raw_os_error()
                    .is_some_and(|code| Some(code) == fs2::lock_contended_error().raw_os_error())
            {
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

    pub(super) fn open(path: &Path, run_id: String, read_only: bool) -> std::io::Result<Replay> {
        let lock = if read_only {
            None
        } else {
            Some(Self::acquire_lock(path)?)
        };
        let mut records = Vec::new();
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
                line.seq.checked_add(1).ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("{} 第 {} 行序号已达 u64 上限", path.display(), idx + 1),
                    )
                })?;
                previous_seq = Some(line.seq);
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
                fold_inbox_records(&records).map_err(|error| {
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

        let journal = if let Some(lock) = lock {
            let file = OpenOptions::new().create(true).append(true).open(path)?;
            #[cfg(test)]
            let file = JournalFile::new(file);
            Some(Self {
                writer: BufWriter::new(file),
                _lock: lock,
                run_id,
            })
        } else {
            None
        };
        Ok(Replay {
            records,
            torn_tail_bytes,
            journal,
        })
    }
}
impl SessionJournal for JsonlJournal {
    type Error = std::io::Error;

    fn commit_batch(&mut self, next_seq: u64, events: Vec<Event>) -> std::io::Result<Vec<Record>> {
        let records = prepare_batch(next_seq, events)?;
        let writer = &mut self.writer;
        for record in &records {
            let line = JournalLine {
                v: JOURNAL_VERSION,
                seq: record.seq,
                ts_ms: record.ts_ms,
                run: self.run_id.clone(),
                event: &record.event,
            };
            serde_json::to_writer(writer.by_ref(), &line)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
            writer.write_all(b"\n")?;
        }
        writer.flush()?;
        writer.get_mut().sync_all()?;
        Ok(records)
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

impl crate::agent::Agent {
    /// 把账本接到 JSONL 追加文件：已存在则先读回全部事件，再追加新事件。
    /// 重开后首次 `run` 会自动执行冷恢复，闭合上次未完成的工具与轮次。
    pub fn journal(
        self,
        path: impl AsRef<std::path::Path>,
        run_id: impl Into<String>,
    ) -> std::io::Result<Self> {
        self.ensure_journal_unset()?;
        Ok(self.attach_session(Ledger::open(path, run_id)?))
    }
}

impl Ledger {
    /// 打开（或创建）一个 JSONL 账本并取得同路径 `.lock` 的 OS 排他锁，
    /// 然后把已有行全部读回，再以追加方式打开。锁随返回的 `Ledger` 释放。
    ///
    /// 可写打开只会修复未闭合的尾行。完整行损坏时拒绝打开。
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
        let replay = JsonlJournal::open(path, run_id, read_only)?;
        Ok(Self::from_append_log(
            replay.records,
            replay.torn_tail_bytes,
            replay.journal,
        ))
    }
}

#[cfg(test)]
pub(crate) fn fault_after_first(path: &Path, text: &str, failure: JournalFailure) -> Ledger {
    let mut log = JsonlJournal::open(path, "writer".into(), false)
        .unwrap()
        .journal
        .unwrap();
    let records = log.commit_batch(0, vec![Event::User(text.into())]).unwrap();
    log.inject(failure);
    Ledger::from_append_log(records, 0, Some(log))
}
