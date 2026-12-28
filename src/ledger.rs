//! 账本：只追加、带递增序号的完整事实，是唯一事实源。
//! 压缩 / 裁剪不删原文，只追加压缩检查点；上下文由投影得到。

pub use crate::contracts::{Event, Record};
use crate::contracts::{Msg, StepCheckpoint};
use crate::inbox_flow::{FlowError, InboxFlow};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

mod memory;
pub use crate::session::TurnHistory;
use crate::session::{History, SessionJournal};
use memory::MemoryJournal;

// 保持 Ledger 的 Sync 属性。写入持有独占借用，用 get_mut 访问，不在回调期间加锁。
struct Writer(Mutex<Box<dyn SessionJournal<Error = std::io::Error> + Send>>);

impl Writer {
    fn new(journal: impl SessionJournal<Error = std::io::Error> + Send + 'static) -> Self {
        Self(Mutex::new(Box::new(journal)))
    }
    fn commit(&mut self, next: u64, events: Vec<Event>) -> std::io::Result<Vec<Record>> {
        self.0
            .get_mut()
            .map_err(|_| std::io::Error::other("会话写口不可用"))?
            .commit_batch(next, events)
    }
}

impl std::fmt::Debug for Writer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Writer")
    }
}

#[derive(Debug, Default)]
enum Backend {
    #[default]
    Memory,
    #[cfg(feature = "jsonl")]
    ReadOnly,
    /// 直接追加。失败时已写入的前缀未知，应停止写入并重开。
    #[cfg(feature = "jsonl")]
    Append(Writer),
    /// 通过循环提交，普通 Ledger 调用者只能读取缓存。
    Transaction(Writer),
}

/// 可跨线程读取的账本写入状态。观察方不能修改或清除故障位。
#[derive(Clone, Debug)]
pub struct StorageStatus(Arc<AtomicBool>);

impl StorageStatus {
    pub fn failed(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[derive(Debug, Default)]
pub struct Ledger {
    backend: Backend,
    history: History,
    /// 首次写入失败后置位；此后拒绝所有追加，避免调用方把不确定的落盘状态当成成功。
    poisoned: Option<String>,
    /// 仅保留错误类别供宿主输出无路径的运维告警；详细原因不直接对外暴露。
    poison_kind: Option<std::io::ErrorKind>,
    /// 与 HTTP 写入门控共享；首次持久化失败的同一时刻置位，不必等驱动返回。
    storage_failed: Arc<AtomicBool>,
    #[cfg(test)]
    fail_next_append: Option<std::io::Error>,
    /// 打开时发现的末尾无换行字节数；只读模式下即本次快照忽略的字节数。
    torn_tail_bytes: usize,
}

impl Ledger {
    /// 仅读取已确认记录，无提交能力。
    pub fn history(&self) -> &History {
        &self.history
    }

    pub(crate) fn has_journal(&self) -> bool {
        !matches!(self.backend, Backend::Memory)
    }

    pub(crate) fn from_journal(
        journal: impl SessionJournal<Error = std::io::Error> + Send + 'static,
        records: Vec<Record>,
    ) -> std::io::Result<Self> {
        if records.iter().enumerate().any(|(i, r)| r.seq != i as u64) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "会话重放序号不连续",
            ));
        }
        crate::session::fold_inbox_records(&records)
            .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
        Ok(Self::from_validated_journal(journal, records))
    }

    /// 适配器已在同一读快照内核对序号并完成折叠时，无须再次扫描整个历史。
    pub(crate) fn from_validated_journal(
        journal: impl SessionJournal<Error = std::io::Error> + Send + 'static,
        records: Vec<Record>,
    ) -> Self {
        Self {
            history: History::from_records(records),
            backend: Backend::Transaction(Writer::new(journal)),
            ..Self::default()
        }
    }

    #[cfg(feature = "jsonl")]
    pub(crate) fn from_append_log(
        records: Vec<Record>,
        torn_tail_bytes: usize,
        journal: Option<impl SessionJournal<Error = std::io::Error> + Send + 'static>,
    ) -> Self {
        Self {
            history: History::from_records(records),
            torn_tail_bytes,
            backend: journal.map_or(Backend::ReadOnly, |j| Backend::Append(Writer::new(j))),
            ..Self::default()
        }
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

    #[cfg(test)]
    pub(crate) fn fail_next_append_for_test(&mut self) {
        self.fail_next_append = Some(std::io::Error::other("注入的账本写盘失败"));
    }

    /// 把多个事件作为一个持久批次追加：连续序号、全部写完后只 flush + fsync 一次。
    ///
    /// 用于必须同时落盘的相邻事实（当前是 User 入账与其提交关联 `EntryLinked`），
    /// 消除两次逐事件 fsync 之间“只留下 User、没有关联”的应用层崩溃窗口。
    /// 文件崩溃恢复以完整行为边界，跨步骤的认领与结算由上层幂等恢复。
    ///
    /// 任一步写盘 / flush / fsync 失败都会毒化账本：不发布本批 records，后续追加直接
    /// 返回错误。失败时操作系统实际保存了多少前缀并不确定，因此不能继续把内存状态
    /// 当成已持久事实；重开时只接受完整且序号严格递增的前缀。
    pub fn try_append_batch(&mut self, events: Vec<Event>) -> std::io::Result<Vec<u64>> {
        let direct = match self.backend {
            Backend::Memory => true,
            Backend::Transaction(_) => false,
            #[cfg(feature = "jsonl")]
            Backend::ReadOnly => false,
            #[cfg(feature = "jsonl")]
            Backend::Append(_) => true,
        };
        if !direct {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "只读账本快照不能追加；需要恢复或写入时请以可写模式重新打开",
            ));
        }
        self.commit_session_batch(events)
    }

    /// 唯一提交口。事务失败可安全回滚，追加日志写入失败则必须先重开。
    pub(crate) fn commit_session_batch(&mut self, events: Vec<Event>) -> std::io::Result<Vec<u64>> {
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

        let next = self.next_seq();
        let count = events.len();
        // 事务写入器取得事件所有权。保留本批原值直到回执校验完成，不能仅凭序号
        // 确认入账。时间戳由写入器分配，不参与事件比较。
        let expected = matches!(self.backend, Backend::Transaction(_)).then(|| events.clone());
        let result = match &mut self.backend {
            Backend::Transaction(journal) => journal.commit(next, events),
            #[cfg(feature = "jsonl")]
            Backend::Append(journal) => journal
                .commit(next, events)
                .inspect_err(|error| self.mark_poisoned(error)),
            Backend::Memory => MemoryJournal
                .commit_batch(next, events)
                .inspect_err(|error| self.mark_poisoned(error)),
            #[cfg(feature = "jsonl")]
            Backend::ReadOnly => Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "只读账本快照不能追加",
            )),
        };
        let records = result?;
        if records.len() != count
            || records.iter().enumerate().any(|(i, record)| {
                record.seq == u64::MAX || next.checked_add(i as u64) != Some(record.seq)
            })
            || expected
                .as_ref()
                .is_some_and(|events| records.iter().map(|r| &r.event).ne(events))
        {
            let error = std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "会话提交回执与请求批次不一致",
            );
            self.mark_poisoned(&error);
            return Err(error);
        }
        let seqs = records.iter().map(|r| r.seq).collect();
        self.history.accept(records);
        Ok(seqs)
    }

    /// 首次持久化失败的错误类别；毒化后本实例不得继续追加，需重开账本。
    pub(crate) fn poison_kind(&self) -> Option<std::io::ErrorKind> {
        self.poison_kind
    }

    /// 宿主与账本共享的故障位；失败在 `try_append*` 返回前即可被其他线程看到。
    pub fn storage_status(&self) -> StorageStatus {
        StorageStatus(Arc::clone(&self.storage_failed))
    }

    /// 下一条追加事件的全局序号；重开时从日志最大 `seq+1` 恢复，可作提交 id。
    pub fn next_seq(&self) -> u64 {
        self.history.next_seq()
    }

    /// 打开时末尾无换行、未作为完整记录重放的字节数。
    /// 可写打开可能已截断并修复该尾行；只读打开则保留原文件且继续忽略它。
    pub fn torn_tail_bytes(&self) -> usize {
        self.torn_tail_bytes
    }

    pub fn records(&self) -> &[Record] {
        self.history.records()
    }
    pub fn last_step_checkpoint(&self) -> Option<StepCheckpoint> {
        self.history.last_step_checkpoint()
    }
    pub fn inbox_flow(&self) -> Result<InboxFlow, FlowError> {
        self.history.inbox_flow()
    }
    pub fn reply_text_by_user_seq(&self) -> HashMap<u64, String> {
        self.history.reply_text_by_user_seq()
    }
    pub fn turn_histories_for_user_seqs(
        &self,
        wanted: &HashSet<u64>,
    ) -> HashMap<u64, Arc<TurnHistory>> {
        self.history.turn_histories_for_user_seqs(wanted)
    }
    pub(crate) fn turn_history_from(&self, turn: u64, start: usize) -> TurnHistory {
        self.history.turn_history_from(turn, start)
    }
    pub fn project(&self) -> Vec<Msg> {
        self.history.project()
    }
    pub fn project_for_model(&self) -> Vec<Msg> {
        self.history.project_for_model()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "jsonl")]
    use crate::contracts::ReasoningBlock;
    use crate::contracts::Stop;
    use crate::contracts::{ErrorCode, ImagePart, ToolCall, TurnEnd, Usage};
    #[cfg(feature = "jsonl")]
    use crate::jsonl::{JournalFailure, JournalLine, JOURNAL_VERSION};
    #[cfg(feature = "jsonl")]
    use std::fs::{self, OpenOptions};
    #[cfg(feature = "jsonl")]
    use std::io::Write;
    #[cfg(feature = "jsonl")]
    use std::time::{SystemTime, UNIX_EPOCH};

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
        History::map_event(&event, &mut out, &HashSet::new(), false);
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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
        let error = crate::session::fold_inbox_records(&records).unwrap_err();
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
    #[test]
    fn failed_batch_with_complete_first_line_and_torn_second_recovers_only_complete_prefix() {
        let path = temp_journal("partial-batch");
        {
            let mut ledger =
                crate::jsonl::fault_after_first(&path, "已提交", JournalFailure::PartialWrite);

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

    #[cfg(feature = "jsonl")]
    #[test]
    fn flush_and_sync_failures_poison_instance_but_complete_lines_reopen() {
        for (failure, tag) in [
            (JournalFailure::Flush, "flush-failure"),
            (JournalFailure::Sync, "sync-failure"),
        ] {
            let path = temp_journal(tag);
            {
                let mut ledger = crate::jsonl::fault_after_first(&path, "旧记录", failure);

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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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

    #[cfg(feature = "jsonl")]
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
