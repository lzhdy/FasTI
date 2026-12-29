//! [`DurableStore`] 的 SQLite(WAL) 适配器（问题 004）。
//!
//! 五类对象落五张表：`entries`（只追加）、`submissions`（幂等提交与状态）、
//! `queue`（step/turn 两队列顺序）、`tasks`（完整调度记录 JSON）、
//! `meta`（序号计数器与单行 [`RunState`]）。
//! 一次 [`DurableStore::commit`] 对应一个 SQLite 事务：闭包返回错误或提交失败时
//! 整体回滚，进程崩溃后已 commit 的事实不丢；WAL 提供单写者下的崩溃恢复。
//!
//! Agent 日志从 entries 重放。通用事务不能改写 Agent 会话，任务事务独立。
use super::store::{
    Actor, ClaimTarget, Claimed, DurableStore, Entry, NewSubmission, QueueMode, RunState,
    SettleOutcome, Snapshot, StoreError, StoreTx, Submission, SubmissionStatus,
};
use crate::contracts::{Event, Record, UserInput};
use crate::inbox_flow::{FlowStatus, InboxFlow};
use crate::session::recovery::{advance_run, repair_closed_claim};
use crate::session::{fold_inbox_records, fold_records, prepare_batch, SessionJournal};
use crate::task_store::{TaskRecord, TaskTx};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        StoreError::Backend(error.to_string())
    }
}

fn to_json<T: serde::Serialize>(value: &T) -> Result<String, StoreError> {
    serde_json::to_string(value).map_err(|e| StoreError::Backend(format!("序列化失败：{e}")))
}

fn from_json<T: for<'de> serde::Deserialize<'de>>(text: &str) -> Result<T, StoreError> {
    serde_json::from_str(text).map_err(|e| StoreError::Backend(format!("反序列化失败：{e}")))
}

fn queue_kind(mode: QueueMode) -> &'static str {
    match mode {
        QueueMode::Steer => "step",
        QueueMode::FollowUp => "turn",
    }
}

fn table_columns(conn: &Connection, table: &str) -> Result<Vec<String>, StoreError> {
    let sql = format!("PRAGMA table_info({table})");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(1))?;
    let mut names = Vec::new();
    for name in rows {
        names.push(name?);
    }
    Ok(names)
}

struct AgentJournal {
    // 仅缓存已确认前缀，避免每次提交都从 SQLite 反序列化整段历史。
    records: Vec<Record>,
    data_version: i64,
    run_id: String,
}

/// SQLite 事务存储。
pub struct SqliteStore {
    conn: Connection,
    journal: Option<AgentJournal>,
    read_only_path: Option<PathBuf>,
}

impl SqliteStore {
    /// 新库立即初始化。已有库在确定写入模式前只读，避免拒绝接管时留下迁移或 WAL 改动。
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        if path
            .try_exists()
            .map_err(|e| StoreError::Backend(e.to_string()))?
        {
            let path = std::path::absolute(path).map_err(|e| StoreError::Backend(e.to_string()))?;
            let conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            let (tables, known): (i64, i64) = conn.query_row(
                "SELECT count(*), count(*) FILTER (WHERE name IN ('entries','submissions','queue','meta'))
                 FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'",
                [], |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            if tables > 0 {
                if known != 4 {
                    return Err(StoreError::Backend(
                        "无法识别完整的 SQLite 会话表结构".into(),
                    ));
                }
                return Ok(Self {
                    conn,
                    journal: None,
                    read_only_path: Some(path),
                });
            }
        }
        Self::init(Connection::open(path)?)
    }

    /// 进程内内存库（测试用；连接关闭即消失，不能验证跨重开持久）。
    pub fn open_in_memory() -> Result<Self, StoreError> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(mut conn: Connection) -> Result<Self, StoreError> {
        conn.pragma_update(None, "foreign_keys", "ON")?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::init_schema(&tx)?;
        tx.commit()?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        Ok(Self {
            conn,
            journal: None,
            read_only_path: None,
        })
    }

    // 只有确定需要写入的入口才升级连接。既有路径若已消失，不能创建空库代替原库。
    fn ensure_writer(&mut self) -> Result<(), StoreError> {
        if let Some(path) = &self.read_only_path {
            let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
            *self = Self::init(conn)?;
        }
        Ok(())
    }

    fn init_schema(conn: &Connection) -> Result<(), StoreError> {
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS entries (
                seq        INTEGER PRIMARY KEY,
                event_json TEXT NOT NULL,
                actor_json TEXT,
                ts_ms      INTEGER,
                run_id     TEXT
            );
            CREATE TABLE IF NOT EXISTS submissions (
                id            INTEGER PRIMARY KEY,
                request_id    TEXT UNIQUE NOT NULL,
                input_json    TEXT NOT NULL,
                mode_json     TEXT NOT NULL,
                source_json   TEXT NOT NULL,
                audience_json TEXT NOT NULL,
                status_json   TEXT NOT NULL,
                entry_seq     INTEGER,
                opened        INTEGER NOT NULL DEFAULT 0,
                turn          INTEGER,
                created_ts_ms INTEGER
            );
            CREATE TABLE IF NOT EXISTS queue (
                kind          TEXT NOT NULL,
                pos           INTEGER NOT NULL,
                submission_id INTEGER NOT NULL,
                PRIMARY KEY (kind, pos)
            );
            CREATE TABLE IF NOT EXISTS tasks (
                id          TEXT PRIMARY KEY,
                record_json TEXT NOT NULL
            );
            INSERT OR IGNORE INTO meta(key, value) VALUES
                ('next_seq', '0'),
                ('next_submission_id', '1');
            "#,
        )?;
        let run_json = to_json(&RunState::default())?;
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES ('run_state', ?1)",
            params![run_json],
        )?;
        Self::migrate_agent_schema(conn)
    }

    fn migrate_agent_schema(conn: &Connection) -> Result<(), StoreError> {
        let entry_columns = table_columns(conn, "entries")?;
        if !entry_columns.iter().any(|name| name == "ts_ms") {
            conn.execute_batch("ALTER TABLE entries ADD COLUMN ts_ms INTEGER;")?;
        }
        if !entry_columns.iter().any(|name| name == "run_id") {
            conn.execute_batch("ALTER TABLE entries ADD COLUMN run_id TEXT;")?;
        }
        let submission_columns = table_columns(conn, "submissions")?;
        if !submission_columns.iter().any(|name| name == "opened") {
            conn.execute_batch(
                "ALTER TABLE submissions ADD COLUMN opened INTEGER NOT NULL DEFAULT 0;",
            )?;
        }
        if !submission_columns.iter().any(|name| name == "turn") {
            conn.execute_batch("ALTER TABLE submissions ADD COLUMN turn INTEGER;")?;
        }
        if !submission_columns
            .iter()
            .any(|name| name == "created_ts_ms")
        {
            conn.execute_batch("ALTER TABLE submissions ADD COLUMN created_ts_ms INTEGER;")?;
        }
        Ok(())
    }

    fn load_meta_i64(&self, key: &str) -> Result<i64, StoreError> {
        let value: String =
            self.conn
                .query_row("SELECT value FROM meta WHERE key=?1", params![key], |r| {
                    r.get(0)
                })?;
        value
            .parse()
            .map_err(|e| StoreError::Backend(format!("meta {key} 不是整数：{e}")))
    }

    fn load_run(&self) -> Result<RunState, StoreError> {
        let json: String =
            self.conn
                .query_row("SELECT value FROM meta WHERE key='run_state'", [], |r| {
                    r.get(0)
                })?;
        from_json(&json)
    }

    fn save_run(conn: &Connection, run: &RunState) -> Result<(), StoreError> {
        let json = to_json(run)?;
        conn.execute(
            "INSERT INTO meta(key, value) VALUES ('run_state', ?1)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![json],
        )?;
        Ok(())
    }

    // 只执行查询，预检与持有写锁后的复查使用同一套规则。
    fn check_agent(conn: &Connection) -> Result<(Vec<Record>, RunState), StoreError> {
        let next_seq = Self::agent_head(conn)?;
        let records = if next_seq == 0 {
            // 旧空库可能没有 ts_ms / run_id，空表可以安全补列。
            conn.prepare("SELECT seq, event_json, actor_json FROM entries LIMIT 0")?;
            Vec::new()
        } else {
            Self::replay_agent_records(conn)?
        };
        if records.len() as u64 != next_seq {
            return Err(StoreError::Backend("SQLite Agent 事件序号不连续".into()));
        }
        let flow = fold_inbox_records(&records).map_err(|e| StoreError::Backend(e.to_string()))?;
        Self::verify_relations(conn, &flow)?;
        Ok((records, load_run_from_conn(conn)?))
    }

    /// 在同一事务内校验模式、版本与已提交记录，修正旧版已结束步的残留阶段。绝不以过滤行的方式打开混合库。
    pub fn enable_agent_journal(
        mut self,
        run_id: impl Into<String>,
    ) -> Result<(Self, Vec<Record>), StoreError> {
        if let Some(path) = &self.read_only_path {
            let preflight = self.conn.transaction()?;
            Self::check_agent(&preflight)?;
            preflight.commit()?;
            self.conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
            self.conn.pragma_update(None, "foreign_keys", "ON")?;
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (records, mut run) = Self::check_agent(&tx)?;
        if self.read_only_path.is_some() {
            Self::init_schema(&tx)?;
        }
        let phase = run.phase;
        repair_closed_claim(&mut run, &records);
        if run.phase != phase {
            Self::save_run(&tx, &run)?;
        }
        let data_version = Self::data_version(&tx)?;
        tx.commit()?;
        if self.read_only_path.take().is_some() {
            self.conn.pragma_update(None, "journal_mode", "WAL")?;
        }
        self.journal = Some(AgentJournal {
            data_version,
            records: records.clone(),
            run_id: run_id.into(),
        });
        Ok((self, records))
    }

    fn check_generic(conn: &Connection) -> Result<(), StoreError> {
        let marked: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM meta WHERE key IN ('agent_run_id','agent_pending'))",
            [],
            |r| r.get(0),
        )?;
        let columns = table_columns(conn, "entries")?;
        // 旧版通用库可能尚未补列。两个字段只要有一个已被使用，就不能通用写入。
        let mut owned = marked;
        for name in ["ts_ms", "run_id"] {
            if !owned && columns.iter().any(|col| col == name) {
                owned = conn.query_row(
                    &format!("SELECT EXISTS(SELECT 1 FROM entries WHERE {name} IS NOT NULL)"),
                    [],
                    |row| row.get(0),
                )?;
            }
        }
        if owned {
            return Err(StoreError::Backend(
                "通用会话事务不能改写 Agent 日志".into(),
            ));
        }
        Ok(())
    }

    // 旧格式不需要新增模式位。空库可能已被通用事务写入队列或运行态，
    // 因此检查不能只看 entries，也不能只在首次打开时做。
    fn agent_head(conn: &Connection) -> Result<u64, StoreError> {
        let (head, pristine_ids, markers, tail): (String, bool, i64, Option<i64>) = conn
            .query_row(
                "SELECT (SELECT value FROM meta WHERE key='next_seq'),
                    (SELECT value='1' FROM meta WHERE key='next_submission_id'),
                    (SELECT count(*) FROM meta WHERE key IN ('agent_run_id','agent_pending')),
                    (SELECT MAX(seq) FROM entries)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?;
        let tail = tail
            .map(u64::try_from)
            .transpose()
            .map_err(|_| StoreError::Backend("负数事件序号".into()))?;
        let head = head
            .parse::<u64>()
            .map_err(|_| StoreError::Backend("无效的 next_seq".into()))?;
        if !pristine_ids
            || head != tail.map_or(0, |last| last + 1)
            || markers != if head == 0 { 0 } else { 2 }
        {
            return Err(StoreError::Backend("会话写入模式或日志序号不匹配".into()));
        }
        if head == 0 {
            let occupied: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM submissions) OR EXISTS(SELECT 1 FROM queue)",
                [],
                |r| r.get(0),
            )?;
            if occupied || load_run_from_conn(conn)? != RunState::default() {
                return Err(StoreError::Backend("无法接管已有通用会话".into()));
            }
        }
        Ok(head)
    }

    fn replay_agent_records(conn: &Connection) -> Result<Vec<Record>, StoreError> {
        let mut stmt = conn.prepare(
            "SELECT seq, ts_ms, event_json, run_id, actor_json FROM entries ORDER BY seq",
        )?;
        let mut rows = stmt.query([])?;
        let mut records = Vec::new();
        while let Some(row) = rows.next()? {
            let _: String = row.get(3)?;
            if row.get::<_, i64>(0)? != records.len() as i64
                || row.get::<_, Option<String>>(4)?.is_some()
            {
                return Err(StoreError::Backend(
                    "SQLite Agent 序号不连续或混入通用条目".into(),
                ));
            }
            records.push(Record {
                seq: u64::try_from(row.get::<_, i64>(0)?)
                    .map_err(|_| StoreError::Backend("负数事件序号".into()))?,
                ts_ms: u64::try_from(row.get::<_, i64>(1)?)
                    .map_err(|_| StoreError::Backend("负数事件时间戳".into()))?,
                event: from_json(&row.get::<_, String>(2)?)?,
            });
        }
        Ok(records)
    }

    pub fn append_agent_events(&mut self, events: Vec<Event>) -> Result<Vec<Record>, StoreError> {
        let next = self
            .journal
            .as_ref()
            .ok_or_else(|| StoreError::Backend("SQLite Agent 日志尚未启用".into()))?
            .records
            .len() as u64;
        self.commit_batch(next, events)
    }
}

impl SessionJournal for SqliteStore {
    type Error = StoreError;

    fn commit_batch(
        &mut self,
        expected: u64,
        events: Vec<Event>,
    ) -> Result<Vec<Record>, StoreError> {
        let journal = self
            .journal
            .as_mut()
            .ok_or_else(|| StoreError::Backend("SQLite Agent 日志尚未启用".into()))?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if expected != journal.records.len() as u64 || Self::agent_head(&tx)? != expected {
            return Err(StoreError::Backend(
                "SQLite 会话已被其他写者推进，需重开日志".into(),
            ));
        }
        let data_version = Self::data_version(&tx)?;
        if data_version != journal.data_version {
            if Self::replay_agent_records(&tx)? != journal.records {
                return Err(StoreError::Backend(
                    "SQLite 会话历史已变化，需重开日志".into(),
                ));
            }
            let flow = fold_inbox_records(&journal.records)
                .map_err(|e| StoreError::Backend(e.to_string()))?;
            Self::verify_relations(&tx, &flow)?;
        }
        let records =
            prepare_batch(expected, events).map_err(|e| StoreError::Backend(e.to_string()))?;
        let Some(last) = records.last() else {
            return Ok(records);
        };
        let next_seq = i64::try_from(last.seq + 1)
            .map_err(|_| StoreError::Backend("Agent 事件序号耗尽".into()))?;
        let next_flow = fold_records(journal.records.iter().chain(&records))
            .map_err(|e| StoreError::Backend(e.to_string()))?;
        for Record { seq, ts_ms, event } in &records {
            let event_json = to_json(event)?;
            tx.execute(
                "INSERT INTO entries(seq, event_json, actor_json, ts_ms, run_id)
                     VALUES (?1, ?2, NULL, ?3, ?4)",
                params![*seq as i64, event_json, *ts_ms as i64, journal.run_id],
            )?;
        }
        tx.execute(
            "UPDATE meta SET value=?1 WHERE key='next_seq'",
            params![next_seq.to_string()],
        )?;
        Self::rebuild_agent_relations(&tx, &next_flow)?;
        if records
            .iter()
            .any(|r| matches!(r.event, Event::StepCheckpoint(_) | Event::StepEnded { .. }))
        {
            let previous = load_run_from_conn(&tx)?;
            let mut run = previous.clone();
            for record in &records {
                advance_run(&mut run, &record.event);
            }
            if run != previous {
                Self::save_run(&tx, &run)?;
            }
        }
        tx.execute(
            "INSERT INTO meta(key, value) VALUES ('agent_run_id', ?1)
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![journal.run_id],
        )?;

        tx.commit()?;
        journal.data_version = data_version;
        journal.records.extend_from_slice(&records);
        Ok(records)
    }
}

impl SqliteStore {
    fn data_version(conn: &Connection) -> Result<i64, StoreError> {
        Ok(conn.query_row("PRAGMA data_version", [], |row| row.get(0))?)
    }

    fn submission_status(status: &FlowStatus) -> (SubmissionStatus, bool) {
        match status {
            FlowStatus::Queued => (SubmissionStatus::Queued, false),
            FlowStatus::Claimed { opened } => (SubmissionStatus::Placed, *opened),
            FlowStatus::Settled(SettleOutcome::Unanswered { reason }) if reason == "aborted" => (
                SubmissionStatus::Settled(SettleOutcome::Unanswered {
                    reason: reason.clone(),
                }),
                false,
            ),
            FlowStatus::Settled(outcome) => (SubmissionStatus::Settled(outcome.clone()), true),
        }
    }

    // 重放时、其他连接提交后，先核对即将被重建的投影。单独写入 tasks 不改变投影。
    fn verify_relations(conn: &Connection, flow: &InboxFlow) -> Result<(), StoreError> {
        let mismatch = || StoreError::Backend("SQLite 会话投影与事件不一致，拒绝覆盖".into());
        let pending: Option<String> = conn
            .query_row(
                "SELECT value FROM meta WHERE key='agent_pending'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        if pending
            .as_deref()
            .map(from_json::<Vec<u64>>)
            .transpose()?
            .unwrap_or_default()
            != flow.pending_ids()
        {
            return Err(mismatch());
        }
        let mut queue =
            conn.prepare("SELECT kind, pos, submission_id FROM queue ORDER BY kind, pos")?;
        let mut rows = queue.query([])?;
        for (kind, ids) in [("step", &flow.step), ("turn", &flow.turn)] {
            for (pos, id) in ids.iter().enumerate() {
                let row = rows.next()?.ok_or_else(mismatch)?;
                if row.get::<_, String>(0)? != kind
                    || row.get::<_, i64>(1)? != pos as i64
                    || row.get::<_, i64>(2)? != *id as i64
                {
                    return Err(mismatch());
                }
            }
        }
        if rows.next()?.is_some() {
            return Err(mismatch());
        }

        // 旧库在只读预检中使用与 ALTER TABLE 相同的缺列默认值，不写回任何数据。
        let columns = table_columns(conn, "submissions")?;
        let column = |name: &'static str, default: &'static str| {
            if columns.iter().any(|col| col == name) {
                name
            } else {
                default
            }
        };
        let mut stmt = conn.prepare(&format!(
            "SELECT id, request_id, input_json, mode_json, source_json, audience_json,
                    status_json, entry_seq, {}, {}, {} FROM submissions",
            column("opened", "0"),
            column("turn", "NULL"),
            column("created_ts_ms", "NULL")
        ))?;
        let mut rows = stmt.query([])?;
        let mut count = 0;
        while let Some(row) = rows.next()? {
            let id = row.get::<_, i64>(0)? as u64;
            let item = flow.submissions.get(&id).ok_or_else(mismatch)?;
            let (status, opened) = Self::submission_status(&item.status);
            if row.get::<_, String>(1)? != item.request_id
                || from_json::<UserInput>(&row.get::<_, String>(2)?)? != item.draft.input
                || from_json::<QueueMode>(&row.get::<_, String>(3)?)? != item.draft.mode
                || from_json::<Option<crate::contracts::InputSource>>(&row.get::<_, String>(4)?)?
                    != item.draft.source
                || from_json::<Option<crate::contracts::Audience>>(&row.get::<_, String>(5)?)?
                    != item.draft.audience
                || from_json::<SubmissionStatus>(&row.get::<_, String>(6)?)? != status
                || row.get::<_, Option<i64>>(7)? != item.entry_seq.map(|s| s as i64)
                || row.get::<_, i64>(8)? != opened as i64
                || row.get::<_, Option<i64>>(9)? != item.turn.map(|s| s as i64)
                || row.get::<_, Option<i64>>(10)? != item.created_ts_ms.map(|s| s as i64)
            {
                return Err(mismatch());
            }
            count += 1;
        }
        if count != flow.submissions.len() {
            return Err(mismatch());
        }
        Ok(())
    }

    fn rebuild_agent_relations(conn: &Connection, flow: &InboxFlow) -> Result<(), StoreError> {
        conn.execute_batch(
            "DELETE FROM queue;
             DELETE FROM submissions;",
        )?;
        for (position, id) in flow.step.iter().enumerate() {
            conn.execute(
                "INSERT INTO queue(kind, pos, submission_id) VALUES ('step', ?1, ?2)",
                params![position as i64, *id as i64],
            )?;
        }
        for (position, id) in flow.turn.iter().enumerate() {
            conn.execute(
                "INSERT INTO queue(kind, pos, submission_id) VALUES ('turn', ?1, ?2)",
                params![position as i64, *id as i64],
            )?;
        }
        for submission in flow.submissions.values() {
            let (status, opened) = Self::submission_status(&submission.status);
            conn.execute(
                "INSERT INTO submissions(
                    id, request_id, input_json, mode_json, source_json, audience_json,
                    status_json, entry_seq, opened, turn, created_ts_ms
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                params![
                    submission.id as i64,
                    submission.request_id,
                    to_json(&submission.draft.input)?,
                    to_json(&submission.draft.mode)?,
                    to_json(&submission.draft.source)?,
                    to_json(&submission.draft.audience)?,
                    to_json(&status)?,
                    submission.entry_seq.map(|seq| seq as i64),
                    opened as i64,
                    submission.turn.map(|turn| turn as i64),
                    submission.created_ts_ms.map(|ts| ts as i64),
                ],
            )?;
        }
        let pending = flow.pending_ids();
        conn.execute(
            "INSERT INTO meta(key, value) VALUES ('agent_pending', ?1)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![to_json(&pending)?],
        )?;
        Ok(())
    }

    // 测试从独立连接注入故障，触发器只在该用例专有的临时数据库内生效。
    #[cfg(test)]
    pub fn inject_agent_submission_failure(&mut self) -> Result<(), StoreError> {
        self.ensure_writer()?;
        self.conn.execute_batch(
            "CREATE TRIGGER fail_agent_submission
             BEFORE INSERT ON submissions
             BEGIN SELECT RAISE(ABORT, 'injected agent submission failure'); END;",
        )?;
        Ok(())
    }

    #[cfg(test)]
    pub fn inject_agent_meta_failure(&mut self) -> Result<(), StoreError> {
        self.ensure_writer()?;
        self.conn.execute_batch(
            "CREATE TRIGGER fail_agent_meta
             BEFORE UPDATE ON meta
             BEGIN SELECT RAISE(ABORT, 'injected agent meta failure'); END;",
        )?;
        Ok(())
    }

    #[cfg(test)]
    pub fn clear_agent_failure_injection(&mut self) -> Result<(), StoreError> {
        self.ensure_writer()?;
        self.conn.execute_batch(
            "DROP TRIGGER IF EXISTS fail_agent_submission;
             DROP TRIGGER IF EXISTS fail_agent_meta;",
        )?;
        Ok(())
    }

    #[cfg(test)]
    pub fn agent_table_count(&self, table: &str) -> Result<u64, StoreError> {
        let sql = format!("SELECT COUNT(*) FROM {table}");
        let count: i64 = self.conn.query_row(&sql, [], |row| row.get(0))?;
        Ok(count as u64)
    }

    #[cfg(test)]
    pub fn agent_run_state(&self) -> Result<RunState, StoreError> {
        self.load_run()
    }
}

/// 事务内操作句柄；生命周期绑定到 [`rusqlite::Transaction`]。
struct SqliteTx<'a> {
    tx: &'a rusqlite::Transaction<'a>,
    run: RunState,
}

impl StoreTx for SqliteTx<'_> {
    fn append_entry(&mut self, event: Event, actor: Option<Actor>) -> u64 {
        let seq: i64 = self
            .tx
            .query_row(
                "SELECT CAST(value AS INTEGER) FROM meta WHERE key='next_seq'",
                [],
                |r| r.get(0),
            )
            .expect("meta.next_seq 存在且为整数");
        let event_json = to_json(&event).expect("事件可序列化");
        let actor_json = actor
            .as_ref()
            .map(to_json)
            .transpose()
            .expect("作者可序列化");
        self.tx
            .execute(
                "INSERT INTO entries(seq, event_json, actor_json) VALUES (?1, ?2, ?3)",
                params![seq, event_json, actor_json],
            )
            .expect("插入 entry 成功");
        self.tx
            .execute(
                "UPDATE meta SET value=?1 WHERE key='next_seq'",
                params![(seq + 1).to_string()],
            )
            .expect("更新 next_seq");
        seq as u64
    }

    fn submit(&mut self, draft: NewSubmission) -> Result<u64, StoreError> {
        if let Some(existing) = self
            .tx
            .query_row(
                "SELECT id FROM submissions WHERE request_id=?1",
                params![draft.request_id],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
        {
            return Ok(existing as u64);
        }

        let id: i64 = self.tx.query_row(
            "SELECT CAST(value AS INTEGER) FROM meta WHERE key='next_submission_id'",
            [],
            |r| r.get(0),
        )?;

        let input_json = to_json(&draft.input)?;
        let mode_json = to_json(&draft.mode)?;
        let source_json = to_json(&draft.source)?;
        let audience_json = to_json(&draft.audience)?;
        let status_json = to_json(&SubmissionStatus::Queued)?;

        self.tx.execute(
            "INSERT INTO submissions
             (id, request_id, input_json, mode_json, source_json, audience_json, status_json, entry_seq)
             VALUES (?1,?2,?3,?4,?5,?6,?7,NULL)",
            params![
                id,
                draft.request_id,
                input_json,
                mode_json,
                source_json,
                audience_json,
                status_json
            ],
        )?;

        let kind = queue_kind(draft.mode);
        let pos: i64 = self.tx.query_row(
            "SELECT COALESCE(MAX(pos)+1, 0) FROM queue WHERE kind=?1",
            params![kind],
            |r| r.get(0),
        )?;
        self.tx.execute(
            "INSERT INTO queue(kind, pos, submission_id) VALUES (?1,?2,?3)",
            params![kind, pos, id],
        )?;

        self.tx.execute(
            "UPDATE meta SET value=?1 WHERE key='next_submission_id'",
            params![(id + 1).to_string()],
        )?;
        Ok(id as u64)
    }

    fn claim(&mut self, target: ClaimTarget) -> Option<Claimed> {
        let kind = match target {
            ClaimTarget::NextStep => "step",
            ClaimTarget::NextTurn => "turn",
        };

        let id: i64 = self
            .tx
            .query_row(
                "SELECT submission_id FROM queue WHERE kind=?1 ORDER BY pos LIMIT 1",
                params![kind],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten()?;

        self.tx
            .execute(
                "DELETE FROM queue WHERE kind=?1 AND submission_id=?2",
                params![kind, id],
            )
            .ok()?;
        let status_json = to_json(&SubmissionStatus::Placed).ok()?;
        self.tx
            .execute(
                "UPDATE submissions SET status_json=?1 WHERE id=?2",
                params![status_json, id],
            )
            .ok()?;

        let row = self
            .tx
            .query_row(
                "SELECT request_id, input_json, mode_json FROM submissions WHERE id=?1",
                params![id],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                },
            )
            .ok()?;
        let input: UserInput = from_json(&row.1).ok()?;
        let mode: QueueMode = from_json(&row.2).ok()?;

        Some(Claimed {
            id: id as u64,
            request_id: row.0,
            mode,
            input,
        })
    }

    fn requeue_front(&mut self, id: u64) -> Result<(), StoreError> {
        let row: Option<(String, String)> = self
            .tx
            .query_row(
                "SELECT mode_json, status_json FROM submissions WHERE id=?1",
                params![id as i64],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((mode_json, status_json)) = row else {
            return Err(StoreError::NotFound(id));
        };
        let status: SubmissionStatus = from_json(&status_json)?;
        if !matches!(status, SubmissionStatus::Placed) {
            return Err(StoreError::InvalidState(
                id,
                "只有已认领（Placed）未结算的提交才能退回".to_string(),
            ));
        }
        let mode: QueueMode = from_json(&mode_json)?;
        let kind = queue_kind(mode);

        let queued_json = to_json(&SubmissionStatus::Queued)?;
        self.tx.execute(
            "UPDATE submissions SET status_json=?1 WHERE id=?2",
            params![queued_json, id as i64],
        )?;
        self.tx
            .execute("UPDATE queue SET pos=pos+1 WHERE kind=?1", params![kind])?;
        self.tx.execute(
            "INSERT INTO queue(kind, pos, submission_id) VALUES (?1, 0, ?2)",
            params![kind, id as i64],
        )?;
        Ok(())
    }

    fn settle(
        &mut self,
        id: u64,
        outcome: SettleOutcome,
        entry_seq: Option<u64>,
    ) -> Result<(), StoreError> {
        let status_json: Option<String> = self
            .tx
            .query_row(
                "SELECT status_json FROM submissions WHERE id=?1",
                params![id as i64],
                |r| r.get(0),
            )
            .optional()?;
        let Some(status_json) = status_json else {
            return Err(StoreError::NotFound(id));
        };
        let status: SubmissionStatus = from_json(&status_json)?;
        if !matches!(status, SubmissionStatus::Placed) {
            return Err(StoreError::InvalidState(
                id,
                format!("当前状态 {status_json}，不能结算"),
            ));
        }
        let next = to_json(&SubmissionStatus::Settled(outcome))?;
        self.tx.execute(
            "UPDATE submissions SET status_json=?1, entry_seq=?2 WHERE id=?3",
            params![next, entry_seq.map(|s| s as i64), id as i64],
        )?;
        Ok(())
    }

    fn put_task(&mut self, record: TaskRecord) -> Result<(), StoreError> {
        SqliteTasks { tx: self.tx }.put_task(record)
    }

    fn task_record(&mut self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        SqliteTasks { tx: self.tx }.task_record(id)
    }

    fn run_state(&mut self) -> &mut RunState {
        &mut self.run
    }
}

struct SqliteTasks<'a> {
    tx: &'a Connection,
}

impl TaskTx for SqliteTasks<'_> {
    fn put_task(&mut self, record: TaskRecord) -> Result<(), StoreError> {
        let record_json = to_json(&record)?;
        self.tx.execute(
            "INSERT INTO tasks(id, record_json) VALUES (?1, ?2)
             ON CONFLICT(id) DO UPDATE SET record_json=excluded.record_json",
            params![record.id, record_json],
        )?;
        Ok(())
    }

    fn task_record(&mut self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        let record_json = self
            .tx
            .query_row(
                "SELECT record_json FROM tasks WHERE id=?1",
                params![id],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        record_json.map(|json| from_json(&json)).transpose()
    }
}
impl DurableStore for SqliteStore {
    fn commit<R>(
        &mut self,
        work: impl FnOnce(&mut dyn StoreTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        if self.journal.is_some() {
            return Err(StoreError::Backend(
                "通用会话事务不能改写 Agent 日志".into(),
            ));
        }
        if self.read_only_path.is_some() {
            Self::check_generic(&self.conn)?;
            self.ensure_writer()?;
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::check_generic(&tx)?;
        let run = load_run_from_conn(&tx)?;
        let mut handle = SqliteTx { tx: &tx, run };

        // work 返回 Err 时 `?` 提前返回，未 commit 的 Transaction 随 drop 回滚。
        let result = work(&mut handle)?;
        SqliteStore::save_run(&tx, &handle.run)?;
        tx.commit()?;
        Ok(result)
    }

    fn task_transaction<R>(
        &mut self,
        work: impl FnOnce(&mut dyn TaskTx) -> Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        self.ensure_writer()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result = work(&mut SqliteTasks { tx: &tx })?;
        tx.commit()?;
        Ok(result)
    }

    fn replay(&self) -> Snapshot {
        self.replay_inner().expect("replay 只读查询应成功")
    }

    fn task_records(&self) -> Result<Vec<TaskRecord>, StoreError> {
        self.load_tasks()
    }

    fn task_record(&self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        self.load_task(id)
    }
}

fn load_run_from_conn(conn: &Connection) -> Result<RunState, StoreError> {
    let json: String = conn.query_row("SELECT value FROM meta WHERE key='run_state'", [], |r| {
        r.get(0)
    })?;
    from_json(&json)
}

impl SqliteStore {
    fn legacy_without_tasks(&self) -> Result<bool, StoreError> {
        Ok(self.read_only_path.is_some() && table_columns(&self.conn, "tasks")?.is_empty())
    }

    fn load_task(&self, id: &str) -> Result<Option<TaskRecord>, StoreError> {
        if self.legacy_without_tasks()? {
            return Ok(None);
        }
        let row = self
            .conn
            .query_row(
                "SELECT record_json FROM tasks WHERE id=?1",
                params![id],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        let record = row.map(|json| from_json::<TaskRecord>(&json)).transpose()?;
        if record.as_ref().is_some_and(|record| record.id != id) {
            return Err(StoreError::Backend(format!(
                "任务表主键与记录 id 不一致：{id}"
            )));
        }
        Ok(record)
    }

    fn load_tasks(&self) -> Result<Vec<TaskRecord>, StoreError> {
        if self.legacy_without_tasks()? {
            return Ok(Vec::new());
        }
        let mut stmt = self
            .conn
            .prepare("SELECT id, record_json FROM tasks ORDER BY id")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut tasks = Vec::new();
        for row in rows {
            let (id, record_json) = row?;
            let record: TaskRecord = from_json(&record_json)?;
            if record.id != id {
                return Err(StoreError::Backend(format!(
                    "任务表主键与记录 id 不一致：{id}"
                )));
            }
            tasks.push(record);
        }
        Ok(tasks)
    }

    fn replay_inner(&self) -> Result<Snapshot, StoreError> {
        let next_seq = self.load_meta_i64("next_seq")? as u64;
        let next_submission_id = self.load_meta_i64("next_submission_id")? as u64;
        let run = self.load_run()?;

        let mut stmt = self
            .conn
            .prepare("SELECT seq, event_json, actor_json FROM entries ORDER BY seq")?;
        let entries = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })?
            .map(|row| {
                let (seq, event_json, actor_json) = row?;
                let event: Event = from_json(&event_json)?;
                let actor = actor_json.map(|j| from_json(&j)).transpose()?;
                Ok(Entry {
                    seq: seq as u64,
                    event,
                    actor,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;

        let mut stmt = self.conn.prepare(
            "SELECT id, request_id, input_json, mode_json, source_json,
                    audience_json, status_json, entry_seq
             FROM submissions ORDER BY id",
        )?;
        let submissions = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, Option<i64>>(7)?,
                ))
            })?
            .map(|row| {
                let (
                    id,
                    request_id,
                    input_json,
                    mode_json,
                    source_json,
                    audience_json,
                    status_json,
                    entry_seq,
                ) = row?;
                Ok(Submission {
                    id: id as u64,
                    request_id,
                    input: from_json(&input_json)?,
                    mode: from_json(&mode_json)?,
                    source: from_json(&source_json)?,
                    audience: from_json(&audience_json)?,
                    status: from_json(&status_json)?,
                    entry_seq: entry_seq.map(|s| s as u64),
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;

        let mut step_queue = VecDeque::new();
        let mut turn_queue = VecDeque::new();
        {
            let mut stmt = self
                .conn
                .prepare("SELECT kind, submission_id FROM queue ORDER BY kind, pos")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })?;
            for row in rows {
                let (kind, id) = row?;
                match kind.as_str() {
                    "step" => step_queue.push_back(id as u64),
                    _ => turn_queue.push_back(id as u64),
                }
            }
        }

        let tasks = self.load_tasks()?;

        Ok(Snapshot {
            next_seq,
            next_submission_id,
            entries,
            submissions,
            step_queue,
            turn_queue,
            tasks,
            run,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::{AbortReason, TaskOutcome, TaskOutcomeError, TaskStatus, WaitMode};
    use crate::store::{NewSubmission, Phase, SettleOutcome};
    use crate::types::{CancelSource, ErrorCode, TurnEnd};

    fn temp_db() -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("fasti_sqlite_{}_{nanos}.db", std::process::id()))
    }

    fn cleanup(path: &std::path::Path) {
        for suffix in ["", "-wal", "-shm"] {
            let mut p = path.as_os_str().to_owned();
            p.push(suffix);
            let _ = std::fs::remove_file(p);
        }
    }

    #[test]
    fn persists_submissions_queue_entries_and_run_across_reopen() {
        let path = temp_db();
        {
            let mut store = SqliteStore::open(&path).unwrap();
            store
                .commit(|tx| {
                    let mut t1 = NewSubmission::user_text("t1", "后续任务");
                    t1.mode = QueueMode::FollowUp;
                    tx.submit(t1)?;
                    let mut s1 = NewSubmission::user_text("s1", "插队");
                    s1.mode = QueueMode::Steer;
                    s1.source = Some("Voice".into());
                    s1.audience = Some("All".into());
                    tx.submit(s1)?;

                    let claimed = tx.claim(ClaimTarget::NextStep).expect("先取插队");
                    assert_eq!(claimed.request_id, "s1");
                    let seq = tx.append_entry(Event::User("插队".into()), None);
                    tx.settle(claimed.id, SettleOutcome::Answered, Some(seq))?;

                    let run = tx.run_state();
                    run.turn = 1;
                    run.step = 2;
                    run.phase = Phase::ExecutingTools;
                    run.attempt = 1;
                    run.due_ms = Some(1_700_000_000_000);
                    run.restart_count = 2;
                    run.cancel = Some(CancelSource::User);
                    run.end_reason = Some(TurnEnd::Failed {
                        code: ErrorCode::Server,
                        message: "boom".into(),
                    });
                    Ok(())
                })
                .unwrap();
        }

        // 完全关闭连接后重开，模拟进程重启。
        let reopened = SqliteStore::open(&path).unwrap();
        let snap = reopened.replay();
        assert_eq!(snap.turn_queue, VecDeque::from([1]));
        assert!(snap.step_queue.is_empty());
        assert_eq!(snap.entries.len(), 1);
        assert_eq!(snap.entries[0].seq, 0);
        assert_eq!(snap.run.turn, 1);
        assert_eq!(snap.run.step, 2);
        assert_eq!(snap.run.phase, Phase::ExecutingTools);
        assert_eq!(snap.run.attempt, 1);
        assert_eq!(snap.run.due_ms, Some(1_700_000_000_000));
        assert_eq!(snap.run.restart_count, 2);
        assert_eq!(snap.run.cancel, Some(CancelSource::User));
        assert_eq!(
            snap.run.end_reason,
            Some(TurnEnd::Failed {
                code: ErrorCode::Server,
                message: "boom".into()
            })
        );

        let voice = snap
            .submissions
            .iter()
            .find(|s| s.request_id == "s1")
            .unwrap();
        assert_eq!(voice.source.as_deref(), Some("Voice"));
        assert_eq!(voice.audience, Some("All".into()));
        assert!(matches!(
            voice.status,
            SubmissionStatus::Settled(SettleOutcome::Answered)
        ));
        assert_eq!(voice.entry_seq, Some(0));
        cleanup(&path);
    }

    #[test]
    fn requeue_front_and_idempotent_submit_work_in_sql() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        store
            .commit(|tx| {
                tx.submit(NewSubmission::user_text("t1", "一"))?;
                tx.submit(NewSubmission::user_text("t2", "二"))?;
                Ok(())
            })
            .unwrap();

        let first = store
            .commit(|tx| Ok(tx.claim(ClaimTarget::NextTurn)))
            .unwrap()
            .unwrap();
        assert_eq!(first.request_id, "t1");
        store.commit(|tx| tx.requeue_front(first.id)).unwrap();

        // 重复幂等提交不新增。
        let id_again = store
            .commit(|tx| tx.submit(NewSubmission::user_text("t1", "一")))
            .unwrap();
        assert_eq!(id_again, first.id);

        let snap = store.replay();
        assert_eq!(snap.turn_queue, VecDeque::from([1, 2]));
        let again = store
            .commit(|tx| Ok(tx.claim(ClaimTarget::NextTurn)))
            .unwrap()
            .unwrap();
        assert_eq!(again.request_id, "t1");
    }

    #[test]
    fn open_marks_abandoned_tasks_with_restart_before_any_rerun() {
        let path = temp_db();
        {
            let mut store = SqliteStore::open(&path).unwrap();
            let mut root = TaskRecord::pending_with_kind("abandon-root", "job");
            root.status = TaskStatus::Sleeping;
            root.until = Some(u64::MAX);
            let mut child = TaskRecord::pending_with_kind("abandon-child", "job");
            child.owner = Some(root.id.clone());
            let keep = TaskRecord::pending_with_kind("keep", "job");
            let rows = [root, child, keep];
            store
                .commit(|tx| {
                    for record in &rows {
                        tx.put_task(record.clone())?;
                    }
                    Ok(())
                })
                .unwrap();

            // 模拟由支持 abandonOnRestart 的创建端写入、当前旧版本尚不识别该字段的记录。
            let mut json: serde_json::Value = serde_json::to_value(&rows[0]).unwrap();
            json["abandon_on_restart"] = serde_json::Value::Bool(true);
            store
                .conn
                .execute(
                    "UPDATE tasks SET record_json=?1 WHERE id='abandon-root'",
                    params![json.to_string()],
                )
                .unwrap();
        }

        let mut store = SqliteStore::open(&path).unwrap();
        let table = crate::scheduler::TaskTable::open(&mut store).unwrap();
        let root = table.get("abandon-root").unwrap();
        assert!(root.abort_requested, "{root:?}");
        assert_eq!(root.abort_reason, Some(AbortReason::Restart));
        assert_eq!(root.status, TaskStatus::Sleeping, "标记不应提前执行任务");
        let child = table.get("abandon-child").unwrap();
        assert!(child.abort_requested, "restart 应级联到普通前台后代");
        assert_eq!(child.abort_reason, Some(AbortReason::Restart));
        assert!(!table.get("keep").unwrap().abort_requested);
        drop(table);
        drop(store);
        cleanup(&path);
    }

    #[test]
    fn task_records_roundtrip_all_outcomes_and_restart_updates_across_reopen() {
        let path = temp_db();
        let mut expected = Vec::new();

        let mut sleeping = TaskRecord::pending_with_kind("sleep", "job");
        sleeping.status = TaskStatus::Sleeping;
        sleeping.version = 7;
        sleeping.until = Some(900);
        sleeping.restarts = 2;
        sleeping.abort_requested = true;
        sleeping.abort_reason = Some(AbortReason::Restart);
        sleeping.checkpoint = Some(serde_json::json!({"phase": "sleep", "attempt": 2}));
        sleeping.owner = Some("root".into());
        sleeping.background = true;
        expected.push(sleeping);

        let mut waiting = TaskRecord::pending_with_kind("wait", "job");
        waiting.status = TaskStatus::Waiting;
        waiting.version = 7;
        waiting.waiting_on = vec!["sleep".into()];
        waiting.wait_mode = WaitMode::FailFast;
        waiting.checkpoint = Some(serde_json::json!({"phase": "wait"}));
        expected.push(waiting);

        let outcomes = [
            TaskOutcome::Completed {
                result: serde_json::json!({"answer": null}),
            },
            TaskOutcome::Failed {
                error: TaskOutcomeError {
                    message: "failed".into(),
                    detail: Some(serde_json::json!({"code": 9})),
                },
                result: Some(serde_json::json!({"partial": true})),
            },
            TaskOutcome::Aborted {
                reason: Some("user".into()),
                result: None,
            },
            TaskOutcome::Orphaned {
                reason: "missing".into(),
            },
            TaskOutcome::Faulted {
                error: TaskOutcomeError {
                    message: "fault".into(),
                    detail: None,
                },
            },
        ];
        for (index, outcome) in outcomes.into_iter().enumerate() {
            let mut terminal = TaskRecord::pending_with_kind(format!("terminal-{index}"), "job");
            terminal.status = TaskStatus::Terminal;
            terminal.version = 7;
            terminal.outcome = Some(outcome);
            expected.push(terminal);
        }

        let mut running = TaskRecord::pending_with_kind("recover", "job");
        running.status = TaskStatus::Running;
        running.version = 7;
        running.restarts = 2;
        running.checkpoint = Some(serde_json::json!({"phase": "generate", "attempt": 1}));
        running.wake = Some(crate::scheduler::WakeReason::Tasks {
            ended: vec!["wait".into()],
        });
        expected.push(running);

        let mut time_running = TaskRecord::pending_with_kind("time-recover", "job");
        time_running.status = TaskStatus::Running;
        time_running.attempt = 7;
        time_running.wake = Some(crate::scheduler::WakeReason::Time);
        expected.push(time_running);

        {
            let mut store = SqliteStore::open(&path).unwrap();
            let rows = expected.clone();
            store
                .commit(|tx| {
                    for record in rows {
                        tx.put_task(record)?;
                    }
                    Ok(())
                })
                .unwrap();
        }

        let mut store = SqliteStore::open(&path).unwrap();
        let mut snapshot = store.replay();
        snapshot.tasks.sort_by(|a, b| a.id.cmp(&b.id));
        expected.sort_by(|a, b| a.id.cmp(&b.id));
        assert_eq!(snapshot.tasks, expected);

        let mut table = crate::scheduler::TaskTable::from_records(snapshot.tasks).unwrap();
        table.register_task("job", 7);
        assert_eq!(table.due_sleeping(900), vec!["sleep"]);
        let claimed = table.reserve_next(900).expect("只有到期的 sleep 可认领");
        assert_eq!(claimed.id, "sleep");
        store.commit(|tx| tx.put_task(claimed)).unwrap();

        assert!(table.bump_restart("recover"));
        let recovered = table.get("recover").unwrap().clone();
        assert_eq!(recovered.restarts, 3);
        store.commit(|tx| tx.put_task(recovered)).unwrap();
        drop(table);
        drop(store);

        let reopened = SqliteStore::open(&path).unwrap();
        let snapshot = reopened.replay();
        assert_eq!(
            snapshot.tasks.len(),
            expected.len(),
            "upsert 不得新增重复行"
        );
        let sleep = snapshot
            .tasks
            .iter()
            .find(|record| record.id == "sleep")
            .unwrap();
        assert_eq!(sleep.status, TaskStatus::Running);
        assert_eq!(sleep.until, None);
        assert_eq!(sleep.abort_reason, Some(AbortReason::Restart));
        assert_eq!(
            sleep.checkpoint,
            Some(serde_json::json!({"phase": "sleep", "attempt": 2}))
        );
        let recover = snapshot
            .tasks
            .iter()
            .find(|record| record.id == "recover")
            .unwrap();
        assert_eq!(recover.status, TaskStatus::Pending);
        assert_eq!(recover.restarts, 3);
        assert_eq!(
            recover.wake,
            Some(crate::scheduler::WakeReason::Tasks {
                ended: vec!["wait".into()]
            })
        );

        cleanup(&path);
    }

    #[test]
    fn task_transaction_failure_keeps_memory_and_database_at_old_state() {
        let mut store = SqliteStore::open_in_memory().unwrap();
        store
            .commit(|tx| tx.put_task(TaskRecord::pending("task-1")))
            .unwrap();
        let mut table = crate::scheduler::TaskTable::open(&mut store).unwrap();
        table.register_task("task", 1);
        store
            .conn
            .execute_batch(
                "CREATE TRIGGER fail_task_update BEFORE UPDATE ON tasks
                 BEGIN SELECT RAISE(ABORT, 'injected update failure'); END;",
            )
            .unwrap();

        let failed = table.transact(&mut store, |draft| draft.reserve_next(0));
        assert!(failed.is_err());
        assert_eq!(table.get("task-1").unwrap().status, TaskStatus::Pending);
        assert_eq!(
            store.replay().tasks[0].status,
            TaskStatus::Pending,
            "存储失败不能只回滚数据库而留下已 Running 的内存表"
        );

        store
            .conn
            .execute_batch("DROP TRIGGER fail_task_update")
            .unwrap();
        let claimed = table
            .transact(&mut store, |draft| draft.reserve_next(0))
            .unwrap()
            .expect("故障解除后应可认领");
        assert_eq!(claimed.id, "task-1");
        assert_eq!(table.get("task-1").unwrap().status, TaskStatus::Running);
        assert_eq!(store.replay().tasks[0].status, TaskStatus::Running);
    }

    #[test]
    fn failed_commit_rolls_back_sql_writes() {
        let path = temp_db();
        {
            let mut store = SqliteStore::open(&path).unwrap();
            let err = store
                .commit(|tx| {
                    tx.submit(NewSubmission::user_text("r1", "hi"))?;
                    tx.append_entry(Event::User("hi".into()), None);
                    tx.put_task(TaskRecord::pending("rolled-back"))?;
                    tx.settle(999, SettleOutcome::Done, None)
                })
                .unwrap_err();
            assert!(matches!(err, StoreError::NotFound(999)));
        }
        let reopened = SqliteStore::open(&path).unwrap();
        let snap = reopened.replay();
        assert!(snap.submissions.is_empty());
        assert!(snap.entries.is_empty());
        assert!(snap.tasks.is_empty());
        assert_eq!(snap.next_seq, 0);
        assert_eq!(snap.next_submission_id, 1);
        cleanup(&path);
    }
}
