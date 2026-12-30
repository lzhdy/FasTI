use super::{DecisionRecord, DecisionStore, Status};
use rusqlite::{params, Connection, OptionalExtension};
use std::{
    path::Path,
    sync::{Mutex, MutexGuard},
    time::Duration,
};

/// Independent SQLite database with synchronous, transactional consumption.
pub struct SqliteDecisionStore(Mutex<Connection>);

impl SqliteDecisionStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let connection = Connection::open(path).map_err(|e| e.to_string())?;
        if connection.path().is_none_or(str::is_empty) {
            return Err("决策数据库必须是持久文件".into());
        }
        connection
            .busy_timeout(Duration::from_secs(2))
            .map_err(|e| e.to_string())?;
        connection
            .execute_batch(
                "PRAGMA synchronous=FULL;
             CREATE TABLE IF NOT EXISTS decisions (
               id TEXT PRIMARY KEY NOT NULL, record TEXT NOT NULL,
               status TEXT NOT NULL, execution_error TEXT
             );",
            )
            .map_err(|e| e.to_string())?;
        Ok(Self(Mutex::new(connection)))
    }

    fn connection(&self) -> Result<MutexGuard<'_, Connection>, String> {
        self.0.lock().map_err(|_| "决策数据库连接不可用".into())
    }
}

type Row = (String, String, Option<String>);

fn decode(row: Row) -> Result<DecisionRecord, String> {
    let mut record: DecisionRecord = serde_json::from_str(&row.0).map_err(|e| e.to_string())?;
    record.status = serde_json::from_str(&row.1).map_err(|e| e.to_string())?;
    record.execution_error = row.2;
    Ok(record)
}

fn row_values(row: &rusqlite::Row<'_>) -> rusqlite::Result<Row> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
}

impl DecisionStore for SqliteDecisionStore {
    fn insert(&self, record: &DecisionRecord) -> Result<(), String> {
        let json = serde_json::to_string(record).map_err(|e| e.to_string())?;
        let status = serde_json::to_string(&record.status).map_err(|e| e.to_string())?;
        self.connection()?
            .execute(
                "INSERT INTO decisions (id, record, status) VALUES (?1, ?2, ?3)",
                params![record.id, json, status],
            )
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    fn get(&self, id: &str) -> Result<Option<DecisionRecord>, String> {
        self.connection()?
            .query_row(
                "SELECT record, status, execution_error FROM decisions WHERE id=?1",
                [id],
                row_values,
            )
            .optional()
            .map_err(|e| e.to_string())?
            .map(decode)
            .transpose()
    }

    fn recent(&self, limit: usize) -> Result<Vec<DecisionRecord>, String> {
        let connection = self.connection()?;
        let mut statement = connection.prepare(
            "SELECT record, status, execution_error FROM decisions ORDER BY rowid DESC LIMIT ?1"
        ).map_err(|e| e.to_string())?;
        let rows = statement
            .query_map([limit.min(10_000) as i64], row_values)
            .map_err(|e| e.to_string())?;
        rows.map(|row| decode(row.map_err(|e| e.to_string())?))
            .collect()
    }

    fn transition(
        &self,
        id: &str,
        from: Status,
        to: Status,
        error: Option<&str>,
    ) -> Result<bool, String> {
        let from = serde_json::to_string(&from).map_err(|e| e.to_string())?;
        let to = serde_json::to_string(&to).map_err(|e| e.to_string())?;
        self.connection()?
            .execute(
                "UPDATE decisions SET status=?1, execution_error=?2 WHERE id=?3 AND status=?4",
                params![to, error, id, from],
            )
            .map(|count| count == 1)
            .map_err(|e| e.to_string())
    }
}
