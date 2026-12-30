use super::{DecisionRecord, DecisionStore, ExecutionInstance, Status};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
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
             );
             CREATE TABLE IF NOT EXISTS execution_instance (
               slot INTEGER PRIMARY KEY CHECK (slot = 1),
               identity TEXT NOT NULL, version TEXT NOT NULL,
               generation INTEGER NOT NULL CHECK (generation >= 1)
             );
             CREATE TABLE IF NOT EXISTS execution_admission (
               slot INTEGER PRIMARY KEY CHECK (slot = 1),
               paused INTEGER NOT NULL CHECK (paused IN (0, 1))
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

fn consumed_execution(
    connection: &Connection,
    instance: &ExecutionInstance,
) -> Result<bool, String> {
    let consumed = serde_json::to_string(&Status::Consumed).map_err(|e| e.to_string())?;
    let mut statement = connection
        .prepare("SELECT record FROM decisions WHERE status=?1")
        .map_err(|e| e.to_string())?;
    let mut rows = statement
        .query(params![consumed])
        .map_err(|e| e.to_string())?;
    while let Some(row) = rows.next().map_err(|e| e.to_string())? {
        let encoded: String = row.get(0).map_err(|e| e.to_string())?;
        let record: DecisionRecord = serde_json::from_str(&encoded).map_err(|e| e.to_string())?;
        if record.execution_instance.as_ref() == Some(instance) {
            return Ok(true);
        }
    }
    Ok(false)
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

    fn execution_instance(&self) -> Result<Option<ExecutionInstance>, String> {
        let row: Option<(String, String, i64)> = self
            .connection()?
            .query_row(
                "SELECT identity, version, generation FROM execution_instance WHERE slot = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        row.map(|(identity, version, generation)| {
            let generation =
                u64::try_from(generation).map_err(|_| "执行实例代次无效".to_string())?;
            Ok(ExecutionInstance {
                identity,
                version,
                generation,
            })
        })
        .transpose()
    }

    fn activate_execution_instance(
        &self,
        decision_id: &str,
        expected_current: Option<&ExecutionInstance>,
        next: &ExecutionInstance,
    ) -> Result<bool, String> {
        let next_generation = i64::try_from(next.generation).map_err(|_| "执行实例代次超限".to_string())?;
        let mut connection = self.connection()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| e.to_string())?;
        let ready = serde_json::to_string(&Status::Ready).map_err(|e| e.to_string())?;
        let succeeded =
            serde_json::to_string(&Status::Succeeded).map_err(|e| e.to_string())?;
        let updated = transaction
            .execute(
                "UPDATE decisions SET status=?1 WHERE id=?2 AND status=?3",
                params![succeeded, decision_id, ready],
            )
            .map_err(|e| e.to_string())?;
        if updated != 1 {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(false);
        }
        let current: Option<(String, String, i64)> = transaction
            .query_row(
                "SELECT identity, version, generation FROM execution_instance WHERE slot = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        let matches = match (expected_current, current) {
            (None, None) => next.generation == 1,
            (Some(expected), Some((identity, version, generation))) => {
                let generation =
                    u64::try_from(generation).map_err(|_| "执行实例代次无效".to_string())?;
                expected.identity == identity
                    && expected.version == version
                    && expected.generation == generation
                    && generation
                        .checked_add(1)
                        .is_some_and(|following| following == next.generation)
            }
            _ => false,
        };
        if !matches {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(false);
        }
        if let Some(expected) = expected_current {
            let paused: Option<i64> = transaction
                .query_row(
                    "SELECT paused FROM execution_admission WHERE slot = 1",
                    [],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?;
            if paused.unwrap_or(0) == 0
                || consumed_execution(&transaction, expected)?
            {
                transaction.rollback().map_err(|e| e.to_string())?;
                return Ok(false);
            }
        }
        transaction
            .execute(
                "INSERT INTO execution_instance (slot, identity, version, generation)
                 VALUES (1, ?1, ?2, ?3)
                 ON CONFLICT(slot) DO UPDATE SET
                   identity=excluded.identity,
                   version=excluded.version,
                   generation=excluded.generation",
                params![next.identity, next.version, next_generation],
            )
            .map_err(|e| e.to_string())?;
        transaction.commit().map_err(|e| e.to_string())?;
        Ok(true)
    }

    fn execution_admission_paused(&self) -> Result<bool, String> {
        let paused: Option<i64> = self
            .connection()?
            .query_row(
                "SELECT paused FROM execution_admission WHERE slot = 1",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        Ok(paused.unwrap_or(0) != 0)
    }

    fn set_execution_admission_paused(&self, paused: bool) -> Result<(), String> {
        self.connection()?
            .execute(
                "INSERT INTO execution_admission (slot, paused) VALUES (1, ?1)
                 ON CONFLICT(slot) DO UPDATE SET paused = excluded.paused",
                params![if paused { 1 } else { 0 }],
            )
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    fn has_consumed_execution(&self, instance: &ExecutionInstance) -> Result<bool, String> {
        let connection = self.connection()?;
        consumed_execution(&connection, instance)
    }
}
