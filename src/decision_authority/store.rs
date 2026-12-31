use super::{
    AdmissionBinding, ApplicationStatus, BindAdmissionOutcome, ConsumeOutcome, DecisionRecord,
    DecisionStore, ExecutionInstance, GrowthApplicationRecord, GrowthFeedback,
    GrowthFeedbackStatus, ResumeAdmissionOutcome, Status,
};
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
               paused INTEGER NOT NULL CHECK (paused IN (0, 1)),
               decision_id TEXT,
               expected_identity TEXT,
               expected_version TEXT,
               expected_generation INTEGER
             );
             CREATE TABLE IF NOT EXISTS growth_applications (
               id TEXT PRIMARY KEY NOT NULL, record TEXT NOT NULL,
               status TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS growth_feedback (
               id TEXT PRIMARY KEY NOT NULL, record TEXT NOT NULL,
               status TEXT NOT NULL
             );",
            )
            .map_err(|e| e.to_string())?;
        let mut columns = Vec::new();
        {
            let mut statement = connection
                .prepare("PRAGMA table_info(execution_admission)")
                .map_err(|e| e.to_string())?;
            let mut rows = statement.query([]).map_err(|e| e.to_string())?;
            while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                let name: String = row.get(1).map_err(|e| e.to_string())?;
                columns.push(name);
            }
        }
        for (name, kind) in [
            ("decision_id", "TEXT"),
            ("expected_identity", "TEXT"),
            ("expected_version", "TEXT"),
            ("expected_generation", "INTEGER"),
        ] {
            if !columns.iter().any(|column| column == name) {
                connection
                    .execute(
                        &format!("ALTER TABLE execution_admission ADD COLUMN {name} {kind}"),
                        [],
                    )
                    .map_err(|e| e.to_string())?;
            }
        }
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

type StatusRow = (String, String);

fn status_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StatusRow> {
    Ok((row.get(0)?, row.get(1)?))
}

fn decode_growth_application(row: StatusRow) -> Result<GrowthApplicationRecord, String> {
    let mut record: GrowthApplicationRecord =
        serde_json::from_str(&row.0).map_err(|e| e.to_string())?;
    record.status = serde_json::from_str(&row.1).map_err(|e| e.to_string())?;
    Ok(record)
}

fn decode_growth_feedback(row: StatusRow) -> Result<GrowthFeedback, String> {
    let mut feedback: GrowthFeedback = serde_json::from_str(&row.0).map_err(|e| e.to_string())?;
    feedback.status = serde_json::from_str(&row.1).map_err(|e| e.to_string())?;
    Ok(feedback)
}

fn read_instance(connection: &Connection) -> Result<Option<ExecutionInstance>, String> {
    let row: Option<(String, String, i64)> = connection
        .query_row(
            "SELECT identity, version, generation FROM execution_instance WHERE slot = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    row.map(|(identity, version, generation)| {
        let generation = u64::try_from(generation).map_err(|_| "执行实例代次无效".to_string())?;
        Ok(ExecutionInstance {
            identity,
            version,
            generation,
        })
    })
    .transpose()
}

struct Admission {
    paused: bool,
    binding: Option<AdmissionBinding>,
}

fn read_admission(connection: &Connection) -> Result<Option<Admission>, String> {
    let row: Option<(
        i64,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<i64>,
    )> = connection
        .query_row(
            "SELECT paused, decision_id, expected_identity, expected_version,
                        expected_generation FROM execution_admission WHERE slot = 1",
            [],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()
        .map_err(|e| e.to_string())?;
    let Some((paused, decision_id, identity, version, generation)) = row else {
        return Ok(None);
    };
    let binding = match (decision_id, identity, version, generation) {
        (None, None, None, None) => None,
        (Some(decision_id), Some(identity), Some(version), Some(generation)) => {
            let generation =
                u64::try_from(generation).map_err(|_| "执行准入绑定代次无效".to_string())?;
            Some(AdmissionBinding {
                decision_id,
                expected: ExecutionInstance {
                    identity,
                    version,
                    generation,
                },
            })
        }
        _ => return Err("执行准入绑定无效".into()),
    };
    Ok(Some(Admission {
        paused: paused != 0,
        binding,
    }))
}

fn write_binding(
    connection: &Connection,
    paused: bool,
    binding: Option<&AdmissionBinding>,
) -> Result<(), String> {
    let (decision_id, identity, version, generation) = match binding {
        Some(binding) => (
            Some(binding.decision_id.as_str()),
            Some(binding.expected.identity.as_str()),
            Some(binding.expected.version.as_str()),
            Some(
                i64::try_from(binding.expected.generation)
                    .map_err(|_| "执行实例代次超限".to_string())?,
            ),
        ),
        None => (None, None, None, None),
    };
    connection
        .execute(
            "INSERT INTO execution_admission
               (slot, paused, decision_id, expected_identity, expected_version, expected_generation)
             VALUES (1, ?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(slot) DO UPDATE SET
               paused=excluded.paused,
               decision_id=excluded.decision_id,
               expected_identity=excluded.expected_identity,
               expected_version=excluded.expected_version,
               expected_generation=excluded.expected_generation",
            params![
                if paused { 1 } else { 0 },
                decision_id,
                identity,
                version,
                generation
            ],
        )
        .map_err(|e| e.to_string())?;
    Ok(())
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
        let connection = self.connection()?;
        read_instance(&connection)
    }

    fn activate_execution_instance(
        &self,
        decision_id: &str,
        expected_current: Option<&ExecutionInstance>,
        next: &ExecutionInstance,
    ) -> Result<bool, String> {
        let next_generation =
            i64::try_from(next.generation).map_err(|_| "执行实例代次超限".to_string())?;
        let mut connection = self.connection()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| e.to_string())?;
        let ready = serde_json::to_string(&Status::Ready).map_err(|e| e.to_string())?;
        let succeeded = serde_json::to_string(&Status::Succeeded).map_err(|e| e.to_string())?;
        let record: Option<(String, String)> = transaction
            .query_row(
                "SELECT record, status FROM decisions WHERE id=?1",
                [decision_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        let Some((encoded, status)) = record else {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(false);
        };
        let decoded: DecisionRecord = serde_json::from_str(&encoded).map_err(|e| e.to_string())?;
        if status != ready
            || !decoded.evaluation.approved
            || decoded.execution_instance.as_ref() != expected_current
        {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(false);
        }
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
        let current = read_instance(&transaction)?;
        let matches = match (expected_current, current) {
            (None, None) => next.generation == 1,
            (Some(expected), Some(current)) => {
                expected.identity == current.identity
                    && expected.version == current.version
                    && expected.generation == current.generation
                    && current
                        .generation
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
            let admission = read_admission(&transaction)?;
            let bound = admission.as_ref().is_some_and(|admission| {
                admission.paused
                    && admission.binding.as_ref().is_some_and(|binding| {
                        binding.decision_id == decision_id && binding.expected == *expected
                    })
            });
            if !bound || consumed_execution(&transaction, expected)? {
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
        let connection = self.connection()?;
        Ok(read_admission(&connection)?.is_some_and(|admission| admission.paused))
    }

    fn set_execution_admission_paused(&self, paused: bool) -> Result<(), String> {
        let mut connection = self.connection()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| e.to_string())?;
        if paused {
            let binding = read_admission(&transaction)?.and_then(|admission| admission.binding);
            write_binding(&transaction, true, binding.as_ref())?;
        } else {
            if read_admission(&transaction)?.is_some_and(|admission| admission.binding.is_some()) {
                transaction.rollback().map_err(|e| e.to_string())?;
                return Err("执行准入已绑定获批交接，禁止直接恢复".into());
            }
            write_binding(&transaction, false, None)?;
        }
        transaction.commit().map_err(|e| e.to_string())
    }

    fn has_consumed_execution(&self, instance: &ExecutionInstance) -> Result<bool, String> {
        let connection = self.connection()?;
        consumed_execution(&connection, instance)
    }

    fn consume_ready(
        &self,
        decision_id: &str,
        expected_instance: Option<&ExecutionInstance>,
        independent: bool,
    ) -> Result<ConsumeOutcome, String> {
        let mut connection = self.connection()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| e.to_string())?;
        let ready = serde_json::to_string(&Status::Ready).map_err(|e| e.to_string())?;
        let consumed = serde_json::to_string(&Status::Consumed).map_err(|e| e.to_string())?;
        let status: Option<String> = transaction
            .query_row(
                "SELECT status FROM decisions WHERE id=?1",
                [decision_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        if status.as_deref() != Some(ready.as_str()) {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(ConsumeOutcome::NotReady);
        }
        let current = read_instance(&transaction)?;
        if current.as_ref() != expected_instance {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(ConsumeOutcome::InstanceChanged);
        }
        if independent {
            if expected_instance.is_none() {
                transaction.rollback().map_err(|e| e.to_string())?;
                return Ok(ConsumeOutcome::InstanceUnbound);
            }
            if read_admission(&transaction)?.is_some_and(|admission| admission.paused) {
                transaction.rollback().map_err(|e| e.to_string())?;
                return Ok(ConsumeOutcome::AdmissionPaused);
            }
        }
        let updated = transaction
            .execute(
                "UPDATE decisions SET status=?1 WHERE id=?2 AND status=?3",
                params![consumed, decision_id, ready],
            )
            .map_err(|e| e.to_string())?;
        if updated != 1 {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(ConsumeOutcome::NotReady);
        }
        transaction.commit().map_err(|e| e.to_string())?;
        Ok(ConsumeOutcome::Consumed)
    }

    fn bind_handover_admission(
        &self,
        decision_id: &str,
        expected: &ExecutionInstance,
    ) -> Result<BindAdmissionOutcome, String> {
        let mut connection = self.connection()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| e.to_string())?;
        let ready = serde_json::to_string(&Status::Ready).map_err(|e| e.to_string())?;
        let record: Option<(String, String)> = transaction
            .query_row(
                "SELECT record, status FROM decisions WHERE id=?1",
                [decision_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        let Some((encoded, status)) = record else {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(BindAdmissionOutcome::DecisionUnavailable);
        };
        let decoded: DecisionRecord = serde_json::from_str(&encoded).map_err(|e| e.to_string())?;
        if status != ready
            || !decoded.evaluation.approved
            || decoded.execution_instance.as_ref() != Some(expected)
        {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(BindAdmissionOutcome::DecisionUnavailable);
        }
        if read_instance(&transaction)?.as_ref() != Some(expected) {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(BindAdmissionOutcome::InstanceChanged);
        }
        if let Some(binding) = read_admission(&transaction)?.and_then(|admission| admission.binding)
        {
            if binding.expected == *expected && binding.decision_id != decision_id {
                transaction.rollback().map_err(|e| e.to_string())?;
                return Ok(BindAdmissionOutcome::Conflict);
            }
        }
        let binding = AdmissionBinding {
            decision_id: decision_id.to_string(),
            expected: expected.clone(),
        };
        write_binding(&transaction, true, Some(&binding))?;
        transaction.commit().map_err(|e| e.to_string())?;
        Ok(BindAdmissionOutcome::Bound)
    }

    fn resume_handover_admission(
        &self,
        decision_id: &str,
        expected: &ExecutionInstance,
        target: &ExecutionInstance,
    ) -> Result<ResumeAdmissionOutcome, String> {
        let mut connection = self.connection()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| e.to_string())?;
        let admission = read_admission(&transaction)?;
        let binding = match admission {
            Some(admission) if admission.paused => admission.binding,
            _ => None,
        };
        let Some(binding) = binding else {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(ResumeAdmissionOutcome::BindingMismatch);
        };
        if binding.decision_id != decision_id || binding.expected != *expected {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(ResumeAdmissionOutcome::BindingMismatch);
        }
        let ready = serde_json::to_string(&Status::Ready).map_err(|e| e.to_string())?;
        let succeeded = serde_json::to_string(&Status::Succeeded).map_err(|e| e.to_string())?;
        let status: Option<String> = transaction
            .query_row(
                "SELECT status FROM decisions WHERE id=?1",
                [decision_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        let Some(current) = read_instance(&transaction)? else {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(ResumeAdmissionOutcome::InstanceChanged);
        };
        let allowed = match status.as_deref() {
            Some(value) if value == ready => current == *expected,
            Some(value) if value == succeeded => current == *target,
            _ => {
                transaction.rollback().map_err(|e| e.to_string())?;
                return Ok(ResumeAdmissionOutcome::DecisionUnavailable);
            }
        };
        if !allowed {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(ResumeAdmissionOutcome::InstanceChanged);
        }
        write_binding(&transaction, false, None)?;
        transaction.commit().map_err(|e| e.to_string())?;
        Ok(ResumeAdmissionOutcome::Resumed)
    }

    fn execution_admission_binding(&self) -> Result<Option<AdmissionBinding>, String> {
        let connection = self.connection()?;
        Ok(read_admission(&connection)?.and_then(|admission| admission.binding))
    }

    fn clear_generic_execution_admission(&self) -> Result<bool, String> {
        let mut connection = self.connection()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| e.to_string())?;
        if read_admission(&transaction)?.is_some_and(|admission| admission.binding.is_some()) {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(false);
        }
        write_binding(&transaction, false, None)?;
        transaction.commit().map_err(|e| e.to_string())?;
        Ok(true)
    }

    fn insert_growth_application(&self, record: &GrowthApplicationRecord) -> Result<(), String> {
        let json = serde_json::to_string(record).map_err(|e| e.to_string())?;
        let status = serde_json::to_string(&record.status).map_err(|e| e.to_string())?;
        self.connection()?
            .execute(
                "INSERT INTO growth_applications (id, record, status) VALUES (?1, ?2, ?3)",
                params![record.id, json, status],
            )
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    fn update_growth_application(
        &self,
        record: &GrowthApplicationRecord,
        expected: ApplicationStatus,
    ) -> Result<bool, String> {
        let json = serde_json::to_string(record).map_err(|e| e.to_string())?;
        let status = serde_json::to_string(&record.status).map_err(|e| e.to_string())?;
        let expected = serde_json::to_string(&expected).map_err(|e| e.to_string())?;
        self.connection()?
            .execute(
                "UPDATE growth_applications SET record=?1, status=?2 WHERE id=?3 AND status=?4",
                params![json, status, record.id, expected],
            )
            .map(|count| count == 1)
            .map_err(|e| e.to_string())
    }

    fn get_growth_application(&self, id: &str) -> Result<Option<GrowthApplicationRecord>, String> {
        self.connection()?
            .query_row(
                "SELECT record, status FROM growth_applications WHERE id=?1",
                [id],
                status_row,
            )
            .optional()
            .map_err(|e| e.to_string())?
            .map(decode_growth_application)
            .transpose()
    }

    fn list_growth_applications(
        &self,
        limit: usize,
    ) -> Result<Vec<GrowthApplicationRecord>, String> {
        let connection = self.connection()?;
        let mut statement = connection
            .prepare("SELECT record, status FROM growth_applications ORDER BY rowid ASC LIMIT ?1")
            .map_err(|e| e.to_string())?;
        let rows = statement
            .query_map([limit.min(10_000) as i64], status_row)
            .map_err(|e| e.to_string())?;
        rows.map(|row| decode_growth_application(row.map_err(|e| e.to_string())?))
            .collect()
    }

    fn insert_growth_feedback(&self, feedback: &GrowthFeedback) -> Result<(), String> {
        let json = serde_json::to_string(feedback).map_err(|e| e.to_string())?;
        let status = serde_json::to_string(&feedback.status).map_err(|e| e.to_string())?;
        self.connection()?
            .execute(
                "INSERT INTO growth_feedback (id, record, status) VALUES (?1, ?2, ?3)",
                params![feedback.id, json, status],
            )
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    fn update_growth_feedback(
        &self,
        feedback: &GrowthFeedback,
        expected: GrowthFeedbackStatus,
    ) -> Result<bool, String> {
        let json = serde_json::to_string(feedback).map_err(|e| e.to_string())?;
        let status = serde_json::to_string(&feedback.status).map_err(|e| e.to_string())?;
        let expected = serde_json::to_string(&expected).map_err(|e| e.to_string())?;
        self.connection()?
            .execute(
                "UPDATE growth_feedback SET record=?1, status=?2 WHERE id=?3 AND status=?4",
                params![json, status, feedback.id, expected],
            )
            .map(|count| count == 1)
            .map_err(|e| e.to_string())
    }

    fn list_growth_feedback(&self, limit: usize) -> Result<Vec<GrowthFeedback>, String> {
        let connection = self.connection()?;
        let mut statement = connection
            .prepare("SELECT record, status FROM growth_feedback ORDER BY rowid ASC LIMIT ?1")
            .map_err(|e| e.to_string())?;
        let rows = statement
            .query_map([limit.min(10_000) as i64], status_row)
            .map_err(|e| e.to_string())?;
        rows.map(|row| decode_growth_feedback(row.map_err(|e| e.to_string())?))
            .collect()
    }

    fn commit_growth_review(
        &self,
        decision: &DecisionRecord,
        application: &GrowthApplicationRecord,
        expected: ApplicationStatus,
        feedback: &GrowthFeedback,
    ) -> Result<bool, String> {
        let decision_json = serde_json::to_string(decision).map_err(|e| e.to_string())?;
        let decision_status = serde_json::to_string(&decision.status).map_err(|e| e.to_string())?;
        let application_json = serde_json::to_string(application).map_err(|e| e.to_string())?;
        let application_status =
            serde_json::to_string(&application.status).map_err(|e| e.to_string())?;
        let expected = serde_json::to_string(&expected).map_err(|e| e.to_string())?;
        let feedback_json = serde_json::to_string(feedback).map_err(|e| e.to_string())?;
        let feedback_status = serde_json::to_string(&feedback.status).map_err(|e| e.to_string())?;
        let mut connection = self.connection()?;
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| e.to_string())?;
        let updated = transaction
            .execute(
                "UPDATE growth_applications SET record=?1, status=?2 WHERE id=?3 AND status=?4",
                params![
                    application_json,
                    application_status,
                    application.id,
                    expected
                ],
            )
            .map_err(|e| e.to_string())?;
        if updated != 1 {
            transaction.rollback().map_err(|e| e.to_string())?;
            return Ok(false);
        }
        transaction
            .execute(
                "INSERT INTO decisions (id, record, status) VALUES (?1, ?2, ?3)",
                params![decision.id, decision_json, decision_status],
            )
            .map_err(|e| e.to_string())?;
        transaction
            .execute(
                "INSERT INTO growth_feedback (id, record, status) VALUES (?1, ?2, ?3)",
                params![feedback.id, feedback_json, feedback_status],
            )
            .map_err(|e| e.to_string())?;
        transaction.commit().map_err(|e| e.to_string())?;
        Ok(true)
    }
}
