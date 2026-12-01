//! Two-pass migration from the Python gateway's SQLite spool.
//!
//! Source rows are keyed by `spool_key`; terminal evidence never regresses, and
//! ambiguous observations become durable conflicts instead of replay attempts.
mod source;

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use self::source::{
    backup_database, read_source_rows, row_state_digest, source_identity_digest, validate_source,
    TempDatabase,
};
use super::{
    memory_add_sync, sync_sqlite_sidecar_modes, MemoryAddRequest, MutationFault, Store, StoreError,
    StoreInner,
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MigrationPass {
    Initial,
    Final,
}

impl MigrationPass {
    fn as_str(self) -> &'static str {
        match self {
            Self::Initial => "initial",
            Self::Final => "final",
        }
    }
}

#[derive(Clone, Debug)]
pub struct PythonSpoolImportOptions {
    pub source_database: PathBuf,
    pub pass: MigrationPass,
    pub remote_identity: String,
    pub default_space_id: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PythonSpoolImportReport {
    pub run_id: String,
    pub pass: MigrationPass,
    pub source_rows: u64,
    pub source_high_water: i64,
    pub source_identity_digest: String,
    pub row_state_digest: String,
    pub imported: u64,
    pub updated: u64,
    pub duplicates: u64,
    pub conflicts: u64,
    pub preserved_without_replay: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct PythonSpoolSourceAttestation {
    pub source_high_water: i64,
    pub source_identity_digest: String,
    pub row_state_digest: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PythonSpoolRecord {
    pub source_spool_key: String,
    pub receipt_id: String,
    pub tool_name: String,
    pub memory_id: Option<String>,
    pub payload_digest: String,
    pub state: String,
    pub materialization_state: String,
}

#[derive(Clone)]
struct SourceRow {
    rowid: i64,
    spool_key: String,
    tool_name: String,
    memory_id: Option<String>,
    request_body: Vec<u8>,
    state: String,
    created_at_unix_ms: i64,
    updated_at_unix_ms: i64,
    attempt_count: i64,
    verify_attempts: i64,
    payload_digest: String,
}

impl Store {
    pub async fn import_python_spool(
        &self,
        options: PythonSpoolImportOptions,
    ) -> Result<PythonSpoolImportReport, StoreError> {
        self.run_blocking(move |inner| import_python_spool_sync(&inner, options))
            .await
    }

    pub async fn python_spool_records(&self) -> Result<Vec<PythonSpoolRecord>, StoreError> {
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let mut statement = connection.prepare(
                "SELECT source_spool_key, receipt_id, tool_name, memory_id,
                    payload_digest, state, materialization_state
                 FROM python_spool_imports ORDER BY source_rowid, source_spool_key",
            )?;
            let rows = statement.query_map([], |row| {
                Ok(PythonSpoolRecord {
                    source_spool_key: row.get(0)?,
                    receipt_id: row.get(1)?,
                    tool_name: row.get(2)?,
                    memory_id: row.get(3)?,
                    payload_digest: row.get(4)?,
                    state: row.get(5)?,
                    materialization_state: row.get(6)?,
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(StoreError::from)
        })
        .await
    }

    pub async fn python_spool_conflict_count(&self) -> Result<u64, StoreError> {
        self.run_blocking(move |inner| {
            let count: i64 = inner.connection()?.query_row(
                "SELECT COUNT(*) FROM python_spool_conflicts",
                [],
                |row| row.get(0),
            )?;
            u64::try_from(count)
                .map_err(|_| StoreError::Corrupt("negative spool conflict count".to_string()))
        })
        .await
    }

    pub(crate) async fn inspect_python_spool_source(
        &self,
        source_database: PathBuf,
    ) -> Result<PythonSpoolSourceAttestation, StoreError> {
        self.run_blocking(move |inner| {
            let capture = capture_source(&inner, &source_database)?;
            Ok(PythonSpoolSourceAttestation {
                source_high_water: capture.source_high_water,
                source_identity_digest: capture.source_identity_digest,
                row_state_digest: capture.row_state_digest,
            })
        })
        .await
    }
}

fn import_python_spool_sync(
    inner: &StoreInner,
    options: PythonSpoolImportOptions,
) -> Result<PythonSpoolImportReport, StoreError> {
    if inner.production_owner {
        return Err(StoreError::PythonSpool(
            "spool import is forbidden while this process owns production writes".to_string(),
        ));
    }
    if options.default_space_id.trim().is_empty() {
        return Err(StoreError::PythonSpool(
            "default Space must not be empty".to_string(),
        ));
    }
    if options.remote_identity.trim().is_empty() {
        return Err(StoreError::PythonSpool(
            "remote identity must not be empty".to_string(),
        ));
    }
    let capture = capture_source(inner, &options.source_database)?;
    let source_identity_digest = capture.source_identity_digest.clone();
    let replica_snapshots: i64 = inner.connection()?.query_row(
        "SELECT COUNT(*) FROM import_snapshots WHERE remote_identity = ?1",
        [&options.remote_identity],
        |row| row.get(0),
    )?;
    if replica_snapshots == 0 {
        return Err(StoreError::PythonSpool(format!(
            "remote identity {} has no imported bootstrap snapshot",
            options.remote_identity
        )));
    }
    if options.pass == MigrationPass::Final {
        let initial_runs: i64 = inner.connection()?.query_row(
            "SELECT COUNT(*) FROM python_spool_import_runs
             WHERE pass = 'initial' AND remote_identity = ?1
               AND source_identity_digest = ?2",
            params![options.remote_identity, source_identity_digest],
            |row| row.get(0),
        )?;
        if initial_runs == 0 {
            return Err(StoreError::PythonSpool(
                "final spool import requires a completed initial pass".to_string(),
            ));
        }
    }
    let rows = capture.rows;
    let now = now_unix_ms();
    let mut report = PythonSpoolImportReport {
        run_id: format!("spool_import_{}", Uuid::new_v4().simple()),
        pass: options.pass,
        source_rows: rows.len() as u64,
        source_high_water: capture.source_high_water,
        source_identity_digest: source_identity_digest.clone(),
        row_state_digest: capture.row_state_digest,
        imported: 0,
        updated: 0,
        duplicates: 0,
        conflicts: 0,
        preserved_without_replay: 0,
    };

    for row in rows {
        let disposition = preserve_row(inner, &row, now)?;
        match disposition {
            PreserveDisposition::Inserted => report.imported += 1,
            PreserveDisposition::Updated => report.updated += 1,
            PreserveDisposition::Duplicate => report.duplicates += 1,
            PreserveDisposition::Conflict => {
                report.conflicts += 1;
                continue;
            }
        }
        let materialization = materialize_row(
            inner,
            &row,
            &options.remote_identity,
            &options.default_space_id,
            now,
        )?;
        if matches!(materialization, Materialization::Conflict) {
            report.conflicts += 1;
        }
        if !matches!(materialization, Materialization::Materialized) || row.state == "dead_letter" {
            report.preserved_without_replay += 1;
        }
    }

    let connection = inner.connection()?;
    connection.execute(
        "INSERT INTO python_spool_import_runs(
            run_id, pass, remote_identity, source_identity_digest,
            source_high_water, source_rows, row_state_digest, imported,
            updated, duplicates, conflicts, completed_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            report.run_id,
            report.pass.as_str(),
            options.remote_identity,
            source_identity_digest,
            report.source_high_water,
            report.source_rows,
            report.row_state_digest,
            report.imported,
            report.updated,
            report.duplicates,
            report.conflicts,
            now,
        ],
    )?;
    sync_sqlite_sidecar_modes(&inner.database_path)?;
    Ok(report)
}

struct SourceCapture {
    rows: Vec<SourceRow>,
    source_high_water: i64,
    source_identity_digest: String,
    row_state_digest: String,
}

fn capture_source(inner: &StoreInner, source_database: &Path) -> Result<SourceCapture, StoreError> {
    validate_source(source_database)?;
    let expected_source_identity = source_identity_digest(source_database)?;
    let backup_path = inner.root.join(format!(
        "python-spool-backup-{}.sqlite3",
        Uuid::new_v4().simple()
    ));
    let _cleanup = TempDatabase::new(backup_path.clone());
    backup_database(source_database, &backup_path)?;
    if source_identity_digest(source_database)? != expected_source_identity {
        return Err(StoreError::PythonSpool(
            "source database was replaced during capture".to_string(),
        ));
    }
    let rows = read_source_rows(&backup_path)?;
    Ok(SourceCapture {
        source_high_water: rows.iter().map(|row| row.rowid).max().unwrap_or(0),
        row_state_digest: row_state_digest(&rows),
        source_identity_digest: expected_source_identity,
        rows,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PreserveDisposition {
    Inserted,
    Updated,
    Duplicate,
    Conflict,
}

fn preserve_row(
    inner: &StoreInner,
    row: &SourceRow,
    now: i64,
) -> Result<PreserveDisposition, StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let existing: Option<(String, String)> = transaction
        .query_row(
            "SELECT payload_digest, state FROM python_spool_imports
             WHERE source_spool_key = ?1",
            [&row.spool_key],
            |record| Ok((record.get(0)?, record.get(1)?)),
        )
        .optional()?;
    let disposition = match existing {
        None => {
            transaction.execute(
                "INSERT INTO python_spool_imports(
                    source_spool_key, receipt_id, tool_name, memory_id, payload_digest,
                    request_body, state, source_rowid, source_created_at_unix_ms,
                    source_updated_at_unix_ms, attempt_count, verify_attempts,
                    materialization_state, imported_at_unix_ms, updated_at_unix_ms
                 ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12,
                    'pending', ?13, ?13)",
                params![
                    row.spool_key,
                    receipt_id(&row.spool_key),
                    row.tool_name,
                    row.memory_id,
                    row.payload_digest,
                    row.request_body,
                    row.state,
                    row.rowid,
                    row.created_at_unix_ms,
                    row.updated_at_unix_ms,
                    row.attempt_count,
                    row.verify_attempts,
                    now,
                ],
            )?;
            PreserveDisposition::Inserted
        }
        Some((existing_digest, existing_state)) if existing_digest != row.payload_digest => {
            let inserted =
                insert_conflict(&transaction, row, &existing_digest, &existing_state, now)?;
            if inserted {
                PreserveDisposition::Conflict
            } else {
                PreserveDisposition::Duplicate
            }
        }
        Some((_, existing_state)) if existing_state == row.state => {
            transaction.execute(
                "UPDATE python_spool_imports SET
                    source_rowid = MAX(source_rowid, ?2),
                    source_updated_at_unix_ms = MAX(source_updated_at_unix_ms, ?3),
                    attempt_count = MAX(attempt_count, ?4),
                    verify_attempts = MAX(verify_attempts, ?5),
                    updated_at_unix_ms = ?6
                 WHERE source_spool_key = ?1",
                params![
                    row.spool_key,
                    row.rowid,
                    row.updated_at_unix_ms,
                    row.attempt_count,
                    row.verify_attempts,
                    now,
                ],
            )?;
            PreserveDisposition::Duplicate
        }
        Some((_, existing_state)) if existing_state == "pending" => {
            transaction.execute(
                "UPDATE python_spool_imports SET state = ?2,
                    source_rowid = MAX(source_rowid, ?3),
                    source_updated_at_unix_ms = MAX(source_updated_at_unix_ms, ?4),
                    attempt_count = MAX(attempt_count, ?5),
                    verify_attempts = MAX(verify_attempts, ?6),
                    updated_at_unix_ms = ?7
                 WHERE source_spool_key = ?1",
                params![
                    row.spool_key,
                    row.state,
                    row.rowid,
                    row.updated_at_unix_ms,
                    row.attempt_count,
                    row.verify_attempts,
                    now,
                ],
            )?;
            PreserveDisposition::Updated
        }
        Some((existing_digest, existing_state)) => {
            let inserted =
                insert_conflict(&transaction, row, &existing_digest, &existing_state, now)?;
            if inserted {
                PreserveDisposition::Conflict
            } else {
                PreserveDisposition::Duplicate
            }
        }
    };
    transaction.commit()?;
    Ok(disposition)
}

fn insert_conflict(
    transaction: &rusqlite::Transaction<'_>,
    row: &SourceRow,
    existing_digest: &str,
    existing_state: &str,
    now: i64,
) -> Result<bool, StoreError> {
    let changed = transaction.execute(
        "INSERT OR IGNORE INTO python_spool_conflicts(
            conflict_id, source_spool_key, existing_payload_digest,
            observed_payload_digest, existing_state, observed_state,
            observed_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            format!("spool_conflict_{}", Uuid::new_v4().simple()),
            row.spool_key,
            existing_digest,
            row.payload_digest,
            existing_state,
            row.state,
            now,
        ],
    )?;
    Ok(changed == 1)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Materialization {
    Materialized,
    Blocked,
    Conflict,
}

fn materialize_row(
    inner: &StoreInner,
    row: &SourceRow,
    remote_identity: &str,
    default_space_id: &str,
    now: i64,
) -> Result<Materialization, StoreError> {
    let connection = inner.connection()?;
    let state: String = connection.query_row(
        "SELECT materialization_state FROM python_spool_imports
         WHERE source_spool_key = ?1",
        [&row.spool_key],
        |record| record.get(0),
    )?;
    drop(connection);
    let request = match parse_memory_add(row, default_space_id) {
        Ok(request) => request,
        Err(_) => {
            set_materialization(inner, &row.spool_key, "blocked")?;
            return Ok(Materialization::Blocked);
        }
    };
    if let Some((remote_edge_id, canonical_json, canonical_digest)) =
        resolve_remote_memory(inner, remote_identity, request.edge_id.as_deref().unwrap())?
    {
        if !matches_existing_memory(
            inner,
            &remote_edge_id,
            &canonical_json,
            &request,
            row.state == "acked",
        )? {
            record_alias_conflict(inner, row, &canonical_digest, now)?;
            set_materialization(inner, &row.spool_key, "blocked")?;
            return Ok(Materialization::Conflict);
        }
        set_materialization(inner, &row.spool_key, "materialized")?;
        if row.state == "dead_letter" {
            cancel_import_outbox(inner, &receipt_id(&row.spool_key))?;
        }
        return Ok(Materialization::Materialized);
    }
    if state != "materialized" {
        memory_add_sync(inner, request, MutationFault::None)?;
        set_materialization(inner, &row.spool_key, "materialized")?;
    }
    if row.state == "dead_letter" {
        cancel_import_outbox(inner, &receipt_id(&row.spool_key))?;
    }
    Ok(Materialization::Materialized)
}

fn resolve_remote_memory(
    inner: &StoreInner,
    remote_identity: &str,
    remote_id: &str,
) -> Result<Option<(String, String, String)>, StoreError> {
    inner
        .connection()?
        .query_row(
            "SELECT object.edge_id, object.canonical_json, object.canonical_digest
             FROM remote_aliases AS alias
             JOIN canonical_objects AS object ON object.edge_id = alias.edge_id
             WHERE alias.remote_identity = ?1
               AND alias.object_type = 'Memory'
               AND alias.remote_id = ?2",
            params![remote_identity, remote_id],
            |record| Ok((record.get(0)?, record.get(1)?, record.get(2)?)),
        )
        .optional()
        .map_err(StoreError::from)
}

fn matches_existing_memory(
    inner: &StoreInner,
    remote_edge_id: &str,
    canonical_json: &str,
    request: &MemoryAddRequest,
    labels_may_have_evolved: bool,
) -> Result<bool, StoreError> {
    let canonical: Value = serde_json::from_str(canonical_json)?;
    let properties = canonical.get("properties").unwrap_or(&canonical);
    if properties.get("content").and_then(Value::as_str) != Some(request.content.as_str()) {
        return Ok(false);
    }
    for (field, expected) in [
        ("title", request.title.as_deref()),
        ("unit_type", request.unit_type.as_deref()),
        ("event_start", request.event_start.as_deref()),
    ] {
        if expected.is_some() && properties.get(field).and_then(Value::as_str) != expected {
            return Ok(false);
        }
    }
    if !request.labels.is_empty() && !labels_may_have_evolved {
        let connection = inner.connection()?;
        let mut statement =
            connection.prepare("SELECT label FROM object_labels WHERE edge_id = ?1")?;
        let existing = statement
            .query_map([remote_edge_id], |row| row.get::<_, String>(0))?
            .collect::<Result<std::collections::BTreeSet<_>, _>>()?;
        let requested = request
            .labels
            .iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>();
        if existing != requested {
            return Ok(false);
        }
    }
    Ok(true)
}

fn record_alias_conflict(
    inner: &StoreInner,
    row: &SourceRow,
    remote_digest: &str,
    now: i64,
) -> Result<(), StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    insert_conflict(&transaction, row, remote_digest, "bootstrap_remote", now)?;
    transaction.commit()?;
    Ok(())
}

fn cancel_import_outbox(inner: &StoreInner, receipt_id: &str) -> Result<(), StoreError> {
    inner.connection()?.execute(
        "UPDATE outbox SET state = 'cancelled', claimed_process_generation = NULL
         WHERE operation_key = ?1 AND state IN ('pending', 'claimed')",
        [receipt_id],
    )?;
    Ok(())
}

fn set_materialization(inner: &StoreInner, spool_key: &str, state: &str) -> Result<(), StoreError> {
    inner.connection()?.execute(
        "UPDATE python_spool_imports SET materialization_state = ?2
         WHERE source_spool_key = ?1",
        params![spool_key, state],
    )?;
    Ok(())
}

fn parse_memory_add(
    row: &SourceRow,
    default_space_id: &str,
) -> Result<MemoryAddRequest, StoreError> {
    if row.tool_name != "memory_add" {
        return Err(StoreError::PythonSpool(format!(
            "unsupported durable tool {}",
            row.tool_name
        )));
    }
    let payload: Value = serde_json::from_slice(&row.request_body)?;
    if payload.get("method").and_then(Value::as_str) != Some("tools/call")
        || payload.pointer("/params/name").and_then(Value::as_str) != Some("memory_add")
    {
        return Err(StoreError::PythonSpool(
            "spool payload is not a memory_add tools/call".to_string(),
        ));
    }
    let arguments = payload
        .pointer("/params/arguments")
        .and_then(Value::as_object)
        .ok_or_else(|| StoreError::PythonSpool("memory_add arguments are missing".to_string()))?;
    let content = arguments
        .get("content")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| StoreError::PythonSpool("memory_add content is missing".to_string()))?;
    let edge_id = arguments
        .get("id")
        .and_then(Value::as_str)
        .or(row.memory_id.as_deref())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| StoreError::PythonSpool("memory_add stable id is missing".to_string()))?;
    let labels = match arguments.get("labels") {
        Some(Value::String(value)) => value
            .split(',')
            .map(str::trim)
            .filter(|label| !label.is_empty())
            .map(str::to_string)
            .collect(),
        Some(Value::Array(values)) => values
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        _ => vec![],
    };
    Ok(MemoryAddRequest {
        receipt_id: receipt_id(&row.spool_key),
        edge_id: Some(edge_id.to_string()),
        space_id: arguments
            .get("space_id")
            .and_then(Value::as_str)
            .unwrap_or(default_space_id)
            .to_string(),
        content: content.to_string(),
        title: optional_string(arguments.get("title")),
        labels,
        unit_type: optional_string(arguments.get("unit_type")),
        recorded_at_unix_ms: row.created_at_unix_ms,
        event_start: optional_string(arguments.get("event_start")),
    })
}

fn optional_string(value: Option<&Value>) -> Option<String> {
    value.and_then(Value::as_str).map(str::to_string)
}

fn receipt_id(spool_key: &str) -> String {
    format!("python-spool:{spool_key}")
}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or_default()
}
