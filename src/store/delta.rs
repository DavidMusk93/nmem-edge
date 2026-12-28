//! Delta application: the write path behind the ostore sync lane.
//!
//! The owner publishes record-level deltas (only the records whose bytes
//! changed since the last snapshot). This module turns one delta batch into
//! canonical rows, remote aliases, label rows and search projections inside a
//! single `IMMEDIATE` transaction, and turns deletions into tombstones so every
//! query path stops returning them.
//!
//! It exists because the archive import path is `INSERT OR IGNORE`: it was
//! designed for whole snapshots, where a row that already exists is assumed
//! unchanged. Re-importing a delta through it would silently drop every update.

use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;

use std::time::{SystemTime, UNIX_EPOCH};

use super::import::{deterministic_edge_id, parse_timestamp_millis};
use super::schema;
use super::sync::{
    active_conflict_sync, persist_conflict, read_base, read_local_candidate, upsert_sync_base,
};
use super::{canonicalize_json, search, sha256_hex, Store, StoreError};
use crate::sync::merge::{three_way_merge, Candidate, MergeAction, RemoteCandidate};

/// Metadata keys owned by the ostore lane.
pub const CURSOR_KEY: &str = "ostore_cursor";
pub const BASE_KEY: &str = "ostore_base";
/// When the lane last applied anything, in epoch milliseconds.
///
/// Snapshot directory names come from the owner's clock and carry no zone, so
/// they cannot be converted to an instant. Readers that want "how current is
/// this replica" must use this stamp instead.
pub const APPLIED_AT_KEY: &str = "ostore_applied_at_unix_ms";
/// Last time the lane *tried* to pull, and the error if that attempt failed.
///
/// Applied-time alone cannot tell "idle because nothing changed" from "broken":
/// with a three-hourly owner cadence an idle-but-healthy replica ages past any
/// short freshness window. These two keys make the difference visible to readers
/// that only see the database.
pub const LAST_ATTEMPT_KEY: &str = "ostore_last_attempt_unix_ms";
pub const LAST_ERROR_KEY: &str = "ostore_last_error";

const TOMBSTONE_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1000;

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or_default()
}

/// One node record from a delta pack (`nodes/<Type>.jsonl`).
#[derive(Clone, Debug)]
pub struct DeltaObject {
    pub object_type: String,
    pub remote_id: String,
    pub value: Value,
}

/// One edge record from a delta pack (`relationships/<TYPE>.jsonl`).
#[derive(Clone, Debug)]
pub struct DeltaRelationship {
    pub relation_type: String,
    pub remote_id: String,
    pub from: (String, String),
    pub to: (String, String),
    pub value: Value,
}

/// A record the owner says no longer exists.
#[derive(Clone, Debug)]
pub struct DeltaDeletion {
    pub object_type: String,
    pub remote_id: String,
}

#[derive(Clone, Debug, Default)]
pub struct DeltaBatch {
    /// Cursor written in the same transaction as the rows.
    pub cursor: String,
    /// Human-readable cause recorded on tombstones (`ostore:<ts>`).
    pub cause: String,
    pub objects: Vec<DeltaObject>,
    pub relationships: Vec<DeltaRelationship>,
    pub deletions: Vec<DeltaDeletion>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct DeltaOutcome {
    pub generation: u64,
    pub inserted: u64,
    pub updated: u64,
    pub unchanged: u64,
    pub relationships: u64,
    pub deleted: u64,
    pub unresolved: u64,
    pub labels: u64,
    /// Remote records kept out of a locally pending or conflicted lane.
    pub deferred: u64,
}

impl DeltaOutcome {
    pub fn changed(&self) -> bool {
        self.inserted + self.updated + self.relationships + self.deleted > 0
    }
}

/// Snapshot of what the lane has applied, for `/debug/ostore`.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub struct DeltaCursor {
    pub cursor: Option<String>,
    pub base: Option<String>,
    pub objects: u64,
    /// Epoch milliseconds of the last applied pack or bootstrap.
    pub applied_at_unix_ms: Option<i64>,
    /// Epoch milliseconds of the last completed attempt, successful or not.
    pub last_attempt_unix_ms: Option<i64>,
    /// Last attempt's error, empty when it succeeded.
    pub last_error: Option<String>,
}

impl Store {
    pub async fn apply_delta(
        &self,
        remote_identity: &str,
        batch: DeltaBatch,
    ) -> Result<DeltaOutcome, StoreError> {
        if remote_identity.is_empty() {
            return Err(StoreError::InvalidArchive(
                "delta batch needs a remote identity".to_string(),
            ));
        }
        let remote_identity = remote_identity.to_string();
        self.run_blocking(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            super::require_current_process(&transaction, inner.process_generation)?;
            let outcome = apply_batch(&transaction, &remote_identity, &batch, now_unix_ms())?;
            if !batch.cursor.is_empty() {
                schema::set_metadata_text(&transaction, CURSOR_KEY, &batch.cursor)?;
                schema::set_metadata_text(
                    &transaction,
                    APPLIED_AT_KEY,
                    &now_unix_ms().to_string(),
                )?;
            }
            transaction.commit()?;
            Ok(outcome)
        })
        .await
    }

    /// Remember a bootstrap point without touching any row (base import does
    /// the writing through `import_archive`).
    pub async fn set_ostore_checkpoint(
        &self,
        cursor: &str,
        base: Option<&str>,
    ) -> Result<(), StoreError> {
        let cursor = cursor.to_string();
        let base = base.map(ToOwned::to_owned);
        self.run_blocking(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            super::require_current_process(&transaction, inner.process_generation)?;
            schema::set_metadata_text(&transaction, CURSOR_KEY, &cursor)?;
            schema::set_metadata_text(&transaction, APPLIED_AT_KEY, &now_unix_ms().to_string())?;
            if let Some(base) = base {
                schema::set_metadata_text(&transaction, BASE_KEY, &base)?;
            }
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    /// Record one lane attempt (success clears the error, failure keeps it).
    pub async fn set_ostore_health(&self, error: Option<&str>) -> Result<(), StoreError> {
        let error = error.map(ToOwned::to_owned);
        self.run_blocking(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            super::require_current_process(&transaction, inner.process_generation)?;
            schema::set_metadata_text(&transaction, LAST_ATTEMPT_KEY, &now_unix_ms().to_string())?;
            schema::set_metadata_text(
                &transaction,
                LAST_ERROR_KEY,
                error.as_deref().unwrap_or(""),
            )?;
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn ostore_cursor(&self) -> Result<DeltaCursor, StoreError> {
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let read = |key: &str| -> Result<Option<String>, StoreError> {
                Ok(connection
                    .query_row(
                        "SELECT value FROM store_metadata WHERE key = ?1",
                        [key],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()?)
            };
            let objects: i64 =
                connection.query_row("SELECT COUNT(*) FROM canonical_objects", [], |row| {
                    row.get(0)
                })?;
            Ok(DeltaCursor {
                cursor: read(CURSOR_KEY)?,
                base: read(BASE_KEY)?,
                objects: u64::try_from(objects).unwrap_or_default(),
                applied_at_unix_ms: read(APPLIED_AT_KEY)?.and_then(|v| v.parse().ok()),
                last_attempt_unix_ms: read(LAST_ATTEMPT_KEY)?.and_then(|v| v.parse().ok()),
                last_error: read(LAST_ERROR_KEY)?.filter(|value| !value.is_empty()),
            })
        })
        .await
    }
}

enum DeltaGuardAction {
    Apply,
    Skip,
}

fn edge_has_pending_outbox(
    transaction: &Transaction<'_>,
    edge_id: &str,
) -> Result<bool, StoreError> {
    Ok(transaction.query_row(
        "SELECT EXISTS(SELECT 1 FROM outbox
         WHERE edge_id = ?1 AND state IN ('pending', 'claimed'))",
        [edge_id],
        |row| row.get::<_, i64>(0),
    )? != 0)
}

fn edge_is_blocked(transaction: &Transaction<'_>, edge_id: &str) -> Result<bool, StoreError> {
    Ok(active_conflict_sync(transaction, edge_id)?.is_some()
        || edge_has_pending_outbox(transaction, edge_id)?)
}

/// Keeps a locally accepted, not-yet-replayed mutation authoritative until the
/// outbox settles it. A concurrent remote change is preserved as a conflict
/// instead of silently overwriting the local write.
fn guard_remote_change(
    transaction: &Transaction<'_>,
    edge_id: &str,
    remote: &Candidate,
    snapshot_id: &str,
    now_unix_ms: i64,
) -> Result<DeltaGuardAction, StoreError> {
    if active_conflict_sync(transaction, edge_id)?.is_some() {
        return Ok(DeltaGuardAction::Skip);
    }
    if !edge_has_pending_outbox(transaction, edge_id)? {
        return Ok(DeltaGuardAction::Apply);
    }
    let local = read_local_candidate(transaction, edge_id)?;
    if local == *remote {
        return Ok(DeltaGuardAction::Skip);
    }
    let base = read_base(transaction, edge_id)?;
    let remote_known = RemoteCandidate::Known(remote.clone());
    match three_way_merge(&base, &local, &remote_known) {
        MergeAction::Conflict => {
            persist_conflict(
                transaction,
                edge_id,
                &base,
                &local,
                &remote_known,
                snapshot_id,
                now_unix_ms,
            )?;
            Ok(DeltaGuardAction::Skip)
        }
        MergeAction::PushLocal | MergeAction::Coalesce | MergeAction::Hold => {
            Ok(DeltaGuardAction::Skip)
        }
        MergeAction::ApplyRemote => Ok(DeltaGuardAction::Apply),
    }
}

fn apply_batch(
    transaction: &Transaction<'_>,
    remote_identity: &str,
    batch: &DeltaBatch,
    now_unix_ms: i64,
) -> Result<DeltaOutcome, StoreError> {
    let generation = schema::metadata_i64(transaction, "store_generation")? + 1;
    let snapshot_id = if batch.cursor.is_empty() {
        "ostore-delta"
    } else {
        batch.cursor.as_str()
    };
    let mut outcome = DeltaOutcome {
        generation: u64::try_from(generation).unwrap_or_default(),
        ..DeltaOutcome::default()
    };

    for object in &batch.objects {
        let edge_id =
            deterministic_edge_id(remote_identity, &object.object_type, &object.remote_id);
        let remote = Candidate::present(object.value.clone());
        if matches!(
            guard_remote_change(transaction, &edge_id, &remote, snapshot_id, now_unix_ms)?,
            DeltaGuardAction::Skip
        ) {
            outcome.deferred += 1;
            continue;
        }
        let state = upsert_object(transaction, remote_identity, object, generation)?;
        upsert_sync_base(transaction, &edge_id, &remote, snapshot_id, generation)?;
        match state {
            ObjectState::Inserted => outcome.inserted += 1,
            ObjectState::Updated(labels) => {
                outcome.updated += 1;
                outcome.labels += labels;
            }
            ObjectState::Unchanged => outcome.unchanged += 1,
        }
    }

    for relationship in &batch.relationships {
        let from = resolve_endpoint(
            transaction,
            remote_identity,
            &relationship.from.0,
            &relationship.from.1,
        )?;
        let to = resolve_endpoint(
            transaction,
            remote_identity,
            &relationship.to.0,
            &relationship.to.1,
        )?;
        if let (Some(from), Some(to)) = (&from, &to) {
            if edge_is_blocked(transaction, from)? || edge_is_blocked(transaction, to)? {
                outcome.deferred += 1;
                continue;
            }
        }
        match upsert_relationship(transaction, remote_identity, relationship, generation)? {
            Some(_) => outcome.relationships += 1,
            None => outcome.unresolved += 1,
        }
    }

    for deletion in &batch.deletions {
        let Some(edge_id) = resolve_endpoint(
            transaction,
            remote_identity,
            &deletion.object_type,
            &deletion.remote_id,
        )?
        else {
            continue;
        };
        let digest: Option<String> = transaction
            .query_row(
                "SELECT canonical_digest FROM canonical_objects WHERE edge_id = ?1",
                [&edge_id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(digest) = digest else {
            continue;
        };
        let prior_digest = read_base(transaction, &edge_id)?
            .digest()
            .map(str::to_owned)
            .unwrap_or_else(|| digest.clone());
        let remote = Candidate::deleted(&prior_digest);
        if matches!(
            guard_remote_change(transaction, &edge_id, &remote, snapshot_id, now_unix_ms)?,
            DeltaGuardAction::Skip
        ) {
            outcome.deferred += 1;
            continue;
        }
        if tombstone(
            transaction,
            remote_identity,
            deletion,
            &batch.cause,
            generation,
        )? {
            outcome.deleted += 1;
        }
        upsert_sync_base(
            transaction,
            &edge_id,
            &Candidate::deleted(&digest),
            snapshot_id,
            generation,
        )?;
    }

    if outcome.changed() {
        schema::set_metadata_i64(transaction, "store_generation", generation)?;
    }
    Ok(outcome)
}

enum ObjectState {
    Inserted,
    Updated(u64),
    Unchanged,
}

fn projected_fields(value: &Value) -> (String, Option<i64>, Option<String>) {
    let properties = value.get("properties").unwrap_or(value);
    let space_id = properties
        .get("space_id")
        .and_then(Value::as_str)
        .unwrap_or("default")
        .to_string();
    let recorded_at = properties
        .get("recorded_at_unix_ms")
        .and_then(Value::as_i64)
        .or_else(|| {
            properties
                .get("recorded_at")
                .or_else(|| properties.get("created_at"))
                .and_then(Value::as_str)
                .and_then(parse_timestamp_millis)
        });
    let event_start = properties
        .get("event_start")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    (space_id, recorded_at, event_start)
}

fn upsert_object(
    transaction: &Transaction<'_>,
    remote_identity: &str,
    object: &DeltaObject,
    generation: i64,
) -> Result<ObjectState, StoreError> {
    let edge_id = deterministic_edge_id(remote_identity, &object.object_type, &object.remote_id);
    let canonical = canonicalize_json(object.value.clone());
    let canonical_json = serde_json::to_string(&canonical)?;
    let digest = sha256_hex(canonical_json.as_bytes());
    let (space_id, recorded_at, event_start) = projected_fields(&canonical);
    let object_time = recorded_at.unwrap_or(generation);

    let existing: Option<(String, String)> = transaction
        .query_row(
            "SELECT canonical_digest, origin FROM canonical_objects WHERE edge_id = ?1",
            [&edge_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;

    let state = match existing {
        None => {
            transaction.execute(
                "INSERT INTO canonical_objects(
                    edge_id, space_id, object_type, canonical_json, canonical_digest,
                    origin, generation, recorded_at_unix_ms, event_start,
                    created_at_unix_ms, updated_at_unix_ms
                 ) VALUES(?1, ?2, ?3, ?4, ?5, 'remote', ?6, ?7, ?8, ?9, ?9)",
                params![
                    edge_id,
                    space_id,
                    object.object_type,
                    canonical_json,
                    digest,
                    generation,
                    recorded_at,
                    event_start,
                    object_time
                ],
            )?;
            transaction.execute(
                "INSERT OR IGNORE INTO remote_aliases(
                    remote_identity, object_type, remote_id, edge_id, assigned_generation
                 ) VALUES(?1, ?2, ?3, ?4, ?5)",
                params![
                    remote_identity,
                    object.object_type,
                    object.remote_id,
                    edge_id,
                    generation
                ],
            )?;
            // The owner says the object exists again: drop any tombstone from a
            // previous deletion so every query path sees it.
            transaction.execute("DELETE FROM tombstones WHERE edge_id = ?1", [&edge_id])?;
            project_memory(
                transaction,
                &edge_id,
                &object.object_type,
                &canonical,
                &space_id,
            )?;
            ObjectState::Inserted
        }
        Some((existing_digest, _origin)) if existing_digest == digest => ObjectState::Unchanged,
        Some(_) => {
            transaction.execute(
                "UPDATE canonical_objects
                    SET canonical_json = ?2,
                        canonical_digest = ?3,
                        space_id = ?4,
                        generation = ?5,
                        recorded_at_unix_ms = ?6,
                        event_start = ?7,
                        updated_at_unix_ms = CAST(strftime('%s','now') AS INTEGER) * 1000
                  WHERE edge_id = ?1",
                params![
                    edge_id,
                    canonical_json,
                    digest,
                    space_id,
                    generation,
                    recorded_at,
                    event_start
                ],
            )?;
            transaction.execute("DELETE FROM tombstones WHERE edge_id = ?1", [&edge_id])?;
            transaction.execute("DELETE FROM object_labels WHERE edge_id = ?1", [&edge_id])?;
            let labels = project_memory(
                transaction,
                &edge_id,
                &object.object_type,
                &canonical,
                &space_id,
            )?;
            ObjectState::Updated(labels)
        }
    };
    Ok(state)
}

/// Refresh the FTS projection and label rows for a Memory; returns labels written.
fn project_memory(
    transaction: &Transaction<'_>,
    edge_id: &str,
    object_type: &str,
    canonical: &Value,
    space_id: &str,
) -> Result<u64, StoreError> {
    if object_type != "Memory" {
        return Ok(0);
    }
    let properties = canonical.get("properties").unwrap_or(canonical);
    let title = properties
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let content = properties
        .get("content")
        .or_else(|| properties.get("text"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let labels: Vec<String> = properties
        .get("labels")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(ToOwned::to_owned)
        .collect();
    for label in &labels {
        transaction.execute(
            "INSERT OR IGNORE INTO object_labels(edge_id, label) VALUES(?1, ?2)",
            params![edge_id, label],
        )?;
    }
    let recorded_at = properties
        .get("recorded_at_unix_ms")
        .and_then(Value::as_i64)
        .or_else(|| {
            properties
                .get("recorded_at")
                .or_else(|| properties.get("created_at"))
                .and_then(Value::as_str)
                .and_then(parse_timestamp_millis)
        })
        .unwrap_or_default();
    let event_start = properties.get("event_start").and_then(Value::as_str);
    search::upsert_memory_projection(
        transaction,
        edge_id,
        space_id,
        title,
        content,
        &labels,
        recorded_at,
        event_start,
    )?;
    Ok(labels.len() as u64)
}

fn resolve_endpoint(
    transaction: &Transaction<'_>,
    remote_identity: &str,
    object_type: &str,
    remote_id: &str,
) -> Result<Option<String>, StoreError> {
    if let Some(edge_id) = transaction
        .query_row(
            "SELECT edge_id FROM remote_aliases
             WHERE remote_identity = ?1 AND object_type = ?2 AND remote_id = ?3",
            params![remote_identity, object_type, remote_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?
    {
        return Ok(Some(edge_id));
    }
    // The alias may be missing while the row exists (imported before aliases
    // were recorded); the edge id is deterministic, so fall back to it.
    let candidate = deterministic_edge_id(remote_identity, object_type, remote_id);
    let exists: Option<i64> = transaction
        .query_row(
            "SELECT 1 FROM canonical_objects WHERE edge_id = ?1",
            [&candidate],
            |row| row.get(0),
        )
        .optional()?;
    Ok(exists.map(|_| candidate))
}

fn upsert_relationship(
    transaction: &Transaction<'_>,
    remote_identity: &str,
    relationship: &DeltaRelationship,
    generation: i64,
) -> Result<Option<u64>, StoreError> {
    let Some(from_edge_id) = resolve_endpoint(
        transaction,
        remote_identity,
        &relationship.from.0,
        &relationship.from.1,
    )?
    else {
        return Ok(None);
    };
    let Some(to_edge_id) = resolve_endpoint(
        transaction,
        remote_identity,
        &relationship.to.0,
        &relationship.to.1,
    )?
    else {
        return Ok(None);
    };
    let relationship_id = deterministic_edge_id(
        remote_identity,
        &relationship.relation_type,
        &relationship.remote_id,
    );
    let canonical_json = serde_json::to_string(&canonicalize_json(relationship.value.clone()))?;
    let digest = sha256_hex(canonical_json.as_bytes());
    let existing: Option<String> = transaction
        .query_row(
            "SELECT canonical_digest FROM relationships WHERE relationship_id = ?1",
            [&relationship_id],
            |row| row.get(0),
        )
        .optional()?;
    match existing {
        Some(existing_digest) if existing_digest == digest => Ok(Some(0)),
        Some(_) => {
            transaction.execute(
                "UPDATE relationships
                    SET from_edge_id = ?2, to_edge_id = ?3, canonical_json = ?4,
                        canonical_digest = ?5, generation = ?6
                  WHERE relationship_id = ?1",
                params![
                    relationship_id,
                    from_edge_id,
                    to_edge_id,
                    canonical_json,
                    digest,
                    generation
                ],
            )?;
            if relationship.relation_type == "HAS_LABEL" {
                project_label(transaction, &from_edge_id, &to_edge_id)?;
            }
            Ok(Some(1))
        }
        None => {
            transaction.execute(
                "INSERT INTO relationships(
                    relationship_id, remote_identity, remote_id, from_edge_id, to_edge_id,
                    relation_type, canonical_json, canonical_digest, generation
                 ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    relationship_id,
                    remote_identity,
                    relationship.remote_id,
                    from_edge_id,
                    to_edge_id,
                    relationship.relation_type,
                    canonical_json,
                    digest,
                    generation
                ],
            )?;
            if relationship.relation_type == "HAS_LABEL" {
                project_label(transaction, &from_edge_id, &to_edge_id)?;
            }
            Ok(Some(1))
        }
    }
}

fn project_label(
    transaction: &Transaction<'_>,
    from_edge_id: &str,
    to_edge_id: &str,
) -> Result<(), StoreError> {
    let label_json: String = transaction.query_row(
        "SELECT canonical_json FROM canonical_objects WHERE edge_id = ?1",
        [to_edge_id],
        |row| row.get(0),
    )?;
    let label: Value = serde_json::from_str(&label_json)?;
    let properties = label.get("properties").unwrap_or(&label);
    let Some(name) = properties
        .get("canonical_name")
        .or_else(|| properties.get("name"))
        .or_else(|| properties.get("id"))
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
    else {
        return Ok(());
    };
    transaction.execute(
        "INSERT OR IGNORE INTO object_labels(edge_id, label) VALUES(?1, ?2)",
        params![from_edge_id, name],
    )?;
    Ok(())
}

/// Hide a record the owner deleted: tombstone it, drop its edges and its search
/// projection. Returns whether a live row was actually hidden.
fn tombstone(
    transaction: &Transaction<'_>,
    remote_identity: &str,
    deletion: &DeltaDeletion,
    cause: &str,
    generation: i64,
) -> Result<bool, StoreError> {
    let Some(edge_id) = resolve_endpoint(
        transaction,
        remote_identity,
        &deletion.object_type,
        &deletion.remote_id,
    )?
    else {
        return Ok(false);
    };
    let digest: Option<String> = transaction
        .query_row(
            "SELECT canonical_digest FROM canonical_objects WHERE edge_id = ?1",
            [&edge_id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(digest) = digest else {
        return Ok(false);
    };
    let already: Option<i64> = transaction
        .query_row(
            "SELECT 1 FROM tombstones WHERE edge_id = ?1",
            [&edge_id],
            |row| row.get(0),
        )
        .optional()?;
    if already.is_some() {
        return Ok(false);
    }
    let now_ms: i64 = transaction.query_row(
        "SELECT CAST(strftime('%s','now') AS INTEGER) * 1000",
        [],
        |row| row.get(0),
    )?;
    transaction.execute(
        "INSERT INTO tombstones(
            edge_id, causal_operation_id, deletion_generation, base_digest,
            first_absence_snapshot, second_absence_snapshot, base_advanced,
            retention_until_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?2, ?2, 1, ?5)",
        params![
            edge_id,
            if cause.is_empty() {
                "ostore-delta"
            } else {
                cause
            },
            generation,
            digest,
            now_ms + TOMBSTONE_RETENTION_MS
        ],
    )?;
    transaction.execute(
        "DELETE FROM relationships WHERE remote_identity = ?1 AND (from_edge_id = ?2 OR to_edge_id = ?2)",
        params![remote_identity, edge_id],
    )?;
    transaction.execute("DELETE FROM object_search WHERE edge_id = ?1", [&edge_id])?;
    transaction.execute("DELETE FROM object_labels WHERE edge_id = ?1", [&edge_id])?;
    Ok(true)
}

/// Convenience for tests: assemble a batch the way a delta pack does.
#[cfg(test)]
pub fn batch_from_entries(
    cursor: &str,
    cause: &str,
    objects: Vec<DeltaObject>,
    relationships: Vec<DeltaRelationship>,
    deletions: Vec<DeltaDeletion>,
) -> DeltaBatch {
    DeltaBatch {
        cursor: cursor.to_string(),
        cause: cause.to_string(),
        objects,
        relationships,
        deletions,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{ImportLimits, ImportMode, MutationFault, PublicationFault};
    use serde_json::json;
    use tempfile::TempDir;

    const IDENTITY: &str = "fixture-owner";

    async fn store() -> (TempDir, Store) {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        (temp, store)
    }

    /// Seed one object through the archive importer so the delta path updates a
    /// row exactly like production data.
    async fn seed(store: &Store, memory: Value) {
        let mut buffer = std::io::Cursor::new(Vec::new());
        {
            use std::io::Write;
            use zip::write::SimpleFileOptions;
            let mut zip = zip::ZipWriter::new(&mut buffer);
            let options =
                SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
            let manifest = json!({
                "format": "nowledge-mem-export",
                "format_version": 3,
                "snapshot_id": "fixture-snapshot",
                "complete": false
            });
            zip.start_file("manifest.json", options).unwrap();
            zip.write_all(serde_json::to_string(&manifest).unwrap().as_bytes())
                .unwrap();
            zip.start_file("nodes/Memory.jsonl", options).unwrap();
            zip.write_all(format!("{memory}\n").as_bytes()).unwrap();
            zip.finish().unwrap();
        }
        store
            .import_archive(
                buffer.into_inner(),
                IDENTITY,
                ImportMode::Bootstrap,
                ImportLimits::default(),
                PublicationFault::None,
            )
            .await
            .unwrap();
    }

    fn memory(id: &str, content: &str, labels: &[&str]) -> Value {
        json!({
            "id": id,
            "space_id": "default",
            "title": format!("title {id}"),
            "content": content,
            "labels": labels,
            "recorded_at": "2026-12-05T10:00:00Z"
        })
    }

    fn object(value: Value) -> DeltaObject {
        DeltaObject {
            object_type: "Memory".to_string(),
            remote_id: value["id"].as_str().unwrap().to_string(),
            value,
        }
    }

    async fn row(store: &Store, id: &str) -> Option<(String, String)> {
        let edge_id = deterministic_edge_id(IDENTITY, "Memory", id);
        let canonical = store
            .run_blocking(move |inner| {
                let connection = inner.connection()?;
                Ok(connection
                    .query_row(
                        "SELECT canonical_json, generation FROM canonical_objects WHERE edge_id = ?1",
                        [edge_id],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                    )
                    .optional()?)
            })
            .await
            .unwrap();
        canonical.map(|(json, generation)| (json, generation.to_string()))
    }

    async fn searchable(store: &Store, term: &str) -> i64 {
        let term = term.to_string();
        store
            .run_blocking(move |inner| {
                let connection = inner.connection()?;
                Ok(connection
                    .query_row(
                        "SELECT COUNT(*) FROM object_search WHERE object_search MATCH ?1",
                        [term],
                        |row| row.get::<_, i64>(0),
                    )
                    .unwrap_or(0))
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn delta_updates_an_existing_record() {
        let (_temp, store) = store().await;
        seed(&store, memory("m1", "original text", &["alpha"])).await;
        let before = row(&store, "m1").await.unwrap();

        let outcome = store
            .apply_delta(
                IDENTITY,
                batch_from_entries(
                    "20261205-120000",
                    "ostore:20261205-120000",
                    vec![object(memory("m1", "replaced text", &["beta"]))],
                    vec![],
                    vec![],
                ),
            )
            .await
            .unwrap();

        assert_eq!(outcome.updated, 1, "archive import would have ignored this");
        assert_eq!(outcome.inserted, 0);
        let after = row(&store, "m1").await.unwrap();
        assert_ne!(before.0, after.0, "canonical body must change");
        assert!(after.0.contains("replaced text"));
        assert!(after.1.parse::<i64>().unwrap() > before.1.parse::<i64>().unwrap());
        assert_eq!(searchable(&store, "replaced").await, 1);
        assert_eq!(searchable(&store, "original").await, 0);
        let labels: Vec<String> = store
            .run_blocking({
                let edge_id = deterministic_edge_id(IDENTITY, "Memory", "m1");
                move |inner| {
                    let connection = inner.connection()?;
                    let mut statement = connection.prepare(
                        "SELECT label FROM object_labels WHERE edge_id = ?1 ORDER BY label",
                    )?;
                    let rows = statement
                        .query_map([edge_id], |row| row.get::<_, String>(0))?
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok(rows)
                }
            })
            .await
            .unwrap();
        assert_eq!(labels, vec!["beta".to_string()], "labels are replaced");
    }

    #[tokio::test]
    async fn cursor_and_apply_stamp_advance_together() {
        let (_temp, store) = store().await;
        seed(&store, memory("m1", "body", &["alpha"])).await;
        let before = now_unix_ms();
        store
            .apply_delta(
                IDENTITY,
                batch_from_entries(
                    "20261206-000137",
                    "ostore:20261206-000137",
                    vec![object(memory("m1", "new body", &["alpha"]))],
                    vec![],
                    vec![],
                ),
            )
            .await
            .unwrap();
        let cursor = store.ostore_cursor().await.unwrap();
        assert_eq!(cursor.cursor.as_deref(), Some("20261206-000137"));
        let applied = cursor.applied_at_unix_ms.expect("apply stamp");
        assert!(
            applied >= before,
            "apply stamp must be a real instant, not the owner's local clock: {applied} < {before}"
        );
    }

    #[tokio::test]
    async fn health_records_attempts_and_clears_on_success() {
        let (_temp, store) = store().await;
        let before = now_unix_ms();
        store
            .set_ostore_health(Some("ostore returned 401"))
            .await
            .unwrap();
        let cursor = store.ostore_cursor().await.unwrap();
        assert!(cursor.last_attempt_unix_ms.expect("attempt stamp") >= before);
        assert_eq!(cursor.last_error.as_deref(), Some("ostore returned 401"));

        store.set_ostore_health(None).await.unwrap();
        let cursor = store.ostore_cursor().await.unwrap();
        assert_eq!(cursor.last_error, None, "a success clears the error");
    }

    #[tokio::test]
    async fn identical_record_is_a_noop_and_cursor_advances() {
        let (_temp, store) = store().await;
        let value = memory("m1", "same text", &["alpha"]);
        seed(&store, value.clone()).await;

        let outcome = store
            .apply_delta(
                IDENTITY,
                batch_from_entries(
                    "20261205-120000",
                    "ostore:20261205-120000",
                    vec![object(value)],
                    vec![],
                    vec![],
                ),
            )
            .await
            .unwrap();

        assert_eq!(outcome.unchanged, 1);
        assert!(!outcome.changed());
        assert_eq!(
            store.ostore_cursor().await.unwrap().cursor.as_deref(),
            Some("20261205-120000")
        );
    }

    #[tokio::test]
    async fn pending_local_write_is_not_overwritten_and_preserves_conflict() {
        use crate::store::{DomainMutationRequest, MutationEffect, ObjectWrite, OperationState};
        let (_temp, store) = store().await;
        seed(&store, memory("m1", "remote base", &["alpha"])).await;
        let edge_id = deterministic_edge_id(IDENTITY, "Memory", "m1");
        let now = now_unix_ms();
        store
            .apply_domain_mutation(
                DomainMutationRequest {
                    receipt_id: "receipt-local-pending".to_string(),
                    operation_id: "operation-local-pending".to_string(),
                    operation: "memory_update".to_string(),
                    operation_key: "receipt-local-pending".to_string(),
                    principal_id: "local".to_string(),
                    space_id: "default".to_string(),
                    subject_edge_id: edge_id.clone(),
                    input: json!({"memory_id":"m1","content":"local pending"}),
                    result: json!({"memory_id":"m1","status":"completed"}),
                    state: OperationState::Completed,
                    effects: vec![MutationEffect::PutObject(ObjectWrite {
                        edge_id: edge_id.clone(),
                        object_type: "Memory".to_string(),
                        canonical: json!({
                            "id":"m1","type":"Memory","space_id":"default",
                            "title":"title m1","content":"local pending",
                            "labels":["alpha"],"recorded_at":"2026-12-05T10:00:00Z"
                        }),
                        labels: vec!["alpha".to_string()],
                        recorded_at_unix_ms: Some(now),
                        event_start: None,
                    })],
                    now_unix_ms: now,
                },
                MutationFault::None,
            )
            .await
            .unwrap();

        let outcome = store
            .apply_delta(
                IDENTITY,
                batch_from_entries(
                    "20261205-130000",
                    "ostore:20261205-130000",
                    vec![
                        object(memory("m1", "remote update", &["alpha"])),
                        object(memory("m2", "unrelated remote", &[])),
                    ],
                    vec![],
                    vec![],
                ),
            )
            .await
            .unwrap();

        assert_eq!(outcome.deferred, 1);
        assert_eq!(outcome.updated, 0);
        assert_eq!(outcome.inserted, 1);
        let local = row(&store, "m1").await.unwrap();
        assert!(local.0.contains("local pending"));
        assert!(!local.0.contains("remote update"));
        let conflict = store
            .active_conflict(&edge_id)
            .await
            .unwrap()
            .expect("pending write conflict");
        assert_eq!(conflict.state, "open");
        let remote = row(&store, "m2").await.unwrap();
        assert!(remote.0.contains("unrelated remote"));
    }

    #[tokio::test]
    async fn deletion_tombstones_and_hides_the_row() {
        let (_temp, store) = store().await;
        seed(&store, memory("m1", "doomed content", &["alpha"])).await;
        assert_eq!(searchable(&store, "doomed").await, 1);

        let outcome = store
            .apply_delta(
                IDENTITY,
                batch_from_entries(
                    "20261205-130000",
                    "ostore:20261205-130000",
                    vec![],
                    vec![],
                    vec![DeltaDeletion {
                        object_type: "Memory".to_string(),
                        remote_id: "m1".to_string(),
                    }],
                ),
            )
            .await
            .unwrap();

        assert_eq!(outcome.deleted, 1);
        let tombstoned: i64 = store
            .run_blocking({
                let edge_id = deterministic_edge_id(IDENTITY, "Memory", "m1");
                move |inner| {
                    let connection = inner.connection()?;
                    Ok(connection
                        .query_row(
                            "SELECT COUNT(*) FROM tombstones WHERE edge_id = ?1",
                            [edge_id],
                            |row| row.get(0),
                        )
                        .unwrap_or(0))
                }
            })
            .await
            .unwrap();
        assert_eq!(tombstoned, 1);
        assert_eq!(searchable(&store, "doomed").await, 0, "projection dropped");

        // A reappearing record resurrects: the tombstone must go away.
        let outcome = store
            .apply_delta(
                IDENTITY,
                batch_from_entries(
                    "20261205-140000",
                    "ostore:20261205-140000",
                    vec![object(memory("m1", "back from the dead", &["alpha"]))],
                    vec![],
                    vec![],
                ),
            )
            .await
            .unwrap();
        assert_eq!(outcome.updated, 1);
        let tombstoned: i64 = store
            .run_blocking({
                let edge_id = deterministic_edge_id(IDENTITY, "Memory", "m1");
                move |inner| {
                    let connection = inner.connection()?;
                    Ok(connection
                        .query_row(
                            "SELECT COUNT(*) FROM tombstones WHERE edge_id = ?1",
                            [edge_id],
                            |row| row.get(0),
                        )
                        .unwrap_or(0))
                }
            })
            .await
            .unwrap();
        assert_eq!(tombstoned, 0);
        assert_eq!(searchable(&store, "resurrect").await, 0);
        assert!(row(&store, "m1")
            .await
            .unwrap()
            .0
            .contains("back from the dead"));
    }

    #[tokio::test]
    async fn relationship_update_rewrites_the_edge() {
        let (_temp, store) = store().await;
        seed(&store, memory("m1", "body", &["alpha"])).await;
        let _ = store
            .apply_delta(
                IDENTITY,
                batch_from_entries(
                    "20261205-150000",
                    "ostore:20261205-150000",
                    vec![DeltaObject {
                        object_type: "Label".to_string(),
                        remote_id: "label_x".to_string(),
                        value: json!({"id": "label_x", "name": "x", "canonical_name": "x"}),
                    }],
                    vec![],
                    vec![],
                ),
            )
            .await
            .unwrap();
        let edge = DeltaRelationship {
            relation_type: "HAS_LABEL".to_string(),
            remote_id: "m1|label_x".to_string(),
            from: ("Memory".to_string(), "m1".to_string()),
            to: ("Label".to_string(), "label_x".to_string()),
            value: json!({"properties": {"assigned_by": "system"}}),
        };
        let outcome = store
            .apply_delta(
                IDENTITY,
                batch_from_entries(
                    "20261205-160000",
                    "ostore:20261205-160000",
                    vec![],
                    vec![edge.clone()],
                    vec![],
                ),
            )
            .await
            .unwrap();
        assert_eq!(outcome.relationships, 1);

        let mut changed = edge;
        changed.value = json!({"properties": {"assigned_by": "user"}});
        let outcome = store
            .apply_delta(
                IDENTITY,
                batch_from_entries(
                    "20261205-170000",
                    "ostore:20261205-170000",
                    vec![],
                    vec![changed],
                    vec![],
                ),
            )
            .await
            .unwrap();
        assert_eq!(outcome.relationships, 1);
        let body: String = store
            .run_blocking(move |inner| {
                let connection = inner.connection()?;
                Ok(connection.query_row(
                    "SELECT canonical_json FROM relationships WHERE relation_type = 'HAS_LABEL'",
                    [],
                    |row| row.get::<_, String>(0),
                )?)
            })
            .await
            .unwrap();
        assert!(body.contains("user"));
    }

    #[tokio::test]
    async fn missing_endpoint_is_counted_not_fatal() {
        let (_temp, store) = store().await;
        let outcome = store
            .apply_delta(
                IDENTITY,
                batch_from_entries(
                    "20261205-180000",
                    "ostore:20261205-180000",
                    vec![],
                    vec![DeltaRelationship {
                        relation_type: "MENTIONS".to_string(),
                        remote_id: "ghost|never".to_string(),
                        from: ("Memory".to_string(), "ghost".to_string()),
                        to: ("Entity".to_string(), "never".to_string()),
                        value: json!({"properties": {}}),
                    }],
                    vec![],
                ),
            )
            .await
            .unwrap();
        assert_eq!(outcome.unresolved, 1);
        assert_eq!(outcome.relationships, 0);
    }
}
