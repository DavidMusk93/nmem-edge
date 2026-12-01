use crate::store::require_current_process;

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::sync::merge::{sha256_hex, Candidate};
use crate::sync::state::{
    AttemptState, OutboxWork, SyncAttempt, SyncPolicy, SyncPolicyMode, VerifiedSnapshot,
};

use super::plan::{
    append_run_transition, persist_snapshot, persist_snapshot_object, upsert_sync_base,
};
use crate::store::{schema, StoreError, StoreInner};

pub(super) fn next_outbox_work_sync(
    connection: &Connection,
) -> Result<Option<OutboxWork>, StoreError> {
    Ok(next_outbox_batch_sync(connection, 1)?.into_iter().next())
}

pub(super) fn next_outbox_batch_sync(
    connection: &Connection,
    limit: usize,
) -> Result<Vec<OutboxWork>, StoreError> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    type OutboxRow = (
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        String,
        Option<String>,
    );
    let mut statement = connection.prepare(
        "SELECT outbox.outbox_id, outbox.operation_key, outbox.edge_id,
                event.operation, outbox.payload_json, object.space_id,
                object.object_type, object.canonical_json, tombstone.base_digest
             FROM outbox
             JOIN operation_events AS event ON event.event_id = outbox.event_id
             LEFT JOIN operations AS operation
               ON operation.receipt_id = event.receipt_id
             JOIN canonical_objects AS object ON object.edge_id = outbox.edge_id
             LEFT JOIN tombstones AS tombstone ON tombstone.edge_id = outbox.edge_id
             WHERE outbox.state = 'pending'
               AND (
                   operation.operation_id IS NULL
                   OR operation.operation NOT IN (
                       'create_skill',
                       'trigger_memory_catchup'
                   )
                   OR operation.state NOT IN ('pending', 'running')
               )
               AND NOT EXISTS(
                   SELECT 1 FROM sync_attempts
                   WHERE sync_attempts.outbox_id = outbox.outbox_id
               )
               AND NOT EXISTS(
                   SELECT 1 FROM conflicts
                   WHERE conflicts.edge_id = outbox.edge_id
                     AND conflicts.state = 'open'
               )
             ORDER BY outbox.created_at_unix_ms, outbox.outbox_id LIMIT ?1",
    )?;
    let rows = statement.query_map(
        [i64::try_from(limit)
            .map_err(|_| StoreError::Corrupt("outbox batch limit exceeds i64".to_string()))?],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
                row.get(7)?,
                row.get(8)?,
            ))
        },
    )?;
    let rows = rows.collect::<Result<Vec<OutboxRow>, _>>()?;
    rows.into_iter()
        .map(
            |(
                outbox_id,
                operation_key,
                edge_id,
                operation,
                payload,
                space_id,
                object_type,
                canonical,
                tombstone,
            )| {
                let canonical: Value = serde_json::from_str(&canonical)?;
                let expected = match tombstone {
                    Some(prior_digest) => Candidate::deleted(&prior_digest),
                    None => Candidate::Present {
                        canonical_digest: sha256_hex(serde_json::to_string(&canonical)?.as_bytes()),
                        canonical: canonical.clone(),
                    },
                };
                let payload = normalize_remote_payload(
                    &operation,
                    serde_json::from_str(&payload)?,
                    &edge_id,
                    &space_id,
                    &canonical,
                );
                Ok(OutboxWork {
                    outbox_id,
                    operation_key,
                    edge_id,
                    operation,
                    payload,
                    space_id,
                    object_type,
                    expected,
                })
            },
        )
        .collect()
}

fn normalize_remote_payload(
    operation: &str,
    payload: Value,
    edge_id: &str,
    space_id: &str,
    canonical: &Value,
) -> Value {
    if operation != "memory_add" {
        return payload;
    }
    let mut payload = payload.as_object().cloned().unwrap_or_default();
    payload.insert("id".to_string(), json!(edge_id));
    payload.insert("space_id".to_string(), json!(space_id));
    if !payload.contains_key("source") {
        if let Some(source) = canonical
            .get("properties")
            .unwrap_or(canonical)
            .get("source")
        {
            payload.insert("source".to_string(), source.clone());
        }
    }
    Value::Object(payload)
}

pub(super) fn begin_sync_attempt_sync(
    inner: &StoreInner,
    run_id: &str,
    work: &OutboxWork,
    policy: &SyncPolicy,
    now_unix_ms: i64,
) -> Result<SyncAttempt, StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    if let Some(existing) = read_attempt_by_outbox(&transaction, &work.outbox_id)? {
        transaction.commit()?;
        return Ok(existing);
    }
    let attempt_id = format!("attempt_{}", Uuid::new_v4().simple());
    let policy_mode = match policy.mode {
        SyncPolicyMode::Exact { .. } => "exact",
        SyncPolicyMode::ConflictPreservingNonRetry { .. } => "non_retry",
    };
    transaction.execute(
        "INSERT INTO sync_attempts(
            attempt_id, run_id, outbox_id, edge_id, operation, operation_key,
            payload_json, space_id, object_type, policy_mode, expected_json,
            state, fencing_generation, created_at_unix_ms, updated_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?14)",
        params![
            attempt_id,
            run_id,
            work.outbox_id,
            work.edge_id,
            work.operation,
            work.operation_key,
            serde_json::to_string(&work.payload)?,
            work.space_id,
            work.object_type,
            policy_mode,
            serde_json::to_string(&work.expected)?,
            AttemptState::IntentPersisted.as_str(),
            inner.process_generation,
            now_unix_ms,
        ],
    )?;
    append_transition(
        &transaction,
        &attempt_id,
        AttemptState::IntentPersisted,
        None,
        now_unix_ms,
    )?;
    transaction.execute(
        "UPDATE sync_runs SET state = 'effect_intent', updated_at_unix_ms = ?2
         WHERE run_id = ?1",
        params![run_id, now_unix_ms],
    )?;
    append_run_transition(
        &transaction,
        run_id,
        "effect_intent",
        Some(&attempt_id),
        now_unix_ms,
    )?;
    transaction.commit()?;
    Ok(SyncAttempt {
        attempt_id,
        run_id: run_id.to_string(),
        outbox_id: work.outbox_id.clone(),
        edge_id: work.edge_id.clone(),
        operation: work.operation.clone(),
        operation_key: work.operation_key.clone(),
        payload: work.payload.clone(),
        space_id: work.space_id.clone(),
        object_type: work.object_type.clone(),
        expected: work.expected.clone(),
        state: AttemptState::IntentPersisted,
        effect_token: None,
        checkpoint: None,
        first_observation_snapshot: None,
        second_observation_snapshot: None,
    })
}

pub(super) fn recoverable_sync_attempt_sync(
    inner: &StoreInner,
    now_unix_ms: i64,
) -> Result<Option<SyncAttempt>, StoreError> {
    Ok(recoverable_sync_attempts_sync(inner, now_unix_ms, 1)?
        .into_iter()
        .next())
}

pub(super) fn recoverable_sync_attempts_sync(
    inner: &StoreInner,
    now_unix_ms: i64,
    limit: usize,
) -> Result<Vec<SyncAttempt>, StoreError> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    let attempts = {
        let mut statement = transaction.prepare(
            "SELECT attempt_id, run_id, outbox_id, edge_id, operation, operation_key,
            payload_json, space_id, object_type, expected_json, state, effect_token,
            checkpoint, first_observation_snapshot, second_observation_snapshot
         FROM sync_attempts
         WHERE state NOT IN ('verified', 'cancelled', 'conflict')
           AND created_at_unix_ms >= ?2
         ORDER BY created_at_unix_ms, attempt_id LIMIT ?1",
        )?;
        let oldest_recoverable = now_unix_ms.saturating_sub(STALLED_ATTEMPT_MAX_AGE_MS);
        let attempts = statement
            .query_map(
                [
                    i64::try_from(limit).map_err(|_| {
                        StoreError::Corrupt("recoverable attempt limit exceeds i64".to_string())
                    })?,
                    oldest_recoverable,
                ],
                attempt_from_row,
            )?
            .collect::<Result<Vec<_>, _>>()?;
        attempts
    };
    for attempt in &attempts {
        transaction.execute(
            "UPDATE sync_attempts SET fencing_generation = ?2
             WHERE attempt_id = ?1",
            params![attempt.attempt_id, inner.process_generation],
        )?;
        transaction.execute(
            "UPDATE sync_runs SET fencing_generation = ?2
             WHERE run_id = ?1",
            params![attempt.run_id, inner.process_generation],
        )?;
        append_run_transition(
            &transaction,
            &attempt.run_id,
            "recovering",
            Some(&attempt.attempt_id),
            now_unix_ms,
        )?;
    }
    transaction.commit()?;
    Ok(attempts)
}

/// How long a non-terminal sync attempt may keep being re-driven before it is
/// settled as terminal. Without this bound an attempt that can never reach a
/// terminal state (`awaiting_snapshot` against an owner that never publishes the
/// object, an unreachable effect, a checkpoint that always fails) is recovered by
/// every epoch forever, which is what produced the 2026-10-10 hot loop.
pub(crate) const STALLED_ATTEMPT_MAX_AGE_MS: i64 = 24 * 60 * 60 * 1_000;

/// Settles attempts that have been un-recoverable for longer than the bound.
///
/// The outbox row is the durable record of the local change, so it is released
/// back to `pending` rather than deleted: a later, healthy epoch may retry it,
/// while the attempt itself stops being replayed on every epoch.
///
/// Returns the number of attempts settled.
pub(super) fn expire_stalled_sync_attempts_sync(
    inner: &StoreInner,
    now_unix_ms: i64,
) -> Result<usize, StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    let cutoff = now_unix_ms.saturating_sub(STALLED_ATTEMPT_MAX_AGE_MS);
    transaction.execute(
        "UPDATE outbox SET state = 'pending', claimed_process_generation = NULL,
                updated_at_unix_ms = ?2
         WHERE state = 'claimed' AND outbox_id IN (
             SELECT outbox_id FROM sync_attempts
             WHERE outbox_id IS NOT NULL
               AND state NOT IN ('verified', 'cancelled', 'conflict')
               AND created_at_unix_ms < ?1)",
        params![cutoff, now_unix_ms],
    )?;
    let expired = transaction.execute(
        "UPDATE sync_attempts SET state = 'cancelled', updated_at_unix_ms = ?2
         WHERE state NOT IN ('verified', 'cancelled', 'conflict')
           AND created_at_unix_ms < ?1",
        params![cutoff, now_unix_ms],
    )?;
    transaction.commit()?;
    Ok(expired)
}

pub(super) fn read_attempt_by_outbox(
    connection: &Connection,
    outbox_id: &str,
) -> Result<Option<SyncAttempt>, StoreError> {
    let mut statement = connection.prepare(
        "SELECT attempt_id, run_id, outbox_id, edge_id, operation, operation_key,
            payload_json, space_id, object_type, expected_json, state, effect_token,
            checkpoint, first_observation_snapshot, second_observation_snapshot
         FROM sync_attempts WHERE outbox_id = ?1",
    )?;
    statement
        .query_row([outbox_id], attempt_from_row)
        .optional()?
        .map(Ok)
        .transpose()
}

pub(super) fn attempt_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SyncAttempt> {
    let state = row.get::<_, String>(10)?;
    let payload = row.get::<_, String>(6)?;
    let expected = row.get::<_, String>(9)?;
    Ok(SyncAttempt {
        attempt_id: row.get(0)?,
        run_id: row.get(1)?,
        outbox_id: row.get(2)?,
        edge_id: row.get(3)?,
        operation: row.get(4)?,
        operation_key: row.get(5)?,
        payload: serde_json::from_str(&payload).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                payload.len(),
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?,
        space_id: row.get(7)?,
        object_type: row.get(8)?,
        expected: serde_json::from_str(&expected).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                expected.len(),
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?,
        state: parse_attempt_state_sql(&state)?,
        effect_token: row.get(11)?,
        checkpoint: row.get(12)?,
        first_observation_snapshot: row.get(13)?,
        second_observation_snapshot: row.get(14)?,
    })
}

pub(super) fn parse_attempt_state(value: &str) -> Result<AttemptState, StoreError> {
    AttemptState::parse(value).map_err(|error| StoreError::Corrupt(error.to_string()))
}

pub(super) fn parse_attempt_state_sql(value: &str) -> rusqlite::Result<AttemptState> {
    parse_attempt_state(value).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            value.len(),
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })
}

pub(super) fn require_attempt_fence(
    transaction: &Transaction<'_>,
    attempt_id: &str,
    expected: u64,
) -> Result<(), StoreError> {
    let received: u64 = transaction
        .query_row(
            "SELECT fencing_generation FROM sync_attempts WHERE attempt_id = ?1",
            [attempt_id],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| StoreError::Corrupt(format!("sync attempt {attempt_id} is missing")))?;
    if received != expected {
        return Err(StoreError::StaleFence { expected, received });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn transition_attempt_sync(
    inner: &StoreInner,
    attempt_id: &str,
    allowed: &[AttemptState],
    next: AttemptState,
    effect_token: Option<&str>,
    checkpoint: Option<&str>,
    detail: Option<&str>,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    let (current, run_id, attempt_fence): (String, String, u64) = transaction
        .query_row(
            "SELECT state, run_id, fencing_generation
             FROM sync_attempts WHERE attempt_id = ?1",
            [attempt_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?
        .ok_or_else(|| StoreError::Corrupt(format!("sync attempt {attempt_id} is missing")))?;
    if attempt_fence != inner.process_generation {
        return Err(StoreError::StaleFence {
            expected: inner.process_generation,
            received: attempt_fence,
        });
    }
    let current = parse_attempt_state(&current)?;
    if !allowed.contains(&current) && current != next {
        return Err(StoreError::Corrupt(format!(
            "invalid sync transition for {attempt_id}: {} -> {}",
            current.as_str(),
            next.as_str()
        )));
    }
    let changed = transaction.execute(
        "UPDATE sync_attempts SET state = ?2,
            effect_token = COALESCE(?3, effect_token),
            checkpoint = COALESCE(?4, checkpoint), updated_at_unix_ms = ?5
         WHERE attempt_id = ?1 AND fencing_generation = ?6",
        params![
            attempt_id,
            next.as_str(),
            effect_token,
            checkpoint,
            now_unix_ms,
            inner.process_generation,
        ],
    )?;
    if changed != 1 {
        return Err(StoreError::StaleFence {
            expected: inner.process_generation,
            received: attempt_fence,
        });
    }
    append_transition(&transaction, attempt_id, next, detail, now_unix_ms)?;
    transaction.execute(
        "UPDATE sync_runs SET state = ?2, updated_at_unix_ms = ?3
         WHERE run_id = ?1 AND fencing_generation = ?4",
        params![run_id, next.as_str(), now_unix_ms, inner.process_generation],
    )?;
    append_run_transition(&transaction, &run_id, next.as_str(), detail, now_unix_ms)?;
    transaction.commit()?;
    Ok(())
}

pub(super) fn append_transition(
    transaction: &Transaction<'_>,
    attempt_id: &str,
    state: AttemptState,
    detail: Option<&str>,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    let detail_digest = detail.map(|value| sha256_hex(value.as_bytes()));
    transaction.execute(
        "INSERT INTO sync_transitions(
            attempt_id, state, detail_digest, occurred_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4)",
        params![attempt_id, state.as_str(), detail_digest, now_unix_ms],
    )?;
    Ok(())
}

pub(super) fn record_sync_observation_sync(
    inner: &StoreInner,
    attempt_id: &str,
    snapshot: &VerifiedSnapshot,
    now_unix_ms: i64,
) -> Result<bool, StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    persist_snapshot(&transaction, snapshot)?;
    require_attempt_fence(&transaction, attempt_id, inner.process_generation)?;
    let outbox_id: String = transaction
        .query_row(
            "SELECT outbox_id FROM sync_attempts WHERE attempt_id = ?1",
            [attempt_id],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| StoreError::Corrupt(format!("sync attempt {attempt_id} is missing")))?;
    let attempt = read_attempt_by_outbox(&transaction, &outbox_id)?
        .ok_or_else(|| StoreError::Corrupt(format!("sync attempt {attempt_id} is missing")))?;
    persist_snapshot_object(&transaction, snapshot, &attempt.edge_id)?;
    if !snapshot_matches(&attempt, snapshot) {
        transaction.commit()?;
        return Ok(false);
    }
    if attempt.first_observation_snapshot.is_none() {
        transaction.execute(
            "UPDATE sync_attempts SET state = 'observed_once',
                first_observation_snapshot = ?2, updated_at_unix_ms = ?3
             WHERE attempt_id = ?1",
            params![attempt_id, snapshot.snapshot_id, now_unix_ms],
        )?;
        append_transition(
            &transaction,
            attempt_id,
            AttemptState::ObservedOnce,
            Some(&snapshot.digest),
            now_unix_ms,
        )?;
        transaction.execute(
            "UPDATE sync_runs SET state = 'observed_once', updated_at_unix_ms = ?2
             WHERE run_id = ?1 AND fencing_generation = ?3",
            params![attempt.run_id, now_unix_ms, inner.process_generation],
        )?;
        append_run_transition(
            &transaction,
            &attempt.run_id,
            "observed_once",
            Some(&snapshot.digest),
            now_unix_ms,
        )?;
        transaction.commit()?;
        return Ok(false);
    }
    if attempt.first_observation_snapshot.as_deref() == Some(snapshot.snapshot_id.as_str()) {
        transaction.commit()?;
        return Ok(false);
    }
    transaction.execute(
        "UPDATE sync_attempts SET state = 'verified',
            second_observation_snapshot = ?2, updated_at_unix_ms = ?3
         WHERE attempt_id = ?1",
        params![attempt_id, snapshot.snapshot_id, now_unix_ms],
    )?;
    transaction.execute(
        "UPDATE outbox SET state = 'applied', result_digest = ?2,
            claimed_process_generation = NULL, updated_at_unix_ms = ?3
         WHERE outbox_id = ?1",
        params![attempt.outbox_id, attempt.expected.digest(), now_unix_ms],
    )?;
    let candidate_json = serde_json::to_string(&attempt.expected)?;
    transaction.execute(
        "INSERT INTO sync_bases(
            edge_id, base_digest, snapshot_id, generation, canonical_json, deleted
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(edge_id) DO UPDATE SET
            base_digest = excluded.base_digest,
            snapshot_id = excluded.snapshot_id,
            generation = excluded.generation,
            canonical_json = excluded.canonical_json,
            deleted = excluded.deleted",
        params![
            attempt.edge_id,
            attempt
                .expected
                .digest()
                .ok_or_else(|| StoreError::Corrupt(
                    "verified candidate cannot be missing".to_string()
                ))?,
            snapshot.snapshot_id,
            schema::metadata_i64(&transaction, "store_generation")?,
            candidate_json,
            i64::from(attempt.expected.is_deleted()),
        ],
    )?;
    if attempt.expected.is_deleted() {
        transaction.execute(
            "UPDATE tombstones SET
                first_absence_snapshot = COALESCE(first_absence_snapshot, ?2),
                second_absence_snapshot = ?3,
                base_advanced = 1
             WHERE edge_id = ?1",
            params![
                attempt.edge_id,
                attempt.first_observation_snapshot,
                snapshot.snapshot_id
            ],
        )?;
    }
    transaction.execute(
        "UPDATE conflicts SET state = 'resolved'
         WHERE edge_id = ?1 AND state = 'resolution_pending' AND selected_side = 'local'",
        [&attempt.edge_id],
    )?;
    append_transition(
        &transaction,
        attempt_id,
        AttemptState::Verified,
        Some(&snapshot.digest),
        now_unix_ms,
    )?;
    transaction.execute(
        "UPDATE sync_runs SET state = 'verified', updated_at_unix_ms = ?2
         WHERE run_id = ?1 AND fencing_generation = ?3",
        params![attempt.run_id, now_unix_ms, inner.process_generation],
    )?;
    append_run_transition(
        &transaction,
        &attempt.run_id,
        "verified",
        Some(&snapshot.digest),
        now_unix_ms,
    )?;
    transaction.commit()?;
    Ok(true)
}

pub(super) fn complete_acknowledged_non_retry_sync(
    inner: &StoreInner,
    attempt_id: &str,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    require_attempt_fence(&transaction, attempt_id, inner.process_generation)?;
    let outbox_id: String = transaction
        .query_row(
            "SELECT outbox_id FROM sync_attempts WHERE attempt_id = ?1",
            [attempt_id],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| StoreError::Corrupt(format!("sync attempt {attempt_id} is missing")))?;
    let attempt = read_attempt_by_outbox(&transaction, &outbox_id)?
        .ok_or_else(|| StoreError::Corrupt(format!("sync attempt {attempt_id} is missing")))?;
    if attempt.state != AttemptState::Checkpointed {
        return Err(StoreError::Corrupt(format!(
            "non-retry attempt {attempt_id} is not checkpointed"
        )));
    }
    let checkpoint = attempt.checkpoint.as_deref().ok_or_else(|| {
        StoreError::Corrupt(format!("non-retry attempt {attempt_id} has no checkpoint"))
    })?;
    let expected_digest = attempt.expected.digest().ok_or_else(|| {
        StoreError::Corrupt("acknowledged candidate cannot be missing".to_string())
    })?;
    transaction.execute(
        "UPDATE sync_attempts SET state = 'verified', updated_at_unix_ms = ?2
         WHERE attempt_id = ?1",
        params![attempt_id, now_unix_ms],
    )?;
    transaction.execute(
        "UPDATE outbox SET state = 'applied', result_digest = ?2,
            claimed_process_generation = NULL, updated_at_unix_ms = ?3
         WHERE outbox_id = ?1",
        params![attempt.outbox_id, expected_digest, now_unix_ms],
    )?;
    upsert_sync_base(
        &transaction,
        &attempt.edge_id,
        &attempt.expected,
        checkpoint,
        schema::metadata_i64(&transaction, "store_generation")?,
    )?;
    append_transition(
        &transaction,
        attempt_id,
        AttemptState::Verified,
        Some("remote success and checkpoint acknowledged"),
        now_unix_ms,
    )?;
    transaction.execute(
        "UPDATE sync_runs SET state = 'verified', updated_at_unix_ms = ?2
         WHERE run_id = ?1 AND fencing_generation = ?3",
        params![attempt.run_id, now_unix_ms, inner.process_generation],
    )?;
    append_run_transition(
        &transaction,
        &attempt.run_id,
        "verified",
        Some("remote success and checkpoint acknowledged"),
        now_unix_ms,
    )?;
    transaction.commit()?;
    Ok(())
}

pub(super) fn snapshot_matches(attempt: &SyncAttempt, snapshot: &VerifiedSnapshot) -> bool {
    match &attempt.expected {
        Candidate::Present {
            canonical_digest, ..
        } => snapshot
            .objects
            .get(&attempt.edge_id)
            .is_some_and(|object| object.canonical_digest == *canonical_digest),
        Candidate::Deleted { .. } => {
            !snapshot.objects.contains_key(&attempt.edge_id)
                && snapshot.complete_families.contains(&attempt.object_type)
        }
        Candidate::Missing => false,
    }
}
