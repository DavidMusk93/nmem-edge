use crate::store::require_current_process;
use crate::sync::merge::sha256_hex;

use std::collections::BTreeMap;

use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;
use uuid::Uuid;

use crate::sync::merge::{three_way_merge, Candidate, MergeAction, RemoteCandidate};
use crate::sync::state::{SyncDecision, SyncPlan, VerifiedSnapshot};

use super::conflict::{
    active_conflict_sync, candidate_for_side, conflict_candidates_sync, persist_conflict,
    remote_absence_matches_recorded,
};
use crate::store::{object_exists, schema, search, StoreError, StoreInner};

const TOMBSTONE_RETENTION_MS: i64 = 90 * 24 * 60 * 60 * 1_000;

pub(in crate::store) fn begin_push_run_sync(
    inner: &StoreInner,
    remote_identity: &str,
    now_unix_ms: i64,
) -> Result<String, StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    let run_id = format!("push_{}", Uuid::new_v4().simple());
    transaction.execute(
        "INSERT INTO sync_runs(
            run_id, remote_identity, snapshot_id, snapshot_digest, checkpoint,
            state, fencing_generation, created_at_unix_ms, updated_at_unix_ms
         ) VALUES(?1, ?2, NULL, NULL, NULL, 'planned', ?3, ?4, ?4)",
        params![
            run_id,
            remote_identity,
            inner.process_generation,
            now_unix_ms
        ],
    )?;
    append_run_transition(
        &transaction,
        &run_id,
        "planned",
        Some("push_outbox"),
        now_unix_ms,
    )?;
    transaction.commit()?;
    Ok(run_id)
}

pub(super) fn begin_sync_run_sync(
    inner: &StoreInner,
    snapshot: &VerifiedSnapshot,
    now_unix_ms: i64,
) -> Result<SyncPlan, StoreError> {
    begin_plan_sync(
        inner,
        snapshot,
        now_unix_ms,
        SnapshotPurpose::Reconciliation,
    )
}

pub(super) fn begin_cache_pull_sync(
    inner: &StoreInner,
    snapshot: &VerifiedSnapshot,
    now_unix_ms: i64,
    export_generation: u64,
) -> Result<SyncPlan, StoreError> {
    if !crate::contract::NODE_TYPES
        .iter()
        .all(|family| snapshot.complete_families.contains(*family))
    {
        return Err(StoreError::Corrupt(
            "query backup requires complete snapshot coverage".to_owned(),
        ));
    }
    begin_plan_sync(
        inner,
        snapshot,
        now_unix_ms,
        SnapshotPurpose::QueryBackup(export_generation),
    )
}

enum SnapshotPurpose {
    Reconciliation,
    QueryBackup(u64),
}

fn begin_plan_sync(
    inner: &StoreInner,
    snapshot: &VerifiedSnapshot,
    now_unix_ms: i64,
    purpose: SnapshotPurpose,
) -> Result<SyncPlan, StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    persist_snapshot(&transaction, snapshot)?;
    let run_id = format!("sync_{}", Uuid::new_v4().simple());
    transaction.execute(
        "INSERT INTO sync_runs(
            run_id, remote_identity, snapshot_id, snapshot_digest, checkpoint,
            state, fencing_generation, created_at_unix_ms, updated_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, 'planned', ?6, ?7, ?7)",
        params![
            run_id,
            snapshot.remote_identity,
            snapshot.snapshot_id,
            snapshot.digest,
            snapshot.checkpoint,
            inner.process_generation,
            now_unix_ms,
        ],
    )?;
    append_run_transition(
        &transaction,
        &run_id,
        "planned",
        Some(&snapshot.digest),
        now_unix_ms,
    )?;

    let mut lanes = BTreeMap::new();
    {
        let mut statement = transaction.prepare(
            "SELECT edge_id, object_type, space_id, origin, generation
             FROM canonical_objects ORDER BY edge_id",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, u64>(4)?,
            ))
        })?;
        for row in rows {
            let (edge_id, object_type, space_id, origin, generation) = row?;
            lanes.insert(
                edge_id,
                (object_type, Some(space_id), Some(origin), Some(generation)),
            );
        }
    }
    for (edge_id, object) in &snapshot.objects {
        lanes
            .entry(edge_id.clone())
            .or_insert_with(|| (object.object_type.clone(), None, None, None));
    }

    let mut decisions = Vec::with_capacity(lanes.len());
    let mut orphaned_push_local = 0usize;
    let mut derived_local = 0usize;
    let mut deferred_apply = 0usize;
    for (edge_id, (object_type, local_space, local_origin, generation)) in lanes {
        if matches!(purpose, SnapshotPurpose::QueryBackup(cutoff) if generation.is_some_and(|generation| generation > cutoff))
        {
            // The export started before this delta. Its absence/older bytes
            // cannot overwrite a memory repaired while the archive was in flight.
            continue;
        }
        let mut base = read_base(&transaction, &edge_id)?;
        let local = read_local_candidate(&transaction, &edge_id)?;
        if base == Candidate::Missing
            && local_origin.as_deref() == Some("remote")
            && matches!(local, Candidate::Present { .. })
        {
            base = local.clone();
        }
        let identity_mismatch = snapshot.objects.get(&edge_id).is_some_and(|object| {
            object.object_type != object_type
                || local_space
                    .as_ref()
                    .is_some_and(|space| !same_space(space, &object.space_id))
        });
        let remote = match snapshot.objects.get(&edge_id) {
            Some(object) => RemoteCandidate::Known(Candidate::Present {
                canonical_digest: object.canonical_digest.clone(),
                canonical: object.canonical.clone(),
            }),
            None if snapshot.complete_families.contains(&object_type) => {
                let deletion = match (&local, &base) {
                    (Candidate::Deleted { prior_digest, .. }, _)
                    | (_, Candidate::Deleted { prior_digest, .. }) => {
                        Candidate::deleted(prior_digest)
                    }
                    _ => Candidate::Missing,
                };
                RemoteCandidate::Known(deletion)
            }
            None => RemoteCandidate::Unknown,
        };
        let mut action = if identity_mismatch {
            MergeAction::Conflict
        } else {
            three_way_merge(&base, &local, &remote)
        };
        if let Some(active) = active_conflict_sync(&transaction, &edge_id)? {
            let candidates = conflict_candidates_sync(&transaction, &active.conflict_id)?;
            let prior_local = candidate_for_side(&candidates, "local");
            let prior_remote = candidate_for_side(&candidates, "remote");
            let remote_changed = match &remote {
                RemoteCandidate::Known(candidate) => {
                    !remote_absence_matches_recorded(prior_remote, candidate)
                }
                RemoteCandidate::Unknown => false,
            };
            if prior_local != Some(&local) || remote_changed {
                action = MergeAction::Conflict;
            } else {
                action = MergeAction::Hold;
            }
        }
        if action == MergeAction::PushLocal && !has_live_outbox_intent(&transaction, &edge_id)? {
            // A push lane is only actionable while the mutation that created the
            // local object still has live outbox intent. Planning an orphaned
            // push forever both hides the divergence and mislabels work that no
            // epoch can dispatch as pending synchronization, which is what let
            // the 2026-10-10 incident run unobserved for 30+ hours.
            //
            // Distinguish two cases:
            //   * an object that was once a mutation subject (`operation_events`
            //     row exists) lost its outbox row: genuine divergence (migration
            //     artifact or an already-consumed receipt) -> hold and report;
            //   * an object that was never a subject is a derived local
            //     materialization (e.g. the Label entities `label_effects`
            //     writes alongside a memory). It has no independent remote
            //     operation and can never be dispatched, so it is not sync work
            //     at all -> skip it instead of holding every epoch forever.
            if has_operation_event(&transaction, &edge_id)? {
                action = MergeAction::Hold;
                orphaned_push_local += 1;
            } else {
                derived_local += 1;
                continue;
            }
        }
        // A complete owner export is the replacement query backup. It does not
        // claim convergence of local mutations and needs no second export to
        // prove a remote effect. The same three-way conflict guards still apply.
        let stable = matches!(purpose, SnapshotPurpose::QueryBackup(_))
            || action != MergeAction::ApplyRemote
            || prior_remote_observation_matches(
                &transaction,
                &edge_id,
                &remote,
                &snapshot.snapshot_id,
            )?;
        if action == MergeAction::ApplyRemote && !stable {
            deferred_apply += 1;
        }
        let decision = SyncDecision {
            edge_id: edge_id.clone(),
            object_type: object_type.clone(),
            action,
            stable,
            base,
            local,
            remote,
        };
        if decision_requires_evidence(action) {
            persist_decision(&transaction, &run_id, &decision, now_unix_ms)?;
            if action == MergeAction::Conflict {
                persist_conflict(
                    &transaction,
                    &edge_id,
                    &decision.base,
                    &decision.local,
                    &decision.remote,
                    &snapshot.snapshot_id,
                    now_unix_ms,
                )?;
            }
            decisions.push(decision);
        }
    }
    for decision in &decisions {
        if decision.action == MergeAction::ApplyRemote {
            persist_snapshot_object(&transaction, snapshot, &decision.edge_id)?;
        }
    }
    transaction.commit()?;
    Ok(SyncPlan {
        run_id,
        snapshot_id: snapshot.snapshot_id.clone(),
        decisions,
        orphaned_push_local,
        derived_local,
        deferred_apply,
    })
}

pub(super) fn transition_sync_run_sync(
    inner: &StoreInner,
    run_id: &str,
    state: &str,
    detail: Option<&str>,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    if state.trim().is_empty() || state.len() > 64 {
        return Err(StoreError::Corrupt("invalid sync run state".to_string()));
    }
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    let changed = transaction.execute(
        "UPDATE sync_runs SET state = ?2, fencing_generation = ?3,
            updated_at_unix_ms = ?4 WHERE run_id = ?1",
        params![run_id, state, inner.process_generation, now_unix_ms],
    )?;
    if changed != 1 {
        return Err(StoreError::Corrupt(format!("sync run {run_id} is missing")));
    }
    append_run_transition(&transaction, run_id, state, detail, now_unix_ms)?;
    transaction.commit()?;
    Ok(())
}

pub(super) fn append_run_transition(
    transaction: &Transaction<'_>,
    run_id: &str,
    state: &str,
    detail: Option<&str>,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    let detail_digest = detail.map(|value| sha256_hex(value.as_bytes()));
    transaction.execute(
        "INSERT INTO sync_run_transitions(
            run_id, state, detail_digest, occurred_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4)",
        params![run_id, state, detail_digest, now_unix_ms],
    )?;
    Ok(())
}

pub(super) fn persist_snapshot(
    transaction: &Transaction<'_>,
    snapshot: &VerifiedSnapshot,
) -> Result<(), StoreError> {
    let existing: Option<String> = transaction
        .query_row(
            "SELECT snapshot_digest FROM remote_snapshots
             WHERE remote_identity = ?1 AND snapshot_id = ?2",
            params![snapshot.remote_identity, snapshot.snapshot_id],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(existing) = existing {
        if existing != snapshot.digest {
            return Err(StoreError::Corrupt(format!(
                "snapshot {} was reused with different content",
                snapshot.snapshot_id
            )));
        }
        return Ok(());
    }
    transaction.execute(
        "INSERT INTO remote_snapshots(
            remote_identity, snapshot_id, snapshot_digest, checkpoint,
            complete_families_json, observed_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            snapshot.remote_identity,
            snapshot.snapshot_id,
            snapshot.digest,
            snapshot.checkpoint,
            serde_json::to_string(&snapshot.complete_families)?,
            snapshot.observed_at_unix_ms,
        ],
    )?;
    Ok(())
}

pub(super) fn persist_snapshot_object(
    transaction: &Transaction<'_>,
    snapshot: &VerifiedSnapshot,
    edge_id: &str,
) -> Result<(), StoreError> {
    if let Some(object) = snapshot.objects.get(edge_id) {
        transaction.execute(
            "INSERT OR IGNORE INTO remote_snapshot_objects(
                remote_identity, snapshot_id, edge_id, remote_id, space_id,
                object_type, canonical_json, canonical_digest
             ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                snapshot.remote_identity,
                snapshot.snapshot_id,
                object.edge_id,
                object.remote_id,
                object.space_id,
                object.object_type,
                serde_json::to_string(&object.canonical)?,
                object.canonical_digest,
            ],
        )?;
    }
    Ok(())
}

pub(in crate::store) fn read_base(
    transaction: &Transaction<'_>,
    edge_id: &str,
) -> Result<Candidate, StoreError> {
    transaction
        .query_row(
            "SELECT canonical_json FROM sync_bases WHERE edge_id = ?1",
            [edge_id],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten()
        .map(|value| serde_json::from_str(&value).map_err(StoreError::from))
        .transpose()
        .map(|candidate| candidate.unwrap_or(Candidate::Missing))
}

pub(in crate::store) fn read_local_candidate(
    transaction: &Transaction<'_>,
    edge_id: &str,
) -> Result<Candidate, StoreError> {
    let row: Option<(String, String, Option<String>)> = transaction
        .query_row(
            "SELECT object.canonical_json, object.canonical_digest, tombstone.base_digest
             FROM canonical_objects AS object
             LEFT JOIN tombstones AS tombstone ON tombstone.edge_id = object.edge_id
             WHERE object.edge_id = ?1",
            [edge_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    match row {
        None => Ok(Candidate::Missing),
        Some((_, _, Some(prior_digest))) => Ok(Candidate::deleted(&prior_digest)),
        Some((canonical, digest, None)) => Ok(Candidate::Present {
            canonical_digest: digest,
            canonical: serde_json::from_str(&canonical)?,
        }),
    }
}

pub(super) fn persist_decision(
    transaction: &Transaction<'_>,
    run_id: &str,
    decision: &SyncDecision,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    transaction.execute(
        "INSERT INTO sync_decisions(
            decision_id, run_id, edge_id, object_type, action, base_json,
            local_json, remote_json, state, created_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            format!("decision_{}", Uuid::new_v4().simple()),
            run_id,
            decision.edge_id,
            decision.object_type,
            action_name(decision.action),
            serde_json::to_string(&decision.base)?,
            serde_json::to_string(&decision.local)?,
            serde_json::to_string(&decision.remote)?,
            if decision.action == MergeAction::ApplyRemote && !decision.stable {
                "observed_once"
            } else {
                "planned"
            },
            now_unix_ms,
        ],
    )?;
    Ok(())
}

pub(super) fn action_name(action: MergeAction) -> &'static str {
    match action {
        MergeAction::Coalesce => "coalesce",
        MergeAction::PushLocal => "push_local",
        MergeAction::ApplyRemote => "apply_remote",
        MergeAction::Conflict => "conflict",
        MergeAction::Hold => "hold",
    }
}

fn decision_requires_evidence(action: MergeAction) -> bool {
    // The run digest covers no-op observations; only effectful lanes retain payload evidence.
    !matches!(action, MergeAction::Coalesce | MergeAction::Hold)
}

/// True when a live outbox row still commits the intent to push `edge_id`.
///
/// Outbox intent is written in the same transaction as the mutation, so a lane
/// that wants to push but has no live intent cannot be dispatched by any epoch.
fn has_live_outbox_intent(
    transaction: &Transaction<'_>,
    edge_id: &str,
) -> Result<bool, StoreError> {
    let exists: i64 = transaction.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM outbox
             WHERE edge_id = ?1 AND state IN ('pending', 'claimed'))",
        params![edge_id],
        |row| row.get(0),
    )?;
    Ok(exists != 0)
}

/// True when `edge_id` has ever been the subject of a committed mutation.
///
/// Derived objects (labels materialized as a side effect of another object's
/// mutation) are written to `canonical_objects` with `origin='local'` but never
/// get an `operation_events` row of their own, so this distinguishes them from a
/// real user write whose outbox intent went missing.
fn has_operation_event(transaction: &Transaction<'_>, edge_id: &str) -> Result<bool, StoreError> {
    let exists: i64 = transaction.query_row(
        "SELECT EXISTS(SELECT 1 FROM operation_events WHERE edge_id = ?1)",
        params![edge_id],
        |row| row.get(0),
    )?;
    Ok(exists != 0)
}

pub(super) fn apply_remote_decisions_sync(
    inner: &StoreInner,
    plan: &SyncPlan,
    now_unix_ms: i64,
) -> Result<usize, StoreError> {
    let mut applied = 0;
    for decision in &plan.decisions {
        if decision.action != MergeAction::ApplyRemote || !decision.stable {
            continue;
        }
        let RemoteCandidate::Known(remote) = &decision.remote else {
            continue;
        };
        let mut connection = inner.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_current_process(&transaction, inner.process_generation)?;
        if read_local_candidate(&transaction, &decision.edge_id)? != decision.local {
            // A delta/local mutation after planning invalidates this decision.
            continue;
        }
        apply_remote_candidate(
            &transaction,
            &plan.run_id,
            &plan.snapshot_id,
            &decision.edge_id,
            &decision.object_type,
            remote,
            now_unix_ms,
        )?;
        transaction.execute(
            "UPDATE sync_decisions SET state = 'applied'
             WHERE run_id = ?1 AND edge_id = ?2 AND state = 'planned'",
            params![plan.run_id, decision.edge_id],
        )?;
        transaction.commit()?;
        applied += 1;
    }
    Ok(applied)
}

pub(in crate::store) fn apply_remote_candidate(
    transaction: &Transaction<'_>,
    run_id: &str,
    snapshot_id: &str,
    edge_id: &str,
    object_type: &str,
    candidate: &Candidate,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    match candidate {
        Candidate::Present {
            canonical_digest,
            canonical,
        } => {
            let space_id = canonical_space(canonical)?;
            let properties = canonical.get("properties").unwrap_or(canonical);
            let recorded_at = properties
                .get("recorded_at_unix_ms")
                .and_then(Value::as_i64)
                .or_else(|| {
                    properties
                        .get("recorded_at")
                        .or_else(|| properties.get("created_at"))
                        .and_then(Value::as_str)
                        .and_then(crate::store::parse_timestamp_millis)
                });
            let generation = schema::metadata_i64(transaction, "store_generation")? + 1;
            transaction.execute(
                "INSERT INTO canonical_objects(
                    edge_id, space_id, object_type, canonical_json, canonical_digest,
                    origin, generation, created_at_unix_ms, updated_at_unix_ms,
                    recorded_at_unix_ms, event_start
                 ) VALUES(?1, ?2, ?3, ?4, ?5, 'remote', ?6, ?7, ?7, ?8, ?9)
                 ON CONFLICT(edge_id) DO UPDATE SET
                    canonical_json = excluded.canonical_json,
                    canonical_digest = excluded.canonical_digest,
                    origin = 'remote', generation = excluded.generation,
                    updated_at_unix_ms = excluded.updated_at_unix_ms,
                    recorded_at_unix_ms = excluded.recorded_at_unix_ms,
                    event_start = excluded.event_start",
                params![
                    edge_id,
                    space_id,
                    object_type,
                    serde_json::to_string(canonical)?,
                    canonical_digest,
                    generation,
                    now_unix_ms,
                    recorded_at,
                    properties.get("event_start").and_then(Value::as_str),
                ],
            )?;
            transaction.execute("DELETE FROM tombstones WHERE edge_id = ?1", [edge_id])?;
            if object_type == "Memory" {
                let properties = canonical.get("properties").unwrap_or(canonical);
                super::super::enrichment::invalidate_memory_classification(
                    transaction,
                    edge_id,
                    properties
                        .get("unit_type")
                        .and_then(Value::as_str)
                        .unwrap_or("context"),
                    properties
                        .get("content")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                    now_unix_ms,
                )?;
                let labels = properties
                    .get("labels")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect::<Vec<_>>();
                transaction.execute("DELETE FROM object_labels WHERE edge_id = ?1", [edge_id])?;
                for label in &labels {
                    transaction.execute(
                        "INSERT INTO object_labels(edge_id, label) VALUES(?1, ?2)",
                        params![edge_id, label],
                    )?;
                }
                search::upsert_memory_projection(
                    transaction,
                    edge_id,
                    space_id,
                    properties
                        .get("title")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                    properties
                        .get("content")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                    &labels,
                    now_unix_ms,
                    None,
                )?;
            }
            let remote: Option<(String, Option<String>)> = transaction
                .query_row(
                    "SELECT snapshot.remote_identity, object.remote_id
                     FROM sync_runs AS run
                     JOIN remote_snapshots AS snapshot
                       ON snapshot.remote_identity = run.remote_identity
                      AND snapshot.snapshot_id = run.snapshot_id
                     JOIN remote_snapshot_objects AS object
                       ON object.remote_identity = snapshot.remote_identity
                      AND object.snapshot_id = snapshot.snapshot_id
                    WHERE run.run_id = ?1 AND object.edge_id = ?2",
                    params![run_id, edge_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            if let Some((remote_identity, Some(remote_id))) = remote {
                transaction.execute(
                    "INSERT INTO remote_aliases(
                        remote_identity, object_type, remote_id, edge_id, assigned_generation
                     ) VALUES(?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(remote_identity, edge_id) DO UPDATE SET
                        remote_id = excluded.remote_id,
                        assigned_generation = excluded.assigned_generation",
                    params![remote_identity, object_type, remote_id, edge_id, generation],
                )?;
            }
            upsert_sync_base(transaction, edge_id, candidate, snapshot_id, generation)?;
            schema::set_metadata_i64(transaction, "store_generation", generation)?;
        }
        Candidate::Missing | Candidate::Deleted { .. } => {
            if object_exists(transaction, edge_id)? {
                let digest: String = transaction.query_row(
                    "SELECT canonical_digest FROM canonical_objects WHERE edge_id = ?1",
                    [edge_id],
                    |row| row.get(0),
                )?;
                let generation = schema::metadata_i64(transaction, "store_generation")? + 1;
                transaction.execute(
                    "INSERT INTO tombstones(
                        edge_id, causal_operation_id, deletion_generation, base_digest,
                        first_absence_snapshot, retention_until_unix_ms
                     ) VALUES(?1, ?2, ?3, ?4, ?5, ?6)
                     ON CONFLICT(edge_id) DO NOTHING",
                    params![
                        edge_id,
                        format!("remote:{run_id}"),
                        generation,
                        digest,
                        snapshot_id,
                        now_unix_ms.saturating_add(TOMBSTONE_RETENTION_MS),
                    ],
                )?;
                transaction.execute("DELETE FROM object_search WHERE edge_id = ?1", [edge_id])?;
                upsert_sync_base(
                    transaction,
                    edge_id,
                    &Candidate::deleted(&digest),
                    snapshot_id,
                    generation,
                )?;
                schema::set_metadata_i64(transaction, "store_generation", generation)?;
            }
        }
    }
    Ok(())
}

pub(in crate::store) fn upsert_sync_base(
    transaction: &Transaction<'_>,
    edge_id: &str,
    candidate: &Candidate,
    snapshot_id: &str,
    generation: i64,
) -> Result<(), StoreError> {
    let digest = candidate
        .digest()
        .ok_or_else(|| StoreError::Corrupt("sync base cannot be missing".to_string()))?;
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
            edge_id,
            digest,
            snapshot_id,
            generation,
            serde_json::to_string(candidate)?,
            i64::from(candidate.is_deleted()),
        ],
    )?;
    Ok(())
}

fn same_space(local: &str, remote: &str) -> bool {
    let local = if local.is_empty() { "default" } else { local };
    let remote = if remote.is_empty() { "default" } else { remote };
    local == remote
}

pub(super) fn canonical_space(canonical: &Value) -> Result<&str, StoreError> {
    canonical
        .get("space_id")
        .or_else(|| canonical.pointer("/properties/space_id"))
        .and_then(Value::as_str)
        .filter(|space| !space.is_empty())
        .ok_or_else(|| StoreError::Corrupt("remote object has no Space".to_string()))
}

pub(super) fn prior_remote_observation_matches(
    transaction: &Transaction<'_>,
    edge_id: &str,
    remote: &RemoteCandidate,
    snapshot_id: &str,
) -> Result<bool, StoreError> {
    let previous: Option<(String, String)> = transaction
        .query_row(
            "SELECT decision.remote_json, run.snapshot_id
             FROM sync_decisions AS decision
             JOIN sync_runs AS run ON run.run_id = decision.run_id
             WHERE decision.edge_id = ?1 AND decision.action = 'apply_remote'
             ORDER BY decision.created_at_unix_ms DESC, decision.decision_id DESC
             LIMIT 1",
            [edge_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((previous, previous_snapshot_id)) = previous else {
        return Ok(false);
    };
    if previous_snapshot_id == snapshot_id {
        return Ok(false);
    }
    let previous: RemoteCandidate = serde_json::from_str(&previous)?;
    Ok(&previous == remote)
}

#[cfg(test)]
mod tests {
    use super::{apply_remote_candidate, same_space};
    use crate::store::{
        DomainMutationRequest, MutationEffect, MutationFault, ObjectWrite, OperationState, Store,
    };
    use crate::sync::merge::Candidate;
    use rusqlite::{Connection, TransactionBehavior};
    use serde_json::json;
    use tempfile::TempDir;

    #[test]
    fn legacy_empty_space_matches_default_without_masking_real_moves() {
        assert!(same_space("", "default"));
        assert!(same_space("default", ""));
        assert!(!same_space("space-a", "default"));
    }

    #[tokio::test]
    async fn remote_memory_content_invalidates_local_classification_evidence() {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        store
            .apply_domain_mutation(
                DomainMutationRequest {
                    receipt_id: "classification-receipt".to_string(),
                    operation_id: "classification-operation".to_string(),
                    operation: "memory_add".to_string(),
                    operation_key: "classification-receipt".to_string(),
                    principal_id: "fixture-principal".to_string(),
                    space_id: "fixture-space".to_string(),
                    subject_edge_id: "remote-classification".to_string(),
                    input: json!({"content": "old content"}),
                    result: json!({"memory_id": "remote-classification"}),
                    state: OperationState::Completed,
                    effects: vec![
                        MutationEffect::PutObject(ObjectWrite {
                            edge_id: "remote-classification".to_string(),
                            object_type: "Memory".to_string(),
                            canonical: json!({
                                "content": "old content",
                                "id": "remote-classification",
                                "space_id": "fixture-space",
                                "type": "Memory",
                                "unit_type": "context"
                            }),
                            labels: vec![],
                            recorded_at_unix_ms: Some(1),
                            event_start: None,
                        }),
                        MutationEffect::PutMemoryClassification {
                            memory_id: "remote-classification".to_string(),
                            fallback_unit_type: "context".to_string(),
                            source_digest: crate::store::sha256_hex(b"old content"),
                            now_unix_ms: 1,
                        },
                    ],
                    now_unix_ms: 1,
                },
                MutationFault::None,
            )
            .await
            .unwrap();

        let mut connection = Connection::open(store.database_path()).unwrap();
        connection
            .execute_batch("PRAGMA foreign_keys = ON")
            .unwrap();
        let transaction = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        apply_remote_candidate(
            &transaction,
            "missing-run",
            "remote-snapshot",
            "remote-classification",
            "Memory",
            &Candidate::present(json!({
                "content": "new remote content",
                "id": "remote-classification",
                "space_id": "fixture-space",
                "type": "Memory",
                "unit_type": "learning"
            })),
            2,
        )
        .unwrap();
        transaction.commit().unwrap();

        let classification = store
            .memory_classification("fixture-space", "remote-classification")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(classification.status, "pending");
        assert_eq!(classification.fallback_unit_type, "learning");
        assert!(classification.suggestions["candidate_memory_ids"]
            .as_array()
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn derived_local_objects_are_not_orphaned_push_work() {
        use crate::sync::merge::sha256_hex;
        use crate::sync::state::VerifiedSnapshot;
        use std::collections::BTreeSet;
        use std::sync::Arc;

        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();

        // A genuine local write owns a pending outbox row.
        store
            .apply_domain_mutation(
                DomainMutationRequest {
                    receipt_id: "keep-receipt".to_string(),
                    operation_id: "keep-operation".to_string(),
                    operation: "memory_add".to_string(),
                    operation_key: "keep-receipt".to_string(),
                    principal_id: "fixture-principal".to_string(),
                    space_id: "fixture-space".to_string(),
                    subject_edge_id: "memory_keep".to_string(),
                    input: json!({"content": "keep"}),
                    result: json!({"memory_id": "memory_keep"}),
                    state: OperationState::Completed,
                    effects: vec![MutationEffect::PutObject(ObjectWrite {
                        edge_id: "memory_keep".to_string(),
                        object_type: "Memory".to_string(),
                        canonical: json!({
                            "content": "keep",
                            "id": "memory_keep",
                            "space_id": "fixture-space",
                            "type": "Memory",
                            "unit_type": "context"
                        }),
                        labels: vec![],
                        recorded_at_unix_ms: Some(1),
                        event_start: None,
                    })],
                    now_unix_ms: 1,
                },
                MutationFault::None,
            )
            .await
            .unwrap();

        {
            let connection = Connection::open(store.database_path()).unwrap();
            connection
                .execute_batch("PRAGMA foreign_keys = ON")
                .unwrap();
            for edge_id in ["label_derived", "label_orphan"] {
                let canonical = json!({
                    "canonical_name": edge_id,
                    "id": edge_id,
                    "name": edge_id,
                    "space_id": "fixture-space",
                    "type": "Label"
                });
                let digest = sha256_hex(&serde_json::to_vec(&canonical).unwrap());
                connection
                    .execute(
                        "INSERT INTO canonical_objects(
                            edge_id, space_id, object_type, canonical_json, canonical_digest,
                            origin, generation, recorded_at_unix_ms, event_start,
                            created_at_unix_ms, updated_at_unix_ms
                         ) VALUES(?1, 'fixture-space', 'Label', ?2, ?3, 'local', 1, NULL, NULL, 1, 1)",
                        rusqlite::params![edge_id, serde_json::to_string(&canonical).unwrap(), digest],
                    )
                    .unwrap();
            }
            // `label_derived` is a side effect of another mutation (no event).
            // `label_orphan` was itself a mutation subject but lost its outbox.
            connection
                .execute(
                    "INSERT INTO operation_events(
                        event_id, receipt_id, operation, edge_id, generation, event_json, occurred_at_unix_ms
                     ) VALUES('event_orphan', 'receipt_orphan', 'memory_add', 'label_orphan', 1, '{}', 1)",
                    [],
                )
                .unwrap();
        }

        let snapshot = Arc::new(
            VerifiedSnapshot::new(
                "snapshot-empty",
                "fixture-remote",
                None,
                BTreeSet::from(["Memory".to_string(), "Label".to_string()]),
                Default::default(),
                2,
            )
            .unwrap(),
        );

        let plan = store.begin_sync_run(snapshot, 3).await.unwrap();
        assert_eq!(
            plan.derived_local, 1,
            "a derived local object must be skipped, not held"
        );
        assert_eq!(
            plan.orphaned_push_local, 1,
            "an object that was a mutation subject but lost its outbox is a real orphan"
        );
    }

    #[tokio::test]
    async fn apply_remote_is_deferred_until_observed_stable() {
        use crate::sync::merge::MergeAction;
        use crate::sync::state::{SnapshotObject, VerifiedSnapshot};
        use std::collections::{BTreeMap, BTreeSet};
        use std::sync::Arc;

        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();

        let snapshot = |snapshot_id: &str| {
            let mut objects = BTreeMap::new();
            objects.insert(
                "memory_remote".to_string(),
                SnapshotObject::new(
                    "memory_remote",
                    None,
                    "fixture-space",
                    "Memory",
                    json!({
                        "id": "memory_remote",
                        "space_id": "fixture-space",
                        "type": "Memory",
                        "content": "hello"
                    }),
                )
                .unwrap(),
            );
            Arc::new(
                VerifiedSnapshot::new(
                    snapshot_id,
                    "fixture-remote",
                    None,
                    BTreeSet::from(["Memory".to_string()]),
                    objects,
                    1,
                )
                .unwrap(),
            )
        };

        // First observation of a new remote object cannot be applied yet
        // (SYNC-P4 requires two different snapshots to agree).
        let first = store.begin_sync_run(snapshot("snap-1"), 2).await.unwrap();
        assert_eq!(
            first.deferred_apply, 1,
            "the first observation must defer the apply"
        );
        assert_eq!(
            first
                .decisions
                .iter()
                .filter(|d| d.action == MergeAction::ApplyRemote && !d.stable)
                .count(),
            1
        );

        // Same remote state observed in a second snapshot is stable.
        let second = store.begin_sync_run(snapshot("snap-2"), 3).await.unwrap();
        assert_eq!(
            second.deferred_apply, 0,
            "a stable re-observation is applied immediately"
        );
    }
}
