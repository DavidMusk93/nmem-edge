use super::plan::append_run_transition;
use crate::store::require_current_process;
use crate::sync::state::AttemptState;

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use uuid::Uuid;

use crate::sync::merge::{
    candidate_binding_digest, conflict_semantic_diff, sha256_hex, Candidate, RemoteCandidate,
};
use crate::sync::state::{
    ConflictApplyDecision, ConflictCandidateRecord, ConflictChoice, ConflictRecord,
    ConflictResolutionOutcome, ConflictResolutionPreview, ConflictResolutionReceipt,
    ConflictResolutionRequest, ConflictReview, ConflictReviewSummary, SyncAttempt,
    VerifiedSnapshot,
};

use super::attempt::{append_transition, require_attempt_fence};
use super::plan::{
    apply_remote_candidate, canonical_space, persist_snapshot, read_base, read_local_candidate,
};
use crate::store::{StoreError, StoreInner};

pub(super) fn mark_sync_conflict_sync(
    inner: &StoreInner,
    attempt: &SyncAttempt,
    remote: RemoteCandidate,
    snapshot_id: &str,
    now_unix_ms: i64,
) -> Result<ConflictRecord, StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    let base = read_base(&transaction, &attempt.edge_id)?;
    require_attempt_fence(&transaction, &attempt.attempt_id, inner.process_generation)?;
    let record = persist_conflict(
        &transaction,
        &attempt.edge_id,
        &base,
        &attempt.expected,
        &remote,
        snapshot_id,
        now_unix_ms,
    )?;
    transaction.execute(
        "UPDATE sync_attempts SET state = 'conflict', updated_at_unix_ms = ?2
         WHERE attempt_id = ?1",
        params![attempt.attempt_id, now_unix_ms],
    )?;
    append_transition(
        &transaction,
        &attempt.attempt_id,
        AttemptState::Conflict,
        Some(&record.conflict_id),
        now_unix_ms,
    )?;
    transaction.execute(
        "UPDATE sync_runs SET state = 'conflict', updated_at_unix_ms = ?2
         WHERE run_id = ?1 AND fencing_generation = ?3",
        params![attempt.run_id, now_unix_ms, inner.process_generation],
    )?;
    append_run_transition(
        &transaction,
        &attempt.run_id,
        "conflict",
        Some(&record.conflict_id),
        now_unix_ms,
    )?;
    transaction.commit()?;
    Ok(record)
}

pub(in crate::store) fn persist_conflict(
    transaction: &Transaction<'_>,
    edge_id: &str,
    base: &Candidate,
    local: &Candidate,
    remote: &RemoteCandidate,
    snapshot_id: &str,
    now_unix_ms: i64,
) -> Result<ConflictRecord, StoreError> {
    let generation: i64 = transaction.query_row(
        "SELECT COALESCE(MAX(conflict_generation), 0) + 1
         FROM conflicts WHERE edge_id = ?1",
        [edge_id],
        |row| row.get(0),
    )?;
    let conflict_id = format!("conflict_{}", Uuid::new_v4().simple());
    let base_digest = base.digest().map(str::to_string);
    transaction.execute(
        "INSERT INTO conflicts(
            conflict_id, edge_id, conflict_generation, base_digest,
            state, created_at_unix_ms, snapshot_id
         ) VALUES(?1, ?2, ?3, ?4, 'open', ?5, ?6)",
        params![
            conflict_id,
            edge_id,
            generation,
            base_digest,
            now_unix_ms,
            snapshot_id,
        ],
    )?;
    persist_conflict_candidate(transaction, &conflict_id, "base", base)?;
    persist_conflict_candidate(transaction, &conflict_id, "local", local)?;
    if let RemoteCandidate::Known(remote) = remote {
        persist_conflict_candidate(transaction, &conflict_id, "remote", remote)?;
    }
    Ok(ConflictRecord {
        conflict_id,
        edge_id: edge_id.to_string(),
        generation: u64::try_from(generation)
            .map_err(|_| StoreError::Corrupt("negative conflict generation".to_string()))?,
        base_digest,
        state: "open".to_string(),
        snapshot_id: snapshot_id.to_string(),
        created_at_unix_ms: now_unix_ms,
    })
}

pub(super) fn persist_conflict_candidate(
    transaction: &Transaction<'_>,
    conflict_id: &str,
    side: &str,
    candidate: &Candidate,
) -> Result<(), StoreError> {
    let canonical_json = serde_json::to_string(candidate)?;
    let digest = candidate
        .digest()
        .map(str::to_string)
        .unwrap_or_else(|| sha256_hex(canonical_json.as_bytes()));
    transaction.execute(
        "INSERT INTO conflict_candidates(
            conflict_id, side, canonical_digest, canonical_json
         ) VALUES(?1, ?2, ?3, ?4)",
        params![conflict_id, side, digest, canonical_json],
    )?;
    Ok(())
}

pub(in crate::store) fn active_conflict_sync(
    connection: &Connection,
    edge_id: &str,
) -> Result<Option<ConflictRecord>, StoreError> {
    connection
        .query_row(
            "SELECT conflict_id, edge_id, conflict_generation, base_digest,
                state, snapshot_id, created_at_unix_ms
             FROM conflicts WHERE edge_id = ?1 AND state IN ('open', 'resolution_pending')
             ORDER BY conflict_generation DESC LIMIT 1",
            [edge_id],
            |row| {
                let generation = row.get::<_, i64>(2)?;
                Ok(ConflictRecord {
                    conflict_id: row.get(0)?,
                    edge_id: row.get(1)?,
                    generation: u64::try_from(generation).map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            2,
                            rusqlite::types::Type::Integer,
                            Box::new(error),
                        )
                    })?,
                    base_digest: row.get(3)?,
                    state: row.get(4)?,
                    snapshot_id: row.get(5)?,
                    created_at_unix_ms: row.get(6)?,
                })
            },
        )
        .optional()
        .map_err(StoreError::from)
}

pub(super) fn conflict_candidates_sync(
    connection: &Connection,
    conflict_id: &str,
) -> Result<Vec<ConflictCandidateRecord>, StoreError> {
    let mut statement = connection.prepare(
        "SELECT side, canonical_digest, canonical_json FROM conflict_candidates
         WHERE conflict_id = ?1 ORDER BY side",
    )?;
    let rows = statement.query_map([conflict_id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        ))
    })?;
    rows.map(|row| {
        let (side, canonical_digest, candidate) = row?;
        Ok(ConflictCandidateRecord {
            side,
            canonical_digest,
            candidate: serde_json::from_str(&candidate)?,
        })
    })
    .collect()
}

pub(super) fn candidate_for_side<'a>(
    candidates: &'a [ConflictCandidateRecord],
    side: &str,
) -> Option<&'a Candidate> {
    candidates
        .iter()
        .find(|candidate| candidate.side == side)
        .map(|candidate| &candidate.candidate)
}

pub(super) fn remote_absence_matches_recorded(
    recorded: Option<&Candidate>,
    fresh: &Candidate,
) -> bool {
    recorded == Some(fresh)
        || matches!(
            (recorded, fresh),
            (Some(Candidate::Missing), Candidate::Deleted { .. })
                | (Some(Candidate::Deleted { .. }), Candidate::Missing)
        )
}

fn candidate_record_for_side<'a>(
    candidates: &'a [ConflictCandidateRecord],
    side: &str,
) -> Option<&'a ConflictCandidateRecord> {
    candidates.iter().find(|candidate| candidate.side == side)
}

pub(super) fn list_conflict_reviews_sync(
    connection: &Connection,
    limit: usize,
) -> Result<Vec<ConflictReviewSummary>, StoreError> {
    let limit = i64::try_from(limit)
        .map_err(|_| StoreError::InvalidQuery("conflict review limit is too large".to_string()))?;
    let mut statement = connection.prepare(
        "SELECT conflict.conflict_id, conflict.edge_id, object.object_type,
            conflict.conflict_generation, conflict.base_digest, conflict.state,
            conflict.snapshot_id, conflict.created_at_unix_ms
         FROM conflicts AS conflict
         JOIN canonical_objects AS object ON object.edge_id = conflict.edge_id
         WHERE conflict.state IN ('open', 'resolution_pending')
         ORDER BY conflict.created_at_unix_ms, conflict.conflict_id
         LIMIT ?1",
    )?;
    let rows = statement.query_map([limit], conflict_review_summary_from_row)?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)
}

pub(super) fn conflict_review_sync(
    connection: &Connection,
    conflict_id: &str,
) -> Result<ConflictReview, StoreError> {
    let summary = connection
        .query_row(
            "SELECT conflict.conflict_id, conflict.edge_id, object.object_type,
                conflict.conflict_generation, conflict.base_digest, conflict.state,
                conflict.snapshot_id, conflict.created_at_unix_ms
             FROM conflicts AS conflict
             JOIN canonical_objects AS object ON object.edge_id = conflict.edge_id
             WHERE conflict.conflict_id = ?1
               AND conflict.state IN ('open', 'resolution_pending')",
            [conflict_id],
            conflict_review_summary_from_row,
        )
        .optional()?
        .ok_or_else(|| StoreError::InvalidQuery("conflict is not reviewable".to_string()))?;
    let candidates = conflict_candidates_sync(connection, conflict_id)?;
    let base = candidate_for_side(&candidates, "base")
        .ok_or_else(|| StoreError::Corrupt("conflict has no base candidate".to_string()))?;
    let local = candidate_for_side(&candidates, "local")
        .ok_or_else(|| StoreError::Corrupt("conflict has no local candidate".to_string()))?;
    let remote = candidate_for_side(&candidates, "remote");
    let semantic_diff = conflict_semantic_diff(&summary.object_type, base, local, remote);
    Ok(ConflictReview {
        summary,
        candidates,
        semantic_diff,
    })
}

fn conflict_review_summary_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<ConflictReviewSummary> {
    let generation = row.get::<_, i64>(3)?;
    Ok(ConflictReviewSummary {
        conflict_id: row.get(0)?,
        edge_id: row.get(1)?,
        object_type: row.get(2)?,
        conflict_generation: u64::try_from(generation).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                3,
                rusqlite::types::Type::Integer,
                Box::new(error),
            )
        })?,
        base_digest: row.get(4)?,
        state: row.get(5)?,
        source_snapshot_id: row.get(6)?,
        created_at_unix_ms: row.get(7)?,
    })
}

pub(super) fn prepare_conflict_preview_sync(
    inner: &StoreInner,
    conflict_id: &str,
    choice: ConflictChoice,
    target: &str,
    now_unix_ms: i64,
) -> Result<ConflictResolutionPreview, StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    let review = conflict_review_sync(&transaction, conflict_id)?;
    if review.summary.state != "open" {
        return Err(StoreError::InvalidQuery(
            "conflict already has a pending resolution".to_string(),
        ));
    }
    let side = choice.as_str();
    let proposed = candidate_record_for_side(&review.candidates, side).ok_or_else(|| {
        StoreError::InvalidQuery(format!("conflict has no known {side} candidate to preview"))
    })?;
    let proposed_result_digest = candidate_binding_digest(&proposed.candidate);
    let preview_digest = sha256_hex(
        serde_json::to_string(&serde_json::json!({
            "version": 1,
            "target": target,
            "conflict_id": review.summary.conflict_id,
            "edge_id": review.summary.edge_id,
            "object_type": review.summary.object_type,
            "conflict_generation": review.summary.conflict_generation,
            "base_digest": review.summary.base_digest,
            "state": review.summary.state,
            "choice": choice,
            "proposed_result_digest": proposed_result_digest,
            "semantic_diff_digest": review.semantic_diff.digest,
        }))?
        .as_bytes(),
    );
    let preview = ConflictResolutionPreview {
        preview_id: format!("conflict_preview_{}", Uuid::new_v4().simple()),
        target: target.to_string(),
        conflict_id: review.summary.conflict_id,
        edge_id: review.summary.edge_id,
        object_type: review.summary.object_type,
        conflict_generation: review.summary.conflict_generation,
        base_digest: review.summary.base_digest,
        choice,
        proposed_result_digest,
        semantic_diff_digest: review.semantic_diff.digest,
        preview_digest,
        created_at_unix_ms: now_unix_ms,
    };
    transaction.execute(
        "INSERT INTO conflict_resolution_previews(
            preview_id, target, conflict_id, conflict_generation, base_digest,
            selected_side, proposed_result_digest, semantic_diff_digest,
            preview_digest, created_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            preview.preview_id,
            preview.target,
            preview.conflict_id,
            preview.conflict_generation,
            preview.base_digest,
            preview.choice.as_str(),
            preview.proposed_result_digest,
            preview.semantic_diff_digest,
            preview.preview_digest,
            preview.created_at_unix_ms,
        ],
    )?;
    transaction.execute(
        "INSERT INTO operator_audit(
            action, target, allowed, detail_digest, occurred_at_unix_ms
         ) VALUES('prepare_conflict_resolution', ?1, 1, ?2, ?3)",
        params![preview.target, preview.preview_digest, now_unix_ms],
    )?;
    transaction.commit()?;
    Ok(preview)
}

pub(super) fn conflict_resolution_preview_sync(
    connection: &Connection,
    preview_id: &str,
) -> Result<ConflictResolutionPreview, StoreError> {
    connection
        .query_row(
            "SELECT preview.preview_id, preview.target, preview.conflict_id,
                conflict.edge_id, object.object_type, preview.conflict_generation,
                preview.base_digest, preview.selected_side,
                preview.proposed_result_digest, preview.semantic_diff_digest,
                preview.preview_digest, preview.created_at_unix_ms
             FROM conflict_resolution_previews AS preview
             JOIN conflicts AS conflict ON conflict.conflict_id = preview.conflict_id
             JOIN canonical_objects AS object ON object.edge_id = conflict.edge_id
             WHERE preview.preview_id = ?1",
            [preview_id],
            |row| {
                let generation = row.get::<_, i64>(5)?;
                let side = row.get::<_, String>(7)?;
                Ok(ConflictResolutionPreview {
                    preview_id: row.get(0)?,
                    target: row.get(1)?,
                    conflict_id: row.get(2)?,
                    edge_id: row.get(3)?,
                    object_type: row.get(4)?,
                    conflict_generation: u64::try_from(generation).map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            5,
                            rusqlite::types::Type::Integer,
                            Box::new(error),
                        )
                    })?,
                    base_digest: row.get(6)?,
                    choice: parse_choice(&side)?,
                    proposed_result_digest: row.get(8)?,
                    semantic_diff_digest: row.get(9)?,
                    preview_digest: row.get(10)?,
                    created_at_unix_ms: row.get(11)?,
                })
            },
        )
        .optional()?
        .ok_or_else(|| StoreError::InvalidQuery("conflict preview does not exist".to_string()))
}

pub(super) fn conflict_resolution_receipt_sync(
    connection: &Connection,
    preview_id: &str,
) -> Result<Option<ConflictResolutionReceipt>, StoreError> {
    connection
        .query_row(
            "SELECT receipt_id, preview_id, conflict_id, conflict_generation,
                base_digest, selected_side, proposed_result_digest, snapshot_id,
                snapshot_digest, remote_identity, outcome, result_conflict_id,
                result_conflict_generation, receipt_digest, applied_at_unix_ms
             FROM conflict_resolution_receipts WHERE preview_id = ?1",
            [preview_id],
            conflict_resolution_receipt_from_row,
        )
        .optional()
        .map_err(StoreError::from)
}

pub(super) fn preflight_conflict_preview_sync(
    inner: &StoreInner,
    preview_id: &str,
    target: &str,
    now_unix_ms: i64,
) -> Result<Option<ConflictApplyDecision>, StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    if let Some(receipt) = conflict_resolution_receipt_sync(&transaction, preview_id)? {
        transaction.commit()?;
        return Ok(Some(ConflictApplyDecision {
            receipt,
            replayed: true,
        }));
    }
    let preview = conflict_resolution_preview_sync(&transaction, preview_id)?;
    if preview.target != target {
        return Err(StoreError::Activation(
            "conflict preview is bound to a different operator target".to_string(),
        ));
    }
    let active = active_conflict_sync(&transaction, &preview.edge_id)?;
    let mut expired = match &active {
        Some(active) => {
            active.conflict_id != preview.conflict_id
                || active.generation != preview.conflict_generation
                || active.base_digest != preview.base_digest
                || active.state != "open"
        }
        None => true,
    };
    if !expired {
        let review = conflict_review_sync(&transaction, &preview.conflict_id)?;
        let recorded_local = candidate_for_side(&review.candidates, "local")
            .ok_or_else(|| StoreError::Corrupt("conflict has no local candidate".to_string()))?;
        let current_local = read_local_candidate(&transaction, &preview.edge_id)?;
        let selected = candidate_record_for_side(&review.candidates, preview.choice.as_str())
            .ok_or_else(|| {
                StoreError::Corrupt("conflict preview candidate disappeared".to_string())
            })?;
        expired = recorded_local != &current_local
            || candidate_binding_digest(&selected.candidate) != preview.proposed_result_digest
            || review.semantic_diff.digest != preview.semantic_diff_digest;
    }
    if !expired {
        transaction.commit()?;
        return Ok(None);
    }
    let outcome = active.map_or(
        ConflictResolutionOutcome::Stale {
            conflict_id: preview.conflict_id.clone(),
            generation: preview.conflict_generation,
        },
        |active| ConflictResolutionOutcome::Stale {
            conflict_id: active.conflict_id,
            generation: active.generation,
        },
    );
    let receipt =
        persist_conflict_resolution_receipt(&transaction, &preview, None, outcome, now_unix_ms)?;
    append_conflict_resolution_audit(&transaction, target, &receipt, now_unix_ms)?;
    transaction.commit()?;
    Ok(Some(ConflictApplyDecision {
        receipt,
        replayed: false,
    }))
}

fn conflict_resolution_receipt_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<ConflictResolutionReceipt> {
    let generation = row.get::<_, i64>(3)?;
    let side = row.get::<_, String>(5)?;
    let outcome = row.get::<_, String>(10)?;
    let result_conflict_id = row.get::<_, Option<String>>(11)?;
    let result_generation = row.get::<_, Option<i64>>(12)?;
    Ok(ConflictResolutionReceipt {
        receipt_id: row.get(0)?,
        preview_id: row.get(1)?,
        conflict_id: row.get(2)?,
        conflict_generation: u64::try_from(generation).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                3,
                rusqlite::types::Type::Integer,
                Box::new(error),
            )
        })?,
        base_digest: row.get(4)?,
        choice: parse_choice(&side)?,
        proposed_result_digest: row.get(6)?,
        snapshot_id: row.get(7)?,
        snapshot_digest: row.get(8)?,
        remote_identity: row.get(9)?,
        outcome: parse_resolution_outcome(&outcome, result_conflict_id, result_generation)?,
        receipt_digest: row.get(13)?,
        applied_at_unix_ms: row.get(14)?,
    })
}

pub(super) fn apply_conflict_preview_sync(
    inner: &StoreInner,
    preview_id: &str,
    target: &str,
    snapshot: VerifiedSnapshot,
    now_unix_ms: i64,
) -> Result<ConflictApplyDecision, StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    if let Some(receipt) = conflict_resolution_receipt_sync(&transaction, preview_id)? {
        transaction.commit()?;
        return Ok(ConflictApplyDecision {
            receipt,
            replayed: true,
        });
    }
    let preview = conflict_resolution_preview_sync(&transaction, preview_id)?;
    if preview.target != target {
        return Err(StoreError::Activation(
            "conflict preview is bound to a different operator target".to_string(),
        ));
    }
    persist_snapshot(&transaction, &snapshot)?;
    require_complete_fresh_snapshot(&transaction, &preview, &snapshot)?;
    let active = active_conflict_sync(&transaction, &preview.edge_id)?;
    let stale = match active {
        None => Some(ConflictResolutionOutcome::Stale {
            conflict_id: preview.conflict_id.clone(),
            generation: preview.conflict_generation,
        }),
        Some(active)
            if active.conflict_id != preview.conflict_id
                || active.generation != preview.conflict_generation
                || active.base_digest != preview.base_digest
                || active.state != "open" =>
        {
            Some(ConflictResolutionOutcome::Stale {
                conflict_id: active.conflict_id,
                generation: active.generation,
            })
        }
        Some(_) => None,
    };
    let outcome = if let Some(outcome) = stale {
        outcome
    } else {
        let review = conflict_review_sync(&transaction, &preview.conflict_id)?;
        let selected = candidate_record_for_side(&review.candidates, preview.choice.as_str())
            .ok_or_else(|| {
                StoreError::Corrupt("conflict preview candidate disappeared".to_string())
            })?;
        if candidate_binding_digest(&selected.candidate) != preview.proposed_result_digest
            || review.semantic_diff.digest != preview.semantic_diff_digest
        {
            return Err(StoreError::Corrupt(
                "conflict preview evidence changed".to_string(),
            ));
        }
        resolve_conflict_in_transaction(
            inner,
            &transaction,
            ConflictResolutionRequest {
                edge_id: preview.edge_id.clone(),
                expected_generation: preview.conflict_generation,
                expected_base_digest: preview.base_digest.clone(),
                choice: preview.choice,
            },
            &snapshot,
            now_unix_ms,
        )?
    };
    let receipt = persist_conflict_resolution_receipt(
        &transaction,
        &preview,
        Some(&snapshot),
        outcome,
        now_unix_ms,
    )?;
    append_conflict_resolution_audit(&transaction, target, &receipt, now_unix_ms)?;
    transaction.commit()?;
    Ok(ConflictApplyDecision {
        receipt,
        replayed: false,
    })
}

fn require_complete_fresh_snapshot(
    transaction: &Transaction<'_>,
    preview: &ConflictResolutionPreview,
    snapshot: &VerifiedSnapshot,
) -> Result<(), StoreError> {
    let (source_snapshot_id, created_at_unix_ms): (String, i64) = transaction
        .query_row(
            "SELECT snapshot_id, created_at_unix_ms FROM conflicts WHERE conflict_id = ?1",
            [&preview.conflict_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .ok_or_else(|| StoreError::Corrupt("preview conflict disappeared".to_string()))?;
    if source_snapshot_id == snapshot.snapshot_id
        || snapshot.observed_at_unix_ms <= created_at_unix_ms
    {
        return Err(StoreError::InvalidQuery(
            "conflict resolution requires a fresh snapshot".to_string(),
        ));
    }
    let expected_remote_identity: String = transaction
        .query_row(
            "SELECT remote_identity FROM remote_snapshots
             WHERE snapshot_id = ?1 ORDER BY remote_identity LIMIT 1",
            [&source_snapshot_id],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| StoreError::Corrupt("conflict source snapshot is missing".to_string()))?;
    if snapshot.remote_identity != expected_remote_identity {
        return Err(StoreError::InvalidQuery(
            "conflict resolution snapshot has a different remote identity".to_string(),
        ));
    }
    if !snapshot.complete_families.contains(&preview.object_type) {
        return Err(StoreError::InvalidQuery(
            "conflict resolution snapshot does not cover the complete object family".to_string(),
        ));
    }
    Ok(())
}

fn resolve_conflict_in_transaction(
    inner: &StoreInner,
    transaction: &Transaction<'_>,
    request: ConflictResolutionRequest,
    snapshot: &VerifiedSnapshot,
    now_unix_ms: i64,
) -> Result<ConflictResolutionOutcome, StoreError> {
    let active = active_conflict_sync(transaction, &request.edge_id)?
        .ok_or_else(|| StoreError::InvalidQuery("no active conflict for object".to_string()))?;
    if active.generation != request.expected_generation
        || active.base_digest != request.expected_base_digest
    {
        return Ok(ConflictResolutionOutcome::Stale {
            conflict_id: active.conflict_id,
            generation: active.generation,
        });
    }
    let (space_id, object_type): (String, String) = transaction
        .query_row(
            "SELECT space_id, object_type FROM canonical_objects WHERE edge_id = ?1",
            [&request.edge_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .ok_or_else(|| StoreError::ObjectNotFound(request.edge_id.clone()))?;
    if request.choice == ConflictChoice::Remote {
        if let Some(object) = snapshot.objects.get(&request.edge_id) {
            let canonical_space_id = canonical_space(&object.canonical)?;
            if object.object_type != object_type
                || !same_space(&space_id, &object.space_id)
                || !same_space(&space_id, canonical_space_id)
            {
                return Err(StoreError::InvalidQuery(
                    "remote conflict choice cannot change object type or Space".to_string(),
                ));
            }
        }
    }
    let current_candidates = conflict_candidates_sync(transaction, &active.conflict_id)?;
    let recorded_local = candidate_for_side(&current_candidates, "local")
        .ok_or_else(|| StoreError::Corrupt("conflict has no local candidate".to_string()))?;
    let recorded_remote = candidate_for_side(&current_candidates, "remote");
    let current_local = read_local_candidate(transaction, &request.edge_id)?;
    let base = read_base(transaction, &request.edge_id)?;
    let fresh_remote = conflict_resolution_remote_candidate(
        snapshot,
        &request.edge_id,
        &object_type,
        &current_local,
        &base,
        recorded_remote,
    );
    let remote_matches_recorded = remote_absence_matches_recorded(recorded_remote, &fresh_remote);
    let remote = if remote_matches_recorded {
        recorded_remote.cloned().unwrap_or(fresh_remote)
    } else {
        fresh_remote
    };
    if recorded_local != &current_local || !remote_matches_recorded {
        transaction.execute(
            "UPDATE conflicts SET state = 'superseded'
             WHERE conflict_id = ?1 AND state <> 'resolved'",
            [&active.conflict_id],
        )?;
        let replacement = persist_conflict(
            transaction,
            &request.edge_id,
            &base,
            &current_local,
            &RemoteCandidate::Known(remote),
            &snapshot.snapshot_id,
            now_unix_ms,
        )?;
        return Ok(ConflictResolutionOutcome::Stale {
            conflict_id: replacement.conflict_id,
            generation: replacement.generation,
        });
    }

    match request.choice {
        ConflictChoice::Local => {
            transaction.execute(
                "UPDATE conflicts SET state = 'resolution_pending', selected_side = 'local'
                 WHERE conflict_id = ?1 AND state = 'open'",
                [&active.conflict_id],
            )?;
            Ok(ConflictResolutionOutcome::PendingRemote)
        }
        ConflictChoice::Remote => {
            apply_remote_candidate(
                transaction,
                "",
                &snapshot.snapshot_id,
                &request.edge_id,
                &object_type,
                &remote,
                now_unix_ms,
            )?;
            transaction.execute(
                "UPDATE outbox SET state = 'cancelled', updated_at_unix_ms = ?2
                 WHERE edge_id = ?1 AND state IN ('pending', 'claimed')",
                params![request.edge_id, now_unix_ms],
            )?;
            let attempts = {
                let mut statement = transaction.prepare(
                    "SELECT attempt_id, run_id FROM sync_attempts
                     WHERE edge_id = ?1 AND state = 'conflict'",
                )?;
                let rows = statement.query_map([&request.edge_id], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?;
                rows.collect::<Result<Vec<_>, _>>()?
            };
            for (attempt_id, run_id) in attempts {
                transaction.execute(
                    "UPDATE sync_attempts SET state = 'cancelled', fencing_generation = ?2,
                        updated_at_unix_ms = ?3 WHERE attempt_id = ?1",
                    params![attempt_id, inner.process_generation, now_unix_ms],
                )?;
                append_transition(
                    transaction,
                    &attempt_id,
                    AttemptState::Cancelled,
                    Some(&active.conflict_id),
                    now_unix_ms,
                )?;
                transaction.execute(
                    "UPDATE sync_runs SET state = 'cancelled', fencing_generation = ?2,
                        updated_at_unix_ms = ?3 WHERE run_id = ?1",
                    params![run_id, inner.process_generation, now_unix_ms],
                )?;
                append_run_transition(
                    transaction,
                    &run_id,
                    "cancelled",
                    Some(&active.conflict_id),
                    now_unix_ms,
                )?;
            }
            transaction.execute(
                "UPDATE conflicts SET state = 'resolved', selected_side = 'remote'
                 WHERE conflict_id = ?1 AND state = 'open'",
                [&active.conflict_id],
            )?;
            Ok(ConflictResolutionOutcome::Resolved)
        }
    }
}

fn conflict_resolution_remote_candidate(
    snapshot: &VerifiedSnapshot,
    edge_id: &str,
    object_type: &str,
    local: &Candidate,
    base: &Candidate,
    recorded_remote: Option<&Candidate>,
) -> Candidate {
    match snapshot.objects.get(edge_id) {
        Some(object) => Candidate::Present {
            canonical_digest: object.canonical_digest.clone(),
            canonical: object.canonical.clone(),
        },
        None if snapshot.complete_families.contains(object_type) => deleted_candidate(local)
            .or_else(|| deleted_candidate(base))
            .or_else(|| recorded_remote.and_then(deleted_candidate))
            .unwrap_or(Candidate::Missing),
        None => Candidate::Missing,
    }
}

fn deleted_candidate(candidate: &Candidate) -> Option<Candidate> {
    match candidate {
        Candidate::Deleted { prior_digest, .. } => Some(Candidate::deleted(prior_digest)),
        Candidate::Missing | Candidate::Present { .. } => None,
    }
}

fn persist_conflict_resolution_receipt(
    transaction: &Transaction<'_>,
    preview: &ConflictResolutionPreview,
    snapshot: Option<&VerifiedSnapshot>,
    outcome: ConflictResolutionOutcome,
    now_unix_ms: i64,
) -> Result<ConflictResolutionReceipt, StoreError> {
    let snapshot_id = snapshot.map(|snapshot| snapshot.snapshot_id.clone());
    let snapshot_digest = snapshot.map(|snapshot| snapshot.digest.clone());
    let remote_identity = snapshot.map(|snapshot| snapshot.remote_identity.clone());
    let receipt_digest = sha256_hex(
        serde_json::to_string(&serde_json::json!({
            "version": 1,
            "preview_id": preview.preview_id,
            "preview_digest": preview.preview_digest,
            "conflict_id": preview.conflict_id,
            "conflict_generation": preview.conflict_generation,
            "base_digest": preview.base_digest,
            "choice": preview.choice,
            "proposed_result_digest": preview.proposed_result_digest,
            "snapshot_id": snapshot_id,
            "snapshot_digest": snapshot_digest,
            "remote_identity": remote_identity,
            "outcome": outcome,
            "applied_at_unix_ms": now_unix_ms,
        }))?
        .as_bytes(),
    );
    let receipt = ConflictResolutionReceipt {
        receipt_id: format!("conflict_receipt_{}", Uuid::new_v4().simple()),
        preview_id: preview.preview_id.clone(),
        conflict_id: preview.conflict_id.clone(),
        conflict_generation: preview.conflict_generation,
        base_digest: preview.base_digest.clone(),
        choice: preview.choice,
        proposed_result_digest: preview.proposed_result_digest.clone(),
        snapshot_id,
        snapshot_digest,
        remote_identity,
        outcome,
        receipt_digest,
        applied_at_unix_ms: now_unix_ms,
    };
    let (outcome, result_conflict_id, result_conflict_generation) = match &receipt.outcome {
        ConflictResolutionOutcome::PendingRemote => ("pending_remote", None, None),
        ConflictResolutionOutcome::Resolved => ("resolved", None, None),
        ConflictResolutionOutcome::Stale {
            conflict_id,
            generation,
        } => (
            "stale",
            Some(conflict_id.as_str()),
            Some(i64::try_from(*generation).map_err(|_| {
                StoreError::Corrupt("conflict generation exceeds SQLite range".to_string())
            })?),
        ),
    };
    transaction.execute(
        "INSERT INTO conflict_resolution_receipts(
            receipt_id, preview_id, conflict_id, conflict_generation, base_digest,
            selected_side, proposed_result_digest, remote_identity, snapshot_id,
            snapshot_digest, outcome, result_conflict_id, result_conflict_generation,
            receipt_digest, applied_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
        params![
            receipt.receipt_id,
            receipt.preview_id,
            receipt.conflict_id,
            receipt.conflict_generation,
            receipt.base_digest,
            receipt.choice.as_str(),
            receipt.proposed_result_digest,
            receipt.remote_identity,
            receipt.snapshot_id,
            receipt.snapshot_digest,
            outcome,
            result_conflict_id,
            result_conflict_generation,
            receipt.receipt_digest,
            receipt.applied_at_unix_ms,
        ],
    )?;
    Ok(receipt)
}

fn append_conflict_resolution_audit(
    transaction: &Transaction<'_>,
    target: &str,
    receipt: &ConflictResolutionReceipt,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    transaction.execute(
        "INSERT INTO operator_audit(
            action, target, allowed, detail_digest, occurred_at_unix_ms
         ) VALUES('apply_conflict_resolution', ?1, ?2, ?3, ?4)",
        params![
            target,
            i64::from(!matches!(
                receipt.outcome,
                ConflictResolutionOutcome::Stale { .. }
            )),
            receipt.receipt_digest,
            now_unix_ms,
        ],
    )?;
    Ok(())
}

fn same_space(local: &str, remote: &str) -> bool {
    let local = if local.is_empty() { "default" } else { local };
    let remote = if remote.is_empty() { "default" } else { remote };
    local == remote
}

fn parse_choice(value: &str) -> rusqlite::Result<ConflictChoice> {
    match value {
        "local" => Ok(ConflictChoice::Local),
        "remote" => Ok(ConflictChoice::Remote),
        other => Err(rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Text,
            format!("invalid conflict choice {other}").into(),
        )),
    }
}

fn parse_resolution_outcome(
    value: &str,
    result_conflict_id: Option<String>,
    result_generation: Option<i64>,
) -> rusqlite::Result<ConflictResolutionOutcome> {
    match value {
        "pending_remote" => Ok(ConflictResolutionOutcome::PendingRemote),
        "resolved" => Ok(ConflictResolutionOutcome::Resolved),
        "stale" => {
            let conflict_id = result_conflict_id.ok_or_else(|| {
                rusqlite::Error::FromSqlConversionFailure(
                    11,
                    rusqlite::types::Type::Null,
                    "stale conflict receipt is missing conflict id".into(),
                )
            })?;
            let generation = result_generation.ok_or_else(|| {
                rusqlite::Error::FromSqlConversionFailure(
                    12,
                    rusqlite::types::Type::Null,
                    "stale conflict receipt is missing generation".into(),
                )
            })?;
            Ok(ConflictResolutionOutcome::Stale {
                conflict_id,
                generation: u64::try_from(generation).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        12,
                        rusqlite::types::Type::Integer,
                        Box::new(error),
                    )
                })?,
            })
        }
        other => Err(rusqlite::Error::FromSqlConversionFailure(
            10,
            rusqlite::types::Type::Text,
            format!("invalid conflict resolution outcome {other}").into(),
        )),
    }
}

impl ConflictChoice {
    fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Remote => "remote",
        }
    }
}
