//! SQLite boundary for synchronization plans, attempts, observations, and conflicts.
//!
//! Network I/O remains in `crate::sync`; every method here completes one short,
//! fenced transaction before control returns to the remote-effect runner.
use crate::sync::state::AttemptState;
use crate::sync::state::SyncBacklog;
use rusqlite::OptionalExtension;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::sync::merge::RemoteCandidate;
use crate::sync::state::{
    ConflictApplyDecision, ConflictCandidateRecord, ConflictChoice, ConflictRecord,
    ConflictResolutionPreview, ConflictReview, ConflictReviewSummary, OutboxSyncStatus, OutboxWork,
    SyncAttempt, SyncPlan, SyncPolicy, VerifiedSnapshot,
};

use super::{Store, StoreError};

mod attempt;
mod conflict;
mod plan;

use attempt::*;
use conflict::*;
pub(super) use conflict::{active_conflict_sync, persist_conflict};
pub(super) use plan::apply_remote_candidate;
use plan::*;
pub(super) use plan::{begin_push_run_sync, read_base, read_local_candidate, upsert_sync_base};

impl Store {
    pub(crate) async fn rewrite_remote_payload(
        &self,
        remote_identity: &str,
        payload: Value,
    ) -> Result<Value, StoreError> {
        let remote_identity = remote_identity.to_string();
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let mut statement = connection.prepare(
                "SELECT edge_id, remote_id FROM remote_aliases
                 WHERE remote_identity = ?1",
            )?;
            let rows = statement.query_map([remote_identity], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            let aliases = rows.collect::<Result<BTreeMap<_, _>, _>>()?;
            Ok(rewrite_aliases(payload, &aliases))
        })
        .await
    }

    /// Gateway forwarding rewrites object references only, never authored text.
    pub(crate) async fn rewrite_gateway_arguments(
        &self,
        remote_identity: &str,
        arguments: Value,
    ) -> Result<Value, StoreError> {
        let references = self
            .rewrite_remote_payload(remote_identity, arguments.clone())
            .await?;
        Ok(reference_fields(arguments, references))
    }

    pub(crate) async fn begin_push_run(
        &self,
        remote_identity: &str,
        now_unix_ms: i64,
    ) -> Result<String, StoreError> {
        let remote_identity = remote_identity.to_string();
        self.run_blocking(move |inner| begin_push_run_sync(&inner, &remote_identity, now_unix_ms))
            .await
    }

    pub(crate) async fn begin_sync_run(
        &self,
        snapshot: Arc<VerifiedSnapshot>,
        now_unix_ms: i64,
    ) -> Result<SyncPlan, StoreError> {
        snapshot
            .validates()
            .map_err(|error| StoreError::Corrupt(error.to_string()))?;
        self.run_blocking(move |inner| begin_sync_run_sync(&inner, &snapshot, now_unix_ms))
            .await
    }

    pub(crate) async fn begin_cache_pull(
        &self,
        snapshot: Arc<VerifiedSnapshot>,
        now_unix_ms: i64,
        export_generation: u64,
    ) -> Result<SyncPlan, StoreError> {
        snapshot
            .validates()
            .map_err(|error| StoreError::Corrupt(error.to_string()))?;
        self.run_blocking(move |inner| {
            begin_cache_pull_sync(&inner, &snapshot, now_unix_ms, export_generation)
        })
        .await
    }

    pub(crate) async fn transition_sync_run(
        &self,
        run_id: &str,
        state: &str,
        detail: Option<&str>,
        now_unix_ms: i64,
    ) -> Result<(), StoreError> {
        let run_id = run_id.to_string();
        let state = state.to_string();
        let detail = detail.map(str::to_string);
        self.run_blocking(move |inner| {
            transition_sync_run_sync(&inner, &run_id, &state, detail.as_deref(), now_unix_ms)
        })
        .await
    }

    pub(crate) async fn apply_remote_decisions(
        &self,
        plan: &SyncPlan,
        now_unix_ms: i64,
    ) -> Result<usize, StoreError> {
        let plan = plan.clone();
        let applied = self
            .run_blocking(move |inner| apply_remote_decisions_sync(&inner, &plan, now_unix_ms))
            .await?;
        if applied > 0 {
            self.inner.notify_local_work();
        }
        Ok(applied)
    }

    pub(crate) async fn next_outbox_work(&self) -> Result<Option<OutboxWork>, StoreError> {
        self.run_blocking(move |inner| next_outbox_work_sync(&inner.connection()?))
            .await
    }

    pub(crate) async fn next_outbox_batch(
        &self,
        limit: usize,
    ) -> Result<Vec<OutboxWork>, StoreError> {
        self.run_blocking(move |inner| next_outbox_batch_sync(&inner.connection()?, limit))
            .await
    }

    pub(crate) async fn recoverable_sync_attempt(
        &self,
        now_unix_ms: i64,
    ) -> Result<Option<SyncAttempt>, StoreError> {
        self.run_blocking(move |inner| recoverable_sync_attempt_sync(&inner, now_unix_ms))
            .await
    }

    pub(crate) async fn recoverable_sync_attempts(
        &self,
        now_unix_ms: i64,
        limit: usize,
    ) -> Result<Vec<SyncAttempt>, StoreError> {
        self.run_blocking(move |inner| recoverable_sync_attempts_sync(&inner, now_unix_ms, limit))
            .await
    }

    /// Settles sync attempts that have been un-recoverable for longer than the
    /// stalled-attempt bound and releases their outbox intent back to `pending`.
    pub(crate) async fn expire_stalled_sync_attempts(
        &self,
        now_unix_ms: i64,
    ) -> Result<usize, StoreError> {
        self.run_blocking(move |inner| expire_stalled_sync_attempts_sync(&inner, now_unix_ms))
            .await
    }

    pub(crate) async fn begin_sync_attempt(
        &self,
        run_id: &str,
        work: &OutboxWork,
        policy: &SyncPolicy,
        now_unix_ms: i64,
    ) -> Result<SyncAttempt, StoreError> {
        let run_id = run_id.to_string();
        let work = work.clone();
        let policy = policy.clone();
        self.run_blocking(move |inner| {
            begin_sync_attempt_sync(&inner, &run_id, &work, &policy, now_unix_ms)
        })
        .await
    }

    pub(crate) async fn mark_sync_effect_observed(
        &self,
        attempt_id: &str,
        effect_token: &str,
        now_unix_ms: i64,
    ) -> Result<(), StoreError> {
        let attempt_id = attempt_id.to_string();
        let effect_token = effect_token.to_string();
        self.run_blocking(move |inner| {
            transition_attempt_sync(
                &inner,
                &attempt_id,
                &[
                    AttemptState::IntentPersisted,
                    AttemptState::AwaitingSnapshot,
                ],
                AttemptState::EffectObserved,
                Some(&effect_token),
                None,
                None,
                now_unix_ms,
            )
        })
        .await
    }

    pub(crate) async fn mark_sync_awaiting_snapshot(
        &self,
        attempt_id: &str,
        now_unix_ms: i64,
    ) -> Result<(), StoreError> {
        let attempt_id = attempt_id.to_string();
        self.run_blocking(move |inner| {
            transition_attempt_sync(
                &inner,
                &attempt_id,
                &[AttemptState::IntentPersisted],
                AttemptState::AwaitingSnapshot,
                None,
                None,
                None,
                now_unix_ms,
            )
        })
        .await
    }

    pub(crate) async fn mark_sync_checkpointed(
        &self,
        attempt_id: &str,
        checkpoint: &str,
        now_unix_ms: i64,
    ) -> Result<(), StoreError> {
        let attempt_id = attempt_id.to_string();
        let checkpoint = checkpoint.to_string();
        self.run_blocking(move |inner| {
            transition_attempt_sync(
                &inner,
                &attempt_id,
                &[
                    AttemptState::IntentPersisted,
                    AttemptState::EffectObserved,
                    AttemptState::AwaitingSnapshot,
                ],
                AttemptState::Checkpointed,
                None,
                Some(&checkpoint),
                None,
                now_unix_ms,
            )
        })
        .await
    }

    pub(crate) async fn record_sync_observation(
        &self,
        attempt_id: &str,
        snapshot: &VerifiedSnapshot,
        now_unix_ms: i64,
    ) -> Result<bool, StoreError> {
        let attempt_id = attempt_id.to_string();
        let snapshot = snapshot.clone();
        self.run_blocking(move |inner| {
            record_sync_observation_sync(&inner, &attempt_id, &snapshot, now_unix_ms)
        })
        .await
    }

    pub(crate) async fn complete_acknowledged_non_retry(
        &self,
        attempt_id: &str,
        now_unix_ms: i64,
    ) -> Result<(), StoreError> {
        let attempt_id = attempt_id.to_string();
        self.run_blocking(move |inner| {
            complete_acknowledged_non_retry_sync(&inner, &attempt_id, now_unix_ms)
        })
        .await
    }

    pub(crate) async fn mark_sync_conflict(
        &self,
        attempt: &SyncAttempt,
        remote: RemoteCandidate,
        snapshot_id: &str,
        now_unix_ms: i64,
    ) -> Result<ConflictRecord, StoreError> {
        let attempt = attempt.clone();
        let snapshot_id = snapshot_id.to_string();
        self.run_blocking(move |inner| {
            mark_sync_conflict_sync(&inner, &attempt, remote, &snapshot_id, now_unix_ms)
        })
        .await
    }

    pub async fn outbox_sync_status(
        &self,
        outbox_id: &str,
    ) -> Result<Option<OutboxSyncStatus>, StoreError> {
        let outbox_id = outbox_id.to_string();
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            connection
                .query_row(
                    "SELECT outbox_id, state, first_observation_snapshot,
                        second_observation_snapshot
                     FROM sync_attempts WHERE outbox_id = ?1",
                    [&outbox_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, Option<String>>(2)?,
                            row.get::<_, Option<String>>(3)?,
                        ))
                    },
                )
                .optional()?
                .map(|(outbox_id, state, first, second)| {
                    Ok(OutboxSyncStatus {
                        outbox_id,
                        state: parse_attempt_state(&state)?,
                        first_observation_snapshot: first,
                        second_observation_snapshot: second,
                    })
                })
                .transpose()
        })
        .await
    }

    pub async fn active_conflict(
        &self,
        edge_id: &str,
    ) -> Result<Option<ConflictRecord>, StoreError> {
        let edge_id = edge_id.to_string();
        self.run_blocking(move |inner| active_conflict_sync(&inner.connection()?, &edge_id))
            .await
    }

    pub async fn conflict_candidates(
        &self,
        conflict_id: &str,
    ) -> Result<Vec<ConflictCandidateRecord>, StoreError> {
        let conflict_id = conflict_id.to_string();
        self.run_blocking(move |inner| conflict_candidates_sync(&inner.connection()?, &conflict_id))
            .await
    }

    pub(crate) async fn list_conflict_reviews(
        &self,
        limit: usize,
    ) -> Result<Vec<ConflictReviewSummary>, StoreError> {
        if limit == 0 || limit > 100 {
            return Err(StoreError::InvalidQuery(
                "conflict review limit must be between 1 and 100".to_string(),
            ));
        }
        self.run_blocking(move |inner| list_conflict_reviews_sync(&inner.connection()?, limit))
            .await
    }

    pub(crate) async fn conflict_review(
        &self,
        conflict_id: &str,
    ) -> Result<ConflictReview, StoreError> {
        let conflict_id = conflict_id.to_string();
        self.run_blocking(move |inner| conflict_review_sync(&inner.connection()?, &conflict_id))
            .await
    }

    pub(crate) async fn prepare_conflict_preview(
        &self,
        conflict_id: &str,
        choice: ConflictChoice,
        target: &str,
        now_unix_ms: i64,
    ) -> Result<ConflictResolutionPreview, StoreError> {
        let conflict_id = conflict_id.to_string();
        let target = target.to_string();
        self.run_blocking(move |inner| {
            prepare_conflict_preview_sync(&inner, &conflict_id, choice, &target, now_unix_ms)
        })
        .await
    }

    pub(crate) async fn preflight_conflict_preview(
        &self,
        preview_id: &str,
        target: &str,
        now_unix_ms: i64,
    ) -> Result<Option<ConflictApplyDecision>, StoreError> {
        let preview_id = preview_id.to_string();
        let target = target.to_string();
        self.run_blocking(move |inner| {
            preflight_conflict_preview_sync(&inner, &preview_id, &target, now_unix_ms)
        })
        .await
    }

    pub(crate) async fn apply_conflict_preview(
        &self,
        preview_id: &str,
        target: &str,
        snapshot: VerifiedSnapshot,
        now_unix_ms: i64,
    ) -> Result<ConflictApplyDecision, StoreError> {
        snapshot
            .validates()
            .map_err(|error| StoreError::Corrupt(error.to_string()))?;
        let preview_id = preview_id.to_string();
        let target = target.to_string();
        self.run_blocking(move |inner| {
            apply_conflict_preview_sync(&inner, &preview_id, &target, snapshot, now_unix_ms)
        })
        .await
    }

    pub async fn sync_run_states(&self, run_id: &str) -> Result<Vec<String>, StoreError> {
        let run_id = run_id.to_string();
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let mut statement = connection.prepare(
                "SELECT state FROM sync_run_transitions
                 WHERE run_id = ?1 ORDER BY transition_id",
            )?;
            let rows = statement.query_map([run_id], |row| row.get::<_, String>(0))?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(StoreError::from)
        })
        .await
    }

    pub async fn sync_backlog(&self, now_unix_ms: i64) -> Result<SyncBacklog, StoreError> {
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let (pending, oldest): (u64, Option<i64>) = connection.query_row(
                "SELECT COUNT(*), MIN(created_at_unix_ms) FROM outbox
                 WHERE state IN ('pending', 'claimed')",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let oldest_age_ms = oldest
                .map(|created| now_unix_ms.saturating_sub(created))
                .unwrap_or(0);
            Ok(SyncBacklog {
                pending,
                oldest_age_ms: u64::try_from(oldest_age_ms).unwrap_or(0),
            })
        })
        .await
    }
}

fn rewrite_aliases(value: Value, aliases: &BTreeMap<String, String>) -> Value {
    match value {
        Value::String(value) => aliases
            .get(&value)
            .cloned()
            .map_or(Value::String(value), Value::String),
        Value::Array(values) => Value::Array(
            values
                .into_iter()
                .map(|value| rewrite_aliases(value, aliases))
                .collect(),
        ),
        Value::Object(values) => Value::Object(
            values
                .into_iter()
                .map(|(key, value)| (key, rewrite_aliases(value, aliases)))
                .collect(),
        ),
        value => value,
    }
}

fn reference_fields(mut original: Value, rewritten: Value) -> Value {
    if let (Some(fields), Some(rewritten)) = (original.as_object_mut(), rewritten.as_object()) {
        for (key, value) in fields {
            if matches!(key.as_str(), "space_id" | "agent_id" | "host_agent_id") {
                continue;
            }
            if key == "id" || key.ends_with("_id") || key.ends_with("_ids") {
                *value = rewritten[key].clone();
            } else if value.is_object() {
                *value = reference_fields(value.take(), rewritten[key].clone());
            }
        }
    }
    original
}
