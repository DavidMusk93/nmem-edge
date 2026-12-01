use std::collections::BTreeSet;

use rusqlite::{params_from_iter, Connection, OptionalExtension};
use serde::Serialize;

use super::{sha256_hex, Store, StoreError, StoreInner};

const RECENT_OPERATION_LIMIT: usize = 24;
const MAX_EVIDENCE_ID_BYTES: usize = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteConvergenceState {
    Queued,
    Attempting,
    Observed,
    Verified,
    Conflicted,
    Stalled,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct LocalDurabilityClock {
    pub state: &'static str,
    pub generation: u64,
    pub committed_at_unix_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RemoteConvergenceClock {
    pub state: RemoteConvergenceState,
    pub outbox_state: String,
    pub attempt_id: Option<String>,
    pub attempt_state: Option<String>,
    pub checkpoint: Option<String>,
    pub observed_snapshot: Option<String>,
    pub verified_snapshot: Option<String>,
    pub updated_at_unix_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct MutationStatus {
    pub operation_id: String,
    pub operation: String,
    pub local: LocalDurabilityClock,
    pub remote: RemoteConvergenceClock,
}

impl Store {
    pub async fn mutation_status(
        &self,
        operation_id: &str,
        principal_id: &str,
        allowed_spaces: &BTreeSet<String>,
    ) -> Result<Option<MutationStatus>, StoreError> {
        if operation_id.trim().is_empty() || principal_id.trim().is_empty() {
            return Err(StoreError::InvalidQuery(
                "operation and principal ids must be non-empty".to_string(),
            ));
        }
        if allowed_spaces.is_empty() {
            return Ok(None);
        }
        let operation_id = operation_id.to_string();
        let principal_id = principal_id.to_string();
        let allowed_spaces = allowed_spaces.clone();
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let owner = connection
                .query_row(
                    "SELECT principal_id, space_id
                     FROM operations WHERE operation_id = ?1",
                    [&operation_id],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
                .optional()?;
            let Some((owner_principal, owner_space)) = owner else {
                return Ok(None);
            };
            if owner_principal != principal_id || !allowed_spaces.contains(&owner_space) {
                return Ok(None);
            }
            mutation_status_sync(&connection, &operation_id)
        })
        .await
    }

    pub async fn recent_mutation_statuses(
        &self,
        principal_id: &str,
        allowed_spaces: &BTreeSet<String>,
        limit: usize,
    ) -> Result<Vec<MutationStatus>, StoreError> {
        if principal_id.trim().is_empty() {
            return Err(StoreError::InvalidQuery(
                "principal id must be non-empty".to_string(),
            ));
        }
        if allowed_spaces.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let principal_id = principal_id.to_string();
        let allowed_spaces = allowed_spaces.clone();
        let limit = limit.min(RECENT_OPERATION_LIMIT);
        self.run_blocking(move |inner| {
            recent_mutation_statuses_sync(&inner, &principal_id, &allowed_spaces, limit)
        })
        .await
    }
}

type StatusRow = (
    String,
    String,
    i64,
    i64,
    String,
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<i64>,
    bool,
);

pub(super) fn mutation_status_sync(
    connection: &Connection,
    operation_id: &str,
) -> Result<Option<MutationStatus>, StoreError> {
    let row = connection
        .query_row(
            "SELECT operation.operation_id, operation.operation,
                    event.generation, receipt.committed_at_unix_ms,
                    outbox.state, outbox.updated_at_unix_ms,
                    attempt.attempt_id, attempt.state, attempt.policy_mode,
                    attempt.checkpoint,
                    attempt.first_observation_snapshot,
                    attempt.second_observation_snapshot,
                    attempt.updated_at_unix_ms,
                    EXISTS(
                        SELECT 1 FROM conflicts
                        WHERE conflicts.edge_id = outbox.edge_id
	                          AND conflicts.state IN ('open', 'resolution_pending')
                    )
             FROM operations AS operation
             JOIN receipts AS receipt
               ON receipt.receipt_id = operation.receipt_id
             JOIN operation_events AS event
               ON event.event_id = receipt.event_id
             JOIN outbox ON outbox.event_id = event.event_id
             LEFT JOIN sync_attempts AS attempt
               ON attempt.outbox_id = outbox.outbox_id
             WHERE operation.operation_id = ?1",
            [operation_id],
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
                    row.get(9)?,
                    row.get(10)?,
                    row.get(11)?,
                    row.get(12)?,
                    row.get(13)?,
                ))
            },
        )
        .optional()?;
    row.map(status_from_row).transpose()
}

pub(super) fn queued_mutation_status(
    operation_id: String,
    operation: String,
    generation: u64,
    committed_at_unix_ms: i64,
) -> MutationStatus {
    MutationStatus {
        operation_id,
        operation,
        local: LocalDurabilityClock {
            state: "committed",
            generation,
            committed_at_unix_ms,
        },
        remote: RemoteConvergenceClock {
            state: RemoteConvergenceState::Queued,
            outbox_state: "pending".to_string(),
            attempt_id: None,
            attempt_state: None,
            checkpoint: None,
            observed_snapshot: None,
            verified_snapshot: None,
            updated_at_unix_ms: committed_at_unix_ms,
        },
    }
}

fn recent_mutation_statuses_sync(
    inner: &StoreInner,
    principal_id: &str,
    allowed_spaces: &BTreeSet<String>,
    limit: usize,
) -> Result<Vec<MutationStatus>, StoreError> {
    let connection = inner.connection()?;
    let placeholders = (2..allowed_spaces.len() + 2)
        .map(|index| format!("?{index}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT operation_id
         FROM operations
         WHERE principal_id = ?1 AND space_id IN ({placeholders})
         ORDER BY created_at_unix_ms DESC, operation_id DESC
         LIMIT {limit}"
    );
    let parameters = std::iter::once(principal_id.to_string())
        .chain(allowed_spaces.iter().cloned())
        .collect::<Vec<_>>();
    let mut statement = connection.prepare(&sql)?;
    let operation_ids = statement
        .query_map(params_from_iter(parameters.iter()), |row| {
            row.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    operation_ids
        .into_iter()
        .map(|operation_id| {
            mutation_status_sync(&connection, &operation_id)?.ok_or_else(|| {
                StoreError::Corrupt(format!(
                    "operation {operation_id} lost its durability evidence"
                ))
            })
        })
        .collect()
}

fn status_from_row(row: StatusRow) -> Result<MutationStatus, StoreError> {
    let (
        operation_id,
        operation,
        generation,
        committed_at_unix_ms,
        outbox_state,
        outbox_updated_at_unix_ms,
        attempt_id,
        attempt_state,
        policy_mode,
        checkpoint,
        observed_snapshot,
        verified_snapshot,
        attempt_updated_at_unix_ms,
        active_conflict,
    ) = row;
    let state = remote_state(
        &outbox_state,
        attempt_state.as_deref(),
        policy_mode.as_deref(),
        checkpoint.as_deref(),
        observed_snapshot.as_deref(),
        verified_snapshot.as_deref(),
        active_conflict,
    )?;
    Ok(MutationStatus {
        operation_id,
        operation,
        local: LocalDurabilityClock {
            state: "committed",
            generation: u64::try_from(generation)
                .map_err(|_| StoreError::Corrupt("negative mutation generation".to_string()))?,
            committed_at_unix_ms,
        },
        remote: RemoteConvergenceClock {
            state,
            outbox_state,
            attempt_id: bounded_evidence(attempt_id),
            attempt_state,
            checkpoint: bounded_evidence(checkpoint),
            observed_snapshot: bounded_evidence(observed_snapshot),
            verified_snapshot: bounded_evidence(verified_snapshot),
            updated_at_unix_ms: attempt_updated_at_unix_ms.unwrap_or(outbox_updated_at_unix_ms),
        },
    })
}

fn bounded_evidence(value: Option<String>) -> Option<String> {
    value.map(|value| {
        if value.len() <= MAX_EVIDENCE_ID_BYTES && !value.chars().any(char::is_control) {
            value
        } else {
            format!("sha256:{}", sha256_hex(value.as_bytes()))
        }
    })
}

fn remote_state(
    outbox_state: &str,
    attempt_state: Option<&str>,
    policy_mode: Option<&str>,
    checkpoint: Option<&str>,
    observed_snapshot: Option<&str>,
    verified_snapshot: Option<&str>,
    active_conflict: bool,
) -> Result<RemoteConvergenceState, StoreError> {
    let state = match attempt_state {
        Some("intent_persisted" | "awaiting_snapshot") => RemoteConvergenceState::Attempting,
        Some("effect_observed" | "checkpointed" | "observed_once") => {
            RemoteConvergenceState::Observed
        }
        Some("verified")
            if policy_mode == Some("exact")
                && outbox_state == "applied"
                && checkpoint.is_some()
                && observed_snapshot.is_some()
                && verified_snapshot.is_some()
                && observed_snapshot != verified_snapshot =>
        {
            RemoteConvergenceState::Verified
        }
        Some("verified")
            if policy_mode == Some("non_retry")
                && outbox_state == "applied"
                && checkpoint.is_some() =>
        {
            RemoteConvergenceState::Observed
        }
        Some("verified")
            if policy_mode == Some("exact")
                && outbox_state == "applied"
                && checkpoint.is_some()
                && observed_snapshot.is_none()
                && verified_snapshot.is_none() =>
        {
            RemoteConvergenceState::Observed
        }
        Some("verified") => {
            return Err(StoreError::Corrupt(
                "verified sync attempt has incomplete convergence evidence".to_string(),
            ))
        }
        Some("conflict") => RemoteConvergenceState::Conflicted,
        Some("cancelled") if outbox_state == "pending" => RemoteConvergenceState::Stalled,
        Some("cancelled") => RemoteConvergenceState::Conflicted,
        Some(other) => {
            return Err(StoreError::Corrupt(format!(
                "unknown sync attempt state {other}"
            )))
        }
        None if active_conflict || outbox_state == "cancelled" => {
            RemoteConvergenceState::Conflicted
        }
        None if outbox_state == "claimed" => RemoteConvergenceState::Attempting,
        None if outbox_state == "pending" => RemoteConvergenceState::Queued,
        None if outbox_state == "applied" => RemoteConvergenceState::Observed,
        None => {
            return Err(StoreError::Corrupt(format!(
                "unknown outbox state {outbox_state}"
            )))
        }
    };
    Ok(state)
}

#[cfg(test)]
mod tests {
    use super::{remote_state, RemoteConvergenceState};

    #[test]
    fn acknowledged_exact_attempt_without_snapshots_remains_observed() {
        let state = remote_state(
            "applied",
            Some("verified"),
            Some("exact"),
            Some("checkpoint"),
            None,
            None,
            false,
        )
        .unwrap();

        assert_eq!(state, RemoteConvergenceState::Observed);
    }
}
