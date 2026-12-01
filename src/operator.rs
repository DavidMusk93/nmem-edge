//! Target-bound rollback checks for the owner-only local CLI.
//!
//! A post-write rollback requires a recent persisted two-snapshot convergence
//! proof for every edge-owned production write.
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::store::{ActivationAttestation, Store, StoreError};
use crate::sync::state::{
    ConflictApplyDecision, ConflictChoice, ConflictResolutionPreview, ConflictReview,
    ConflictReviewSummary,
};
use crate::sync::transport::TransportPool;
use crate::sync::{Reconciler, RemoteReplica, SyncError};

pub const PRODUCTION_TARGET: &str = "nmem-edge@127.0.0.1:14242";
pub(crate) const MAX_CONVERGENCE_AGE_MS: i64 = 60_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ActivationRequest {
    pub target: String,
    pub confirmation: String,
    pub remote_identity: String,
    pub source_database: PathBuf,
    pub source_identity_digest: String,
    pub source_high_water: i64,
    pub row_state_digest: String,
    pub remote_writes_enabled: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ActivationDecision {
    pub allowed: bool,
    pub target: String,
    pub blockers: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteWriteRequest {
    pub target: String,
    pub confirmation: String,
    pub remote_identity: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RemoteWriteDecision {
    pub allowed: bool,
    pub target: String,
    pub remote_identity: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RollbackPhase {
    PreWrite,
    PostWrite,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RollbackRequest {
    pub phase: RollbackPhase,
    pub target: String,
    pub confirmation: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RollbackDecision {
    pub allowed: bool,
    pub phase: RollbackPhase,
    pub target: String,
    pub production_start_generation: u64,
    pub production_write_generation: u64,
    pub remote_converged_generation: u64,
    pub blockers: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConflictPreviewRequest {
    pub conflict_id: String,
    pub choice: ConflictChoice,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConflictApplyRequest {
    pub target: String,
    pub confirmation: String,
    pub preview_id: String,
    pub preview_confirmation: String,
}

#[derive(Debug, Error)]
pub enum OperatorError {
    #[error("operator confirmation must exactly match target {target}")]
    ConfirmationMismatch { target: String },
    #[error("rollback target must contain 1..=256 bytes")]
    InvalidTarget,
    #[error("activation attestation is malformed: {0}")]
    InvalidAttestation(String),
    #[error("conflict preview confirmation must exactly match preview {preview_id}")]
    PreviewConfirmationMismatch { preview_id: String },
    #[error("conflict operator identifier must contain 1..=256 bytes")]
    InvalidConflictIdentifier,
    #[error("no remote transport could provide a fresh conflict snapshot")]
    RemoteUnavailable,
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Sync(#[from] SyncError),
}

#[derive(Clone)]
pub struct ActivationGate {
    store: Store,
}

impl ActivationGate {
    pub fn new(store: Store) -> Self {
        Self { store }
    }

    pub async fn authorize(
        &self,
        request: ActivationRequest,
    ) -> Result<ActivationDecision, OperatorError> {
        if request.target != PRODUCTION_TARGET {
            return Err(OperatorError::InvalidTarget);
        }
        if request.confirmation != request.target {
            return Err(OperatorError::ConfirmationMismatch {
                target: request.target,
            });
        }
        for (name, digest) in [
            ("source identity", request.source_identity_digest.as_str()),
            ("row state", request.row_state_digest.as_str()),
        ] {
            if digest.len() != 64
                || !digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            {
                return Err(OperatorError::InvalidAttestation(format!(
                    "{name} digest must be lowercase SHA-256"
                )));
            }
        }
        if request.source_high_water < 0
            || request.remote_identity.is_empty()
            || request.remote_identity.len() > 200
        {
            return Err(OperatorError::InvalidAttestation(
                "high-water mark or remote identity is invalid".to_string(),
            ));
        }
        let observed = self
            .store
            .inspect_python_spool_source(request.source_database)
            .await?;
        let source_current = observed.source_identity_digest == request.source_identity_digest
            && observed.source_high_water == request.source_high_water
            && observed.row_state_digest == request.row_state_digest;
        let allowed = self
            .store
            .authorize_activation(ActivationAttestation {
                target: request.target.clone(),
                remote_identity: request.remote_identity,
                source_identity_digest: request.source_identity_digest,
                source_high_water: request.source_high_water,
                row_state_digest: request.row_state_digest,
                source_current,
                remote_writes_enabled: request.remote_writes_enabled,
                now_unix_ms: now_unix_ms(),
            })
            .await?;
        Ok(ActivationDecision {
            allowed,
            target: request.target,
            blockers: if allowed {
                Vec::new()
            } else if !source_current {
                vec!["final_spool_source_changed".to_string()]
            } else {
                vec!["final_spool_attestation_mismatch".to_string()]
            },
        })
    }
}

#[derive(Clone)]
pub struct RemoteWriteGate {
    store: Store,
}

impl RemoteWriteGate {
    pub fn new(store: Store) -> Self {
        Self { store }
    }

    pub async fn authorize(
        &self,
        request: RemoteWriteRequest,
    ) -> Result<RemoteWriteDecision, OperatorError> {
        if request.target != PRODUCTION_TARGET || request.remote_identity.is_empty() {
            return Err(OperatorError::InvalidTarget);
        }
        if request.confirmation != request.target {
            return Err(OperatorError::ConfirmationMismatch {
                target: request.target,
            });
        }
        let allowed = self
            .store
            .authorize_remote_writes(&request.target, &request.remote_identity, now_unix_ms())
            .await?;
        Ok(RemoteWriteDecision {
            allowed,
            target: request.target,
            remote_identity: request.remote_identity,
        })
    }
}

#[derive(Clone)]
pub struct RollbackGate {
    store: Store,
}

impl RollbackGate {
    pub fn new(store: Store) -> Self {
        Self { store }
    }

    pub async fn evaluate(
        &self,
        request: RollbackRequest,
    ) -> Result<RollbackDecision, OperatorError> {
        if request.target != PRODUCTION_TARGET {
            return Err(OperatorError::InvalidTarget);
        }
        if request.confirmation != request.target {
            return Err(OperatorError::ConfirmationMismatch {
                target: request.target,
            });
        }
        let state = self.store.rollback_state().await?;
        let now = now_unix_ms();
        let mut blockers = Vec::new();
        match request.phase {
            RollbackPhase::PreWrite => {
                if state.production_write_generation != 0 {
                    blockers.push("edge_production_write_seen".to_string());
                }
            }
            RollbackPhase::PostWrite => {
                if state.pending_outbox != 0 {
                    blockers.push("pending_outbox".to_string());
                }
                if state.uncertain_attempts != 0 {
                    blockers.push("uncertain_sync_attempt".to_string());
                }
                if state.unresolved_conflicts != 0 {
                    blockers.push("unresolved_conflict".to_string());
                }
                if state.remote_converged_generation < state.production_write_generation {
                    blockers.push("unverified_convergence".to_string());
                }
                if state.remote_converged_at_unix_ms <= 0
                    || now.saturating_sub(state.remote_converged_at_unix_ms)
                        > MAX_CONVERGENCE_AGE_MS
                {
                    blockers.push("remote_evidence_stale".to_string());
                }
            }
        }
        let allowed = blockers.is_empty();
        let detail = format!(
            "phase={:?};start={};production={};converged={};pending={};uncertain={};conflicts={};converged_at={};blockers={}",
            request.phase,
            state.production_start_generation,
            state.production_write_generation,
            state.remote_converged_generation,
            state.pending_outbox,
            state.uncertain_attempts,
            state.unresolved_conflicts,
            state.remote_converged_at_unix_ms,
            blockers.join(","),
        );
        self.store
            .record_operator_decision("rollback_check", &request.target, allowed, &detail, now)
            .await?;
        Ok(RollbackDecision {
            allowed,
            phase: request.phase,
            target: request.target,
            production_start_generation: state.production_start_generation,
            production_write_generation: state.production_write_generation,
            remote_converged_generation: state.remote_converged_generation,
            blockers,
        })
    }
}

#[derive(Clone)]
pub struct ConflictReviewGate {
    store: Store,
}

impl ConflictReviewGate {
    pub fn new(store: Store) -> Self {
        Self { store }
    }

    pub async fn list(&self, limit: usize) -> Result<Vec<ConflictReviewSummary>, OperatorError> {
        Ok(self.store.list_conflict_reviews(limit).await?)
    }

    pub async fn review(&self, conflict_id: &str) -> Result<ConflictReview, OperatorError> {
        validate_identifier(conflict_id)?;
        Ok(self.store.conflict_review(conflict_id).await?)
    }

    pub async fn preview(
        &self,
        request: ConflictPreviewRequest,
    ) -> Result<ConflictResolutionPreview, OperatorError> {
        validate_identifier(&request.conflict_id)?;
        Ok(self
            .store
            .prepare_conflict_preview(
                &request.conflict_id,
                request.choice,
                PRODUCTION_TARGET,
                now_unix_ms(),
            )
            .await?)
    }

    pub async fn preflight(
        &self,
        request: &ConflictApplyRequest,
    ) -> Result<Option<ConflictApplyDecision>, OperatorError> {
        validate_conflict_apply_request(request)?;
        Ok(self
            .store
            .preflight_conflict_preview(&request.preview_id, PRODUCTION_TARGET, now_unix_ms())
            .await?)
    }

    pub async fn apply<R>(
        &self,
        request: ConflictApplyRequest,
        remote: R,
        transports: TransportPool,
    ) -> Result<ConflictApplyDecision, OperatorError>
    where
        R: RemoteReplica + 'static,
    {
        if let Some(decision) = self.preflight(&request).await? {
            return Ok(decision);
        }
        let now = now_unix_ms();
        let mut snapshot_reader = Reconciler::new(self.store.clone(), remote, transports);
        let snapshot = snapshot_reader
            .fetch_verified_snapshot(now)
            .await?
            .ok_or(OperatorError::RemoteUnavailable)?;
        Ok(self
            .store
            .apply_conflict_preview(&request.preview_id, PRODUCTION_TARGET, snapshot, now)
            .await?)
    }
}

fn validate_conflict_apply_request(request: &ConflictApplyRequest) -> Result<(), OperatorError> {
    if request.target != PRODUCTION_TARGET {
        return Err(OperatorError::InvalidTarget);
    }
    if request.confirmation != request.target {
        return Err(OperatorError::ConfirmationMismatch {
            target: request.target.clone(),
        });
    }
    validate_identifier(&request.preview_id)?;
    if request.preview_confirmation != request.preview_id {
        return Err(OperatorError::PreviewConfirmationMismatch {
            preview_id: request.preview_id.clone(),
        });
    }
    Ok(())
}

fn validate_identifier(value: &str) -> Result<(), OperatorError> {
    if value.is_empty() || value.len() > 256 {
        Err(OperatorError::InvalidConflictIdentifier)
    } else {
        Ok(())
    }
}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or_default()
}
