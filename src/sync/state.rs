use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::contract::{remote_effect_matrix, RemoteVerification};

use super::merge::{canonicalize_json, sha256_hex};
use super::transport::TransportKind;

#[derive(Debug, Error)]
pub enum SyncStateError {
    #[error("snapshot field {0} must not be empty")]
    EmptySnapshotField(&'static str),
    #[error("snapshot object key {key} does not match edge id {edge_id}")]
    SnapshotKeyMismatch { key: String, edge_id: String },
    #[error("canonical snapshot object must be a JSON object")]
    InvalidCanonicalObject,
    #[error("no remote-effect policy for {0}")]
    MissingPolicy(String),
    #[error("mem_fs synchronization requires a write or rm command")]
    InvalidMemFsAction,
    #[error("JSON operation failed: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotObject {
    pub edge_id: String,
    pub remote_id: Option<String>,
    pub space_id: String,
    pub object_type: String,
    pub canonical: Value,
    pub canonical_digest: String,
}

impl SnapshotObject {
    pub fn new(
        edge_id: impl Into<String>,
        remote_id: Option<String>,
        space_id: impl Into<String>,
        object_type: impl Into<String>,
        canonical: Value,
    ) -> Result<Self, SyncStateError> {
        if !canonical.is_object() {
            return Err(SyncStateError::InvalidCanonicalObject);
        }
        let canonical = canonicalize_json(canonical);
        let canonical_digest = sha256_hex(&serde_json::to_vec(&canonical)?);
        let object = Self {
            edge_id: edge_id.into(),
            remote_id,
            space_id: space_id.into(),
            object_type: object_type.into(),
            canonical,
            canonical_digest,
        };
        for (name, value) in [
            ("edge_id", object.edge_id.as_str()),
            ("space_id", object.space_id.as_str()),
            ("object_type", object.object_type.as_str()),
        ] {
            if value.trim().is_empty() {
                return Err(SyncStateError::EmptySnapshotField(name));
            }
        }
        Ok(object)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotResourceStats {
    pub compressed_bytes: u64,
    pub uncompressed_bytes: u64,
    pub parse_duration_ms: u64,
}

impl SnapshotResourceStats {
    pub fn empty() -> Self {
        Self {
            compressed_bytes: 0,
            uncompressed_bytes: 0,
            parse_duration_ms: 0,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct VerifiedSnapshot {
    pub snapshot_id: String,
    pub remote_identity: String,
    pub checkpoint: Option<String>,
    pub complete_families: BTreeSet<String>,
    pub objects: BTreeMap<String, SnapshotObject>,
    pub observed_at_unix_ms: i64,
    pub digest: String,
    pub resource_stats: SnapshotResourceStats,
}

impl VerifiedSnapshot {
    pub fn new(
        snapshot_id: impl Into<String>,
        remote_identity: impl Into<String>,
        checkpoint: Option<String>,
        complete_families: BTreeSet<String>,
        objects: BTreeMap<String, SnapshotObject>,
        observed_at_unix_ms: i64,
    ) -> Result<Self, SyncStateError> {
        let mut snapshot = Self {
            snapshot_id: snapshot_id.into(),
            remote_identity: remote_identity.into(),
            checkpoint,
            complete_families,
            objects,
            observed_at_unix_ms,
            digest: String::new(),
            resource_stats: SnapshotResourceStats::empty(),
        };
        if snapshot.snapshot_id.trim().is_empty() {
            return Err(SyncStateError::EmptySnapshotField("snapshot_id"));
        }
        if snapshot.remote_identity.trim().is_empty() {
            return Err(SyncStateError::EmptySnapshotField("remote_identity"));
        }
        for (key, object) in &snapshot.objects {
            if key != &object.edge_id {
                return Err(SyncStateError::SnapshotKeyMismatch {
                    key: key.clone(),
                    edge_id: object.edge_id.clone(),
                });
            }
        }
        snapshot.digest = snapshot.recompute_digest()?;
        Ok(snapshot)
    }

    pub fn recompute_digest(&self) -> Result<String, SyncStateError> {
        let canonical = canonicalize_json(json!({
            "checkpoint": self.checkpoint,
            "complete_families": self.complete_families,
            "objects": self.objects,
            "remote_identity": self.remote_identity,
            "snapshot_id": self.snapshot_id,
        }));
        Ok(sha256_hex(&serde_json::to_vec(&canonical)?))
    }

    pub fn validates(&self) -> Result<(), SyncStateError> {
        if self.recompute_digest()? != self.digest {
            return Err(SyncStateError::InvalidCanonicalObject);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SyncPolicyMode {
    Exact {
        presence_predicate: &'static str,
        absence_predicate: &'static str,
    },
    ConflictPreservingNonRetry {
        reason: &'static str,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SyncPolicy {
    pub operation: String,
    pub logical_identity: &'static str,
    pub export_coverage: &'static str,
    pub mode: SyncPolicyMode,
}

impl SyncPolicy {
    pub fn for_operation(operation: &str, payload: &Value) -> Result<Self, SyncStateError> {
        let policy = remote_effect_matrix()
            .into_iter()
            .find(|policy| policy.tool == operation)
            .ok_or_else(|| SyncStateError::MissingPolicy(operation.to_string()))?;
        let verification = if operation == "mem_fs" {
            let command = payload
                .get("command")
                .and_then(Value::as_str)
                .ok_or(SyncStateError::InvalidMemFsAction)?;
            let action = command
                .split_ascii_whitespace()
                .next()
                .ok_or(SyncStateError::InvalidMemFsAction)?;
            if !matches!(action, "write" | "rm") {
                return Err(SyncStateError::InvalidMemFsAction);
            }
            policy.verification
        } else {
            policy.verification
        };
        let mode = match verification {
            RemoteVerification::Exact {
                presence_predicate,
                absence_predicate,
            } => SyncPolicyMode::Exact {
                presence_predicate,
                absence_predicate,
            },
            RemoteVerification::ConflictPreservingNonRetry { reason } => {
                SyncPolicyMode::ConflictPreservingNonRetry { reason }
            }
        };
        Ok(Self {
            operation: operation.to_string(),
            logical_identity: policy.logical_identity,
            export_coverage: policy.export_coverage,
            mode,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EventStreamOwner {
    id: u64,
    transport: TransportKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RefreshHintSnapshot {
    pub generation: u64,
    pub accepted_total: u64,
    pub rejected_total: u64,
    pub suppressed_total: u64,
    pub reconnect_total: u64,
    pub disconnect_total: u64,
    pub active_transport: Option<TransportKind>,
}

#[derive(Debug)]
struct RefreshHintState {
    revision: u64,
    generation: u64,
    accepted_total: u64,
    rejected_total: u64,
    suppressed_total: u64,
    reconnect_total: u64,
    disconnect_total: u64,
    next_owner_id: u64,
    active_owner: Option<EventStreamOwner>,
    suppress_local_echoes_until: Option<Instant>,
}

#[derive(Clone, Debug)]
pub struct RefreshHints {
    max_event_bytes: usize,
    state: Arc<Mutex<RefreshHintState>>,
    revision_tx: watch::Sender<u64>,
}

impl RefreshHints {
    pub fn new(max_event_bytes: usize) -> Self {
        let (revision_tx, _) = watch::channel(0);
        Self {
            max_event_bytes,
            state: Arc::new(Mutex::new(RefreshHintState {
                revision: 0,
                generation: 0,
                accepted_total: 0,
                rejected_total: 0,
                suppressed_total: 0,
                reconnect_total: 0,
                disconnect_total: 0,
                next_owner_id: 0,
                active_owner: None,
                suppress_local_echoes_until: None,
            })),
            revision_tx,
        }
    }

    pub fn connect(&self, transport: TransportKind) -> EventStreamOwner {
        let (owner, revision) = {
            let mut state = self.state.lock().expect("refresh hints lock poisoned");
            state.next_owner_id = state.next_owner_id.saturating_add(1);
            let owner = EventStreamOwner {
                id: state.next_owner_id,
                transport,
            };
            state.active_owner = Some(owner);
            state.suppress_local_echoes_until = None;
            state.reconnect_total = state.reconnect_total.saturating_add(1);
            state.generation = state.generation.saturating_add(1);
            state.revision = state.revision.saturating_add(1);
            (owner, state.revision)
        };
        self.revision_tx.send_replace(revision);
        owner
    }

    pub fn disconnect(&self, owner: &EventStreamOwner) {
        let mut state = self.state.lock().expect("refresh hints lock poisoned");
        if state.active_owner.as_ref() == Some(owner) {
            state.active_owner = None;
            state.disconnect_total = state.disconnect_total.saturating_add(1);
        }
    }

    pub fn observe(&self, owner: &EventStreamOwner, event: &[u8]) -> bool {
        let valid = event.len() <= self.max_event_bytes
            && serde_json::from_slice::<Value>(event)
                .ok()
                .is_some_and(|value| is_refresh_event(&value));
        let revision = {
            let mut state = self.state.lock().expect("refresh hints lock poisoned");
            if state.active_owner.as_ref() != Some(owner) {
                return false;
            }
            if !valid {
                state.rejected_total = state.rejected_total.saturating_add(1);
                return false;
            }
            state.accepted_total = state.accepted_total.saturating_add(1);
            state.revision = state.revision.saturating_add(1);
            if state
                .suppress_local_echoes_until
                .is_some_and(|until| Instant::now() < until)
            {
                state.suppressed_total = state.suppressed_total.saturating_add(1);
            } else {
                state.suppress_local_echoes_until = None;
                state.generation = state.generation.saturating_add(1);
            }
            state.revision
        };
        self.revision_tx.send_replace(revision);
        true
    }

    pub fn suppress_local_write_echoes_for(&self, duration: Duration) {
        let until = Instant::now() + duration;
        let mut state = self.state.lock().expect("refresh hints lock poisoned");
        state.suppress_local_echoes_until = Some(
            state
                .suppress_local_echoes_until
                .map_or(until, |current| current.max(until)),
        );
    }

    pub(crate) fn reject(&self, owner: &EventStreamOwner) {
        let mut state = self.state.lock().expect("refresh hints lock poisoned");
        if state.active_owner.as_ref() == Some(owner) {
            state.rejected_total = state.rejected_total.saturating_add(1);
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.revision_tx.subscribe()
    }

    pub fn snapshot(&self) -> RefreshHintSnapshot {
        let state = self.state.lock().expect("refresh hints lock poisoned");
        RefreshHintSnapshot {
            generation: state.generation,
            accepted_total: state.accepted_total,
            rejected_total: state.rejected_total,
            suppressed_total: state.suppressed_total,
            reconnect_total: state.reconnect_total,
            disconnect_total: state.disconnect_total,
            active_transport: state.active_owner.map(|owner| owner.transport),
        }
    }

    pub fn is_current(&self, owner: &EventStreamOwner) -> bool {
        self.state
            .lock()
            .expect("refresh hints lock poisoned")
            .active_owner
            .as_ref()
            == Some(owner)
    }
}

fn is_refresh_event(value: &Value) -> bool {
    const ACTIONS: [&str; 10] = [
        "change", "changed", "create", "created", "delete", "deleted", "import", "imported",
        "update", "updated",
    ];
    fn action_token(raw: &str) -> bool {
        let value = raw.trim().to_ascii_lowercase();
        ACTIONS.iter().any(|action| {
            value == *action
                || value.ends_with(&format!(".{action}"))
                || value.ends_with(&format!("_{action}"))
                || value.ends_with(&format!("-{action}"))
        })
    }

    // Older/self-hosted emitters use a single `event` field
    // (e.g. {"event":"memory.changed"}).
    if let Some(event) = value.get("event").and_then(Value::as_str) {
        return action_token(event);
    }
    // The Nowledge Mem owner emits
    //   {"type":"data-change","change_type":"memory_created",...}
    // and other data-change frames. Match either the concrete change_type
    // ("memory_created" -> created) or the frame type ("data-change" -> change)
    // so real owner changes are no longer rejected as malformed.
    if let Some(change_type) = value.get("change_type").and_then(Value::as_str) {
        return action_token(change_type);
    }
    if let Some(kind) = value.get("type").and_then(Value::as_str) {
        return action_token(kind);
    }
    false
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptState {
    IntentPersisted,
    EffectObserved,
    AwaitingSnapshot,
    Checkpointed,
    ObservedOnce,
    Verified,
    Conflict,
    Cancelled,
}

impl AttemptState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::IntentPersisted => "intent_persisted",
            Self::EffectObserved => "effect_observed",
            Self::AwaitingSnapshot => "awaiting_snapshot",
            Self::Checkpointed => "checkpointed",
            Self::ObservedOnce => "observed_once",
            Self::Verified => "verified",
            Self::Conflict => "conflict",
            Self::Cancelled => "cancelled",
        }
    }

    pub(crate) fn parse(value: &str) -> Result<Self, SyncStateError> {
        match value {
            "intent_persisted" => Ok(Self::IntentPersisted),
            "effect_observed" => Ok(Self::EffectObserved),
            "awaiting_snapshot" => Ok(Self::AwaitingSnapshot),
            "checkpointed" => Ok(Self::Checkpointed),
            "observed_once" => Ok(Self::ObservedOnce),
            "verified" => Ok(Self::Verified),
            "conflict" => Ok(Self::Conflict),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(SyncStateError::MissingPolicy(format!(
                "unknown attempt state {other}"
            ))),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OutboxWork {
    pub outbox_id: String,
    pub operation_key: String,
    pub edge_id: String,
    pub operation: String,
    pub payload: Value,
    pub space_id: String,
    pub object_type: String,
    pub expected: super::merge::Candidate,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SyncAttempt {
    pub attempt_id: String,
    pub run_id: String,
    pub outbox_id: String,
    pub edge_id: String,
    pub operation: String,
    pub operation_key: String,
    pub payload: Value,
    pub space_id: String,
    pub object_type: String,
    pub expected: super::merge::Candidate,
    pub state: AttemptState,
    pub effect_token: Option<String>,
    pub checkpoint: Option<String>,
    pub first_observation_snapshot: Option<String>,
    pub second_observation_snapshot: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OutboxSyncStatus {
    pub outbox_id: String,
    pub state: AttemptState,
    pub first_observation_snapshot: Option<String>,
    pub second_observation_snapshot: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SyncDecision {
    pub edge_id: String,
    pub object_type: String,
    pub action: super::merge::MergeAction,
    pub stable: bool,
    pub base: super::merge::Candidate,
    pub local: super::merge::Candidate,
    pub remote: super::merge::RemoteCandidate,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SyncPlan {
    pub run_id: String,
    pub snapshot_id: String,
    pub decisions: Vec<SyncDecision>,
    /// Lanes the merge wanted to push locally but that carry no live outbox
    /// intent. They are held instead of planned so undispatchable work is never
    /// reported as pending synchronization; a non-zero value means local state
    /// diverged from committed intent (migration or an already-consumed receipt).
    pub orphaned_push_local: usize,
    /// Lanes skipped because they are derived local materializations: objects
    /// with `origin='local'` that were never a mutation subject (no
    /// `operation_events` row), e.g. the Label entities `label_effects` creates
    /// as a side effect of a memory mutation. They have no independent remote
    /// operation, so they are neither push work nor orphaned intent; counting
    /// them separately keeps genuine divergence visible.
    pub derived_local: usize,
    /// ApplyRemote lanes deferred because the remote candidate has not yet been
    /// observed stable across two different snapshots (SYNC-P4). While this is
    /// non-zero the edge is not level with the snapshot and must not be recorded
    /// as converged; the next epoch re-observes and applies them.
    pub deferred_apply: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConflictRecord {
    pub conflict_id: String,
    pub edge_id: String,
    pub generation: u64,
    pub base_digest: Option<String>,
    pub state: String,
    pub snapshot_id: String,
    pub created_at_unix_ms: i64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConflictCandidateRecord {
    pub side: String,
    pub canonical_digest: String,
    pub candidate: super::merge::Candidate,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictChoice {
    Local,
    Remote,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConflictResolutionRequest {
    pub edge_id: String,
    pub expected_generation: u64,
    pub expected_base_digest: Option<String>,
    pub choice: ConflictChoice,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ConflictResolutionOutcome {
    PendingRemote,
    Resolved,
    Stale {
        conflict_id: String,
        generation: u64,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConflictSemanticValue {
    pub kind: String,
    pub digest: Option<String>,
    pub item_count: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConflictSemanticSide {
    pub knowledge: String,
    pub state: Option<String>,
    pub candidate_digest: Option<String>,
    pub canonical_digest: Option<String>,
    pub semantic_digest: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConflictSemanticChange {
    pub path: String,
    pub base: ConflictSemanticValue,
    pub local: ConflictSemanticValue,
    pub remote: ConflictSemanticValue,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConflictSemanticDiff {
    pub version: u32,
    pub object_type: String,
    pub base: ConflictSemanticSide,
    pub local: ConflictSemanticSide,
    pub remote: ConflictSemanticSide,
    pub changes: Vec<ConflictSemanticChange>,
    pub omitted_changes: u32,
    pub digest: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConflictReviewSummary {
    pub conflict_id: String,
    pub edge_id: String,
    pub object_type: String,
    pub conflict_generation: u64,
    pub base_digest: Option<String>,
    pub state: String,
    pub source_snapshot_id: String,
    pub created_at_unix_ms: i64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConflictReview {
    pub summary: ConflictReviewSummary,
    pub candidates: Vec<ConflictCandidateRecord>,
    pub semantic_diff: ConflictSemanticDiff,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConflictResolutionPreview {
    pub preview_id: String,
    pub target: String,
    pub conflict_id: String,
    pub edge_id: String,
    pub object_type: String,
    pub conflict_generation: u64,
    pub base_digest: Option<String>,
    pub choice: ConflictChoice,
    pub proposed_result_digest: String,
    pub semantic_diff_digest: String,
    pub preview_digest: String,
    pub created_at_unix_ms: i64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConflictResolutionReceipt {
    pub receipt_id: String,
    pub preview_id: String,
    pub conflict_id: String,
    pub conflict_generation: u64,
    pub base_digest: Option<String>,
    pub choice: ConflictChoice,
    pub proposed_result_digest: String,
    pub snapshot_id: Option<String>,
    pub snapshot_digest: Option<String>,
    pub remote_identity: Option<String>,
    pub outcome: ConflictResolutionOutcome,
    pub receipt_digest: String,
    pub applied_at_unix_ms: i64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ConflictApplyDecision {
    pub receipt: ConflictResolutionReceipt,
    pub replayed: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SyncBacklog {
    pub pending: u64,
    pub oldest_age_ms: u64,
}
