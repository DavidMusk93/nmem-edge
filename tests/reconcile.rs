use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use nmem_edge::contract::remote_effect_matrix;
use nmem_edge::mcp::{ToolContext, ToolHandler};
use nmem_edge::operator::{
    ConflictApplyRequest, ConflictPreviewRequest, ConflictReviewGate, PRODUCTION_TARGET,
};
use nmem_edge::store::{
    DomainMutationRequest, MemoryAddRequest, MutationEffect, MutationFault, ObjectWrite,
    OperationState, RemoteConvergenceState, Store,
};
use nmem_edge::sync::compatibility::{
    classify_pinned_tools_contract, CompatibilityReport, CompatibilityState, DirectionCompatibility,
};
use nmem_edge::sync::merge::{three_way_merge, Candidate, MergeAction, RemoteCandidate};
use nmem_edge::sync::progress::SyncRuntimeStatus;
use nmem_edge::sync::state::{
    AttemptState, ConflictChoice, ConflictResolutionOutcome, RefreshHints, SnapshotObject,
    SyncPolicy, SyncPolicyMode, VerifiedSnapshot,
};
use nmem_edge::sync::transport::{CircuitConfig, TransportFailure, TransportKind, TransportPool};
use nmem_edge::sync::{
    CompatibilityDirection, EffectResult, Reconciler, RemoteEffect, RemoteError, RemoteReplica,
    RemoteSession, SyncError, SyncFault, SyncOutcome,
};
use nmem_edge::tools::{AiError, AiProvider, AiRequest, ToolRegistry};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::Notify;

const TOOLS_FIXTURE: &[u8] = nmem_edge::contract::PINNED_TOOLS_FIXTURE;

fn compatible_report() -> CompatibilityReport {
    static REPORT: OnceLock<CompatibilityReport> = OnceLock::new();
    REPORT
        .get_or_init(|| {
            let fixture: Value = serde_json::from_slice(TOOLS_FIXTURE).unwrap();
            classify_pinned_tools_contract(&fixture, "test").unwrap()
        })
        .clone()
}

struct BlockingSkillProvider {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl AiProvider for BlockingSkillProvider {
    async fn infer(&self, request: AiRequest) -> Result<Value, AiError> {
        assert_eq!(request.operation, "create_skill");
        self.started.notify_one();
        self.release.notified().await;
        Ok(json!({"content": "# Recovered Skill\n\nVerified after restart."}))
    }
}

struct CompletingSkillProvider;

#[async_trait]
impl AiProvider for CompletingSkillProvider {
    async fn infer(&self, request: AiRequest) -> Result<Value, AiError> {
        assert_eq!(request.operation, "create_skill");
        Ok(json!({"content": "# Recovered Skill\n\nVerified after restart."}))
    }
}

fn present(id: &str, content: &str) -> Candidate {
    Candidate::present(json!({
        "id": id,
        "space_id": "space-a",
        "type": "Memory",
        "content": content
    }))
}

#[test]
fn three_way_merge_covers_convergence_updates_and_deletes() {
    let missing = Candidate::Missing;
    let base = present("memory-a", "base");
    let local = present("memory-a", "local");
    let remote = present("memory-a", "remote");
    let deleted = Candidate::deleted(base.digest().unwrap());

    assert_eq!(
        three_way_merge(&missing, &local, &RemoteCandidate::Known(missing.clone())),
        MergeAction::PushLocal
    );
    assert_eq!(
        three_way_merge(&missing, &missing, &RemoteCandidate::Known(remote.clone())),
        MergeAction::ApplyRemote
    );
    assert_eq!(
        three_way_merge(&base, &local, &RemoteCandidate::Known(base.clone())),
        MergeAction::PushLocal
    );
    assert_eq!(
        three_way_merge(&base, &base, &RemoteCandidate::Known(remote.clone())),
        MergeAction::ApplyRemote
    );
    assert_eq!(
        three_way_merge(&base, &local, &RemoteCandidate::Known(local.clone())),
        MergeAction::Coalesce
    );
    assert_eq!(
        three_way_merge(&base, &local, &RemoteCandidate::Known(remote)),
        MergeAction::Conflict
    );
    assert_eq!(
        three_way_merge(&base, &local, &RemoteCandidate::Known(deleted.clone())),
        MergeAction::Conflict
    );
    assert_eq!(
        three_way_merge(&base, &deleted, &RemoteCandidate::Known(local)),
        MergeAction::Conflict
    );
    assert_eq!(
        three_way_merge(
            &base,
            &Candidate::deleted(base.digest().unwrap()),
            &RemoteCandidate::Known(Candidate::deleted(base.digest().unwrap())),
        ),
        MergeAction::Coalesce
    );
    assert_eq!(
        three_way_merge(&base, &base, &RemoteCandidate::Unknown),
        MergeAction::Hold
    );
}

#[test]
fn every_mutating_contract_policy_is_executable_or_explicitly_non_retrying() {
    let mut names = BTreeSet::new();
    for policy in remote_effect_matrix() {
        let payload = if policy.tool == "mem_fs" {
            json!({"command": "write /memories/memory-a.md body"})
        } else {
            json!({"id": "memory-a"})
        };
        let resolved = SyncPolicy::for_operation(policy.tool, &payload).unwrap();
        assert!(names.insert(policy.tool));
        match resolved.mode {
            SyncPolicyMode::Exact { .. } | SyncPolicyMode::ConflictPreservingNonRetry { .. } => {}
        }
    }
    assert_eq!(names.len(), 24);
    assert!(SyncPolicy::for_operation("missing_tool", &json!({})).is_err());
}

#[test]
fn snapshot_digest_binds_identity_completeness_and_objects() {
    let object = SnapshotObject::new(
        "memory-a",
        Some("remote-memory-a".to_string()),
        "space-a",
        "Memory",
        json!({"id": "memory-a", "content": "remote"}),
    )
    .unwrap();
    let snapshot = VerifiedSnapshot::new(
        "snapshot-1",
        "remote-primary",
        Some("checkpoint-1".to_string()),
        ["Memory".to_string()].into_iter().collect(),
        BTreeMap::from([("memory-a".to_string(), object)]),
        1_000,
    )
    .unwrap();
    assert_eq!(snapshot.digest.len(), 64);

    let mut changed = snapshot.clone();
    changed.complete_families.insert("Entity".to_string());
    assert_ne!(changed.recompute_digest().unwrap(), snapshot.digest);
}

#[test]
fn sse_events_and_reconnects_advance_bounded_dirty_generations() {
    let hints = RefreshHints::new(128);
    let tailscale = hints.connect(TransportKind::Tailscale);
    let before_events = hints.snapshot();
    assert_eq!(before_events.generation, 1);
    assert_eq!(
        before_events.active_transport,
        Some(TransportKind::Tailscale)
    );

    for _ in 0..100 {
        assert!(hints.observe(&tailscale, br#"{"event":"memory.changed"}"#));
    }
    assert!(!hints.observe(&tailscale, br#"{"status":"ok"}"#));
    assert!(!hints.observe(&tailscale, br#"{"event":"heartbeat"}"#));
    assert!(!hints.observe(&tailscale, &[b'x'; 129]));
    let after_burst = hints.snapshot();
    assert_eq!(after_burst.generation, 101);
    assert_eq!(after_burst.accepted_total, 100);
    assert_eq!(after_burst.rejected_total, 3);
    assert_eq!(after_burst.suppressed_total, 0);
    assert!(after_burst.generation > before_events.generation);

    let cloudflare = hints.connect(TransportKind::Cloudflare);
    let after_failover = hints.snapshot();
    assert_eq!(after_failover.generation, 102);
    assert_eq!(
        after_failover.active_transport,
        Some(TransportKind::Cloudflare)
    );
    assert_eq!(after_failover.reconnect_total, 2);
    assert!(!hints.observe(&tailscale, br#"{"event":"stale-owner"}"#));
    hints.disconnect(&tailscale);
    assert_eq!(
        hints.snapshot().active_transport,
        Some(TransportKind::Cloudflare)
    );
    hints.disconnect(&cloudflare);
    assert_eq!(hints.snapshot().active_transport, None);
}

#[derive(Default)]
struct FakeState {
    objects: BTreeMap<String, SnapshotObject>,
    complete_families: BTreeSet<String>,
    initialize_calls: Vec<TransportKind>,
    effect_calls: usize,
    last_effect_payload: Option<Value>,
    checkpoints: usize,
    exports: u64,
    failed_initializations: BTreeSet<TransportKind>,
    unknown_effects: usize,
    unknown_effects_apply: bool,
    failed_effect_transports: BTreeSet<TransportKind>,
    failed_checkpoint_transports: BTreeSet<TransportKind>,
    checkpoint_compatibility_error: bool,
    failed_verification_exports: BTreeSet<TransportKind>,
    apply_delay: Duration,
    current_in_flight: usize,
    max_in_flight: usize,
    compatibility: Option<CompatibilityReport>,
    transport_compatibility: BTreeMap<TransportKind, CompatibilityReport>,
    export_compatibility_error: bool,
    verification_export_compatibility_error: bool,
}

#[derive(Clone, Default)]
struct FakeRemote {
    state: Arc<Mutex<FakeState>>,
}

impl FakeRemote {
    fn complete_family(&self, family: &str) {
        self.state
            .lock()
            .unwrap()
            .complete_families
            .insert(family.to_string());
    }

    fn effect_calls(&self) -> usize {
        self.state.lock().unwrap().effect_calls
    }

    fn exports(&self) -> u64 {
        self.state.lock().unwrap().exports
    }

    fn checkpoints(&self) -> usize {
        self.state.lock().unwrap().checkpoints
    }

    fn max_in_flight(&self) -> usize {
        self.state.lock().unwrap().max_in_flight
    }

    fn delay_effects(&self, delay: Duration) {
        self.state.lock().unwrap().apply_delay = delay;
    }

    fn last_effect_payload(&self) -> Option<Value> {
        self.state.lock().unwrap().last_effect_payload.clone()
    }

    fn fail_initialization(&self, transport: TransportKind) {
        self.state
            .lock()
            .unwrap()
            .failed_initializations
            .insert(transport);
    }

    fn return_unknown_effects(&self, count: usize, apply: bool) {
        let mut state = self.state.lock().unwrap();
        state.unknown_effects = count;
        state.unknown_effects_apply = apply;
    }

    fn fail_effect(&self, transport: TransportKind) {
        self.state
            .lock()
            .unwrap()
            .failed_effect_transports
            .insert(transport);
    }

    fn fail_checkpoint(&self, transport: TransportKind) {
        self.state
            .lock()
            .unwrap()
            .failed_checkpoint_transports
            .insert(transport);
    }

    fn set_checkpoint_compatibility_error(&self, blocked: bool) {
        self.state.lock().unwrap().checkpoint_compatibility_error = blocked;
    }

    fn fail_verification_export(&self, transport: TransportKind) {
        self.state
            .lock()
            .unwrap()
            .failed_verification_exports
            .insert(transport);
    }

    fn set_family_complete(&self, family: &str, complete: bool) {
        let mut state = self.state.lock().unwrap();
        if complete {
            state.complete_families.insert(family.to_string());
        } else {
            state.complete_families.remove(family);
        }
    }

    fn remove_object(&self, edge_id: &str) {
        self.state.lock().unwrap().objects.remove(edge_id);
    }

    fn initialize_calls(&self) -> Vec<TransportKind> {
        self.state.lock().unwrap().initialize_calls.clone()
    }

    fn export_calls(&self) -> u64 {
        self.state.lock().unwrap().exports
    }

    fn replace_object_content(&self, edge_id: &str, content: &str) {
        let mut state = self.state.lock().unwrap();
        let existing = state.objects.get(edge_id).unwrap().clone();
        let mut canonical = existing.canonical;
        if canonical.get("properties").is_some() {
            canonical["properties"]["content"] = json!(content);
        } else {
            canonical["content"] = json!(content);
        }
        state.objects.insert(
            edge_id.to_string(),
            SnapshotObject::new(
                edge_id,
                existing.remote_id,
                existing.space_id,
                existing.object_type,
                canonical,
            )
            .unwrap(),
        );
    }

    fn replace_object_labels(&self, edge_id: &str, labels: &[&str]) {
        let mut state = self.state.lock().unwrap();
        let existing = state.objects.get(edge_id).unwrap().clone();
        let mut canonical = existing.canonical;
        let labels = labels.iter().map(|label| json!(label)).collect::<Vec<_>>();
        if canonical.get("properties").is_some() {
            canonical["properties"]["labels"] = Value::Array(labels);
        } else {
            canonical["labels"] = Value::Array(labels);
        }
        state.objects.insert(
            edge_id.to_string(),
            SnapshotObject::new(
                edge_id,
                existing.remote_id,
                existing.space_id,
                existing.object_type,
                canonical,
            )
            .unwrap(),
        );
    }

    fn move_object_to_space(&self, edge_id: &str, space_id: &str) {
        let mut state = self.state.lock().unwrap();
        let existing = state.objects.get(edge_id).unwrap().clone();
        state.objects.insert(
            edge_id.to_string(),
            SnapshotObject::new(
                edge_id,
                existing.remote_id,
                space_id,
                existing.object_type,
                existing.canonical,
            )
            .unwrap(),
        );
    }

    fn object_content(&self, edge_id: &str) -> Option<String> {
        let state = self.state.lock().unwrap();
        let canonical = &state.objects.get(edge_id)?.canonical;
        canonical
            .get("content")
            .or_else(|| canonical.pointer("/properties/content"))
            .and_then(Value::as_str)
            .map(str::to_string)
    }

    fn set_compatibility(&self, compatibility: CompatibilityReport) {
        self.state.lock().unwrap().compatibility = Some(compatibility);
    }

    fn set_transport_compatibility(
        &self,
        transport: TransportKind,
        compatibility: CompatibilityReport,
    ) {
        self.state
            .lock()
            .unwrap()
            .transport_compatibility
            .insert(transport, compatibility);
    }

    fn set_export_compatibility_error(&self, blocked: bool) {
        self.state.lock().unwrap().export_compatibility_error = blocked;
    }

    fn fail_verification_with_compatibility_error(&self) {
        self.state
            .lock()
            .unwrap()
            .verification_export_compatibility_error = true;
    }
}

#[async_trait]
impl RemoteReplica for FakeRemote {
    async fn initialize(&self, transport: TransportKind) -> Result<RemoteSession, RemoteError> {
        let mut state = self.state.lock().unwrap();
        state.initialize_calls.push(transport);
        if state.failed_initializations.contains(&transport) {
            return Err(RemoteError::new(
                TransportFailure::HttpStatus(530),
                "configured tunnel failure",
            ));
        }
        let compatibility = state
            .transport_compatibility
            .get(&transport)
            .cloned()
            .or_else(|| state.compatibility.clone())
            .unwrap_or_else(compatible_report);
        Ok(RemoteSession {
            session_id: format!("{transport:?}-{}", state.initialize_calls.len()),
            remote_identity: "remote-primary".to_string(),
            compatibility,
        })
    }

    async fn refresh_compatibility(
        &self,
        session: &RemoteSession,
    ) -> Result<CompatibilityReport, RemoteError> {
        let transport = if session.session_id.starts_with("Cloudflare") {
            TransportKind::Cloudflare
        } else {
            TransportKind::Tailscale
        };
        let state = self.state.lock().unwrap();
        Ok(state
            .transport_compatibility
            .get(&transport)
            .cloned()
            .or_else(|| state.compatibility.clone())
            .unwrap_or_else(compatible_report))
    }

    async fn export(
        &self,
        _session: &RemoteSession,
        now_unix_ms: i64,
    ) -> Result<VerifiedSnapshot, RemoteError> {
        let mut state = self.state.lock().unwrap();
        if state.export_compatibility_error {
            return Err(RemoteError::compatibility(
                "simulated incompatible export contract",
            ));
        }
        if state.checkpoints > 0 && state.verification_export_compatibility_error {
            return Err(RemoteError::compatibility(
                "simulated incompatible verification export",
            ));
        }
        let transport = if _session.session_id.starts_with("Cloudflare") {
            TransportKind::Cloudflare
        } else {
            TransportKind::Tailscale
        };
        if state.checkpoints > 0 && state.failed_verification_exports.remove(&transport) {
            return Err(RemoteError::new(
                TransportFailure::Timeout,
                "verification export timeout",
            ));
        }
        state.exports += 1;
        VerifiedSnapshot::new(
            format!("snapshot-{}", state.exports),
            "remote-primary",
            Some(format!("checkpoint-{}", state.checkpoints)),
            state.complete_families.clone(),
            state.objects.clone(),
            now_unix_ms,
        )
        .map_err(|error| RemoteError::protocol(error.to_string()))
    }

    async fn apply(
        &self,
        session: &RemoteSession,
        effect: &RemoteEffect,
    ) -> Result<EffectResult, RemoteError> {
        let delay = {
            let mut state = self.state.lock().unwrap();
            state.current_in_flight += 1;
            state.max_in_flight = state.max_in_flight.max(state.current_in_flight);
            state.apply_delay
        };
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let mut state = self.state.lock().unwrap();
        state.effect_calls += 1;
        state.last_effect_payload = Some(effect.payload.clone());
        let transport = if session.session_id.starts_with("Cloudflare") {
            TransportKind::Cloudflare
        } else {
            TransportKind::Tailscale
        };
        if state.failed_effect_transports.remove(&transport) {
            state.current_in_flight -= 1;
            return Err(RemoteError::new(
                TransportFailure::Timeout,
                "effect timeout",
            ));
        }
        let unknown = state.unknown_effects > 0;
        let apply = !unknown || state.unknown_effects_apply;
        if apply {
            match &effect.expected {
                Candidate::Present { canonical, .. } => {
                    state.objects.insert(
                        effect.edge_id.clone(),
                        SnapshotObject::new(
                            &effect.edge_id,
                            Some(format!("remote-{}", effect.edge_id)),
                            &effect.space_id,
                            &effect.object_type,
                            canonical.clone(),
                        )
                        .map_err(|error| RemoteError::protocol(error.to_string()))?,
                    );
                }
                Candidate::Deleted { .. } | Candidate::Missing => {
                    state.objects.remove(&effect.edge_id);
                }
            }
        }
        if unknown {
            state.unknown_effects -= 1;
            state.current_in_flight -= 1;
            return Ok(EffectResult::Unknown {
                reason: "simulated timeout".to_string(),
            });
        }
        state.current_in_flight -= 1;
        Ok(EffectResult::Applied {
            effect_token: format!("effect-{}", state.effect_calls),
        })
    }

    async fn checkpoint(&self, _session: &RemoteSession) -> Result<String, RemoteError> {
        let mut state = self.state.lock().unwrap();
        if state.checkpoint_compatibility_error {
            return Err(RemoteError::compatibility(
                "simulated incompatible checkpoint contract",
            ));
        }
        let transport = if _session.session_id.starts_with("Cloudflare") {
            TransportKind::Cloudflare
        } else {
            TransportKind::Tailscale
        };
        if state.failed_checkpoint_transports.remove(&transport) {
            return Err(RemoteError::new(
                TransportFailure::Timeout,
                "checkpoint timeout",
            ));
        }
        state.checkpoints += 1;
        Ok(format!("checkpoint-{}", state.checkpoints))
    }
}

fn pool() -> TransportPool {
    TransportPool::new(
        "remote-primary",
        [TransportKind::Cloudflare, TransportKind::Tailscale],
        CircuitConfig {
            failure_threshold: 1,
            open_for: Duration::from_secs(30),
        },
    )
    .unwrap()
}

fn authorized_store(root: impl AsRef<Path>) -> Store {
    let root = root.as_ref();
    drop(Store::open(root).unwrap());
    Connection::open(root.join("store.sqlite3"))
        .unwrap()
        .execute(
            "INSERT INTO activation_authority(
                target, source_identity_digest, source_high_water,
                row_state_digest, remote_writes_enabled, remote_identity,
                authorized_at_unix_ms
             ) VALUES(?1, ?2, 0, ?3, 1, ?4, 1)
             ON CONFLICT(target) DO UPDATE SET
                remote_writes_enabled = 1,
                remote_identity = excluded.remote_identity",
            params![
                "nmem-edge@127.0.0.1:14242",
                "a".repeat(64),
                "b".repeat(64),
                "remote-primary",
            ],
        )
        .unwrap();
    Store::open_production(
        root,
        "nmem-edge@127.0.0.1:14242",
        true,
        Some("remote-primary"),
    )
    .unwrap()
}

async fn authorized_reconciler<R: RemoteReplica + 'static>(
    store: Store,
    remote: R,
    transports: TransportPool,
) -> Reconciler<R> {
    let remote_identity = transports.expected_remote_identity().to_string();
    let authority = store
        .remote_write_authority("nmem-edge@127.0.0.1:14242", &remote_identity)
        .await
        .unwrap();
    Reconciler::with_remote_write_authority(store, remote, transports, authority).unwrap()
}

#[tokio::test]
async fn push_outbox_batch_replays_acknowledged_effect_without_export() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    let added = store
        .memory_add(
            memory_add_for("offline-push", "edge-offline", "offline content"),
            MutationFault::None,
        )
        .await
        .unwrap();
    let remote = FakeRemote::default();
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool())
        .await
        .with_effect_export_verification(false);

    let report = reconciler.push_outbox_batch(2_000, 16, 4).await.unwrap();

    assert_eq!(report.outcome, SyncOutcome::Verified);
    assert_eq!(report.verified, 1);
    assert_eq!(remote.effect_calls(), 1);
    assert_eq!(remote.checkpoints(), 1);
    assert_eq!(remote.exports(), 0);
    assert_eq!(store.counts().await.unwrap().outbox_pending, 0);
    let status = store
        .outbox_sync_status(&added.outbox_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.state, AttemptState::Verified);
}

#[tokio::test]
async fn push_outbox_batch_never_replays_an_unknown_effect() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    let added = store
        .memory_add(
            memory_add_for("unknown-push", "edge-unknown", "unknown content"),
            MutationFault::None,
        )
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.return_unknown_effects(1, true);
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool())
        .await
        .with_effect_export_verification(false);

    let first = reconciler.push_outbox_batch(2_000, 16, 4).await.unwrap();
    assert_eq!(first.outcome, SyncOutcome::Pending);
    assert_eq!(remote.effect_calls(), 1);
    assert_eq!(remote.exports(), 0);
    let status = store
        .outbox_sync_status(&added.outbox_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.state, AttemptState::AwaitingSnapshot);

    remote.complete_family("Memory");
    let second = reconciler.push_outbox_batch(3_000, 16, 4).await.unwrap();
    assert_eq!(second.outcome, SyncOutcome::Verified);
    assert_eq!(
        remote.effect_calls(),
        1,
        "unknown effect must not be replayed"
    );
    assert!(
        remote.exports() >= 1,
        "snapshot recovery verifies ambiguity"
    );
    assert_eq!(store.counts().await.unwrap().outbox_pending, 0);
}

#[tokio::test]
async fn remote_effects_require_owner_approved_write_authority() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    assert!(store
        .remote_write_authority("nmem-edge@127.0.0.1:14242", "remote-primary")
        .await
        .is_err());
    let added = store
        .memory_add(memory_add("receipt-no-authority"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = Reconciler::new(store.clone(), remote.clone(), pool());

    let error = reconciler
        .run_once(2_000, SyncFault::None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("remote writes are disabled"));
    assert_eq!(remote.effect_calls(), 0);
    assert!(store
        .outbox_sync_status(&added.outbox_id)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn push_block_preserves_local_commit_until_a_fresh_compatible_contract() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("push-blocked"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut blocked = compatible_report();
    blocked.state = CompatibilityState::PushBlocked;
    blocked.push = DirectionCompatibility::Blocked;
    remote.set_compatibility(blocked);
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

    let report = reconciler
        .run_batch_once(2_000, SyncFault::None, 16, 4)
        .await
        .unwrap();

    assert_eq!(report.outcome, SyncOutcome::PushBlocked);
    assert_eq!(remote.effect_calls(), 0);
    assert_eq!(store.sync_backlog(2_000).await.unwrap().pending, 1);

    remote.set_compatibility(compatible_report());
    let resumed = reconciler
        .run_batch_once(3_000, SyncFault::None, 16, 4)
        .await
        .unwrap();
    assert_eq!(resumed.outcome, SyncOutcome::Verified);
    assert_eq!(remote.effect_calls(), 1);
    assert_eq!(store.sync_backlog(3_000).await.unwrap().pending, 0);
}

#[tokio::test]
async fn export_incompatibility_blocks_pull_without_opening_the_transport_circuit() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("pull-blocked"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    remote.set_export_compatibility_error(true);
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

    let error = reconciler
        .run_batch_once(2_000, SyncFault::None, 16, 4)
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        SyncError::CompatibilityBlocked {
            direction: CompatibilityDirection::Pull,
            ..
        }
    ));
    assert_eq!(remote.effect_calls(), 0);
    assert_eq!(store.sync_backlog(2_000).await.unwrap().pending, 1);
    assert!(reconciler.transport_pool().active_session().is_some());
    assert_eq!(
        reconciler
            .transport_pool()
            .state(TransportKind::Cloudflare)
            .unwrap()
            .phase,
        nmem_edge::sync::transport::CircuitPhase::Closed
    );

    remote.set_export_compatibility_error(false);
    let resumed = reconciler
        .run_batch_once(3_000, SyncFault::None, 16, 4)
        .await
        .unwrap();
    assert_eq!(resumed.outcome, SyncOutcome::Verified);
    assert_eq!(store.sync_backlog(3_000).await.unwrap().pending, 0);
}

#[tokio::test]
async fn checkpoint_contract_drift_blocks_push_without_replaying_effect() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("checkpoint-blocked"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    remote.set_checkpoint_compatibility_error(true);
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

    let error = reconciler
        .run_batch_once(2_000, SyncFault::None, 16, 4)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        SyncError::CompatibilityBlocked {
            direction: CompatibilityDirection::Push,
            ..
        }
    ));
    assert_eq!(remote.effect_calls(), 1);
    assert_eq!(remote.checkpoints(), 0);
    assert_eq!(store.sync_backlog(2_000).await.unwrap().pending, 1);
    assert_eq!(
        reconciler
            .transport_pool()
            .state(TransportKind::Cloudflare)
            .unwrap()
            .phase,
        nmem_edge::sync::transport::CircuitPhase::Closed
    );

    remote.set_checkpoint_compatibility_error(false);
    let resumed = reconciler
        .run_batch_once(3_000, SyncFault::None, 16, 4)
        .await
        .unwrap();
    assert_eq!(resumed.outcome, SyncOutcome::Verified);
    assert_eq!(remote.effect_calls(), 1);
}

#[tokio::test]
async fn verification_export_incompatibility_preserves_outbox_and_transport_health() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("verification-blocked"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    remote.fail_verification_with_compatibility_error();
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

    let error = reconciler
        .run_batch_once(2_000, SyncFault::None, 16, 4)
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        SyncError::CompatibilityBlocked {
            direction: CompatibilityDirection::Pull,
            ..
        }
    ));
    assert_eq!(remote.effect_calls(), 1);
    assert_eq!(remote.checkpoints(), 1);
    assert_eq!(store.sync_backlog(2_000).await.unwrap().pending, 1);
    assert_eq!(
        reconciler
            .transport_pool()
            .state(TransportKind::Cloudflare)
            .unwrap()
            .phase,
        nmem_edge::sync::transport::CircuitPhase::Closed
    );
}

#[tokio::test]
async fn split_brain_blocks_until_both_transport_fingerprints_converge() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("split-brain"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let tailscale = compatible_report();
    let mut cloudflare = tailscale.clone();
    cloudflare.required_fingerprint = "f".repeat(64);
    remote.set_transport_compatibility(TransportKind::Tailscale, tailscale.clone());
    remote.set_transport_compatibility(TransportKind::Cloudflare, cloudflare.clone());
    let mut transports = pool();
    transports
        .record_compatibility(TransportKind::Tailscale, tailscale)
        .unwrap();
    transports
        .record_compatibility(TransportKind::Cloudflare, cloudflare.clone())
        .unwrap();
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), transports).await;

    let error = reconciler
        .run_batch_once(2_000, SyncFault::None, 16, 4)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        SyncError::CompatibilityBlocked {
            direction: CompatibilityDirection::Both,
            ..
        }
    ));
    assert_eq!(remote.effect_calls(), 0);

    remote.set_transport_compatibility(TransportKind::Tailscale, cloudflare);
    let resumed = reconciler
        .run_batch_once(3_000, SyncFault::None, 16, 4)
        .await
        .unwrap();
    assert_eq!(resumed.outcome, SyncOutcome::Verified);
    assert_eq!(store.sync_backlog(3_000).await.unwrap().pending, 0);
}

#[tokio::test]
async fn legacy_memory_add_outbox_is_normalized_before_remote_effect() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("legacy-outbox"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store, remote.clone(), pool()).await;
    assert_eq!(
        reconciler
            .run_once(2_000, SyncFault::None)
            .await
            .unwrap()
            .outcome,
        SyncOutcome::Verified
    );
    let payload = remote.last_effect_payload().unwrap();
    assert_eq!(payload["id"], "memory-a");
    assert_eq!(payload["space_id"], "space-a");
}

#[tokio::test]
async fn idle_coalesced_runs_do_not_accumulate_decision_payloads() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("bounded-decisions"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    assert_eq!(
        reconciler
            .run_once(2_000, SyncFault::None)
            .await
            .unwrap()
            .outcome,
        SyncOutcome::Verified
    );
    let connection = Connection::open(store.database_path()).unwrap();
    let after_effect: i64 = connection
        .query_row("SELECT COUNT(*) FROM sync_decisions", [], |row| row.get(0))
        .unwrap();
    assert!(after_effect > 0);

    assert_eq!(
        reconciler
            .run_once(3_000, SyncFault::None)
            .await
            .unwrap()
            .outcome,
        SyncOutcome::Idle
    );
    let after_idle: i64 = connection
        .query_row("SELECT COUNT(*) FROM sync_decisions", [], |row| row.get(0))
        .unwrap();
    assert_eq!(after_idle, after_effect);
    let converged_at: i64 = connection
        .query_row(
            "SELECT CAST(value AS INTEGER) FROM store_metadata
	         WHERE key = 'remote_converged_at_unix_ms'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(converged_at >= 3_000);
}

#[tokio::test]
async fn exact_batch_shares_exports_checkpoint_and_bounded_parallelism() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    for index in 0..8 {
        store
            .memory_add(
                memory_add_for(
                    &format!("batch-receipt-{index}"),
                    &format!("memory-{index}"),
                    &format!("batch content {index}"),
                ),
                MutationFault::None,
            )
            .await
            .unwrap();
    }
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    remote.delay_effects(Duration::from_millis(20));
    let progress = SyncRuntimeStatus::disabled();
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool())
        .await
        .with_progress(progress.clone());

    let report = reconciler
        .run_batch_once(2_000, SyncFault::None, 16, 4)
        .await
        .unwrap();

    assert_eq!(report.selected, 8);
    assert_eq!(report.verified, 8);
    assert_eq!(report.conflicts, 0);
    assert_eq!(remote.effect_calls(), 8);
    assert_eq!(remote.checkpoints(), 1);
    assert_eq!(remote.exports(), 3);
    assert_eq!(remote.max_in_flight(), 4);
    assert_eq!(progress.snapshot().export_attempts_total, 3);
    assert_eq!(progress.snapshot().export_succeeded_total, 3);
    assert_eq!(progress.snapshot().export_failed_total, 0);
    assert_eq!(store.sync_backlog(3_000).await.unwrap().pending, 0);
}

#[tokio::test]
async fn crashed_exact_batch_recovers_with_shared_checkpoint_and_exports() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    for index in 0..8 {
        store
            .memory_add(
                memory_add_for(
                    &format!("recovery-receipt-{index}"),
                    &format!("recovery-memory-{index}"),
                    &format!("recovery content {index}"),
                ),
                MutationFault::None,
            )
            .await
            .unwrap();
    }
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

    reconciler
        .run_batch_once(2_000, SyncFault::AfterRemoteEffect, 16, 4)
        .await
        .expect_err("fault must leave the applied effects recoverable");
    let recovered = reconciler
        .run_batch_once(3_000, SyncFault::None, 16, 4)
        .await
        .unwrap();

    assert_eq!(recovered.selected, 8);
    assert_eq!(recovered.verified, 8);
    assert_eq!(recovered.pending, 0);
    assert_eq!(recovered.conflicts, 0);
    assert_eq!(remote.effect_calls(), 8);
    assert_eq!(remote.checkpoints(), 1);
    assert_eq!(remote.exports(), 4);
    assert_eq!(store.sync_backlog(4_000).await.unwrap().pending, 0);
}

#[tokio::test]
async fn failed_exact_lane_does_not_block_independent_batch_items() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    for index in 0..4 {
        store
            .memory_add(
                memory_add_for(
                    &format!("failure-receipt-{index}"),
                    &format!("failure-memory-{index}"),
                    &format!("failure content {index}"),
                ),
                MutationFault::None,
            )
            .await
            .unwrap();
    }
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    remote.fail_effect(TransportKind::Cloudflare);
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

    let report = reconciler
        .run_batch_once(2_000, SyncFault::None, 8, 4)
        .await
        .unwrap();

    assert_eq!(report.selected, 4);
    assert_eq!(report.verified, 3);
    assert_eq!(report.pending, 1);
    assert_eq!(report.conflicts, 0);
    assert_eq!(remote.effect_calls(), 4);
    assert_eq!(remote.checkpoints(), 1);
    assert_eq!(remote.exports(), 3);
    assert_eq!(store.sync_backlog(3_000).await.unwrap().pending, 1);
}

#[tokio::test]
async fn conflicted_attempt_does_not_block_a_later_independent_batch() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .apply_domain_mutation(
            DomainMutationRequest {
                receipt_id: "conflict-source-receipt".to_string(),
                operation_id: "conflict-source-operation".to_string(),
                operation: "create_artifact".to_string(),
                operation_key: "conflict-source-key".to_string(),
                principal_id: "principal-a".to_string(),
                space_id: "space-a".to_string(),
                subject_edge_id: "conflict-source".to_string(),
                input: json!({"content": "artifact body"}),
                result: json!({"artifact_id": "conflict-source"}),
                state: OperationState::Completed,
                effects: vec![MutationEffect::PutObject(ObjectWrite {
                    edge_id: "conflict-source".to_string(),
                    object_type: "Source".to_string(),
                    canonical: json!({
                        "id": "conflict-source",
                        "space_id": "space-a",
                        "content": "artifact body"
                    }),
                    labels: vec![],
                    recorded_at_unix_ms: Some(1_000),
                    event_start: None,
                })],
                now_unix_ms: 1_000,
            },
            MutationFault::None,
        )
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Source");
    remote.complete_family("Memory");
    remote.return_unknown_effects(1, false);
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    let conflicted = reconciler
        .run_batch_once(2_000, SyncFault::None, 8, 4)
        .await
        .unwrap();
    assert_eq!(conflicted.conflicts, 1);

    store
        .memory_add(
            memory_add_for(
                "after-conflict-receipt",
                "after-conflict-memory",
                "independent content",
            ),
            MutationFault::None,
        )
        .await
        .unwrap();
    let independent = reconciler
        .run_batch_once(3_000, SyncFault::None, 8, 4)
        .await
        .unwrap();

    assert_eq!(independent.verified, 1);
    assert_eq!(
        remote.object_content("after-conflict-memory").as_deref(),
        Some("independent content")
    );
}

#[tokio::test]
async fn remote_write_authority_is_bound_to_one_store_generation() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = authorized_store(&root);
    let authority = store
        .remote_write_authority("nmem-edge@127.0.0.1:14242", "remote-primary")
        .await
        .unwrap();
    let other = authorized_store(temp.path().join("other-state"));
    assert!(Reconciler::with_remote_write_authority(
        other,
        FakeRemote::default(),
        pool(),
        authority.clone(),
    )
    .is_err());

    drop(store);
    let reopened = authorized_store(&root);
    assert!(Reconciler::with_remote_write_authority(
        reopened,
        FakeRemote::default(),
        pool(),
        authority,
    )
    .is_err());
}

fn memory_add(receipt_id: &str) -> MemoryAddRequest {
    MemoryAddRequest {
        receipt_id: receipt_id.to_string(),
        edge_id: Some("memory-a".to_string()),
        space_id: "space-a".to_string(),
        content: "durable local memory".to_string(),
        title: Some("Memory A".to_string()),
        labels: vec!["sync".to_string()],
        unit_type: Some("learning".to_string()),
        recorded_at_unix_ms: 1_000,
        event_start: None,
    }
}

fn memory_add_for(receipt_id: &str, edge_id: &str, content: &str) -> MemoryAddRequest {
    MemoryAddRequest {
        receipt_id: receipt_id.to_string(),
        edge_id: Some(edge_id.to_string()),
        space_id: "space-a".to_string(),
        content: content.to_string(),
        title: Some(edge_id.to_string()),
        labels: vec!["sync".to_string()],
        unit_type: Some("learning".to_string()),
        recorded_at_unix_ms: 1_000,
        event_start: None,
    }
}

fn memory_update(receipt_id: &str, content: &str) -> DomainMutationRequest {
    DomainMutationRequest {
        receipt_id: receipt_id.to_string(),
        operation_id: format!("operation-{receipt_id}"),
        operation: "memory_update".to_string(),
        operation_key: receipt_id.to_string(),
        principal_id: "principal-a".to_string(),
        space_id: "space-a".to_string(),
        subject_edge_id: "memory-a".to_string(),
        input: json!({"memory_id": "memory-a", "content": content}),
        result: json!({"memory_id": "memory-a", "updated": true}),
        state: OperationState::Completed,
        effects: vec![MutationEffect::PutObject(ObjectWrite {
            edge_id: "memory-a".to_string(),
            object_type: "Memory".to_string(),
            canonical: json!({
                "id": "memory-a",
                "space_id": "space-a",
                "type": "Memory",
                "content": content,
                "title": "Memory A",
                "labels": ["sync"]
            }),
            labels: vec!["sync".to_string()],
            recorded_at_unix_ms: Some(1_000),
            event_start: None,
        })],
        now_unix_ms: 1_500,
    }
}

fn memory_update_for(receipt_id: &str, edge_id: &str, content: &str) -> DomainMutationRequest {
    let mut request = memory_update(receipt_id, content);
    request.subject_edge_id = edge_id.to_string();
    request.operation_key = receipt_id.to_string();
    if let MutationEffect::PutObject(write) = &mut request.effects[0] {
        write.edge_id = edge_id.to_string();
        write.canonical["id"] = json!(edge_id);
        write.canonical["title"] = json!(edge_id);
    }
    request
}

fn memory_delete(receipt_id: &str, now_unix_ms: i64) -> DomainMutationRequest {
    DomainMutationRequest {
        receipt_id: receipt_id.to_string(),
        operation_id: format!("operation-{receipt_id}"),
        operation: "memory_delete".to_string(),
        operation_key: receipt_id.to_string(),
        principal_id: "principal-a".to_string(),
        space_id: "space-a".to_string(),
        subject_edge_id: "memory-a".to_string(),
        input: json!({"memory_id": "memory-a"}),
        result: json!({"deleted": ["memory-a"]}),
        state: OperationState::Completed,
        effects: vec![MutationEffect::TombstoneObject {
            edge_id: "memory-a".to_string(),
            retention_until_unix_ms: now_unix_ms + 90 * 24 * 60 * 60 * 1_000,
        }],
        now_unix_ms,
    }
}

#[tokio::test]
async fn crash_after_remote_effect_recovers_from_snapshot_without_duplicate_effect() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = authorized_store(&root);
    let added = store
        .memory_add(memory_add("receipt-memory-a"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

    let error = reconciler
        .run_once(2_000, SyncFault::AfterRemoteEffect)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("after remote effect"));
    assert_eq!(remote.effect_calls(), 1);
    assert_eq!(
        store
            .outbox_sync_status(&added.outbox_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        AttemptState::IntentPersisted
    );
    drop(reconciler);
    drop(store);

    let reopened = authorized_store(&root);
    let mut recovered = authorized_reconciler(reopened.clone(), remote.clone(), pool()).await;
    let report = recovered.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(report.outcome, SyncOutcome::Verified);
    assert_eq!(remote.effect_calls(), 1, "must infer the prior effect");
    assert_eq!(reopened.counts().await.unwrap().outbox_applied, 1);
    let status = reopened
        .outbox_sync_status(&added.outbox_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.state, AttemptState::Verified);
    assert_ne!(
        status.first_observation_snapshot,
        status.second_observation_snapshot
    );
}

#[tokio::test]
async fn pending_ai_operation_cannot_sync_provisional_state_across_restart() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = authorized_store(&root);
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let registry = ToolRegistry::with_provider(
        store.clone(),
        Arc::new(BlockingSkillProvider {
            started: Arc::clone(&started),
            release,
        }),
    )
    .unwrap();
    let context = ToolContext {
        principal_id: "principal-a".to_string(),
        space_id: "space-a".to_string(),
        agent_id: "agent-a".to_string(),
        source_app: "test".to_string(),
        request_id: Some("skill-sync-race".to_string()),
    };
    let blocked_registry = registry.clone();
    let blocked_context = context.clone();
    let blocked = tokio::spawn(async move {
        blocked_registry
            .call(
                blocked_context,
                "create_skill",
                json!({"name": "Recovered skill", "purpose": "prove settled sync"}),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), started.notified())
        .await
        .expect("skill provider did not start");

    let operation_id: String = Connection::open(store.database_path())
        .unwrap()
        .query_row(
            "SELECT operation_id FROM operations
             WHERE operation = 'create_skill' AND state = 'pending'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Skill");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    assert_eq!(
        remote.effect_calls(),
        0,
        "pending operation must not publish provisional state"
    );

    blocked.abort();
    let _ = blocked.await;
    drop(reconciler);
    drop(registry);
    drop(store);

    let reopened = authorized_store(&root);
    let mut recovered = authorized_reconciler(reopened.clone(), remote.clone(), pool()).await;
    recovered.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(
        remote.effect_calls(),
        0,
        "restart must preserve the pending-operation gate"
    );

    let resumed =
        ToolRegistry::with_provider(reopened.clone(), Arc::new(CompletingSkillProvider)).unwrap();
    resumed
        .call(
            context,
            "create_skill",
            json!({"name": "Recovered skill", "purpose": "prove settled sync"}),
        )
        .await
        .unwrap();
    assert_eq!(
        reopened
            .read_operation(&operation_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        OperationState::Completed
    );

    recovered.run_once(4_000, SyncFault::None).await.unwrap();
    assert_eq!(remote.effect_calls(), 1);
    let status = reopened
        .mutation_status(
            &operation_id,
            "principal-a",
            &BTreeSet::from(["space-a".to_string()]),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.remote.state, RemoteConvergenceState::Observed);
    assert_eq!(status.remote.outbox_state, "applied");
    assert_eq!(status.remote.attempt_state.as_deref(), Some("verified"));
    assert!(status.remote.checkpoint.is_some());
    assert!(status.remote.verified_snapshot.is_none());
}

#[tokio::test]
async fn terminal_state_gate_does_not_block_durable_scheduled_operations() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .apply_domain_mutation(
            DomainMutationRequest {
                receipt_id: "receipt-scheduled".to_string(),
                operation_id: "operation-scheduled".to_string(),
                operation: "schedule_follow_up".to_string(),
                operation_key: "scheduled-key".to_string(),
                principal_id: "principal-a".to_string(),
                space_id: "space-a".to_string(),
                subject_edge_id: "scheduled-event".to_string(),
                input: json!({
                    "note": "review convergence",
                    "scheduled_at": "2999-01-01T00:00:00Z"
                }),
                result: json!({
                    "event_id": "scheduled-event",
                    "operation_id": "operation-scheduled",
                    "status": "pending"
                }),
                state: OperationState::Pending,
                effects: vec![MutationEffect::PutObject(ObjectWrite {
                    edge_id: "scheduled-event".to_string(),
                    object_type: "FeedEvent".to_string(),
                    canonical: json!({
                        "event_id": "scheduled-event",
                        "space_id": "space-a",
                        "state": "pending",
                        "type": "FeedEvent"
                    }),
                    labels: vec![],
                    recorded_at_unix_ms: Some(1_000),
                    event_start: None,
                })],
                now_unix_ms: 1_000,
            },
            MutationFault::None,
        )
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("FeedEvent");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

    reconciler.run_once(2_000, SyncFault::None).await.unwrap();

    assert_eq!(remote.effect_calls(), 1);
    let status = store
        .mutation_status(
            "operation-scheduled",
            "principal-a",
            &BTreeSet::from(["space-a".to_string()]),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.remote.state, RemoteConvergenceState::Observed);
    assert_eq!(status.remote.outbox_state, "applied");
}

#[tokio::test]
async fn non_retry_policy_acks_explicit_success_after_checkpoint() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    let request = DomainMutationRequest {
        receipt_id: "receipt-artifact".to_string(),
        operation_id: "operation-artifact".to_string(),
        operation: "create_artifact".to_string(),
        operation_key: "artifact-key".to_string(),
        principal_id: "principal-a".to_string(),
        space_id: "space-a".to_string(),
        subject_edge_id: "artifact-a".to_string(),
        input: json!({"content": "artifact body"}),
        result: json!({"artifact_id": "artifact-a"}),
        state: OperationState::Completed,
        effects: vec![MutationEffect::PutObject(ObjectWrite {
            edge_id: "artifact-a".to_string(),
            object_type: "Source".to_string(),
            canonical: json!({"id": "artifact-a", "content": "artifact body"}),
            labels: vec![],
            recorded_at_unix_ms: Some(1_000),
            event_start: None,
        })],
        now_unix_ms: 1_000,
    };
    store
        .apply_domain_mutation(request, MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Source");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

    let first = reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    assert_eq!(first.outcome, SyncOutcome::Verified);
    assert_eq!(remote.effect_calls(), 1);
    let second = reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(second.outcome, SyncOutcome::Idle);
    assert_eq!(remote.effect_calls(), 1);
    assert!(store.active_conflict("artifact-a").await.unwrap().is_none());
    assert_eq!(store.counts().await.unwrap().outbox_applied, 1);
}

#[tokio::test]
async fn non_retry_checkpoint_failure_resumes_without_replaying_effect() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .apply_domain_mutation(
            DomainMutationRequest {
                receipt_id: "receipt-non-retry-checkpoint".to_string(),
                operation_id: "operation-non-retry-checkpoint".to_string(),
                operation: "create_artifact".to_string(),
                operation_key: "artifact-checkpoint-key".to_string(),
                principal_id: "principal-a".to_string(),
                space_id: "space-a".to_string(),
                subject_edge_id: "artifact-checkpoint".to_string(),
                input: json!({"content": "artifact body"}),
                result: json!({"artifact_id": "artifact-checkpoint"}),
                state: OperationState::Completed,
                effects: vec![MutationEffect::PutObject(ObjectWrite {
                    edge_id: "artifact-checkpoint".to_string(),
                    object_type: "Source".to_string(),
                    canonical: json!({"id": "artifact-checkpoint", "content": "artifact body"}),
                    labels: vec![],
                    recorded_at_unix_ms: Some(1_000),
                    event_start: None,
                })],
                now_unix_ms: 1_000,
            },
            MutationFault::None,
        )
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Source");
    remote.fail_checkpoint(TransportKind::Cloudflare);
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

    let first = reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    assert_eq!(first.outcome, SyncOutcome::Pending);
    assert_eq!(remote.effect_calls(), 1);
    let second = reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(second.outcome, SyncOutcome::Verified);
    assert_eq!(remote.effect_calls(), 1);
    assert_eq!(store.counts().await.unwrap().outbox_applied, 1);
}

#[test]
fn remote_errors_keep_transport_failure_classification() {
    let error = RemoteError::new(TransportFailure::HttpStatus(530), "tunnel unavailable");
    assert_eq!(error.failure(), &TransportFailure::HttpStatus(530));
}

#[tokio::test]
async fn reconciler_fails_over_and_reports_offline_only_when_both_paths_fail() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    let remote = FakeRemote::default();
    remote.fail_initialization(TransportKind::Cloudflare);
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    let report = reconciler.run_once(1_000, SyncFault::None).await.unwrap();
    assert_eq!(report.outcome, SyncOutcome::Idle);
    assert_eq!(report.transport, Some(TransportKind::Tailscale));
    assert_eq!(
        remote.initialize_calls(),
        vec![TransportKind::Cloudflare, TransportKind::Tailscale]
    );

    store
        .memory_add(memory_add("receipt-offline"), MutationFault::None)
        .await
        .unwrap();
    let before = store.sync_backlog(1_500).await.unwrap();
    let offline = FakeRemote::default();
    offline.fail_initialization(TransportKind::Cloudflare);
    offline.fail_initialization(TransportKind::Tailscale);
    let mut reconciler = authorized_reconciler(store.clone(), offline, pool()).await;
    let report = reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    assert_eq!(report.outcome, SyncOutcome::Offline);
    assert!(store
        .read_object("space-a", "memory-a")
        .await
        .unwrap()
        .is_some());
    let after = store.sync_backlog(2_000).await.unwrap();
    assert_eq!(after.pending, 1);
    assert!(after.oldest_age_ms > before.oldest_age_ms);
}

#[tokio::test]
async fn every_sync_boundary_recovers_to_one_semantic_effect() {
    for fault in [
        SyncFault::AfterPlan,
        SyncFault::AfterIntent,
        SyncFault::AfterRemoteEffect,
        SyncFault::AfterEffectObservation,
        SyncFault::AfterCheckpoint,
        SyncFault::AfterFirstVerification,
    ] {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("state");
        let store = authorized_store(&root);
        let added = store
            .memory_add(memory_add("receipt-boundary"), MutationFault::None)
            .await
            .unwrap();
        let remote = FakeRemote::default();
        remote.complete_family("Memory");
        let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
        let error = reconciler.run_once(2_000, fault).await.unwrap_err();
        assert!(error.to_string().contains("fault injection"), "{fault:?}");
        drop(reconciler);
        drop(store);

        let reopened = authorized_store(&root);
        let mut recovered = authorized_reconciler(reopened.clone(), remote.clone(), pool()).await;
        let report = recovered.run_once(3_000, SyncFault::None).await.unwrap();
        assert_eq!(report.outcome, SyncOutcome::Verified, "{fault:?}");
        assert_eq!(remote.effect_calls(), 1, "{fault:?}");
        assert_eq!(
            reopened
                .outbox_sync_status(&added.outbox_id)
                .await
                .unwrap()
                .unwrap()
                .state,
            AttemptState::Verified,
            "{fault:?}"
        );
    }
}

#[tokio::test]
async fn ambiguous_exact_effect_waits_for_snapshot_before_retrying() {
    for apply_before_timeout in [false, true] {
        let temp = TempDir::new().unwrap();
        let store = authorized_store(temp.path().join("state"));
        let added = store
            .memory_add(memory_add("receipt-timeout"), MutationFault::None)
            .await
            .unwrap();
        let remote = FakeRemote::default();
        remote.complete_family("Memory");
        remote.return_unknown_effects(1, apply_before_timeout);
        let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

        let first = reconciler.run_once(2_000, SyncFault::None).await.unwrap();
        assert_eq!(first.outcome, SyncOutcome::Pending);
        assert_eq!(
            store
                .outbox_sync_status(&added.outbox_id)
                .await
                .unwrap()
                .unwrap()
                .state,
            AttemptState::AwaitingSnapshot
        );
        let second = reconciler.run_once(3_000, SyncFault::None).await.unwrap();
        assert_eq!(second.outcome, SyncOutcome::Verified);
        assert_eq!(
            remote.effect_calls(),
            if apply_before_timeout { 1 } else { 2 }
        );
    }
}

#[tokio::test]
async fn incomplete_family_cannot_turn_remote_omission_into_a_delete() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("receipt-base"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    assert_eq!(
        reconciler
            .run_once(2_000, SyncFault::None)
            .await
            .unwrap()
            .outcome,
        SyncOutcome::Verified
    );

    remote.remove_object("memory-a");
    remote.set_family_complete("Memory", false);
    let report = reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(report.outcome, SyncOutcome::Idle);
    assert!(store
        .read_object("space-a", "memory-a")
        .await
        .unwrap()
        .is_some());
    assert_eq!(store.counts().await.unwrap().tombstones, 0);
}

#[tokio::test]
async fn remote_only_delete_requires_two_complete_snapshots_before_local_apply() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("receipt-base"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    remote.remove_object("memory-a");

    let first = reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(first.outcome, SyncOutcome::Idle);
    assert!(store
        .read_object("space-a", "memory-a")
        .await
        .unwrap()
        .is_some());
    let second = reconciler.run_once(4_000, SyncFault::None).await.unwrap();
    assert_eq!(second.outcome, SyncOutcome::RemoteApplied);
    assert!(store
        .read_object("space-a", "memory-a")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn remote_memory_label_change_rebuilds_the_local_label_projection() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("receipt-label-base"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    remote.replace_object_labels("memory-a", &["remote-label"]);

    reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(
        reconciler
            .run_once(4_000, SyncFault::None)
            .await
            .unwrap()
            .outcome,
        SyncOutcome::RemoteApplied
    );
    let labelled = store
        .query_objects(nmem_edge::store::ObjectQuery {
            space_id: "space-a".to_string(),
            object_types: vec!["Memory".to_string()],
            labels: vec!["remote-label".to_string()],
            text: None,
            limit: 10,
            offset: 0,
        })
        .await
        .unwrap();
    assert_eq!(labelled.len(), 1);
}

#[tokio::test]
async fn bootstrap_remote_origin_is_the_initial_base_for_remote_deletion() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("receipt-bootstrap-origin"), MutationFault::None)
        .await
        .unwrap();
    Connection::open(store.database_path())
        .unwrap()
        .execute_batch(
            "UPDATE canonical_objects SET origin = 'remote' WHERE edge_id = 'memory-a';
             UPDATE outbox SET state = 'cancelled' WHERE edge_id = 'memory-a';",
        )
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote, pool()).await;

    let first = reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    assert_eq!(first.outcome, SyncOutcome::Idle);
    assert!(store
        .read_object("space-a", "memory-a")
        .await
        .unwrap()
        .is_some());
    let second = reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(second.outcome, SyncOutcome::RemoteApplied);
    assert!(store
        .read_object("space-a", "memory-a")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn divergent_updates_preserve_each_conflict_generation_without_remote_effect() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("receipt-base"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    let effects_at_base = remote.effect_calls();

    store
        .apply_domain_mutation(
            memory_update("receipt-local-1", "local one"),
            MutationFault::None,
        )
        .await
        .unwrap();
    remote.replace_object_content("memory-a", "remote one");
    let first = reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(first.outcome, SyncOutcome::Conflict);
    let conflict_one = store.active_conflict("memory-a").await.unwrap().unwrap();
    assert_eq!(conflict_one.generation, 1);
    assert_eq!(
        store
            .conflict_candidates(&conflict_one.conflict_id)
            .await
            .unwrap()
            .len(),
        3
    );

    store
        .apply_domain_mutation(
            memory_update("receipt-local-2", "local two"),
            MutationFault::None,
        )
        .await
        .unwrap();
    let second = reconciler.run_once(4_000, SyncFault::None).await.unwrap();
    assert_eq!(second.outcome, SyncOutcome::Conflict);
    let conflict_two = store.active_conflict("memory-a").await.unwrap().unwrap();
    assert_eq!(conflict_two.generation, 2);
    assert_ne!(conflict_one.conflict_id, conflict_two.conflict_id);
    assert_eq!(
        store
            .conflict_candidates(&conflict_one.conflict_id)
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(remote.effect_calls(), effects_at_base);
}

#[tokio::test]
async fn conflict_preview_expires_when_remote_evidence_changes() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("receipt-base"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    store
        .apply_domain_mutation(
            memory_update("receipt-local-conflict", "local"),
            MutationFault::None,
        )
        .await
        .unwrap();
    remote.replace_object_content("memory-a", "remote one");
    reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    let first = store.active_conflict("memory-a").await.unwrap().unwrap();
    let gate = ConflictReviewGate::new(store.clone());
    let review = gate.review(&first.conflict_id).await.unwrap();
    assert_eq!(review.candidates.len(), 3);
    assert!(review
        .semantic_diff
        .changes
        .iter()
        .any(|change| change.path == "content"));
    let preview = gate
        .preview(ConflictPreviewRequest {
            conflict_id: first.conflict_id.clone(),
            choice: ConflictChoice::Remote,
        })
        .await
        .unwrap();
    assert_eq!(preview.conflict_generation, first.generation);
    assert_eq!(preview.base_digest, first.base_digest);
    assert_eq!(preview.proposed_result_digest.len(), 64);
    assert_eq!(preview.preview_digest.len(), 64);

    remote.replace_object_content("memory-a", "remote two");
    let stale = gate
        .apply(
            ConflictApplyRequest {
                target: PRODUCTION_TARGET.to_string(),
                confirmation: PRODUCTION_TARGET.to_string(),
                preview_id: preview.preview_id.clone(),
                preview_confirmation: preview.preview_id,
            },
            remote.clone(),
            pool(),
        )
        .await
        .unwrap();
    let ConflictResolutionOutcome::Stale {
        conflict_id,
        generation,
    } = stale.receipt.outcome
    else {
        panic!("concurrent remote change must stale the decision");
    };
    assert!(!stale.replayed);
    assert_eq!(stale.receipt.receipt_digest.len(), 64);
    assert_eq!(generation, 2);
    assert_ne!(conflict_id, first.conflict_id);
    assert_eq!(
        store
            .conflict_candidates(&first.conflict_id)
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        store
            .read_object("space-a", "memory-a")
            .await
            .unwrap()
            .unwrap()
            .canonical["content"],
        "local"
    );

    let current = store.active_conflict("memory-a").await.unwrap().unwrap();
    let preview = gate
        .preview(ConflictPreviewRequest {
            conflict_id: current.conflict_id.clone(),
            choice: ConflictChoice::Remote,
        })
        .await
        .unwrap();
    let sibling_preview = gate
        .preview(ConflictPreviewRequest {
            conflict_id: current.conflict_id,
            choice: ConflictChoice::Remote,
        })
        .await
        .unwrap();
    let resolved = gate
        .apply(
            ConflictApplyRequest {
                target: PRODUCTION_TARGET.to_string(),
                confirmation: PRODUCTION_TARGET.to_string(),
                preview_id: preview.preview_id.clone(),
                preview_confirmation: preview.preview_id,
            },
            remote.clone(),
            pool(),
        )
        .await
        .unwrap();
    assert_eq!(
        resolved.receipt.outcome,
        ConflictResolutionOutcome::Resolved
    );
    assert!(store.active_conflict("memory-a").await.unwrap().is_none());
    let exports_before_sibling = remote.export_calls();
    let sibling = gate
        .apply(
            ConflictApplyRequest {
                target: PRODUCTION_TARGET.to_string(),
                confirmation: PRODUCTION_TARGET.to_string(),
                preview_id: sibling_preview.preview_id.clone(),
                preview_confirmation: sibling_preview.preview_id,
            },
            remote.clone(),
            pool(),
        )
        .await
        .unwrap();
    assert!(matches!(
        sibling.receipt.outcome,
        ConflictResolutionOutcome::Stale { .. }
    ));
    assert_eq!(remote.export_calls(), exports_before_sibling);
    assert_eq!(
        store
            .read_object("space-a", "memory-a")
            .await
            .unwrap()
            .unwrap()
            .canonical["content"],
        "remote two"
    );
}

#[tokio::test]
async fn conflict_apply_accepts_complete_remote_absence_for_deleted_candidate() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("receipt-base"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    store
        .apply_domain_mutation(memory_delete("receipt-delete", 3_000), MutationFault::None)
        .await
        .unwrap();
    reconciler.run_once(4_000, SyncFault::None).await.unwrap();

    {
        let connection = Connection::open(store.database_path()).unwrap();
        let (snapshot_id, prior_digest): (String, String) = connection
            .query_row(
                "SELECT base.snapshot_id, tombstone.base_digest
                 FROM sync_bases AS base
                 JOIN tombstones AS tombstone ON tombstone.edge_id = base.edge_id
                 WHERE base.edge_id = 'memory-a'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let deleted = Candidate::deleted(&prior_digest);
        let deleted_json = serde_json::to_string(&deleted).unwrap();
        let deleted_digest = deleted.digest().unwrap().to_string();
        connection
            .execute(
                "INSERT INTO conflicts(
                    conflict_id, edge_id, conflict_generation, base_digest,
                    state, created_at_unix_ms, snapshot_id
                 ) VALUES('conflict-deleted-absence', 'memory-a', 1, ?1, 'open', 5_000, ?2)",
                params![deleted_digest, snapshot_id],
            )
            .unwrap();
        for side in ["base", "local", "remote"] {
            connection
                .execute(
                    "INSERT INTO conflict_candidates(
                        conflict_id, side, canonical_digest, canonical_json
                     ) VALUES('conflict-deleted-absence', ?1, ?2, ?3)",
                    params![side, deleted_digest, deleted_json],
                )
                .unwrap();
        }
    }

    let gate = ConflictReviewGate::new(store.clone());
    let preview = gate
        .preview(ConflictPreviewRequest {
            conflict_id: "conflict-deleted-absence".to_string(),
            choice: ConflictChoice::Remote,
        })
        .await
        .unwrap();
    let applied = gate
        .apply(
            ConflictApplyRequest {
                target: PRODUCTION_TARGET.to_string(),
                confirmation: PRODUCTION_TARGET.to_string(),
                preview_id: preview.preview_id.clone(),
                preview_confirmation: preview.preview_id.clone(),
            },
            remote,
            pool(),
        )
        .await
        .unwrap();

    assert_eq!(preview.proposed_result_digest.len(), 64);
    assert_eq!(applied.receipt.outcome, ConflictResolutionOutcome::Resolved);
    assert!(store.active_conflict("memory-a").await.unwrap().is_none());
    let unresolved: i64 = Connection::open(store.database_path())
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM conflicts WHERE state IN ('open', 'resolution_pending')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(unresolved, 0);
}

#[tokio::test]
async fn conflict_preflight_rejects_local_change_without_remote_export() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("receipt-base"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    store
        .apply_domain_mutation(
            memory_update("receipt-local-conflict", "local one"),
            MutationFault::None,
        )
        .await
        .unwrap();
    remote.replace_object_content("memory-a", "remote one");
    reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    let conflict = store.active_conflict("memory-a").await.unwrap().unwrap();
    let gate = ConflictReviewGate::new(store.clone());
    let preview = gate
        .preview(ConflictPreviewRequest {
            conflict_id: conflict.conflict_id,
            choice: ConflictChoice::Remote,
        })
        .await
        .unwrap();

    store
        .apply_domain_mutation(
            memory_update("receipt-after-preview", "local two"),
            MutationFault::None,
        )
        .await
        .unwrap();
    let exports_before = remote.export_calls();
    let expired = gate
        .preflight(&ConflictApplyRequest {
            target: PRODUCTION_TARGET.to_string(),
            confirmation: PRODUCTION_TARGET.to_string(),
            preview_id: preview.preview_id.clone(),
            preview_confirmation: preview.preview_id,
        })
        .await
        .unwrap()
        .unwrap();
    assert!(!expired.replayed);
    assert!(matches!(
        expired.receipt.outcome,
        ConflictResolutionOutcome::Stale { .. }
    ));
    assert_eq!(remote.export_calls(), exports_before);
}

#[tokio::test]
async fn conflict_apply_requires_owner_confirmation_and_complete_fresh_snapshot() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = authorized_store(&root);
    store
        .memory_add(memory_add("receipt-base"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    store
        .apply_domain_mutation(
            memory_update("receipt-local-choice", "local wins"),
            MutationFault::None,
        )
        .await
        .unwrap();
    remote.replace_object_content("memory-a", "remote loses");
    reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    let conflict = store.active_conflict("memory-a").await.unwrap().unwrap();
    let gate = ConflictReviewGate::new(store.clone());
    let listed = gate.list(16).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].conflict_id, conflict.conflict_id);
    let conflict_id = conflict.conflict_id.clone();
    let preview = gate
        .preview(ConflictPreviewRequest {
            conflict_id: conflict_id.clone(),
            choice: ConflictChoice::Local,
        })
        .await
        .unwrap();
    let competing_preview = gate
        .preview(ConflictPreviewRequest {
            conflict_id: conflict_id.clone(),
            choice: ConflictChoice::Remote,
        })
        .await
        .unwrap();
    let preview_id = preview.preview_id.clone();
    let exports_before = remote.export_calls();
    assert!(gate
        .apply(
            ConflictApplyRequest {
                target: PRODUCTION_TARGET.to_string(),
                confirmation: "wrong-target".to_string(),
                preview_id: preview.preview_id.clone(),
                preview_confirmation: preview.preview_id.clone(),
            },
            remote.clone(),
            pool(),
        )
        .await
        .is_err());
    assert_eq!(remote.export_calls(), exports_before);

    remote.set_family_complete("Memory", false);
    assert!(gate
        .apply(
            ConflictApplyRequest {
                target: PRODUCTION_TARGET.to_string(),
                confirmation: PRODUCTION_TARGET.to_string(),
                preview_id: preview.preview_id.clone(),
                preview_confirmation: preview.preview_id.clone(),
            },
            remote.clone(),
            pool(),
        )
        .await
        .is_err());
    assert_eq!(
        store
            .active_conflict("memory-a")
            .await
            .unwrap()
            .unwrap()
            .state,
        "open"
    );

    remote.set_family_complete("Memory", true);
    let pending = gate
        .apply(
            ConflictApplyRequest {
                target: PRODUCTION_TARGET.to_string(),
                confirmation: PRODUCTION_TARGET.to_string(),
                preview_id: preview.preview_id.clone(),
                preview_confirmation: preview.preview_id.clone(),
            },
            remote.clone(),
            pool(),
        )
        .await
        .unwrap();
    assert_eq!(
        pending.receipt.outcome,
        ConflictResolutionOutcome::PendingRemote
    );
    assert_eq!(
        store
            .active_conflict("memory-a")
            .await
            .unwrap()
            .unwrap()
            .state,
        "resolution_pending"
    );
    assert!(gate
        .preview(ConflictPreviewRequest {
            conflict_id,
            choice: ConflictChoice::Remote,
        })
        .await
        .is_err());
    let exports_before_competing_preview = remote.export_calls();
    let expired = gate
        .apply(
            ConflictApplyRequest {
                target: PRODUCTION_TARGET.to_string(),
                confirmation: PRODUCTION_TARGET.to_string(),
                preview_id: competing_preview.preview_id.clone(),
                preview_confirmation: competing_preview.preview_id,
            },
            remote.clone(),
            pool(),
        )
        .await
        .unwrap();
    assert!(!expired.replayed);
    assert!(matches!(
        expired.receipt.outcome,
        ConflictResolutionOutcome::Stale { .. }
    ));
    assert_eq!(remote.export_calls(), exports_before_competing_preview);
    assert_eq!(
        store
            .read_object("space-a", "memory-a")
            .await
            .unwrap()
            .unwrap()
            .canonical["content"],
        "local wins"
    );
    let replay_request = ConflictApplyRequest {
        target: PRODUCTION_TARGET.to_string(),
        confirmation: PRODUCTION_TARGET.to_string(),
        preview_id: preview.preview_id.clone(),
        preview_confirmation: preview.preview_id.clone(),
    };
    let preflight_replay = gate.preflight(&replay_request).await.unwrap().unwrap();
    assert!(preflight_replay.replayed);
    assert_eq!(preflight_replay.receipt, pending.receipt);
    let exports_after_apply = remote.export_calls();
    let replayed = gate
        .apply(
            ConflictApplyRequest {
                target: PRODUCTION_TARGET.to_string(),
                confirmation: PRODUCTION_TARGET.to_string(),
                preview_id: preview.preview_id.clone(),
                preview_confirmation: preview.preview_id.clone(),
            },
            remote.clone(),
            pool(),
        )
        .await
        .unwrap();
    assert!(replayed.replayed);
    assert_eq!(replayed.receipt, pending.receipt);
    assert_eq!(remote.export_calls(), exports_after_apply);
    let connection = Connection::open(store.database_path()).unwrap();
    let immutable = connection
        .execute(
            "UPDATE conflict_resolution_receipts
             SET applied_at_unix_ms = applied_at_unix_ms + 1
             WHERE preview_id = ?1",
            [&preview_id],
        )
        .unwrap_err();
    assert!(immutable.to_string().contains("immutable"));
    for table in [
        "conflict_resolution_receipts",
        "conflict_resolution_previews",
    ] {
        let deletion = connection
            .execute(
                &format!("DELETE FROM {table} WHERE preview_id = ?1"),
                [&preview_id],
            )
            .unwrap_err();
        assert!(deletion.to_string().contains("append-only"));
    }
    drop(connection);

    let report = reconciler.run_once(5_000, SyncFault::None).await.unwrap();
    assert_eq!(report.outcome, SyncOutcome::Verified);
    assert!(store.active_conflict("memory-a").await.unwrap().is_none());
    drop(reconciler);
    drop(gate);
    drop(store);

    let reopened = authorized_store(&root);
    let reopened_gate = ConflictReviewGate::new(reopened);
    let exports_before_restart_replay = remote.export_calls();
    let replayed_after_restart = reopened_gate
        .apply(
            ConflictApplyRequest {
                target: PRODUCTION_TARGET.to_string(),
                confirmation: PRODUCTION_TARGET.to_string(),
                preview_id: preview_id.clone(),
                preview_confirmation: preview_id,
            },
            remote.clone(),
            pool(),
        )
        .await
        .unwrap();
    assert!(replayed_after_restart.replayed);
    assert_eq!(replayed_after_restart.receipt, pending.receipt);
    assert_eq!(remote.export_calls(), exports_before_restart_replay);
}

#[tokio::test]
async fn verified_delete_retains_tombstone_until_every_clearance_condition_holds() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("receipt-base"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote, pool()).await;
    reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    store
        .apply_domain_mutation(memory_delete("receipt-delete", 3_000), MutationFault::None)
        .await
        .unwrap();

    let report = reconciler.run_once(4_000, SyncFault::None).await.unwrap();
    assert_eq!(report.outcome, SyncOutcome::Verified);
    assert_eq!(
        store
            .sync_run_states(report.run_id.as_deref().unwrap())
            .await
            .unwrap(),
        vec![
            "planned",
            "effect_intent",
            "effect_observed",
            "checkpointed",
            "observed_once",
            "verified"
        ]
    );
    assert_eq!(store.counts().await.unwrap().tombstones, 1);
    assert_eq!(store.collect_tombstones(5_000).await.unwrap(), 0);
    assert_eq!(
        store
            .collect_tombstones(3_000 + 91 * 24 * 60 * 60 * 1_000)
            .await
            .unwrap(),
        1
    );
    assert_eq!(store.counts().await.unwrap().tombstones, 0);
}

#[tokio::test]
async fn effect_transport_failure_rebinds_before_recovery() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    let added = store
        .memory_add(memory_add("receipt-failover"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    remote.fail_effect(TransportKind::Cloudflare);
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

    let first = reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    assert_eq!(first.outcome, SyncOutcome::Pending);
    assert_eq!(
        store
            .outbox_sync_status(&added.outbox_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        AttemptState::AwaitingSnapshot
    );
    let second = reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(second.outcome, SyncOutcome::Verified);
    assert_eq!(
        remote.initialize_calls(),
        vec![TransportKind::Cloudflare, TransportKind::Tailscale]
    );
}

#[tokio::test]
async fn checkpoint_and_verification_transport_failures_resume_on_the_other_path() {
    for fail_verification in [false, true] {
        let temp = TempDir::new().unwrap();
        let store = authorized_store(temp.path().join("state"));
        store
            .memory_add(memory_add("receipt-stage-failover"), MutationFault::None)
            .await
            .unwrap();
        let remote = FakeRemote::default();
        remote.complete_family("Memory");
        if fail_verification {
            remote.fail_verification_export(TransportKind::Cloudflare);
        } else {
            remote.fail_checkpoint(TransportKind::Cloudflare);
        }
        let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

        let first = reconciler.run_once(2_000, SyncFault::None).await.unwrap();
        assert_eq!(first.outcome, SyncOutcome::Pending);
        let second = reconciler.run_once(3_000, SyncFault::None).await.unwrap();
        assert_eq!(second.outcome, SyncOutcome::Verified);
        assert_eq!(remote.effect_calls(), 1);
        assert_eq!(
            remote.initialize_calls(),
            vec![TransportKind::Cloudflare, TransportKind::Tailscale]
        );
    }
}

#[tokio::test]
async fn recovered_non_retry_intent_never_repeats_an_ambiguous_effect() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = authorized_store(&root);
    store
        .apply_domain_mutation(
            DomainMutationRequest {
                receipt_id: "receipt-non-retry-crash".to_string(),
                operation_id: "operation-non-retry-crash".to_string(),
                operation: "create_artifact".to_string(),
                operation_key: "artifact-crash-key".to_string(),
                principal_id: "principal-a".to_string(),
                space_id: "space-a".to_string(),
                subject_edge_id: "artifact-crash".to_string(),
                input: json!({"content": "artifact body"}),
                result: json!({"artifact_id": "artifact-crash"}),
                state: OperationState::Completed,
                effects: vec![MutationEffect::PutObject(ObjectWrite {
                    edge_id: "artifact-crash".to_string(),
                    object_type: "Source".to_string(),
                    canonical: json!({"id": "artifact-crash", "content": "artifact body"}),
                    labels: vec![],
                    recorded_at_unix_ms: Some(1_000),
                    event_start: None,
                })],
                now_unix_ms: 1_000,
            },
            MutationFault::None,
        )
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Source");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    reconciler
        .run_once(2_000, SyncFault::AfterRemoteEffect)
        .await
        .unwrap_err();
    assert_eq!(remote.effect_calls(), 1);
    drop(reconciler);
    drop(store);

    let reopened = authorized_store(&root);
    let mut recovered = authorized_reconciler(reopened.clone(), remote.clone(), pool()).await;
    let report = recovered.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(report.outcome, SyncOutcome::Conflict);
    assert_eq!(remote.effect_calls(), 1);
    assert!(reopened
        .active_conflict("artifact-crash")
        .await
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn one_conflicted_lane_does_not_block_an_independent_outbox_lane() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(
            memory_add_for("receipt-base-a", "memory-a", "base a"),
            MutationFault::None,
        )
        .await
        .unwrap();
    store
        .memory_add(
            memory_add_for("receipt-base-b", "memory-b", "base b"),
            MutationFault::None,
        )
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    reconciler.run_once(2_100, SyncFault::None).await.unwrap();
    assert_eq!(remote.effect_calls(), 2);

    store
        .apply_domain_mutation(
            memory_update_for("receipt-update-a", "memory-a", "local a"),
            MutationFault::None,
        )
        .await
        .unwrap();
    store
        .apply_domain_mutation(
            memory_update_for("receipt-update-b", "memory-b", "local b"),
            MutationFault::None,
        )
        .await
        .unwrap();
    remote.replace_object_content("memory-a", "remote a");

    let report = reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(report.outcome, SyncOutcome::Verified);
    assert!(store.active_conflict("memory-a").await.unwrap().is_some());
    assert_eq!(
        remote.object_content("memory-a").as_deref(),
        Some("remote a")
    );
    assert_eq!(
        remote.object_content("memory-b").as_deref(),
        Some("local b")
    );
    assert_eq!(remote.effect_calls(), 3);
}

#[tokio::test]
async fn remote_identity_fields_cannot_rehome_a_local_object() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .memory_add(memory_add("receipt-base"), MutationFault::None)
        .await
        .unwrap();
    let remote = FakeRemote::default();
    remote.complete_family("Memory");
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;
    reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    remote.move_object_to_space("memory-a", "other-space");

    let report = reconciler.run_once(3_000, SyncFault::None).await.unwrap();
    assert_eq!(report.outcome, SyncOutcome::Conflict);
    let conflict = store.active_conflict("memory-a").await.unwrap().unwrap();
    let gate = ConflictReviewGate::new(store.clone());
    let preview = gate
        .preview(ConflictPreviewRequest {
            conflict_id: conflict.conflict_id,
            choice: ConflictChoice::Remote,
        })
        .await
        .unwrap();
    assert!(gate
        .apply(
            ConflictApplyRequest {
                target: PRODUCTION_TARGET.to_string(),
                confirmation: PRODUCTION_TARGET.to_string(),
                preview_id: preview.preview_id.clone(),
                preview_confirmation: preview.preview_id,
            },
            remote.clone(),
            pool(),
        )
        .await
        .is_err());
    assert!(store.active_conflict("memory-a").await.unwrap().is_some());
    let local = store
        .read_object("space-a", "memory-a")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(local.space_id, "space-a");
    assert!(store
        .read_object("other-space", "memory-a")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn non_retry_policy_requires_a_complete_precondition_snapshot() {
    let temp = TempDir::new().unwrap();
    let store = authorized_store(temp.path().join("state"));
    store
        .apply_domain_mutation(
            DomainMutationRequest {
                receipt_id: "receipt-no-precondition".to_string(),
                operation_id: "operation-no-precondition".to_string(),
                operation: "create_artifact".to_string(),
                operation_key: "artifact-no-precondition".to_string(),
                principal_id: "principal-a".to_string(),
                space_id: "space-a".to_string(),
                subject_edge_id: "artifact-no-precondition".to_string(),
                input: json!({"content": "artifact body"}),
                result: json!({"artifact_id": "artifact-no-precondition"}),
                state: OperationState::Completed,
                effects: vec![MutationEffect::PutObject(ObjectWrite {
                    edge_id: "artifact-no-precondition".to_string(),
                    object_type: "Source".to_string(),
                    canonical: json!({
                        "id": "artifact-no-precondition",
                        "content": "artifact body"
                    }),
                    labels: vec![],
                    recorded_at_unix_ms: Some(1_000),
                    event_start: None,
                })],
                now_unix_ms: 1_000,
            },
            MutationFault::None,
        )
        .await
        .unwrap();
    let remote = FakeRemote::default();
    let mut reconciler = authorized_reconciler(store.clone(), remote.clone(), pool()).await;

    let report = reconciler.run_once(2_000, SyncFault::None).await.unwrap();
    assert_eq!(report.outcome, SyncOutcome::Conflict);
    assert_eq!(remote.effect_calls(), 0);
    let conflict = store
        .active_conflict("artifact-no-precondition")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        store
            .conflict_candidates(&conflict.conflict_id)
            .await
            .unwrap()
            .len(),
        2
    );
}
