use serde::Serialize;
use serde_json::{json, Value};

use crate::observability::{StoreMetrics, TransportStatus};
use crate::operator::MAX_CONVERGENCE_AGE_MS;
use crate::sync::compatibility::CompatibilityState;
use crate::sync::progress::SyncRuntimeSnapshot;

use super::{now_unix_ms, service_snapshot, AppState, ServiceSnapshot, STATUS_STORE_TIMEOUT};

const PROVIDER_DEPENDENT_TOOLS: [&str; 3] = [
    "create_skill",
    "memory_relation_suggest",
    "trigger_memory_catchup",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum CapabilityStatus {
    Ready,
    Degraded,
    Blocked,
    Disabled,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum NextSafeAction {
    ConfigureModelProvider,
    ContinueLocalOnly,
    InitializeReplica,
    InstallLocalHandlers,
    ReinitializeSessionAfterRestart,
    RepairLocalStore,
    RepairSearchIndex,
    RestoreRemoteTransport,
    RestartService,
    RetryStatus,
    ReviewConflicts,
    ReviewRemoteCompatibility,
    WaitForRemoteConvergence,
    RefreshSpaceProfile,
}

#[derive(Debug, Serialize)]
pub(super) struct CapabilityPassport {
    version: &'static str,
    observed_at_unix_ms: i64,
    store_generation: Option<u64>,
    dimensions: CapabilityDimensions,
}

#[derive(Debug, Serialize)]
struct CapabilityDimensions {
    local_write: LocalWriteCapability,
    retrieval: RetrievalCapability,
    session_recovery: SessionRecoveryCapability,
    provider_tools: ProviderToolsCapability,
    remote_convergence: RemoteConvergenceCapability,
    space_profile_authority: SpaceProfileCapability,
    conflicts: ConflictCapability,
}

#[derive(Debug, Serialize)]
struct LocalWriteCapability {
    status: CapabilityStatus,
    reason: &'static str,
    next_safe_action: Option<NextSafeAction>,
    durable: bool,
}

#[derive(Debug, Serialize)]
struct RetrievalCapability {
    status: CapabilityStatus,
    reason: &'static str,
    next_safe_action: Option<NextSafeAction>,
    initialized: bool,
    complete: bool,
    store_generation: Option<u64>,
    index_generation: Option<u64>,
    index_lag_generations: Option<u64>,
}

#[derive(Debug, Serialize)]
struct SessionRecoveryCapability {
    status: CapabilityStatus,
    reason: &'static str,
    next_safe_action: Option<NextSafeAction>,
    durable: bool,
}

#[derive(Debug, Serialize)]
struct ProviderToolsCapability {
    status: CapabilityStatus,
    reason: &'static str,
    next_safe_action: Option<NextSafeAction>,
    configured: bool,
    dependent_tools: [&'static str; PROVIDER_DEPENDENT_TOOLS.len()],
}

#[derive(Debug, Serialize)]
struct RemoteConvergenceCapability {
    status: CapabilityStatus,
    reason: &'static str,
    next_safe_action: Option<NextSafeAction>,
    synchronization_enabled: bool,
    remote_writes_enabled: bool,
    tailscale: &'static str,
    cloudflare: &'static str,
    lag_generations: Option<u64>,
    pending_operations: Option<u64>,
    stalled_epochs: u32,
    verified: bool,
    verified_at_unix_ms: Option<i64>,
    evidence_age_ms: Option<u64>,
}

#[derive(Debug, Serialize)]
struct SpaceProfileCapability {
    status: CapabilityStatus,
    reason: &'static str,
    next_safe_action: Option<NextSafeAction>,
    authoritative: bool,
    cached_at_unix_ms: Option<i64>,
}

#[derive(Debug, Serialize)]
struct ConflictCapability {
    status: CapabilityStatus,
    reason: &'static str,
    next_safe_action: Option<NextSafeAction>,
    unresolved: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SpaceProfileEvidence {
    Authoritative { cached_at_unix_ms: Option<i64> },
    Missing,
    Unknown,
}

pub(super) async fn capability_passport(state: &AppState, space_id: &str) -> CapabilityPassport {
    let snapshot = service_snapshot(state).await;
    capability_passport_from_snapshot(state, space_id, &snapshot).await
}

pub(super) async fn capability_passport_from_snapshot(
    state: &AppState,
    space_id: &str,
    snapshot: &ServiceSnapshot,
) -> CapabilityPassport {
    let sync = state.sync_status.snapshot();
    let profile = space_profile_evidence(state, space_id).await;
    let observed_at_unix_ms = now_unix_ms();
    CapabilityPassport {
        version: "nmem-edge-capability-passport/v1",
        observed_at_unix_ms,
        store_generation: snapshot.store.map(|store| store.store_generation),
        dimensions: CapabilityDimensions {
            local_write: if state.config.owner_gateway() && !state.config.remote_writes_enabled {
                LocalWriteCapability {
                    status: CapabilityStatus::Disabled,
                    reason: "owner_writes_disabled",
                    next_safe_action: None,
                    durable: false,
                }
            } else {
                local_write_capability(state.store.is_some(), snapshot)
            },
            retrieval: retrieval_capability(state.store.is_some(), snapshot.store),
            session_recovery: session_recovery_capability(state.store.is_some(), snapshot),
            provider_tools: if state.config.owner_gateway() {
                ProviderToolsCapability {
                    status: CapabilityStatus::Unknown,
                    reason: "provider_tools_execute_on_owner",
                    next_safe_action: None,
                    configured: false,
                    dependent_tools: PROVIDER_DEPENDENT_TOOLS,
                }
            } else {
                provider_tools_capability(snapshot.metrics.provider_configured)
            },
            remote_convergence: if state.config.owner_gateway() {
                let pending = snapshot.store.map(|store| store.outbox_pending);
                let pending_writes = pending.unwrap_or_default() != 0;
                RemoteConvergenceCapability {
                    status: if pending_writes {
                        CapabilityStatus::Degraded
                    } else {
                        CapabilityStatus::Disabled
                    },
                    reason: if pending_writes {
                        "local_writes_pending_remote_convergence"
                    } else {
                        "owner_queries_do_not_wait_for_cache"
                    },
                    next_safe_action: pending_writes
                        .then_some(NextSafeAction::WaitForRemoteConvergence),
                    synchronization_enabled: sync.enabled,
                    remote_writes_enabled: snapshot.metrics.remote_writes_enabled,
                    tailscale: snapshot.metrics.tailscale.as_str(),
                    cloudflare: snapshot.metrics.cloudflare.as_str(),
                    lag_generations: None,
                    pending_operations: pending,
                    stalled_epochs: sync.stalled_epochs,
                    verified: false,
                    verified_at_unix_ms: None,
                    evidence_age_ms: None,
                }
            } else {
                remote_convergence_capability(snapshot, &sync, observed_at_unix_ms)
            },
            space_profile_authority: space_profile_capability(profile),
            conflicts: conflict_capability(state.store.is_some(), snapshot.store),
        },
    }
}

pub(super) fn attach_capability_passport(mut result: Value, passport: CapabilityPassport) -> Value {
    let passport = serde_json::to_value(passport).unwrap_or_else(|_| json!({}));
    if let Some(result) = result.as_object_mut() {
        let metadata = result
            .entry("_meta".to_string())
            .or_insert_with(|| json!({}));
        if let Some(metadata) = metadata.as_object_mut() {
            let edge = metadata
                .entry("nmem-edge".to_string())
                .or_insert_with(|| json!({}));
            if let Some(edge) = edge.as_object_mut() {
                edge.insert("capability_passport".to_string(), passport);
            }
        }
    }
    result
}

fn local_write_capability(
    store_configured: bool,
    snapshot: &ServiceSnapshot,
) -> LocalWriteCapability {
    if !snapshot.sessions_available {
        return LocalWriteCapability {
            status: CapabilityStatus::Blocked,
            reason: "session_registry_unavailable",
            next_safe_action: Some(NextSafeAction::RestartService),
            durable: false,
        };
    }
    if !snapshot.handler_available {
        return LocalWriteCapability {
            status: CapabilityStatus::Blocked,
            reason: "tool_handlers_unavailable",
            next_safe_action: Some(NextSafeAction::InstallLocalHandlers),
            durable: false,
        };
    }
    if !store_configured {
        return LocalWriteCapability {
            status: CapabilityStatus::Blocked,
            reason: "durable_store_not_configured",
            next_safe_action: Some(NextSafeAction::RepairLocalStore),
            durable: false,
        };
    }
    match snapshot.store {
        Some(store) if store.integrity_verified => LocalWriteCapability {
            status: CapabilityStatus::Ready,
            reason: "durable_store_available",
            next_safe_action: None,
            durable: true,
        },
        Some(_) => LocalWriteCapability {
            status: CapabilityStatus::Blocked,
            reason: "store_integrity_unverified",
            next_safe_action: Some(NextSafeAction::RepairLocalStore),
            durable: false,
        },
        None => LocalWriteCapability {
            status: CapabilityStatus::Unknown,
            reason: "store_status_unavailable",
            next_safe_action: Some(NextSafeAction::RetryStatus),
            durable: false,
        },
    }
}

fn retrieval_capability(
    store_configured: bool,
    store: Option<StoreMetrics>,
) -> RetrievalCapability {
    let unavailable = |status, reason, action| RetrievalCapability {
        status,
        reason,
        next_safe_action: Some(action),
        initialized: false,
        complete: false,
        store_generation: None,
        index_generation: None,
        index_lag_generations: None,
    };
    if !store_configured {
        return unavailable(
            CapabilityStatus::Blocked,
            "durable_store_not_configured",
            NextSafeAction::RepairLocalStore,
        );
    }
    let Some(store) = store else {
        return unavailable(
            CapabilityStatus::Unknown,
            "store_status_unavailable",
            NextSafeAction::RetryStatus,
        );
    };
    if !store.integrity_verified {
        return unavailable(
            CapabilityStatus::Blocked,
            "store_integrity_unverified",
            NextSafeAction::RepairLocalStore,
        );
    }
    let index_lag = store
        .store_generation
        .saturating_sub(store.index_generation);
    if !store.replica_initialized {
        return RetrievalCapability {
            status: CapabilityStatus::Degraded,
            reason: "replica_uninitialized",
            next_safe_action: Some(NextSafeAction::InitializeReplica),
            initialized: false,
            complete: false,
            store_generation: Some(store.store_generation),
            index_generation: Some(store.index_generation),
            index_lag_generations: Some(index_lag),
        };
    }
    if index_lag != 0 || store.index_missing_objects != 0 || store.index_stale_entries != 0 {
        return RetrievalCapability {
            status: CapabilityStatus::Degraded,
            reason: "search_index_incomplete",
            next_safe_action: Some(NextSafeAction::RepairSearchIndex),
            initialized: true,
            complete: false,
            store_generation: Some(store.store_generation),
            index_generation: Some(store.index_generation),
            index_lag_generations: Some(index_lag),
        };
    }
    RetrievalCapability {
        status: CapabilityStatus::Ready,
        reason: "initialized_and_complete",
        next_safe_action: None,
        initialized: true,
        complete: true,
        store_generation: Some(store.store_generation),
        index_generation: Some(store.index_generation),
        index_lag_generations: Some(0),
    }
}

fn session_recovery_capability(
    store_configured: bool,
    snapshot: &ServiceSnapshot,
) -> SessionRecoveryCapability {
    if !store_configured {
        return SessionRecoveryCapability {
            status: CapabilityStatus::Disabled,
            reason: "in_memory_sessions_only",
            next_safe_action: Some(NextSafeAction::ReinitializeSessionAfterRestart),
            durable: false,
        };
    }
    if !snapshot.sessions_available {
        return SessionRecoveryCapability {
            status: CapabilityStatus::Blocked,
            reason: "session_registry_unavailable",
            next_safe_action: Some(NextSafeAction::RestartService),
            durable: false,
        };
    }
    match snapshot.store {
        Some(store) if store.integrity_verified => SessionRecoveryCapability {
            status: CapabilityStatus::Ready,
            reason: "durable_capsules_available",
            next_safe_action: None,
            durable: true,
        },
        Some(_) => SessionRecoveryCapability {
            status: CapabilityStatus::Blocked,
            reason: "store_integrity_unverified",
            next_safe_action: Some(NextSafeAction::RepairLocalStore),
            durable: false,
        },
        None => SessionRecoveryCapability {
            status: CapabilityStatus::Unknown,
            reason: "store_status_unavailable",
            next_safe_action: Some(NextSafeAction::RetryStatus),
            durable: false,
        },
    }
}

fn provider_tools_capability(configured: bool) -> ProviderToolsCapability {
    ProviderToolsCapability {
        status: if configured {
            CapabilityStatus::Ready
        } else {
            CapabilityStatus::Disabled
        },
        reason: if configured {
            "provider_configured"
        } else {
            "provider_not_configured"
        },
        next_safe_action: (!configured).then_some(NextSafeAction::ConfigureModelProvider),
        configured,
        dependent_tools: PROVIDER_DEPENDENT_TOOLS,
    }
}

fn remote_convergence_capability(
    snapshot: &ServiceSnapshot,
    sync: &SyncRuntimeSnapshot,
    observed_at_unix_ms: i64,
) -> RemoteConvergenceCapability {
    let transport_available = matches!(snapshot.metrics.tailscale, TransportStatus::Healthy)
        || matches!(snapshot.metrics.cloudflare, TransportStatus::Healthy);
    let (lag, pending, replica_initialized, conflicts, verified_at_unix_ms) = snapshot
        .store
        .map_or((None, None, false, None, None), |store| {
            (
                Some(
                    store
                        .store_generation
                        .saturating_sub(store.remote_converged_generation),
                ),
                Some(store.outbox_pending),
                store.replica_initialized,
                Some(store.unresolved_conflicts),
                (store.remote_converged_at_unix_ms > 0)
                    .then_some(store.remote_converged_at_unix_ms),
            )
        });
    let evidence_age_ms = verified_at_unix_ms
        .filter(|verified_at| *verified_at <= observed_at_unix_ms)
        .and_then(|verified_at| {
            u64::try_from(observed_at_unix_ms.saturating_sub(verified_at)).ok()
        });
    let evidence_fresh = evidence_age_ms
        .is_some_and(|age| age <= u64::try_from(MAX_CONVERGENCE_AGE_MS).unwrap_or_default());
    let blocked_compatibility = matches!(
        sync.compatibility_state,
        CompatibilityState::PushBlocked
            | CompatibilityState::PullBlocked
            | CompatibilityState::SplitBrain
    );
    let (status, reason, next_safe_action) = if !sync.enabled {
        (
            CapabilityStatus::Disabled,
            "remote_synchronization_disabled",
            Some(NextSafeAction::ContinueLocalOnly),
        )
    } else if snapshot.store.is_none() {
        (
            CapabilityStatus::Unknown,
            "store_status_unavailable",
            Some(NextSafeAction::RetryStatus),
        )
    } else if blocked_compatibility {
        (
            CapabilityStatus::Blocked,
            "remote_contract_incompatible",
            Some(NextSafeAction::ReviewRemoteCompatibility),
        )
    } else if conflicts.unwrap_or_default() != 0 {
        (
            CapabilityStatus::Blocked,
            "unresolved_conflicts",
            Some(NextSafeAction::ReviewConflicts),
        )
    } else if !transport_available {
        (
            CapabilityStatus::Degraded,
            "remote_transport_unavailable",
            Some(NextSafeAction::RestoreRemoteTransport),
        )
    } else if !replica_initialized {
        (
            CapabilityStatus::Degraded,
            "verified_snapshot_unavailable",
            Some(NextSafeAction::InitializeReplica),
        )
    } else if lag.unwrap_or_default() != 0
        || pending.unwrap_or_default() != 0
        || sync.stalled_epochs != 0
    {
        (
            CapabilityStatus::Degraded,
            "remote_convergence_pending",
            Some(NextSafeAction::WaitForRemoteConvergence),
        )
    } else if !evidence_fresh {
        (
            CapabilityStatus::Degraded,
            "remote_evidence_stale",
            Some(NextSafeAction::WaitForRemoteConvergence),
        )
    } else {
        (CapabilityStatus::Ready, "remote_convergence_verified", None)
    };
    RemoteConvergenceCapability {
        status,
        reason,
        next_safe_action,
        synchronization_enabled: sync.enabled,
        remote_writes_enabled: snapshot.metrics.remote_writes_enabled,
        tailscale: snapshot.metrics.tailscale.as_str(),
        cloudflare: snapshot.metrics.cloudflare.as_str(),
        lag_generations: lag,
        pending_operations: pending,
        stalled_epochs: sync.stalled_epochs,
        verified: status == CapabilityStatus::Ready,
        verified_at_unix_ms,
        evidence_age_ms,
    }
}

fn space_profile_capability(profile: SpaceProfileEvidence) -> SpaceProfileCapability {
    match profile {
        SpaceProfileEvidence::Authoritative { cached_at_unix_ms } => SpaceProfileCapability {
            status: CapabilityStatus::Ready,
            reason: "owner_profile_cached",
            next_safe_action: None,
            authoritative: true,
            cached_at_unix_ms,
        },
        SpaceProfileEvidence::Missing => SpaceProfileCapability {
            status: CapabilityStatus::Degraded,
            reason: "owner_profile_unavailable",
            next_safe_action: Some(NextSafeAction::RefreshSpaceProfile),
            authoritative: false,
            cached_at_unix_ms: None,
        },
        SpaceProfileEvidence::Unknown => SpaceProfileCapability {
            status: CapabilityStatus::Unknown,
            reason: "space_profile_status_unavailable",
            next_safe_action: Some(NextSafeAction::RetryStatus),
            authoritative: false,
            cached_at_unix_ms: None,
        },
    }
}

fn conflict_capability(store_configured: bool, store: Option<StoreMetrics>) -> ConflictCapability {
    if !store_configured {
        return ConflictCapability {
            status: CapabilityStatus::Unknown,
            reason: "durable_store_not_configured",
            next_safe_action: Some(NextSafeAction::RepairLocalStore),
            unresolved: None,
        };
    }
    let Some(store) = store else {
        return ConflictCapability {
            status: CapabilityStatus::Unknown,
            reason: "store_status_unavailable",
            next_safe_action: Some(NextSafeAction::RetryStatus),
            unresolved: None,
        };
    };
    if store.unresolved_conflicts == 0 {
        ConflictCapability {
            status: CapabilityStatus::Ready,
            reason: "no_unresolved_conflicts",
            next_safe_action: None,
            unresolved: Some(0),
        }
    } else {
        ConflictCapability {
            status: CapabilityStatus::Blocked,
            reason: "review_required",
            next_safe_action: Some(NextSafeAction::ReviewConflicts),
            unresolved: Some(store.unresolved_conflicts),
        }
    }
}

async fn space_profile_evidence(state: &AppState, space_id: &str) -> SpaceProfileEvidence {
    let Some(store) = &state.store else {
        return SpaceProfileEvidence::Unknown;
    };
    let document =
        match tokio::time::timeout(STATUS_STORE_TIMEOUT, store.cached_space_profiles()).await {
            Ok(Ok(document)) => document,
            Ok(Err(_)) | Err(_) => return SpaceProfileEvidence::Unknown,
        };
    let Some(document) = document else {
        return SpaceProfileEvidence::Missing;
    };
    space_profile_evidence_from_document(
        &document,
        state.config.remote_identity.as_deref(),
        space_id,
    )
}

fn space_profile_evidence_from_document(
    document: &Value,
    remote_identity: Option<&str>,
    space_id: &str,
) -> SpaceProfileEvidence {
    let remote_matches = remote_identity.is_some_and(|expected| {
        document.get("remoteIdentity").and_then(Value::as_str) == Some(expected)
    });
    let authoritative = remote_matches
        && document
            .pointer("/profiles/spaces")
            .and_then(Value::as_array)
            .is_some_and(|spaces| {
                spaces.iter().any(|space| {
                    space.get("id").and_then(Value::as_str) == Some(space_id)
                        && space.get("hasProfile").and_then(Value::as_bool) == Some(true)
                })
            });
    if authoritative {
        SpaceProfileEvidence::Authoritative {
            cached_at_unix_ms: document.get("fetchedAtUnixMs").and_then(Value::as_i64),
        }
    } else {
        SpaceProfileEvidence::Missing
    }
}

#[cfg(test)]
mod tests {
    use crate::observability::{ServiceMetrics, StoreMetrics, TransportStatus};
    use crate::sync::progress::SyncRuntimeStatus;
    use serde_json::json;

    use super::{
        conflict_capability, local_write_capability, remote_convergence_capability,
        retrieval_capability, space_profile_capability, space_profile_evidence_from_document,
        CapabilityStatus, NextSafeAction, ServiceSnapshot,
    };

    fn store_metrics() -> StoreMetrics {
        StoreMetrics {
            integrity_verified: true,
            store_generation: 7,
            index_generation: 7,
            ..StoreMetrics::default()
        }
    }

    fn service_snapshot(store: StoreMetrics) -> ServiceSnapshot {
        ServiceSnapshot {
            metrics: ServiceMetrics {
                local_available: true,
                store_available: true,
                ready: false,
                mcp_sessions_initialized: 0,
                mcp_sessions_uninitialized: 0,
                provider_configured: false,
                remote_writes_enabled: true,
                remote_convergence_applicable: true,
                tailscale: TransportStatus::Degraded,
                cloudflare: TransportStatus::Degraded,
            },
            store: Some(store),
            handler_available: true,
            sessions_available: true,
            replica_initialized: store.replica_initialized,
        }
    }

    #[test]
    fn local_writes_remain_safe_while_retrieval_is_uninitialized() {
        let snapshot = service_snapshot(store_metrics());

        let writes = local_write_capability(true, &snapshot);
        let retrieval = retrieval_capability(true, snapshot.store);

        assert_eq!(writes.status, CapabilityStatus::Ready);
        assert_eq!(retrieval.status, CapabilityStatus::Degraded);
        assert_eq!(
            retrieval.next_safe_action,
            Some(NextSafeAction::InitializeReplica)
        );
        assert!(!retrieval.initialized);
        assert!(!retrieval.complete);
    }

    #[test]
    fn index_drift_and_conflicts_degrade_only_their_own_dimensions() {
        let store = StoreMetrics {
            replica_initialized: true,
            index_generation: 0,
            index_missing_objects: 1,
            unresolved_conflicts: 2,
            ..store_metrics()
        };

        let retrieval = retrieval_capability(true, Some(store));
        let conflicts = conflict_capability(true, Some(store));

        assert_eq!(retrieval.status, CapabilityStatus::Degraded);
        assert_eq!(
            retrieval.next_safe_action,
            Some(NextSafeAction::RepairSearchIndex)
        );
        assert_eq!(conflicts.status, CapabilityStatus::Blocked);
        assert_eq!(
            conflicts.next_safe_action,
            Some(NextSafeAction::ReviewConflicts)
        );
    }

    #[test]
    fn remote_projection_distinguishes_transport_convergence_and_conflicts() {
        let mut store = StoreMetrics {
            replica_initialized: true,
            remote_converged_generation: 7,
            ..store_metrics()
        };
        let mut snapshot = service_snapshot(store);
        let sync_status = SyncRuntimeStatus::enabled(4);
        let sync = sync_status.snapshot();

        let transport_down = remote_convergence_capability(&snapshot, &sync, 100_000);
        assert_eq!(transport_down.status, CapabilityStatus::Degraded);
        assert_eq!(
            transport_down.next_safe_action,
            Some(NextSafeAction::RestoreRemoteTransport)
        );

        snapshot.metrics.tailscale = TransportStatus::Healthy;
        store.remote_converged_generation = 6;
        snapshot.store = Some(store);
        let pending = remote_convergence_capability(&snapshot, &sync, 100_000);
        assert_eq!(pending.status, CapabilityStatus::Degraded);
        assert_eq!(
            pending.next_safe_action,
            Some(NextSafeAction::WaitForRemoteConvergence)
        );

        store.unresolved_conflicts = 1;
        snapshot.store = Some(store);
        let conflicts = remote_convergence_capability(&snapshot, &sync, 100_000);
        assert_eq!(conflicts.status, CapabilityStatus::Blocked);
        assert_eq!(
            conflicts.next_safe_action,
            Some(NextSafeAction::ReviewConflicts)
        );
    }

    #[test]
    fn remote_verification_expires_with_the_operator_freshness_contract() {
        let mut store = StoreMetrics {
            replica_initialized: true,
            remote_converged_generation: 7,
            remote_converged_at_unix_ms: 40_000,
            ..store_metrics()
        };
        let mut snapshot = service_snapshot(store);
        snapshot.metrics.tailscale = TransportStatus::Healthy;
        let sync = SyncRuntimeStatus::enabled(4).snapshot();

        let fresh = remote_convergence_capability(&snapshot, &sync, 100_000);
        assert_eq!(fresh.status, CapabilityStatus::Ready);
        assert!(fresh.verified);
        assert_eq!(fresh.evidence_age_ms, Some(60_000));

        store.remote_converged_at_unix_ms = 39_999;
        snapshot.store = Some(store);
        let stale = remote_convergence_capability(&snapshot, &sync, 100_000);
        assert_eq!(stale.status, CapabilityStatus::Degraded);
        assert!(!stale.verified);
        assert_eq!(stale.reason, "remote_evidence_stale");
        assert_eq!(
            stale.next_safe_action,
            Some(NextSafeAction::WaitForRemoteConvergence)
        );
        assert_eq!(stale.evidence_age_ms, Some(60_001));
    }

    #[test]
    fn authoritative_cached_space_profile_projects_only_authority_and_timestamp() {
        let document = json!({
            "remoteIdentity": "remote-primary",
            "fetchedAtUnixMs": 1_234,
            "profiles": {
                "spaces": [{
                    "id": "private-space-id",
                    "hasProfile": true,
                    "name": "private-space-name",
                    "profile": {"content": "private-profile-content"}
                }]
            }
        });

        let evidence = space_profile_evidence_from_document(
            &document,
            Some("remote-primary"),
            "private-space-id",
        );
        let projection = serde_json::to_value(space_profile_capability(evidence)).unwrap();

        assert_eq!(
            projection,
            json!({
                "status": "ready",
                "reason": "owner_profile_cached",
                "next_safe_action": null,
                "authoritative": true,
                "cached_at_unix_ms": 1_234
            })
        );
        assert_eq!(projection.as_object().unwrap().len(), 5);
        let encoded = projection.to_string();
        assert!(!encoded.contains("private-space-id"));
        assert!(!encoded.contains("private-space-name"));
        assert!(!encoded.contains("private-profile-content"));
        assert!(!encoded.contains("remote-primary"));
    }
}
