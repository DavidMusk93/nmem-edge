use crate::store::Store;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

use super::compatibility::{CompatibilityState, DirectionCompatibility};
use super::merge::{Candidate, MergeAction, RemoteCandidate};
use super::progress::{runtime_now_unix_ms, SyncRuntimeStatus};
use super::state::{
    AttemptState, SyncAttempt, SyncPlan, SyncPolicy, SyncPolicyMode, VerifiedSnapshot,
};
use super::transport::{TransportError, TransportFailure, TransportKind, TransportPool};
use super::{
    CompatibilityDirection, EffectResult, RemoteEffect, RemoteReplica, RemoteSession,
    RemoteWriteAuthority, SyncBatchReport, SyncError, SyncFault, SyncOutcome, SyncReport,
};

pub struct Reconciler<R> {
    store: Store,
    remote: Arc<R>,
    transports: TransportPool,
    remote_write_authority: Option<RemoteWriteAuthority>,
    progress: SyncRuntimeStatus,
    /// When false, a pushed effect is confirmed from the remote acknowledgement
    /// and its checkpoint instead of re-downloading the whole remote snapshot
    /// twice. The periodic refresh reconciles any drift.
    verify_effects_by_export: bool,
}

impl<R: RemoteReplica + 'static> Reconciler<R> {
    pub fn new(store: Store, remote: R, transports: TransportPool) -> Self {
        Self {
            store,
            remote: Arc::new(remote),
            transports,
            remote_write_authority: None,
            progress: SyncRuntimeStatus::disabled(),
            verify_effects_by_export: true,
        }
    }

    pub fn with_remote_write_authority(
        store: Store,
        remote: R,
        transports: TransportPool,
        authority: RemoteWriteAuthority,
    ) -> Result<Self, SyncError> {
        if !authority.allows(transports.expected_remote_identity(), &store) {
            return Err(SyncError::RemoteWriteAuthority(
                "authority does not match the store generation and remote identity".to_string(),
            ));
        }
        Ok(Self {
            store,
            remote: Arc::new(remote),
            transports,
            remote_write_authority: Some(authority),
            progress: SyncRuntimeStatus::disabled(),
            verify_effects_by_export: true,
        })
    }

    pub fn with_effect_export_verification(mut self, enabled: bool) -> Self {
        self.verify_effects_by_export = enabled;
        self
    }

    pub fn with_progress(mut self, progress: SyncRuntimeStatus) -> Self {
        self.progress = progress;
        self
    }

    pub fn transport_pool(&self) -> &TransportPool {
        &self.transports
    }

    /// Refresh the query backup only. This path never selects, resumes, or
    /// dispatches an outbox effect and never checkpoints or re-exports effects.
    pub async fn pull_cache_once(&mut self, now_unix_ms: i64) -> Result<bool, SyncError> {
        let export_generation = self.store.read_freshness().await?.store_generation;
        self.progress.begin_initial_export(runtime_now_unix_ms());
        let fetched = self
            .fetch_snapshot_with_export_retry(now_unix_ms, false)
            .await;
        let (session, snapshot, _) = match fetched {
            Ok(Some(fetched)) => fetched,
            Ok(None) => {
                self.progress.fail_export(runtime_now_unix_ms());
                return Ok(false);
            }
            Err(error) => {
                self.progress.fail_export(runtime_now_unix_ms());
                return Err(error);
            }
        };
        if !crate::contract::NODE_TYPES
            .iter()
            .all(|family| snapshot.complete_families.contains(*family))
        {
            self.progress.fail_export(runtime_now_unix_ms());
            return Err(SyncError::Policy(
                "query backup requires a complete owner snapshot".to_owned(),
            ));
        }
        self.progress
            .finish_export(&snapshot, runtime_now_unix_ms());
        let snapshot = Arc::new(snapshot);
        let plan = self
            .store
            .begin_cache_pull(Arc::clone(&snapshot), now_unix_ms, export_generation)
            .await?;
        self.progress
            .set_plan(&plan.run_id, &snapshot.snapshot_id, runtime_now_unix_ms());
        self.store
            .apply_remote_decisions(&plan, now_unix_ms)
            .await?;
        if let Ok(Some(profiles)) = self.remote.fetch_space_profiles(&session).await {
            self.store
                .cache_space_profiles(profiles, &snapshot.remote_identity, now_unix_ms)
                .await?;
        }
        let completed = runtime_now_unix_ms();
        self.store
            .transition_sync_run(&plan.run_id, "cache_ready", None, completed)
            .await?;
        self.store.complete_cache_pull(&snapshot, completed).await?;
        Ok(true)
    }

    /// Replays locally accepted outbox effects without downloading a snapshot.
    ///
    /// The ostore delta lane owns steady-state remote-to-edge freshness. The
    /// acknowledgement and checkpoint settle exact and conflict-preserving
    /// effects unless export verification was explicitly configured; an
    /// ambiguous exact effect is recovered by the snapshot path on a later
    /// epoch.
    pub async fn push_outbox_batch(
        &mut self,
        now_unix_ms: i64,
        batch_size: usize,
        max_in_flight: usize,
    ) -> Result<SyncBatchReport, SyncError> {
        let backlog = self.store.sync_backlog(now_unix_ms).await?;
        let recoverable = self
            .store
            .recoverable_sync_attempt(now_unix_ms)
            .await?
            .is_some();
        if backlog.pending == 0 && !recoverable {
            return Ok(SyncBatchReport {
                outcome: SyncOutcome::Idle,
                run_id: None,
                transport: None,
                selected: 0,
                verified: 0,
                pending: 0,
                conflicts: 0,
                remote_changes_applied: 0,
            });
        }
        if recoverable {
            return self
                .run_batch_once(now_unix_ms, SyncFault::None, batch_size, max_in_flight)
                .await;
        }
        self.require_remote_write_authority()?;
        let pending = usize::try_from(backlog.pending).unwrap_or(usize::MAX);
        const PUSH_SESSION_TIMEOUT: Duration = Duration::from_secs(10);
        let prepared =
            match timeout(PUSH_SESSION_TIMEOUT, self.prepare_push_session(now_unix_ms)).await {
                Ok(result) => result?,
                Err(_) => None,
            };
        let Some((session, transport)) = prepared else {
            return Ok(SyncBatchReport {
                outcome: SyncOutcome::Offline,
                run_id: None,
                transport: None,
                selected: 0,
                verified: 0,
                pending,
                conflicts: 0,
                remote_changes_applied: 0,
            });
        };
        if session.compatibility.push == DirectionCompatibility::Blocked {
            self.progress
                .set_compatibility_state(CompatibilityState::PushBlocked, runtime_now_unix_ms());
            return Ok(SyncBatchReport {
                outcome: SyncOutcome::PushBlocked,
                run_id: None,
                transport: Some(transport),
                selected: 0,
                verified: 0,
                pending,
                conflicts: 0,
                remote_changes_applied: 0,
            });
        }
        let run_id = self
            .store
            .begin_push_run(self.transports.expected_remote_identity(), now_unix_ms)
            .await?;
        super::batch::execute_push_batch(
            &self.store,
            Arc::clone(&self.remote),
            &mut self.transports,
            &session,
            &run_id,
            transport,
            now_unix_ms,
            SyncFault::None,
            batch_size,
            max_in_flight,
            &self.progress,
            self.verify_effects_by_export,
        )
        .await
    }

    pub(crate) async fn fetch_verified_snapshot(
        &mut self,
        now_unix_ms: i64,
    ) -> Result<Option<VerifiedSnapshot>, SyncError> {
        self.fetch_snapshot(now_unix_ms)
            .await
            .map(|snapshot| snapshot.map(|(_, snapshot, _)| snapshot))
    }

    fn require_remote_write_authority(&self) -> Result<(), SyncError> {
        if self.remote_write_authority.is_none() {
            return Err(SyncError::RemoteWriteAuthority(
                "no owner-approved write authority was loaded".to_string(),
            ));
        }
        Ok(())
    }

    pub async fn run_once(
        &mut self,
        now_unix_ms: i64,
        fault: SyncFault,
    ) -> Result<SyncReport, SyncError> {
        self.progress.begin_initial_export(runtime_now_unix_ms());
        let fetched = self.fetch_snapshot(now_unix_ms).await;
        let (session, snapshot, transport) = match fetched {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => {
                self.progress.fail_export(runtime_now_unix_ms());
                return Ok(SyncReport {
                    outcome: SyncOutcome::Offline,
                    run_id: None,
                    transport: None,
                    remote_changes_applied: 0,
                    outbox_id: None,
                });
            }
            Err(error) => {
                self.progress.fail_export(runtime_now_unix_ms());
                return Err(error);
            }
        };
        let snapshot = Arc::new(snapshot);
        self.progress
            .finish_export(&snapshot, runtime_now_unix_ms());
        let plan = self
            .store
            .begin_sync_run(Arc::clone(&snapshot), now_unix_ms)
            .await?;
        self.progress
            .set_plan(&plan.run_id, &snapshot.snapshot_id, runtime_now_unix_ms());
        inject(fault, SyncFault::AfterPlan, "after reconciliation plan")?;
        let remote_changes_applied = self
            .store
            .apply_remote_decisions(&plan, now_unix_ms)
            .await?;

        let has_conflicts = plan
            .decisions
            .iter()
            .any(|decision| decision.action == MergeAction::Conflict);
        if session.compatibility.push == DirectionCompatibility::Blocked
            && self.store.sync_backlog(now_unix_ms).await?.pending > 0
        {
            self.store
                .transition_sync_run(
                    &plan.run_id,
                    SyncOutcome::PushBlocked.as_str(),
                    None,
                    now_unix_ms,
                )
                .await?;
            return Ok(report(
                SyncOutcome::PushBlocked,
                &plan.run_id,
                transport,
                remote_changes_applied,
                None,
            ));
        }

        let (attempt, recovered) = match self.store.recoverable_sync_attempt(now_unix_ms).await? {
            Some(attempt) => {
                self.require_remote_write_authority()?;
                (attempt, true)
            }
            None => {
                let Some(work) = self.store.next_outbox_work().await? else {
                    let outcome = if has_conflicts {
                        SyncOutcome::Conflict
                    } else if remote_changes_applied == 0 {
                        SyncOutcome::Idle
                    } else {
                        SyncOutcome::RemoteApplied
                    };
                    let completed_unix_ms = runtime_now_unix_ms();
                    if !has_conflicts && plan.deferred_apply == 0 {
                        let _ = self
                            .store
                            .record_verified_convergence(&plan.snapshot_id, completed_unix_ms)
                            .await?;
                    }
                    self.store
                        .transition_sync_run(
                            &plan.run_id,
                            outcome.as_str(),
                            None,
                            completed_unix_ms,
                        )
                        .await?;
                    return Ok(report(
                        outcome,
                        &plan.run_id,
                        transport,
                        remote_changes_applied,
                        None,
                    ));
                };
                self.require_remote_write_authority()?;
                let policy = SyncPolicy::for_operation(&work.operation, &work.payload)
                    .map_err(|error| SyncError::Policy(error.to_string()))?;
                let attempt = self
                    .store
                    .begin_sync_attempt(&plan.run_id, &work, &policy, now_unix_ms)
                    .await?;
                inject(fault, SyncFault::AfterIntent, "after sync intent")?;
                (attempt, false)
            }
        };
        self.execute_attempt(
            &session,
            &snapshot,
            &plan.run_id,
            transport,
            remote_changes_applied,
            attempt,
            now_unix_ms,
            fault,
            recovered,
        )
        .await
    }

    pub async fn run_batch_once(
        &mut self,
        now_unix_ms: i64,
        fault: SyncFault,
        batch_size: usize,
        max_in_flight: usize,
    ) -> Result<SyncBatchReport, SyncError> {
        self.progress.begin_initial_export(runtime_now_unix_ms());
        let fetched = self.fetch_snapshot(now_unix_ms).await;
        let (session, snapshot, transport) = match fetched {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => {
                self.progress.fail_export(runtime_now_unix_ms());
                return Ok(SyncBatchReport {
                    outcome: SyncOutcome::Offline,
                    run_id: None,
                    transport: None,
                    selected: 0,
                    verified: 0,
                    pending: 0,
                    conflicts: 0,
                    remote_changes_applied: 0,
                });
            }
            Err(error) => {
                self.progress.fail_export(runtime_now_unix_ms());
                return Err(error);
            }
        };
        let snapshot = Arc::new(snapshot);
        self.progress
            .finish_export(&snapshot, runtime_now_unix_ms());
        let plan = self
            .store
            .begin_sync_run(Arc::clone(&snapshot), now_unix_ms)
            .await?;
        self.progress
            .set_plan(&plan.run_id, &snapshot.snapshot_id, runtime_now_unix_ms());
        inject(fault, SyncFault::AfterPlan, "after reconciliation plan")?;
        let remote_changes_applied = self
            .store
            .apply_remote_decisions(&plan, now_unix_ms)
            .await?;
        report_orphaned_push_lanes(&plan);
        // Best-effort: refresh the cached owner space profiles. The owner's export
        // contract carries no space metadata, so this is how the gateway stays
        // owner-accurate on names, retrieval mode, and usage, and how it can keep
        // answering space queries while the owner is unreachable.
        match self.remote.fetch_space_profiles(&session).await {
            Ok(Some(profiles)) => {
                if let Err(error) = self
                    .store
                    .cache_space_profiles(profiles, &snapshot.remote_identity, now_unix_ms)
                    .await
                {
                    eprintln!("nmem-edge could not cache owner space profiles: {error}");
                }
            }
            Ok(None) => {}
            Err(error) => {
                eprintln!("nmem-edge could not fetch owner space profiles: {error}");
            }
        }
        let backlog = self.store.sync_backlog(now_unix_ms).await?;
        if session.compatibility.push == DirectionCompatibility::Blocked && backlog.pending > 0 {
            let conflicts = plan
                .decisions
                .iter()
                .filter(|decision| decision.action == MergeAction::Conflict)
                .count();
            self.store
                .transition_sync_run(
                    &plan.run_id,
                    SyncOutcome::PushBlocked.as_str(),
                    None,
                    now_unix_ms,
                )
                .await?;
            return Ok(SyncBatchReport {
                outcome: SyncOutcome::PushBlocked,
                run_id: Some(plan.run_id),
                transport: Some(transport),
                selected: 0,
                verified: 0,
                pending: usize::try_from(backlog.pending).unwrap_or(usize::MAX),
                conflicts,
                remote_changes_applied,
            });
        }
        let recoverable = self
            .store
            .recoverable_sync_attempts(now_unix_ms, batch_size)
            .await?;
        if !recoverable.is_empty() {
            self.require_remote_write_authority()?;
            return super::recovery::execute_recovery_batch(
                &self.store,
                Arc::clone(&self.remote),
                &mut self.transports,
                &session,
                snapshot,
                &plan,
                transport,
                remote_changes_applied,
                recoverable,
                now_unix_ms,
                fault,
                max_in_flight,
                &self.progress,
            )
            .await;
        }
        self.require_remote_write_authority()?;
        super::batch::execute_batch(
            &self.store,
            Arc::clone(&self.remote),
            &mut self.transports,
            &session,
            snapshot,
            &plan,
            transport,
            remote_changes_applied,
            now_unix_ms,
            fault,
            batch_size,
            max_in_flight,
            &self.progress,
            self.verify_effects_by_export,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_attempt(
        &mut self,
        session: &RemoteSession,
        snapshot: &Arc<VerifiedSnapshot>,
        run_id: &str,
        transport: TransportKind,
        remote_changes_applied: usize,
        attempt: SyncAttempt,
        now_unix_ms: i64,
        fault: SyncFault,
        recovered: bool,
    ) -> Result<SyncReport, SyncError> {
        let policy = SyncPolicy::for_operation(&attempt.operation, &attempt.payload)
            .map_err(|error| SyncError::Policy(error.to_string()))?;
        if attempt.state == AttemptState::Conflict {
            self.store
                .transition_sync_run(run_id, "conflict", None, now_unix_ms)
                .await?;
            return Ok(report(
                SyncOutcome::Conflict,
                run_id,
                transport,
                remote_changes_applied,
                Some(attempt.outbox_id),
            ));
        }
        match policy.mode {
            SyncPolicyMode::Exact { .. } => {
                self.run_exact_attempt(
                    session,
                    Arc::clone(snapshot),
                    run_id,
                    transport,
                    remote_changes_applied,
                    attempt,
                    now_unix_ms,
                    fault,
                )
                .await
            }
            SyncPolicyMode::ConflictPreservingNonRetry { .. } => {
                self.run_non_retry_attempt(
                    session,
                    snapshot,
                    run_id,
                    transport,
                    remote_changes_applied,
                    attempt,
                    now_unix_ms,
                    fault,
                    recovered,
                )
                .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_non_retry_attempt(
        &mut self,
        session: &RemoteSession,
        snapshot: &VerifiedSnapshot,
        run_id: &str,
        transport: TransportKind,
        remote_changes_applied: usize,
        attempt: SyncAttempt,
        now_unix_ms: i64,
        fault: SyncFault,
        recovered: bool,
    ) -> Result<SyncReport, SyncError> {
        if attempt.state == AttemptState::Checkpointed {
            self.store
                .complete_acknowledged_non_retry(&attempt.attempt_id, now_unix_ms)
                .await?;
            return Ok(report(
                SyncOutcome::Verified,
                run_id,
                transport,
                remote_changes_applied,
                Some(attempt.outbox_id),
            ));
        }
        if attempt.state == AttemptState::EffectObserved {
            return self
                .checkpoint_acknowledged_non_retry(
                    session,
                    run_id,
                    transport,
                    remote_changes_applied,
                    attempt,
                    now_unix_ms,
                    fault,
                )
                .await;
        }
        let remote_candidate = snapshot_candidate(&attempt, snapshot);
        if recovered
            || attempt.state != AttemptState::IntentPersisted
            || matches!(remote_candidate, RemoteCandidate::Unknown)
        {
            self.store
                .mark_sync_conflict(
                    &attempt,
                    remote_candidate,
                    &snapshot.snapshot_id,
                    now_unix_ms,
                )
                .await?;
            return Ok(report(
                SyncOutcome::Conflict,
                run_id,
                transport,
                remote_changes_applied,
                Some(attempt.outbox_id),
            ));
        }
        let result = self
            .remote
            .apply(session, &RemoteEffect::from(&attempt))
            .await;
        inject(fault, SyncFault::AfterRemoteEffect, "after remote effect")?;
        let detail = match result {
            Ok(EffectResult::Applied { effect_token }) => {
                self.store
                    .mark_sync_effect_observed(&attempt.attempt_id, &effect_token, now_unix_ms)
                    .await?;
                inject(
                    fault,
                    SyncFault::AfterEffectObservation,
                    "after effect observation",
                )?;
                return self
                    .checkpoint_acknowledged_non_retry(
                        session,
                        run_id,
                        transport,
                        remote_changes_applied,
                        attempt,
                        now_unix_ms,
                        fault,
                    )
                    .await;
            }
            Ok(EffectResult::Rejected { reason }) | Ok(EffectResult::Unknown { reason }) => reason,
            Err(error) => {
                self.transports
                    .record_failure(transport, error.failure().clone(), now_unix_ms);
                error.to_string()
            }
        };
        self.store
            .mark_sync_conflict(
                &attempt,
                remote_candidate,
                &snapshot.snapshot_id,
                now_unix_ms,
            )
            .await?;
        let _ = detail;
        Ok(report(
            SyncOutcome::Conflict,
            run_id,
            transport,
            remote_changes_applied,
            Some(attempt.outbox_id),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn checkpoint_acknowledged_non_retry(
        &mut self,
        session: &RemoteSession,
        run_id: &str,
        transport: TransportKind,
        remote_changes_applied: usize,
        attempt: SyncAttempt,
        now_unix_ms: i64,
        fault: SyncFault,
    ) -> Result<SyncReport, SyncError> {
        let checkpoint = match self.remote.checkpoint(session).await {
            Ok(checkpoint) => checkpoint,
            Err(error) if error.is_compatibility() => {
                self.progress.set_compatibility_state(
                    CompatibilityState::PushBlocked,
                    runtime_now_unix_ms(),
                );
                return Err(SyncError::CompatibilityBlocked {
                    direction: CompatibilityDirection::Push,
                    state: CompatibilityState::PushBlocked,
                    reason: error.to_string(),
                });
            }
            Err(error) => {
                self.transports
                    .record_failure(transport, error.failure().clone(), now_unix_ms);
                self.store
                    .transition_sync_run(run_id, "pending", None, now_unix_ms)
                    .await?;
                return Ok(report(
                    SyncOutcome::Pending,
                    run_id,
                    transport,
                    remote_changes_applied,
                    Some(attempt.outbox_id),
                ));
            }
        };
        self.store
            .mark_sync_checkpointed(&attempt.attempt_id, &checkpoint, now_unix_ms)
            .await?;
        inject(fault, SyncFault::AfterCheckpoint, "after checkpoint")?;
        self.store
            .complete_acknowledged_non_retry(&attempt.attempt_id, now_unix_ms)
            .await?;
        Ok(report(
            SyncOutcome::Verified,
            run_id,
            transport,
            remote_changes_applied,
            Some(attempt.outbox_id),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_exact_attempt(
        &mut self,
        session: &RemoteSession,
        initial_snapshot: Arc<VerifiedSnapshot>,
        run_id: &str,
        transport: TransportKind,
        remote_changes_applied: usize,
        mut attempt: SyncAttempt,
        now_unix_ms: i64,
        fault: SyncFault,
    ) -> Result<SyncReport, SyncError> {
        let initial_matches = candidate_matches(&attempt, &initial_snapshot);
        let initial_unknown = matches!(
            snapshot_candidate(&attempt, &initial_snapshot),
            RemoteCandidate::Unknown
        );
        drop(initial_snapshot);
        if attempt.state == AttemptState::Conflict {
            return Ok(report(
                SyncOutcome::Conflict,
                run_id,
                transport,
                remote_changes_applied,
                Some(attempt.outbox_id),
            ));
        }
        if matches!(
            attempt.state,
            AttemptState::IntentPersisted | AttemptState::AwaitingSnapshot
        ) && initial_matches
        {
            self.store
                .mark_sync_effect_observed(&attempt.attempt_id, "snapshot-inferred", now_unix_ms)
                .await?;
            attempt.state = AttemptState::EffectObserved;
        } else if matches!(
            attempt.state,
            AttemptState::IntentPersisted | AttemptState::AwaitingSnapshot
        ) {
            if initial_unknown {
                if attempt.state == AttemptState::IntentPersisted {
                    self.store
                        .mark_sync_awaiting_snapshot(&attempt.attempt_id, now_unix_ms)
                        .await?;
                }
                return Ok(report(
                    SyncOutcome::Pending,
                    run_id,
                    transport,
                    remote_changes_applied,
                    Some(attempt.outbox_id),
                ));
            }
            let effect_result = match self
                .remote
                .apply(session, &RemoteEffect::from(&attempt))
                .await
            {
                Ok(result) => result,
                Err(error) => {
                    self.transports
                        .record_failure(transport, error.failure().clone(), now_unix_ms);
                    self.store
                        .mark_sync_awaiting_snapshot(&attempt.attempt_id, now_unix_ms)
                        .await?;
                    self.store
                        .transition_sync_run(run_id, "pending", None, now_unix_ms)
                        .await?;
                    return Ok(report(
                        SyncOutcome::Pending,
                        run_id,
                        transport,
                        remote_changes_applied,
                        Some(attempt.outbox_id),
                    ));
                }
            };
            match effect_result {
                EffectResult::Applied { effect_token } => {
                    inject(fault, SyncFault::AfterRemoteEffect, "after remote effect")?;
                    self.store
                        .mark_sync_effect_observed(&attempt.attempt_id, &effect_token, now_unix_ms)
                        .await?;
                    attempt.state = AttemptState::EffectObserved;
                    inject(
                        fault,
                        SyncFault::AfterEffectObservation,
                        "after effect observation",
                    )?;
                }
                EffectResult::Rejected { .. } | EffectResult::Unknown { .. } => {
                    self.store
                        .mark_sync_awaiting_snapshot(&attempt.attempt_id, now_unix_ms)
                        .await?;
                    return Ok(report(
                        SyncOutcome::Pending,
                        run_id,
                        transport,
                        remote_changes_applied,
                        Some(attempt.outbox_id),
                    ));
                }
            }
        }

        if attempt.checkpoint.is_none()
            && !matches!(
                attempt.state,
                AttemptState::Checkpointed | AttemptState::ObservedOnce
            )
        {
            let checkpoint = match self.remote.checkpoint(session).await {
                Ok(checkpoint) => checkpoint,
                Err(error) if error.is_compatibility() => {
                    self.progress.set_compatibility_state(
                        CompatibilityState::PushBlocked,
                        runtime_now_unix_ms(),
                    );
                    return Err(SyncError::CompatibilityBlocked {
                        direction: CompatibilityDirection::Push,
                        state: CompatibilityState::PushBlocked,
                        reason: error.to_string(),
                    });
                }
                Err(error) => {
                    self.transports
                        .record_failure(transport, error.failure().clone(), now_unix_ms);
                    self.store
                        .transition_sync_run(run_id, "pending", None, now_unix_ms)
                        .await?;
                    return Ok(report(
                        SyncOutcome::Pending,
                        run_id,
                        transport,
                        remote_changes_applied,
                        Some(attempt.outbox_id),
                    ));
                }
            };
            self.store
                .mark_sync_checkpointed(&attempt.attempt_id, &checkpoint, now_unix_ms)
                .await?;
            inject(fault, SyncFault::AfterCheckpoint, "after checkpoint")?;
        } else if attempt.state == AttemptState::ObservedOnce {
            let verification = match self
                .remote
                .export(session, now_unix_ms.saturating_add(1))
                .await
            {
                Ok(snapshot) => snapshot,
                Err(error) if error.is_compatibility() => {
                    self.progress.fail_export(runtime_now_unix_ms());
                    self.progress.set_compatibility_state(
                        CompatibilityState::PullBlocked,
                        runtime_now_unix_ms(),
                    );
                    return Err(SyncError::CompatibilityBlocked {
                        direction: CompatibilityDirection::Pull,
                        state: CompatibilityState::PullBlocked,
                        reason: error.to_string(),
                    });
                }
                Err(error) => {
                    self.transports
                        .record_failure(transport, error.failure().clone(), now_unix_ms);
                    self.store
                        .transition_sync_run(run_id, "pending", None, now_unix_ms)
                        .await?;
                    return Ok(report(
                        SyncOutcome::Pending,
                        run_id,
                        transport,
                        remote_changes_applied,
                        Some(attempt.outbox_id),
                    ));
                }
            };
            if self
                .store
                .record_sync_observation(&attempt.attempt_id, &verification, now_unix_ms)
                .await?
            {
                self.store
                    .record_verified_convergence(&verification.snapshot_id, now_unix_ms)
                    .await?;
                return Ok(report(
                    SyncOutcome::Verified,
                    run_id,
                    transport,
                    remote_changes_applied,
                    Some(attempt.outbox_id),
                ));
            }
        }

        let first = match self
            .remote
            .export(session, now_unix_ms.saturating_add(1))
            .await
        {
            Ok(snapshot) => snapshot,
            Err(error) if error.is_compatibility() => {
                self.progress.fail_export(runtime_now_unix_ms());
                self.progress.set_compatibility_state(
                    CompatibilityState::PullBlocked,
                    runtime_now_unix_ms(),
                );
                return Err(SyncError::CompatibilityBlocked {
                    direction: CompatibilityDirection::Pull,
                    state: CompatibilityState::PullBlocked,
                    reason: error.to_string(),
                });
            }
            Err(error) => {
                self.transports
                    .record_failure(transport, error.failure().clone(), now_unix_ms);
                self.store
                    .transition_sync_run(run_id, "pending", None, now_unix_ms)
                    .await?;
                return Ok(report(
                    SyncOutcome::Pending,
                    run_id,
                    transport,
                    remote_changes_applied,
                    Some(attempt.outbox_id),
                ));
            }
        };
        self.store
            .record_sync_observation(&attempt.attempt_id, &first, now_unix_ms)
            .await?;
        drop(first);
        inject(
            fault,
            SyncFault::AfterFirstVerification,
            "after first verification",
        )?;
        let second = match self
            .remote
            .export(session, now_unix_ms.saturating_add(2))
            .await
        {
            Ok(snapshot) => snapshot,
            Err(error) if error.is_compatibility() => {
                self.progress.fail_export(runtime_now_unix_ms());
                self.progress.set_compatibility_state(
                    CompatibilityState::PullBlocked,
                    runtime_now_unix_ms(),
                );
                return Err(SyncError::CompatibilityBlocked {
                    direction: CompatibilityDirection::Pull,
                    state: CompatibilityState::PullBlocked,
                    reason: error.to_string(),
                });
            }
            Err(error) => {
                self.transports
                    .record_failure(transport, error.failure().clone(), now_unix_ms);
                self.store
                    .transition_sync_run(run_id, "pending", None, now_unix_ms)
                    .await?;
                return Ok(report(
                    SyncOutcome::Pending,
                    run_id,
                    transport,
                    remote_changes_applied,
                    Some(attempt.outbox_id),
                ));
            }
        };
        let verified = self
            .store
            .record_sync_observation(&attempt.attempt_id, &second, now_unix_ms)
            .await?;
        if verified {
            self.store
                .record_verified_convergence(&second.snapshot_id, now_unix_ms)
                .await?;
        }
        Ok(report(
            if verified {
                SyncOutcome::Verified
            } else {
                SyncOutcome::Pending
            },
            run_id,
            transport,
            remote_changes_applied,
            Some(attempt.outbox_id),
        ))
    }

    async fn fetch_snapshot(
        &mut self,
        now_unix_ms: i64,
    ) -> Result<Option<(RemoteSession, VerifiedSnapshot, TransportKind)>, SyncError> {
        self.fetch_snapshot_with_export_retry(now_unix_ms, true)
            .await
    }

    async fn session_on_transport(
        &mut self,
        transport: TransportKind,
        now_unix_ms: i64,
    ) -> Result<Option<RemoteSession>, SyncError> {
        let mut session = match self.transports.active_session() {
            Some(active) if active.transport == transport && active.compatibility.is_some() => {
                RemoteSession {
                    session_id: active.session_id.clone(),
                    remote_identity: active.remote_identity.clone(),
                    compatibility: active
                        .compatibility
                        .clone()
                        .expect("guarded compatibility report"),
                }
            }
            _ => match self.remote.initialize(transport).await {
                Ok(session) => {
                    if let Err(error) = self.transports.bind_session_with_compatibility(
                        transport,
                        &session.session_id,
                        &session.remote_identity,
                        session.compatibility.clone(),
                        now_unix_ms,
                    ) {
                        self.transports.record_failure(
                            transport,
                            TransportFailure::Protocol,
                            now_unix_ms,
                        );
                        if matches!(error, TransportError::RemoteIdentityMismatch { .. }) {
                            return Ok(None);
                        }
                        return Err(error.into());
                    }
                    session
                }
                Err(error) if error.is_compatibility() => {
                    self.progress.set_compatibility_state(
                        CompatibilityState::PushBlocked,
                        runtime_now_unix_ms(),
                    );
                    return Err(SyncError::CompatibilityBlocked {
                        direction: CompatibilityDirection::Both,
                        state: CompatibilityState::PushBlocked,
                        reason: error.to_string(),
                    });
                }
                Err(error) => {
                    self.transports
                        .record_failure(transport, error.failure().clone(), now_unix_ms);
                    return Ok(None);
                }
            },
        };
        match self.remote.refresh_compatibility(&session).await {
            Ok(compatibility) => {
                session.compatibility = compatibility.clone();
                self.transports
                    .update_active_compatibility(transport, compatibility)?;
                self.recheck_split_brain(transport, now_unix_ms).await?;
                self.progress.observe_compatibility(
                    &session.compatibility,
                    session.compatibility.state,
                    runtime_now_unix_ms(),
                );
            }
            Err(error) if error.is_compatibility() => {
                self.progress.set_compatibility_state(
                    CompatibilityState::PushBlocked,
                    runtime_now_unix_ms(),
                );
                return Err(SyncError::CompatibilityBlocked {
                    direction: CompatibilityDirection::Both,
                    state: CompatibilityState::PushBlocked,
                    reason: error.to_string(),
                });
            }
            Err(error) => {
                self.transports
                    .record_failure(transport, error.failure().clone(), now_unix_ms);
                return Ok(None);
            }
        }
        Ok(Some(session))
    }

    async fn prepare_push_session(
        &mut self,
        now_unix_ms: i64,
    ) -> Result<Option<(RemoteSession, TransportKind)>, SyncError> {
        for _ in 0..2 {
            let transport = match self.transports.select(now_unix_ms) {
                Ok(transport) => transport,
                Err(TransportError::Offline) => return Ok(None),
                Err(error) => return Err(error.into()),
            };
            if let Some(session) = self.session_on_transport(transport, now_unix_ms).await? {
                return Ok(Some((session, transport)));
            }
        }
        Ok(None)
    }

    async fn fetch_snapshot_with_export_retry(
        &mut self,
        now_unix_ms: i64,
        retry_export: bool,
    ) -> Result<Option<(RemoteSession, VerifiedSnapshot, TransportKind)>, SyncError> {
        for _ in 0..2 {
            let transport = match self.transports.select(now_unix_ms) {
                Ok(transport) => transport,
                Err(TransportError::Offline) => return Ok(None),
                Err(error) => return Err(error.into()),
            };
            let Some(mut session) = self.session_on_transport(transport, now_unix_ms).await? else {
                continue;
            };
            match self.remote.export(&session, now_unix_ms).await {
                Ok(snapshot)
                    if snapshot.remote_identity == self.transports.expected_remote_identity() =>
                {
                    session.compatibility.pull = DirectionCompatibility::Compatible;
                    self.transports
                        .update_active_compatibility(transport, session.compatibility.clone())?;
                    self.progress.set_pull_compatible(runtime_now_unix_ms());
                    self.transports.record_success(transport, None);
                    return Ok(Some((session, snapshot, transport)));
                }
                Ok(_) => {
                    self.transports.record_failure(
                        transport,
                        TransportFailure::Protocol,
                        now_unix_ms,
                    );
                }
                Err(error) if error.is_compatibility() => {
                    self.progress.fail_export(runtime_now_unix_ms());
                    self.progress.set_compatibility_state(
                        CompatibilityState::PullBlocked,
                        runtime_now_unix_ms(),
                    );
                    return Err(SyncError::CompatibilityBlocked {
                        direction: CompatibilityDirection::Pull,
                        state: CompatibilityState::PullBlocked,
                        reason: error.to_string(),
                    });
                }
                Err(error) => {
                    self.transports
                        .record_failure(transport, error.failure().clone(), now_unix_ms);
                }
            }
            if !retry_export {
                // A fallback can rebind before dispatch, but once it requested
                // an export it consumes today's attempt, even on failure.
                return Ok(None);
            }
        }
        Ok(None)
    }

    async fn recheck_split_brain(
        &mut self,
        active_transport: TransportKind,
        now_unix_ms: i64,
    ) -> Result<(), SyncError> {
        if self.transports.compatibility_state() != CompatibilityState::SplitBrain {
            return Ok(());
        }
        let alternate = self.transports.alternate(active_transport)?;
        match self.remote.initialize(alternate).await {
            Ok(session)
                if session.remote_identity == self.transports.expected_remote_identity() =>
            {
                self.transports
                    .record_compatibility(alternate, session.compatibility)?;
                self.transports.record_success(alternate, None);
            }
            Ok(_) => {
                self.transports
                    .record_failure(alternate, TransportFailure::Protocol, now_unix_ms);
            }
            Err(error) if !error.is_compatibility() => {
                self.transports
                    .record_failure(alternate, error.failure().clone(), now_unix_ms);
            }
            Err(_) => {}
        }
        if self.transports.compatibility_state() == CompatibilityState::SplitBrain {
            self.progress
                .set_compatibility_state(CompatibilityState::SplitBrain, runtime_now_unix_ms());
            return Err(SyncError::CompatibilityBlocked {
                direction: CompatibilityDirection::Both,
                state: CompatibilityState::SplitBrain,
                reason: "transport required-capability fingerprints differ".to_string(),
            });
        }
        Ok(())
    }
}

pub(super) fn snapshot_candidate(
    attempt: &SyncAttempt,
    snapshot: &VerifiedSnapshot,
) -> RemoteCandidate {
    match snapshot.objects.get(&attempt.edge_id) {
        Some(object) => RemoteCandidate::Known(Candidate::Present {
            canonical_digest: object.canonical_digest.clone(),
            canonical: object.canonical.clone(),
        }),
        None if snapshot.complete_families.contains(&attempt.object_type) => {
            RemoteCandidate::Known(Candidate::Missing)
        }
        None => RemoteCandidate::Unknown,
    }
}

pub(super) fn candidate_matches(attempt: &SyncAttempt, snapshot: &VerifiedSnapshot) -> bool {
    match (&attempt.expected, snapshot_candidate(attempt, snapshot)) {
        (
            Candidate::Present {
                canonical_digest, ..
            },
            RemoteCandidate::Known(Candidate::Present {
                canonical_digest: remote_digest,
                ..
            }),
        ) => canonical_digest == &remote_digest,
        (Candidate::Deleted { .. }, RemoteCandidate::Known(Candidate::Missing)) => true,
        _ => false,
    }
}

fn report_orphaned_push_lanes(plan: &SyncPlan) {
    if plan.orphaned_push_local > 0 {
        eprintln!(
            "nmem-edge reconciliation held {} local lane(s) with no outbox intent (orphaned push_local); they cannot be pushed until intent is re-armed",
            plan.orphaned_push_local
        );
    }
}

fn inject(actual: SyncFault, expected: SyncFault, label: &'static str) -> Result<(), SyncError> {
    if actual == expected {
        Err(SyncError::Injected(label))
    } else {
        Ok(())
    }
}

fn report(
    outcome: SyncOutcome,
    run_id: &str,
    transport: TransportKind,
    remote_changes_applied: usize,
    outbox_id: Option<String>,
) -> SyncReport {
    SyncReport {
        outcome,
        run_id: Some(run_id.to_string()),
        transport: Some(transport),
        remote_changes_applied,
        outbox_id,
    }
}
