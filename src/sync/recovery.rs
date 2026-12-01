use std::sync::Arc;

use crate::store::Store;

use super::dispatch::{dispatch_effects, PreparedAttempt};
use super::merge::{MergeAction, RemoteCandidate};
use super::progress::{runtime_now_unix_ms, SyncPhase, SyncRuntimeStatus};
use super::state::{AttemptState, SyncAttempt, SyncPlan, SyncPolicy, SyncPolicyMode};
use super::transport::{TransportKind, TransportPool};
use super::{
    CompatibilityDirection, EffectResult, RemoteReplica, RemoteSession, SyncBatchReport, SyncError,
    SyncFault, SyncOutcome, VerifiedSnapshot,
};

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_recovery_batch<R: RemoteReplica + 'static>(
    store: &Store,
    remote: Arc<R>,
    transports: &mut TransportPool,
    session: &RemoteSession,
    initial_snapshot: Arc<VerifiedSnapshot>,
    plan: &SyncPlan,
    transport: TransportKind,
    remote_changes_applied: usize,
    attempts: Vec<SyncAttempt>,
    now_unix_ms: i64,
    fault: SyncFault,
    max_in_flight: usize,
    progress: &SyncRuntimeStatus,
) -> Result<SyncBatchReport, SyncError> {
    let attempts = super::lanes::select_independent_attempts(attempts);
    let selected = attempts.len();
    progress.set_batch(selected, runtime_now_unix_ms());
    progress.set_phase(SyncPhase::Recovering, runtime_now_unix_ms());

    let mut checkpointable = Vec::new();
    let mut exact_to_verify = Vec::new();
    let mut dispatch = Vec::new();
    let mut verified = 0;
    let mut pending = 0;
    let mut conflicts = plan
        .decisions
        .iter()
        .filter(|decision| decision.action == MergeAction::Conflict)
        .count();

    for mut attempt in attempts {
        let policy = SyncPolicy::for_operation(&attempt.operation, &attempt.payload)
            .map_err(|error| SyncError::Policy(error.to_string()))?;
        match (&policy.mode, attempt.state) {
            (SyncPolicyMode::ConflictPreservingNonRetry { .. }, AttemptState::Checkpointed) => {
                store
                    .complete_acknowledged_non_retry(&attempt.attempt_id, now_unix_ms)
                    .await?;
                verified += 1;
            }
            (SyncPolicyMode::ConflictPreservingNonRetry { .. }, AttemptState::EffectObserved) => {
                checkpointable.push(PreparedAttempt {
                    attempt,
                    mode: policy.mode,
                })
            }
            (SyncPolicyMode::ConflictPreservingNonRetry { .. }, _) => {
                let remote_candidate =
                    super::reconciler::snapshot_candidate(&attempt, &initial_snapshot);
                store
                    .mark_sync_conflict(
                        &attempt,
                        remote_candidate,
                        &initial_snapshot.snapshot_id,
                        now_unix_ms,
                    )
                    .await?;
                conflicts += 1;
            }
            (
                SyncPolicyMode::Exact { .. },
                AttemptState::IntentPersisted | AttemptState::AwaitingSnapshot,
            ) if super::reconciler::candidate_matches(&attempt, &initial_snapshot) => {
                store
                    .mark_sync_effect_observed(
                        &attempt.attempt_id,
                        "snapshot-inferred",
                        now_unix_ms,
                    )
                    .await?;
                attempt.state = AttemptState::EffectObserved;
                checkpointable.push(PreparedAttempt {
                    attempt,
                    mode: policy.mode,
                });
            }
            (
                SyncPolicyMode::Exact { .. },
                AttemptState::IntentPersisted | AttemptState::AwaitingSnapshot,
            ) => {
                let remote_candidate =
                    super::reconciler::snapshot_candidate(&attempt, &initial_snapshot);
                if matches!(remote_candidate, RemoteCandidate::Unknown) {
                    if attempt.state == AttemptState::IntentPersisted {
                        store
                            .mark_sync_awaiting_snapshot(&attempt.attempt_id, now_unix_ms)
                            .await?;
                    }
                    pending += 1;
                } else {
                    dispatch.push(PreparedAttempt {
                        attempt,
                        mode: policy.mode,
                    });
                }
            }
            (SyncPolicyMode::Exact { .. }, AttemptState::EffectObserved) => {
                checkpointable.push(PreparedAttempt {
                    attempt,
                    mode: policy.mode,
                });
            }
            (
                SyncPolicyMode::Exact { .. },
                AttemptState::Checkpointed | AttemptState::ObservedOnce,
            ) => exact_to_verify.push(attempt),
            (SyncPolicyMode::Exact { .. }, _) => {
                return Err(SyncError::Policy(
                    "recovery selected a terminal exact attempt".to_string(),
                ));
            }
        }
    }
    drop(initial_snapshot);

    let applied = dispatch_effects(
        Arc::clone(&remote),
        session,
        dispatch,
        max_in_flight,
        progress,
    )
    .await?;
    inject(
        fault,
        SyncFault::AfterRemoteEffect,
        "after recovered remote effects",
    )?;
    for completion in applied {
        match completion.result {
            Ok(EffectResult::Applied { effect_token }) => {
                store
                    .mark_sync_effect_observed(
                        &completion.attempt.attempt_id,
                        &effect_token,
                        now_unix_ms,
                    )
                    .await?;
                checkpointable.push(PreparedAttempt {
                    attempt: completion.attempt,
                    mode: completion.mode,
                });
            }
            Ok(EffectResult::Rejected { .. }) | Ok(EffectResult::Unknown { .. }) => {
                store
                    .mark_sync_awaiting_snapshot(&completion.attempt.attempt_id, now_unix_ms)
                    .await?;
                pending += 1;
            }
            Err(error) => {
                transports.record_failure(transport, error.failure().clone(), now_unix_ms);
                store
                    .mark_sync_awaiting_snapshot(&completion.attempt.attempt_id, now_unix_ms)
                    .await?;
                pending += 1;
            }
        }
    }
    inject(
        fault,
        SyncFault::AfterEffectObservation,
        "after recovered effect observations",
    )?;

    if !checkpointable.is_empty() {
        progress.set_phase(SyncPhase::Checkpointing, runtime_now_unix_ms());
        let checkpoint = match remote.checkpoint(session).await {
            Ok(checkpoint) => checkpoint,
            Err(error) if error.is_compatibility() => {
                progress.set_compatibility_state(
                    super::compatibility::CompatibilityState::PushBlocked,
                    runtime_now_unix_ms(),
                );
                return Err(SyncError::CompatibilityBlocked {
                    direction: CompatibilityDirection::Push,
                    state: super::compatibility::CompatibilityState::PushBlocked,
                    reason: error.to_string(),
                });
            }
            Err(error) => {
                transports.record_failure(transport, error.failure().clone(), now_unix_ms);
                pending += checkpointable.len() + exact_to_verify.len();
                return finish(
                    store,
                    plan,
                    transport,
                    selected,
                    verified,
                    pending,
                    conflicts,
                    remote_changes_applied,
                    now_unix_ms,
                )
                .await;
            }
        };
        for prepared in checkpointable {
            store
                .mark_sync_checkpointed(&prepared.attempt.attempt_id, &checkpoint, now_unix_ms)
                .await?;
            match prepared.mode {
                SyncPolicyMode::Exact { .. } => exact_to_verify.push(prepared.attempt),
                SyncPolicyMode::ConflictPreservingNonRetry { .. } => {
                    store
                        .complete_acknowledged_non_retry(&prepared.attempt.attempt_id, now_unix_ms)
                        .await?;
                    verified += 1;
                }
            }
        }
        inject(
            fault,
            SyncFault::AfterCheckpoint,
            "after recovered checkpoint",
        )?;
    }

    if !exact_to_verify.is_empty() {
        progress.begin_verification(1, runtime_now_unix_ms());
        let first = match remote.export(session, now_unix_ms.saturating_add(1)).await {
            Ok(snapshot) => snapshot,
            Err(error) if error.is_compatibility() => {
                progress.fail_export(runtime_now_unix_ms());
                progress.set_compatibility_state(
                    super::compatibility::CompatibilityState::PullBlocked,
                    runtime_now_unix_ms(),
                );
                return Err(SyncError::CompatibilityBlocked {
                    direction: CompatibilityDirection::Pull,
                    state: super::compatibility::CompatibilityState::PullBlocked,
                    reason: error.to_string(),
                });
            }
            Err(error) => {
                progress.fail_export(runtime_now_unix_ms());
                transports.record_failure(transport, error.failure().clone(), now_unix_ms);
                pending += exact_to_verify.len();
                return finish(
                    store,
                    plan,
                    transport,
                    selected,
                    verified,
                    pending,
                    conflicts,
                    remote_changes_applied,
                    now_unix_ms,
                )
                .await;
            }
        };
        progress.finish_export(&first, runtime_now_unix_ms());
        let mut needs_second = Vec::new();
        for attempt in exact_to_verify {
            if store
                .record_sync_observation(&attempt.attempt_id, &first, now_unix_ms)
                .await?
            {
                verified += 1;
            } else {
                needs_second.push(attempt);
            }
        }
        let mut convergence_snapshot = first.snapshot_id.clone();
        drop(first);
        inject(
            fault,
            SyncFault::AfterFirstVerification,
            "after recovered first verification",
        )?;

        if !needs_second.is_empty() {
            progress.begin_verification(2, runtime_now_unix_ms());
            let second = match remote.export(session, now_unix_ms.saturating_add(2)).await {
                Ok(snapshot) => snapshot,
                Err(error) if error.is_compatibility() => {
                    progress.fail_export(runtime_now_unix_ms());
                    progress.set_compatibility_state(
                        super::compatibility::CompatibilityState::PullBlocked,
                        runtime_now_unix_ms(),
                    );
                    return Err(SyncError::CompatibilityBlocked {
                        direction: CompatibilityDirection::Pull,
                        state: super::compatibility::CompatibilityState::PullBlocked,
                        reason: error.to_string(),
                    });
                }
                Err(error) => {
                    progress.fail_export(runtime_now_unix_ms());
                    transports.record_failure(transport, error.failure().clone(), now_unix_ms);
                    pending += needs_second.len();
                    return finish(
                        store,
                        plan,
                        transport,
                        selected,
                        verified,
                        pending,
                        conflicts,
                        remote_changes_applied,
                        now_unix_ms,
                    )
                    .await;
                }
            };
            progress.finish_export(&second, runtime_now_unix_ms());
            convergence_snapshot = second.snapshot_id.clone();
            for attempt in needs_second {
                if store
                    .record_sync_observation(&attempt.attempt_id, &second, now_unix_ms)
                    .await?
                {
                    verified += 1;
                } else {
                    pending += 1;
                }
            }
        }
        if pending == 0 {
            store
                .record_verified_convergence(&convergence_snapshot, now_unix_ms)
                .await?;
        }
    }

    finish(
        store,
        plan,
        transport,
        selected,
        verified,
        pending,
        conflicts,
        remote_changes_applied,
        now_unix_ms,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn finish(
    store: &Store,
    plan: &SyncPlan,
    transport: TransportKind,
    selected: usize,
    verified: usize,
    pending: usize,
    conflicts: usize,
    remote_changes_applied: usize,
    now_unix_ms: i64,
) -> Result<SyncBatchReport, SyncError> {
    let outcome = if conflicts > 0 {
        SyncOutcome::Conflict
    } else if pending > 0 {
        SyncOutcome::Pending
    } else if verified > 0 {
        SyncOutcome::Verified
    } else {
        SyncOutcome::Idle
    };
    store
        .transition_sync_run(&plan.run_id, outcome.as_str(), None, now_unix_ms)
        .await?;
    Ok(SyncBatchReport {
        outcome,
        run_id: Some(plan.run_id.clone()),
        transport: Some(transport),
        selected,
        verified,
        pending,
        conflicts,
        remote_changes_applied,
    })
}

fn inject(actual: SyncFault, expected: SyncFault, label: &'static str) -> Result<(), SyncError> {
    if actual == expected {
        Err(SyncError::Injected(label))
    } else {
        Ok(())
    }
}
