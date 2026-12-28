use std::sync::Arc;

use crate::store::Store;

use super::dispatch::{dispatch_effects, PreparedAttempt};
use super::merge::RemoteCandidate;
use super::progress::{runtime_now_unix_ms, SyncPhase, SyncRuntimeStatus};
use super::state::{AttemptState, SyncPlan, SyncPolicy, SyncPolicyMode};
use super::transport::{TransportKind, TransportPool};
use super::{
    CompatibilityDirection, EffectResult, RemoteReplica, RemoteSession, SyncBatchReport, SyncError,
    SyncFault, SyncOutcome, VerifiedSnapshot,
};

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_batch<R: RemoteReplica + 'static>(
    store: &Store,
    remote: Arc<R>,
    transports: &mut TransportPool,
    session: &RemoteSession,
    initial_snapshot: Arc<VerifiedSnapshot>,
    plan: &SyncPlan,
    transport: TransportKind,
    remote_changes_applied: usize,
    now_unix_ms: i64,
    fault: SyncFault,
    batch_size: usize,
    max_in_flight: usize,
    progress: &SyncRuntimeStatus,
    verify_effects_by_export: bool,
) -> Result<SyncBatchReport, SyncError> {
    if batch_size == 0 || max_in_flight == 0 || max_in_flight > batch_size {
        return Err(SyncError::Policy(
            "sync batch limits require 1 <= max_in_flight <= batch_size".to_string(),
        ));
    }
    let plan_conflicts = plan
        .decisions
        .iter()
        .filter(|decision| decision.action == super::merge::MergeAction::Conflict)
        .count();
    let candidates = store.next_outbox_batch(batch_size).await?;
    let work = super::lanes::select_independent_work(candidates);
    if work.is_empty() {
        let outcome = if plan_conflicts > 0 {
            SyncOutcome::Conflict
        } else if remote_changes_applied == 0 {
            SyncOutcome::Idle
        } else {
            SyncOutcome::RemoteApplied
        };
        // Reconciliation is complete for this snapshot when nothing is left to
        // push, nothing is conflicted, and no apply was deferred to a later
        // observation. Record verified convergence so `lag_generations` tracks
        // the applied remote state instead of staying pinned to the last local
        // effect verification (a read-mostly edge may never push anything).
        // Best-effort: the store refuses when pending/uncertain writes remain.
        let completed_unix_ms = runtime_now_unix_ms();
        if plan_conflicts == 0 && plan.deferred_apply == 0 {
            let _ = store
                .record_verified_convergence(&plan.snapshot_id, completed_unix_ms)
                .await?;
        }
        store
            .transition_sync_run(&plan.run_id, outcome.as_str(), None, completed_unix_ms)
            .await?;
        return Ok(batch_report(
            outcome,
            plan,
            transport,
            0,
            0,
            0,
            plan_conflicts,
            remote_changes_applied,
        ));
    }

    let selected = work.len();
    progress.set_batch(selected, runtime_now_unix_ms());
    let mut ready_without_apply = Vec::new();
    let mut dispatch = Vec::new();
    let mut pending = 0;
    let mut conflicts = plan_conflicts;
    for work in work {
        let policy = SyncPolicy::for_operation(&work.operation, &work.payload)
            .map_err(|error| SyncError::Policy(error.to_string()))?;
        let mut attempt = store
            .begin_sync_attempt(&plan.run_id, &work, &policy, now_unix_ms)
            .await?;
        let remote_candidate = super::reconciler::snapshot_candidate(&attempt, &initial_snapshot);
        match &policy.mode {
            SyncPolicyMode::Exact { .. }
                if super::reconciler::candidate_matches(&attempt, &initial_snapshot) =>
            {
                store
                    .mark_sync_effect_observed(
                        &attempt.attempt_id,
                        "snapshot-inferred",
                        now_unix_ms,
                    )
                    .await?;
                attempt.state = AttemptState::EffectObserved;
                ready_without_apply.push(PreparedAttempt {
                    attempt,
                    mode: policy.mode,
                });
            }
            SyncPolicyMode::Exact { .. }
                if matches!(remote_candidate, RemoteCandidate::Unknown) =>
            {
                store
                    .mark_sync_awaiting_snapshot(&attempt.attempt_id, now_unix_ms)
                    .await?;
                pending += 1;
            }
            SyncPolicyMode::ConflictPreservingNonRetry { .. }
                if matches!(remote_candidate, RemoteCandidate::Unknown) =>
            {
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
            _ => dispatch.push(PreparedAttempt {
                attempt,
                mode: policy.mode,
            }),
        }
    }

    let mut applied = dispatch_effects(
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
        "after batched remote effects",
    )?;
    let mut checkpointable = ready_without_apply;
    for completion in applied.drain(..) {
        match completion.result {
            Ok(EffectResult::Applied { effect_token }) => {
                store
                    .mark_sync_effect_observed(
                        &completion.attempt.attempt_id,
                        &effect_token,
                        now_unix_ms,
                    )
                    .await?;
                let mut attempt = completion.attempt;
                attempt.state = AttemptState::EffectObserved;
                checkpointable.push(PreparedAttempt {
                    attempt,
                    mode: completion.mode,
                });
            }
            Ok(EffectResult::Rejected { .. }) | Ok(EffectResult::Unknown { .. })
                if matches!(completion.mode, SyncPolicyMode::Exact { .. }) =>
            {
                store
                    .mark_sync_awaiting_snapshot(&completion.attempt.attempt_id, now_unix_ms)
                    .await?;
                pending += 1;
            }
            Ok(EffectResult::Rejected { .. }) | Ok(EffectResult::Unknown { .. }) => {
                let remote_candidate =
                    super::reconciler::snapshot_candidate(&completion.attempt, &initial_snapshot);
                store
                    .mark_sync_conflict(
                        &completion.attempt,
                        remote_candidate,
                        &initial_snapshot.snapshot_id,
                        now_unix_ms,
                    )
                    .await?;
                conflicts += 1;
            }
            Err(error) if matches!(completion.mode, SyncPolicyMode::Exact { .. }) => {
                transports.record_failure(transport, error.failure().clone(), now_unix_ms);
                store
                    .mark_sync_awaiting_snapshot(&completion.attempt.attempt_id, now_unix_ms)
                    .await?;
                pending += 1;
            }
            Err(error) => {
                transports.record_failure(transport, error.failure().clone(), now_unix_ms);
                let remote_candidate =
                    super::reconciler::snapshot_candidate(&completion.attempt, &initial_snapshot);
                store
                    .mark_sync_conflict(
                        &completion.attempt,
                        remote_candidate,
                        &initial_snapshot.snapshot_id,
                        now_unix_ms,
                    )
                    .await?;
                conflicts += 1;
            }
        }
    }
    drop(initial_snapshot);
    inject(
        fault,
        SyncFault::AfterEffectObservation,
        "after batched effect observations",
    )?;

    if checkpointable.is_empty() {
        let outcome = batch_outcome(0, pending, conflicts);
        store
            .transition_sync_run(&plan.run_id, outcome.as_str(), None, now_unix_ms)
            .await?;
        return Ok(batch_report(
            outcome,
            plan,
            transport,
            selected,
            0,
            pending,
            conflicts,
            remote_changes_applied,
        ));
    }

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
            pending += checkpointable.len();
            store
                .transition_sync_run(&plan.run_id, "pending", None, now_unix_ms)
                .await?;
            return Ok(batch_report(
                SyncOutcome::Pending,
                plan,
                transport,
                selected,
                0,
                pending,
                conflicts,
                remote_changes_applied,
            ));
        }
    };
    for prepared in &checkpointable {
        store
            .mark_sync_checkpointed(&prepared.attempt.attempt_id, &checkpoint, now_unix_ms)
            .await?;
    }
    inject(
        fault,
        SyncFault::AfterCheckpoint,
        "after batched checkpoint",
    )?;

    let mut verified = 0;
    let mut exact = Vec::new();
    for prepared in checkpointable {
        match prepared.mode {
            SyncPolicyMode::Exact { .. } => exact.push(prepared.attempt),
            SyncPolicyMode::ConflictPreservingNonRetry { .. } => {
                store
                    .complete_acknowledged_non_retry(&prepared.attempt.attempt_id, now_unix_ms)
                    .await?;
                verified += 1;
            }
        }
    }

    if !exact.is_empty() && !verify_effects_by_export {
        // Gateway/cache role: the remote already acknowledged each effect with an
        // effect token and a checkpoint, so confirm from that acknowledgement
        // instead of downloading the whole remote snapshot twice more. The remote
        // has no incremental notification, so the periodic full-export refresh
        // (NMEM_EDGE_REMOTE_SYNC_INTERVAL_SECONDS) is what reconciles drift.
        for prepared in &exact {
            store
                .complete_acknowledged_non_retry(&prepared.attempt_id, now_unix_ms)
                .await?;
            verified += 1;
        }
    } else if !exact.is_empty() {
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
                pending += exact.len();
                store
                    .transition_sync_run(&plan.run_id, "pending", None, now_unix_ms)
                    .await?;
                return Ok(batch_report(
                    SyncOutcome::Pending,
                    plan,
                    transport,
                    selected,
                    verified,
                    pending,
                    conflicts,
                    remote_changes_applied,
                ));
            }
        };
        progress.finish_export(&first, runtime_now_unix_ms());
        for attempt in &exact {
            store
                .record_sync_observation(&attempt.attempt_id, &first, now_unix_ms)
                .await?;
        }
        drop(first);
        inject(
            fault,
            SyncFault::AfterFirstVerification,
            "after batched first verification",
        )?;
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
                pending += exact.len();
                store
                    .transition_sync_run(&plan.run_id, "pending", None, now_unix_ms)
                    .await?;
                return Ok(batch_report(
                    SyncOutcome::Pending,
                    plan,
                    transport,
                    selected,
                    verified,
                    pending,
                    conflicts,
                    remote_changes_applied,
                ));
            }
        };
        progress.finish_export(&second, runtime_now_unix_ms());
        for attempt in &exact {
            if store
                .record_sync_observation(&attempt.attempt_id, &second, now_unix_ms)
                .await?
            {
                verified += 1;
            } else {
                pending += 1;
            }
        }
        if pending == 0 {
            store
                .record_verified_convergence(&second.snapshot_id, now_unix_ms)
                .await?;
        }
    }

    let outcome = batch_outcome(verified, pending, conflicts);
    progress.set_phase(SyncPhase::Committing, runtime_now_unix_ms());
    store
        .transition_sync_run(&plan.run_id, outcome.as_str(), None, now_unix_ms)
        .await?;
    Ok(batch_report(
        outcome,
        plan,
        transport,
        selected,
        verified,
        pending,
        conflicts,
        remote_changes_applied,
    ))
}

/// Pushes locally accepted outbox work without downloading a remote snapshot.
///
/// The steady-state remote-to-edge freshness path is the ostore delta lane, so
/// a push epoch only needs a session, the remote MCP effect acknowledgement and
/// a checkpoint. Ambiguous exact effects keep the snapshot-verification rule
/// and are recovered by the snapshot path on a later epoch.
#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_push_batch<R: RemoteReplica + 'static>(
    store: &Store,
    remote: Arc<R>,
    transports: &mut TransportPool,
    session: &RemoteSession,
    run_id: &str,
    transport: TransportKind,
    now_unix_ms: i64,
    fault: SyncFault,
    batch_size: usize,
    max_in_flight: usize,
    progress: &SyncRuntimeStatus,
    verify_effects_by_export: bool,
) -> Result<SyncBatchReport, SyncError> {
    if batch_size == 0 || max_in_flight == 0 || max_in_flight > batch_size {
        return Err(SyncError::Policy(
            "sync batch limits require 1 <= max_in_flight <= batch_size".to_string(),
        ));
    }
    let candidates = store.next_outbox_batch(batch_size).await?;
    let work = super::lanes::select_independent_work(candidates);
    if work.is_empty() {
        let completed = runtime_now_unix_ms();
        store
            .transition_sync_run(run_id, SyncOutcome::Idle.as_str(), None, completed)
            .await?;
        return Ok(push_report(
            SyncOutcome::Idle,
            run_id,
            transport,
            0,
            0,
            0,
            0,
        ));
    }
    let selected = work.len();
    progress.set_batch(selected, runtime_now_unix_ms());
    let mut dispatch = Vec::with_capacity(selected);
    let mut pending = 0;
    let mut conflicts = 0;
    for work in work {
        let policy = SyncPolicy::for_operation(&work.operation, &work.payload)
            .map_err(|error| SyncError::Policy(error.to_string()))?;
        let attempt = store
            .begin_sync_attempt(run_id, &work, &policy, now_unix_ms)
            .await?;
        dispatch.push(PreparedAttempt {
            attempt,
            mode: policy.mode,
        });
    }
    let mut applied = dispatch_effects(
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
        "after batched remote effects",
    )?;
    let mut checkpointable = Vec::new();
    let push_snapshot = format!("push:{run_id}");
    for completion in applied.drain(..) {
        match completion.result {
            Ok(EffectResult::Applied { effect_token }) => {
                store
                    .mark_sync_effect_observed(
                        &completion.attempt.attempt_id,
                        &effect_token,
                        now_unix_ms,
                    )
                    .await?;
                let mut attempt = completion.attempt;
                attempt.state = AttemptState::EffectObserved;
                checkpointable.push(PreparedAttempt {
                    attempt,
                    mode: completion.mode,
                });
            }
            Ok(EffectResult::Rejected { .. }) | Ok(EffectResult::Unknown { .. }) => {
                match completion.mode {
                    SyncPolicyMode::Exact { .. } => {
                        store
                            .mark_sync_awaiting_snapshot(
                                &completion.attempt.attempt_id,
                                now_unix_ms,
                            )
                            .await?;
                        pending += 1;
                    }
                    SyncPolicyMode::ConflictPreservingNonRetry { .. } => {
                        store
                            .mark_sync_conflict(
                                &completion.attempt,
                                RemoteCandidate::Unknown,
                                &push_snapshot,
                                now_unix_ms,
                            )
                            .await?;
                        conflicts += 1;
                    }
                }
            }
            Err(error) => {
                transports.record_failure(transport, error.failure().clone(), now_unix_ms);
                match completion.mode {
                    SyncPolicyMode::Exact { .. } => {
                        store
                            .mark_sync_awaiting_snapshot(
                                &completion.attempt.attempt_id,
                                now_unix_ms,
                            )
                            .await?;
                        pending += 1;
                    }
                    SyncPolicyMode::ConflictPreservingNonRetry { .. } => {
                        store
                            .mark_sync_conflict(
                                &completion.attempt,
                                RemoteCandidate::Unknown,
                                &push_snapshot,
                                now_unix_ms,
                            )
                            .await?;
                        conflicts += 1;
                    }
                }
            }
        }
    }
    inject(
        fault,
        SyncFault::AfterEffectObservation,
        "after batched effect observations",
    )?;
    if checkpointable.is_empty() {
        let outcome = batch_outcome(0, pending, conflicts);
        store
            .transition_sync_run(run_id, outcome.as_str(), None, now_unix_ms)
            .await?;
        return Ok(push_report(
            outcome, run_id, transport, selected, 0, pending, conflicts,
        ));
    }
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
            pending += checkpointable.len();
            store
                .transition_sync_run(run_id, "pending", None, now_unix_ms)
                .await?;
            return Ok(push_report(
                SyncOutcome::Pending,
                run_id,
                transport,
                selected,
                0,
                pending,
                conflicts,
            ));
        }
    };
    for prepared in &checkpointable {
        store
            .mark_sync_checkpointed(&prepared.attempt.attempt_id, &checkpoint, now_unix_ms)
            .await?;
    }
    transports.record_success(transport, None);
    inject(
        fault,
        SyncFault::AfterCheckpoint,
        "after batched checkpoint",
    )?;

    let mut verified = 0;
    let mut exact = Vec::new();
    for prepared in checkpointable {
        match prepared.mode {
            SyncPolicyMode::Exact { .. } => exact.push(prepared.attempt),
            SyncPolicyMode::ConflictPreservingNonRetry { .. } => {
                store
                    .complete_acknowledged_non_retry(&prepared.attempt.attempt_id, now_unix_ms)
                    .await?;
                verified += 1;
            }
        }
    }
    if !exact.is_empty() && !verify_effects_by_export {
        for attempt in &exact {
            store
                .complete_acknowledged_non_retry(&attempt.attempt_id, now_unix_ms)
                .await?;
            verified += 1;
        }
    } else if !exact.is_empty() {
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
                pending += exact.len();
                store
                    .transition_sync_run(run_id, "pending", None, now_unix_ms)
                    .await?;
                return Ok(push_report(
                    SyncOutcome::Pending,
                    run_id,
                    transport,
                    selected,
                    verified,
                    pending,
                    conflicts,
                ));
            }
        };
        progress.finish_export(&first, runtime_now_unix_ms());
        for attempt in &exact {
            store
                .record_sync_observation(&attempt.attempt_id, &first, now_unix_ms)
                .await?;
        }
        drop(first);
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
                pending += exact.len();
                store
                    .transition_sync_run(run_id, "pending", None, now_unix_ms)
                    .await?;
                return Ok(push_report(
                    SyncOutcome::Pending,
                    run_id,
                    transport,
                    selected,
                    verified,
                    pending,
                    conflicts,
                ));
            }
        };
        progress.finish_export(&second, runtime_now_unix_ms());
        for attempt in &exact {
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
    let outcome = batch_outcome(verified, pending, conflicts);
    progress.set_phase(SyncPhase::Committing, runtime_now_unix_ms());
    store
        .transition_sync_run(run_id, outcome.as_str(), None, now_unix_ms)
        .await?;
    Ok(push_report(
        outcome, run_id, transport, selected, verified, pending, conflicts,
    ))
}

#[allow(clippy::too_many_arguments)]
fn push_report(
    outcome: SyncOutcome,
    run_id: &str,
    transport: TransportKind,
    selected: usize,
    verified: usize,
    pending: usize,
    conflicts: usize,
) -> SyncBatchReport {
    SyncBatchReport {
        outcome,
        run_id: Some(run_id.to_string()),
        transport: Some(transport),
        selected,
        verified,
        pending,
        conflicts,
        remote_changes_applied: 0,
    }
}

fn batch_outcome(verified: usize, pending: usize, conflicts: usize) -> SyncOutcome {
    if conflicts > 0 {
        SyncOutcome::Conflict
    } else if pending > 0 {
        SyncOutcome::Pending
    } else if verified > 0 {
        SyncOutcome::Verified
    } else {
        SyncOutcome::Idle
    }
}

#[allow(clippy::too_many_arguments)]
fn batch_report(
    outcome: SyncOutcome,
    plan: &SyncPlan,
    transport: TransportKind,
    selected: usize,
    verified: usize,
    pending: usize,
    conflicts: usize,
    remote_changes_applied: usize,
) -> SyncBatchReport {
    SyncBatchReport {
        outcome,
        run_id: Some(plan.run_id.clone()),
        transport: Some(transport),
        selected,
        verified,
        pending,
        conflicts,
        remote_changes_applied,
    }
}

fn inject(actual: SyncFault, expected: SyncFault, label: &'static str) -> Result<(), SyncError> {
    if actual == expected {
        Err(SyncError::Injected(label))
    } else {
        Ok(())
    }
}
