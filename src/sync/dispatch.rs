use std::sync::Arc;

use tokio::task::JoinSet;

use super::progress::{runtime_now_unix_ms, SyncRuntimeStatus};
use super::state::{SyncAttempt, SyncPolicyMode};
use super::{EffectResult, RemoteEffect, RemoteError, RemoteReplica, RemoteSession, SyncError};

pub(super) struct PreparedAttempt {
    pub attempt: SyncAttempt,
    pub mode: SyncPolicyMode,
}

pub(super) struct ApplyResult {
    pub attempt: SyncAttempt,
    pub mode: SyncPolicyMode,
    pub result: Result<EffectResult, RemoteError>,
}

pub(super) async fn dispatch_effects<R: RemoteReplica + 'static>(
    remote: Arc<R>,
    session: &RemoteSession,
    prepared: Vec<PreparedAttempt>,
    max_in_flight: usize,
    progress: &SyncRuntimeStatus,
) -> Result<Vec<ApplyResult>, SyncError> {
    let mut completed = Vec::with_capacity(prepared.len());
    let mut pending = prepared.into_iter();
    let mut tasks = JoinSet::new();
    for prepared in pending.by_ref().take(max_in_flight) {
        spawn_apply(&mut tasks, &remote, session, prepared, progress);
    }
    while let Some(result) = tasks.join_next().await {
        let completion = result
            .map_err(|error| SyncError::Policy(format!("remote apply task failed: {error}")))?;
        let operation_class = operation_class(&completion.attempt, &completion.mode);
        let outcome = match (&completion.mode, &completion.result) {
            (_, Ok(EffectResult::Applied { .. })) => "applied",
            (SyncPolicyMode::Exact { .. }, Ok(_)) => "pending",
            (SyncPolicyMode::ConflictPreservingNonRetry { .. }, Ok(_)) => "conflict",
            (_, Err(_)) => "error",
        };
        progress.finish_effect(operation_class, outcome, runtime_now_unix_ms());
        completed.push(completion);
        if let Some(prepared) = pending.next() {
            spawn_apply(&mut tasks, &remote, session, prepared, progress);
        }
    }
    Ok(completed)
}
fn spawn_apply<R: RemoteReplica + 'static>(
    tasks: &mut JoinSet<ApplyResult>,
    remote: &Arc<R>,
    session: &RemoteSession,
    prepared: PreparedAttempt,
    progress: &SyncRuntimeStatus,
) {
    progress.begin_effect(
        &prepared.attempt.outbox_id,
        operation_class(&prepared.attempt, &prepared.mode),
        runtime_now_unix_ms(),
    );
    let remote = Arc::clone(remote);
    let session = session.clone();
    tasks.spawn(async move {
        let result = remote
            .apply(&session, &RemoteEffect::from(&prepared.attempt))
            .await;
        ApplyResult {
            attempt: prepared.attempt,
            mode: prepared.mode,
            result,
        }
    });
}

fn operation_class(attempt: &SyncAttempt, mode: &SyncPolicyMode) -> &'static str {
    if attempt.payload.get("plan_id").is_some() {
        "plan_based"
    } else if matches!(mode, SyncPolicyMode::Exact { .. }) {
        "exact"
    } else {
        "non_retry"
    }
}
