use std::time::{Duration, SystemTime, UNIX_EPOCH};

use thiserror::Error;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::config::EdgeConfig;
use crate::operator::PRODUCTION_TARGET;
use crate::store::{Store, StoreError};

use super::compatibility::CompatibilityState;
use super::http::{HttpEventSource, HttpRemoteReplica};
pub use super::progress::{
    EventStreamState, RuntimeTransportStatus, SyncRuntimeSnapshot, SyncRuntimeStatus, SyncTrigger,
};
use super::state::{RefreshHintSnapshot, RefreshHints};
use super::transport::{CircuitConfig, TransportKind, TransportPool};
use super::{Reconciler, RemoteError, SyncError, SyncFault, SyncOutcome};

const EVENT_DEBOUNCE: Duration = Duration::from_millis(250);
const EVENT_RECONNECT_MIN_DELAY: Duration = Duration::from_secs(1);
const EVENT_RECONNECT_MAX_DELAY: Duration = Duration::from_secs(30);
const EVENT_STREAM_STABLE_AFTER: Duration = Duration::from_secs(30);
const EVENT_STREAM_STARTUP_GRACE: Duration = Duration::from_secs(5);
const MAX_EVENT_BYTES: usize = 16 * 1024;
const LOCAL_WRITE_ECHO_WINDOW: Duration = Duration::from_secs(30);
const REMOTE_PULL_MIN_INTERVAL: Duration = Duration::from_secs(5 * 60);
const SUPPRESSED_EVENT_REPAIR_DELAY: Duration = Duration::from_secs(5 * 60);
const COMPATIBILITY_RETRY: Duration = Duration::from_secs(5 * 60);
const OFFLINE_RETRY: Duration = Duration::from_secs(5);
const PENDING_RETRY: Duration = Duration::from_secs(2);
/// Unreachable transports back off, but never as far as the full anti-entropy
/// interval: a reachable owner should recover within minutes.
const OFFLINE_RETRY_CEILING: Duration = Duration::from_secs(5 * 60);
const OUTBOX_RETRY_MIN: Duration = Duration::from_secs(1);
const OUTBOX_RETRY_MAX: Duration = Duration::from_secs(30);
const OUTBOX_IDLE_RECHECK: Duration = Duration::from_secs(60);
/// Maximum doubling steps for the stalled-epoch backoff; the delay saturates at
/// the caller's ceiling rather than growing without bound.
const STALL_BACKOFF_MAX_SHIFT: u32 = 16;

struct SyncScheduler {
    repair_interval: Duration,
    next_repair_at: Instant,
    retry_at: Option<Instant>,
    remote_due_at: Option<Instant>,
    pending_remote_generation: u64,
    processed_remote_generation: u64,
    processed_reconnect_total: u64,
    seen_local_generation: u64,
    seen_reconnect_total: u64,
    seen_suppressed_total: u64,
    last_pull_success_at: Option<Instant>,
    startup_gate_until: Option<Instant>,
    compatibility_blocked: bool,
    /// Consecutive epochs that ended without verified progress. Any stall must
    /// back off: the anti-entropy interval is defined from the last *successful*
    /// complete pull, so a lane that can never converge would otherwise re-run
    /// the whole epoch (three full remote exports) on a fixed short timer.
    stalled_epochs: u32,
}

struct AbortTask<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub struct SyncWorker {
    store: Store,
    reconciler: Reconciler<HttpRemoteReplica>,
    outbox: Option<Reconciler<HttpRemoteReplica>>,
    event_source: HttpEventSource,
    event_hints: RefreshHints,
    status: SyncRuntimeStatus,
    repair_interval: Duration,
    batch_size: usize,
    max_in_flight: usize,
    cache_only: bool,
    incremental: Option<std::sync::Arc<super::incremental::CacheSynchronizer>>,
}

#[derive(Debug, Error)]
pub enum SyncWorkerError {
    #[error("remote synchronization configuration is incomplete")]
    IncompleteConfig,
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Remote(#[from] RemoteError),
    #[error(transparent)]
    Sync(#[from] SyncError),
    #[error("event synchronization worker stopped: {0}")]
    EventWorker(String),
}

impl SyncScheduler {
    fn new(repair_interval: Duration, startup_grace: Duration) -> Self {
        let now = Instant::now();
        Self {
            repair_interval,
            next_repair_at: now + startup_grace,
            retry_at: None,
            remote_due_at: None,
            pending_remote_generation: 0,
            processed_remote_generation: 0,
            processed_reconnect_total: 0,
            seen_local_generation: 0,
            seen_reconnect_total: 0,
            seen_suppressed_total: 0,
            last_pull_success_at: None,
            startup_gate_until: Some(now + startup_grace),
            compatibility_blocked: false,
            stalled_epochs: 0,
        }
    }

    async fn wait_for_trigger(
        &mut self,
        store: &Store,
        local_rx: &mut watch::Receiver<u64>,
        hints: &RefreshHints,
        event_rx: &mut watch::Receiver<u64>,
    ) -> Result<SyncTrigger, StoreError> {
        loop {
            let local_generation = *local_rx.borrow_and_update();
            let _ = *event_rx.borrow_and_update();
            let events = hints.snapshot();
            let now = Instant::now();
            self.observe_generations(local_generation, events, now);

            let now_unix_ms = now_unix_ms();
            let backlog = store.sync_backlog(now_unix_ms).await?;
            let recoverable = if backlog.pending > 0 {
                store.recoverable_sync_attempt(now_unix_ms).await?.is_some()
            } else {
                false
            };
            if let Some(trigger) =
                self.ready_trigger(now, local_generation, events, backlog.pending, recoverable)
            {
                return Ok(trigger);
            }

            let deadline = self.next_wake(now, events);
            tokio::select! {
                changed = local_rx.changed() => {
                    changed.map_err(|_| StoreError::Corrupt(
                        "local work notification channel closed".to_string()
                    ))?;
                }
                changed = event_rx.changed() => {
                    changed.map_err(|_| StoreError::Corrupt(
                        "remote event notification channel closed".to_string()
                    ))?;
                }
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }
    }

    fn observe_generations(
        &mut self,
        local_generation: u64,
        events: RefreshHintSnapshot,
        now: Instant,
    ) {
        if !self.compatibility_blocked
            && (local_generation > self.seen_local_generation
                || events.reconnect_total > self.seen_reconnect_total)
        {
            self.retry_at = None;
        }
        if events.suppressed_total > self.seen_suppressed_total {
            self.seen_suppressed_total = events.suppressed_total;
            self.next_repair_at = self.next_repair_at.min(now + SUPPRESSED_EVENT_REPAIR_DELAY);
        }
        if events.generation > self.processed_remote_generation
            && events.generation != self.pending_remote_generation
        {
            self.pending_remote_generation = events.generation;
            let due = if events.reconnect_total > self.processed_reconnect_total {
                now
            } else {
                let debounced = now + EVENT_DEBOUNCE;
                self.last_pull_success_at.map_or(debounced, |last| {
                    debounced.max(last + REMOTE_PULL_MIN_INTERVAL)
                })
            };
            self.remote_due_at = Some(self.remote_due_at.map_or(due, |current| current.min(due)));
        }
    }

    fn ready_trigger(
        &self,
        now: Instant,
        local_generation: u64,
        events: RefreshHintSnapshot,
        pending: u64,
        recoverable: bool,
    ) -> Option<SyncTrigger> {
        if self
            .startup_gate_until
            .is_some_and(|until| events.active_transport.is_none() && now < until)
        {
            return None;
        }
        if self.retry_at.is_some_and(|retry_at| now < retry_at) {
            return None;
        }
        if recoverable {
            return Some(SyncTrigger::Recovery);
        }
        let remote_due = events.generation > self.processed_remote_generation
            && now >= self.remote_due_at.unwrap_or(now);
        if remote_due && events.reconnect_total > self.processed_reconnect_total {
            return Some(SyncTrigger::Reconnect);
        }
        if pending > 0 {
            return Some(SyncTrigger::Local);
        }
        if events.generation > self.processed_remote_generation {
            if remote_due {
                return Some(SyncTrigger::Remote);
            }
            return None;
        }
        if local_generation > self.seen_local_generation {
            return Some(SyncTrigger::Local);
        }
        (now >= self.next_repair_at).then_some(SyncTrigger::Repair)
    }

    fn next_wake(&self, now: Instant, events: RefreshHintSnapshot) -> Instant {
        if let Some(until) = self.startup_gate_until {
            if events.active_transport.is_none() && now < until {
                return until;
            }
        }
        if let Some(retry_at) = self.retry_at {
            if now < retry_at {
                return retry_at;
            }
        }
        if events.generation > self.processed_remote_generation {
            return self.remote_due_at.unwrap_or(now);
        }
        self.next_repair_at
    }

    fn begin_epoch(&mut self, local_generation: u64, events: RefreshHintSnapshot) {
        self.startup_gate_until = None;
        self.seen_local_generation = self.seen_local_generation.max(local_generation);
        self.seen_reconnect_total = self.seen_reconnect_total.max(events.reconnect_total);
    }

    fn record_pull_success(&mut self, now: Instant, events: RefreshHintSnapshot) {
        self.last_pull_success_at = Some(now);
        // Convergence evidence may expire without requiring another full export.
        self.next_repair_at = now + self.repair_interval;
        self.startup_gate_until = None;
        self.retry_at = None;
        self.compatibility_blocked = false;
        self.processed_remote_generation = self.processed_remote_generation.max(events.generation);
        self.processed_reconnect_total = self.processed_reconnect_total.max(events.reconnect_total);
        if self.pending_remote_generation <= self.processed_remote_generation {
            self.remote_due_at = None;
        }
    }

    fn record_failure(&mut self, now: Instant, delay: Duration) {
        self.retry_at = Some(now + delay);
    }

    /// Schedules a prompt retry after an epoch that verified work or applied a
    /// remote change. Progress clears the stall escalation.
    fn record_retry(&mut self, now: Instant, delay: Duration) {
        self.stalled_epochs = 0;
        self.retry_at = Some(now + delay);
    }

    /// Schedules a backed-off retry after an epoch that made no progress.
    ///
    /// The delay doubles per consecutive stalled epoch, bounded by `ceiling`, so
    /// a lane that cannot converge degrades to a slow anti-entropy retry instead
    /// of spinning a full export epoch on a fixed short timer.
    fn record_stall(&mut self, now: Instant, base: Duration, ceiling: Duration) {
        self.stalled_epochs = self.stalled_epochs.saturating_add(1);
        let shift = self
            .stalled_epochs
            .saturating_sub(1)
            .min(STALL_BACKOFF_MAX_SHIFT);
        let delay = base.saturating_mul(1u32 << shift).min(ceiling.max(base));
        self.retry_at = Some(now + delay);
    }

    /// Clears the stall escalation because the pipeline converged.
    fn record_converged(&mut self) {
        self.stalled_epochs = 0;
    }

    fn stalled_epochs(&self) -> u32 {
        self.stalled_epochs
    }

    fn record_compatibility_block(&mut self, now: Instant) {
        self.compatibility_blocked = true;
        self.retry_at = Some(now + COMPATIBILITY_RETRY);
    }

    fn next_repair_at_unix_ms(&self) -> i64 {
        let remaining = self
            .next_repair_at
            .saturating_duration_since(Instant::now());
        now_unix_ms().saturating_add(i64::try_from(remaining.as_millis()).unwrap_or(i64::MAX))
    }
}

impl SyncWorker {
    pub async fn production(
        config: &EdgeConfig,
        store: Store,
    ) -> Result<(Self, SyncRuntimeStatus), SyncWorkerError> {
        let remote_identity = config
            .remote_identity
            .as_deref()
            .ok_or(SyncWorkerError::IncompleteConfig)?;
        let make_remote = || -> Result<HttpRemoteReplica, SyncWorkerError> {
            Ok(HttpRemoteReplica::new(
                store.clone(),
                remote_identity,
                config
                    .remote_tailscale_url
                    .as_deref()
                    .ok_or(SyncWorkerError::IncompleteConfig)?,
                config
                    .remote_cloudflare_url
                    .as_deref()
                    .ok_or(SyncWorkerError::IncompleteConfig)?,
                config
                    .remote_credential_file
                    .as_deref()
                    .ok_or(SyncWorkerError::IncompleteConfig)?,
                config.request_timeout,
            )?)
        };
        let remote = make_remote()?;
        let incremental = if config.owner_gateway() {
            Some(std::sync::Arc::new(
                super::incremental::CacheSynchronizer::new(
                    store.clone(),
                    make_remote()?,
                    remote_identity.to_owned(),
                    config.loopback_space_id.clone(),
                ),
            ))
        } else {
            None
        };
        let event_source = remote.event_source();
        let event_hints = RefreshHints::new(MAX_EVENT_BYTES);
        let make_pool = || {
            TransportPool::new(
                remote_identity,
                [TransportKind::Tailscale, TransportKind::Cloudflare],
                CircuitConfig::default(),
            )
            .map_err(SyncError::from)
        };
        let transports = make_pool()?;
        let status = SyncRuntimeStatus::enabled(config.sync_max_in_flight);
        let reconciler = if config.owner_gateway() {
            Reconciler::new(store.clone(), remote, transports)
        } else {
            let authority = store
                .remote_write_authority(PRODUCTION_TARGET, remote_identity)
                .await?;
            Reconciler::with_remote_write_authority(store.clone(), remote, transports, authority)?
        }
        .with_progress(status.clone())
        .with_effect_export_verification(config.effect_export_verification);
        let outbox = if config.owner_gateway() && config.remote_writes_enabled {
            let authority = store
                .remote_write_authority(PRODUCTION_TARGET, remote_identity)
                .await?;
            Some(
                Reconciler::with_remote_write_authority(
                    store.clone(),
                    make_remote()?,
                    make_pool()?,
                    authority,
                )?
                .with_progress(status.clone())
                .with_effect_export_verification(config.effect_export_verification),
            )
        } else {
            None
        };
        Ok((
            Self {
                store,
                reconciler,
                outbox,
                event_source,
                event_hints,
                status: status.clone(),
                repair_interval: config.remote_sync_interval,
                batch_size: config.sync_batch_size,
                max_in_flight: config.sync_max_in_flight,
                cache_only: config.owner_gateway(),
                incremental,
            },
            status,
        ))
    }

    pub async fn run(mut self) -> Result<(), SyncWorkerError> {
        if self.cache_only {
            let incremental = self
                .incremental
                .take()
                .ok_or(SyncWorkerError::IncompleteConfig)?;
            let store = self.store.clone();
            let status = self.status.clone();
            let batch_size = self.batch_size;
            let max_in_flight = self.max_in_flight;
            match self.outbox.take() {
                Some(outbox) => {
                    tokio::try_join!(
                        incremental.run(),
                        super::cache_worker::run(
                            self.store,
                            self.reconciler,
                            self.status,
                            self.repair_interval,
                        ),
                        run_gateway_outbox(outbox, store, status, batch_size, max_in_flight),
                    )
                    .map_err(SyncWorkerError::from)?;
                }
                None => {
                    tokio::try_join!(
                        incremental.run(),
                        super::cache_worker::run(
                            self.store,
                            self.reconciler,
                            self.status,
                            self.repair_interval,
                        ),
                    )
                    .map_err(SyncWorkerError::from)?;
                }
            }
            return Ok(());
        }
        let mut local_rx = self.store.subscribe_local_work();
        let mut event_rx = self.event_hints.subscribe();
        let event_source = self.event_source.clone();
        let event_hints = self.event_hints.clone();
        let event_status = self.status.clone();
        let mut event_task = AbortTask(tokio::spawn(async move {
            supervise_event_stream(event_source, event_hints, event_status).await
        }));
        let mut scheduler = SyncScheduler::new(self.repair_interval, EVENT_STREAM_STARTUP_GRACE);

        loop {
            let trigger_result = tokio::select! {
                event_result = &mut event_task.0 => {
                    return Err(SyncWorkerError::EventWorker(match event_result {
                        Ok(()) => "exited unexpectedly".to_string(),
                        Err(error) => error.to_string(),
                    }));
                }
                trigger = scheduler.wait_for_trigger(
                    &self.store,
                    &mut local_rx,
                    &self.event_hints,
                    &mut event_rx,
                ) => trigger,
            };
            let trigger = match trigger_result {
                Ok(trigger) => trigger,
                Err(error) => {
                    self.status.fail("scheduler_store_error", now_unix_ms());
                    eprintln!("nmem-edge synchronization scheduler error: {error}");
                    tokio::time::sleep(OFFLINE_RETRY).await;
                    continue;
                }
            };
            let local_generation = *local_rx.borrow_and_update();
            let observed_events = self.event_hints.snapshot();
            scheduler.begin_epoch(local_generation, observed_events);
            let now = now_unix_ms();
            self.status
                .record_trigger(trigger, Some(scheduler.next_repair_at_unix_ms()), now);
            self.status.observe_events(
                observed_events,
                if observed_events.active_transport.is_some() {
                    EventStreamState::Connected
                } else {
                    EventStreamState::Reconnecting
                },
                now,
            );
            // Settle attempts that have been un-recoverable for longer than the
            // stall bound, so a lane that can never reach a terminal state stops
            // being replayed on every epoch.
            match self.store.expire_stalled_sync_attempts(now).await {
                Ok(0) => {}
                Ok(expired) => {
                    eprintln!(
                        "nmem-edge synchronization settled {expired} stalled attempt(s); intent returned to the outbox"
                    );
                }
                Err(error) => {
                    eprintln!(
                        "nmem-edge synchronization could not settle stalled attempts: {error}"
                    );
                }
            }
            let backlog_before = self.store.sync_backlog(now).await.ok();
            self.status.begin_epoch(
                &format!("epoch-{now}-{}", trigger.as_str()),
                backlog_before.as_ref().map_or(0, |backlog| backlog.pending),
                now,
            );
            let result = self
                .reconciler
                .run_batch_once(now, SyncFault::None, self.batch_size, self.max_in_flight)
                .await;
            let outcome = result.as_ref().ok().map(|report| report.outcome);
            self.status
                .observe(self.reconciler.transport_pool(), outcome, now_unix_ms());
            if let Err(error) = &result {
                self.status.fail("sync_error", now_unix_ms());
                eprintln!("nmem-edge synchronization error: {error}");
            }
            let backlog_after = self.store.sync_backlog(now).await.ok();
            if let Ok(report) = &result {
                self.status.finish_epoch(
                    report.outcome,
                    report.verified,
                    report.conflicts,
                    backlog_after.as_ref().map_or(0, |backlog| backlog.pending),
                    now_unix_ms(),
                );
                if report.verified > 0 {
                    self.event_hints
                        .suppress_local_write_echoes_for(LOCAL_WRITE_ECHO_WINDOW);
                }
            }
            release_unused_heap();
            let pending = backlog_after
                .as_ref()
                .map(|backlog| backlog.pending > 0)
                .unwrap_or(true);
            let made_progress = result
                .as_ref()
                .is_ok_and(|report| report.verified > 0 || report.remote_changes_applied > 0);
            let compatibility_blocked = outcome == Some(SyncOutcome::PushBlocked)
                || result
                    .as_ref()
                    .err()
                    .is_some_and(|error| matches!(error, SyncError::CompatibilityBlocked { .. }));
            if outcome == Some(SyncOutcome::Offline) {
                self.status
                    .set_compatibility_state(CompatibilityState::Unreachable, now_unix_ms());
            } else if outcome == Some(SyncOutcome::PushBlocked) {
                self.status
                    .set_compatibility_state(CompatibilityState::PushBlocked, now_unix_ms());
            } else if let Some(state) = result.as_ref().err().and_then(|error| match error {
                SyncError::CompatibilityBlocked { state, .. } => Some(*state),
                _ => None,
            }) {
                self.status.set_compatibility_state(state, now_unix_ms());
            }
            let pulled = outcome.is_some_and(|outcome| outcome != SyncOutcome::Offline);
            if compatibility_blocked {
                scheduler.record_compatibility_block(Instant::now());
            } else {
                if pulled {
                    scheduler.record_pull_success(Instant::now(), observed_events);
                } else {
                    scheduler.record_failure(Instant::now(), OFFLINE_RETRY);
                }
                let retry = match outcome {
                    Some(SyncOutcome::Offline) | None => Some(OFFLINE_RETRY),
                    Some(SyncOutcome::Verified | SyncOutcome::RemoteApplied) if pending => {
                        Some(EVENT_DEBOUNCE)
                    }
                    Some(SyncOutcome::Conflict) if pending && made_progress => Some(EVENT_DEBOUNCE),
                    Some(SyncOutcome::Pending) => Some(PENDING_RETRY),
                    _ if pending => Some(self.repair_interval),
                    _ => None,
                };
                if made_progress || retry.is_none() {
                    scheduler.record_converged();
                }
                if let Some(delay) = retry {
                    let ceiling = match outcome {
                        Some(SyncOutcome::Offline) | None => OFFLINE_RETRY_CEILING,
                        _ => self.repair_interval,
                    };
                    if made_progress {
                        scheduler.record_retry(Instant::now(), delay);
                    } else {
                        scheduler.record_stall(Instant::now(), delay, ceiling);
                    }
                }
            }
            self.status
                .set_stalled_epochs(scheduler.stalled_epochs(), now_unix_ms());
            self.status
                .set_next_repair_at(scheduler.next_repair_at_unix_ms(), now_unix_ms());
        }
    }
}

async fn run_gateway_outbox(
    mut reconciler: Reconciler<HttpRemoteReplica>,
    store: Store,
    status: SyncRuntimeStatus,
    batch_size: usize,
    max_in_flight: usize,
) -> Result<(), SyncError> {
    let mut local_rx = store.subscribe_local_work();
    let mut retry_at: Option<Instant> = None;
    let mut retry_delay = OUTBOX_RETRY_MIN;
    loop {
        if let Some(at) = retry_at.take() {
            let now = Instant::now();
            if now < at {
                tokio::time::sleep(at.saturating_duration_since(now)).await;
            }
        }
        let now = now_unix_ms();
        if let Ok(expired) = store.expire_stalled_sync_attempts(now).await {
            if expired > 0 {
                eprintln!("nmem-edge outbox synchronization settled {expired} stalled attempt(s)");
            }
        }
        let backlog = store.sync_backlog(now).await?;
        let recoverable = if backlog.pending > 0 {
            store.recoverable_sync_attempt(now).await?.is_some()
        } else {
            false
        };
        if backlog.pending == 0 && !recoverable {
            wait_for_outbox_wake(&mut local_rx).await?;
            continue;
        }
        if !recoverable && store.next_outbox_batch(1).await?.is_empty() {
            wait_for_outbox_wake(&mut local_rx).await?;
            continue;
        }
        status.record_trigger(SyncTrigger::Local, None, now);
        status.begin_epoch(&format!("outbox-{now}"), backlog.pending, now);
        let result = reconciler
            .push_outbox_batch(now, batch_size, max_in_flight)
            .await;
        let outcome = result.as_ref().ok().map(|report| report.outcome);
        status.observe(reconciler.transport_pool(), outcome, now_unix_ms());
        let remaining = store.sync_backlog(now_unix_ms()).await.ok();
        match result {
            Ok(report) => {
                status.finish_epoch(
                    report.outcome,
                    report.verified,
                    report.conflicts,
                    remaining.as_ref().map_or(0, |backlog| backlog.pending),
                    now_unix_ms(),
                );
                match report.outcome {
                    SyncOutcome::Offline => {
                        status.set_compatibility_state(
                            CompatibilityState::Unreachable,
                            now_unix_ms(),
                        );
                        retry_at = Some(Instant::now() + retry_delay);
                        retry_delay = (retry_delay * 2).min(OUTBOX_RETRY_MAX);
                    }
                    SyncOutcome::PushBlocked => {
                        status.set_compatibility_state(
                            CompatibilityState::PushBlocked,
                            now_unix_ms(),
                        );
                        retry_at = Some(Instant::now() + COMPATIBILITY_RETRY);
                    }
                    SyncOutcome::Pending => {
                        retry_at = Some(Instant::now() + PENDING_RETRY);
                    }
                    _ => {
                        retry_delay = OUTBOX_RETRY_MIN;
                        if remaining
                            .as_ref()
                            .is_some_and(|backlog| backlog.pending > 0)
                        {
                            retry_at = Some(Instant::now() + PENDING_RETRY);
                        }
                    }
                }
            }
            Err(error) => {
                status.fail("outbox_sync_error", now_unix_ms());
                eprintln!("nmem-edge outbox synchronization error: {error}");
                if matches!(error, SyncError::CompatibilityBlocked { .. }) {
                    status.set_compatibility_state(CompatibilityState::PushBlocked, now_unix_ms());
                    retry_at = Some(Instant::now() + COMPATIBILITY_RETRY);
                } else {
                    retry_at = Some(Instant::now() + retry_delay);
                    retry_delay = (retry_delay * 2).min(OUTBOX_RETRY_MAX);
                }
            }
        }
        release_unused_heap();
    }
}

async fn wait_for_outbox_wake(local_rx: &mut watch::Receiver<u64>) -> Result<(), SyncError> {
    tokio::select! {
        changed = local_rx.changed() => {
            changed.map_err(|_| {
                SyncError::Store(StoreError::Corrupt(
                    "local work notification channel closed".to_string(),
                ))
            })?;
        }
        _ = tokio::time::sleep(OUTBOX_IDLE_RECHECK) => {}
    }
    Ok(())
}

fn next_event_retry(current: Duration, connected: bool, elapsed: Duration) -> Duration {
    if connected && elapsed >= EVENT_STREAM_STABLE_AFTER {
        EVENT_RECONNECT_MIN_DELAY
    } else {
        current.saturating_mul(2).min(EVENT_RECONNECT_MAX_DELAY)
    }
}

async fn supervise_event_stream(
    source: HttpEventSource,
    hints: RefreshHints,
    status: SyncRuntimeStatus,
) {
    let transports = [TransportKind::Tailscale, TransportKind::Cloudflare];
    let mut index = 0;
    let mut retry_delay = EVENT_RECONNECT_MIN_DELAY;
    loop {
        let transport = transports[index];
        status.set_event_stream_state(
            if hints.snapshot().reconnect_total == 0 {
                EventStreamState::Connecting
            } else {
                EventStreamState::Reconnecting
            },
            now_unix_ms(),
        );
        let started_at = Instant::now();
        let reconnects_before = hints.snapshot().reconnect_total;
        if let Err(error) = source.watch_transport(transport, hints.clone()).await {
            eprintln!("nmem-edge event stream error on {transport:?}: {error}");
        }
        let connected = hints.snapshot().reconnect_total > reconnects_before;
        status.observe_events(
            hints.snapshot(),
            EventStreamState::Reconnecting,
            now_unix_ms(),
        );
        retry_delay = next_event_retry(retry_delay, connected, started_at.elapsed());
        index = (index + 1) % transports.len();
        tokio::time::sleep(retry_delay).await;
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(super) fn release_unused_heap() {
    // glibc documents malloc_trim as MT-safe; all epoch snapshots are dropped here.
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub(super) fn release_unused_heap() {}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tempfile::TempDir;
    use tokio::sync::oneshot;
    use tokio::time::{advance, timeout, Instant};

    use crate::store::{MemoryAddRequest, MutationFault, Store};
    use crate::sync::state::RefreshHints;
    use crate::sync::transport::TransportKind;

    use super::{
        next_event_retry, AbortTask, SyncScheduler, SyncTrigger, EVENT_DEBOUNCE, OFFLINE_RETRY,
        OFFLINE_RETRY_CEILING,
    };

    #[tokio::test]
    async fn dropping_worker_scope_aborts_event_task() {
        let (completed_tx, completed_rx) = oneshot::channel();
        {
            let _task = AbortTask(tokio::spawn(async move {
                std::future::pending::<()>().await;
                let _ = completed_tx.send(());
            }));
        }
        tokio::task::yield_now().await;
        assert!(completed_rx.await.is_err());
    }

    #[test]
    fn short_lived_event_streams_keep_exponential_backoff() {
        assert_eq!(
            next_event_retry(Duration::from_secs(1), true, Duration::from_secs(1)),
            Duration::from_secs(2)
        );
        assert_eq!(
            next_event_retry(Duration::from_secs(16), false, Duration::from_secs(0)),
            Duration::from_secs(30)
        );
        assert_eq!(
            next_event_retry(Duration::from_secs(30), true, Duration::from_secs(30)),
            Duration::from_secs(1)
        );
    }

    #[test]
    fn stalled_epochs_back_off_and_progress_resets() {
        let repair = Duration::from_secs(30 * 60);
        let mut scheduler = SyncScheduler::new(repair, Duration::from_secs(5));
        let now = Instant::now();

        // The first stalled epoch retries on the base delay, not forever.
        scheduler.record_stall(now, Duration::from_secs(2), repair);
        assert_eq!(scheduler.stalled_epochs(), 1);
        assert_eq!(scheduler.retry_at, Some(now + Duration::from_secs(2)));

        // Consecutive stalls double the delay.
        scheduler.record_stall(now, Duration::from_secs(2), repair);
        assert_eq!(scheduler.retry_at, Some(now + Duration::from_secs(4)));
        scheduler.record_stall(now, Duration::from_secs(2), repair);
        assert_eq!(scheduler.retry_at, Some(now + Duration::from_secs(8)));

        // Saturation: never past the anti-entropy interval, so a permanently
        // stuck lane costs at most one epoch per repair interval.
        for _ in 0..32 {
            scheduler.record_stall(now, Duration::from_secs(2), repair);
        }
        assert_eq!(scheduler.retry_at, Some(now + repair));
        assert!(scheduler.stalled_epochs() > 32);

        // Verified progress clears the escalation again.
        scheduler.record_retry(now, EVENT_DEBOUNCE);
        assert_eq!(scheduler.stalled_epochs(), 0);
        assert_eq!(scheduler.retry_at, Some(now + EVENT_DEBOUNCE));
    }

    #[test]
    fn offline_backoff_is_capped_below_the_repair_interval() {
        let repair = Duration::from_secs(30 * 60);
        let mut scheduler = SyncScheduler::new(repair, Duration::from_secs(5));
        let now = Instant::now();
        for _ in 0..40 {
            scheduler.record_stall(now, OFFLINE_RETRY, OFFLINE_RETRY_CEILING);
        }
        assert_eq!(
            scheduler.retry_at,
            Some(now + OFFLINE_RETRY_CEILING),
            "an unreachable owner must recover within minutes, not at the repair interval"
        );
    }

    fn memory_add(receipt_id: &str) -> MemoryAddRequest {
        MemoryAddRequest {
            receipt_id: receipt_id.to_string(),
            edge_id: Some(format!("edge-{receipt_id}")),
            space_id: "default".to_string(),
            content: "scheduler wake".to_string(),
            title: None,
            labels: vec![],
            unit_type: Some("learning".to_string()),
            recorded_at_unix_ms: 1_700_000_000_000,
            event_start: None,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn idle_waits_for_configured_repair_even_after_convergence_evidence_expires() {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let hints = RefreshHints::new(1024);
        let mut local_rx = store.subscribe_local_work();
        let mut event_rx = hints.subscribe();
        let mut scheduler =
            SyncScheduler::new(Duration::from_secs(30 * 60), Duration::from_secs(5));
        scheduler.record_pull_success(Instant::now(), hints.snapshot());
        assert_eq!(
            scheduler.ready_trigger(
                Instant::now() + Duration::from_secs(60),
                0,
                hints.snapshot(),
                0,
                false,
            ),
            None,
            "expired convergence evidence must not trigger a full export"
        );
        let wait_store = store.clone();
        let wait_hints = hints.clone();
        let task = tokio::spawn(async move {
            scheduler
                .wait_for_trigger(&wait_store, &mut local_rx, &wait_hints, &mut event_rx)
                .await
                .unwrap()
        });

        advance(Duration::from_secs(60)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        advance(Duration::from_secs(29 * 60 - 1)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        advance(Duration::from_secs(1)).await;
        assert_eq!(task.await.unwrap(), SyncTrigger::Repair);
    }

    #[tokio::test(start_paused = true)]
    async fn post_commit_generation_closes_the_empty_check_sleep_race() {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let hints = RefreshHints::new(1024);
        let mut local_rx = store.subscribe_local_work();
        let mut event_rx = hints.subscribe();
        let mut scheduler =
            SyncScheduler::new(Duration::from_secs(30 * 60), Duration::from_secs(5));
        scheduler.record_pull_success(Instant::now(), hints.snapshot());
        let wait_store = store.clone();
        let wait_hints = hints.clone();
        let task = tokio::spawn(async move {
            scheduler
                .wait_for_trigger(&wait_store, &mut local_rx, &wait_hints, &mut event_rx)
                .await
                .unwrap()
        });

        tokio::task::yield_now().await;
        store
            .memory_add(memory_add("receipt-wake"), MutationFault::None)
            .await
            .unwrap();

        assert_eq!(task.await.unwrap(), SyncTrigger::Local);
    }

    #[tokio::test(start_paused = true)]
    async fn rollback_does_not_publish_local_work_generation() {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let mut local_rx = store.subscribe_local_work();
        let before = *local_rx.borrow();

        store
            .memory_add(memory_add("receipt-fault"), MutationFault::BeforeCommit)
            .await
            .unwrap_err();

        assert_eq!(*local_rx.borrow_and_update(), before);
        store
            .memory_add(memory_add("receipt-success"), MutationFault::None)
            .await
            .unwrap();
        local_rx.changed().await.unwrap();
        assert!(*local_rx.borrow_and_update() > before);
    }

    #[tokio::test(start_paused = true)]
    async fn startup_pending_work_waits_for_stream_grace_then_runs() {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        store
            .memory_add(memory_add("receipt-startup"), MutationFault::None)
            .await
            .unwrap();
        let hints = RefreshHints::new(1024);
        let mut local_rx = store.subscribe_local_work();
        let mut event_rx = hints.subscribe();
        let mut scheduler =
            SyncScheduler::new(Duration::from_secs(30 * 60), Duration::from_secs(5));
        let wait_store = store.clone();
        let wait_hints = hints.clone();
        let task = tokio::spawn(async move {
            scheduler
                .wait_for_trigger(&wait_store, &mut local_rx, &wait_hints, &mut event_rx)
                .await
                .unwrap()
        });

        advance(Duration::from_secs(4)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        advance(Duration::from_secs(1)).await;
        assert_eq!(task.await.unwrap(), SyncTrigger::Local);
    }

    #[tokio::test(start_paused = true)]
    async fn remote_events_respect_the_full_export_floor() {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let hints = RefreshHints::new(1024);
        let owner = hints.connect(TransportKind::Tailscale);
        let mut local_rx = store.subscribe_local_work();
        let mut event_rx = hints.subscribe();
        let mut scheduler =
            SyncScheduler::new(Duration::from_secs(30 * 60), Duration::from_secs(5));
        scheduler.record_pull_success(Instant::now(), hints.snapshot());

        for _ in 0..100 {
            assert!(hints.observe(&owner, br#"{"event":"memory.changed"}"#));
        }
        let wait_store = store.clone();
        let wait_hints = hints.clone();
        let task = tokio::spawn(async move {
            scheduler
                .wait_for_trigger(&wait_store, &mut local_rx, &wait_hints, &mut event_rx)
                .await
                .unwrap()
        });

        advance(Duration::from_secs(5 * 60 - 1)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        advance(Duration::from_secs(1)).await;
        assert_eq!(task.await.unwrap(), SyncTrigger::Remote);
    }

    #[tokio::test(start_paused = true)]
    async fn local_write_echo_is_suppressed_and_schedules_bounded_repair() {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let hints = RefreshHints::new(1024);
        let owner = hints.connect(TransportKind::Tailscale);
        let mut local_rx = store.subscribe_local_work();
        let mut event_rx = hints.subscribe();
        let mut scheduler =
            SyncScheduler::new(Duration::from_secs(30 * 60), Duration::from_secs(5));
        scheduler.record_pull_success(Instant::now(), hints.snapshot());
        let generation = hints.snapshot().generation;

        hints.suppress_local_write_echoes_for(Duration::from_secs(30));
        assert!(hints.observe(&owner, br#"{"event":"memory.changed"}"#));
        let suppressed = hints.snapshot();
        assert_eq!(suppressed.generation, generation);
        assert_eq!(suppressed.suppressed_total, 1);

        let wait_store = store.clone();
        let wait_hints = hints.clone();
        let task = tokio::spawn(async move {
            scheduler
                .wait_for_trigger(&wait_store, &mut local_rx, &wait_hints, &mut event_rx)
                .await
                .unwrap()
        });
        advance(Duration::from_secs(5 * 60 - 1)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        advance(Duration::from_secs(1)).await;
        assert_eq!(task.await.unwrap(), SyncTrigger::Repair);
    }

    #[tokio::test(start_paused = true)]
    async fn events_during_an_epoch_produce_one_follow_up() {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let hints = RefreshHints::new(1024);
        let mut local_rx = store.subscribe_local_work();
        let mut event_rx = hints.subscribe();
        let mut scheduler =
            SyncScheduler::new(Duration::from_secs(30 * 60), Duration::from_secs(5));
        scheduler.record_pull_success(Instant::now(), hints.snapshot());

        let owner = hints.connect(TransportKind::Tailscale);
        let trigger = timeout(
            Duration::from_secs(1),
            scheduler.wait_for_trigger(&store, &mut local_rx, &hints, &mut event_rx),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(trigger, SyncTrigger::Reconnect);
        let observed = hints.snapshot();
        scheduler.begin_epoch(*local_rx.borrow(), observed);
        for _ in 0..100 {
            assert!(hints.observe(&owner, br#"{"event":"memory.changed"}"#));
        }
        scheduler.record_pull_success(Instant::now(), observed);

        let trigger = {
            let wait = scheduler.wait_for_trigger(&store, &mut local_rx, &hints, &mut event_rx);
            tokio::pin!(wait);
            assert!(timeout(Duration::from_secs(5 * 60 - 1), &mut wait)
                .await
                .is_err());
            timeout(Duration::from_secs(2), &mut wait)
                .await
                .unwrap()
                .unwrap()
        };
        assert_eq!(trigger, SyncTrigger::Remote);
        let followed_up = hints.snapshot();
        scheduler.begin_epoch(*local_rx.borrow(), followed_up);
        scheduler.record_pull_success(Instant::now(), followed_up);

        let wait_store = store.clone();
        let wait_hints = hints.clone();
        let task = tokio::spawn(async move {
            scheduler
                .wait_for_trigger(&wait_store, &mut local_rx, &wait_hints, &mut event_rx)
                .await
                .unwrap()
        });
        advance(Duration::from_secs(10 * 60)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn compatibility_block_ignores_local_wakes_until_recheck_deadline() {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let hints = RefreshHints::new(1024);
        let mut scheduler =
            SyncScheduler::new(Duration::from_secs(30 * 60), Duration::from_secs(5));
        scheduler.record_pull_success(Instant::now(), hints.snapshot());
        scheduler.record_compatibility_block(Instant::now());
        let _first_stream = hints.connect(TransportKind::Tailscale);
        let _replacement_stream = hints.connect(TransportKind::Tailscale);
        store
            .memory_add(memory_add("receipt-blocked"), MutationFault::None)
            .await
            .unwrap();
        let mut local_rx = store.subscribe_local_work();
        let mut event_rx = hints.subscribe();
        let wait_store = store.clone();
        let wait_hints = hints.clone();
        let task = tokio::spawn(async move {
            scheduler
                .wait_for_trigger(&wait_store, &mut local_rx, &wait_hints, &mut event_rx)
                .await
                .unwrap()
        });

        advance(Duration::from_secs(5 * 60 - 1)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        advance(Duration::from_secs(1)).await;
        assert_eq!(task.await.unwrap(), SyncTrigger::Reconnect);
    }

    #[tokio::test(start_paused = true)]
    async fn failed_repair_keeps_the_deadline_due_without_hot_looping() {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let hints = RefreshHints::new(1024);
        let mut scheduler =
            SyncScheduler::new(Duration::from_secs(30 * 60), Duration::from_secs(5));
        scheduler.record_pull_success(Instant::now(), hints.snapshot());

        advance(Duration::from_secs(30 * 60)).await;
        let mut local_rx = store.subscribe_local_work();
        let mut event_rx = hints.subscribe();
        assert_eq!(
            scheduler
                .wait_for_trigger(&store, &mut local_rx, &hints, &mut event_rx)
                .await
                .unwrap(),
            SyncTrigger::Repair
        );
        scheduler.record_failure(Instant::now(), Duration::from_secs(5));

        let wait_store = store.clone();
        let wait_hints = hints.clone();
        let task = tokio::spawn(async move {
            scheduler
                .wait_for_trigger(&wait_store, &mut local_rx, &wait_hints, &mut event_rx)
                .await
                .unwrap()
        });
        advance(Duration::from_secs(4)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        advance(Duration::from_secs(1)).await;
        assert_eq!(task.await.unwrap(), SyncTrigger::Repair);
    }
}
