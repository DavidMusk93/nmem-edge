//! Daily full fallback. Incremental discovery and read-repair run independently.
use std::time::Duration;

use crate::store::{Store, StoreError};
use rusqlite::ErrorCode;

use super::progress::EventStreamState;
use super::progress::{runtime_now_unix_ms, SyncRuntimeStatus, SyncTrigger};
use super::state::RefreshHints;
use super::{Reconciler, RemoteReplica, SyncError, SyncOutcome};

const STORE_BUSY_RETRY: Duration = Duration::from_secs(1);

pub(super) async fn run<R: RemoteReplica + 'static>(
    store: Store,
    mut reconciler: Reconciler<R>,
    status: SyncRuntimeStatus,
    interval: Duration,
) -> Result<(), SyncError> {
    let identity = reconciler
        .transport_pool()
        .expected_remote_identity()
        .to_owned();
    status.observe_events(
        RefreshHints::new(1).snapshot(),
        EventStreamState::Disabled,
        runtime_now_unix_ms(),
    );
    let started = tokio::time::Instant::now();
    let wall_start = runtime_now_unix_ms();
    loop {
        let now =
            wall_start.saturating_add(started.elapsed().as_millis().min(i64::MAX as u128) as i64);
        let delay = match store
            .reserve_cache_full_pull(&identity, interval, now)
            .await
        {
            Ok(delay) => delay,
            Err(error)
                if matches!(&error, StoreError::Sqlite(sqlite)
                if matches!(sqlite.sqlite_error_code(),
                    Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked))) =>
            {
                // A failed reservation has not advanced the durable export clock.
                // Contention must not stop the gateway or its incremental lane.
                status.fail("cache_schedule_busy", runtime_now_unix_ms());
                status.set_next_repair_at(
                    now.saturating_add(STORE_BUSY_RETRY.as_millis() as i64),
                    runtime_now_unix_ms(),
                );
                eprintln!("nmem-edge cache schedule waiting for SQLite writer: {error}");
                tokio::time::sleep(STORE_BUSY_RETRY).await;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        status.clear_failure("cache_schedule_busy", runtime_now_unix_ms());
        status.set_next_repair_at(
            now.saturating_add(delay.as_millis().min(i64::MAX as u128) as i64),
            runtime_now_unix_ms(),
        );
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
            continue;
        }
        status.record_trigger(SyncTrigger::Repair, None, now);
        status.begin_epoch(&format!("cache-{now}"), 0, now);
        let result = reconciler.pull_cache_once(now).await;
        let outcome = if result.as_ref().is_ok_and(|completed| *completed) {
            SyncOutcome::Idle
        } else {
            SyncOutcome::Offline
        };
        status.observe(
            reconciler.transport_pool(),
            Some(outcome),
            runtime_now_unix_ms(),
        );
        status.finish_epoch(outcome, 0, 0, 0, runtime_now_unix_ms());
        if let Err(error) = result {
            status.fail("cache_refresh_error", runtime_now_unix_ms());
            eprintln!("nmem-edge cache refresh failed: {error}");
        } else if outcome == SyncOutcome::Offline {
            status.fail("cache_owner_unavailable", runtime_now_unix_ms());
        }
        super::worker::release_unused_heap();
        // The persisted attempt clock is consulted again after failures too.
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp::{ToolContext, ToolHandler};
    use crate::sync::compatibility::classify_pinned_tools_contract;
    use crate::sync::state::{RefreshHints, VerifiedSnapshot};
    use crate::sync::transport::{CircuitConfig, TransportKind, TransportPool};
    use crate::sync::{EffectResult, RemoteEffect, RemoteError, RemoteSession};
    use crate::tools::ToolRegistry;
    use async_trait::async_trait;
    use serde_json::{json, Value};
    use std::collections::BTreeMap;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    struct Remote(Arc<AtomicUsize>);

    #[async_trait]
    impl RemoteReplica for Remote {
        async fn initialize(&self, _: TransportKind) -> Result<RemoteSession, RemoteError> {
            let fixture: Value =
                serde_json::from_slice(crate::contract::PINNED_TOOLS_FIXTURE).unwrap();
            Ok(RemoteSession {
                session_id: "session".to_owned(),
                remote_identity: "owner".to_owned(),
                compatibility: classify_pinned_tools_contract(&fixture, "0.10.116").unwrap(),
            })
        }
        async fn export(
            &self,
            _: &RemoteSession,
            now: i64,
        ) -> Result<VerifiedSnapshot, RemoteError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(VerifiedSnapshot::new(
                "snapshot",
                "owner",
                None,
                crate::contract::NODE_TYPES
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                BTreeMap::new(),
                now,
            )
            .unwrap())
        }
        async fn apply(
            &self,
            _: &RemoteSession,
            _: &RemoteEffect,
        ) -> Result<EffectResult, RemoteError> {
            panic!("cache worker cannot dispatch a write");
        }
        async fn checkpoint(&self, _: &RemoteSession) -> Result<String, RemoteError> {
            panic!("cache worker cannot checkpoint a write");
        }
    }

    async fn until(mut condition: impl FnMut() -> bool) {
        for _ in 0..100_000 {
            if condition() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("worker did not reach the observed state");
    }

    #[tokio::test]
    async fn sqlite_writer_contention_retries_without_exiting_or_advancing_export_clock() {
        let temp = tempfile::TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let counter = Arc::new(AtomicUsize::new(0));
        let pool = TransportPool::new(
            "owner",
            [TransportKind::Tailscale, TransportKind::Cloudflare],
            CircuitConfig::default(),
        )
        .unwrap();
        let reconciler = Reconciler::new(store.clone(), Remote(counter.clone()), pool);
        let status = SyncRuntimeStatus::enabled(1);
        let writer = rusqlite::Connection::open(store.database_path()).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        let worker = tokio::spawn(run(
            store.clone(),
            reconciler,
            status.clone(),
            Duration::from_secs(86_400),
        ));

        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                assert!(
                    !worker.is_finished(),
                    "SQLite contention terminated the worker"
                );
                if status.snapshot().last_error_class.as_deref() == Some("cache_schedule_busy") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(counter.load(Ordering::Relaxed), 0);
        writer.execute_batch("ROLLBACK").unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                assert!(
                    !worker.is_finished(),
                    "worker did not recover after the writer released"
                );
                if counter.load(Ordering::Relaxed) == 1
                    && status.snapshot().next_repair_at_unix_ms.is_some()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            store
                .reserve_cache_full_pull(
                    "owner",
                    Duration::from_secs(86_400),
                    runtime_now_unix_ms()
                )
                .await
                .unwrap()
                > Duration::from_secs(86_300)
        );
        worker.abort();
        let _ = worker.await;
    }

    #[tokio::test]
    async fn sqlite_contention_recovery_preserves_existing_daily_deadline() {
        let temp = tempfile::TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let baseline = runtime_now_unix_ms();
        store
            .reserve_cache_full_pull("owner", Duration::from_secs(86_400), baseline)
            .await
            .unwrap();
        let counter = Arc::new(AtomicUsize::new(0));
        let pool = TransportPool::new(
            "owner",
            [TransportKind::Tailscale, TransportKind::Cloudflare],
            CircuitConfig::default(),
        )
        .unwrap();
        let reconciler = Reconciler::new(store.clone(), Remote(counter.clone()), pool);
        let status = SyncRuntimeStatus::enabled(1);
        let writer = rusqlite::Connection::open(store.database_path()).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        let worker = tokio::spawn(run(
            store.clone(),
            reconciler,
            status.clone(),
            Duration::from_secs(86_400),
        ));
        tokio::time::timeout(Duration::from_secs(12), async {
            while status.snapshot().last_error_class.as_deref() != Some("cache_schedule_busy") {
                assert!(!worker.is_finished());
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        writer.execute_batch("ROLLBACK").unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while status.snapshot().last_error_class.is_some() {
                assert!(!worker.is_finished());
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(counter.load(Ordering::Relaxed), 0);
        assert!(!worker.is_finished());
        assert!(store
            .reserve_cache_full_pull("owner", Duration::from_secs(86_400), baseline + 86_400_000)
            .await
            .unwrap()
            .is_zero());
        worker.abort();
        let _ = worker.await;
    }

    #[tokio::test]
    async fn invalid_sqlite_schema_still_terminates_the_cache_worker() {
        let temp = tempfile::TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let connection = rusqlite::Connection::open(store.database_path()).unwrap();
        connection
            .execute_batch("DROP TABLE cache_owner_state")
            .unwrap();
        let counter = Arc::new(AtomicUsize::new(0));
        let pool = TransportPool::new(
            "owner",
            [TransportKind::Tailscale, TransportKind::Cloudflare],
            CircuitConfig::default(),
        )
        .unwrap();
        let reconciler = Reconciler::new(store.clone(), Remote(counter.clone()), pool);
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            run(
                store,
                reconciler,
                SyncRuntimeStatus::enabled(1),
                Duration::from_secs(86_400),
            ),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(matches!(error, SyncError::Store(StoreError::Sqlite(_))));
        assert_eq!(counter.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn writes_events_reconnect_and_warm_start_cannot_advance_daily_fallback() {
        let temp = tempfile::TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let counter = Arc::new(AtomicUsize::new(0));
        let pool = TransportPool::new(
            "owner",
            [TransportKind::Tailscale, TransportKind::Cloudflare],
            CircuitConfig::default(),
        )
        .unwrap();
        let mut reconciler = Reconciler::new(store.clone(), Remote(counter.clone()), pool);
        assert!(reconciler
            .pull_cache_once(runtime_now_unix_ms())
            .await
            .unwrap());
        let status = SyncRuntimeStatus::enabled(1);
        tokio::time::pause();
        // Keep paused time under explicit control while SQLite uses blocking I/O.
        let clock_control = tokio::spawn(async {
            loop {
                tokio::task::yield_now().await;
            }
        });
        let worker = tokio::spawn(run(
            store.clone(),
            reconciler,
            status.clone(),
            Duration::from_secs(10800),
        ));
        until(|| status.snapshot().next_repair_at_unix_ms.is_some()).await;
        assert_eq!(counter.load(Ordering::Relaxed), 1);
        let registry = ToolRegistry::new(store.clone()).unwrap();
        registry
            .call(
                ToolContext {
                    principal_id: "principal".to_owned(),
                    space_id: "default".to_owned(),
                    agent_id: "agent".to_owned(),
                    source_app: "test".to_owned(),
                    request_id: Some("local-write".to_owned()),
                },
                "memory_add",
                json!({"content":"accepted legacy intent","unit_type":"context"}),
            )
            .await
            .unwrap();
        let hints = RefreshHints::new(1024);
        hints.connect(TransportKind::Tailscale);
        hints.connect(TransportKind::Cloudflare);
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_secs(86398)).await;
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(counter.load(Ordering::Relaxed), 1);
        tokio::time::advance(Duration::from_secs(3)).await;
        until(|| counter.load(Ordering::Relaxed) == 2).await;
        until(|| status.snapshot().last_outcome.as_deref() == Some("idle")).await;
        assert_eq!(store.counts().await.unwrap().outbox_pending, 1);
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(counter.load(Ordering::Relaxed), 2);
        worker.abort();
        clock_control.abort();
    }

    #[tokio::test]
    async fn failed_attempt_and_restart_inherit_daily_cap() {
        let temp = tempfile::TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        assert!(store
            .reserve_cache_full_pull("owner", Duration::from_secs(1), 1_000_000)
            .await
            .unwrap()
            .is_zero());
        drop(store);
        let store = Store::open(temp.path().join("state")).unwrap();
        assert_eq!(
            store
                .reserve_cache_full_pull("owner", Duration::from_secs(1), 1_000_000 + 3_600_000)
                .await
                .unwrap(),
            Duration::from_secs(82_800),
        );
        assert_eq!(
            store
                .reserve_cache_full_pull("owner", Duration::from_secs(1), 0)
                .await
                .unwrap(),
            Duration::from_secs(86_400),
        );
        assert!(store
            .reserve_cache_full_pull("owner", Duration::from_secs(1), 1_000_000 + 86_400_000)
            .await
            .unwrap()
            .is_zero());
    }
}
