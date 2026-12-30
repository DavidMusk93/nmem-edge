//! Bounded retention for the legacy full-snapshot reconciliation tables.
//!
//! The ostore record-level delta lane owns steady-state freshness, so the
//! snapshot epoch artifacts (`sync_runs`, `sync_decisions`, `sync_attempts`,
//! `remote_snapshots`, `remote_snapshot_objects`) are evidence for a
//! rarely-used fallback. They are still written while a snapshot epoch runs,
//! but nothing pruned them, so verified snapshots accumulated forever.
//!
//! Deletion is one transaction in child-before-parent order and checks every
//! active reference before removing a row. Anything newer than the retention
//! window, or still referenced by an active outbox/attempt/conflict, stays.

use rusqlite::TransactionBehavior;
use serde::Serialize;

use super::{require_current_process, Store, StoreError, StoreInner};

/// KTD14: retain verified snapshots and prior generations for seven days.
pub const SYNC_SNAPSHOT_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1_000;
/// Completed attempt/receipt evidence is kept for thirty days.
pub const SYNC_ATTEMPT_RETENTION_MS: i64 = 30 * 24 * 60 * 60 * 1_000;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
pub struct SyncArtifactPrune {
    pub sync_attempts: u64,
    pub sync_transitions: u64,
    pub sync_runs: u64,
    pub sync_decisions: u64,
    pub sync_run_transitions: u64,
    pub remote_snapshots: u64,
    pub remote_snapshot_objects: u64,
}

impl SyncArtifactPrune {
    pub fn total(&self) -> u64 {
        self.sync_attempts
            + self.sync_transitions
            + self.sync_runs
            + self.sync_decisions
            + self.sync_run_transitions
            + self.remote_snapshots
            + self.remote_snapshot_objects
    }
}

impl Store {
    /// Delete old terminal snapshot-reconciliation artifacts while preserving
    /// everything still referenced by active work or by the retention window.
    pub async fn collect_sync_artifacts(
        &self,
        now_unix_ms: i64,
    ) -> Result<SyncArtifactPrune, StoreError> {
        self.run_blocking_write(move |inner| collect_sync_artifacts_sync(&inner, now_unix_ms))
            .await
    }
}

fn as_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn collect_sync_artifacts_sync(
    inner: &StoreInner,
    now_unix_ms: i64,
) -> Result<SyncArtifactPrune, StoreError> {
    let snapshot_cutoff = now_unix_ms.saturating_sub(SYNC_SNAPSHOT_RETENTION_MS);
    let attempt_cutoff = now_unix_ms.saturating_sub(SYNC_ATTEMPT_RETENTION_MS);
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    let mut report = SyncArtifactPrune::default();

    transaction.execute_batch(
        "CREATE TEMP TABLE prune_cutoffs(kind TEXT PRIMARY KEY, value INTEGER NOT NULL);",
    )?;
    transaction.execute(
        "INSERT INTO prune_cutoffs(kind, value) VALUES ('snapshot', ?1), ('attempt', ?2)",
        rusqlite::params![snapshot_cutoff, attempt_cutoff],
    )?;

    // 1. Terminal attempts older than thirty days, unless their outbox work is
    //    still pending/claimed.
    transaction.execute_batch(
        "CREATE TEMP TABLE prune_attempts AS
         SELECT attempt.attempt_id
         FROM sync_attempts AS attempt
         JOIN prune_cutoffs AS cutoff ON cutoff.kind = 'attempt'
         WHERE attempt.updated_at_unix_ms < cutoff.value
           AND attempt.state IN ('verified', 'cancelled', 'conflict', 'applied', 'error')
           AND NOT EXISTS(
               SELECT 1 FROM outbox
               WHERE outbox.outbox_id = attempt.outbox_id
                 AND outbox.state IN ('pending', 'claimed')
           );
         CREATE UNIQUE INDEX prune_attempts_id_idx ON prune_attempts(attempt_id);",
    )?;
    report.sync_transitions += as_u64(transaction.execute(
        "DELETE FROM sync_transitions WHERE attempt_id IN (SELECT attempt_id FROM prune_attempts)",
        [],
    )?);
    report.sync_attempts += as_u64(transaction.execute(
        "DELETE FROM sync_attempts WHERE attempt_id IN (SELECT attempt_id FROM prune_attempts)",
        [],
    )?);

    // 2. Old snapshot runs that no surviving attempt or active conflict still
    //    needs. The state allowlist keeps unknown future active states safe.
    transaction.execute_batch(
        "CREATE TEMP TABLE prune_runs AS
         SELECT run.run_id, run.remote_identity, run.snapshot_id
         FROM sync_runs AS run
         JOIN prune_cutoffs AS cutoff ON cutoff.kind = 'snapshot'
         WHERE run.updated_at_unix_ms < cutoff.value
           AND run.state IN (
               'idle', 'verified', 'remote_applied', 'conflict', 'cancelled',
               'cache_ready', 'planned', 'pending', 'effect_intent',
               'observed_once'
           )
           AND NOT EXISTS(SELECT 1 FROM sync_attempts AS attempt WHERE attempt.run_id = run.run_id)
           AND NOT EXISTS(
               SELECT 1 FROM conflicts AS conflict
               WHERE conflict.snapshot_id = run.snapshot_id
                 AND conflict.state IN ('open', 'resolution_pending')
           );
         CREATE UNIQUE INDEX prune_runs_id_idx ON prune_runs(run_id);",
    )?;
    report.sync_decisions += as_u64(transaction.execute(
        "DELETE FROM sync_decisions WHERE run_id IN (SELECT run_id FROM prune_runs)",
        [],
    )?);
    report.sync_run_transitions += as_u64(transaction.execute(
        "DELETE FROM sync_run_transitions WHERE run_id IN (SELECT run_id FROM prune_runs)",
        [],
    )?);
    report.sync_runs += as_u64(transaction.execute(
        "DELETE FROM sync_runs WHERE run_id IN (SELECT run_id FROM prune_runs)",
        [],
    )?);

    // 3. Snapshots older than the snapshot window with no remaining run,
    //    attempt observation, active conflict, or import checkpoint reference.
    transaction.execute_batch(
        "CREATE TEMP TABLE prune_snapshots AS
         SELECT snapshot.remote_identity, snapshot.snapshot_id
         FROM remote_snapshots AS snapshot
         JOIN prune_cutoffs AS cutoff ON cutoff.kind = 'snapshot'
         WHERE snapshot.observed_at_unix_ms < cutoff.value
           AND NOT EXISTS(
               SELECT 1 FROM sync_runs AS run
               WHERE run.remote_identity = snapshot.remote_identity
                 AND run.snapshot_id = snapshot.snapshot_id
           )
           AND NOT EXISTS(
               SELECT 1 FROM sync_attempts AS attempt
               WHERE attempt.first_observation_snapshot = snapshot.snapshot_id
                  OR attempt.second_observation_snapshot = snapshot.snapshot_id
           )
           AND NOT EXISTS(
               SELECT 1 FROM conflicts AS conflict
               WHERE conflict.snapshot_id = snapshot.snapshot_id
                 AND conflict.state IN ('open', 'resolution_pending')
           )
           AND NOT EXISTS(
               SELECT 1 FROM import_snapshots AS imported
               WHERE imported.snapshot_id = snapshot.snapshot_id
           )
           AND NOT EXISTS(
               SELECT 1 FROM conflict_resolution_receipts AS receipt
               WHERE receipt.remote_identity = snapshot.remote_identity
                 AND receipt.snapshot_id = snapshot.snapshot_id
                 AND receipt.snapshot_digest = snapshot.snapshot_digest
           );
         CREATE UNIQUE INDEX prune_snapshots_id_idx
             ON prune_snapshots(remote_identity, snapshot_id);",
    )?;
    report.remote_snapshot_objects += as_u64(transaction.execute(
        "DELETE FROM remote_snapshot_objects
         WHERE EXISTS(
             SELECT 1 FROM prune_snapshots AS prune
             WHERE prune.remote_identity = remote_snapshot_objects.remote_identity
               AND prune.snapshot_id = remote_snapshot_objects.snapshot_id
         )
         OR NOT EXISTS(
             SELECT 1 FROM remote_snapshots AS snapshot
             WHERE snapshot.remote_identity = remote_snapshot_objects.remote_identity
               AND snapshot.snapshot_id = remote_snapshot_objects.snapshot_id
         )",
        [],
    )?);
    report.remote_snapshots += as_u64(transaction.execute(
        "DELETE FROM remote_snapshots
         WHERE EXISTS(
             SELECT 1 FROM prune_snapshots AS prune
             WHERE prune.remote_identity = remote_snapshots.remote_identity
               AND prune.snapshot_id = remote_snapshots.snapshot_id
         )",
        [],
    )?);

    transaction.execute_batch(
        "DROP TABLE prune_snapshots;
         DROP TABLE prune_runs;
         DROP TABLE prune_attempts;
         DROP TABLE prune_cutoffs;",
    )?;
    transaction.commit()?;
    if report.total() > 0 {
        inner.notify_local_work();
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::{params, Connection};
    use tempfile::TempDir;

    fn insert_snapshot(conn: &Connection, id: &str, observed_at: i64) {
        conn.execute(
            "INSERT INTO remote_snapshots(
                remote_identity, snapshot_id, snapshot_digest, checkpoint,
                complete_families_json, observed_at_unix_ms
             ) VALUES('owner', ?1, ?2, NULL, '[\"Memory\"]', ?3)",
            params![id, format!("{id:0<64}"), observed_at],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO remote_snapshot_objects(
                remote_identity, snapshot_id, edge_id, remote_id, space_id,
                object_type, canonical_json, canonical_digest
             ) VALUES('owner', ?1, ?2, ?2, 'default', 'Memory', '{}', ?3)",
            params![id, format!("edge-{id}"), format!("{id:0<64}")],
        )
        .unwrap();
    }

    fn insert_run(conn: &Connection, id: &str, snapshot: &str, state: &str, at: i64) {
        conn.execute(
            "INSERT INTO sync_runs(
                run_id, remote_identity, snapshot_id, snapshot_digest, checkpoint,
                state, fencing_generation, created_at_unix_ms, updated_at_unix_ms
             ) VALUES(?1, 'owner', ?2, ?3, NULL, ?4, 1, ?5, ?5)",
            params![id, snapshot, format!("{snapshot:0<64}"), state, at],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO sync_run_transitions(run_id, state, detail_digest, occurred_at_unix_ms)
             VALUES(?1, ?2, NULL, ?3)",
            params![id, state, at],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO sync_decisions(
                decision_id, run_id, edge_id, object_type, action,
                base_json, local_json, remote_json, state, created_at_unix_ms
             ) VALUES(?1, ?2, 'edge', 'Memory', 'noop', '{}', '{}', '{}', 'planned', ?3)",
            params![format!("decision-{id}"), id, at],
        )
        .unwrap();
    }

    #[tokio::test]
    async fn retention_prunes_only_old_unprotected_artifacts() {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let now = 1_800_000_000_000_i64;
        let old = now - 8 * 24 * 60 * 60 * 1_000;
        let old_attempt = now - 31 * 24 * 60 * 60 * 1_000;
        let recent = now - 60 * 60 * 1_000;
        {
            let conn = Connection::open(store.database_path()).unwrap();
            conn.execute_batch("PRAGMA foreign_keys = OFF;").unwrap();
            for (id, at) in [
                ("snap-free", old),
                ("snap-attempt", old),
                ("snap-conflict", old),
                ("snap-import", old),
                ("snap-receipt", old),
                ("snap-planned", old),
                ("snap-recent", recent),
            ] {
                insert_snapshot(&conn, id, at);
            }
            // An orphan object must be removed even without a parent snapshot.
            conn.execute(
                "INSERT INTO remote_snapshot_objects(
                    remote_identity, snapshot_id, edge_id, remote_id, space_id,
                    object_type, canonical_json, canonical_digest
                 ) VALUES('owner', 'snap-missing', 'edge-orphan', 'edge-orphan',
                          'default', 'Memory', '{}', ?1)",
                [format!("{:0<64}", "orphan")],
            )
            .unwrap();

            insert_run(&conn, "run-free", "snap-free", "verified", old);
            insert_run(&conn, "run-planned", "snap-planned", "planned", old);
            insert_run(&conn, "run-attempt", "snap-attempt", "idle", old);
            insert_run(&conn, "run-conflict", "snap-conflict", "idle", old);
            insert_run(&conn, "run-recent", "snap-recent", "verified", recent);

            conn.execute(
                "INSERT INTO sync_attempts(
                    attempt_id, run_id, outbox_id, edge_id, operation, operation_key,
                    payload_json, space_id, object_type, policy_mode, expected_json,
                    state, fencing_generation, created_at_unix_ms, updated_at_unix_ms
                 ) VALUES('attempt-old', 'run-free', 'out-old', 'edge-old', 'noop', 'k',
                          '{}', 'default', 'Memory', 'exact', '{}', 'verified', 1, ?1, ?1)",
                [old_attempt],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO sync_transitions(attempt_id, state, detail_digest, occurred_at_unix_ms)
                 VALUES('attempt-old', 'verified', NULL, ?1)",
                [old_attempt],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO sync_attempts(
                    attempt_id, run_id, outbox_id, edge_id, operation, operation_key,
                    payload_json, space_id, object_type, policy_mode, expected_json,
                    state, fencing_generation, first_observation_snapshot,
                    created_at_unix_ms, updated_at_unix_ms
                 ) VALUES('attempt-active', 'run-attempt', 'out-active', 'edge-active',
                          'noop', 'k', '{}', 'default', 'Memory', 'exact', '{}',
                          'observed_once', 1, 'snap-attempt', ?1, ?1)",
                [old],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO conflicts(
                    conflict_id, edge_id, conflict_generation, base_digest,
                    state, created_at_unix_ms, snapshot_id
                 ) VALUES('conflict-open', 'edge-conflict', 1, NULL, 'open', ?1, 'snap-conflict')",
                [old],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO conflict_resolution_receipts(
                    receipt_id, preview_id, conflict_id, conflict_generation,
                    base_digest, selected_side, proposed_result_digest,
                    remote_identity, snapshot_id, snapshot_digest, outcome,
                    result_conflict_id, result_conflict_generation,
                    receipt_digest, applied_at_unix_ms
                 ) VALUES('receipt-1', 'preview-1', 'conflict-open', 1, NULL, 'local',
                          ?1, 'owner', 'snap-receipt', ?2, 'resolved', NULL, NULL, ?3, ?4)",
                params![
                    format!("{:0<64}", "proposed"),
                    format!("{:0<64}", "snap-receipt"),
                    format!("{:0<64}", "receipt"),
                    old
                ],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO import_snapshots(
                    snapshot_digest, remote_identity, snapshot_id, checkpoint,
                    complete, manifest_json, entry_manifest_json,
                    imported_generation, imported_at_unix_ms
                 ) VALUES(?1, 'owner', 'snap-import', NULL, 1, '{}', '{}', 1, ?2)",
                params![format!("{:0<64}", "import"), old],
            )
            .unwrap();
        }

        let report = store.collect_sync_artifacts(now).await.unwrap();
        assert_eq!(report.sync_attempts, 1);
        assert_eq!(report.sync_transitions, 1);
        assert_eq!(report.sync_runs, 2, "old free and planned runs are pruned");
        assert_eq!(report.sync_decisions, 2);
        assert_eq!(report.sync_run_transitions, 2);
        assert_eq!(report.remote_snapshots, 2, "free and planned snapshots go");
        assert_eq!(
            report.remote_snapshot_objects, 3,
            "objects for two pruned snapshots plus the orphan"
        );

        let conn = Connection::open(store.database_path()).unwrap();
        let snapshots: Vec<String> = conn
            .prepare("SELECT snapshot_id FROM remote_snapshots ORDER BY snapshot_id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            snapshots,
            vec![
                "snap-attempt",
                "snap-conflict",
                "snap-import",
                "snap-receipt",
                "snap-recent"
            ]
        );
        let runs: Vec<String> = conn
            .prepare("SELECT run_id FROM sync_runs ORDER BY run_id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(runs, vec!["run-attempt", "run-conflict", "run-recent"]);
        let orphan_objects: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM remote_snapshot_objects
                 WHERE snapshot_id = 'snap-missing'
                    OR snapshot_id IN ('snap-free', 'snap-planned')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(orphan_objects, 0);
        let orphan_decisions: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sync_decisions WHERE run_id IN ('run-free', 'run-planned')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(orphan_decisions, 0);

        let second = store.collect_sync_artifacts(now).await.unwrap();
        assert_eq!(second, SyncArtifactPrune::default());
    }
}
