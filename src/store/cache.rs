//! Completed cache pulls, bound to one owner and durable across warm restarts.
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};

use super::{import, Store, StoreError};
use crate::sync::state::VerifiedSnapshot;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CacheCheckpoint {
    pub remote_identity: String,
    pub snapshot_id: String,
    pub snapshot_digest: String,
    pub completed_at_unix_ms: i64,
}

impl Store {
    pub async fn cache_checkpoint(
        &self,
        remote_identity: &str,
    ) -> Result<Option<CacheCheckpoint>, StoreError> {
        let identity = remote_identity.to_owned();
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let checkpoint: Option<String> = connection
                .query_row(
                    "SELECT value FROM store_metadata WHERE key = 'cache_checkpoint'",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(checkpoint) = checkpoint {
                let checkpoint: CacheCheckpoint = serde_json::from_str(&checkpoint)?;
                return Ok((checkpoint.remote_identity == identity).then_some(checkpoint));
            }
            // Upgrade an existing complete replica without forcing a new export.
            // Observing an archive alone is never completion evidence.
            let mut statement = connection.prepare(
                "SELECT snapshot_id, snapshot_digest, imported_at_unix_ms,
                        manifest_json, entry_manifest_json
                 FROM import_snapshots WHERE remote_identity = ?1
                 ORDER BY imported_at_unix_ms DESC",
            )?;
            let mut rows = statement.query([&identity])?;
            while let Some(row) = rows.next()? {
                if !import::persisted_snapshot_has_complete_coverage(
                    &row.get::<_, String>(3)?,
                    &row.get::<_, String>(4)?,
                )? {
                    continue;
                }
                let mut checkpoint = CacheCheckpoint {
                    remote_identity: identity.clone(),
                    snapshot_id: row.get(0)?,
                    snapshot_digest: row.get(1)?,
                    completed_at_unix_ms: row.get(2)?,
                };
                let completed: Option<(String, String, i64)> = connection
                    .query_row(
                        "SELECT snapshot_id, snapshot_digest, updated_at_unix_ms
                     FROM sync_runs WHERE remote_identity = ?1
                       AND state IN ('idle', 'verified')
                     ORDER BY updated_at_unix_ms DESC LIMIT 1",
                        [&identity],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()?;
                if let Some((id, digest, at)) = completed {
                    if at > checkpoint.completed_at_unix_ms {
                        checkpoint.snapshot_id = id;
                        checkpoint.snapshot_digest = digest;
                        checkpoint.completed_at_unix_ms = at;
                    }
                }
                return Ok(Some(checkpoint));
            }
            Ok(None)
        })
        .await
    }

    pub(crate) async fn complete_cache_pull(
        &self,
        snapshot: &VerifiedSnapshot,
        completed_at_unix_ms: i64,
    ) -> Result<(), StoreError> {
        let checkpoint = CacheCheckpoint {
            remote_identity: snapshot.remote_identity.clone(),
            snapshot_id: snapshot.snapshot_id.clone(),
            snapshot_digest: snapshot.digest.clone(),
            completed_at_unix_ms,
        };
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            super::require_current_process(&transaction, inner.process_generation)?;
            transaction.execute(
                "INSERT INTO store_metadata(key, value) VALUES('cache_checkpoint', ?1)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![serde_json::to_string(&checkpoint)?],
            )?;
            transaction.commit()?;
            Ok(())
        })
        .await
    }
}
