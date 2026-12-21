//! Owner read-repair, never mutation replay. Queue/cursor/clock updates are
//! fenced SQLite transactions; fetching happens outside the transaction.
use std::time::Duration;

use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{import, schema, sync, Store, StoreError};
use crate::sync::merge::Candidate;

pub const DAILY_FALLBACK: Duration = Duration::from_secs(86_400);
const MAX_REPAIRS: i64 = 100_000;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CacheReadRepair {
    pub remote_identity: String,
    pub space_id: String,
    pub memory_id: String,
    pub generation: i64,
    pub attempts: u32,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DiscoveryCheckpoint {
    pub generation: i64,
    pub value: Value,
}

pub struct DiscoveryPage {
    pub previous: DiscoveryCheckpoint,
    pub next: Value,
    pub memory_ids: Vec<String>,
    pub observed_at_unix_ms: i64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct CacheRepairStatus {
    pub pending: u64,
    pub last_delta_applied_unix_ms: Option<i64>,
    pub delta_applied_total: u64,
    pub last_full_attempt_unix_ms: Option<i64>,
}

impl Store {
    /// Resume creation discovery from the snapshot's observation start, not its
    /// publication time: new owner records can arrive during a slow export.
    pub async fn cache_creation_baseline(
        &self,
        remote_identity: &str,
    ) -> Result<Option<i64>, StoreError> {
        let Some(checkpoint) = self.cache_checkpoint(remote_identity).await? else {
            return Ok(None);
        };
        let identity = remote_identity.to_owned();
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let observed: Option<i64> = connection.query_row(
                "SELECT observed_at_unix_ms FROM remote_snapshots WHERE remote_identity = ?1 AND snapshot_id = ?2",
                params![identity, checkpoint.snapshot_id], |row| row.get(0),
            ).optional()?;
            Ok(Some(observed.map_or(checkpoint.completed_at_unix_ms, |at| at.min(checkpoint.completed_at_unix_ms))))
        }).await
    }

    pub async fn cache_repair_status(
        &self,
        remote_identity: &str,
    ) -> Result<CacheRepairStatus, StoreError> {
        let identity = remote_identity.to_owned();
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let mut status = connection.query_row(
                "SELECT last_delta_applied_unix_ms, delta_applied_total, last_full_attempt_unix_ms
                 FROM cache_owner_state WHERE remote_identity = ?1", [&identity],
                |row| Ok(CacheRepairStatus {
                    pending: 0, last_delta_applied_unix_ms: row.get(0)?,
                    delta_applied_total: row.get(1)?, last_full_attempt_unix_ms: row.get(2)?,
                }),
            ).optional()?.unwrap_or_default();
            status.pending = connection.query_row(
                "SELECT COUNT(*) FROM cache_read_repairs WHERE remote_identity = ?1",
                [&identity],
                |row| row.get(0),
            )?;
            Ok(status)
        })
        .await
    }

    /// Completion inherited during upgrade is also a rate-limit baseline.
    /// Reserving persists BEFORE initialization/export, including failures.
    pub async fn reserve_cache_full_pull(
        &self,
        remote_identity: &str,
        interval: Duration,
        now: i64,
    ) -> Result<Duration, StoreError> {
        let inherited = self
            .cache_checkpoint(remote_identity)
            .await?
            .map(|checkpoint| checkpoint.completed_at_unix_ms);
        let identity = remote_identity.to_owned();
        let interval = interval.max(DAILY_FALLBACK);
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            super::require_current_process(&transaction, inner.process_generation)?;
            let attempted: Option<i64> = transaction.query_row(
                "SELECT last_full_attempt_unix_ms FROM cache_owner_state WHERE remote_identity = ?1",
                [&identity], |row| row.get(0),
            ).optional()?.flatten();
            let baseline = attempted.into_iter().chain(inherited).max();
            let delay = baseline.map_or(Duration::ZERO, |at| {
                interval.saturating_sub(Duration::from_millis(now.saturating_sub(at).max(0) as u64))
            });
            if delay.is_zero() {
                transaction.execute(
                    "INSERT INTO cache_owner_state(remote_identity, last_full_attempt_unix_ms)
                     VALUES(?1, ?2) ON CONFLICT(remote_identity) DO UPDATE
                     SET last_full_attempt_unix_ms = excluded.last_full_attempt_unix_ms",
                    params![identity, now],
                )?;
            }
            transaction.commit()?;
            Ok(delay)
        }).await
    }

    pub async fn enqueue_cache_repairs(
        &self,
        remote_identity: &str,
        space_id: &str,
        ids: Vec<String>,
        urgent: bool,
        now: i64,
    ) -> Result<(), StoreError> {
        validate_targets(remote_identity, space_id, &ids)?;
        if ids.is_empty() {
            return Ok(());
        }
        let identity = remote_identity.to_owned();
        let space = space_id.to_owned();
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            super::require_current_process(&transaction, inner.process_generation)?;
            enqueue(&transaction, &identity, &space, &ids, urgent, now)?;
            transaction.commit()?;
            inner.notify_local_work();
            Ok(())
        })
        .await
    }

    pub async fn next_cache_repairs(
        &self,
        remote_identity: &str,
        now: i64,
        limit: usize,
    ) -> Result<Vec<CacheReadRepair>, StoreError> {
        let identity = remote_identity.to_owned();
        let limit = limit.min(16);
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let mut statement = connection.prepare(
                "SELECT space_id, memory_id, generation, attempts FROM cache_read_repairs
                 WHERE remote_identity = ?1 AND due_at_unix_ms <= ?2
                 ORDER BY priority, due_at_unix_ms, memory_id LIMIT ?3",
            )?;
            let rows = statement.query_map(params![identity, now, limit as i64], |row| {
                Ok(CacheReadRepair {
                    remote_identity: identity.clone(),
                    space_id: row.get(0)?,
                    memory_id: row.get(1)?,
                    generation: row.get(2)?,
                    attempts: row.get(3)?,
                })
            })?;
            Ok(rows.collect::<Result<_, _>>()?)
        })
        .await
    }

    pub async fn retry_cache_repair(
        &self,
        repair: CacheReadRepair,
        now: i64,
    ) -> Result<(), StoreError> {
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            super::require_current_process(&transaction, inner.process_generation)?;
            let seconds = (2_u64 << repair.attempts.min(8)).min(300);
            transaction.execute(
                "UPDATE cache_read_repairs SET attempts = attempts + 1, due_at_unix_ms = ?5
                 WHERE remote_identity = ?1 AND space_id = ?2 AND memory_id = ?3 AND generation = ?4",
                params![repair.remote_identity, repair.space_id, repair.memory_id, repair.generation,
                    now.saturating_add(seconds as i64 * 1000)],
            )?;
            transaction.commit()?;
            Ok(())
        }).await
    }

    /// Test-only read of the semantic links stored around one memory.
    #[cfg(test)]
    pub async fn relation_rows_for_test(
        &self,
        remote_identity: &str,
        memory_id: &str,
    ) -> Result<Vec<(String, String)>, StoreError> {
        let identity = remote_identity.to_owned();
        let memory = memory_id.to_owned();
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let edge_id: Option<String> = connection
                .query_row(
                    "SELECT edge_id FROM remote_aliases
                     WHERE remote_identity = ?1 AND object_type = 'Memory' AND remote_id = ?2",
                    params![identity, memory],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(edge_id) = edge_id else {
                return Ok(Vec::new());
            };
            let mut stmt = connection.prepare(
                "SELECT relation_type, canonical_json FROM relationships
                 WHERE remote_identity = ?1 AND relation_type = ?2
                   AND (from_edge_id = ?3 OR to_edge_id = ?3)
                 ORDER BY relationship_id",
            )?;
            let rows = stmt
                .query_map(params![identity, "MEMORY_RELATES_TO", edge_id], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .await
    }

    /// Replace the semantic links the owner reports for one repaired memory.
    ///
    /// Only the `MEMORY_RELATES_TO` family is rewritten: labels, evolution and
    /// mentions are projections of the memory body and belong to the import
    /// path. A stale generation applies nothing, and an owner read that failed
    /// before this call leaves every row untouched.
    pub async fn apply_cache_relations(
        &self,
        repair: &CacheReadRepair,
        relations: Vec<crate::sync::OwnerRelation>,
        now: i64,
    ) -> Result<u64, StoreError> {
        let family = crate::sync::http::SEMANTIC_RELATION_FAMILY;
        let remote_identity = repair.remote_identity.clone();
        let space_id = repair.space_id.clone();
        let memory_id = repair.memory_id.clone();
        let generation = repair.generation;
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            super::require_current_process(&transaction, inner.process_generation)?;
            // The body apply normally consumes the queued row first, so an
            // absent row means "already completed"; a newer invalidation would
            // have re-inserted one and must block these links instead.
            let current: Option<i64> = transaction
                .query_row(
                    "SELECT generation FROM cache_read_repairs
                     WHERE remote_identity = ?1 AND space_id = ?2 AND memory_id = ?3",
                    params![remote_identity, space_id, memory_id],
                    |row| row.get(0),
                )
                .optional()?;
            if current.is_some_and(|queued| queued != generation) {
                return Ok(0);
            }
            let alias: Option<String> = transaction
                .query_row(
                    "SELECT edge_id FROM remote_aliases
                     WHERE remote_identity = ?1 AND object_type = 'Memory' AND remote_id = ?2",
                    params![remote_identity, memory_id],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(focus_edge_id) = alias else {
                // The memory itself was confirmed absent; its links went with it.
                return Ok(0);
            };
            let mut applied = 0_u64;
            let mut keep: Vec<String> = Vec::with_capacity(relations.len());
            for relation in &relations {
                if relation.remote_id.trim().is_empty() {
                    continue;
                }
                // A link whose peer this lane never imported (another Space, or
                // not yet discovered) cannot be stored; skipping it keeps the
                // rest of the memory's links instead of failing the whole
                // repair and retrying forever.
                let peer = if relation.from_memory_id == memory_id {
                    &relation.to_memory_id
                } else {
                    &relation.from_memory_id
                };
                let peer_present: bool = transaction.query_row(
                    "SELECT EXISTS(SELECT 1 FROM remote_aliases
                     WHERE remote_identity = ?1 AND object_type = 'Memory' AND remote_id = ?2)",
                    params![remote_identity, peer],
                    |row| row.get(0),
                )?;
                if !peer_present {
                    continue;
                }
                keep.push(relation.remote_id.clone());
                let mut value = relation.value.clone();
                if !value["properties"].is_object() {
                    value["properties"] = serde_json::json!({});
                }
                value["properties"]["relation_type"] =
                    serde_json::json!(relation.relation_type.clone());
                value["properties"]["status"] = serde_json::json!("active");
                import::import_relationship(
                    &transaction,
                    &remote_identity,
                    &relation.remote_id,
                    &relation.from_memory_id,
                    "Memory",
                    &relation.to_memory_id,
                    "Memory",
                    family,
                    value,
                    generation,
                )?;
                applied += 1;
            }
            // Drop links the owner no longer reports. Endpoint resolution is
            // done here rather than through aliases so a link whose peer was
            // deleted locally still gets cleaned up.
            let stale = transaction.prepare(
                "SELECT relationship_id, remote_id, from_edge_id, to_edge_id FROM relationships
                 WHERE remote_identity = ?1 AND relation_type = ?2
                   AND (from_edge_id = ?3 OR to_edge_id = ?3)",
            )?;
            let mut stmt = stale;
            let mut rows = stmt.query(params![remote_identity, family, focus_edge_id])?;
            let mut deletes: Vec<String> = Vec::new();
            while let Some(row) = rows.next()? {
                let relationship_id: String = row.get(0)?;
                let remote: Option<String> = row.get(1)?;
                if remote
                    .as_deref()
                    .is_some_and(|id| keep.iter().any(|k| k == id))
                {
                    continue;
                }
                deletes.push(relationship_id);
            }
            drop(rows);
            drop(stmt);
            for relationship_id in deletes {
                transaction.execute(
                    "DELETE FROM relationships WHERE relationship_id = ?1",
                    [relationship_id],
                )?;
            }
            let _ = now;
            transaction.commit()?;
            Ok(applied)
        })
        .await
    }

    /// None is confirmed absence from a scoped owner read, never a timeout,
    /// malformed payload or permission error. A stale result has NO effects.
    pub async fn apply_cache_memory(
        &self,
        repair: CacheReadRepair,
        memory: Option<Value>,
        now: i64,
    ) -> Result<bool, StoreError> {
        if let Some(memory) = &memory {
            if memory["id"] != repair.memory_id
                || memory["space_id"] != repair.space_id
                || !memory["content"].is_string()
                || !memory["labels"]
                    .as_array()
                    .is_some_and(|labels| labels.iter().all(Value::is_string))
            {
                return Err(StoreError::InvalidQuery(
                    "owner memory identity or shape mismatch".into(),
                ));
            }
        }
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            super::require_current_process(&transaction, inner.process_generation)?;
            let generation: Option<i64> = transaction.query_row(
                "SELECT generation FROM cache_read_repairs
                 WHERE remote_identity = ?1 AND space_id = ?2 AND memory_id = ?3",
                params![repair.remote_identity, repair.space_id, repair.memory_id], |row| row.get(0),
            ).optional()?;
            if generation != Some(repair.generation) { return Ok(false); }
            let alias = transaction.query_row(
                "SELECT edge_id FROM remote_aliases
                 WHERE remote_identity = ?1 AND object_type = 'Memory' AND remote_id = ?2",
                params![repair.remote_identity, repair.memory_id], |row| row.get::<_, String>(0),
            ).optional()?;
            let legacy = transaction.query_row(
                "SELECT edge_id FROM canonical_objects WHERE edge_id = ?1 AND object_type = 'Memory'",
                [&repair.memory_id], |row| row.get::<_, String>(0),
            ).optional()?;
            let edge_id = alias.or(legacy).unwrap_or_else(|| import::deterministic_edge_id(
                &repair.remote_identity, "Memory", &repair.memory_id,
            ));
            let existing_space: Option<String> = transaction.query_row(
                "SELECT space_id FROM canonical_objects WHERE edge_id = ?1",
                [&edge_id], |row| row.get(0),
            ).optional()?;
            if existing_space.as_ref().is_some_and(|space| space != &repair.space_id) {
                return Err(StoreError::InvalidQuery("owner repair crosses a retained Space".into()));
            }
            let blocked: bool = transaction.query_row(
                "SELECT EXISTS(SELECT 1 FROM outbox WHERE edge_id = ?1 AND state IN ('pending','claimed'))
                 OR EXISTS(SELECT 1 FROM conflicts WHERE edge_id = ?1 AND state <> 'resolved')",
                [&edge_id], |row| row.get(0),
            )?;
            if blocked { return Ok(false); }
            let candidate = memory.map_or(Candidate::Missing, Candidate::present);
            let run_id = format!("delta:{}:{}", repair.remote_identity, repair.generation);
            let digest: Option<String> = transaction.query_row(
                "SELECT canonical_digest FROM canonical_objects WHERE edge_id = ?1
                 AND NOT EXISTS(SELECT 1 FROM tombstones WHERE edge_id = ?1)",
                [&edge_id], |row| row.get(0),
            ).optional()?;
            if digest.as_deref() != candidate.digest() || candidate.is_deleted() {
                sync::apply_remote_candidate(
                    &transaction, &run_id, &run_id, &edge_id, "Memory", &candidate, now,
                )?;
            }
            if matches!(candidate, Candidate::Missing | Candidate::Deleted { .. }) {
                transaction.execute(
                    "DELETE FROM relationships WHERE remote_identity = ?1 AND
                     (from_edge_id = ?2 OR to_edge_id = ?2)",
                    params![repair.remote_identity, edge_id],
                )?;
            }
            if matches!(candidate, Candidate::Present { .. }) {
                transaction.execute(
                    "INSERT INTO remote_aliases(remote_identity, object_type, remote_id, edge_id, assigned_generation)
                     VALUES(?1,'Memory',?2,?3,?4) ON CONFLICT(remote_identity, edge_id) DO NOTHING",
                    params![repair.remote_identity, repair.memory_id, edge_id,
                        schema::metadata_i64(&transaction, "store_generation")?],
                )?;
            }
            transaction.execute(
                "DELETE FROM cache_read_repairs WHERE remote_identity = ?1 AND space_id = ?2
                 AND memory_id = ?3 AND generation = ?4",
                params![repair.remote_identity, repair.space_id, repair.memory_id, repair.generation],
            )?;
            transaction.execute(
                "INSERT INTO cache_owner_state(remote_identity,last_delta_applied_unix_ms,delta_applied_total)
                 VALUES(?1,?2,1) ON CONFLICT(remote_identity) DO UPDATE
                 SET last_delta_applied_unix_ms = excluded.last_delta_applied_unix_ms,
                     delta_applied_total = delta_applied_total + 1",
                params![repair.remote_identity, now],
            )?;
            transaction.commit()?;
            Ok(true)
        }).await
    }

    pub async fn cache_discovery_checkpoint(
        &self,
        remote_identity: &str,
        space_id: &str,
        lane: &str,
    ) -> Result<DiscoveryCheckpoint, StoreError> {
        let (identity, space, lane) = (
            remote_identity.to_owned(),
            space_id.to_owned(),
            lane.to_owned(),
        );
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let row: Option<(i64, String)> = connection
                .query_row(
                    "SELECT generation, checkpoint_json FROM cache_discovery
                 WHERE remote_identity = ?1 AND space_id = ?2 AND lane = ?3",
                    params![identity, space, lane],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            row.map_or(Ok(DiscoveryCheckpoint::default()), |(generation, json)| {
                Ok(DiscoveryCheckpoint {
                    generation,
                    value: serde_json::from_str(&json)?,
                })
            })
        })
        .await
    }

    /// A page's invalidations and continuation are inseparable. Failing to
    /// retain any target must leave the cursor unchanged.
    pub async fn commit_cache_discovery(
        &self,
        remote_identity: &str,
        space_id: &str,
        lane: &str,
        page: DiscoveryPage,
    ) -> Result<bool, StoreError> {
        let DiscoveryPage {
            previous,
            next,
            memory_ids: ids,
            observed_at_unix_ms: now,
        } = page;
        validate_targets(remote_identity, space_id, &ids)?;
        if serde_json::to_vec(&next)?.len() > 16 * 1024 {
            return Err(StoreError::InvalidQuery(
                "discovery checkpoint exceeds bound".into(),
            ));
        }
        let (identity, space, lane) = (
            remote_identity.to_owned(),
            space_id.to_owned(),
            lane.to_owned(),
        );
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            super::require_current_process(&transaction, inner.process_generation)?;
            let current: Option<i64> = transaction.query_row(
                "SELECT generation FROM cache_discovery
                 WHERE remote_identity = ?1 AND space_id = ?2 AND lane = ?3",
                params![identity, space, lane], |row| row.get(0),
            ).optional()?;
            if current.unwrap_or(0) != previous.generation { return Ok(false); }
            enqueue(&transaction, &identity, &space, &ids, false, now)?;
            transaction.execute(
                "INSERT INTO cache_discovery(remote_identity,space_id,lane,generation,checkpoint_json)
                 VALUES(?1,?2,?3,?4,?5) ON CONFLICT(remote_identity,space_id,lane) DO UPDATE
                 SET generation = excluded.generation, checkpoint_json = excluded.checkpoint_json",
                params![identity, space, lane, previous.generation + 1, serde_json::to_string(&next)?],
            )?;
            transaction.commit()?;
            inner.notify_local_work();
            Ok(true)
        }).await
    }
}

fn validate_targets(identity: &str, space: &str, ids: &[String]) -> Result<(), StoreError> {
    if identity.is_empty()
        || space.is_empty()
        || ids.len() > 1000
        || ids
            .iter()
            .any(|id| id.is_empty() || id.len() > 200 || id.chars().any(char::is_control))
    {
        return Err(StoreError::InvalidQuery(
            "invalid owner repair targets".into(),
        ));
    }
    Ok(())
}

fn enqueue(
    transaction: &Transaction<'_>,
    identity: &str,
    space: &str,
    ids: &[String],
    urgent: bool,
    now: i64,
) -> Result<(), StoreError> {
    if ids.is_empty() {
        return Ok(());
    }
    let generation = schema::metadata_i64(transaction, "cache_repair_generation")?
        .checked_add(1)
        .ok_or_else(|| StoreError::Corrupt("cache repair generation overflow".into()))?;
    schema::set_metadata_i64(transaction, "cache_repair_generation", generation)?;
    for id in ids {
        transaction.execute(
            "INSERT INTO cache_read_repairs(remote_identity,space_id,memory_id,generation,priority,due_at_unix_ms)
             VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT(remote_identity,space_id,memory_id) DO UPDATE
             SET generation = excluded.generation, priority = MIN(priority, excluded.priority),
                 attempts = 0, due_at_unix_ms = excluded.due_at_unix_ms",
            params![identity, space, id, generation, if urgent { 0 } else { 10 }, now],
        )?;
    }
    let count: i64 =
        transaction.query_row("SELECT COUNT(*) FROM cache_read_repairs", [], |row| {
            row.get(0)
        })?;
    if count > MAX_REPAIRS {
        return Err(StoreError::InvalidQuery(
            "owner read-repair queue is full".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod relation_tests {
    use super::*;
    use crate::sync::OwnerRelation;
    use serde_json::json;
    use tempfile::TempDir;

    fn memory(id: &str) -> Value {
        json!({
            "id": id,
            "space_id": "default",
            "content": format!("# {id}"),
            "labels": [],
            "type": "Memory"
        })
    }

    fn link(
        id: &str,
        from: &str,
        to: &str,
        kind: &str,
        status: &str,
        space: &str,
    ) -> OwnerRelation {
        let value = json!({
            "id": id,
            "source_memory_id": from,
            "target_memory_id": to,
            "relation_type": kind,
            "status": status,
            "source_space_id": space,
            "target_space_id": space
        });
        OwnerRelation {
            remote_id: id.to_owned(),
            from_memory_id: from.to_owned(),
            to_memory_id: to.to_owned(),
            relation_type: kind.to_owned(),
            value,
        }
    }

    async fn seeded() -> (TempDir, Store, CacheReadRepair) {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        store
            .enqueue_cache_repairs("owner", "default", vec!["m-focus".into()], false, 1_000)
            .await
            .unwrap();
        let repair = store
            .next_cache_repairs("owner", 1_000, 1)
            .await
            .unwrap()
            .pop()
            .expect("queued repair");
        assert!(store
            .apply_cache_memory(repair.clone(), Some(memory("m-focus")), 1_000)
            .await
            .unwrap());
        for peer in ["m-peer-a", "m-peer-b"] {
            store
                .enqueue_cache_repairs("owner", "default", vec![peer.into()], false, 1_000)
                .await
                .unwrap();
        }
        for _ in 0..2 {
            let row = store
                .next_cache_repairs("owner", 1_000, 4)
                .await
                .unwrap()
                .into_iter()
                .next()
                .expect("peer repair");
            assert!(store
                .apply_cache_memory(row.clone(), Some(memory(&row.memory_id)), 1_000)
                .await
                .unwrap());
        }
        (temp, store, repair)
    }

    async fn rows(store: &Store) -> Vec<(String, String)> {
        store
            .relation_rows_for_test("owner", "m-focus")
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn owner_links_are_upserted_and_disappear_when_withdrawn() {
        let (_temp, store, repair) = seeded().await;
        assert!(rows(&store).await.is_empty());

        let applied = store
            .apply_cache_relations(
                &repair,
                vec![
                    link(
                        "rel-1",
                        "m-focus",
                        "m-peer-a",
                        "depends_on",
                        "active",
                        "default",
                    ),
                    link(
                        "rel-2", "m-peer-b", "m-focus", "supports", "active", "default",
                    ),
                ],
                2_000,
            )
            .await
            .unwrap();
        assert_eq!(applied, 2);
        let present = rows(&store).await;
        assert_eq!(present.len(), 2);
        assert!(present
            .iter()
            .any(|(kind, json)| kind == "MEMORY_RELATES_TO" && json.contains("\"depends_on\"")));

        // Owner withdraws one link: the stale row must go, the other stays.
        store
            .apply_cache_relations(
                &repair,
                vec![link(
                    "rel-2", "m-peer-b", "m-focus", "supports", "active", "default",
                )],
                3_000,
            )
            .await
            .unwrap();
        let present = rows(&store).await;
        assert_eq!(present.len(), 1);
        assert!(present[0].1.contains("supports"));
    }

    #[tokio::test]
    async fn a_link_to_an_unimported_peer_is_skipped_not_failed() {
        let (_temp, store, repair) = seeded().await;
        let applied = store
            .apply_cache_relations(
                &repair,
                vec![
                    link(
                        "rel-1",
                        "m-focus",
                        "m-peer-a",
                        "depends_on",
                        "active",
                        "default",
                    ),
                    link(
                        "rel-x",
                        "m-focus",
                        "m-unknown",
                        "depends_on",
                        "active",
                        "default",
                    ),
                ],
                2_000,
            )
            .await
            .unwrap();
        assert_eq!(applied, 1);
        assert_eq!(rows(&store).await.len(), 1);
    }

    #[tokio::test]
    async fn a_newer_invalidation_blocks_the_older_link_write() {
        let (_temp, store, repair) = seeded().await;
        store
            .apply_cache_relations(
                &repair,
                vec![link(
                    "rel-1",
                    "m-focus",
                    "m-peer-a",
                    "depends_on",
                    "active",
                    "default",
                )],
                2_000,
            )
            .await
            .unwrap();
        assert_eq!(rows(&store).await.len(), 1);

        // A newer invalidation of the same memory must win over the read that
        // started before it: the older result applies nothing, including
        // deletions.
        store
            .enqueue_cache_repairs("owner", "default", vec!["m-focus".into()], true, 2_500)
            .await
            .unwrap();
        let applied = store
            .apply_cache_relations(&repair, Vec::new(), 3_000)
            .await
            .unwrap();
        assert_eq!(applied, 0);
        assert_eq!(rows(&store).await.len(), 1);
    }
}
