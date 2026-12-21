use rusqlite::types::Type;
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde::Serialize;
use serde_json::{json, Value};

use super::{sha256_hex, Store, StoreError};

const CLASSIFICATION_LEASE_MS: i64 = 60_000;
const CLASSIFICATION_RETRY_BASE_MS: i64 = 60_000;
const CLASSIFICATION_RETRY_MAX_MS: i64 = 3_600_000;

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct MemoryClassification {
    pub status: String,
    pub generation: u64,
    pub fallback_unit_type: String,
    pub suggested_unit_type: Option<String>,
    pub provider: Option<String>,
    pub source_digest: String,
    pub suggestions: Value,
    pub attempt_count: u64,
    pub next_attempt_at_unix_ms: i64,
    pub last_error_class: Option<String>,
    pub updated_at_unix_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MemoryClassificationJob {
    pub memory_id: String,
    pub space_id: String,
    pub content: String,
    pub source_digest: String,
}

impl Store {
    pub(crate) fn has_unsettled_memory_classifications(&self) -> Result<bool, StoreError> {
        let connection = self.inner.connection()?;
        let count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM memory_classifications
             WHERE status IN ('pending', 'running', 'retryable')",
            [],
            |row| row.get(0),
        )?;
        Ok(count > 0)
    }

    pub async fn memory_classification(
        &self,
        space_id: &str,
        memory_id: &str,
    ) -> Result<Option<MemoryClassification>, StoreError> {
        let space_id = space_id.to_string();
        let memory_id = memory_id.to_string();
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            connection
                .query_row(
                    "SELECT classification.status, classification.generation,
                            classification.fallback_unit_type,
                            classification.suggested_unit_type, classification.provider,
                            classification.source_digest, classification.suggestions_json,
                            classification.attempt_count,
                            classification.next_attempt_at_unix_ms,
                            classification.last_error_class,
                            classification.updated_at_unix_ms
                     FROM memory_classifications AS classification
                     JOIN canonical_objects AS object
                       ON object.edge_id = classification.memory_id
                     LEFT JOIN tombstones ON tombstones.edge_id = object.edge_id
                     WHERE classification.memory_id = ?1
                       AND object.space_id = ?2
                       AND tombstones.edge_id IS NULL",
                    params![memory_id, space_id],
                    classification_from_row,
                )
                .optional()
                .map_err(StoreError::from)
        })
        .await
    }

    pub(crate) async fn claim_memory_classification(
        &self,
        now_unix_ms: i64,
    ) -> Result<Option<MemoryClassificationJob>, StoreError> {
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let candidates = {
                let mut statement = transaction.prepare(
                    "SELECT classification.memory_id,
                            classification.fallback_unit_type,
                            object.space_id,
                            object.canonical_json
                     FROM memory_classifications AS classification
                     JOIN canonical_objects AS object
                       ON object.edge_id = classification.memory_id
                     LEFT JOIN tombstones ON tombstones.edge_id = object.edge_id
                     WHERE tombstones.edge_id IS NULL
                       AND (
                           (classification.status IN ('pending', 'retryable')
                            AND classification.next_attempt_at_unix_ms <= ?1)
                           OR
                           (classification.status = 'running'
                            AND classification.lease_until_unix_ms <= ?1)
                       )
                     ORDER BY classification.updated_at_unix_ms,
                              classification.memory_id
                     LIMIT 32",
                )?;
                let rows = statement
                    .query_map([now_unix_ms], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, String>(3)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                rows
            };
            for (memory_id, fallback_unit_type, space_id, canonical_json) in candidates {
                let canonical: Value = serde_json::from_str(&canonical_json)?;
                let properties = canonical.get("properties").unwrap_or(&canonical);
                let unit_type = properties
                    .get("unit_type")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if unit_type != fallback_unit_type {
                    transaction.execute(
                        "UPDATE memory_classifications SET
                            status = 'confirmed', suggested_unit_type = ?2,
                            provider = 'user', next_attempt_at_unix_ms = 0,
                            lease_until_unix_ms = 0, last_error_class = NULL,
                            generation = generation + 1,
                            updated_at_unix_ms = ?3
                         WHERE memory_id = ?1",
                        params![memory_id, unit_type, now_unix_ms],
                    )?;
                    continue;
                }
                let content = properties
                    .get("content")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let current_digest = sha256_hex(content.as_bytes());
                transaction.execute(
                    "UPDATE memory_classifications SET
                        status = 'running', source_digest = ?2,
                        suggested_unit_type = CASE
                            WHEN source_digest = ?2 THEN suggested_unit_type
                            ELSE NULL
                        END,
                        provider = CASE WHEN source_digest = ?2 THEN provider ELSE NULL END,
                        suggestions_json = CASE
                            WHEN source_digest = ?2 THEN suggestions_json
                            ELSE '{\"candidate_evidence\":[],\"candidate_memory_ids\":[],\"duplicate_memory_ids\":[],\"evolution\":[]}'
                        END,
                        attempt_count = attempt_count + 1,
                        next_attempt_at_unix_ms = 0,
                        lease_until_unix_ms = ?3,
                        last_error_class = NULL,
                        generation = generation + 1,
                        updated_at_unix_ms = ?4
                     WHERE memory_id = ?1",
                    params![
                        memory_id,
                        current_digest,
                        now_unix_ms.saturating_add(CLASSIFICATION_LEASE_MS),
                        now_unix_ms
                    ],
                )?;
                transaction.commit()?;
                return Ok(Some(MemoryClassificationJob {
                    memory_id,
                    space_id,
                    content,
                    source_digest: current_digest,
                }));
            }
            transaction.commit()?;
            Ok(None)
        })
        .await
    }

    pub(crate) async fn complete_memory_classification(
        &self,
        job: MemoryClassificationJob,
        suggested_unit_type: &str,
        suggestions: Value,
        now_unix_ms: i64,
    ) -> Result<(), StoreError> {
        let suggested_unit_type = suggested_unit_type.to_string();
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let Some((status, fallback_unit_type, source_digest, canonical_json)) = transaction
                .query_row(
                    "SELECT classification.status, classification.fallback_unit_type,
                            classification.source_digest, object.canonical_json
                     FROM memory_classifications AS classification
                     JOIN canonical_objects AS object
                       ON object.edge_id = classification.memory_id
                     WHERE classification.memory_id = ?1",
                    [&job.memory_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, String>(3)?,
                        ))
                    },
                )
                .optional()?
            else {
                transaction.commit()?;
                return Ok(());
            };
            if status != "running" || source_digest != job.source_digest {
                transaction.commit()?;
                return Ok(());
            }
            let (unit_type, current_digest) = memory_type_and_digest(&canonical_json)?;
            if unit_type != fallback_unit_type {
                confirm_classification(&transaction, &job.memory_id, &unit_type, now_unix_ms)?;
            } else if current_digest != job.source_digest {
                refresh_classification(&transaction, &job.memory_id, &current_digest, now_unix_ms)?;
            } else if !classification_suggestions_current(
                &transaction,
                &job.space_id,
                &suggestions,
            )? {
                refresh_classification(
                    &transaction,
                    &job.memory_id,
                    &job.source_digest,
                    now_unix_ms,
                )?;
            } else {
                transaction.execute(
                    "UPDATE memory_classifications SET
                        status = 'suggested', suggested_unit_type = ?2,
                        provider = 'edge', suggestions_json = ?3,
                        next_attempt_at_unix_ms = 0,
                        lease_until_unix_ms = 0, last_error_class = NULL,
                        generation = generation + 1,
                        updated_at_unix_ms = ?4
                     WHERE memory_id = ?1",
                    params![
                        job.memory_id,
                        suggested_unit_type,
                        serde_json::to_string(&suggestions)?,
                        now_unix_ms
                    ],
                )?;
            }
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn fail_memory_classification(
        &self,
        job: MemoryClassificationJob,
        error_class: &str,
        retryable: bool,
        now_unix_ms: i64,
    ) -> Result<(), StoreError> {
        let error_class = error_class.to_string();
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let Some((status, fallback_unit_type, source_digest, attempt_count, canonical_json)) =
                transaction
                    .query_row(
                        "SELECT classification.status, classification.fallback_unit_type,
                            classification.source_digest, classification.attempt_count,
                            object.canonical_json
                     FROM memory_classifications AS classification
                     JOIN canonical_objects AS object
                       ON object.edge_id = classification.memory_id
                     WHERE classification.memory_id = ?1",
                        [&job.memory_id],
                        |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, String>(1)?,
                                row.get::<_, String>(2)?,
                                row.get::<_, u32>(3)?,
                                row.get::<_, String>(4)?,
                            ))
                        },
                    )
                    .optional()?
            else {
                transaction.commit()?;
                return Ok(());
            };
            if status != "running" || source_digest != job.source_digest {
                transaction.commit()?;
                return Ok(());
            }
            let (unit_type, current_digest) = memory_type_and_digest(&canonical_json)?;
            if unit_type != fallback_unit_type {
                confirm_classification(&transaction, &job.memory_id, &unit_type, now_unix_ms)?;
            } else if current_digest != job.source_digest {
                refresh_classification(&transaction, &job.memory_id, &current_digest, now_unix_ms)?;
            } else {
                let shift = attempt_count.saturating_sub(1).min(6);
                let delay = CLASSIFICATION_RETRY_BASE_MS
                    .saturating_mul(1_i64 << shift)
                    .min(CLASSIFICATION_RETRY_MAX_MS);
                let (next_status, next_attempt_at_unix_ms) = if retryable {
                    ("retryable", now_unix_ms.saturating_add(delay))
                } else {
                    ("failed", 0)
                };
                transaction.execute(
                    "UPDATE memory_classifications SET
                        status = ?2, next_attempt_at_unix_ms = ?3,
                        lease_until_unix_ms = 0, last_error_class = ?4,
                        generation = generation + 1,
                        updated_at_unix_ms = ?5
                     WHERE memory_id = ?1",
                    params![
                        job.memory_id,
                        next_status,
                        next_attempt_at_unix_ms,
                        error_class,
                        now_unix_ms
                    ],
                )?;
            }
            transaction.commit()?;
            Ok(())
        })
        .await
    }
}

fn classification_from_row(
    row: &rusqlite::Row<'_>,
) -> Result<MemoryClassification, rusqlite::Error> {
    Ok(MemoryClassification {
        status: row.get(0)?,
        generation: row.get(1)?,
        fallback_unit_type: row.get(2)?,
        suggested_unit_type: row.get(3)?,
        provider: row.get(4)?,
        source_digest: row.get(5)?,
        suggestions: serde_json::from_str(&row.get::<_, String>(6)?).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(6, Type::Text, Box::new(error))
        })?,
        attempt_count: row.get(7)?,
        next_attempt_at_unix_ms: row.get(8)?,
        last_error_class: row.get(9)?,
        updated_at_unix_ms: row.get(10)?,
    })
}

fn memory_type_and_digest(canonical_json: &str) -> Result<(String, String), StoreError> {
    let canonical: Value = serde_json::from_str(canonical_json)?;
    let properties = canonical.get("properties").unwrap_or(&canonical);
    let unit_type = properties
        .get("unit_type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let content = properties
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or_default();
    Ok((unit_type, sha256_hex(content.as_bytes())))
}

fn classification_suggestions_current(
    transaction: &rusqlite::Transaction<'_>,
    space_id: &str,
    suggestions: &Value,
) -> Result<bool, StoreError> {
    let evidence = suggestions
        .get("candidate_evidence")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for candidate in evidence {
        let Some(memory_id) = candidate.get("memory_id").and_then(Value::as_str) else {
            return Ok(false);
        };
        let Some(expected_digest) = candidate.get("canonical_digest").and_then(Value::as_str)
        else {
            return Ok(false);
        };
        let current: Option<String> = transaction
            .query_row(
                "SELECT object.canonical_digest
                 FROM canonical_objects AS object
                 LEFT JOIN tombstones ON tombstones.edge_id = object.edge_id
                 WHERE object.edge_id = ?1 AND object.space_id = ?2
                   AND object.object_type = 'Memory'
                   AND tombstones.edge_id IS NULL",
                params![memory_id, space_id],
                |row| row.get(0),
            )
            .optional()?;
        if current.as_deref() != Some(expected_digest) {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn invalidate_memory_classification(
    transaction: &rusqlite::Transaction<'_>,
    memory_id: &str,
    unit_type: &str,
    content: &str,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    let source_digest = sha256_hex(content.as_bytes());
    transaction.execute(
        "UPDATE memory_classifications SET
            status = 'pending', fallback_unit_type = ?2,
            suggested_unit_type = NULL, provider = NULL,
            suggestions_json =
                '{\"candidate_evidence\":[],\"candidate_memory_ids\":[],\"duplicate_memory_ids\":[],\"evolution\":[]}',
            source_digest = ?3, next_attempt_at_unix_ms = 0,
            lease_until_unix_ms = 0, last_error_class = NULL,
            generation = generation + 1, updated_at_unix_ms = ?4
         WHERE memory_id = ?1 AND source_digest <> ?3",
        params![memory_id, unit_type, source_digest, now_unix_ms],
    )?;
    Ok(())
}

fn confirm_classification(
    transaction: &rusqlite::Transaction<'_>,
    memory_id: &str,
    unit_type: &str,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    transaction.execute(
        "UPDATE memory_classifications SET
            status = 'confirmed', suggested_unit_type = ?2,
            provider = 'user', next_attempt_at_unix_ms = 0,
            lease_until_unix_ms = 0, last_error_class = NULL,
            generation = generation + 1,
            updated_at_unix_ms = ?3
         WHERE memory_id = ?1",
        params![memory_id, unit_type, now_unix_ms],
    )?;
    Ok(())
}

fn refresh_classification(
    transaction: &rusqlite::Transaction<'_>,
    memory_id: &str,
    source_digest: &str,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    transaction.execute(
        "UPDATE memory_classifications SET
            status = 'pending', source_digest = ?2,
            suggested_unit_type = NULL, provider = NULL,
            suggestions_json = ?3,
            next_attempt_at_unix_ms = 0, lease_until_unix_ms = 0,
            last_error_class = NULL, generation = generation + 1,
            updated_at_unix_ms = ?4
         WHERE memory_id = ?1",
        params![
            memory_id,
            source_digest,
            serde_json::to_string(&json!({
                "candidate_evidence": [],
                "candidate_memory_ids": [],
                "duplicate_memory_ids": [],
                "evolution": []
            }))?,
            now_unix_ms
        ],
    )?;
    Ok(())
}
