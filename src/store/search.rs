use rusqlite::{
    params, params_from_iter, types::Value as SqlValue, Connection, Transaction,
    TransactionBehavior,
};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Instant;

use super::{canonicalize_json, schema, Store, StoreError};
use crate::observability::StorePhase;

#[derive(Clone, Debug, PartialEq)]
pub struct SearchQuery {
    pub query: Option<String>,
    pub space_id: String,
    pub labels: Vec<String>,
    pub unit_types: Vec<String>,
    pub temporal_contexts: Vec<String>,
    pub metadata_filters: BTreeMap<String, String>,
    pub recorded_from_unix_ms: Option<i64>,
    pub recorded_to_unix_ms: Option<i64>,
    pub event_start_from: Option<String>,
    pub event_start_to: Option<String>,
    pub confidence_threshold: f64,
    pub limit: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SearchResult {
    pub edge_id: String,
    pub public_id: String,
    pub space_id: String,
    pub content: String,
    pub title: Option<String>,
    pub labels: Vec<String>,
    pub canonical: Value,
    pub canonical_digest: String,
    pub score: f64,
    pub relevance: f64,
    pub retrieval_mode: &'static str,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SearchReceipt {
    pub store_generation: u64,
    pub index_generation: u64,
    pub examined: u64,
    pub matched: u64,
    pub returned: u64,
    pub omitted: u64,
    pub truncated: bool,
    pub complete: bool,
    pub completeness: &'static str,
    pub stop_reason: &'static str,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SearchPage {
    pub results: Vec<SearchResult>,
    pub receipt: SearchReceipt,
}

impl Store {
    pub async fn memory_search(&self, mut query: SearchQuery) -> Result<SearchPage, StoreError> {
        query.query = query
            .query
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        normalize_filters(&mut query.labels);
        normalize_filters(&mut query.unit_types);
        normalize_filters(&mut query.temporal_contexts);
        if query
            .query
            .as_ref()
            .is_some_and(|value| value.len() > 1_000)
        {
            return Err(StoreError::InvalidQuery(
                "search text exceeds 1000 bytes".to_string(),
            ));
        }
        if query.labels.len() > 32
            || query.unit_types.len() > 32
            || query.temporal_contexts.len() > 32
            || query.metadata_filters.len() > 32
        {
            return Err(StoreError::InvalidQuery(
                "search has too many filters".to_string(),
            ));
        }
        if query
            .metadata_filters
            .iter()
            .any(|(key, value)| key.is_empty() || key.len() > 256 || value.len() > 1_000)
        {
            return Err(StoreError::InvalidQuery(
                "search metadata filter is invalid or too large".to_string(),
            ));
        }
        query.confidence_threshold = if query.confidence_threshold.is_finite() {
            query.confidence_threshold.clamp(0.0, 1.0)
        } else {
            0.0
        };
        query.limit = query.limit.clamp(1, 20);
        let started = Instant::now();
        let result = self
            .run_blocking(move |inner| {
                let mut connection = inner.connection()?;
                let transaction =
                    connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
                let result = search_sync(&transaction, &query)?;
                transaction.commit()?;
                Ok(result)
            })
            .await;
        self.observe_phase(StorePhase::MemorySearch, result.is_ok(), started);
        result
    }

    pub async fn rebuild_search_projection(&self) -> Result<(), StoreError> {
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            transaction.execute("DELETE FROM object_search", [])?;
            let mut statement = transaction.prepare(
                "SELECT edge_id, space_id, canonical_json, recorded_at_unix_ms, event_start
                 FROM canonical_objects WHERE object_type = 'Memory' ORDER BY edge_id",
            )?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                ))
            })?;
            for row in rows {
                let (edge_id, space_id, canonical_json, recorded_at, event_start) = row?;
                let object: Value = serde_json::from_str(&canonical_json)?;
                let title = object
                    .get("title")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let content = object
                    .get("content")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let labels = object
                    .get("labels")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(ToOwned::to_owned)
                    .collect::<Vec<_>>();
                upsert_memory_projection(
                    &transaction,
                    &edge_id,
                    &space_id,
                    title,
                    content,
                    &labels,
                    recorded_at.unwrap_or_default(),
                    event_start.as_deref(),
                )?;
            }
            drop(statement);
            transaction.commit()?;
            Ok(())
        })
        .await
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn upsert_memory_projection(
    connection: &Connection,
    edge_id: &str,
    space_id: &str,
    title: &str,
    content: &str,
    labels: &[String],
    recorded_at_unix_ms: i64,
    event_start: Option<&str>,
) -> Result<(), StoreError> {
    connection.execute("DELETE FROM object_search WHERE edge_id = ?1", [edge_id])?;
    connection.execute(
        "INSERT INTO object_search(
            edge_id, space_id, title, content, labels,
            recorded_at_unix_ms, event_start
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            edge_id,
            space_id,
            title,
            content,
            labels.join(" "),
            recorded_at_unix_ms.to_string(),
            event_start
        ],
    )?;
    Ok(())
}

fn search_sync(
    transaction: &Transaction<'_>,
    query: &SearchQuery,
) -> Result<SearchPage, StoreError> {
    if query.space_id.is_empty() {
        return Err(StoreError::Corrupt(
            "search requires an explicit Space".to_string(),
        ));
    }
    let (examined, structural_matched) = count_candidates(transaction, query)?;
    let threshold_requires_scan = query.confidence_threshold > f64::EPSILON;
    let matched_without_threshold = if threshold_requires_scan {
        None
    } else {
        Some(structural_matched)
    };
    let (results, matched) = select_candidates(
        transaction,
        query,
        !threshold_requires_scan,
        matched_without_threshold,
    )?;
    let store_generation = u64::try_from(schema::metadata_i64(transaction, "store_generation")?)
        .map_err(|_| StoreError::Corrupt("negative store generation".to_string()))?;
    let returned = u64::try_from(results.len())
        .map_err(|_| StoreError::Corrupt("search result count overflow".to_string()))?;
    let omitted = matched.saturating_sub(returned);
    let truncated = omitted > 0;
    Ok(SearchPage {
        results,
        receipt: SearchReceipt {
            store_generation,
            // Canonical Memory writes and FTS projection writes share one
            // transaction, so a committed generation is also the index generation.
            index_generation: store_generation,
            examined,
            matched,
            returned,
            omitted,
            truncated,
            complete: true,
            completeness: "complete",
            stop_reason: if truncated {
                "limit_reached"
            } else {
                "exhausted"
            },
        },
    })
}

fn count_candidates(
    connection: &Connection,
    query: &SearchQuery,
) -> Result<(u64, u64), StoreError> {
    let (from_where, base_parameters) = search_from_where(query, false);
    let mut structural_predicate = String::from("1 = 1");
    let mut parameters = Vec::new();
    push_structural_filters(&mut structural_predicate, &mut parameters, query);
    parameters.extend(base_parameters);
    let sql = format!(
        "SELECT COUNT(*),
                COALESCE(SUM(CASE WHEN {structural_predicate} THEN 1 ELSE 0 END), 0)
         {from_where}"
    );
    let (examined, matched) = connection.query_row(&sql, params_from_iter(parameters), |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
    })?;
    Ok((
        u64::try_from(examined)
            .map_err(|_| StoreError::Corrupt("negative search candidate count".to_string()))?,
        u64::try_from(matched)
            .map_err(|_| StoreError::Corrupt("negative search matched count".to_string()))?,
    ))
}

fn push_structural_filters(sql: &mut String, parameters: &mut Vec<SqlValue>, query: &SearchQuery) {
    push_json_string_set_filter(sql, parameters, "$.unit_type", &query.unit_types);
    push_json_string_set_filter(
        sql,
        parameters,
        "$.temporal_context",
        &query.temporal_contexts,
    );
    for (path, expected) in &query.metadata_filters {
        let path = sqlite_json_path(path);
        sql.push_str(
            " AND CASE json_type(object.canonical_json, ?)
                WHEN 'true' THEN 'true'
                WHEN 'false' THEN 'false'
                WHEN 'null' THEN 'null'
                ELSE CAST(json_extract(object.canonical_json, ?) AS TEXT)
              END = ?",
        );
        parameters.push(SqlValue::Text(path.clone()));
        parameters.push(SqlValue::Text(path));
        parameters.push(SqlValue::Text(expected.clone()));
    }
}

fn select_candidates(
    connection: &Connection,
    query: &SearchQuery,
    apply_sql_limit: bool,
    matched_without_threshold: Option<u64>,
) -> Result<(Vec<SearchResult>, u64), StoreError> {
    let mut sql = String::from(
        "SELECT
            search.edge_id,
            COALESCE(
                (
                    SELECT alias.remote_id FROM remote_aliases AS alias
                    WHERE alias.edge_id = object.edge_id
                    ORDER BY alias.remote_identity, alias.remote_id LIMIT 1
                ),
                search.edge_id
            ),
            object.space_id, object.canonical_json,
            object.canonical_digest, ",
    );
    let has_query = query
        .query
        .as_ref()
        .is_some_and(|value| !value.trim().is_empty());
    if has_query {
        sql.push_str("bm25(object_search) ");
    } else {
        sql.push_str("0.0 ");
    }
    let (from_where, mut parameters) = search_from_where(query, true);
    sql.push_str(&from_where);
    if has_query {
        sql.push_str(" ORDER BY bm25(object_search), object.edge_id");
    } else {
        sql.push_str(" ORDER BY object.recorded_at_unix_ms DESC, object.edge_id");
    }
    if apply_sql_limit {
        sql.push_str(" LIMIT ?");
        parameters.push(SqlValue::Integer(query.limit as i64));
    }

    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map(params_from_iter(parameters), |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, f64>(5)?,
        ))
    })?;
    let mut results = Vec::new();
    let mut threshold_matched = 0_u64;
    for row in rows {
        let (edge_id, public_id, space_id, canonical_json, canonical_digest, score) = row?;
        let relevance = relevance(score);
        if relevance < query.confidence_threshold {
            continue;
        }
        threshold_matched = threshold_matched.saturating_add(1);
        if results.len() >= query.limit {
            continue;
        }
        let object: Value = serde_json::from_str(&canonical_json)?;
        let object = canonicalize_json(object);
        results.push(SearchResult {
            edge_id,
            public_id,
            space_id,
            content: object
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            title: object
                .get("title")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            labels: object
                .get("labels")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(ToOwned::to_owned)
                .collect(),
            canonical: object,
            canonical_digest,
            score,
            relevance,
            retrieval_mode: "local_bm25",
        });
    }
    Ok((
        results,
        matched_without_threshold.unwrap_or(threshold_matched),
    ))
}

fn search_from_where(
    query: &SearchQuery,
    include_structural_filters: bool,
) -> (String, Vec<SqlValue>) {
    let mut sql = String::from(
        "FROM object_search AS search
         JOIN canonical_objects AS object ON object.edge_id = search.edge_id
         WHERE search.space_id = ?
           AND NOT EXISTS(
               SELECT 1 FROM tombstones WHERE tombstones.edge_id = object.edge_id
           )",
    );
    let mut parameters = vec![SqlValue::Text(query.space_id.clone())];
    if let Some(text) = &query.query {
        sql.push_str(" AND object_search MATCH ?");
        parameters.push(SqlValue::Text(fts_query(text)));
    }
    if let Some(value) = query.recorded_from_unix_ms {
        sql.push_str(" AND object.recorded_at_unix_ms >= ?");
        parameters.push(SqlValue::Integer(value));
    }
    if let Some(value) = query.recorded_to_unix_ms {
        sql.push_str(" AND object.recorded_at_unix_ms <= ?");
        parameters.push(SqlValue::Integer(value));
    }
    if let Some(value) = &query.event_start_from {
        sql.push_str(" AND object.event_start >= ?");
        parameters.push(SqlValue::Text(value.clone()));
    }
    if let Some(value) = &query.event_start_to {
        sql.push_str(" AND object.event_start <= ?");
        parameters.push(SqlValue::Text(value.clone()));
    }
    for label in &query.labels {
        sql.push_str(
            " AND EXISTS(
                SELECT 1 FROM object_labels
                WHERE object_labels.edge_id = object.edge_id
                  AND object_labels.label = ?
              )",
        );
        parameters.push(SqlValue::Text(label.clone()));
    }
    if include_structural_filters {
        push_structural_filters(&mut sql, &mut parameters, query);
    }
    (sql, parameters)
}

fn push_json_string_set_filter(
    sql: &mut String,
    parameters: &mut Vec<SqlValue>,
    path: &str,
    values: &[String],
) {
    if values.is_empty() {
        return;
    }
    sql.push_str(" AND json_extract(object.canonical_json, ?) IN (");
    parameters.push(SqlValue::Text(path.to_string()));
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            sql.push(',');
        }
        sql.push('?');
        parameters.push(SqlValue::Text(value.clone()));
    }
    sql.push(')');
}

fn sqlite_json_path(path: &str) -> String {
    let mut result = String::from("$");
    for segment in path.split('.') {
        result.push_str(".\"");
        result.push_str(&segment.replace('\\', "\\\\").replace('"', "\\\""));
        result.push('"');
    }
    result
}

fn relevance(score: f64) -> f64 {
    1.0 / (1.0 + score.exp())
}

fn normalize_filters(values: &mut Vec<String>) {
    values.retain(|value| !value.trim().is_empty());
    values.sort();
    values.dedup();
}

fn fts_query(value: &str) -> String {
    value
        .split_whitespace()
        .filter(|term| !term.is_empty())
        .map(|term| format!("\"{}\"", term.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" ")
}
