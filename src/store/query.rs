use rusqlite::{
    params, params_from_iter, types::Value as SqlValue, Connection, OptionalExtension,
    TransactionBehavior,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use super::{schema, Store, StoreError, StoreInner};
use crate::observability::StorePhase;

const MAX_OBJECT_RESULTS: usize = 200;
const MAX_OBJECT_OFFSET: usize = 10_000;
const MAX_RELATIONSHIP_RESULTS: usize = 200;
const MAX_RELATIONSHIP_NODES: usize = 200;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObjectQuery {
    pub space_id: String,
    pub object_types: Vec<String>,
    pub labels: Vec<String>,
    pub text: Option<String>,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StoredObject {
    pub edge_id: String,
    pub remote_id: Option<String>,
    pub space_id: String,
    pub object_type: String,
    pub canonical: Value,
    pub canonical_digest: String,
    pub generation: u64,
    pub recorded_at_unix_ms: Option<i64>,
    pub event_start: Option<String>,
}

impl StoredObject {
    pub fn public_id(&self) -> &str {
        self.remote_id.as_deref().unwrap_or(&self.edge_id)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RelationshipDirection {
    Inbound,
    Outbound,
    Both,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RelationshipQuery {
    pub space_id: String,
    pub node_edge_ids: Vec<String>,
    pub relation_types: Vec<String>,
    pub direction: RelationshipDirection,
    pub limit: usize,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StoredRelationship {
    pub relationship_id: String,
    pub remote_id: Option<String>,
    pub from_edge_id: String,
    pub to_edge_id: String,
    pub relation_type: String,
    pub canonical: Value,
    pub canonical_digest: String,
    pub generation: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotFreshness {
    pub snapshot_id: String,
    pub snapshot_digest: String,
    pub imported_generation: u64,
    pub complete: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StoreFreshness {
    pub store_generation: u64,
    pub index_generation: u64,
    pub latest_snapshot: Option<SnapshotFreshness>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ContextRetrievalSnapshot {
    pub rules: Vec<StoredObject>,
    pub working_memory: Option<StoredObject>,
    pub freshness: StoreFreshness,
}

impl Store {
    pub async fn crystal_inventory(
        &self,
        space_id: &str,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<StoredObject>, u64), StoreError> {
        validate_space(space_id)?;
        validate_limit(limit, 100, "crystal result")?;
        if offset > MAX_OBJECT_OFFSET {
            return Err(invalid_query(format!(
                "object offset exceeds {MAX_OBJECT_OFFSET}"
            )));
        }
        let query = ObjectQuery {
            space_id: space_id.to_string(),
            object_types: vec!["Crystal".to_string(), "Memory".to_string()],
            labels: vec![],
            text: None,
            limit,
            offset,
        };
        self.run_blocking(move |inner| {
            let mut connection = inner.connection()?;
            // Inventory and count must describe the same retained snapshot.
            let transaction = connection.transaction()?;
            let count: i64 = transaction.query_row(
                &format!(
                    "SELECT COUNT(*) FROM canonical_objects AS object
                     WHERE object.space_id = ?1
                       AND object.object_type IN ('Crystal', 'Memory')
                       AND NOT EXISTS(
                           SELECT 1 FROM tombstones WHERE tombstones.edge_id = object.edge_id
                       ) AND ({CRYSTAL_PREDICATE})"
                ),
                params![query.space_id],
                |row| row.get(0),
            )?;
            let objects =
                query_objects_with_predicate_sync(&transaction, &query, CRYSTAL_PREDICATE, vec![])?;
            Ok((objects, non_negative(count, "crystal count")?))
        })
        .await
    }

    pub async fn thread_messages(
        &self,
        space_id: &str,
        thread_id: &str,
        storage_id: Option<&str>,
        text: Option<String>,
    ) -> Result<Vec<StoredObject>, StoreError> {
        validate_space(space_id)?;
        if text.as_ref().is_some_and(|text| text.len() > 1_000) {
            return Err(invalid_query("text filter exceeds 1000 bytes"));
        }
        let mut query = ObjectQuery {
            space_id: space_id.to_string(),
            object_types: vec!["ThreadMessage".to_string()],
            labels: vec![],
            text,
            limit: 200,
            offset: 0,
        };
        let (predicate, parameters) = match storage_id {
            Some(id) => (
                THREAD_STORAGE_PREDICATE,
                vec![SqlValue::Text(id.to_string())],
            ),
            None => (
                THREAD_ID_PREDICATE,
                vec![SqlValue::Text(thread_id.to_string()); 2],
            ),
        };
        self.run_blocking(move |inner| {
            let mut connection = inner.connection()?;
            let transaction = connection.transaction()?;
            let mut messages = Vec::new();
            loop {
                let page = query_objects_with_predicate_sync(
                    &transaction,
                    &query,
                    predicate,
                    parameters.clone(),
                )?;
                let exhausted = page.len() < query.limit;
                messages.extend(page);
                if messages.len() > 4_096 {
                    return Err(invalid_query(
                        "thread messages exceed the 4096 object limit",
                    ));
                }
                if exhausted {
                    return Ok(messages);
                }
                query.offset += query.limit;
            }
        })
        .await
    }

    pub async fn read_object(
        &self,
        space_id: &str,
        object_id: &str,
    ) -> Result<Option<StoredObject>, StoreError> {
        validate_space(space_id)?;
        if object_id.trim().is_empty() {
            return Err(invalid_query("object id is empty"));
        }
        let space_id = space_id.to_string();
        let object_id = object_id.to_string();
        let started = Instant::now();
        let result = self
            .run_blocking(move |inner| read_object_sync(&inner, &space_id, &object_id))
            .await;
        self.observe_phase(StorePhase::ReadObject, result.is_ok(), started);
        result
    }

    pub async fn read_relationship(
        &self,
        space_id: &str,
        relationship_id: &str,
    ) -> Result<Option<StoredRelationship>, StoreError> {
        validate_space(space_id)?;
        if relationship_id.trim().is_empty() {
            return Err(invalid_query("relationship id is empty"));
        }
        let space_id = space_id.to_string();
        let relationship_id = relationship_id.to_string();
        self.run_blocking(move |inner| read_relationship_sync(&inner, &space_id, &relationship_id))
            .await
    }

    pub async fn query_objects(
        &self,
        mut query: ObjectQuery,
    ) -> Result<Vec<StoredObject>, StoreError> {
        validate_space(&query.space_id)?;
        validate_limit(query.limit, MAX_OBJECT_RESULTS, "object result")?;
        if query.offset > MAX_OBJECT_OFFSET {
            return Err(invalid_query(format!(
                "object offset exceeds {MAX_OBJECT_OFFSET}"
            )));
        }
        query.object_types.retain(|value| !value.trim().is_empty());
        query.object_types.sort();
        query.object_types.dedup();
        query.labels.retain(|value| !value.trim().is_empty());
        query.labels.sort();
        query.labels.dedup();
        if query.object_types.len() > 32 {
            return Err(invalid_query("too many object type filters"));
        }
        if query.labels.len() > 32 {
            return Err(invalid_query("too many label filters"));
        }
        if query.text.as_ref().is_some_and(|text| text.len() > 1_000) {
            return Err(invalid_query("text filter exceeds 1000 bytes"));
        }
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            query_objects_sync(&connection, &query)
        })
        .await
    }

    pub async fn count_objects(
        &self,
        space_id: &str,
        object_types: &[String],
    ) -> Result<u64, StoreError> {
        validate_space(space_id)?;
        let mut object_types = object_types
            .iter()
            .filter(|value| !value.trim().is_empty())
            .cloned()
            .collect::<Vec<_>>();
        object_types.sort();
        object_types.dedup();
        if object_types.len() > 32 {
            return Err(invalid_query("too many object type filters"));
        }
        let space_id = space_id.to_string();
        self.run_blocking(move |inner| count_objects_sync(&inner, &space_id, &object_types))
            .await
    }

    pub(crate) async fn label_edge_ids(
        &self,
        space_id: &str,
        labels: &[String],
    ) -> Result<BTreeMap<String, String>, StoreError> {
        validate_space(space_id)?;
        let space_id = space_id.to_string();
        let labels = labels.iter().cloned().collect::<BTreeSet<_>>();
        self.run_blocking(move |inner| label_edge_ids_sync(&inner, &space_id, &labels))
            .await
    }

    pub async fn query_relationships(
        &self,
        mut query: RelationshipQuery,
    ) -> Result<Vec<StoredRelationship>, StoreError> {
        validate_space(&query.space_id)?;
        validate_limit(query.limit, MAX_RELATIONSHIP_RESULTS, "relationship result")?;
        query.node_edge_ids.retain(|value| !value.trim().is_empty());
        query.node_edge_ids.sort();
        query.node_edge_ids.dedup();
        if query.node_edge_ids.is_empty() {
            return Err(invalid_query("relationship query needs at least one node"));
        }
        if query.node_edge_ids.len() > MAX_RELATIONSHIP_NODES {
            return Err(invalid_query(format!(
                "relationship node count exceeds {MAX_RELATIONSHIP_NODES}"
            )));
        }
        query
            .relation_types
            .retain(|value| !value.trim().is_empty());
        query.relation_types.sort();
        query.relation_types.dedup();
        if query.relation_types.len() > 32 {
            return Err(invalid_query("too many relationship type filters"));
        }
        self.run_blocking(move |inner| query_relationships_sync(&inner, &query))
            .await
    }

    pub async fn read_freshness(&self) -> Result<StoreFreshness, StoreError> {
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            read_freshness_sync(&connection)
        })
        .await
    }

    pub(crate) async fn read_context_retrieval_snapshot(
        &self,
        space_id: &str,
        include_working_memory: bool,
    ) -> Result<ContextRetrievalSnapshot, StoreError> {
        const MAX_CONTEXT_RULES: usize = 10_000;

        validate_space(space_id)?;
        let space_id = space_id.to_string();
        self.run_blocking(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
            let working_memory = if include_working_memory {
                read_current_working_memory_sync(&transaction, &space_id)?
            } else {
                None
            };
            let mut rules = Vec::new();
            while rules.len() < MAX_CONTEXT_RULES {
                let limit = (MAX_CONTEXT_RULES - rules.len()).min(MAX_OBJECT_RESULTS);
                let page = query_objects_sync(
                    &transaction,
                    &ObjectQuery {
                        space_id: space_id.clone(),
                        object_types: vec!["Setting".to_string()],
                        labels: vec![],
                        text: Some("rule".to_string()),
                        limit,
                        offset: rules.len(),
                    },
                )?;
                let page_len = page.len();
                rules.extend(page);
                if page_len < limit {
                    break;
                }
            }
            if rules.len() == MAX_CONTEXT_RULES
                && !query_objects_sync(
                    &transaction,
                    &ObjectQuery {
                        space_id: space_id.clone(),
                        object_types: vec!["Setting".to_string()],
                        labels: vec![],
                        text: Some("rule".to_string()),
                        limit: 1,
                        offset: MAX_CONTEXT_RULES,
                    },
                )?
                .is_empty()
            {
                return Err(invalid_query(format!(
                    "context rules exceed the {MAX_CONTEXT_RULES} object limit"
                )));
            }
            let freshness = read_freshness_sync(&transaction)?;
            transaction.commit()?;
            Ok(ContextRetrievalSnapshot {
                rules,
                working_memory,
                freshness,
            })
        })
        .await
    }
}

fn read_object_sync(
    inner: &StoreInner,
    space_id: &str,
    object_id: &str,
) -> Result<Option<StoredObject>, StoreError> {
    let connection = inner.connection()?;
    let direct = connection
        .query_row(
            "SELECT
                object.edge_id,
                (
                    SELECT alias.remote_id FROM remote_aliases AS alias
                    WHERE alias.edge_id = object.edge_id
                    ORDER BY alias.remote_identity, alias.remote_id LIMIT 1
                ),
                object.space_id, object.object_type, object.canonical_json,
                object.canonical_digest, object.generation,
                object.recorded_at_unix_ms, object.event_start
             FROM canonical_objects AS object
             WHERE object.space_id = ?1
               AND object.edge_id = ?2
               AND NOT EXISTS(
                   SELECT 1 FROM tombstones WHERE tombstones.edge_id = object.edge_id
               )",
            params![space_id, object_id],
            object_row,
        )
        .optional()?;
    if let Some(object) = direct {
        return decode_object(object).map(Some);
    }

    let mut statement = connection.prepare(
        "SELECT
            object.edge_id,
            (
                SELECT alias.remote_id FROM remote_aliases AS alias
                WHERE alias.edge_id = object.edge_id
                ORDER BY alias.remote_identity, alias.remote_id LIMIT 1
            ),
            object.space_id, object.object_type, object.canonical_json,
            object.canonical_digest, object.generation,
            object.recorded_at_unix_ms, object.event_start
         FROM remote_aliases AS match_alias
         JOIN canonical_objects AS object ON object.edge_id = match_alias.edge_id
         WHERE object.space_id = ?1
           AND match_alias.remote_id = ?2
           AND NOT EXISTS(
               SELECT 1 FROM tombstones WHERE tombstones.edge_id = object.edge_id
           )
         ORDER BY object.edge_id
         LIMIT 2",
    )?;
    let rows = statement.query_map(params![space_id, object_id], object_row)?;
    let mut objects = Vec::new();
    for row in rows {
        objects.push(decode_object(row?)?);
    }
    match objects.len() {
        0 => Ok(None),
        1 => Ok(objects.pop()),
        _ => Err(invalid_query(format!(
            "object id {object_id:?} is ambiguous in Space {space_id:?}"
        ))),
    }
}

fn read_relationship_sync(
    inner: &StoreInner,
    space_id: &str,
    relationship_id: &str,
) -> Result<Option<StoredRelationship>, StoreError> {
    let connection = inner.connection()?;
    let row = connection
        .query_row(
            "SELECT
                relationship.relationship_id, relationship.remote_id,
                relationship.from_edge_id, relationship.to_edge_id,
                relationship.relation_type, relationship.canonical_json,
                relationship.canonical_digest, relationship.generation
             FROM relationships AS relationship
             JOIN canonical_objects AS source
               ON source.edge_id = relationship.from_edge_id
             JOIN canonical_objects AS target
               ON target.edge_id = relationship.to_edge_id
             WHERE relationship.relationship_id = ?1
               AND source.space_id = ?2 AND target.space_id = ?2
               AND NOT EXISTS(
                   SELECT 1 FROM tombstones WHERE tombstones.edge_id = source.edge_id
               )
               AND NOT EXISTS(
                   SELECT 1 FROM tombstones WHERE tombstones.edge_id = target.edge_id
               )",
            params![relationship_id, space_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, i64>(7)?,
                ))
            },
        )
        .optional()?;
    row.map(decode_relationship).transpose()
}

fn query_objects_sync(
    connection: &Connection,
    query: &ObjectQuery,
) -> Result<Vec<StoredObject>, StoreError> {
    query_objects_with_predicate_sync(connection, query, "1", vec![])
}

// Imported nodes may wrap their domain fields in `properties`.
const CRYSTAL_PREDICATE: &str = "object.object_type = 'Crystal'
     OR json_extract(
         coalesce(json_extract(object.canonical_json, '$.properties'), object.canonical_json),
         '$.is_crystal'
     ) = 1
     OR json_extract(
         coalesce(json_extract(object.canonical_json, '$.properties'), object.canonical_json),
         '$.unit_type'
     ) = 'crystal'";

const THREAD_STORAGE_PREDICATE: &str = "json_extract(
         coalesce(json_extract(object.canonical_json, '$.properties'), object.canonical_json),
         '$.thread_storage_id'
     ) = ?";
const THREAD_ID_PREDICATE: &str = "json_extract(
         coalesce(json_extract(object.canonical_json, '$.properties'), object.canonical_json),
         '$.thread_id'
     ) = ?
     OR json_extract(
         coalesce(json_extract(object.canonical_json, '$.properties'), object.canonical_json),
         '$.thread_storage_id'
     ) = ?";

fn query_objects_with_predicate_sync(
    connection: &Connection,
    query: &ObjectQuery,
    predicate: &str,
    predicate_parameters: Vec<SqlValue>,
) -> Result<Vec<StoredObject>, StoreError> {
    let mut sql = String::from(
        "SELECT
            object.edge_id,
            (
                SELECT alias.remote_id FROM remote_aliases AS alias
                WHERE alias.edge_id = object.edge_id
                ORDER BY alias.remote_identity, alias.remote_id LIMIT 1
            ),
            object.space_id, object.object_type, object.canonical_json,
            object.canonical_digest, object.generation,
            object.recorded_at_unix_ms, object.event_start
         FROM canonical_objects AS object
         WHERE object.space_id = ?
           AND NOT EXISTS(
               SELECT 1 FROM tombstones WHERE tombstones.edge_id = object.edge_id
           )",
    );
    let mut parameters = vec![SqlValue::Text(query.space_id.clone())];
    sql.push_str(" AND (");
    sql.push_str(predicate);
    sql.push(')');
    parameters.extend(predicate_parameters);
    if !query.object_types.is_empty() {
        sql.push_str(" AND object.object_type IN (");
        push_placeholders(&mut sql, query.object_types.len());
        sql.push(')');
        parameters.extend(query.object_types.iter().cloned().map(SqlValue::Text));
    }
    if let Some(text) = query.text.as_ref().filter(|text| !text.trim().is_empty()) {
        sql.push_str(" AND lower(object.canonical_json) LIKE ? ESCAPE '\\'");
        parameters.push(SqlValue::Text(format!(
            "%{}%",
            escape_like(&text.to_lowercase())
        )));
    }
    for label in &query.labels {
        sql.push_str(
            " AND EXISTS(
                SELECT 1 FROM object_labels AS label
                WHERE label.edge_id = object.edge_id AND label.label = ?
              )",
        );
        parameters.push(SqlValue::Text(label.clone()));
    }
    sql.push_str(" ORDER BY object.generation DESC, object.edge_id LIMIT ? OFFSET ?");
    parameters.push(SqlValue::Integer(query.limit as i64));
    parameters.push(SqlValue::Integer(query.offset as i64));

    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map(params_from_iter(parameters), object_row)?;
    let mut objects = Vec::new();
    for row in rows {
        objects.push(decode_object(row?)?);
    }
    Ok(objects)
}

fn read_current_working_memory_sync(
    connection: &Connection,
    space_id: &str,
) -> Result<Option<StoredObject>, StoreError> {
    let row = connection
        .query_row(
            "SELECT
                object.edge_id,
                (
                    SELECT alias.remote_id FROM remote_aliases AS alias
                    WHERE alias.edge_id = object.edge_id
                    ORDER BY alias.remote_identity, alias.remote_id LIMIT 1
                ),
                object.space_id, object.object_type, object.canonical_json,
                object.canonical_digest, object.generation,
                object.recorded_at_unix_ms, object.event_start
             FROM canonical_objects AS object
             WHERE object.space_id = ?1
               AND object.object_type = 'WorkingMemory'
               AND (
                   json_extract(object.canonical_json, '$.path') = 'working_memory.md'
                   OR json_extract(
                       object.canonical_json,
                       '$.properties.path'
                   ) = 'working_memory.md'
               )
               AND NOT EXISTS(
                   SELECT 1 FROM tombstones WHERE tombstones.edge_id = object.edge_id
               )
             ORDER BY object.generation DESC, object.edge_id
             LIMIT 1",
            [space_id],
            object_row,
        )
        .optional()?;
    row.map(decode_object).transpose()
}

fn label_edge_ids_sync(
    inner: &StoreInner,
    space_id: &str,
    labels: &BTreeSet<String>,
) -> Result<BTreeMap<String, String>, StoreError> {
    if labels.is_empty() {
        return Ok(BTreeMap::new());
    }
    let connection = inner.connection()?;
    let mut statement = connection.prepare(
        "SELECT object.edge_id, object.canonical_json
         FROM canonical_objects AS object
         WHERE object.space_id = ?1
           AND object.object_type = 'Label'
           AND NOT EXISTS(
               SELECT 1 FROM tombstones WHERE tombstones.edge_id = object.edge_id
           )
         ORDER BY object.edge_id",
    )?;
    let rows = statement.query_map([space_id], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut resolved = BTreeMap::new();
    for row in rows {
        let (edge_id, canonical_json) = row?;
        let canonical: Value = serde_json::from_str(&canonical_json)?;
        let properties = canonical.get("properties").unwrap_or(&canonical);
        let name = properties
            .get("canonical_name")
            .or_else(|| properties.get("name"))
            .and_then(Value::as_str);
        if let Some(name) = name.filter(|name| labels.contains(*name)) {
            resolved.entry(name.to_string()).or_insert(edge_id);
        }
    }
    Ok(resolved)
}

fn count_objects_sync(
    inner: &StoreInner,
    space_id: &str,
    object_types: &[String],
) -> Result<u64, StoreError> {
    let connection = inner.connection()?;
    let mut sql = String::from(
        "SELECT COUNT(*) FROM canonical_objects AS object WHERE space_id = ?
         AND NOT EXISTS(
             SELECT 1 FROM tombstones WHERE tombstones.edge_id = object.edge_id
         )",
    );
    let mut parameters = vec![SqlValue::Text(space_id.to_string())];
    if !object_types.is_empty() {
        sql.push_str(" AND object_type IN (");
        push_placeholders(&mut sql, object_types.len());
        sql.push(')');
        parameters.extend(object_types.iter().cloned().map(SqlValue::Text));
    }
    let count: i64 = connection.query_row(&sql, params_from_iter(parameters), |row| row.get(0))?;
    non_negative(count, "object count")
}

fn query_relationships_sync(
    inner: &StoreInner,
    query: &RelationshipQuery,
) -> Result<Vec<StoredRelationship>, StoreError> {
    let connection = inner.connection()?;
    let mut sql = String::from(
        "SELECT
            relationship.relationship_id, relationship.remote_id,
            relationship.from_edge_id, relationship.to_edge_id,
            relationship.relation_type, relationship.canonical_json,
            relationship.canonical_digest, relationship.generation
         FROM relationships AS relationship
         JOIN canonical_objects AS source
           ON source.edge_id = relationship.from_edge_id
         JOIN canonical_objects AS target
           ON target.edge_id = relationship.to_edge_id
         WHERE source.space_id = ? AND target.space_id = ?
           AND NOT EXISTS(
               SELECT 1 FROM tombstones WHERE tombstones.edge_id = source.edge_id
           )
           AND NOT EXISTS(
               SELECT 1 FROM tombstones WHERE tombstones.edge_id = target.edge_id
           ) AND ",
    );
    let mut parameters = vec![
        SqlValue::Text(query.space_id.clone()),
        SqlValue::Text(query.space_id.clone()),
    ];
    match query.direction {
        RelationshipDirection::Inbound => {
            sql.push_str("relationship.to_edge_id IN (");
            push_placeholders(&mut sql, query.node_edge_ids.len());
            sql.push(')');
            parameters.extend(query.node_edge_ids.iter().cloned().map(SqlValue::Text));
        }
        RelationshipDirection::Outbound => {
            sql.push_str("relationship.from_edge_id IN (");
            push_placeholders(&mut sql, query.node_edge_ids.len());
            sql.push(')');
            parameters.extend(query.node_edge_ids.iter().cloned().map(SqlValue::Text));
        }
        RelationshipDirection::Both => {
            sql.push_str("(relationship.from_edge_id IN (");
            push_placeholders(&mut sql, query.node_edge_ids.len());
            sql.push_str(") OR relationship.to_edge_id IN (");
            push_placeholders(&mut sql, query.node_edge_ids.len());
            sql.push_str("))");
            parameters.extend(query.node_edge_ids.iter().cloned().map(SqlValue::Text));
            parameters.extend(query.node_edge_ids.iter().cloned().map(SqlValue::Text));
        }
    }
    if !query.relation_types.is_empty() {
        sql.push_str(" AND relationship.relation_type IN (");
        push_placeholders(&mut sql, query.relation_types.len());
        sql.push(')');
        parameters.extend(query.relation_types.iter().cloned().map(SqlValue::Text));
    }
    sql.push_str(" ORDER BY relationship.relationship_id LIMIT ?");
    parameters.push(SqlValue::Integer(query.limit as i64));

    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map(params_from_iter(parameters), |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, String>(5)?,
            row.get::<_, String>(6)?,
            row.get::<_, i64>(7)?,
        ))
    })?;
    let mut relationships = Vec::new();
    for row in rows {
        let (
            relationship_id,
            remote_id,
            from_edge_id,
            to_edge_id,
            relation_type,
            canonical_json,
            canonical_digest,
            generation,
        ) = row?;
        relationships.push(StoredRelationship {
            relationship_id,
            remote_id,
            from_edge_id,
            to_edge_id,
            relation_type,
            canonical: serde_json::from_str(&canonical_json)?,
            canonical_digest,
            generation: non_negative(generation, "relationship generation")?,
        });
    }
    Ok(relationships)
}

#[allow(clippy::type_complexity)]
fn decode_relationship(
    row: (
        String,
        Option<String>,
        String,
        String,
        String,
        String,
        String,
        i64,
    ),
) -> Result<StoredRelationship, StoreError> {
    let (
        relationship_id,
        remote_id,
        from_edge_id,
        to_edge_id,
        relation_type,
        canonical_json,
        canonical_digest,
        generation,
    ) = row;
    Ok(StoredRelationship {
        relationship_id,
        remote_id,
        from_edge_id,
        to_edge_id,
        relation_type,
        canonical: serde_json::from_str(&canonical_json)?,
        canonical_digest,
        generation: non_negative(generation, "relationship generation")?,
    })
}

fn read_freshness_sync(connection: &Connection) -> Result<StoreFreshness, StoreError> {
    let store_generation = non_negative(
        schema::metadata_i64(connection, "store_generation")?,
        "store generation",
    )?;
    let latest_snapshot = connection
        .query_row(
            "SELECT snapshot_id, snapshot_digest, imported_generation, complete
             FROM import_snapshots
             ORDER BY imported_generation DESC, snapshot_digest DESC LIMIT 1",
            [],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            },
        )
        .optional()?
        .map(
            |(snapshot_id, snapshot_digest, imported_generation, complete)| {
                Ok::<SnapshotFreshness, StoreError>(SnapshotFreshness {
                    snapshot_id,
                    snapshot_digest,
                    imported_generation: non_negative(imported_generation, "snapshot generation")?,
                    complete: complete == 1,
                })
            },
        )
        .transpose()?;
    Ok(StoreFreshness {
        store_generation,
        index_generation: store_generation,
        latest_snapshot,
    })
}

type RawObject = (
    String,
    Option<String>,
    String,
    String,
    String,
    String,
    i64,
    Option<i64>,
    Option<String>,
);

fn object_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawObject> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
    ))
}

fn decode_object(row: RawObject) -> Result<StoredObject, StoreError> {
    let (
        edge_id,
        remote_id,
        space_id,
        object_type,
        canonical_json,
        canonical_digest,
        generation,
        recorded_at_unix_ms,
        event_start,
    ) = row;
    Ok(StoredObject {
        edge_id,
        remote_id,
        space_id,
        object_type,
        canonical: serde_json::from_str(&canonical_json)?,
        canonical_digest,
        generation: non_negative(generation, "object generation")?,
        recorded_at_unix_ms,
        event_start,
    })
}

fn push_placeholders(sql: &mut String, count: usize) {
    for index in 0..count {
        if index > 0 {
            sql.push(',');
        }
        sql.push('?');
    }
}

fn escape_like(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn validate_space(space_id: &str) -> Result<(), StoreError> {
    if space_id.trim().is_empty() {
        return Err(invalid_query("an explicit Space is required"));
    }
    if space_id.len() > 200 {
        return Err(invalid_query("Space id exceeds 200 bytes"));
    }
    Ok(())
}

fn validate_limit(limit: usize, maximum: usize, kind: &str) -> Result<(), StoreError> {
    if limit == 0 || limit > maximum {
        return Err(invalid_query(format!(
            "{kind} limit must be between 1 and {maximum}"
        )));
    }
    Ok(())
}

fn non_negative(value: i64, name: &str) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| StoreError::Corrupt(format!("negative {name}")))
}

fn invalid_query(message: impl Into<String>) -> StoreError {
    StoreError::InvalidQuery(message.into())
}
