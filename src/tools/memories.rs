use serde_json::{json, Value};

use crate::contract::sha256_hex;
use crate::mcp::{ToolCallError, ToolContext};
use crate::store::{
    MutationEffect, ObjectQuery, OperationState, RelationshipDirection, RelationshipQuery,
    RelationshipWrite, SearchQuery, Store,
};

use super::{
    graph,
    mutation::{
        commit, deterministic_id, new_id, now_unix_ms, object_write, patched_canonical,
        preview_plan_id, require_object, TOMBSTONE_RETENTION_MS,
    },
    object_payload, optional_string, preview, properties, required_string, retrieval,
    strings_argument, tool_error, usize_argument, AiProvider, AiRequest, DomainResult,
};

pub(crate) fn validate_write_intent(arguments: &Value) -> Result<(), ToolCallError> {
    if arguments
        .pointer("/write_intent/kind")
        .and_then(Value::as_str)
        == Some("source_derived")
    {
        return Err(ToolCallError::new(
            "source-derived writes require authoritative server assessment; call the owner directly",
        ));
    }
    Ok(())
}

pub(crate) async fn handle(
    store: &Store,
    context: &ToolContext,
    name: &str,
    arguments: &Value,
) -> DomainResult {
    match name {
        "memory_search" => memory_search(store, context, arguments).await,
        "get_memory_by_id" => get_memory(store, context, arguments).await,
        "list_memory_labels" => list_labels(store, context).await,
        "list_crystals" => list_crystals(store, context, arguments).await,
        "query_by_labels" => query_by_labels(store, context, arguments).await,
        "memory_relation_list" => relation_list(store, context, arguments).await,
        "memory_neighbors" => graph::memory_neighbors(store, context, arguments).await,
        "memory_evolves_chain" => graph::evolves_chain(store, context, arguments).await,
        "memory_relation_suggest" => relation_suggest(store, context, arguments).await,
        "check_claims" => check_claims(store, context, arguments).await,
        _ => Err(ToolCallError::new(format!(
            "memory domain does not own {name}"
        ))),
    }
}

pub(crate) async fn mutate(
    store: &Store,
    ai: &dyn AiProvider,
    context: &ToolContext,
    name: &str,
    arguments: &Value,
) -> DomainResult {
    match name {
        "memory_add" => add(store, ai, context, arguments).await,
        "memory_update" => update(store, context, arguments).await,
        "memory_delete" => delete(store, context, arguments).await,
        "memory_relation_add" => relation_add(store, context, arguments).await,
        "memory_relation_update" => relation_update(store, context, arguments).await,
        "memory_relation_delete" => relation_delete(store, context, arguments).await,
        "memory_supersede" => supersede(store, context, arguments).await,
        "memory_evolves_revise" => evolves_revise(store, context, arguments).await,
        _ => Err(ToolCallError::new(format!(
            "memory mutation domain does not own {name}"
        ))),
    }
}

async fn add(
    store: &Store,
    _ai: &dyn AiProvider,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let content = required_string(arguments, "content")?;
    let provisional = optional_string(arguments, "unit_type").is_none();
    let unit_type = optional_string(arguments, "unit_type")
        .map(validate_unit_type)
        .transpose()?
        .unwrap_or("context")
        .to_string();
    let memory_id = optional_string(arguments, "id")
        .map(str::to_string)
        .unwrap_or_else(|| new_id("memory"));
    let labels = optional_string(arguments, "labels")
        .map(split_csv)
        .unwrap_or_default();
    let now = now_unix_ms();
    let canonical = json!({
        "claim_status": arguments.get("claim_status").cloned().unwrap_or(Value::Null),
        "content": content,
        "event_end": arguments.get("event_end").cloned().unwrap_or(Value::Null),
        "event_start": arguments.get("event_start").cloned().unwrap_or(Value::Null),
        "id": memory_id,
        "importance": arguments.get("importance").cloned().unwrap_or(json!(0.5)),
        "is_latest": true,
        "labels": labels,
        "source": arguments.get("source").cloned().unwrap_or_else(|| json!(context.source_app)),
        "source_grounding": arguments.get("source_grounding").cloned().unwrap_or(Value::Null),
        "space_id": context.space_id,
        "temporal_context": arguments.get("temporal_context").cloned().unwrap_or(Value::Null),
        "title": arguments.get("title").cloned().unwrap_or(Value::Null),
        "type": "Memory",
        "unit_type": unit_type,
    });
    let mut effects = vec![MutationEffect::PutObject(object_write(
        &memory_id,
        "Memory",
        canonical,
        labels.clone(),
        Some(now),
        optional_string(arguments, "event_start").map(str::to_string),
    ))];
    if provisional {
        effects.push(MutationEffect::PutMemoryClassification {
            memory_id: memory_id.clone(),
            fallback_unit_type: unit_type.clone(),
            source_digest: sha256_hex(content.as_bytes()),
            now_unix_ms: now,
        });
    }
    effects.extend(label_effects(store, context, &memory_id, &labels).await?);
    if let Some(previous_id) = optional_string(arguments, "evolves_from_id") {
        let relation = optional_string(arguments, "evolves_relation").ok_or_else(|| {
            ToolCallError::new("evolves_relation is required with evolves_from_id")
        })?;
        let previous = require_object(store, context, previous_id, "Memory").await?;
        effects.push(evolution_effect(&previous.edge_id, &memory_id, relation));
    } else if optional_string(arguments, "evolves_relation").is_some() {
        return Err(ToolCallError::new(
            "evolves_from_id is required with evolves_relation",
        ));
    }
    let stable_key = optional_string(arguments, "id");
    commit(
        store,
        context,
        "memory_add",
        arguments,
        memory_id.clone(),
        json!({
            "classification": if provisional {
                json!({"fallback_unit_type": unit_type, "status": "pending"})
            } else {
                json!({"status": "explicit", "unit_type": unit_type})
            },
            "memory_id": memory_id,
            "status": "completed"
        }),
        OperationState::Completed,
        effects,
        stable_key,
    )
    .await
}

async fn update(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let memory_id = required_string(arguments, "memory_id")?;
    let memory = require_object(store, context, memory_id, "Memory").await?;
    let mut canonical = properties(&memory.canonical)
        .as_object()
        .cloned()
        .ok_or_else(|| ToolCallError::new("memory payload is not an object"))?;
    for field in [
        "claim_status",
        "content",
        "importance",
        "review_status",
        "source",
        "source_grounding",
        "title",
        "unit_type",
    ] {
        if let Some(value) = arguments.get(field).filter(|value| !value.is_null()) {
            if field == "unit_type" {
                let unit_type = value
                    .as_str()
                    .ok_or_else(|| ToolCallError::new("unit_type must be a string"))?;
                validate_unit_type(unit_type)?;
            }
            canonical.insert(field.to_string(), value.clone());
        }
    }
    if let Some(value) = arguments.get("space_id").filter(|value| !value.is_null()) {
        if value.as_str() != Some(context.space_id.as_str()) {
            return Err(ToolCallError::new(
                "moving a memory across Spaces is not allowed through this session",
            ));
        }
    }
    let labels = optional_string(arguments, "labels")
        .map(split_csv)
        .unwrap_or_else(|| canonical_labels(&memory.canonical));
    canonical.insert("labels".to_string(), json!(labels));
    let now = now_unix_ms();
    let mut effects = vec![MutationEffect::PutObject(object_write(
        &memory.edge_id,
        "Memory",
        Value::Object(canonical),
        labels.clone(),
        memory.recorded_at_unix_ms,
        memory.event_start.clone(),
    ))];
    effects.extend(label_effects(store, context, &memory.edge_id, &labels).await?);
    if let Some(unit_type) = optional_string(arguments, "unit_type") {
        effects.push(MutationEffect::ConfirmMemoryClassification {
            memory_id: memory.edge_id.clone(),
            unit_type: unit_type.to_string(),
            now_unix_ms: now,
        });
    }
    commit(
        store,
        context,
        "memory_update",
        arguments,
        memory.edge_id,
        json!({"memory_id": memory_id, "status": "completed", "updated_at_unix_ms": now}),
        OperationState::Completed,
        effects,
        None,
    )
    .await
}

async fn delete(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let mut ids = strings_argument(arguments, "memory_ids");
    if let Some(id) = optional_string(arguments, "memory_id") {
        ids.push(id.to_string());
    }
    ids.sort();
    ids.dedup();
    if ids.is_empty() {
        return Err(ToolCallError::new(
            "memory_id or memory_ids must contain at least one id",
        ));
    }
    let now = now_unix_ms();
    let mut effects = Vec::new();
    let mut subject = None;
    for id in &ids {
        let memory = require_object(store, context, id, "Memory").await?;
        subject.get_or_insert_with(|| memory.edge_id.clone());
        effects.push(MutationEffect::TombstoneObject {
            edge_id: memory.edge_id,
            retention_until_unix_ms: now.saturating_add(TOMBSTONE_RETENTION_MS),
        });
    }
    commit(
        store,
        context,
        "memory_delete",
        arguments,
        subject.expect("non-empty memory delete has a subject"),
        json!({"deleted_memory_ids": ids, "status": "completed"}),
        OperationState::Completed,
        effects,
        None,
    )
    .await
}

async fn relation_add(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let source_id = required_string(arguments, "source_memory_id")?;
    let target_id = required_string(arguments, "target_memory_id")?;
    let relation_type = required_string(arguments, "relation_type")?;
    let source = require_object(store, context, source_id, "Memory").await?;
    let target = require_object(store, context, target_id, "Memory").await?;
    let relation_id = new_id("relation");
    let canonical = json!({
        "bidirectional": arguments.get("bidirectional").cloned().unwrap_or(json!(false)),
        "confidence": arguments.get("confidence").cloned().unwrap_or(json!(1.0)),
        "id": relation_id,
        "reason": arguments.get("reason").cloned().unwrap_or(Value::Null),
        "relation_type": relation_type,
        "source_memory_id": source_id,
        "start_id": source_id,
        "status": arguments.get("status").cloned().unwrap_or(json!("active")),
        "strength": arguments.get("strength").cloned().unwrap_or(json!(1.0)),
        "target_memory_id": target_id,
        "end_id": target_id,
        "type": "MEMORY_RELATES_TO"
    });
    commit(
        store,
        context,
        "memory_relation_add",
        arguments,
        source.edge_id.clone(),
        json!({"relation_id": relation_id, "status": "completed"}),
        OperationState::Completed,
        vec![MutationEffect::PutRelationship(RelationshipWrite {
            relationship_id: relation_id,
            from_edge_id: source.edge_id,
            to_edge_id: target.edge_id,
            relation_type: "MEMORY_RELATES_TO".to_string(),
            canonical,
        })],
        None,
    )
    .await
}

async fn relation_update(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let relation_id = required_string(arguments, "relation_id")?;
    let relation = store
        .read_relationship(&context.space_id, relation_id)
        .await
        .map_err(store_error)?
        .filter(|relation| relation.relation_type == "MEMORY_RELATES_TO")
        .ok_or_else(|| ToolCallError::new(format!("relation {relation_id} does not exist")))?;
    let mut canonical = properties(&relation.canonical)
        .as_object()
        .cloned()
        .unwrap_or_default();
    for field in [
        "confidence",
        "reason",
        "relation_type",
        "status",
        "strength",
    ] {
        if let Some(value) = arguments.get(field).filter(|value| !value.is_null()) {
            canonical.insert(field.to_string(), value.clone());
        }
    }
    commit(
        store,
        context,
        "memory_relation_update",
        arguments,
        relation.from_edge_id.clone(),
        json!({"relation_id": relation_id, "status": "completed"}),
        OperationState::Completed,
        vec![MutationEffect::PutRelationship(RelationshipWrite {
            relationship_id: relation.relationship_id,
            from_edge_id: relation.from_edge_id,
            to_edge_id: relation.to_edge_id,
            relation_type: relation.relation_type,
            canonical: Value::Object(canonical),
        })],
        None,
    )
    .await
}

async fn relation_delete(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let relation_id = required_string(arguments, "relation_id")?;
    let relation = store
        .read_relationship(&context.space_id, relation_id)
        .await
        .map_err(store_error)?
        .filter(|relation| relation.relation_type == "MEMORY_RELATES_TO")
        .ok_or_else(|| ToolCallError::new(format!("relation {relation_id} does not exist")))?;
    commit(
        store,
        context,
        "memory_relation_delete",
        arguments,
        relation.from_edge_id,
        json!({"relation_id": relation_id, "deleted": true, "status": "completed"}),
        OperationState::Completed,
        vec![MutationEffect::DeleteRelationship {
            relationship_id: relation_id.to_string(),
        }],
        None,
    )
    .await
}

async fn supersede(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let old_id = required_string(arguments, "old_memory_id")?;
    let new_id_value = required_string(arguments, "new_memory_id")?;
    if old_id == new_id_value {
        return Err(ToolCallError::new("old and new memory ids must differ"));
    }
    let old = require_object(store, context, old_id, "Memory").await?;
    let new = require_object(store, context, new_id_value, "Memory").await?;
    let relation = evolution_effect(&old.edge_id, &new.edge_id, "replaces");
    let old_labels = canonical_labels(&old.canonical);
    let new_labels = canonical_labels(&new.canonical);
    let mut effects = vec![
        MutationEffect::PutObject(object_write(
            &old.edge_id,
            "Memory",
            patched_canonical(&old, &[("is_latest", json!(false))]),
            old_labels.clone(),
            old.recorded_at_unix_ms,
            old.event_start.clone(),
        )),
        MutationEffect::PutObject(object_write(
            &new.edge_id,
            "Memory",
            patched_canonical(&new, &[("is_latest", json!(true))]),
            new_labels.clone(),
            new.recorded_at_unix_ms,
            new.event_start.clone(),
        )),
    ];
    effects.extend(label_effects(store, context, &old.edge_id, &old_labels).await?);
    effects.extend(label_effects(store, context, &new.edge_id, &new_labels).await?);
    effects.push(relation);
    commit(
        store,
        context,
        "memory_supersede",
        arguments,
        old.edge_id.clone(),
        json!({"old_memory_id": old_id, "new_memory_id": new_id_value, "status": "completed"}),
        OperationState::Completed,
        effects,
        Some(&format!("{old_id}:{new_id_value}")),
    )
    .await
}

async fn evolves_revise(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let ids = strings_argument(arguments, "memory_ids");
    if ids.len() != 2 || ids[0] == ids[1] {
        return Err(ToolCallError::new(
            "memory_ids must contain exactly two distinct ids",
        ));
    }
    let first = require_object(store, context, &ids[0], "Memory").await?;
    let second = require_object(store, context, &ids[1], "Memory").await?;
    let generation = store
        .read_freshness()
        .await
        .map_err(store_error)?
        .store_generation;
    let plan_id = preview_plan_id("memory_evolves_revise", generation, arguments)?;
    if arguments
        .get("dry_run")
        .and_then(Value::as_bool)
        .unwrap_or(true)
    {
        return Ok(json!({
            "decision": arguments["decision"],
            "memory_ids": ids,
            "plan_id": plan_id,
            "preview": true,
            "store_generation": generation
        }));
    }
    if optional_string(arguments, "plan_id") != Some(plan_id.as_str()) {
        return Err(ToolCallError::new(
            "plan_id is required and must match the current preview",
        ));
    }
    let decision = required_string(arguments, "decision")?;
    let mut effects = Vec::new();
    match decision {
        "keep_memory" => {
            let authoritative = required_string(arguments, "authoritative_memory_id")?;
            if !ids.iter().any(|id| id == authoritative) {
                return Err(ToolCallError::new(
                    "authoritative_memory_id must be one of memory_ids",
                ));
            }
            let (older, newer) = if first.public_id() == authoritative {
                (&second, &first)
            } else {
                (&first, &second)
            };
            effects.push(evolution_effect(&older.edge_id, &newer.edge_id, "replaces"));
        }
        "keep_both_linked" => {
            let relation = required_string(arguments, "keep_both_relation")?;
            effects.push(MutationEffect::PutRelationship(RelationshipWrite {
                relationship_id: deterministic_id("relation", &[&ids[0], &ids[1], relation]),
                from_edge_id: first.edge_id.clone(),
                to_edge_id: second.edge_id.clone(),
                relation_type: "MEMORY_RELATES_TO".to_string(),
                canonical: json!({
                    "relation_type": relation,
                    "source_memory_id": ids[0],
                    "target_memory_id": ids[1],
                    "type": "MEMORY_RELATES_TO"
                }),
            }));
        }
        "mark_unrelated" => {
            for node in [&first, &second] {
                let relations = store
                    .query_relationships(RelationshipQuery {
                        space_id: context.space_id.clone(),
                        node_edge_ids: vec![node.edge_id.clone()],
                        relation_types: vec!["EVOLVES".to_string()],
                        direction: RelationshipDirection::Both,
                        limit: 200,
                    })
                    .await
                    .map_err(store_error)?;
                for relation in relations {
                    if [first.edge_id.as_str(), second.edge_id.as_str()]
                        .contains(&relation.from_edge_id.as_str())
                        && [first.edge_id.as_str(), second.edge_id.as_str()]
                            .contains(&relation.to_edge_id.as_str())
                    {
                        effects.push(MutationEffect::DeleteRelationship {
                            relationship_id: relation.relationship_id,
                        });
                    }
                }
            }
            effects.sort_by(|left, right| format!("{left:?}").cmp(&format!("{right:?}")));
            effects.dedup();
            if effects.is_empty() {
                effects.push(MutationEffect::PutObject(object_write(
                    &first.edge_id,
                    "Memory",
                    first.canonical.clone(),
                    canonical_labels(&first.canonical),
                    first.recorded_at_unix_ms,
                    first.event_start.clone(),
                )));
            }
        }
        _ => return Err(ToolCallError::new("unsupported evolves decision")),
    }
    commit(
        store,
        context,
        "memory_evolves_revise",
        arguments,
        first.edge_id,
        json!({"decision": decision, "memory_ids": ids, "plan_id": plan_id, "status": "completed"}),
        OperationState::Completed,
        effects,
        Some(&plan_id),
    )
    .await
}

async fn label_effects(
    store: &Store,
    context: &ToolContext,
    memory_edge_id: &str,
    labels: &[String],
) -> Result<Vec<MutationEffect>, ToolCallError> {
    let existing = store
        .label_edge_ids(&context.space_id, labels)
        .await
        .map_err(|error| ToolCallError::new(error.to_string()))?;
    let mut effects = Vec::new();
    for label in labels {
        let label_id = existing
            .get(label)
            .cloned()
            .unwrap_or_else(|| deterministic_id("label", &[&context.space_id, label]));
        if !existing.contains_key(label) {
            effects.push(MutationEffect::PutObject(object_write(
                &label_id,
                "Label",
                json!({"canonical_name": label, "id": label_id, "name": label}),
                vec![],
                None,
                None,
            )));
        }
        effects.push(MutationEffect::PutRelationship(RelationshipWrite {
            relationship_id: deterministic_id(
                "relation",
                &[memory_edge_id, &label_id, "HAS_LABEL"],
            ),
            from_edge_id: memory_edge_id.to_string(),
            to_edge_id: label_id,
            relation_type: "HAS_LABEL".to_string(),
            canonical: json!({"type": "HAS_LABEL"}),
        }));
    }
    Ok(effects)
}

fn evolution_effect(old_edge_id: &str, new_edge_id: &str, relation: &str) -> MutationEffect {
    MutationEffect::PutRelationship(RelationshipWrite {
        relationship_id: deterministic_id("relation", &[old_edge_id, new_edge_id, "EVOLVES"]),
        from_edge_id: old_edge_id.to_string(),
        to_edge_id: new_edge_id.to_string(),
        relation_type: "EVOLVES".to_string(),
        canonical: json!({
            "content_relation": relation,
            "end_id": new_edge_id,
            "start_id": old_edge_id,
            "type": "EVOLVES"
        }),
    })
}

fn canonical_labels(value: &Value) -> Vec<String> {
    properties(value)
        .get("labels")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect()
}

fn validate_unit_type(value: &str) -> Result<&str, ToolCallError> {
    if matches!(
        value,
        "fact"
            | "preference"
            | "decision"
            | "plan"
            | "procedure"
            | "learning"
            | "context"
            | "event"
    ) {
        Ok(value)
    } else {
        Err(ToolCallError::new(format!(
            "invalid memory unit_type {value}"
        )))
    }
}

async fn memory_search(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let compiled = retrieval::compile_memory_retrieval(context, arguments);
    let page = store
        .memory_search(compiled.query.clone())
        .await
        .map_err(store_error)?;
    let mut payloads = Vec::new();
    for result in &page.results {
        let value = properties(&result.canonical);
        let classification = store
            .memory_classification(&context.space_id, &result.edge_id)
            .await
            .map_err(store_error)?
            .map(serde_json::to_value)
            .transpose()
            .map_err(|error| ToolCallError::new(error.to_string()))?
            .unwrap_or(Value::Null);
        payloads.push(json!({
            "memory_id": result.public_id,
            "reference_uri": format!("nowledgemem://memory/{}", result.public_id),
            "title": result.title,
            "content_preview": preview(&result.content, 700),
            "labels": result.labels,
            "unit_type": value.get("unit_type").cloned().unwrap_or(Value::Null),
            "temporal_context": value.get("temporal_context").cloned().unwrap_or(Value::Null),
            "importance": value.get("importance").cloned().unwrap_or(json!(0.5)),
            "event_start": value.get("event_start").cloned().unwrap_or(Value::Null),
            "created_at": value.get("created_at").cloned().unwrap_or(Value::Null),
            "relevance": result.relevance,
            "canonical_digest": result.canonical_digest,
            "classification": classification,
        }));
    }
    let payload = json!({
        "results": payloads,
        "total": payloads.len(),
        "query": compiled.query.query.clone().unwrap_or_default(),
        "retrieval_mode": "local_bm25",
        "retrieval_space_ids": [context.space_id.clone()],
        "result_policy": {
            "content": "bounded_preview",
            "preview_chars": 700,
            "read_full_content": "Use get_memory_by_id(memory_id) or read the reference_uri resource only for memories you actually need."
        }
    });
    Ok(retrieval::memory_result(payload, &compiled, &page))
}

async fn get_memory(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let memory_id = required_string(arguments, "memory_id")?;
    let Some(object) = store
        .read_object(&context.space_id, memory_id)
        .await
        .map_err(store_error)?
        .filter(|object| object.object_type == "Memory")
    else {
        return Ok(tool_error(format!(
            "Memory not found: {memory_id}. Check the ID is correct \u{2014} use QueryMemories to search if needed."
        )));
    };
    let mut payload = object_payload(&object);
    if let Some(payload) = payload.as_object_mut() {
        payload.insert("memory_id".to_string(), json!(object.public_id()));
        payload.insert(
            "canonical_digest".to_string(),
            json!(object.canonical_digest),
        );
        if let Some(classification) = store
            .memory_classification(&context.space_id, &object.edge_id)
            .await
            .map_err(store_error)?
        {
            payload.insert(
                "classification".to_string(),
                serde_json::to_value(classification)
                    .map_err(|error| ToolCallError::new(error.to_string()))?,
            );
        }
    }
    Ok(payload)
}

async fn list_labels(store: &Store, context: &ToolContext) -> DomainResult {
    let labels = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["Label".to_string()],
            labels: vec![],
            text: None,
            limit: 200,
            offset: 0,
        })
        .await
        .map_err(store_error)?;
    let mut payloads = Vec::new();
    for label in labels {
        let count = store
            .query_relationships(RelationshipQuery {
                space_id: context.space_id.clone(),
                node_edge_ids: vec![label.edge_id.clone()],
                relation_types: vec!["HAS_LABEL".to_string()],
                direction: RelationshipDirection::Inbound,
                limit: 200,
            })
            .await
            .map_err(store_error)?
            .len();
        let value = properties(&label.canonical);
        payloads.push(json!({
            "id": label.public_id(),
            "name": value.get("canonical_name").or_else(|| value.get("name")),
            "count": count,
        }));
    }
    Ok(json!({"labels": payloads, "count": payloads.len()}))
}

async fn list_crystals(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let limit = usize_argument(arguments, "limit", 20).clamp(1, 100);
    let offset = usize_argument(arguments, "offset", 0);
    let (objects, count) = store
        .crystal_inventory(&context.space_id, limit, offset)
        .await
        .map_err(store_error)?;
    let crystals = objects.iter().map(object_payload).collect::<Vec<_>>();
    Ok(json!({"crystals": crystals, "count": count, "offset": offset}))
}

async fn query_by_labels(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let labels = strings_argument(arguments, "labels");
    let types = match optional_string(arguments, "node_type") {
        Some("memory") => vec!["Memory".to_string()],
        Some("entity") => vec!["Entity".to_string()],
        Some("source") => vec!["Source".to_string()],
        _ => vec![
            "Memory".to_string(),
            "Entity".to_string(),
            "Source".to_string(),
        ],
    };
    let nodes = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: types,
            labels,
            text: None,
            limit: usize_argument(arguments, "limit", 20).clamp(1, 50),
            offset: 0,
        })
        .await
        .map_err(store_error)?
        .into_iter()
        .map(|object| object_payload(&object))
        .collect::<Vec<_>>();
    Ok(json!({"count": nodes.len(), "nodes": nodes}))
}

async fn relation_list(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let memory_id = required_string(arguments, "memory_id")?;
    let Some(memory) = store
        .read_object(&context.space_id, memory_id)
        .await
        .map_err(store_error)?
    else {
        return Ok(json!({"memory_id": memory_id, "relations": [], "count": 0}));
    };
    let direction = match optional_string(arguments, "direction").unwrap_or("both") {
        "in" => RelationshipDirection::Inbound,
        "out" => RelationshipDirection::Outbound,
        _ => RelationshipDirection::Both,
    };
    let mut relation_types = optional_string(arguments, "relation_types")
        .map(split_csv)
        .unwrap_or_else(|| vec!["MEMORY_RELATES_TO".to_string()]);
    if !relation_types
        .iter()
        .any(|kind| kind == "MEMORY_RELATES_TO")
    {
        relation_types.push("MEMORY_RELATES_TO".to_string());
    }
    let relations = store
        .query_relationships(RelationshipQuery {
            space_id: context.space_id.clone(),
            node_edge_ids: vec![memory.edge_id],
            relation_types,
            direction,
            limit: usize_argument(arguments, "limit", 50).clamp(1, 200),
        })
        .await
        .map_err(store_error)?
        .into_iter()
        .map(|relation| relation.canonical)
        .collect::<Vec<_>>();
    Ok(json!({"memory_id": memory_id, "relations": relations, "count": relations.len()}))
}

async fn relation_suggest(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let source_id = required_string(arguments, "source_memory_id")?;
    let target_id = required_string(arguments, "target_memory_id")?;
    let source = store
        .read_object(&context.space_id, source_id)
        .await
        .map_err(store_error)?;
    let target = store
        .read_object(&context.space_id, target_id)
        .await
        .map_err(store_error)?;
    if source.is_none() || target.is_none() {
        return Ok(tool_error("Both source and target memories must exist"));
    }
    Ok(json!({
        "status": "dependency_error",
        "source_memory_id": source_id,
        "target_memory_id": target_id,
        "error": "edge model provider is not configured for memory_relation_suggest"
    }))
}

pub(crate) async fn relation_suggest_with_provider(
    store: &Store,
    ai: &dyn AiProvider,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let source_id = required_string(arguments, "source_memory_id")?;
    let target_id = required_string(arguments, "target_memory_id")?;
    let source = require_object(store, context, source_id, "Memory").await?;
    let target = require_object(store, context, target_id, "Memory").await?;
    let output = ai
        .infer(AiRequest {
            operation: "memory_relation_suggest".to_string(),
            instruction: "Suggest a semantic relation. Return JSON with relation_type, confidence, and reason."
                .to_string(),
            input: json!({
                "source": {
                    "id": source_id,
                    "content": properties(&source.canonical).get("content")
                },
                "target": {
                    "id": target_id,
                    "content": properties(&target.canonical).get("content")
                }
            }),
            max_output_tokens: 256,
        })
        .await
        .map_err(|error| ToolCallError::new(format!("model provider dependency: {error}")))?;
    let relation_type = output
        .get("relation_type")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| ToolCallError::new("model provider output has no relation_type"))?;
    Ok(json!({
        "confidence": output.get("confidence").cloned().unwrap_or(json!(0.5)),
        "reason": output.get("reason").cloned().unwrap_or(Value::Null),
        "relation_type": relation_type,
        "source_memory_id": source_id,
        "target_memory_id": target_id
    }))
}

async fn check_claims(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let text = required_string(arguments, "text")?;
    let claims = text
        .split(['.', '!', '?'])
        .map(str::trim)
        .filter(|claim| !claim.is_empty())
        .take(50)
        .collect::<Vec<_>>();
    let mut results = Vec::new();
    for claim in claims {
        let matches = store
            .memory_search(SearchQuery {
                query: Some(claim.chars().take(500).collect()),
                space_id: context.space_id.clone(),
                labels: vec![],
                unit_types: vec![],
                temporal_contexts: vec![],
                metadata_filters: Default::default(),
                recorded_from_unix_ms: None,
                recorded_to_unix_ms: None,
                event_start_from: None,
                event_start_to: None,
                confidence_threshold: 0.0,
                limit: 3,
            })
            .await
            .map_err(store_error)?;
        results.push(json!({
            "claim": claim,
            "status": if matches.results.is_empty() { "unverified" } else { "supported" },
            "memory_ids": matches.results.into_iter().map(|item| item.edge_id).collect::<Vec<_>>()
        }));
    }
    Ok(json!({"claims": results, "count": results.len()}))
}

fn split_csv(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect()
}

fn store_error(error: impl ToString) -> ToolCallError {
    ToolCallError::new(error.to_string())
}
