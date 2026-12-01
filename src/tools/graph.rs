use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde_json::{json, Map, Value};

use crate::mcp::{ToolCallError, ToolContext};
use crate::store::{
    MutationEffect, ObjectQuery, OperationState, RelationshipDirection, RelationshipQuery, Store,
    StoredObject, StoredRelationship,
};

use super::{
    mutation::{commit, now_unix_ms, preview_plan_id, require_object, TOMBSTONE_RETENTION_MS},
    object_payload, optional_string, properties, required_string, tool_error, usize_argument,
    DomainResult,
};

pub(crate) async fn handle(
    store: &Store,
    context: &ToolContext,
    name: &str,
    arguments: &Value,
) -> DomainResult {
    match name {
        "explore_graph" => explore(store, context, arguments).await,
        "get_node_details" => node_details(store, context, arguments).await,
        "entity_search" => entity_search(store, context, arguments).await,
        "find_entity_relations" => entity_relations(store, context, arguments).await,
        "list_communities" => list_communities(store, context, arguments).await,
        "get_community_details" => community_details(store, context, arguments).await,
        "graph_stats" => graph_stats(store, context).await,
        "compute_subgraph_pagerank" => pagerank(store, context, arguments).await,
        "query_shortest_path" => shortest_path(store, context, arguments).await,
        "find_bridge_nodes" => bridge_nodes(store, context, arguments).await,
        "get_wiki_page" => wiki_page(store, context, arguments).await,
        _ => Err(ToolCallError::new(format!(
            "graph domain does not own {name}"
        ))),
    }
}

pub(crate) async fn mutate(
    store: &Store,
    context: &ToolContext,
    name: &str,
    arguments: &Value,
) -> DomainResult {
    match name {
        "entity_delete" => entity_delete(store, context, arguments).await,
        "entity_merge" => entity_merge(store, context, arguments).await,
        "label_delete" => label_delete(store, context, arguments).await,
        "label_merge" => label_merge(store, context, arguments).await,
        _ => Err(ToolCallError::new(format!(
            "graph mutation domain does not own {name}"
        ))),
    }
}

async fn entity_delete(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let entity_id = required_string(arguments, "entity_id")?;
    let entity = require_object(store, context, entity_id, "Entity").await?;
    let dry_run = arguments
        .get("dry_run")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    if dry_run {
        return Ok(json!({
            "entity_id": entity_id,
            "preview": true,
            "effects": ["detach_relationships", "preserve_memories", "delete_entity"]
        }));
    }
    if optional_string(arguments, "confirm_entity_id") != Some(entity_id) {
        return Err(ToolCallError::new(
            "confirm_entity_id must exactly match entity_id",
        ));
    }
    let now = now_unix_ms();
    commit(
        store,
        context,
        "entity_delete",
        arguments,
        entity.edge_id.clone(),
        json!({"deleted_entity_id": entity_id, "preserved_memories": true, "status": "completed"}),
        OperationState::Completed,
        vec![MutationEffect::TombstoneObject {
            edge_id: entity.edge_id,
            retention_until_unix_ms: now.saturating_add(TOMBSTONE_RETENTION_MS),
        }],
        None,
    )
    .await
}

async fn entity_merge(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let source_id = required_string(arguments, "source_entity_id")?;
    let target_id = required_string(arguments, "target_entity_id")?;
    let source = require_object(store, context, source_id, "Entity").await?;
    let target = require_object(store, context, target_id, "Entity").await?;
    if source.edge_id == target.edge_id {
        return Err(ToolCallError::new("source and target entities must differ"));
    }
    let dry_run = arguments
        .get("dry_run")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    if dry_run {
        let relationships = store
            .query_relationships(RelationshipQuery {
                space_id: context.space_id.clone(),
                node_edge_ids: vec![source.edge_id.clone()],
                relation_types: vec![],
                direction: RelationshipDirection::Both,
                limit: 200,
            })
            .await
            .map_err(store_error)?;
        return Ok(json!({
            "source_entity_id": source_id,
            "target_entity_id": target_id,
            "preview": true,
            "relationships_rewired": relationships.len()
        }));
    }
    if optional_string(arguments, "confirm_source_entity_id") != Some(source_id) {
        return Err(ToolCallError::new(
            "confirm_source_entity_id must exactly match source_entity_id",
        ));
    }
    let now = now_unix_ms();
    commit(
        store,
        context,
        "entity_merge",
        arguments,
        source.edge_id.clone(),
        json!({"source_entity_id": source_id, "target_entity_id": target_id, "status": "completed"}),
        OperationState::Completed,
        vec![MutationEffect::MergeObjects {
            source_edge_id: source.edge_id,
            target_edge_id: target.edge_id,
            retention_until_unix_ms: now.saturating_add(TOMBSTONE_RETENTION_MS),
        }],
        None,
    )
    .await
}

async fn label_merge(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let source_id = required_string(arguments, "source_label_id")?;
    let target_id = required_string(arguments, "target_label_id")?;
    let source = require_object(store, context, source_id, "Label").await?;
    let target = require_object(store, context, target_id, "Label").await?;
    if source.edge_id == target.edge_id {
        return Err(ToolCallError::new("source and target labels must differ"));
    }
    let generation = store
        .read_freshness()
        .await
        .map_err(store_error)?
        .store_generation;
    let plan_id = preview_plan_id("label_merge", generation, arguments)?;
    if arguments
        .get("dry_run")
        .and_then(Value::as_bool)
        .unwrap_or(true)
    {
        return Ok(
            json!({"plan_id": plan_id, "preview": true, "source_label_id": source_id, "target_label_id": target_id}),
        );
    }
    if optional_string(arguments, "plan_id") != Some(plan_id.as_str()) {
        return Err(ToolCallError::new(
            "plan_id is required and must match the current preview",
        ));
    }
    let source_name = label_name(&source)?;
    let target_name = label_name(&target)?;
    let now = now_unix_ms();
    commit(
        store,
        context,
        "label_merge",
        arguments,
        source.edge_id.clone(),
        json!({"plan_id": plan_id, "source_label_id": source_id, "target_label_id": target_id, "status": "completed"}),
        OperationState::Completed,
        vec![
            MutationEffect::RenameLabelAssignments { source_label: source_name, target_label: target_name },
            MutationEffect::MergeObjects {
                source_edge_id: source.edge_id,
                target_edge_id: target.edge_id,
                retention_until_unix_ms: now.saturating_add(TOMBSTONE_RETENTION_MS),
            },
        ],
        Some(&plan_id),
    )
    .await
}

async fn label_delete(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let label_id = required_string(arguments, "label_id")?;
    let label = require_object(store, context, label_id, "Label").await?;
    let generation = store
        .read_freshness()
        .await
        .map_err(store_error)?
        .store_generation;
    let plan_id = preview_plan_id("label_delete", generation, arguments)?;
    if arguments
        .get("dry_run")
        .and_then(Value::as_bool)
        .unwrap_or(true)
    {
        return Ok(json!({"label_id": label_id, "plan_id": plan_id, "preview": true}));
    }
    if optional_string(arguments, "plan_id") != Some(plan_id.as_str()) {
        return Err(ToolCallError::new(
            "plan_id is required and must match the current preview",
        ));
    }
    let now = now_unix_ms();
    commit(
        store,
        context,
        "label_delete",
        arguments,
        label.edge_id.clone(),
        json!({"deleted_label_id": label_id, "plan_id": plan_id, "status": "completed"}),
        OperationState::Completed,
        vec![
            MutationEffect::DeleteLabelAssignments {
                label: label_name(&label)?,
            },
            MutationEffect::TombstoneObject {
                edge_id: label.edge_id,
                retention_until_unix_ms: now.saturating_add(TOMBSTONE_RETENTION_MS),
            },
        ],
        Some(&plan_id),
    )
    .await
}

fn label_name(label: &StoredObject) -> Result<String, ToolCallError> {
    properties(&label.canonical)
        .get("canonical_name")
        .or_else(|| properties(&label.canonical).get("name"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| ToolCallError::new("label has no canonical name"))
}

pub(crate) async fn memory_neighbors(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let memory_id = required_string(arguments, "memory_id")?;
    let mut translated = arguments.clone();
    translated
        .as_object_mut()
        .ok_or_else(|| ToolCallError::new("memory_neighbors arguments must be an object"))?
        .insert("memory_ids".to_string(), json!(memory_id));
    explore(store, context, &translated).await
}

pub(crate) async fn evolves_chain(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let memory_id = required_string(arguments, "memory_id")?;
    let Some(start) = store
        .read_object(&context.space_id, memory_id)
        .await
        .map_err(store_error)?
    else {
        return Ok(tool_error(format!("Memory not found: {memory_id}")));
    };
    let max_depth = usize_argument(arguments, "max_depth", 10).clamp(1, 50);
    let (nodes, relationships) = traverse(
        store,
        &context.space_id,
        vec![start.edge_id.clone()],
        vec!["EVOLVES".to_string()],
        max_depth,
        200,
        200,
    )
    .await?;
    let mut chain = nodes.into_values().collect::<Vec<_>>();
    chain.sort_by_key(|object| (object.generation, object.edge_id.clone()));
    let position = chain
        .iter()
        .position(|object| object.edge_id == start.edge_id)
        .unwrap_or_default();
    Ok(json!({
        "memory_id": memory_id,
        "position": position,
        "chain": chain.iter().map(object_payload).collect::<Vec<_>>(),
        "links": relationships.iter().map(relationship_value).collect::<Vec<_>>()
    }))
}

pub(crate) async fn explore(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let ids = required_string(arguments, "memory_ids")?
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .take(25)
        .collect::<Vec<_>>();
    let mut starts = Vec::new();
    for id in ids {
        if let Some(object) = store
            .read_object(&context.space_id, id)
            .await
            .map_err(store_error)?
        {
            starts.push(object.edge_id);
        }
    }
    let depth = usize_argument(arguments, "depth", 1).clamp(1, 3);
    let per_depth = usize_argument(arguments, "limit", 15).clamp(1, 50);
    let edge_types = optional_string(arguments, "edge_types")
        .map(split_csv)
        .unwrap_or_default();
    let max_nodes = depth.saturating_mul(per_depth).clamp(1, 150);
    let (nodes, relationships) = traverse(
        store,
        &context.space_id,
        starts,
        edge_types,
        depth,
        max_nodes,
        per_depth,
    )
    .await?;
    Ok(json!({
        "nodes": nodes.values().map(graph_node).collect::<Vec<_>>(),
        "edges": relationships.iter().filter_map(|relationship| {
            let source = nodes.get(&relationship.from_edge_id)?;
            let target = nodes.get(&relationship.to_edge_id)?;
            Some(graph_edge(relationship, source.public_id(), target.public_id()))
        }).collect::<Vec<_>>()
    }))
}

async fn traverse(
    store: &Store,
    space_id: &str,
    starts: Vec<String>,
    relation_types: Vec<String>,
    per_node_limit: usize,
    depth: usize,
    max_nodes: usize,
) -> Result<(BTreeMap<String, StoredObject>, Vec<StoredRelationship>), ToolCallError> {
    let mut nodes = BTreeMap::new();
    let mut frontier = Vec::new();
    for edge_id in starts {
        if let Some(object) = store
            .read_object(space_id, &edge_id)
            .await
            .map_err(store_error)?
        {
            frontier.push(object.edge_id.clone());
            nodes.insert(object.edge_id.clone(), object);
        }
    }
    let mut relationship_ids = BTreeSet::new();
    let mut relationships = Vec::new();
    for _ in 0..depth {
        if frontier.is_empty() || nodes.len() >= max_nodes {
            break;
        }
        let requested = frontier.len().saturating_mul(per_node_limit).clamp(1, 200);
        let rows = store
            .query_relationships(RelationshipQuery {
                space_id: space_id.to_string(),
                node_edge_ids: frontier.clone(),
                relation_types: relation_types.clone(),
                direction: RelationshipDirection::Both,
                limit: requested,
            })
            .await
            .map_err(store_error)?;
        let mut next = Vec::new();
        for relationship in rows {
            for edge_id in [&relationship.from_edge_id, &relationship.to_edge_id] {
                if !nodes.contains_key(edge_id) && nodes.len() < max_nodes {
                    if let Some(object) = store
                        .read_object(space_id, edge_id)
                        .await
                        .map_err(store_error)?
                    {
                        next.push(object.edge_id.clone());
                        nodes.insert(object.edge_id.clone(), object);
                    }
                }
            }
            if relationship_ids.insert(relationship.relationship_id.clone())
                && relationships.len() < max_nodes
            {
                relationships.push(relationship);
            }
        }
        next.sort();
        next.dedup();
        frontier = next;
    }
    relationships.sort_by(|left, right| left.relationship_id.cmp(&right.relationship_id));
    Ok((nodes, relationships))
}

async fn node_details(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let mut nodes = Vec::new();
    for id in arguments
        .get("node_ids")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        if let Some(object) = store
            .read_object(&context.space_id, id)
            .await
            .map_err(store_error)?
        {
            nodes.push(graph_node(&object));
        }
    }
    Ok(json!({"count": nodes.len(), "nodes": nodes}))
}

async fn entity_search(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let query = optional_string(arguments, "query").map(str::to_string);
    let entity_type = optional_string(arguments, "entity_type");
    let entities = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["Entity".to_string()],
            labels: vec![],
            text: query,
            limit: usize_argument(arguments, "limit", 10).clamp(1, 25),
            offset: 0,
        })
        .await
        .map_err(store_error)?
        .into_iter()
        .filter(|entity| {
            entity_type.is_none_or(|kind| {
                properties(&entity.canonical)
                    .get("entity_type")
                    .and_then(Value::as_str)
                    == Some(kind)
            })
        })
        .map(|entity| object_payload(&entity))
        .collect::<Vec<_>>();
    Ok(json!({"entities": entities, "count": entities.len()}))
}

async fn entity_relations(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let entity_id = required_string(arguments, "entity_id")?;
    let Some(entity) = store
        .read_object(&context.space_id, entity_id)
        .await
        .map_err(store_error)?
    else {
        return Ok(json!({"entity_id": entity_id, "relations": [], "count": 0}));
    };
    let relations = store
        .query_relationships(RelationshipQuery {
            space_id: context.space_id.clone(),
            node_edge_ids: vec![entity.edge_id],
            relation_types: optional_string(arguments, "relation_type")
                .map(|value| vec![value.to_string()])
                .unwrap_or_else(|| vec!["RELATES_TO".to_string()]),
            direction: RelationshipDirection::Both,
            limit: usize_argument(arguments, "limit", 20).clamp(1, 50),
        })
        .await
        .map_err(store_error)?
        .into_iter()
        .map(|relation| relationship_value(&relation))
        .collect::<Vec<_>>();
    Ok(json!({"entity_id": entity_id, "relations": relations, "count": relations.len()}))
}

async fn list_communities(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let communities = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["Community".to_string()],
            labels: vec![],
            text: None,
            limit: usize_argument(arguments, "limit", 20).clamp(1, 50),
            offset: 0,
        })
        .await
        .map_err(store_error)?
        .into_iter()
        .map(|community| object_payload(&community))
        .collect::<Vec<_>>();
    Ok(json!({"communities": communities, "count": communities.len()}))
}

async fn community_details(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let community_id = required_string(arguments, "community_id")?;
    let Some(community) = store
        .read_object(&context.space_id, community_id)
        .await
        .map_err(store_error)?
        .filter(|object| object.object_type == "Community")
    else {
        return Ok(tool_error(format!("Community not found: {community_id}")));
    };
    let relations = store
        .query_relationships(RelationshipQuery {
            space_id: context.space_id.clone(),
            node_edge_ids: vec![community.edge_id.clone()],
            relation_types: vec!["BELONGS_TO".to_string(), "SYNTHESIZED_FROM".to_string()],
            direction: RelationshipDirection::Both,
            limit: usize_argument(arguments, "limit", 20).clamp(1, 50),
        })
        .await
        .map_err(store_error)?;
    let mut members = Vec::new();
    for relation in relations {
        for edge_id in [relation.from_edge_id, relation.to_edge_id] {
            if let Some(object) = store
                .read_object(&context.space_id, &edge_id)
                .await
                .map_err(store_error)?
            {
                if object.object_type != "Community" {
                    members.push(object_payload(&object));
                }
            }
        }
    }
    Ok(json!({"community": object_payload(&community), "members": members}))
}

async fn graph_stats(store: &Store, context: &ToolContext) -> DomainResult {
    let mut counts = BTreeMap::new();
    for (field, kind) in [
        ("memories", "Memory"),
        ("entities", "Entity"),
        ("communities", "Community"),
        ("threads", "Thread"),
        ("labels", "Label"),
    ] {
        let count = store
            .count_objects(&context.space_id, &[kind.to_string()])
            .await
            .map_err(store_error)?;
        counts.insert(field, count);
    }
    serde_json::to_value(counts)
        .map_err(|error| ToolCallError::new(format!("failed to serialize graph counts: {error}")))
}

async fn pagerank(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let mut nodes = BTreeMap::new();
    for id in arguments
        .get("node_ids")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        if let Some(object) = store
            .read_object(&context.space_id, id)
            .await
            .map_err(store_error)?
        {
            nodes.insert(object.edge_id.clone(), object);
        }
    }
    if nodes.is_empty() {
        return Ok(json!({"rankings": []}));
    }
    let relationships = store
        .query_relationships(RelationshipQuery {
            space_id: context.space_id.clone(),
            node_edge_ids: nodes.keys().cloned().collect(),
            relation_types: vec![],
            direction: RelationshipDirection::Both,
            limit: 200,
        })
        .await
        .map_err(store_error)?;
    let damping = 0.85;
    let mut ranks = nodes
        .keys()
        .map(|id| (id.clone(), 1.0 / nodes.len() as f64))
        .collect::<BTreeMap<_, _>>();
    for _ in 0..usize_argument(arguments, "iterations", 20).clamp(5, 50) {
        let mut next = nodes
            .keys()
            .map(|id| (id.clone(), (1.0 - damping) / nodes.len() as f64))
            .collect::<BTreeMap<_, _>>();
        for source in nodes.keys() {
            let neighbors = relationships
                .iter()
                .filter_map(|edge| {
                    if &edge.from_edge_id == source && nodes.contains_key(&edge.to_edge_id) {
                        Some(&edge.to_edge_id)
                    } else if &edge.to_edge_id == source && nodes.contains_key(&edge.from_edge_id) {
                        Some(&edge.from_edge_id)
                    } else {
                        None
                    }
                })
                .collect::<BTreeSet<_>>();
            if neighbors.is_empty() {
                continue;
            }
            let share = damping * ranks[source] / neighbors.len() as f64;
            for neighbor in neighbors {
                if let Some(rank) = next.get_mut(neighbor) {
                    *rank += share;
                }
            }
        }
        ranks = next;
    }
    let mut rankings = ranks
        .into_iter()
        .map(|(edge_id, score)| json!({"node_id": nodes[&edge_id].public_id(), "score": score}))
        .collect::<Vec<_>>();
    rankings.sort_by(|left, right| {
        right["score"]
            .as_f64()
            .partial_cmp(&left["score"].as_f64())
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    Ok(json!({"rankings": rankings}))
}

async fn shortest_path(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let from_id = required_string(arguments, "from_id")?;
    let to_id = required_string(arguments, "to_id")?;
    let from = store
        .read_object(&context.space_id, from_id)
        .await
        .map_err(store_error)?;
    let to = store
        .read_object(&context.space_id, to_id)
        .await
        .map_err(store_error)?;
    let (Some(from), Some(to)) = (from, to) else {
        return Ok(json!({"paths": [], "count": 0}));
    };
    let max_depth = usize_argument(arguments, "max_depth", 10).clamp(2, 20);
    let mut queue = VecDeque::from([(from.edge_id.clone(), vec![from.edge_id.clone()])]);
    let mut best_depth = BTreeMap::from([(from.edge_id.clone(), 0_usize)]);
    let mut paths = Vec::new();
    while let Some((node, path)) = queue.pop_front() {
        if path.len().saturating_sub(1) >= max_depth || paths.len() >= 50 {
            continue;
        }
        let edges = store
            .query_relationships(RelationshipQuery {
                space_id: context.space_id.clone(),
                node_edge_ids: vec![node.clone()],
                relation_types: vec![],
                direction: RelationshipDirection::Both,
                limit: 200,
            })
            .await
            .map_err(store_error)?;
        for edge in edges {
            let neighbor = if edge.from_edge_id == node {
                edge.to_edge_id
            } else {
                edge.from_edge_id
            };
            if path.contains(&neighbor) {
                continue;
            }
            let mut candidate = path.clone();
            candidate.push(neighbor.clone());
            if neighbor == to.edge_id {
                paths.push(candidate);
                continue;
            }
            let depth = candidate.len() - 1;
            if best_depth
                .get(&neighbor)
                .is_none_or(|known| depth <= *known)
            {
                best_depth.insert(neighbor.clone(), depth);
                queue.push_back((neighbor, candidate));
            }
        }
    }
    let shortest = paths.iter().map(Vec::len).min();
    let paths = paths
        .into_iter()
        .filter(|path| Some(path.len()) == shortest)
        .collect::<Vec<_>>();
    let mut resolved = Vec::new();
    for path in paths {
        let mut ids = Vec::new();
        for edge_id in path {
            if let Some(object) = store
                .read_object(&context.space_id, &edge_id)
                .await
                .map_err(store_error)?
            {
                ids.push(object.public_id().to_string());
            }
        }
        resolved.push(ids);
    }
    Ok(json!({"count": resolved.len(), "paths": resolved}))
}

async fn bridge_nodes(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let limit = usize_argument(arguments, "limit", 10).clamp(1, 30);
    let entities = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["Entity".to_string()],
            labels: vec![],
            text: None,
            limit: 200,
            offset: 0,
        })
        .await
        .map_err(store_error)?;
    let mut bridges = Vec::new();
    for entity in entities {
        let edges = store
            .query_relationships(RelationshipQuery {
                space_id: context.space_id.clone(),
                node_edge_ids: vec![entity.edge_id.clone()],
                relation_types: vec!["BELONGS_TO".to_string(), "RELATES_TO".to_string()],
                direction: RelationshipDirection::Both,
                limit: 200,
            })
            .await
            .map_err(store_error)?;
        let connected = edges
            .iter()
            .map(|edge| {
                if edge.from_edge_id == entity.edge_id {
                    &edge.to_edge_id
                } else {
                    &edge.from_edge_id
                }
            })
            .collect::<BTreeSet<_>>();
        if connected.len() >= 2 {
            bridges.push(json!({
                "entity": object_payload(&entity),
                "bridge_score": connected.len()
            }));
        }
        if bridges.len() == limit {
            break;
        }
    }
    Ok(json!({"bridges": bridges, "count": bridges.len()}))
}

async fn wiki_page(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let kind = required_string(arguments, "kind")?;
    let reference = required_string(arguments, "id_or_name")?;
    let object_type = match kind {
        "entity" => "Entity",
        "crystal" => "Memory",
        "topic" => "Community",
        _ => return Ok(tool_error(format!("Unknown wiki kind: {kind}"))),
    };
    let direct = store
        .read_object(&context.space_id, reference)
        .await
        .map_err(store_error)?;
    let object = if direct
        .as_ref()
        .is_some_and(|object| object.object_type == object_type)
    {
        direct
    } else {
        store
            .query_objects(ObjectQuery {
                space_id: context.space_id.clone(),
                object_types: vec![object_type.to_string()],
                labels: vec![],
                text: Some(reference.to_string()),
                limit: 1,
                offset: 0,
            })
            .await
            .map_err(store_error)?
            .into_iter()
            .next()
    };
    let Some(object) = object else {
        return Ok(tool_error(format!("Wiki page not found: {reference}")));
    };
    let value = properties(&object.canonical);
    let title = value
        .get("name")
        .or_else(|| value.get("title"))
        .and_then(Value::as_str)
        .unwrap_or(reference);
    let body = value
        .get("description")
        .or_else(|| value.get("content"))
        .or_else(|| value.get("ai_summary"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    Ok(
        json!({"kind": kind, "id": object.public_id(), "markdown": format!("# {title}\n\n{body}\n")}),
    )
}

fn graph_node(object: &StoredObject) -> Value {
    let mut payload = object_payload(object);
    if let Some(payload) = payload.as_object_mut() {
        payload.insert("node_id".to_string(), json!(object.public_id()));
        payload.insert("node_type".to_string(), json!(object.object_type));
    }
    payload
}

fn graph_edge(relationship: &StoredRelationship, source_id: &str, target_id: &str) -> Value {
    let mut payload = relationship_value(relationship);
    if let Some(payload) = payload.as_object_mut() {
        payload.insert("source_id".to_string(), json!(source_id));
        payload.insert("target_id".to_string(), json!(target_id));
    }
    payload
}

fn relationship_value(relationship: &StoredRelationship) -> Value {
    let mut payload = match &relationship.canonical {
        Value::Object(value) => value.clone(),
        value => Map::from_iter([("value".to_string(), value.clone())]),
    };
    payload.entry("id".to_string()).or_insert_with(|| {
        json!(relationship
            .remote_id
            .as_deref()
            .unwrap_or(&relationship.relationship_id))
    });
    payload
        .entry("relation_type".to_string())
        .or_insert_with(|| json!(relationship.relation_type));
    Value::Object(payload)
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
