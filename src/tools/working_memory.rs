use serde_json::{json, Value};

use crate::mcp::{ToolCallError, ToolContext};
use crate::store::{
    MutationEffect, ObjectQuery, OperationState, OperationTransition, Store, StoredObject,
};

use super::{
    inherit_local_metadata, library, local_result,
    mutation::{
        commit, deterministic_id, intent_id, new_id, now_unix_ms, object_write,
        parse_rfc3339_millis, patched_canonical, preview_plan_id, require_object,
        TOMBSTONE_RETENTION_MS,
    },
    object_payload, ontology, optional_string, properties, required_string, retrieval, skills,
    tool_error, usize_argument, AiError, AiProvider, AiRequest, DomainResult,
};

pub(crate) async fn handle(
    store: &Store,
    context: &ToolContext,
    name: &str,
    arguments: &Value,
) -> DomainResult {
    match name {
        "read_working_memory" => read_working_memory(store, context, arguments).await,
        "read_context_bundle" => context_bundle(store, context, arguments).await,
        "list_spaces" => list_spaces(store, context).await,
        "get_space_profile" => space_profile(store, context, arguments).await,
        "list_timeline_reviews" => timeline_reviews(store, context, arguments).await,
        _ => Err(ToolCallError::new(format!(
            "context domain does not own {name}"
        ))),
    }
}

pub(crate) async fn mutate(
    store: &Store,
    context: &ToolContext,
    ai: &dyn AiProvider,
    name: &str,
    arguments: &Value,
) -> DomainResult {
    match name {
        "mem_fs" => mutate_mem_fs(store, context, arguments).await,
        "schedule_follow_up" => schedule_follow_up(store, context, arguments).await,
        "resolve_timeline_review" => resolve_timeline_review(store, context, arguments).await,
        "trigger_memory_catchup" => trigger_memory_catchup(store, ai, context, arguments).await,
        _ => Err(ToolCallError::new(format!(
            "context mutation domain does not own {name}"
        ))),
    }
}

async fn mutate_mem_fs(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let command = required_string(arguments, "command")?;
    let tokens = tokenize(command)?;
    let action = tokens
        .first()
        .map(String::as_str)
        .ok_or_else(|| ToolCallError::new("mem_fs command is empty"))?;
    let path = tokens
        .get(1)
        .ok_or_else(|| ToolCallError::new(format!("{action} requires a path")))?;
    match action {
        "write" => {
            let body = option_value(&tokens[2..], "--body")
                .ok_or_else(|| ToolCallError::new("write requires --body"))?;
            let (requested_id, object_type, mut canonical) = writable_path(path, body, context)?;
            let existing = store
                .read_object(&context.space_id, &requested_id)
                .await
                .map_err(store_error)?;
            let (edge_id, labels, recorded_at, event_start) = if let Some(existing) = existing {
                canonical = patched_canonical(&existing, &[("content", json!(body))]);
                (
                    existing.edge_id,
                    properties(&existing.canonical)
                        .get("labels")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect(),
                    existing.recorded_at_unix_ms,
                    existing.event_start,
                )
            } else {
                (requested_id, vec![], Some(now_unix_ms()), None)
            };
            commit(
                store,
                context,
                "mem_fs",
                arguments,
                edge_id.clone(),
                json!({"path": path, "status": "completed", "verb": "write"}),
                OperationState::Completed,
                vec![MutationEffect::PutObject(object_write(
                    edge_id,
                    object_type,
                    canonical,
                    labels,
                    recorded_at,
                    event_start,
                ))],
                None,
            )
            .await
        }
        "rm" => {
            let (object_id, object_type) = object_path(path)?;
            let object = require_object(store, context, object_id, object_type).await?;
            let now = now_unix_ms();
            commit(
                store,
                context,
                "mem_fs",
                arguments,
                object.edge_id.clone(),
                json!({"path": path, "status": "completed", "verb": "rm"}),
                OperationState::Completed,
                vec![MutationEffect::TombstoneObject {
                    edge_id: object.edge_id,
                    retention_until_unix_ms: now.saturating_add(TOMBSTONE_RETENTION_MS),
                }],
                None,
            )
            .await
        }
        _ => Err(ToolCallError::new(format!(
            "unsupported mem_fs mutation action {action}"
        ))),
    }
}

async fn schedule_follow_up(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let scheduled_at = required_string(arguments, "scheduled_at")?;
    let scheduled_ms = parse_rfc3339_millis(scheduled_at)
        .ok_or_else(|| ToolCallError::new("scheduled_at must be RFC3339 with a timezone"))?;
    let now = now_unix_ms();
    if scheduled_ms <= now {
        return Err(ToolCallError::new("scheduled_at must be in the future"));
    }
    let note = required_string(arguments, "note")?;
    let event_id = new_id("timeline_event");
    commit(
        store,
        context,
        "schedule_follow_up",
        arguments,
        event_id.clone(),
        json!({"event_id": event_id, "scheduled_at": scheduled_at, "status": "pending"}),
        OperationState::Pending,
        vec![MutationEffect::PutObject(object_write(
            &event_id,
            "FeedEvent",
            json!({
                "event_family": "review",
                "event_id": event_id,
                "note": note,
                "related_memory_ids": arguments.get("related_memory_ids").cloned().unwrap_or(Value::Null),
                "scheduled_at": scheduled_at,
                "state": "pending",
                "title": arguments.get("title").cloned().unwrap_or(json!("Scheduled reminder")),
                "type": "FeedEvent"
            }),
            vec![],
            Some(now),
            Some(scheduled_at.to_string()),
        ))],
        None,
    )
    .await
}

async fn resolve_timeline_review(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let event_id = required_string(arguments, "event_id")?;
    let action = required_string(arguments, "action")?;
    let event = require_object(store, context, event_id, "FeedEvent").await?;
    if action == "custom_note_only" && optional_string(arguments, "resolution_note").is_none() {
        return Err(ToolCallError::new(
            "resolution_note is required for custom_note_only",
        ));
    }
    let graph_choice = matches!(
        action,
        "keep_newer_as_latest" | "keep_older_as_latest" | "keep_both_linked"
    );
    let generation = store
        .read_freshness()
        .await
        .map_err(store_error)?
        .store_generation;
    let plan_id = preview_plan_id("resolve_timeline_review", generation, arguments)?;
    if arguments
        .get("preview")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Ok(
            json!({"action": action, "event_id": event_id, "plan_id": plan_id, "preview": true}),
        );
    }
    if graph_choice && optional_string(arguments, "plan_id") != Some(plan_id.as_str()) {
        return Err(ToolCallError::new(
            "plan_id is required and must match the current preview",
        ));
    }
    let canonical = patched_canonical(
        &event,
        &[
            ("resolution_action", json!(action)),
            (
                "resolution_note",
                arguments
                    .get("resolution_note")
                    .cloned()
                    .unwrap_or(Value::Null),
            ),
            ("state", json!("resolved")),
        ],
    );
    commit(
        store,
        context,
        "resolve_timeline_review",
        arguments,
        event.edge_id.clone(),
        json!({"action": action, "event_id": event_id, "plan_id": plan_id, "status": "completed"}),
        OperationState::Completed,
        vec![MutationEffect::PutObject(object_write(
            event.edge_id,
            "FeedEvent",
            canonical,
            vec![],
            event.recorded_at_unix_ms,
            event.event_start,
        ))],
        if graph_choice { Some(&plan_id) } else { None },
    )
    .await
}

async fn trigger_memory_catchup(
    store: &Store,
    ai: &dyn AiProvider,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let horizon = required_string(arguments, "horizon")?;
    let state = if horizon == "off" {
        OperationState::Completed
    } else {
        OperationState::Pending
    };
    let event_id = intent_id(context, "trigger_memory_catchup", "catchup");
    let now = now_unix_ms();
    let accepted = commit(
        store,
        context,
        "trigger_memory_catchup",
        arguments,
        event_id.clone(),
        json!({"event_id": event_id, "horizon": horizon, "status": state.as_str()}),
        state,
        vec![MutationEffect::PutObject(object_write(
            &event_id,
            "FeedEvent",
            json!({"event_family": "memory_catchup", "event_id": event_id, "horizon": horizon, "state": state.as_str(), "type": "FeedEvent"}),
            vec![],
            Some(now),
            None,
        ))],
        None,
    )
    .await?;
    if horizon == "off" {
        return Ok(accepted);
    }
    let operation_id = accepted["operation_id"]
        .as_str()
        .ok_or_else(|| ToolCallError::new("catch-up operation id is missing"))?
        .to_string();
    let inference = ai
        .infer(AiRequest {
            operation: "trigger_memory_catchup".to_string(),
            instruction:
                "Produce a concise working-memory markdown update. Return JSON with content."
                    .to_string(),
            input: json!({"horizon": horizon, "space_id": context.space_id}),
            max_output_tokens: 2_048,
        })
        .await;
    let inference = inference.and_then(|output| {
        output
            .get("content")
            .and_then(Value::as_str)
            .filter(|content| !content.trim().is_empty())
            .map(str::to_string)
            .ok_or_else(|| AiError::Malformed("missing working-memory content".to_string()))
    });
    let (next_state, result, error, effects) = match inference {
        Ok(content) => {
            let working_id = deterministic_id("working_memory", &[&context.space_id, "current"]);
            (
                OperationState::Completed,
                json!({"event_id": event_id, "horizon": horizon, "operation_id": operation_id, "status": "completed"}),
                None,
                vec![
                    MutationEffect::PutObject(object_write(
                        &event_id,
                        "FeedEvent",
                        json!({"event_family": "memory_catchup", "event_id": event_id, "horizon": horizon, "state": "completed", "type": "FeedEvent"}),
                        vec![],
                        Some(now),
                        None,
                    )),
                    MutationEffect::PutObject(object_write(
                        working_id,
                        "WorkingMemory",
                        json!({"content": content, "path": "working_memory.md", "type": "WorkingMemory"}),
                        vec![],
                        Some(now),
                        None,
                    )),
                ],
            )
        }
        Err(provider_error) => (
            OperationState::Failed,
            json!({"error": provider_error.to_string(), "event_id": event_id, "horizon": horizon, "operation_id": operation_id, "status": "failed"}),
            Some(json!({"class": "dependency", "message": provider_error.to_string()})),
            vec![MutationEffect::PutObject(object_write(
                &event_id,
                "FeedEvent",
                json!({"event_family": "memory_catchup", "event_id": event_id, "horizon": horizon, "state": "failed", "type": "FeedEvent"}),
                vec![],
                Some(now),
                None,
            ))],
        ),
    };
    store
        .transition_operation(OperationTransition {
            operation_id,
            expected_state: OperationState::Pending,
            next_state,
            result: Some(result.clone()),
            error,
            checkpoint: Some(json!({"provider": "edge"})),
            effects,
            now_unix_ms: now_unix_ms(),
        })
        .await
        .map_err(store_error)?;
    Ok(inherit_local_metadata(&accepted, result))
}

fn writable_path(
    path: &str,
    body: &str,
    context: &ToolContext,
) -> Result<(String, &'static str, Value), ToolCallError> {
    if let Some(id) = path
        .strip_prefix("/memories/by-id/")
        .and_then(|value| value.strip_suffix(".memory.md"))
        .filter(|id| !id.is_empty())
    {
        return Ok((
            id.to_string(),
            "Memory",
            json!({"content": body, "id": id, "importance": 0.5, "labels": [], "space_id": context.space_id, "type": "Memory", "unit_type": "context"}),
        ));
    }
    if path == "/working-memory/current.md" {
        let id = deterministic_id("working_memory", &[&context.space_id, "current"]);
        return Ok((
            id,
            "WorkingMemory",
            json!({"content": body, "path": "working_memory.md", "space_id": context.space_id, "type": "WorkingMemory"}),
        ));
    }
    Err(ToolCallError::new(format!(
        "path is not a canonical writable path: {path}"
    )))
}

fn object_path(path: &str) -> Result<(&str, &'static str), ToolCallError> {
    if let Some(id) = path
        .strip_prefix("/memories/by-id/")
        .and_then(|value| value.strip_suffix(".memory.md"))
        .filter(|id| !id.is_empty())
    {
        return Ok((id, "Memory"));
    }
    Err(ToolCallError::new(format!(
        "path is not a canonical removable path: {path}"
    )))
}

pub(crate) fn mem_fs_action(arguments: &Value) -> Result<&str, ToolCallError> {
    let command = required_string(arguments, "command")?;
    tokenize(command)?
        .into_iter()
        .next()
        .ok_or_else(|| ToolCallError::new("mem_fs command is empty"))
        .and_then(|action| {
            let start = command
                .find(&action)
                .ok_or_else(|| ToolCallError::new("mem_fs command is invalid"))?;
            Ok(&command[start..start + action.len()])
        })
}

pub(crate) async fn handle_mem_fs(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let command = required_string(arguments, "command")?;
    let tokens = tokenize(command)?;
    let action = tokens
        .first()
        .map(String::as_str)
        .ok_or_else(|| ToolCallError::new("mem_fs command is empty"))?;
    match action {
        "capabilities" => Ok(capabilities()),
        "ls" => {
            fs_list(
                store,
                context,
                tokens.get(1).map(String::as_str).unwrap_or("/"),
            )
            .await
        }
        "cat" => {
            let path = tokens
                .get(1)
                .ok_or_else(|| ToolCallError::new("cat requires a path"))?;
            fs_cat(store, context, path).await
        }
        "stat" => {
            let path = tokens
                .get(1)
                .ok_or_else(|| ToolCallError::new("stat requires a path"))?;
            fs_stat(store, context, path).await
        }
        "find" => fs_find(store, context, &tokens[1..]).await,
        "grep" => fs_grep(store, context, &tokens[1..]).await,
        "recall" => fs_recall(store, context, &tokens[1..]).await,
        _ => Err(ToolCallError::new(format!(
            "unsupported mem_fs read action {action}"
        ))),
    }
}

async fn read_working_memory(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let date = optional_string(arguments, "date");
    let records = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["WorkingMemory".to_string()],
            labels: vec![],
            text: date.map(str::to_string),
            limit: 200,
            offset: 0,
        })
        .await
        .map_err(store_error)?;
    let record = records.into_iter().find(|record| {
        let path = properties(&record.canonical)
            .get("path")
            .and_then(Value::as_str)
            .unwrap_or_default();
        date.map_or_else(|| path == "working_memory.md", |date| path.contains(date))
    });
    let content = record
        .as_ref()
        .and_then(|record| properties(&record.canonical).get("content"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    Ok(json!({
        "exists": record.is_some(),
        "content": content,
        "date": date,
        "space_id": context.space_id
    }))
}

async fn context_bundle(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let include_working_memory = arguments
        .get("include_working_memory")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let manifest =
        retrieval::compile_context_manifest(store, context, include_working_memory).await?;
    let payload = if optional_string(arguments, "format") == Some("markdown") {
        json!({"content": manifest.markdown})
    } else {
        let mut payload = manifest.payload;
        if arguments
            .get("include_rendered_markdown")
            .and_then(Value::as_bool)
            == Some(true)
        {
            payload["rendered_markdown"] = json!(manifest.markdown);
        }
        payload
    };
    Ok(local_result(payload, manifest.metadata))
}

async fn list_spaces(store: &Store, context: &ToolContext) -> DomainResult {
    // Owner-cached profiles first: the owner's export contract carries no space
    // metadata, so this cache is the only source of names, aliases, retrieval
    // mode, and usage, and it keeps answering while the owner is unreachable.
    let mut spaces = Vec::new();
    let mut cached_at = None;
    if let Some(document) = store.cached_space_profiles().await.map_err(store_error)? {
        cached_at = document.get("fetchedAtUnixMs").and_then(Value::as_i64);
        if let Some(list) = document
            .pointer("/profiles/spaces")
            .and_then(Value::as_array)
        {
            spaces.extend(list.iter().cloned());
        }
    }
    let settings = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["Setting".to_string()],
            labels: vec![],
            text: Some("space".to_string()),
            limit: 100,
            offset: 0,
        })
        .await
        .map_err(store_error)?;
    for setting in settings {
        match &setting.canonical {
            Value::Array(values) => spaces.extend(values.iter().filter_map(space_value)),
            value => {
                if let Some(space) = space_value(properties(value)) {
                    spaces.push(space);
                }
            }
        }
    }
    if !spaces.iter().any(|space| space["id"] == context.space_id) {
        // Locally observed space with no owner profile: say so instead of
        // pretending the space has a profile.
        spaces.push(json!({
            "id": context.space_id,
            "key": context.space_id,
            "display_name": context.space_id,
            "retrieval_mode": "local",
            "hasProfile": false
        }));
    }
    for space in &mut spaces {
        if let Value::Object(object) = space {
            if !object.contains_key("hasProfile") {
                object.insert("hasProfile".to_string(), json!(false));
            }
            if !object.contains_key("display_name") {
                let name = object.get("name").cloned().unwrap_or(Value::Null);
                object.insert("display_name".to_string(), name);
            }
        }
    }
    spaces.sort_by(|left, right| left["id"].as_str().cmp(&right["id"].as_str()));
    Ok(json!({
        "enabled": true,
        "status": "success",
        "spaces": spaces,
        "count": spaces.len(),
        "cachedAtUnixMs": cached_at,
    }))
}

async fn space_profile(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let reference = required_string(arguments, "space_ref")?;
    let listed = list_spaces(store, context).await?;
    let profile = listed["spaces"].as_array().and_then(|spaces| {
        spaces.iter().find(|space| {
            ["id", "key", "display_name"]
                .into_iter()
                .any(|field| space[field].as_str() == Some(reference))
        })
    });
    Ok(profile
        .cloned()
        .unwrap_or_else(|| tool_error(format!("Space not found: {reference}"))))
}

async fn timeline_reviews(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let events = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["FeedEvent".to_string()],
            labels: vec![],
            text: Some("review".to_string()),
            limit: usize_argument(arguments, "limit", 20).clamp(1, 20),
            offset: 0,
        })
        .await
        .map_err(store_error)?
        .into_iter()
        .map(|event| object_payload(&event))
        .collect::<Vec<_>>();
    Ok(json!({"reviews": events, "count": events.len()}))
}

fn capabilities() -> Value {
    json!({
        "ok": true,
        "verb": "capabilities",
        "version": "0.9-preview",
        "path_semantics": "nowledge-fs",
        "roots": [
            {"name": "memories", "path": "/memories", "kind": "directory"},
            {"name": "threads", "path": "/threads", "kind": "directory"},
            {"name": "sources", "path": "/sources", "kind": "directory"},
            {"name": "wiki", "path": "/wiki", "kind": "directory"},
            {"name": "context", "path": "/context", "kind": "directory"},
            {"name": "working-memory", "path": "/working-memory", "kind": "directory"},
            {"name": "feed", "path": "/feed", "kind": "directory"},
            {"name": "artifacts", "path": "/artifacts", "kind": "directory"},
            {"name": "skills", "path": "/skills", "kind": "directory"},
            {"name": "ontology", "path": "/ontology", "kind": "directory"}
        ],
        "verbs": {
            "read": ["ls", "cat", "stat", "find", "grep", "recall", "capabilities"],
            "write": ["write", "rm"],
            "deferred": ["mount", "source-fragments", "cypher", "sql", "backlinks", "replay", "tail", "diff"]
        },
        "features": {
            "structured_errors": true,
            "line_windows": true,
            "server_side_find": true,
            "server_side_grep": true,
            "memory_unit_type_filters": true,
            "semantic_recall": true,
            "context_params": true,
            "canonical_writes": true,
            "canonical_deletes": true
        },
        "limits": {"default_limit": 200, "max_limit": 1000, "default_search_limit": 50, "default_recall_k": 20, "default_line_window": 120},
        "entry_points": {"mcp": "mem_fs"}
    })
}

async fn fs_list(store: &Store, context: &ToolContext, path: &str) -> DomainResult {
    if path == "/" {
        return Ok(json!({"path": "/", "entries": capabilities()["roots"]}));
    }
    if path == "/context" {
        return Ok(json!({
            "path": path,
            "entries": [
                {"kind": "file", "name": "bundle.json", "path": "/context/bundle.json"},
                {"kind": "file", "name": "bundle.md", "path": "/context/bundle.md"}
            ],
            "count": 2
        }));
    }
    let types = path_types(path);
    if types.is_empty() {
        return Ok(tool_error(format!("Path not found: {path}")));
    }
    let entries = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: types.into_iter().map(str::to_string).collect(),
            labels: vec![],
            text: None,
            limit: 200,
            offset: 0,
        })
        .await
        .map_err(store_error)?
        .into_iter()
        .map(|object| json!({"name": canonical_path(&object), "path": canonical_path(&object), "kind": "file"}))
        .collect::<Vec<_>>();
    Ok(json!({"path": path, "entries": entries, "count": entries.len()}))
}

async fn fs_cat(store: &Store, context: &ToolContext, path: &str) -> DomainResult {
    if matches!(path, "/context/bundle.json" | "/context/bundle.md") {
        let manifest = retrieval::compile_context_manifest(store, context, true).await?;
        let payload = if path.ends_with(".md") {
            json!({"path": path, "content": manifest.markdown})
        } else {
            json!({
                "path": path,
                "content": serde_json::to_string(&manifest.payload)
                    .map_err(|error| ToolCallError::new(error.to_string()))?,
                "bundle": manifest.payload
            })
        };
        return Ok(local_result(payload, manifest.metadata));
    }
    if path == "/ontology/ontology.yaml" {
        return ontology::as_yaml(store, context).await;
    }
    if path.starts_with("/skills/") {
        return skills::read_path(store, context, path).await;
    }
    if path.starts_with("/sources/") {
        let id = path
            .trim_start_matches("/sources/")
            .split('.')
            .next()
            .unwrap_or_default();
        return library::read_path(store, context, id).await;
    }
    if path.starts_with("/working-memory") {
        return read_working_memory(store, context, &json!({})).await;
    }
    if let Some(id) = path
        .strip_prefix("/memories/by-id/")
        .and_then(|value| value.strip_suffix(".memory.md"))
    {
        let Some(object) = store
            .read_object(&context.space_id, id)
            .await
            .map_err(store_error)?
        else {
            return Ok(tool_error(format!("Path not found: {path}")));
        };
        let value = properties(&object.canonical);
        let content = value
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or_default();
        return Ok(json!({"path": path, "content": content, "object": object_payload(&object)}));
    }
    Ok(tool_error(format!("Path not found: {path}")))
}

async fn fs_stat(store: &Store, context: &ToolContext, path: &str) -> DomainResult {
    let result = fs_cat(store, context, path).await?;
    if result.get("error").is_some() {
        return Ok(result);
    }
    let serialized = serde_json::to_string(&result)
        .map_err(|error| ToolCallError::new(format!("failed to serialize stat result: {error}")))?;
    Ok(json!({
        "path": path,
        "kind": "file",
        "digest": crate::contract::sha256_hex(serialized.as_bytes())
    }))
}

async fn fs_find(store: &Store, context: &ToolContext, tokens: &[String]) -> DomainResult {
    let path = tokens.first().map(String::as_str).unwrap_or("/memories");
    let types = path_types(path);
    if types.is_empty() {
        return Ok(tool_error(format!("Path not found: {path}")));
    }
    let entries = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: types.into_iter().map(str::to_string).collect(),
            labels: option_value(tokens, "--label")
                .into_iter()
                .map(str::to_string)
                .collect(),
            text: None,
            limit: 200,
            offset: 0,
        })
        .await
        .map_err(store_error)?
        .into_iter()
        .map(|object| canonical_path(&object))
        .collect::<Vec<_>>();
    Ok(json!({"paths": entries, "count": entries.len()}))
}

async fn fs_grep(store: &Store, context: &ToolContext, tokens: &[String]) -> DomainResult {
    let query = tokens
        .first()
        .ok_or_else(|| ToolCallError::new("grep requires a query"))?;
    let path = tokens
        .iter()
        .find(|token| token.starts_with('/'))
        .map(String::as_str)
        .unwrap_or("/");
    let types = path_types(path);
    if types.is_empty() {
        return Ok(tool_error(format!("Path not found: {path}")));
    }
    let matches = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: types.into_iter().map(str::to_string).collect(),
            labels: vec![],
            text: Some(query.to_string()),
            limit: 50,
            offset: 0,
        })
        .await
        .map_err(store_error)?
        .into_iter()
        .map(|object| json!({"path": canonical_path(&object), "preview": object_payload(&object)}))
        .collect::<Vec<_>>();
    Ok(json!({"query": query, "matches": matches, "count": matches.len()}))
}

async fn fs_recall(store: &Store, context: &ToolContext, tokens: &[String]) -> DomainResult {
    let query = tokens
        .first()
        .ok_or_else(|| ToolCallError::new("recall requires a query"))?;
    let limit = option_value(tokens, "-k")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(20)
        .clamp(1, 20);
    let arguments = json!({
        "limit": limit,
        "query": query,
        "unit_type": option_value(tokens, "--unit-type"),
    });
    let compiled = retrieval::compile_memory_retrieval(context, &arguments);
    let page = store
        .memory_search(compiled.query.clone())
        .await
        .map_err(store_error)?;
    let results = page
        .results
        .iter()
        .map(|result| format!("/memories/by-id/{}.memory.md", result.edge_id))
        .collect::<Vec<_>>();
    let payload = json!({"query": query, "paths": results, "count": results.len()});
    Ok(retrieval::memory_result(payload, &compiled, &page))
}

pub(super) fn tokenize(command: &str) -> Result<Vec<String>, ToolCallError> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote = None;
    let mut escaped = false;
    for character in command.chars() {
        if escaped {
            current.push(character);
            escaped = false;
            continue;
        }
        if character == '\\' {
            escaped = true;
            continue;
        }
        if let Some(delimiter) = quote {
            if character == delimiter {
                quote = None;
            } else {
                current.push(character);
            }
        } else if matches!(character, '\'' | '"') {
            quote = Some(character);
        } else if character.is_whitespace() {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
        } else {
            current.push(character);
        }
    }
    if escaped || quote.is_some() {
        return Err(ToolCallError::new(
            "mem_fs command has an unterminated escape or quote",
        ));
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    Ok(tokens)
}

fn path_types(path: &str) -> Vec<&'static str> {
    match path {
        "/" => vec![
            "Memory",
            "Thread",
            "ThreadMessage",
            "Source",
            "SourceContent",
            "Entity",
            "Community",
            "Skill",
            "WorkingMemory",
        ],
        "/memories" => vec!["Memory"],
        "/threads" => vec!["Thread", "ThreadMessage"],
        "/sources" | "/artifacts" => vec!["Source", "SourceContent"],
        "/wiki" => vec!["Entity", "Community", "Memory"],
        "/feed" => vec!["FeedEvent"],
        "/skills" => vec!["Skill", "SkillFile"],
        "/working-memory" => vec!["WorkingMemory"],
        _ => vec![],
    }
}

fn canonical_path(object: &StoredObject) -> String {
    match object.object_type.as_str() {
        "Memory" => format!("/memories/by-id/{}.memory.md", object.public_id()),
        "Thread" => format!("/threads/{}.thread.jsonl", object.public_id()),
        "Source" => format!("/sources/{}.source", object.public_id()),
        "Entity" => format!("/wiki/entities/{}.entity.md", object.public_id()),
        "Community" => format!("/wiki/topics/{}.topic.md", object.public_id()),
        "Skill" => format!("/skills/{}/SKILL.md", object.public_id()),
        "WorkingMemory" => "/working-memory/current.md".to_string(),
        "FeedEvent" => format!("/feed/{}.json", object.public_id()),
        _ => format!("/objects/{}", object.public_id()),
    }
}

fn option_value<'a>(tokens: &'a [String], option: &str) -> Option<&'a str> {
    tokens
        .iter()
        .position(|token| token == option)
        .and_then(|index| tokens.get(index + 1))
        .map(String::as_str)
}

fn space_value(value: &Value) -> Option<Value> {
    let space_id = value
        .get("space_id")
        .or_else(|| value.get("default_space_id"))
        .and_then(Value::as_str)?;
    Some(json!({
        "id": space_id,
        "key": value.get("space_key").and_then(Value::as_str).unwrap_or(space_id),
        "display_name": value.get("display_name").and_then(Value::as_str).unwrap_or(space_id),
        "instructions": value.get("instructions").cloned().unwrap_or(Value::Null),
        "retrieval_mode": "local"
    }))
}

fn store_error(error: impl ToString) -> ToolCallError {
    ToolCallError::new(error.to_string())
}
