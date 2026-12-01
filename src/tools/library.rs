use std::collections::BTreeMap;
use std::fs;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use serde_json::{json, Value};

use crate::mcp::{ToolCallError, ToolContext};
use crate::store::{MutationEffect, ObjectQuery, OperationState, Store, StoredObject};

use super::{
    bounded_chars, contains_terms,
    mutation::{commit, deterministic_id, new_id, now_unix_ms, object_write},
    object_payload, optional_string, preview, properties, query_all_objects, required_string,
    strings_argument, tool_error, usize_argument, DomainResult,
};

pub(crate) async fn handle(
    store: &Store,
    context: &ToolContext,
    name: &str,
    arguments: &Value,
) -> DomainResult {
    match name {
        "query_sources" => query_items(store, context, arguments, false).await,
        "query_library" => query_items(store, context, arguments, true).await,
        "read_source_content" => read_content(store, context, arguments, false).await,
        "read_artifact_content" => read_content(store, context, arguments, true).await,
        "search_source_chunks" => search_chunks(store, context, arguments, false).await,
        "search_artifact_chunks" => search_chunks(store, context, arguments, true).await,
        "analyze_source_data" => analyze_data(store, context, arguments, false).await,
        "analyze_artifact_data" => analyze_data(store, context, arguments, true).await,
        _ => Err(ToolCallError::new(format!(
            "Library domain does not own {name}"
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
        "library_add" => library_add(store, context, arguments).await,
        "create_artifact" => create_artifact(store, context, arguments).await,
        "save_thread_attachment" => save_thread_attachment(store, context, arguments).await,
        _ => Err(ToolCallError::new(format!(
            "Library mutation domain does not own {name}"
        ))),
    }
}

async fn library_add(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let filename = required_string(arguments, "filename")?;
    let content = decoded_content(arguments)?;
    let content_digest = crate::contract::sha256_hex(content.as_bytes());
    let source_id = deterministic_id("source", &[&context.space_id, &content_digest]);
    let labels = strings_argument(arguments, "labels");
    let now = now_unix_ms();
    let effects = source_effects(
        &source_id,
        context,
        filename,
        &content,
        json!({
            "comment": arguments.get("comment").cloned().unwrap_or(Value::Null),
            "content_digest": content_digest,
            "filename": filename,
            "id": source_id,
            "labels": labels,
            "lifecycle_state": "parsed",
            "original_name": filename,
            "source_type": "file",
            "type": "Source"
        }),
        labels,
        now,
    );
    commit(
        store,
        context,
        "library_add",
        arguments,
        source_id.clone(),
        json!({"source_id": source_id, "status": "completed", "deduplicated": false}),
        OperationState::Completed,
        effects,
        Some(&content_digest),
    )
    .await
}

async fn create_artifact(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let title = required_string(arguments, "title")?;
    let content = required_string(arguments, "content")?;
    let kind = optional_string(arguments, "kind").unwrap_or("report");
    if !matches!(kind, "report" | "blog_draft" | "wiki_page") {
        return Err(ToolCallError::new("unsupported artifact kind"));
    }
    let artifact_id = new_id("artifact");
    let now = now_unix_ms();
    let effects = source_effects(
        &artifact_id,
        context,
        &format!("{title}.md"),
        content,
        json!({
            "artifact_type": kind,
            "id": artifact_id,
            "kind": kind,
            "lifecycle_state": "parsed",
            "source_memory_ids": arguments.get("source_memory_ids").cloned().unwrap_or(Value::Null),
            "source_type": "artifact",
            "title": title,
            "type": "Source"
        }),
        vec![],
        now,
    );
    commit(
        store,
        context,
        "create_artifact",
        arguments,
        artifact_id.clone(),
        json!({"artifact_id": artifact_id, "status": "completed"}),
        OperationState::Completed,
        effects,
        None,
    )
    .await
}

async fn save_thread_attachment(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
) -> DomainResult {
    let provider = required_string(arguments, "provider")?;
    let thread_id = required_string(arguments, "thread_id")?;
    let message_id = required_string(arguments, "message_id")?;
    let attachment_id = required_string(arguments, "attachment_id")?;
    let local_path = required_string(arguments, "local_path")?;
    super::mutation::require_object(store, context, thread_id, "Thread").await?;
    let messages = query_all_objects(
        store,
        ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["ThreadMessage".to_string()],
            labels: vec![],
            text: None,
            limit: 200,
            offset: 0,
        },
        4_096,
    )
    .await?;
    let attachment = messages
        .iter()
        .filter(|message| {
            let value = properties(&message.canonical);
            value.get("thread_id").and_then(Value::as_str) == Some(thread_id)
                && value.get("message_id").and_then(Value::as_str) == Some(message_id)
        })
        .flat_map(|message| {
            properties(&message.canonical)
                .get("attachments")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .find(|attachment| {
            attachment.get("attachment_id").and_then(Value::as_str) == Some(attachment_id)
                && attachment.get("local_path").and_then(Value::as_str) == Some(local_path)
                && attachment.get("provider").and_then(Value::as_str) == Some(provider)
        })
        .ok_or_else(|| ToolCallError::new("thread attachment anchor does not exist"))?;
    let content = if let Some(content) = attachment.get("content").and_then(Value::as_str) {
        content.to_string()
    } else {
        let metadata = fs::symlink_metadata(local_path)
            .map_err(|_| ToolCallError::new("thread attachment local path is unreadable"))?;
        if metadata.file_type().is_symlink()
            || !metadata.is_file()
            || metadata.len() > 18 * 1024 * 1024
        {
            return Err(ToolCallError::new(
                "thread attachment local path is not a bounded regular file",
            ));
        }
        String::from_utf8(
            fs::read(local_path)
                .map_err(|_| ToolCallError::new("thread attachment local path is unreadable"))?,
        )
        .map_err(|_| ToolCallError::new("thread attachment has no normalized UTF-8 content"))?
    };
    let filename = attachment
        .get("filename")
        .and_then(Value::as_str)
        .unwrap_or(attachment_id);
    let source_id = deterministic_id("source", &[provider, thread_id, message_id, attachment_id]);
    let now = now_unix_ms();
    let effects = source_effects(
        &source_id,
        context,
        filename,
        &content,
        json!({
            "attachment_id": attachment_id,
            "id": source_id,
            "lifecycle_state": "parsed",
            "message_id": message_id,
            "original_name": filename,
            "provider": provider,
            "source_type": "thread_attachment",
            "thread_id": thread_id,
            "type": "Source"
        }),
        vec![],
        now,
    );
    commit(
        store,
        context,
        "save_thread_attachment",
        arguments,
        source_id.clone(),
        json!({"source_id": source_id, "status": "completed"}),
        OperationState::Completed,
        effects,
        Some(&source_id),
    )
    .await
}

fn source_effects(
    source_id: &str,
    context: &ToolContext,
    filename: &str,
    content: &str,
    source: Value,
    labels: Vec<String>,
    now: i64,
) -> Vec<MutationEffect> {
    let content_id = deterministic_id("content", &[source_id]);
    vec![
        MutationEffect::PutObject(object_write(
            source_id,
            "Source",
            source,
            labels,
            Some(now),
            None,
        )),
        MutationEffect::PutObject(object_write(
            content_id,
            "SourceContent",
            json!({
                "chunk_index": 0,
                "content": content,
                "filename": filename,
                "owner_id": source_id,
                "space_id": context.space_id,
                "text": content,
                "type": "SourceContent"
            }),
            vec![],
            Some(now),
            None,
        )),
    ]
}

fn decoded_content(arguments: &Value) -> Result<String, ToolCallError> {
    match (
        optional_string(arguments, "content"),
        optional_string(arguments, "content_base64"),
    ) {
        (Some(content), None) => Ok(content.to_string()),
        (None, Some(encoded)) => {
            let bytes = BASE64
                .decode(encoded)
                .map_err(|_| ToolCallError::new("content_base64 is invalid"))?;
            if bytes.len() > 18 * 1024 * 1024 {
                return Err(ToolCallError::new("decoded document exceeds 18 MB"));
            }
            String::from_utf8(bytes).map_err(|_| {
                ToolCallError::new(
                    "binary document parsing is unavailable without a normalized text payload",
                )
            })
        }
        _ => Err(ToolCallError::new(
            "provide exactly one of content or content_base64",
        )),
    }
}

async fn query_items(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
    artifacts: bool,
) -> DomainResult {
    let query = optional_string(arguments, "query").map(str::to_string);
    let labels = strings_argument(arguments, "labels");
    let type_filter = optional_string(
        arguments,
        if artifacts {
            "artifact_type"
        } else {
            "source_type"
        },
    );
    let lifecycle = optional_string(arguments, "lifecycle_state");
    let metadata_filters = strings_argument(arguments, "metadata_filters");
    let items = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["Source".to_string()],
            labels,
            text: query.clone(),
            limit: usize_argument(arguments, "limit", 10).clamp(1, 30),
            offset: 0,
        })
        .await
        .map_err(store_error)?
        .into_iter()
        .filter(|item| {
            let value = properties(&item.canonical);
            type_filter.is_none_or(|kind| {
                value
                    .get(if artifacts {
                        "artifact_type"
                    } else {
                        "source_type"
                    })
                    .or_else(|| value.get("source_type"))
                    .and_then(Value::as_str)
                    == Some(kind)
            }) && lifecycle.is_none_or(|state| {
                value.get("lifecycle_state").and_then(Value::as_str) == Some(state)
            }) && metadata_matches(value, &metadata_filters)
                && (!artifacts || is_artifact(value))
        })
        .map(|item| object_payload(&item))
        .collect::<Vec<_>>();
    Ok(json!({
        "status": "success",
        "query": query,
        if artifacts { "artifacts" } else { "sources" }: items,
        "count": items.len(),
        "space_id": context.space_id,
        "retrieval_mode": "local"
    }))
}

async fn read_content(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
    artifact: bool,
) -> DomainResult {
    let field = if artifact { "artifact_id" } else { "source_id" };
    let id = required_string(arguments, field)?;
    let Some((source, content, _chunks)) = source_content(store, &context.space_id, id).await?
    else {
        return Ok(tool_error(format!(
            "{} not found: {id}",
            if artifact { "Artifact" } else { "Source" }
        )));
    };
    if artifact && !is_artifact(properties(&source.canonical)) {
        return Ok(tool_error(format!("Artifact not found: {id}")));
    }
    let offset = usize_argument(arguments, "offset", 0);
    let limit = usize_argument(arguments, "limit", 8_000).clamp(100, 50_000);
    let (window, next_offset, has_more) = bounded_chars(&content, offset, limit);
    Ok(json!({
        field: source.public_id(),
        "content": window,
        "offset": offset,
        "limit": limit,
        "next_offset": next_offset,
        "has_more": has_more,
        "total_chars": content.chars().count()
    }))
}

pub(crate) async fn read_path(store: &Store, context: &ToolContext, id: &str) -> DomainResult {
    let Some((source, content, _chunks)) = source_content(store, &context.space_id, id).await?
    else {
        return Ok(tool_error(format!("Source not found: {id}")));
    };
    Ok(json!({
        "path": format!("/sources/{}.source", source.public_id()),
        "content": content
    }))
}

async fn search_chunks(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
    artifact: bool,
) -> DomainResult {
    let field = if artifact { "artifact_id" } else { "source_id" };
    let id = required_string(arguments, field)?;
    let query = required_string(arguments, "query")?;
    let Some((source, _content, chunks)) = source_content(store, &context.space_id, id).await?
    else {
        return Ok(tool_error(format!(
            "{} not found: {id}",
            if artifact { "Artifact" } else { "Source" }
        )));
    };
    if artifact && !is_artifact(properties(&source.canonical)) {
        return Ok(tool_error(format!("Artifact not found: {id}")));
    }
    let matches = chunks
        .into_iter()
        .filter(|chunk| contains_terms(chunk, query))
        .take(usize_argument(arguments, "limit", 5).clamp(1, 20))
        .enumerate()
        .map(|(index, chunk)| json!({"chunk_index": index, "text": preview(&chunk, 1200)}))
        .collect::<Vec<_>>();
    Ok(
        json!({field: source.public_id(), "query": query, "matches": matches, "count": matches.len()}),
    )
}

async fn analyze_data(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
    artifact: bool,
) -> DomainResult {
    let field = if artifact { "artifact_id" } else { "source_id" };
    let id = required_string(arguments, field)?;
    let Some((source, content, _chunks)) = source_content(store, &context.space_id, id).await?
    else {
        return Ok(tool_error(format!(
            "{} not found: {id}",
            if artifact { "Artifact" } else { "Source" }
        )));
    };
    let value = properties(&source.canonical);
    let name = value
        .get("original_name")
        .or_else(|| value.get("filename"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let delimiter = if name.ends_with(".tsv") { '\t' } else { ',' };
    if !(name.ends_with(".csv") || name.ends_with(".tsv")) {
        return Ok(json!({
            "status": "error",
            field: source.public_id(),
            "error": "local tabular analysis currently requires parsed CSV or TSV content"
        }));
    }
    let requested = strings_argument(arguments, "columns");
    let mut rows = content.lines().filter(|line| !line.trim().is_empty());
    let headers = rows
        .next()
        .map(|line| split_delimited(line, delimiter))
        .unwrap_or_default();
    let mut columns = headers
        .iter()
        .enumerate()
        .filter(|(_, name)| requested.is_empty() || requested.contains(name))
        .map(|(index, name)| (index, name.clone(), Vec::new()))
        .collect::<Vec<_>>();
    let mut row_count = 0_usize;
    for row in rows.take(100_000) {
        row_count += 1;
        let values = split_delimited(row, delimiter);
        for (index, _, samples) in &mut columns {
            samples.push(values.get(*index).cloned().unwrap_or_default());
        }
    }
    let analysis = columns
        .into_iter()
        .map(|(_, name, samples)| column_stats(name, samples))
        .collect::<Vec<_>>();
    Ok(
        json!({"status": "success", field: source.public_id(), "row_count": row_count, "columns": analysis}),
    )
}

async fn source_content(
    store: &Store,
    space_id: &str,
    id: &str,
) -> Result<Option<(StoredObject, String, Vec<String>)>, ToolCallError> {
    let Some(source) = store
        .read_object(space_id, id)
        .await
        .map_err(store_error)?
        .filter(|object| object.object_type == "Source")
    else {
        return Ok(None);
    };
    let source_id = source.public_id().to_string();
    let records = query_all_objects(
        store,
        ObjectQuery {
            space_id: space_id.to_string(),
            object_types: vec!["SourceContent".to_string()],
            labels: vec![],
            text: None,
            limit: 200,
            offset: 0,
        },
        4_096,
    )
    .await?;
    let mut documents = BTreeMap::new();
    for record in &records {
        let value = properties(&record.canonical);
        if value.get("owner_id").and_then(Value::as_str) == Some(source_id.as_str()) {
            if let Some(document_id) = value.get("content_doc_id").and_then(Value::as_str) {
                documents.insert(document_id.to_string(), source_id.clone());
            }
        }
    }
    let mut chunks = records
        .into_iter()
        .filter_map(|record| {
            let value = properties(&record.canonical);
            let direct_owner = value
                .get("owner_id")
                .and_then(Value::as_str)
                .is_some_and(|owner| owner == source_id);
            let document_owner = value
                .get("content_doc_id")
                .and_then(Value::as_str)
                .is_some_and(|document| documents.contains_key(document));
            if !direct_owner && !document_owner {
                return None;
            }
            let text = value
                .get("text")
                .or_else(|| value.get("content"))
                .and_then(Value::as_str)?
                .to_string();
            let index = value
                .get("chunk_index")
                .and_then(Value::as_i64)
                .unwrap_or_default();
            Some((index, record.edge_id, text))
        })
        .collect::<Vec<_>>();
    chunks.sort_by(|left, right| (left.0, &left.1).cmp(&(right.0, &right.1)));
    let chunks = chunks
        .into_iter()
        .map(|(_, _, text)| text)
        .collect::<Vec<_>>();
    let content = chunks.join("\n");
    Ok(Some((source, content, chunks)))
}

fn is_artifact(value: &Value) -> bool {
    value.get("artifact_type").is_some()
        || value
            .get("kind")
            .and_then(Value::as_str)
            .is_some_and(|kind| matches!(kind, "report" | "blog_draft" | "wiki_page" | "artifact"))
        || value.get("source_type").and_then(Value::as_str) == Some("artifact")
}

fn metadata_matches(value: &Value, filters: &[String]) -> bool {
    filters.iter().all(|filter| {
        let Some((path, expected)) = filter.split_once('=') else {
            return false;
        };
        path.split('.')
            .try_fold(value, |current, key| current.get(key))
            .is_some_and(|actual| actual.as_str().is_some_and(|actual| actual == expected))
    })
}

fn split_delimited(line: &str, delimiter: char) -> Vec<String> {
    line.split(delimiter)
        .map(|value| value.trim().trim_matches('"').to_string())
        .collect()
}

fn column_stats(name: String, values: Vec<String>) -> Value {
    let missing = values.iter().filter(|value| value.is_empty()).count();
    let numeric = values
        .iter()
        .filter_map(|value| value.parse::<f64>().ok())
        .collect::<Vec<_>>();
    if !numeric.is_empty() && numeric.len() + missing == values.len() {
        let minimum = numeric.iter().copied().fold(f64::INFINITY, f64::min);
        let maximum = numeric.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let mean = numeric.iter().sum::<f64>() / numeric.len() as f64;
        json!({"name": name, "kind": "numeric", "count": values.len(), "missing": missing, "min": minimum, "max": maximum, "mean": mean})
    } else {
        let mut frequencies = BTreeMap::new();
        for value in values.iter().filter(|value| !value.is_empty()) {
            *frequencies.entry(value.clone()).or_insert(0_usize) += 1;
        }
        let top = frequencies.into_iter().take(20).collect::<BTreeMap<_, _>>();
        json!({"name": name, "kind": "categorical", "count": values.len(), "missing": missing, "frequencies": top})
    }
}

fn store_error(error: impl ToString) -> ToolCallError {
    ToolCallError::new(error.to_string())
}
