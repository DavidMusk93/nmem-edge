use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde_json::{json, Value};

use crate::mcp::{ToolCallError, ToolContext};
use crate::store::{MutationEffect, ObjectQuery, OperationState, Store, StoredObject};

use super::{
    bounded_chars,
    mutation::{commit, require_object, TOMBSTONE_RETENTION_MS},
    object_payload, optional_string, preview, properties, query_all_objects, required_string,
    usize_argument, DomainResult,
};

const THREAD_REFERENCE_PREFIX: &str = "nowledgemem://thread/by-id/";

struct ThreadSelector {
    thread_id: String,
    storage_id: Option<String>,
    reference: Option<String>,
}

fn thread_reference(thread: &StoredObject) -> String {
    format!(
        "{THREAD_REFERENCE_PREFIX}{}",
        URL_SAFE_NO_PAD.encode(thread.public_id())
    )
}

async fn thread_selector(
    store: &Store,
    context: &ToolContext,
    arguments: &Value,
) -> Result<ThreadSelector, ToolCallError> {
    let Some(reference) = optional_string(arguments, "thread_reference") else {
        return Ok(ThreadSelector {
            thread_id: required_string(arguments, "thread_id")?.to_string(),
            storage_id: None,
            reference: None,
        });
    };
    let storage_id = reference
        .strip_prefix(THREAD_REFERENCE_PREFIX)
        .and_then(|encoded| URL_SAFE_NO_PAD.decode(encoded).ok())
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| ToolCallError::new("invalid thread_reference"))?;
    let thread = require_object(store, context, &storage_id, "Thread").await?;
    // A reference names the owner's physical storage id, not a business id.
    // Requiring the emitted representation prevents alias resolution from
    // turning an exact selector into a different stored row.
    if thread_reference(&thread) != reference {
        return Err(ToolCallError::new(
            "thread_reference does not select an exact stored row",
        ));
    }
    Ok(ThreadSelector {
        thread_id: properties(&thread.canonical)
            .get("thread_id")
            .and_then(Value::as_str)
            .unwrap_or_else(|| thread.public_id())
            .to_string(),
        storage_id: Some(storage_id),
        reference: Some(reference.to_string()),
    })
}

pub(crate) async fn handle(
    store: &Store,
    context: &ToolContext,
    name: &str,
    arguments: &Value,
) -> DomainResult {
    match name {
        "thread_search" => thread_search(store, context, arguments).await,
        "thread_fetch_messages" => fetch_messages(store, context, arguments).await,
        "search_thread_messages" => search_messages(store, context, arguments).await,
        _ => Err(ToolCallError::new(format!(
            "thread domain does not own {name}"
        ))),
    }
}

pub(crate) async fn mutate(
    store: &Store,
    context: &ToolContext,
    name: &str,
    arguments: &Value,
) -> DomainResult {
    if name != "thread_delete" {
        return Err(ToolCallError::new(format!(
            "thread mutation domain does not own {name}"
        )));
    }
    let thread_id = required_string(arguments, "thread_id")?;
    let thread = require_object(store, context, thread_id, "Thread").await?;
    let cascade = arguments
        .get("cascade_delete_memories")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut dependent = query_all_objects(
        store,
        ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: if cascade {
                vec!["ThreadMessage".to_string(), "Memory".to_string()]
            } else {
                vec!["ThreadMessage".to_string()]
            },
            labels: vec![],
            text: None,
            limit: 200,
            offset: 0,
        },
        4_096,
    )
    .await?;
    dependent.retain(|object| {
        let value = properties(&object.canonical);
        value
            .get("thread_id")
            .or_else(|| value.get("thread_storage_id"))
            .or_else(|| value.get("source_thread_id"))
            .and_then(Value::as_str)
            == Some(thread_id)
    });
    let now = super::mutation::now_unix_ms();
    let mut effects = dependent
        .iter()
        .map(|object| MutationEffect::TombstoneObject {
            edge_id: object.edge_id.clone(),
            retention_until_unix_ms: now.saturating_add(TOMBSTONE_RETENTION_MS),
        })
        .collect::<Vec<_>>();
    effects.push(MutationEffect::TombstoneObject {
        edge_id: thread.edge_id.clone(),
        retention_until_unix_ms: now.saturating_add(TOMBSTONE_RETENTION_MS),
    });
    commit(
        store,
        context,
        "thread_delete",
        arguments,
        thread.edge_id,
        json!({
            "cascade_delete_memories": cascade,
            "deleted_messages": dependent.iter().filter(|object| object.object_type == "ThreadMessage").count(),
            "deleted_thread_id": thread_id,
            "status": "completed"
        }),
        OperationState::Completed,
        effects,
        None,
    )
    .await
}

async fn thread_search(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let query = optional_string(arguments, "query");
    let source = optional_string(arguments, "source");
    let limit = usize_argument(arguments, "limit", 10).clamp(1, 50);
    let mut threads = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["Thread".to_string()],
            labels: vec![],
            text: query.map(str::to_string),
            limit,
            offset: 0,
        })
        .await
        .map_err(store_error)?;
    if let Some(source) = source {
        threads.retain(|thread| {
            properties(&thread.canonical)
                .get("source")
                .and_then(Value::as_str)
                == Some(source)
        });
    }
    let payloads = threads
        .into_iter()
        .map(|thread| {
            let mut payload = object_payload(&thread);
            if let Some(payload) = payload.as_object_mut() {
                payload.insert(
                    "thread_id".to_string(),
                    json!(properties(&thread.canonical)
                        .get("thread_id")
                        .and_then(Value::as_str)
                        .unwrap_or_else(|| thread.public_id())),
                );
                payload.insert("storage_id".to_string(), json!(thread.public_id()));
                payload.insert(
                    "thread_reference".to_string(),
                    json!(thread_reference(&thread)),
                );
            }
            payload
        })
        .collect::<Vec<_>>();
    Ok(json!({
        "status": "success",
        "threads": payloads,
        "total_found": payloads.len(),
        "query": query.unwrap_or_default(),
        "mode": optional_string(arguments, "mode").unwrap_or("full")
    }))
}

async fn fetch_messages(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let selector = thread_selector(store, context, arguments).await?;
    let offset = usize_argument(arguments, "offset", 0);
    let limit = usize_argument(arguments, "limit", 50).clamp(1, 100);
    let content_offset = usize_argument(arguments, "content_offset", 0);
    let max_content = usize_argument(arguments, "max_content_chars", 4_000).clamp(100, 50_000);
    if content_offset > 0 && limit != 1 {
        return Err(ToolCallError::new(
            "content_offset requires limit=1 for bounded paging",
        ));
    }
    if max_content > 4_000 && limit != 1 {
        return Err(ToolCallError::new(
            "max_content_chars above 4000 requires limit=1",
        ));
    }
    let messages = thread_messages(store, &context.space_id, &selector, None).await?;
    let total = messages.len();
    let selected = messages
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|message| message_window(&message, content_offset, max_content))
        .collect::<Vec<_>>();
    let mut payload = json!({
        "status": "success",
        "thread_id": selector.thread_id,
        "messages": selected,
        "total": total,
        "offset": offset,
        "limit": limit,
        "has_more": offset.saturating_add(selected.len()) < total
    });
    if let Some(reference) = selector.reference {
        payload["thread_reference"] = json!(reference);
    }
    Ok(payload)
}

async fn search_messages(store: &Store, context: &ToolContext, arguments: &Value) -> DomainResult {
    let selector = thread_selector(store, context, arguments).await?;
    let query = required_string(arguments, "query")?;
    let limit = usize_argument(arguments, "limit", 20).clamp(1, 50);
    let messages =
        thread_messages(store, &context.space_id, &selector, Some(query.to_string())).await?;
    let matches = messages
        .into_iter()
        .take(limit)
        .map(|message| {
            let value = properties(&message.canonical);
            json!({
                "message_id": message_id(&message),
                "thread_id": selector.thread_id,
                "role": value.get("role").cloned().unwrap_or(Value::Null),
                "snippet": preview(value.get("content").or_else(|| value.get("text")).and_then(Value::as_str).unwrap_or_default(), 700),
                "order_index": value.get("order_index").cloned().unwrap_or(Value::Null),
            })
        })
        .collect::<Vec<_>>();
    let mut payload = json!({
        "status": "success",
        "thread_id": selector.thread_id,
        "query": query,
        "matches": matches,
        "count": matches.len()
    });
    if let Some(reference) = selector.reference {
        payload["thread_reference"] = json!(reference);
    }
    Ok(payload)
}

async fn thread_messages(
    store: &Store,
    space_id: &str,
    selector: &ThreadSelector,
    text: Option<String>,
) -> Result<Vec<StoredObject>, ToolCallError> {
    // Apply row isolation before the bound, so unrelated messages in the same
    // Space cannot exhaust this thread's result budget.
    let mut messages = store
        .thread_messages(
            space_id,
            &selector.thread_id,
            selector.storage_id.as_deref(),
            text,
        )
        .await
        .map_err(store_error)?;
    messages.sort_by(|left, right| {
        let left_value = properties(&left.canonical);
        let right_value = properties(&right.canonical);
        let left_order = left_value
            .get("order_index")
            .and_then(Value::as_i64)
            .unwrap_or(i64::MAX);
        let right_order = right_value
            .get("order_index")
            .and_then(Value::as_i64)
            .unwrap_or(i64::MAX);
        (left_order, message_id(left)).cmp(&(right_order, message_id(right)))
    });
    Ok(messages)
}

fn message_window(message: &StoredObject, offset: usize, limit: usize) -> Value {
    let value = properties(&message.canonical);
    let content = value
        .get("content")
        .or_else(|| value.get("text"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let (window, next_offset, has_more) = bounded_chars(content, offset, limit);
    json!({
        "message_id": message_id(message),
        "thread_id": value.get("thread_id").or_else(|| value.get("thread_storage_id")),
        "role": value.get("role").cloned().unwrap_or(Value::Null),
        "content": window,
        "order_index": value.get("order_index").cloned().unwrap_or(Value::Null),
        "timestamp": value.get("timestamp").cloned().unwrap_or(Value::Null),
        "content_window": {
            "offset": offset,
            "next_offset": next_offset,
            "has_more": has_more,
            "total_chars": content.chars().count()
        }
    })
}

fn message_id(message: &StoredObject) -> &str {
    properties(&message.canonical)
        .get("message_id")
        .or_else(|| properties(&message.canonical).get("content_message_id"))
        .and_then(Value::as_str)
        .unwrap_or_else(|| message.public_id())
}

fn store_error(error: impl ToString) -> ToolCallError {
    ToolCallError::new(error.to_string())
}
