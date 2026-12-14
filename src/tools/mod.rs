mod ai;
mod enrichment;
mod gateway;
mod graph;
mod library;
mod memories;
mod mutation;
mod ontology;
mod owner_contract;
mod registry;
pub use gateway::OwnerGateway;
mod retrieval;
mod skills;
mod threads;
mod working_memory;

pub use ai::{AiError, AiProvider, AiRequest, OpenAiProvider, UnavailableAiProvider};
pub use registry::ToolRegistry;

use serde_json::{json, Map, Value};

use crate::mcp::ToolCallError;
use crate::store::{ObjectQuery, Store, StoredObject};

pub(crate) type DomainResult = Result<Value, ToolCallError>;

const LOCAL_RESULT_PAYLOAD: &str = "__nmem_edge_internal_payload";
const LOCAL_RESULT_METADATA: &str = "__nmem_edge_internal_metadata";

pub(crate) fn local_result(payload: Value, metadata: Value) -> Value {
    json!({
        LOCAL_RESULT_PAYLOAD: payload,
        LOCAL_RESULT_METADATA: metadata,
    })
}

pub(crate) fn with_local_metadata(mut payload: Value, metadata: Value) -> Value {
    if let Some(values) = payload.as_object_mut() {
        values.insert(LOCAL_RESULT_METADATA.to_string(), metadata);
    }
    payload
}

pub(crate) fn inherit_local_metadata(source: &Value, payload: Value) -> Value {
    match source.get(LOCAL_RESULT_METADATA).cloned() {
        Some(metadata) => with_local_metadata(payload, metadata),
        None => payload,
    }
}

pub(crate) fn tool_error(message: impl Into<String>) -> Value {
    json!({"error": message.into()})
}

pub(crate) fn properties(value: &Value) -> &Value {
    value.get("properties").unwrap_or(value)
}

pub(crate) fn object_payload(object: &StoredObject) -> Value {
    let mut payload = match properties(&object.canonical) {
        Value::Object(values) => values.clone(),
        other => Map::from_iter([("value".to_string(), other.clone())]),
    };
    payload
        .entry("id".to_string())
        .or_insert_with(|| json!(object.public_id()));
    payload
        .entry("space_id".to_string())
        .or_insert_with(|| json!(object.space_id));
    payload
        .entry("type".to_string())
        .or_insert_with(|| json!(object.object_type));
    Value::Object(payload)
}

pub(crate) fn bounded_chars(value: &str, offset: usize, limit: usize) -> (String, usize, bool) {
    let total = value.chars().count();
    let content = value.chars().skip(offset).take(limit).collect::<String>();
    let next = offset.saturating_add(content.chars().count());
    (content, next, next < total)
}

pub(crate) fn preview(value: &str, limit: usize) -> String {
    bounded_chars(value, 0, limit).0
}

pub(crate) fn words(value: &str) -> Vec<String> {
    value
        .split(|character: char| {
            !character.is_alphanumeric() && character != '_' && character != '-'
        })
        .filter(|word| !word.is_empty())
        .map(|word| word.to_lowercase())
        .collect()
}

pub(crate) fn contains_terms(value: &str, query: &str) -> bool {
    let value = value.to_lowercase();
    words(query).into_iter().all(|word| value.contains(&word))
}

pub(crate) fn required_string<'a>(
    arguments: &'a Value,
    name: &str,
) -> Result<&'a str, ToolCallError> {
    arguments
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ToolCallError::new(format!("{name} is required")))
}

pub(crate) fn optional_string<'a>(arguments: &'a Value, name: &str) -> Option<&'a str> {
    arguments.get(name).and_then(Value::as_str)
}

pub(crate) fn usize_argument(arguments: &Value, name: &str, default: usize) -> usize {
    arguments
        .get(name)
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(default)
}

pub(crate) fn strings_argument(arguments: &Value, name: &str) -> Vec<String> {
    arguments
        .get(name)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(ToOwned::to_owned)
        .collect()
}

pub(crate) async fn query_all_objects(
    store: &Store,
    mut query: ObjectQuery,
    hard_limit: usize,
) -> Result<Vec<StoredObject>, ToolCallError> {
    let hard_limit = hard_limit.clamp(1, 4_096);
    let mut objects = Vec::new();
    while objects.len() < hard_limit {
        query.offset = objects.len();
        query.limit = (hard_limit - objects.len()).min(200);
        let page = store
            .query_objects(query.clone())
            .await
            .map_err(|error| ToolCallError::new(error.to_string()))?;
        let page_len = page.len();
        objects.extend(page);
        if page_len < query.limit {
            break;
        }
    }
    Ok(objects)
}

pub(crate) async fn wrap_local_result(
    store: &Store,
    mut payload: Value,
) -> Result<Value, ToolCallError> {
    let local_metadata = payload
        .as_object_mut()
        .filter(|values| {
            values.len() == 2
                && values.contains_key(LOCAL_RESULT_PAYLOAD)
                && values.contains_key(LOCAL_RESULT_METADATA)
        })
        .map(|values| {
            let metadata = values
                .remove(LOCAL_RESULT_METADATA)
                .expect("checked local result metadata");
            let content = values
                .remove(LOCAL_RESULT_PAYLOAD)
                .expect("checked local result payload");
            (content, metadata)
        });
    let mut extra_metadata = local_metadata
        .as_ref()
        .map(|(_, metadata)| metadata.clone())
        .unwrap_or_else(|| json!({}));
    if let Some((content, _)) = local_metadata {
        payload = content;
    } else if let Some(metadata) = payload
        .as_object_mut()
        .and_then(|values| values.remove(LOCAL_RESULT_METADATA))
    {
        extra_metadata = metadata;
    }
    let freshness = store
        .read_freshness()
        .await
        .map_err(|error| ToolCallError::new(error.to_string()))?;
    let snapshot = freshness.latest_snapshot.as_ref();
    let mut edge_metadata = json!({
        "execution_source": "local",
        "store_generation": freshness.store_generation,
        "index_generation": freshness.index_generation,
        "snapshot_id": snapshot.map(|value| value.snapshot_id.as_str()),
        "snapshot_digest": snapshot.map(|value| value.snapshot_digest.as_str()),
        "snapshot_generation": snapshot.map(|value| value.imported_generation),
        "snapshot_complete": snapshot.map(|value| value.complete),
    });
    if let (Some(target), Some(extra)) = (edge_metadata.as_object_mut(), extra_metadata.as_object())
    {
        for (key, value) in extra {
            target.insert(key.clone(), value.clone());
        }
    }
    Ok(json!({
        "_meta": {
            "nmem-edge": edge_metadata
        },
        "content": [{"type": "text", "text": serde_json::to_string(&payload)
            .map_err(|error| ToolCallError::new(error.to_string()))?}],
        "isError": false
    }))
}
