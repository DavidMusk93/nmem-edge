use serde_json::{json, Value};

use crate::mcp::{ToolCallError, ToolContext};
use crate::store::{ObjectQuery, Store};

use super::{object_payload, DomainResult};

pub(crate) async fn handle(
    store: &Store,
    context: &ToolContext,
    name: &str,
    _arguments: &Value,
) -> DomainResult {
    if name != "ontology_read" {
        return Err(ToolCallError::new(format!(
            "ontology domain does not own {name}"
        )));
    }
    read(store, context).await
}

pub(crate) async fn as_yaml(store: &Store, context: &ToolContext) -> DomainResult {
    let ontology = read(store, context).await?;
    Ok(json!({
        "path": "/ontology/ontology.yaml",
        "media_type": "application/yaml",
        "content": serde_json::to_string_pretty(&ontology)
            .map_err(|error| ToolCallError::new(error.to_string()))?
    }))
}

async fn read(store: &Store, context: &ToolContext) -> DomainResult {
    let settings = store
        .query_objects(ObjectQuery {
            space_id: context.space_id.clone(),
            object_types: vec!["Setting".to_string()],
            labels: vec![],
            text: Some("ontology".to_string()),
            limit: 10,
            offset: 0,
        })
        .await
        .map_err(store_error)?;
    let configured = settings.into_iter().find(|setting| {
        setting
            .remote_id
            .as_deref()
            .is_some_and(|id| id.contains("ontology"))
            || setting.canonical.get("ontology").is_some()
            || setting.canonical.get("object_types").is_some()
    });
    let Some(configured) = configured else {
        return Ok(json!({
            "configured": false,
            "message": "No ontology is configured. Use your best judgment with the standard entity types.",
            "revision": 0
        }));
    };
    let mut payload = object_payload(&configured);
    if let Some(payload) = payload.as_object_mut() {
        payload.insert("configured".to_string(), Value::Bool(true));
        payload
            .entry("revision".to_string())
            .or_insert_with(|| json!(configured.generation));
    }
    Ok(payload)
}

fn store_error(error: impl ToString) -> ToolCallError {
    ToolCallError::new(error.to_string())
}
