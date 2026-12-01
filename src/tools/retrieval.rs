use std::collections::BTreeMap;

use serde_json::{json, Value};

use crate::contract::sha256_hex;
use crate::mcp::{ToolCallError, ToolContext};
use crate::store::{SearchPage, SearchQuery, Store, StoreFreshness, StoredObject};

use super::{local_result, object_payload, properties};

pub(crate) struct CompiledMemoryRetrieval {
    pub query: SearchQuery,
    normalized_query: String,
    spec_digest: String,
    filter_digest: String,
}

pub(crate) struct ContextManifest {
    pub payload: Value,
    pub markdown: String,
    pub metadata: Value,
}

pub(crate) fn compile_memory_retrieval(
    context: &ToolContext,
    arguments: &Value,
) -> CompiledMemoryRetrieval {
    let normalized_query = arguments
        .get("query")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or_default()
        .to_string();
    let labels = normalized_csv(arguments, "filter_labels");
    let unit_types = normalized_csv(arguments, "unit_type");
    let temporal_contexts = normalized_csv(arguments, "temporal_context");
    let metadata_filters = arguments
        .get("metadata_filters")
        .and_then(Value::as_str)
        .map(parse_metadata_filters)
        .unwrap_or_default();
    let recorded_from_unix_ms = arguments
        .get("recorded_date_from")
        .and_then(Value::as_str)
        .and_then(|date| date_boundary_ms(date, false));
    let recorded_to_unix_ms = arguments
        .get("recorded_date_to")
        .and_then(Value::as_str)
        .and_then(|date| date_boundary_ms(date, true));
    let event_start_from = arguments
        .get("event_date_from")
        .and_then(Value::as_str)
        .map(str::to_string);
    let event_start_to = arguments
        .get("event_date_to")
        .and_then(Value::as_str)
        .map(str::to_string);
    let confidence_threshold = arguments
        .get("confidence_threshold")
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite())
        .unwrap_or(0.0)
        .clamp(0.0, 1.0);
    let limit = arguments
        .get("limit")
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(10)
        .clamp(1, 20);
    let filters = json!({
        "confidence_threshold": confidence_threshold,
        "event_start_from": event_start_from,
        "event_start_to": event_start_to,
        "labels": labels,
        "metadata": metadata_filters,
        "recorded_from_unix_ms": recorded_from_unix_ms,
        "recorded_to_unix_ms": recorded_to_unix_ms,
        "temporal_contexts": temporal_contexts,
        "unit_types": unit_types,
    });
    let spec = json!({
        "filters": filters,
        "kind": "memory_search",
        "limit": limit,
        "mode": arguments.get("mode").and_then(Value::as_str).unwrap_or("normal"),
        "query": normalized_query,
        "space_id": context.space_id,
        "version": 1,
    });
    CompiledMemoryRetrieval {
        query: SearchQuery {
            query: (!normalized_query.is_empty()).then(|| normalized_query.clone()),
            space_id: context.space_id.clone(),
            labels,
            unit_types,
            temporal_contexts,
            metadata_filters,
            recorded_from_unix_ms,
            recorded_to_unix_ms,
            event_start_from,
            event_start_to,
            confidence_threshold,
            limit,
        },
        normalized_query: normalized_query.clone(),
        spec_digest: digest_json(&spec),
        filter_digest: digest_json(&filters),
    }
}

pub(crate) fn memory_result(
    payload: Value,
    compiled: &CompiledMemoryRetrieval,
    page: &SearchPage,
) -> Value {
    let citations = page
        .results
        .iter()
        .map(|result| {
            json!({
                "canonical_digest": result.canonical_digest,
                "edge_id": result.edge_id,
            })
        })
        .collect::<Vec<_>>();
    let mut receipt =
        serde_json::to_value(&page.receipt).expect("serializing a search receipt cannot fail");
    let receipt_object = receipt
        .as_object_mut()
        .expect("a search receipt serializes as an object");
    receipt_object.insert("citations".to_string(), json!(citations));
    receipt_object.insert("filter_digest".to_string(), json!(compiled.filter_digest));
    receipt_object.insert(
        "normalized_query".to_string(),
        json!(compiled.normalized_query),
    );
    receipt_object.insert(
        "query_digest".to_string(),
        json!(sha256_hex(compiled.normalized_query.as_bytes())),
    );
    receipt_object.insert("spec_digest".to_string(), json!(compiled.spec_digest));
    local_result(
        payload,
        json!({
            "index_generation": page.receipt.index_generation,
            "retrieval": receipt,
            "store_generation": page.receipt.store_generation,
        }),
    )
}

pub(crate) async fn compile_context_manifest(
    store: &Store,
    context: &ToolContext,
    include_working_memory: bool,
) -> Result<ContextManifest, ToolCallError> {
    let snapshot = store
        .read_context_retrieval_snapshot(&context.space_id, include_working_memory)
        .await
        .map_err(|error| ToolCallError::new(error.to_string()))?;
    let working = include_working_memory.then(|| {
        let content = snapshot
            .working_memory
            .as_ref()
            .and_then(|record| properties(&record.canonical).get("content"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        (
            json!({
                "exists": snapshot.working_memory.is_some(),
                "content": content,
                "date": Value::Null,
                "space_id": context.space_id,
            }),
            snapshot.working_memory,
        )
    });
    Ok(build_context_manifest(
        context,
        include_working_memory,
        working,
        snapshot.rules,
        snapshot.freshness,
    ))
}

fn build_context_manifest(
    context: &ToolContext,
    include_working_memory: bool,
    working: Option<(Value, Option<StoredObject>)>,
    rules: Vec<StoredObject>,
    freshness: StoreFreshness,
) -> ContextManifest {
    let store_generation = freshness.store_generation;
    let index_generation = freshness.index_generation;
    let snapshot = freshness.latest_snapshot.as_ref();
    let rule_payloads = rules.iter().map(object_payload).collect::<Vec<_>>();
    let working_payload = working.as_ref().map(|(payload, _)| payload.clone());
    let payload = json!({
        "owner": {"principal_id": context.principal_id},
        "agent": {"agent_id": context.agent_id, "source_app": context.source_app},
        "active_space": {"id": context.space_id},
        "rules": rule_payloads,
        "working_memory": working_payload,
        "paths": {
            "memories": "/memories",
            "threads": "/threads",
            "sources": "/sources",
            "skills": "/skills",
            "working_memory": "/working-memory/current.md"
        }
    });
    let mut citations = rules
        .iter()
        .map(|rule| {
            json!({
                "canonical_digest": rule.canonical_digest,
                "edge_id": rule.edge_id,
            })
        })
        .collect::<Vec<_>>();
    if let Some((_, Some(record))) = &working {
        citations.push(json!({
            "canonical_digest": record.canonical_digest,
            "edge_id": record.edge_id,
        }));
    }
    citations.sort_by(|left, right| left["edge_id"].as_str().cmp(&right["edge_id"].as_str()));
    let spec = json!({
        "include_working_memory": include_working_memory,
        "kind": "context_bundle",
        "principal_id": context.principal_id,
        "agent_id": context.agent_id,
        "source_app": context.source_app,
        "space_id": context.space_id,
        "version": 1,
    });
    let manifest = json!({
        "citations": citations,
        "payload": payload,
        "spec": spec,
        "store_generation": store_generation,
        "index_generation": index_generation,
        "snapshot": snapshot,
    });
    let manifest_digest = digest_json(&manifest);
    let returned = citations.len() as u64;
    let metadata = json!({
        "index_generation": index_generation,
        "retrieval": {
            "citations": citations,
            "complete": true,
            "completeness": "complete",
            "context_manifest_digest": manifest_digest,
            "examined": returned,
            "filter_digest": digest_json(&json!({"include_working_memory": include_working_memory})),
            "index_generation": index_generation,
            "matched": returned,
            "omitted": 0,
            "returned": returned,
            "spec_digest": digest_json(&spec),
            "stop_reason": "exhausted",
            "store_generation": store_generation,
            "truncated": false,
        },
        "snapshot_complete": snapshot.map(|value| value.complete),
        "snapshot_digest": snapshot.map(|value| value.snapshot_digest.as_str()),
        "snapshot_generation": snapshot.map(|value| value.imported_generation),
        "snapshot_id": snapshot.map(|value| value.snapshot_id.as_str()),
        "store_generation": store_generation,
    });
    ContextManifest {
        markdown: render_context_markdown(&payload),
        payload,
        metadata,
    }
}

fn render_context_markdown(payload: &Value) -> String {
    let mut output = format!(
        "# Context Bundle\n\nSpace: `{}`\n\nAgent: `{}`\n\nOwner: `{}`\n",
        payload["active_space"]["id"].as_str().unwrap_or_default(),
        payload["agent"]["agent_id"].as_str().unwrap_or_default(),
        payload["owner"]["principal_id"]
            .as_str()
            .unwrap_or_default(),
    );
    output.push_str("\n## Rules\n");
    let mut rule_texts = Vec::new();
    collect_rule_texts(&payload["rules"], &mut rule_texts);
    if rule_texts.is_empty() {
        output.push_str("\nNo active rules.\n");
    } else {
        for rule in rule_texts {
            output.push_str("\n- ");
            output.push_str(&rule.replace('\n', " "));
        }
        output.push('\n');
    }
    output.push_str("\n## Working Memory\n\n");
    let working_content = payload["working_memory"]["content"]
        .as_str()
        .unwrap_or_default();
    if working_content.is_empty() {
        output.push_str("No current Working Memory.\n");
    } else {
        output.push_str(working_content);
        if !working_content.ends_with('\n') {
            output.push('\n');
        }
    }
    output.push_str("\n## Paths\n");
    if let Some(paths) = payload["paths"].as_object() {
        for (name, path) in paths {
            output.push_str(&format!(
                "\n- {name}: `{}`",
                path.as_str().unwrap_or_default()
            ));
        }
        output.push('\n');
    }
    output
}

fn collect_rule_texts(value: &Value, output: &mut Vec<String>) {
    match value {
        Value::Array(values) => {
            for value in values {
                collect_rule_texts(value, output);
            }
        }
        Value::Object(values) => {
            if let Some(text) = values.get("text").and_then(Value::as_str) {
                output.push(text.to_string());
            }
            for value in values.values() {
                collect_rule_texts(value, output);
            }
        }
        _ => {}
    }
}

fn normalized_csv(arguments: &Value, name: &str) -> Vec<String> {
    let mut values = arguments
        .get(name)
        .and_then(Value::as_str)
        .into_iter()
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    values.sort();
    values.dedup();
    values
}

fn parse_metadata_filters(value: &str) -> BTreeMap<String, String> {
    value
        .split(',')
        .filter_map(|entry| entry.split_once('='))
        .map(|(key, value)| (key.trim().to_string(), value.trim().to_string()))
        .collect()
}

fn digest_json(value: &Value) -> String {
    let canonical = crate::store::canonicalize_json(value.clone());
    sha256_hex(
        serde_json::to_vec(&canonical)
            .expect("serializing canonical retrieval metadata cannot fail")
            .as_slice(),
    )
}

fn date_boundary_ms(value: &str, upper: bool) -> Option<i64> {
    let mut parts = value.split('-');
    let year = parts.next()?.parse::<i64>().ok()?;
    let month = parts
        .next()
        .and_then(|part| part.parse::<i64>().ok())
        .unwrap_or(if upper { 12 } else { 1 });
    let day = parts
        .next()
        .and_then(|part| part.parse::<i64>().ok())
        .unwrap_or(if upper { days_in_month(year, month) } else { 1 });
    if !(1..=12).contains(&month) || !(1..=days_in_month(year, month)).contains(&day) {
        return None;
    }
    let adjusted_year = year - i64::from(month <= 2);
    let era = adjusted_year.div_euclid(400);
    let year_of_era = adjusted_year - era * 400;
    let adjusted_month = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * adjusted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    days.checked_mul(86_400_000)?
        .checked_add(if upper { 86_399_999 } else { 0 })
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}
