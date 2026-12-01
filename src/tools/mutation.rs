use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Map, Value};
use uuid::Uuid;

use crate::contract::sha256_hex;
use crate::mcp::{ToolCallError, ToolContext};
use crate::store::{
    DomainMutationRequest, MutationEffect, MutationFault, ObjectWrite, OperationState, Store,
    StoredObject,
};

use super::{properties, with_local_metadata, DomainResult};

pub(crate) const TOMBSTONE_RETENTION_MS: i64 = 90 * 24 * 60 * 60 * 1_000;

pub(crate) fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or_default()
}

pub(crate) fn new_id(prefix: &str) -> String {
    format!("{prefix}_{}", Uuid::new_v4().simple())
}

pub(crate) fn deterministic_id(prefix: &str, parts: &[&str]) -> String {
    let digest = sha256_hex(parts.join("\0").as_bytes());
    format!("{prefix}_{}", &digest[..32])
}

pub(crate) fn intent_id(context: &ToolContext, operation: &str, prefix: &str) -> String {
    context.request_id.as_deref().map_or_else(
        || new_id(prefix),
        |request_id| {
            deterministic_id(
                prefix,
                &[
                    operation,
                    &context.principal_id,
                    &context.space_id,
                    request_id,
                ],
            )
        },
    )
}

pub(crate) fn object_write(
    edge_id: impl Into<String>,
    object_type: impl Into<String>,
    canonical: Value,
    labels: Vec<String>,
    recorded_at_unix_ms: Option<i64>,
    event_start: Option<String>,
) -> ObjectWrite {
    ObjectWrite {
        edge_id: edge_id.into(),
        object_type: object_type.into(),
        canonical,
        labels,
        recorded_at_unix_ms,
        event_start,
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn commit(
    store: &Store,
    context: &ToolContext,
    operation: &str,
    arguments: &Value,
    subject_edge_id: String,
    result: Value,
    state: OperationState,
    effects: Vec<MutationEffect>,
    _stable_receipt_key: Option<&str>,
) -> DomainResult {
    let receipt_id = request_receipt_id(context, operation).unwrap_or_else(|| new_id("receipt"));
    let operation_id = deterministic_id("operation", &[&receipt_id]);
    let outcome = store
        .apply_domain_mutation(
            DomainMutationRequest {
                receipt_id: receipt_id.clone(),
                operation_id: operation_id.clone(),
                operation: operation.to_string(),
                operation_key: receipt_id,
                principal_id: context.principal_id.clone(),
                space_id: context.space_id.clone(),
                subject_edge_id,
                input: arguments.clone(),
                result,
                state,
                effects,
                now_unix_ms: now_unix_ms(),
            },
            MutationFault::None,
        )
        .await
        .map_err(|error| ToolCallError::new(error.to_string()))?;
    Ok(outcome_payload(outcome))
}

pub(crate) async fn replay(
    store: &Store,
    context: &ToolContext,
    operation: &str,
    arguments: &Value,
) -> Result<Option<Value>, ToolCallError> {
    let Some(receipt_id) = request_receipt_id(context, operation) else {
        return Ok(None);
    };
    store
        .replay_domain_mutation(
            &receipt_id,
            operation,
            &context.principal_id,
            &context.space_id,
            arguments,
        )
        .await
        .map(|outcome| outcome.map(outcome_payload))
        .map_err(|error| ToolCallError::new(error.to_string()))
}

fn request_receipt_id(context: &ToolContext, operation: &str) -> Option<String> {
    context.request_id.as_deref().map(|request_id| {
        deterministic_id(
            "receipt",
            &[
                operation,
                &context.principal_id,
                &context.space_id,
                request_id,
            ],
        )
    })
}

fn outcome_payload(outcome: crate::store::DomainMutationOutcome) -> Value {
    let mutation_status = outcome.mutation_status.clone();
    let mut payload = match outcome.result {
        Value::Object(values) => values,
        value => Map::from_iter([("result".to_string(), value)]),
    };
    payload.insert("operation_id".to_string(), json!(outcome.operation_id));
    payload.insert("replayed".to_string(), json!(outcome.replayed));
    payload.insert("generation".to_string(), json!(outcome.generation));
    payload
        .entry("status".to_string())
        .or_insert_with(|| json!(outcome.state.as_str()));
    let payload = Value::Object(payload);
    match mutation_status {
        Some(status) => with_local_metadata(payload, json!({"mutation": status})),
        None => payload,
    }
}

pub(crate) async fn require_object(
    store: &Store,
    context: &ToolContext,
    object_id: &str,
    expected_type: &str,
) -> Result<StoredObject, ToolCallError> {
    store
        .read_object(&context.space_id, object_id)
        .await
        .map_err(|error| ToolCallError::new(error.to_string()))?
        .filter(|object| object.object_type == expected_type)
        .ok_or_else(|| {
            ToolCallError::new(format!(
                "{expected_type} {object_id} does not exist in Space {}",
                context.space_id
            ))
        })
}

pub(crate) fn patched_canonical(object: &StoredObject, changes: &[(&str, Value)]) -> Value {
    let mut canonical = properties(&object.canonical)
        .as_object()
        .cloned()
        .unwrap_or_default();
    for (field, value) in changes {
        canonical.insert((*field).to_string(), value.clone());
    }
    Value::Object(canonical)
}

pub(crate) fn preview_plan_id(
    operation: &str,
    generation: u64,
    arguments: &Value,
) -> Result<String, ToolCallError> {
    let mut arguments = arguments.clone();
    if let Some(arguments) = arguments.as_object_mut() {
        arguments.remove("dry_run");
        arguments.remove("plan_id");
        arguments.remove("preview");
    }
    let encoded = serde_json::to_vec(&json!({
        "arguments": arguments,
        "generation": generation,
        "operation": operation,
    }))
    .map_err(|error| ToolCallError::new(error.to_string()))?;
    Ok(deterministic_id("plan", &[&sha256_hex(&encoded)]))
}

pub(crate) fn parse_rfc3339_millis(value: &str) -> Option<i64> {
    if value.len() < 19
        || value.as_bytes().get(4) != Some(&b'-')
        || value.as_bytes().get(7) != Some(&b'-')
        || !matches!(value.as_bytes().get(10), Some(b'T' | b' '))
        || value.as_bytes().get(13) != Some(&b':')
        || value.as_bytes().get(16) != Some(&b':')
    {
        return None;
    }
    let year = value.get(0..4)?.parse::<i64>().ok()?;
    let month = value.get(5..7)?.parse::<i64>().ok()?;
    let day = value.get(8..10)?.parse::<i64>().ok()?;
    let hour = value.get(11..13)?.parse::<i64>().ok()?;
    let minute = value.get(14..16)?.parse::<i64>().ok()?;
    let second = value.get(17..19)?.parse::<i64>().ok()?;
    if !(1..=12).contains(&month)
        || !(1..=days_in_month(year, month)).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    let mut cursor = 19;
    let mut milliseconds = 0_i64;
    if value.as_bytes().get(cursor) == Some(&b'.') {
        cursor += 1;
        let end = value[cursor..]
            .find(|character: char| !character.is_ascii_digit())
            .map(|relative| cursor + relative)
            .unwrap_or(value.len());
        let fraction = value.get(cursor..end)?;
        if fraction.is_empty() {
            return None;
        }
        let normalized = format!("{fraction:0<3}");
        milliseconds = normalized.get(..3)?.parse::<i64>().ok()?;
        cursor = end;
    }
    let offset_seconds = match value.get(cursor..)? {
        "Z" => 0,
        offset
            if offset.len() == 6
                && matches!(offset.as_bytes().first(), Some(b'+' | b'-'))
                && offset.as_bytes().get(3) == Some(&b':') =>
        {
            let hours = offset.get(1..3)?.parse::<i64>().ok()?;
            let minutes = offset.get(4..6)?.parse::<i64>().ok()?;
            if hours > 23 || minutes > 59 {
                return None;
            }
            let seconds = hours * 3_600 + minutes * 60;
            if offset.starts_with('-') {
                -seconds
            } else {
                seconds
            }
        }
        _ => return None,
    };
    let adjusted_year = year - i64::from(month <= 2);
    let era = adjusted_year.div_euclid(400);
    let year_of_era = adjusted_year - era * 400;
    let adjusted_month = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * adjusted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    let days = era * 146_097 + day_of_era - 719_468;
    let local_seconds = days
        .checked_mul(86_400)?
        .checked_add(hour * 3_600 + minute * 60 + second)?;
    local_seconds
        .checked_sub(offset_seconds)?
        .checked_mul(1_000)?
        .checked_add(milliseconds)
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}
