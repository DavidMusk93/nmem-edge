use std::collections::BTreeSet;

use serde_json::Value;

use super::state::{OutboxWork, SyncAttempt};

pub(super) fn select_independent_work(candidates: Vec<OutboxWork>) -> Vec<OutboxWork> {
    select_independent(candidates, |work| lane_ids(&work.edge_id, &work.payload))
}

pub(super) fn select_independent_attempts(candidates: Vec<SyncAttempt>) -> Vec<SyncAttempt> {
    select_independent(candidates, |attempt| {
        lane_ids(&attempt.edge_id, &attempt.payload)
    })
}

fn select_independent<T>(candidates: Vec<T>, lanes_for: impl Fn(&T) -> BTreeSet<String>) -> Vec<T> {
    let mut reserved = BTreeSet::new();
    candidates
        .into_iter()
        .filter(|candidate| {
            let lanes = lanes_for(candidate);
            if lanes.iter().any(|lane| reserved.contains(lane)) {
                return false;
            }
            reserved.extend(lanes);
            true
        })
        .collect()
}

fn lane_ids(edge_id: &str, payload: &Value) -> BTreeSet<String> {
    let mut lanes = BTreeSet::from([edge_id.to_string()]);
    collect_payload_lanes(payload, None, &mut lanes);
    lanes
}

fn collect_payload_lanes(value: &Value, key: Option<&str>, lanes: &mut BTreeSet<String>) {
    match value {
        Value::String(value) if key.is_some_and(is_lane_reference) => {
            lanes.insert(value.clone());
        }
        Value::Array(values) => {
            for value in values {
                collect_payload_lanes(value, key, lanes);
            }
        }
        Value::Object(object) => {
            for (key, value) in object {
                collect_payload_lanes(value, Some(key), lanes);
            }
        }
        _ => {}
    }
}

fn is_lane_reference(key: &str) -> bool {
    matches!(
        key,
        "memory_id"
            | "memory_ids"
            | "source_memory_id"
            | "target_memory_id"
            | "old_memory_id"
            | "new_memory_id"
            | "authoritative_memory_id"
            | "entity_id"
            | "source_entity_id"
            | "target_entity_id"
            | "label_id"
            | "source_label_id"
            | "target_label_id"
    )
}
