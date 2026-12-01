use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use super::state::{
    ConflictSemanticChange, ConflictSemanticDiff, ConflictSemanticSide, ConflictSemanticValue,
};

const MAX_SEMANTIC_CHANGES: usize = 32;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Candidate {
    Missing,
    Present {
        canonical_digest: String,
        canonical: Value,
    },
    Deleted {
        canonical_digest: String,
        prior_digest: String,
    },
}

impl Candidate {
    pub fn present(canonical: Value) -> Self {
        let canonical = canonicalize_json(canonical);
        let encoded = canonical.to_string();
        Self::Present {
            canonical_digest: sha256_hex(encoded.as_bytes()),
            canonical,
        }
    }

    pub fn deleted(prior_digest: &str) -> Self {
        let marker = canonicalize_json(json!({
            "deleted": true,
            "prior_digest": prior_digest,
        }));
        let encoded = marker.to_string();
        Self::Deleted {
            canonical_digest: sha256_hex(encoded.as_bytes()),
            prior_digest: prior_digest.to_string(),
        }
    }

    pub fn digest(&self) -> Option<&str> {
        match self {
            Self::Missing => None,
            Self::Present {
                canonical_digest, ..
            }
            | Self::Deleted {
                canonical_digest, ..
            } => Some(canonical_digest),
        }
    }

    pub fn canonical(&self) -> Option<Value> {
        match self {
            Self::Missing => None,
            Self::Present { canonical, .. } => Some(canonical.clone()),
            Self::Deleted { prior_digest, .. } => Some(canonicalize_json(json!({
                "deleted": true,
                "prior_digest": prior_digest,
            }))),
        }
    }

    pub fn is_deleted(&self) -> bool {
        matches!(self, Self::Deleted { .. })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "knowledge", content = "candidate", rename_all = "snake_case")]
pub enum RemoteCandidate {
    Known(Candidate),
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MergeAction {
    Coalesce,
    PushLocal,
    ApplyRemote,
    Conflict,
    Hold,
}

pub fn three_way_merge(
    base: &Candidate,
    local: &Candidate,
    remote: &RemoteCandidate,
) -> MergeAction {
    let RemoteCandidate::Known(remote) = remote else {
        return MergeAction::Hold;
    };
    if local == remote {
        return MergeAction::Coalesce;
    }
    if local == base {
        return MergeAction::ApplyRemote;
    }
    if remote == base {
        return MergeAction::PushLocal;
    }
    if matches!(base, Candidate::Missing) {
        if matches!(local, Candidate::Missing) {
            return MergeAction::ApplyRemote;
        }
        if matches!(remote, Candidate::Missing) {
            return MergeAction::PushLocal;
        }
    }
    MergeAction::Conflict
}

pub(crate) fn conflict_semantic_diff(
    object_type: &str,
    base: &Candidate,
    local: &Candidate,
    remote: Option<&Candidate>,
) -> ConflictSemanticDiff {
    let (base, base_fields) = semantic_side(object_type, Some(base));
    let (local, local_fields) = semantic_side(object_type, Some(local));
    let (remote, remote_fields) = semantic_side(object_type, remote);
    let paths = base_fields
        .keys()
        .chain(local_fields.keys())
        .chain(remote_fields.keys())
        .cloned()
        .collect::<BTreeSet<_>>();
    let mut changes = Vec::new();
    for path in paths {
        let base_value = base_fields.get(&path).cloned().unwrap_or_else(absent_value);
        let local_value = local_fields
            .get(&path)
            .cloned()
            .unwrap_or_else(absent_value);
        let remote_value = remote_fields
            .get(&path)
            .cloned()
            .unwrap_or_else(|| unknown_value(remote.knowledge == "unknown"));
        if base_value == local_value && local_value == remote_value {
            continue;
        }
        changes.push(ConflictSemanticChange {
            path,
            base: base_value,
            local: local_value,
            remote: remote_value,
        });
    }
    let omitted_changes =
        u32::try_from(changes.len().saturating_sub(MAX_SEMANTIC_CHANGES)).unwrap_or(u32::MAX);
    changes.truncate(MAX_SEMANTIC_CHANGES);
    let digest_input = json!({
        "version": 1,
        "object_type": object_type,
        "base": base,
        "local": local,
        "remote": remote,
        "changes": changes,
        "omitted_changes": omitted_changes,
    });
    let digest = domain_digest("nmem-edge-conflict-diff/v1", &digest_input);
    ConflictSemanticDiff {
        version: 1,
        object_type: object_type.to_string(),
        base,
        local,
        remote,
        changes,
        omitted_changes,
        digest,
    }
}

pub(crate) fn candidate_binding_digest(candidate: &Candidate) -> String {
    domain_digest(
        "nmem-edge-conflict-candidate/v1",
        &serde_json::to_value(candidate).expect("candidate serialization is infallible"),
    )
}

fn semantic_side(
    object_type: &str,
    candidate: Option<&Candidate>,
) -> (
    ConflictSemanticSide,
    BTreeMap<String, ConflictSemanticValue>,
) {
    let Some(candidate) = candidate else {
        let fields = BTreeMap::from([("$state".to_string(), unknown_value(true))]);
        return (
            ConflictSemanticSide {
                knowledge: "unknown".to_string(),
                state: None,
                candidate_digest: None,
                canonical_digest: None,
                semantic_digest: None,
            },
            fields,
        );
    };
    let state = match candidate {
        Candidate::Missing => "missing",
        Candidate::Present { .. } => "present",
        Candidate::Deleted { .. } => "deleted",
    };
    let mut fields = BTreeMap::from([(
        "$state".to_string(),
        semantic_value(&Value::String(state.to_string())),
    )]);
    match candidate {
        Candidate::Missing => {}
        Candidate::Deleted { prior_digest, .. } => {
            fields.insert(
                "$prior_digest".to_string(),
                semantic_value(&Value::String(prior_digest.clone())),
            );
        }
        Candidate::Present { canonical, .. } => {
            let properties = canonical.get("properties").unwrap_or(canonical);
            match semantic_fields(object_type) {
                Some(names) => {
                    for name in names {
                        let value = properties.get(*name).or_else(|| canonical.get(*name));
                        if *name == "space_id" {
                            let normalized = value
                                .and_then(Value::as_str)
                                .filter(|value| !value.is_empty())
                                .unwrap_or("default");
                            fields.insert(
                                (*name).to_string(),
                                semantic_value(&Value::String(normalized.to_string())),
                            );
                        } else if *name == "labels" {
                            if let Some(value) = value {
                                fields.insert(
                                    (*name).to_string(),
                                    semantic_value(&normalized_labels(value)),
                                );
                            }
                        } else if let Some(value) = value {
                            fields.insert((*name).to_string(), semantic_value(value));
                        }
                    }
                }
                None => {
                    fields.insert("$".to_string(), semantic_value(canonical));
                }
            }
        }
    }
    let semantic_digest = domain_digest(
        "nmem-edge-conflict-semantic/v1",
        &serde_json::to_value(&fields).expect("semantic field serialization is infallible"),
    );
    (
        ConflictSemanticSide {
            knowledge: "known".to_string(),
            state: Some(state.to_string()),
            candidate_digest: Some(candidate_binding_digest(candidate)),
            canonical_digest: candidate.digest().map(str::to_string),
            semantic_digest: Some(semantic_digest),
        },
        fields,
    )
}

fn normalized_labels(value: &Value) -> Value {
    let Some(labels) = value.as_array() else {
        return value.clone();
    };
    Value::Array(
        labels
            .iter()
            .filter_map(Value::as_str)
            .map(|label| label.replace('_', "-"))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(Value::String)
            .collect(),
    )
}

fn semantic_fields(object_type: &str) -> Option<&'static [&'static str]> {
    match object_type {
        "Memory" => Some(&[
            "content",
            "event_end",
            "event_start",
            "importance",
            "is_latest",
            "labels",
            "source",
            "space_id",
            "temporal_context",
            "title",
            "unit_type",
        ]),
        "Entity" => Some(&[
            "aliases",
            "confidence",
            "description",
            "entity_created",
            "entity_ended",
            "entity_type",
            "id",
            "metadata",
            "name",
            "space_id",
            "temporal_confidence",
            "temporal_context",
            "temporal_precision",
        ]),
        "Label" => Some(&[
            "canonical_name",
            "color",
            "description",
            "id",
            "metadata",
            "name",
        ]),
        "Community" => Some(&[
            "ai_summary",
            "algorithm",
            "community_id",
            "description",
            "id",
            "name",
            "resolution",
            "summary_evidence_fingerprint",
        ]),
        "Source" => Some(&[
            "error_message",
            "file_path",
            "id",
            "lifecycle_state",
            "metadata",
            "mime_type",
            "original_name",
            "parsed_path",
            "section_tree",
            "sha256",
            "size_bytes",
            "source_type",
            "source_url",
            "space_id",
            "summary",
            "version",
        ]),
        "Thread" => Some(&[
            "id",
            "import_date",
            "metadata",
            "participants",
            "project",
            "source",
            "space_id",
            "summary",
            "thread_id",
            "title",
            "tool_version",
            "workspace",
        ]),
        "ThreadIdentity" => Some(&["id", "source", "space_id", "thread_id", "thread_node_id"]),
        "Skill" => Some(&[
            "description",
            "id",
            "lifecycle_state",
            "memory_ids",
            "name",
            "purpose",
            "source_ids",
            "space_id",
            "thread_ids",
            "triggers",
            "version",
        ]),
        _ => None,
    }
}

fn semantic_value(value: &Value) -> ConflictSemanticValue {
    let value = canonicalize_json(value.clone());
    let kind = match &value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    };
    let item_count = match &value {
        Value::String(value) => Some(u64::try_from(value.len()).unwrap_or(u64::MAX)),
        Value::Array(value) => Some(u64::try_from(value.len()).unwrap_or(u64::MAX)),
        Value::Object(value) => Some(u64::try_from(value.len()).unwrap_or(u64::MAX)),
        _ => None,
    };
    ConflictSemanticValue {
        kind: kind.to_string(),
        digest: Some(domain_digest("nmem-edge-conflict-value/v1", &value)),
        item_count,
    }
}

fn absent_value() -> ConflictSemanticValue {
    ConflictSemanticValue {
        kind: "absent".to_string(),
        digest: None,
        item_count: None,
    }
}

fn unknown_value(unknown: bool) -> ConflictSemanticValue {
    if unknown {
        ConflictSemanticValue {
            kind: "unknown".to_string(),
            digest: None,
            item_count: None,
        }
    } else {
        absent_value()
    }
}

fn domain_digest(domain: &str, value: &Value) -> String {
    let mut encoded = Vec::with_capacity(domain.len() + 1 + 256);
    encoded.extend_from_slice(domain.as_bytes());
    encoded.push(0);
    encoded.extend_from_slice(
        &serde_json::to_vec(value).expect("semantic evidence serialization is infallible"),
    );
    sha256_hex(&encoded)
}

pub(crate) fn canonicalize_json(value: Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(Map::from_iter(
            object
                .into_iter()
                .map(|(key, value)| (key, canonicalize_json(value))),
        )),
        Value::Array(values) => Value::Array(values.into_iter().map(canonicalize_json).collect()),
        scalar => scalar,
    }
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{conflict_semantic_diff, Candidate};
    use serde_json::json;

    #[test]
    fn conflict_diff_is_family_aware_deterministic_and_redacted() {
        let base = Candidate::present(json!({
            "id": "memory-a",
            "type": "Memory",
            "space_id": "",
            "content": "private base",
            "labels": ["alpha_beta", "stable"],
            "updated_at": "volatile-base"
        }));
        let local = Candidate::present(json!({
            "id": "memory-a",
            "type": "Memory",
            "space_id": "default",
            "content": "private local",
            "labels": ["stable", "alpha-beta"],
            "updated_at": "volatile-local"
        }));
        let remote = Candidate::present(json!({
            "id": "memory-a",
            "type": "Memory",
            "space_id": "default",
            "content": "private remote",
            "labels": ["alpha-beta", "stable"],
            "updated_at": "volatile-remote"
        }));

        let first = conflict_semantic_diff("Memory", &base, &local, Some(&remote));
        let second = conflict_semantic_diff("Memory", &base, &local, Some(&remote));
        assert_eq!(first, second);
        assert_eq!(first.version, 1);
        assert_eq!(first.object_type, "Memory");
        assert_eq!(
            first
                .changes
                .iter()
                .map(|change| change.path.as_str())
                .collect::<Vec<_>>(),
            ["content"]
        );
        assert_eq!(first.omitted_changes, 0);
        assert_eq!(first.digest.len(), 64);

        let encoded = serde_json::to_string(&first).unwrap();
        for private in [
            "private base",
            "private local",
            "private remote",
            "volatile",
        ] {
            assert!(!encoded.contains(private));
        }
    }

    #[test]
    fn conflict_diff_projects_skill_fields_without_exposing_values() {
        let base = Candidate::present(json!({
            "id": "skill-a",
            "type": "Skill",
            "space_id": "default",
            "name": "private base name",
            "description": "stable description",
            "updated_at": "volatile-base"
        }));
        let local = Candidate::present(json!({
            "id": "skill-a",
            "type": "Skill",
            "space_id": "default",
            "name": "private local name",
            "description": "stable description",
            "updated_at": "volatile-local"
        }));
        let remote = Candidate::present(json!({
            "id": "skill-a",
            "type": "Skill",
            "space_id": "default",
            "name": "private remote name",
            "description": "stable description",
            "updated_at": "volatile-remote"
        }));

        let diff = conflict_semantic_diff("Skill", &base, &local, Some(&remote));
        assert_eq!(
            diff.changes
                .iter()
                .map(|change| change.path.as_str())
                .collect::<Vec<_>>(),
            ["name"]
        );
        let encoded = serde_json::to_string(&diff).unwrap();
        assert!(!encoded.contains("private"));
        assert!(!encoded.contains("volatile"));
    }

    #[test]
    fn conflict_diff_distinguishes_unknown_missing_and_deleted() {
        let missing = Candidate::Missing;
        let deleted = Candidate::deleted(&"a".repeat(64));

        let unknown = conflict_semantic_diff("Memory", &missing, &deleted, None);
        assert_eq!(unknown.remote.knowledge, "unknown");
        assert!(unknown.changes.iter().any(|change| change.path == "$state"));

        let known_missing =
            conflict_semantic_diff("Memory", &missing, &deleted, Some(&Candidate::Missing));
        assert_eq!(known_missing.remote.knowledge, "known");
        assert_ne!(unknown.digest, known_missing.digest);
    }
}
