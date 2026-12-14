use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::contract::{
    normalize_tools_manifest, remote_effect_matrix, sha256_hex, ContractError, PINNED_TOOLS_FIXTURE,
};

const MAX_DIAGNOSTIC_TOOL_NAMES: usize = 32;
const MAX_DIAGNOSTIC_NAME_CHARS: usize = 128;
const MAX_SERVER_VERSION_CHARS: usize = 128;
const SAFETY_ANNOTATIONS: [&str; 4] = [
    "destructiveHint",
    "idempotentHint",
    "openWorldHint",
    "readOnlyHint",
];
const SCHEMA_DOCUMENTATION_KEYS: [&str; 4] = ["$comment", "description", "examples", "title"];

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CompatibilityState {
    Unknown,
    Compatible,
    Additive,
    PushBlocked,
    PullBlocked,
    SplitBrain,
    Unreachable,
}

impl CompatibilityState {
    pub(crate) const ALL: [Self; 7] = [
        Self::Unknown,
        Self::Compatible,
        Self::Additive,
        Self::PushBlocked,
        Self::PullBlocked,
        Self::SplitBrain,
        Self::Unreachable,
    ];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Compatible => "compatible",
            Self::Additive => "additive",
            Self::PushBlocked => "push_blocked",
            Self::PullBlocked => "pull_blocked",
            Self::SplitBrain => "split_brain",
            Self::Unreachable => "unreachable",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectionCompatibility {
    Unchecked,
    Compatible,
    Blocked,
}

impl DirectionCompatibility {
    pub(crate) const ALL: [Self; 3] = [Self::Unchecked, Self::Compatible, Self::Blocked];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Unchecked => "unchecked",
            Self::Compatible => "compatible",
            Self::Blocked => "blocked",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CompatibilityReport {
    pub state: CompatibilityState,
    pub push: DirectionCompatibility,
    pub pull: DirectionCompatibility,
    pub server_version: String,
    pub remote_tool_count: usize,
    pub added_tool_count: usize,
    pub added_tools: Vec<String>,
    pub removed_tool_count: usize,
    pub removed_tools: Vec<String>,
    pub missing_required_tools: Vec<String>,
    pub changed_required_tools: Vec<String>,
    pub manifest_fingerprint: String,
    pub required_fingerprint: String,
}

pub fn classify_pinned_tools_contract(
    actual: &Value,
    server_version: &str,
) -> Result<CompatibilityReport, ContractError> {
    let expected = serde_json::from_slice(PINNED_TOOLS_FIXTURE)?;
    classify_tools_contract(&expected, actual, server_version)
}

pub fn classify_tools_contract(
    expected: &Value,
    actual: &Value,
    server_version: &str,
) -> Result<CompatibilityReport, ContractError> {
    let expected_tools = tool_map(expected)?;
    let actual_tools = tool_map(actual)?;
    let required_names = remote_effect_matrix()
        .into_iter()
        .map(|policy| policy.tool)
        .collect::<BTreeSet<_>>();

    let mut missing_required_tools = Vec::new();
    let mut changed_required_tools = Vec::new();
    let mut required_projection = Vec::with_capacity(required_names.len());
    for name in required_names {
        let expected_tool = expected_tools
            .get(name)
            .ok_or_else(|| ContractError::MissingRequiredTool(name.to_string()))?;
        match actual_tools.get(name) {
            Some(actual_tool) => {
                let expected_contract = required_contract(name, expected_tool);
                let actual_contract = required_contract(name, actual_tool);
                if !accepts_pinned_contract(&expected_contract, &actual_contract) {
                    changed_required_tools.push(name.to_string());
                }
                required_projection.push(actual_contract);
            }
            None => {
                missing_required_tools.push(name.to_string());
                required_projection.push(json!({"missing": true, "name": name}));
            }
        }
    }

    let added = actual_tools
        .keys()
        .filter(|name| !expected_tools.contains_key(*name))
        .map(String::as_str)
        .collect::<Vec<_>>();
    let removed = expected_tools
        .keys()
        .filter(|name| !actual_tools.contains_key(*name))
        .map(String::as_str)
        .collect::<Vec<_>>();
    let push_blocked = !missing_required_tools.is_empty() || !changed_required_tools.is_empty();
    let state = if push_blocked {
        CompatibilityState::PushBlocked
    } else if !added.is_empty() {
        CompatibilityState::Additive
    } else {
        CompatibilityState::Compatible
    };
    let normalized_required = serde_json::to_vec(&canonicalize_json(json!({
        "required_tools": required_projection
    })))?;

    Ok(CompatibilityReport {
        state,
        push: if push_blocked {
            DirectionCompatibility::Blocked
        } else {
            DirectionCompatibility::Compatible
        },
        pull: DirectionCompatibility::Unchecked,
        server_version: bounded_text(server_version, MAX_SERVER_VERSION_CHARS),
        remote_tool_count: actual_tools.len(),
        added_tool_count: added.len(),
        added_tools: bounded_names(&added),
        removed_tool_count: removed.len(),
        removed_tools: bounded_names(&removed),
        missing_required_tools,
        changed_required_tools,
        manifest_fingerprint: sha256_hex(&normalize_tools_manifest(actual)?),
        required_fingerprint: sha256_hex(&normalized_required),
    })
}

pub fn compare_transport_contracts(
    left: &CompatibilityReport,
    right: &CompatibilityReport,
) -> CompatibilityState {
    if left.required_fingerprint == right.required_fingerprint {
        CompatibilityState::Compatible
    } else {
        CompatibilityState::SplitBrain
    }
}

/// Every direct gateway call needs its own proven input and safety contract.
/// Reconciliation deliberately keeps its narrower, globally gated replay set.
pub(crate) fn incompatible_tools(
    expected: &Value,
    actual: &Value,
) -> Result<BTreeSet<String>, ContractError> {
    let expected_tools = tool_map(expected)?;
    let actual_tools = tool_map(actual)?;
    Ok(expected_tools
        .into_iter()
        .filter_map(|(name, expected)| {
            let compatible = actual_tools.get(&name).is_some_and(|actual| {
                accepts_pinned_contract(
                    &required_contract(&name, &expected),
                    &required_contract(&name, actual),
                )
            });
            (!compatible).then_some(name)
        })
        .collect())
}

fn tool_map(value: &Value) -> Result<BTreeMap<String, Value>, ContractError> {
    normalize_tools_manifest(value)?;
    let tools = value
        .get("tools")
        .and_then(Value::as_array)
        .or_else(|| value.pointer("/result/tools").and_then(Value::as_array))
        .ok_or(ContractError::MissingTools)?;
    Ok(tools
        .iter()
        .map(|tool| {
            (
                tool["name"]
                    .as_str()
                    .expect("normalization validated tool names")
                    .to_string(),
                tool.clone(),
            )
        })
        .collect())
}

fn accepts_pinned_contract(expected: &Value, actual: &Value) -> bool {
    let Some(expected_properties) = expected
        .pointer("/inputSchema/properties")
        .and_then(Value::as_object)
    else {
        return expected == actual;
    };
    let mut projected = actual.clone();
    if let Some(properties) = projected
        .pointer_mut("/inputSchema/properties")
        .and_then(Value::as_object_mut)
    {
        // Only new top-level arguments may be ignored. The complete required
        // list, existing constraints and safety annotations still compare
        // exactly, so a new required argument continues to block writes.
        properties.retain(|name, _| expected_properties.contains_key(name));
    }
    expected == &projected
}

fn required_contract(name: &str, tool: &Value) -> Value {
    let annotations = SAFETY_ANNOTATIONS
        .into_iter()
        .map(|key| {
            (
                key.to_string(),
                tool.pointer(&format!("/annotations/{key}"))
                    .cloned()
                    .unwrap_or(Value::Null),
            )
        })
        .collect::<Map<_, _>>();
    canonicalize_json(json!({
        "annotations": annotations,
        "inputSchema": semantic_schema(
            tool.get("inputSchema").cloned().unwrap_or(Value::Null)
        ),
        "name": name
    }))
}

fn bounded_names(names: &[&str]) -> Vec<String> {
    names
        .iter()
        .take(MAX_DIAGNOSTIC_TOOL_NAMES)
        .map(|name| bounded_text(name, MAX_DIAGNOSTIC_NAME_CHARS))
        .collect()
}

fn bounded_text(value: &str, max_chars: usize) -> String {
    value.chars().take(max_chars).collect()
}

fn semantic_schema(value: Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(Map::from_iter(
            object
                .into_iter()
                .filter(|(key, _)| !SCHEMA_DOCUMENTATION_KEYS.contains(&key.as_str()))
                .map(|(key, value)| (key, semantic_schema(value)))
                .collect::<BTreeMap<_, _>>(),
        )),
        Value::Array(values) => Value::Array(values.into_iter().map(semantic_schema).collect()),
        scalar => scalar,
    }
}

fn canonicalize_json(value: Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(Map::from_iter(
            object
                .into_iter()
                .map(|(key, value)| (key, canonicalize_json(value)))
                .collect::<BTreeMap<_, _>>(),
        )),
        Value::Array(values) => Value::Array(values.into_iter().map(canonicalize_json).collect()),
        scalar => scalar,
    }
}
