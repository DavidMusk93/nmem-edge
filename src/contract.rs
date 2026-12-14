use std::collections::{BTreeMap, BTreeSet};
use std::io::{Cursor, Read, Seek, Write};

use rusqlite::Connection;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use thiserror::Error;
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipArchive, ZipWriter};

pub const PINNED_TOOL_COUNT: usize = 63;
pub const PINNED_READ_ONLY_TOOLS: usize = 39;
pub const PINNED_NON_READ_ONLY_TOOLS: usize = 24;
pub const PINNED_SERVER_VERSION: &str = "0.10.116";
pub const PINNED_TOOLS_FIXTURE: &[u8] =
    include_bytes!("../tests/fixtures/tools-list-0.10.116.json");
// Gateway discovery follows the owner API independently of the local replica
// and replay contract, whose supported domains remain pinned above.
pub const OWNER_SERVER_VERSION: &str = "0.10.137";
pub const OWNER_TOOLS_FIXTURE: &[u8] = include_bytes!("../tests/fixtures/tools-list-0.10.137.json");
pub const PINNED_MANIFEST_SHA256: &str =
    "bc867de3ab112af1899b41a04a5e8e59e061adb8e7cb788c41997c32a941d922";

const TOOL_NAMES: [&str; PINNED_TOOL_COUNT] = [
    "analyze_artifact_data",
    "analyze_source_data",
    "check_claims",
    "compute_subgraph_pagerank",
    "create_artifact",
    "create_skill",
    "entity_delete",
    "entity_merge",
    "entity_search",
    "explore_graph",
    "find_bridge_nodes",
    "find_entity_relations",
    "find_skills",
    "get_community_details",
    "get_memory_by_id",
    "get_node_details",
    "get_space_profile",
    "get_wiki_page",
    "graph_stats",
    "label_delete",
    "label_merge",
    "library_add",
    "list_communities",
    "list_crystals",
    "list_memory_labels",
    "list_spaces",
    "list_timeline_reviews",
    "mem_fs",
    "memory_add",
    "memory_delete",
    "memory_evolves_chain",
    "memory_evolves_revise",
    "memory_neighbors",
    "memory_relation_add",
    "memory_relation_delete",
    "memory_relation_list",
    "memory_relation_suggest",
    "memory_relation_update",
    "memory_search",
    "memory_supersede",
    "memory_update",
    "ontology_read",
    "propose_skill_improvement",
    "query_by_labels",
    "query_library",
    "query_shortest_path",
    "query_sources",
    "read_artifact_content",
    "read_context_bundle",
    "read_source_content",
    "read_working_memory",
    "report_skill_outcome",
    "resolve_timeline_review",
    "save_thread_attachment",
    "schedule_follow_up",
    "search_artifact_chunks",
    "search_source_chunks",
    "search_thread_messages",
    "suggest_skill_check",
    "thread_delete",
    "thread_fetch_messages",
    "thread_search",
    "trigger_memory_catchup",
];

const NON_READ_ONLY_NAMES: [&str; PINNED_NON_READ_ONLY_TOOLS] = [
    "create_artifact",
    "create_skill",
    "entity_delete",
    "entity_merge",
    "label_delete",
    "label_merge",
    "library_add",
    "mem_fs",
    "memory_add",
    "memory_delete",
    "memory_evolves_revise",
    "memory_relation_add",
    "memory_relation_delete",
    "memory_relation_update",
    "memory_supersede",
    "memory_update",
    "propose_skill_improvement",
    "report_skill_outcome",
    "resolve_timeline_review",
    "save_thread_attachment",
    "schedule_follow_up",
    "suggest_skill_check",
    "thread_delete",
    "trigger_memory_catchup",
];

#[derive(Debug, Error)]
pub enum ContractError {
    #[error("tools/list payload has no tools array")]
    MissingTools,
    #[error("tool entry has no string name")]
    MissingToolName,
    #[error("duplicate tool name {0}")]
    DuplicateTool(String),
    #[error("required tool {0} is absent from the expected contract")]
    MissingRequiredTool(String),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("ZIP error: {0}")]
    Zip(#[from] zip::result::ZipError),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("export manifest is missing or invalid")]
    InvalidExportManifest,
}

pub fn normalize_tools_manifest(value: &Value) -> Result<Vec<u8>, ContractError> {
    let source = value
        .get("tools")
        .and_then(Value::as_array)
        .or_else(|| value.pointer("/result/tools").and_then(Value::as_array))
        .ok_or(ContractError::MissingTools)?;
    let mut tools = source.clone();
    tools.sort_by(|left, right| {
        left.get("name")
            .and_then(Value::as_str)
            .cmp(&right.get("name").and_then(Value::as_str))
    });

    let mut names = BTreeSet::new();
    for tool in &tools {
        let name = tool
            .get("name")
            .and_then(Value::as_str)
            .ok_or(ContractError::MissingToolName)?;
        if !names.insert(name.to_owned()) {
            return Err(ContractError::DuplicateTool(name.to_owned()));
        }
    }

    let normalized = canonicalize_json(json!({ "tools": tools }));
    Ok(serde_json::to_vec(&normalized)?)
}

fn canonicalize_json(value: Value) -> Value {
    match value {
        Value::Object(object) => {
            let sorted = object
                .into_iter()
                .map(|(key, value)| (key, canonicalize_json(value)))
                .collect::<BTreeMap<_, _>>();
            Value::Object(Map::from_iter(sorted))
        }
        Value::Array(values) => Value::Array(values.into_iter().map(canonicalize_json).collect()),
        scalar => scalar,
    }
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub fn diff_tools_manifests(
    expected: &Value,
    actual: &Value,
) -> Result<Vec<String>, ContractError> {
    let expected: Value = serde_json::from_slice(&normalize_tools_manifest(expected)?)?;
    let actual: Value = serde_json::from_slice(&normalize_tools_manifest(actual)?)?;
    let mut differences = Vec::new();
    diff_json("$", &expected, &actual, &mut differences);
    Ok(differences)
}

fn diff_json(path: &str, expected: &Value, actual: &Value, differences: &mut Vec<String>) {
    match (expected, actual) {
        (Value::Object(expected), Value::Object(actual)) => {
            for key in expected
                .keys()
                .chain(actual.keys())
                .collect::<BTreeSet<_>>()
            {
                match (expected.get(key), actual.get(key)) {
                    (Some(left), Some(right)) => {
                        diff_json(&format!("{path}.{key}"), left, right, differences);
                    }
                    (Some(_), None) => differences.push(format!("{path}.{key}: missing")),
                    (None, Some(_)) => differences.push(format!("{path}.{key}: unexpected")),
                    (None, None) => unreachable!(),
                }
            }
        }
        (Value::Array(expected), Value::Array(actual)) => {
            if expected.len() != actual.len() {
                differences.push(format!(
                    "{path}: length {} != {}",
                    expected.len(),
                    actual.len()
                ));
            }
            for (index, (left, right)) in expected.iter().zip(actual).enumerate() {
                diff_json(&format!("{path}[{index}]"), left, right, differences);
            }
        }
        _ if expected != actual => differences.push(format!("{path}: value differs")),
        _ => {}
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AiLifecycle {
    NotApplicable,
    InferenceBeforeCommit,
    CommitThenEnrich,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BehaviorContract {
    pub name: &'static str,
    pub read_only: bool,
    pub required_context: &'static str,
    pub authorization_scope: &'static str,
    pub fixture: &'static str,
    pub data_dependencies: &'static str,
    pub response_family: &'static str,
    pub observable_result: &'static str,
    pub durable_side_effects: &'static str,
    pub follow_up_reads: &'static str,
    pub error_classes: &'static str,
    pub forced_offline: &'static str,
    pub ai_lifecycle: AiLifecycle,
    pub ai_status_surface: &'static str,
}

pub fn behavior_matrix() -> Vec<BehaviorContract> {
    TOOL_NAMES
        .iter()
        .copied()
        .map(|name| {
            let domain = tool_domain(name);
            let read_only = !NON_READ_ONLY_NAMES.contains(&name);
            let (ai_lifecycle, ai_status_surface) = ai_contract(name);
            BehaviorContract {
                name,
                read_only,
                required_context: required_context(name),
                authorization_scope: authorization_scope(name),
                fixture: fixture_name(domain),
                data_dependencies: data_dependencies(domain),
                response_family: response_family(name),
                observable_result: observable_result(name, read_only),
                durable_side_effects: if read_only {
                    "none"
                } else {
                    "canonical object or operation plus audit and synchronization intent"
                },
                follow_up_reads: follow_up_reads(domain),
                error_classes: "invalid-params, forbidden, not-found, dependency, capacity",
                forced_offline: if read_only {
                    "served from local canonical state and projections"
                } else {
                    "commits locally without requiring external nmem"
                },
                ai_lifecycle,
                ai_status_surface,
            }
        })
        .collect()
}

fn tool_domain(name: &str) -> &'static str {
    if name.contains("artifact") {
        "artifacts"
    } else if name.contains("source") || name == "library_add" || name == "save_thread_attachment" {
        "sources"
    } else if name.contains("skill") {
        "skills"
    } else if name.contains("thread") {
        "threads"
    } else if name.contains("timeline") || name == "schedule_follow_up" {
        "timeline"
    } else if name.contains("community") {
        "communities"
    } else if name.contains("entity")
        || name.contains("graph")
        || name.contains("node")
        || name.contains("path")
    {
        "graph"
    } else if name.contains("label") {
        "labels"
    } else if name.contains("space") || name == "read_context_bundle" {
        "spaces"
    } else if name.contains("working_memory") || name == "trigger_memory_catchup" {
        "working-memory"
    } else if name == "ontology_read" {
        "ontology"
    } else if name == "mem_fs" {
        "mixed-filesystem"
    } else {
        "memories"
    }
}

fn required_context(name: &str) -> &'static str {
    match name {
        "list_spaces" => "authenticated principal",
        "get_space_profile" => "authenticated principal and space reference",
        "mem_fs" => "authenticated principal, parsed command, and command-selected Space",
        _ => "authenticated principal and resolved Space",
    }
}

fn authorization_scope(name: &str) -> &'static str {
    match name {
        "list_spaces" | "get_space_profile" => "principal-visible Space profiles",
        "mem_fs" => "action and canonical-path-specific Space grant",
        _ if NON_READ_ONLY_NAMES.contains(&name) => {
            "write grant for selected Space and object family"
        }
        _ => "read grant for selected Space and object family",
    }
}

fn fixture_name(domain: &str) -> &'static str {
    match domain {
        "artifacts" => "synthetic artifact and indexed chunks",
        "sources" => "synthetic Library source, document, anchor, and chunks",
        "skills" => "synthetic inactive managed skill and evaluation",
        "threads" => "synthetic thread identity, thread, messages, and attachment anchor",
        "timeline" => "synthetic pending feed event and scheduled operation",
        "communities" => "synthetic community and membership edges",
        "graph" => "synthetic entities and typed relationships",
        "labels" => "synthetic labels and HAS_LABEL edges",
        "spaces" => "synthetic Space profile and rules",
        "working-memory" => "synthetic current and archived working memory",
        "ontology" => "synthetic unconfigured ontology response",
        "mixed-filesystem" => "synthetic export-v3 tree",
        _ => "synthetic memories, evolution, relations, and crystals",
    }
}

fn data_dependencies(domain: &str) -> &'static str {
    match domain {
        "artifacts" => "Source nodes plus content documents, anchors, and chunks",
        "sources" => "Source nodes plus source documents, anchors, and chunks",
        "skills" => "Skill nodes plus managed skill bundle and evaluation state",
        "threads" => "ThreadIdentity and Thread nodes plus thread_messages",
        "timeline" => "feed events, memory graph, and durable operation state",
        "communities" => "Community and Entity nodes plus SYNTHESIZED_FROM edges",
        "graph" => "Entity and Memory nodes plus graph relationship families",
        "labels" => "Label nodes plus HAS_LABEL edges",
        "spaces" => "agent profiles, rules, and Space metadata",
        "working-memory" => "working_memory.md, archive entries, and source memories",
        "ontology" => "Space ontology settings and revision",
        "mixed-filesystem" => "all exported families selected by parsed command",
        _ => "Memory nodes, labels, entities, crystals, and memory relationships",
    }
}

fn response_family(name: &str) -> &'static str {
    match name {
        "get_memory_by_id"
        | "get_space_profile"
        | "get_community_details"
        | "get_wiki_page"
        | "read_artifact_content"
        | "read_source_content"
        | "read_context_bundle"
        | "read_working_memory" => "single-object JSON or markdown content",
        "mem_fs" => "command-specific text or structured listing",
        _ if NON_READ_ONLY_NAMES.contains(&name) => "mutation receipt or durable operation",
        _ => "bounded collection or analysis JSON",
    }
}

fn observable_result(name: &str, read_only: bool) -> &'static str {
    if name == "mem_fs" {
        "parsed command result with canonical virtual paths or mutation receipt"
    } else if read_only {
        "bounded response derived from the declared local data dependencies"
    } else {
        "stable identity and accepted/completed mutation state"
    }
}

fn follow_up_reads(domain: &str) -> &'static str {
    match domain {
        "artifacts" => "query_library, read_artifact_content, search_artifact_chunks",
        "sources" => "query_sources, read_source_content, search_source_chunks",
        "skills" => "find_skills and mem_fs cat /skills/<id>/SKILL.md",
        "threads" => "thread_search and thread_fetch_messages",
        "timeline" => "list_timeline_reviews and mem_fs cat /feed/pending",
        "communities" => "list_communities and get_community_details",
        "graph" => "get_node_details, find_entity_relations, explore_graph",
        "labels" => "list_memory_labels and query_by_labels",
        "spaces" => "list_spaces and get_space_profile",
        "working-memory" => "read_working_memory and read_context_bundle",
        "ontology" => "ontology_read",
        "mixed-filesystem" => "mem_fs stat/cat/find against the same canonical path",
        _ => "get_memory_by_id, memory_search, memory_neighbors",
    }
}

fn ai_contract(name: &str) -> (AiLifecycle, &'static str) {
    match name {
        "memory_relation_suggest" => (
            AiLifecycle::InferenceBeforeCommit,
            "synchronous result/error; no cancellation because nothing is accepted",
        ),
        "memory_add" => (
            AiLifecycle::CommitThenEnrich,
            "durable provisional capture plus background classification suggestion",
        ),
        "create_skill" => (
            AiLifecycle::CommitThenEnrich,
            "find_skills plus managed skill evaluation state",
        ),
        "schedule_follow_up" | "trigger_memory_catchup" => (
            AiLifecycle::CommitThenEnrich,
            "durable operation identity and Timeline/feed status; cancellation only where advertised",
        ),
        _ => (AiLifecycle::NotApplicable, "not applicable"),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RemoteVerification {
    Exact {
        presence_predicate: &'static str,
        absence_predicate: &'static str,
    },
    ConflictPreservingNonRetry {
        reason: &'static str,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteEffectPolicy {
    pub tool: &'static str,
    pub remote_api: &'static str,
    pub logical_identity: &'static str,
    pub identity_assignment: &'static str,
    pub export_coverage: &'static str,
    pub verification: RemoteVerification,
}

pub fn remote_effect_matrix() -> Vec<RemoteEffectPolicy> {
    NON_READ_ONLY_NAMES
        .iter()
        .copied()
        .map(|tool| {
            let (identity, assignment, coverage) = remote_identity(tool);
            let verification = match tool {
                "memory_add" | "memory_update" => RemoteVerification::Exact {
                    presence_predicate:
                        "export Memory row has the stable memory id and canonical object digest",
                    absence_predicate: "no export Memory row has the stable memory id",
                },
                "memory_delete" => RemoteVerification::Exact {
                    presence_predicate:
                        "precondition export contains the targeted stable memory id",
                    absence_predicate:
                        "post-checkpoint export contains no Memory row with the targeted stable id",
                },
                "mem_fs" => RemoteVerification::Exact {
                    presence_predicate:
                        "write: mem_fs stat/cat resolves the exact canonical path and digest",
                    absence_predicate: "rm: mem_fs stat reports not-found for that canonical path",
                },
                _ => RemoteVerification::ConflictPreservingNonRetry {
                    reason:
                        "The pinned owner contract exposes no deterministic operation-to-export verifier proven by U1; preserve uncertainty as a durable conflict and do not retry",
                },
            };
            RemoteEffectPolicy {
                tool,
                remote_api: "MCP tools/call on the pinned remote identity",
                logical_identity: identity,
                identity_assignment: assignment,
                export_coverage: coverage,
                verification,
            }
        })
        .collect()
}

fn remote_identity(tool: &str) -> (&'static str, &'static str, &'static str) {
    match tool {
        "memory_add"
        | "memory_update"
        | "memory_delete"
        | "memory_supersede"
        | "memory_evolves_revise" => (
            "memory id and Space",
            "caller id when supported, otherwise response id captured once",
            "nodes/Memory.jsonl and EVOLVES/HAS_LABEL relationships",
        ),
        "memory_relation_add" | "memory_relation_update" | "memory_relation_delete" => (
            "relation id plus source and target memory ids",
            "response relation id captured once",
            "relationships/MEMORY_RELATES_TO.jsonl",
        ),
        "thread_delete" => (
            "thread id and Space",
            "caller-supplied thread id",
            "nodes/Thread.jsonl and content_store/thread_messages.jsonl",
        ),
        "create_artifact" => (
            "artifact source id and Space",
            "response artifact id captured once",
            "nodes/Source.jsonl and content_store artifact records",
        ),
        "library_add" | "save_thread_attachment" => (
            "source id, content hash, and Space",
            "response source id captured once",
            "nodes/Source.jsonl and content_store source records",
        ),
        "create_skill" => (
            "skill id and Space",
            "response skill id captured once",
            "nodes/Skill.jsonl and skills/<id>/ bundle",
        ),
        "report_skill_outcome" | "suggest_skill_check" | "propose_skill_improvement" => (
            "skill id plus feedback operation identity",
            "response operation id captured once when present",
            "skill bundle evaluation and suggestion state",
        ),
        "entity_merge" | "entity_delete" => (
            "entity id and Space",
            "preview-bound ids supplied by caller",
            "nodes/Entity.jsonl and incident relationships",
        ),
        "label_merge" | "label_delete" => (
            "label id and Space",
            "preview plan id plus label ids",
            "nodes/Label.jsonl and HAS_LABEL relationships",
        ),
        "schedule_follow_up" | "resolve_timeline_review" => (
            "feed event or scheduled operation id and Space",
            "response operation/event id captured once",
            "feed_events and related Memory relationships",
        ),
        "trigger_memory_catchup" => (
            "Space plus accepted catch-up generation",
            "response operation id captured once when present",
            "feed_events, memories, and working-memory families",
        ),
        "mem_fs" => (
            "canonical virtual path and Space",
            "path supplied by parsed write/rm command",
            "object family selected by the canonical path",
        ),
        _ => (
            "tool-specific stable object identity and Space",
            "response identity captured once",
            "tool-specific export family",
        ),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemFsActionPolicy {
    pub action: &'static str,
    pub read_only: bool,
    pub remote_effect: Option<RemoteVerification>,
}

pub fn mem_fs_action_policies() -> Vec<MemFsActionPolicy> {
    [
        ("capabilities", true, None),
        ("ls", true, None),
        ("cat", true, None),
        ("stat", true, None),
        ("find", true, None),
        ("grep", true, None),
        ("recall", true, None),
        (
            "write",
            false,
            Some(RemoteVerification::Exact {
                presence_predicate:
                    "stat/cat at the exact canonical path returns the committed object digest",
                absence_predicate: "the exact canonical path returns not-found before creation",
            }),
        ),
        (
            "rm",
            false,
            Some(RemoteVerification::Exact {
                presence_predicate: "the exact canonical path exists before removal",
                absence_predicate: "stat at the exact canonical path returns not-found",
            }),
        ),
    ]
    .into_iter()
    .map(|(action, read_only, remote_effect)| MemFsActionPolicy {
        action,
        read_only,
        remote_effect,
    })
    .collect()
}

pub(crate) const NODE_TYPES: [&str; 8] = [
    "Community",
    "Entity",
    "Label",
    "Memory",
    "Skill",
    "Source",
    "Thread",
    "ThreadIdentity",
];

pub(crate) const RELATIONSHIP_TYPES: [&str; 13] = [
    "BELONGS_TO",
    "COMPACTS_TO",
    "CONTAINS",
    "CRYSTALLIZED_FROM",
    "EVOLVES",
    "EXTRACTED_FROM",
    "HAS_LABEL",
    "MEMORY_RELATES_TO",
    "MENTIONS",
    "RELATES_TO",
    "REVISED_AS",
    "SOURCED_FROM",
    "SYNTHESIZED_FROM",
];

pub fn generate_minimal_export_v3() -> Result<Vec<u8>, ContractError> {
    let cursor = Cursor::new(Vec::new());
    let mut archive = ZipWriter::new(cursor);
    let options = SimpleFileOptions::default()
        .compression_method(CompressionMethod::Stored)
        .unix_permissions(0o600);

    let manifest = json!({
        "counts": {
            "content_store": {
                "content_anchors": 1,
                "content_documents": 1,
                "source_chunks": 1,
                "source_documents": 1,
                "thread_messages": 1
            },
            "feed_events": {"events": 1, "files": 1},
            "nodes": NODE_TYPES.into_iter().map(|name| (name, 1)).collect::<BTreeMap<_, _>>(),
            "relationships": RELATIONSHIP_TYPES
                .into_iter()
                .map(|name| (name, 1))
                .collect::<BTreeMap<_, _>>(),
            "settings": {"agent_profiles": 1, "rules": 1},
            "skills": {"bundles": 1, "files": 1}
        },
        "export_id": "fixture-export-v3",
        "exported_at": "2000-01-01T00:00:00Z",
        "format": "nowledge-mem-export",
        "format_version": 3,
        "included": {
            "ai_now_sessions": false,
            "communities": true,
            "edges": true,
            "entities": true,
            "feed_events": true,
            "labels": true,
            "memories": true,
            "messages": true,
            "settings": {"agent_profiles": true, "memory_policy": false, "ontology": false, "rules": true},
            "skills": true,
            "source_files": false,
            "sources": true,
            "threads": true,
            "working_memory": true,
            "working_memory_archive": true
        },
        "schema_snapshot": {
            "nodes": NODE_TYPES,
            "relationships": RELATIONSHIP_TYPES
        },
        "warnings": []
    });
    write_entry(
        &mut archive,
        options,
        "manifest.json",
        &serde_json::to_vec(&manifest)?,
    )?;

    for node_type in NODE_TYPES {
        let body = match node_type {
            "Memory" => {
                json!({"id":"fixture-memory","space_id":"fixture-space","title":"Fixture memory","content":"synthetic memory content","unit_type":"learning","importance":0.5,"created_at":"2000-01-01T00:00:00Z"})
            }
            "Entity" => {
                json!({"id":"fixture-entity","space_id":"fixture-space","name":"Fixture Entity","entity_type":"CONCEPT","description":"synthetic entity"})
            }
            "Label" => {
                json!({"id":"fixture-label","space_id":"fixture-space","name":"fixture-label","canonical_name":"fixture-label"})
            }
            "Community" => {
                json!({"id":"fixture-community","space_id":"fixture-space","name":"Fixture Community","description":"synthetic community","member_count":1})
            }
            "Source" => {
                json!({"id":"fixture-source","space_id":"fixture-space","original_name":"fixture.csv","source_type":"file","lifecycle_state":"parsed","summary":"synthetic source","mime_type":"text/csv"})
            }
            "Thread" => {
                json!({"id":"fixture-thread","thread_id":"fixture-thread","space_id":"fixture-space","title":"Fixture thread","summary":"synthetic thread","source":"test","message_count":1})
            }
            "ThreadIdentity" => {
                json!({"id":"fixture-threadidentity","thread_id":"fixture-thread","space_id":"fixture-space","source":"test"})
            }
            "Skill" => {
                json!({"id":"fixture-skill","space_id":"fixture-space","name":"Fixture Skill","description":"synthetic procedure","triggers":["fixture"]})
            }
            _ => unreachable!("covered node type"),
        };
        let body = serde_json::to_vec(&body)?;
        write_jsonl_entry(
            &mut archive,
            options,
            &format!("nodes/{node_type}.jsonl"),
            &body,
        )?;
    }
    for relation_type in RELATIONSHIP_TYPES {
        let (end_id, end_label) = match relation_type {
            "HAS_LABEL" => ("fixture-label", "Label"),
            _ => ("fixture-entity", "Entity"),
        };
        let body = serde_json::to_vec(&json!({
            "start_id": "fixture-memory",
            "start_label": "Memory",
            "end_id": end_id,
            "end_label": end_label,
            "properties": {"fixture_relation_type": relation_type}
        }))?;
        write_jsonl_entry(
            &mut archive,
            options,
            &format!("relationships/{relation_type}.jsonl"),
            &body,
        )?;
    }

    let long_thread_content = "\u{1f600}".repeat(120);
    for (path, body) in [
        (
            "content_store/content_documents.jsonl",
            json!({"content_doc_id":"fixture-document","owner_id":"fixture-source","owner_kind":"source","space_id":"fixture-space","media_type":"text/csv","item_count":2}),
        ),
        (
            "content_store/source_chunks.jsonl",
            json!({"chunk_id":"fixture-chunk","content_doc_id":"fixture-document","chunk_index":0,"space_id":"fixture-space","text":"name,value\nalpha,1\nbeta,2\nsynthetic source chunk","token_count":12}),
        ),
        (
            "content_store/thread_messages.jsonl",
            json!({"content_message_id":"fixture-content-message","message_id":"fixture-message","thread_id":"fixture-thread","thread_storage_id":"fixture-thread","space_id":"fixture-space","role":"user","content":long_thread_content,"order_index":0,"timestamp":"2000-01-01T00:00:00Z"}),
        ),
        (
            "content_store/content_anchors.jsonl",
            json!({"anchor_id":"fixture-anchor","content_doc_id":"fixture-document","owner_id":"fixture-source","owner_kind":"source","target_id":"fixture-source","target_kind":"source","space_id":"fixture-space"}),
        ),
        (
            "content_store/source_documents.jsonl",
            json!({"content_doc_id":"fixture-document","owner_id":"fixture-source","owner_kind":"source","space_id":"fixture-space","media_type":"text/csv","item_count":2}),
        ),
    ] {
        write_jsonl_entry(&mut archive, options, path, &serde_json::to_vec(&body)?)?;
    }
    write_entry(
        &mut archive,
        options,
        "content_store/manifest.json",
        br#"{"format_version":3,"synthetic":true}"#,
    )?;
    write_jsonl_entry(
        &mut archive,
        options,
        "feed_events/2000/01/2000-01-01.jsonl",
        br#"{"event_id":"fixture-event","space_id":"fixture-space","type":"synthetic"}"#,
    )?;
    write_entry(
        &mut archive,
        options,
        "working_memory.md",
        b"# Fixture Working Memory\n\nSynthetic content only.\n",
    )?;
    write_entry(
        &mut archive,
        options,
        "working_memory_archive/2000/01/2000-01-01.md",
        b"# Fixture Working Memory Archive\n\nSynthetic content only.\n",
    )?;
    write_entry(
        &mut archive,
        options,
        "settings/agent_profiles.json",
        br#"[{"id":"fixture-agent","space_id":"fixture-space"}]"#,
    )?;
    write_entry(
        &mut archive,
        options,
        "settings/rules.json",
        br#"[{"id":"fixture-rule","text":"synthetic rule"}]"#,
    )?;
    write_entry(
        &mut archive,
        options,
        "skills/fixture-skill/SKILL.md",
        b"# Fixture Skill\n\nSynthetic procedure.\n",
    )?;

    Ok(archive.finish()?.into_inner())
}

fn write_jsonl_entry<W: Write + Seek>(
    archive: &mut ZipWriter<W>,
    options: SimpleFileOptions,
    path: &str,
    body: &[u8],
) -> Result<(), ContractError> {
    let mut line = body.to_vec();
    line.push(b'\n');
    write_entry(archive, options, path, &line)
}

fn write_entry<W: Write + Seek>(
    archive: &mut ZipWriter<W>,
    options: SimpleFileOptions,
    path: &str,
    body: &[u8],
) -> Result<(), ContractError> {
    archive.start_file(path, options)?;
    archive.write_all(body)?;
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExportSummary {
    pub format: String,
    pub format_version: u64,
    pub families: BTreeSet<&'static str>,
    pub representative_count_by_family: BTreeMap<&'static str, usize>,
}

pub fn inspect_export_v3<R: Read + Seek>(reader: R) -> Result<ExportSummary, ContractError> {
    let mut archive = ZipArchive::new(reader)?;
    let manifest: Value = {
        let mut entry = archive.by_name("manifest.json")?;
        let mut bytes = Vec::new();
        entry.read_to_end(&mut bytes)?;
        serde_json::from_slice(&bytes)?
    };
    let format = manifest["format"]
        .as_str()
        .ok_or(ContractError::InvalidExportManifest)?
        .to_owned();
    let format_version = manifest["format_version"]
        .as_u64()
        .ok_or(ContractError::InvalidExportManifest)?;
    if format != "nowledge-mem-export" || format_version != 3 {
        return Err(ContractError::InvalidExportManifest);
    }

    let mut families = BTreeSet::new();
    let mut counts = BTreeMap::new();
    for index in 0..archive.len() {
        let mut entry = archive.by_index(index)?;
        let name = entry.name().to_owned();
        let family = export_family(&name);
        if let Some(family) = family {
            let mut bytes = Vec::new();
            entry.read_to_end(&mut bytes)?;
            validate_fixture_entry(&name, &bytes)?;
            families.insert(family);
            if name.ends_with(".jsonl") {
                let records = bytes
                    .split(|byte| *byte == b'\n')
                    .filter(|line| !line.is_empty())
                    .map(serde_json::from_slice::<Value>)
                    .collect::<Result<Vec<_>, _>>()?;
                *counts.entry(family).or_insert(0) += records.len();
            }
        }
    }

    Ok(ExportSummary {
        format,
        format_version,
        families,
        representative_count_by_family: counts,
    })
}

fn validate_fixture_entry(path: &str, bytes: &[u8]) -> Result<(), ContractError> {
    if bytes.is_empty() {
        return Err(ContractError::InvalidExportManifest);
    }
    if path.ends_with(".json") {
        serde_json::from_slice::<Value>(bytes)?;
    } else if path.ends_with(".md") {
        std::str::from_utf8(bytes).map_err(|_| ContractError::InvalidExportManifest)?;
    }
    Ok(())
}

fn export_family(path: &str) -> Option<&'static str> {
    match path.split('/').next()? {
        "nodes" => Some("nodes"),
        "relationships" => Some("relationships"),
        "content_store" => Some("content_store"),
        "feed_events" => Some("feed_events"),
        "working_memory.md" | "working_memory_archive" => Some("working_memory"),
        "settings" => Some("settings"),
        "skills" => Some("skills"),
        _ => None,
    }
}

pub fn sqlite_has_fts5() -> Result<bool, ContractError> {
    let connection = Connection::open_in_memory()?;
    connection.execute("CREATE VIRTUAL TABLE fixture_fts USING fts5(content)", ())?;
    Ok(true)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotObservation<'a> {
    pub snapshot_id: Option<&'a str>,
    pub family_high_water_marks: BTreeMap<&'a str, &'a str>,
    pub quiescence_fence: Option<&'a str>,
    pub writes_observed_during_export: bool,
}

pub fn validate_snapshot_observations(
    observation: &SnapshotObservation<'_>,
) -> Result<(), &'static str> {
    if observation.writes_observed_during_export {
        return Err("writes crossed the export boundary");
    }
    if observation.snapshot_id.is_some()
        || !observation.family_high_water_marks.is_empty()
        || observation.quiescence_fence.is_some()
    {
        Ok(())
    } else {
        Err("export has no snapshot id, family high-water marks, or quiescence fence")
    }
}
