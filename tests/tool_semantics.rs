use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::extract::ConnectInfo;
use axum::http::{header, Request, StatusCode};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use nmem_edge::auth::{Authenticator, CredentialStore, Principal};
use nmem_edge::config::EdgeConfig;
use nmem_edge::contract::{generate_minimal_export_v3, PINNED_TOOL_COUNT};
use nmem_edge::mcp::{McpService, ToolContext, ToolHandler};
use nmem_edge::store::{
    DomainMutationRequest, ImportLimits, ImportMode, MemoryAddRequest, MutationEffect,
    MutationFault, ObjectQuery, ObjectWrite, OperationState, PublicationFault,
    RelationshipDirection, RelationshipQuery, Store,
};
use nmem_edge::tools::ToolRegistry;
use rusqlite::Connection;
use serde_json::{json, Value};
use tempfile::TempDir;

use tower::ServiceExt;
fn memory(
    receipt_id: &str,
    edge_id: &str,
    space_id: &str,
    content: &str,
    labels: &[&str],
    recorded_at_unix_ms: i64,
) -> MemoryAddRequest {
    MemoryAddRequest {
        receipt_id: receipt_id.to_string(),
        edge_id: Some(edge_id.to_string()),
        space_id: space_id.to_string(),
        content: content.to_string(),
        title: Some(content.to_string()),
        labels: labels.iter().map(|label| (*label).to_string()).collect(),
        unit_type: Some("learning".to_string()),
        recorded_at_unix_ms,
        event_start: Some(format!("2026-10-{recorded_at_unix_ms:02}")),
    }
}

async fn seed_object(store: &Store, object_type: &str, edge_id: &str, canonical: Value) {
    store
        .apply_domain_mutation(
            DomainMutationRequest {
                receipt_id: format!("seed-receipt-{edge_id}"),
                operation_id: format!("seed-operation-{edge_id}"),
                operation: "test_seed".to_string(),
                operation_key: format!("seed-key-{edge_id}"),
                principal_id: "fixture-principal".to_string(),
                space_id: "fixture-space".to_string(),
                subject_edge_id: edge_id.to_string(),
                input: json!({"edge_id": edge_id}),
                result: json!({"edge_id": edge_id}),
                state: OperationState::Completed,
                effects: vec![MutationEffect::PutObject(ObjectWrite {
                    edge_id: edge_id.to_string(),
                    object_type: object_type.to_string(),
                    canonical,
                    labels: vec![],
                    recorded_at_unix_ms: None,
                    event_start: None,
                })],
                now_unix_ms: 1_700_000_000_000,
            },
            MutationFault::None,
        )
        .await
        .unwrap();
}

async fn imported_store() -> (TempDir, Store) {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .import_archive(
            generate_minimal_export_v3().unwrap(),
            "fixture-remote",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();
    (temp, store)
}

#[tokio::test]
async fn object_queries_are_bounded_deterministic_and_space_scoped() {
    let (_temp, store) = imported_store().await;
    for request in [
        memory(
            "receipt-a1",
            "edge-a1",
            "space-a",
            "quasar durable alpha",
            &["alpha", "shared"],
            10,
        ),
        memory(
            "receipt-a2",
            "edge-a2",
            "space-a",
            "ordinary beta",
            &["beta", "shared"],
            20,
        ),
        memory(
            "receipt-b1",
            "edge-b1",
            "space-b",
            "quasar secret alpha",
            &["alpha", "shared"],
            30,
        ),
    ] {
        store
            .memory_add(request, MutationFault::None)
            .await
            .unwrap();
    }

    let imported = store
        .read_object("fixture-space", "fixture-memory")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(imported.object_type, "Memory");
    assert_eq!(imported.public_id(), "fixture-memory");
    assert_eq!(imported.recorded_at_unix_ms, Some(946_684_800_000));
    assert!(store
        .read_object("space-a", "fixture-memory")
        .await
        .unwrap()
        .is_none());
    assert!(store
        .read_object("space-a", "edge-b1")
        .await
        .unwrap()
        .is_none());

    let imported_by_label = store
        .query_objects(ObjectQuery {
            space_id: "fixture-space".to_string(),
            object_types: vec!["Memory".to_string()],
            labels: vec!["fixture-label".to_string()],
            text: None,
            limit: 10,
            offset: 0,
        })
        .await
        .unwrap();
    assert_eq!(imported_by_label.len(), 1);
    assert_eq!(imported_by_label[0].public_id(), "fixture-memory");

    let filtered = store
        .query_objects(ObjectQuery {
            space_id: "space-a".to_string(),
            object_types: vec!["Memory".to_string()],
            labels: vec!["alpha".to_string()],
            text: Some("QUASAR".to_string()),
            limit: 10,
            offset: 0,
        })
        .await
        .unwrap();
    assert_eq!(
        filtered
            .iter()
            .map(|object| object.edge_id.as_str())
            .collect::<Vec<_>>(),
        ["edge-a1"]
    );

    let first = store
        .query_objects(ObjectQuery {
            space_id: "space-a".to_string(),
            object_types: vec!["Memory".to_string()],
            labels: vec![],
            text: None,
            limit: 1,
            offset: 0,
        })
        .await
        .unwrap();
    let second = store
        .query_objects(ObjectQuery {
            offset: 1,
            ..ObjectQuery {
                space_id: "space-a".to_string(),
                object_types: vec!["Memory".to_string()],
                labels: vec![],
                text: None,
                limit: 1,
                offset: 0,
            }
        })
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(second.len(), 1);
    assert_ne!(first[0].edge_id, second[0].edge_id);
    assert_eq!(
        first,
        store
            .query_objects(ObjectQuery {
                space_id: "space-a".to_string(),
                object_types: vec!["Memory".to_string()],
                labels: vec![],
                text: None,
                limit: 1,
                offset: 0,
            })
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn relationships_and_freshness_are_space_scoped_and_bounded() {
    let (_temp, store) = imported_store().await;
    let imported = store
        .read_object("fixture-space", "fixture-memory")
        .await
        .unwrap()
        .unwrap();
    let relationships = store
        .query_relationships(RelationshipQuery {
            space_id: "fixture-space".to_string(),
            node_edge_ids: vec![imported.edge_id.clone()],
            relation_types: vec![],
            direction: RelationshipDirection::Both,
            limit: 3,
        })
        .await
        .unwrap();
    assert_eq!(relationships.len(), 3);
    assert!(relationships
        .windows(2)
        .all(|pair| pair[0].relationship_id <= pair[1].relationship_id));
    assert!(store
        .query_relationships(RelationshipQuery {
            space_id: "space-a".to_string(),
            node_edge_ids: vec![imported.edge_id],
            relation_types: vec![],
            direction: RelationshipDirection::Both,
            limit: 3,
        })
        .await
        .unwrap()
        .is_empty());

    let before = store.read_freshness().await.unwrap();
    let snapshot = before.latest_snapshot.as_ref().unwrap();
    assert_eq!(snapshot.snapshot_id, "fixture-export-v3");
    assert_eq!(snapshot.imported_generation, before.store_generation);
    let imported_generation = snapshot.imported_generation;
    store
        .memory_add(
            memory("receipt-new", "edge-new", "space-a", "new", &[], 40),
            MutationFault::None,
        )
        .await
        .unwrap();
    let after = store.read_freshness().await.unwrap();
    assert!(after.store_generation > before.store_generation);
    assert_eq!(
        after.latest_snapshot.unwrap().imported_generation,
        imported_generation
    );
}

#[tokio::test]
async fn query_bounds_fail_closed() {
    let (_temp, store) = imported_store().await;
    let error = store
        .query_objects(ObjectQuery {
            space_id: String::new(),
            object_types: vec![],
            labels: vec![],
            text: None,
            limit: 1,
            offset: 0,
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Space"));

    let error = store
        .query_relationships(RelationshipQuery {
            space_id: "fixture-space".to_string(),
            node_edge_ids: vec![],
            relation_types: vec![],
            direction: RelationshipDirection::Both,
            limit: 1,
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("node"));
}

fn context(space_id: &str) -> ToolContext {
    ToolContext {
        principal_id: "fixture-principal".to_string(),
        space_id: space_id.to_string(),
        agent_id: "fixture-agent".to_string(),
        source_app: "test".to_string(),
        request_id: None,
    }
}

fn context_with_request(space_id: &str, request_id: &str) -> ToolContext {
    ToolContext {
        request_id: Some(request_id.to_string()),
        ..context(space_id)
    }
}

fn tool_text(result: &Value) -> Value {
    assert_eq!(result["isError"], false);
    serde_json::from_str(
        result["content"][0]["text"]
            .as_str()
            .expect("tool result text"),
    )
    .expect("tool result JSON")
}

async fn response_json(response: axum::response::Response) -> Value {
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

fn read_arguments(name: &str) -> Value {
    match name {
        "analyze_artifact_data" => json!({"artifact_id": "missing"}),
        "analyze_source_data" => json!({"source_id": "missing"}),
        "check_claims" => json!({"text": "Synthetic claim."}),
        "compute_subgraph_pagerank" => json!({"node_ids": ["missing-a", "missing-b"]}),
        "entity_search" => json!({"query": "missing"}),
        "explore_graph" => json!({"memory_ids": "missing"}),
        "find_bridge_nodes" => json!({}),
        "find_entity_relations" => json!({"entity_id": "missing"}),
        "find_skills" => json!({"query": "missing"}),
        "get_community_details" => json!({"community_id": "missing"}),
        "get_memory_by_id" => json!({"memory_id": "missing"}),
        "get_node_details" => json!({"node_ids": ["missing"]}),
        "get_space_profile" => json!({"space_ref": "fixture-space"}),
        "get_wiki_page" => json!({"kind": "entity", "id_or_name": "missing"}),
        "graph_stats" => json!({}),
        "list_communities" => json!({}),
        "list_crystals" => json!({}),
        "list_memory_labels" => json!({}),
        "list_spaces" => json!({}),
        "list_timeline_reviews" => json!({"space_id": "fixture-space"}),
        "memory_evolves_chain" => json!({"memory_id": "missing"}),
        "memory_neighbors" => json!({"memory_id": "missing"}),
        "memory_relation_list" => json!({"memory_id": "missing"}),
        "memory_relation_suggest" => {
            json!({"source_memory_id": "missing-a", "target_memory_id": "missing-b"})
        }
        "memory_search" => json!({"query": "missing", "space_id": "fixture-space"}),
        "ontology_read" => json!({"space_id": "fixture-space"}),
        "query_by_labels" => json!({"labels": ["missing"]}),
        "query_library" => json!({"query": "missing", "space_id": "fixture-space"}),
        "query_shortest_path" => json!({"from_id": "missing-a", "to_id": "missing-b"}),
        "query_sources" => json!({"query": "missing", "space_id": "fixture-space"}),
        "read_artifact_content" => {
            json!({"artifact_id": "missing", "space_id": "fixture-space"})
        }
        "read_context_bundle" => {
            json!({"space_id": "fixture-space", "include_working_memory": true})
        }
        "read_source_content" => {
            json!({"source_id": "missing", "space_id": "fixture-space"})
        }
        "read_working_memory" => {
            json!({"date": "2000-01-01", "space_id": "fixture-space"})
        }
        "search_artifact_chunks" => {
            json!({"artifact_id": "missing", "query": "missing", "space_id": "fixture-space"})
        }
        "search_source_chunks" => {
            json!({"source_id": "missing", "query": "missing", "space_id": "fixture-space"})
        }
        "search_thread_messages" => {
            json!({"thread_id": "missing", "query": "missing", "space_id": "fixture-space"})
        }
        "thread_fetch_messages" => {
            json!({"thread_id": "missing", "space_id": "fixture-space"})
        }
        "thread_search" => json!({"query": "missing", "space_id": "fixture-space"}),
        other => panic!("missing read argument fixture for {other}"),
    }
}

async fn fixture_registry() -> (TempDir, Store, ToolRegistry) {
    let (temp, store) = imported_store().await;
    let registry = ToolRegistry::new(store.clone()).unwrap();
    (temp, store, registry)
}

#[tokio::test]
async fn registry_has_concrete_local_dispatch_for_every_read_tool() {
    let (_temp, _store, registry) = fixture_registry().await;
    let fixture: Value = serde_json::from_slice(nmem_edge::contract::PINNED_TOOLS_FIXTURE).unwrap();
    let read_names = fixture["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|tool| tool["annotations"]["readOnlyHint"] == true)
        .map(|tool| tool["name"].as_str().unwrap().to_string())
        .collect::<BTreeSet<_>>();
    assert_eq!(read_names.len(), 39);
    assert_eq!(registry.read_handler_names(), &read_names);
    assert_eq!(
        registry.mem_fs_read_actions(),
        &BTreeSet::from([
            "capabilities".to_string(),
            "cat".to_string(),
            "find".to_string(),
            "grep".to_string(),
            "ls".to_string(),
            "recall".to_string(),
            "stat".to_string(),
        ])
    );
    assert!(registry.ready());

    for name in read_names {
        let arguments = read_arguments(&name);
        if name == "memory_relation_suggest" {
            let error = registry
                .call(context("fixture-space"), &name, arguments)
                .await
                .unwrap_err();
            assert!(!error.to_string().contains("not implemented"));
            continue;
        }
        let result = registry
            .call(context("fixture-space"), &name, arguments.clone())
            .await
            .unwrap_or_else(|error| panic!("{name} did not dispatch locally: {error}"));
        let repeated = registry
            .call(context("fixture-space"), &name, arguments)
            .await
            .unwrap_or_else(|error| panic!("{name} repeat failed: {error}"));
        assert_eq!(result, repeated, "{name} changed at one store generation");
        assert_eq!(result["_meta"]["nmem-edge"]["execution_source"], "local");
        let text = tool_text(&result);
        assert!(!text.to_string().contains("not implemented"), "{name}");
        assert!(!text.to_string().contains("placeholder"), "{name}");
    }
}

#[tokio::test]
async fn registry_validates_schema_space_and_provider_boundary() {
    let (_temp, store, registry) = fixture_registry().await;
    let error = registry
        .call(context("fixture-space"), "get_memory_by_id", json!({}))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("memory_id"));

    let error = registry
        .call(
            context("fixture-space"),
            "memory_search",
            json!({"unexpected": true}),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("unexpected"));

    let error = registry
        .call(
            context("fixture-space"),
            "memory_search",
            json!({"space_id": "other-space"}),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("authenticated session"));

    let captured = registry
        .call(
            context("fixture-space"),
            "memory_add",
            json!({"id": "provider-independent-capture", "content": "must persist before inference"}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&captured)["classification"]["status"], "pending");
    assert!(store
        .read_object("fixture-space", "provider-independent-capture")
        .await
        .unwrap()
        .is_some());

    let capabilities = registry
        .call(
            context("fixture-space"),
            "mem_fs",
            json!({"command": "capabilities"}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&capabilities)["ok"], true);
    for command in [
        "ls /",
        "cat /memories/by-id/missing.memory.md",
        "stat /memories/by-id/missing.memory.md",
        "find /memories",
        "grep missing /memories",
        "recall missing --in /memories -k 1",
    ] {
        registry
            .call(
                context("fixture-space"),
                "mem_fs",
                json!({"command": command}),
            )
            .await
            .unwrap_or_else(|error| panic!("{command} did not dispatch: {error}"));
    }
    let written = registry
        .call(
            context("fixture-space"),
            "mem_fs",
            json!({"command": "write /memories/by-id/x.memory.md --body x"}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&written)["status"], "completed");
}

#[tokio::test]
async fn local_domains_return_non_empty_deterministic_projections() {
    let (_temp, store, registry) = fixture_registry().await;
    store
        .memory_add(
            memory(
                "receipt-registry",
                "edge-registry",
                "fixture-space",
                "offline quasar registry marker",
                &["registry"],
                50,
            ),
            MutationFault::None,
        )
        .await
        .unwrap();

    let search = registry
        .call(
            context("fixture-space"),
            "memory_search",
            json!({"query": "quasar", "space_id": "fixture-space"}),
        )
        .await
        .unwrap();
    assert!(
        search["_meta"]["nmem-edge"]["store_generation"]
            .as_u64()
            .unwrap()
            > search["_meta"]["nmem-edge"]["snapshot_generation"]
                .as_u64()
                .unwrap()
    );
    let search = tool_text(&search);
    assert_eq!(search["retrieval_mode"], "local_bm25");
    assert_eq!(search["results"][0]["memory_id"], "edge-registry");

    let graph = registry
        .call(
            context("fixture-space"),
            "explore_graph",
            json!({"memory_ids": "fixture-memory", "depth": 3, "limit": 2}),
        )
        .await
        .unwrap();
    let graph = tool_text(&graph);
    assert!(graph["nodes"].as_array().unwrap().len() <= 6);
    assert!(graph["edges"].as_array().unwrap().len() <= 6);

    let messages = registry
        .call(
            context("fixture-space"),
            "thread_fetch_messages",
            json!({
                "thread_id": "fixture-thread",
                "space_id": "fixture-space",
                "limit": 1,
                "max_content_chars": 100
            }),
        )
        .await
        .unwrap();
    let messages = tool_text(&messages);
    assert_eq!(messages["messages"].as_array().unwrap().len(), 1);
    assert_eq!(
        messages["messages"][0]["content"]
            .as_str()
            .unwrap()
            .chars()
            .count(),
        100
    );
    assert_eq!(messages["messages"][0]["content_window"]["has_more"], true);

    let source = registry
        .call(
            context("fixture-space"),
            "read_source_content",
            json!({"source_id": "fixture-source", "space_id": "fixture-space"}),
        )
        .await
        .unwrap();
    assert!(tool_text(&source)["content"]
        .as_str()
        .unwrap()
        .contains("synthetic source chunk"));

    let working = registry
        .call(
            context("default"),
            "read_working_memory",
            json!({"space_id": "default"}),
        )
        .await
        .unwrap();
    assert!(tool_text(&working)["content"]
        .as_str()
        .unwrap()
        .contains("Fixture Working Memory"));
}

#[tokio::test]
async fn graph_stats_count_beyond_a_single_query_page() {
    let (_temp, store, registry) = fixture_registry().await;
    for index in 0..205 {
        store
            .memory_add(
                memory(
                    &format!("receipt-count-{index}"),
                    &format!("edge-count-{index}"),
                    "fixture-space",
                    "counted memory",
                    &[],
                    1000 + index,
                ),
                MutationFault::None,
            )
            .await
            .unwrap();
    }
    let result = registry
        .call(context("fixture-space"), "graph_stats", json!({}))
        .await
        .unwrap();
    assert_eq!(tool_text(&result)["memories"], 206);
}

#[tokio::test]
async fn recorded_date_filters_use_utc_calendar_boundaries() {
    let (_temp, store, registry) = fixture_registry().await;
    store
        .memory_add(
            memory(
                "receipt-date",
                "edge-date",
                "fixture-space",
                "calendar boundary marker",
                &[],
                1_768_435_200_000,
            ),
            MutationFault::None,
        )
        .await
        .unwrap();
    let result = registry
        .call(
            context("fixture-space"),
            "memory_search",
            json!({
                "query": "calendar",
                "space_id": "fixture-space",
                "recorded_date_from": "2026-01",
                "recorded_date_to": "2026-01"
            }),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&result)["results"][0]["memory_id"], "edge-date");
}

#[tokio::test]
async fn memory_search_applies_structural_filters_before_the_requested_limit() {
    let (_temp, _store, registry) = fixture_registry().await;
    for (id, content, unit_type) in [
        (
            "filter-context",
            "filterneedle filterneedle filterneedle filterneedle filterneedle",
            "context",
        ),
        ("filter-procedure", "filterneedle procedure", "procedure"),
    ] {
        registry
            .call(
                context("fixture-space"),
                "memory_add",
                json!({"id": id, "content": content, "unit_type": unit_type}),
            )
            .await
            .unwrap();
    }

    let response = registry
        .call(
            context("fixture-space"),
            "memory_search",
            json!({
                "query": "filterneedle",
                "space_id": "fixture-space",
                "unit_type": "procedure",
                "limit": 1
            }),
        )
        .await
        .unwrap();
    let payload = tool_text(&response);
    assert_eq!(payload["results"][0]["memory_id"], "filter-procedure");

    let receipt = &response["_meta"]["nmem-edge"]["retrieval"];
    assert_eq!(receipt["examined"], 2);
    assert_eq!(receipt["matched"], 1);
    assert_eq!(receipt["returned"], 1);
    assert_eq!(receipt["omitted"], 0);
    assert_eq!(receipt["truncated"], false);
    assert_eq!(receipt["complete"], true);
    assert_eq!(receipt["citations"][0]["edge_id"], "filter-procedure");
    assert_eq!(
        receipt["citations"][0]["canonical_digest"]
            .as_str()
            .unwrap()
            .len(),
        64
    );

    let recalled = registry
        .call(
            context("fixture-space"),
            "mem_fs",
            json!({
                "command": "recall filterneedle --in /memories -k 1 --unit-type procedure"
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        tool_text(&recalled)["paths"][0],
        "/memories/by-id/filter-procedure.memory.md"
    );
    assert_eq!(
        recalled["_meta"]["nmem-edge"]["retrieval"]["citations"][0]["edge_id"],
        "filter-procedure"
    );
}

#[tokio::test]
async fn memory_search_compiles_nested_metadata_filters_into_the_selection() {
    let (_temp, store, registry) = fixture_registry().await;
    seed_object(
        &store,
        "Memory",
        "metadata-distractor",
        json!({
            "content": "metaneedle metaneedle metaneedle",
            "metadata": {"customer": "other", "priority": 3},
            "temporal_context": "present",
            "unit_type": "context"
        }),
    )
    .await;
    seed_object(
        &store,
        "Memory",
        "metadata-match",
        json!({
            "content": "metaneedle procedure",
            "metadata": {"customer": "acme", "priority": 3},
            "temporal_context": "past",
            "unit_type": "procedure"
        }),
    )
    .await;

    let response = registry
        .call(
            context("fixture-space"),
            "memory_search",
            json!({
                "limit": 1,
                "metadata_filters": "metadata.customer=acme,metadata.priority=3",
                "query": "metaneedle",
                "space_id": "fixture-space",
                "temporal_context": "past",
                "unit_type": "procedure"
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        tool_text(&response)["results"][0]["memory_id"],
        "metadata-match"
    );
    let receipt = &response["_meta"]["nmem-edge"]["retrieval"];
    assert_eq!(receipt["examined"], 2);
    assert_eq!(receipt["matched"], 1);
    assert_eq!(receipt["returned"], 1);
    assert_eq!(receipt["filter_digest"].as_str().unwrap().len(), 64);
    assert_eq!(receipt["spec_digest"].as_str().unwrap().len(), 64);
}

#[tokio::test]
async fn context_bundle_renderers_share_one_manifest() {
    let (_temp, _store, registry) = fixture_registry().await;
    let json_response = registry
        .call(
            context("default"),
            "read_context_bundle",
            json!({"space_id": "default", "format": "json"}),
        )
        .await
        .unwrap();
    let markdown_response = registry
        .call(
            context("default"),
            "read_context_bundle",
            json!({"space_id": "default", "format": "markdown"}),
        )
        .await
        .unwrap();
    let rendered_response = registry
        .call(
            context("default"),
            "read_context_bundle",
            json!({"space_id": "default", "include_rendered_markdown": true}),
        )
        .await
        .unwrap();
    let mem_fs_response = registry
        .call(
            context("default"),
            "mem_fs",
            json!({"command": "cat /context/bundle.md"}),
        )
        .await
        .unwrap();

    let json_digest = json_response["_meta"]["nmem-edge"]["retrieval"]["context_manifest_digest"]
        .as_str()
        .unwrap();
    assert_eq!(json_digest.len(), 64);
    assert_eq!(
        markdown_response["_meta"]["nmem-edge"]["retrieval"]["context_manifest_digest"],
        json_digest
    );
    assert_eq!(
        mem_fs_response["_meta"]["nmem-edge"]["retrieval"]["context_manifest_digest"],
        json_digest
    );
    for response in [&json_response, &markdown_response, &mem_fs_response] {
        assert_eq!(
            response["_meta"]["nmem-edge"]["store_generation"],
            response["_meta"]["nmem-edge"]["retrieval"]["store_generation"]
        );
        assert_eq!(
            response["_meta"]["nmem-edge"]["index_generation"],
            response["_meta"]["nmem-edge"]["retrieval"]["index_generation"]
        );
        assert_eq!(
            response["_meta"]["nmem-edge"]["snapshot_id"],
            "fixture-export-v3"
        );
    }

    let json_payload = tool_text(&json_response);
    assert!(json_payload.get("rendered_markdown").is_none());
    let mut rendered_payload = tool_text(&rendered_response);
    let rendered_markdown = rendered_payload
        .as_object_mut()
        .unwrap()
        .remove("rendered_markdown")
        .unwrap();
    assert_eq!(rendered_payload, json_payload);
    assert_eq!(rendered_markdown, tool_text(&markdown_response)["content"]);
    assert_eq!(
        rendered_response["_meta"]["nmem-edge"]["retrieval"]["context_manifest_digest"],
        json_digest
    );
    assert!(json_payload["rules"].to_string().contains("fixture-rule"));
    assert!(json_payload["working_memory"]["content"]
        .as_str()
        .unwrap()
        .contains("Fixture Working Memory"));
    for response in [&markdown_response, &mem_fs_response] {
        let markdown = tool_text(response)["content"].as_str().unwrap().to_string();
        assert!(markdown.contains("synthetic rule"));
        assert!(markdown.contains("Fixture Working Memory"));
    }
}

#[tokio::test]
async fn authored_write_intent_is_preserved_and_source_derived_fails_before_commit() {
    let (temp, store, registry) = fixture_registry().await;
    let authored = json!({"version": 1, "kind": "authored"});
    let response = registry
        .call(
            context_with_request("fixture-space", "authored-replay"),
            "memory_add",
            json!({
                "id": "explicit-authored",
                "content": "An authored observation",
                "unit_type": "fact",
                "write_intent": authored
            }),
        )
        .await
        .unwrap();
    assert!(!tool_text(&response)["memory_id"].is_null());
    let connection = Connection::open(temp.path().join("state/store.sqlite3")).unwrap();
    let outbox_input: String = connection
        .query_row(
            "SELECT payload_json FROM outbox WHERE edge_id = 'explicit-authored'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&outbox_input).unwrap()["write_intent"],
        authored
    );
    let outbox_before: i64 = connection
        .query_row("SELECT COUNT(*) FROM outbox", [], |row| row.get(0))
        .unwrap();
    let before = store.read_freshness().await.unwrap().store_generation;
    for assessment in ["source_support", "human_ruling"] {
        let error = registry
            .call(
                context_with_request("fixture-space", "authored-replay"),
                "memory_add",
                json!({
                    "id": assessment,
                    "content": "A claim requiring authoritative source evidence",
                    "write_intent": {
                        "version": 1,
                        "kind": "source_derived",
                        "assessment": assessment,
                        "source": {
                            "kind": "thread",
                            "thread_id": "fixture-thread",
                            "message_ids": ["fixture-message"]
                        }
                    }
                }),
            )
            .await
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("authoritative server assessment"));
        assert!(store
            .read_object("fixture-space", assessment)
            .await
            .unwrap()
            .is_none());
    }
    assert_eq!(
        store.read_freshness().await.unwrap().store_generation,
        before
    );
    assert_eq!(
        connection
            .query_row("SELECT COUNT(*) FROM outbox", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        outbox_before
    );
}

#[tokio::test]
async fn exact_thread_reference_overrides_hint_and_keeps_storage_rows_separate() {
    let (temp, store, registry) = fixture_registry().await;
    for row in ["row-a", "row-b"] {
        seed_object(
            &store,
            "Thread",
            row,
            json!({"thread_id": "shared-thread", "title": "shared-thread"}),
        )
        .await;
        seed_object(
            &store,
            "ThreadMessage",
            &format!("message-{row}"),
            json!({
                "thread_id": "shared-thread",
                "thread_storage_id": row,
                "message_id": format!("message-{row}"),
                "content": format!("needle from {row}"),
                "order_index": 0
            }),
        )
        .await;
    }
    Connection::open(temp.path().join("state/store.sqlite3"))
        .unwrap()
        .execute_batch(
            "WITH RECURSIVE sequence(value) AS (
                 SELECT 0 UNION ALL SELECT value + 1 FROM sequence WHERE value < 5000
             )
             INSERT INTO canonical_objects(
                 edge_id, space_id, object_type, canonical_json, canonical_digest,
                 origin, generation, created_at_unix_ms, updated_at_unix_ms
             )
             SELECT printf('unrelated-message-%04d', value), 'fixture-space', 'ThreadMessage',
                    json_object('thread_id', 'another-thread', 'thread_storage_id', 'another-row',
                                'content', 'needle from an unrelated thread'),
                    lower(hex(randomblob(32))), 'remote', 1, 1, 1 FROM sequence;",
        )
        .unwrap();
    let reference = format!(
        "nowledgemem://thread/by-id/{}",
        URL_SAFE_NO_PAD.encode("row-a")
    );
    let listing = registry
        .call(
            context("fixture-space"),
            "thread_search",
            json!({"query": "shared-thread"}),
        )
        .await
        .unwrap();
    let listing = tool_text(&listing);
    let row = listing["threads"]
        .as_array()
        .unwrap()
        .iter()
        .find(|thread| thread["storage_id"] == "row-a")
        .expect("thread search must expose the physical row selector");
    assert_eq!(row["thread_id"], "shared-thread");
    assert_eq!(row["thread_reference"], reference);
    for hint in [None, Some("row-b")] {
        let mut args = json!({"thread_reference": reference, "limit": 1});
        if let Some(hint) = hint {
            args["thread_id"] = json!(hint);
        }
        let response = registry
            .call(context("fixture-space"), "thread_fetch_messages", args)
            .await
            .unwrap();
        let payload = tool_text(&response);
        assert_eq!(payload["total"], 1);
        assert_eq!(payload["messages"][0]["message_id"], "message-row-a");
        assert_eq!(payload["thread_reference"], reference);
        assert_eq!(payload["thread_id"], "shared-thread");
    }
    let searched = registry
        .call(
            context("fixture-space"),
            "search_thread_messages",
            json!({"thread_reference": reference, "query": "needle"}),
        )
        .await
        .unwrap();
    assert_eq!(
        tool_text(&searched)["matches"][0]["message_id"],
        "message-row-a"
    );
    for invalid in [
        "row-a".to_string(),
        "nowledgemem://thread/by-id/".to_string(),
        "nowledgemem://thread/by-id/!!!".to_string(),
        format!(
            "nowledgemem://thread/by-id/{}",
            URL_SAFE_NO_PAD.encode("missing")
        ),
        format!(
            "nowledgemem://thread/by-id/{}",
            URL_SAFE_NO_PAD.encode("fixture-memory")
        ),
    ] {
        assert!(registry
            .call(
                context("fixture-space"),
                "thread_fetch_messages",
                json!({"thread_reference": invalid, "thread_id": "row-b"}),
            )
            .await
            .is_err());
    }
    assert!(registry
        .call(
            context("another-space"),
            "thread_fetch_messages",
            json!({"thread_reference": reference, "thread_id": "row-b"}),
        )
        .await
        .is_err());
}

#[tokio::test]
async fn crystal_inventory_is_scoped_and_includes_archived_versions_after_first_page() {
    let (temp, store, registry) = fixture_registry().await;
    Connection::open(temp.path().join("state/store.sqlite3"))
        .unwrap()
        .execute_batch(
            "WITH RECURSIVE sequence(value) AS (
                 SELECT 0 UNION ALL SELECT value + 1 FROM sequence WHERE value < 10000
             )
             INSERT INTO canonical_objects(
                 edge_id, space_id, object_type, canonical_json, canonical_digest,
                 origin, generation, created_at_unix_ms, updated_at_unix_ms
             )
             SELECT printf('distractor-%03d', value), 'fixture-space', 'Memory',
                    json_object('content', 'ordinary memory'), lower(hex(randomblob(32))),
                    'remote', 1, 1, 1 FROM sequence;",
        )
        .unwrap();
    seed_object(
        &store,
        "Memory",
        "z-archived-crystal",
        json!({"content": "retained knowledge", "unit_type": "crystal", "is_latest": false, "archived": true}),
    )
    .await;
    let response = registry
        .call(
            context("fixture-space"),
            "list_crystals",
            json!({"space_id": "fixture-space"}),
        )
        .await
        .unwrap();
    let payload = tool_text(&response);
    assert_eq!(payload["count"], 1);
    assert_eq!(payload["crystals"][0]["space_id"], "fixture-space");
    let paged = registry
        .call(
            context("fixture-space"),
            "list_crystals",
            json!({"space_id": "fixture-space", "offset": 1}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&paged)["count"], 1);
    assert!(tool_text(&paged)["crystals"].as_array().unwrap().is_empty());
    assert!(registry
        .call(
            context("another-space"),
            "list_crystals",
            json!({"space_id": "fixture-space"}),
        )
        .await
        .is_err());
}

#[tokio::test]
async fn context_bundle_does_not_silently_truncate_rules() {
    let (_temp, store, registry) = fixture_registry().await;
    for index in 0..61 {
        seed_object(
            &store,
            "Setting",
            &format!("context-rule-{index:02}"),
            json!({"text": format!("rule number {index:02}")}),
        )
        .await;
    }

    let response = registry
        .call(
            context("fixture-space"),
            "read_context_bundle",
            json!({
                "format": "json",
                "include_working_memory": false,
                "space_id": "fixture-space"
            }),
        )
        .await
        .unwrap();
    let payload = tool_text(&response);
    assert_eq!(payload["rules"].as_array().unwrap().len(), 61);
    assert_eq!(response["_meta"]["nmem-edge"]["retrieval"]["examined"], 61);
    assert_eq!(response["_meta"]["nmem-edge"]["retrieval"]["returned"], 61);
    assert_eq!(
        response["_meta"]["nmem-edge"]["retrieval"]["complete"],
        true
    );
}

#[tokio::test]
async fn context_bundle_fails_closed_when_rule_limit_is_exceeded() {
    let (temp, _store, registry) = fixture_registry().await;
    Connection::open(temp.path().join("state/store.sqlite3"))
        .unwrap()
        .execute_batch(
            "WITH RECURSIVE sequence(value) AS (
                 SELECT 0
                 UNION ALL
                 SELECT value + 1 FROM sequence WHERE value < 10000
             )
             INSERT INTO canonical_objects(
                 edge_id, space_id, object_type, canonical_json, canonical_digest,
                 origin, generation, recorded_at_unix_ms, event_start,
                 created_at_unix_ms, updated_at_unix_ms
             )
             SELECT printf('context-overflow-%05d', value),
                    'fixture-space',
                    'Setting',
                    json_object('text', printf('rule number %05d', value)),
                    lower(hex(randomblob(32))),
                    'remote',
                    1,
                    NULL,
                    NULL,
                    1,
                    1
             FROM sequence;",
        )
        .unwrap();

    let error = registry
        .call(
            context("fixture-space"),
            "read_context_bundle",
            json!({
                "format": "json",
                "include_working_memory": false,
                "space_id": "fixture-space"
            }),
        )
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("context rules exceed the 10000 object limit"));
}

#[tokio::test]
async fn mcp_read_lifecycle_is_fully_local() {
    let (_temp, store) = imported_store().await;
    store
        .memory_add(
            memory(
                "receipt-http",
                "edge-http",
                "fixture-space",
                "http offline needle",
                &[],
                70,
            ),
            MutationFault::None,
        )
        .await
        .unwrap();
    let registry = Arc::new(ToolRegistry::new(store).unwrap());
    let principal = Principal::new(
        "fixture-principal",
        "fixture-space",
        ["fixture-space"],
        "fixture-agent",
        "test",
    )
    .unwrap();
    let app = McpService::new(
        EdgeConfig::default(),
        Authenticator::new(principal, CredentialStore::default()),
        registry,
    )
    .unwrap()
    .router();
    let peer: SocketAddr = "127.0.0.1:41000".parse().unwrap();
    let mut initialize = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json")
        .body(Body::from(
            serde_json::to_vec(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {"name": "offline-test", "version": "1"},
                    "space_id": "fixture-space",
                    "agent_id": "fixture-agent",
                    "source_app": "test"
                }
            }))
            .unwrap(),
        ))
        .unwrap();
    initialize.extensions_mut().insert(ConnectInfo(peer));
    let initialized = app.clone().oneshot(initialize).await.unwrap();
    assert_eq!(initialized.status(), StatusCode::OK);
    let session = initialized.headers()["mcp-session-id"]
        .to_str()
        .unwrap()
        .to_string();

    let mut notification = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json")
        .header("mcp-session-id", &session)
        .body(Body::from(
            serde_json::to_vec(&json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized",
                "params": {}
            }))
            .unwrap(),
        ))
        .unwrap();
    notification.extensions_mut().insert(ConnectInfo(peer));
    assert_eq!(
        app.clone().oneshot(notification).await.unwrap().status(),
        StatusCode::ACCEPTED
    );

    let mut call = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json")
        .header("mcp-session-id", &session)
        .body(Body::from(
            serde_json::to_vec(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "memory_search",
                    "arguments": {"query": "needle", "space_id": "fixture-space"}
                }
            }))
            .unwrap(),
        ))
        .unwrap();
    call.extensions_mut().insert(ConnectInfo(peer));
    let response = app.clone().oneshot(call).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        payload["result"]["_meta"]["nmem-edge"]["execution_source"],
        "local"
    );
    assert_eq!(
        tool_text(&payload["result"])["results"][0]["memory_id"],
        "edge-http"
    );

    let mutation_body = json!({
        "jsonrpc": "2.0",
        "id": "stable-mutation",
        "method": "tools/call",
        "params": {
            "name": "memory_add",
            "arguments": {
                "id": "mcp-local-write",
                "content": "MCP durable write",
                "unit_type": "fact"
            }
        }
    });
    let mut call = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json")
        .header("mcp-session-id", &session)
        .body(Body::from(serde_json::to_vec(&mutation_body).unwrap()))
        .unwrap();
    call.extensions_mut().insert(ConnectInfo(peer));
    let response = app.clone().oneshot(call).await.unwrap();
    let response = response_json(response).await;
    assert_eq!(tool_text(&response["result"])["status"], "completed");

    let mut replay = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json")
        .header("mcp-session-id", session)
        .body(Body::from(serde_json::to_vec(&mutation_body).unwrap()))
        .unwrap();
    replay.extensions_mut().insert(ConnectInfo(peer));
    let response = app.oneshot(replay).await.unwrap();
    let response = response_json(response).await;
    assert_eq!(tool_text(&response["result"])["replayed"], true);
}

#[tokio::test]
async fn registry_is_ready_only_with_all_fixture_handlers() {
    let (_temp, _store, registry) = fixture_registry().await;
    let fixture: Value = serde_json::from_slice(nmem_edge::contract::PINNED_TOOLS_FIXTURE).unwrap();
    let names = fixture["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_string())
        .collect::<BTreeSet<_>>();

    assert_eq!(names.len(), PINNED_TOOL_COUNT);
    assert_eq!(registry.handler_names(), &names);
    assert!(registry.ready());
}

#[tokio::test]
async fn generated_memory_id_is_persisted_in_remote_outbox_payload() {
    let (_temp, store, registry) = fixture_registry().await;
    let result = registry
        .call(
            context_with_request("fixture-space", "generated-memory-id"),
            "memory_add",
            json!({
                "content": "generated identity must survive remote replay",
                "unit_type": "fact"
            }),
        )
        .await
        .unwrap();
    let memory_id = tool_text(&result)["memory_id"]
        .as_str()
        .unwrap()
        .to_string();
    let connection = Connection::open(store.database_path()).unwrap();
    let payload: String = connection
        .query_row(
            "SELECT payload_json
             FROM outbox
             JOIN operation_events USING(event_id)
             WHERE operation_events.operation = 'memory_add'
             ORDER BY outbox.created_at_unix_ms DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let payload: Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(payload["id"], memory_id);
    assert_eq!(payload["space_id"], "fixture-space");
}

#[tokio::test]
async fn memory_commands_are_idempotent_visible_and_space_scoped() {
    let (_temp, _store, registry) = fixture_registry().await;
    let added = registry
        .call(
            context_with_request("fixture-space", "request-memory-add"),
            "memory_add",
            json!({
                "id": "local-memory",
                "content": "local mutation searchable needle",
                "title": "Local mutation",
                "labels": "offline,edge",
                "unit_type": "learning",
                "space_id": "fixture-space"
            }),
        )
        .await
        .unwrap();
    let added = tool_text(&added);
    assert_eq!(added["memory_id"], "local-memory");
    assert_eq!(added["status"], "completed");

    let replay = registry
        .call(
            context_with_request("fixture-space", "request-memory-add"),
            "memory_add",
            json!({
                "id": "local-memory",
                "content": "local mutation searchable needle",
                "title": "Local mutation",
                "labels": "offline,edge",
                "unit_type": "learning",
                "space_id": "fixture-space"
            }),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&replay)["replayed"], true);

    let conflict = registry
        .call(
            context_with_request("fixture-space", "request-memory-add"),
            "memory_add",
            json!({
                "id": "local-memory",
                "content": "different payload",
                "unit_type": "learning"
            }),
        )
        .await
        .unwrap_err();
    assert!(conflict
        .to_string()
        .contains("reused with different content"));

    let distinct_intent = registry
        .call(
            context_with_request("fixture-space", "request-memory-upsert"),
            "memory_add",
            json!({
                "id": "local-memory",
                "content": "new request updates the stable object",
                "unit_type": "learning"
            }),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&distinct_intent)["replayed"], false);

    let updated = registry
        .call(
            context("fixture-space"),
            "memory_update",
            json!({"memory_id": "local-memory", "content": "updated durable needle"}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&updated)["status"], "completed");
    let read = registry
        .call(
            context("fixture-space"),
            "get_memory_by_id",
            json!({"memory_id": "local-memory"}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&read)["content"], "updated durable needle");

    registry
        .call(
            context("fixture-space"),
            "memory_add",
            json!({"id": "local-target", "content": "target", "unit_type": "fact"}),
        )
        .await
        .unwrap();
    let relation = registry
        .call(
            context("fixture-space"),
            "memory_relation_add",
            json!({
                "source_memory_id": "local-memory",
                "target_memory_id": "local-target",
                "relation_type": "supports"
            }),
        )
        .await
        .unwrap();
    let relation_id = tool_text(&relation)["relation_id"]
        .as_str()
        .unwrap()
        .to_string();
    registry
        .call(
            context("fixture-space"),
            "memory_relation_update",
            json!({"relation_id": relation_id, "confidence": 0.75}),
        )
        .await
        .unwrap();
    let listed = registry
        .call(
            context("fixture-space"),
            "memory_relation_list",
            json!({"memory_id": "local-memory"}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&listed)["count"], 1);
    registry
        .call(
            context("fixture-space"),
            "memory_relation_delete",
            json!({"relation_id": relation_id}),
        )
        .await
        .unwrap();

    registry
        .call(
            context("fixture-space"),
            "memory_supersede",
            json!({"old_memory_id": "local-memory", "new_memory_id": "local-target"}),
        )
        .await
        .unwrap();
    let chain = registry
        .call(
            context("fixture-space"),
            "memory_evolves_chain",
            json!({"memory_id": "local-memory"}),
        )
        .await
        .unwrap();
    assert!(tool_text(&chain)["chain"].as_array().unwrap().len() >= 2);

    let preview = registry
        .call(
            context("fixture-space"),
            "memory_evolves_revise",
            json!({
                "memory_ids": ["local-memory", "local-target"],
                "decision": "keep_both_linked",
                "keep_both_relation": "confirms"
            }),
        )
        .await
        .unwrap();
    let plan_id = tool_text(&preview)["plan_id"].as_str().unwrap().to_string();
    registry
        .call(
            context("fixture-space"),
            "memory_evolves_revise",
            json!({
                "memory_ids": ["local-memory", "local-target"],
                "decision": "keep_both_linked",
                "keep_both_relation": "confirms",
                "dry_run": false,
                "plan_id": plan_id
            }),
        )
        .await
        .unwrap();

    registry
        .call(
            context("fixture-space"),
            "memory_delete",
            json!({"memory_id": "local-memory"}),
        )
        .await
        .unwrap();
    let deleted = registry
        .call(
            context("fixture-space"),
            "get_memory_by_id",
            json!({"memory_id": "local-memory"}),
        )
        .await
        .unwrap();
    assert!(tool_text(&deleted)["error"]
        .as_str()
        .unwrap()
        .contains("not found"));

    let denied = registry
        .call(
            context("other-space"),
            "memory_update",
            json!({"memory_id": "local-target", "title": "forbidden"}),
        )
        .await
        .unwrap_err();
    assert!(denied.to_string().contains("does not exist"));
}

#[tokio::test]
async fn entity_and_label_commands_require_fresh_confirmation_and_preserve_assignments() {
    let (_temp, store, registry) = fixture_registry().await;
    seed_object(
        &store,
        "Entity",
        "entity-target",
        json!({"id": "entity-target", "name": "Canonical Entity", "entity_type": "CONCEPT"}),
    )
    .await;
    let preview = registry
        .call(
            context("fixture-space"),
            "entity_merge",
            json!({"source_entity_id": "fixture-entity", "target_entity_id": "entity-target"}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&preview)["preview"], true);
    registry
        .call(
            context("fixture-space"),
            "entity_merge",
            json!({
                "source_entity_id": "fixture-entity",
                "target_entity_id": "entity-target",
                "dry_run": false,
                "confirm_source_entity_id": "fixture-entity"
            }),
        )
        .await
        .unwrap();
    assert!(store
        .read_object("fixture-space", "fixture-entity")
        .await
        .unwrap()
        .is_none());

    seed_object(
        &store,
        "Entity",
        "entity-delete",
        json!({"id": "entity-delete", "name": "Delete Entity", "entity_type": "CONCEPT"}),
    )
    .await;
    registry
        .call(
            context("fixture-space"),
            "entity_delete",
            json!({
                "entity_id": "entity-delete",
                "dry_run": false,
                "confirm_entity_id": "entity-delete"
            }),
        )
        .await
        .unwrap();
    assert!(store
        .read_object("fixture-space", "entity-delete")
        .await
        .unwrap()
        .is_none());

    seed_object(
        &store,
        "Label",
        "label-target",
        json!({"id": "label-target", "name": "merged-label", "canonical_name": "merged-label"}),
    )
    .await;
    registry
        .call(
            context("fixture-space"),
            "memory_add",
            json!({
                "id": "labelled-memory",
                "content": "label merge witness",
                "labels": "fixture-label",
                "unit_type": "fact"
            }),
        )
        .await
        .unwrap();
    let preview = registry
        .call(
            context("fixture-space"),
            "label_merge",
            json!({"source_label_id": "fixture-label", "target_label_id": "label-target"}),
        )
        .await
        .unwrap();
    let plan_id = tool_text(&preview)["plan_id"].as_str().unwrap().to_string();
    registry
        .call(
            context("fixture-space"),
            "label_merge",
            json!({
                "source_label_id": "fixture-label",
                "target_label_id": "label-target",
                "dry_run": false,
                "plan_id": plan_id
            }),
        )
        .await
        .unwrap();
    let assigned = registry
        .call(
            context("fixture-space"),
            "query_by_labels",
            json!({"labels": ["merged-label"], "node_type": "memory"}),
        )
        .await
        .unwrap();
    assert!(tool_text(&assigned)["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|memory| memory["id"] == "labelled-memory"));

    let delete_preview = registry
        .call(
            context("fixture-space"),
            "label_delete",
            json!({"label_id": "label-target"}),
        )
        .await
        .unwrap();
    let delete_plan = tool_text(&delete_preview)["plan_id"]
        .as_str()
        .unwrap()
        .to_string();
    registry
        .call(
            context("fixture-space"),
            "label_delete",
            json!({"label_id": "label-target", "dry_run": false, "plan_id": delete_plan}),
        )
        .await
        .unwrap();
    let assigned = registry
        .call(
            context("fixture-space"),
            "query_by_labels",
            json!({"labels": ["merged-label"], "node_type": "memory"}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&assigned)["count"], 0);
}

#[tokio::test]
async fn library_and_thread_commands_publish_complete_local_objects() {
    let (_temp, store, registry) = fixture_registry().await;
    let source = registry
        .call(
            context_with_request("fixture-space", "request-library-add"),
            "library_add",
            json!({
                "filename": "offline.md",
                "content": "# Offline\n\nLibrary durable needle.",
                "labels": ["docs"]
            }),
        )
        .await
        .unwrap();
    let source = tool_text(&source);
    let source_id = source["source_id"].as_str().unwrap();
    let replay = registry
        .call(
            context_with_request("fixture-space", "request-library-add"),
            "library_add",
            json!({
                "filename": "offline.md",
                "content": "# Offline\n\nLibrary durable needle.",
                "labels": ["docs"]
            }),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&replay)["replayed"], true);
    let content = registry
        .call(
            context("fixture-space"),
            "read_source_content",
            json!({"source_id": source_id}),
        )
        .await
        .unwrap();
    assert!(tool_text(&content)["content"]
        .as_str()
        .unwrap()
        .contains("Library durable needle"));

    let artifact = registry
        .call(
            context("fixture-space"),
            "create_artifact",
            json!({"title": "Edge report", "content": "# Edge report\n\nDurable body.", "kind": "report"}),
        )
        .await
        .unwrap();
    let artifact_id = tool_text(&artifact)["artifact_id"]
        .as_str()
        .unwrap()
        .to_string();
    let content = registry
        .call(
            context("fixture-space"),
            "read_artifact_content",
            json!({"artifact_id": artifact_id}),
        )
        .await
        .unwrap();
    assert!(tool_text(&content)["content"]
        .as_str()
        .unwrap()
        .contains("Durable body"));

    seed_object(
        &store,
        "ThreadMessage",
        "attachment-message",
        json!({
            "attachments": [{
                "attachment_id": "attachment-1",
                "content": "attachment durable needle",
                "filename": "attachment.txt",
                "local_path": "/host/attachment.txt",
                "provider": "test"
            }],
            "content": "message",
            "message_id": "message-1",
            "thread_id": "fixture-thread"
        }),
    )
    .await;
    let attachment = registry
        .call(
            context("fixture-space"),
            "save_thread_attachment",
            json!({
                "provider": "test",
                "thread_id": "fixture-thread",
                "message_id": "message-1",
                "attachment_id": "attachment-1",
                "space_id": "fixture-space",
                "local_path": "/host/attachment.txt"
            }),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&attachment)["status"], "completed");

    registry
        .call(
            context("fixture-space"),
            "thread_delete",
            json!({"thread_id": "fixture-thread", "cascade_delete_memories": false}),
        )
        .await
        .unwrap();
    let thread = registry
        .call(
            context("fixture-space"),
            "thread_search",
            json!({"query": "Fixture thread"}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&thread)["total_found"], 0);
    assert!(store
        .read_object("fixture-space", "attachment-message")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn mem_fs_and_timeline_commands_have_durable_local_lifecycles() {
    let (_temp, store, registry) = fixture_registry().await;
    let written = registry
        .call(
            context("fixture-space"),
            "mem_fs",
            json!({"command": "write /memories/by-id/fs-memory.memory.md --body 'filesystem durable body'"}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&written)["status"], "completed");
    let read = registry
        .call(
            context("fixture-space"),
            "mem_fs",
            json!({"command": "cat /memories/by-id/fs-memory.memory.md"}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&read)["content"], "filesystem durable body");
    registry
        .call(
            context("fixture-space"),
            "mem_fs",
            json!({"command": "rm /memories/by-id/fs-memory.memory.md"}),
        )
        .await
        .unwrap();
    let removed = registry
        .call(
            context("fixture-space"),
            "mem_fs",
            json!({"command": "stat /memories/by-id/fs-memory.memory.md"}),
        )
        .await
        .unwrap();
    assert!(tool_text(&removed)["error"]
        .as_str()
        .unwrap()
        .contains("not found"));

    let before = store
        .count_objects("fixture-space", &["Memory".to_string()])
        .await
        .unwrap();
    registry
        .call(
            context("fixture-space"),
            "mem_fs",
            json!({"command": "write /memories/by-id/fixture-memory.memory.md --body 'updated imported memory'"}),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .count_objects("fixture-space", &["Memory".to_string()])
            .await
            .unwrap(),
        before
    );
    let updated = store
        .read_object("fixture-space", "fixture-memory")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.canonical["content"], "updated imported memory");

    let scheduled = registry
        .call(
            context("fixture-space"),
            "schedule_follow_up",
            json!({
                "scheduled_at": "2999-01-01T00:00:00Z",
                "note": "review offline synchronization",
                "title": "Review edge"
            }),
        )
        .await
        .unwrap();
    let scheduled = tool_text(&scheduled);
    assert_eq!(scheduled["status"], "pending");
    let event_id = scheduled["event_id"].as_str().unwrap().to_string();
    let operation = store
        .read_operation(scheduled["operation_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.state, OperationState::Pending);

    let preview = registry
        .call(
            context("fixture-space"),
            "resolve_timeline_review",
            json!({"event_id": event_id, "action": "keep_both_linked", "preview": true}),
        )
        .await
        .unwrap();
    let plan_id = tool_text(&preview)["plan_id"].as_str().unwrap().to_string();
    registry
        .call(
            context("fixture-space"),
            "resolve_timeline_review",
            json!({
                "event_id": event_id,
                "action": "keep_both_linked",
                "preview": false,
                "plan_id": plan_id
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .read_object("fixture-space", &event_id)
            .await
            .unwrap()
            .unwrap()
            .canonical["state"],
        "resolved"
    );

    let catchup = registry
        .call(
            context("fixture-space"),
            "trigger_memory_catchup",
            json!({"horizon": "7"}),
        )
        .await
        .unwrap();
    let catchup = tool_text(&catchup);
    assert_eq!(catchup["status"], "failed");
    let operation = store
        .read_operation(catchup["operation_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.state, OperationState::Failed);
}

#[tokio::test]
async fn owner_space_profiles_are_cached_and_served_while_the_owner_is_away() {
    let (_temp, store, registry) = fixture_registry().await;

    // Without a cached owner profile the gateway reports an honest placeholder
    // instead of pretending the space has a profile.
    let listed = tool_text(
        &registry
            .call(context("default"), "list_spaces", json!({}))
            .await
            .unwrap(),
    );
    let entry = listed["spaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|space| space["id"] == json!("default"))
        .expect("default space");
    assert_eq!(entry["hasProfile"], json!(false));
    assert_eq!(listed["cachedAtUnixMs"], Value::Null);

    // The owner's answer is cached during synchronization, then served locally
    // with the owner's own names, retrieval mode, and usage.
    store
        .cache_space_profiles(
            json!({
                "enabled": true,
                "status": "success",
                "spaces": [{
                    "id": "default",
                    "key": "default",
                    "name": "Default",
                    "aliases": [],
                    "defaultRetrievalMode": "strict",
                    "hasProfile": true,
                    "usage": {"memories": 2710}
                }]
            }),
            "nmem.guohuasun.com",
            1_700_000_000_000,
        )
        .await
        .unwrap();

    let listed = tool_text(
        &registry
            .call(context("default"), "list_spaces", json!({}))
            .await
            .unwrap(),
    );
    assert_eq!(listed["cachedAtUnixMs"], json!(1_700_000_000_000i64));
    let entry = listed["spaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|space| space["id"] == json!("default"))
        .expect("default space");
    assert_eq!(entry["name"], json!("Default"));
    assert_eq!(entry["hasProfile"], json!(true));
    assert_eq!(entry["defaultRetrievalMode"], json!("strict"));
    assert_eq!(entry["usage"]["memories"], json!(2710));

    let profile = tool_text(
        &registry
            .call(
                context("default"),
                "get_space_profile",
                json!({"space_ref": "default"}),
            )
            .await
            .unwrap(),
    );
    assert_eq!(profile["defaultRetrievalMode"], json!("strict"));
}
