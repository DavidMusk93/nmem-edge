use std::fs;

use nmem_edge::mcp::{ToolContext, ToolHandler};
use nmem_edge::store::{ImportLimits, ImportMode, PublicationFault, Store};
use nmem_edge::tools::ToolRegistry;
use serde_json::json;
use tempfile::TempDir;

#[tokio::test]
#[ignore = "requires an explicitly supplied private export archive"]
async fn real_export_v3_bootstraps_without_format_rewriting() {
    let path = std::env::var("NMEM_EDGE_LIVE_EXPORT")
        .expect("set NMEM_EDGE_LIVE_EXPORT to a private export-v3 archive");
    let archive = fs::read(path).expect("read live export");
    let temp = TempDir::new().expect("temporary state");
    let store = Store::open(temp.path().join("state")).expect("open store");

    let outcome = store
        .import_archive(
            archive,
            "authenticated-live-nmem",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .expect("import unmodified live export");

    assert!(outcome.imported_objects > 3_000);
    assert!(outcome.imported_relationships > 1_000);
    assert!(store.is_admitted().await.expect("read admission"));
    store
        .verify_integrity()
        .await
        .expect("verify imported store");

    let registry = ToolRegistry::new(store).expect("build local read registry");
    let context = ToolContext {
        principal_id: "live-import-probe".to_string(),
        space_id: "default".to_string(),
        agent_id: "nmem-edge".to_string(),
        source_app: "local-test".to_string(),
        request_id: None,
    };
    for (name, arguments) in [
        ("graph_stats", json!({})),
        ("list_spaces", json!({})),
        (
            "memory_search",
            json!({"query": "u4-no-match-7f45b9b8", "space_id": "default", "limit": 1}),
        ),
        (
            "thread_search",
            json!({"query": "u4-no-match-7f45b9b8", "space_id": "default", "limit": 1}),
        ),
        ("ontology_read", json!({"space_id": "default"})),
    ] {
        let result = registry
            .call(context.clone(), name, arguments)
            .await
            .unwrap_or_else(|error| panic!("{name} failed against live export: {error}"));
        assert_eq!(result["isError"], false, "{name}");
        assert_eq!(result["_meta"]["nmem-edge"]["execution_source"], "local");
    }
}
