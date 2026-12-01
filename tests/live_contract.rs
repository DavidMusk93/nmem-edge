use std::fs;

use nmem_edge::sync::compatibility::{
    classify_pinned_tools_contract, CompatibilityState, DirectionCompatibility,
};
use serde_json::Value;

#[test]
#[ignore = "requires an explicitly supplied read-only tools/list capture"]
fn read_only_live_capture_accepts_current_additive_contract() {
    let path = std::env::var("NMEM_EDGE_LIVE_TOOLS_CAPTURE")
        .expect("set NMEM_EDGE_LIVE_TOOLS_CAPTURE to a read-only JSONL capture");
    let capture = fs::read_to_string(path).expect("read capture");
    let messages = capture
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect::<Vec<_>>();
    let server_version = messages
        .iter()
        .find_map(|value| value.pointer("/result/serverInfo/version"))
        .and_then(Value::as_str)
        .expect("capture must include initialize serverInfo.version");
    let live = messages
        .iter()
        .find(|value| value.pointer("/result/tools").is_some())
        .expect("capture must include a tools/list result");
    let report =
        classify_pinned_tools_contract(live, server_version).expect("classify live contract");

    assert_eq!(report.state, CompatibilityState::Additive);
    assert_eq!(report.push, DirectionCompatibility::Compatible);
    assert_eq!(report.pull, DirectionCompatibility::Unchecked);
    assert_eq!(server_version, nmem_edge::contract::PINNED_SERVER_VERSION);
    assert_eq!(report.remote_tool_count, 75);
    assert_eq!(
        report.added_tools,
        vec![
            "entity_aliases",
            "extract_knowledge_graph",
            "fetch_url",
            "memory_identity_extract",
            "memory_identity_read",
            "obsidian_get_note",
            "obsidian_search",
            "read_skill",
            "run_community_detection",
            "sync_thread",
            "visibility_reason",
            "web_search",
        ]
    );
    assert_eq!(report.added_tool_count, report.added_tools.len());
    assert!(report.missing_required_tools.is_empty());
    assert!(report.changed_required_tools.is_empty());
}
