use std::collections::{BTreeMap, BTreeSet};
use std::io::Cursor;

use nmem_edge::contract::{
    behavior_matrix, diff_tools_manifests, generate_minimal_export_v3, inspect_export_v3,
    mem_fs_action_policies, normalize_tools_manifest, remote_effect_matrix, sha256_hex,
    sqlite_has_fts5, validate_snapshot_observations, AiLifecycle, RemoteVerification,
    SnapshotObservation, PINNED_MANIFEST_SHA256, PINNED_NON_READ_ONLY_TOOLS,
    PINNED_READ_ONLY_TOOLS, PINNED_TOOL_COUNT,
};
use nmem_edge::sync::compatibility::{
    classify_pinned_tools_contract, classify_tools_contract, compare_transport_contracts,
    CompatibilityState, DirectionCompatibility,
};
use serde_json::{json, Value};

const TOOLS_FIXTURE: &[u8] = nmem_edge::contract::PINNED_TOOLS_FIXTURE;

fn fixture() -> Value {
    serde_json::from_slice(TOOLS_FIXTURE).expect("tools fixture must be JSON")
}

fn tools(value: &Value) -> &[Value] {
    value["tools"].as_array().expect("fixture tools array")
}

#[test]
fn current_owner_contract_allows_push_without_exposing_upstream_only_tools() {
    let upstream: Value =
        serde_json::from_slice(include_bytes!("fixtures/upstream-tools-list-0.10.116.json"))
            .unwrap();
    let report = classify_pinned_tools_contract(&upstream, "0.10.116").unwrap();
    assert_eq!(report.state, CompatibilityState::Additive);
    assert_eq!(report.push, DirectionCompatibility::Compatible);
    assert_eq!(report.remote_tool_count, 75);
    assert_eq!(report.added_tool_count, 12);
    assert_eq!(
        report.manifest_fingerprint,
        "86269e567cf27aef51421081245a7deb63d410613c184841c7fa3cc78081440c"
    );
    assert!(report.changed_required_tools.is_empty());
    assert!(report.missing_required_tools.is_empty());
    let supported: Value =
        serde_json::from_slice(include_bytes!("fixtures/tools-list-0.10.116.json")).unwrap();
    assert_eq!(tools(&supported).len(), PINNED_TOOL_COUNT);
    for tool in tools(&supported) {
        assert!(tools(&upstream).contains(tool));
    }
}

#[test]
fn previous_owner_write_schema_is_still_detected_as_contract_drift() {
    let previous: Value =
        serde_json::from_slice(include_bytes!("fixtures/tools-list-0.10.91.json")).unwrap();
    let report = classify_pinned_tools_contract(&previous, "0.10.91").unwrap();
    assert_eq!(report.state, CompatibilityState::PushBlocked);
    assert_eq!(report.changed_required_tools, ["memory_add"]);
    assert!(report.missing_required_tools.is_empty());
}

#[test]
fn optional_owner_guard_is_compatible_but_required_guard_blocks_push() {
    let expected = fixture();
    let mut actual = expected.clone();
    let update = actual["tools"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|tool| tool["name"] == "memory_update")
        .unwrap();
    update["inputSchema"]["properties"]["expected_revision"] = json!({
        "anyOf":[{"type":"string","pattern":"^memory-state-v1:[0-9a-f]{64}$"},
            {"type":"null"}], "default":null
    });
    let report = classify_pinned_tools_contract(&actual, "0.10.137").unwrap();
    assert_eq!(report.push, DirectionCompatibility::Compatible);
    assert!(report.changed_required_tools.is_empty());

    let update = actual["tools"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|tool| tool["name"] == "memory_update")
        .unwrap();
    update["inputSchema"]["required"] = json!(["memory_id", "expected_revision"]);
    let report = classify_pinned_tools_contract(&actual, "0.10.137").unwrap();
    assert_eq!(report.push, DirectionCompatibility::Blocked);
    assert_eq!(report.changed_required_tools, ["memory_update"]);
}

#[test]
fn pinned_manifest_has_exact_partition_and_digest() {
    let fixture = fixture();
    let normalized = normalize_tools_manifest(&fixture).expect("normalize fixture");
    let listed = tools(&fixture);
    let names = listed
        .iter()
        .map(|tool| tool["name"].as_str().expect("tool name"))
        .collect::<BTreeSet<_>>();
    let read_only = listed
        .iter()
        .filter(|tool| tool["annotations"]["readOnlyHint"] == true)
        .count();

    assert_eq!(listed.len(), PINNED_TOOL_COUNT);
    assert_eq!(names.len(), PINNED_TOOL_COUNT);
    assert_eq!(read_only, PINNED_READ_ONLY_TOOLS);
    assert_eq!(listed.len() - read_only, PINNED_NON_READ_ONLY_TOOLS);
    assert_eq!(sha256_hex(&normalized), PINNED_MANIFEST_SHA256);
    assert_eq!(normalized, TOOLS_FIXTURE);
}

#[test]
fn normalization_sorts_objects_and_tool_names_but_preserves_other_arrays() {
    let left = json!({
        "tools": [
            {
                "name": "zeta",
                "inputSchema": {"required": ["z", "a"], "properties": {"b": {}, "a": {}}},
                "annotations": {"readOnlyHint": true}
            },
            {
                "annotations": {"readOnlyHint": false},
                "inputSchema": {"properties": {}},
                "name": "alpha"
            }
        ]
    });
    let right = json!({
        "tools": [
            {
                "name": "alpha",
                "inputSchema": {"properties": {}},
                "annotations": {"readOnlyHint": false}
            },
            {
                "annotations": {"readOnlyHint": true},
                "inputSchema": {"properties": {"a": {}, "b": {}}, "required": ["z", "a"]},
                "name": "zeta"
            }
        ]
    });

    assert_eq!(
        normalize_tools_manifest(&left).unwrap(),
        normalize_tools_manifest(&right).unwrap()
    );

    let changed = json!({
        "tools": [
            {
                "name": "alpha",
                "inputSchema": {"properties": {}},
                "annotations": {"readOnlyHint": true}
            },
            {
                "name": "zeta",
                "inputSchema": {"required": ["z", "a"], "properties": {"a": {}, "b": {}}},
                "annotations": {"readOnlyHint": true}
            }
        ]
    });
    assert_ne!(
        normalize_tools_manifest(&left).unwrap(),
        normalize_tools_manifest(&changed).unwrap()
    );
    assert_eq!(
        diff_tools_manifests(&left, &changed).unwrap(),
        vec!["$.tools[0].annotations.readOnlyHint: value differs"]
    );

    let mut schema_changed = left.clone();
    schema_changed["tools"][0]["inputSchema"]["type"] = json!("object");
    assert_ne!(
        sha256_hex(&normalize_tools_manifest(&left).unwrap()),
        sha256_hex(&normalize_tools_manifest(&schema_changed).unwrap())
    );

    let mut name_changed = left.clone();
    name_changed["tools"][0]["name"] = json!("renamed");
    assert_ne!(
        sha256_hex(&normalize_tools_manifest(&left).unwrap()),
        sha256_hex(&normalize_tools_manifest(&name_changed).unwrap())
    );
}

#[test]
fn additive_live_contract_keeps_remote_push_compatible() {
    let expected = fixture();
    let mut live = expected.clone();
    let additions = [
        "extract_knowledge_graph",
        "fetch_url",
        "obsidian_get_note",
        "obsidian_search",
        "run_community_detection",
        "web_search",
    ];
    let tools = live["tools"].as_array_mut().unwrap();
    for name in additions {
        tools.push(json!({
            "name": name,
            "description": "additive upstream capability",
            "inputSchema": {"additionalProperties": false, "properties": {}, "type": "object"},
            "annotations": {
                "destructiveHint": false,
                "idempotentHint": true,
                "openWorldHint": false,
                "readOnlyHint": true,
                "title": "Additive capability"
            }
        }));
    }

    let report =
        classify_tools_contract(&expected, &live, "0.10.91").expect("classify additive drift");

    assert_eq!(report.state, CompatibilityState::Additive);
    assert_eq!(report.push, DirectionCompatibility::Compatible);
    assert_eq!(report.pull, DirectionCompatibility::Unchecked);
    assert_eq!(report.remote_tool_count, 69);
    assert_eq!(report.added_tool_count, additions.len());
    assert_eq!(
        report.added_tools,
        additions
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>()
    );
    assert!(report.missing_required_tools.is_empty());
    assert!(report.changed_required_tools.is_empty());
    assert_eq!(report.server_version, "0.10.91");
    assert_eq!(report.manifest_fingerprint.len(), 64);
    assert_eq!(report.required_fingerprint.len(), 64);
}

#[test]
fn compatibility_report_bounds_diagnostics_and_omits_contract_values() {
    let expected = fixture();
    let mut live = expected.clone();
    for index in 0..40 {
        live["tools"].as_array_mut().unwrap().push(json!({
            "name": format!("additional_{index:02}_{}", "x".repeat(160)),
            "inputSchema": {
                "description": "private-contract-marker",
                "properties": {},
                "type": "object"
            },
            "annotations": {"readOnlyHint": true}
        }));
    }

    let report =
        classify_tools_contract(&expected, &live, &"v".repeat(200)).expect("bounded report");
    let encoded = serde_json::to_string(&report).unwrap();

    assert_eq!(report.added_tool_count, 40);
    assert_eq!(report.added_tools.len(), 32);
    assert!(report
        .added_tools
        .iter()
        .all(|name| name.chars().count() <= 128));
    assert_eq!(report.server_version.chars().count(), 128);
    assert!(!encoded.contains("private-contract-marker"));
}

#[test]
fn required_mutation_schema_or_safety_drift_blocks_push() {
    let expected = fixture();
    let baseline =
        classify_tools_contract(&expected, &expected, "0.10.91").expect("classify baseline");

    let mut schema_drift = expected.clone();
    let memory_add = schema_drift["tools"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|tool| tool["name"] == "memory_add")
        .unwrap();
    memory_add["inputSchema"]["properties"]["content"]["maxLength"] = json!(32767);
    let schema_report =
        classify_tools_contract(&expected, &schema_drift, "0.10.91").expect("classify schema");
    assert_eq!(schema_report.state, CompatibilityState::PushBlocked);
    assert_eq!(schema_report.push, DirectionCompatibility::Blocked);
    assert_eq!(
        schema_report.changed_required_tools,
        vec!["memory_add".to_string()]
    );
    assert_ne!(
        schema_report.required_fingerprint,
        baseline.required_fingerprint
    );

    let mut annotation_drift = expected.clone();
    let memory_add = annotation_drift["tools"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|tool| tool["name"] == "memory_add")
        .unwrap();
    memory_add["annotations"]["destructiveHint"] = json!(false);
    let annotation_report = classify_tools_contract(&expected, &annotation_drift, "0.10.91")
        .expect("classify annotation");
    assert_eq!(annotation_report.state, CompatibilityState::PushBlocked);
    assert_eq!(
        annotation_report.changed_required_tools,
        vec!["memory_add".to_string()]
    );
}

#[test]
fn missing_required_mutation_blocks_push_but_metadata_drift_does_not() {
    let expected = fixture();
    let mut missing = expected.clone();
    missing["tools"]
        .as_array_mut()
        .unwrap()
        .retain(|tool| tool["name"] != "memory_add");
    let missing_report =
        classify_tools_contract(&expected, &missing, "0.10.91").expect("classify missing tool");
    assert_eq!(missing_report.state, CompatibilityState::PushBlocked);
    assert_eq!(
        missing_report.missing_required_tools,
        vec!["memory_add".to_string()]
    );

    let mut metadata_only = expected.clone();
    let memory_add = metadata_only["tools"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|tool| tool["name"] == "memory_add")
        .unwrap();
    memory_add["description"] = json!("new description");
    memory_add["annotations"]["title"] = json!("New title");
    memory_add["_meta"] = json!({"new": "metadata"});
    memory_add["inputSchema"]["properties"]["content"]["description"] =
        json!("new schema documentation");
    memory_add["inputSchema"]["properties"]["content"]["examples"] = json!(["documentation-only"]);
    let metadata_report = classify_tools_contract(&expected, &metadata_only, "0.10.91")
        .expect("classify metadata drift");
    assert_eq!(metadata_report.state, CompatibilityState::Compatible);
    assert_eq!(metadata_report.push, DirectionCompatibility::Compatible);
    assert!(metadata_report.changed_required_tools.is_empty());
}

#[test]
fn transport_contracts_split_only_when_required_fingerprints_differ() {
    let expected = fixture();
    let mut additive = expected.clone();
    additive["tools"].as_array_mut().unwrap().push(json!({
        "name": "web_search",
        "inputSchema": {"properties": {}, "type": "object"},
        "annotations": {
            "destructiveHint": false,
            "idempotentHint": true,
            "openWorldHint": true,
            "readOnlyHint": true
        }
    }));
    let tailscale =
        classify_tools_contract(&expected, &expected, "0.10.91").expect("tailscale report");
    let cloudflare =
        classify_tools_contract(&expected, &additive, "0.10.91").expect("cloudflare report");
    assert_eq!(
        compare_transport_contracts(&tailscale, &cloudflare),
        CompatibilityState::Compatible
    );

    let mut changed = expected.clone();
    let memory_add = changed["tools"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|tool| tool["name"] == "memory_add")
        .unwrap();
    memory_add["inputSchema"]["required"] = json!(["content", "space_id"]);
    let changed = classify_tools_contract(&expected, &changed, "0.10.91").expect("changed report");
    assert_eq!(
        compare_transport_contracts(&tailscale, &changed),
        CompatibilityState::SplitBrain
    );
}

#[test]
fn behavior_matrix_covers_every_tool_and_contract_dimension() {
    let fixture = fixture();
    let expected_names = tools(&fixture)
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect::<BTreeSet<_>>();
    let matrix = behavior_matrix();
    let actual_names = matrix.iter().map(|row| row.name).collect::<BTreeSet<_>>();

    assert_eq!(matrix.len(), PINNED_TOOL_COUNT);
    assert_eq!(actual_names, expected_names);
    for row in matrix {
        let fixture_tool = tools(&fixture)
            .iter()
            .find(|tool| tool["name"] == row.name)
            .unwrap();
        assert_eq!(
            row.read_only,
            fixture_tool["annotations"]["readOnlyHint"] == true,
            "{} annotation classification",
            row.name
        );
        assert!(!row.required_context.is_empty(), "{} context", row.name);
        assert!(!row.authorization_scope.is_empty(), "{} auth", row.name);
        assert!(!row.fixture.is_empty(), "{} fixture", row.name);
        assert!(
            !row.data_dependencies.is_empty(),
            "{} data dependencies",
            row.name
        );
        assert!(
            !row.response_family.is_empty(),
            "{} response family",
            row.name
        );
        assert!(!row.observable_result.is_empty(), "{} result", row.name);
        assert!(
            !row.durable_side_effects.is_empty(),
            "{} durable effects",
            row.name
        );
        assert!(!row.follow_up_reads.is_empty(), "{} follow-up", row.name);
        assert!(!row.error_classes.is_empty(), "{} errors", row.name);
        assert!(!row.forced_offline.is_empty(), "{} offline", row.name);
    }
}

#[test]
fn mutating_tools_have_total_remote_effect_policy_without_requiring_retry() {
    let fixture = fixture();
    let expected = tools(&fixture)
        .iter()
        .filter(|tool| tool["annotations"]["readOnlyHint"] == false)
        .map(|tool| tool["name"].as_str().unwrap())
        .collect::<BTreeSet<_>>();
    let policies = remote_effect_matrix();
    let actual = policies
        .iter()
        .map(|policy| policy.tool)
        .collect::<BTreeSet<_>>();

    assert_eq!(policies.len(), PINNED_NON_READ_ONLY_TOOLS);
    assert_eq!(actual, expected);
    for policy in policies {
        assert!(!policy.remote_api.is_empty(), "{} remote API", policy.tool);
        assert!(
            !policy.logical_identity.is_empty(),
            "{} logical identity",
            policy.tool
        );
        assert!(
            !policy.identity_assignment.is_empty(),
            "{} identity assignment",
            policy.tool
        );
        assert!(
            !policy.export_coverage.is_empty(),
            "{} export coverage",
            policy.tool
        );
        match policy.verification {
            RemoteVerification::Exact {
                presence_predicate,
                absence_predicate,
            } => {
                assert!(!presence_predicate.is_empty(), "{} presence", policy.tool);
                assert!(!absence_predicate.is_empty(), "{} absence", policy.tool);
                assert_ne!(
                    presence_predicate, "content equality",
                    "{} cannot verify identity by duplicate content",
                    policy.tool
                );
            }
            RemoteVerification::ConflictPreservingNonRetry { reason } => {
                assert!(!reason.is_empty(), "{} non-retry reason", policy.tool);
            }
        }
    }
}

#[test]
fn mem_fs_is_classified_per_action() {
    let policies = mem_fs_action_policies();
    let by_action = policies
        .iter()
        .map(|policy| (policy.action, policy))
        .collect::<BTreeMap<_, _>>();

    assert_eq!(
        by_action.keys().copied().collect::<BTreeSet<_>>(),
        BTreeSet::from([
            "capabilities",
            "ls",
            "cat",
            "stat",
            "find",
            "grep",
            "recall",
            "write",
            "rm",
        ])
    );
    for action in [
        "capabilities",
        "ls",
        "cat",
        "stat",
        "find",
        "grep",
        "recall",
    ] {
        assert!(by_action[action].read_only, "{action} must be read-only");
    }
    for action in ["write", "rm"] {
        let policy = by_action[action];
        assert!(!policy.read_only, "{action} must mutate");
        assert!(
            policy.remote_effect.is_some(),
            "{action} needs remote policy"
        );
    }
}

#[test]
fn every_ai_dependent_row_has_an_explicit_commit_class() {
    let rows = behavior_matrix()
        .into_iter()
        .filter(|row| row.ai_lifecycle != AiLifecycle::NotApplicable)
        .collect::<Vec<_>>();

    assert!(!rows.is_empty(), "at least one tool is AI-dependent");
    for row in rows {
        assert!(matches!(
            row.ai_lifecycle,
            AiLifecycle::InferenceBeforeCommit | AiLifecycle::CommitThenEnrich
        ));
        assert!(
            !row.ai_status_surface.is_empty(),
            "{} AI status/cancellation surface",
            row.name
        );
    }
}

#[test]
fn generated_export_v3_is_deterministic_complete_and_private() {
    let first = generate_minimal_export_v3().expect("generate export");
    let second = generate_minimal_export_v3().expect("regenerate export");
    assert_eq!(first, second);

    let summary = inspect_export_v3(Cursor::new(&first)).expect("inspect export");
    assert_eq!(summary.format, "nowledge-mem-export");
    assert_eq!(summary.format_version, 3);
    assert_eq!(
        summary.families,
        BTreeSet::from([
            "nodes",
            "relationships",
            "content_store",
            "feed_events",
            "working_memory",
            "settings",
            "skills",
        ])
    );
    assert_eq!(summary.representative_count_by_family["nodes"], 8);
    assert_eq!(summary.representative_count_by_family["relationships"], 13);

    let text = String::from_utf8_lossy(&first).to_ascii_lowercase();
    assert!(
        !contains_cgnat_address(&text),
        "fixture embeds a CGNAT address"
    );
    for forbidden in [
        "authorization:",
        "bearer ",
        "api_key",
        "access_token",
        "refresh_token",
        "/home/",
        "/root/",
        "@gmail.com",
        "@outlook.com",
    ] {
        assert!(!text.contains(forbidden), "fixture contains {forbidden}");
    }

    let tools_text = String::from_utf8_lossy(TOOLS_FIXTURE).to_ascii_lowercase();
    assert!(
        !contains_cgnat_address(&tools_text),
        "tools fixture embeds a CGNAT address"
    );
    for forbidden in ["/root/", "/home/", "@gmail.com", "@outlook.com"] {
        assert!(
            !tools_text.contains(forbidden),
            "tools fixture contains {forbidden}"
        );
    }
}

/// Committed fixtures and snapshots must stay free of deployment-specific
/// addresses. Tailnet endpoints live in the operator environment file, so a
/// CGNAT literal inside a fixture is a leak, not test data.
fn contains_cgnat_address(text: &str) -> bool {
    text.split(|character: char| !(character.is_ascii_digit() || character == '.'))
        .filter_map(|token| token.parse::<std::net::Ipv4Addr>().ok())
        .any(|address| {
            let octets = address.octets();
            octets[0] == 100 && (64..=127).contains(&octets[1])
        })
}

#[test]
fn bundled_sqlite_supports_fts5() {
    assert!(sqlite_has_fts5().expect("probe bundled SQLite"));
}

#[test]
fn snapshot_without_stable_marker_requires_a_proven_fence() {
    let stable = SnapshotObservation {
        snapshot_id: None,
        family_high_water_marks: BTreeMap::new(),
        quiescence_fence: Some("fixture-fence"),
        writes_observed_during_export: false,
    };
    validate_snapshot_observations(&stable).expect("stable quiesced export");

    let mixed = SnapshotObservation {
        writes_observed_during_export: true,
        ..stable
    };
    assert!(validate_snapshot_observations(&mixed).is_err());

    let unfenced = SnapshotObservation {
        snapshot_id: None,
        family_high_water_marks: BTreeMap::new(),
        quiescence_fence: None,
        writes_observed_during_export: false,
    };
    assert!(validate_snapshot_observations(&unfenced).is_err());
}
