use std::sync::{Arc, Mutex};
use std::{fs, path::PathBuf};

use async_trait::async_trait;
use nmem_edge::config::{ConfigError, EdgeConfig};
use nmem_edge::contract::generate_minimal_export_v3;
use nmem_edge::migration::{MigrationPass, PythonSpoolImportOptions};
use nmem_edge::operator::{
    ActivationGate, ActivationRequest, RemoteWriteGate, RemoteWriteRequest, RollbackGate,
    RollbackPhase, RollbackRequest, PRODUCTION_TARGET,
};
use nmem_edge::shadow::{
    HttpMcpEndpoint, ShadowCall, ShadowEndpoint, ShadowEndpointError, ShadowPolicy, ShadowRunner,
};
use nmem_edge::store::{
    ImportLimits, ImportMode, MemoryAddRequest, MutationFault, PublicationFault, Store,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use tempfile::TempDir;

fn open_source(path: &std::path::Path) -> Connection {
    let connection = Connection::open(path).unwrap();
    connection
        .execute_batch(
            "PRAGMA journal_mode = WAL;
         CREATE TABLE spool_records (
            spool_key TEXT PRIMARY KEY, tool_name TEXT NOT NULL, memory_id TEXT,
            request_body BLOB NOT NULL, state TEXT NOT NULL,
            created_at REAL NOT NULL, updated_at REAL NOT NULL, acked_at REAL,
            next_attempt_at REAL NOT NULL, next_verify_at REAL,
            last_verified_at REAL, attempt_count INTEGER NOT NULL DEFAULT 0,
            verify_attempts INTEGER NOT NULL DEFAULT 0, last_status INTEGER,
            last_error TEXT, trace_id TEXT, request_bytes INTEGER NOT NULL,
            dead_letter_at REAL, dedupe_key TEXT,
            live_attempt INTEGER NOT NULL DEFAULT 0
         );",
        )
        .unwrap();
    connection
}

fn memory_add_body(id: &str, content: &str) -> Vec<u8> {
    memory_add_body_with_labels(id, content, "migration,python")
}

fn memory_add_body_with_labels(id: &str, content: &str, labels: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": "memory_add", "arguments": {
            "id": id, "content": content, "labels": labels,
            "unit_type": "learning"
        }}
    }))
    .unwrap()
}

fn insert_spool_row(
    connection: &Connection,
    spool_key: &str,
    memory_id: &str,
    content: &str,
    state: &str,
    updated_at: f64,
) {
    insert_spool_row_with_labels(
        connection,
        spool_key,
        memory_id,
        content,
        "migration,python",
        state,
        updated_at,
    );
}

fn insert_spool_row_with_labels(
    connection: &Connection,
    spool_key: &str,
    memory_id: &str,
    content: &str,
    labels: &str,
    state: &str,
    updated_at: f64,
) {
    let body = memory_add_body_with_labels(memory_id, content, labels);
    connection
        .execute(
            "INSERT INTO spool_records(
            spool_key, tool_name, memory_id, request_body, state,
            created_at, updated_at, acked_at, next_attempt_at,
            request_bytes, dead_letter_at
         ) VALUES(?1, 'memory_add', ?2, ?3, ?4, 10.0, ?5, ?6, 10.0, ?7, ?8)",
            params![
                spool_key,
                memory_id,
                body,
                state,
                updated_at,
                (state == "acked").then_some(updated_at),
                body.len(),
                (state == "dead_letter").then_some(updated_at),
            ],
        )
        .unwrap();
}

async fn activated_store(temp: &TempDir, remote_writes_enabled: bool) -> Store {
    let root = temp.path().join("state");
    let source_path = temp.path().join("activation-spool.sqlite3");
    let _source = open_source(&source_path);
    let store = Store::open(&root).unwrap();
    store
        .import_archive(
            generate_minimal_export_v3().unwrap(),
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();
    let options = |pass| PythonSpoolImportOptions {
        source_database: source_path.clone(),
        pass,
        remote_identity: "remote-primary".to_string(),
        default_space_id: "default".to_string(),
    };
    store
        .import_python_spool(options(MigrationPass::Initial))
        .await
        .unwrap();
    let final_pass = store
        .import_python_spool(options(MigrationPass::Final))
        .await
        .unwrap();
    let decision = ActivationGate::new(store.clone())
        .authorize(ActivationRequest {
            target: PRODUCTION_TARGET.to_string(),
            confirmation: PRODUCTION_TARGET.to_string(),
            remote_identity: "remote-primary".to_string(),
            source_database: source_path,
            source_identity_digest: final_pass.source_identity_digest,
            source_high_water: final_pass.source_high_water,
            row_state_digest: final_pass.row_state_digest,
            remote_writes_enabled,
        })
        .await
        .unwrap();
    assert!(decision.allowed);
    drop(store);
    Store::open_production(
        &root,
        PRODUCTION_TARGET,
        remote_writes_enabled,
        Some("remote-primary"),
    )
    .unwrap()
}

#[tokio::test]
async fn python_spool_import_is_idempotent_monotonic_and_conflict_preserving() {
    let temp = TempDir::new().unwrap();
    let source_path = temp.path().join("spool.sqlite3");
    let source = open_source(&source_path);
    insert_spool_row(
        &source,
        "spool-pending",
        "memory-pending",
        "pending",
        "pending",
        10.0,
    );
    insert_spool_row(
        &source,
        "spool-acked",
        "memory-acked",
        "acked",
        "acked",
        11.0,
    );
    insert_spool_row(
        &source,
        "spool-dead",
        "memory-dead",
        "dead",
        "dead_letter",
        12.0,
    );

    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .import_archive(
            generate_minimal_export_v3().unwrap(),
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();
    let options = |pass| PythonSpoolImportOptions {
        source_database: source_path.clone(),
        pass,
        remote_identity: "remote-primary".to_string(),
        default_space_id: "migration-space".to_string(),
    };
    assert!(store
        .import_python_spool(options(MigrationPass::Final))
        .await
        .is_err());
    let initial = store
        .import_python_spool(options(MigrationPass::Initial))
        .await
        .unwrap();
    assert_eq!((initial.source_rows, initial.imported), (3, 3));
    assert_eq!((initial.updated, initial.conflicts), (0, 0));
    assert_eq!(initial.preserved_without_replay, 1);
    assert_eq!(initial.source_high_water, 3);
    assert_eq!(initial.row_state_digest.len(), 64);
    assert!(store
        .read_object("migration-space", "memory-pending")
        .await
        .unwrap()
        .is_some());
    assert_eq!(store.counts().await.unwrap().outbox_pending, 2);
    let other_source_path = temp.path().join("other-spool.sqlite3");
    let _other_source = open_source(&other_source_path);
    assert!(store
        .import_python_spool(PythonSpoolImportOptions {
            source_database: other_source_path,
            pass: MigrationPass::Final,
            remote_identity: "remote-primary".to_string(),
            default_space_id: "migration-space".to_string(),
        })
        .await
        .is_err());

    source
        .execute(
            "UPDATE spool_records SET state = 'acked', updated_at = 20.0,
         acked_at = 20.0 WHERE spool_key = 'spool-pending'",
            [],
        )
        .unwrap();
    let final_pass = store
        .import_python_spool(options(MigrationPass::Final))
        .await
        .unwrap();
    assert_eq!((final_pass.imported, final_pass.updated), (0, 1));
    assert_eq!((final_pass.duplicates, final_pass.conflicts), (2, 0));

    let repeated = store
        .import_python_spool(options(MigrationPass::Final))
        .await
        .unwrap();
    assert_eq!(repeated.duplicates, 3);

    source
        .execute(
            "UPDATE spool_records SET state = 'pending', updated_at = 25.0,
             acked_at = NULL WHERE spool_key = 'spool-pending'",
            [],
        )
        .unwrap();
    let regression = store
        .import_python_spool(options(MigrationPass::Final))
        .await
        .unwrap();
    assert_eq!(regression.conflicts, 1);
    assert_eq!(
        store.python_spool_records().await.unwrap()[0].state,
        "acked"
    );
    assert_eq!(repeated.row_state_digest, final_pass.row_state_digest);

    let changed_body = memory_add_body("memory-acked", "changed");
    source
        .execute(
            "UPDATE spool_records SET request_body = ?1, request_bytes = ?2,
         updated_at = 30.0 WHERE spool_key = 'spool-acked'",
            params![changed_body, changed_body.len()],
        )
        .unwrap();
    let conflict = store
        .import_python_spool(options(MigrationPass::Final))
        .await
        .unwrap();
    assert_eq!(conflict.conflicts, 1);

    let records = store.python_spool_records().await.unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(
        records
            .iter()
            .find(|row| row.source_spool_key == "spool-pending")
            .unwrap()
            .state,
        "acked"
    );
    assert_eq!(store.python_spool_conflict_count().await.unwrap(), 2);
}

#[tokio::test]
async fn final_spool_import_rejects_a_replaced_database_at_the_same_path() {
    let temp = TempDir::new().unwrap();
    let source_path = temp.path().join("spool.sqlite3");
    let source = open_source(&source_path);
    insert_spool_row(
        &source,
        "spool-original",
        "memory-original",
        "original",
        "pending",
        10.0,
    );
    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .import_archive(
            generate_minimal_export_v3().unwrap(),
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();
    let options = |pass| PythonSpoolImportOptions {
        source_database: source_path.clone(),
        pass,
        remote_identity: "remote-primary".to_string(),
        default_space_id: "migration-space".to_string(),
    };
    store
        .import_python_spool(options(MigrationPass::Initial))
        .await
        .unwrap();

    drop(source);
    fs::rename(&source_path, temp.path().join("original-spool.sqlite3")).unwrap();
    let replacement = open_source(&source_path);
    insert_spool_row(
        &replacement,
        "spool-replacement",
        "memory-replacement",
        "replacement",
        "pending",
        20.0,
    );

    let error = store
        .import_python_spool(options(MigrationPass::Final))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("completed initial pass"));
}

#[tokio::test]
async fn spool_identity_uses_bootstrap_alias_instead_of_duplicating_remote_objects() {
    let temp = TempDir::new().unwrap();
    let source_path = temp.path().join("spool.sqlite3");
    let source = open_source(&source_path);
    insert_spool_row(
        &source,
        "spool-existing",
        "fixture-memory",
        "different pending content",
        "pending",
        10.0,
    );
    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .import_archive(
            generate_minimal_export_v3().unwrap(),
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();
    let before = store.counts().await.unwrap();

    let report = store
        .import_python_spool(PythonSpoolImportOptions {
            source_database: source_path,
            pass: MigrationPass::Initial,
            remote_identity: "remote-primary".to_string(),
            default_space_id: "fixture-space".to_string(),
        })
        .await
        .unwrap();

    assert_eq!(report.conflicts, 1);
    assert_eq!(report.preserved_without_replay, 1);
    assert_eq!(store.counts().await.unwrap().objects, before.objects);
    assert_eq!(store.counts().await.unwrap().outbox_pending, 0);
    assert_eq!(
        store.python_spool_records().await.unwrap()[0].materialization_state,
        "blocked"
    );
}

#[tokio::test]
async fn spool_identity_reads_bootstrap_labels_from_relationship_projection() {
    let temp = TempDir::new().unwrap();
    let source_path = temp.path().join("spool.sqlite3");
    let source = open_source(&source_path);
    insert_spool_row_with_labels(
        &source,
        "spool-existing",
        "fixture-memory",
        "synthetic memory content",
        "fixture-label",
        "pending",
        10.0,
    );
    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .import_archive(
            generate_minimal_export_v3().unwrap(),
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();

    let report = store
        .import_python_spool(PythonSpoolImportOptions {
            source_database: source_path,
            pass: MigrationPass::Initial,
            remote_identity: "remote-primary".to_string(),
            default_space_id: "fixture-space".to_string(),
        })
        .await
        .unwrap();

    assert_eq!(report.conflicts, 0);
    assert_eq!(report.preserved_without_replay, 0);
    assert_eq!(
        store.python_spool_records().await.unwrap()[0].materialization_state,
        "materialized"
    );
}

#[tokio::test]
async fn acked_spool_identity_allows_later_remote_label_changes() {
    let temp = TempDir::new().unwrap();
    let source_path = temp.path().join("spool.sqlite3");
    let source = open_source(&source_path);
    insert_spool_row_with_labels(
        &source,
        "spool-existing",
        "fixture-memory",
        "synthetic memory content",
        "fixture-label,retired-label",
        "acked",
        11.0,
    );
    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .import_archive(
            generate_minimal_export_v3().unwrap(),
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();

    let report = store
        .import_python_spool(PythonSpoolImportOptions {
            source_database: source_path,
            pass: MigrationPass::Initial,
            remote_identity: "remote-primary".to_string(),
            default_space_id: "fixture-space".to_string(),
        })
        .await
        .unwrap();

    assert_eq!(report.conflicts, 0);
    assert_eq!(report.preserved_without_replay, 0);
}

#[tokio::test]
async fn pending_spool_identity_rejects_different_bootstrap_labels() {
    let temp = TempDir::new().unwrap();
    let source_path = temp.path().join("spool.sqlite3");
    let source = open_source(&source_path);
    insert_spool_row_with_labels(
        &source,
        "spool-existing",
        "fixture-memory",
        "synthetic memory content",
        "fixture-label,unacknowledged-label",
        "pending",
        10.0,
    );
    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .import_archive(
            generate_minimal_export_v3().unwrap(),
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();

    let report = store
        .import_python_spool(PythonSpoolImportOptions {
            source_database: source_path,
            pass: MigrationPass::Initial,
            remote_identity: "remote-primary".to_string(),
            default_space_id: "fixture-space".to_string(),
        })
        .await
        .unwrap();

    assert_eq!(report.conflicts, 1);
    assert_eq!(report.preserved_without_replay, 1);
    assert_eq!(
        store.python_spool_records().await.unwrap()[0].materialization_state,
        "blocked"
    );
}

#[derive(Default)]
struct RecordingEndpoint {
    calls: Mutex<Vec<String>>,
    fail_on: Option<String>,
}

#[async_trait]
impl ShadowEndpoint for RecordingEndpoint {
    async fn call(&self, call: &ShadowCall) -> Result<Value, ShadowEndpointError> {
        self.calls.lock().unwrap().push(call.name.clone());
        if self.fail_on.as_deref() == Some(call.name.as_str()) {
            return Err(ShadowEndpointError::Request(
                "shadow unavailable".to_string(),
            ));
        }
        Ok(json!({"jsonrpc": "2.0", "id": 1, "result": {"tool": call.name}}))
    }
}

#[tokio::test]
async fn shadow_prevalidates_fixture_partition_before_any_endpoint_call() {
    let policy = ShadowPolicy::from_pinned_fixture().unwrap();
    assert_eq!(policy.read_only_tools().len(), 39);
    assert_eq!(policy.mutating_tools().len(), 24);
    let production = Arc::new(RecordingEndpoint::default());
    let shadow = Arc::new(RecordingEndpoint::default());
    let runner = ShadowRunner::new(policy.clone(), production.clone(), shadow.clone());
    let calls = policy
        .read_only_tools()
        .iter()
        .map(|name| ShadowCall {
            name: name.clone(),
            arguments: json!({}),
        })
        .collect();
    let report = runner.run(calls).await.unwrap();
    assert_eq!(
        (report.total, report.matches, report.shadow_errors),
        (39, 39, 0)
    );

    let mutating = policy
        .mutating_tools()
        .iter()
        .map(|name| ShadowCall {
            name: name.clone(),
            arguments: json!({}),
        })
        .chain([ShadowCall {
            name: "memory_search".to_string(),
            arguments: json!({"authorization": "must-not-load"}),
        }])
        .collect();
    let before = (
        production.calls.lock().unwrap().len(),
        shadow.calls.lock().unwrap().len(),
    );
    assert!(runner.run(mutating).await.is_err());
    assert_eq!(production.calls.lock().unwrap().len(), before.0);
    assert_eq!(shadow.calls.lock().unwrap().len(), before.1);
}

#[tokio::test]
async fn shadow_failure_preserves_the_production_observation() {
    let production = Arc::new(RecordingEndpoint::default());
    let shadow = Arc::new(RecordingEndpoint {
        fail_on: Some("memory_search".to_string()),
        ..RecordingEndpoint::default()
    });
    let report = ShadowRunner::new(
        ShadowPolicy::from_pinned_fixture().unwrap(),
        production.clone(),
        shadow,
    )
    .run(vec![ShadowCall {
        name: "memory_search".to_string(),
        arguments: json!({"query": "sanitized"}),
    }])
    .await
    .unwrap();
    assert_eq!(
        production.calls.lock().unwrap().as_slice(),
        ["memory_search"]
    );
    assert_eq!((report.total, report.shadow_errors), (1, 1));
    assert_eq!(report.comparisons[0].production_class, "success");
    assert_eq!(report.comparisons[0].shadow_class, "transport_error");
}

#[tokio::test]
async fn rollback_gate_allows_prewrite_and_rejects_unproven_postwrite_state() {
    let temp = TempDir::new().unwrap();
    let store = activated_store(&temp, false).await;
    let gate = RollbackGate::new(store.clone());
    let target = "nmem-edge@127.0.0.1:14242";
    let request = |phase| RollbackRequest {
        phase,
        target: target.to_string(),
        confirmation: target.to_string(),
    };
    assert!(
        gate.evaluate(request(RollbackPhase::PreWrite))
            .await
            .unwrap()
            .allowed
    );

    let outcome = store
        .memory_add(
            MemoryAddRequest {
                receipt_id: "edge-write".to_string(),
                edge_id: Some("edge-write".to_string()),
                space_id: "default".to_string(),
                content: "edge acknowledged".to_string(),
                title: None,
                labels: vec![],
                unit_type: Some("fact".to_string()),
                recorded_at_unix_ms: 100,
                event_start: None,
            },
            MutationFault::None,
        )
        .await
        .unwrap();
    let blocked = gate
        .evaluate(request(RollbackPhase::PostWrite))
        .await
        .unwrap();
    assert!(!blocked.allowed);
    assert!(blocked.blockers.contains(&"pending_outbox".to_string()));
    assert!(blocked
        .blockers
        .contains(&"remote_evidence_stale".to_string()));

    let claim = store.claim_outbox(store.fence()).await.unwrap().unwrap();
    assert_eq!(claim.outbox_id, outcome.outbox_id);
    store
        .complete_outbox(&claim, &outcome.canonical_digest)
        .await
        .unwrap();
    let still_blocked = gate
        .evaluate(request(RollbackPhase::PostWrite))
        .await
        .unwrap();
    assert!(!still_blocked.allowed);
    assert!(still_blocked
        .blockers
        .contains(&"unverified_convergence".to_string()));
    assert_eq!(store.operator_audit_count().await.unwrap(), 4);

    let wrong = RollbackRequest {
        confirmation: "wrong-target".to_string(),
        ..request(RollbackPhase::PostWrite)
    };
    assert!(gate.evaluate(wrong).await.is_err());

    let wrong_target = RollbackRequest {
        phase: RollbackPhase::PreWrite,
        target: "nmem-edge@127.0.0.1:19999".to_string(),
        confirmation: "nmem-edge@127.0.0.1:19999".to_string(),
    };
    assert!(gate.evaluate(wrong_target).await.is_err());
}

#[tokio::test]
async fn production_write_boundary_survives_process_restart() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = activated_store(&temp, false).await;
    store
        .memory_add(
            MemoryAddRequest {
                receipt_id: "restart-write".to_string(),
                edge_id: Some("restart-write".to_string()),
                space_id: "default".to_string(),
                content: "persist the production boundary".to_string(),
                title: None,
                labels: vec![],
                unit_type: Some("fact".to_string()),
                recorded_at_unix_ms: 100,
                event_start: None,
            },
            MutationFault::None,
        )
        .await
        .unwrap();
    drop(store);

    let reopened =
        Store::open_production(&root, PRODUCTION_TARGET, false, Some("remote-primary")).unwrap();
    let state = reopened.rollback_state().await.unwrap();
    assert!(state.production_start_generation < state.production_write_generation);
}

#[tokio::test]
async fn existing_production_owner_can_authorize_remote_writes_for_same_identity() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = activated_store(&temp, false).await;
    let decision = RemoteWriteGate::new(store.clone())
        .authorize(RemoteWriteRequest {
            target: PRODUCTION_TARGET.to_string(),
            confirmation: PRODUCTION_TARGET.to_string(),
            remote_identity: "remote-primary".to_string(),
        })
        .await
        .unwrap();
    assert!(decision.allowed);
    drop(store);

    let disabled =
        Store::open_production(&root, PRODUCTION_TARGET, false, Some("remote-primary")).unwrap();
    drop(disabled);
    Store::open_production(&root, PRODUCTION_TARGET, true, Some("remote-primary")).unwrap();
}

#[test]
fn shadow_credentials_cannot_use_plaintext_non_loopback_transport() {
    assert!(HttpMcpEndpoint::new("http://192.0.2.1/mcp/", None).is_err());
    assert!(HttpMcpEndpoint::new("http://127.0.0.1:14243/mcp/", None).is_ok());
    assert!(HttpMcpEndpoint::new("https://nmem.example.test/mcp/", None).is_ok());
}

#[test]
fn production_and_remote_write_configuration_is_explicit_and_bound() {
    // The edge is the local gateway/cache, so serving the standard local endpoint
    // needs no audit attestation.
    let local_endpoint = EdgeConfig {
        listen_addrs: vec!["127.0.0.1:14242".parse().unwrap()],
        ..EdgeConfig::default()
    };
    local_endpoint
        .validate()
        .expect("the standard local endpoint is the edge's normal listen address");

    let mut config = EdgeConfig {
        production_owner: true,
        ..EdgeConfig::default()
    };
    assert!(matches!(
        config.validate(),
        Err(ConfigError::InvalidProductionEndpoint)
    ));

    config.production_owner = false;
    config.listen_addrs = vec!["127.0.0.1:14242".parse().unwrap()];
    config.remote_writes_enabled = true;
    assert!(matches!(
        config.validate(),
        Err(ConfigError::RemoteWritesWithoutIdentity)
    ));

    config.remote_identity = Some("remote-fixture".to_string());
    assert!(matches!(
        config.validate(),
        Err(ConfigError::IncompleteRemoteSync)
    ));

    config.remote_tailscale_url = Some("http://100.64.0.10:14242/mcp/".to_string());
    config.remote_cloudflare_url = Some("https://nmem.guohuasun.com/mcp/".to_string());
    config.remote_credential_file = Some(PathBuf::from("/run/secrets/nmem-api-key"));
    config.validate().unwrap();
    config.sync_batch_size = 3;
    config.sync_max_in_flight = 4;
    assert!(matches!(
        config.validate(),
        Err(ConfigError::InvalidValue {
            name: "NMEM_EDGE_SYNC_MAX_IN_FLIGHT",
            ..
        })
    ));
    config.sync_batch_size = 16;
    config.validate().unwrap();

    // The gateway/cache role may serve either the standard endpoint or the
    // shadow endpoint without a takeover.
    config.listen_addrs = vec!["127.0.0.1:14243".parse().unwrap()];
    config.validate().unwrap();
    config.listen_addrs = vec!["127.0.0.1:14242".parse().unwrap()];
    config.validate().unwrap();
}

#[test]
fn production_store_requires_persisted_activation_authority() {
    let temp = TempDir::new().unwrap();
    assert!(Store::open_production(
        temp.path().join("state"),
        PRODUCTION_TARGET,
        false,
        Some("remote-primary"),
    )
    .is_err());
}

#[tokio::test]
async fn activation_rejects_spool_changes_after_the_recorded_final_pass() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let source_path = temp.path().join("activation-spool.sqlite3");
    let source = open_source(&source_path);
    let store = Store::open(&root).unwrap();
    store
        .import_archive(
            generate_minimal_export_v3().unwrap(),
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();
    let options = |pass| PythonSpoolImportOptions {
        source_database: source_path.clone(),
        pass,
        remote_identity: "remote-primary".to_string(),
        default_space_id: "default".to_string(),
    };
    store
        .import_python_spool(options(MigrationPass::Initial))
        .await
        .unwrap();
    let final_pass = store
        .import_python_spool(options(MigrationPass::Final))
        .await
        .unwrap();
    insert_spool_row(
        &source,
        "post-final",
        "post-final",
        "arrived after final",
        "pending",
        30.0,
    );

    let decision = ActivationGate::new(store)
        .authorize(ActivationRequest {
            target: PRODUCTION_TARGET.to_string(),
            confirmation: PRODUCTION_TARGET.to_string(),
            remote_identity: "remote-primary".to_string(),
            source_database: PathBuf::from(&source_path),
            source_identity_digest: final_pass.source_identity_digest,
            source_high_water: final_pass.source_high_water,
            row_state_digest: final_pass.row_state_digest,
            remote_writes_enabled: false,
        })
        .await
        .unwrap();
    assert!(!decision.allowed);
    assert_eq!(decision.blockers, ["final_spool_source_changed"]);
}
