use std::fs;
use std::os::unix::fs::PermissionsExt;

use nmem_edge::store::{
    DomainMutationRequest, MemoryAddRequest, MutationEffect, MutationFault, ObjectWrite,
    OperationState, OperationTransition, Store, StoreError, TombstoneRequest,
};
use rusqlite::Connection;
use serde_json::json;
use tempfile::TempDir;

fn request(receipt_id: &str, content: &str) -> MemoryAddRequest {
    MemoryAddRequest {
        receipt_id: receipt_id.to_string(),
        edge_id: Some("edge-memory-1".to_string()),
        space_id: "space-a".to_string(),
        content: content.to_string(),
        title: Some("Atomic memory".to_string()),
        labels: vec!["database".to_string(), "durability".to_string()],
        unit_type: Some("learning".to_string()),
        recorded_at_unix_ms: 1_700_000_000_000,
        event_start: Some("2026-10-06".to_string()),
    }
}

fn domain_request(receipt_id: &str, content: &str) -> DomainMutationRequest {
    DomainMutationRequest {
        receipt_id: receipt_id.to_string(),
        operation_id: format!("operation-{receipt_id}"),
        operation: "create_artifact".to_string(),
        operation_key: receipt_id.to_string(),
        principal_id: "principal-a".to_string(),
        space_id: "space-a".to_string(),
        subject_edge_id: "artifact-a".to_string(),
        input: json!({"content": content}),
        result: json!({"artifact_id": "artifact-a", "status": "completed"}),
        state: OperationState::Completed,
        effects: vec![MutationEffect::PutObject(ObjectWrite {
            edge_id: "artifact-a".to_string(),
            object_type: "Source".to_string(),
            canonical: json!({
                "id": "artifact-a",
                "space_id": "space-a",
                "title": "Atomic artifact",
                "content": content,
                "source_type": "artifact",
                "type": "Source"
            }),
            labels: vec!["artifact".to_string()],
            recorded_at_unix_ms: Some(1_700_000_000_000),
            event_start: None,
        })],
        now_unix_ms: 1_700_000_000_000,
    }
}

#[tokio::test]
async fn mutation_is_atomic_at_every_statement_and_disk_full_never_acknowledges() {
    for fault in MutationFault::ROLLBACK_POINTS {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let error = store
            .memory_add(request("receipt-1", "atomic wal memory"), fault)
            .await
            .unwrap_err();
        assert!(matches!(error, StoreError::Injected(_)));
        assert_eq!(
            store.counts().await.unwrap().committed_rows(),
            0,
            "{fault:?}"
        );
    }
}

#[tokio::test]
async fn generic_mutation_is_atomic_at_every_durability_boundary() {
    for fault in MutationFault::ROLLBACK_POINTS {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let error = store
            .apply_domain_mutation(domain_request("receipt-domain", "durable artifact"), fault)
            .await
            .unwrap_err();
        assert!(matches!(error, StoreError::Injected(_)));
        assert_eq!(
            store.counts().await.unwrap().committed_rows(),
            0,
            "{fault:?}"
        );
        assert!(store
            .read_object("space-a", "artifact-a")
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn generic_receipt_and_operation_lifecycle_survive_restart() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = Store::open(&root).unwrap();
    let mut request = domain_request("receipt-domain", "durable artifact");
    request.state = OperationState::Pending;
    request.result = json!({"artifact_id": "artifact-a", "status": "pending"});

    let first = store
        .apply_domain_mutation(request.clone(), MutationFault::None)
        .await
        .unwrap();
    let replay = store
        .apply_domain_mutation(request.clone(), MutationFault::None)
        .await
        .unwrap();
    assert_eq!(replay.operation_id, first.operation_id);
    assert!(replay.replayed);
    assert_eq!(store.counts().await.unwrap().operations, 1);

    let mut conflicting = request;
    conflicting.input = json!({"content": "different"});
    assert!(matches!(
        store
            .apply_domain_mutation(conflicting, MutationFault::None)
            .await,
        Err(StoreError::ReceiptConflict(_))
    ));

    store
        .transition_operation(OperationTransition {
            operation_id: first.operation_id.clone(),
            expected_state: OperationState::Pending,
            next_state: OperationState::Completed,
            result: Some(json!({"artifact_id": "artifact-a", "status": "completed"})),
            error: None,
            checkpoint: Some(json!({"provider": "stub"})),
            effects: vec![],
            now_unix_ms: 1_700_000_000_001,
        })
        .await
        .unwrap();
    assert!(matches!(
        store
            .transition_operation(OperationTransition {
                operation_id: first.operation_id.clone(),
                expected_state: OperationState::Completed,
                next_state: OperationState::Running,
                result: None,
                error: None,
                checkpoint: None,
                effects: vec![],
                now_unix_ms: 1_700_000_000_002,
            })
            .await,
        Err(StoreError::InvalidOperationTransition { .. })
    ));
    drop(store);

    let reopened = Store::open(&root).unwrap();
    let operation = reopened
        .read_operation(&first.operation_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.state, OperationState::Completed);
    assert_eq!(operation.result.unwrap()["status"], "completed");
    assert!(reopened
        .read_object("space-a", "artifact-a")
        .await
        .unwrap()
        .is_some());
    assert_eq!(reopened.counts().await.unwrap().outbox_pending, 1);
}

#[tokio::test]
async fn tombstoned_objects_disappear_from_local_reads_without_losing_evidence() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .apply_domain_mutation(
            domain_request("receipt-create", "delete me"),
            MutationFault::None,
        )
        .await
        .unwrap();
    let before_delete = store.canonical_digest().await.unwrap();
    let deletion = DomainMutationRequest {
        receipt_id: "receipt-delete".to_string(),
        operation_id: "operation-delete".to_string(),
        operation: "memory_delete".to_string(),
        operation_key: "receipt-delete".to_string(),
        principal_id: "principal-a".to_string(),
        space_id: "space-a".to_string(),
        subject_edge_id: "artifact-a".to_string(),
        input: json!({"memory_id": "artifact-a"}),
        result: json!({"deleted": ["artifact-a"]}),
        state: OperationState::Completed,
        effects: vec![MutationEffect::TombstoneObject {
            edge_id: "artifact-a".to_string(),
            retention_until_unix_ms: 1_700_000_000_000 + 90 * 24 * 60 * 60 * 1000,
        }],
        now_unix_ms: 1_700_000_000_001,
    };
    store
        .apply_domain_mutation(deletion, MutationFault::None)
        .await
        .unwrap();

    assert!(store
        .read_object("space-a", "artifact-a")
        .await
        .unwrap()
        .is_none());
    assert!(store
        .query_objects(nmem_edge::store::ObjectQuery {
            space_id: "space-a".to_string(),
            object_types: vec!["Source".to_string()],
            labels: vec![],
            text: None,
            limit: 10,
            offset: 0,
        })
        .await
        .unwrap()
        .is_empty());
    assert_ne!(store.canonical_digest().await.unwrap(), before_delete);
    let counts = store.counts().await.unwrap();
    assert_eq!(counts.objects, 1);
    assert_eq!(counts.tombstones, 1);
    assert_eq!(counts.operations, 2);
}

#[tokio::test]
async fn schema_v1_is_upgraded_without_losing_existing_objects() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = Store::open(&root).unwrap();
    store
        .memory_add(request("receipt-v1", "pre-migration"), MutationFault::None)
        .await
        .unwrap();
    let database = store.database_path().to_path_buf();
    drop(store);

    let connection = Connection::open(&database).unwrap();
    connection
        .execute_batch(
            "DROP TABLE conflict_resolution_receipts;
         DROP TABLE conflict_resolution_previews;
         DROP TABLE memory_classifications;
         DROP TABLE mcp_session_capsules;
         DROP TABLE sync_transitions;
         DROP TABLE sync_run_transitions;
         DROP TABLE sync_attempts;
         DROP TABLE sync_decisions;
         DROP TABLE remote_snapshot_objects;
         DROP TABLE remote_snapshots;
         ALTER TABLE sync_bases DROP COLUMN canonical_json;
         ALTER TABLE sync_bases DROP COLUMN deleted;
         ALTER TABLE conflicts DROP COLUMN selected_side;
         ALTER TABLE conflicts DROP COLUMN snapshot_id;
         ALTER TABLE sync_runs DROP COLUMN snapshot_digest;
         ALTER TABLE sync_runs DROP COLUMN checkpoint;
         DROP TABLE operations;
         ALTER TABLE outbox DROP COLUMN payload_json;
         PRAGMA user_version = 1;",
        )
        .unwrap();
    drop(connection);

    let reopened = Store::open(&root).unwrap();
    let schema = Connection::open(reopened.database_path()).unwrap();
    let version: i64 = schema
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 6);
    let review_tables: i64 = schema
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type = 'table' AND name IN (
                 'conflict_resolution_previews',
                 'conflict_resolution_receipts'
             )",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(review_tables, 2);
    drop(schema);
    assert!(reopened
        .read_object("space-a", "edge-memory-1")
        .await
        .unwrap()
        .is_some());
    reopened
        .apply_domain_mutation(
            domain_request("receipt-v2", "post-migration"),
            MutationFault::None,
        )
        .await
        .unwrap();
    assert_eq!(reopened.counts().await.unwrap().operations, 1);
}

#[tokio::test]
async fn receipt_replay_is_idempotent_and_conflicting_content_is_rejected() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let first = store
        .memory_add(request("receipt-1", "stable payload"), MutationFault::None)
        .await
        .unwrap();
    let replay = store
        .memory_add(request("receipt-1", "stable payload"), MutationFault::None)
        .await
        .unwrap();
    assert_eq!(replay.edge_id, first.edge_id);
    assert!(replay.replayed);
    assert_eq!(store.counts().await.unwrap().events, 1);

    let error = store
        .memory_add(
            request("receipt-1", "different payload"),
            MutationFault::None,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::ReceiptConflict(_)));
    assert_eq!(store.counts().await.unwrap().events, 1);
}

#[tokio::test]
async fn acknowledged_work_remote_alias_and_outbox_survive_restart() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = Store::open(&root).unwrap();
    let fence = store.fence();
    let added = store
        .memory_add(request("receipt-1", "restart durable"), MutationFault::None)
        .await
        .unwrap();
    store
        .assign_remote_id(&added.edge_id, "remote-primary", "mem-remote-1", fence)
        .await
        .unwrap();
    let claim = store.claim_outbox(fence).await.unwrap().unwrap();
    drop(store);

    let reopened = Store::open(&root).unwrap();
    let counts = reopened.counts().await.unwrap();
    assert_eq!(counts.objects, 1);
    assert_eq!(counts.receipts, 1);
    assert_eq!(counts.outbox_pending, 1);
    assert_eq!(
        reopened
            .remote_id(&added.edge_id, "remote-primary")
            .await
            .unwrap()
            .as_deref(),
        Some("mem-remote-1")
    );
    assert_eq!(
        reopened
            .read_object("space-a", &added.edge_id)
            .await
            .unwrap()
            .unwrap()
            .edge_id,
        added.edge_id
    );
    assert_eq!(
        reopened
            .read_object("space-a", "mem-remote-1")
            .await
            .unwrap()
            .unwrap()
            .edge_id,
        added.edge_id
    );
    assert!(matches!(
        reopened.complete_outbox(&claim, "effect-ok").await,
        Err(StoreError::StaleFence { .. })
    ));
}

#[tokio::test]
async fn remote_id_collision_does_not_rewrite_edge_references() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let first = store
        .memory_add(request("receipt-1", "first"), MutationFault::None)
        .await
        .unwrap();
    let mut second_request = request("receipt-2", "second");
    second_request.edge_id = Some("edge-memory-2".to_string());
    let second = store
        .memory_add(second_request, MutationFault::None)
        .await
        .unwrap();
    let fence = store.fence();
    store
        .assign_remote_id(&first.edge_id, "remote-primary", "same-id", fence)
        .await
        .unwrap();
    let error = store
        .assign_remote_id(&second.edge_id, "remote-primary", "same-id", fence)
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::RemoteIdCollision { .. }));
    assert_eq!(store.counts().await.unwrap().objects, 2);
    assert_eq!(store.counts().await.unwrap().remote_aliases, 1);
}

#[tokio::test]
async fn process_lock_stale_fence_and_tombstone_clearance_fail_closed() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = Store::open(&root).unwrap();
    assert!(matches!(Store::open(&root), Err(StoreError::Locked(_))));
    let old_fence = store.fence();
    let added = store
        .memory_add(request("receipt-1", "delete later"), MutationFault::None)
        .await
        .unwrap();
    store
        .create_tombstone(TombstoneRequest {
            edge_id: added.edge_id.clone(),
            causal_operation_id: "receipt-1".to_string(),
            deletion_generation: 7,
            base_digest: "a".repeat(64),
            retention_until_unix_ms: 100,
        })
        .await
        .unwrap();
    assert_eq!(store.collect_tombstones(101).await.unwrap(), 0);
    store
        .mark_tombstone_remote_absence(&added.edge_id, "snapshot-1")
        .await
        .unwrap();
    store
        .mark_tombstone_remote_absence(&added.edge_id, "snapshot-2")
        .await
        .unwrap();
    store
        .mark_tombstone_base_advanced(&added.edge_id)
        .await
        .unwrap();
    assert_eq!(store.collect_tombstones(101).await.unwrap(), 0);
    store.cancel_outbox_for_edge(&added.edge_id).await.unwrap();
    assert_eq!(store.collect_tombstones(101).await.unwrap(), 1);
    drop(store);

    let reopened = Store::open(&root).unwrap();
    assert!(matches!(
        reopened.claim_outbox(old_fence).await,
        Err(StoreError::StaleFence { .. })
    ));
    let mode = fs::metadata(reopened.database_path())
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600);
    assert_eq!(
        fs::metadata(&root).unwrap().permissions().mode() & 0o777,
        0o700
    );
}

#[tokio::test]
async fn online_backup_is_integral_and_reopenable() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = Store::open(&root).unwrap();
    store
        .memory_add(request("receipt-1", "backup content"), MutationFault::None)
        .await
        .unwrap();
    let backup = root.join("backup.sqlite3");
    store.backup_to(&backup).await.unwrap();
    Store::verify_database(&backup).unwrap();
    assert_eq!(
        fs::metadata(backup).unwrap().permissions().mode() & 0o777,
        0o600
    );
}
