use std::collections::BTreeSet;
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;

use axum::body::{to_bytes, Body};
use axum::extract::ConnectInfo;
use axum::http::{header, Request, StatusCode};
use futures_util::StreamExt;
use nmem_edge::config::EdgeConfig;
use nmem_edge::mcp::{McpService, ToolContext, ToolHandler};
use nmem_edge::store::{
    DomainMutationRequest, MutationEffect, MutationFault, ObjectWrite, OperationState,
    RemoteConvergenceState, Store,
};
use nmem_edge::tools::ToolRegistry;
use rusqlite::Connection;
use serde_json::{json, Value};
use tempfile::TempDir;
use tower::ServiceExt;

const LOOPBACK: &str = "127.0.0.1:41000";
const REMOTE: &str = "192.0.2.10:41000";
const RECENT_OPERATION_LIMIT: usize = 24;

fn mutation_request(
    operation_id: &str,
    principal_id: &str,
    space_id: &str,
    object_id: &str,
    now_unix_ms: i64,
) -> DomainMutationRequest {
    DomainMutationRequest {
        receipt_id: format!("receipt-{operation_id}"),
        operation_id: operation_id.to_string(),
        operation: "memory_add".to_string(),
        operation_key: format!("key-{operation_id}"),
        principal_id: principal_id.to_string(),
        space_id: space_id.to_string(),
        subject_edge_id: object_id.to_string(),
        input: json!({"content": format!("private-{object_id}")}),
        result: json!({"memory_id": object_id, "status": "completed"}),
        state: OperationState::Completed,
        effects: vec![MutationEffect::PutObject(ObjectWrite {
            edge_id: object_id.to_string(),
            object_type: "Memory".to_string(),
            canonical: json!({
                "id": object_id,
                "space_id": space_id,
                "type": "Memory",
                "content": format!("private-{object_id}")
            }),
            labels: vec![],
            recorded_at_unix_ms: Some(now_unix_ms),
            event_start: None,
        })],
        now_unix_ms,
    }
}

fn allowed_space(space_id: &str) -> BTreeSet<String> {
    BTreeSet::from([space_id.to_string()])
}

fn status_request(path: &str, peer: &str, bearer: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder().method("GET").uri(path);
    if let Some(bearer) = bearer {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {bearer}"));
    }
    let mut request = builder.body(Body::empty()).unwrap();
    request.extensions_mut().insert(ConnectInfo(
        peer.parse::<SocketAddr>().expect("peer address"),
    ));
    request
}

async fn json_body(response: axum::response::Response) -> Value {
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

fn tool_text(result: &Value) -> Value {
    serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap()
}

#[tokio::test]
async fn mutation_receipt_and_projection_follow_both_clocks_across_restart() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = Store::open(&root).unwrap();
    let registry = ToolRegistry::new(store.clone()).unwrap();
    let result = registry
        .call(
            ToolContext {
                principal_id: "principal-a".to_string(),
                space_id: "space-a".to_string(),
                agent_id: "agent-a".to_string(),
                source_app: "test".to_string(),
                request_id: Some("two-clock-receipt".to_string()),
            },
            "memory_add",
            json!({
                "id": "memory-two-clock",
                "content": "private mutation content",
                "unit_type": "fact"
            }),
        )
        .await
        .unwrap();
    let payload = tool_text(&result);
    let operation_id = payload["operation_id"].as_str().unwrap();
    let receipt = &result["_meta"]["nmem-edge"]["mutation"];
    assert_eq!(receipt["operation_id"], operation_id);
    assert_eq!(receipt["local"]["state"], "committed");
    assert!(receipt["local"]["generation"].as_u64().unwrap() > 0);
    assert!(receipt["local"]["committed_at_unix_ms"].as_i64().unwrap() > 0);
    assert_eq!(receipt["remote"]["state"], "queued");
    assert_eq!(receipt["remote"]["attempt_id"], Value::Null);

    for (request_id, name, arguments) in [
        (
            "two-clock-skill",
            "create_skill",
            json!({"name": "Offline skill", "purpose": "verify mutation metadata"}),
        ),
        (
            "two-clock-catchup",
            "trigger_memory_catchup",
            json!({"horizon": "7"}),
        ),
    ] {
        let result = registry
            .call(
                ToolContext {
                    principal_id: "principal-a".to_string(),
                    space_id: "space-a".to_string(),
                    agent_id: "agent-a".to_string(),
                    source_app: "test".to_string(),
                    request_id: Some(request_id.to_string()),
                },
                name,
                arguments,
            )
            .await
            .unwrap();
        let payload = tool_text(&result);
        assert_eq!(payload["status"], "failed");
        assert_eq!(
            result["_meta"]["nmem-edge"]["mutation"]["operation_id"], payload["operation_id"],
            "{name}"
        );
        assert_eq!(
            result["_meta"]["nmem-edge"]["mutation"]["remote"]["state"], "queued",
            "{name}"
        );
    }

    let spaces = allowed_space("space-a");
    let queued = store
        .mutation_status(operation_id, "principal-a", &spaces)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queued.remote.state, RemoteConvergenceState::Queued);

    let connection = Connection::open(store.database_path()).unwrap();
    let outbox_id: String = connection
        .query_row(
            "SELECT outbox.outbox_id
             FROM operations
             JOIN receipts USING(receipt_id)
             JOIN outbox USING(event_id)
             WHERE operations.operation_id = ?1",
            [operation_id],
            |row| row.get(0),
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO sync_runs(
                run_id, remote_identity, state, fencing_generation,
                created_at_unix_ms, updated_at_unix_ms
             ) VALUES('run-two-clock', 'remote-primary', 'effect_intent', 1, 20, 20)",
            [],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO sync_attempts(
                attempt_id, run_id, outbox_id, edge_id, operation, operation_key,
                payload_json, space_id, object_type, policy_mode, expected_json,
                state, fencing_generation, created_at_unix_ms, updated_at_unix_ms
             ) VALUES(
                'attempt-two-clock', 'run-two-clock', ?1, 'memory-two-clock',
                'memory_add', 'two-clock-receipt', '{}', 'space-a', 'Memory',
                'exact', '{}', 'intent_persisted', 1, 20, 20
             )",
            [&outbox_id],
        )
        .unwrap();

    let attempting = store
        .mutation_status(operation_id, "principal-a", &spaces)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempting.remote.state, RemoteConvergenceState::Attempting);
    assert_eq!(
        attempting.remote.attempt_id.as_deref(),
        Some("attempt-two-clock")
    );

    connection
        .execute(
            "UPDATE sync_attempts
             SET state = 'effect_observed', updated_at_unix_ms = 30
             WHERE attempt_id = 'attempt-two-clock'",
            [],
        )
        .unwrap();
    let effect_observed = store
        .mutation_status(operation_id, "principal-a", &spaces)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        effect_observed.remote.state,
        RemoteConvergenceState::Observed
    );
    assert!(effect_observed.remote.checkpoint.is_none());

    connection
        .execute(
            "UPDATE sync_attempts
             SET state = 'checkpointed', checkpoint = 'checkpoint-31',
                 updated_at_unix_ms = 31
             WHERE attempt_id = 'attempt-two-clock'",
            [],
        )
        .unwrap();
    let checkpointed = store
        .mutation_status(operation_id, "principal-a", &spaces)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(checkpointed.remote.state, RemoteConvergenceState::Observed);
    assert_eq!(
        checkpointed.remote.checkpoint.as_deref(),
        Some("checkpoint-31")
    );

    let private_checkpoint = "private-checkpoint-material".repeat(16);
    connection
        .execute(
            "UPDATE sync_attempts SET checkpoint = ?1
             WHERE attempt_id = 'attempt-two-clock'",
            [&private_checkpoint],
        )
        .unwrap();
    let bounded = store
        .mutation_status(operation_id, "principal-a", &spaces)
        .await
        .unwrap()
        .unwrap();
    let checkpoint = bounded.remote.checkpoint.unwrap();
    assert!(checkpoint.starts_with("sha256:"));
    assert!(!checkpoint.contains("private-checkpoint-material"));

    connection
        .execute(
            "UPDATE sync_attempts
             SET state = 'observed_once', first_observation_snapshot = 'snapshot-1',
                 updated_at_unix_ms = 32
             WHERE attempt_id = 'attempt-two-clock'",
            [],
        )
        .unwrap();
    let observed = store
        .mutation_status(operation_id, "principal-a", &spaces)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(observed.remote.state, RemoteConvergenceState::Observed);
    assert_eq!(
        observed.remote.observed_snapshot.as_deref(),
        Some("snapshot-1")
    );
    assert!(observed.remote.verified_snapshot.is_none());

    connection
        .execute(
            "UPDATE sync_attempts
             SET state = 'conflict', updated_at_unix_ms = 33
             WHERE attempt_id = 'attempt-two-clock'",
            [],
        )
        .unwrap();
    let conflicted = store
        .mutation_status(operation_id, "principal-a", &spaces)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(conflicted.remote.state, RemoteConvergenceState::Conflicted);

    connection
        .execute(
            "UPDATE sync_attempts
             SET state = 'cancelled', updated_at_unix_ms = 34
             WHERE attempt_id = 'attempt-two-clock'",
            [],
        )
        .unwrap();
    let stalled = store
        .mutation_status(operation_id, "principal-a", &spaces)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stalled.remote.state, RemoteConvergenceState::Stalled);

    connection
        .execute(
            "UPDATE sync_attempts
             SET state = 'verified', second_observation_snapshot = 'snapshot-2',
                 updated_at_unix_ms = 35
             WHERE attempt_id = 'attempt-two-clock'",
            [],
        )
        .unwrap();
    assert!(store
        .mutation_status(operation_id, "principal-a", &spaces)
        .await
        .unwrap_err()
        .to_string()
        .contains("incomplete convergence evidence"));

    connection
        .execute(
            "UPDATE outbox SET state = 'applied', updated_at_unix_ms = 36
             WHERE outbox_id = ?1",
            [&outbox_id],
        )
        .unwrap();
    connection
        .execute(
            "UPDATE sync_attempts
             SET second_observation_snapshot = 'snapshot-1', updated_at_unix_ms = 36
             WHERE attempt_id = 'attempt-two-clock'",
            [],
        )
        .unwrap();
    assert!(store
        .mutation_status(operation_id, "principal-a", &spaces)
        .await
        .unwrap_err()
        .to_string()
        .contains("incomplete convergence evidence"));

    connection
        .execute(
            "UPDATE sync_attempts
             SET checkpoint = NULL, second_observation_snapshot = 'snapshot-2',
                 updated_at_unix_ms = 37
             WHERE attempt_id = 'attempt-two-clock'",
            [],
        )
        .unwrap();
    assert!(store
        .mutation_status(operation_id, "principal-a", &spaces)
        .await
        .unwrap_err()
        .to_string()
        .contains("incomplete convergence evidence"));
    connection
        .execute(
            "UPDATE sync_attempts
             SET checkpoint = 'checkpoint-final', updated_at_unix_ms = 38
             WHERE attempt_id = 'attempt-two-clock'",
            [],
        )
        .unwrap();
    drop(connection);
    drop(registry);
    drop(store);

    let reopened = Store::open(&root).unwrap();
    let verified = reopened
        .mutation_status(operation_id, "principal-a", &spaces)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(verified.remote.state, RemoteConvergenceState::Verified);
    assert_eq!(
        verified.remote.verified_snapshot.as_deref(),
        Some("snapshot-2")
    );
    assert_eq!(verified.local.generation, queued.local.generation);
    assert_eq!(
        verified.local.committed_at_unix_ms,
        queued.local.committed_at_unix_ms
    );
}

#[tokio::test]
async fn operation_status_http_is_scoped_bounded_redacted_and_streamed() {
    let temp = TempDir::new().unwrap();
    let service = McpService::production(EdgeConfig {
        state_root: temp.path().join("state"),
        ..EdgeConfig::default()
    })
    .unwrap();
    let store = service.store().unwrap();
    for index in 0..(RECENT_OPERATION_LIMIT + 6) {
        store
            .apply_domain_mutation(
                mutation_request(
                    &format!("operation-local-{index:02}"),
                    "nmem-edge-local",
                    "default",
                    &format!("memory-local-{index:02}"),
                    1_000 + index as i64,
                ),
                MutationFault::None,
            )
            .await
            .unwrap();
    }
    store
        .apply_domain_mutation(
            mutation_request(
                "operation-hidden",
                "other-principal",
                "other-space",
                "memory-hidden",
                2_000,
            ),
            MutationFault::None,
        )
        .await
        .unwrap();

    let app = service.router();
    let direct = app
        .clone()
        .oneshot(status_request(
            "/debug/operations/operation-local-29",
            LOOPBACK,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(direct.status(), StatusCode::OK);
    let direct = json_body(direct).await;
    assert_eq!(direct["operation_id"], "operation-local-29");
    assert_eq!(direct["local"]["state"], "committed");
    assert_eq!(direct["remote"]["state"], "queued");
    assert!(direct.get("principal_id").is_none());
    assert!(direct.get("space_id").is_none());
    assert!(direct.get("outbox_id").is_none());

    let hidden = app
        .clone()
        .oneshot(status_request(
            "/debug/operations/operation-hidden",
            LOOPBACK,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(hidden.status(), StatusCode::NOT_FOUND);

    let oversized = format!("/debug/operations/{}", "x".repeat(129));
    let invalid = app
        .clone()
        .oneshot(status_request(&oversized, LOOPBACK, None))
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);

    let status = app
        .clone()
        .oneshot(status_request("/debug/sync", LOOPBACK, None))
        .await
        .unwrap();
    assert_eq!(status.status(), StatusCode::OK);
    let status = json_body(status).await;
    assert_eq!(status["recent_operations_available"], true);
    let operations = status["recent_operations"].as_array().unwrap();
    assert_eq!(operations.len(), RECENT_OPERATION_LIMIT);
    assert!(operations
        .iter()
        .all(|operation| operation["operation_id"] != "operation-hidden"));
    let encoded = serde_json::to_string(&operations).unwrap();
    assert!(!encoded.contains("private-memory"));
    assert!(!encoded.contains("other-principal"));
    assert!(!encoded.contains("other-space"));
    assert!(operations
        .iter()
        .all(|operation| operation.get("outbox_id").is_none()));

    let events = app
        .clone()
        .oneshot(status_request("/debug/sync/events", LOOPBACK, None))
        .await
        .unwrap();
    let mut events = events.into_body().into_data_stream();
    let first = tokio::time::timeout(std::time::Duration::from_secs(1), events.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let first = String::from_utf8(first.to_vec()).unwrap();
    assert!(first.contains("\"recent_operations\""));
    assert!(!first.contains("private-memory"));

    let ui = app
        .oneshot(status_request("/debug/sync/ui", LOOPBACK, None))
        .await
        .unwrap();
    let ui =
        String::from_utf8(to_bytes(ui.into_body(), usize::MAX).await.unwrap().to_vec()).unwrap();
    assert!(ui.contains("Recent operations"));
    assert!(ui.contains("Remote state"));
}

#[tokio::test]
async fn remote_operation_status_requires_bearer_and_preserves_space_scope() {
    let temp = TempDir::new().unwrap();
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let credentials = temp.path().join("credentials.json");
    fs::write(
        &credentials,
        serde_json::to_vec(&json!({
            "credentials": [{
                "token": "status-secret",
                "principal_id": "observer",
                "default_space": "team-a",
                "spaces": ["team-a"],
                "agent_id": "observer-agent",
                "source_app": "status"
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    fs::set_permissions(&credentials, fs::Permissions::from_mode(0o600)).unwrap();
    let service = McpService::production(EdgeConfig {
        state_root: temp.path().join("state"),
        listen_addrs: vec!["0.0.0.0:14243".parse().unwrap()],
        credential_file: Some(credentials),
        ..EdgeConfig::default()
    })
    .unwrap();
    service
        .store()
        .unwrap()
        .apply_domain_mutation(
            mutation_request(
                "operation-observer",
                "observer",
                "team-a",
                "memory-observer",
                1_000,
            ),
            MutationFault::None,
        )
        .await
        .unwrap();
    let app = service.router();

    let denied = app
        .clone()
        .oneshot(status_request(
            "/debug/operations/operation-observer",
            REMOTE,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);

    let allowed = app
        .oneshot(status_request(
            "/debug/operations/operation-observer",
            REMOTE,
            Some("status-secret"),
        ))
        .await
        .unwrap();
    assert_eq!(allowed.status(), StatusCode::OK);
    assert_eq!(
        json_body(allowed).await["operation_id"],
        "operation-observer"
    );
}
