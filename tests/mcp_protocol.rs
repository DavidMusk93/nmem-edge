use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::{to_bytes, Body};
use axum::extract::ConnectInfo;
use axum::http::{header, Request, StatusCode};
use futures_util::StreamExt;
use nmem_edge::auth::{Authenticator, CredentialStore, Principal};
use nmem_edge::config::EdgeConfig;
use nmem_edge::contract::generate_minimal_export_v3;
use nmem_edge::mcp::{McpService, ToolCallError, ToolContext, ToolHandler, UnavailableToolHandler};
use nmem_edge::store::{ImportLimits, ImportMode, PublicationFault, Store};
use rusqlite::Connection;
use serde_json::{json, Value};
use tempfile::tempdir;
use tower::ServiceExt;

const LOOPBACK: &str = "127.0.0.1:41000";
const REMOTE: &str = "192.0.2.10:41000";
const FIXTURE: &[u8] = nmem_edge::contract::PINNED_TOOLS_FIXTURE;

#[derive(Default)]
struct RecordingHandler {
    calls: Mutex<Vec<(ToolContext, String, Value)>>,
    delay: Duration,
}

#[async_trait]
impl ToolHandler for RecordingHandler {
    async fn call(
        &self,
        context: ToolContext,
        name: &str,
        arguments: Value,
    ) -> Result<Value, ToolCallError> {
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        self.calls
            .lock()
            .unwrap()
            .push((context, name.to_owned(), arguments.clone()));
        Ok(json!({
            "content": [{"type": "text", "text": format!("{name}:ok")}],
            "structuredContent": arguments,
            "isError": false
        }))
    }

    fn ready(&self) -> bool {
        true
    }
}

struct DomainErrorHandler;

#[async_trait]
impl ToolHandler for DomainErrorHandler {
    async fn call(
        &self,
        _context: ToolContext,
        _name: &str,
        _arguments: Value,
    ) -> Result<Value, ToolCallError> {
        Err(ToolCallError::new("bounded domain error"))
    }

    fn ready(&self) -> bool {
        true
    }
}

fn principal(id: &str, space: &str) -> Principal {
    Principal::new(
        id,
        space,
        [space],
        format!("{id}-agent"),
        format!("{id}-source"),
    )
    .unwrap()
}

fn service(
    config: EdgeConfig,
    credentials: CredentialStore,
    handler: Arc<dyn ToolHandler>,
) -> McpService {
    McpService::new(
        config,
        Authenticator::new(principal("local", "default"), credentials),
        handler,
    )
    .unwrap()
}

fn request(
    method: &str,
    path: &str,
    body: Value,
    peer: &str,
    session: Option<&str>,
    bearer: Option<&str>,
    accept: &str,
) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, accept);
    if let Some(session) = session {
        builder = builder.header("mcp-session-id", session);
    }
    if let Some(bearer) = bearer {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {bearer}"));
    }
    let mut request = builder
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    request.extensions_mut().insert(ConnectInfo(
        peer.parse::<SocketAddr>().expect("peer address"),
    ));
    request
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

fn initialize(id: i64, client: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "initialize",
        "params": {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": client, "version": "1.0"}
        }
    })
}

async fn body(response: axum::response::Response) -> Vec<u8> {
    to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec()
}

async fn json_body(response: axum::response::Response) -> Value {
    serde_json::from_slice(&body(response).await).unwrap()
}

async fn open_session(app: &axum::Router, path: &str, peer: &str, bearer: Option<&str>) -> String {
    let response = app
        .clone()
        .oneshot(request(
            "POST",
            path,
            initialize(1, "current-client"),
            peer,
            None,
            bearer,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let session = response.headers()["mcp-session-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let payload = json_body(response).await;
    assert_eq!(payload["result"]["protocolVersion"], "2024-11-05");
    assert_eq!(
        payload["result"]["serverInfo"]["version"],
        nmem_edge::contract::PINNED_SERVER_VERSION
    );
    session
}

async fn initialized(
    app: &axum::Router,
    path: &str,
    peer: &str,
    session: &str,
    bearer: Option<&str>,
) {
    let response = app
        .clone()
        .oneshot(request(
            "POST",
            path,
            json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized",
                "params": {}
            }),
            peer,
            Some(session),
            bearer,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert!(body(response).await.is_empty());
}

#[tokio::test]
async fn gateway_discovery_exposes_current_owner_version_and_tools() {
    let temp = tempdir().unwrap();
    let config = EdgeConfig {
        remote_identity: Some("owner".to_owned()),
        remote_tailscale_url: Some("http://100.64.0.10:14242/mcp".to_owned()),
        remote_cloudflare_url: Some("https://owner.example/mcp".to_owned()),
        remote_credential_file: Some(temp.path().join("secret")),
        ..EdgeConfig::default()
    };
    let app = service(
        config,
        CredentialStore::default(),
        Arc::new(RecordingHandler::default()),
    )
    .router();
    let response = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            initialize(1, "current-client"),
            LOOPBACK,
            None,
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let session = response.headers()["mcp-session-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let payload = json_body(response).await;
    assert_eq!(
        payload["result"]["serverInfo"]["version"],
        nmem_edge::contract::OWNER_SERVER_VERSION
    );
    initialized(&app, "/mcp", LOOPBACK, &session, None).await;
    let response = app
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    let payload = json_body(response).await;
    let expected: Value = serde_json::from_slice(nmem_edge::contract::OWNER_TOOLS_FIXTURE).unwrap();
    assert_eq!(payload["result"]["tools"], expected["tools"]);
    let tools = payload["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 74);
    assert_eq!(
        tools
            .iter()
            .filter(|t| t["annotations"]["readOnlyHint"] == true)
            .count(),
        44
    );
    assert!(tools.iter().any(|t| t["name"] == "artifact_update"));
    assert!(!tools.iter().any(|t| t["name"] == "library_add"));
}

#[tokio::test]
async fn full_json_lifecycle_lists_fixture_calls_injected_handler_and_deletes() {
    let handler = Arc::new(RecordingHandler::default());
    let app = service(
        EdgeConfig::default(),
        CredentialStore::default(),
        handler.clone(),
    )
    .router();
    let session = open_session(&app, "/mcp/", LOOPBACK, None).await;
    initialized(&app, "/mcp/", LOOPBACK, &session, None).await;

    let listed = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp/",
            json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    assert!(listed.headers().contains_key("x-request-id"));
    let listed = json_body(listed).await;
    let fixture: Value = serde_json::from_slice(FIXTURE).unwrap();
    assert_eq!(listed["result"], fixture);

    let called = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp/",
            json!({
                "jsonrpc": "2.0",
                "id": "call-1",
                "method": "tools/call",
                "params": {
                    "name": "memory_search",
                    "arguments": {"query": "edge", "space_id": "default"}
                }
            }),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(called.status(), StatusCode::OK);
    assert_eq!(
        json_body(called).await["result"]["structuredContent"]["query"],
        "edge"
    );
    {
        let calls = handler.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0.principal_id, "local");
        assert_eq!(calls[0].0.space_id, "default");
        let expected_request_id = format!("{session}:\"call-1\"");
        assert_eq!(
            calls[0].0.request_id.as_deref(),
            Some(expected_request_id.as_str())
        );
    }

    let deleted = app
        .clone()
        .oneshot(request(
            "DELETE",
            "/mcp/",
            Value::Null,
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);

    let stale = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp/",
            json!({"jsonrpc": "2.0", "id": 3, "method": "tools/list"}),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(stale.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn mcp_without_trailing_slash_can_return_sse() {
    let app = service(
        EdgeConfig::default(),
        CredentialStore::default(),
        Arc::new(RecordingHandler::default()),
    )
    .router();
    let mut init = initialize(7, "sse-client");
    init["params"]["protocolVersion"] = json!("2025-11-25");
    let response = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            init,
            LOOPBACK,
            None,
            None,
            "text/event-stream",
        ))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let payload = String::from_utf8(body(response).await).unwrap();
    assert!(payload.starts_with("event: message\ndata: "));
    assert!(payload.contains("\"id\":7"));
    assert!(payload.contains("\"protocolVersion\":\"2024-11-05\""));
    assert!(payload.ends_with("\n\n"));
}

#[tokio::test]
async fn sync_debug_routes_expose_private_bounded_progress() {
    let app = service(
        EdgeConfig::default(),
        CredentialStore::default(),
        Arc::new(RecordingHandler::default()),
    )
    .router();

    let status = app
        .clone()
        .oneshot(status_request("/debug/sync", LOOPBACK, None))
        .await
        .unwrap();
    assert_eq!(status.status(), StatusCode::OK);
    let status = json_body(status).await;
    assert_eq!(status["phase"], "disabled");
    assert_eq!(status["enabled"], false);
    assert_eq!(status["export_state"], "idle");
    assert_eq!(status["export_attempts_total"], 0);
    assert_eq!(status["export_succeeded_total"], 0);
    assert_eq!(status["export_failed_total"], 0);
    assert_eq!(status["latest_trigger"], Value::Null);
    assert_eq!(status["event_stream_state"], "disabled");
    assert_eq!(status["compatibility_state"], "unknown");
    assert_eq!(status["push_compatibility"], "unchecked");
    assert_eq!(status["pull_compatibility"], "unchecked");
    assert!(status.get("current_outbox_digest").is_some());
    let passport = &status["capability_passport"];
    assert_eq!(passport["version"], "nmem-edge-capability-passport/v1");
    assert_eq!(passport["dimensions"].as_object().unwrap().len(), 7);
    assert_eq!(
        passport["dimensions"]["session_recovery"]["status"],
        "disabled"
    );
    assert_eq!(
        passport["dimensions"]["provider_tools"]["next_safe_action"],
        "configure_model_provider"
    );
    assert_eq!(
        passport["dimensions"]["remote_convergence"]["status"],
        "disabled"
    );
    assert!(passport.get("healthy").is_none());

    let events = app
        .clone()
        .oneshot(status_request("/debug/sync/events", LOOPBACK, None))
        .await
        .unwrap();
    assert_eq!(events.status(), StatusCode::OK);
    assert_eq!(events.headers()[header::CONTENT_TYPE], "text/event-stream");
    let mut events = events.into_body().into_data_stream();
    let first = tokio::time::timeout(Duration::from_secs(1), events.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let first = String::from_utf8(first.to_vec()).unwrap();
    assert!(first.contains("event: sync\n"));
    assert!(first.contains("retry:1000\n"));
    assert!(first.contains("data: {"));

    let ui = app
        .oneshot(status_request("/debug/sync/ui", LOOPBACK, None))
        .await
        .unwrap();
    assert_eq!(ui.status(), StatusCode::OK);
    assert_eq!(
        ui.headers()[header::CONTENT_TYPE],
        "text/html; charset=utf-8"
    );
    let ui = String::from_utf8(body(ui).await).unwrap();
    assert!(ui.contains("data-sync-dashboard"));
    assert!(ui.contains("/debug/sync"));
    assert!(ui.contains("Export state"));
    assert!(ui.contains("Export succeeded"));
    assert!(ui.contains("Export failed"));
    assert!(ui.contains("Latest trigger"));
    assert!(ui.contains("Compatibility"));
    assert!(ui.contains("Capability passport"));
    assert!(!ui.contains("<div class=\"label\">Exports</div>"));
}

#[tokio::test]
async fn capability_passport_is_the_same_bounded_projection_in_mcp_and_status() {
    let app = service(
        EdgeConfig::default(),
        CredentialStore::default(),
        Arc::new(RecordingHandler::default()),
    )
    .router();

    let initialized_response = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            initialize(41, "passport-client"),
            LOOPBACK,
            None,
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(initialized_response.status(), StatusCode::OK);
    let session = initialized_response.headers()["mcp-session-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let initialized_payload = json_body(initialized_response).await;
    let initialize_passport =
        &initialized_payload["result"]["_meta"]["nmem-edge"]["capability_passport"];
    assert_eq!(
        initialize_passport["version"],
        "nmem-edge-capability-passport/v1"
    );
    initialized(&app, "/mcp", LOOPBACK, &session, None).await;

    let called = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": 42,
                "method": "tools/call",
                "params": {"name": "memory_search", "arguments": {"query": "passport"}}
            }),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(called.status(), StatusCode::OK);
    let called = json_body(called).await;
    let tool_passport = &called["result"]["_meta"]["nmem-edge"]["capability_passport"];

    let status = app
        .oneshot(status_request("/debug/sync", LOOPBACK, None))
        .await
        .unwrap();
    assert_eq!(status.status(), StatusCode::OK);
    let status = json_body(status).await;
    let status_passport = &status["capability_passport"];

    assert_eq!(
        initialize_passport["dimensions"],
        tool_passport["dimensions"]
    );
    assert_eq!(tool_passport["dimensions"], status_passport["dimensions"]);
    assert_eq!(
        tool_passport["dimensions"]["provider_tools"]["dependent_tools"],
        json!([
            "create_skill",
            "memory_relation_suggest",
            "trigger_memory_catchup"
        ])
    );
    let encoded = serde_json::to_string(status_passport).unwrap();
    assert!(!encoded.contains("passport-client"));
    assert!(!encoded.contains("principal_id"));
    assert!(!encoded.contains("space_id"));
}

#[tokio::test]
async fn capability_passport_is_attached_to_domain_error_tool_results() {
    let app = service(
        EdgeConfig::default(),
        CredentialStore::default(),
        Arc::new(DomainErrorHandler),
    )
    .router();
    let session = open_session(&app, "/mcp", LOOPBACK, None).await;
    initialized(&app, "/mcp", LOOPBACK, &session, None).await;

    let response = app
        .oneshot(request(
            "POST",
            "/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": 43,
                "method": "tools/call",
                "params": {"name": "memory_search", "arguments": {"query": "passport"}}
            }),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let payload = json_body(response).await;
    assert_eq!(payload["result"]["isError"], true);
    assert_eq!(
        payload["result"]["_meta"]["nmem-edge"]["capability_passport"]["version"],
        "nmem-edge-capability-passport/v1"
    );
}

#[tokio::test]
async fn malformed_media_unknown_session_and_oversized_requests_fail_closed() {
    let config = EdgeConfig {
        max_request_bytes: 512,
        ..EdgeConfig::default()
    };
    let app = service(
        config,
        CredentialStore::default(),
        Arc::new(RecordingHandler::default()),
    )
    .router();

    let malformed = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "application/json")
                .extension(ConnectInfo(LOOPBACK.parse::<SocketAddr>().unwrap()))
                .body(Body::from("{"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(malformed.status(), StatusCode::BAD_REQUEST);
    assert_eq!(json_body(malformed).await["error"]["code"], -32700);

    let wrong_media = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(header::CONTENT_TYPE, "text/plain")
                .header(header::ACCEPT, "application/json")
                .extension(ConnectInfo(LOOPBACK.parse::<SocketAddr>().unwrap()))
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong_media.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

    let unacceptable = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            initialize(1, "html-only"),
            LOOPBACK,
            None,
            None,
            "text/html",
        ))
        .await
        .unwrap();
    assert_eq!(unacceptable.status(), StatusCode::NOT_ACCEPTABLE);

    let missing = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
            LOOPBACK,
            None,
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::BAD_REQUEST);

    let stale = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
            LOOPBACK,
            Some("stale"),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(stale.status(), StatusCode::NOT_FOUND);

    let oversized = app
        .oneshot(request(
            "POST",
            "/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "initialize",
                "params": {"padding": "x".repeat(1024)}
            }),
            LOOPBACK,
            None,
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn unknown_methods_and_batches_return_json_rpc_errors() {
    let app = service(
        EdgeConfig::default(),
        CredentialStore::default(),
        Arc::new(RecordingHandler::default()),
    )
    .router();
    let session = open_session(&app, "/mcp", LOOPBACK, None).await;

    let premature = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 8, "method": "tools/list"}),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(premature.status(), StatusCode::CONFLICT);

    initialized(&app, "/mcp", LOOPBACK, &session, None).await;

    let mut changed_protocol = request(
        "POST",
        "/mcp",
        json!({"jsonrpc": "2.0", "id": 8, "method": "tools/list"}),
        LOOPBACK,
        Some(&session),
        None,
        "application/json",
    );
    changed_protocol
        .headers_mut()
        .insert("mcp-protocol-version", "2025-03-26".parse().unwrap());
    let changed_protocol = app.clone().oneshot(changed_protocol).await.unwrap();
    assert_eq!(changed_protocol.status(), StatusCode::FORBIDDEN);

    let unknown = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 9, "method": "resources/list"}),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(unknown.status(), StatusCode::OK);
    assert_eq!(json_body(unknown).await["error"]["code"], -32601);

    let batch = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!([{"jsonrpc": "2.0", "id": 10, "method": "tools/list"}]),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(batch.status(), StatusCode::BAD_REQUEST);
    assert_eq!(json_body(batch).await["error"]["code"], -32600);

    let metrics = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let metrics = String::from_utf8(body(metrics).await).unwrap();
    assert!(metrics.contains(
        "nmem_edge_mcp_session_errors_total{method=\"tools_list\",reason=\"not_initialized\",status=\"409\"} 1"
    ));
    assert!(metrics.contains(
        "nmem_edge_mcp_session_errors_total{method=\"tools_list\",reason=\"protocol_changed\",status=\"403\"} 1"
    ));
    assert!(metrics
        .contains("nmem_edge_mcp_http_responses_total{method=\"tools_list\",status=\"409\"} 1"));
    assert!(metrics
        .contains("nmem_edge_mcp_http_responses_total{method=\"tools_list\",status=\"403\"} 1"));
}

#[tokio::test]
async fn initialized_work_sessions_survive_ttl_until_explicit_delete() {
    let config = EdgeConfig {
        session_ttl: Duration::from_millis(30),
        max_sessions: 2,
        ..EdgeConfig::default()
    };
    let app = service(
        config,
        CredentialStore::default(),
        Arc::new(RecordingHandler::default()),
    )
    .router();
    let first = open_session(&app, "/mcp", LOOPBACK, None).await;
    let second = open_session(&app, "/mcp", LOOPBACK, None).await;

    let full = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            initialize(3, "third"),
            LOOPBACK,
            None,
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(full.status(), StatusCode::TOO_MANY_REQUESTS);

    initialized(&app, "/mcp", LOOPBACK, &first, None).await;
    initialized(&app, "/mcp", LOOPBACK, &second, None).await;
    tokio::time::sleep(Duration::from_millis(45)).await;

    let retained = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 4, "method": "tools/list"}),
            LOOPBACK,
            Some(&first),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(retained.status(), StatusCode::OK);

    let still_full = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            initialize(4, "third"),
            LOOPBACK,
            None,
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(still_full.status(), StatusCode::TOO_MANY_REQUESTS);

    let deleted = app
        .clone()
        .oneshot(request(
            "DELETE",
            "/mcp",
            Value::Null,
            LOOPBACK,
            Some(&first),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);

    let reconnected = open_session(&app, "/mcp", LOOPBACK, None).await;
    assert_ne!(reconnected, first);
    assert_ne!(reconnected, second);

    let second_still_live = app
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 5, "method": "tools/list"}),
            LOOPBACK,
            Some(&second),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(second_still_live.status(), StatusCode::OK);
}

#[tokio::test]
async fn metrics_report_active_sessions_and_registry_prunes() {
    let config = EdgeConfig {
        session_ttl: Duration::from_millis(20),
        max_sessions: 4,
        ..EdgeConfig::default()
    };
    let app = service(
        config,
        CredentialStore::default(),
        Arc::new(RecordingHandler::default()),
    )
    .router();
    let _session = open_session(&app, "/mcp", LOOPBACK, None).await;

    let metrics = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let metrics = String::from_utf8(body(metrics).await).unwrap();
    assert!(metrics.contains("nmem_edge_mcp_sessions_active{state=\"initialized\"} 0"));
    assert!(metrics.contains("nmem_edge_mcp_sessions_active{state=\"uninitialized\"} 1"));
    assert!(
        metrics.contains("nmem_edge_status_probe_total{probe=\"sessions\",outcome=\"success\"} ")
    );
    assert!(metrics.contains("nmem_edge_status_probe_total{probe=\"store\",outcome=\"disabled\"} "));

    tokio::time::sleep(Duration::from_millis(45)).await;
    let metrics = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let metrics = String::from_utf8(body(metrics).await).unwrap();
    assert!(metrics.contains("nmem_edge_mcp_sessions_active{state=\"initialized\"} 0"));
    assert!(metrics.contains("nmem_edge_mcp_sessions_active{state=\"uninitialized\"} 0"));
    assert!(metrics.contains("nmem_edge_mcp_session_removals_total{cause=\"uninitialized_ttl\"} 1"));
}

#[tokio::test]
async fn durable_idle_sessions_free_capacity_and_recover_through_http() {
    let temp = tempdir().unwrap();
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let config = EdgeConfig {
        state_root: temp.path().to_path_buf(),
        session_ttl: Duration::from_secs(1),
        max_sessions: 2,
        ..EdgeConfig::default()
    };
    let app = McpService::production(config).unwrap().router();
    let first = open_session(&app, "/mcp", LOOPBACK, None).await;
    initialized(&app, "/mcp", LOOPBACK, &first, None).await;
    let second = open_session(&app, "/mcp", LOOPBACK, None).await;
    initialized(&app, "/mcp", LOOPBACK, &second, None).await;
    let full = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            initialize(3, "third"),
            LOOPBACK,
            None,
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(full.status(), StatusCode::TOO_MANY_REQUESTS);

    tokio::time::sleep(Duration::from_millis(1100)).await;
    let replacement = open_session(&app, "/mcp", LOOPBACK, None).await;
    let restored = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 4, "method": "tools/list"}),
            LOOPBACK,
            Some(&first),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(restored.status(), StatusCode::OK);
    let deleted = app
        .clone()
        .oneshot(request(
            "DELETE",
            "/mcp",
            Value::Null,
            LOOPBACK,
            Some(&replacement),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    let restored = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 5, "method": "tools/list"}),
            LOOPBACK,
            Some(&second),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(restored.status(), StatusCode::OK);
    let metrics = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let metrics = String::from_utf8(body(metrics).await).unwrap();
    assert!(metrics.contains("nmem_edge_mcp_sessions_active{state=\"initialized\"} 2"));
    assert!(metrics.contains("nmem_edge_mcp_session_removals_total{cause=\"initialized_idle\"} 2"));
    assert!(metrics.contains(
        "nmem_edge_session_capsule_operations_total{operation=\"restore\",outcome=\"success\"} 2"
    ));
}

#[tokio::test]
async fn initialized_session_capsule_recovers_after_process_restart() {
    let temp = tempdir().unwrap();
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let state_root = temp.path().to_path_buf();
    let config = EdgeConfig {
        state_root: state_root.clone(),
        ..EdgeConfig::default()
    };

    let first_service = McpService::production(config.clone()).unwrap();
    let first_app = first_service.router();
    let session = open_session(&first_app, "/mcp", LOOPBACK, None).await;
    initialized(&first_app, "/mcp", LOOPBACK, &session, None).await;
    let unbound_session = open_session(&first_app, "/mcp", LOOPBACK, None).await;
    initialized(&first_app, "/mcp", LOOPBACK, &unbound_session, None).await;
    let bound = first_app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "memory_search",
                    "arguments": {
                        "query": "capsule",
                        "agent_id": "atlas",
                        "source_app": "trae"
                    }
                }
            }),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(bound.status(), StatusCode::OK);
    drop(first_app);
    drop(first_service);

    let second_service = McpService::production(config).unwrap();
    let second_app = second_service.router();
    let listed = second_app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();

    assert_eq!(listed.status(), StatusCode::OK);
    assert_eq!(
        json_body(listed).await["result"]["tools"]
            .as_array()
            .unwrap()
            .len(),
        63
    );
    let metrics = second_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let metrics = String::from_utf8(body(metrics).await).unwrap();
    assert!(metrics.contains(
        "nmem_edge_session_capsule_operations_total{operation=\"restore\",outcome=\"success\"} 1"
    ));

    let changed_binding = second_app
        .oneshot(request(
            "POST",
            "/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "memory_search",
                    "arguments": {
                        "query": "capsule",
                        "agent_id": "other",
                        "source_app": "trae"
                    }
                }
            }),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(changed_binding.status(), StatusCode::FORBIDDEN);
    drop(second_service);

    let credentials = state_root.join("credentials.json");
    fs::write(
        &credentials,
        serde_json::to_vec(&json!({
            "credentials": [{
                "token": "same-principal",
                "principal_id": "nmem-edge-local",
                "default_space": "default",
                "spaces": ["default"],
                "agent_id": "nmem-edge",
                "source_app": "local"
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    fs::set_permissions(&credentials, fs::Permissions::from_mode(0o600)).unwrap();
    let public_service = McpService::production(EdgeConfig {
        state_root,
        listen_addrs: vec!["0.0.0.0:14243".parse().unwrap()],
        credential_file: Some(credentials),
        ..EdgeConfig::default()
    })
    .unwrap();
    let public_app = public_service.router();
    let widened_binding = public_app
        .oneshot(request(
            "POST",
            "/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "memory_search",
                    "arguments": {
                        "query": "capsule",
                        "agent_id": "broader-agent"
                    }
                }
            }),
            REMOTE,
            Some(&unbound_session),
            Some("same-principal"),
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(widened_binding.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn session_capsule_recovery_revalidates_principal_space_and_protocol() {
    let temp = tempdir().unwrap();
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let credentials = temp.path().join("credentials.json");
    fs::write(
        &credentials,
        serde_json::to_vec(&json!({
            "credentials": [
                {
                    "token": "secret-a",
                    "principal_id": "alice",
                    "default_space": "team-a",
                    "spaces": ["team-a"],
                    "agent_id": "alice-agent",
                    "source_app": "trae"
                },
                {
                    "token": "secret-b",
                    "principal_id": "alice",
                    "default_space": "team-b",
                    "spaces": ["team-b"],
                    "agent_id": "alice-agent",
                    "source_app": "trae"
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    fs::set_permissions(&credentials, fs::Permissions::from_mode(0o600)).unwrap();
    let config = EdgeConfig {
        state_root: temp.path().to_path_buf(),
        credential_file: Some(credentials),
        ..EdgeConfig::default()
    };

    let first_service = McpService::production(config.clone()).unwrap();
    let first_app = first_service.router();
    let session = open_session(&first_app, "/mcp", REMOTE, Some("secret-a")).await;
    initialized(&first_app, "/mcp", REMOTE, &session, Some("secret-a")).await;
    drop(first_app);
    drop(first_service);

    let second_service = McpService::production(config).unwrap();
    let second_app = second_service.router();
    let wrong_space = second_app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
            REMOTE,
            Some(&session),
            Some("secret-b"),
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(wrong_space.status(), StatusCode::FORBIDDEN);

    let mut wrong_protocol = request(
        "POST",
        "/mcp",
        json!({"jsonrpc": "2.0", "id": 3, "method": "tools/list"}),
        REMOTE,
        Some(&session),
        Some("secret-a"),
        "application/json",
    );
    wrong_protocol
        .headers_mut()
        .insert("mcp-protocol-version", "2025-03-26".parse().unwrap());
    let wrong_protocol = second_app.clone().oneshot(wrong_protocol).await.unwrap();
    assert_eq!(wrong_protocol.status(), StatusCode::FORBIDDEN);

    let valid = second_app
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 4, "method": "tools/list"}),
            REMOTE,
            Some(&session),
            Some("secret-a"),
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(valid.status(), StatusCode::OK);
}

#[tokio::test]
async fn incomplete_and_deleted_sessions_do_not_leave_recoverable_capsules() {
    let temp = tempdir().unwrap();
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let config = EdgeConfig {
        state_root: temp.path().to_path_buf(),
        ..EdgeConfig::default()
    };

    let first_service = McpService::production(config.clone()).unwrap();
    let first_app = first_service.router();
    let incomplete = open_session(&first_app, "/mcp", LOOPBACK, None).await;
    let deleted = open_session(&first_app, "/mcp", LOOPBACK, None).await;
    initialized(&first_app, "/mcp", LOOPBACK, &deleted, None).await;
    let response = first_app
        .clone()
        .oneshot(request(
            "DELETE",
            "/mcp",
            Value::Null,
            LOOPBACK,
            Some(&deleted),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    drop(first_app);
    drop(first_service);

    let second_service = McpService::production(config).unwrap();
    let second_app = second_service.router();
    for session in [incomplete, deleted] {
        let response = second_app
            .clone()
            .oneshot(request(
                "POST",
                "/mcp",
                json!({"jsonrpc": "2.0", "id": 3, "method": "tools/list"}),
                LOOPBACK,
                Some(&session),
                None,
                "application/json",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn non_loopback_requires_owner_file_bearer_and_rejects_forwarded_identity() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("credentials.json");
    fs::write(
        &path,
        serde_json::to_vec(&json!({
            "credentials": [{
                "token": "secret-a",
                "principal_id": "alice",
                "default_space": "team-a",
                "spaces": ["team-a"],
                "agent_id": "alice-agent",
                "source_app": "trae"
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let credentials = CredentialStore::load(&path).unwrap();
    let config = EdgeConfig {
        listen_addrs: vec!["0.0.0.0:14243".parse().unwrap()],
        credential_file: Some(path.clone()),
        ..EdgeConfig::default()
    };
    let app = service(config, credentials, Arc::new(RecordingHandler::default())).router();

    let missing = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            initialize(1, "remote"),
            REMOTE,
            None,
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);

    let mut forwarded = request(
        "POST",
        "/mcp",
        initialize(2, "remote"),
        REMOTE,
        None,
        Some("secret-a"),
        "application/json",
    );
    forwarded
        .headers_mut()
        .insert("x-forwarded-user", "root".parse().unwrap());
    let forwarded = app.clone().oneshot(forwarded).await.unwrap();
    assert_eq!(forwarded.status(), StatusCode::BAD_REQUEST);

    let session = open_session(&app, "/mcp", REMOTE, Some("secret-a")).await;
    initialized(&app, "/mcp", REMOTE, &session, Some("secret-a")).await;

    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(CredentialStore::load(&path)
        .unwrap_err()
        .to_string()
        .contains("owner-only"));

    let remote_config = EdgeConfig {
        listen_addrs: vec!["0.0.0.0:14243".parse().unwrap()],
        ..EdgeConfig::default()
    };
    assert!(McpService::production(remote_config).is_err());
}

#[tokio::test]
async fn non_loopback_status_endpoints_require_authentication() {
    let credentials =
        CredentialStore::from_entries([("status-secret", principal("observer", "team-a"))])
            .unwrap();
    let config = EdgeConfig {
        listen_addrs: vec!["0.0.0.0:14243".parse().unwrap()],
        credential_file: Some("/owner/credential.json".into()),
        ..EdgeConfig::default()
    };
    let app = service(config, credentials, Arc::new(RecordingHandler::default())).router();

    for path in [
        "/healthz",
        "/readyz",
        "/metrics",
        "/debug/sync",
        "/debug/sync/events",
        "/debug/sync/ui",
    ] {
        let denied = app
            .clone()
            .oneshot(status_request(path, REMOTE, None))
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED, "{path}");
        let local_without_bearer = app
            .clone()
            .oneshot(status_request(path, LOOPBACK, None))
            .await
            .unwrap();
        assert_eq!(
            local_without_bearer.status(),
            StatusCode::UNAUTHORIZED,
            "{path}"
        );

        let allowed = app
            .clone()
            .oneshot(status_request(path, REMOTE, Some("status-secret")))
            .await
            .unwrap();
        assert_eq!(allowed.status(), StatusCode::OK, "{path}");
    }

    let local_mcp_without_bearer = app
        .oneshot(request(
            "POST",
            "/mcp",
            initialize(3, "local-on-public-listener"),
            LOOPBACK,
            None,
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(local_mcp_without_bearer.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn explicit_interface_listener_preserves_shim_access_without_bearer() {
    let listen_addr = "172.17.0.1:14242".parse().unwrap();
    let config = EdgeConfig {
        listen_addrs: vec![
            "127.0.0.1:14242".parse().unwrap(),
            listen_addr,
            "[2001:db8::54]:14242".parse().unwrap(),
        ],
        ..EdgeConfig::default()
    };
    let app = service(
        config,
        CredentialStore::default(),
        Arc::new(RecordingHandler::default()),
    )
    .router_for_listener(listen_addr);
    let response = app
        .oneshot(request(
            "POST",
            "/mcp",
            initialize(4, "docker-client"),
            "172.17.0.2:41000",
            None,
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn session_revalidates_principal_and_rejects_cross_space_context() {
    let credentials = CredentialStore::from_entries([
        ("secret-a", principal("alice", "team-a")),
        ("secret-b", principal("bob", "team-b")),
    ])
    .unwrap();
    let handler = Arc::new(RecordingHandler::default());
    let app = service(EdgeConfig::default(), credentials, handler.clone()).router();
    let session = open_session(&app, "/mcp", REMOTE, Some("secret-a")).await;
    initialized(&app, "/mcp", REMOTE, &session, Some("secret-a")).await;

    for arguments in [
        json!({"query": "x", "space_id": "team-b"}),
        json!({"query": "x", "agent_id": "bob-agent"}),
        json!({"query": "x", "source_app": "other"}),
    ] {
        let denied = app
            .clone()
            .oneshot(request(
                "POST",
                "/mcp",
                json!({
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {"name": "memory_search", "arguments": arguments}
                }),
                REMOTE,
                Some(&session),
                Some("secret-a"),
                "application/json",
            ))
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    }

    let wrong_principal = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 5, "method": "tools/list"}),
            REMOTE,
            Some(&session),
            Some("secret-b"),
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(wrong_principal.status(), StatusCode::FORBIDDEN);
    assert!(handler.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn loopback_sessions_bind_independent_agent_and_source_contexts() {
    let handler = Arc::new(RecordingHandler::default());
    let app = service(
        EdgeConfig::default(),
        CredentialStore::default(),
        handler.clone(),
    )
    .router();
    let trae_session = open_session(&app, "/mcp", LOOPBACK, None).await;
    initialized(&app, "/mcp", LOOPBACK, &trae_session, None).await;
    let codex_session = open_session(&app, "/mcp", LOOPBACK, None).await;
    initialized(&app, "/mcp", LOOPBACK, &codex_session, None).await;

    for (id, session, agent_id, source_app) in [
        (6, &trae_session, "atlas", "trae"),
        (7, &codex_session, "codex-agent", "codex"),
    ] {
        let response = app
            .clone()
            .oneshot(request(
                "POST",
                "/mcp",
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "tools/call",
                    "params": {
                        "name": "memory_search",
                        "arguments": {
                            "query": "x",
                            "agent_id": agent_id,
                            "source_app": source_app
                        }
                    }
                }),
                LOOPBACK,
                Some(session),
                None,
                "application/json",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    for arguments in [
        json!({"query": "x", "source_app": "codex"}),
        json!({"query": "x", "space_id": "other"}),
    ] {
        let denied = app
            .clone()
            .oneshot(request(
                "POST",
                "/mcp",
                json!({
                    "jsonrpc": "2.0",
                    "id": 8,
                    "method": "tools/call",
                    "params": {"name": "memory_search", "arguments": arguments}
                }),
                LOOPBACK,
                Some(&trae_session),
                None,
                "application/json",
            ))
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    }

    let calls = handler.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0.agent_id, "atlas");
    assert_eq!(calls[0].0.source_app, "trae");
    assert_eq!(calls[1].0.agent_id, "codex-agent");
    assert_eq!(calls[1].0.source_app, "codex");
}

#[tokio::test]
async fn handler_deadline_is_bounded() {
    let config = EdgeConfig {
        request_timeout: Duration::from_millis(20),
        ..EdgeConfig::default()
    };
    let handler = Arc::new(RecordingHandler {
        calls: Mutex::new(Vec::new()),
        delay: Duration::from_millis(100),
    });
    let app = service(config, CredentialStore::default(), handler).router();
    let session = open_session(&app, "/mcp", LOOPBACK, None).await;
    initialized(&app, "/mcp", LOOPBACK, &session, None).await;

    let response = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {"name": "memory_search", "arguments": {}}
            }),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(json_body(response).await["error"]["code"], -32001);

    let metrics = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(metrics.status(), StatusCode::OK);
    let metrics = String::from_utf8(body(metrics).await).unwrap();
    assert!(metrics.contains(
        "nmem_edge_mcp_tool_calls_total{tool=\"memory_search\",outcome=\"timeout\",execution_source=\"local\",fallback_mode=\"none\"} 1"
    ));
}

#[tokio::test]
async fn passport_collection_consumes_the_deadline_before_the_handler_runs() {
    let config = EdgeConfig {
        request_timeout: Duration::from_nanos(1),
        ..EdgeConfig::default()
    };
    let handler = Arc::new(RecordingHandler::default());
    let app = service(config, CredentialStore::default(), handler.clone()).router();
    let session = open_session(&app, "/mcp", LOOPBACK, None).await;
    initialized(&app, "/mcp", LOOPBACK, &session, None).await;

    let started = Instant::now();
    let response = app
        .oneshot(request(
            "POST",
            "/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": 61,
                "method": "tools/call",
                "params": {"name": "memory_add", "arguments": {"content": "must not commit"}}
            }),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();

    assert!(started.elapsed() < Duration::from_millis(100));
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(json_body(response).await["error"]["code"], -32001);
    assert!(handler.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn cancelled_tool_calls_release_the_in_flight_gauge() {
    let config = EdgeConfig {
        request_timeout: Duration::from_secs(1),
        ..EdgeConfig::default()
    };
    let handler = Arc::new(RecordingHandler {
        calls: Mutex::new(Vec::new()),
        delay: Duration::from_millis(250),
    });
    let app = service(config, CredentialStore::default(), handler).router();
    let session = open_session(&app, "/mcp", LOOPBACK, None).await;
    initialized(&app, "/mcp", LOOPBACK, &session, None).await;

    let call_app = app.clone();
    let call = tokio::spawn(async move {
        call_app
            .oneshot(request(
                "POST",
                "/mcp",
                json!({
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "tools/call",
                    "params": {"name": "memory_search", "arguments": {}}
                }),
                LOOPBACK,
                Some(&session),
                None,
                "application/json",
            ))
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;

    let metrics = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let metrics = String::from_utf8(body(metrics).await).unwrap();
    assert!(metrics.contains("nmem_edge_mcp_tool_in_flight{tool=\"memory_search\"} 1"));

    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    tokio::task::yield_now().await;
    let metrics = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let metrics = String::from_utf8(body(metrics).await).unwrap();
    assert!(metrics.contains(
        "nmem_edge_mcp_tool_calls_total{tool=\"memory_search\",outcome=\"cancelled\",execution_source=\"local\",fallback_mode=\"none\"} 1"
    ));
    assert!(metrics.contains("nmem_edge_mcp_tool_in_flight{tool=\"memory_search\"} 0"));
}

#[tokio::test]
async fn metrics_are_bounded_and_do_not_expose_request_content() {
    let handler = Arc::new(RecordingHandler::default());
    let app = service(EdgeConfig::default(), CredentialStore::default(), handler).router();
    let session = open_session(&app, "/mcp", LOOPBACK, None).await;
    initialized(&app, "/mcp", LOOPBACK, &session, None).await;
    let listed = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({"jsonrpc": "2.0", "id": 8, "method": "tools/list"}),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let secret = "metric-canary-secret-value";
    let response = app
        .clone()
        .oneshot(request(
            "POST",
            "/mcp",
            json!({
                "jsonrpc": "2.0",
                "id": "private-request-id",
                "method": "tools/call",
                "params": {
                    "name": "memory_search",
                    "arguments": {"query": secret}
                }
            }),
            LOOPBACK,
            Some(&session),
            None,
            "application/json",
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let metrics = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(metrics.status(), StatusCode::OK);
    assert_eq!(
        metrics.headers()[header::CONTENT_TYPE],
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let metrics = String::from_utf8(body(metrics).await).unwrap();
    assert!(metrics.contains(
        "nmem_edge_mcp_tool_calls_total{tool=\"memory_search\",outcome=\"success\",execution_source=\"local\",fallback_mode=\"none\"} 1"
    ));
    assert!(metrics
        .contains("nmem_edge_mcp_requests_total{method=\"tools_list\",outcome=\"success\"} 1"));
    assert!(metrics
        .contains("nmem_edge_mcp_http_responses_total{method=\"tools_list\",status=\"200\"} 1"));
    assert!(metrics
        .contains("nmem_edge_mcp_http_responses_total{method=\"tools_call\",status=\"200\"} 1"));
    assert!(metrics.contains("nmem_edge_mcp_request_duration_seconds_max{method=\"tools_list\"}"));
    assert!(metrics.contains("nmem_edge_mcp_sessions_active{state=\"initialized\"} 1"));
    assert!(metrics.contains("nmem_edge_mcp_sessions_active{state=\"uninitialized\"} 0"));
    assert!(
        metrics.contains("nmem_edge_status_probe_total{probe=\"sessions\",outcome=\"success\"} ")
    );
    assert!(metrics.contains("nmem_edge_status_probe_total{probe=\"store\",outcome=\"disabled\"} "));
    assert!(metrics.contains(
        "nmem_edge_session_capsule_operations_total{operation=\"touch\",outcome=\"queued\"} 0"
    ));
    assert!(metrics.contains("nmem_edge_session_touch_pending 0"));
    assert!(metrics.contains("nmem_edge_mcp_session_removals_total{cause=\"explicit_delete\"} 0"));
    assert!(metrics.contains(
        "nmem_edge_mcp_tool_duration_seconds_bucket{tool=\"memory_search\",execution_source=\"local\",fallback_mode=\"none\",le=\"0.1\"}"
    ));
    assert!(metrics.contains(
        "nmem_edge_mcp_tool_duration_seconds_max{tool=\"memory_search\",execution_source=\"local\",fallback_mode=\"none\"}"
    ));
    assert!(!metrics.contains("_seconds_max_seconds"));
    assert!(metrics.contains("nmem_edge_mcp_tool_schema_compatible{tool=\"memory_search\"} 1"));
    assert!(metrics.contains("nmem_edge_sync_phase{phase=\"disabled\"} 1"));
    assert!(metrics.contains("nmem_edge_sync_epochs_total{outcome=\"error\"} 0"));
    assert!(metrics.contains(
        "nmem_edge_sync_stage_duration_seconds{stage=\"disabled\",outcome=\"success\"} 0.000"
    ));
    assert!(metrics.contains("nmem_edge_sync_batch_items{state=\"in_flight\"} 0"));
    assert!(metrics.contains("nmem_edge_sync_export_attempts_total{outcome=\"attempted\"} 0"));
    assert!(metrics.contains("nmem_edge_sync_export_attempts_total{outcome=\"succeeded\"} 0"));
    assert!(metrics.contains("nmem_edge_sync_export_attempts_total{outcome=\"failed\"} 0"));
    assert!(metrics.contains("nmem_edge_sync_export_state{state=\"idle\"} 1"));
    assert!(metrics.contains("nmem_edge_sync_triggers_total{trigger=\"repair\"} 0"));
    assert!(metrics.contains("nmem_edge_sync_event_stream_state{state=\"disabled\"} 1"));
    assert!(metrics.contains("nmem_edge_sync_events_total{outcome=\"accepted\"} 0"));
    assert!(metrics.contains("nmem_edge_sync_compatibility_state{state=\"unknown\"} 1"));
    assert!(metrics
        .contains("nmem_edge_sync_direction_state{direction=\"push\",state=\"unchecked\"} 1"));
    assert!(
        metrics.contains("nmem_edge_sync_exports_total{purpose=\"initial\",outcome=\"success\"} 0")
    );
    assert!(metrics.contains(
        "nmem_edge_sync_remote_effects_total{operation_class=\"exact\",outcome=\"applied\"} 0"
    ));
    assert!(metrics.contains("nmem_edge_sync_export_bytes{kind=\"compressed\"} 0"));
    assert!(metrics.contains("nmem_edge_sync_snapshot_objects 0"));
    assert!(metrics.contains("nmem_edge_sync_parse_duration_seconds 0.000"));
    assert!(metrics.contains("nmem_edge_process_peak_resident_memory_bytes "));
    assert!(!metrics.contains(secret));
    assert!(!metrics.contains("private-request-id"));
}

#[tokio::test]
async fn health_is_live_but_production_handler_is_not_ready() {
    let app = service(
        EdgeConfig::default(),
        CredentialStore::default(),
        Arc::new(UnavailableToolHandler),
    )
    .router();
    let health = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);
    assert_eq!(json_body(health).await["status"], "ok");

    let ready = app
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(json_body(ready).await["ready"], false);
}

#[tokio::test]
async fn readiness_binds_complete_replica_to_the_configured_remote_identity() {
    let temp = tempdir().unwrap();
    let state_root = temp.path().join("state");
    let store = Store::open(&state_root).unwrap();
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
    drop(store);

    let wrong_identity = McpService::production(EdgeConfig {
        state_root: state_root.clone(),
        remote_identity: Some("remote-secondary".to_string()),
        ..EdgeConfig::default()
    })
    .unwrap()
    .router();
    let ready = wrong_identity
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(json_body(ready).await["reason"], "replica_uninitialized");

    let matching_identity = McpService::production(EdgeConfig {
        state_root,
        remote_identity: Some("remote-primary".to_string()),
        ..EdgeConfig::default()
    })
    .unwrap()
    .router();
    let ready = matching_identity
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::OK);
    assert_eq!(json_body(ready).await["ready"], true);
}

#[tokio::test]
async fn production_service_reports_readiness_and_store_phase_metrics() {
    let temp = tempdir().unwrap();
    let state_root = temp.path().join("state");
    drop(Store::open(&state_root).unwrap());
    Connection::open(state_root.join("store.sqlite3"))
        .unwrap()
        .execute(
            "INSERT INTO import_snapshots(
                snapshot_digest, remote_identity, snapshot_id, checkpoint, complete,
                manifest_json, entry_manifest_json, imported_generation, imported_at_unix_ms
             ) VALUES(?1, 'remote-test', 'incomplete-snapshot', NULL, 0, '{}', '{}', 0, 0)",
            ["0000000000000000000000000000000000000000000000000000000000000000"],
        )
        .unwrap();
    let config = EdgeConfig {
        state_root: state_root.clone(),
        ..EdgeConfig::default()
    };
    let app = McpService::production(config).unwrap().router();
    let ready = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);
    let ready = json_body(ready).await;
    assert_eq!(ready["ready"], false);
    assert_eq!(ready["reason"], "replica_uninitialized");
    assert_eq!(ready["local"]["available"], true);
    assert_eq!(ready["local"]["store_available"], true);
    assert_eq!(ready["local"]["integrity_verified"], true);
    assert_eq!(ready["local"]["replica_initialized"], false);
    assert_eq!(ready["provider"]["configured"], false);
    assert_eq!(ready["transports"]["tailscale"], "disabled");
    assert_eq!(ready["transports"]["cloudflare"], "disabled");

    let status = app
        .clone()
        .oneshot(status_request("/debug/sync", LOOPBACK, None))
        .await
        .unwrap();
    assert_eq!(status.status(), StatusCode::OK);
    let status = json_body(status).await;
    let dimensions = &status["capability_passport"]["dimensions"];
    assert_eq!(dimensions["local_write"]["status"], "ready");
    assert_eq!(dimensions["retrieval"]["status"], "degraded");
    assert_eq!(dimensions["retrieval"]["initialized"], false);
    assert_eq!(dimensions["retrieval"]["complete"], false);
    assert_eq!(
        dimensions["retrieval"]["next_safe_action"],
        "initialize_replica"
    );
    assert_eq!(dimensions["session_recovery"]["status"], "ready");
    assert_eq!(dimensions["provider_tools"]["status"], "disabled");
    assert_eq!(dimensions["remote_convergence"]["status"], "disabled");
    assert_eq!(dimensions["space_profile_authority"]["status"], "degraded");
    assert_eq!(dimensions["conflicts"]["status"], "ready");

    let session = open_session(&app, "/mcp", LOOPBACK, None).await;
    initialized(&app, "/mcp", LOOPBACK, &session, None).await;
    for (id, name, arguments) in [
        (
            10,
            "memory_add",
            json!({
                "id": "metrics-memory",
                "content": "metric phase canary",
                "unit_type": "fact"
            }),
        ),
        (11, "memory_search", json!({"query": "phase canary"})),
    ] {
        let response = app
            .clone()
            .oneshot(request(
                "POST",
                "/mcp",
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "tools/call",
                    "params": {"name": name, "arguments": arguments}
                }),
                LOOPBACK,
                Some(&session),
                None,
                "application/json",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
    Connection::open(state_root.join("store.sqlite3"))
        .unwrap()
        .execute(
            "INSERT INTO conflicts(
	                conflict_id, edge_id, conflict_generation, base_digest,
	                state, created_at_unix_ms, snapshot_id
	             ) VALUES('conflict-superseded-metrics', 'metrics-memory', 1, NULL,
	                'superseded', 12, 'old-snapshot')",
            [],
        )
        .unwrap();

    let metrics = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let metrics = String::from_utf8(body(metrics).await).unwrap();
    assert!(metrics.contains("nmem_edge_store_objects 1"));
    assert!(metrics.contains("nmem_edge_store_outbox_pending 1"));
    assert!(metrics.contains("nmem_edge_store_unresolved_conflicts 0"));
    assert!(metrics.contains("nmem_edge_store_index_lag_generations 0"));
    assert!(metrics.contains("nmem_edge_store_index_missing_objects 0"));
    assert!(metrics.contains("nmem_edge_store_index_stale_entries 0"));
    assert!(metrics.contains("nmem_edge_store_integrity_verified 1"));
    assert!(metrics.contains("nmem_edge_store_database_bytes{file=\"freelist\"} "));
    assert!(metrics.contains("nmem_edge_sync_retained_records{kind=\"snapshot\"} "));
    assert!(metrics.contains("nmem_edge_endpoint_available{endpoint=\"mcp\"} 1"));
    assert!(metrics.contains("nmem_edge_endpoint_available{endpoint=\"readyz\"} 0"));
    assert!(metrics.contains("nmem_edge_provider_configured 0"));
    assert!(metrics.contains("nmem_edge_store_available 1"));
    assert!(metrics.contains("nmem_edge_process_resident_memory_bytes "));
    assert!(
        metrics.contains("nmem_edge_transport_state{transport=\"tailscale\",state=\"disabled\"} 1")
    );
    assert!(metrics.contains(
        "nmem_edge_store_phase_duration_seconds_count{phase=\"local_commit\",outcome=\"success\"} 1"
    ));
    assert!(metrics.contains(
        "nmem_edge_store_phase_duration_seconds_count{phase=\"memory_search\",outcome=\"success\"} 1"
    ));
    for phase in ["blocking_queue", "blocking_execution"] {
        let prefix = format!(
            "nmem_edge_store_phase_duration_seconds_count{{phase=\"{phase}\",outcome=\"success\"}} "
        );
        let count = metrics
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .unwrap()
            .parse::<u64>()
            .unwrap();
        assert!(count > 0, "{phase} metric did not observe store work");
    }
    assert_eq!(
        metrics
            .lines()
            .filter(|line| line.starts_with("nmem_edge_mcp_tool_schema_compatible{"))
            .count(),
        63
    );
    assert_eq!(
        metrics
            .lines()
            .filter(|line| line.starts_with("nmem_edge_reconciliation_runs{"))
            .count(),
        16
    );
    assert!(!metrics.contains("metric phase canary"));

    let connection = Connection::open(state_root.join("store.sqlite3")).unwrap();
    connection.execute("DELETE FROM object_search", []).unwrap();
    connection
        .execute(
            "INSERT INTO sync_runs(
                run_id, remote_identity, state, fencing_generation,
                created_at_unix_ms, updated_at_unix_ms
             ) VALUES('future-state-run', 'remote-test', 'future_state', 1, 0, 0)",
            [],
        )
        .unwrap();
    let metrics = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let metrics = String::from_utf8(body(metrics).await).unwrap();
    assert!(metrics.contains("nmem_edge_store_index_missing_objects 1"));
    assert!(metrics.contains("nmem_edge_store_index_lag_generations 1"));
    assert!(metrics.contains("nmem_edge_reconciliation_runs{state=\"unknown\"} 1"));
    assert!(metrics.contains("nmem_edge_store_integrity_verified 1"));
}
