//! End-to-end coverage for the ostore delta lane: a fake object store serves a
//! base archive and one delta pack, the lane applies both into a real `Store`,
//! and the notification endpoint is exercised through the MCP router.

use std::collections::BTreeMap;
use std::io::Write;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, Request, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use flate2::write::GzEncoder;
use flate2::Compression;
use nmem_edge::auth::{Authenticator, CredentialStore, Principal};
use nmem_edge::config::EdgeConfig;
use nmem_edge::mcp::{McpService, UnavailableToolHandler};
use nmem_edge::store::Store;
use nmem_edge::sync::ostore::{OstoreClient, OstoreLane, OstoreSettings};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tower::ServiceExt;

const IDENTITY: &str = "fixture-owner";
const NOTIFY_TOKEN: &str = "notify-fixture-token";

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

#[derive(Default)]
struct FakeStore {
    listings: BTreeMap<String, Vec<Value>>,
    files: BTreeMap<String, Vec<u8>>,
    hits: Mutex<Vec<String>>,
}

async fn fake_list(
    State(state): State<Arc<FakeStore>>,
    Query(query): Query<BTreeMap<String, String>>,
) -> Json<Value> {
    let path = query.get("path").cloned().unwrap_or_default();
    state.hits.lock().unwrap().push(format!("list:{path}"));
    let entries = state.listings.get(&path).cloned().unwrap_or_default();
    Json(json!({"entries": entries, "has_more": false, "total_count": entries.len()}))
}

async fn fake_file(
    State(state): State<Arc<FakeStore>>,
    AxumPath(path): AxumPath<String>,
) -> Result<Vec<u8>, StatusCode> {
    state.hits.lock().unwrap().push(format!("get:{path}"));
    state.files.get(&path).cloned().ok_or(StatusCode::NOT_FOUND)
}

async fn serve(state: Arc<FakeStore>) -> SocketAddr {
    let app = Router::new()
        .route("/api/list", get(fake_list))
        .route("/api/files/*path", get(fake_file))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    address
}

fn dir_entry(path: &str) -> Value {
    json!({"path": path, "name": path.rsplit('/').next().unwrap_or(path),
           "type": "dir", "size": 0, "item_count": 1})
}

fn file_entry(path: &str, size: usize) -> Value {
    json!({"path": path, "name": path.rsplit('/').next().unwrap_or(path),
           "type": "file", "size": size})
}

fn base_archive() -> Vec<u8> {
    let mut buffer = std::io::Cursor::new(Vec::new());
    {
        use zip::write::SimpleFileOptions;
        let mut zip = zip::ZipWriter::new(&mut buffer);
        let options =
            SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
        let manifest = json!({
            "format": "nowledge-mem-export",
            "format_version": 3,
            "snapshot_id": "fixture-base",
            "complete": false
        });
        zip.start_file("manifest.json", options).unwrap();
        zip.write_all(serde_json::to_string(&manifest).unwrap().as_bytes())
            .unwrap();
        zip.start_file("nodes/Memory.jsonl", options).unwrap();
        zip.write_all(
            format!(
                "{}\n",
                json!({"id": "m1", "space_id": "default", "title": "first",
                       "content": "original body", "labels": ["alpha"],
                       "recorded_at": "2026-12-05T09:00:00Z"})
            )
            .as_bytes(),
        )
        .unwrap();
        zip.finish().unwrap();
    }
    buffer.into_inner()
}

fn delta_pack() -> Vec<u8> {
    let line = json!({
        "f": "nodes/Memory.jsonl",
        "k": "m1",
        "l": [json!({"id": "m1", "space_id": "default", "title": "first",
                     "content": "delta body", "labels": ["beta"],
                     "recorded_at": "2026-12-05T10:00:00Z"}).to_string()]
    });
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(format!("{line}\n").as_bytes()).unwrap();
    encoder.finish().unwrap()
}

fn settings(address: SocketAddr) -> OstoreSettings {
    OstoreSettings {
        base_url: format!("http://{address}"),
        prefix: "nmem/v3".to_string(),
        token: "fixture-token".to_string(),
        poll_interval: Duration::from_secs(300),
        request_timeout: Duration::from_secs(10),
    }
}

async fn store() -> (TempDir, Store) {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    (temp, store)
}

async fn objects(store: &Store) -> u64 {
    store.ostore_cursor().await.unwrap().objects
}

#[tokio::test]
async fn bootstrap_then_apply_delta_updates_the_replica() {
    let (_temp, store) = store().await;
    let base = base_archive();
    let pack = delta_pack();
    let mut listings = BTreeMap::new();
    listings.insert(
        "nmem/v3/base".to_string(),
        vec![dir_entry("nmem/v3/base/20261205-090000")],
    );
    listings.insert(
        "nmem/v3/base/20261205-090000".to_string(),
        vec![
            file_entry("nmem/v3/base/20261205-090000/meta.json", 120),
            file_entry(
                "nmem/v3/base/20261205-090000/nmem-export-20261205-090000.zip",
                base.len(),
            ),
        ],
    );
    listings.insert(
        "nmem/v3/delta".to_string(),
        vec![
            dir_entry("nmem/v3/delta/20261205-100000"),
            dir_entry("nmem/v3/delta/20261205-110000"),
        ],
    );
    listings.insert(
        "nmem/v3/delta/20261205-100000".to_string(),
        vec![file_entry(
            "nmem/v3/delta/20261205-100000/records.jsonl.gz",
            pack.len(),
        )],
    );
    listings.insert(
        "nmem/v3/delta/20261205-110000".to_string(),
        vec![file_entry("nmem/v3/delta/20261205-110000/meta.json", 40)],
    );
    let mut files = BTreeMap::new();
    files.insert(
        "nmem/v3/base/20261205-090000/meta.json".to_string(),
        serde_json::to_vec(&json!({
            "export_zip": "nmem-export-20261205-090000.zip",
            "zip_sha256": hex(&Sha256::digest(&base))
        }))
        .unwrap(),
    );
    files.insert(
        "nmem/v3/base/20261205-090000/nmem-export-20261205-090000.zip".to_string(),
        base.clone(),
    );
    files.insert(
        "nmem/v3/delta/20261205-100000/records.jsonl.gz".to_string(),
        pack.clone(),
    );
    files.insert(
        "nmem/v3/delta/20261205-110000/meta.json".to_string(),
        br#"{"records_upserted":0}"#.to_vec(),
    );
    let fake = Arc::new(FakeStore {
        listings,
        files,
        hits: Mutex::new(Vec::new()),
    });
    let address = serve(fake).await;
    let lane = OstoreLane::new(
        OstoreClient::new(settings(address)).unwrap(),
        store.clone(),
        IDENTITY,
        Some(NOTIFY_TOKEN.to_string()),
    );

    let report = lane.tick().await.unwrap();
    assert_eq!(report.bootstrap.as_deref(), Some("20261205-090000"));
    assert_eq!(report.packs, vec!["20261205-100000", "20261205-110000"]);
    assert!(report.bytes > 0);
    assert_eq!(objects(&store).await, 1, "base import created the row");

    let checkpoint = store.ostore_cursor().await.unwrap();
    assert_eq!(checkpoint.cursor.as_deref(), Some("20261205-110000"));
    assert_eq!(checkpoint.base.as_deref(), Some("20261205-090000"));
    assert!(
        memory_body(&store).contains("delta body"),
        "delta must update the row"
    );
    assert!(!memory_body(&store).contains("original body"));

    // Second tick: nothing new, nothing re-applied.
    let report = lane.tick().await.unwrap();
    assert!(report.packs.is_empty());
    assert!(!report.outcome.changed());
    assert_eq!(
        store.ostore_cursor().await.unwrap().cursor.as_deref(),
        Some("20261205-110000")
    );
}

#[tokio::test]
async fn notify_endpoint_requires_the_configured_token() {
    let (_temp, store) = store().await;
    let fake = Arc::new(FakeStore::default());
    let address = serve(fake).await;
    let lane = OstoreLane::new(
        OstoreClient::new(settings(address)).unwrap(),
        store,
        IDENTITY,
        Some(NOTIFY_TOKEN.to_string()),
    );
    let handle = lane.handle();
    let service = McpService::new(
        EdgeConfig::default(),
        Authenticator::new(principal("local", "default"), CredentialStore::default()),
        Arc::new(UnavailableToolHandler),
    )
    .unwrap()
    .with_ostore(handle.clone());
    let app = service.router();

    let call = |token: Option<&str>| {
        let mut builder = Request::builder()
            .method("POST")
            .uri("/internal/ostore/notify");
        if let Some(token) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        app.clone().oneshot(builder.body(Body::empty()).unwrap())
    };

    assert_eq!(
        call(Some(NOTIFY_TOKEN)).await.unwrap().status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(
        call(Some("wrong")).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(call(None).await.unwrap().status(), StatusCode::UNAUTHORIZED);
    assert_eq!(handle.snapshot().notifications, 1);
}

#[tokio::test]
async fn notify_endpoint_is_hidden_without_a_token() {
    let (_temp, store) = store().await;
    let fake = Arc::new(FakeStore::default());
    let address = serve(fake).await;
    let lane = OstoreLane::new(
        OstoreClient::new(settings(address)).unwrap(),
        store,
        IDENTITY,
        None,
    );
    let service = McpService::new(
        EdgeConfig::default(),
        Authenticator::new(principal("local", "default"), CredentialStore::default()),
        Arc::new(UnavailableToolHandler),
    )
    .unwrap()
    .with_ostore(lane.handle());
    let response = service
        .router()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/ostore/notify")
                .header(header::AUTHORIZATION, format!("Bearer {NOTIFY_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn memory_body(store: &Store) -> String {
    let connection = rusqlite::Connection::open(store.database_path()).unwrap();
    connection
        .query_row(
            "SELECT canonical_json FROM canonical_objects WHERE object_type = 'Memory'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap_or_default()
}
