use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use nmem_edge::config::EdgeConfig;
use nmem_edge::mcp::{ToolContext, ToolHandler};
use nmem_edge::store::Store;
use nmem_edge::sync::compatibility::classify_pinned_tools_contract;
use nmem_edge::sync::state::{SnapshotObject, VerifiedSnapshot};
use nmem_edge::sync::transport::{CircuitConfig, TransportKind, TransportPool};
use nmem_edge::sync::{
    EffectResult, Reconciler, RemoteEffect, RemoteError, RemoteReplica, RemoteSession,
};
use nmem_edge::tools::{OwnerGateway, ToolRegistry};
use serde_json::{json, Value};
use tempfile::TempDir;

#[derive(Default)]
struct Owner {
    status: AtomicU16,
    calls: Mutex<Vec<Value>>,
    exports: AtomicUsize,
    writes: AtomicUsize,
    initializations: AtomicUsize,
    slow_write: AtomicUsize,
    slow_read: AtomicUsize,
    domain_error: AtomicUsize,
    preparation_delay_ms: AtomicUsize,
    incremental_fixture: AtomicUsize,
    optional_guards: AtomicUsize,
    missing_library: AtomicUsize,
    current_contract: AtomicUsize,
    drift_artifact: AtomicUsize,
    missing_artifact: AtomicUsize,
    memories: Mutex<BTreeMap<String, Value>>,
    creation_pages: Mutex<BTreeMap<String, Value>>,
    creation_requests: Mutex<Vec<BTreeMap<String, String>>>,
    file_stats: Mutex<BTreeMap<String, Value>>,
    timeline_pages: Mutex<BTreeMap<String, Value>>,
}

async fn mcp(
    State(owner): State<Arc<Owner>>,
    headers: HeaderMap,
    Json(rpc): Json<Value>,
) -> Response {
    assert_eq!(headers["x-nmem-api-key"], "test-secret");
    assert!(!headers
        .keys()
        .any(|key| key.as_str().starts_with("x-nmem-space")));
    let status = owner.status.load(Ordering::Relaxed);
    if status != 0 {
        return StatusCode::from_u16(status).unwrap().into_response();
    }
    if rpc["method"] == "initialize" {
        owner.initializations.fetch_add(1, Ordering::Relaxed);
    }
    if rpc["method"] != "tools/call" || rpc["params"]["name"] == "read_context_bundle" {
        tokio::time::sleep(Duration::from_millis(
            owner.preparation_delay_ms.load(Ordering::Relaxed) as u64,
        ))
        .await;
    }
    let result = match rpc["method"].as_str().unwrap() {
        "initialize" => return (
            [("mcp-session-id", "owner-test")],
            Json(json!({"jsonrpc":"2.0", "id":rpc["id"], "result":{
                "protocolVersion":"2024-11-05", "serverInfo":{"name":"owner", "version":"0.10.116"},
                "capabilities":{}
            }})),
        )
            .into_response(),
        "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
        "tools/list" => {
            let mut tools: Value =
                serde_json::from_slice(if owner.current_contract.load(Ordering::Relaxed) != 0 {
                    nmem_edge::contract::OWNER_TOOLS_FIXTURE
                } else {
                    nmem_edge::contract::PINNED_TOOLS_FIXTURE
                })
                .unwrap();
            if owner.drift_artifact.load(Ordering::Relaxed) != 0 {
                let tool = tools["tools"]
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|tool| tool["name"] == "artifact_add")
                    .unwrap();
                tool["annotations"]["readOnlyHint"] = json!(true);
            }
            if owner.missing_artifact.load(Ordering::Relaxed) != 0 {
                tools["tools"].as_array_mut().unwrap().retain(|tool| {
                    tool["name"] != "artifact_add" && tool["name"] != "artifact_read"
                });
            }
            if owner.optional_guards.load(Ordering::Relaxed) != 0 {
                let update = tools["tools"]
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|tool| tool["name"] == "memory_update")
                    .unwrap();
                update["inputSchema"]["properties"]["expected_revision"] = json!({
                    "anyOf":[{"type":"string","pattern":"^memory-state-v1:[0-9a-f]{64}$"},
                        {"type":"null"}], "default":null
                });
            }
            if owner.missing_library.load(Ordering::Relaxed) != 0 {
                tools["tools"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|tool| tool["name"] != "library_add");
            }
            tools
        }
        "tools/call" => {
            let name = rpc["params"]["name"].as_str().unwrap();
            if name == "read_context_bundle" {
                json!({"content":[{"type":"text","text":json!({"active_space":{
                    "primary_space_id":"default","search_space_ids":["default"],"is_global":false
                }}).to_string()}],"isError":false})
            } else {
                owner.calls.lock().unwrap().push(rpc["params"].clone());
                if name == "memory_add" {
                    owner.writes.fetch_add(1, Ordering::Relaxed);
                    if owner.slow_write.load(Ordering::Relaxed) != 0 {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                } else if owner.slow_read.load(Ordering::Relaxed) != 0 {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                if owner.incremental_fixture.load(Ordering::Relaxed) != 0 {
                    let args = &rpc["params"]["arguments"];
                    let payload = match name {
                        "memory_add" => {
                            let id = args["id"].as_str().unwrap_or("fresh-memory");
                            let memory = json!({
                                "id":id,"content":args["content"],"title":"fresh",
                                "space_id":"default","labels":["incremental"],
                                "unit_type":"learning","created_at":"2026-11-08T15:30:00Z",
                                "event_start":args["event_start"],"is_latest":true
                            });
                            owner.memories.lock().unwrap().insert(id.to_owned(), memory);
                            Some(json!({"status":"success","memory_id":id}))
                        }
                        "get_memory_by_id" => owner
                            .memories
                            .lock()
                            .unwrap()
                            .get(args["memory_id"].as_str().unwrap())
                            .cloned(),
                        _ => Some(json!({})),
                    };
                    return Json(json!({"jsonrpc":"2.0","id":rpc["id"],"result":{
                        "content":[{"type":"text","text":payload.clone().unwrap_or(json!({"error":format!("Memory not found: {}", args["memory_id"].as_str().unwrap_or_default())})).to_string()}],
                        "structuredContent":payload.clone().unwrap_or(json!({"error":format!("Memory not found: {}", args["memory_id"].as_str().unwrap_or_default())})),
                        // The real owner reports an unknown ID as a successful
                        // tool result carrying a domain error payload. Only a
                        // scoped HTTP 404 proves deletion.
                        "isError": false
                    }})).into_response();
                }
                json!({
                    "content":[{"type":"text","text":"owner-result"}],
                    "isError":owner.domain_error.load(Ordering::Relaxed) != 0,
                    "_meta":{"owner-marker":"preserved"}
                })
            }
        }
        _ => unreachable!(),
    };
    Json(json!({"jsonrpc":"2.0","id":rpc["id"],"result":result})).into_response()
}

async fn creation_page(
    State(owner): State<Arc<Owner>>,
    Query(parameters): Query<BTreeMap<String, String>>,
) -> Response {
    owner
        .creation_requests
        .lock()
        .unwrap()
        .push(parameters.clone());
    let status = owner.status.load(Ordering::Relaxed);
    if status != 0 {
        return StatusCode::from_u16(status).unwrap().into_response();
    }
    let key = parameters.get("cursor").cloned().unwrap_or_default();
    let page = owner
        .creation_pages
        .lock()
        .unwrap()
        .get(&key)
        .cloned()
        .unwrap_or(json!({"paths":[],"next_cursor":null}));
    Json(page).into_response()
}

async fn timeline_page(
    State(owner): State<Arc<Owner>>,
    Query(parameters): Query<BTreeMap<String, String>>,
) -> Json<Value> {
    let key = parameters.get("offset").cloned().unwrap_or_default();
    let page = owner
        .timeline_pages
        .lock()
        .unwrap()
        .get(&key)
        .cloned()
        .unwrap_or(json!({"events":[],"has_more":false}));
    Json(page)
}

async fn file_stat(
    State(owner): State<Arc<Owner>>,
    headers: HeaderMap,
    Query(parameters): Query<BTreeMap<String, String>>,
) -> Response {
    assert_eq!(headers["x-nmem-api-key"], "test-secret");
    owner
        .file_stats
        .lock()
        .unwrap()
        .get(&parameters["path"])
        .cloned()
        .map(Json)
        .map_or_else(
            || StatusCode::NOT_FOUND.into_response(),
            IntoResponse::into_response,
        )
}

async fn memory_http(State(owner): State<Arc<Owner>>, Path(id): Path<String>) -> Response {
    let memory = owner.memories.lock().unwrap().get(&id).cloned();
    memory.map(Json).map_or_else(
        || StatusCode::NOT_FOUND.into_response(),
        IntoResponse::into_response,
    )
}

async fn export(State(owner): State<Arc<Owner>>) -> StatusCode {
    owner.exports.fetch_add(1, Ordering::Relaxed);
    StatusCode::INTERNAL_SERVER_ERROR
}

async fn checkpoint() -> Json<Value> {
    Json(json!({"success": true, "checkpointed": true}))
}

struct Rig {
    _temp: TempDir,
    task: tokio::task::JoinHandle<()>,
    owner: Arc<Owner>,
    store: Store,
    config: EdgeConfig,
}

impl Rig {
    async fn new() -> Self {
        let temp = TempDir::new().unwrap();
        let credential = temp.path().join("secret");
        std::fs::write(&credential, "test-secret").unwrap();
        std::fs::set_permissions(&credential, std::fs::Permissions::from_mode(0o600)).unwrap();
        let owner = Arc::new(Owner::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let router = Router::new()
            .route("/mcp", post(mcp))
            .route("/admin/export", post(export))
            .route("/data/checkpoint", post(checkpoint))
            .route("/data/export/download", get(export))
            .route("/fs/find", get(creation_page))
            .route("/fs/stat", get(file_stat))
            .route("/agent/feed/events", get(timeline_page))
            .route("/memories/:id", get(memory_http))
            .with_state(owner.clone());
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let store = Store::open(temp.path().join("state")).unwrap();
        let config = EdgeConfig {
            state_root: temp.path().join("state"),
            remote_identity: Some("owner".to_owned()),
            remote_tailscale_url: Some(url.clone()),
            remote_cloudflare_url: Some(url),
            remote_credential_file: Some(credential),
            remote_writes_enabled: true,
            request_timeout: Duration::from_secs(2),
            ..EdgeConfig::default()
        };
        Self {
            _temp: temp,
            task,
            owner,
            store,
            config,
        }
    }

    fn gateway(&self) -> OwnerGateway {
        OwnerGateway::new(
            &self.config,
            self.store.clone(),
            ToolRegistry::new(self.store.clone()).unwrap(),
        )
        .unwrap()
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn context() -> ToolContext {
    ToolContext {
        principal_id: "test".to_owned(),
        space_id: "default".to_owned(),
        agent_id: "nmem-edge-local".to_owned(),
        source_app: "nmem-edge".to_owned(),
        request_id: Some("test".to_owned()),
    }
}

struct SnapshotOwner {
    exports: Arc<AtomicUsize>,
}

#[async_trait]
impl RemoteReplica for SnapshotOwner {
    async fn initialize(&self, _: TransportKind) -> Result<RemoteSession, RemoteError> {
        Ok(RemoteSession {
            session_id: "snapshot-session".to_owned(),
            remote_identity: "owner".to_owned(),
            compatibility: classify_pinned_tools_contract(
                &serde_json::from_slice(nmem_edge::contract::PINNED_TOOLS_FIXTURE).unwrap(),
                "0.10.116",
            )
            .unwrap(),
        })
    }
    async fn export(&self, _: &RemoteSession, now: i64) -> Result<VerifiedSnapshot, RemoteError> {
        self.exports.fetch_add(1, Ordering::Relaxed);
        let object = SnapshotObject::new("cached-memory", Some("owner-memory".to_owned()), "default", "Memory",
            json!({"id":"owner-memory","type":"Memory","space_id":"default","content":"cached-result","unit_type":"context"})).unwrap();
        Ok(VerifiedSnapshot::new(
            "complete-backup",
            "owner",
            None,
            [
                "Community",
                "Entity",
                "Label",
                "Memory",
                "Skill",
                "Source",
                "Thread",
                "ThreadIdentity",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            BTreeMap::from([("cached-memory".to_owned(), object)]),
            now,
        )
        .unwrap())
    }
    async fn apply(
        &self,
        _: &RemoteSession,
        _: &RemoteEffect,
    ) -> Result<EffectResult, RemoteError> {
        panic!("a cache pull must never push an effect");
    }
    async fn checkpoint(&self, _: &RemoteSession) -> Result<String, RemoteError> {
        panic!("a cache pull must never checkpoint writes");
    }
}

async fn seed_backup(store: &Store) -> Arc<AtomicUsize> {
    let exports = Arc::new(AtomicUsize::new(0));
    let pool = TransportPool::new(
        "owner",
        [TransportKind::Tailscale, TransportKind::Cloudflare],
        CircuitConfig::default(),
    )
    .unwrap();
    let mut reconciler = Reconciler::new(
        store.clone(),
        SnapshotOwner {
            exports: exports.clone(),
        },
        pool,
    );
    assert!(reconciler.pull_cache_once(1_000).await.unwrap());
    assert_eq!(exports.load(Ordering::Relaxed), 1);
    assert!(store.cache_checkpoint("owner").await.unwrap().is_some());
    exports
}

#[tokio::test]
async fn healthy_owner_reads_and_writes_never_export_or_enqueue_mutations() {
    let rig = Rig::new().await;
    let gateway = rig.gateway();
    let reply = gateway
        .call(context(), "get_memory_by_id", json!({"memory_id":"remote"}))
        .await
        .unwrap();
    assert_eq!(reply["content"][0]["text"], "owner-result");
    assert_eq!(reply["_meta"]["owner-marker"], "preserved");
    assert_eq!(reply["_meta"]["nmem-edge"]["execution_source"], "owner");
    gateway
        .call(
            context(),
            "memory_add",
            json!({"content":"authored","write_intent":{"version":1,"kind":"authored"}}),
        )
        .await
        .unwrap();
    assert_eq!(
        rig.owner.calls.lock().unwrap()[1]["arguments"]["space_id"],
        "default"
    );
    assert!(rig.owner.calls.lock().unwrap()[1]["arguments"]
        .get("agent_id")
        .is_none());
    gateway
        .call(
            context(),
            "memory_add",
            json!({
                "content":"source assessment belongs on the owner",
                "write_intent":{"version":1,"kind":"source_derived","assessment":"source_support",
                    "source":{"kind":"thread","thread_id":"thread","message_ids":["message"]}}
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        rig.owner.calls.lock().unwrap()[2]["arguments"]["write_intent"]["kind"],
        "source_derived"
    );
    assert_eq!(rig.store.counts().await.unwrap().outbox_pending, 0);
    assert_eq!(rig.store.counts().await.unwrap().operations, 0);
    assert_eq!(rig.owner.exports.load(Ordering::Relaxed), 0);
}

#[path = "gateway/incremental.rs"]
mod incremental_cases;

#[path = "gateway/owner_alignment.rs"]
mod owner_alignment;

#[path = "gateway/health.rs"]
mod health;

#[tokio::test]
async fn optional_owner_update_guard_does_not_block_unrelated_memory_capture() {
    let rig = Rig::new().await;
    rig.owner.optional_guards.store(1, Ordering::Relaxed);
    let result = rig
        .gateway()
        .call(context(), "memory_add", json!({"content":"authored"}))
        .await
        .unwrap();
    assert_eq!(result["_meta"]["nmem-edge"]["execution_source"], "owner");
    assert_eq!(rig.owner.writes.load(Ordering::Relaxed), 1);
    assert_eq!(rig.store.counts().await.unwrap().outbox_pending, 0);
}

#[tokio::test]
async fn removed_owner_library_tool_does_not_block_memory_capture() {
    let rig = Rig::new().await;
    rig.owner.missing_library.store(1, Ordering::Relaxed);
    let gateway = rig.gateway();
    gateway
        .call(context(), "memory_add", json!({"content":"authored"}))
        .await
        .unwrap();
    assert_eq!(rig.owner.writes.load(Ordering::Relaxed), 1);
    let error = gateway
        .call(
            context(),
            "library_add",
            json!({"filename":"test.md","content":"test"}),
        )
        .await
        .unwrap_err();
    assert!(error.message.contains("unknown tool library_add"));
    assert_eq!(rig.owner.calls.lock().unwrap().len(), 1);
    assert_eq!(rig.store.counts().await.unwrap().outbox_pending, 0);
}

#[tokio::test]
async fn responsive_owner_with_slow_handshake_is_not_mistaken_for_outage() {
    let mut rig = Rig::new().await;
    rig.config.request_timeout = Duration::from_secs(30);
    // Each control request is responsive; together the four preparation
    // round trips exceed the old five-second whole-path limit.
    rig.owner
        .preparation_delay_ms
        .store(1500, Ordering::Relaxed);
    let result = rig
        .gateway()
        .call(context(), "get_memory_by_id", json!({"memory_id":"remote"}))
        .await
        .unwrap();
    assert_eq!(result["_meta"]["nmem-edge"]["execution_source"], "owner");
    assert_eq!(result["content"][0]["text"], "owner-result");
    assert_eq!(rig.owner.calls.lock().unwrap().len(), 1);
    assert_eq!(rig.owner.exports.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn outage_reads_complete_backup_and_local_writes_commit_durably() {
    let rig = Rig::new().await;
    seed_backup(&rig.store).await;
    rig.owner.status.store(503, Ordering::Relaxed);
    let gateway = rig.gateway();
    let reply = gateway
        .call(
            context(),
            "get_memory_by_id",
            json!({"memory_id":"cached-memory"}),
        )
        .await
        .unwrap();
    assert!(reply["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("cached-result"));
    assert_eq!(
        reply["_meta"]["nmem-edge"]["fallback_mode"],
        "owner_unavailable"
    );
    let written = gateway
        .call(context(), "memory_add", json!({"content":"offline"}))
        .await
        .unwrap();
    assert_eq!(written["isError"], false);
    assert_eq!(written["_meta"]["nmem-edge"]["execution_source"], "local");
    assert_eq!(
        written["_meta"]["nmem-edge"]["fallback_mode"],
        "owner_unavailable"
    );
    assert_eq!(
        written["_meta"]["nmem-edge"]["mutation"]["local"]["state"],
        "committed"
    );
    assert_eq!(
        written["_meta"]["nmem-edge"]["mutation"]["remote"]["state"],
        "queued"
    );
    let payload: Value =
        serde_json::from_str(written["content"][0]["text"].as_str().unwrap()).unwrap();
    let memory_id = payload["memory_id"].as_str().unwrap();
    let stored = rig
        .store
        .read_object("default", memory_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.canonical["content"], "offline");
    assert_eq!(rig.store.counts().await.unwrap().outbox_pending, 1);
    assert_eq!(rig.owner.writes.load(Ordering::Relaxed), 0);
    let read_back = gateway
        .call(
            context(),
            "get_memory_by_id",
            json!({"memory_id":memory_id}),
        )
        .await
        .unwrap();
    assert!(read_back["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("offline"));
    assert!(rig
        .store
        .cache_checkpoint("different-owner")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn offline_local_write_replays_after_owner_recovers_without_export() {
    use nmem_edge::sync::worker::SyncWorker;
    let rig = Rig::new().await;
    seed_backup(&rig.store).await;
    rig.store
        .authorize_configured_remote_writes(nmem_edge::operator::PRODUCTION_TARGET, "owner", 1)
        .await
        .unwrap();
    rig.owner.status.store(503, Ordering::Relaxed);
    let (worker, _) = SyncWorker::production(&rig.config, rig.store.clone())
        .await
        .unwrap();
    let task = tokio::spawn(worker.run());
    let written = rig
        .gateway()
        .call(context(), "memory_add", json!({"content":"queued offline"}))
        .await
        .unwrap();
    assert_eq!(
        written["_meta"]["nmem-edge"]["mutation"]["remote"]["state"],
        "queued"
    );
    assert_eq!(rig.store.counts().await.unwrap().outbox_pending, 1);
    assert_eq!(rig.owner.writes.load(Ordering::Relaxed), 0);

    rig.owner.status.store(0, Ordering::Relaxed);
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if rig.store.counts().await.unwrap().outbox_pending == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("outbox should drain after owner recovery");
    assert_eq!(rig.owner.writes.load(Ordering::Relaxed), 1);
    assert_eq!(rig.owner.exports.load(Ordering::Relaxed), 0);
    assert_eq!(rig.store.counts().await.unwrap().outbox_applied, 1);
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn offline_source_derived_write_still_requires_the_owner() {
    let rig = Rig::new().await;
    rig.owner.status.store(503, Ordering::Relaxed);
    let error = rig
        .gateway()
        .call(
            context(),
            "memory_add",
            json!({
                "content":"derived",
                "write_intent":{"version":1,"kind":"source_derived","assessment":"source_support",
                    "source":{"kind":"thread","thread_id":"thread","message_ids":["message"]}}
            }),
        )
        .await
        .unwrap_err();
    assert!(error.message.contains("authoritative server assessment"));
    assert_eq!(rig.store.counts().await.unwrap().outbox_pending, 0);
    assert_eq!(rig.store.counts().await.unwrap().operations, 0);
}

#[tokio::test]
async fn cold_cache_auth_errors_and_domain_errors_do_not_become_backup_success() {
    let rig = Rig::new().await;
    rig.owner.status.store(503, Ordering::Relaxed);
    assert!(rig
        .gateway()
        .call(
            context(),
            "get_memory_by_id",
            json!({"memory_id":"cached-memory"})
        )
        .await
        .unwrap_err()
        .message
        .contains("no complete"));
    seed_backup(&rig.store).await;
    for status in [401, 403] {
        rig.owner.status.store(status, Ordering::Relaxed);
        assert!(rig
            .gateway()
            .call(
                context(),
                "get_memory_by_id",
                json!({"memory_id":"cached-memory"})
            )
            .await
            .is_err());
    }
    rig.owner.status.store(0, Ordering::Relaxed);
    rig.owner.domain_error.store(1, Ordering::Relaxed);
    let result = rig
        .gateway()
        .call(
            context(),
            "get_memory_by_id",
            json!({"memory_id":"cached-memory"}),
        )
        .await
        .unwrap();
    assert_eq!(result["isError"], true);
    assert_eq!(result["_meta"]["nmem-edge"]["execution_source"], "owner");
}

#[tokio::test]
async fn ambiguous_write_is_dispatched_once_and_never_replayed_locally() {
    let rig = Rig::new().await;
    rig.owner.slow_write.store(1, Ordering::Relaxed);
    let error = rig
        .gateway()
        .call(context(), "memory_add", json!({"content":"authored"}))
        .await
        .unwrap_err();
    assert!(error.message.contains("unknown after dispatch"));
    assert_eq!(rig.owner.writes.load(Ordering::Relaxed), 1);
    assert_eq!(rig.store.counts().await.unwrap().outbox_pending, 0);
    assert_eq!(rig.store.counts().await.unwrap().operations, 0);
}

#[tokio::test]
async fn authenticated_scope_and_command_scope_are_checked_before_dispatch() {
    let rig = Rig::new().await;
    let gateway = rig.gateway();
    let mut other = context();
    other.space_id = "other".to_owned();
    assert!(gateway
        .call(other, "get_memory_by_id", json!({"memory_id":"remote"}))
        .await
        .is_err());
    for command in [
        "rm /memories/by-id/remote.memory.md --space other",
        "cat /context/rules.md --space-id=other",
        "cat /context/rules.md --host-agent-id somebody",
    ] {
        assert!(gateway
            .call(context(), "mem_fs", json!({"command":command}))
            .await
            .is_err());
    }
    assert!(gateway
        .call(
            context(),
            "memory_add",
            json!({"content":"invalid","space_id":"other"})
        )
        .await
        .is_err());
    assert!(rig.owner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn complete_pull_checkpoint_survives_restart_without_changing_owner_binding() {
    let temp = TempDir::new().unwrap();
    let state_root = temp.path().join("state");
    let before = {
        let store = Store::open(&state_root).unwrap();
        seed_backup(&store).await;
        store.cache_checkpoint("owner").await.unwrap().unwrap()
    };
    let reopened = Store::open(&state_root).unwrap();
    let after = reopened.cache_checkpoint("owner").await.unwrap().unwrap();
    assert_eq!(before.completed_at_unix_ms, after.completed_at_unix_ms);
    assert_eq!(before.snapshot_digest, after.snapshot_digest);
    assert!(reopened.cache_checkpoint("other").await.unwrap().is_none());
}

#[tokio::test]
async fn healthy_alternate_is_used_before_backup_without_exporting() {
    let mut rig = Rig::new().await;
    seed_backup(&rig.store).await;
    let alternate = Rig::new().await;
    rig.config.remote_cloudflare_url = alternate.config.remote_cloudflare_url.clone();
    alternate.owner.status.store(503, Ordering::Relaxed);
    let gateway = rig.gateway();
    gateway
        .call(context(), "get_memory_by_id", json!({"memory_id":"remote"}))
        .await
        .unwrap();
    assert_eq!(rig.owner.calls.lock().unwrap().len(), 1);
    rig.owner.status.store(503, Ordering::Relaxed);
    alternate.owner.status.store(0, Ordering::Relaxed);
    let result = gateway
        .call(
            context(),
            "get_memory_by_id",
            json!({"memory_id":"cached-memory"}),
        )
        .await
        .unwrap();
    assert_eq!(result["content"][0]["text"], "owner-result");
    assert_eq!(result["_meta"]["nmem-edge"]["execution_source"], "owner");
    assert_eq!(alternate.owner.calls.lock().unwrap().len(), 1);
    assert_eq!(rig.owner.exports.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn cold_write_uses_ready_alternate_before_short_client_deadline() {
    let tailscale = Rig::new().await;
    tailscale
        .owner
        .preparation_delay_ms
        .store(60_000, Ordering::Relaxed);
    let mut cloudflare = Rig::new().await;
    cloudflare.config.remote_tailscale_url = tailscale.config.remote_tailscale_url.clone();
    cloudflare.config.request_timeout = Duration::from_secs(12);
    let gateway = cloudflare.gateway();
    let client_deadline = Duration::from_secs(2);

    for content in ["cold client write", "warm client write"] {
        let result = tokio::time::timeout(
            client_deadline,
            gateway.call(context(), "memory_add", json!({"content":content})),
        )
        .await
        .expect("client deadline should not be spent on a stalled transport")
        .unwrap();
        assert_eq!(result["_meta"]["nmem-edge"]["execution_source"], "owner");
        assert_eq!(result["content"][0]["text"], "owner-result");
    }
    assert_eq!(tailscale.owner.writes.load(Ordering::Relaxed), 0);
    assert!(tailscale.owner.initializations.load(Ordering::Relaxed) <= 1);
    assert_eq!(cloudflare.owner.initializations.load(Ordering::Relaxed), 1);
    assert_eq!(cloudflare.owner.writes.load(Ordering::Relaxed), 2);
    assert_eq!(cloudflare.store.counts().await.unwrap().outbox_pending, 0);
}

#[tokio::test]
async fn stalled_owner_reads_leave_time_to_answer_from_backup() {
    let rig = Rig::new().await;
    seed_backup(&rig.store).await;
    rig.owner.slow_read.store(1, Ordering::Relaxed);
    let started = tokio::time::Instant::now();
    let result = rig
        .gateway()
        .call(
            context(),
            "get_memory_by_id",
            json!({"memory_id":"cached-memory"}),
        )
        .await
        .unwrap();
    assert_eq!(
        result["_meta"]["nmem-edge"]["fallback_mode"],
        "owner_unavailable"
    );
    assert!(started.elapsed() < rig.config.request_timeout);
}

#[tokio::test]
async fn legacy_object_references_are_rebound_without_rewriting_authored_text() {
    let rig = Rig::new().await;
    seed_backup(&rig.store).await;
    rig.gateway()
        .call(
            context(),
            "memory_add",
            json!({
                "id":"cached-memory","content":"cached-memory","title":"cached-memory"
            }),
        )
        .await
        .unwrap();
    let calls = rig.owner.calls.lock().unwrap();
    assert_eq!(calls[0]["arguments"]["id"], "owner-memory");
    assert_eq!(calls[0]["arguments"]["content"], "cached-memory");
    assert_eq!(calls[0]["arguments"]["title"], "cached-memory");
}
