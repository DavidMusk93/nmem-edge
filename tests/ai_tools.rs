use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use nmem_edge::config::EdgeConfig;
use nmem_edge::contract::sha256_hex;
use nmem_edge::mcp::{ToolContext, ToolHandler};
use nmem_edge::store::{
    DomainMutationRequest, MutationEffect, MutationFault, ObjectQuery, ObjectWrite, OperationState,
    Store,
};
use nmem_edge::tools::{AiError, AiProvider, AiRequest, OpenAiProvider, ToolRegistry};
use rusqlite::Connection;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::Notify;

struct StubProvider {
    fail: bool,
}

#[async_trait]
impl AiProvider for StubProvider {
    async fn infer(&self, request: AiRequest) -> Result<Value, AiError> {
        if self.fail {
            return Err(AiError::Timeout);
        }
        match request.operation.as_str() {
            "memory_add" => {
                let candidate = request
                    .input
                    .pointer("/candidates/0/memory_id")
                    .and_then(Value::as_str);
                Ok(json!({
                    "duplicate_memory_ids": candidate.into_iter().collect::<Vec<_>>(),
                    "evolution_suggestions": candidate
                        .map(|memory_id| vec![json!({
                            "memory_id": memory_id,
                            "relation": "enriches"
                        })])
                        .unwrap_or_default(),
                    "unit_type": "learning"
                }))
            }
            "memory_relation_suggest" => Ok(json!({
                "confidence": 0.9,
                "reason": "shared offline behavior",
                "relation_type": "supports"
            })),
            "create_skill" => Ok(json!({
                "content": "# Offline Skill\n\n1. Verify local state.\n2. Report evidence."
            })),
            "trigger_memory_catchup" => Ok(json!({
                "content": "# Working Memory\n\nOffline catch-up completed."
            })),
            other => Err(AiError::Malformed(format!("unexpected operation {other}"))),
        }
    }
}

struct MalformedProvider;

#[async_trait]
impl AiProvider for MalformedProvider {
    async fn infer(&self, _request: AiRequest) -> Result<Value, AiError> {
        Ok(json!({}))
    }
}

struct HallucinatingProvider;

#[async_trait]
impl AiProvider for HallucinatingProvider {
    async fn infer(&self, _request: AiRequest) -> Result<Value, AiError> {
        Ok(json!({
            "duplicate_memory_ids": ["not-a-candidate"],
            "unit_type": "learning"
        }))
    }
}

struct BlockingProvider {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

struct RefreshingProvider {
    calls: AtomicUsize,
    started: Arc<Notify>,
    release: Arc<Notify>,
}

struct CandidateRefreshingProvider {
    calls: Arc<AtomicUsize>,
    started: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl AiProvider for CandidateRefreshingProvider {
    async fn infer(&self, request: AiRequest) -> Result<Value, AiError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.started.notify_one();
            self.release.notified().await;
        }
        let candidate = request
            .input
            .pointer("/candidates/0/memory_id")
            .and_then(Value::as_str);
        Ok(json!({
            "duplicate_memory_ids": candidate.into_iter().collect::<Vec<_>>(),
            "unit_type": "learning"
        }))
    }
}

#[async_trait]
impl AiProvider for RefreshingProvider {
    async fn infer(&self, request: AiRequest) -> Result<Value, AiError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.started.notify_one();
            self.release.notified().await;
        }
        let content = request.input["content"].as_str().unwrap_or_default();
        Ok(json!({
            "unit_type": if content.contains("revised") {
                "decision"
            } else {
                "procedure"
            }
        }))
    }
}

#[async_trait]
impl AiProvider for BlockingProvider {
    async fn infer(&self, request: AiRequest) -> Result<Value, AiError> {
        if request.operation != "memory_add" {
            return Err(AiError::Malformed(format!(
                "unexpected operation {}",
                request.operation
            )));
        }
        self.started.notify_one();
        self.release.notified().await;
        Ok(json!({"unit_type": "procedure"}))
    }
}

fn context() -> ToolContext {
    ToolContext {
        principal_id: "fixture-principal".to_string(),
        space_id: "fixture-space".to_string(),
        agent_id: "fixture-agent".to_string(),
        source_app: "test".to_string(),
        request_id: None,
    }
}

fn tool_text(result: &Value) -> Value {
    serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap()
}

async fn read_memory_until_status(
    registry: &ToolRegistry,
    memory_id: &str,
    expected_status: &str,
) -> Value {
    for _ in 0..100 {
        let memory = registry
            .call(
                context(),
                "get_memory_by_id",
                json!({"memory_id": memory_id}),
            )
            .await
            .unwrap();
        let memory = tool_text(&memory);
        if memory["classification"]["status"] == expected_status {
            return memory;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("memory classification did not complete");
}

async fn read_memory_until_classified(registry: &ToolRegistry, memory_id: &str) -> Value {
    read_memory_until_status(registry, memory_id, "suggested").await
}

#[tokio::test]
async fn inference_before_commit_and_commit_then_enrich_obey_failure_boundaries() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let registry =
        ToolRegistry::with_provider(store.clone(), Arc::new(StubProvider { fail: false })).unwrap();

    let memory = registry
        .call(
            context(),
            "memory_add",
            json!({"id": "ai-memory", "content": "classify this locally"}),
        )
        .await
        .unwrap();
    let memory = tool_text(&memory);
    assert_eq!(memory["memory_id"], "ai-memory");
    assert_eq!(memory["classification"]["status"], "pending");
    let stored = store
        .read_object("fixture-space", "ai-memory")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.canonical["unit_type"], "context");
    let classified = read_memory_until_classified(&registry, "ai-memory").await;
    assert_eq!(classified["unit_type"], "context");
    assert_eq!(
        classified["classification"]["suggested_unit_type"],
        "learning"
    );
    assert_eq!(classified["classification"]["provider"], "edge");
    registry
        .call(
            context(),
            "memory_update",
            json!({"memory_id": "ai-memory", "unit_type": "learning"}),
        )
        .await
        .unwrap();
    let confirmed = read_memory_until_status(&registry, "ai-memory", "confirmed").await;
    assert_eq!(confirmed["unit_type"], "learning");
    assert_eq!(confirmed["classification"]["provider"], "user");
    assert!(confirmed["classification"]["generation"].as_u64().unwrap() > 1);

    registry
        .call(
            context(),
            "memory_add",
            json!({"id": "ai-target", "content": "related local behavior", "unit_type": "fact"}),
        )
        .await
        .unwrap();
    let suggestion = registry
        .call(
            context(),
            "memory_relation_suggest",
            json!({
                "source_memory_id": "ai-memory",
                "target_memory_id": "ai-target"
            }),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&suggestion)["relation_type"], "supports");

    let skill = registry
        .call(
            context(),
            "create_skill",
            json!({"name": "Offline Skill", "purpose": "prove local provider behavior"}),
        )
        .await
        .unwrap();
    let skill = tool_text(&skill);
    assert_eq!(skill["status"], "completed");
    let skill_id = skill["skill_id"].as_str().unwrap();
    let operation = store
        .read_operation(skill["operation_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.state, OperationState::Completed);
    let content = registry
        .call(
            context(),
            "mem_fs",
            json!({"command": format!("cat /skills/{skill_id}/SKILL.md")}),
        )
        .await
        .unwrap();
    assert!(tool_text(&content)["content"]
        .as_str()
        .unwrap()
        .contains("Verify local state"));

    for (name, arguments) in [
        (
            "report_skill_outcome",
            json!({"skill_id": skill_id, "skill_version": 1, "outcome": "completed"}),
        ),
        (
            "suggest_skill_check",
            json!({"skill_id": skill_id, "task": "offline task", "must_include": "evidence"}),
        ),
        (
            "propose_skill_improvement",
            json!({"skill_id": skill_id, "what": "Add a restart check"}),
        ),
    ] {
        let result = registry
            .call(context(), name, arguments)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(tool_text(&result)["status"], "completed");
    }

    let catchup = registry
        .call(context(), "trigger_memory_catchup", json!({"horizon": "3"}))
        .await
        .unwrap();
    assert_eq!(tool_text(&catchup)["status"], "completed");
    let working = registry
        .call(
            context(),
            "read_working_memory",
            json!({"space_id": "fixture-space"}),
        )
        .await
        .unwrap();
    assert!(tool_text(&working)["content"]
        .as_str()
        .unwrap()
        .contains("Offline catch-up completed"));

    let failing_temp = TempDir::new().unwrap();
    let failing_store = Store::open(failing_temp.path().join("state")).unwrap();
    let failing =
        ToolRegistry::with_provider(failing_store.clone(), Arc::new(StubProvider { fail: true }))
            .unwrap();
    let captured = failing
        .call(
            context(),
            "memory_add",
            json!({"id": "captured-provisional", "content": "provider may classify later"}),
        )
        .await
        .unwrap();
    assert_eq!(tool_text(&captured)["status"], "completed");
    assert!(failing_store
        .read_object("fixture-space", "captured-provisional")
        .await
        .unwrap()
        .is_some());
    let retryable = read_memory_until_status(&failing, "captured-provisional", "retryable").await;
    assert_eq!(
        retryable["classification"]["last_error_class"],
        "provider_timeout"
    );

    let failed_skill = failing
        .call(
            context(),
            "create_skill",
            json!({"name": "Failed Skill", "purpose": "retain failed operation"}),
        )
        .await
        .unwrap();
    let failed_skill = tool_text(&failed_skill);
    assert_eq!(failed_skill["status"], "failed");
    let operation = failing_store
        .read_operation(failed_skill["operation_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.state, OperationState::Failed);
    assert_eq!(
        failing_store
            .query_objects(ObjectQuery {
                space_id: "fixture-space".to_string(),
                object_types: vec!["Skill".to_string()],
                labels: vec![],
                text: None,
                limit: 10,
                offset: 0,
            })
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn classification_emits_only_grounded_duplicate_and_evolution_suggestions() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let registry =
        ToolRegistry::with_provider(store, Arc::new(StubProvider { fail: false })).unwrap();
    registry
        .call(
            context(),
            "memory_add",
            json!({
                "id": "grounded-source",
                "content": "durable classification overlap marker",
                "unit_type": "learning"
            }),
        )
        .await
        .unwrap();
    let mut other_space = context();
    other_space.space_id = "other-space".to_string();
    registry
        .call(
            other_space,
            "memory_add",
            json!({
                "id": "cross-space-source",
                "content": "durable classification overlap marker",
                "unit_type": "learning"
            }),
        )
        .await
        .unwrap();
    registry
        .call(
            context(),
            "memory_add",
            json!({
                "id": "grounded-target",
                "content": "durable classification overlap marker"
            }),
        )
        .await
        .unwrap();

    let classified = read_memory_until_classified(&registry, "grounded-target").await;
    assert_eq!(
        classified["classification"]["suggestions"]["candidate_memory_ids"],
        json!(["grounded-source"])
    );
    assert_eq!(
        classified["classification"]["suggestions"]["duplicate_memory_ids"],
        json!(["grounded-source"])
    );
    assert_eq!(
        classified["classification"]["suggestions"]["evolution"],
        json!([{"memory_id": "grounded-source", "relation": "enriches"}])
    );
}

#[tokio::test]
async fn candidate_change_expires_an_in_flight_suggestion() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let registry = ToolRegistry::with_provider(
        store,
        Arc::new(CandidateRefreshingProvider {
            calls: Arc::clone(&calls),
            started: Arc::clone(&started),
            release: Arc::clone(&release),
        }),
    )
    .unwrap();
    registry
        .call(
            context(),
            "memory_add",
            json!({
                "id": "candidate-fence-source",
                "content": "candidate fence marker",
                "unit_type": "learning"
            }),
        )
        .await
        .unwrap();
    registry
        .call(
            context(),
            "memory_add",
            json!({
                "id": "candidate-fence-target",
                "content": "candidate fence marker"
            }),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), started.notified())
        .await
        .expect("classifier did not start");
    registry
        .call(
            context(),
            "memory_update",
            json!({
                "memory_id": "candidate-fence-source",
                "content": "candidate fence marker revised",
                "unit_type": "learning"
            }),
        )
        .await
        .unwrap();
    release.notify_one();

    let classified = read_memory_until_classified(&registry, "candidate-fence-target").await;
    let candidate = registry
        .call(
            context(),
            "get_memory_by_id",
            json!({"memory_id": "candidate-fence-source"}),
        )
        .await
        .unwrap();
    let candidate = tool_text(&candidate);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        classified["classification"]["suggestions"]["candidate_evidence"],
        json!([{
            "canonical_digest": candidate["canonical_digest"],
            "memory_id": "candidate-fence-source"
        }])
    );
}

#[tokio::test]
async fn classification_rejects_ungrounded_suggestions_without_losing_capture() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let registry = ToolRegistry::with_provider(store, Arc::new(HallucinatingProvider)).unwrap();
    registry
        .call(
            context(),
            "memory_add",
            json!({"id": "ungrounded-suggestion", "content": "preserve this capture"}),
        )
        .await
        .unwrap();

    let memory = read_memory_until_status(&registry, "ungrounded-suggestion", "failed").await;
    assert_eq!(memory["content"], "preserve this capture");
    assert_eq!(memory["unit_type"], "context");
    assert_eq!(
        memory["classification"]["last_error_class"],
        "provider_malformed"
    );
}

#[tokio::test]
async fn memory_capture_does_not_wait_for_background_classification() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let registry = ToolRegistry::with_provider(
        store.clone(),
        Arc::new(BlockingProvider {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
        }),
    )
    .unwrap();

    let captured = tokio::time::timeout(
        Duration::from_secs(1),
        registry.call(
            context(),
            "memory_add",
            json!({"id": "non-blocking-memory", "content": "capture before classification"}),
        ),
    )
    .await
    .expect("memory capture waited for the classifier")
    .unwrap();
    let captured = tool_text(&captured);
    assert_eq!(captured["status"], "completed");
    assert_eq!(captured["classification"]["status"], "pending");
    let connection = Connection::open(store.database_path()).unwrap();
    let remote_payload: String = connection
        .query_row(
            "SELECT outbox.payload_json
             FROM outbox
             JOIN operation_events USING(event_id)
             WHERE operation_events.operation = 'memory_add'
             ORDER BY outbox.created_at_unix_ms DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&remote_payload).unwrap()["unit_type"],
        "context"
    );

    tokio::time::timeout(Duration::from_secs(1), started.notified())
        .await
        .expect("classifier did not start");
    let provisional = registry
        .call(
            context(),
            "get_memory_by_id",
            json!({"memory_id": "non-blocking-memory"}),
        )
        .await
        .unwrap();
    let provisional = tool_text(&provisional);
    assert_eq!(provisional["unit_type"], "context");
    assert_eq!(provisional["classification"]["status"], "running");

    release.notify_one();
    let classified = read_memory_until_classified(&registry, "non-blocking-memory").await;
    assert_eq!(
        classified["classification"]["suggested_unit_type"],
        "procedure"
    );
}

#[tokio::test]
async fn committed_classification_job_wakes_without_request_notification() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let registry =
        ToolRegistry::with_provider(store.clone(), Arc::new(StubProvider { fail: false })).unwrap();
    let content = "commit completed after the request future disappeared";
    store
        .apply_domain_mutation(
            DomainMutationRequest {
                receipt_id: "cancelled-request-receipt".to_string(),
                operation_id: "cancelled-request-operation".to_string(),
                operation: "memory_add".to_string(),
                operation_key: "cancelled-request-receipt".to_string(),
                principal_id: "fixture-principal".to_string(),
                space_id: "fixture-space".to_string(),
                subject_edge_id: "cancelled-request-memory".to_string(),
                input: json!({"content": content}),
                result: json!({"memory_id": "cancelled-request-memory", "status": "completed"}),
                state: OperationState::Completed,
                effects: vec![
                    MutationEffect::PutObject(ObjectWrite {
                        edge_id: "cancelled-request-memory".to_string(),
                        object_type: "Memory".to_string(),
                        canonical: json!({
                            "content": content,
                            "id": "cancelled-request-memory",
                            "is_latest": true,
                            "labels": [],
                            "type": "Memory",
                            "unit_type": "context"
                        }),
                        labels: vec![],
                        recorded_at_unix_ms: Some(1),
                        event_start: None,
                    }),
                    MutationEffect::PutMemoryClassification {
                        memory_id: "cancelled-request-memory".to_string(),
                        fallback_unit_type: "context".to_string(),
                        source_digest: sha256_hex(content.as_bytes()),
                        now_unix_ms: 1,
                    },
                ],
                now_unix_ms: 1,
            },
            MutationFault::None,
        )
        .await
        .unwrap();

    let classified = read_memory_until_classified(&registry, "cancelled-request-memory").await;
    assert_eq!(
        classified["classification"]["suggested_unit_type"],
        "learning"
    );
}

#[tokio::test]
async fn background_classification_never_overwrites_an_explicit_unit_type() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let registry = ToolRegistry::with_provider(
        store,
        Arc::new(BlockingProvider {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
        }),
    )
    .unwrap();
    registry
        .call(
            context(),
            "memory_add",
            json!({"id": "user-classified", "content": "user owns the final type"}),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), started.notified())
        .await
        .expect("classifier did not start");

    registry
        .call(
            context(),
            "memory_update",
            json!({"memory_id": "user-classified", "unit_type": "decision"}),
        )
        .await
        .unwrap();
    release.notify_one();
    tokio::time::sleep(Duration::from_millis(20)).await;

    let confirmed = read_memory_until_status(&registry, "user-classified", "confirmed").await;
    assert_eq!(confirmed["unit_type"], "decision");
    assert_eq!(
        confirmed["classification"]["suggested_unit_type"],
        "decision"
    );
    assert_eq!(confirmed["classification"]["provider"], "user");
}

#[tokio::test]
async fn content_update_invalidates_an_in_flight_classification() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let registry = ToolRegistry::with_provider(
        store,
        Arc::new(RefreshingProvider {
            calls: AtomicUsize::new(0),
            started: Arc::clone(&started),
            release: Arc::clone(&release),
        }),
    )
    .unwrap();
    registry
        .call(
            context(),
            "memory_add",
            json!({"id": "reclassified-content", "content": "original procedure content"}),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), started.notified())
        .await
        .expect("classifier did not start");
    registry
        .call(
            context(),
            "memory_update",
            json!({
                "memory_id": "reclassified-content",
                "content": "revised decision content"
            }),
        )
        .await
        .unwrap();
    release.notify_one();

    let classified = read_memory_until_classified(&registry, "reclassified-content").await;
    assert_eq!(classified["content"], "revised decision content");
    assert_eq!(
        classified["classification"]["suggested_unit_type"],
        "decision"
    );
    assert_eq!(classified["classification"]["attempt_count"], 2);
}

#[tokio::test]
async fn mem_fs_content_write_invalidates_a_settled_classification() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let registry =
        ToolRegistry::with_provider(store, Arc::new(StubProvider { fail: false })).unwrap();
    registry
        .call(
            context(),
            "memory_add",
            json!({"id": "memfs-classification", "content": "original classified content"}),
        )
        .await
        .unwrap();
    let original = read_memory_until_classified(&registry, "memfs-classification").await;
    let original_generation = original["classification"]["generation"].as_u64().unwrap();

    registry
        .call(
            context(),
            "mem_fs",
            json!({
                "command": "write /memories/by-id/memfs-classification.memory.md --body 'revised filesystem content'"
            }),
        )
        .await
        .unwrap();
    let revised = read_memory_until_classified(&registry, "memfs-classification").await;
    assert_eq!(revised["content"], "revised filesystem content");
    assert!(revised["classification"]["generation"].as_u64().unwrap() > original_generation);
    assert_eq!(revised["classification"]["attempt_count"], 2);
}

#[tokio::test]
async fn pending_memory_classification_recovers_after_worker_restart() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = Store::open(&root).unwrap();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let registry = ToolRegistry::with_provider(
        store.clone(),
        Arc::new(BlockingProvider {
            started: Arc::clone(&started),
            release,
        }),
    )
    .unwrap();
    registry
        .call(
            context(),
            "memory_add",
            json!({"id": "restart-classification", "content": "recover classification"}),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), started.notified())
        .await
        .expect("classifier did not claim the job");
    drop(registry);

    let connection = Connection::open(store.database_path()).unwrap();
    connection
        .execute(
            "UPDATE memory_classifications
             SET lease_until_unix_ms = 0
             WHERE memory_id = 'restart-classification'",
            [],
        )
        .unwrap();
    drop(connection);
    drop(store);

    let reopened = Store::open(&root).unwrap();
    let recovered =
        ToolRegistry::with_provider(reopened, Arc::new(StubProvider { fail: false })).unwrap();
    let classified = read_memory_until_classified(&recovered, "restart-classification").await;
    assert_eq!(
        classified["classification"]["suggested_unit_type"],
        "learning"
    );
    assert_eq!(classified["content"], "recover classification");
}

#[tokio::test]
async fn malformed_commit_then_enrich_output_becomes_a_durable_failure() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let registry = ToolRegistry::with_provider(store.clone(), Arc::new(MalformedProvider)).unwrap();
    let result = registry
        .call(
            context(),
            "create_skill",
            json!({"name": "Malformed Skill", "purpose": "exercise provider validation"}),
        )
        .await
        .unwrap();
    let result = tool_text(&result);
    assert_eq!(result["status"], "failed");
    assert!(result["error"].as_str().unwrap().contains("malformed"));
    let operation = store
        .read_operation(result["operation_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(operation.state, OperationState::Failed);
}

#[test]
fn provider_configuration_requires_https_allowlisting_and_private_credentials() {
    let temp = TempDir::new().unwrap();
    let credential = temp.path().join("provider.token");
    fs::write(&credential, "secret-token\n").unwrap();
    fs::set_permissions(&credential, fs::Permissions::from_mode(0o600)).unwrap();
    let hosts = vec!["provider.example".to_string()];

    assert!(OpenAiProvider::new(
        "http://provider.example/v1/chat/completions",
        "edge-model",
        &credential,
        &hosts,
        Duration::from_secs(1),
    )
    .is_err());
    assert!(OpenAiProvider::new(
        "https://other.example/v1/chat/completions",
        "edge-model",
        &credential,
        &hosts,
        Duration::from_secs(1),
    )
    .is_err());

    fs::set_permissions(&credential, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(OpenAiProvider::new(
        "https://provider.example/v1/chat/completions",
        "edge-model",
        &credential,
        &hosts,
        Duration::from_secs(1),
    )
    .is_err());
}

#[test]
fn provider_configuration_is_all_or_nothing() {
    let config = EdgeConfig {
        provider_endpoint: Some("https://provider.example/v1/chat/completions".to_string()),
        ..EdgeConfig::default()
    };
    assert!(config
        .validate()
        .unwrap_err()
        .to_string()
        .contains("requires endpoint, model, credential file, and allowed hosts"));
}
