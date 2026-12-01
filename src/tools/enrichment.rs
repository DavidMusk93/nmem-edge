use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::mpsc;

use crate::mcp::ToolCallError;
use crate::store::{SearchQuery, Store, StoreError, WeakStore};

use super::mutation::now_unix_ms;
use super::{AiError, AiProvider, AiRequest};

const WORKER_QUEUE_CAPACITY: usize = 16;
const WORKER_BATCH_SIZE: usize = 16;
const WORKER_RECHECK_INTERVAL: Duration = Duration::from_secs(60);
const MAX_SUGGESTION_CANDIDATES: usize = 5;

#[derive(Clone)]
pub(crate) struct EnrichmentWorker {
    wake: mpsc::Sender<()>,
    _guard: Arc<WorkerGuard>,
}

struct WorkerGuard {
    abort: tokio::task::AbortHandle,
}

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

impl EnrichmentWorker {
    pub(crate) fn start(
        store: Store,
        ai: Arc<dyn AiProvider>,
        resume_pending: bool,
    ) -> Result<Self, ToolCallError> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
            ToolCallError::new("tool registry requires a Tokio runtime for durable enrichment")
        })?;
        let local_work = store.subscribe_local_work();
        let (wake, receiver) = mpsc::channel(WORKER_QUEUE_CAPACITY);
        let task = runtime.spawn(run(
            store.downgrade(),
            ai,
            receiver,
            local_work,
            resume_pending,
        ));
        Ok(Self {
            wake,
            _guard: Arc::new(WorkerGuard {
                abort: task.abort_handle(),
            }),
        })
    }

    pub(crate) fn notify(&self) {
        let _ = self.wake.try_send(());
    }
}

async fn run(
    store: WeakStore,
    ai: Arc<dyn AiProvider>,
    mut wake: mpsc::Receiver<()>,
    mut local_work: tokio::sync::watch::Receiver<u64>,
    resume_pending: bool,
) {
    let mut ready = resume_pending;
    let mut retry_poll = resume_pending;
    loop {
        if !ready {
            if retry_poll {
                tokio::select! {
                    message = wake.recv() => {
                        if message.is_none() {
                            return;
                        }
                    }
                    _ = local_work.changed() => {}
                    _ = tokio::time::sleep(WORKER_RECHECK_INTERVAL) => {}
                }
            } else {
                tokio::select! {
                    message = wake.recv() => {
                        if message.is_none() {
                            return;
                        }
                    }
                    _ = local_work.changed() => {}
                }
            }
        }
        ready = false;
        let mut processed = 0;
        for _ in 0..WORKER_BATCH_SIZE {
            let Some(active_store) = store.upgrade() else {
                return;
            };
            let job = match active_store
                .claim_memory_classification(now_unix_ms())
                .await
            {
                Ok(Some(job)) => job,
                Ok(None) => break,
                Err(_) => {
                    eprintln!("nmem-edge classification worker store error");
                    break;
                }
            };
            let candidates = classification_candidates(&active_store, &job)
                .await
                .unwrap_or_default();
            drop(active_store);
            processed += 1;
            let inference = ai
                .infer(AiRequest {
                    operation: "memory_add".to_string(),
                    instruction: "Classify the memory as fact, preference, decision, plan, procedure, learning, context, or event. Return JSON with unit_type and optional duplicate_memory_ids and evolution_suggestions. Suggestions may reference only the supplied candidate IDs; evolution_suggestions use {memory_id, relation} where relation is replaces, enriches, or confirms.".to_string(),
                    input: json!({"content": job.content, "candidates": candidates}),
                    max_output_tokens: 256,
                })
                .await;
            match classification_result(inference, &candidates) {
                Ok(classification) => {
                    let Some(active_store) = store.upgrade() else {
                        return;
                    };
                    if active_store
                        .complete_memory_classification(
                            job,
                            &classification.unit_type,
                            classification.suggestions,
                            now_unix_ms(),
                        )
                        .await
                        .is_err()
                    {
                        eprintln!("nmem-edge classification worker store error");
                        break;
                    }
                }
                Err(error_class) => {
                    let Some(active_store) = store.upgrade() else {
                        return;
                    };
                    if active_store
                        .fail_memory_classification(
                            job,
                            error_class,
                            error_class != "provider_malformed",
                            now_unix_ms(),
                        )
                        .await
                        .is_err()
                    {
                        eprintln!("nmem-edge classification worker store error");
                        break;
                    }
                }
            }
        }
        if processed == WORKER_BATCH_SIZE {
            ready = true;
            retry_poll = true;
            continue;
        }
        let Some(active_store) = store.upgrade() else {
            return;
        };
        retry_poll = active_store
            .has_unsettled_memory_classifications()
            .unwrap_or(true);
    }
}

struct ClassificationResult {
    unit_type: String,
    suggestions: Value,
}

fn classification_result(
    result: Result<Value, AiError>,
    candidates: &[Value],
) -> Result<ClassificationResult, &'static str> {
    let output = result.map_err(ai_error_class)?;
    let candidate_ids = candidates
        .iter()
        .filter_map(|candidate| candidate["memory_id"].as_str())
        .collect::<BTreeSet<_>>();
    let unit_type = output
        .get("unit_type")
        .and_then(Value::as_str)
        .ok_or("provider_malformed")?;
    if matches!(
        unit_type,
        "fact"
            | "preference"
            | "decision"
            | "plan"
            | "procedure"
            | "learning"
            | "context"
            | "event"
    ) {
        let duplicate_memory_ids =
            validated_duplicate_ids(&output, &candidate_ids).ok_or("provider_malformed")?;
        let evolution = validated_evolution(&output, &candidate_ids).ok_or("provider_malformed")?;
        Ok(ClassificationResult {
            unit_type: unit_type.to_string(),
            suggestions: json!({
                "candidate_evidence": candidates.iter().map(|candidate| json!({
                    "canonical_digest": candidate["canonical_digest"],
                    "memory_id": candidate["memory_id"]
                })).collect::<Vec<_>>(),
                "candidate_memory_ids": candidate_ids,
                "duplicate_memory_ids": duplicate_memory_ids,
                "evolution": evolution
            }),
        })
    } else {
        Err("provider_malformed")
    }
}

async fn classification_candidates(
    store: &Store,
    job: &crate::store::MemoryClassificationJob,
) -> Result<Vec<Value>, StoreError> {
    let query = job.content.chars().take(500).collect::<String>();
    let results = store
        .memory_search(SearchQuery {
            query: Some(query),
            space_id: job.space_id.clone(),
            labels: vec![],
            unit_types: vec![],
            temporal_contexts: vec![],
            metadata_filters: Default::default(),
            recorded_from_unix_ms: None,
            recorded_to_unix_ms: None,
            event_start_from: None,
            event_start_to: None,
            confidence_threshold: 0.0,
            limit: MAX_SUGGESTION_CANDIDATES + 1,
        })
        .await?;
    Ok(results
        .results
        .into_iter()
        .filter(|result| result.edge_id != job.memory_id)
        .take(MAX_SUGGESTION_CANDIDATES)
        .map(|result| {
            json!({
                "canonical_digest": result.canonical_digest,
                "content_preview": result.content.chars().take(300).collect::<String>(),
                "memory_id": result.edge_id,
                "title": result.title
            })
        })
        .collect())
}

fn validated_duplicate_ids(output: &Value, candidate_ids: &BTreeSet<&str>) -> Option<Vec<String>> {
    let mut duplicates = output
        .get("duplicate_memory_ids")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(Value::as_str)
        .collect::<Option<Vec<_>>>()?;
    if duplicates.len() > MAX_SUGGESTION_CANDIDATES
        || duplicates.iter().any(|id| !candidate_ids.contains(id))
    {
        return None;
    }
    duplicates.sort_unstable();
    duplicates.dedup();
    Some(duplicates.into_iter().map(str::to_string).collect())
}

fn validated_evolution(output: &Value, candidate_ids: &BTreeSet<&str>) -> Option<Vec<Value>> {
    let suggestions = output
        .get("evolution_suggestions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if suggestions.len() > MAX_SUGGESTION_CANDIDATES {
        return None;
    }
    let mut validated = Vec::with_capacity(suggestions.len());
    for suggestion in suggestions {
        let memory_id = suggestion.get("memory_id").and_then(Value::as_str)?;
        let relation = suggestion.get("relation").and_then(Value::as_str)?;
        if !candidate_ids.contains(memory_id)
            || !matches!(relation, "replaces" | "enriches" | "confirms")
        {
            return None;
        }
        validated.push(json!({"memory_id": memory_id, "relation": relation}));
    }
    validated.sort_by_key(|value| value.to_string());
    validated.dedup();
    Some(validated)
}

fn ai_error_class(error: AiError) -> &'static str {
    match error {
        AiError::Unavailable => "provider_unavailable",
        AiError::Timeout => "provider_timeout",
        AiError::Rejected(_) => "provider_rejected",
        AiError::Malformed(_) | AiError::InvalidConfig(_) => "provider_malformed",
    }
}
