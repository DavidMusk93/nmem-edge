use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Instant;
use uuid::Uuid;

use super::mutation_status::{mutation_status_sync, queued_mutation_status, MutationStatus};
use super::{
    canonicalize_json, inject, object_exists, schema, search, sha256_hex,
    sync_sqlite_sidecar_modes, MutationFault, Store, StoreError, StoreInner,
};
use crate::observability::StorePhase;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationState {
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl OperationState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    fn parse(value: &str) -> Result<Self, StoreError> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(StoreError::Corrupt(format!(
                "unknown operation state {other}"
            ))),
        }
    }

    fn can_transition_to(self, next: Self) -> bool {
        self == next
            || matches!(
                (self, next),
                (
                    Self::Pending | Self::Running,
                    Self::Running | Self::Completed | Self::Failed | Self::Cancelled
                )
            )
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ObjectWrite {
    pub edge_id: String,
    pub object_type: String,
    pub canonical: Value,
    pub labels: Vec<String>,
    pub recorded_at_unix_ms: Option<i64>,
    pub event_start: Option<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct RelationshipWrite {
    pub relationship_id: String,
    pub from_edge_id: String,
    pub to_edge_id: String,
    pub relation_type: String,
    pub canonical: Value,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MutationEffect {
    PutObject(ObjectWrite),
    PutMemoryClassification {
        memory_id: String,
        fallback_unit_type: String,
        source_digest: String,
        now_unix_ms: i64,
    },
    ConfirmMemoryClassification {
        memory_id: String,
        unit_type: String,
        now_unix_ms: i64,
    },
    TombstoneObject {
        edge_id: String,
        retention_until_unix_ms: i64,
    },
    PutRelationship(RelationshipWrite),
    DeleteRelationship {
        relationship_id: String,
    },
    MergeObjects {
        source_edge_id: String,
        target_edge_id: String,
        retention_until_unix_ms: i64,
    },
    RenameLabelAssignments {
        source_label: String,
        target_label: String,
    },
    DeleteLabelAssignments {
        label: String,
    },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct DomainMutationRequest {
    pub receipt_id: String,
    pub operation_id: String,
    pub operation: String,
    pub operation_key: String,
    pub principal_id: String,
    pub space_id: String,
    pub subject_edge_id: String,
    pub input: Value,
    pub result: Value,
    pub state: OperationState,
    pub effects: Vec<MutationEffect>,
    pub now_unix_ms: i64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct DomainMutationOutcome {
    pub operation_id: String,
    pub receipt_id: String,
    pub result: Value,
    pub state: OperationState,
    pub generation: u64,
    pub replayed: bool,
    #[serde(skip)]
    pub mutation_status: Option<MutationStatus>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OperationTransition {
    pub operation_id: String,
    pub expected_state: OperationState,
    pub next_state: OperationState,
    pub result: Option<Value>,
    pub error: Option<Value>,
    pub checkpoint: Option<Value>,
    pub effects: Vec<MutationEffect>,
    pub now_unix_ms: i64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct StoredOperation {
    pub operation_id: String,
    pub receipt_id: String,
    pub operation: String,
    pub principal_id: String,
    pub space_id: String,
    pub input_digest: String,
    pub state: OperationState,
    pub checkpoint: Option<Value>,
    pub result: Option<Value>,
    pub error: Option<Value>,
    pub cancel_requested: bool,
    pub recovery_state: String,
    pub created_at_unix_ms: i64,
    pub updated_at_unix_ms: i64,
}

impl Store {
    pub async fn apply_domain_mutation(
        &self,
        request: DomainMutationRequest,
        fault: MutationFault,
    ) -> Result<DomainMutationOutcome, StoreError> {
        let started = Instant::now();
        let result = self
            .run_blocking(move |inner| apply_domain_mutation_sync(&inner, request, fault))
            .await;
        self.observe_phase(StorePhase::LocalCommit, result.is_ok(), started);
        result
    }

    pub async fn replay_domain_mutation(
        &self,
        receipt_id: &str,
        operation: &str,
        principal_id: &str,
        space_id: &str,
        input: &Value,
    ) -> Result<Option<DomainMutationOutcome>, StoreError> {
        let receipt_id = receipt_id.to_string();
        let expected_digest = identity_digest(operation, principal_id, space_id, input)?;
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let row: Option<(String, String)> = connection
                .query_row(
                    "SELECT operation.input_digest, receipt.result_json
                     FROM operations AS operation
                     JOIN receipts AS receipt ON receipt.receipt_id = operation.receipt_id
                     WHERE operation.receipt_id = ?1",
                    [&receipt_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let Some((stored_digest, result_json)) = row else {
                return Ok(None);
            };
            if stored_digest != expected_digest {
                return Err(StoreError::ReceiptConflict(receipt_id));
            }
            let mut outcome: DomainMutationOutcome = serde_json::from_str(&result_json)?;
            outcome.replayed = true;
            outcome.mutation_status = mutation_status_sync(&connection, &outcome.operation_id)?;
            Ok(Some(outcome))
        })
        .await
    }

    pub async fn transition_operation(
        &self,
        transition: OperationTransition,
    ) -> Result<(), StoreError> {
        self.run_blocking(move |inner| transition_operation_sync(&inner, transition))
            .await?;
        self.inner.notify_local_work();
        Ok(())
    }

    pub async fn read_operation(
        &self,
        operation_id: &str,
    ) -> Result<Option<StoredOperation>, StoreError> {
        if operation_id.trim().is_empty() {
            return Err(StoreError::InvalidQuery(
                "operation id is empty".to_string(),
            ));
        }
        let operation_id = operation_id.to_string();
        self.run_blocking_write(move |inner| read_operation_sync(&inner, &operation_id))
            .await
    }
}

fn apply_domain_mutation_sync(
    inner: &StoreInner,
    request: DomainMutationRequest,
    fault: MutationFault,
) -> Result<DomainMutationOutcome, StoreError> {
    validate_request(&request)?;
    let input_digest = request_digest(&request)?;
    let remote_payload = remote_payload(&request);
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    super::require_current_process(&transaction, inner.process_generation)?;
    if let Some((stored_digest, result_json)) = transaction
        .query_row(
            "SELECT payload_digest, result_json FROM receipts WHERE receipt_id = ?1",
            [&request.receipt_id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?
    {
        if stored_digest != input_digest {
            return Err(StoreError::ReceiptConflict(request.receipt_id));
        }
        let mut outcome: DomainMutationOutcome = serde_json::from_str(&result_json)?;
        outcome.replayed = true;
        outcome.mutation_status = mutation_status_sync(&transaction, &outcome.operation_id)?;
        transaction.commit()?;
        return Ok(outcome);
    }

    let generation = schema::metadata_i64(&transaction, "store_generation")? + 1;
    for effect in &request.effects {
        apply_effect(&transaction, &request, effect, generation)?;
    }
    inject(fault, MutationFault::AfterObject, "after domain effects")?;
    inject(fault, MutationFault::AfterLabels, "after domain labels")?;
    inject(
        fault,
        MutationFault::AfterSearch,
        "after domain projections",
    )?;
    if !object_exists(&transaction, &request.subject_edge_id)? {
        return Err(StoreError::ObjectNotFound(request.subject_edge_id));
    }

    let event_id = format!("event_{}", Uuid::new_v4().simple());
    let outbox_id = format!("outbox_{}", Uuid::new_v4().simple());
    let mut outcome = DomainMutationOutcome {
        operation_id: request.operation_id.clone(),
        receipt_id: request.receipt_id.clone(),
        result: request.result.clone(),
        state: request.state,
        generation: u64::try_from(generation)
            .map_err(|_| StoreError::Corrupt("negative store generation".to_string()))?,
        replayed: false,
        mutation_status: None,
    };
    transaction.execute(
        "INSERT INTO operations(
            operation_id, receipt_id, operation, principal_id, space_id,
            input_digest, state, result_json, created_at_unix_ms, updated_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9)",
        params![
            request.operation_id,
            request.receipt_id,
            request.operation,
            request.principal_id,
            request.space_id,
            input_digest,
            request.state.as_str(),
            serde_json::to_string(&request.result)?,
            request.now_unix_ms,
        ],
    )?;
    let event_json = serde_json::to_string(&canonicalize_json(json!({
        "input_digest": input_digest,
        "operation": request.operation,
        "operation_id": request.operation_id,
        "receipt_id": request.receipt_id,
        "state": request.state,
        "subject_edge_id": request.subject_edge_id,
    })))?;
    transaction.execute(
        "INSERT INTO operation_events(
            event_id, receipt_id, operation, edge_id, generation,
            event_json, occurred_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            event_id,
            request.receipt_id,
            request.operation,
            request.subject_edge_id,
            generation,
            event_json,
            request.now_unix_ms,
        ],
    )?;
    inject(
        fault,
        MutationFault::AfterEvent,
        "after domain operation event",
    )?;
    transaction.execute(
        "INSERT INTO receipts(
            receipt_id, operation, payload_digest, result_json,
            edge_id, event_id, committed_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            request.receipt_id,
            request.operation,
            input_digest,
            serde_json::to_string(&outcome)?,
            request.subject_edge_id,
            event_id,
            request.now_unix_ms,
        ],
    )?;
    inject(fault, MutationFault::AfterReceipt, "after domain receipt")?;
    transaction.execute(
        "INSERT INTO outbox(
            outbox_id, operation_key, edge_id, event_id, state,
            payload_json, created_at_unix_ms, updated_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, 'pending', ?5, ?6, ?6)",
        params![
            outbox_id,
            request.operation_key,
            request.subject_edge_id,
            event_id,
            serde_json::to_string(&canonicalize_json(remote_payload))?,
            request.now_unix_ms,
        ],
    )?;
    inject(fault, MutationFault::AfterOutbox, "after domain outbox")?;
    schema::set_metadata_i64(&transaction, "store_generation", generation)?;
    schema::set_metadata_i64(&transaction, "admitted", 1)?;
    if inner.production_owner {
        schema::set_metadata_i64(&transaction, "production_write_generation", generation)?;
    }
    outcome.mutation_status = Some(queued_mutation_status(
        outcome.operation_id.clone(),
        request.operation.clone(),
        outcome.generation,
        request.now_unix_ms,
    ));
    inject(fault, MutationFault::BeforeCommit, "before domain commit")?;
    transaction.commit()?;
    inner.notify_local_work();
    sync_sqlite_sidecar_modes(&inner.database_path)?;
    Ok(outcome)
}

fn remote_payload(request: &DomainMutationRequest) -> Value {
    if request.operation != "memory_add" {
        return request.input.clone();
    }
    let mut payload = request.input.as_object().cloned().unwrap_or_default();
    payload.insert("id".to_string(), json!(request.subject_edge_id));
    payload.insert("space_id".to_string(), json!(request.space_id));
    if !payload.contains_key("unit_type") {
        let unit_type = request.effects.iter().find_map(|effect| {
            let MutationEffect::PutObject(write) = effect else {
                return None;
            };
            write
                .canonical
                .get("properties")
                .unwrap_or(&write.canonical)
                .get("unit_type")
                .cloned()
        });
        if let Some(unit_type) = unit_type {
            payload.insert("unit_type".to_string(), unit_type);
        }
    }
    if !payload.contains_key("source") {
        let source = request.effects.iter().find_map(|effect| {
            let MutationEffect::PutObject(write) = effect else {
                return None;
            };
            write
                .canonical
                .get("properties")
                .unwrap_or(&write.canonical)
                .get("source")
                .cloned()
        });
        if let Some(source) = source {
            payload.insert("source".to_string(), source);
        }
    }
    Value::Object(payload)
}

fn validate_request(request: &DomainMutationRequest) -> Result<(), StoreError> {
    for (name, value) in [
        ("receipt_id", request.receipt_id.as_str()),
        ("operation_id", request.operation_id.as_str()),
        ("operation", request.operation.as_str()),
        ("operation_key", request.operation_key.as_str()),
        ("principal_id", request.principal_id.as_str()),
        ("space_id", request.space_id.as_str()),
        ("subject_edge_id", request.subject_edge_id.as_str()),
    ] {
        if value.trim().is_empty() || value.len() > 512 {
            return Err(StoreError::Corrupt(format!(
                "domain mutation requires bounded {name}"
            )));
        }
    }
    if request.effects.is_empty() || request.effects.len() > 1_000 {
        return Err(StoreError::Corrupt(
            "domain mutation requires 1..=1000 effects".to_string(),
        ));
    }
    Ok(())
}

fn request_digest(request: &DomainMutationRequest) -> Result<String, StoreError> {
    identity_digest(
        &request.operation,
        &request.principal_id,
        &request.space_id,
        &request.input,
    )
}

fn identity_digest(
    operation: &str,
    principal_id: &str,
    space_id: &str,
    input: &Value,
) -> Result<String, StoreError> {
    let value = canonicalize_json(json!({
        "input": input,
        "operation": operation,
        "principal_id": principal_id,
        "space_id": space_id,
    }));
    Ok(sha256_hex(serde_json::to_string(&value)?.as_bytes()))
}

fn apply_effect(
    transaction: &Transaction<'_>,
    request: &DomainMutationRequest,
    effect: &MutationEffect,
    generation: i64,
) -> Result<(), StoreError> {
    match effect {
        MutationEffect::PutObject(write) => put_object(transaction, request, write, generation),
        MutationEffect::PutMemoryClassification {
            memory_id,
            fallback_unit_type,
            source_digest,
            now_unix_ms,
        } => put_memory_classification(
            transaction,
            request,
            memory_id,
            fallback_unit_type,
            source_digest,
            *now_unix_ms,
        ),
        MutationEffect::ConfirmMemoryClassification {
            memory_id,
            unit_type,
            now_unix_ms,
        } => {
            confirm_memory_classification(transaction, request, memory_id, unit_type, *now_unix_ms)
        }
        MutationEffect::TombstoneObject {
            edge_id,
            retention_until_unix_ms,
        } => tombstone_object(
            transaction,
            request,
            edge_id,
            *retention_until_unix_ms,
            generation,
        ),
        MutationEffect::PutRelationship(write) => {
            put_relationship(transaction, request, write, generation)
        }
        MutationEffect::DeleteRelationship { relationship_id } => {
            delete_relationship(transaction, request, relationship_id)
        }
        MutationEffect::MergeObjects {
            source_edge_id,
            target_edge_id,
            retention_until_unix_ms,
        } => merge_objects(
            transaction,
            request,
            source_edge_id,
            target_edge_id,
            *retention_until_unix_ms,
            generation,
        ),
        MutationEffect::RenameLabelAssignments {
            source_label,
            target_label,
        } => rename_label_assignments(transaction, source_label, target_label),
        MutationEffect::DeleteLabelAssignments { label } => {
            delete_label_assignments(transaction, label)
        }
    }
}

fn put_memory_classification(
    transaction: &Transaction<'_>,
    request: &DomainMutationRequest,
    memory_id: &str,
    fallback_unit_type: &str,
    source_digest: &str,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    let object_type = require_active_object(transaction, &request.space_id, memory_id)?;
    if object_type != "Memory" || fallback_unit_type != "context" || source_digest.len() != 64 {
        return Err(StoreError::Corrupt(
            "memory classification requires a Memory, context fallback, and source digest"
                .to_string(),
        ));
    }
    transaction.execute(
        "INSERT INTO memory_classifications(
            memory_id, status, fallback_unit_type, source_digest,
            created_at_unix_ms, updated_at_unix_ms
         ) VALUES(?1, 'pending', ?2, ?3, ?4, ?4)
         ON CONFLICT(memory_id) DO UPDATE SET
            status = 'pending',
            fallback_unit_type = excluded.fallback_unit_type,
            suggested_unit_type = NULL,
            provider = NULL,
            suggestions_json =
                '{\"candidate_evidence\":[],\"candidate_memory_ids\":[],\"duplicate_memory_ids\":[],\"evolution\":[]}',
            source_digest = excluded.source_digest,
            attempt_count = 0,
            next_attempt_at_unix_ms = 0,
            lease_until_unix_ms = 0,
            last_error_class = NULL,
            generation = memory_classifications.generation + 1,
            updated_at_unix_ms = excluded.updated_at_unix_ms",
        params![memory_id, fallback_unit_type, source_digest, now_unix_ms],
    )?;
    Ok(())
}

fn confirm_memory_classification(
    transaction: &Transaction<'_>,
    request: &DomainMutationRequest,
    memory_id: &str,
    unit_type: &str,
    now_unix_ms: i64,
) -> Result<(), StoreError> {
    let object_type = require_active_object(transaction, &request.space_id, memory_id)?;
    if object_type != "Memory" {
        return Err(StoreError::Corrupt(
            "memory classification confirmation requires a Memory".to_string(),
        ));
    }
    transaction.execute(
        "UPDATE memory_classifications SET
            status = 'confirmed', suggested_unit_type = ?2,
            provider = 'user', next_attempt_at_unix_ms = 0,
            lease_until_unix_ms = 0, last_error_class = NULL,
            generation = generation + 1,
            updated_at_unix_ms = ?3
         WHERE memory_id = ?1",
        params![memory_id, unit_type, now_unix_ms],
    )?;
    Ok(())
}

fn put_object(
    transaction: &Transaction<'_>,
    request: &DomainMutationRequest,
    write: &ObjectWrite,
    generation: i64,
) -> Result<(), StoreError> {
    if write.edge_id.trim().is_empty() || write.object_type.trim().is_empty() {
        return Err(StoreError::Corrupt(
            "object write requires an id and type".to_string(),
        ));
    }
    let existing: Option<(String, String)> = transaction
        .query_row(
            "SELECT space_id, object_type FROM canonical_objects WHERE edge_id = ?1",
            [&write.edge_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if existing
        .as_ref()
        .is_some_and(|(space, kind)| space != &request.space_id || kind != &write.object_type)
    {
        return Err(StoreError::Corrupt(format!(
            "object {} cannot change Space or type",
            write.edge_id
        )));
    }
    let canonical = canonical_object(write, &request.space_id)?;
    let canonical_json = serde_json::to_string(&canonical)?;
    let digest = sha256_hex(canonical_json.as_bytes());
    transaction.execute(
        "INSERT INTO canonical_objects(
            edge_id, space_id, object_type, canonical_json, canonical_digest,
            origin, generation, recorded_at_unix_ms, event_start,
            created_at_unix_ms, updated_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5, 'local', ?6, ?7, ?8, ?9, ?9)
         ON CONFLICT(edge_id) DO UPDATE SET
            canonical_json = excluded.canonical_json,
            canonical_digest = excluded.canonical_digest,
            origin = 'local', generation = excluded.generation,
            recorded_at_unix_ms = excluded.recorded_at_unix_ms,
            event_start = excluded.event_start,
            updated_at_unix_ms = excluded.updated_at_unix_ms",
        params![
            write.edge_id,
            request.space_id,
            write.object_type,
            canonical_json,
            digest,
            generation,
            write.recorded_at_unix_ms,
            write.event_start,
            request.now_unix_ms,
        ],
    )?;
    transaction.execute(
        "DELETE FROM tombstones WHERE edge_id = ?1",
        [&write.edge_id],
    )?;
    transaction.execute(
        "DELETE FROM object_labels WHERE edge_id = ?1",
        [&write.edge_id],
    )?;
    let mut labels = write.labels.clone();
    labels.retain(|label| !label.trim().is_empty());
    labels.sort();
    labels.dedup();
    for label in &labels {
        transaction.execute(
            "INSERT INTO object_labels(edge_id, label) VALUES(?1, ?2)",
            params![write.edge_id, label],
        )?;
    }
    if write.object_type == "Memory" {
        transaction.execute(
            "DELETE FROM relationships WHERE from_edge_id = ?1 AND relation_type = 'HAS_LABEL'",
            [&write.edge_id],
        )?;
    }
    if write.object_type == "Memory" {
        let properties = canonical.get("properties").unwrap_or(&canonical);
        super::enrichment::invalidate_memory_classification(
            transaction,
            &write.edge_id,
            properties
                .get("unit_type")
                .and_then(Value::as_str)
                .unwrap_or("context"),
            properties
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            request.now_unix_ms,
        )?;
        search::upsert_memory_projection(
            transaction,
            &write.edge_id,
            &request.space_id,
            properties
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            properties
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            &labels,
            write.recorded_at_unix_ms.unwrap_or(request.now_unix_ms),
            write.event_start.as_deref(),
        )?;
    }
    Ok(())
}

fn canonical_object(write: &ObjectWrite, space_id: &str) -> Result<Value, StoreError> {
    let mut fields = match canonicalize_json(write.canonical.clone()) {
        Value::Object(fields) => fields,
        _ => {
            return Err(StoreError::Corrupt(
                "canonical object must be a JSON object".to_string(),
            ))
        }
    };
    if fields.contains_key("properties") {
        let properties = fields
            .get_mut("properties")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| {
                StoreError::Corrupt("canonical properties must be an object".to_string())
            })?;
        properties.insert("id".to_string(), json!(write.edge_id));
        properties.insert("space_id".to_string(), json!(space_id));
        properties.insert("type".to_string(), json!(write.object_type));
    } else {
        fields.insert("id".to_string(), json!(write.edge_id));
        fields.insert("space_id".to_string(), json!(space_id));
        fields.insert("type".to_string(), json!(write.object_type));
    }
    Ok(canonicalize_json(Value::Object(fields)))
}

fn tombstone_object(
    transaction: &Transaction<'_>,
    request: &DomainMutationRequest,
    edge_id: &str,
    retention_until_unix_ms: i64,
    generation: i64,
) -> Result<(), StoreError> {
    let (space_id, digest): (String, String) = transaction
        .query_row(
            "SELECT space_id, canonical_digest FROM canonical_objects WHERE edge_id = ?1",
            [edge_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .ok_or_else(|| StoreError::ObjectNotFound(edge_id.to_string()))?;
    if space_id != request.space_id {
        return Err(StoreError::ObjectNotFound(edge_id.to_string()));
    }
    transaction.execute(
        "INSERT INTO tombstones(
            edge_id, causal_operation_id, deletion_generation, base_digest,
            retention_until_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(edge_id) DO UPDATE SET
            causal_operation_id = excluded.causal_operation_id,
            deletion_generation = excluded.deletion_generation,
            base_digest = excluded.base_digest,
            first_absence_snapshot = NULL,
            second_absence_snapshot = NULL,
            base_advanced = 0,
            retention_until_unix_ms = excluded.retention_until_unix_ms",
        params![
            edge_id,
            request.operation_id,
            generation,
            digest,
            retention_until_unix_ms,
        ],
    )?;
    transaction.execute("DELETE FROM object_search WHERE edge_id = ?1", [edge_id])?;
    Ok(())
}

fn put_relationship(
    transaction: &Transaction<'_>,
    request: &DomainMutationRequest,
    write: &RelationshipWrite,
    generation: i64,
) -> Result<(), StoreError> {
    require_active_object(transaction, &request.space_id, &write.from_edge_id)?;
    require_active_object(transaction, &request.space_id, &write.to_edge_id)?;
    let canonical = canonicalize_json(write.canonical.clone());
    let canonical_json = serde_json::to_string(&canonical)?;
    let digest = sha256_hex(canonical_json.as_bytes());
    transaction.execute(
        "INSERT INTO relationships(
            relationship_id, remote_identity, remote_id, from_edge_id,
            to_edge_id, relation_type, canonical_json, canonical_digest, generation
         ) VALUES(?1, 'local', NULL, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(relationship_id) DO UPDATE SET
            from_edge_id = excluded.from_edge_id,
            to_edge_id = excluded.to_edge_id,
            relation_type = excluded.relation_type,
            canonical_json = excluded.canonical_json,
            canonical_digest = excluded.canonical_digest,
            generation = excluded.generation",
        params![
            write.relationship_id,
            write.from_edge_id,
            write.to_edge_id,
            write.relation_type,
            canonical_json,
            digest,
            generation,
        ],
    )?;
    Ok(())
}

fn delete_relationship(
    transaction: &Transaction<'_>,
    request: &DomainMutationRequest,
    relationship_id: &str,
) -> Result<(), StoreError> {
    let source: Option<String> = transaction
        .query_row(
            "SELECT source.space_id FROM relationships AS relation
             JOIN canonical_objects AS source ON source.edge_id = relation.from_edge_id
             JOIN canonical_objects AS target ON target.edge_id = relation.to_edge_id
             WHERE relation.relationship_id = ?1 AND source.space_id = target.space_id",
            [relationship_id],
            |row| row.get(0),
        )
        .optional()?;
    if source.as_deref() != Some(request.space_id.as_str()) {
        return Err(StoreError::ObjectNotFound(relationship_id.to_string()));
    }
    transaction.execute(
        "DELETE FROM relationships WHERE relationship_id = ?1",
        [relationship_id],
    )?;
    Ok(())
}

fn merge_objects(
    transaction: &Transaction<'_>,
    request: &DomainMutationRequest,
    source_edge_id: &str,
    target_edge_id: &str,
    retention_until_unix_ms: i64,
    generation: i64,
) -> Result<(), StoreError> {
    if source_edge_id == target_edge_id {
        return Err(StoreError::Corrupt(
            "merge source and target must differ".to_string(),
        ));
    }
    let source_type = require_active_object(transaction, &request.space_id, source_edge_id)?;
    let target_type = require_active_object(transaction, &request.space_id, target_edge_id)?;
    if source_type != target_type {
        return Err(StoreError::Corrupt(
            "merge source and target types differ".to_string(),
        ));
    }
    transaction.execute(
        "UPDATE relationships SET from_edge_id = ?2, generation = ?3
         WHERE from_edge_id = ?1",
        params![source_edge_id, target_edge_id, generation],
    )?;
    transaction.execute(
        "UPDATE relationships SET to_edge_id = ?2, generation = ?3
         WHERE to_edge_id = ?1",
        params![source_edge_id, target_edge_id, generation],
    )?;
    transaction.execute(
        "INSERT OR IGNORE INTO object_labels(edge_id, label)
         SELECT ?2, label FROM object_labels WHERE edge_id = ?1",
        params![source_edge_id, target_edge_id],
    )?;
    tombstone_object(
        transaction,
        request,
        source_edge_id,
        retention_until_unix_ms,
        generation,
    )
}

fn rename_label_assignments(
    transaction: &Transaction<'_>,
    source_label: &str,
    target_label: &str,
) -> Result<(), StoreError> {
    if source_label.trim().is_empty() || target_label.trim().is_empty() {
        return Err(StoreError::Corrupt(
            "label assignment names must not be empty".to_string(),
        ));
    }
    transaction.execute(
        "INSERT OR IGNORE INTO object_labels(edge_id, label)
         SELECT edge_id, ?2 FROM object_labels WHERE label = ?1",
        params![source_label, target_label],
    )?;
    transaction.execute("DELETE FROM object_labels WHERE label = ?1", [source_label])?;
    Ok(())
}

fn delete_label_assignments(transaction: &Transaction<'_>, label: &str) -> Result<(), StoreError> {
    if label.trim().is_empty() {
        return Err(StoreError::Corrupt(
            "label assignment name must not be empty".to_string(),
        ));
    }
    transaction.execute("DELETE FROM object_labels WHERE label = ?1", [label])?;
    Ok(())
}

fn require_active_object(
    transaction: &Transaction<'_>,
    space_id: &str,
    edge_id: &str,
) -> Result<String, StoreError> {
    transaction
        .query_row(
            "SELECT object_type FROM canonical_objects AS object
             WHERE object.edge_id = ?1 AND object.space_id = ?2
               AND NOT EXISTS(
                   SELECT 1 FROM tombstones WHERE tombstones.edge_id = object.edge_id
               )",
            params![edge_id, space_id],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| StoreError::ObjectNotFound(edge_id.to_string()))
}

fn transition_operation_sync(
    inner: &StoreInner,
    transition: OperationTransition,
) -> Result<(), StoreError> {
    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    super::require_current_process(&transaction, inner.process_generation)?;
    let (state, receipt_id, receipt_json, operation, principal_id, space_id): (
        String,
        String,
        String,
        String,
        String,
        String,
    ) = transaction
        .query_row(
            "SELECT operation.state, operation.receipt_id, receipt.result_json,
                operation.operation, operation.principal_id, operation.space_id
             FROM operations AS operation
             JOIN receipts AS receipt ON receipt.receipt_id = operation.receipt_id
             WHERE operation.operation_id = ?1",
            [&transition.operation_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| StoreError::OperationNotFound(transition.operation_id.clone()))?;
    let current = OperationState::parse(&state)?;
    if current != transition.expected_state || !current.can_transition_to(transition.next_state) {
        return Err(StoreError::InvalidOperationTransition {
            operation_id: transition.operation_id,
            from: current.as_str().to_string(),
            to: transition.next_state.as_str().to_string(),
        });
    }
    if !transition.effects.is_empty() {
        let generation = schema::metadata_i64(&transaction, "store_generation")? + 1;
        let effect_request = DomainMutationRequest {
            receipt_id: receipt_id.clone(),
            operation_id: transition.operation_id.clone(),
            operation,
            operation_key: receipt_id.clone(),
            principal_id,
            space_id,
            subject_edge_id: String::new(),
            input: Value::Null,
            result: Value::Null,
            state: transition.next_state,
            effects: vec![],
            now_unix_ms: transition.now_unix_ms,
        };
        for effect in &transition.effects {
            apply_effect(&transaction, &effect_request, effect, generation)?;
        }
        schema::set_metadata_i64(&transaction, "store_generation", generation)?;
        if inner.production_owner {
            schema::set_metadata_i64(&transaction, "production_write_generation", generation)?;
        }
    }
    let result_json = transition
        .result
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let error_json = transition
        .error
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    let checkpoint_json = transition
        .checkpoint
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    transaction.execute(
        "UPDATE operations SET state = ?2,
            result_json = COALESCE(?3, result_json),
            error_json = ?4,
            checkpoint_json = COALESCE(?5, checkpoint_json),
            updated_at_unix_ms = ?6
         WHERE operation_id = ?1",
        params![
            transition.operation_id,
            transition.next_state.as_str(),
            result_json,
            error_json,
            checkpoint_json,
            transition.now_unix_ms,
        ],
    )?;
    if let Some(result) = transition.result {
        let mut outcome: DomainMutationOutcome = serde_json::from_str(&receipt_json)?;
        outcome.result = result;
        outcome.state = transition.next_state;
        transaction.execute(
            "UPDATE receipts SET result_json = ?2 WHERE receipt_id = ?1",
            params![receipt_id, serde_json::to_string(&outcome)?],
        )?;
    }
    transaction.commit()?;
    Ok(())
}

fn read_operation_sync(
    inner: &StoreInner,
    operation_id: &str,
) -> Result<Option<StoredOperation>, StoreError> {
    let connection = inner.connection()?;
    let row = connection
        .query_row(
            "SELECT operation_id, receipt_id, operation, principal_id, space_id,
                input_digest, state, checkpoint_json, result_json, error_json,
                cancel_requested, recovery_state, created_at_unix_ms, updated_at_unix_ms
             FROM operations WHERE operation_id = ?1",
            [operation_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, Option<String>>(7)?,
                    row.get::<_, Option<String>>(8)?,
                    row.get::<_, Option<String>>(9)?,
                    row.get::<_, i64>(10)?,
                    row.get::<_, String>(11)?,
                    row.get::<_, i64>(12)?,
                    row.get::<_, i64>(13)?,
                ))
            },
        )
        .optional()?;
    row.map(
        |(
            operation_id,
            receipt_id,
            operation,
            principal_id,
            space_id,
            input_digest,
            state,
            checkpoint_json,
            result_json,
            error_json,
            cancel_requested,
            recovery_state,
            created_at_unix_ms,
            updated_at_unix_ms,
        )| {
            Ok(StoredOperation {
                operation_id,
                receipt_id,
                operation,
                principal_id,
                space_id,
                input_digest,
                state: OperationState::parse(&state)?,
                checkpoint: checkpoint_json
                    .map(|value| serde_json::from_str(&value))
                    .transpose()?,
                result: result_json
                    .map(|value| serde_json::from_str(&value))
                    .transpose()?,
                error: error_json
                    .map(|value| serde_json::from_str(&value))
                    .transpose()?,
                cancel_requested: cancel_requested != 0,
                recovery_state,
                created_at_unix_ms,
                updated_at_unix_ms,
            })
        },
    )
    .transpose()
}
