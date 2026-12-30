mod cache;
mod cache_incremental;
mod delta;
mod enrichment;
mod import;
mod migration;
mod mutation;
mod mutation_status;
mod operator;
mod query;
mod retention;
pub use cache::CacheCheckpoint;
pub use cache_incremental::{
    CacheReadRepair, CacheRepairStatus, DiscoveryCheckpoint, DiscoveryPage,
};
pub use delta::{
    DeltaBatch, DeltaCursor, DeltaDeletion, DeltaObject, DeltaOutcome, DeltaRelationship,
};
pub(crate) use import::parse_timestamp_millis;
mod schema;
mod search;
mod sync;

pub use migration::{
    MigrationPass, PythonSpoolImportOptions, PythonSpoolImportReport, PythonSpoolRecord,
};
pub(crate) use operator::ActivationAttestation;
pub use operator::RollbackState;
use std::collections::BTreeMap;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::{Duration, Instant, SystemTime};

pub use enrichment::MemoryClassification;
pub(crate) use enrichment::MemoryClassificationJob;
pub use import::{ImportLimits, ImportMode, ImportOutcome, PublicationFault};
pub use mutation::{
    DomainMutationOutcome, DomainMutationRequest, MutationEffect, ObjectWrite, OperationState,
    OperationTransition, RelationshipWrite, StoredOperation,
};
pub use mutation_status::{
    LocalDurabilityClock, MutationStatus, RemoteConvergenceClock, RemoteConvergenceState,
};
pub use query::{
    ObjectQuery, RelationshipDirection, RelationshipQuery, SnapshotFreshness, StoreFreshness,
    StoredObject, StoredRelationship,
};
pub use retention::SyncArtifactPrune;
use rusqlite::backup::Backup;
use rusqlite::{params, Connection, ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior};
pub use search::{SearchPage, SearchQuery, SearchReceipt, SearchResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::{watch, Semaphore};
use uuid::Uuid;

use crate::observability::{StoreMetrics, StorePhase, StorePhaseMetrics, RECONCILIATION_STATES};

const DATABASE_NAME: &str = "store.sqlite3";
const LOCK_NAME: &str = "store.lock";
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const BLOCKING_LIMIT: usize = 4;
/// Status/passport snapshots may be reused for this long even without writes.
const RUNTIME_METRICS_CACHE_TTL: Duration = Duration::from_secs(5);
/// Do not retry a failed metrics refresh on every status request.
const RUNTIME_METRICS_FAILURE_TTL: Duration = Duration::from_secs(1);

/// When a freshly opened store proves its own integrity.
///
/// The check is a full-database scan (`PRAGMA integrity_check`). On this
/// deployment the store lives on a loop-mounted image where one 4K read costs
/// 10–40ms, so a synchronous scan delays every start by up to an hour — and an
/// hour of downtime is what a crash loop turns into (2026-12-21).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StartupVerification {
    /// Block startup on the full scan (CLI paths, tests).
    Sync,
    /// Start serving, verify in the background (`Store::verify_integrity`).
    Deferred,
    /// Do not verify at startup at all; `verify-store` stays available.
    Skip,
}

impl StartupVerification {
    /// `NMEM_EDGE_STARTUP_VERIFY=sync|deferred|off`, default `deferred`.
    pub fn from_env() -> Self {
        match std::env::var("NMEM_EDGE_STARTUP_VERIFY")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "sync" => Self::Sync,
            "off" | "skip" | "none" => Self::Skip,
            _ => Self::Deferred,
        }
    }
}

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("store path is insecure: {0}")]
    InsecurePath(String),
    #[error("store is already locked: {0}")]
    Locked(String),
    #[error("stale fencing generation: expected {expected}, received {received}")]
    StaleFence { expected: u64, received: u64 },
    #[error("receipt {0} was reused with different content")]
    ReceiptConflict(String),
    #[error("operation does not exist: {0}")]
    OperationNotFound(String),
    #[error("invalid operation transition for {operation_id}: {from} -> {to}")]
    InvalidOperationTransition {
        operation_id: String,
        from: String,
        to: String,
    },
    #[error("remote id {remote_identity}/{remote_id} is already assigned")]
    RemoteIdCollision {
        remote_identity: String,
        remote_id: String,
    },
    #[error("edge object does not exist: {0}")]
    ObjectNotFound(String),
    #[error("invalid store query: {0}")]
    InvalidQuery(String),
    #[error("store status unavailable: {0}")]
    StatusUnavailable(String),
    #[error("initial bootstrap is forbidden after admission")]
    AlreadyAdmitted,
    #[error("invalid import archive: {0}")]
    InvalidArchive(String),
    #[error("Python spool import failed: {0}")]
    PythonSpool(String),
    #[error("activation authority rejected: {0}")]
    Activation(String),
    #[error("unsupported schema version {found}, expected {expected}")]
    UnsupportedSchema { found: i64, expected: i64 },
    #[error("store integrity failure: {0}")]
    Corrupt(String),
    #[error("fault injection: {0}")]
    Injected(&'static str),
    #[error("filesystem operation failed at {path}: {source}")]
    Filesystem {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("SQLite operation failed: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("JSON operation failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("ZIP operation failed: {0}")]
    Zip(#[from] zip::result::ZipError),
    #[error("blocking store task failed: {0}")]
    Join(#[from] tokio::task::JoinError),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FenceToken {
    generation: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MutationFault {
    None,
    AfterObject,
    AfterLabels,
    AfterSearch,
    AfterEvent,
    AfterReceipt,
    AfterOutbox,
    BeforeCommit,
}

impl MutationFault {
    pub const ROLLBACK_POINTS: [Self; 7] = [
        Self::AfterObject,
        Self::AfterLabels,
        Self::AfterSearch,
        Self::AfterEvent,
        Self::AfterReceipt,
        Self::AfterOutbox,
        Self::BeforeCommit,
    ];
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MemoryAddRequest {
    pub receipt_id: String,
    pub edge_id: Option<String>,
    pub space_id: String,
    pub content: String,
    pub title: Option<String>,
    pub labels: Vec<String>,
    pub unit_type: Option<String>,
    pub recorded_at_unix_ms: i64,
    pub event_start: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MutationOutcome {
    pub edge_id: String,
    pub receipt_id: String,
    pub event_id: String,
    pub outbox_id: String,
    pub canonical_digest: String,
    pub generation: u64,
    pub replayed: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StoredSessionCapsule {
    pub session_id: String,
    pub protocol_version: String,
    pub principal_id: String,
    pub space_id: String,
    pub agent_id: String,
    pub source_app: String,
    pub context_binding_allowed: bool,
    pub agent_id_bound: bool,
    pub source_app_bound: bool,
    pub initialized_at_unix_ms: i64,
    pub updated_at_unix_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OutboxClaim {
    pub outbox_id: String,
    pub edge_id: String,
    pub operation_key: String,
    fence: FenceToken,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TombstoneRequest {
    pub edge_id: String,
    pub causal_operation_id: String,
    pub deletion_generation: u64,
    pub base_digest: String,
    pub retention_until_unix_ms: i64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StoreCounts {
    pub objects: u64,
    pub remote_aliases: u64,
    pub relationships: u64,
    pub operations: u64,
    pub receipts: u64,
    pub events: u64,
    pub outbox_pending: u64,
    pub outbox_applied: u64,
    pub tombstones: u64,
    pub import_snapshots: u64,
}

impl StoreCounts {
    pub fn committed_rows(&self) -> u64 {
        self.objects
            + self.remote_aliases
            + self.relationships
            + self.operations
            + self.receipts
            + self.events
            + self.outbox_pending
            + self.outbox_applied
            + self.tombstones
            + self.import_snapshots
    }
}

struct StoreInner {
    root: PathBuf,
    database_path: PathBuf,
    _process_lock: File,
    process_generation: u64,
    production_owner: bool,
    blocking: Arc<Semaphore>,
    local_work_tx: watch::Sender<u64>,
    phase_metrics: StorePhaseMetrics,
    integrity_verified: AtomicBool,
    /// Serialises writers inside this process; SQLite allows only one anyway.
    write_gate: tokio::sync::Mutex<()>,
    runtime_metrics_cache: Arc<RuntimeMetricsCache>,
}

struct RuntimeMetricsCache {
    state: StdMutex<RuntimeMetricsCacheState>,
    changed: watch::Sender<u64>,
}

#[derive(Default)]
struct RuntimeMetricsCacheState {
    entry: Option<RuntimeMetricsEntry>,
    failure: Option<RuntimeMetricsFailure>,
    in_flight: bool,
    revision: u64,
}

struct RuntimeMetricsEntry {
    local_work: u64,
    fingerprint: RuntimeMetricsFingerprint,
    captured_at: Instant,
    metrics: StoreMetrics,
}

struct RuntimeMetricsFailure {
    local_work: u64,
    fingerprint: RuntimeMetricsFingerprint,
    failed_at: Instant,
    message: String,
}

/// Cheap change detector for resources written outside this process (tests,
/// operator tools, a future second writer): SQLite updates the WAL mtime/size
/// on every commit, so a matching fingerprint and work generation means the
/// cached snapshot still describes the current files.
#[derive(Clone, Copy, Eq, PartialEq)]
struct RuntimeMetricsFingerprint {
    database_len: u64,
    database_mtime: Option<SystemTime>,
    wal_len: u64,
    wal_mtime: Option<SystemTime>,
}

#[derive(Clone)]
pub struct Store {
    inner: Arc<StoreInner>,
}

#[derive(Clone)]
pub(crate) struct WeakStore {
    inner: Weak<StoreInner>,
}

impl Store {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, StoreError> {
        Self::open_internal(root, false, None, StartupVerification::Sync)
    }

    /// Open a local store with an explicit integrity-verification policy.
    pub fn open_with_verification(
        root: impl AsRef<Path>,
        verification: StartupVerification,
    ) -> Result<Self, StoreError> {
        Self::open_internal(root, false, None, verification)
    }

    pub fn open_production(
        root: impl AsRef<Path>,
        target: &str,
        remote_writes_enabled: bool,
        remote_identity: Option<&str>,
    ) -> Result<Self, StoreError> {
        Self::open_internal(
            root,
            true,
            Some((target, remote_writes_enabled, remote_identity)),
            StartupVerification::Sync,
        )
    }

    /// Open the production store with an explicit integrity-verification policy.
    pub fn open_production_with_verification(
        root: impl AsRef<Path>,
        target: &str,
        remote_writes_enabled: bool,
        remote_identity: Option<&str>,
        verification: StartupVerification,
    ) -> Result<Self, StoreError> {
        Self::open_internal(
            root,
            true,
            Some((target, remote_writes_enabled, remote_identity)),
            verification,
        )
    }

    fn open_internal(
        root: impl AsRef<Path>,
        production_owner: bool,
        activation: Option<(&str, bool, Option<&str>)>,
        verification: StartupVerification,
    ) -> Result<Self, StoreError> {
        let root = root.as_ref();
        prepare_private_root(root)?;
        let process_lock = acquire_process_lock(&root.join(LOCK_NAME))?;
        recover_publication(root)?;
        let database_path = root.join(DATABASE_NAME);
        ensure_private_database_file(&database_path)?;
        let mut connection = open_connection(&database_path)?;
        schema::initialize(&mut connection)?;
        match verification {
            StartupVerification::Sync => verify_connection(&connection)?,
            StartupVerification::Deferred => eprintln!(
                "nmem-edge startup integrity verification deferred: serving first, scanning in the background"
            ),
            StartupVerification::Skip => eprintln!(
                "nmem-edge startup integrity verification disabled (NMEM_EDGE_STARTUP_VERIFY=off)"
            ),
        }
        if let Some((target, remote_writes_enabled, remote_identity)) = activation {
            operator::require_activation_authority(
                &connection,
                target,
                remote_writes_enabled,
                remote_identity,
            )?;
        }
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = schema::metadata_i64(&transaction, "process_generation")?;
        let process_generation = current
            .checked_add(1)
            .ok_or_else(|| StoreError::Corrupt("process generation overflow".to_string()))?;
        schema::set_metadata_i64(&transaction, "process_generation", process_generation)?;
        if production_owner
            && schema::metadata_i64(&transaction, "production_ownership_started")? == 0
        {
            let store_generation = schema::metadata_i64(&transaction, "store_generation")?;
            schema::set_metadata_i64(
                &transaction,
                "production_start_generation",
                store_generation,
            )?;
            schema::set_metadata_i64(&transaction, "production_ownership_started", 1)?;
        }
        transaction.execute(
            "UPDATE outbox
             SET state = 'pending', claimed_process_generation = NULL
             WHERE state = 'claimed'",
            [],
        )?;
        transaction.commit()?;
        sync_sqlite_sidecar_modes(&database_path)?;
        let (local_work_tx, _) = watch::channel(0);
        let (metrics_changed, _) = watch::channel(0);
        Ok(Self {
            inner: Arc::new(StoreInner {
                root: root.to_path_buf(),
                database_path,
                _process_lock: process_lock,
                process_generation: u64::try_from(process_generation)
                    .map_err(|_| StoreError::Corrupt("negative process generation".to_string()))?,
                production_owner,
                blocking: Arc::new(Semaphore::new(BLOCKING_LIMIT)),
                local_work_tx,
                phase_metrics: StorePhaseMetrics::default(),
                integrity_verified: AtomicBool::new(true),
                write_gate: tokio::sync::Mutex::new(()),
                runtime_metrics_cache: Arc::new(RuntimeMetricsCache {
                    state: StdMutex::new(RuntimeMetricsCacheState::default()),
                    changed: metrics_changed,
                }),
            }),
        })
    }

    pub fn database_path(&self) -> &Path {
        &self.inner.database_path
    }

    pub fn fence(&self) -> FenceToken {
        FenceToken {
            generation: self.inner.process_generation,
        }
    }

    pub(crate) fn subscribe_local_work(&self) -> watch::Receiver<u64> {
        self.inner.local_work_tx.subscribe()
    }

    #[cfg(test)]
    pub(crate) async fn hold_blocking_capacity(&self) -> Vec<tokio::sync::OwnedSemaphorePermit> {
        let mut permits = Vec::with_capacity(BLOCKING_LIMIT);
        for _ in 0..BLOCKING_LIMIT {
            permits.push(
                self.inner
                    .blocking
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("store blocking limiter must remain open"),
            );
        }
        permits
    }

    pub(crate) fn downgrade(&self) -> WeakStore {
        WeakStore {
            inner: Arc::downgrade(&self.inner),
        }
    }

    pub(crate) fn authority_scope(&self) -> (&Path, u64) {
        (&self.inner.database_path, self.inner.process_generation)
    }

    pub(crate) async fn save_session_capsule(
        &self,
        capsule: StoredSessionCapsule,
        capacity: usize,
    ) -> Result<(), StoreError> {
        let capacity = i64::try_from(capacity)
            .map_err(|_| StoreError::InvalidQuery("session capacity is too large".to_string()))?;
        if capacity <= 0 {
            return Err(StoreError::InvalidQuery(
                "session capacity must be positive".to_string(),
            ));
        }
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let current_session_id = capsule.session_id.clone();
            transaction.execute(
                "INSERT INTO mcp_session_capsules(
                    session_id, protocol_version, principal_id, space_id,
                    agent_id, source_app, context_binding_allowed,
                    agent_id_bound, source_app_bound, initialized_at_unix_ms,
                    updated_at_unix_ms
                 ) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT(session_id) DO UPDATE SET
                    protocol_version = excluded.protocol_version,
                    principal_id = excluded.principal_id,
                    space_id = excluded.space_id,
                    agent_id = excluded.agent_id,
                    source_app = excluded.source_app,
                    context_binding_allowed = excluded.context_binding_allowed,
                    agent_id_bound = excluded.agent_id_bound,
                    source_app_bound = excluded.source_app_bound,
                    updated_at_unix_ms = excluded.updated_at_unix_ms",
                params![
                    capsule.session_id,
                    capsule.protocol_version,
                    capsule.principal_id,
                    capsule.space_id,
                    capsule.agent_id,
                    capsule.source_app,
                    capsule.context_binding_allowed,
                    capsule.agent_id_bound,
                    capsule.source_app_bound,
                    capsule.initialized_at_unix_ms,
                    capsule.updated_at_unix_ms,
                ],
            )?;
            let count: i64 =
                transaction.query_row("SELECT COUNT(*) FROM mcp_session_capsules", [], |row| {
                    row.get(0)
                })?;
            let excess = count.saturating_sub(capacity);
            if excess > 0 {
                transaction.execute(
                    "DELETE FROM mcp_session_capsules
                     WHERE session_id IN (
                         SELECT session_id FROM mcp_session_capsules
                         WHERE session_id <> ?2
                         ORDER BY updated_at_unix_ms, session_id
                         LIMIT ?1
                     )",
                    params![excess, current_session_id],
                )?;
            }
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    pub(crate) async fn touch_session_capsule(
        &self,
        session_id: String,
        updated_at_unix_ms: i64,
    ) -> Result<bool, StoreError> {
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let changed = connection.execute(
                "UPDATE mcp_session_capsules
                 SET updated_at_unix_ms = MAX(updated_at_unix_ms, ?2)
                 WHERE session_id = ?1",
                params![session_id, updated_at_unix_ms],
            )?;
            Ok(changed == 1)
        })
        .await
    }

    pub(crate) async fn load_session_capsule(
        &self,
        session_id: &str,
    ) -> Result<Option<StoredSessionCapsule>, StoreError> {
        let session_id = session_id.to_string();
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            connection
                .query_row(
                    "SELECT session_id, protocol_version, principal_id, space_id,
                            agent_id, source_app, context_binding_allowed,
                            agent_id_bound, source_app_bound,
                            initialized_at_unix_ms, updated_at_unix_ms
                     FROM mcp_session_capsules WHERE session_id = ?1",
                    [&session_id],
                    |row| {
                        Ok(StoredSessionCapsule {
                            session_id: row.get(0)?,
                            protocol_version: row.get(1)?,
                            principal_id: row.get(2)?,
                            space_id: row.get(3)?,
                            agent_id: row.get(4)?,
                            source_app: row.get(5)?,
                            context_binding_allowed: row.get::<_, i64>(6)? != 0,
                            agent_id_bound: row.get::<_, i64>(7)? != 0,
                            source_app_bound: row.get::<_, i64>(8)? != 0,
                            initialized_at_unix_ms: row.get(9)?,
                            updated_at_unix_ms: row.get(10)?,
                        })
                    },
                )
                .optional()
                .map_err(StoreError::from)
        })
        .await
    }

    pub(crate) async fn delete_session_capsule(&self, session_id: &str) -> Result<(), StoreError> {
        let session_id = session_id.to_string();
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            connection.execute(
                "DELETE FROM mcp_session_capsules WHERE session_id = ?1",
                [&session_id],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn memory_add(
        &self,
        mut request: MemoryAddRequest,
        fault: MutationFault,
    ) -> Result<MutationOutcome, StoreError> {
        request.labels.sort();
        request.labels.dedup();
        self.run_blocking(move |inner| memory_add_sync(&inner, request, fault))
            .await
    }

    pub async fn assign_remote_id(
        &self,
        edge_id: &str,
        remote_identity: &str,
        remote_id: &str,
        fence: FenceToken,
    ) -> Result<(), StoreError> {
        let edge_id = edge_id.to_string();
        let remote_identity = remote_identity.to_string();
        let remote_id = remote_id.to_string();
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            require_fence(&transaction, fence)?;
            let object_type: String = transaction
                .query_row(
                    "SELECT object_type FROM canonical_objects WHERE edge_id = ?1",
                    [&edge_id],
                    |row| row.get(0),
                )
                .optional()?
                .ok_or_else(|| StoreError::ObjectNotFound(edge_id.clone()))?;
            let generation = schema::metadata_i64(&transaction, "store_generation")?;
            match transaction.execute(
                "INSERT INTO remote_aliases(
                    remote_identity, object_type, remote_id, edge_id, assigned_generation
                 ) VALUES(?1, ?2, ?3, ?4, ?5)",
                params![remote_identity, object_type, remote_id, edge_id, generation],
            ) {
                Ok(_) => {}
                Err(error) if is_constraint(&error) => {
                    let existing: Option<String> = transaction
                        .query_row(
                            "SELECT edge_id FROM remote_aliases
                             WHERE remote_identity = ?1 AND object_type = ?2 AND remote_id = ?3",
                            params![remote_identity, object_type, remote_id],
                            |row| row.get(0),
                        )
                        .optional()?;
                    if existing.as_deref() != Some(edge_id.as_str()) {
                        return Err(StoreError::RemoteIdCollision {
                            remote_identity,
                            remote_id,
                        });
                    }
                }
                Err(error) => return Err(error.into()),
            }
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn remote_id(
        &self,
        edge_id: &str,
        remote_identity: &str,
    ) -> Result<Option<String>, StoreError> {
        let edge_id = edge_id.to_string();
        let remote_identity = remote_identity.to_string();
        self.run_blocking(move |inner| {
            inner
                .connection()?
                .query_row(
                    "SELECT remote_id FROM remote_aliases
                     WHERE edge_id = ?1 AND remote_identity = ?2",
                    params![edge_id, remote_identity],
                    |row| row.get(0),
                )
                .optional()
                .map_err(StoreError::from)
        })
        .await
    }

    pub async fn claim_outbox(&self, fence: FenceToken) -> Result<Option<OutboxClaim>, StoreError> {
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            require_fence(&transaction, fence)?;
            let row: Option<(String, String, String)> = transaction
                .query_row(
                    "SELECT outbox_id, edge_id, operation_key
                     FROM outbox WHERE state = 'pending'
                     ORDER BY created_at_unix_ms, outbox_id LIMIT 1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            let Some((outbox_id, edge_id, operation_key)) = row else {
                transaction.commit()?;
                return Ok(None);
            };
            transaction.execute(
                "UPDATE outbox
                 SET state = 'claimed', claimed_process_generation = ?2
                 WHERE outbox_id = ?1 AND state = 'pending'",
                params![outbox_id, fence.generation],
            )?;
            transaction.commit()?;
            Ok(Some(OutboxClaim {
                outbox_id,
                edge_id,
                operation_key,
                fence,
            }))
        })
        .await
    }

    pub async fn complete_outbox(
        &self,
        claim: &OutboxClaim,
        result_digest: &str,
    ) -> Result<(), StoreError> {
        let claim = claim.clone();
        let result_digest = result_digest.to_string();
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            require_fence(&transaction, claim.fence)?;
            let changed = transaction.execute(
                "UPDATE outbox
                 SET state = 'applied', result_digest = ?2,
                     updated_at_unix_ms = updated_at_unix_ms + 1
                 WHERE outbox_id = ?1 AND state = 'claimed'
                   AND claimed_process_generation = ?3",
                params![claim.outbox_id, result_digest, claim.fence.generation],
            )?;
            if changed != 1 {
                return Err(StoreError::Corrupt(format!(
                    "outbox claim {} is not current",
                    claim.outbox_id
                )));
            }
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn create_tombstone(&self, request: TombstoneRequest) -> Result<(), StoreError> {
        self.run_blocking_write(move |inner| {
            if request.base_digest.len() != 64 {
                return Err(StoreError::Corrupt(
                    "tombstone base digest must be SHA-256".to_string(),
                ));
            }
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if !object_exists(&transaction, &request.edge_id)? {
                return Err(StoreError::ObjectNotFound(request.edge_id));
            }
            transaction.execute(
                "INSERT INTO tombstones(
                    edge_id, causal_operation_id, deletion_generation, base_digest,
                    retention_until_unix_ms
                 ) VALUES(?1, ?2, ?3, ?4, ?5)",
                params![
                    request.edge_id,
                    request.causal_operation_id,
                    request.deletion_generation,
                    request.base_digest,
                    request.retention_until_unix_ms
                ],
            )?;
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn mark_tombstone_remote_absence(
        &self,
        edge_id: &str,
        snapshot_id: &str,
    ) -> Result<(), StoreError> {
        let edge_id = edge_id.to_string();
        let snapshot_id = snapshot_id.to_string();
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let first: Option<String> = connection
                .query_row(
                    "SELECT first_absence_snapshot FROM tombstones WHERE edge_id = ?1",
                    [&edge_id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            let changed = if first.is_none() {
                connection.execute(
                    "UPDATE tombstones SET first_absence_snapshot = ?2 WHERE edge_id = ?1",
                    params![edge_id, snapshot_id],
                )?
            } else if first.as_deref() != Some(snapshot_id.as_str()) {
                connection.execute(
                    "UPDATE tombstones SET second_absence_snapshot = ?2 WHERE edge_id = ?1",
                    params![edge_id, snapshot_id],
                )?
            } else {
                1
            };
            if changed != 1 {
                return Err(StoreError::ObjectNotFound(edge_id));
            }
            Ok(())
        })
        .await
    }

    pub async fn mark_tombstone_base_advanced(&self, edge_id: &str) -> Result<(), StoreError> {
        let edge_id = edge_id.to_string();
        self.run_blocking(move |inner| {
            let changed = inner.connection()?.execute(
                "UPDATE tombstones SET base_advanced = 1 WHERE edge_id = ?1",
                [&edge_id],
            )?;
            if changed != 1 {
                return Err(StoreError::ObjectNotFound(edge_id));
            }
            Ok(())
        })
        .await
    }

    pub async fn cancel_outbox_for_edge(&self, edge_id: &str) -> Result<(), StoreError> {
        let edge_id = edge_id.to_string();
        self.run_blocking(move |inner| {
            inner.connection()?.execute(
                "UPDATE outbox SET state = 'cancelled'
                 WHERE edge_id = ?1 AND state IN ('pending', 'claimed')",
                [&edge_id],
            )?;
            Ok(())
        })
        .await
    }

    /// Object id of the cached owner space-profile document.
    pub const SPACE_PROFILES_OBJECT_ID: &'static str = "setting_space_profiles";

    /// Caches the owner's `list_spaces` payload as a local `Setting` object.
    ///
    /// The owner's export contract carries no space metadata, so the gateway
    /// learns space names, aliases, retrieval mode, and usage by asking the owner
    /// during synchronization and keeping the answer here for the time the owner
    /// is unreachable.
    pub async fn cache_space_profiles(
        &self,
        profiles: Value,
        remote_identity: &str,
        now_unix_ms: i64,
    ) -> Result<(), StoreError> {
        let remote_identity = remote_identity.to_string();
        self.run_blocking_write(move |inner| {
            let mut connection = inner.connection()?;
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            crate::store::require_current_process(&transaction, inner.process_generation)?;
            let document = json!({
                "remoteIdentity": remote_identity,
                "fetchedAtUnixMs": now_unix_ms,
                "profiles": profiles,
            });
            let encoded = document.to_string();
            let digest = sha256_hex(encoded.as_bytes());
            let generation = schema::metadata_i64(&transaction, "store_generation")?;
            transaction.execute(
                "INSERT INTO canonical_objects(
                    edge_id, space_id, object_type, canonical_json, canonical_digest,
                    origin, generation, created_at_unix_ms, updated_at_unix_ms
                 ) VALUES(?1, 'default', 'Setting', ?2, ?3, 'local', ?4, ?5, ?5)
                 ON CONFLICT(edge_id) DO UPDATE SET
                    canonical_json = excluded.canonical_json,
                    canonical_digest = excluded.canonical_digest,
                    updated_at_unix_ms = excluded.updated_at_unix_ms",
                params![
                    Store::SPACE_PROFILES_OBJECT_ID,
                    encoded,
                    digest,
                    generation,
                    now_unix_ms
                ],
            )?;
            transaction.commit()?;
            Ok(())
        })
        .await
    }

    /// Reads the cached owner space-profile document, if one was fetched.
    pub async fn cached_space_profiles(&self) -> Result<Option<Value>, StoreError> {
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let document: Option<String> = connection
                .query_row(
                    "SELECT canonical_json FROM canonical_objects
                     WHERE object_type = 'Setting' AND edge_id = ?1",
                    params![Store::SPACE_PROFILES_OBJECT_ID],
                    |row| row.get(0),
                )
                .optional()?;
            Ok(document.and_then(|text| serde_json::from_str(&text).ok()))
        })
        .await
    }

    pub async fn collect_tombstones(&self, now_unix_ms: i64) -> Result<u64, StoreError> {
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let changed = connection.execute(
                "DELETE FROM tombstones
                 WHERE retention_until_unix_ms <= ?1
                   AND first_absence_snapshot IS NOT NULL
                   AND second_absence_snapshot IS NOT NULL
                   AND first_absence_snapshot <> second_absence_snapshot
                   AND base_advanced = 1
                   AND NOT EXISTS(
                       SELECT 1 FROM outbox
                       WHERE outbox.edge_id = tombstones.edge_id
                         AND outbox.state IN ('pending', 'claimed')
                   )
                   AND NOT EXISTS(
                       SELECT 1 FROM conflicts
                       WHERE conflicts.edge_id = tombstones.edge_id
	                         AND conflicts.state IN ('open', 'resolution_pending')
                   )",
                [now_unix_ms],
            )?;
            Ok(changed as u64)
        })
        .await
    }

    pub async fn counts(&self) -> Result<StoreCounts, StoreError> {
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            Ok(StoreCounts {
                objects: table_count(&connection, "canonical_objects")?,
                remote_aliases: table_count(&connection, "remote_aliases")?,
                relationships: table_count(&connection, "relationships")?,
                operations: table_count(&connection, "operations")?,
                receipts: table_count(&connection, "receipts")?,
                events: table_count(&connection, "operation_events")?,
                outbox_pending: query_count(
                    &connection,
                    "SELECT COUNT(*) FROM outbox WHERE state IN ('pending', 'claimed')",
                )?,
                outbox_applied: query_count(
                    &connection,
                    "SELECT COUNT(*) FROM outbox WHERE state = 'applied'",
                )?,
                tombstones: table_count(&connection, "tombstones")?,
                import_snapshots: table_count(&connection, "import_snapshots")?,
            })
        })
        .await
    }

    pub(crate) async fn runtime_metrics(
        &self,
        now_unix_ms: i64,
        expected_remote_identity: Option<&str>,
    ) -> Result<StoreMetrics, StoreError> {
        let cache_initialized = match expected_remote_identity {
            Some(identity) => self.cache_checkpoint(identity).await?.is_some(),
            None => false,
        };
        let expected_remote_identity = expected_remote_identity.map(str::to_string);
        self.run_blocking(move |inner| {
            let connection = inner.connection()?;
            let (outbox_pending, oldest): (u64, Option<i64>) = connection.query_row(
                "SELECT COUNT(*), MIN(created_at_unix_ms) FROM outbox
                 WHERE state IN ('pending', 'claimed')",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let store_generation =
                u64::try_from(schema::metadata_i64(&connection, "store_generation")?)
                    .map_err(|_| StoreError::Corrupt("negative store generation".to_string()))?;
            let index_missing_objects = query_count(
                &connection,
                "SELECT COUNT(*) FROM (
                     SELECT object.edge_id FROM canonical_objects AS object
                     WHERE object.object_type = 'Memory'
                       AND NOT EXISTS(
                           SELECT 1 FROM tombstones
                           WHERE tombstones.edge_id = object.edge_id
                       )
                     EXCEPT
                     SELECT search.edge_id FROM object_search AS search
                 )",
            )?;
            let index_stale_entries = query_count(
                &connection,
                "SELECT COUNT(*) FROM (
                     SELECT search.edge_id FROM object_search AS search
                     EXCEPT
                     SELECT object.edge_id FROM canonical_objects AS object
                     WHERE object.object_type = 'Memory'
                       AND NOT EXISTS(
                           SELECT 1 FROM tombstones
                           WHERE tombstones.edge_id = object.edge_id
                       )
                 )",
            )?;
            // Search projection writes share the canonical mutation transaction.
            let index_generation = if index_missing_objects == 0 && index_stale_entries == 0 {
                store_generation
            } else {
                0
            };
            let remote_converged_generation = u64::try_from(schema::metadata_i64(
                &connection,
                "remote_converged_generation",
            )?)
            .map_err(|_| StoreError::Corrupt("negative convergence generation".to_string()))?;
            let remote_converged_at_unix_ms =
                schema::metadata_i64(&connection, "remote_converged_at_unix_ms")?;
            let mut reconciliation_runs = [0_u64; RECONCILIATION_STATES.len()];
            let mut statement = connection
                .prepare("SELECT state, COUNT(*) FROM sync_runs GROUP BY state ORDER BY state")?;
            let rows = statement.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
            })?;
            for row in rows {
                let (state, count) = row?;
                let index = RECONCILIATION_STATES
                    .iter()
                    .position(|candidate| *candidate == state)
                    .unwrap_or(RECONCILIATION_STATES.len() - 1);
                reconciliation_runs[index] = reconciliation_runs[index].saturating_add(count);
            }
            drop(statement);
            let mut snapshot_statement = connection.prepare(
                "SELECT manifest_json, entry_manifest_json
                 FROM import_snapshots
                 WHERE ?1 IS NULL OR remote_identity = ?1
                 ORDER BY imported_generation DESC",
            )?;
            let snapshot_rows = snapshot_statement
                .query_map([expected_remote_identity], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?;
            let mut replica_initialized = cache_initialized;
            for row in snapshot_rows {
                let (manifest_json, entry_manifest_json) = row?;
                if import::persisted_snapshot_has_complete_coverage(
                    &manifest_json,
                    &entry_manifest_json,
                )? {
                    replica_initialized = true;
                    break;
                }
            }
            let database_bytes = fs::metadata(&inner.database_path)
                .map(|metadata| metadata.len())
                .unwrap_or_default();
            let mut wal_path = inner.database_path.as_os_str().to_os_string();
            wal_path.push("-wal");
            let wal_bytes = fs::metadata(PathBuf::from(wal_path))
                .map(|metadata| metadata.len())
                .unwrap_or_default();
            let page_size =
                connection.query_row("PRAGMA page_size", [], |row| row.get::<_, u64>(0))?;
            let freelist_pages =
                connection.query_row("PRAGMA freelist_count", [], |row| row.get::<_, u64>(0))?;
            Ok(StoreMetrics {
                objects: table_count(&connection, "canonical_objects")?,
                outbox_pending,
                outbox_oldest_age_ms: oldest
                    .map(|created| now_unix_ms.saturating_sub(created))
                    .and_then(|age| u64::try_from(age).ok())
                    .unwrap_or_default(),
                unresolved_conflicts: query_count(
                    &connection,
                    "SELECT COUNT(*) FROM conflicts
	                     WHERE state IN ('open', 'resolution_pending')",
                )?,
                tombstones: table_count(&connection, "tombstones")?,
                store_generation,
                index_generation,
                index_missing_objects,
                index_stale_entries,
                remote_converged_generation,
                remote_converged_at_unix_ms,
                replica_initialized,
                integrity_verified: inner.integrity_verified.load(Ordering::Relaxed),
                database_bytes,
                wal_bytes,
                freelist_bytes: page_size.saturating_mul(freelist_pages),
                retained_snapshots: query_count(
                    &connection,
                    "SELECT COUNT(*) FROM remote_snapshots",
                )?,
                retained_decisions: query_count(
                    &connection,
                    "SELECT COUNT(*) FROM sync_decisions",
                )?,
                retained_attempts: query_count(&connection, "SELECT COUNT(*) FROM sync_attempts")?,
                reconciliation_runs,
            })
        })
        .await
    }

    /// Cached/single-flight view of `runtime_metrics` for status and passports.
    ///
    /// Status endpoints and every tool call attach a capability passport. The
    /// full snapshot used to run under a 1s timeout; cancelling the future left
    /// its blocking SQLite scan running (the runtime cannot cancel
    /// `spawn_blocking`), so under slow storage requests accumulated scans until
    /// the 4-slot blocking pool was saturated and every writer queued behind it
    /// (2026-12-30 on d2). Now at most one refresh runs at a time, its result is
    /// cached, and a timed-out caller simply returns while the shared refresh
    /// finishes and populates the cache.
    pub(crate) async fn runtime_metrics_cached(
        &self,
        now_unix_ms: i64,
        expected_remote_identity: Option<&str>,
    ) -> Result<StoreMetrics, StoreError> {
        let cache = Arc::clone(&self.inner.runtime_metrics_cache);
        let mut changed = cache.changed.subscribe();
        loop {
            let local_work = *self.inner.local_work_tx.borrow();
            let fingerprint = self.runtime_metrics_fingerprint();
            let (stale, start) = {
                let mut state = cache
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let matching = state.entry.as_ref().filter(|entry| {
                    entry.local_work == local_work && entry.fingerprint == fingerprint
                });
                if let Some(entry) = matching {
                    if entry.captured_at.elapsed() < RUNTIME_METRICS_CACHE_TTL {
                        return Ok(entry.metrics);
                    }
                }
                if let Some(failure) = state.failure.as_ref().filter(|failure| {
                    failure.local_work == local_work
                        && failure.fingerprint == fingerprint
                        && failure.failed_at.elapsed() < RUNTIME_METRICS_FAILURE_TTL
                }) {
                    return Err(StoreError::StatusUnavailable(failure.message.clone()));
                }
                let stale = matching.map(|entry| entry.metrics);
                let start = !state.in_flight;
                if start {
                    state.in_flight = true;
                }
                (stale, start)
            };
            if start {
                self.spawn_runtime_metrics_refresh(
                    Arc::clone(&cache),
                    local_work,
                    fingerprint,
                    now_unix_ms,
                    expected_remote_identity,
                );
            }
            if let Some(stale) = stale {
                return Ok(stale);
            }
            if changed.changed().await.is_err() {
                return Err(StoreError::StatusUnavailable(
                    "metrics cache channel closed".to_string(),
                ));
            }
        }
    }

    fn runtime_metrics_fingerprint(&self) -> RuntimeMetricsFingerprint {
        fn file_state(path: &Path) -> (u64, Option<SystemTime>) {
            fs::metadata(path)
                .map(|metadata| (metadata.len(), metadata.modified().ok()))
                .unwrap_or((0, None))
        }
        let mut wal = self.inner.database_path.as_os_str().to_os_string();
        wal.push("-wal");
        let (database_len, database_mtime) = file_state(&self.inner.database_path);
        let (wal_len, wal_mtime) = file_state(Path::new(&wal));
        RuntimeMetricsFingerprint {
            database_len,
            database_mtime,
            wal_len,
            wal_mtime,
        }
    }

    fn spawn_runtime_metrics_refresh(
        &self,
        cache: Arc<RuntimeMetricsCache>,
        local_work: u64,
        fingerprint: RuntimeMetricsFingerprint,
        now_unix_ms: i64,
        expected_remote_identity: Option<&str>,
    ) {
        let weak = self.downgrade();
        let identity = expected_remote_identity.map(str::to_owned);
        tokio::spawn(async move {
            let result = match weak.upgrade() {
                Some(store) => {
                    store
                        .runtime_metrics(now_unix_ms, identity.as_deref())
                        .await
                }
                None => Err(StoreError::StatusUnavailable(
                    "store dropped before metrics refresh".to_string(),
                )),
            };
            let mut state = cache
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.in_flight = false;
            state.revision = state.revision.wrapping_add(1);
            let revision = state.revision;
            match result {
                Ok(metrics) => {
                    state.entry = Some(RuntimeMetricsEntry {
                        local_work,
                        fingerprint,
                        captured_at: Instant::now(),
                        metrics,
                    });
                    state.failure = None;
                }
                Err(error) => {
                    state.failure = Some(RuntimeMetricsFailure {
                        local_work,
                        fingerprint,
                        failed_at: Instant::now(),
                        message: error.to_string(),
                    });
                }
            }
            drop(state);
            let _ = cache.changed.send(revision);
        });
    }

    pub(crate) fn phase_metrics(&self) -> &StorePhaseMetrics {
        &self.inner.phase_metrics
    }

    pub(crate) fn observe_phase(&self, phase: StorePhase, succeeded: bool, started: Instant) {
        self.inner
            .phase_metrics
            .observe(phase, succeeded, started.elapsed());
    }

    pub async fn is_admitted(&self) -> Result<bool, StoreError> {
        self.run_blocking(move |inner| {
            Ok(schema::metadata_i64(&inner.connection()?, "admitted")? == 1)
        })
        .await
    }

    pub async fn verify_integrity(&self) -> Result<(), StoreError> {
        let result = self
            .run_blocking(move |inner| verify_connection(&inner.connection()?))
            .await;
        self.inner
            .integrity_verified
            .store(result.is_ok(), Ordering::Relaxed);
        result
    }

    pub async fn canonical_digest(&self) -> Result<String, StoreError> {
        self.run_blocking(move |inner| canonical_store_digest(&inner.connection()?))
            .await
    }

    pub async fn backup_to(&self, destination: impl AsRef<Path>) -> Result<(), StoreError> {
        let destination = destination.as_ref().to_path_buf();
        self.run_blocking(move |inner| {
            validate_absolute_normalized(&destination)?;
            if let Some(parent) = destination.parent() {
                validate_private_directory(parent)?;
            }
            create_private_file(&destination)?;
            let source = inner.connection()?;
            let mut target = Connection::open(&destination)?;
            {
                let backup = Backup::new(&source, &mut target)?;
                backup.run_to_completion(128, Duration::from_millis(5), None)?;
            }
            verify_connection(&target)?;
            File::open(&destination)
                .and_then(|file| file.sync_all())
                .map_err(|source| fs_error(&destination, source))?;
            Ok(())
        })
        .await
    }

    pub fn verify_database(path: impl AsRef<Path>) -> Result<(), StoreError> {
        let path = path.as_ref();
        let connection = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        verify_connection(&connection)
    }

    /// Runs one *write* operation, serialised against other writers in this
    /// process.
    ///
    /// SQLite already allows a single writer; letting several blocking tasks
    /// race for `BEGIN IMMEDIATE` on a slow volume (a loop-mounted image with
    /// 10ms random reads) turned routine contention into `database is locked`
    /// and, on 2026-12-21, into a fatal exit. Queue here, and keep
    /// `busy_timeout` for the other processes that share the store.
    async fn run_blocking_write<T, F>(&self, operation: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(Arc<StoreInner>) -> Result<T, StoreError> + Send + 'static,
    {
        let waited = Instant::now();
        let _gate = self.inner.write_gate.lock().await;
        if waited.elapsed() > Duration::from_secs(1) {
            eprintln!(
                "nmem-edge store write queued {:?} behind another writer",
                waited.elapsed()
            );
        }
        // `write_gate` already serialises writers to one operation. Do not queue
        // behind the shared blocking semaphore: slow read/status scans occupying
        // all four permits used to hold the write gate hostage for minutes.
        let inner = Arc::clone(&self.inner);
        let execution_started = Instant::now();
        let result = tokio::task::spawn_blocking(move || {
            let result = operation(Arc::clone(&inner));
            if let Err(error) = &result {
                if is_integrity_failure(error)
                    && inner.integrity_verified.swap(false, Ordering::Relaxed)
                {
                    eprintln!(
                        "nmem-edge store integrity marked unverified after error: {}",
                        error
                    );
                }
            }
            result
        })
        .await;
        self.inner.phase_metrics.observe(
            StorePhase::BlockingExecution,
            matches!(&result, Ok(Ok(_))),
            execution_started.elapsed(),
        );
        result?
    }

    /// Runs one store operation on a blocking thread.
    async fn run_blocking<T, F>(&self, operation: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(Arc<StoreInner>) -> Result<T, StoreError> + Send + 'static,
    {
        let queue_started = Instant::now();
        let permit = self.inner.blocking.clone().acquire_owned().await;
        self.inner.phase_metrics.observe(
            StorePhase::BlockingQueue,
            permit.is_ok(),
            queue_started.elapsed(),
        );
        let permit =
            permit.map_err(|_| StoreError::Corrupt("blocking task limiter closed".to_string()))?;
        let inner = Arc::clone(&self.inner);
        let execution_started = Instant::now();
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let result = operation(Arc::clone(&inner));
            if let Err(error) = &result {
                if is_integrity_failure(error)
                    && inner.integrity_verified.swap(false, Ordering::Relaxed)
                {
                    eprintln!(
                        "nmem-edge store integrity marked unverified after error: {}",
                        error
                    );
                }
            }
            result
        })
        .await;
        self.inner.phase_metrics.observe(
            StorePhase::BlockingExecution,
            matches!(&result, Ok(Ok(_))),
            execution_started.elapsed(),
        );
        result?
    }
}

impl WeakStore {
    pub(crate) fn upgrade(&self) -> Option<Store> {
        self.inner.upgrade().map(|inner| Store { inner })
    }
}

impl StoreInner {
    fn connection(&self) -> Result<Connection, StoreError> {
        open_connection(&self.database_path)
    }

    fn notify_local_work(&self) {
        self.local_work_tx
            .send_modify(|generation| *generation = generation.saturating_add(1));
    }
}

fn memory_add_sync(
    inner: &StoreInner,
    request: MemoryAddRequest,
    fault: MutationFault,
) -> Result<MutationOutcome, StoreError> {
    if request.receipt_id.is_empty()
        || request.space_id.is_empty()
        || request.content.is_empty()
        || request.content.len() > 32_768
    {
        return Err(StoreError::Corrupt(
            "memory_add requires bounded receipt, Space, and content".to_string(),
        ));
    }
    let edge_id = request
        .edge_id
        .clone()
        .unwrap_or_else(|| format!("edge_{}", Uuid::new_v4().simple()));
    let canonical = canonicalize_json(json!({
        "content": request.content,
        "event_start": request.event_start,
        "id": edge_id,
        "importance": 0.5,
        "labels": request.labels,
        "space_id": request.space_id,
        "title": request.title,
        "type": "Memory",
        "unit_type": request.unit_type,
    }));
    let canonical_json = serde_json::to_string(&canonical)?;
    let canonical_digest = sha256_hex(canonical_json.as_bytes());
    let payload_digest = sha256_hex(
        serde_json::to_string(&canonicalize_json(serde_json::to_value(&request)?))?.as_bytes(),
    );

    let mut connection = inner.connection()?;
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    require_current_process(&transaction, inner.process_generation)?;
    if let Some((stored_digest, result_json)) = transaction
        .query_row(
            "SELECT payload_digest, result_json FROM receipts WHERE receipt_id = ?1",
            [&request.receipt_id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?
    {
        if stored_digest != payload_digest {
            return Err(StoreError::ReceiptConflict(request.receipt_id));
        }
        let mut outcome: MutationOutcome = serde_json::from_str(&result_json)?;
        outcome.replayed = true;
        transaction.commit()?;
        return Ok(outcome);
    }
    if object_exists(&transaction, &edge_id)? {
        return Err(StoreError::ReceiptConflict(request.receipt_id));
    }
    let generation = schema::metadata_i64(&transaction, "store_generation")? + 1;
    let event_id = format!("event_{}", Uuid::new_v4().simple());
    let outbox_id = format!("outbox_{}", Uuid::new_v4().simple());
    let now = request.recorded_at_unix_ms;
    transaction.execute(
        "INSERT INTO canonical_objects(
            edge_id, space_id, object_type, canonical_json, canonical_digest,
            origin, generation, recorded_at_unix_ms, event_start,
            created_at_unix_ms, updated_at_unix_ms
         ) VALUES(?1, ?2, 'Memory', ?3, ?4, 'local', ?5, ?6, ?7, ?6, ?6)",
        params![
            edge_id,
            request.space_id,
            canonical_json,
            canonical_digest,
            generation,
            now,
            request.event_start
        ],
    )?;
    inject(fault, MutationFault::AfterObject, "after canonical object")?;
    for label in &request.labels {
        transaction.execute(
            "INSERT INTO object_labels(edge_id, label) VALUES(?1, ?2)",
            params![edge_id, label],
        )?;
    }
    inject(fault, MutationFault::AfterLabels, "after labels")?;
    search::upsert_memory_projection(
        &transaction,
        &edge_id,
        &request.space_id,
        request.title.as_deref().unwrap_or_default(),
        &request.content,
        &request.labels,
        now,
        request.event_start.as_deref(),
    )?;
    inject(fault, MutationFault::AfterSearch, "after search projection")?;
    let event_json = serde_json::to_string(&json!({
        "canonical_digest": canonical_digest,
        "edge_id": edge_id,
        "operation": "memory_add",
        "receipt_id": request.receipt_id,
    }))?;
    transaction.execute(
        "INSERT INTO operation_events(
            event_id, receipt_id, operation, edge_id, generation,
            event_json, occurred_at_unix_ms
         ) VALUES(?1, ?2, 'memory_add', ?3, ?4, ?5, ?6)",
        params![
            event_id,
            request.receipt_id,
            edge_id,
            generation,
            event_json,
            now
        ],
    )?;
    inject(fault, MutationFault::AfterEvent, "after operation event")?;
    let outcome = MutationOutcome {
        edge_id: edge_id.clone(),
        receipt_id: request.receipt_id.clone(),
        event_id: event_id.clone(),
        outbox_id: outbox_id.clone(),
        canonical_digest,
        generation: u64::try_from(generation)
            .map_err(|_| StoreError::Corrupt("negative store generation".to_string()))?,
        replayed: false,
    };
    transaction.execute(
        "INSERT INTO receipts(
            receipt_id, operation, payload_digest, result_json,
            edge_id, event_id, committed_at_unix_ms
         ) VALUES(?1, 'memory_add', ?2, ?3, ?4, ?5, ?6)",
        params![
            request.receipt_id,
            payload_digest,
            serde_json::to_string(&outcome)?,
            edge_id,
            event_id,
            now
        ],
    )?;
    inject(fault, MutationFault::AfterReceipt, "after receipt")?;
    transaction.execute(
        "INSERT INTO outbox(
            outbox_id, operation_key, edge_id, event_id, state,
            created_at_unix_ms, updated_at_unix_ms
         ) VALUES(?1, ?2, ?3, ?4, 'pending', ?5, ?5)",
        params![outbox_id, request.receipt_id, edge_id, event_id, now],
    )?;
    inject(fault, MutationFault::AfterOutbox, "after outbox")?;
    schema::set_metadata_i64(&transaction, "store_generation", generation)?;
    schema::set_metadata_i64(&transaction, "admitted", 1)?;
    if inner.production_owner {
        schema::set_metadata_i64(&transaction, "production_write_generation", generation)?;
    }
    inject(fault, MutationFault::BeforeCommit, "before commit")?;
    transaction.commit()?;
    inner.notify_local_work();
    sync_sqlite_sidecar_modes(&inner.database_path)?;
    Ok(outcome)
}

fn inject(
    actual: MutationFault,
    expected: MutationFault,
    label: &'static str,
) -> Result<(), StoreError> {
    if actual == expected {
        Err(StoreError::Injected(label))
    } else {
        Ok(())
    }
}

fn require_fence(connection: &Connection, fence: FenceToken) -> Result<(), StoreError> {
    require_current_process(connection, fence.generation)
}

fn require_current_process(connection: &Connection, received: u64) -> Result<(), StoreError> {
    let expected = u64::try_from(schema::metadata_i64(connection, "process_generation")?)
        .map_err(|_| StoreError::Corrupt("negative process generation".to_string()))?;
    if expected != received {
        return Err(StoreError::StaleFence { expected, received });
    }
    Ok(())
}

fn object_exists(connection: &Connection, edge_id: &str) -> Result<bool, StoreError> {
    connection
        .query_row(
            "SELECT 1 FROM canonical_objects WHERE edge_id = ?1",
            [edge_id],
            |_| Ok(()),
        )
        .optional()
        .map(|value| value.is_some())
        .map_err(StoreError::from)
}

fn table_count(connection: &Connection, table: &str) -> Result<u64, StoreError> {
    let allowed = [
        "canonical_objects",
        "remote_aliases",
        "relationships",
        "operations",
        "receipts",
        "operation_events",
        "tombstones",
        "import_snapshots",
    ];
    if !allowed.contains(&table) {
        return Err(StoreError::Corrupt(format!(
            "count requested for unknown table {table}"
        )));
    }
    query_count(connection, &format!("SELECT COUNT(*) FROM {table}"))
}

fn query_count(connection: &Connection, sql: &str) -> Result<u64, StoreError> {
    let value: i64 = connection.query_row(sql, [], |row| row.get(0))?;
    u64::try_from(value).map_err(|_| StoreError::Corrupt("negative row count".to_string()))
}

fn canonical_store_digest(connection: &Connection) -> Result<String, StoreError> {
    let mut digest = Sha256::new();
    for sql in [
        "SELECT edge_id || char(0) || canonical_digest
         FROM canonical_objects ORDER BY edge_id",
        "SELECT relationship_id || char(0) || canonical_digest
         FROM relationships ORDER BY relationship_id",
        "SELECT remote_identity || char(0) || object_type || char(0) || remote_id || char(0) || edge_id
         FROM remote_aliases ORDER BY remote_identity, object_type, remote_id",
        "SELECT edge_id || char(0) || causal_operation_id || char(0) || deletion_generation
         || char(0) || base_digest
         FROM tombstones ORDER BY edge_id",
    ] {
        let mut statement = connection.prepare(sql)?;
        let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
        for row in rows {
            digest.update(row?.as_bytes());
            digest.update(b"\n");
        }
    }
    Ok(hex_digest(digest.finalize().as_slice()))
}

pub(crate) fn canonicalize_json(value: Value) -> Value {
    match value {
        Value::Object(values) => Value::Object(Map::from_iter(
            values
                .into_iter()
                .map(|(key, value)| (key, canonicalize_json(value)))
                .collect::<BTreeMap<_, _>>(),
        )),
        Value::Array(values) => Value::Array(values.into_iter().map(canonicalize_json).collect()),
        scalar => scalar,
    }
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex_digest(Sha256::digest(bytes).as_slice())
}

fn hex_digest(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn configure_connection(connection: &Connection) -> Result<(), StoreError> {
    connection.busy_timeout(BUSY_TIMEOUT)?;
    connection.execute_batch(
        "PRAGMA foreign_keys = ON;
         PRAGMA journal_mode = WAL;
         PRAGMA synchronous = FULL;
         PRAGMA fullfsync = ON;
         PRAGMA checkpoint_fullfsync = ON;",
    )?;
    let journal: String = connection.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    let synchronous: i64 = connection.pragma_query_value(None, "synchronous", |row| row.get(0))?;
    let foreign_keys: i64 =
        connection.pragma_query_value(None, "foreign_keys", |row| row.get(0))?;
    if !journal.eq_ignore_ascii_case("wal") || synchronous != 2 || foreign_keys != 1 {
        return Err(StoreError::Corrupt(format!(
            "required SQLite settings unavailable: journal={journal}, synchronous={synchronous}, foreign_keys={foreign_keys}"
        )));
    }
    Ok(())
}

fn open_connection(path: &Path) -> Result<Connection, StoreError> {
    let before = fs::metadata(path).map_err(|source| fs_error(path, source))?;
    let connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let after = fs::metadata(path).map_err(|source| fs_error(path, source))?;
    if before.dev() != after.dev() || before.ino() != after.ino() {
        return Err(StoreError::InsecurePath(format!(
            "database path changed while opening: {}",
            path.display()
        )));
    }
    configure_connection(&connection)?;
    Ok(connection)
}

/// Is this error "another writer holds the lock", i.e. worth retrying rather
/// than reporting to the caller?
pub(crate) fn is_busy(error: &StoreError) -> bool {
    match error {
        StoreError::Sqlite(rusqlite::Error::SqliteFailure(code, _)) => matches!(
            code.code,
            ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked
        ),
        _ => false,
    }
}

fn is_integrity_failure(error: &StoreError) -> bool {
    match error {
        StoreError::Corrupt(_) | StoreError::UnsupportedSchema { .. } => true,
        StoreError::Sqlite(rusqlite::Error::SqliteFailure(error, _)) => matches!(
            error.code,
            ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase
        ),
        _ => false,
    }
}

fn verify_connection(connection: &Connection) -> Result<(), StoreError> {
    let integrity: String =
        connection.pragma_query_value(None, "integrity_check", |row| row.get(0))?;
    if integrity != "ok" {
        return Err(StoreError::Corrupt(format!(
            "integrity_check returned {integrity}"
        )));
    }
    let mut foreign_keys = connection.prepare("PRAGMA foreign_key_check")?;
    if foreign_keys.query([])?.next()?.is_some() {
        return Err(StoreError::Corrupt(
            "foreign_key_check reported a violation".to_string(),
        ));
    }
    let fts: Option<String> = connection
        .query_row(
            "SELECT name FROM sqlite_master
             WHERE type = 'table' AND name = 'object_search'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    if fts.is_none() {
        return Err(StoreError::Corrupt(
            "FTS5 object_search table is missing".to_string(),
        ));
    }
    connection.query_row(
        "SELECT COUNT(*) FROM object_search WHERE object_search MATCH 'integritytoken'",
        [],
        |_| Ok(()),
    )?;
    Ok(())
}

fn prepare_private_root(path: &Path) -> Result<(), StoreError> {
    validate_absolute_normalized(path)?;
    if path.exists() {
        return validate_private_directory(path);
    }
    let parent = path.parent().ok_or_else(|| {
        StoreError::InsecurePath(format!("state root has no parent: {}", path.display()))
    })?;
    if !parent.exists() {
        return Err(StoreError::InsecurePath(format!(
            "state root parent does not exist: {}",
            parent.display()
        )));
    }
    DirBuilder::new()
        .mode(0o700)
        .create(path)
        .map_err(|source| fs_error(path, source))?;
    validate_private_directory(path)
}

fn validate_private_directory(path: &Path) -> Result<(), StoreError> {
    let metadata = fs::symlink_metadata(path).map_err(|source| fs_error(path, source))?;
    if metadata.file_type().is_symlink()
        || !metadata.is_dir()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.permissions().mode() & 0o777 != 0o700
    {
        return Err(StoreError::InsecurePath(format!(
            "directory must be owner-owned mode 0700: {}",
            path.display()
        )));
    }
    Ok(())
}

fn ensure_private_database_file(path: &Path) -> Result<(), StoreError> {
    create_private_file(path)?;
    let metadata = fs::symlink_metadata(path).map_err(|source| fs_error(path, source))?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.permissions().mode() & 0o777 != 0o600
        || metadata.nlink() != 1
    {
        return Err(StoreError::InsecurePath(format!(
            "database must be an owner-owned 0600 regular file with one link: {}",
            path.display()
        )));
    }
    Ok(())
}

fn create_private_file(path: &Path) -> Result<(), StoreError> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
        .open(path)
        .map(|_| ())
        .map_err(|source| fs_error(path, source))
}

fn acquire_process_lock(path: &Path) -> Result<File, StoreError> {
    create_private_file(path)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
        .open(path)
        .map_err(|source| fs_error(path, source))?;
    let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if result != 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::EWOULDBLOCK) {
            return Err(StoreError::Locked(path.display().to_string()));
        }
        return Err(fs_error(path, error));
    }
    Ok(file)
}

fn validate_absolute_normalized(path: &Path) -> Result<(), StoreError> {
    if !path.is_absolute()
        || path
            .components()
            .any(|part| !matches!(part, Component::RootDir | Component::Normal(_)))
    {
        return Err(StoreError::InsecurePath(format!(
            "path must be normalized and absolute: {}",
            path.display()
        )));
    }
    Ok(())
}

fn sync_sqlite_sidecar_modes(path: &Path) -> Result<(), StoreError> {
    for suffix in ["-wal", "-shm"] {
        let sidecar = PathBuf::from(format!("{}{suffix}", path.display()));
        if sidecar.exists() {
            fs::set_permissions(&sidecar, fs::Permissions::from_mode(0o600))
                .map_err(|source| fs_error(&sidecar, source))?;
        }
    }
    Ok(())
}

fn recover_publication(root: &Path) -> Result<(), StoreError> {
    let database = root.join(DATABASE_NAME);
    let staging = root.join(format!("{DATABASE_NAME}.staging"));
    if !staging.exists() {
        return Ok(());
    }
    SelflessVerifier::verify(&staging)?;
    let use_staging = if database.exists() {
        let current = SelflessVerifier::generation(&database)?;
        let candidate = SelflessVerifier::generation(&staging)?;
        candidate > current
    } else {
        true
    };
    if use_staging {
        if database.exists() {
            let previous = root.join(format!(
                "{DATABASE_NAME}.previous-recovery-{}",
                Uuid::new_v4().simple()
            ));
            fs::rename(&database, previous).map_err(|source| fs_error(&database, source))?;
        }
        fs::rename(&staging, &database).map_err(|source| fs_error(&staging, source))?;
        sync_directory(root)?;
    } else {
        fs::remove_file(&staging).map_err(|source| fs_error(&staging, source))?;
    }
    Ok(())
}

struct SelflessVerifier;

impl SelflessVerifier {
    fn verify(path: &Path) -> Result<(), StoreError> {
        let connection = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        verify_connection(&connection)
    }

    fn generation(path: &Path) -> Result<i64, StoreError> {
        let connection = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        schema::metadata_i64(&connection, "store_generation")
    }
}

pub(crate) fn sync_directory(path: &Path) -> Result<(), StoreError> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|source| fs_error(path, source))
}

pub(crate) fn fs_error(path: &Path, source: io::Error) -> StoreError {
    StoreError::Filesystem {
        path: path.to_path_buf(),
        source,
    }
}

fn is_constraint(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(code, _)
            if code.code == rusqlite::ErrorCode::ConstraintViolation
    )
}

#[cfg(test)]
mod write_lock_tests {
    use super::*;

    fn temp_db() -> (tempfile::TempDir, PathBuf) {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("store.sqlite3");
        let connection = Connection::open(&path).expect("open");
        connection
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .expect("schema");
        (directory, path)
    }

    /// Short timeout so the first attempt fails fast, like a saturated volume.
    fn contender(path: &Path) -> Connection {
        let connection = Connection::open(path).expect("open");
        connection
            .busy_timeout(Duration::from_millis(10))
            .expect("busy timeout");
        connection
    }

    /// A competing writer must be an error the lane can defer, not a panic and
    /// not an "integrity" verdict that disables the store.
    #[test]
    fn a_competing_writer_is_busy_not_corruption() {
        let (_directory, path) = temp_db();
        let mut holder = Connection::open(&path).expect("open");
        let _guard = holder
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .expect("holder transaction");
        let mut hopeful = contender(&path);
        let error = hopeful
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .expect_err("second writer is rejected while the lock is held");
        let error = StoreError::Sqlite(error);
        assert!(is_busy(&error), "expected busy, got {error}");
        assert!(!is_integrity_failure(&error));
    }
}
