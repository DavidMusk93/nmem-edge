//! Snapshot-driven synchronization for one logical remote reached over two paths.
//!
//! The durable ordering is:
//!
//! ```text
//! verified snapshot -> three-way plan -> bounded independent effects
//!                   -> shared checkpoint -> observation 1 -> observation 2
//!                   -> per-lane outbox ack
//! ```
//!
//! A crash resumes from the last persisted state. An operation without an exact
//! verifier crosses the remote-effect boundary at most once and then blocks its
//! object lane as a conflict.
use async_trait::async_trait;
use serde_json::Value;
use std::path::PathBuf;
use thiserror::Error;

use crate::store::StoreError;

use self::compatibility::CompatibilityReport;
use self::merge::Candidate;
use self::state::{OutboxWork, SyncAttempt, VerifiedSnapshot};
use self::transport::{TransportError, TransportFailure, TransportKind};

mod batch;
mod cache_worker;
pub mod compatibility;
mod dispatch;
pub mod http;
pub mod incremental;
mod lanes;
pub mod merge;
pub mod ostore;
pub mod progress;
mod reconciler;
mod recovery;
pub mod state;
pub mod transport;
pub mod worker;

pub use reconciler::Reconciler;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteWriteAuthority {
    remote_identity: String,
    database_path: PathBuf,
    process_generation: u64,
}

impl RemoteWriteAuthority {
    pub(crate) fn trusted(
        remote_identity: String,
        database_path: PathBuf,
        process_generation: u64,
    ) -> Self {
        Self {
            remote_identity,
            database_path,
            process_generation,
        }
    }

    fn allows(&self, remote_identity: &str, store: &crate::store::Store) -> bool {
        let (database_path, process_generation) = store.authority_scope();
        self.remote_identity == remote_identity
            && self.database_path == database_path
            && self.process_generation == process_generation
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteSession {
    pub session_id: String,
    pub remote_identity: String,
    pub compatibility: CompatibilityReport,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RemoteEffect {
    pub operation: String,
    pub operation_key: String,
    pub edge_id: String,
    pub space_id: String,
    pub object_type: String,
    pub payload: Value,
    pub expected: Candidate,
}

impl From<&SyncAttempt> for RemoteEffect {
    fn from(attempt: &SyncAttempt) -> Self {
        Self {
            operation: attempt.operation.clone(),
            operation_key: attempt.operation_key.clone(),
            edge_id: attempt.edge_id.clone(),
            space_id: attempt.space_id.clone(),
            object_type: attempt.object_type.clone(),
            payload: attempt.payload.clone(),
            expected: attempt.expected.clone(),
        }
    }
}

impl From<&OutboxWork> for RemoteEffect {
    fn from(work: &OutboxWork) -> Self {
        Self {
            operation: work.operation.clone(),
            operation_key: work.operation_key.clone(),
            edge_id: work.edge_id.clone(),
            space_id: work.space_id.clone(),
            object_type: work.object_type.clone(),
            payload: work.payload.clone(),
            expected: work.expected.clone(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EffectResult {
    Applied { effect_token: String },
    Rejected { reason: String },
    Unknown { reason: String },
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
#[error("remote request failed: {message}")]
pub struct RemoteError {
    failure: TransportFailure,
    message: String,
    compatibility: bool,
}

impl RemoteError {
    pub fn new(failure: TransportFailure, message: impl Into<String>) -> Self {
        Self {
            failure,
            message: message.into(),
            compatibility: false,
        }
    }

    pub fn protocol(message: impl Into<String>) -> Self {
        Self::new(TransportFailure::Protocol, message)
    }

    pub fn compatibility(message: impl Into<String>) -> Self {
        Self {
            failure: TransportFailure::Protocol,
            message: message.into(),
            compatibility: true,
        }
    }

    pub fn failure(&self) -> &TransportFailure {
        &self.failure
    }

    pub(crate) fn is_unavailable(&self) -> bool {
        matches!(
            self.failure(),
            TransportFailure::Unreachable
                | TransportFailure::Timeout
                | TransportFailure::HttpStatus(408 | 429 | 500..=599)
        )
    }

    pub fn is_compatibility(&self) -> bool {
        self.compatibility
    }
}

#[async_trait]
pub trait RemoteReplica: Send + Sync {
    async fn initialize(&self, transport: TransportKind) -> Result<RemoteSession, RemoteError>;

    async fn refresh_compatibility(
        &self,
        session: &RemoteSession,
    ) -> Result<CompatibilityReport, RemoteError> {
        Ok(session.compatibility.clone())
    }

    async fn export(
        &self,
        session: &RemoteSession,
        now_unix_ms: i64,
    ) -> Result<VerifiedSnapshot, RemoteError>;

    async fn apply(
        &self,
        session: &RemoteSession,
        effect: &RemoteEffect,
    ) -> Result<EffectResult, RemoteError>;

    async fn checkpoint(&self, session: &RemoteSession) -> Result<String, RemoteError>;

    /// Fetches the owner's space profiles so the gateway can answer space queries
    /// with owner-accurate metadata (the export contract carries none) and keep
    /// serving them while the owner is unreachable. Default: unsupported.
    async fn fetch_space_profiles(
        &self,
        _session: &RemoteSession,
    ) -> Result<Option<Value>, RemoteError> {
        Ok(None)
    }

    /// Fetches the owner's explicit semantic links for one memory.
    ///
    /// The bulk export's relationship family can lag behind the owner's live
    /// links, so read-repair pulls them per memory instead of waiting a day.
    /// Default: unsupported (callers keep their existing rows).
    async fn cache_relations(
        &self,
        _transport: TransportKind,
        _session: &RemoteSession,
        _memory_id: &str,
        _space_id: &str,
    ) -> Result<Option<Vec<OwnerRelation>>, RemoteError> {
        Ok(None)
    }
}

/// One explicit semantic link as the owner reports it.
#[derive(Clone, Debug, PartialEq)]
pub struct OwnerRelation {
    /// Owner relationship identity; falls back to a content digest.
    pub remote_id: String,
    pub from_memory_id: String,
    pub to_memory_id: String,
    /// Specific type such as `depends_on` (not the storage family name).
    pub relation_type: String,
    /// Canonical value stored with the row.
    pub value: Value,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SyncFault {
    None,
    AfterPlan,
    AfterIntent,
    AfterRemoteEffect,
    AfterEffectObservation,
    AfterCheckpoint,
    AfterFirstVerification,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SyncOutcome {
    Offline,
    Idle,
    RemoteApplied,
    Pending,
    Verified,
    Conflict,
    PushBlocked,
}

impl SyncOutcome {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Offline => "offline",
            Self::Idle => "idle",
            Self::RemoteApplied => "remote_applied",
            Self::Pending => "pending",
            Self::Verified => "verified",
            Self::Conflict => "conflict",
            Self::PushBlocked => "push_blocked",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompatibilityDirection {
    Push,
    Pull,
    Both,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SyncReport {
    pub outcome: SyncOutcome,
    pub run_id: Option<String>,
    pub transport: Option<TransportKind>,
    pub remote_changes_applied: usize,
    pub outbox_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SyncBatchReport {
    pub outcome: SyncOutcome,
    pub run_id: Option<String>,
    pub transport: Option<TransportKind>,
    pub selected: usize,
    pub verified: usize,
    pub pending: usize,
    pub conflicts: usize,
    pub remote_changes_applied: usize,
}

#[derive(Debug, Error)]
pub enum SyncError {
    #[error("synchronization fault injection: {0}")]
    Injected(&'static str),
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("transport error: {0}")]
    Transport(#[from] TransportError),
    #[error("remote error: {0}")]
    Remote(#[from] RemoteError),
    #[error("sync policy error: {0}")]
    Policy(String),
    #[error("remote writes are disabled: {0}")]
    RemoteWriteAuthority(String),
    #[error("remote {direction:?} compatibility is blocked: {reason}")]
    CompatibilityBlocked {
        direction: CompatibilityDirection,
        state: compatibility::CompatibilityState,
        reason: String,
    },
}
