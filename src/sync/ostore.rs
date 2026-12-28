//! ostore sync lane: pull record-level deltas instead of the daily full dump.
//!
//! The owner's backup tool publishes, per run: a `delta/<ts>/` directory holding
//! only the records whose bytes changed (gzipped JSONL), and every `base_days` a
//! `base/<ts>/` directory holding one full portable export. Both are committed
//! atomically server-side (a directory rename), so a listed directory is
//! complete and a missing `meta.json` never has to be guessed about.
//!
//! This lane replaces the 18.6 MB `/data/export/download` pull for steady-state
//! freshness:
//!
//! ```text
//! notify/webhook (or poll) -> list delta/ -> fetch pack (5-40 KB)
//!   -> parse -> Store::apply_delta (rows + tombstones + cursor, one commit)
//! ```
//!
//! A full base is pulled only when the cursor is behind the newest base (first
//! run, pruned deltas, or a repair after unresolved endpoints), and that base is
//! the same portable export the old path used, so no import code changes.
//!
//! The owner is not reached at all: the object store is the intermediary, which
//! is what makes this work over a 3.7 KB/s tailnet link.

use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use flate2::read::GzDecoder;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::sync::Notify;

use crate::store::{DeltaBatch, DeltaDeletion, DeltaObject, DeltaOutcome, DeltaRelationship};
use crate::store::{ImportLimits, ImportMode, PublicationFault, Store, StoreError};

/// Owner-side families that carry a stable record id and can be applied as rows.
const NODE_PREFIX: &str = "nodes/";
const RELATIONSHIP_PREFIX: &str = "relationships/";

#[derive(Debug, Error)]
pub enum OstoreError {
    #[error("invalid ostore configuration: {0}")]
    Config(String),
    #[error("ostore transport: {0}")]
    Transport(String),
    #[error("ostore returned {status} for {path}")]
    Status { status: u16, path: String },
    #[error("ostore payload for {path} is not valid: {reason}")]
    Payload { path: String, reason: String },
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("ostore credential file {path} is {problem}")]
    Credential { path: String, problem: String },
}

// ------------------------------------------------------------------------- config
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OstoreSettings {
    /// Base URL, e.g. `https://objects.example/ostore`.
    pub base_url: String,
    /// Snapshot prefix, e.g. `nmem/v3`.
    pub prefix: String,
    pub token: String,
    pub poll_interval: Duration,
    pub request_timeout: Duration,
}

impl OstoreSettings {
    /// Returns `Ok(None)` when the lane is not configured at all.
    pub fn from_env() -> Result<Option<Self>, OstoreError> {
        let base_url = match std::env::var("NMEM_EDGE_OSTORE_URL") {
            Ok(value) if !value.trim().is_empty() => value.trim().to_string(),
            _ => return Ok(None),
        };
        if !(base_url.starts_with("https://") || base_url.starts_with("http://127.0.0.1")) {
            return Err(OstoreError::Config(
                "NMEM_EDGE_OSTORE_URL must be https:// (or http://127.0.0.1 for a local tunnel)"
                    .to_string(),
            ));
        }
        let token = match std::env::var_os("NMEM_EDGE_OSTORE_CREDENTIAL_FILE") {
            Some(path) => read_credential(&path.to_string_lossy())?,
            None => match std::env::var("NMEM_EDGE_OSTORE_TOKEN") {
                Ok(value) if !value.trim().is_empty() => value.trim().to_string(),
                _ => return Err(OstoreError::Config(
                    "set NMEM_EDGE_OSTORE_CREDENTIAL_FILE (preferred) or NMEM_EDGE_OSTORE_TOKEN"
                        .to_string(),
                )),
            },
        };
        let prefix = std::env::var("NMEM_EDGE_OSTORE_PREFIX")
            .unwrap_or_else(|_| "nmem/v3".to_string())
            .trim_matches('/')
            .to_string();
        if prefix.is_empty() {
            return Err(OstoreError::Config(
                "NMEM_EDGE_OSTORE_PREFIX must not be empty".to_string(),
            ));
        }
        let poll_interval = seconds_env("NMEM_EDGE_OSTORE_POLL_SECONDS", 300)?.max(15);
        let request_timeout = seconds_env("NMEM_EDGE_OSTORE_TIMEOUT_SECONDS", 60)?;
        Ok(Some(Self {
            base_url,
            prefix,
            token,
            poll_interval: Duration::from_secs(poll_interval),
            request_timeout: Duration::from_secs(request_timeout),
        }))
    }

    /// Bearer token that must accompany `POST /internal/ostore/notify`.
    pub fn notify_token() -> Result<Option<String>, OstoreError> {
        if let Some(path) = std::env::var_os("NMEM_EDGE_OSTORE_NOTIFY_TOKEN_FILE") {
            return Ok(Some(read_credential(&path.to_string_lossy())?));
        }
        Ok(std::env::var("NMEM_EDGE_OSTORE_NOTIFY_TOKEN")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .map(|value| value.trim().to_string()))
    }

    pub fn delta_prefix(&self) -> String {
        format!("{}/delta", self.prefix)
    }

    pub fn base_prefix(&self) -> String {
        format!("{}/base", self.prefix)
    }
}

fn seconds_env(name: &str, default: u64) -> Result<u64, OstoreError> {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => value
            .trim()
            .parse::<u64>()
            .map_err(|_| OstoreError::Config(format!("{name} must be a number of seconds"))),
        _ => Ok(default),
    }
}

/// Read a secret from a file and refuse one that other users can read.
fn read_credential(path: &str) -> Result<String, OstoreError> {
    use std::os::unix::fs::PermissionsExt;
    let metadata = std::fs::metadata(path).map_err(|error| OstoreError::Credential {
        path: path.to_string(),
        problem: error.to_string(),
    })?;
    let mode = metadata.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(OstoreError::Credential {
            path: path.to_string(),
            problem: format!("mode {mode:o}, must be 0600"),
        });
    }
    let body = std::fs::read_to_string(path).map_err(|error| OstoreError::Credential {
        path: path.to_string(),
        problem: error.to_string(),
    })?;
    let token = body.trim();
    if token.is_empty() {
        return Err(OstoreError::Credential {
            path: path.to_string(),
            problem: "empty".to_string(),
        });
    }
    Ok(token.to_string())
}

// ------------------------------------------------------------------------- client
#[derive(Clone, Debug, Deserialize)]
pub struct OstoreEntry {
    pub path: String,
    #[serde(default)]
    pub name: String,
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub sha256: Option<String>,
}

#[derive(Clone)]
pub struct OstoreClient {
    http: reqwest::Client,
    settings: OstoreSettings,
}

impl OstoreClient {
    pub fn new(settings: OstoreSettings) -> Result<Self, OstoreError> {
        let http = reqwest::Client::builder()
            .timeout(settings.request_timeout)
            .user_agent(concat!("nmem-edge/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|error| OstoreError::Transport(error.to_string()))?;
        Ok(Self { http, settings })
    }

    fn url(&self, path: &str) -> String {
        format!(
            "{}/api/files/{}",
            self.settings.base_url.trim_end_matches('/'),
            path
        )
    }

    async fn list(&self, prefix: &str, recursive: bool) -> Result<Vec<OstoreEntry>, OstoreError> {
        let mut entries = Vec::new();
        let mut offset = 0_usize;
        loop {
            let response = self
                .http
                .get(format!(
                    "{}/api/list",
                    self.settings.base_url.trim_end_matches('/')
                ))
                .bearer_auth(&self.settings.token)
                .query(&[
                    ("path", prefix),
                    ("recursive", if recursive { "1" } else { "0" }),
                    ("fields", "path,name,type,size,sha256"),
                    ("missing_ok", "1"),
                    ("offset", &offset.to_string()),
                ])
                .send()
                .await
                .map_err(|error| OstoreError::Transport(error.to_string()))?;
            let status = response.status();
            if !status.is_success() {
                return Err(OstoreError::Status {
                    status: status.as_u16(),
                    path: prefix.to_string(),
                });
            }
            let body: Value = response
                .json()
                .await
                .map_err(|error| OstoreError::Payload {
                    path: prefix.to_string(),
                    reason: error.to_string(),
                })?;
            let batch: Vec<OstoreEntry> =
                serde_json::from_value(body.get("entries").cloned().unwrap_or_else(|| json!([])))
                    .map_err(|error| OstoreError::Payload {
                    path: prefix.to_string(),
                    reason: error.to_string(),
                })?;
            entries.extend(batch);
            let more = body
                .get("has_more")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if !more {
                return Ok(entries);
            }
            offset += 1;
        }
    }

    /// Child snapshot directories, oldest first (names are sortable timestamps).
    pub async fn snapshots(&self, prefix: &str) -> Result<Vec<String>, OstoreError> {
        let mut names: Vec<String> = self
            .list(prefix, false)
            .await?
            .into_iter()
            .filter(|entry| entry.kind == "dir")
            .map(|entry| {
                if entry.name.is_empty() {
                    entry
                        .path
                        .rsplit('/')
                        .next()
                        .unwrap_or_default()
                        .to_string()
                } else {
                    entry.name
                }
            })
            .collect();
        names.sort();
        Ok(names)
    }

    pub async fn files(&self, prefix: &str) -> Result<Vec<OstoreEntry>, OstoreError> {
        Ok(self
            .list(prefix, true)
            .await?
            .into_iter()
            .filter(|entry| entry.kind == "file")
            .collect())
    }

    pub async fn get(&self, path: &str) -> Result<Vec<u8>, OstoreError> {
        let response = self
            .http
            .get(self.url(path))
            .bearer_auth(&self.settings.token)
            .send()
            .await
            .map_err(|error| OstoreError::Transport(error.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(OstoreError::Status {
                status: status.as_u16(),
                path: path.to_string(),
            });
        }
        response
            .bytes()
            .await
            .map(|bytes| bytes.to_vec())
            .map_err(|error| OstoreError::Transport(error.to_string()))
    }

    /// Body length from `HEAD`, or `None` when the server does not answer it.
    pub async fn length(&self, path: &str) -> Result<Option<u64>, OstoreError> {
        let response = self
            .http
            .head(self.url(path))
            .bearer_auth(&self.settings.token)
            .send()
            .await
            .map_err(|error| OstoreError::Transport(error.to_string()))?;
        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Ok(None);
        }
        Ok(response.content_length())
    }

    /// One ranged request; `Err` means "retry this window".
    async fn range_once(&self, path: &str, start: u64, end: u64) -> Result<Vec<u8>, String> {
        let response = self
            .http
            .get(self.url(path))
            .bearer_auth(&self.settings.token)
            .header(reqwest::header::RANGE, format!("bytes={start}-{end}"))
            .send()
            .await
            .map_err(|error| error.to_string())?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Err("404".to_string());
        }
        if !response.status().is_success() {
            return Err(format!("status {}", response.status()));
        }
        let bytes = response.bytes().await.map_err(|error| error.to_string())?;
        Ok(bytes.to_vec())
    }

    /// Total size via `Content-Range` on a one-byte probe, retried: a proxy that
    /// drops the first attempt must not force a single streamed download.
    pub async fn probe_total(&self, path: &str) -> Result<Option<u64>, OstoreError> {
        for attempt in 0..3 {
            let response = self
                .http
                .get(self.url(path))
                .bearer_auth(&self.settings.token)
                .header(reqwest::header::RANGE, "bytes=0-0")
                .send()
                .await;
            let Ok(response) = response else {
                tokio::time::sleep(Duration::from_secs(1 << attempt)).await;
                continue;
            };
            if response.status() == reqwest::StatusCode::NOT_FOUND {
                return Ok(None);
            }
            if !response.status().is_success() {
                tokio::time::sleep(Duration::from_secs(1 << attempt)).await;
                continue;
            }
            let total = response
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.rsplit('/').next())
                .and_then(|value| value.trim().parse::<u64>().ok());
            return Ok(total);
        }
        Ok(None)
    }

    /// Download in `Range` windows and resume after a failure.
    ///
    /// An 18 MB object over a slow or proxied link is exactly where a single
    /// streamed GET dies: a CDN cuts the response at its origin timeout and the
    /// client sees a truncated body. Asking for a few MiB at a time keeps every
    /// request inside that window and makes progress monotonic. When the size is
    /// unknown, windows are requested until one comes back short.
    pub async fn get_resumable(&self, path: &str) -> Result<Vec<u8>, OstoreError> {
        self.get_resumable_with(path, |_| {}).await
    }

    /// Same, reporting cumulative bytes after every window so a long bootstrap is
    /// visible in `/debug/ostore` instead of looking frozen.
    pub async fn get_resumable_with<F: FnMut(u64)>(
        &self,
        path: &str,
        mut progress: F,
    ) -> Result<Vec<u8>, OstoreError> {
        let window: u64 = 2 * 1024 * 1024;
        let total = match self.length(path).await? {
            Some(length) if length > 0 => Some(length),
            _ => self.probe_total(path).await?,
        };
        let mut body: Vec<u8> = Vec::new();
        let mut attempts = 0_u32;
        loop {
            if total.is_some_and(|total| body.len() as u64 >= total) {
                return Ok(body);
            }
            let start = body.len() as u64;
            let end = match total {
                Some(total) => (start + window - 1).min(total - 1),
                None => start + window - 1,
            };
            match self.range_once(path, start, end).await {
                Ok(bytes) if bytes.is_empty() => {
                    if total.is_none() {
                        return Ok(body);
                    }
                    attempts += 1;
                }
                Ok(bytes) => {
                    let received = bytes.len() as u64;
                    body.extend_from_slice(&bytes);
                    attempts = 0;
                    progress(body.len() as u64);
                    if total.is_none() && received < end - start + 1 {
                        return Ok(body);
                    }
                    continue;
                }
                Err(reason) => {
                    if reason == "404" {
                        return Err(OstoreError::Status {
                            status: 404,
                            path: path.to_string(),
                        });
                    }
                    attempts += 1;
                }
            }
            if attempts >= 5 {
                return Err(OstoreError::Transport(format!(
                    "{path}: gave up at {}/{:?} bytes after {attempts} attempts",
                    body.len(),
                    total
                )));
            }
            tokio::time::sleep(Duration::from_secs(1 << attempts)).await;
        }
    }

    pub async fn get_optional(&self, path: &str) -> Result<Option<Vec<u8>>, OstoreError> {
        match self.get(path).await {
            Ok(bytes) => Ok(Some(bytes)),
            Err(OstoreError::Status { status: 404, .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn settings(&self) -> &OstoreSettings {
        &self.settings
    }
}

// --------------------------------------------------------------------- pack parse
/// One delta pack, already mapped onto store rows.
#[derive(Clone, Debug, Default)]
pub struct DeltaPack {
    pub snapshot: String,
    pub objects: Vec<DeltaObject>,
    pub relationships: Vec<DeltaRelationship>,
    pub deletions: Vec<DeltaDeletion>,
    pub skipped_edges: u64,
}

impl DeltaPack {
    pub fn into_batch(self) -> DeltaBatch {
        DeltaBatch {
            cursor: self.snapshot.clone(),
            cause: format!("ostore:{}", self.snapshot),
            objects: self.objects,
            relationships: self.relationships,
            deletions: self.deletions,
        }
    }

    /// Parse `records.jsonl.gz`. Each line is an upsert
    /// `{"f":family,"k":key,"l":[lines]}` or a tombstone `{"f","k","d":1}`.
    pub fn parse(snapshot: &str, gz_bytes: &[u8]) -> Result<Self, OstoreError> {
        let mut decoder = GzDecoder::new(gz_bytes);
        let mut text = String::new();
        decoder
            .read_to_string(&mut text)
            .map_err(|error| OstoreError::Payload {
                path: format!("{snapshot}/records.jsonl.gz"),
                reason: error.to_string(),
            })?;
        let mut pack = Self {
            snapshot: snapshot.to_string(),
            ..Self::default()
        };
        for line in text.lines().filter(|line| !line.trim().is_empty()) {
            let entry: Value =
                serde_json::from_str(line).map_err(|error| OstoreError::Payload {
                    path: format!("{snapshot}/records.jsonl.gz"),
                    reason: error.to_string(),
                })?;
            let family =
                entry
                    .get("f")
                    .and_then(Value::as_str)
                    .ok_or_else(|| OstoreError::Payload {
                        path: format!("{snapshot}/records.jsonl.gz"),
                        reason: "record family is missing".to_string(),
                    })?;
            let key = entry.get("k").and_then(Value::as_str).unwrap_or_default();
            if entry.get("d").and_then(Value::as_u64).unwrap_or(0) == 1 {
                if let Some(object_type) = node_type_from_family(family) {
                    pack.deletions.push(DeltaDeletion {
                        object_type: object_type.to_string(),
                        remote_id: key.to_string(),
                    });
                } else {
                    // Edge families have no tombstone table: a deleted edge is
                    // rare (measured zero in production) and is repaired by the
                    // next base bootstrap.
                    pack.skipped_edges += 1;
                }
                continue;
            }
            let lines = entry
                .get("l")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            for raw in lines {
                let Some(text) = raw.as_str() else { continue };
                let value: Value =
                    serde_json::from_str(text).map_err(|error| OstoreError::Payload {
                        path: format!("{snapshot}/records.jsonl.gz"),
                        reason: error.to_string(),
                    })?;
                if let Some(object_type) = node_type_from_family(family) {
                    let remote_id = value
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|value| !value.is_empty())
                        .unwrap_or(key)
                        .to_string();
                    pack.objects.push(DeltaObject {
                        object_type: object_type.to_string(),
                        remote_id,
                        value,
                    });
                } else if let Some(relation_type) = relationship_type_from_family(family) {
                    let text_field = |name: &str| {
                        value
                            .get(name)
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string()
                    };
                    pack.relationships.push(DeltaRelationship {
                        relation_type: relation_type.to_string(),
                        remote_id: key.to_string(),
                        from: (text_field("start_label"), text_field("start_id")),
                        to: (text_field("end_label"), text_field("end_id")),
                        value,
                    });
                }
            }
        }
        Ok(pack)
    }
}

fn node_type_from_family(family: &str) -> Option<&'static str> {
    let stem = family.strip_prefix(NODE_PREFIX)?.strip_suffix(".jsonl")?;
    if stem.is_empty() || stem.contains('/') {
        return None;
    }
    Some(match stem {
        "Memory" => "Memory",
        "Label" => "Label",
        "Entity" => "Entity",
        "Source" => "Source",
        "Thread" => "Thread",
        "ThreadIdentity" => "ThreadIdentity",
        "Skill" => "Skill",
        "Community" => "Community",
        _ => return None,
    })
}

fn relationship_type_from_family(family: &str) -> Option<&'static str> {
    let stem = family
        .strip_prefix(RELATIONSHIP_PREFIX)?
        .strip_suffix(".jsonl")?;
    Some(match stem {
        "HAS_LABEL" => "HAS_LABEL",
        "MENTIONS" => "MENTIONS",
        "RELATES_TO" => "RELATES_TO",
        "MEMORY_RELATES_TO" => "MEMORY_RELATES_TO",
        "EVOLVES" => "EVOLVES",
        "REVISED_AS" => "REVISED_AS",
        "BELONGS_TO" => "BELONGS_TO",
        "CONTAINS" => "CONTAINS",
        "COMPACTS_TO" => "COMPACTS_TO",
        "EXTRACTED_FROM" => "EXTRACTED_FROM",
        "SOURCED_FROM" => "SOURCED_FROM",
        "SYNTHESIZED_FROM" => "SYNTHESIZED_FROM",
        "CRYSTALLIZED_FROM" => "CRYSTALLIZED_FROM",
        _ => return None,
    })
}

/// `files/<rel>` payloads are not part of a node family (settings, skills,
/// working memory, feed events); mirror the archive importer's shape.
pub fn file_object(rel: &str, body: &[u8]) -> Result<DeltaObject, OstoreError> {
    let object_type = if rel.starts_with("feed_events/") {
        "FeedEvent"
    } else if rel.starts_with("working_memory") {
        "WorkingMemory"
    } else if rel.starts_with("settings/") {
        "Setting"
    } else if rel.starts_with("skills/") {
        "SkillFile"
    } else {
        "ImportedRecord"
    };
    let value = if rel.ends_with(".json") {
        serde_json::from_slice(body).map_err(|error| OstoreError::Payload {
            path: rel.to_string(),
            reason: error.to_string(),
        })?
    } else {
        json!({
            "content": std::str::from_utf8(body).map_err(|_| OstoreError::Payload {
                path: rel.to_string(),
                reason: "not UTF-8".to_string(),
            })?,
            "path": rel,
        })
    };
    Ok(DeltaObject {
        object_type: object_type.to_string(),
        remote_id: rel.to_string(),
        value,
    })
}

// ------------------------------------------------------------------------ status
#[derive(Clone, Debug, Default, Serialize)]
pub struct OstoreStatus {
    pub enabled: bool,
    pub prefix: String,
    pub cursor: Option<String>,
    pub base: Option<String>,
    pub packs_applied: u64,
    pub objects: u64,
    pub last_apply_unix_ms: Option<i64>,
    pub last_attempt_unix_ms: Option<i64>,
    pub last_error: Option<String>,
    pub last_outcome: Option<String>,
    pub notifications: u64,
    pub bytes_fetched: u64,
}

/// Handle shared with the MCP router: wake the lane, expose status.
#[derive(Clone)]
pub struct OstoreHandle {
    wake: Arc<Notify>,
    notify_token: Option<String>,
    status: Arc<Mutex<OstoreStatus>>,
    notifications: Arc<AtomicU64>,
}

impl OstoreHandle {
    pub fn wake(&self) {
        self.notifications.fetch_add(1, Ordering::Relaxed);
        self.wake.notify_one();
    }

    /// Constant-time bearer comparison; `None` when notifications are disabled.
    pub fn authorized(&self, presented: Option<&str>) -> Option<bool> {
        let expected = self.notify_token.as_deref()?;
        let presented = presented.unwrap_or_default();
        Some(constant_time_eq(expected.as_bytes(), presented.as_bytes()))
    }

    pub fn snapshot(&self) -> OstoreStatus {
        let mut status = self.status.lock().map(|s| s.clone()).unwrap_or_default();
        status.notifications = self.notifications.load(Ordering::Relaxed);
        status
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0_u8;
    for (a, b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

// -------------------------------------------------------------------------- lane
pub struct OstoreLane {
    client: OstoreClient,
    store: Store,
    remote_identity: String,
    wake: Arc<Notify>,
    status: Arc<Mutex<OstoreStatus>>,
    notifications: Arc<AtomicU64>,
    notify_token: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct TickReport {
    pub bootstrap: Option<String>,
    pub packs: Vec<String>,
    pub outcome: DeltaOutcome,
    pub unresolved: u64,
    pub bytes: u64,
}

impl OstoreLane {
    pub fn new(
        client: OstoreClient,
        store: Store,
        remote_identity: impl Into<String>,
        notify_token: Option<String>,
    ) -> Self {
        let settings = client.settings().clone();
        Self {
            client,
            store,
            remote_identity: remote_identity.into(),
            wake: Arc::new(Notify::new()),
            status: Arc::new(Mutex::new(OstoreStatus {
                enabled: true,
                prefix: settings.prefix.clone(),
                ..OstoreStatus::default()
            })),
            notifications: Arc::new(AtomicU64::new(0)),
            notify_token,
        }
    }

    pub fn handle(&self) -> OstoreHandle {
        OstoreHandle {
            wake: self.wake.clone(),
            notify_token: self.notify_token.clone(),
            status: self.status.clone(),
            notifications: self.notifications.clone(),
        }
    }

    pub async fn tick(&self) -> Result<TickReport, OstoreError> {
        self.set(|status| {
            status.last_attempt_unix_ms = Some(now_unix_ms());
            status.last_error = None;
        });
        let result = self.tick_inner().await;
        match &result {
            Ok(report) => {
                let report = report.clone();
                self.set(|status| {
                    status.last_apply_unix_ms = Some(now_unix_ms());
                    status.packs_applied += report.packs.len() as u64;
                    status.bytes_fetched += report.bytes;
                    status.last_outcome = report.summary();
                });
            }
            Err(error) => self.set(|status| status.last_error = Some(error.to_string())),
        }
        let health = match &result {
            Ok(_) => None,
            Err(error) => Some(error.to_string()),
        };
        if let Err(error) = self.store.set_ostore_health(health.as_deref()).await {
            eprintln!("nmem-edge ostore lane: could not record health: {error}");
        }
        self.refresh_status().await;
        result
    }

    async fn tick_inner(&self) -> Result<TickReport, OstoreError> {
        let mut report = TickReport::default();
        let settings = self.client.settings().clone();
        let checkpoint = self.store.ostore_cursor().await?;
        let bases = self.client.snapshots(&settings.base_prefix()).await?;
        let newest_base = bases.last().cloned();

        let needs_bootstrap = match (&checkpoint.cursor, &newest_base) {
            (None, Some(_)) => true,
            (Some(cursor), Some(base)) => cursor < base,
            _ => false,
        };
        if needs_bootstrap {
            let base = newest_base.expect("bootstrap needs a base");
            report.bytes += self.bootstrap(&base, checkpoint.objects).await?;
            report.bootstrap = Some(base);
        }

        let checkpoint = self.store.ostore_cursor().await?;
        for snapshot in self.client.snapshots(&settings.delta_prefix()).await? {
            if checkpoint
                .cursor
                .as_deref()
                .is_some_and(|cursor| snapshot.as_str() <= cursor)
            {
                continue;
            }
            let (bytes, outcome) = self.apply_pack(&snapshot).await?;
            report.bytes += bytes;
            report.absorb(&outcome);
            report.packs.push(snapshot);
        }
        Ok(report)
    }

    async fn bootstrap(&self, base: &str, objects: u64) -> Result<u64, OstoreError> {
        let prefix = self.client.settings().base_prefix();
        let dir = format!("{prefix}/{base}");
        let mut bytes = 0_u64;
        let meta = self
            .client
            .get_optional(&format!("{dir}/meta.json"))
            .await?
            .map(|body| serde_json::from_slice::<Value>(&body))
            .transpose()
            .map_err(|error| OstoreError::Payload {
                path: format!("{dir}/meta.json"),
                reason: error.to_string(),
            })?
            .unwrap_or_else(|| json!({}));
        let zip_name = meta
            .get("export_zip")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("nmem-export-{base}.zip"));
        let zip = self
            .client
            .get_resumable_with(&format!("{dir}/{zip_name}"), |done| {
                // visible while the transfer runs; `bytes_fetched` is settled
                // once the whole tick succeeds
                self.set(|status| {
                    status.last_outcome = Some(format!("bootstrap downloading {done} bytes"));
                });
            })
            .await?;
        bytes += zip.len() as u64;
        if let Some(expected) = meta.get("zip_sha256").and_then(Value::as_str) {
            let digest = hex(&Sha256::digest(&zip));
            if digest != expected {
                return Err(OstoreError::Payload {
                    path: format!("{dir}/{zip_name}"),
                    reason: format!("sha256 {digest} does not match manifest {expected}"),
                });
            }
        }
        let mode = if objects == 0 {
            ImportMode::Bootstrap
        } else {
            ImportMode::Repair
        };
        self.store
            .import_archive(
                zip,
                &self.remote_identity,
                mode,
                ImportLimits::default(),
                PublicationFault::None,
            )
            .await?;
        self.store.set_ostore_checkpoint(base, Some(base)).await?;
        Ok(bytes)
    }

    async fn apply_pack(&self, snapshot: &str) -> Result<(u64, DeltaOutcome), OstoreError> {
        let prefix = self.client.settings().delta_prefix();
        let dir = format!("{prefix}/{snapshot}");
        let mut bytes = 0_u64;
        let mut pack = match self
            .client
            .get_optional(&format!("{dir}/records.jsonl.gz"))
            .await?
        {
            Some(body) => {
                bytes += body.len() as u64;
                DeltaPack::parse(snapshot, &body)?
            }
            None => DeltaPack {
                snapshot: snapshot.to_string(),
                ..DeltaPack::default()
            },
        };
        for entry in self.client.files(&dir).await? {
            let Some(rel) = entry.path.split("/files/").nth(1) else {
                continue;
            };
            if rel == ".nmem-settings.json" {
                continue;
            }
            let body = self.client.get(&entry.path).await?;
            bytes += body.len() as u64;
            pack.objects.push(file_object(rel, &body)?);
        }
        let outcome = self
            .store
            .apply_delta(&self.remote_identity, pack.into_batch())
            .await?;
        Ok((bytes, outcome))
    }

    pub async fn refresh_status(&self) {
        if let Ok(checkpoint) = self.store.ostore_cursor().await {
            self.set(|status| {
                status.cursor = checkpoint.cursor.clone();
                status.base = checkpoint.base.clone();
                status.objects = checkpoint.objects;
            });
        }
    }

    fn set<F: FnOnce(&mut OstoreStatus)>(&self, apply: F) {
        if let Ok(mut status) = self.status.lock() {
            apply(&mut status);
        }
    }

    /// Wake on notification, otherwise poll; errors back off but never stop the
    /// lane (the service stays up and reports `last_error`).
    pub async fn run(self: Arc<Self>) {
        let poll = self.client.settings().poll_interval;
        let mut backoff = Duration::from_secs(30);
        let mut first = true;
        loop {
            if !first {
                tokio::select! {
                    _ = self.wake.notified() => {}
                    _ = tokio::time::sleep(poll) => {}
                }
            }
            first = false;
            match self.tick().await {
                Ok(_) => backoff = Duration::from_secs(30),
                Err(error) => {
                    eprintln!("nmem-edge ostore lane: {error}");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(900));
                }
            }
        }
    }
}

impl TickReport {
    fn absorb(&mut self, outcome: &DeltaOutcome) {
        self.outcome.generation = outcome.generation.max(self.outcome.generation);
        self.outcome.inserted += outcome.inserted;
        self.outcome.updated += outcome.updated;
        self.outcome.unchanged += outcome.unchanged;
        self.outcome.relationships += outcome.relationships;
        self.outcome.deleted += outcome.deleted;
        self.outcome.unresolved += outcome.unresolved;
        self.outcome.labels += outcome.labels;
        self.outcome.deferred += outcome.deferred;
        self.unresolved = self.outcome.unresolved;
    }

    fn summary(&self) -> Option<String> {
        Some(format!(
            "bootstrap={} packs={} +{}/~{}/-{} unresolved={}",
            self.bootstrap.as_deref().unwrap_or("-"),
            self.packs.len(),
            self.outcome.inserted,
            self.outcome.updated,
            self.outcome.deleted,
            self.outcome.unresolved
        ))
    }
}

pub fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or_default()
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use serde_json::json;
    use std::io::Write;

    fn gzip(text: &str) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(text.as_bytes()).unwrap();
        encoder.finish().unwrap()
    }

    #[test]
    fn pack_maps_nodes_edges_and_tombstones() {
        let body = format!(
            "{}\n{}\n{}\n{}\n",
            json!({"f": "nodes/Memory.jsonl", "k": "m1", "l": [
                json!({"id": "m1", "content": "hello"}).to_string()
            ]}),
            json!({"f": "relationships/HAS_LABEL.jsonl", "k": "m1|label_a", "l": [
                json!({"start_id": "m1", "start_label": "Memory",
                       "end_id": "label_a", "end_label": "Label",
                       "properties": {"assigned_by": "system"}}).to_string()
            ]}),
            json!({"f": "nodes/Label.jsonl", "k": "label_a", "l": [
                json!({"id": "label_a", "name": "a", "canonical_name": "a"}).to_string()
            ]}),
            json!({"f": "nodes/Memory.jsonl", "k": "m2", "d": 1}),
        );
        let pack = DeltaPack::parse("20261205-120000", &gzip(&body)).unwrap();
        assert_eq!(pack.snapshot, "20261205-120000");
        assert_eq!(pack.objects.len(), 2);
        assert_eq!(pack.objects[0].object_type, "Memory");
        assert_eq!(pack.objects[0].remote_id, "m1");
        assert_eq!(pack.relationships.len(), 1);
        assert_eq!(pack.relationships[0].relation_type, "HAS_LABEL");
        assert_eq!(pack.relationships[0].from, ("Memory".into(), "m1".into()));
        assert_eq!(pack.relationships[0].to, ("Label".into(), "label_a".into()));
        assert_eq!(pack.deletions.len(), 1);
        assert_eq!(pack.deletions[0].object_type, "Memory");
        assert_eq!(pack.deletions[0].remote_id, "m2");

        let batch = pack.into_batch();
        assert_eq!(batch.cursor, "20261205-120000");
        assert_eq!(batch.cause, "ostore:20261205-120000");
    }

    #[test]
    fn edge_tombstone_is_skipped_not_fatal() {
        let body = format!(
            "{}\n",
            json!({"f": "relationships/MENTIONS.jsonl", "k": "m1|e1", "d": 1})
        );
        let pack = DeltaPack::parse("20261205-130000", &gzip(&body)).unwrap();
        assert_eq!(pack.deletions.len(), 0);
        assert_eq!(pack.skipped_edges, 1);
    }

    #[test]
    fn file_payloads_map_to_object_types() {
        let setting = file_object("settings/agent_profiles.json", br#"{"version":1}"#).unwrap();
        assert_eq!(setting.object_type, "Setting");
        let event = file_object("feed_events/2026/12/2026-12-05.jsonl", b"{\"a\":1}\n").unwrap();
        assert_eq!(event.object_type, "FeedEvent");
        let briefing = file_object("working_memory.md", b"# briefing\n").unwrap();
        assert_eq!(briefing.object_type, "WorkingMemory");
        assert_eq!(briefing.value["content"], "# briefing\n");
    }

    #[test]
    fn notify_token_must_match_exactly() {
        let handle = OstoreHandle {
            wake: Arc::new(Notify::new()),
            notify_token: Some("s3cret".to_string()),
            status: Arc::new(Mutex::new(OstoreStatus::default())),
            notifications: Arc::new(AtomicU64::new(0)),
        };
        assert_eq!(handle.authorized(Some("s3cret")), Some(true));
        assert_eq!(handle.authorized(Some("s3cres")), Some(false));
        assert_eq!(handle.authorized(Some("s3cret-longer")), Some(false));
        assert_eq!(handle.authorized(None), Some(false));
        handle.wake();
        assert_eq!(handle.snapshot().notifications, 1);
    }

    /// One test owns the process environment: cargo runs tests in parallel.
    #[test]
    fn settings_from_env_contract() {
        use std::os::unix::fs::PermissionsExt;
        let clear = |name: &str| std::env::remove_var(name);
        for name in [
            "NMEM_EDGE_OSTORE_URL",
            "NMEM_EDGE_OSTORE_TOKEN",
            "NMEM_EDGE_OSTORE_CREDENTIAL_FILE",
            "NMEM_EDGE_OSTORE_PREFIX",
            "NMEM_EDGE_OSTORE_POLL_SECONDS",
        ] {
            clear(name);
        }

        // not configured at all -> lane disabled
        assert!(OstoreSettings::from_env().unwrap().is_none());

        // plaintext to a remote host is refused: the bearer would leak
        std::env::set_var("NMEM_EDGE_OSTORE_URL", "http://example.com/ostore");
        std::env::set_var("NMEM_EDGE_OSTORE_TOKEN", "token-value");
        assert!(matches!(
            OstoreSettings::from_env(),
            Err(OstoreError::Config(_))
        ));

        // credential file must be 0600
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "secret-token\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::env::set_var("NMEM_EDGE_OSTORE_URL", "https://example.invalid/ostore");
        std::env::set_var("NMEM_EDGE_OSTORE_CREDENTIAL_FILE", &path);
        clear("NMEM_EDGE_OSTORE_TOKEN");
        assert!(matches!(
            OstoreSettings::from_env(),
            Err(OstoreError::Credential { .. })
        ));

        // ...and is used when private
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let settings = OstoreSettings::from_env().unwrap().unwrap();
        assert_eq!(settings.token, "secret-token");
        assert_eq!(settings.prefix, "nmem/v3");
        assert_eq!(settings.poll_interval, Duration::from_secs(300));

        // prefix and poll are configurable; a silly poll floor is clamped
        std::env::set_var("NMEM_EDGE_OSTORE_PREFIX", "/custom/prefix/");
        std::env::set_var("NMEM_EDGE_OSTORE_POLL_SECONDS", "1");
        let settings = OstoreSettings::from_env().unwrap().unwrap();
        assert_eq!(settings.prefix, "custom/prefix");
        assert_eq!(settings.delta_prefix(), "custom/prefix/delta");
        assert!(settings.poll_interval >= Duration::from_secs(15));

        for name in [
            "NMEM_EDGE_OSTORE_URL",
            "NMEM_EDGE_OSTORE_CREDENTIAL_FILE",
            "NMEM_EDGE_OSTORE_PREFIX",
            "NMEM_EDGE_OSTORE_POLL_SECONDS",
        ] {
            clear(name);
        }
    }
}
