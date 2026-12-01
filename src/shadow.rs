//! Out-of-band read-only comparison between the incumbent and edge endpoints.
//!
//! The complete transcript is validated before either endpoint is called, so a
//! mutating or credential-bearing entry cannot partially execute.
mod http;

pub use http::HttpMcpEndpoint;

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

use crate::contract::PINNED_TOOLS_FIXTURE as TOOLS_FIXTURE;
const MAX_TRANSCRIPT_BYTES: u64 = 1024 * 1024;
const MAX_CALLS: usize = 10_000;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ShadowCall {
    pub name: String,
    #[serde(default)]
    pub arguments: Value,
}

#[derive(Clone, Debug)]
pub struct ShadowPolicy {
    read_only: BTreeSet<String>,
    mutating: BTreeSet<String>,
}

impl ShadowPolicy {
    pub fn from_pinned_fixture() -> Result<Self, ShadowError> {
        let fixture: Value = serde_json::from_slice(TOOLS_FIXTURE)?;
        let tools = fixture
            .get("tools")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                ShadowError::InvalidTranscript("fixture has no tools array".to_string())
            })?;
        let mut read_only = BTreeSet::new();
        let mut mutating = BTreeSet::new();
        for tool in tools {
            let name = tool.get("name").and_then(Value::as_str).ok_or_else(|| {
                ShadowError::InvalidTranscript("fixture tool has no name".to_string())
            })?;
            if tool
                .pointer("/annotations/readOnlyHint")
                .and_then(Value::as_bool)
                == Some(true)
            {
                read_only.insert(name.to_string());
            } else {
                mutating.insert(name.to_string());
            }
        }
        if read_only.len() != 39 || mutating.len() != 24 || !read_only.is_disjoint(&mutating) {
            return Err(ShadowError::InvalidTranscript(
                "pinned read/write partition is inconsistent".to_string(),
            ));
        }
        Ok(Self {
            read_only,
            mutating,
        })
    }

    pub fn read_only_tools(&self) -> &BTreeSet<String> {
        &self.read_only
    }

    pub fn mutating_tools(&self) -> &BTreeSet<String> {
        &self.mutating
    }

    fn validate(&self, calls: &[ShadowCall]) -> Result<(), ShadowError> {
        if calls.is_empty() || calls.len() > MAX_CALLS {
            return Err(ShadowError::InvalidTranscript(format!(
                "shadow transcript must contain 1..={MAX_CALLS} calls"
            )));
        }
        for call in calls {
            if !self.read_only.contains(&call.name) {
                return Err(ShadowError::MutatingTool(call.name.clone()));
            }
            if !call.arguments.is_object() {
                return Err(ShadowError::InvalidTranscript(format!(
                    "{} arguments must be an object",
                    call.name
                )));
            }
            reject_sensitive_fields(&call.arguments)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ShadowComparison {
    pub tool: String,
    pub production_class: String,
    pub shadow_class: String,
    pub schema_match: bool,
    pub payload_match: bool,
    pub production_digest: Option<String>,
    pub shadow_digest: Option<String>,
    pub production_latency_ms: u64,
    pub shadow_latency_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ShadowReport {
    pub revision: String,
    pub total: usize,
    pub matches: usize,
    pub schema_differences: usize,
    pub production_errors: usize,
    pub shadow_errors: usize,
    pub comparisons: Vec<ShadowComparison>,
}

impl ShadowReport {
    pub fn write_atomic(&self, path: &Path) -> Result<(), ShadowError> {
        let parent = path
            .parent()
            .ok_or_else(|| ShadowError::InvalidReportPath(path.to_path_buf()))?;
        fs::create_dir_all(parent).map_err(|source| ShadowError::Io {
            path: parent.to_path_buf(),
            source,
        })?;
        let temp = parent.join(format!(".shadow-report-{}.tmp", Uuid::new_v4().simple()));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
            .open(&temp)
            .map_err(|source| ShadowError::Io {
                path: temp.clone(),
                source,
            })?;
        serde_json::to_writer(&mut file, self)?;
        file.write_all(b"\n").map_err(|source| ShadowError::Io {
            path: temp.clone(),
            source,
        })?;
        file.sync_all().map_err(|source| ShadowError::Io {
            path: temp.clone(),
            source,
        })?;
        fs::rename(&temp, path).map_err(|source| ShadowError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|source| {
            ShadowError::Io {
                path: path.to_path_buf(),
                source,
            }
        })?;
        File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|source| ShadowError::Io {
                path: parent.to_path_buf(),
                source,
            })?;
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum ShadowEndpointError {
    #[error("endpoint request failed: {0}")]
    Request(String),
}

#[derive(Debug, Error)]
pub enum ShadowError {
    #[error("invalid shadow transcript: {0}")]
    InvalidTranscript(String),
    #[error("shadow transcript contains mutating tool {0}")]
    MutatingTool(String),
    #[error("shadow transcript contains credential-like field {0}")]
    SensitiveField(String),
    #[error("invalid shadow endpoint: {0}")]
    InvalidEndpoint(String),
    #[error("invalid report path: {0}")]
    InvalidReportPath(PathBuf),
    #[error("shadow I/O failed at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("shadow JSON failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Endpoint(#[from] ShadowEndpointError),
}

#[async_trait]
pub trait ShadowEndpoint: Send + Sync {
    async fn call(&self, call: &ShadowCall) -> Result<Value, ShadowEndpointError>;
}

pub struct ShadowRunner {
    policy: ShadowPolicy,
    production: Arc<dyn ShadowEndpoint>,
    shadow: Arc<dyn ShadowEndpoint>,
}

impl ShadowRunner {
    pub fn new<P, S>(policy: ShadowPolicy, production: Arc<P>, shadow: Arc<S>) -> Self
    where
        P: ShadowEndpoint + 'static,
        S: ShadowEndpoint + 'static,
    {
        Self {
            policy,
            production,
            shadow,
        }
    }

    pub async fn run(&self, calls: Vec<ShadowCall>) -> Result<ShadowReport, ShadowError> {
        self.policy.validate(&calls)?;
        let mut comparisons = Vec::with_capacity(calls.len());
        for call in calls {
            let production_start = Instant::now();
            let production = self.production.call(&call).await;
            let production_latency_ms = elapsed_ms(production_start);
            let shadow_start = Instant::now();
            let shadow = self.shadow.call(&call).await;
            let shadow_latency_ms = elapsed_ms(shadow_start);
            comparisons.push(compare(
                &call.name,
                production,
                shadow,
                production_latency_ms,
                shadow_latency_ms,
            ));
        }
        let matches = comparisons.iter().filter(|row| row.schema_match).count();
        Ok(ShadowReport {
            revision: crate::BUILD_REVISION.to_string(),
            total: comparisons.len(),
            matches,
            schema_differences: comparisons.len().saturating_sub(matches),
            production_errors: comparisons
                .iter()
                .filter(|row| row.production_class == "transport_error")
                .count(),
            shadow_errors: comparisons
                .iter()
                .filter(|row| row.shadow_class == "transport_error")
                .count(),
            comparisons,
        })
    }
}

pub fn read_transcript(path: &Path) -> Result<Vec<ShadowCall>, ShadowError> {
    let metadata = fs::symlink_metadata(path).map_err(|source| ShadowError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.len() > MAX_TRANSCRIPT_BYTES
    {
        return Err(ShadowError::InvalidTranscript(
            "transcript must be a regular file no larger than 1 MiB".to_string(),
        ));
    }
    let file = File::open(path).map_err(|source| ShadowError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let mut calls = Vec::new();
    for line in BufReader::new(file).lines() {
        let line = line.map_err(|source| ShadowError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        if !line.trim().is_empty() {
            calls.push(serde_json::from_str(&line)?);
        }
    }
    Ok(calls)
}

fn reject_sensitive_fields(value: &Value) -> Result<(), ShadowError> {
    match value {
        Value::Object(values) => {
            for (key, value) in values {
                let normalized = key.to_ascii_lowercase();
                if [
                    "authorization",
                    "token",
                    "api_key",
                    "apikey",
                    "secret",
                    "password",
                    "credential",
                ]
                .iter()
                .any(|needle| normalized.contains(needle))
                {
                    return Err(ShadowError::SensitiveField(key.clone()));
                }
                reject_sensitive_fields(value)?;
            }
        }
        Value::Array(values) => {
            for value in values {
                reject_sensitive_fields(value)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn compare(
    tool: &str,
    production: Result<Value, ShadowEndpointError>,
    shadow: Result<Value, ShadowEndpointError>,
    production_latency_ms: u64,
    shadow_latency_ms: u64,
) -> ShadowComparison {
    let (production_class, production_shape, production_digest) = summarize(production);
    let (shadow_class, shadow_shape, shadow_digest) = summarize(shadow);
    ShadowComparison {
        tool: tool.to_string(),
        schema_match: production_shape.is_some()
            && production_class == shadow_class
            && production_shape == shadow_shape,
        payload_match: production_digest == shadow_digest,
        production_class,
        shadow_class,
        production_digest,
        shadow_digest,
        production_latency_ms,
        shadow_latency_ms,
    }
}

fn summarize(
    response: Result<Value, ShadowEndpointError>,
) -> (String, Option<String>, Option<String>) {
    match response {
        Err(_) => ("transport_error".to_string(), None, None),
        Ok(value) => {
            let class = value
                .pointer("/error/code")
                .and_then(Value::as_i64)
                .map_or_else(|| "success".to_string(), |code| format!("rpc_error:{code}"));
            let mut canonical = canonicalize(value);
            if let Value::Object(object) = &mut canonical {
                object.insert("id".to_string(), Value::Null);
            }
            let payload = serde_json::to_vec(&canonical).unwrap_or_default();
            let shape = serde_json::to_vec(&shape(&canonical)).unwrap_or_default();
            (class, Some(digest(&shape)), Some(digest(&payload)))
        }
    }
}

fn canonicalize(value: Value) -> Value {
    match value {
        Value::Object(values) => Value::Object(Map::from_iter(
            values
                .into_iter()
                .map(|(key, value)| (key, canonicalize(value)))
                .collect::<BTreeMap<_, _>>(),
        )),
        Value::Array(values) => Value::Array(values.into_iter().map(canonicalize).collect()),
        scalar => scalar,
    }
}

fn shape(value: &Value) -> Value {
    match value {
        Value::Null => json!("null"),
        Value::Bool(_) => json!("bool"),
        Value::Number(_) => json!("number"),
        Value::String(_) => json!("string"),
        Value::Array(values) => json!({
            "array": values.first().map(shape).unwrap_or_else(|| json!("empty"))
        }),
        Value::Object(values) => Value::Object(Map::from_iter(
            values
                .iter()
                .map(|(key, value)| (key.clone(), shape(value))),
        )),
    }
}

fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn elapsed_ms(start: Instant) -> u64 {
    start.elapsed().as_millis().min(u64::MAX as u128) as u64
}
