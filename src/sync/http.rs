use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;
use std::sync::RwLock;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, CONTENT_LENGTH, CONTENT_TYPE};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::store::{ImportLimits, Store, StoreError};

use super::compatibility::{
    classify_pinned_tools_contract, CompatibilityReport, DirectionCompatibility,
};
use super::merge::sha256_hex;
use super::state::{EventStreamOwner, RefreshHints};
use super::transport::{TransportFailure, TransportKind};
use super::{EffectResult, OwnerRelation, RemoteEffect, RemoteError, RemoteReplica, RemoteSession};

const API_KEY_HEADER: &str = "x-nmem-api-key";
const SESSION_HEADER: &str = "mcp-session-id";
const MAX_MCP_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const MAX_EXPORT_BYTES: usize = 512 * 1024 * 1024;
const MAX_EVENT_FRAME_BYTES: usize = 64 * 1024;
const EVENT_STREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(90);
const MIN_EXPORT_TIMEOUT: Duration = Duration::from_secs(300);
/// `memory_relation_list` accepts at most 200 links per call.
const RELATION_LIST_LIMIT: usize = 200;
/// Storage family for user/agent-curated Memory-to-Memory links.
pub(crate) const SEMANTIC_RELATION_FAMILY: &str = "MEMORY_RELATES_TO";

#[derive(Clone)]
struct RemoteEndpoint {
    mcp_url: reqwest::Url,
    export_url: reqwest::Url,
    checkpoint_url: reqwest::Url,
    event_url: reqwest::Url,
}

pub struct HttpRemoteReplica {
    store: Store,
    remote_identity: String,
    endpoints: BTreeMap<TransportKind, RemoteEndpoint>,
    sessions: RwLock<BTreeMap<TransportKind, String>>,
    api_key: HeaderValue,
    client: reqwest::Client,
    request_timeout: Duration,
}

#[derive(Clone)]
pub struct HttpEventSource {
    endpoints: BTreeMap<TransportKind, RemoteEndpoint>,
    api_key: HeaderValue,
    client: reqwest::Client,
    header_timeout: Duration,
    idle_timeout: Duration,
}

impl HttpRemoteReplica {
    pub(crate) async fn cache_get(
        &self,
        transport: TransportKind,
        path: &str,
        parameters: &[(&str, String)],
    ) -> Result<Value, RemoteError> {
        let mut url = self.endpoint(transport)?.mcp_url.clone();
        url.set_path(path);
        url.set_query(None);
        let response = self
            .client
            .get(url)
            .query(parameters)
            .header(API_KEY_HEADER, self.api_key.clone())
            .timeout(self.request_timeout)
            .send()
            .await
            .map_err(request_error)?;
        if !response.status().is_success() {
            return Err(RemoteError::new(
                TransportFailure::HttpStatus(response.status().as_u16()),
                format!(
                    "owner incremental read returned HTTP {}",
                    response.status().as_u16()
                ),
            ));
        }
        let bytes = bounded_body(response, MAX_MCP_RESPONSE_BYTES).await?;
        serde_json::from_slice(&bytes)
            .map_err(|_| RemoteError::protocol("invalid owner incremental JSON"))
    }

    pub(crate) async fn cache_memory(
        &self,
        transport: TransportKind,
        session: &RemoteSession,
        id: &str,
        space: &str,
    ) -> Result<Option<Value>, RemoteError> {
        let result = self
            .gateway_call(
                transport,
                session,
                "get_memory_by_id",
                &json!({"memory_id":id}),
            )
            .await?;
        if result["isError"] == true {
            // MCP domain errors are not proof of deletion.
            return self.confirm_memory_absent(transport, id, space).await;
        }
        let mut memory = mcp_tool_payload(&result)
            .ok_or_else(|| RemoteError::protocol("owner memory has no structured payload"))?;
        if memory["memory"].is_object() {
            memory = memory["memory"].take();
        }
        if memory["id"] != id {
            // The owner reports an unknown ID as a successful tool result with
            // a domain error payload, so identity alone cannot distinguish a
            // missing memory from protocol drift. Only a Space-scoped HTTP 404
            // proves absence; anything else keeps the repair queued.
            return self.confirm_memory_absent(transport, id, space).await;
        }
        if memory["space_id"] != space
            || !memory["content"].is_string()
            || !memory["labels"]
                .as_array()
                .is_some_and(|labels| labels.iter().all(Value::is_string))
        {
            return Err(RemoteError::protocol(
                "owner memory identity, Space or labels mismatch",
            ));
        }
        memory["type"] = json!("Memory");
        Ok(Some(memory))
    }

    /// A scoped 404 is the only deletion proof. Authentication, transport and
    /// server failures preserve the queued repair instead of deleting it.
    async fn confirm_memory_absent(
        &self,
        transport: TransportKind,
        id: &str,
        space: &str,
    ) -> Result<Option<Value>, RemoteError> {
        let mut url = self.endpoint(transport)?.mcp_url.clone();
        url.set_path("/memories");
        url.set_query(None);
        url.path_segments_mut()
            .map_err(|_| RemoteError::protocol("invalid owner URL"))?
            .push(id);
        let response = self
            .client
            .get(url)
            .query(&[("space_id", space)])
            .header(API_KEY_HEADER, self.api_key.clone())
            .timeout(self.request_timeout)
            .send()
            .await
            .map_err(request_error)?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Err(RemoteError::new(
            TransportFailure::HttpStatus(response.status().as_u16()),
            "owner did not confirm memory absence",
        ))
    }

    pub fn new(
        store: Store,
        remote_identity: impl Into<String>,
        tailscale_url: &str,
        cloudflare_url: &str,
        credential_file: &Path,
        timeout: Duration,
    ) -> Result<Self, RemoteError> {
        let remote_identity = remote_identity.into();
        if remote_identity.trim().is_empty() {
            return Err(RemoteError::protocol("remote identity is empty"));
        }
        let endpoints = BTreeMap::from([
            (
                TransportKind::Tailscale,
                RemoteEndpoint::new(tailscale_url)?,
            ),
            (
                TransportKind::Cloudflare,
                RemoteEndpoint::new(cloudflare_url)?,
            ),
        ]);
        let api_key = read_owner_secret(credential_file)?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(timeout.min(Duration::from_secs(15)))
            .build()
            .map_err(|error| RemoteError::protocol(format!("HTTP client: {error}")))?;
        Ok(Self {
            store,
            remote_identity,
            endpoints,
            sessions: RwLock::new(BTreeMap::new()),
            api_key,
            client,
            request_timeout: timeout,
        })
    }

    pub fn event_source(&self) -> HttpEventSource {
        HttpEventSource {
            endpoints: self.endpoints.clone(),
            api_key: self.api_key.clone(),
            client: self.client.clone(),
            header_timeout: self.request_timeout.min(Duration::from_secs(15)),
            idle_timeout: EVENT_STREAM_IDLE_TIMEOUT,
        }
    }

    /// Foreground gateway calls use their own session cache, never the sync
    /// effect/replay machinery. Preserve the owner's MCP tool result verbatim.
    pub(crate) async fn gateway_call(
        &self,
        transport: TransportKind,
        session: &RemoteSession,
        name: &str,
        arguments: &Value,
    ) -> Result<Value, RemoteError> {
        let response = self
            .tool_call(
                self.endpoint(transport)?,
                &session.session_id,
                &Uuid::new_v4().simple().to_string(),
                name,
                arguments,
            )
            .await?;
        if let Some(error) = response.get("error") {
            return Err(RemoteError::protocol(format!(
                "owner JSON-RPC error: {error}"
            )));
        }
        response
            .get("result")
            .filter(|result| result.is_object() && result["content"].is_array())
            .cloned()
            .ok_or_else(|| RemoteError::protocol("owner returned no MCP tool result"))
    }

    fn endpoint(&self, transport: TransportKind) -> Result<&RemoteEndpoint, RemoteError> {
        self.endpoints
            .get(&transport)
            .ok_or_else(|| RemoteError::protocol("remote transport is not configured"))
    }

    fn session_transport(&self, session: &RemoteSession) -> Result<TransportKind, RemoteError> {
        self.sessions
            .read()
            .map_err(|_| RemoteError::protocol("remote session registry is unavailable"))?
            .iter()
            .find_map(|(transport, session_id)| {
                (session_id == &session.session_id).then_some(*transport)
            })
            .ok_or_else(|| RemoteError::protocol("remote session is not bound"))
    }

    #[cfg(test)]
    fn session_binding_count(&self) -> usize {
        self.sessions.read().expect("session registry lock").len()
    }

    async fn mcp_request(
        &self,
        endpoint: &RemoteEndpoint,
        payload: &Value,
        session_id: Option<&str>,
        response_required: bool,
    ) -> Result<(HeaderMap, Value), RemoteError> {
        let mut request = self
            .client
            .post(endpoint.mcp_url.clone())
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "application/json, text/event-stream")
            .header(API_KEY_HEADER, self.api_key.clone())
            .timeout(self.request_timeout)
            .json(payload);
        if let Some(session_id) = session_id {
            request = request.header(SESSION_HEADER, session_id);
        }
        let response = request.send().await.map_err(request_error)?;
        let status = response.status();
        let headers = response.headers().clone();
        if !status.is_success() {
            return Err(RemoteError::new(
                TransportFailure::HttpStatus(status.as_u16()),
                format!("MCP request returned HTTP {}", status.as_u16()),
            ));
        }
        let bytes = bounded_body(response, MAX_MCP_RESPONSE_BYTES).await?;
        if bytes.is_empty() && !response_required {
            return Ok((headers, Value::Null));
        }
        let payload = parse_mcp_body(&bytes)?;
        Ok((headers, payload))
    }

    async fn post_admin(
        &self,
        url: reqwest::Url,
        accept: &'static str,
        body: Option<Value>,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, RemoteError> {
        let mut request = self
            .client
            .post(url)
            .header(ACCEPT, accept)
            .header(API_KEY_HEADER, self.api_key.clone())
            .timeout(timeout);
        if let Some(body) = body {
            request = request.header(CONTENT_TYPE, "application/json").json(&body);
        }
        let response = request.send().await.map_err(request_error)?;
        let status = response.status();
        if !status.is_success() {
            return Err(RemoteError::new(
                TransportFailure::HttpStatus(status.as_u16()),
                format!("remote admin request returned HTTP {}", status.as_u16()),
            ));
        }
        bounded_body(response, max_bytes).await
    }

    async fn tool_call(
        &self,
        endpoint: &RemoteEndpoint,
        session_id: &str,
        request_id: &str,
        operation: &str,
        arguments: &Value,
    ) -> Result<Value, RemoteError> {
        let (_, response) = self
            .mcp_request(
                endpoint,
                &json!({
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "method": "tools/call",
                    "params": {
                        "name": operation,
                        "arguments": arguments
                    }
                }),
                Some(session_id),
                true,
            )
            .await?;
        Ok(response)
    }

    async fn tools_compatibility(
        &self,
        endpoint: &RemoteEndpoint,
        session_id: &str,
        server_version: &str,
    ) -> Result<CompatibilityReport, RemoteError> {
        let tools = self.tools_manifest(endpoint, session_id).await?;
        classify_pinned_tools_contract(&tools, server_version).map_err(|error| {
            RemoteError::compatibility(format!("remote tools/list contract is invalid: {error}"))
        })
    }

    async fn tools_manifest(
        &self,
        endpoint: &RemoteEndpoint,
        session_id: &str,
    ) -> Result<Value, RemoteError> {
        let (_, tools_response) = self
            .mcp_request(
                endpoint,
                &json!({
                    "jsonrpc": "2.0",
                    "id": Uuid::new_v4().simple().to_string(),
                    "method": "tools/list",
                    "params": {}
                }),
                Some(session_id),
                true,
            )
            .await?;
        if tools_response.get("error").is_some() {
            return Err(RemoteError::compatibility(
                "remote tools/list returned JSON-RPC error",
            ));
        }
        Ok(tools_response)
    }

    fn require_push_compatible(session: &RemoteSession) -> Result<(), RemoteError> {
        if session.compatibility.push == DirectionCompatibility::Blocked {
            Err(RemoteError::compatibility(
                "remote mutation contract is blocked",
            ))
        } else {
            Ok(())
        }
    }
}

pub(crate) fn mcp_tool_payload(result: &Value) -> Option<Value> {
    result
        .get("structuredContent")
        .filter(|value| value.is_object())
        .cloned()
        .or_else(|| {
            result["content"].as_array()?.iter().find_map(|block| {
                (block["type"] == "text")
                    .then(|| serde_json::from_str(block["text"].as_str()?).ok())
                    .flatten()
            })
        })
}

struct EventStreamGuard {
    hints: RefreshHints,
    owner: EventStreamOwner,
}

impl Drop for EventStreamGuard {
    fn drop(&mut self) {
        self.hints.disconnect(&self.owner);
    }
}

impl HttpEventSource {
    pub async fn watch_transport(
        &self,
        transport: TransportKind,
        hints: RefreshHints,
    ) -> Result<(), RemoteError> {
        let endpoint = self
            .endpoints
            .get(&transport)
            .ok_or_else(|| RemoteError::protocol("remote transport is not configured"))?;
        let request = self
            .client
            .get(endpoint.event_url.clone())
            .header(ACCEPT, "text/event-stream")
            .header(API_KEY_HEADER, self.api_key.clone());
        let mut response = tokio::time::timeout(self.header_timeout, request.send())
            .await
            .map_err(|_| {
                RemoteError::new(
                    TransportFailure::Timeout,
                    "remote event stream header timeout",
                )
            })?
            .map_err(request_error)?;
        let status = response.status();
        if !status.is_success() {
            return Err(RemoteError::new(
                TransportFailure::HttpStatus(status.as_u16()),
                format!("remote event stream returned HTTP {}", status.as_u16()),
            ));
        }
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .map(str::trim);
        if content_type != Some("text/event-stream") {
            return Err(RemoteError::protocol(
                "remote event stream returned an invalid content type",
            ));
        }

        let owner = hints.connect(transport);
        let _owner_guard = EventStreamGuard {
            hints: hints.clone(),
            owner,
        };
        let mut parser = SseParser::new(MAX_EVENT_FRAME_BYTES);
        let result = loop {
            if !hints.is_current(&owner) {
                break Ok(());
            }
            match tokio::time::timeout(self.idle_timeout, response.chunk()).await {
                Ok(Ok(Some(chunk))) => parser.push(&chunk, &hints, &owner),
                Ok(Ok(None)) => {
                    parser.finish(&hints, &owner);
                    break Err(RemoteError::new(
                        TransportFailure::Unreachable,
                        "remote event stream closed",
                    ));
                }
                Ok(Err(error)) => {
                    parser.finish(&hints, &owner);
                    break Err(request_error(error));
                }
                Err(_) => {
                    parser.finish(&hints, &owner);
                    break Err(RemoteError::new(
                        TransportFailure::Timeout,
                        "remote event stream idle timeout",
                    ));
                }
            }
        };
        result
    }
}

impl RemoteEndpoint {
    fn new(mcp_url: &str) -> Result<Self, RemoteError> {
        let mcp_url = reqwest::Url::parse(mcp_url)
            .map_err(|_| RemoteError::protocol("remote MCP URL is malformed"))?;
        let mut export_url = mcp_url.clone();
        export_url.set_path("/data/export/download");
        export_url.set_query(None);
        let mut checkpoint_url = mcp_url.clone();
        checkpoint_url.set_path("/data/checkpoint");
        checkpoint_url.set_query(None);
        let mut event_url = mcp_url.clone();
        event_url.set_path("/events/stream");
        event_url.set_query(None);
        Ok(Self {
            mcp_url,
            export_url,
            checkpoint_url,
            event_url,
        })
    }
}

impl HttpRemoteReplica {
    /// Reuse the handshake manifest for gateway validation without an extra
    /// round trip or changing the reconciliation session's public contract.
    pub(crate) async fn initialize_with_tools(
        &self,
        transport: TransportKind,
    ) -> Result<(RemoteSession, Value), RemoteError> {
        let endpoint = self.endpoint(transport)?.clone();
        let (headers, response) = self
            .mcp_request(
                &endpoint,
                &json!({
                    "jsonrpc": "2.0",
                    "id": Uuid::new_v4().simple().to_string(),
                    "method": "initialize",
                    "params": {
                        "protocolVersion": crate::config::DEFAULT_PROTOCOL_VERSION,
                        "capabilities": {},
                        "clientInfo": {
                            "name": "nmem-edge-sync",
                            "version": crate::BUILD_REVISION
                        }
                    }
                }),
                None,
                true,
            )
            .await?;
        if response.get("error").is_some() {
            return Err(RemoteError::protocol(
                "remote initialize returned JSON-RPC error",
            ));
        }
        let server_version = response
            .pointer("/result/serverInfo/version")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let session_id = headers
            .get(SESSION_HEADER)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| RemoteError::protocol("remote initialize returned no session id"))?
            .to_string();
        self.mcp_request(
            &endpoint,
            &json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized",
                "params": {}
            }),
            Some(&session_id),
            false,
        )
        .await?;
        let tools = self.tools_manifest(&endpoint, &session_id).await?;
        let compatibility =
            classify_pinned_tools_contract(&tools, server_version).map_err(|error| {
                RemoteError::compatibility(format!(
                    "remote tools/list contract is invalid: {error}"
                ))
            })?;
        self.sessions
            .write()
            .map_err(|_| RemoteError::protocol("remote session registry is unavailable"))?
            .insert(transport, session_id.clone());
        Ok((
            RemoteSession {
                session_id,
                remote_identity: self.remote_identity.clone(),
                compatibility,
            },
            tools,
        ))
    }
}

#[async_trait]
impl RemoteReplica for HttpRemoteReplica {
    async fn initialize(&self, transport: TransportKind) -> Result<RemoteSession, RemoteError> {
        self.initialize_with_tools(transport)
            .await
            .map(|(session, _)| session)
    }

    async fn refresh_compatibility(
        &self,
        session: &RemoteSession,
    ) -> Result<CompatibilityReport, RemoteError> {
        let transport = self.session_transport(session)?;
        self.tools_compatibility(
            self.endpoint(transport)?,
            &session.session_id,
            &session.compatibility.server_version,
        )
        .await
    }

    async fn export(
        &self,
        session: &RemoteSession,
        now_unix_ms: i64,
    ) -> Result<super::state::VerifiedSnapshot, RemoteError> {
        if session.compatibility.pull == DirectionCompatibility::Blocked {
            return Err(RemoteError::compatibility(
                "remote export contract is blocked",
            ));
        }
        let transport = self.session_transport(session)?;
        let endpoint = self.endpoint(transport)?;
        let archive = self
            .post_admin(
                endpoint.export_url.clone(),
                "application/zip",
                Some(json!({})),
                MAX_EXPORT_BYTES,
                self.request_timeout.max(MIN_EXPORT_TIMEOUT),
            )
            .await?;
        self.store
            .verified_snapshot_from_archive(
                archive,
                &self.remote_identity,
                now_unix_ms,
                ImportLimits::default(),
            )
            .await
            .map_err(remote_export_error)
    }

    async fn fetch_space_profiles(
        &self,
        session: &RemoteSession,
    ) -> Result<Option<Value>, RemoteError> {
        if session.compatibility.pull == DirectionCompatibility::Blocked {
            return Ok(None);
        }
        let transport = self.session_transport(session)?;
        let endpoint = self.endpoint(transport)?;
        let response = self
            .tool_call(
                endpoint,
                &session.session_id,
                "gateway-space-profiles",
                "list_spaces",
                &json!({}),
            )
            .await?;
        if tool_response_rejected(&response) {
            return Ok(None);
        }
        Ok(tool_text_payload(&response))
    }

    async fn cache_relations(
        &self,
        transport: TransportKind,
        session: &RemoteSession,
        memory_id: &str,
        space_id: &str,
    ) -> Result<Option<Vec<OwnerRelation>>, RemoteError> {
        let result = self
            .gateway_call(
                transport,
                session,
                "memory_relation_list",
                &json!({"memory_id": memory_id, "limit": RELATION_LIST_LIMIT}),
            )
            .await?;
        if result["isError"] == true {
            // A domain error is not proof of anything; keep the existing links.
            return Ok(None);
        }
        let payload = mcp_tool_payload(&result)
            .ok_or_else(|| RemoteError::protocol("owner relation list has no payload"))?;
        parse_relation_list(&payload, memory_id, space_id).map(Some)
    }

    async fn apply(
        &self,
        session: &RemoteSession,
        effect: &RemoteEffect,
    ) -> Result<EffectResult, RemoteError> {
        Self::require_push_compatible(session)?;
        let transport = self.session_transport(session)?;
        let endpoint = self.endpoint(transport)?;
        let mut payload = self
            .store
            .rewrite_remote_payload(&self.remote_identity, effect.payload.clone())
            .await
            .map_err(|error| RemoteError::protocol(format!("remote payload: {error}")))?;
        if let Some(preview) = remote_plan_preview(&payload) {
            let response = self
                .tool_call(
                    endpoint,
                    &session.session_id,
                    &format!("{}:preview", effect.operation_key),
                    &effect.operation,
                    &preview,
                )
                .await?;
            if tool_response_rejected(&response) {
                return Ok(EffectResult::Rejected {
                    reason: "remote tool rejected the mutation preview".to_string(),
                });
            }
            let Some(plan_id) = remote_plan_id(&response) else {
                return Ok(EffectResult::Rejected {
                    reason: "remote mutation preview returned no plan id".to_string(),
                });
            };
            payload = with_remote_plan_id(payload, &plan_id)
                .ok_or_else(|| RemoteError::protocol("remote plan payload is not a JSON object"))?;
        }
        let response = self
            .tool_call(
                endpoint,
                &session.session_id,
                &effect.operation_key,
                &effect.operation,
                &payload,
            )
            .await?;
        if tool_response_rejected(&response) {
            return Ok(EffectResult::Rejected {
                reason: "remote tool rejected the mutation".to_string(),
            });
        }
        Ok(EffectResult::Applied {
            effect_token: sha256_hex(response.to_string().as_bytes()),
        })
    }

    async fn checkpoint(&self, session: &RemoteSession) -> Result<String, RemoteError> {
        Self::require_push_compatible(session)?;
        let transport = self.session_transport(session)?;
        let endpoint = self.endpoint(transport)?;
        let body = self
            .post_admin(
                endpoint.checkpoint_url.clone(),
                "application/json",
                None,
                MAX_MCP_RESPONSE_BYTES,
                self.request_timeout,
            )
            .await?;
        let response: Value = serde_json::from_slice(&body)
            .map_err(|error| RemoteError::compatibility(format!("checkpoint JSON: {error}")))?;
        if response.get("success").and_then(Value::as_bool) != Some(true)
            || response.get("checkpointed").and_then(Value::as_bool) != Some(true)
        {
            return Err(RemoteError::compatibility(
                "remote checkpoint was not accepted",
            ));
        }
        Ok(format!(
            "checkpoint_{}",
            sha256_hex(response.to_string().as_bytes())
        ))
    }
}

fn read_owner_secret(path: &Path) -> Result<HeaderValue, RemoteError> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| RemoteError::protocol(format!("remote credential metadata: {error}")))?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.permissions().mode() & 0o077 != 0
    {
        return Err(RemoteError::protocol(
            "remote credential file must be owner-only",
        ));
    }
    let value = fs::read_to_string(path)
        .map_err(|error| RemoteError::protocol(format!("remote credential read: {error}")))?;
    let value = value.trim();
    if value.is_empty() || value.contains('\n') {
        return Err(RemoteError::protocol(
            "remote credential must be one non-empty line",
        ));
    }
    HeaderValue::from_str(value)
        .map_err(|_| RemoteError::protocol("remote credential contains invalid header bytes"))
}

async fn bounded_body(
    mut response: reqwest::Response,
    maximum: usize,
) -> Result<Vec<u8>, RemoteError> {
    let content_length = response
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    if content_length.is_some_and(|length| length > maximum as u64) {
        return Err(RemoteError::protocol("remote response exceeds size limit"));
    }
    let capacity = content_length
        .and_then(|length| usize::try_from(length).ok())
        .unwrap_or_default()
        .min(maximum);
    let mut body = Vec::with_capacity(capacity);
    while let Some(chunk) = response.chunk().await.map_err(request_error)? {
        if chunk.len() > maximum.saturating_sub(body.len()) {
            return Err(RemoteError::protocol("remote response exceeds size limit"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

struct SseParser {
    max_frame_bytes: usize,
    frame_bytes: usize,
    line: Vec<u8>,
    data: Vec<u8>,
    dropping_frame: bool,
    dropped_line_has_content: bool,
}

impl SseParser {
    fn new(max_frame_bytes: usize) -> Self {
        Self {
            max_frame_bytes,
            frame_bytes: 0,
            line: Vec::new(),
            data: Vec::new(),
            dropping_frame: false,
            dropped_line_has_content: false,
        }
    }

    fn push(&mut self, bytes: &[u8], hints: &RefreshHints, owner: &EventStreamOwner) {
        for byte in bytes {
            if *byte == b'\n' {
                self.finish_line(hints, owner);
                continue;
            }
            self.frame_bytes = self.frame_bytes.saturating_add(1);
            if self.frame_bytes > self.max_frame_bytes {
                self.dropping_frame = true;
                self.dropped_line_has_content = true;
                self.line.clear();
                self.data.clear();
            } else if self.dropping_frame {
                if *byte != b'\r' {
                    self.dropped_line_has_content = true;
                }
            } else {
                self.line.push(*byte);
            }
        }
    }

    fn finish(&mut self, hints: &RefreshHints, owner: &EventStreamOwner) {
        if self.dropping_frame || !self.line.is_empty() || !self.data.is_empty() {
            hints.reject(owner);
        }
        self.reset_frame();
    }

    fn finish_line(&mut self, hints: &RefreshHints, owner: &EventStreamOwner) {
        if self.dropping_frame {
            if self.dropped_line_has_content {
                self.dropped_line_has_content = false;
            } else {
                hints.reject(owner);
                self.reset_frame();
            }
            return;
        }

        if self.line.last() == Some(&b'\r') {
            self.line.pop();
        }
        if self.line.is_empty() {
            if !self.data.is_empty() {
                hints.observe(owner, &self.data);
            }
            self.reset_frame();
            return;
        }
        if let Some(value) = self.line.strip_prefix(b"data:") {
            let value = value.strip_prefix(b" ").unwrap_or(value);
            if !self.data.is_empty() {
                self.data.push(b'\n');
            }
            self.data.extend_from_slice(value);
        }
        self.line.clear();
    }

    fn reset_frame(&mut self) {
        self.frame_bytes = 0;
        self.line.clear();
        self.data.clear();
        self.dropping_frame = false;
        self.dropped_line_has_content = false;
    }
}

fn parse_mcp_body(bytes: &[u8]) -> Result<Value, RemoteError> {
    if let Ok(value) = serde_json::from_slice(bytes) {
        return Ok(value);
    }
    for line in bytes.split(|byte| *byte == b'\n').rev() {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let Some(data) = line.strip_prefix(b"data:") else {
            continue;
        };
        let data = data.strip_prefix(b" ").unwrap_or(data);
        if data == b"[DONE]" || data.is_empty() {
            continue;
        }
        return serde_json::from_slice(data)
            .map_err(|error| RemoteError::protocol(format!("MCP SSE JSON: {error}")));
    }
    Err(RemoteError::protocol(
        "remote MCP response is not JSON or SSE",
    ))
}

/// Extracts the JSON payload a remote tool returned, preferring structured
/// content and falling back to the text content block.
/// Validate one owner `memory_relation_list` payload and normalise its rows.
///
/// Only active links whose two endpoints live in the requested Space are kept:
/// a cross-Space row would leak an identifier the lane cannot read, and a
/// deleted/suggested row must not become a local edge.
pub(crate) fn parse_relation_list(
    payload: &Value,
    memory_id: &str,
    space_id: &str,
) -> Result<Vec<OwnerRelation>, RemoteError> {
    if payload["memory_id"] != memory_id {
        return Err(RemoteError::protocol(
            "owner relation list belongs to another memory",
        ));
    }
    let rows = payload["relations"]
        .as_array()
        .ok_or_else(|| RemoteError::protocol("owner relation list has no rows"))?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        if row["status"].as_str() != Some("active") {
            continue;
        }
        if row["source_space_id"].as_str() != Some(space_id)
            || row["target_space_id"].as_str() != Some(space_id)
        {
            continue;
        }
        let (Some(from), Some(to)) = (
            row["source_memory_id"].as_str().filter(|id| !id.is_empty()),
            row["target_memory_id"].as_str().filter(|id| !id.is_empty()),
        ) else {
            continue;
        };
        if from != memory_id && to != memory_id {
            continue;
        }
        let Some(relation_type) = row["relation_type"].as_str().filter(|t| !t.is_empty()) else {
            continue;
        };
        // Keep the export shape so a reader cannot tell replica-written rows
        // from imported ones: family outside, specific type in properties.
        let mut value = row.clone();
        if !value["properties"].is_object() {
            value["properties"] = json!({});
        }
        value["properties"]["relation_type"] = json!(relation_type);
        value["properties"]["status"] = json!("active");
        let digest_source = serde_json::to_string(&value)
            .map_err(|error| RemoteError::protocol(format!("relation row JSON: {error}")))?;
        let remote_id = row["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("rel_{}", &sha256_hex(digest_source.as_bytes())[..32]));
        out.push(OwnerRelation {
            remote_id,
            from_memory_id: from.to_owned(),
            to_memory_id: to.to_owned(),
            relation_type: relation_type.to_owned(),
            value,
        });
    }
    Ok(out)
}

fn tool_text_payload(response: &Value) -> Option<Value> {
    if let Some(structured) = response.pointer("/result/structuredContent") {
        if !structured.is_null() {
            return Some(structured.clone());
        }
    }
    response
        .pointer("/result/content")
        .and_then(Value::as_array)?
        .iter()
        .filter(|item| item.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|item| item.get("text").and_then(Value::as_str))
        .find_map(|text| serde_json::from_str::<Value>(text).ok())
}

fn tool_response_rejected(response: &Value) -> bool {
    response.get("error").is_some()
        || response.pointer("/result/isError").and_then(Value::as_bool) == Some(true)
}

fn remote_plan_preview(payload: &Value) -> Option<Value> {
    let mut preview = payload.as_object()?.clone();
    preview.get("plan_id")?.as_str()?;
    preview.remove("plan_id");
    if preview.contains_key("dry_run") {
        preview.insert("dry_run".to_string(), Value::Bool(true));
    } else if preview.contains_key("preview") {
        preview.insert("preview".to_string(), Value::Bool(true));
    } else {
        return None;
    }
    Some(Value::Object(preview))
}

fn remote_plan_id(response: &Value) -> Option<String> {
    for pointer in ["/result/structuredContent/plan_id", "/result/plan_id"] {
        if let Some(plan_id) = response.pointer(pointer).and_then(Value::as_str) {
            return Some(plan_id.to_string());
        }
    }
    response
        .pointer("/result/content")
        .and_then(Value::as_array)?
        .iter()
        .filter(|item| item.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|item| item.get("text").and_then(Value::as_str))
        .find_map(|text| {
            serde_json::from_str::<Value>(text)
                .ok()?
                .get("plan_id")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
}

fn with_remote_plan_id(mut payload: Value, plan_id: &str) -> Option<Value> {
    payload
        .as_object_mut()?
        .insert("plan_id".to_string(), Value::String(plan_id.to_string()));
    Some(payload)
}

fn request_error(error: reqwest::Error) -> RemoteError {
    let failure = if error.is_timeout() {
        TransportFailure::Timeout
    } else {
        TransportFailure::Unreachable
    };
    RemoteError::new(
        failure,
        format!("remote transport: {}", error.without_url()),
    )
}

fn remote_export_error(error: StoreError) -> RemoteError {
    if matches!(
        error,
        StoreError::InvalidArchive(_) | StoreError::UnsupportedSchema { .. }
    ) {
        RemoteError::compatibility(format!("remote export: {error}"))
    } else {
        RemoteError::protocol(format!("remote export: {error}"))
    }
}

#[cfg(test)]
mod relation_tests {
    use super::*;

    fn payload(rows: Value) -> Value {
        json!({"memory_id": "m-focus", "relations": rows})
    }

    #[test]
    fn only_active_same_space_links_are_kept() {
        let rows = json!([
            {"id":"rel-a","source_memory_id":"m-focus","target_memory_id":"m-peer",
             "relation_type":"depends_on","status":"active",
             "source_space_id":"default","target_space_id":"default"},
            {"id":"rel-b","source_memory_id":"m-focus","target_memory_id":"m-gone",
             "relation_type":"depends_on","status":"deleted",
             "source_space_id":"default","target_space_id":"default"},
            {"id":"rel-c","source_memory_id":"m-focus","target_memory_id":"m-secret",
             "relation_type":"depends_on","status":"active",
             "source_space_id":"default","target_space_id":"private"},
            {"id":"rel-d","source_memory_id":"m-other","target_memory_id":"m-third",
             "relation_type":"depends_on","status":"active",
             "source_space_id":"default","target_space_id":"default"}
        ]);
        let links = parse_relation_list(&payload(rows), "m-focus", "default").unwrap();
        assert_eq!(links.len(), 1);
        assert_eq!(links[0].remote_id, "rel-a");
        assert_eq!(links[0].relation_type, "depends_on");
        // Export shape: the family lives outside, the specific type inside.
        assert_eq!(links[0].value["properties"]["relation_type"], "depends_on");
        assert_eq!(links[0].value["properties"]["status"], "active");
    }

    #[test]
    fn a_payload_for_another_memory_is_rejected() {
        let rows = json!([]);
        let mut body = payload(rows);
        body["memory_id"] = json!("m-somewhere-else");
        assert!(parse_relation_list(&body, "m-focus", "default").is_err());
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::convert::Infallible;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use axum::extract::State;
    use axum::http::{HeaderMap, HeaderValue};
    use axum::response::sse::{Event, Sse};
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use futures_util::{stream, StreamExt};
    use serde_json::{json, Value};
    use tempfile::TempDir;

    use crate::store::Store;
    use crate::sync::compatibility::{CompatibilityState, DirectionCompatibility};
    use crate::sync::state::RefreshHints;
    use crate::sync::transport::{TransportFailure, TransportKind};
    use crate::sync::RemoteReplica;

    use super::{
        parse_mcp_body, remote_plan_id, remote_plan_preview, with_remote_plan_id, EventStreamGuard,
        HttpEventSource, HttpRemoteReplica, RemoteEndpoint, SseParser, SESSION_HEADER,
    };

    const TOOLS_FIXTURE: &[u8] = crate::contract::PINNED_TOOLS_FIXTURE;

    #[test]
    fn parses_json_and_sse_without_accepting_empty_events() {
        assert_eq!(
            parse_mcp_body(br#"{"jsonrpc":"2.0","result":{"ok":true}}"#).unwrap()["result"]["ok"],
            true
        );
        assert_eq!(
            parse_mcp_body(
                b"event: message\r\ndata: {\"jsonrpc\":\"2.0\",\"result\":{\"ok\":true}}\r\n\r\n"
            )
            .unwrap()["result"]["ok"],
            true
        );
        assert!(parse_mcp_body(b"data: [DONE]\n").is_err());
    }

    #[test]
    fn dropping_event_owner_disconnects_stream_state() {
        let hints = RefreshHints::new(128);
        {
            let owner = hints.connect(TransportKind::Tailscale);
            let _guard = EventStreamGuard {
                hints: hints.clone(),
                owner,
            };
            assert_eq!(
                hints.snapshot().active_transport,
                Some(TransportKind::Tailscale)
            );
        }
        assert_eq!(hints.snapshot().active_transport, None);
        assert_eq!(hints.snapshot().disconnect_total, 1);
    }

    #[test]
    fn event_parser_ignores_heartbeats_and_bounds_invalid_frames() {
        let hints = RefreshHints::new(128);
        let owner = hints.connect(TransportKind::Tailscale);
        let mut parser = SseParser::new(128);

        parser.push(b": heartbeat\r\n\r\nevent: changed\r\n", &hints, &owner);
        parser.push(
            b"data: {\"event\":\"memory.changed\"}\r\n\r\n",
            &hints,
            &owner,
        );
        parser.push(b"data: not-json\n\n", &hints, &owner);
        parser.push(
            format!("data: {{\"value\":\"{}\"}}\n\n", "x".repeat(256)).as_bytes(),
            &hints,
            &owner,
        );
        // The Nowledge Mem owner frames: {"type":"data-change","change_type":...}.
        parser.push(
            b"data: {\"type\":\"data-change\",\"change_type\":\"memory_created\"}\r\n\r\n",
            &hints,
            &owner,
        );
        parser.finish(&hints, &owner);

        let snapshot = hints.snapshot();
        assert_eq!(snapshot.generation, 3);
        assert_eq!(snapshot.accepted_total, 2);
        assert_eq!(snapshot.rejected_total, 2);
    }

    #[tokio::test]
    async fn event_stream_header_timeout_is_bounded() {
        async fn stalled_headers() -> &'static str {
            tokio::time::sleep(Duration::from_secs(1)).await;
            "late"
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new().route("/events/stream", get(stalled_headers)),
            )
            .await
            .unwrap();
        });
        let url = format!("http://{address}/mcp/");
        let source = HttpEventSource {
            endpoints: BTreeMap::from([(
                TransportKind::Tailscale,
                RemoteEndpoint::new(&url).unwrap(),
            )]),
            api_key: HeaderValue::from_static("test-key"),
            client: reqwest::Client::new(),
            header_timeout: Duration::from_millis(20),
            idle_timeout: Duration::from_secs(1),
        };
        let hints = RefreshHints::new(128);

        let error = source
            .watch_transport(TransportKind::Tailscale, hints.clone())
            .await
            .unwrap_err();

        assert_eq!(error.failure(), &TransportFailure::Timeout);
        assert_eq!(hints.snapshot().active_transport, None);
        assert_eq!(hints.snapshot().reconnect_total, 0);
        server.abort();
    }

    #[test]
    fn remote_plan_rebind_uses_the_remote_preview_token() {
        let local = json!({
            "decision": "mark_unrelated",
            "dry_run": false,
            "memory_ids": ["memory-a", "memory-b"],
            "plan_id": "plan_local",
            "reason": "reviewed"
        });
        let preview = remote_plan_preview(&local).unwrap();
        assert_eq!(preview["dry_run"], true);
        assert!(preview.get("plan_id").is_none());
        assert_eq!(preview["reason"], "reviewed");

        let response = json!({
            "jsonrpc": "2.0",
            "result": {
                "content": [{
                    "type": "text",
                    "text": "{\"plan_id\":\"plan_remote\",\"preview\":true}"
                }],
                "isError": false
            }
        });
        let remote_plan = remote_plan_id(&response).unwrap();
        assert_eq!(remote_plan, "plan_remote");
        let rebound = with_remote_plan_id(local, &remote_plan).unwrap();
        assert_eq!(rebound["dry_run"], false);
        assert_eq!(rebound["plan_id"], "plan_remote");
    }

    #[tokio::test]
    async fn http_remote_captures_contract_events_and_bounds_sessions() {
        async fn mcp(
            State(calls): State<Arc<Mutex<Vec<String>>>>,
            Json(request): Json<Value>,
        ) -> (HeaderMap, Json<Value>) {
            let method = request["method"].as_str().unwrap().to_string();
            let initialize_count = {
                let mut calls = calls.lock().unwrap();
                calls.push(method.clone());
                calls
                    .iter()
                    .filter(|observed| observed.as_str() == "initialize")
                    .count()
            };
            let mut headers = HeaderMap::new();
            let result = match method.as_str() {
                "initialize" => {
                    headers.insert(
                        SESSION_HEADER,
                        HeaderValue::from_str(&format!("session-{initialize_count}")).unwrap(),
                    );
                    json!({
                        "capabilities": {"tools": {"listChanged": false}},
                        "protocolVersion": "2024-11-05",
                        "serverInfo": {"name": "upstream", "version": crate::contract::PINNED_SERVER_VERSION}
                    })
                }
                "notifications/initialized" => json!({}),
                "tools/list" => {
                    let mut fixture: Value = serde_json::from_slice(TOOLS_FIXTURE).unwrap();
                    fixture["tools"].as_array_mut().unwrap().push(json!({
                        "name": "web_search",
                        "inputSchema": {"properties": {}, "type": "object"},
                        "annotations": {
                            "destructiveHint": false,
                            "idempotentHint": true,
                            "openWorldHint": true,
                            "readOnlyHint": true
                        }
                    }));
                    fixture
                }
                _ => panic!("unexpected method {method}"),
            };
            (
                headers,
                Json(json!({"jsonrpc": "2.0", "id": request.get("id"), "result": result})),
            )
        }

        async fn events() -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
            Sse::new(
                stream::iter([
                    Ok(Event::default().comment("heartbeat")),
                    Ok(Event::default().data(r#"{"event":"memory.changed"}"#)),
                ])
                .chain(stream::pending()),
            )
        }

        let calls = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server_calls = calls.clone();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new()
                    .route("/mcp/", post(mcp))
                    .route("/events/stream", get(events))
                    .with_state(server_calls),
            )
            .await
            .unwrap();
        });
        let temp = TempDir::new().unwrap();
        let credential = temp.path().join("credential");
        fs::write(&credential, "test-key\n").unwrap();
        fs::set_permissions(&credential, fs::Permissions::from_mode(0o600)).unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let url = format!("http://{address}/mcp/");
        let remote = HttpRemoteReplica::new(
            store,
            "remote-primary",
            &url,
            &url,
            &credential,
            Duration::from_secs(5),
        )
        .unwrap();

        let session = remote.initialize(TransportKind::Tailscale).await.unwrap();

        assert_eq!(
            calls.lock().unwrap().as_slice(),
            ["initialize", "notifications/initialized", "tools/list"]
        );
        assert_eq!(session.compatibility.state, CompatibilityState::Additive);
        assert_eq!(
            session.compatibility.push,
            DirectionCompatibility::Compatible
        );
        assert_eq!(
            session.compatibility.server_version,
            crate::contract::PINNED_SERVER_VERSION
        );
        assert_eq!(session.compatibility.added_tools, ["web_search"]);
        let replacement = remote.initialize(TransportKind::Tailscale).await.unwrap();
        let cloudflare = remote.initialize(TransportKind::Cloudflare).await.unwrap();
        assert_eq!(remote.session_binding_count(), 2);
        assert!(remote.session_transport(&session).is_err());
        assert_eq!(
            remote.session_transport(&replacement).unwrap(),
            TransportKind::Tailscale
        );
        assert_eq!(
            remote.session_transport(&cloudflare).unwrap(),
            TransportKind::Cloudflare
        );

        let hints = RefreshHints::new(1024);
        let mut event_source = remote.event_source();
        event_source.idle_timeout = Duration::from_millis(20);
        let error = event_source
            .watch_transport(TransportKind::Tailscale, hints.clone())
            .await
            .unwrap_err();
        assert_eq!(error.failure(), &TransportFailure::Timeout);
        let event_state = hints.snapshot();
        assert_eq!(event_state.generation, 2);
        assert_eq!(event_state.accepted_total, 1);
        assert_eq!(event_state.rejected_total, 0);
        assert_eq!(event_state.disconnect_total, 1);
        assert_eq!(event_state.active_transport, None);
        server.abort();
    }
}
