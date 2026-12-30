mod passport;
pub mod protocol;
pub mod session;
mod sync_debug;

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use axum::extract::{ConnectInfo, DefaultBodyLimit, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use serde_json::{json, Value};
use thiserror::Error;
use tokio::time::timeout;
use uuid::Uuid;

use crate::auth::{AuthError, Authenticator, CredentialStore, Principal};
use crate::config::{ConfigError, EdgeConfig, DEFAULT_PROTOCOL_VERSION};
use crate::contract::{
    OWNER_SERVER_VERSION, OWNER_TOOLS_FIXTURE, PINNED_SERVER_VERSION,
    PINNED_TOOLS_FIXTURE as TOOLS_FIXTURE,
};
use crate::observability::{
    McpSessionErrorKind, Metrics, ServiceMetrics, StatusProbe, StatusProbeOutcome, StoreMetrics,
    ToolOutcome, TransportStatus,
};
use crate::store::{Store, StoreError};
use crate::sync::ostore::OstoreHandle;
use crate::sync::worker::{RuntimeTransportStatus, SyncRuntimeStatus};
use crate::tools::{AiProvider, OpenAiProvider, ToolRegistry, UnavailableAiProvider};
use passport::{attach_capability_passport, capability_passport};
use protocol::{
    error_response, is_json_content_type, parse_request, response_encoding, success_response,
    ResponseEncoding, INTERNAL_ERROR, INVALID_PARAMS, INVALID_REQUEST, METHOD_NOT_FOUND,
    REQUEST_TIMEOUT,
};
use session::{SessionError, SessionRegistry};
use sync_debug::{operation_status, sync_events, sync_status, sync_ui};

const SESSION_HEADER: &str = "mcp-session-id";
const PROTOCOL_HEADER: &str = "mcp-protocol-version";
const STATUS_STORE_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ToolContext {
    pub principal_id: String,
    pub space_id: String,
    pub agent_id: String,
    pub source_app: String,
    pub request_id: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ToolExecution {
    Local,
    Owner,
    Backup,
}

impl ToolExecution {
    pub(crate) const ALL: [Self; 3] = [Self::Local, Self::Owner, Self::Backup];

    pub(crate) fn labels(self) -> (&'static str, &'static str) {
        match self {
            Self::Local => ("local", "none"),
            Self::Owner => ("owner", "none"),
            Self::Backup => ("local", "owner_unavailable"),
        }
    }
}

/// Shared with the observation guard so timeout and cancellation retain the
/// source actually being executed, including cancellation inside a backup read.
#[derive(Clone)]
pub struct ExecutionTrace(Arc<AtomicU8>);

impl ExecutionTrace {
    pub fn new(source: ToolExecution) -> Self {
        Self(Arc::new(AtomicU8::new(source as u8)))
    }

    pub fn set(&self, source: ToolExecution) {
        self.0.store(source as u8, Ordering::Relaxed);
    }

    pub fn source(&self) -> ToolExecution {
        match self.0.load(Ordering::Relaxed) {
            1 => ToolExecution::Owner,
            2 => ToolExecution::Backup,
            _ => ToolExecution::Local,
        }
    }
}

#[derive(Debug, Error)]
#[error("{message}")]
pub struct ToolCallError {
    pub message: String,
}

impl ToolCallError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

#[async_trait]
pub trait ToolHandler: Send + Sync {
    async fn call(
        &self,
        context: ToolContext,
        name: &str,
        arguments: Value,
    ) -> Result<Value, ToolCallError>;

    fn ready(&self) -> bool;

    fn execution_source(&self) -> ToolExecution {
        ToolExecution::Local
    }

    /// Foreground transport observations, ordered as Tailscale then Cloudflare.
    /// Handlers without remote routing leave synchronization as the authority.
    fn transport_health(&self) -> Option<[TransportStatus; 2]> {
        None
    }

    async fn call_traced(
        &self,
        context: ToolContext,
        name: &str,
        arguments: Value,
        _trace: ExecutionTrace,
    ) -> Result<Value, ToolCallError> {
        self.call(context, name, arguments).await
    }
}

pub struct UnavailableToolHandler;

#[async_trait]
impl ToolHandler for UnavailableToolHandler {
    async fn call(
        &self,
        _context: ToolContext,
        _name: &str,
        _arguments: Value,
    ) -> Result<Value, ToolCallError> {
        Err(ToolCallError::new(
            "local tool handlers are not installed in this build unit",
        ))
    }

    fn ready(&self) -> bool {
        false
    }
}

#[derive(Clone)]
pub struct McpService {
    state: AppState,
}

#[derive(Clone)]
pub(super) struct AppState {
    config: EdgeConfig,
    auth: Authenticator,
    sessions: SessionRegistry,
    handler: Arc<dyn ToolHandler>,
    tools: Value,
    tool_names: BTreeSet<String>,
    metrics: Metrics,
    store: Option<Store>,
    sync_status: SyncRuntimeStatus,
    ostore: Option<OstoreHandle>,
    local_principal_allowed: bool,
}

#[derive(Clone, Copy)]
pub(super) struct ServiceSnapshot {
    metrics: ServiceMetrics,
    store: Option<StoreMetrics>,
    handler_available: bool,
    sessions_available: bool,
    replica_initialized: bool,
}

#[derive(Debug, Error)]
pub enum ServiceError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Auth(#[from] AuthError),
    #[error("pinned tools fixture is invalid: {0}")]
    Fixture(#[from] serde_json::Error),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("tool registry is invalid: {0}")]
    Registry(String),
}

impl McpService {
    pub fn new(
        config: EdgeConfig,
        auth: Authenticator,
        handler: Arc<dyn ToolHandler>,
    ) -> Result<Self, ServiceError> {
        Self::new_with_store(config, auth, handler, None)
    }

    fn new_with_store(
        config: EdgeConfig,
        auth: Authenticator,
        handler: Arc<dyn ToolHandler>,
        store: Option<Store>,
    ) -> Result<Self, ServiceError> {
        config.validate()?;
        let tools: Value = serde_json::from_slice(if config.owner_gateway() {
            OWNER_TOOLS_FIXTURE
        } else {
            TOOLS_FIXTURE
        })?;
        let tool_names: BTreeSet<String> = tools["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
            .collect();
        let metrics = Metrics::new(tool_names.iter().cloned());
        let sessions = SessionRegistry::new(
            config.session_ttl,
            config.max_sessions,
            store.clone(),
            metrics.clone(),
        );
        let local_principal_allowed = config.permits_local_principal_on(config.listen_addrs[0]);
        Ok(Self {
            state: AppState {
                ostore: None,
                config,
                auth,
                sessions,
                handler,
                tools,
                tool_names,
                metrics,
                store,
                sync_status: SyncRuntimeStatus::disabled(),
                local_principal_allowed,
            },
        })
    }

    pub fn production(config: EdgeConfig) -> Result<Self, ServiceError> {
        config.validate()?;
        let principal = Principal::new(
            config.loopback_principal_id.clone(),
            config.loopback_space_id.clone(),
            [config.loopback_space_id.clone()],
            config.loopback_agent_id.clone(),
            config.loopback_source_app.clone(),
        )?;
        let credentials = match &config.credential_file {
            Some(path) => CredentialStore::load(path)?,
            None => CredentialStore::default(),
        };
        let ai: Arc<dyn AiProvider> = match (
            config.provider_endpoint.as_deref(),
            config.provider_model.as_deref(),
            config.provider_credential_file.as_deref(),
        ) {
            (Some(endpoint), Some(model), Some(credential_file)) => Arc::new(
                OpenAiProvider::new(
                    endpoint,
                    model,
                    credential_file,
                    &config.provider_allowed_hosts,
                    config.request_timeout,
                )
                .map_err(|error| ServiceError::Registry(error.to_string()))?,
            ),
            _ => Arc::new(UnavailableAiProvider),
        };
        // The integrity check is a full-database scan; on a slow volume it must
        // not hold the listeners hostage (2026-12-21: an hour of downtime per
        // restart). Defer it to a background task unless asked otherwise.
        let verification = crate::store::StartupVerification::from_env();
        let store = if config.production_owner {
            Store::open_production_with_verification(
                &config.state_root,
                crate::operator::PRODUCTION_TARGET,
                config.remote_writes_enabled,
                config.remote_identity.as_deref(),
                verification,
            )?
        } else {
            Store::open_with_verification(&config.state_root, verification)?
        };
        if verification == crate::store::StartupVerification::Deferred {
            // The background task must not keep the process lock alive after
            // the service (or a test's temporary instance) is dropped.
            let verify = store.downgrade();
            tokio::spawn(async move {
                // Let the listeners bind and the lane settle first.
                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                let Some(verify) = verify.upgrade() else {
                    return;
                };
                match verify.verify_integrity().await {
                    Ok(()) => eprintln!("nmem-edge background integrity verification passed"),
                    Err(error) => eprintln!(
                        "nmem-edge background integrity verification FAILED: {error} (store flagged unverified)"
                    ),
                }
            });
        }
        let local = ToolRegistry::with_provider(store.clone(), ai)
            .map_err(|error| ServiceError::Registry(error.to_string()))?;
        let handler: Arc<dyn ToolHandler> = if config.owner_gateway() {
            Arc::new(
                crate::tools::OwnerGateway::new(&config, store.clone(), local)
                    .map_err(|error| ServiceError::Registry(error.to_string()))?,
            )
        } else {
            Arc::new(local)
        };
        Self::new_with_store(
            config,
            Authenticator::new(principal, credentials),
            handler,
            Some(store),
        )
    }

    pub fn router(&self) -> Router {
        self.router_for_listener(self.state.config.listen_addrs[0])
    }

    pub fn router_for_listener(&self, listener: SocketAddr) -> Router {
        let mut state = self.state.clone();
        state.local_principal_allowed = state.config.permits_local_principal_on(listener);
        Router::new()
            .route("/mcp", post(post_mcp).delete(delete_mcp))
            .route("/mcp/", post(post_mcp).delete(delete_mcp))
            .route("/healthz", get(healthz))
            .route("/readyz", get(readyz))
            .route("/metrics", get(metrics))
            .route("/internal/ostore/notify", post(ostore_notify))
            .route("/debug/ostore", get(ostore_status))
            .route("/debug/sync", get(sync_status))
            .route("/debug/sync/events", get(sync_events))
            .route("/debug/sync/ui", get(sync_ui))
            .route("/debug/operations/:operation_id", get(operation_status))
            .layer(DefaultBodyLimit::max(state.config.max_request_bytes))
            .with_state(state)
    }

    pub fn store(&self) -> Option<Store> {
        self.state.store.clone()
    }

    pub fn with_sync_status(mut self, status: SyncRuntimeStatus) -> Self {
        self.state.sync_status = status;
        self
    }

    /// Attach the ostore delta lane: enables `/internal/ostore/notify` and
    /// `/debug/ostore`.
    pub fn with_ostore(mut self, handle: OstoreHandle) -> Self {
        self.state.ostore = Some(handle);
        self
    }
}

/// `POST /internal/ostore/notify` — the object store (or the owner's backup
/// run) tells the edge that a new delta was committed, so the lane does not have
/// to wait for its poll interval. Disabled unless a notify token is configured:
/// an unauthenticated endpoint that triggers work is not acceptable.
async fn ostore_notify(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let Some(handle) = state.ostore.as_ref() else {
        return response(
            StatusCode::NOT_FOUND,
            "application/json",
            br#"{"error":"ostore lane is not enabled"}"#.to_vec(),
            None,
            None,
        );
    };
    let presented = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    match handle.authorized(presented) {
        None => response(
            StatusCode::NOT_FOUND,
            "application/json",
            br#"{"error":"ostore notifications are not configured"}"#.to_vec(),
            None,
            None,
        ),
        Some(false) => response(
            StatusCode::UNAUTHORIZED,
            "application/json",
            br#"{"error":"invalid notify token"}"#.to_vec(),
            None,
            None,
        ),
        Some(true) => {
            handle.wake();
            response(
                StatusCode::ACCEPTED,
                "application/json",
                br#"{"accepted":true}"#.to_vec(),
                None,
                None,
            )
        }
    }
}

async fn ostore_status(
    State(state): State<AppState>,
    connect: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
) -> Response {
    if let Some(response) = status_auth_error(&state, connect, &headers) {
        return response;
    }
    let Some(handle) = state.ostore.as_ref() else {
        return response(
            StatusCode::OK,
            "application/json",
            br#"{"enabled":false}"#.to_vec(),
            None,
            None,
        );
    };
    let snapshot = handle.snapshot();
    let body = serde_json::to_vec(&snapshot).unwrap_or_else(|_| b"{}".to_vec());
    response(StatusCode::OK, "application/json", body, None, None)
}

async fn metrics(
    State(state): State<AppState>,
    connect: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
) -> Response {
    if let Some(response) = status_auth_error(&state, connect, &headers) {
        return response;
    }
    let snapshot = service_snapshot(&state).await;
    let phases = state.store.as_ref().map(Store::phase_metrics);
    let sync = state.sync_status.snapshot();
    response(
        StatusCode::OK,
        "text/plain; version=0.0.4; charset=utf-8",
        state
            .metrics
            .render(snapshot.metrics, snapshot.store, phases, &sync)
            .into_bytes(),
        None,
        None,
    )
}

async fn healthz(
    State(state): State<AppState>,
    connect: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
) -> Response {
    if let Some(response) = status_auth_error(&state, connect, &headers) {
        return response;
    }
    let sessions = state.sessions.len().unwrap_or_default();
    json_http(
        StatusCode::OK,
        json!({"status": "ok", "sessions": sessions, "revision": crate::BUILD_REVISION}),
        None,
        None,
    )
}

async fn readyz(
    State(state): State<AppState>,
    connect: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
) -> Response {
    if let Some(response) = status_auth_error(&state, connect, &headers) {
        return response;
    }
    let snapshot = service_snapshot(&state).await;
    let status = if snapshot.metrics.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let (store_generation, index_lag_generations, sync_lag_generations, unresolved_conflicts) =
        snapshot.store.map_or((0, 0, 0, 0), |store| {
            (
                store.store_generation,
                store
                    .store_generation
                    .saturating_sub(store.index_generation),
                store
                    .store_generation
                    .saturating_sub(store.remote_converged_generation),
                store.unresolved_conflicts,
            )
        });
    json_http(
        status,
        json!({
            "ready": snapshot.metrics.ready,
            "reason": if snapshot.metrics.ready {
                Value::Null
            } else if !snapshot.sessions_available {
                json!("session_registry_unavailable")
            } else if !snapshot.handler_available {
                json!("tool_handlers_unavailable")
            } else if !snapshot.metrics.local_available {
                json!("local_store_unavailable")
            } else if !snapshot.replica_initialized {
                json!("replica_uninitialized")
            } else {
                json!("unknown")
            },
            "local": {
                "available": snapshot.metrics.local_available,
                "store_available": snapshot.metrics.store_available,
                "integrity_verified": snapshot.store.as_ref().is_some_and(|store| store.integrity_verified),
                "replica_initialized": snapshot.replica_initialized,
                "store_generation": store_generation,
                "index_lag_generations": index_lag_generations
            },
            "provider": {
                "configured": snapshot.metrics.provider_configured
            },
            "synchronization": {
                "enabled": state.sync_status.snapshot().enabled,
                "remote_writes_enabled": snapshot.metrics.remote_writes_enabled,
                "lag_generations": snapshot.metrics.remote_convergence_applicable.then_some(sync_lag_generations),
                "unresolved_conflicts": unresolved_conflicts
            },
            "transports": {
                "tailscale": snapshot.metrics.tailscale.as_str(),
                "cloudflare": snapshot.metrics.cloudflare.as_str()
            },
            "revision": crate::BUILD_REVISION
        }),
        None,
        None,
    )
}

pub(super) fn status_auth_error(
    state: &AppState,
    connect: Option<ConnectInfo<SocketAddr>>,
    headers: &HeaderMap,
) -> Option<Response> {
    status_principal(state, connect, headers)
        .err()
        .map(|response| *response)
}

pub(super) fn status_principal(
    state: &AppState,
    connect: Option<ConnectInfo<SocketAddr>>,
    headers: &HeaderMap,
) -> Result<Principal, Box<Response>> {
    let request_id = request_id(headers);
    let Some(ConnectInfo(peer)) = connect else {
        return if state.local_principal_allowed {
            authenticate_request(state, state.config.listen_addrs[0], headers)
                .map_err(|error| Box::new(auth_error(error, &request_id)))
        } else {
            Err(Box::new(transport_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "client address unavailable",
                &request_id,
            )))
        };
    };
    authenticate_request(state, peer, headers)
        .map_err(|error| Box::new(auth_error(error, &request_id)))
}

fn authenticate_request(
    state: &AppState,
    peer: SocketAddr,
    headers: &HeaderMap,
) -> Result<Principal, AuthError> {
    if !state.local_principal_allowed && headers.get(header::AUTHORIZATION).is_none() {
        return Err(AuthError::BearerRequired);
    }
    state
        .auth
        .authenticate(peer.ip(), headers, state.local_principal_allowed)
}

pub(super) async fn service_snapshot(state: &AppState) -> ServiceSnapshot {
    let sessions = match state.sessions.snapshot() {
        Ok(snapshot) => {
            state
                .metrics
                .observe_status_probe(StatusProbe::Sessions, StatusProbeOutcome::Success);
            Some(snapshot)
        }
        Err(_) => {
            state
                .metrics
                .observe_status_probe(StatusProbe::Sessions, StatusProbeOutcome::Error);
            None
        }
    };
    let sessions_available = sessions.is_some();
    let handler_available = state.handler.ready();
    let store = match &state.store {
        Some(store) => match timeout(
            STATUS_STORE_TIMEOUT,
            store.runtime_metrics_cached(now_unix_ms(), state.config.remote_identity.as_deref()),
        )
        .await
        {
            Ok(Ok(metrics)) => {
                state
                    .metrics
                    .observe_status_probe(StatusProbe::Store, StatusProbeOutcome::Success);
                Some(metrics)
            }
            Ok(Err(_)) => {
                state
                    .metrics
                    .observe_status_probe(StatusProbe::Store, StatusProbeOutcome::Error);
                None
            }
            Err(_) => {
                state
                    .metrics
                    .observe_status_probe(StatusProbe::Store, StatusProbeOutcome::Timeout);
                None
            }
        },
        None => {
            state
                .metrics
                .observe_status_probe(StatusProbe::Store, StatusProbeOutcome::Disabled);
            None
        }
    };
    let store_available = store
        .as_ref()
        .is_some_and(|metrics| metrics.integrity_verified);
    let replica_initialized = state.store.is_none()
        || store
            .as_ref()
            .is_some_and(|metrics| metrics.replica_initialized);
    let local_available =
        sessions_available && handler_available && (state.store.is_none() || store_available);
    let ready = local_available && (state.config.owner_gateway() || replica_initialized);
    let sync = state.sync_status.snapshot();
    let [tailscale, cloudflare] = if state.config.owner_gateway() {
        state
            .handler
            .transport_health()
            .unwrap_or([TransportStatus::Unknown; 2])
    } else {
        [
            transport_status(sync.tailscale),
            transport_status(sync.cloudflare),
        ]
    };
    ServiceSnapshot {
        metrics: ServiceMetrics {
            local_available,
            store_available,
            ready,
            mcp_sessions_initialized: sessions
                .map(|snapshot| snapshot.initialized as u64)
                .unwrap_or_default(),
            mcp_sessions_uninitialized: sessions
                .map(|snapshot| snapshot.uninitialized as u64)
                .unwrap_or_default(),
            provider_configured: state.config.provider_endpoint.is_some(),
            remote_writes_enabled: state.config.remote_writes_enabled,
            remote_convergence_applicable: !state.config.owner_gateway(),
            tailscale,
            cloudflare,
        },
        store,
        handler_available,
        sessions_available,
        replica_initialized,
    }
}

fn transport_status(status: RuntimeTransportStatus) -> TransportStatus {
    match status {
        RuntimeTransportStatus::Disabled => TransportStatus::Disabled,
        RuntimeTransportStatus::Healthy => TransportStatus::Healthy,
        RuntimeTransportStatus::Degraded => TransportStatus::Degraded,
        RuntimeTransportStatus::Down => TransportStatus::Down,
    }
}

async fn post_mcp(
    State(state): State<AppState>,
    connect: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let started = Instant::now();
    let request_id = request_id(&headers);
    let metrics = state.metrics.clone();
    if !is_json_content_type(&headers) {
        let response = transport_error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "content-type must be application/json",
            &request_id,
        );
        metrics.observe_mcp_http_response("other", response.status().as_u16());
        return response;
    }
    let Some(encoding) = response_encoding(&headers) else {
        let response = transport_error(
            StatusCode::NOT_ACCEPTABLE,
            "accept must include application/json or text/event-stream",
            &request_id,
        );
        metrics.observe_mcp_http_response("other", response.status().as_u16());
        return response;
    };
    let Some(peer) = connect.map(|ConnectInfo(peer)| peer) else {
        let response = transport_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "client address unavailable",
            &request_id,
        );
        metrics.observe_mcp_http_response("other", response.status().as_u16());
        return response;
    };
    let principal = match authenticate_request(&state, peer, &headers) {
        Ok(principal) => principal,
        Err(error) => {
            let response = auth_error(error, &request_id);
            metrics.observe_mcp_http_response("other", response.status().as_u16());
            return response;
        }
    };
    let rpc = match parse_request(&body) {
        Ok(rpc) => rpc,
        Err(error) => {
            let response = rpc_http(StatusCode::BAD_REQUEST, error, encoding, None, &request_id);
            metrics.observe_mcp_http_response("other", response.status().as_u16());
            return response;
        }
    };
    let method = rpc.method.clone();
    let observation = metrics.start_request(&method, started);
    let response = dispatch_mcp(state, headers, principal, rpc, encoding, request_id).await;
    let outcome = if response.status() == StatusCode::GATEWAY_TIMEOUT {
        ToolOutcome::Timeout
    } else if response.status().is_success() {
        ToolOutcome::Success
    } else {
        ToolOutcome::Error
    };
    let status = response.status().as_u16();
    observation.finish(outcome);
    metrics.observe_mcp_http_response(&method, status);
    response
}

async fn dispatch_mcp(
    state: AppState,
    headers: HeaderMap,
    principal: Principal,
    rpc: protocol::RpcRequest,
    encoding: ResponseEncoding,
    request_id: String,
) -> Response {
    if rpc.method == "initialize" {
        return initialize(state, headers, principal, rpc, encoding, request_id).await;
    }

    let method = rpc.method.clone();
    let Some(session_id) = header_str(&headers, SESSION_HEADER) else {
        return transport_error(
            StatusCode::BAD_REQUEST,
            "mcp-session-id is required",
            &request_id,
        );
    };
    let protocol_version = header_str(&headers, PROTOCOL_HEADER);
    let requires_initialized = method != "notifications/initialized";
    let context_binding_allowed =
        state.local_principal_allowed && !headers.contains_key(header::AUTHORIZATION);
    let mut session = match state
        .sessions
        .get(
            session_id,
            &principal.id,
            |space| principal.allows_space(space),
            protocol_version,
            requires_initialized,
            context_binding_allowed,
        )
        .await
    {
        Ok(session) => session,
        Err(error) => {
            return session_error(
                &state.metrics,
                &method,
                error,
                rpc.id,
                encoding,
                &request_id,
            )
        }
    };
    if method == "tools/call" {
        let arguments = rpc.params.get("arguments").unwrap_or(&Value::Null);
        let agent_id = arguments.get("agent_id").and_then(Value::as_str);
        let source_app = arguments.get("source_app").and_then(Value::as_str);
        session = match state
            .sessions
            .bind_context(session_id, &principal.id, agent_id, source_app)
            .await
        {
            Ok(session) => session,
            Err(error) => {
                return session_error(
                    &state.metrics,
                    &method,
                    error,
                    rpc.id,
                    encoding,
                    &request_id,
                )
            }
        };
    }
    if let Err(message) = validate_context(&session.context, &rpc.params) {
        return rpc_http(
            StatusCode::FORBIDDEN,
            error_response(rpc.id.unwrap_or(Value::Null), INVALID_PARAMS, message),
            encoding,
            Some(session_id),
            &request_id,
        );
    }

    match method.as_str() {
        "notifications/initialized" if rpc.id.is_none() => {
            if let Err(error) = state.sessions.mark_initialized(session_id).await {
                return session_error(&state.metrics, &method, error, None, encoding, &request_id);
            }
            empty_http(StatusCode::ACCEPTED, Some(session_id), &request_id)
        }
        "notifications/initialized" => rpc_http(
            StatusCode::BAD_REQUEST,
            error_response(
                rpc.id.unwrap_or(Value::Null),
                INVALID_REQUEST,
                "initialized must be a notification",
            ),
            encoding,
            Some(session_id),
            &request_id,
        ),
        "tools/list" => {
            let id = match rpc.id {
                Some(id) => id,
                None => return empty_http(StatusCode::ACCEPTED, Some(session_id), &request_id),
            };
            rpc_http(
                StatusCode::OK,
                success_response(id, state.tools),
                encoding,
                Some(session_id),
                &request_id,
            )
        }
        "tools/call" => {
            handle_tool_call(
                state,
                session.context,
                rpc,
                encoding,
                session_id,
                request_id,
            )
            .await
        }
        _ if rpc.id.is_none() => empty_http(StatusCode::ACCEPTED, Some(session_id), &request_id),
        _ => rpc_http(
            StatusCode::OK,
            error_response(
                rpc.id.unwrap_or(Value::Null),
                METHOD_NOT_FOUND,
                "Method not found",
            ),
            encoding,
            Some(session_id),
            &request_id,
        ),
    }
}

async fn initialize(
    state: AppState,
    headers: HeaderMap,
    principal: Principal,
    rpc: protocol::RpcRequest,
    encoding: ResponseEncoding,
    request_id: String,
) -> Response {
    let Some(id) = rpc.id else {
        return rpc_http(
            StatusCode::BAD_REQUEST,
            error_response(Value::Null, INVALID_REQUEST, "initialize requires an id"),
            encoding,
            None,
            &request_id,
        );
    };
    if headers.contains_key(SESSION_HEADER) {
        return rpc_http(
            StatusCode::BAD_REQUEST,
            error_response(id, INVALID_REQUEST, "initialize must not reuse a session"),
            encoding,
            None,
            &request_id,
        );
    }
    if !rpc.params["protocolVersion"].is_string() {
        return rpc_http(
            StatusCode::BAD_REQUEST,
            error_response(id, INVALID_PARAMS, "protocolVersion is required"),
            encoding,
            None,
            &request_id,
        );
    }
    let protocol_version = DEFAULT_PROTOCOL_VERSION.to_owned();
    let context = ToolContext {
        principal_id: principal.id.clone(),
        space_id: principal.default_space.clone(),
        agent_id: principal.agent_id.clone(),
        source_app: principal.source_app.clone(),
        request_id: None,
    };
    if let Err(message) = validate_context(&context, &rpc.params) {
        return rpc_http(
            StatusCode::FORBIDDEN,
            error_response(id, INVALID_PARAMS, message),
            encoding,
            None,
            &request_id,
        );
    }
    let context_binding_allowed =
        state.local_principal_allowed && !headers.contains_key(header::AUTHORIZATION);
    let session =
        match state
            .sessions
            .create(protocol_version.clone(), context, context_binding_allowed)
        {
            Ok(session) => session,
            Err(SessionError::Capacity) => {
                state.metrics.observe_mcp_session_error(
                    "initialize",
                    McpSessionErrorKind::Capacity,
                    StatusCode::TOO_MANY_REQUESTS.as_u16(),
                );
                return transport_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "session capacity reached",
                    &request_id,
                );
            }
            Err(error) => {
                let status = session_status(&error);
                state.metrics.observe_mcp_session_error(
                    "initialize",
                    session_error_kind(&error),
                    status.as_u16(),
                );
                return rpc_http(
                    status,
                    error_response(id, INTERNAL_ERROR, error.to_string()),
                    encoding,
                    None,
                    &request_id,
                );
            }
        };
    let passport = capability_passport(&state, &session.context.space_id).await;
    let result = attach_capability_passport(
        json!({
            "protocolVersion": protocol_version,
            "capabilities": {"tools": {"listChanged": false}},
            "serverInfo": {"name": "nmem-edge", "version": if state.config.owner_gateway() {
                OWNER_SERVER_VERSION
            } else {
                PINNED_SERVER_VERSION
            }}
        }),
        passport,
    );
    rpc_http(
        StatusCode::OK,
        success_response(id, result),
        encoding,
        Some(&session.id),
        &request_id,
    )
}

async fn handle_tool_call(
    state: AppState,
    mut context: ToolContext,
    rpc: protocol::RpcRequest,
    encoding: ResponseEncoding,
    session_id: &str,
    request_id: String,
) -> Response {
    let Some(id) = rpc.id else {
        return empty_http(StatusCode::ACCEPTED, Some(session_id), &request_id);
    };
    context.request_id = Some(format!("{session_id}:{}", id));
    let space_id = context.space_id.clone();
    let Some(name) = rpc.params["name"].as_str() else {
        return rpc_http(
            StatusCode::OK,
            error_response(id, INVALID_PARAMS, "tool name is required"),
            encoding,
            Some(session_id),
            &request_id,
        );
    };
    if !state.tool_names.contains(name) {
        return rpc_http(
            StatusCode::OK,
            error_response(id, INVALID_PARAMS, "unknown tool"),
            encoding,
            Some(session_id),
            &request_id,
        );
    }
    let arguments = rpc
        .params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    if !arguments.is_object() {
        return rpc_http(
            StatusCode::OK,
            error_response(id, INVALID_PARAMS, "tool arguments must be an object"),
            encoding,
            Some(session_id),
            &request_id,
        );
    }
    let trace = ExecutionTrace::new(state.handler.execution_source());
    let observation = state.metrics.start_tool_traced(name, trace.clone());
    let request_started = Instant::now();
    let passport = match timeout(
        state.config.request_timeout,
        capability_passport(&state, &space_id),
    )
    .await
    {
        Ok(passport) => passport,
        Err(_) => {
            observation.finish(ToolOutcome::Timeout);
            return rpc_http(
                StatusCode::GATEWAY_TIMEOUT,
                error_response(id, REQUEST_TIMEOUT, "request deadline exceeded"),
                encoding,
                Some(session_id),
                &request_id,
            );
        }
    };
    let remaining = state
        .config
        .request_timeout
        .saturating_sub(request_started.elapsed());
    if remaining.is_zero() {
        observation.finish(ToolOutcome::Timeout);
        return rpc_http(
            StatusCode::GATEWAY_TIMEOUT,
            error_response(id, REQUEST_TIMEOUT, "request deadline exceeded"),
            encoding,
            Some(session_id),
            &request_id,
        );
    }
    let result = timeout(
        remaining,
        state
            .handler
            .call_traced(context, name, arguments, trace.clone()),
    )
    .await;
    let outcome = match &result {
        Ok(Ok(result)) if result["isError"] == true => ToolOutcome::Error,
        Ok(Ok(_)) => ToolOutcome::Success,
        Ok(Err(_)) => ToolOutcome::Error,
        Err(_) => ToolOutcome::Timeout,
    };
    observation.finish(outcome);
    match result {
        Ok(Ok(result)) => rpc_http(
            StatusCode::OK,
            success_response(id, attach_capability_passport(result, passport)),
            encoding,
            Some(session_id),
            &request_id,
        ),
        Ok(Err(error)) => {
            let (source, fallback) = trace.source().labels();
            let result = attach_capability_passport(
                json!({
                    "_meta": {"nmem-edge": {
                        "execution_source": source, "fallback_mode": fallback
                    }},
                    "content": [{"type": "text", "text": error.to_string()}],
                    "isError": true
                }),
                passport,
            );
            rpc_http(
                StatusCode::OK,
                success_response(id, result),
                encoding,
                Some(session_id),
                &request_id,
            )
        }
        Err(_) => rpc_http(
            StatusCode::GATEWAY_TIMEOUT,
            error_response(id, REQUEST_TIMEOUT, "request deadline exceeded"),
            encoding,
            Some(session_id),
            &request_id,
        ),
    }
}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or_default()
}

async fn delete_mcp(
    State(state): State<AppState>,
    connect: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
) -> Response {
    let request_id = request_id(&headers);
    let Some(peer) = connect.map(|ConnectInfo(peer)| peer) else {
        return transport_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "client address unavailable",
            &request_id,
        );
    };
    let principal = match authenticate_request(&state, peer, &headers) {
        Ok(principal) => principal,
        Err(error) => return auth_error(error, &request_id),
    };
    let Some(session_id) = header_str(&headers, SESSION_HEADER) else {
        return transport_error(
            StatusCode::BAD_REQUEST,
            "mcp-session-id is required",
            &request_id,
        );
    };
    if let Err(error) = state
        .sessions
        .get(
            session_id,
            &principal.id,
            |space| principal.allows_space(space),
            header_str(&headers, PROTOCOL_HEADER),
            false,
            state.local_principal_allowed && !headers.contains_key(header::AUTHORIZATION),
        )
        .await
    {
        return session_error(
            &state.metrics,
            "other",
            error,
            None,
            ResponseEncoding::Json,
            &request_id,
        );
    }
    match state.sessions.remove(session_id, &principal.id).await {
        Ok(()) => empty_http(StatusCode::NO_CONTENT, None, &request_id),
        Err(error) => session_error(
            &state.metrics,
            "other",
            error,
            None,
            ResponseEncoding::Json,
            &request_id,
        ),
    }
}

fn validate_context(context: &ToolContext, params: &Value) -> Result<(), &'static str> {
    let arguments = params.get("arguments").unwrap_or(params);
    let Some(arguments) = arguments.as_object() else {
        return Ok(());
    };
    for (field, expected) in [
        ("space_id", context.space_id.as_str()),
        ("agent_id", context.agent_id.as_str()),
        ("source_app", context.source_app.as_str()),
    ] {
        match arguments.get(field) {
            None | Some(Value::Null) => {}
            Some(Value::String(actual)) if actual == expected => {}
            Some(_) => {
                return Err("request context does not match the authenticated session");
            }
        }
    }
    Ok(())
}

fn auth_error(error: AuthError, request_id: &str) -> Response {
    let status = match error {
        AuthError::BearerRequired | AuthError::InvalidBearer => StatusCode::UNAUTHORIZED,
        AuthError::ForwardedIdentity => StatusCode::BAD_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let mut response = transport_error(status, &error.to_string(), request_id);
    if status == StatusCode::UNAUTHORIZED {
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    }
    response
}

fn session_error(
    metrics: &Metrics,
    method: &str,
    error: SessionError,
    id: Option<Value>,
    encoding: ResponseEncoding,
    request_id: &str,
) -> Response {
    let status = session_status(&error);
    metrics.observe_mcp_session_error(method, session_error_kind(&error), status.as_u16());
    rpc_http(
        status,
        error_response(
            id.unwrap_or(Value::Null),
            INVALID_REQUEST,
            error.to_string(),
        ),
        encoding,
        None,
        request_id,
    )
}

fn session_status(error: &SessionError) -> StatusCode {
    match error {
        SessionError::NotFound => StatusCode::NOT_FOUND,
        SessionError::Capacity => StatusCode::TOO_MANY_REQUESTS,
        SessionError::PrincipalChanged
        | SessionError::ContextUnauthorized
        | SessionError::ContextChanged
        | SessionError::ProtocolChanged => StatusCode::FORBIDDEN,
        SessionError::NotInitialized => StatusCode::CONFLICT,
        SessionError::Poisoned | SessionError::CapsuleStore => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn session_error_kind(error: &SessionError) -> McpSessionErrorKind {
    match error {
        SessionError::Capacity => McpSessionErrorKind::Capacity,
        SessionError::NotFound => McpSessionErrorKind::NotFound,
        SessionError::PrincipalChanged => McpSessionErrorKind::PrincipalChanged,
        SessionError::ContextUnauthorized => McpSessionErrorKind::ContextUnauthorized,
        SessionError::ContextChanged => McpSessionErrorKind::ContextChanged,
        SessionError::NotInitialized => McpSessionErrorKind::NotInitialized,
        SessionError::ProtocolChanged => McpSessionErrorKind::ProtocolChanged,
        SessionError::Poisoned => McpSessionErrorKind::Poisoned,
        SessionError::CapsuleStore => McpSessionErrorKind::CapsuleStore,
    }
}

fn request_id(headers: &HeaderMap) -> String {
    header_str(headers, "x-request-id")
        .filter(|value| !value.is_empty() && value.len() <= 128)
        .map(str::to_owned)
        .unwrap_or_else(|| Uuid::new_v4().to_string())
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

fn transport_error(status: StatusCode, message: &str, request_id: &str) -> Response {
    json_http(status, json!({"error": message}), None, Some(request_id))
}

fn rpc_http(
    status: StatusCode,
    payload: Value,
    encoding: ResponseEncoding,
    session_id: Option<&str>,
    request_id: &str,
) -> Response {
    let bytes = serde_json::to_vec(&payload).unwrap_or_else(|_| {
        br#"{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"Internal error"}}"#
            .to_vec()
    });
    let (content_type, body) = match encoding {
        ResponseEncoding::Json => ("application/json", bytes),
        ResponseEncoding::Sse => {
            let mut framed = b"event: message\ndata: ".to_vec();
            framed.extend(bytes);
            framed.extend_from_slice(b"\n\n");
            ("text/event-stream", framed)
        }
    };
    response(status, content_type, body, session_id, Some(request_id))
}

fn json_http(
    status: StatusCode,
    payload: Value,
    session_id: Option<&str>,
    request_id: Option<&str>,
) -> Response {
    response(
        status,
        "application/json",
        serde_json::to_vec(&payload).unwrap_or_default(),
        session_id,
        request_id,
    )
}

fn empty_http(status: StatusCode, session_id: Option<&str>, request_id: &str) -> Response {
    response(
        status,
        "application/json",
        Vec::new(),
        session_id,
        Some(request_id),
    )
}

pub(super) fn response(
    status: StatusCode,
    content_type: &'static str,
    body: Vec<u8>,
    session_id: Option<&str>,
    request_id: Option<&str>,
) -> Response {
    let mut response = (status, Body::from(body)).into_response();
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Some(session_id) = session_id.and_then(|value| HeaderValue::from_str(value).ok()) {
        response
            .headers_mut()
            .insert(HeaderName::from_static(SESSION_HEADER), session_id);
    }
    if let Some(request_id) = request_id.and_then(|value| HeaderValue::from_str(value).ok()) {
        response
            .headers_mut()
            .insert(HeaderName::from_static("x-request-id"), request_id);
    }
    response
}
