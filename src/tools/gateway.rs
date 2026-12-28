//! Owner-first MCP routing. The replica is a read backup, never a write queue.
mod health;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::Mutex;
use tokio::time::{timeout, Instant};

use crate::config::EdgeConfig;
use crate::mcp::{ExecutionTrace, ToolCallError, ToolContext, ToolExecution, ToolHandler};
use crate::observability::TransportStatus;
use crate::store::Store;
use crate::sync::http::{mcp_tool_payload as tool_payload, HttpRemoteReplica};
use crate::sync::transport::TransportKind;
use crate::sync::{RemoteError, RemoteSession};

use super::owner_contract::OwnerContract;
use super::ToolRegistry;

#[derive(Clone)]
struct OwnerSession {
    remote: RemoteSession,
    default_space: String,
    blocked_tools: BTreeSet<String>,
}

struct PreparedOwner {
    kind: TransportKind,
    session: OwnerSession,
    started: Instant,
}

pub struct OwnerGateway {
    store: Store,
    local: ToolRegistry,
    contract: OwnerContract,
    remote: HttpRemoteReplica,
    identity: String,
    writes_enabled: bool,
    attempt_budget: Duration,
    request_budget: Duration,
    sessions: BTreeMap<TransportKind, Mutex<Option<OwnerSession>>>,
    health: health::OwnerHealth,
}

impl OwnerGateway {
    pub fn new(
        config: &EdgeConfig,
        store: Store,
        local: ToolRegistry,
    ) -> Result<Self, ToolCallError> {
        let required = || ToolCallError::new("owner gateway configuration is incomplete");
        let identity = config.remote_identity.as_deref().ok_or_else(required)?;
        let remote = HttpRemoteReplica::new(
            store.clone(),
            identity,
            config
                .remote_tailscale_url
                .as_deref()
                .ok_or_else(required)?,
            config
                .remote_cloudflare_url
                .as_deref()
                .ok_or_else(required)?,
            config
                .remote_credential_file
                .as_deref()
                .ok_or_else(required)?,
            config.request_timeout,
        )
        .map_err(tool_error)?;
        Ok(Self {
            store,
            local,
            contract: OwnerContract::new()?,
            remote,
            identity: identity.to_owned(),
            writes_enabled: config.remote_writes_enabled,
            // Initialization needs several round trips before the tool call.
            // Bound both paths while retaining a third of the downstream
            // deadline for the backup; a responsive owner can have a slow handshake.
            attempt_budget: (config.request_timeout / 3).min(Duration::from_secs(10)),
            request_budget: config.request_timeout,
            health: health::OwnerHealth::default(),
            sessions: [TransportKind::Tailscale, TransportKind::Cloudflare]
                .into_iter()
                .map(|kind| (kind, Mutex::new(None)))
                .collect(),
        })
    }

    async fn session(&self, kind: TransportKind) -> Result<OwnerSession, RemoteError> {
        let mut cached = self.sessions[&kind].lock().await;
        if let Some(session) = cached.as_ref() {
            return Ok(session.clone());
        }
        let (remote, tools) = self.remote.initialize_with_tools(kind).await?;
        let blocked_tools = self
            .contract
            .blocked_tools(&tools)
            .map_err(|error| RemoteError::compatibility(error.message))?;
        if blocked_tools.contains("read_context_bundle") {
            return Err(RemoteError::compatibility(
                "owner scope probe contract is incompatible",
            ));
        }
        let context = self
            .remote
            .gateway_call(
                kind,
                &remote,
                "read_context_bundle",
                &json!({"include_working_memory": false}),
            )
            .await?;
        if context["isError"] == true {
            return Err(RemoteError::protocol(
                "owner rejected the session scope probe",
            ));
        }
        let payload = tool_payload(&context)
            .ok_or_else(|| RemoteError::protocol("owner scope probe has no structured result"))?;
        let scope = &payload["active_space"];
        let primary = scope["primary_space_id"]
            .as_str()
            .filter(|space| !space.is_empty())
            .ok_or_else(|| RemoteError::protocol("owner session has no bound Space"))?;
        let spaces = scope["search_space_ids"].as_array();
        if scope["is_global"] != false
            || !spaces.is_some_and(|spaces| spaces.len() == 1 && spaces[0] == primary)
        {
            return Err(RemoteError::protocol(
                "owner session scope is not a single authenticated Space",
            ));
        }
        let session = OwnerSession {
            remote,
            default_space: primary.to_owned(),
            blocked_tools,
        };
        *cached = Some(session.clone());
        Ok(session)
    }

    async fn invalidate(&self, kind: TransportKind) {
        // A concurrent bounded initialization must not extend this request's
        // deadline merely to clear a session cache.
        if let Ok(mut cached) = self.sessions[&kind].try_lock() {
            *cached = None;
        }
    }

    async fn prepare(&self, kind: TransportKind) -> Result<Option<PreparedOwner>, ToolCallError> {
        let started = Instant::now();
        match timeout(self.attempt_budget, self.session(kind)).await {
            Ok(Ok(session)) => {
                self.health.record(kind, TransportStatus::Healthy);
                Ok(Some(PreparedOwner {
                    kind,
                    session,
                    started,
                }))
            }
            Ok(Err(error)) if !error.is_unavailable() => {
                self.health.record(kind, TransportStatus::Degraded);
                self.invalidate(kind).await;
                Err(tool_error(error))
            }
            _ => {
                self.health.record(kind, TransportStatus::Down);
                self.invalidate(kind).await;
                Ok(None)
            }
        }
    }

    async fn first_owner(&self) -> Result<Option<PreparedOwner>, ToolCallError> {
        for kind in [TransportKind::Tailscale, TransportKind::Cloudflare] {
            if let Some(session) = self.sessions[&kind]
                .try_lock()
                .ok()
                .and_then(|cached| cached.as_ref().cloned())
            {
                return Ok(Some(PreparedOwner {
                    kind,
                    session,
                    started: Instant::now(),
                }));
            }
        }
        // Preparation only negotiates a session and verifies its read scope.
        // A stalled dial must not consume the client's deadline before the
        // other transport can prepare. No user tool is dispatched in the race.
        let tailscale = self.prepare(TransportKind::Tailscale);
        let cloudflare = self.prepare(TransportKind::Cloudflare);
        tokio::pin!(tailscale, cloudflare);
        tokio::select! {
            biased;
            result = &mut tailscale => match result? {
                Some(owner) => Ok(Some(owner)),
                None => cloudflare.await,
            },
            result = &mut cloudflare => match result? {
                Some(owner) => Ok(Some(owner)),
                None => tailscale.await,
            },
        }
    }

    fn bind_arguments(
        &self,
        session: &OwnerSession,
        context: &ToolContext,
        name: &str,
        mut arguments: Value,
    ) -> Result<Value, ToolCallError> {
        if self.contract.accepts_space(name) {
            arguments["space_id"] = json!(context.space_id);
        } else if session.default_space != context.space_id {
            return Err(ToolCallError::new(
                "tool cannot bind the authenticated Space to this owner session",
            ));
        }
        Ok(arguments)
    }

    async fn route(
        &self,
        context: ToolContext,
        name: &str,
        arguments: Value,
        trace: ExecutionTrace,
    ) -> Result<Value, ToolCallError> {
        let read_only = self
            .contract
            .validate_call(&self.local, &context, name, &arguments)?;
        if name == "mem_fs" {
            validate_command_context(&context, arguments["command"].as_str().unwrap_or_default())?;
        }
        if !read_only && !self.writes_enabled {
            return Err(ToolCallError::new("owner writes are disabled"));
        }
        let started = Instant::now();
        let mut prepared = self.first_owner().await?;
        let mut alternate = prepared.as_ref().map(|owner| match owner.kind {
            TransportKind::Tailscale => TransportKind::Cloudflare,
            TransportKind::Cloudflare => TransportKind::Tailscale,
        });
        let mut write_dispatched = false;
        loop {
            let choice = match (prepared.take(), alternate) {
                (Some(owner), _) => Some(owner),
                (None, Some(kind)) => {
                    alternate = None;
                    self.prepare(kind).await?
                }
                (None, None) => None,
            };
            let Some(PreparedOwner {
                kind,
                session,
                started: path_started,
            }) = choice
            else {
                break;
            };
            if session.blocked_tools.contains(name) {
                return Err(ToolCallError::new("owner tool contract is incompatible"));
            }
            let owner_args = self.bind_arguments(&session, &context, name, arguments.clone())?;
            let owner_args = self
                .store
                .rewrite_gateway_arguments(&self.identity, owner_args)
                .await
                .map_err(tool_error)?;
            let budget = if read_only {
                self.attempt_budget.saturating_sub(path_started.elapsed())
            } else {
                self.request_budget
                    .saturating_sub(started.elapsed() + Duration::from_secs(1))
            };
            if budget.is_zero() {
                if !read_only {
                    // No owner write crossed the dispatch boundary; the durable
                    // local outbox can still accept it.
                    break;
                }
                continue;
            }
            if !read_only {
                // Only read invalidations are durable here. A crash or unknown
                // owner outcome can trigger inspection, never mutation replay.
                self.store
                    .enqueue_cache_repairs(
                        &self.identity,
                        &context.space_id,
                        mutation_targets(name, &owner_args, None),
                        true,
                        crate::sync::progress::runtime_now_unix_ms(),
                    )
                    .await
                    .map_err(tool_error)?;
            }
            // Reads have a total owner-attempt budget; writes can use the
            // remaining request deadline, but cross the dispatch boundary once.
            if !read_only {
                write_dispatched = true;
            }
            let result = timeout(
                budget,
                self.remote
                    .gateway_call(kind, &session.remote, name, &owner_args),
            )
            .await;
            match result {
                Ok(Ok(mut result)) => {
                    // A domain error still proves a responsive owner. Local
                    // repair work cannot change the transport observation.
                    self.health.record(kind, TransportStatus::Healthy);
                    if !read_only && result["isError"] != true {
                        let targets =
                            mutation_targets(name, &owner_args, tool_payload(&result).as_ref());
                        let state = if targets.is_empty() {
                            "discovery_pending"
                        } else {
                            "queued"
                        };
                        let repair = self
                            .store
                            .enqueue_cache_repairs(
                                &self.identity,
                                &context.space_id,
                                targets,
                                true,
                                crate::sync::progress::runtime_now_unix_ms(),
                            )
                            .await;
                        // Preserve the confirmed owner outcome if local repair
                        // cannot be queued; never turn it into a retryable write.
                        result["_meta"]["nmem-edge"]["read_repair"] =
                            json!(if repair.is_ok() { state } else { "unavailable" });
                    }
                    result["_meta"]["nmem-edge"]["execution_source"] = json!("owner");
                    result["_meta"]["nmem-edge"]["fallback_mode"] = json!("none");
                    return Ok(result);
                }
                Ok(Err(error)) if !error.is_unavailable() => {
                    self.health.record(kind, TransportStatus::Degraded);
                    self.invalidate(kind).await;
                    return Err(tool_error(error));
                }
                _ if !read_only => {
                    self.health.record(kind, TransportStatus::Down);
                    self.invalidate(kind).await;
                    return Err(ToolCallError::new(
                        "owner write outcome is unknown after dispatch; inspect the owner before retrying",
                    ));
                }
                _ => {
                    self.health.record(kind, TransportStatus::Down);
                    self.invalidate(kind).await;
                }
            }
        }
        if !read_only {
            if write_dispatched {
                return Err(ToolCallError::new(
                    "owner write outcome is unknown after dispatch; inspect the owner before retrying",
                ));
            }
            return self
                .local_write_fallback(context, name, arguments, trace)
                .await;
        }
        if !self.local.read_handler_names().contains(name) && name != "mem_fs" {
            return Err(ToolCallError::new(
                "owner is unavailable; this tool has no local backup",
            ));
        }
        let checkpoint = self
            .store
            .cache_checkpoint(&self.identity)
            .await
            .map_err(tool_error)?
            .ok_or_else(|| {
                ToolCallError::new("owner is unavailable and no complete owner backup exists")
            })?;
        trace.set(ToolExecution::Backup);
        let mut result = self.local.call(context, name, arguments).await?;
        result["_meta"]["nmem-edge"]["fallback_mode"] = json!("owner_unavailable");
        result["_meta"]["nmem-edge"]["cache_completed_at_unix_ms"] =
            json!(checkpoint.completed_at_unix_ms);
        result["_meta"]["nmem-edge"]["snapshot_id"] = json!(checkpoint.snapshot_id);
        result["_meta"]["nmem-edge"]["snapshot_digest"] = json!(checkpoint.snapshot_digest);
        result["_meta"]["nmem-edge"]["snapshot_complete"] = json!(true);
        result["_meta"]["nmem-edge"]["incremental"] = serde_json::to_value(
            self.store
                .cache_repair_status(&self.identity)
                .await
                .map_err(tool_error)?,
        )
        .map_err(tool_error)?;
        result["_meta"]["nmem-edge"]["change_log_complete"] = json!(false);
        Ok(result)
    }

    async fn local_write_fallback(
        &self,
        context: ToolContext,
        name: &str,
        arguments: Value,
        trace: ExecutionTrace,
    ) -> Result<Value, ToolCallError> {
        if !self.local.supports_local_write(name) {
            return Err(ToolCallError::new(
                "owner is unavailable; this tool has no local backup",
            ));
        }
        validate_local_fallback_guards(name, &arguments)?;
        trace.set(ToolExecution::Backup);
        let mut result = self.local.call(context, name, arguments).await?;
        if let Some(metadata) = result
            .get_mut("_meta")
            .and_then(|value| value.get_mut("nmem-edge"))
            .and_then(Value::as_object_mut)
        {
            metadata.insert("fallback_mode".to_string(), json!("owner_unavailable"));
        }
        Ok(result)
    }
}

fn validate_local_fallback_guards(name: &str, arguments: &Value) -> Result<(), ToolCallError> {
    let present = |field: &str| arguments.get(field).is_some_and(|value| !value.is_null());
    match name {
        "memory_update" if present("expected_revision") => Err(ToolCallError::new(
            "owner is unavailable; memory_update expected_revision requires the owner",
        )),
        "memory_delete" if present("expected_memory_id") || present("expected_memory_ids") => {
            Err(ToolCallError::new(
                "owner is unavailable; memory_delete expected_memory_id(s) requires the owner",
            ))
        }
        "report_skill_outcome" if present("request_id") => Err(ToolCallError::new(
            "owner is unavailable; report_skill_outcome request_id requires the owner",
        )),
        _ => Ok(()),
    }
}

fn mutation_targets(name: &str, arguments: &Value, result: Option<&Value>) -> Vec<String> {
    let mut ids = BTreeSet::new();
    for field in [
        "memory_id",
        "source_memory_id",
        "target_memory_id",
        "old_memory_id",
        "new_memory_id",
        "authoritative_memory_id",
        "evolves_from_id",
    ] {
        if let Some(id) = arguments[field].as_str() {
            ids.insert(id.to_owned());
        }
    }
    for field in ["memory_ids", "related_memory_ids", "source_memory_ids"] {
        if let Some(values) = arguments[field].as_array() {
            ids.extend(values.iter().filter_map(Value::as_str).map(str::to_owned));
        }
    }
    if name == "memory_add" {
        if let Some(id) = arguments["id"].as_str() {
            ids.insert(id.to_owned());
        }
        if let Some(result) = result {
            for value in [&result["id"], &result["memory_id"], &result["memory"]["id"]] {
                if let Some(id) = value.as_str() {
                    ids.insert(id.to_owned());
                }
            }
        }
    }
    ids.into_iter().collect()
}

#[async_trait]
impl ToolHandler for OwnerGateway {
    async fn call(
        &self,
        context: ToolContext,
        name: &str,
        arguments: Value,
    ) -> Result<Value, ToolCallError> {
        self.route(
            context,
            name,
            arguments,
            ExecutionTrace::new(ToolExecution::Owner),
        )
        .await
    }

    async fn call_traced(
        &self,
        context: ToolContext,
        name: &str,
        arguments: Value,
        trace: ExecutionTrace,
    ) -> Result<Value, ToolCallError> {
        self.route(context, name, arguments, trace).await
    }

    fn ready(&self) -> bool {
        self.local.ready()
    }
    fn execution_source(&self) -> ToolExecution {
        ToolExecution::Owner
    }

    fn transport_health(&self) -> Option<[TransportStatus; 2]> {
        Some(self.health.snapshot(Instant::now()))
    }
}

fn tool_error(error: impl std::fmt::Display) -> ToolCallError {
    ToolCallError::new(error.to_string())
}

fn validate_command_context(context: &ToolContext, command: &str) -> Result<(), ToolCallError> {
    let tokens = super::working_memory::tokenize(command)?;
    let mut tokens = tokens.iter();
    while let Some(token) = tokens.next() {
        let (flag, inline) = token
            .split_once('=')
            .map_or((token.as_str(), None), |(flag, value)| (flag, Some(value)));
        let expected = match flag {
            "--space" | "--space-id" => &context.space_id,
            "--agent-id" => &context.agent_id,
            "--source-app" => &context.source_app,
            "--host-agent-id" => {
                return Err(ToolCallError::new(
                    "host agent scope cannot be bound by this gateway",
                ))
            }
            "--body" if inline.is_none() => {
                tokens.next();
                continue;
            }
            _ => continue,
        };
        let supplied = inline.or_else(|| tokens.next().map(String::as_str));
        if supplied != Some(expected.as_str()) {
            return Err(ToolCallError::new(
                "command context does not match the authenticated session",
            ));
        }
    }
    Ok(())
}
