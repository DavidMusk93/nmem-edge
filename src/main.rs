use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fs;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nmem_edge::config::EdgeConfig;
use nmem_edge::mcp::McpService;
use nmem_edge::migration::{MigrationPass, PythonSpoolImportOptions};
use nmem_edge::operator::{
    ActivationGate, ActivationRequest, ConflictApplyRequest, ConflictPreviewRequest,
    ConflictReviewGate, RemoteWriteGate, RemoteWriteRequest, RollbackGate, RollbackPhase,
    RollbackRequest, PRODUCTION_TARGET,
};
use nmem_edge::shadow::{read_transcript, HttpMcpEndpoint, ShadowPolicy, ShadowRunner};
use nmem_edge::store::{ImportLimits, ImportMode, PublicationFault, Store};
use nmem_edge::sync::http::HttpRemoteReplica;
use nmem_edge::sync::ostore::{OstoreClient, OstoreLane, OstoreSettings};
use nmem_edge::sync::state::{ConflictChoice, ConflictResolutionOutcome};
use nmem_edge::sync::transport::{CircuitConfig, TransportKind, TransportPool};
use nmem_edge::sync::worker::SyncWorker;
use nmem_edge::BUILD_REVISION;
use tokio::sync::oneshot;
use tokio::task::JoinSet;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_else(|| "serve".to_string());
    let parsed = Arguments::parse(args)?;
    match command.as_str() {
        "serve" => serve(parsed).await?,
        "bootstrap" => bootstrap(parsed).await?,
        "ostore-sync" => ostore_sync(parsed).await?,
        "prune-sync-artifacts" => prune_sync_artifacts(parsed).await?,
        "import-python-spool" => import_python_spool(parsed).await?,
        "backup" => backup(parsed).await?,
        "verify-store" => verify_store(parsed).await?,
        "shadow-replay" => shadow_replay(parsed).await?,
        "authorize-activation" => authorize_activation(parsed).await?,
        "authorize-remote-writes" => authorize_remote_writes(parsed).await?,
        "rollback-check" => rollback_check(parsed).await?,
        "conflict-list" => conflict_list(parsed).await?,
        "conflict-review" => conflict_review(parsed).await?,
        "conflict-preview" => conflict_preview(parsed).await?,
        "conflict-apply" => conflict_apply(parsed).await?,
        "--version" | "version" => {
            parsed.require_empty()?;
            println!("nmem-edge {BUILD_REVISION}");
        }
        "--help" | "help" => {
            parsed.require_empty()?;
            print_help();
        }
        other => return Err(format!("unknown nmem-edge mode {other:?}").into()),
    }
    Ok(())
}

async fn serve(args: Arguments) -> Result<(), Box<dyn Error>> {
    args.require_empty()?;
    let mut config = EdgeConfig::from_env()?;
    let listen_addrs = config.listen_addrs.clone();
    let mut service = McpService::production(config.clone())?;
    let maintenance_store = service.store();
    let worker = if config.owner_gateway() || config.remote_writes_enabled {
        let store = service
            .store()
            .ok_or("production MCP service did not expose its store")?;
        // Local-owner mode always replays its outbox; the gateway role needs
        // the same authority for durable writes accepted while the owner is
        // unavailable.
        if let Some(identity) = config
            .remote_identity
            .as_deref()
            .filter(|_| !config.owner_gateway() || config.remote_writes_enabled)
        {
            let now_unix_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
                .unwrap_or_default();
            store
                .authorize_configured_remote_writes(PRODUCTION_TARGET, identity, now_unix_ms)
                .await?;
        }
        let (worker, status) = SyncWorker::production(&config, store).await?;
        service = service.with_sync_status(status);
        Some(worker)
    } else {
        None
    };
    let ostore_lane = match OstoreSettings::from_env()? {
        Some(settings) => {
            let store = service
                .store()
                .ok_or("the ostore lane needs the production store")?;
            let identity = config.remote_identity.clone().ok_or(
                "NMEM_EDGE_OSTORE_* requires NMEM_EDGE_REMOTE_IDENTITY so delta                  aliases land in the same namespace as the archive import",
            )?;
            // With a delta lane the daily full export is only a repair path: the
            // lane bootstraps from the owner's own base snapshots, so the owner
            // no longer has to run a Kuzu full scan once a day. An operator who
            // sets the interval explicitly keeps their value.
            if std::env::var_os("NMEM_EDGE_REMOTE_SYNC_INTERVAL_SECONDS").is_none() {
                config.remote_sync_interval = std::time::Duration::from_secs(30 * 24 * 60 * 60);
            }
            let notify = OstoreSettings::notify_token()?;
            let client = OstoreClient::new(settings)?;
            let lane = Arc::new(OstoreLane::new(client, store, identity, notify));
            lane.refresh_status().await;
            service = service.with_ostore(lane.handle());
            Some(lane)
        }
        None => None,
    };
    let mut listeners = Vec::with_capacity(listen_addrs.len());
    for listen_addr in listen_addrs {
        let listener = tokio::net::TcpListener::bind(listen_addr)
            .await
            .map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("could not bind {listen_addr}: {error}"),
                )
            })?;
        listeners.push((listen_addr, listener));
    }
    let mut exits = Vec::new();
    if let Some(worker) = worker {
        exits.push(start_sync_worker(worker)?);
    }
    if let Some(lane) = ostore_lane {
        exits.push(start_ostore_worker(lane));
    }
    if let Some(store) = maintenance_store {
        exits.push(start_maintenance_worker(store));
    }
    supervise_server(serve_listeners(listeners, service), exits).await?;
    Ok(())
}

async fn serve_listeners(
    listeners: Vec<(SocketAddr, tokio::net::TcpListener)>,
    service: McpService,
) -> io::Result<()> {
    let mut servers = JoinSet::new();
    for (listen_addr, listener) in listeners {
        let router = service.router_for_listener(listen_addr);
        servers.spawn(async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            .map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("listener {listen_addr} failed: {error}"),
                )
            })
        });
    }
    match servers.join_next().await {
        Some(Ok(Ok(()))) => Err(io::Error::other("listener exited unexpectedly")),
        Some(Ok(Err(error))) => Err(error),
        Some(Err(error)) => Err(io::Error::other(format!("listener task failed: {error}"))),
        None => Err(io::Error::other("no listeners configured")),
    }
}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or_default()
}

fn start_maintenance_worker(store: Store) -> oneshot::Receiver<Result<(), String>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("maintenance runtime");
    let (exit_tx, exit_rx) = oneshot::channel();
    std::thread::Builder::new()
        .name("nmem-edge-maintenance".to_string())
        .spawn(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                runtime.block_on(async move {
                    // Let requests and startup verification settle first.
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    loop {
                        match store.collect_sync_artifacts(now_unix_ms()).await {
                            Ok(report) if report.total() > 0 => {
                                eprintln!(
                                    "nmem-edge sync artifact retention: {}",
                                    serde_json::to_string(&report)
                                        .unwrap_or_else(|_| "{}".to_string())
                                );
                            }
                            Ok(_) => {}
                            Err(error) => {
                                eprintln!("nmem-edge sync artifact retention failed: {error}");
                            }
                        }
                        tokio::time::sleep(Duration::from_secs(6 * 60 * 60)).await;
                    }
                })
            }))
            .map_err(|_| "maintenance worker panicked".to_string());
            let _ = exit_tx.send(result);
        })
        .expect("maintenance thread");
    exit_rx
}

async fn prune_sync_artifacts(args: Arguments) -> Result<(), Box<dyn Error>> {
    args.require_empty()?;
    let config = EdgeConfig::from_env()?;
    let store = Store::open(&config.state_root)?;
    let report = store.collect_sync_artifacts(now_unix_ms()).await?;
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}

fn start_sync_worker(
    worker: SyncWorker,
) -> Result<oneshot::Receiver<Result<(), String>>, Box<dyn Error>> {
    // Isolate large export buffers from Axum's multithreaded allocator lanes.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (exit_tx, exit_rx) = oneshot::channel();
    std::thread::Builder::new()
        .name("nmem-edge-sync".to_string())
        .spawn(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                runtime.block_on(worker.run())
            }))
            .map_err(|_| "synchronization worker panicked".to_string())
            .and_then(|result| result.map_err(|error| error.to_string()));
            let _ = exit_tx.send(result);
        })?;
    Ok(exit_rx)
}

fn start_ostore_worker(lane: Arc<OstoreLane>) -> oneshot::Receiver<Result<(), String>> {
    // Small payloads, but keep the lane off Axum's allocator lanes and isolated
    // from the multi-thread runtime, like the snapshot worker.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("ostore runtime");
    let (exit_tx, exit_rx) = oneshot::channel();
    std::thread::Builder::new()
        .name("nmem-edge-ostore".to_string())
        .spawn(move || {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                runtime.block_on(lane.run());
            }));
            let _ = exit_tx.send(Ok(()));
        })
        .expect("ostore thread");
    exit_rx
}

async fn supervise_server<F>(
    server: F,
    workers: Vec<oneshot::Receiver<Result<(), String>>>,
) -> io::Result<()>
where
    F: Future<Output = io::Result<()>>,
{
    if workers.is_empty() {
        return server.await;
    }
    tokio::pin!(server);
    tokio::select! {
        result = &mut server => result,
        result = futures_util::future::select_all(workers) => {
            let message = match result.0 {
                Ok(Ok(())) => "a background worker exited unexpectedly".to_string(),
                Ok(Err(error)) => error,
                Err(error) => format!("background worker status channel closed: {error}"),
            };
            Err(io::Error::other(message))
        }
    }
}

/// One-shot delta pull, for operators and for validating a deployment without
/// waiting for the notification or the poll interval.
async fn ostore_sync(args: Arguments) -> Result<(), Box<dyn Error>> {
    args.require_empty()?;
    let config = EdgeConfig::from_env()?;
    let settings = OstoreSettings::from_env()?.ok_or("NMEM_EDGE_OSTORE_URL is not set")?;
    let identity = config
        .remote_identity
        .clone()
        .ok_or("NMEM_EDGE_REMOTE_IDENTITY is not set")?;
    let store = Store::open(&config.state_root)?;
    let client = OstoreClient::new(settings)?;
    let notify = OstoreSettings::notify_token()?;
    let lane = OstoreLane::new(client, store, identity, notify);
    lane.refresh_status().await;
    let report = lane.tick().await?;
    lane.refresh_status().await;
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}

async fn bootstrap(mut args: Arguments) -> Result<(), Box<dyn Error>> {
    let archive = args.path("--archive")?;
    let remote_identity = args.value("--remote-identity")?;
    args.require_empty()?;
    let config = EdgeConfig::from_env()?;
    let store = Store::open(&config.state_root)?;
    let outcome = store
        .import_archive(
            fs::read(archive)?,
            &remote_identity,
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await?;
    println!("{}", serde_json::to_string(&outcome_json(outcome))?);
    Ok(())
}

async fn import_python_spool(mut args: Arguments) -> Result<(), Box<dyn Error>> {
    let source_database = args.path("--source")?;
    let pass = match args.value("--pass")?.as_str() {
        "initial" => MigrationPass::Initial,
        "final" => MigrationPass::Final,
        value => return Err(format!("invalid migration pass {value:?}").into()),
    };
    let remote_identity = args.value("--remote-identity")?;
    let default_space_id = args
        .optional_value("--default-space")
        .unwrap_or_else(|| "default".to_string());
    args.require_empty()?;
    let config = EdgeConfig::from_env()?;
    if config.production_owner {
        return Err("Python spool import is forbidden in production-owner mode".into());
    }
    let store = Store::open(&config.state_root)?;
    let report = store
        .import_python_spool(PythonSpoolImportOptions {
            source_database,
            pass,
            remote_identity,
            default_space_id,
        })
        .await?;
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}

async fn backup(mut args: Arguments) -> Result<(), Box<dyn Error>> {
    let destination = args.path("--destination")?;
    args.require_empty()?;
    let config = EdgeConfig::from_env()?;
    let store = Store::open(&config.state_root)?;
    store.backup_to(&destination).await?;
    println!("backup={}", destination.display());
    Ok(())
}

async fn verify_store(args: Arguments) -> Result<(), Box<dyn Error>> {
    args.require_empty()?;
    let config = EdgeConfig::from_env()?;
    let store = Store::open(&config.state_root)?;
    store.verify_integrity().await?;
    println!("store=ok revision={BUILD_REVISION}");
    Ok(())
}

async fn shadow_replay(mut args: Arguments) -> Result<(), Box<dyn Error>> {
    let transcript = args.path("--transcript")?;
    let production_url = args.value("--production-url")?;
    let shadow_url = args.value("--shadow-url")?;
    let report_path = args.path("--report")?;
    let credential_file = args.optional_path("--production-read-credential-file");
    args.require_empty()?;

    let calls = read_transcript(&transcript)?;
    let production = Arc::new(HttpMcpEndpoint::new(
        production_url,
        credential_file.as_deref(),
    )?);
    let shadow = Arc::new(HttpMcpEndpoint::new(shadow_url, None)?);
    let report = ShadowRunner::new(ShadowPolicy::from_pinned_fixture()?, production, shadow)
        .run(calls)
        .await?;
    report.write_atomic(&report_path)?;
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}

async fn rollback_check(mut args: Arguments) -> Result<(), Box<dyn Error>> {
    let phase = match args.value("--phase")?.as_str() {
        "pre-write" => RollbackPhase::PreWrite,
        "post-write" => RollbackPhase::PostWrite,
        value => return Err(format!("invalid rollback phase {value:?}").into()),
    };
    let target = args.value("--target")?;
    let confirmation = args.value("--confirm-target")?;
    args.require_empty()?;

    let config = EdgeConfig::from_env()?;
    let decision = RollbackGate::new(Store::open(&config.state_root)?)
        .evaluate(RollbackRequest {
            phase,
            target,
            confirmation,
        })
        .await?;
    println!("{}", serde_json::to_string(&decision)?);
    if !decision.allowed {
        return Err(format!("rollback blocked: {}", decision.blockers.join(",")).into());
    }
    Ok(())
}

async fn authorize_activation(mut args: Arguments) -> Result<(), Box<dyn Error>> {
    let target = args.value("--target")?;
    let confirmation = args.value("--confirm-target")?;
    let remote_identity = args.value("--remote-identity")?;
    let source_database = args.path("--source-spool")?;
    let source_identity_digest = args.value("--source-identity-digest")?;
    let source_high_water = args.value("--source-high-water")?.parse::<i64>()?;
    let row_state_digest = args.value("--row-state-digest")?;
    let remote_writes_enabled = args.switch("--enable-remote-writes");
    args.require_empty()?;

    let config = EdgeConfig::from_env()?;
    let decision = ActivationGate::new(Store::open(&config.state_root)?)
        .authorize(ActivationRequest {
            target,
            confirmation,
            remote_identity,
            source_database,
            source_identity_digest,
            source_high_water,
            row_state_digest,
            remote_writes_enabled,
        })
        .await?;
    println!("{}", serde_json::to_string(&decision)?);
    if !decision.allowed {
        return Err(format!("activation blocked: {}", decision.blockers.join(",")).into());
    }
    Ok(())
}

async fn authorize_remote_writes(mut args: Arguments) -> Result<(), Box<dyn Error>> {
    let target = args.value("--target")?;
    let confirmation = args.value("--confirm-target")?;
    let remote_identity = args.value("--remote-identity")?;
    args.require_empty()?;

    let config = EdgeConfig::from_env()?;
    if !config.production_owner
        || config.remote_identity.as_deref() != Some(remote_identity.as_str())
    {
        return Err("remote-write authorization does not match the production owner".into());
    }
    let store = Store::open_production(
        &config.state_root,
        nmem_edge::operator::PRODUCTION_TARGET,
        config.remote_writes_enabled,
        config.remote_identity.as_deref(),
    )?;
    let decision = RemoteWriteGate::new(store)
        .authorize(RemoteWriteRequest {
            target,
            confirmation,
            remote_identity,
        })
        .await?;
    println!("{}", serde_json::to_string(&decision)?);
    if !decision.allowed {
        return Err("remote-write authorization was rejected".into());
    }
    Ok(())
}

async fn conflict_list(mut args: Arguments) -> Result<(), Box<dyn Error>> {
    let limit = args
        .optional_value("--limit")
        .map(|value| value.parse::<usize>())
        .transpose()?
        .unwrap_or(16);
    args.require_empty()?;
    let reviews = ConflictReviewGate::new(Store::open(EdgeConfig::state_root_from_env())?)
        .list(limit)
        .await?;
    println!("{}", serde_json::to_string(&reviews)?);
    Ok(())
}

async fn conflict_review(mut args: Arguments) -> Result<(), Box<dyn Error>> {
    let conflict_id = args.value("--conflict-id")?;
    args.require_empty()?;
    let review = ConflictReviewGate::new(Store::open(EdgeConfig::state_root_from_env())?)
        .review(&conflict_id)
        .await?;
    println!("{}", serde_json::to_string(&review)?);
    Ok(())
}

async fn conflict_preview(mut args: Arguments) -> Result<(), Box<dyn Error>> {
    let conflict_id = args.value("--conflict-id")?;
    let choice = parse_conflict_choice(&args.value("--choice")?)?;
    args.require_empty()?;
    let preview = ConflictReviewGate::new(Store::open(EdgeConfig::state_root_from_env())?)
        .preview(ConflictPreviewRequest {
            conflict_id,
            choice,
        })
        .await?;
    println!("{}", serde_json::to_string(&preview)?);
    Ok(())
}

async fn conflict_apply(mut args: Arguments) -> Result<(), Box<dyn Error>> {
    let target = args.value("--target")?;
    let confirmation = args.value("--confirm-target")?;
    let preview_id = args.value("--preview-id")?;
    let preview_confirmation = args.value("--confirm-preview")?;
    args.require_empty()?;
    let store = Store::open(EdgeConfig::state_root_from_env())?;
    let gate = ConflictReviewGate::new(store.clone());
    let request = ConflictApplyRequest {
        target,
        confirmation,
        preview_id,
        preview_confirmation,
    };
    if let Some(decision) = gate.preflight(&request).await? {
        return finish_conflict_apply(decision);
    }
    let config = EdgeConfig::from_env()?;
    let remote_identity = config
        .remote_identity
        .as_deref()
        .ok_or("conflict apply requires NMEM_EDGE_REMOTE_IDENTITY")?;
    let tailscale_url = config
        .remote_tailscale_url
        .as_deref()
        .ok_or("conflict apply requires NMEM_EDGE_REMOTE_TAILSCALE_URL")?;
    let cloudflare_url = config
        .remote_cloudflare_url
        .as_deref()
        .ok_or("conflict apply requires NMEM_EDGE_REMOTE_CLOUDFLARE_URL")?;
    let credential_file = config
        .remote_credential_file
        .as_deref()
        .ok_or("conflict apply requires NMEM_EDGE_REMOTE_CREDENTIAL_FILE")?;
    let remote = HttpRemoteReplica::new(
        store.clone(),
        remote_identity,
        tailscale_url,
        cloudflare_url,
        credential_file,
        config.request_timeout,
    )?;
    let transports = TransportPool::new(
        remote_identity,
        [TransportKind::Tailscale, TransportKind::Cloudflare],
        CircuitConfig::default(),
    )?;
    let decision = gate.apply(request, remote, transports).await?;
    finish_conflict_apply(decision)
}

fn finish_conflict_apply(
    decision: nmem_edge::sync::state::ConflictApplyDecision,
) -> Result<(), Box<dyn Error>> {
    println!("{}", serde_json::to_string(&decision)?);
    if matches!(
        decision.receipt.outcome,
        ConflictResolutionOutcome::Stale { .. }
    ) {
        return Err("conflict preview expired; review the successor generation".into());
    }
    Ok(())
}

fn parse_conflict_choice(value: &str) -> Result<ConflictChoice, Box<dyn Error>> {
    match value {
        "local" => Ok(ConflictChoice::Local),
        "remote" => Ok(ConflictChoice::Remote),
        other => Err(format!("invalid conflict choice {other:?}").into()),
    }
}

fn outcome_json(outcome: nmem_edge::store::ImportOutcome) -> serde_json::Value {
    serde_json::json!({
        "snapshot_digest": outcome.snapshot_digest,
        "snapshot_id": outcome.snapshot_id,
        "generation": outcome.generation,
        "imported_objects": outcome.imported_objects,
        "imported_relationships": outcome.imported_relationships,
        "replayed": outcome.replayed,
    })
}

#[derive(Debug)]
struct Arguments {
    values: BTreeMap<String, String>,
    switches: BTreeSet<String>,
}

impl Arguments {
    fn parse(arguments: impl Iterator<Item = String>) -> Result<Self, Box<dyn Error>> {
        let arguments = arguments.collect::<Vec<_>>();
        let mut values = BTreeMap::new();
        let mut switches = BTreeSet::new();
        let mut index = 0;
        while index < arguments.len() {
            let name = arguments[index].clone();
            if !name.starts_with("--") {
                return Err(format!("unexpected argument {name:?}").into());
            }
            if name == "--enable-remote-writes" {
                if !switches.insert(name.clone()) {
                    return Err(format!("duplicate switch {name}").into());
                }
                index += 1;
                continue;
            }
            let value = arguments
                .get(index + 1)
                .filter(|value| !value.starts_with("--"))
                .ok_or_else(|| format!("{name} requires a value"))?
                .clone();
            if values.insert(name.clone(), value).is_some() {
                return Err(format!("duplicate option {name}").into());
            }
            index += 2;
        }
        Ok(Self { values, switches })
    }

    fn value(&mut self, name: &str) -> Result<String, Box<dyn Error>> {
        self.values
            .remove(name)
            .ok_or_else(|| format!("missing required option {name}").into())
    }

    fn optional_value(&mut self, name: &str) -> Option<String> {
        self.values.remove(name)
    }

    fn path(&mut self, name: &str) -> Result<PathBuf, Box<dyn Error>> {
        self.value(name).map(PathBuf::from)
    }

    fn optional_path(&mut self, name: &str) -> Option<PathBuf> {
        self.optional_value(name).map(PathBuf::from)
    }

    fn switch(&mut self, name: &str) -> bool {
        self.switches.remove(name)
    }

    fn require_empty(&self) -> Result<(), Box<dyn Error>> {
        if self.values.is_empty() && self.switches.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "unrecognized options: {:?}",
                self.values
                    .keys()
                    .chain(self.switches.iter())
                    .collect::<Vec<_>>()
            )
            .into())
        }
    }
}

fn print_help() {
    println!(
        "nmem-edge modes:\n  serve\n  bootstrap --archive PATH --remote-identity ID
  ostore-sync            # one delta pull from NMEM_EDGE_OSTORE_URL, prints a JSON report\n  import-python-spool --source PATH --pass initial|final --remote-identity ID [--default-space ID]\n  backup --destination PATH\n  verify-store\n  shadow-replay --transcript PATH --production-url URL --shadow-url URL --report PATH [--production-read-credential-file PATH]\n  authorize-activation --target ID --confirm-target ID --remote-identity ID --source-spool PATH --source-identity-digest SHA256 --source-high-water N --row-state-digest SHA256 [--enable-remote-writes]\n  authorize-remote-writes --target ID --confirm-target ID --remote-identity ID\n  rollback-check --phase pre-write|post-write --target ID --confirm-target ID\n  conflict-list [--limit N]\n  conflict-review --conflict-id ID\n  conflict-preview --conflict-id ID --choice local|remote\n  conflict-apply --preview-id ID --confirm-preview ID --target ID --confirm-target ID\n  version"
    );
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::io;

    use tokio::sync::oneshot;

    use super::supervise_server;

    #[tokio::test]
    async fn synchronization_worker_exit_fails_the_service() {
        let (exit_tx, exit_rx) = oneshot::channel();
        exit_tx
            .send(Err("simulated synchronization panic".to_string()))
            .unwrap();

        let error = supervise_server(pending::<io::Result<()>>(), vec![exit_rx])
            .await
            .unwrap_err();

        assert!(error
            .to_string()
            .contains("simulated synchronization panic"));
    }
}
