//! Record-window discovery plus targeted read-repair. The owner has no complete
//! CDC stream: Timeline is retained hints, fs/find is creation pagination.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Mutex;

use super::http::{mcp_tool_payload, HttpRemoteReplica};
use super::progress::runtime_now_unix_ms;
use super::transport::TransportKind;
use super::{RemoteError, RemoteReplica, RemoteSession, SyncError};
use crate::store::{CacheReadRepair, DiscoveryPage, Store};

const POLL: Duration = Duration::from_secs(30);
/// Pause after a write-lock collision survived the store's own retry budget.
/// A collision is a reason to try again, never a reason to exit.
const BUSY_BACKOFF: Duration = Duration::from_secs(5);

/// Is this a transient write-lock collision (defer the round) rather than a real
/// fault (bail out)? See `BUSY_BACKOFF`.
fn deferrable(error: &SyncError) -> bool {
    matches!(error, SyncError::Store(store_error) if crate::store::is_busy(store_error))
}
const PAGE_SIZE: usize = 64;
const OVERLAP_MS: i64 = 5 * 60 * 1000;
const SETTLE_MS: i64 = 2_000;
const MAX_CURSOR_BYTES: usize = 4096;
const MAX_WINDOW_PAGES: u32 = 128;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CreationWindow {
    completed_through: i64,
    until: Option<i64>,
    cursor: Option<String>,
    pages: u32,
    seen_cursors: BTreeSet<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct TimelineWindow {
    date_from: String,
    date_to: String,
    offset: usize,
    previous_head: Option<String>,
    head: Option<String>,
    complete: bool,
}

pub struct CacheSynchronizer {
    store: Store,
    remote: HttpRemoteReplica,
    identity: String,
    space: String,
    sessions: BTreeMap<TransportKind, Mutex<Option<RemoteSession>>>,
}

impl CacheSynchronizer {
    pub fn new(store: Store, remote: HttpRemoteReplica, identity: String, space: String) -> Self {
        Self {
            store,
            remote,
            identity,
            space,
            sessions: [TransportKind::Tailscale, TransportKind::Cloudflare]
                .into_iter()
                .map(|kind| (kind, Mutex::new(None)))
                .collect(),
        }
    }

    async fn session(&self, kind: TransportKind) -> Result<RemoteSession, RemoteError> {
        let mut cached = self.sessions[&kind].lock().await;
        if let Some(session) = cached.as_ref() {
            return Ok(session.clone());
        }
        let session = self.remote.initialize(kind).await?;
        let result = self
            .remote
            .gateway_call(
                kind,
                &session,
                "read_context_bundle",
                &json!({"include_working_memory":false}),
            )
            .await?;
        let payload = mcp_tool_payload(&result)
            .ok_or_else(|| RemoteError::protocol("incremental scope proof has no payload"))?;
        let scope = &payload["active_space"];
        if result["isError"] == true
            || scope["primary_space_id"] != self.space
            || scope["is_global"] != false
            || !scope["search_space_ids"]
                .as_array()
                .is_some_and(|spaces| spaces.len() == 1 && spaces[0] == self.space)
        {
            return Err(RemoteError::protocol(
                "incremental discovery requires the authenticated single Space",
            ));
        }
        *cached = Some(session.clone());
        Ok(session)
    }

    async fn invalidate(&self, kind: TransportKind) {
        *self.sessions[&kind].lock().await = None;
    }

    async fn get(&self, path: &str, parameters: &[(&str, String)]) -> Result<Value, RemoteError> {
        let mut last = RemoteError::protocol("no owner incremental path");
        for kind in [TransportKind::Tailscale, TransportKind::Cloudflare] {
            let result = match self.session(kind).await {
                Ok(_) => self.remote.cache_get(kind, path, parameters).await,
                Err(error) => Err(error),
            };
            match result {
                Ok(value) => return Ok(value),
                Err(error) => {
                    self.invalidate(kind).await;
                    if !error.is_unavailable() {
                        return Err(error);
                    }
                    last = error;
                }
            }
        }
        Err(last)
    }

    pub async fn repair(&self, repair: CacheReadRepair, now: i64) -> Result<bool, SyncError> {
        if repair.remote_identity != self.identity || repair.space_id != self.space {
            return Err(SyncError::Policy(
                "read-repair identity does not match authenticated lane".into(),
            ));
        }
        let mut last = RemoteError::protocol("no owner read-repair path");
        for kind in [TransportKind::Tailscale, TransportKind::Cloudflare] {
            let result = match self.session(kind).await {
                Ok(session) => {
                    let memory = self
                        .remote
                        .cache_memory(kind, &session, &repair.memory_id, &repair.space_id)
                        .await;
                    (Some(session), memory)
                }
                Err(error) => (None, Err(error)),
            };
            match result {
                (Some(session), Ok(memory)) => {
                    let applied = self
                        .store
                        .apply_cache_memory(repair.clone(), memory, now)
                        .await?;
                    if !applied {
                        return Ok(false);
                    }
                    // Links are repaired per memory: the bulk export's
                    // relationship family can lag behind the owner's live
                    // links, and a memory write is exactly when that shows.
                    match self
                        .remote
                        .cache_relations(kind, &session, &repair.memory_id, &repair.space_id)
                        .await
                    {
                        Ok(Some(relations)) => {
                            self.store
                                .apply_cache_relations(&repair, relations, now)
                                .await?;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            // Link repair is best-effort: the body is already
                            // applied and the queue entry is spent, so a schema
                            // drift here must not turn a good repair into a
                            // retry storm. The next write repairs the links.
                            self.invalidate(kind).await;
                            eprintln!(
                                "nmem-edge cache_read_relations_error: {} ({})",
                                error, repair.memory_id
                            );
                        }
                    }
                    return Ok(true);
                }
                (_, Err(error)) => {
                    self.invalidate(kind).await;
                    if !error.is_unavailable() {
                        return Err(error.into());
                    }
                    last = error;
                }
                (None, Ok(_)) => {
                    last = RemoteError::protocol("owner session vanished mid-repair");
                }
            }
        }
        Err(last.into())
    }

    async fn resolve_creation_path(&self, path: &str) -> Result<String, RemoteError> {
        if let Some(id) = path
            .strip_prefix("/memories/by-id/")
            .and_then(|name| name.strip_suffix(".memory.md"))
            .filter(|id| valid_memory_id(id))
        {
            return Ok(id.to_owned());
        }
        if !path
            .strip_prefix("/memories/crystals/")
            .and_then(|name| name.strip_suffix(".crystal.md"))
            .is_some_and(|name| !name.is_empty() && !name.contains('/'))
        {
            return Err(RemoteError::protocol("invalid canonical memory path"));
        }

        // Crystal names are virtual paths. Use the owner's metadata identity
        // rather than interpreting the filename as a memory ID.
        let stat = self.get("/fs/stat", &[("path", path.to_owned())]).await?;
        if stat["path"] != path || stat["kind"] != "file" || stat["type"] != "crystal" {
            return Err(RemoteError::protocol(
                "owner Crystal stat does not match path",
            ));
        }
        stat["id"]
            .as_str()
            .filter(|id| valid_memory_id(id))
            .map(str::to_owned)
            .ok_or_else(|| RemoteError::protocol("invalid owner Crystal identity"))
    }

    /// One bounded page per turn; committed ids survive failure before hydration.
    pub async fn discover_memories(&self, now: i64) -> Result<bool, SyncError> {
        let previous = self
            .store
            .cache_discovery_checkpoint(&self.identity, &self.space, "creation")
            .await?;
        let full_baseline = self.store.cache_creation_baseline(&self.identity).await?;
        let mut window: CreationWindow = if previous.value.is_null() {
            let baseline = full_baseline.unwrap_or(now.saturating_sub(86_400_000));
            CreationWindow {
                completed_through: baseline,
                until: None,
                cursor: None,
                pages: 0,
                seen_cursors: BTreeSet::new(),
            }
        } else {
            serde_json::from_value(previous.value.clone()).map_err(protocol_json)?
        };
        if let Some(baseline) =
            full_baseline.filter(|baseline| *baseline > window.completed_through)
        {
            // A newer complete fallback covers an interrupted/oversized old
            // window. Retain its queued targets and start beyond its observation
            // boundary; the transfer-time gap is still discovered normally.
            window = CreationWindow {
                completed_through: baseline,
                until: None,
                cursor: None,
                pages: 0,
                seen_cursors: BTreeSet::new(),
            };
        }
        let until = *window
            .until
            .get_or_insert(now.saturating_sub(SETTLE_MS).max(window.completed_through));
        let since = window.completed_through.saturating_sub(OVERLAP_MS);
        let mut parameters = vec![
            ("path", "/memories".into()),
            ("since", iso_time(since)),
            ("until", iso_time(until)),
            ("limit", PAGE_SIZE.to_string()),
        ];
        if let Some(cursor) = &window.cursor {
            parameters.push(("cursor", cursor.clone()));
        }
        let page = self.get("/fs/find", &parameters).await?;
        let paths = page["paths"]
            .as_array()
            .filter(|paths| paths.len() <= PAGE_SIZE)
            .ok_or_else(|| RemoteError::protocol("invalid creation page"))?;
        let mut ids = BTreeSet::new();
        for entry in paths {
            let path = entry["path"]
                .as_str()
                .ok_or_else(|| RemoteError::protocol("invalid canonical memory path"))?;
            ids.insert(self.resolve_creation_path(path).await?);
        }
        let cursor = match page.get("next_cursor") {
            None | Some(Value::Null) => None,
            Some(Value::String(cursor))
                if !cursor.is_empty() && cursor.len() <= MAX_CURSOR_BYTES =>
            {
                Some(cursor.clone())
            }
            _ => return Err(RemoteError::protocol("invalid creation continuation").into()),
        };
        if cursor.is_some() && cursor == window.cursor {
            return Err(RemoteError::protocol("creation cursor did not advance").into());
        }
        if let Some(cursor) = &cursor {
            let digest = super::merge::sha256_hex(cursor.as_bytes());
            if !window.seen_cursors.insert(digest) {
                return Err(RemoteError::protocol("cyclic creation continuation").into());
            }
        }
        window.pages += 1;
        if window.pages > MAX_WINDOW_PAGES {
            return Err(RemoteError::protocol("creation window exceeded page budget").into());
        }
        let more = cursor.is_some();
        window.cursor = cursor;
        if !more {
            window.completed_through = until;
            window.until = None;
            window.pages = 0;
            window.seen_cursors.clear();
        }
        self.store
            .commit_cache_discovery(
                &self.identity,
                &self.space,
                "creation",
                DiscoveryPage {
                    previous,
                    next: serde_json::to_value(window).map_err(protocol_json)?,
                    memory_ids: ids.into_iter().collect(),
                    observed_at_unix_ms: now,
                },
            )
            .await?;
        Ok(more)
    }

    pub async fn discover_events(&self, now: i64) -> Result<bool, SyncError> {
        let previous = self
            .store
            .cache_discovery_checkpoint(&self.identity, &self.space, "timeline")
            .await?;
        let mut window: TimelineWindow = if previous.value.is_null() {
            TimelineWindow {
                date_from: iso_time(now.saturating_sub(86_400_000))[..10].to_owned(),
                date_to: iso_time(now)[..10].to_owned(),
                offset: 0,
                previous_head: None,
                head: None,
                complete: false,
            }
        } else {
            serde_json::from_value(previous.value.clone()).map_err(protocol_json)?
        };
        if window.complete {
            window = TimelineWindow {
                date_from: window.date_to,
                date_to: iso_time(now)[..10].to_owned(),
                offset: 0,
                previous_head: window.head,
                head: None,
                complete: false,
            };
        }
        let page = self
            .get(
                "/agent/feed/events",
                &[
                    ("space_id", self.space.clone()),
                    ("date_from", window.date_from.clone()),
                    ("date_to", window.date_to.clone()),
                    ("offset", window.offset.to_string()),
                    ("limit", PAGE_SIZE.to_string()),
                    ("include_total", "false".into()),
                ],
            )
            .await?;
        let events = page["events"]
            .as_array()
            .filter(|events| events.len() <= PAGE_SIZE)
            .ok_or_else(|| RemoteError::protocol("invalid Timeline page"))?;
        let more = page["has_more"]
            .as_bool()
            .ok_or_else(|| RemoteError::protocol("Timeline continuation absent"))?;
        if more && events.is_empty() {
            return Err(RemoteError::protocol("empty nonterminal Timeline page").into());
        }
        let mut ids = BTreeSet::new();
        let mut reached = false;
        for event in events {
            let id = event["id"]
                .as_str()
                .filter(|id| !id.is_empty() && id.len() <= 200)
                .ok_or_else(|| RemoteError::protocol("invalid Timeline identity"))?;
            if window.head.is_none() {
                window.head = Some(id.to_owned());
            }
            if window.previous_head.as_deref() == Some(id) {
                reached = true;
                break;
            }
            if event["metadata"]["space_id"]
                .as_str()
                .is_some_and(|space| space != self.space)
            {
                return Err(RemoteError::protocol("Timeline event Space mismatch").into());
            }
            for field in [
                &event["related_memory_ids"],
                &event["metadata"]["memory_ids"],
            ] {
                if let Some(references) = field.as_array() {
                    for reference in references {
                        let id = reference
                            .as_str()
                            .filter(|id| !id.is_empty() && id.len() <= 200)
                            .ok_or_else(|| {
                                RemoteError::protocol("invalid Timeline memory reference")
                            })?;
                        ids.insert(id.to_owned());
                    }
                }
            }
        }
        window.complete = reached || !more;
        window.offset += events.len();
        if window.offset > PAGE_SIZE * MAX_WINDOW_PAGES as usize {
            return Err(RemoteError::protocol("Timeline sweep exceeded page budget").into());
        }
        let more = !window.complete;
        self.store
            .commit_cache_discovery(
                &self.identity,
                &self.space,
                "timeline",
                DiscoveryPage {
                    previous,
                    next: serde_json::to_value(window).map_err(protocol_json)?,
                    memory_ids: ids.into_iter().collect(),
                    observed_at_unix_ms: now,
                },
            )
            .await?;
        Ok(more)
    }

    pub async fn run(self: Arc<Self>) -> Result<(), SyncError> {
        let discovery = Arc::clone(&self);
        let discover = async move {
            loop {
                let now = runtime_now_unix_ms();
                let creation = discovery.discover_memories(now).await;
                let timeline = discovery.discover_events(now).await;
                for error in [creation.as_ref().err(), timeline.as_ref().err()]
                    .into_iter()
                    .flatten()
                {
                    eprintln!("nmem-edge incremental discovery: {error}");
                }
                if creation.is_ok_and(|more| more) || timeline.is_ok_and(|more| more) {
                    tokio::task::yield_now().await;
                } else {
                    tokio::time::sleep(POLL).await;
                }
            }
            #[allow(unreachable_code)]
            Ok::<(), SyncError>(())
        };
        let repair = async move {
            let mut notification = self.store.subscribe_local_work();
            loop {
                let _ = *notification.borrow_and_update();
                // A lock collision is transient by definition. Propagating it out of
                // `run()` used to exit the whole process (systemd then waits 60s),
                // which stalled the incremental lane and left the replica stale for
                // days (2026-12-21). Defer the round instead.
                let rows = match self
                    .store
                    .next_cache_repairs(&self.identity, runtime_now_unix_ms(), 4)
                    .await
                {
                    Ok(rows) => rows,
                    Err(error) if crate::store::is_busy(&error) => {
                        eprintln!("nmem-edge cache read repair deferred: {error}");
                        tokio::time::sleep(BUSY_BACKOFF).await;
                        continue;
                    }
                    Err(error) => return Err(error.into()),
                };
                if rows.is_empty() {
                    tokio::select! {
                        changed = notification.changed() => {
                            changed.map_err(|_| SyncError::Policy("read-repair notification closed".into()))?;
                        }
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                    continue;
                }
                let outcomes = futures_util::future::join_all(rows.into_iter().map(|row| {
                    let sync = Arc::clone(&self);
                    async move {
                        let repaired = sync.repair(row.clone(), runtime_now_unix_ms()).await;
                        if let Err(error) = &repaired {
                            eprintln!("nmem-edge cache_read_repair_error: {error}");
                        }
                        if !matches!(repaired, Ok(true)) {
                            if let Err(error) = sync
                                .store
                                .retry_cache_repair(row, runtime_now_unix_ms())
                                .await
                            {
                                if crate::store::is_busy(&error) {
                                    return Err(error.into());
                                }
                                eprintln!("nmem-edge cache_read_repair_retry_error: {error}");
                            }
                        }
                        Ok::<(), SyncError>(())
                    }
                }))
                .await;
                let mut deferred = false;
                for outcome in outcomes {
                    if let Err(error) = outcome {
                        if deferrable(&error) {
                            deferred = true;
                        } else {
                            return Err(error);
                        }
                    }
                }
                if deferred {
                    eprintln!("nmem-edge cache read repair deferred: write lock busy");
                    tokio::time::sleep(BUSY_BACKOFF).await;
                }
            }
            #[allow(unreachable_code)]
            Ok::<(), SyncError>(())
        };
        tokio::try_join!(discover, repair)?;
        Ok(())
    }
}

fn valid_memory_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 200 && !id.contains('/')
}

fn protocol_json(error: serde_json::Error) -> RemoteError {
    RemoteError::protocol(format!("incremental checkpoint JSON: {error}"))
}

/// UTC Gregorian date conversion, paired with the importer's RFC3339 parser.
/// No process timezone, clock I/O or extra dependency enters cursor identity.
fn iso_time(ms: i64) -> String {
    let seconds = ms.div_euclid(1000);
    let days = seconds.div_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = year + i64::from(month <= 2);
    let day_seconds = seconds.rem_euclid(86_400);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        day_seconds / 3600,
        day_seconds / 60 % 60,
        day_seconds % 60,
        ms.rem_euclid(1000)
    )
}

#[cfg(test)]
mod tests {
    use super::{deferrable, iso_time};
    use crate::store::StoreError;

    /// A lock collision must defer the round; only real faults may bail out.
    #[test]
    fn lock_collisions_are_deferrable_and_real_faults_are_not() {
        let busy = super::SyncError::Store(StoreError::Sqlite(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error {
                code: rusqlite::ErrorCode::DatabaseBusy,
                extended_code: 5,
            },
            None,
        )));
        assert!(deferrable(&busy), "BUSY must defer, not exit: {busy}");
        assert!(!deferrable(&super::SyncError::Policy(
            "schema changed".into()
        )));
        assert!(!deferrable(&super::SyncError::Injected("fault")));
    }

    #[test]
    fn cursor_time_roundtrips_boundaries_and_leap_days() {
        for ms in [-1, 0, 951_782_400_001, 1_793_546_825_123] {
            assert_eq!(
                crate::store::parse_timestamp_millis(&iso_time(ms)),
                Some(ms)
            );
        }
    }
}
