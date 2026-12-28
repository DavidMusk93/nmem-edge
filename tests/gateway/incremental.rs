use super::*;
use nmem_edge::store::{DiscoveryPage, SearchQuery};
use nmem_edge::sync::http::HttpRemoteReplica;
use nmem_edge::sync::incremental::CacheSynchronizer;
use nmem_edge::sync::worker::SyncWorker;
use tokio::sync::Notify;

fn synchronizer(rig: &Rig) -> CacheSynchronizer {
    let config = &rig.config;
    let remote = HttpRemoteReplica::new(
        rig.store.clone(),
        "owner",
        config.remote_tailscale_url.as_deref().unwrap(),
        config.remote_cloudflare_url.as_deref().unwrap(),
        config.remote_credential_file.as_ref().unwrap(),
        config.request_timeout,
    )
    .unwrap();
    CacheSynchronizer::new(rig.store.clone(), remote, "owner".into(), "default".into())
}

fn memory(id: &str, content: &str) -> Value {
    json!({"id":id,"type":"Memory","space_id":"default","content":content,
        "title":"user memory","labels":["incremental"],"unit_type":"learning",
        "created_at":"2026-11-08T15:30:00Z","event_start":"2026-11-08","is_latest":true})
}

fn search() -> SearchQuery {
    SearchQuery {
        query: Some("priority".into()),
        space_id: "default".into(),
        labels: vec!["incremental".into()],
        unit_types: vec!["learning".into()],
        temporal_contexts: vec![],
        metadata_filters: BTreeMap::new(),
        recorded_from_unix_ms: Some(1_793_545_200_000),
        recorded_to_unix_ms: None,
        event_start_from: Some("2026-11-08".into()),
        event_start_to: None,
        confidence_threshold: 0.0,
        limit: 20,
    }
}

#[tokio::test]
async fn acknowledged_write_wakes_incremental_worker_and_is_queryable_during_outage() {
    let rig = Rig::new().await;
    rig.owner.incremental_fixture.store(1, Ordering::Relaxed);
    seed_backup(&rig.store).await;
    let checkpoint = rig.store.cache_checkpoint("owner").await.unwrap().unwrap();
    rig.store
        .authorize_configured_remote_writes(nmem_edge::operator::PRODUCTION_TARGET, "owner", 1)
        .await
        .unwrap();
    let (worker, _) = SyncWorker::production(&rig.config, rig.store.clone())
        .await
        .unwrap();
    let worker = tokio::spawn(worker.run());
    let reply = rig
        .gateway()
        .call(
            context(),
            "memory_add",
            json!({"content":"priority user memory","event_start":"2026-11-08"}),
        )
        .await
        .unwrap();
    assert_eq!(reply["_meta"]["nmem-edge"]["read_repair"], "queued");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if rig
                .store
                .read_object("default", "fresh-memory")
                .await
                .unwrap()
                .is_some()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let local = rig
        .store
        .read_object("default", "fresh-memory")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(local.canonical["content"], "priority user memory");
    assert_eq!(rig.store.counts().await.unwrap().outbox_pending, 0);
    assert_eq!(rig.owner.exports.load(Ordering::Relaxed), 0);
    rig.owner.status.store(503, Ordering::Relaxed);
    let backup = rig
        .gateway()
        .call(
            context(),
            "get_memory_by_id",
            json!({"memory_id":"fresh-memory"}),
        )
        .await
        .unwrap();
    assert!(backup["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("priority user memory"));
    assert_eq!(
        backup["_meta"]["nmem-edge"]["fallback_mode"],
        "owner_unavailable"
    );
    assert_eq!(
        backup["_meta"]["nmem-edge"]["cache_completed_at_unix_ms"],
        checkpoint.completed_at_unix_ms
    );
    assert_eq!(backup["_meta"]["nmem-edge"]["change_log_complete"], false);
    assert_eq!(
        rig.store
            .memory_search(search())
            .await
            .unwrap()
            .results
            .len(),
        1
    );
    worker.abort();
    let _ = worker.await;
}

#[tokio::test]
async fn creation_window_keeps_empty_page_cursor_and_rejects_cycle_without_advancing() {
    let rig = Rig::new().await;
    rig.owner.creation_pages.lock().unwrap().extend([
        ("".into(), json!({"paths":[],"next_cursor":"A"})),
        (
            "A".into(),
            json!({"paths":[{"path":"/memories/by-id/external.memory.md"}],"next_cursor":"B"}),
        ),
        ("B".into(), json!({"paths":[],"next_cursor":"A"})),
    ]);
    let sync = synchronizer(&rig);
    assert!(sync.discover_memories(1_793_546_000_000).await.unwrap());
    assert!(sync.discover_memories(1_793_546_100_000).await.unwrap());
    let saved = rig
        .store
        .cache_discovery_checkpoint("owner", "default", "creation")
        .await
        .unwrap();
    assert_eq!(saved.value["cursor"], "B");
    assert_eq!(
        rig.store
            .next_cache_repairs("owner", i64::MAX, 16)
            .await
            .unwrap()[0]
            .memory_id,
        "external"
    );
    drop(sync);
    // A new client resumes the persisted opaque continuation and frozen window.
    let sync = synchronizer(&rig);
    assert!(sync.discover_memories(1_793_546_200_000).await.is_err());
    let after = rig
        .store
        .cache_discovery_checkpoint("owner", "default", "creation")
        .await
        .unwrap();
    assert_eq!(saved.generation, after.generation);
    assert_eq!(saved.value, after.value);
    let requests = rig.owner.creation_requests.lock().unwrap();
    assert_eq!(requests[0]["since"], requests[2]["since"]);
    assert_eq!(requests[0]["until"], requests[2]["until"]);
    assert_eq!(requests[2]["cursor"], "B");
}

#[tokio::test]
async fn creation_window_resolves_crystals_and_commits_only_valid_pages() {
    let rig = Rig::new().await;
    let crystal_path = "/memories/crystals/example~opaque-token.crystal.md";
    let crystal_id = "crystal-identity";
    rig.owner.creation_pages.lock().unwrap().insert(
        String::new(),
        json!({"paths":[
            {"path":"/memories/by-id/ordinary.memory.md"},
            {"path":crystal_path}
        ],"next_cursor":"next"}),
    );
    let sync = synchronizer(&rig);
    let now = 1_793_546_000_000;
    rig.owner.file_stats.lock().unwrap().insert(
        crystal_path.into(),
        json!({"path":"/memories/crystals/different.crystal.md","kind":"file","type":"crystal",
            "id":crystal_id}),
    );
    assert!(sync.discover_memories(now).await.is_err());
    assert_eq!(
        rig.store
            .cache_discovery_checkpoint("owner", "default", "creation")
            .await
            .unwrap()
            .generation,
        0
    );
    assert!(rig
        .store
        .next_cache_repairs("owner", i64::MAX, 16)
        .await
        .unwrap()
        .is_empty());

    rig.owner.file_stats.lock().unwrap().insert(
        crystal_path.into(),
        json!({"path":crystal_path,"kind":"file","type":"crystal","id":crystal_id}),
    );
    assert!(sync.discover_memories(now).await.unwrap());
    assert_eq!(
        rig.store
            .cache_discovery_checkpoint("owner", "default", "creation")
            .await
            .unwrap()
            .value["cursor"],
        "next"
    );
    let queued = rig
        .store
        .next_cache_repairs("owner", i64::MAX, 16)
        .await
        .unwrap();
    assert_eq!(queued.len(), 2);
    assert!(queued.iter().any(|row| row.memory_id == "ordinary"));
    let crystal = queued
        .into_iter()
        .find(|row| row.memory_id == crystal_id)
        .unwrap();
    rig.owner.incremental_fixture.store(1, Ordering::Relaxed);
    let mut owner_crystal = memory(crystal_id, "crystal body");
    owner_crystal["is_crystal"] = json!(true);
    rig.owner
        .memories
        .lock()
        .unwrap()
        .insert(crystal_id.into(), owner_crystal);
    assert!(sync.repair(crystal, now).await.unwrap());
    let local = rig
        .store
        .read_object("default", crystal_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(local.canonical["is_crystal"], true);
}

#[tokio::test]
async fn complete_fallback_supersedes_old_discovery_window_and_retains_queued_targets() {
    let rig = Rig::new().await;
    let previous = rig
        .store
        .cache_discovery_checkpoint("owner", "default", "creation")
        .await
        .unwrap();
    rig.store.commit_cache_discovery("owner", "default", "creation", DiscoveryPage {
        previous,
        next: json!({"completed_through":0,"until":1,"cursor":"old","pages":128,"seen_cursors":[]}),
        memory_ids: vec!["retained-target".into()], observed_at_unix_ms: 1,
    }).await.unwrap();
    seed_backup(&rig.store).await;
    assert_eq!(
        rig.store.cache_creation_baseline("owner").await.unwrap(),
        Some(1000)
    );
    assert!(!synchronizer(&rig)
        .discover_memories(1_793_546_000_000)
        .await
        .unwrap());
    assert!(!rig.owner.creation_requests.lock().unwrap()[0].contains_key("cursor"));
    assert_eq!(
        rig.store
            .next_cache_repairs("owner", i64::MAX, 16)
            .await
            .unwrap()[0]
            .memory_id,
        "retained-target"
    );
}

#[tokio::test]
async fn timeline_replay_stages_targets_atomically_and_stops_at_prior_head() {
    let rig = Rig::new().await;
    rig.owner.timeline_pages.lock().unwrap().insert("0".into(), json!({
        "events":[{"id":"evt-1","related_memory_ids":["external-update"],"metadata":{"space_id":"default"}}],
        "has_more":false
    }));
    let sync = synchronizer(&rig);
    assert!(!sync.discover_events(1_793_546_000_000).await.unwrap());
    let row = rig
        .store
        .next_cache_repairs("owner", i64::MAX, 16)
        .await
        .unwrap()
        .pop()
        .unwrap();
    rig.store
        .apply_cache_memory(row, Some(memory("external-update", "old")), 10)
        .await
        .unwrap();
    assert!(!sync.discover_events(1_793_546_010_000).await.unwrap());
    assert_eq!(
        rig.store
            .cache_repair_status("owner")
            .await
            .unwrap()
            .pending,
        0
    );
    rig.owner.timeline_pages.lock().unwrap().insert("0".into(), json!({
        "events":[
            {"id":"evt-2","related_memory_ids":[],"metadata":{"space_id":"default","memory_ids":["external-update"]}},
            {"id":"evt-1","related_memory_ids":["external-update"],"metadata":{"space_id":"default"}}
        ],"has_more":false
    }));
    assert!(!sync.discover_events(1_793_546_020_000).await.unwrap());
    assert_eq!(
        rig.store
            .cache_repair_status("owner")
            .await
            .unwrap()
            .pending,
        1
    );
    assert_eq!(rig.owner.exports.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn queue_and_cursor_survive_process_restart_and_stale_fetch_has_no_effects() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let old = {
        let store = Store::open(&root).unwrap();
        let previous = store
            .cache_discovery_checkpoint("owner", "default", "creation")
            .await
            .unwrap();
        store
            .commit_cache_discovery(
                "owner",
                "default",
                "creation",
                DiscoveryPage {
                    previous,
                    next: json!({"opaque":"cursor"}),
                    memory_ids: vec!["user".into()],
                    observed_at_unix_ms: 10,
                },
            )
            .await
            .unwrap();
        store
            .next_cache_repairs("owner", 10, 16)
            .await
            .unwrap()
            .pop()
            .unwrap()
    };
    let store = Store::open(&root).unwrap();
    assert_eq!(
        store
            .cache_discovery_checkpoint("owner", "default", "creation")
            .await
            .unwrap()
            .value["opaque"],
        "cursor"
    );
    store
        .enqueue_cache_repairs("owner", "default", vec!["user".into()], true, 11)
        .await
        .unwrap();
    assert!(!store
        .apply_cache_memory(old, Some(memory("user", "stale")), 12)
        .await
        .unwrap());
    assert!(store
        .read_object("default", "user")
        .await
        .unwrap()
        .is_none());
    let fresh = store
        .next_cache_repairs("owner", 12, 16)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(store
        .apply_cache_memory(fresh.clone(), Some(memory("user", "priority durable")), 13)
        .await
        .unwrap());
    let generation = store.read_freshness().await.unwrap().store_generation;
    store
        .enqueue_cache_repairs("owner", "default", vec!["user".into()], true, 14)
        .await
        .unwrap();
    let latest = store
        .next_cache_repairs("owner", 14, 16)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(latest.generation > fresh.generation); // No delete/reinsert ABA.
    assert!(store
        .apply_cache_memory(latest, Some(memory("user", "priority durable")), 15)
        .await
        .unwrap());
    assert_eq!(
        generation,
        store.read_freshness().await.unwrap().store_generation
    );
    assert_eq!(
        store.memory_search(search()).await.unwrap().results.len(),
        1
    );
}

#[tokio::test]
async fn user_target_precedes_discovery_and_old_retry_cannot_delay_a_new_invalidation() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .enqueue_cache_repairs("owner", "default", vec!["background".into()], false, 1)
        .await
        .unwrap();
    store
        .enqueue_cache_repairs("owner", "default", vec!["user".into()], true, 2)
        .await
        .unwrap();
    let old = store
        .next_cache_repairs("owner", 2, 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(old.memory_id, "user");
    store
        .enqueue_cache_repairs("owner", "default", vec!["user".into()], true, 3)
        .await
        .unwrap();
    store.retry_cache_repair(old, 100).await.unwrap();
    let current = store
        .next_cache_repairs("owner", 3, 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(current.memory_id, "user");
    assert_eq!(current.attempts, 0);
}

#[tokio::test]
async fn legacy_pending_intent_blocks_read_repair_without_creating_a_duplicate_object() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    ToolRegistry::new(store.clone())
        .unwrap()
        .call(
            context(),
            "memory_add",
            json!({"id":"legacy","content":"accepted local intent","unit_type":"learning"}),
        )
        .await
        .unwrap();
    let objects = store.counts().await.unwrap().objects;
    store
        .enqueue_cache_repairs("owner", "default", vec!["legacy".into()], true, 1)
        .await
        .unwrap();
    let row = store
        .next_cache_repairs("owner", 1, 16)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(!store
        .apply_cache_memory(row, Some(memory("legacy", "remote")), 2)
        .await
        .unwrap());
    assert_eq!(store.counts().await.unwrap().objects, objects);
    assert_eq!(store.counts().await.unwrap().outbox_pending, 1);
    assert_eq!(
        store
            .read_object("default", "legacy")
            .await
            .unwrap()
            .unwrap()
            .canonical["content"],
        "accepted local intent"
    );
}

#[tokio::test]
async fn scope_error_keeps_existing_memory_and_only_confirmed_absence_deletes_it() {
    let rig = Rig::new().await;
    rig.owner.incremental_fixture.store(1, Ordering::Relaxed);
    let sync = synchronizer(&rig);
    rig.store
        .enqueue_cache_repairs("owner", "default", vec!["user".into()], true, 1)
        .await
        .unwrap();
    let row = rig
        .store
        .next_cache_repairs("owner", 1, 16)
        .await
        .unwrap()
        .pop()
        .unwrap();
    rig.store
        .apply_cache_memory(row, Some(memory("user", "priority retained")), 2)
        .await
        .unwrap();
    rig.store
        .enqueue_cache_repairs("owner", "default", vec!["user".into()], true, 3)
        .await
        .unwrap();
    let row = rig
        .store
        .next_cache_repairs("owner", 3, 16)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let mut foreign = memory("user", "foreign");
    foreign["space_id"] = json!("other");
    rig.owner
        .memories
        .lock()
        .unwrap()
        .insert("user".into(), foreign);
    assert!(sync.repair(row.clone(), 4).await.is_err());
    assert_eq!(
        rig.store
            .read_object("default", "user")
            .await
            .unwrap()
            .unwrap()
            .canonical["content"],
        "priority retained"
    );
    assert_eq!(
        rig.store
            .cache_repair_status("owner")
            .await
            .unwrap()
            .pending,
        1
    );
    rig.owner.memories.lock().unwrap().clear();
    assert!(sync.repair(row, 5).await.unwrap());
    assert!(rig
        .store
        .read_object("default", "user")
        .await
        .unwrap()
        .is_none());
    assert!(rig
        .store
        .memory_search(search())
        .await
        .unwrap()
        .results
        .is_empty());
}

#[tokio::test]
async fn missing_memory_domain_error_is_confirmed_by_scoped_404_and_clears_the_repair() {
    let rig = Rig::new().await;
    rig.owner.incremental_fixture.store(1, Ordering::Relaxed);
    let sync = synchronizer(&rig);
    rig.store
        .enqueue_cache_repairs("owner", "default", vec!["deleted-user".into()], true, 1)
        .await
        .unwrap();
    let row = rig
        .store
        .next_cache_repairs("owner", 1, 16)
        .await
        .unwrap()
        .pop()
        .unwrap();
    // The owner answers an unknown ID with isError=false and a domain error
    // payload; only the Space-scoped HTTP 404 proves absence. A shape error
    // here would retry the same missing memory forever.
    assert!(sync.repair(row.clone(), 2).await.unwrap());
    assert_eq!(
        rig.store
            .cache_repair_status("owner")
            .await
            .unwrap()
            .pending,
        0
    );
    assert!(rig
        .store
        .read_object("default", "deleted-user")
        .await
        .unwrap()
        .is_none());
}

struct DelayedSnapshot {
    base: SnapshotOwner,
    started: Arc<Notify>,
    resume: Arc<Notify>,
    fail: bool,
}

#[async_trait]
impl RemoteReplica for DelayedSnapshot {
    async fn initialize(&self, kind: TransportKind) -> Result<RemoteSession, RemoteError> {
        self.base.initialize(kind).await
    }
    async fn export(
        &self,
        session: &RemoteSession,
        now: i64,
    ) -> Result<VerifiedSnapshot, RemoteError> {
        self.started.notify_one();
        self.resume.notified().await;
        if self.fail {
            self.base.exports.fetch_add(1, Ordering::Relaxed);
            return Err(RemoteError::new(
                nmem_edge::sync::transport::TransportFailure::HttpStatus(503),
                "export failed",
            ));
        }
        self.base.export(session, now).await
    }
    async fn apply(
        &self,
        _: &RemoteSession,
        _: &RemoteEffect,
    ) -> Result<EffectResult, RemoteError> {
        panic!("full fallback cannot write");
    }
    async fn checkpoint(&self, _: &RemoteSession) -> Result<String, RemoteError> {
        panic!("full fallback cannot checkpoint writes");
    }
}

#[tokio::test]
async fn stale_full_export_cannot_delete_a_delta_applied_while_export_was_in_flight() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let started = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let pool = TransportPool::new(
        "owner",
        [TransportKind::Tailscale, TransportKind::Cloudflare],
        CircuitConfig::default(),
    )
    .unwrap();
    let mut reconciler = Reconciler::new(
        store.clone(),
        DelayedSnapshot {
            base: SnapshotOwner {
                exports: Arc::new(AtomicUsize::new(0)),
            },
            started: started.clone(),
            resume: resume.clone(),
            fail: false,
        },
        pool,
    );
    let pull = tokio::spawn(async move { reconciler.pull_cache_once(1).await.unwrap() });
    started.notified().await;
    store
        .enqueue_cache_repairs("owner", "default", vec!["user".into()], true, 2)
        .await
        .unwrap();
    let row = store
        .next_cache_repairs("owner", 2, 16)
        .await
        .unwrap()
        .pop()
        .unwrap();
    store
        .apply_cache_memory(row, Some(memory("user", "priority current")), 3)
        .await
        .unwrap();
    resume.notify_one();
    assert!(pull.await.unwrap());
    assert_eq!(
        store
            .read_object("default", "user")
            .await
            .unwrap()
            .unwrap()
            .canonical["content"],
        "priority current"
    );
    assert!(store.cache_checkpoint("owner").await.unwrap().is_some());
    assert_eq!(
        store.cache_creation_baseline("owner").await.unwrap(),
        Some(1)
    );
}

#[tokio::test]
async fn failed_full_export_does_not_export_again_on_alternate_path() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let started = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let exports = Arc::new(AtomicUsize::new(0));
    let pool = TransportPool::new(
        "owner",
        [TransportKind::Tailscale, TransportKind::Cloudflare],
        CircuitConfig::default(),
    )
    .unwrap();
    let mut reconciler = Reconciler::new(
        store,
        DelayedSnapshot {
            base: SnapshotOwner {
                exports: exports.clone(),
            },
            started: started.clone(),
            resume: resume.clone(),
            fail: true,
        },
        pool,
    );
    let pull = tokio::spawn(async move { reconciler.pull_cache_once(1).await.unwrap() });
    started.notified().await;
    resume.notify_one();
    assert!(!pull.await.unwrap());
    assert_eq!(exports.load(Ordering::Relaxed), 1);
}
