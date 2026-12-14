use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use thiserror::Error;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::ToolContext;
use crate::observability::{
    Metrics, SessionCapsuleOperation, SessionCapsuleOutcome, SessionRemovalCause,
};
use crate::store::{Store, StoredSessionCapsule, WeakStore};

const CAPSULE_TOUCH_INTERVAL: Duration = Duration::from_secs(60);
const CAPSULE_TOUCH_QUEUE_CAPACITY: usize = 256;

#[derive(Clone, Debug)]
pub struct Session {
    pub id: String,
    pub protocol_version: String,
    pub context: ToolContext,
    pub initialized: bool,
    context_binding_allowed: bool,
    agent_id_bound: bool,
    source_app_bound: bool,
    initialized_at_unix_ms: Option<i64>,
    last_seen: Instant,
    last_persisted: Instant,
    touch_pending: bool,
}

#[derive(Clone)]
pub struct SessionRegistry {
    inner: Arc<SessionRegistryInner>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct SessionRegistrySnapshot {
    pub(super) initialized: usize,
    pub(super) uninitialized: usize,
}

impl SessionRegistrySnapshot {
    pub(super) fn total(self) -> usize {
        self.initialized + self.uninitialized
    }
}

struct SessionRegistryInner {
    state: Mutex<RegistryState>,
    ttl: Duration,
    capacity: usize,
    store: Option<Store>,
    metrics: Metrics,
    touch_interval: Duration,
    touch_tx: Option<mpsc::Sender<TouchRequest>>,
    touch_task: Mutex<Option<JoinHandle<()>>>,
}

#[derive(Default)]
struct RegistryState {
    sessions: HashMap<String, Session>,
}

struct TouchRequest {
    session_id: String,
    persisted_at: Instant,
    updated_at_unix_ms: i64,
}

enum TouchPlan {
    None,
    Coalesced,
    Enqueue(TouchRequest),
}

#[derive(Debug, Error)]
pub enum SessionError {
    #[error("session capacity reached")]
    Capacity,
    #[error("session not found")]
    NotFound,
    #[error("session principal does not match authenticated principal")]
    PrincipalChanged,
    #[error("session context is no longer authorized")]
    ContextUnauthorized,
    #[error("request context does not match the authenticated session")]
    ContextChanged,
    #[error("session has not completed initialization")]
    NotInitialized,
    #[error("session protocol version changed")]
    ProtocolChanged,
    #[error("session registry lock is poisoned")]
    Poisoned,
    #[error("session capsule store is unavailable")]
    CapsuleStore,
}

impl SessionRegistry {
    pub(crate) fn new(
        ttl: Duration,
        capacity: usize,
        store: Option<Store>,
        metrics: Metrics,
    ) -> Self {
        Self::new_with_touch_interval(ttl, capacity, store, metrics, CAPSULE_TOUCH_INTERVAL)
    }

    fn new_with_touch_interval(
        ttl: Duration,
        capacity: usize,
        store: Option<Store>,
        metrics: Metrics,
        touch_interval: Duration,
    ) -> Self {
        let (touch_tx, touch_rx) = if store.is_some() {
            let (tx, rx) = mpsc::channel(capacity.clamp(1, CAPSULE_TOUCH_QUEUE_CAPACITY));
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        let weak_store = store.as_ref().map(Store::downgrade);
        let inner = Arc::new(SessionRegistryInner {
            state: Mutex::new(RegistryState::default()),
            ttl,
            capacity,
            store,
            metrics,
            touch_interval,
            touch_tx,
            touch_task: Mutex::new(None),
        });
        if let (Some(store), Some(rx)) = (weak_store, touch_rx) {
            let task = tokio::spawn(run_touch_worker(Arc::downgrade(&inner), store, rx));
            *inner
                .touch_task
                .lock()
                .expect("new session touch task lock is not poisoned") = Some(task);
        }
        Self { inner }
    }

    pub fn create(
        &self,
        protocol_version: String,
        context: ToolContext,
        context_binding_allowed: bool,
    ) -> Result<Session, SessionError> {
        let now = Instant::now();
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| SessionError::Poisoned)?;
        self.prune_locked(&mut state, now);
        if state.sessions.len() >= self.inner.capacity {
            return Err(SessionError::Capacity);
        }
        let session = Session {
            id: Uuid::new_v4().to_string(),
            protocol_version,
            context,
            initialized: false,
            context_binding_allowed,
            agent_id_bound: !context_binding_allowed,
            source_app_bound: !context_binding_allowed,
            initialized_at_unix_ms: None,
            last_seen: now,
            last_persisted: now,
            touch_pending: false,
        };
        state.sessions.insert(session.id.clone(), session.clone());
        Ok(session)
    }

    pub async fn get(
        &self,
        id: &str,
        principal_id: &str,
        allowed_space: impl FnOnce(&str) -> bool,
        protocol_version: Option<&str>,
        require_initialized: bool,
        context_binding_allowed: bool,
    ) -> Result<Session, SessionError> {
        let now = Instant::now();
        let existing = {
            let mut state = self
                .inner
                .state
                .lock()
                .map_err(|_| SessionError::Poisoned)?;
            self.prune_locked(&mut state, now);
            state.sessions.get(id).cloned()
        };
        let mut session = match existing {
            Some(session) => session,
            None => {
                let store = self.inner.store.as_ref().ok_or(SessionError::NotFound)?;
                let started = Instant::now();
                match store.load_session_capsule(id).await {
                    Ok(Some(capsule)) => match session_from_capsule(capsule) {
                        Ok(session) => {
                            self.inner.metrics.observe_session_capsule(
                                SessionCapsuleOperation::Restore,
                                SessionCapsuleOutcome::Success,
                                Some(started.elapsed()),
                            );
                            session
                        }
                        Err(error) => {
                            self.inner.metrics.observe_session_capsule(
                                SessionCapsuleOperation::Restore,
                                SessionCapsuleOutcome::Error,
                                Some(started.elapsed()),
                            );
                            return Err(error);
                        }
                    },
                    Ok(None) => {
                        self.inner.metrics.observe_session_capsule(
                            SessionCapsuleOperation::Restore,
                            SessionCapsuleOutcome::NotFound,
                            Some(started.elapsed()),
                        );
                        return Err(SessionError::NotFound);
                    }
                    Err(_) => {
                        self.inner.metrics.observe_session_capsule(
                            SessionCapsuleOperation::Restore,
                            SessionCapsuleOutcome::Error,
                            Some(started.elapsed()),
                        );
                        return Err(SessionError::CapsuleStore);
                    }
                }
            }
        };
        if session.context.principal_id != principal_id {
            return Err(SessionError::PrincipalChanged);
        }
        if !allowed_space(&session.context.space_id) {
            return Err(SessionError::ContextUnauthorized);
        }
        if protocol_version.is_some_and(|version| version != session.protocol_version) {
            return Err(SessionError::ProtocolChanged);
        }
        if require_initialized && !session.initialized {
            return Err(SessionError::NotInitialized);
        }
        session.context_binding_allowed &= context_binding_allowed;
        session.last_seen = now;
        let (session, touch_plan) = {
            let mut state = self
                .inner
                .state
                .lock()
                .map_err(|_| SessionError::Poisoned)?;
            self.prune_locked(&mut state, now);
            if let Some(current) = state.sessions.get_mut(id) {
                current.context_binding_allowed &= context_binding_allowed;
                current.last_seen = now;
                let touch_plan = if current.initialized
                    && now.duration_since(current.last_persisted) >= self.inner.touch_interval
                {
                    if current.touch_pending {
                        TouchPlan::Coalesced
                    } else if self.inner.touch_tx.is_some() {
                        current.touch_pending = true;
                        TouchPlan::Enqueue(TouchRequest {
                            session_id: current.id.clone(),
                            persisted_at: now,
                            updated_at_unix_ms: now_unix_ms(),
                        })
                    } else {
                        TouchPlan::None
                    }
                } else {
                    TouchPlan::None
                };
                (current.clone(), touch_plan)
            } else {
                if state.sessions.len() >= self.inner.capacity {
                    return Err(SessionError::Capacity);
                }
                session.last_persisted = now;
                session.touch_pending = false;
                state.sessions.insert(id.to_string(), session.clone());
                (session, TouchPlan::None)
            }
        };
        self.schedule_touch(touch_plan);
        Ok(session)
    }

    pub async fn bind_context(
        &self,
        id: &str,
        principal_id: &str,
        agent_id: Option<&str>,
        source_app: Option<&str>,
    ) -> Result<Session, SessionError> {
        let (session, changed) = {
            let mut state = self
                .inner
                .state
                .lock()
                .map_err(|_| SessionError::Poisoned)?;
            let session = state.sessions.get_mut(id).ok_or(SessionError::NotFound)?;
            if session.context.principal_id != principal_id {
                return Err(SessionError::PrincipalChanged);
            }
            let agent_changed = bind_field(
                &mut session.context.agent_id,
                &mut session.agent_id_bound,
                session.context_binding_allowed,
                agent_id,
            )?;
            let source_changed = bind_field(
                &mut session.context.source_app,
                &mut session.source_app_bound,
                session.context_binding_allowed,
                source_app,
            )?;
            session.last_seen = Instant::now();
            let changed = agent_changed || source_changed;
            if changed {
                session.last_persisted = session.last_seen;
            }
            (session.clone(), changed)
        };
        if session.initialized && changed {
            self.persist(&session).await?;
        }
        Ok(session)
    }

    pub async fn mark_initialized(&self, id: &str) -> Result<(), SessionError> {
        let session = {
            let mut state = self
                .inner
                .state
                .lock()
                .map_err(|_| SessionError::Poisoned)?;
            let session = state.sessions.get_mut(id).ok_or(SessionError::NotFound)?;
            session.initialized = true;
            session
                .initialized_at_unix_ms
                .get_or_insert_with(now_unix_ms);
            session.last_seen = Instant::now();
            session.last_persisted = session.last_seen;
            session.touch_pending = false;
            session.clone()
        };
        self.persist(&session).await?;
        Ok(())
    }

    pub async fn remove(&self, id: &str, principal_id: &str) -> Result<(), SessionError> {
        {
            let mut state = self
                .inner
                .state
                .lock()
                .map_err(|_| SessionError::Poisoned)?;
            let session = state.sessions.get(id).ok_or(SessionError::NotFound)?;
            if session.context.principal_id != principal_id {
                return Err(SessionError::PrincipalChanged);
            }
            state.sessions.remove(id);
            self.inner
                .metrics
                .observe_session_removal(SessionRemovalCause::ExplicitDelete, 1);
        }
        if let Some(store) = &self.inner.store {
            store
                .delete_session_capsule(id)
                .await
                .map_err(|_| SessionError::CapsuleStore)?;
        }
        Ok(())
    }

    pub(super) fn len(&self) -> Result<usize, SessionError> {
        self.snapshot().map(SessionRegistrySnapshot::total)
    }

    pub(super) fn snapshot(&self) -> Result<SessionRegistrySnapshot, SessionError> {
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| SessionError::Poisoned)?;
        self.prune_locked(&mut state, Instant::now());
        let mut snapshot = SessionRegistrySnapshot::default();
        for session in state.sessions.values() {
            if session.initialized {
                snapshot.initialized += 1;
            } else {
                snapshot.uninitialized += 1;
            }
        }
        Ok(snapshot)
    }

    fn prune_locked(&self, state: &mut RegistryState, now: Instant) {
        let mut uninitialized = 0;
        let mut initialized = 0;
        state.sessions.retain(|_, session| {
            if now.duration_since(session.last_seen) <= self.inner.ttl {
                return true;
            }
            if session.initialized {
                // Durable capsules can restore idle sessions after reauthorization.
                // Keeping every initialized resident forever exhausts capacity.
                if self.inner.store.is_none() {
                    return true;
                }
                initialized += 1;
            } else {
                uninitialized += 1;
            }
            false
        });
        self.inner
            .metrics
            .observe_session_removal(SessionRemovalCause::UninitializedTtl, uninitialized);
        self.inner
            .metrics
            .observe_session_removal(SessionRemovalCause::InitializedIdle, initialized);
    }

    fn schedule_touch(&self, plan: TouchPlan) {
        let request = match plan {
            TouchPlan::None => return,
            TouchPlan::Coalesced => {
                self.inner.metrics.observe_session_capsule(
                    SessionCapsuleOperation::Touch,
                    SessionCapsuleOutcome::Coalesced,
                    None,
                );
                return;
            }
            TouchPlan::Enqueue(request) => request,
        };
        self.inner.metrics.reserve_session_touch();
        let result = self
            .inner
            .touch_tx
            .as_ref()
            .expect("touch plans require a touch worker")
            .try_send(request);
        match result {
            Ok(()) => self.inner.metrics.session_touch_queued(),
            Err(error) => {
                let outcome = match &error {
                    mpsc::error::TrySendError::Full(_) => SessionCapsuleOutcome::QueueFull,
                    mpsc::error::TrySendError::Closed(_) => SessionCapsuleOutcome::WorkerClosed,
                };
                let request = error.into_inner();
                if let Ok(mut state) = self.inner.state.lock() {
                    if let Some(session) = state.sessions.get_mut(&request.session_id) {
                        session.touch_pending = false;
                    }
                }
                self.inner.metrics.reject_session_touch(outcome);
            }
        }
    }

    async fn persist(&self, session: &Session) -> Result<(), SessionError> {
        let Some(store) = &self.inner.store else {
            return Ok(());
        };
        let capsule = capsule_from_session(session)?;
        if store
            .save_session_capsule(capsule, self.inner.capacity)
            .await
            .is_err()
        {
            let mut state = self
                .inner
                .state
                .lock()
                .map_err(|_| SessionError::Poisoned)?;
            state.sessions.remove(&session.id);
            return Err(SessionError::CapsuleStore);
        }
        Ok(())
    }
}

impl Drop for SessionRegistryInner {
    fn drop(&mut self) {
        if let Ok(task) = self.touch_task.get_mut() {
            if let Some(task) = task.take() {
                task.abort();
            }
        }
    }
}

async fn run_touch_worker(
    registry: Weak<SessionRegistryInner>,
    store: WeakStore,
    mut requests: mpsc::Receiver<TouchRequest>,
) {
    // Periodic last-seen writes are advisory. One owned worker coalesces them
    // off the request path; handshake and context-binding writes stay strict.
    while let Some(request) = requests.recv().await {
        let Some(inner) = registry.upgrade() else {
            break;
        };
        let metrics = inner.metrics.clone();
        drop(inner);

        let started = Instant::now();
        let outcome = match store.upgrade() {
            Some(store) => match store
                .touch_session_capsule(request.session_id.clone(), request.updated_at_unix_ms)
                .await
            {
                Ok(true) => SessionCapsuleOutcome::Success,
                Ok(false) => SessionCapsuleOutcome::NotFound,
                Err(_) => SessionCapsuleOutcome::Error,
            },
            None => SessionCapsuleOutcome::Error,
        };

        if let Some(inner) = registry.upgrade() {
            if let Ok(mut state) = inner.state.lock() {
                if let Some(session) = state.sessions.get_mut(&request.session_id) {
                    session.touch_pending = false;
                    if outcome == SessionCapsuleOutcome::Success {
                        session.last_persisted = session.last_persisted.max(request.persisted_at);
                    }
                }
            }
        }
        metrics.session_touch_finished(outcome, started.elapsed());
    }
}

fn capsule_from_session(session: &Session) -> Result<StoredSessionCapsule, SessionError> {
    let initialized_at_unix_ms = session
        .initialized_at_unix_ms
        .ok_or(SessionError::CapsuleStore)?;
    Ok(StoredSessionCapsule {
        session_id: session.id.clone(),
        protocol_version: session.protocol_version.clone(),
        principal_id: session.context.principal_id.clone(),
        space_id: session.context.space_id.clone(),
        agent_id: session.context.agent_id.clone(),
        source_app: session.context.source_app.clone(),
        context_binding_allowed: session.context_binding_allowed,
        agent_id_bound: session.agent_id_bound,
        source_app_bound: session.source_app_bound,
        initialized_at_unix_ms,
        updated_at_unix_ms: now_unix_ms(),
    })
}

fn session_from_capsule(capsule: StoredSessionCapsule) -> Result<Session, SessionError> {
    if capsule.session_id.is_empty()
        || capsule.protocol_version.is_empty()
        || capsule.principal_id.is_empty()
        || capsule.space_id.is_empty()
        || capsule.agent_id.is_empty()
        || capsule.source_app.is_empty()
    {
        return Err(SessionError::CapsuleStore);
    }
    Ok(Session {
        id: capsule.session_id,
        protocol_version: capsule.protocol_version,
        context: ToolContext {
            principal_id: capsule.principal_id,
            space_id: capsule.space_id,
            agent_id: capsule.agent_id,
            source_app: capsule.source_app,
            request_id: None,
        },
        initialized: true,
        context_binding_allowed: capsule.context_binding_allowed,
        agent_id_bound: capsule.agent_id_bound,
        source_app_bound: capsule.source_app_bound,
        initialized_at_unix_ms: Some(capsule.initialized_at_unix_ms),
        last_seen: Instant::now(),
        last_persisted: Instant::now(),
        touch_pending: false,
    })
}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or_default()
}

fn bind_field(
    current: &mut String,
    bound: &mut bool,
    binding_allowed: bool,
    requested: Option<&str>,
) -> Result<bool, SessionError> {
    let Some(requested) = requested else {
        return Ok(false);
    };
    if requested.trim().is_empty() || requested.len() > 200 {
        return Err(SessionError::ContextChanged);
    }
    if *bound || !binding_allowed {
        if current != requested {
            return Err(SessionError::ContextChanged);
        }
        Ok(false)
    } else {
        *current = requested.to_owned();
        *bound = true;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    use rusqlite::Connection;
    use tempfile::tempdir;
    use tokio::time::timeout;

    use super::*;

    #[tokio::test]
    async fn durable_idle_sessions_release_capacity_and_reauthorize_capsules() {
        let temp = tempdir().unwrap();
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let store = Store::open(temp.path()).unwrap();
        // Persistence and runner scheduling must not expire sessions before
        // the capacity assertion. Advance last_seen explicitly for expiry.
        let idle_ttl = Duration::from_secs(60 * 60);
        let registry = SessionRegistry::new(
            idle_ttl,
            2,
            Some(store.clone()),
            Metrics::new(std::iter::empty()),
        );
        let context = ToolContext {
            principal_id: "local".to_string(),
            space_id: "default".to_string(),
            agent_id: "agent".to_string(),
            source_app: "test".to_string(),
            request_id: None,
        };
        let first = registry
            .create("2025-06-18".to_string(), context.clone(), false)
            .unwrap();
        registry.mark_initialized(&first.id).await.unwrap();
        let second = registry
            .create("2025-06-18".to_string(), context.clone(), false)
            .unwrap();
        registry.mark_initialized(&second.id).await.unwrap();
        assert!(matches!(
            registry.create("2025-06-18".to_string(), context.clone(), false),
            Err(SessionError::Capacity)
        ));

        {
            let mut state = registry.inner.state.lock().unwrap();
            for session in state.sessions.values_mut() {
                session.last_seen = Instant::now() - idle_ttl - Duration::from_secs(1);
            }
        }
        assert_eq!(
            registry.len().unwrap(),
            0,
            "idle durable sessions permanently consumed the resident capacity"
        );
        assert!(store
            .load_session_capsule(&first.id)
            .await
            .unwrap()
            .is_some());
        assert!(matches!(
            registry
                .get(&first.id, "other", |_| true, None, true, false)
                .await,
            Err(SessionError::PrincipalChanged)
        ));
        assert!(matches!(
            registry
                .get(&first.id, "local", |_| false, None, true, false)
                .await,
            Err(SessionError::ContextUnauthorized)
        ));
        assert!(matches!(
            registry
                .get(&first.id, "local", |_| true, Some("wrong"), true, false)
                .await,
            Err(SessionError::ProtocolChanged)
        ));
        assert_eq!(registry.len().unwrap(), 0);

        let replacement = registry
            .create("2025-06-18".to_string(), context, false)
            .unwrap();
        let restored = registry
            .get(
                &first.id,
                "local",
                |space| space == "default",
                Some("2025-06-18"),
                true,
                false,
            )
            .await
            .unwrap();
        assert_eq!(restored.id, first.id);
        assert_eq!(restored.context.agent_id, "agent");
        assert_eq!(registry.len().unwrap(), 2);
        assert!(matches!(
            registry
                .get(&second.id, "local", |_| true, None, true, false)
                .await,
            Err(SessionError::Capacity)
        ));
        registry.remove(&replacement.id, "local").await.unwrap();
        assert!(registry
            .get(&second.id, "local", |_| true, None, true, false)
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn due_capsule_touch_does_not_block_lookup_when_store_is_saturated() {
        let temp = tempdir().unwrap();
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let store = Store::open(temp.path()).unwrap();
        let registry = SessionRegistry::new_with_touch_interval(
            Duration::from_secs(60),
            8,
            Some(store.clone()),
            Metrics::new(std::iter::empty()),
            Duration::from_millis(1),
        );
        let session = registry
            .create(
                "2025-06-18".to_string(),
                ToolContext {
                    principal_id: "local".to_string(),
                    space_id: "default".to_string(),
                    agent_id: "agent".to_string(),
                    source_app: "test".to_string(),
                    request_id: None,
                },
                false,
            )
            .unwrap();
        registry.mark_initialized(&session.id).await.unwrap();
        let previous_updated_at = store
            .load_session_capsule(&session.id)
            .await
            .unwrap()
            .unwrap()
            .updated_at_unix_ms;
        tokio::time::sleep(Duration::from_millis(5)).await;
        let permits = store.hold_blocking_capacity().await;

        for _ in 0..2 {
            let lookup = timeout(
                Duration::from_millis(25),
                registry.get(
                    &session.id,
                    "local",
                    |space| space == "default",
                    Some("2025-06-18"),
                    true,
                    false,
                ),
            )
            .await
            .expect("periodic capsule touch blocked the request path");
            assert!(lookup.is_ok());
        }

        drop(permits);
        timeout(Duration::from_secs(1), async {
            loop {
                let capsule = store
                    .load_session_capsule(&session.id)
                    .await
                    .unwrap()
                    .unwrap();
                if capsule.updated_at_unix_ms > previous_updated_at {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("queued capsule touch did not persist after contention cleared");
        assert!(
            !registry
                .inner
                .state
                .lock()
                .unwrap()
                .sessions
                .get(&session.id)
                .unwrap()
                .touch_pending
        );
        assert_eq!(registry.inner.metrics.session_touch_pending_for_test(), 0);
    }

    #[tokio::test]
    async fn failed_periodic_touch_keeps_initialized_session_for_retry() {
        let temp = tempdir().unwrap();
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let store = Store::open(temp.path()).unwrap();
        let registry = SessionRegistry::new_with_touch_interval(
            Duration::from_secs(60),
            8,
            Some(store.clone()),
            Metrics::new(std::iter::empty()),
            Duration::from_millis(1),
        );
        let session = registry
            .create(
                "2025-06-18".to_string(),
                ToolContext {
                    principal_id: "local".to_string(),
                    space_id: "default".to_string(),
                    agent_id: "agent".to_string(),
                    source_app: "test".to_string(),
                    request_id: None,
                },
                false,
            )
            .unwrap();
        registry.mark_initialized(&session.id).await.unwrap();
        Connection::open(store.database_path())
            .unwrap()
            .execute("DROP TABLE mcp_session_capsules", [])
            .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;

        for _ in 0..2 {
            assert!(registry
                .get(
                    &session.id,
                    "local",
                    |space| space == "default",
                    Some("2025-06-18"),
                    true,
                    false,
                )
                .await
                .is_ok());
            timeout(Duration::from_secs(1), async {
                loop {
                    let pending = registry
                        .inner
                        .state
                        .lock()
                        .unwrap()
                        .sessions
                        .get(&session.id)
                        .unwrap()
                        .touch_pending;
                    if !pending {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("failed touch did not release the retry state");
        }
        assert_eq!(registry.len().unwrap(), 1);
        assert_eq!(registry.inner.metrics.session_touch_pending_for_test(), 0);
    }
}
