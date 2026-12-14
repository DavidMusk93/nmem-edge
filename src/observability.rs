use crate::mcp::{ExecutionTrace, ToolExecution};
use std::collections::BTreeMap;
use std::fmt::Write;
use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::sync::compatibility::{CompatibilityState, DirectionCompatibility};
use crate::sync::progress::{EventStreamState, SyncExportState, SyncPhase, SyncRuntimeSnapshot};

const LATENCY_BUCKETS_SECONDS: [f64; 12] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];
pub(crate) const RECONCILIATION_STATES: [&str; 16] = [
    "planned",
    "effect_intent",
    "recovering",
    "intent_persisted",
    "effect_observed",
    "awaiting_snapshot",
    "checkpointed",
    "observed_once",
    "pending",
    "idle",
    "remote_applied",
    "verified",
    "conflict",
    "push_blocked",
    "cancelled",
    "unknown",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ToolOutcome {
    Success,
    Error,
    Timeout,
    Cancelled,
}

impl ToolOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Error => "error",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum McpMethod {
    Initialize,
    Initialized,
    ToolsList,
    ToolsCall,
    Other,
}

impl McpMethod {
    const ALL: [Self; 5] = [
        Self::Initialize,
        Self::Initialized,
        Self::ToolsList,
        Self::ToolsCall,
        Self::Other,
    ];

    fn from_method(method: &str) -> Self {
        match method {
            "initialize" => Self::Initialize,
            "notifications/initialized" => Self::Initialized,
            "tools/list" => Self::ToolsList,
            "tools/call" => Self::ToolsCall,
            _ => Self::Other,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Initialize => "initialize",
            Self::Initialized => "notifications_initialized",
            Self::ToolsList => "tools_list",
            Self::ToolsCall => "tools_call",
            Self::Other => "other",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum McpHttpStatus {
    Status200,
    Status202,
    Status204,
    Status400,
    Status401,
    Status403,
    Status404,
    Status406,
    Status409,
    Status413,
    Status415,
    Status429,
    Status500,
    Status504,
    Other,
}

impl McpHttpStatus {
    const ALL: [Self; 15] = [
        Self::Status200,
        Self::Status202,
        Self::Status204,
        Self::Status400,
        Self::Status401,
        Self::Status403,
        Self::Status404,
        Self::Status406,
        Self::Status409,
        Self::Status413,
        Self::Status415,
        Self::Status429,
        Self::Status500,
        Self::Status504,
        Self::Other,
    ];

    fn from_u16(status: u16) -> Self {
        match status {
            200 => Self::Status200,
            202 => Self::Status202,
            204 => Self::Status204,
            400 => Self::Status400,
            401 => Self::Status401,
            403 => Self::Status403,
            404 => Self::Status404,
            406 => Self::Status406,
            409 => Self::Status409,
            413 => Self::Status413,
            415 => Self::Status415,
            429 => Self::Status429,
            500 => Self::Status500,
            504 => Self::Status504,
            _ => Self::Other,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Status200 => "200",
            Self::Status202 => "202",
            Self::Status204 => "204",
            Self::Status400 => "400",
            Self::Status401 => "401",
            Self::Status403 => "403",
            Self::Status404 => "404",
            Self::Status406 => "406",
            Self::Status409 => "409",
            Self::Status413 => "413",
            Self::Status415 => "415",
            Self::Status429 => "429",
            Self::Status500 => "500",
            Self::Status504 => "504",
            Self::Other => "other",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum McpSessionErrorKind {
    Capacity,
    NotFound,
    PrincipalChanged,
    ContextUnauthorized,
    ContextChanged,
    NotInitialized,
    ProtocolChanged,
    Poisoned,
    CapsuleStore,
}

impl McpSessionErrorKind {
    const ALL: [Self; 9] = [
        Self::Capacity,
        Self::NotFound,
        Self::PrincipalChanged,
        Self::ContextUnauthorized,
        Self::ContextChanged,
        Self::NotInitialized,
        Self::ProtocolChanged,
        Self::Poisoned,
        Self::CapsuleStore,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Capacity => "capacity",
            Self::NotFound => "not_found",
            Self::PrincipalChanged => "principal_changed",
            Self::ContextUnauthorized => "context_unauthorized",
            Self::ContextChanged => "context_changed",
            Self::NotInitialized => "not_initialized",
            Self::ProtocolChanged => "protocol_changed",
            Self::Poisoned => "poisoned",
            Self::CapsuleStore => "capsule_store",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum StatusProbe {
    Sessions,
    Store,
}

impl StatusProbe {
    const ALL: [Self; 2] = [Self::Sessions, Self::Store];

    fn as_str(self) -> &'static str {
        match self {
            Self::Sessions => "sessions",
            Self::Store => "store",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum StatusProbeOutcome {
    Success,
    Error,
    Timeout,
    Disabled,
}

impl StatusProbeOutcome {
    const ALL: [Self; 4] = [Self::Success, Self::Error, Self::Timeout, Self::Disabled];

    fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Error => "error",
            Self::Timeout => "timeout",
            Self::Disabled => "disabled",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum SessionRemovalCause {
    UninitializedTtl,
    InitializedIdle,
    ExplicitDelete,
}

impl SessionRemovalCause {
    const ALL: [Self; 3] = [
        Self::UninitializedTtl,
        Self::InitializedIdle,
        Self::ExplicitDelete,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::UninitializedTtl => "uninitialized_ttl",
            Self::InitializedIdle => "initialized_idle",
            Self::ExplicitDelete => "explicit_delete",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum SessionCapsuleOperation {
    Restore,
    Touch,
}

impl SessionCapsuleOperation {
    const ALL: [Self; 2] = [Self::Restore, Self::Touch];

    fn as_str(self) -> &'static str {
        match self {
            Self::Restore => "restore",
            Self::Touch => "touch",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum SessionCapsuleOutcome {
    Success,
    Error,
    NotFound,
    Queued,
    Coalesced,
    QueueFull,
    WorkerClosed,
}

impl SessionCapsuleOutcome {
    const ALL: [Self; 7] = [
        Self::Success,
        Self::Error,
        Self::NotFound,
        Self::Queued,
        Self::Coalesced,
        Self::QueueFull,
        Self::WorkerClosed,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Error => "error",
            Self::NotFound => "not_found",
            Self::Queued => "queued",
            Self::Coalesced => "coalesced",
            Self::QueueFull => "queue_full",
            Self::WorkerClosed => "worker_closed",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum StorePhase {
    MemorySearch,
    ReadObject,
    LocalCommit,
    BlockingQueue,
    BlockingExecution,
}

impl StorePhase {
    const ALL: [Self; 5] = [
        Self::MemorySearch,
        Self::ReadObject,
        Self::LocalCommit,
        Self::BlockingQueue,
        Self::BlockingExecution,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::MemorySearch => "memory_search",
            Self::ReadObject => "read_object",
            Self::LocalCommit => "local_commit",
            Self::BlockingQueue => "blocking_queue",
            Self::BlockingExecution => "blocking_execution",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransportStatus {
    Disabled,
    Unknown,
    Healthy,
    Degraded,
    Down,
}

impl TransportStatus {
    const ALL: [Self; 5] = [
        Self::Disabled,
        Self::Unknown,
        Self::Healthy,
        Self::Degraded,
        Self::Down,
    ];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Unknown => "unknown",
            Self::Healthy => "healthy",
            Self::Degraded => "degraded",
            Self::Down => "down",
        }
    }
}

#[derive(Debug, Default)]
struct Histogram {
    buckets: [AtomicU64; LATENCY_BUCKETS_SECONDS.len()],
    count: AtomicU64,
    sum_micros: AtomicU64,
    max_micros: AtomicU64,
}

impl Histogram {
    fn observe(&self, duration: Duration) {
        let micros = duration.as_micros().min(u64::MAX as u128) as u64;
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_micros.fetch_add(micros, Ordering::Relaxed);
        self.max_micros.fetch_max(micros, Ordering::Relaxed);
        for (index, upper) in LATENCY_BUCKETS_SECONDS.iter().enumerate() {
            if duration.as_secs_f64() <= *upper {
                self.buckets[index].fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn render(&self, output: &mut String, metric: &str, labels: &str) {
        for (index, upper) in LATENCY_BUCKETS_SECONDS.iter().enumerate() {
            let _ = writeln!(
                output,
                "{metric}_bucket{{{labels},le=\"{upper}\"}} {}",
                self.buckets[index].load(Ordering::Relaxed)
            );
        }
        let count = self.count.load(Ordering::Relaxed);
        let _ = writeln!(output, "{metric}_bucket{{{labels},le=\"+Inf\"}} {count}");
        let _ = writeln!(
            output,
            "{metric}_sum{{{labels}}} {:.6}",
            self.sum_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0
        );
        let _ = writeln!(output, "{metric}_count{{{labels}}} {count}");
        let _ = writeln!(
            output,
            "{metric}_max{{{labels}}} {:.6}",
            self.max_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0
        );
    }
}

#[derive(Debug, Default)]
struct ToolMetrics {
    success: AtomicU64,
    error: AtomicU64,
    timeout: AtomicU64,
    cancelled: AtomicU64,
    in_flight: AtomicU64,
    duration: Histogram,
}

#[derive(Debug, Default)]
struct PhaseMetrics {
    success: Histogram,
    error: Histogram,
}

#[derive(Debug)]
struct SessionMetrics {
    events: BTreeMap<(SessionCapsuleOperation, SessionCapsuleOutcome), AtomicU64>,
    durations: BTreeMap<SessionCapsuleOperation, PhaseMetrics>,
    removals: BTreeMap<SessionRemovalCause, AtomicU64>,
    touch_pending: AtomicU64,
}

impl Default for SessionMetrics {
    fn default() -> Self {
        let events = SessionCapsuleOperation::ALL
            .into_iter()
            .flat_map(|operation| {
                SessionCapsuleOutcome::ALL
                    .into_iter()
                    .map(move |outcome| ((operation, outcome), AtomicU64::new(0)))
            })
            .collect();
        let durations = SessionCapsuleOperation::ALL
            .into_iter()
            .map(|operation| (operation, PhaseMetrics::default()))
            .collect();
        let removals = SessionRemovalCause::ALL
            .into_iter()
            .map(|cause| (cause, AtomicU64::new(0)))
            .collect();
        Self {
            events,
            durations,
            removals,
            touch_pending: AtomicU64::new(0),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct StorePhaseMetrics {
    phases: Arc<BTreeMap<StorePhase, PhaseMetrics>>,
}

impl Default for StorePhaseMetrics {
    fn default() -> Self {
        Self {
            phases: Arc::new(
                StorePhase::ALL
                    .into_iter()
                    .map(|phase| (phase, PhaseMetrics::default()))
                    .collect(),
            ),
        }
    }
}

impl StorePhaseMetrics {
    pub(crate) fn observe(&self, phase: StorePhase, succeeded: bool, duration: Duration) {
        let Some(metrics) = self.phases.get(&phase) else {
            return;
        };
        if succeeded {
            &metrics.success
        } else {
            &metrics.error
        }
        .observe(duration);
    }

    fn render(&self, output: &mut String) {
        output.push_str(
            "# HELP nmem_edge_store_phase_duration_seconds Latency of bounded local store phases.\n\
             # TYPE nmem_edge_store_phase_duration_seconds histogram\n\
             # HELP nmem_edge_store_phase_duration_seconds_max Maximum observed local store phase latency.\n\
             # TYPE nmem_edge_store_phase_duration_seconds_max gauge\n",
        );
        for (phase, metrics) in self.phases.iter() {
            for (outcome, histogram) in [("success", &metrics.success), ("error", &metrics.error)] {
                histogram.render(
                    output,
                    "nmem_edge_store_phase_duration_seconds",
                    &format!("phase=\"{}\",outcome=\"{outcome}\"", phase.as_str()),
                );
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Metrics {
    tools: Arc<BTreeMap<String, ToolMetrics>>,
    executions: Arc<BTreeMap<String, BTreeMap<ToolExecution, ToolMetrics>>>,
    requests: Arc<BTreeMap<McpMethod, ToolMetrics>>,
    http_responses: Arc<BTreeMap<(McpMethod, McpHttpStatus), AtomicU64>>,
    session_errors: Arc<BTreeMap<(McpMethod, McpSessionErrorKind, McpHttpStatus), AtomicU64>>,
    status_probes: Arc<BTreeMap<(StatusProbe, StatusProbeOutcome), AtomicU64>>,
    sessions: Arc<SessionMetrics>,
}

pub(crate) struct ToolCallObservation<'a> {
    metrics: Option<&'a ToolMetrics>,
    executions: Option<&'a BTreeMap<ToolExecution, ToolMetrics>>,
    trace: ExecutionTrace,
    started: Instant,
    finished: bool,
}

impl ToolCallObservation<'_> {
    pub(crate) fn finish(mut self, outcome: ToolOutcome) {
        if let Some(metrics) = self.metrics {
            observe_tool(metrics, outcome, self.started.elapsed());
            metrics.in_flight.fetch_sub(1, Ordering::Relaxed);
        }
        if let Some(metrics) = self
            .executions
            .and_then(|metrics| metrics.get(&self.trace.source()))
        {
            observe_tool(metrics, outcome, self.started.elapsed());
        }
        self.finished = true;
    }
}

pub(crate) struct McpRequestObservation<'a> {
    metrics: &'a ToolMetrics,
    started: Instant,
    finished: bool,
}

impl McpRequestObservation<'_> {
    pub(crate) fn finish(mut self, outcome: ToolOutcome) {
        observe_tool(self.metrics, outcome, self.started.elapsed());
        self.metrics.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.finished = true;
    }
}

impl Drop for McpRequestObservation<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        observe_tool(self.metrics, ToolOutcome::Cancelled, self.started.elapsed());
        self.metrics.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Drop for ToolCallObservation<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Some(metrics) = self.metrics {
            observe_tool(metrics, ToolOutcome::Cancelled, self.started.elapsed());
            if let Some(metrics) = self
                .executions
                .and_then(|metrics| metrics.get(&self.trace.source()))
            {
                observe_tool(metrics, ToolOutcome::Cancelled, self.started.elapsed());
            }
            metrics.in_flight.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ServiceMetrics {
    pub local_available: bool,
    pub store_available: bool,
    pub ready: bool,
    pub mcp_sessions_initialized: u64,
    pub mcp_sessions_uninitialized: u64,
    pub provider_configured: bool,
    pub remote_writes_enabled: bool,
    pub remote_convergence_applicable: bool,
    pub tailscale: TransportStatus,
    pub cloudflare: TransportStatus,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct StoreMetrics {
    pub objects: u64,
    pub outbox_pending: u64,
    pub outbox_oldest_age_ms: u64,
    pub unresolved_conflicts: u64,
    pub tombstones: u64,
    pub store_generation: u64,
    pub index_generation: u64,
    pub index_missing_objects: u64,
    pub index_stale_entries: u64,
    pub remote_converged_generation: u64,
    pub remote_converged_at_unix_ms: i64,
    pub replica_initialized: bool,
    pub integrity_verified: bool,
    pub database_bytes: u64,
    pub wal_bytes: u64,
    pub freelist_bytes: u64,
    pub retained_snapshots: u64,
    pub retained_decisions: u64,
    pub retained_attempts: u64,
    pub reconciliation_runs: [u64; RECONCILIATION_STATES.len()],
}

impl Metrics {
    pub(crate) fn new(tool_names: impl IntoIterator<Item = String>) -> Self {
        let tool_names: Vec<String> = tool_names.into_iter().collect();
        Self {
            executions: Arc::new(
                tool_names
                    .iter()
                    .cloned()
                    .map(|name| {
                        (
                            name,
                            ToolExecution::ALL
                                .into_iter()
                                .map(|source| (source, ToolMetrics::default()))
                                .collect(),
                        )
                    })
                    .collect(),
            ),
            tools: Arc::new(
                tool_names
                    .into_iter()
                    .map(|name| (name, ToolMetrics::default()))
                    .collect(),
            ),
            requests: Arc::new(
                McpMethod::ALL
                    .into_iter()
                    .map(|method| (method, ToolMetrics::default()))
                    .collect(),
            ),
            http_responses: Arc::new(
                McpMethod::ALL
                    .into_iter()
                    .flat_map(|method| {
                        McpHttpStatus::ALL
                            .into_iter()
                            .map(move |status| ((method, status), AtomicU64::new(0)))
                    })
                    .collect(),
            ),
            session_errors: Arc::new(
                McpMethod::ALL
                    .into_iter()
                    .flat_map(|method| {
                        McpSessionErrorKind::ALL
                            .into_iter()
                            .flat_map(move |reason| {
                                McpHttpStatus::ALL.into_iter().map(move |status| {
                                    ((method, reason, status), AtomicU64::new(0))
                                })
                            })
                    })
                    .collect(),
            ),
            status_probes: Arc::new(
                StatusProbe::ALL
                    .into_iter()
                    .flat_map(|probe| {
                        StatusProbeOutcome::ALL
                            .into_iter()
                            .map(move |outcome| ((probe, outcome), AtomicU64::new(0)))
                    })
                    .collect(),
            ),
            sessions: Arc::new(SessionMetrics::default()),
        }
    }

    pub(crate) fn start_tool_traced<'a>(
        &'a self,
        tool: &str,
        trace: ExecutionTrace,
    ) -> ToolCallObservation<'a> {
        let metrics = self.tools.get(tool);
        if let Some(metrics) = metrics {
            metrics.in_flight.fetch_add(1, Ordering::Relaxed);
        }
        ToolCallObservation {
            metrics,
            executions: self.executions.get(tool),
            trace,
            started: Instant::now(),
            finished: false,
        }
    }

    pub(crate) fn start_request(
        &self,
        method: &str,
        started: Instant,
    ) -> McpRequestObservation<'_> {
        let metrics = self
            .requests
            .get(&McpMethod::from_method(method))
            .expect("all bounded MCP methods have metrics");
        metrics.in_flight.fetch_add(1, Ordering::Relaxed);
        McpRequestObservation {
            metrics,
            started,
            finished: false,
        }
    }

    pub(crate) fn observe_mcp_http_response(&self, method: &str, status: u16) {
        let key = (
            McpMethod::from_method(method),
            McpHttpStatus::from_u16(status),
        );
        if let Some(counter) = self.http_responses.get(&key) {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn observe_mcp_session_error(
        &self,
        method: &str,
        reason: McpSessionErrorKind,
        status: u16,
    ) {
        let key = (
            McpMethod::from_method(method),
            reason,
            McpHttpStatus::from_u16(status),
        );
        if let Some(counter) = self.session_errors.get(&key) {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn observe_status_probe(&self, probe: StatusProbe, outcome: StatusProbeOutcome) {
        if let Some(counter) = self.status_probes.get(&(probe, outcome)) {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn observe_session_capsule(
        &self,
        operation: SessionCapsuleOperation,
        outcome: SessionCapsuleOutcome,
        duration: Option<Duration>,
    ) {
        if let Some(counter) = self.sessions.events.get(&(operation, outcome)) {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(duration) = duration {
            let Some(metrics) = self.sessions.durations.get(&operation) else {
                return;
            };
            let succeeded = outcome == SessionCapsuleOutcome::Success;
            if succeeded {
                &metrics.success
            } else {
                &metrics.error
            }
            .observe(duration);
        }
    }

    pub(crate) fn observe_session_removal(&self, cause: SessionRemovalCause, count: u64) {
        if count == 0 {
            return;
        }
        if let Some(counter) = self.sessions.removals.get(&cause) {
            counter.fetch_add(count, Ordering::Relaxed);
        }
    }

    pub(crate) fn reserve_session_touch(&self) {
        self.sessions.touch_pending.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn session_touch_queued(&self) {
        self.observe_session_capsule(
            SessionCapsuleOperation::Touch,
            SessionCapsuleOutcome::Queued,
            None,
        );
    }

    pub(crate) fn reject_session_touch(&self, outcome: SessionCapsuleOutcome) {
        self.release_session_touch();
        self.observe_session_capsule(SessionCapsuleOperation::Touch, outcome, None);
    }

    pub(crate) fn session_touch_finished(
        &self,
        outcome: SessionCapsuleOutcome,
        duration: Duration,
    ) {
        self.release_session_touch();
        self.observe_session_capsule(SessionCapsuleOperation::Touch, outcome, Some(duration));
    }

    fn release_session_touch(&self) {
        // `try_update` requires Rust 1.95; keep this alias while the crate's MSRV is 1.85.
        #[allow(deprecated)]
        let _ = self.sessions.touch_pending.fetch_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |value| value.checked_sub(1),
        );
    }

    #[cfg(test)]
    pub(crate) fn session_touch_pending_for_test(&self) -> u64 {
        self.sessions.touch_pending.load(Ordering::Relaxed)
    }

    pub(crate) fn render(
        &self,
        service: ServiceMetrics,
        store: Option<StoreMetrics>,
        phases: Option<&StorePhaseMetrics>,
        sync: &SyncRuntimeSnapshot,
    ) -> String {
        let mut output = String::from(
            "# HELP nmem_edge_build_info Build identity for the running nmem-edge process.\n\
             # TYPE nmem_edge_build_info gauge\n",
        );
        let _ = writeln!(
            output,
            "nmem_edge_build_info{{revision=\"{}\"}} 1",
            escape_label(crate::BUILD_REVISION)
        );
        if let Some(bytes) = process_resident_memory_bytes() {
            output.push_str(
                "# HELP nmem_edge_process_resident_memory_bytes Resident set size of the nmem-edge process.\n\
                 # TYPE nmem_edge_process_resident_memory_bytes gauge\n",
            );
            let _ = writeln!(output, "nmem_edge_process_resident_memory_bytes {bytes}");
        }
        if let Some(bytes) = process_peak_resident_memory_bytes() {
            output.push_str(
                "# HELP nmem_edge_process_peak_resident_memory_bytes Peak resident set size of the nmem-edge process.\n\
                 # TYPE nmem_edge_process_peak_resident_memory_bytes gauge\n",
            );
            let _ = writeln!(
                output,
                "nmem_edge_process_peak_resident_memory_bytes {bytes}"
            );
        }
        output.push_str(
            "# HELP nmem_edge_endpoint_available Current availability of bounded local endpoints.\n\
             # TYPE nmem_edge_endpoint_available gauge\n",
        );
        for (endpoint, available) in [
            ("healthz", true),
            ("metrics", true),
            ("mcp", service.local_available),
            ("readyz", service.ready),
        ] {
            let _ = writeln!(
                output,
                "nmem_edge_endpoint_available{{endpoint=\"{endpoint}\"}} {}",
                u8::from(available)
            );
        }
        output.push_str(
            "# HELP nmem_edge_status_probe_total Status endpoint dependency probes by bounded outcome.\n\
             # TYPE nmem_edge_status_probe_total counter\n",
        );
        for probe in StatusProbe::ALL {
            for outcome in StatusProbeOutcome::ALL {
                let value = self
                    .status_probes
                    .get(&(probe, outcome))
                    .map(|counter| counter.load(Ordering::Relaxed))
                    .unwrap_or_default();
                let _ = writeln!(
                    output,
                    "nmem_edge_status_probe_total{{probe=\"{}\",outcome=\"{}\"}} {value}",
                    probe.as_str(),
                    outcome.as_str()
                );
            }
        }
        output.push_str(
            "# HELP nmem_edge_provider_configured Whether the edge model provider is completely configured.\n\
             # TYPE nmem_edge_provider_configured gauge\n\
             # HELP nmem_edge_mcp_sessions_active Active MCP sessions by initialization state.\n\
             # TYPE nmem_edge_mcp_sessions_active gauge\n\
             # HELP nmem_edge_store_available Whether the local SQLite store answered the bounded status probe.\n\
             # TYPE nmem_edge_store_available gauge\n\
             # HELP nmem_edge_remote_writes_enabled Whether owner-authorized remote writes are enabled.\n\
             # TYPE nmem_edge_remote_writes_enabled gauge\n\
             # HELP nmem_edge_transport_state Current bounded state of each remote transport.\n\
             # TYPE nmem_edge_transport_state gauge\n",
        );
        let _ = writeln!(
            output,
            "nmem_edge_provider_configured {}",
            u8::from(service.provider_configured)
        );
        let _ = writeln!(
            output,
            "nmem_edge_mcp_sessions_active{{state=\"initialized\"}} {}",
            service.mcp_sessions_initialized
        );
        let _ = writeln!(
            output,
            "nmem_edge_mcp_sessions_active{{state=\"uninitialized\"}} {}",
            service.mcp_sessions_uninitialized
        );
        let _ = writeln!(
            output,
            "nmem_edge_store_available {}",
            u8::from(service.store_available)
        );
        let _ = writeln!(
            output,
            "nmem_edge_remote_writes_enabled {}",
            u8::from(service.remote_writes_enabled)
        );
        output.push_str(
            "# HELP nmem_edge_remote_convergence_applicable Whether store convergence generations describe this execution mode.\n\
             # TYPE nmem_edge_remote_convergence_applicable gauge\n",
        );
        let _ = writeln!(
            output,
            "nmem_edge_remote_convergence_applicable {}",
            u8::from(service.remote_convergence_applicable)
        );
        for (transport, current) in [
            ("tailscale", service.tailscale),
            ("cloudflare", service.cloudflare),
        ] {
            for state in TransportStatus::ALL {
                let _ = writeln!(
                    output,
                    "nmem_edge_transport_state{{transport=\"{transport}\",state=\"{}\"}} {}",
                    state.as_str(),
                    u8::from(state == current)
                );
            }
        }
        output.push_str(
            "# HELP nmem_edge_sync_phase Current synchronization pipeline phase.\n\
             # TYPE nmem_edge_sync_phase gauge\n\
             # HELP nmem_edge_sync_epochs_total Synchronization epochs by terminal outcome.\n\
             # TYPE nmem_edge_sync_epochs_total counter\n\
             # HELP nmem_edge_sync_stage_duration_seconds Synchronization stage time by terminal outcome.\n\
             # TYPE nmem_edge_sync_stage_duration_seconds counter\n\
             # HELP nmem_edge_sync_stage_transitions_total Synchronization stage transitions by terminal outcome.\n\
             # TYPE nmem_edge_sync_stage_transitions_total counter\n\
             # HELP nmem_edge_sync_batch_items Current synchronization batch item counts.\n\
             # TYPE nmem_edge_sync_batch_items gauge\n\
             # HELP nmem_edge_sync_triggers_total Synchronization epochs requested by trigger class.\n\
             # TYPE nmem_edge_sync_triggers_total counter\n\
             # HELP nmem_edge_sync_next_repair_timestamp_seconds Next anti-entropy repair deadline.\n\
             # TYPE nmem_edge_sync_next_repair_timestamp_seconds gauge\n\
             # HELP nmem_edge_sync_stalled_epochs Consecutive synchronization epochs that ended without verified progress.\n\
             # TYPE nmem_edge_sync_stalled_epochs gauge\n\
             # HELP nmem_edge_sync_export_state Current export request state.\n\
             # TYPE nmem_edge_sync_export_state gauge\n\
             # HELP nmem_edge_sync_export_attempts_total Synchronization export request outcomes.\n\
             # TYPE nmem_edge_sync_export_attempts_total counter\n\
             # HELP nmem_edge_sync_exports_total Synchronization exports by purpose and outcome.\n\
             # TYPE nmem_edge_sync_exports_total counter\n\
             # HELP nmem_edge_sync_event_stream_state Current remote event stream state.\n\
             # TYPE nmem_edge_sync_event_stream_state gauge\n\
             # HELP nmem_edge_sync_events_total Remote event hints by bounded outcome.\n\
             # TYPE nmem_edge_sync_events_total counter\n\
             # HELP nmem_edge_sync_event_stream_transitions_total Event stream connection transitions.\n\
             # TYPE nmem_edge_sync_event_stream_transitions_total counter\n\
             # HELP nmem_edge_sync_compatibility_state Current upstream compatibility classification.\n\
             # TYPE nmem_edge_sync_compatibility_state gauge\n\
             # HELP nmem_edge_sync_compatibility_checks_total Upstream compatibility checks by result.\n\
             # TYPE nmem_edge_sync_compatibility_checks_total counter\n\
             # HELP nmem_edge_sync_direction_state Current synchronization direction state.\n\
             # TYPE nmem_edge_sync_direction_state gauge\n\
             # HELP nmem_edge_sync_remote_effect_attempts_total Remote effects started and completed.\n\
             # TYPE nmem_edge_sync_remote_effect_attempts_total counter\n\
             # HELP nmem_edge_sync_remote_effects_total Remote effects by operation class and outcome.\n\
             # TYPE nmem_edge_sync_remote_effects_total counter\n\
             # HELP nmem_edge_sync_progress_timestamp_seconds Last pipeline progress timestamp.\n\
             # TYPE nmem_edge_sync_progress_timestamp_seconds gauge\n\
             # HELP nmem_edge_sync_export_bytes Most recent export size by representation.\n\
             # TYPE nmem_edge_sync_export_bytes gauge\n\
             # HELP nmem_edge_sync_snapshot_objects Objects in the most recent verified snapshot.\n\
             # TYPE nmem_edge_sync_snapshot_objects gauge\n\
             # HELP nmem_edge_sync_parse_duration_seconds Validation and parsing time for the most recent export.\n\
             # TYPE nmem_edge_sync_parse_duration_seconds gauge\n",
        );
        for phase in SyncPhase::ALL {
            let _ = writeln!(
                output,
                "nmem_edge_sync_phase{{phase=\"{}\"}} {}",
                phase.as_str(),
                u8::from(sync.phase == phase)
            );
        }
        for (outcome, value) in sync.epoch_counts.entries() {
            let _ = writeln!(
                output,
                "nmem_edge_sync_epochs_total{{outcome=\"{outcome}\"}} {value}"
            );
        }
        for duration in &sync.stage_durations {
            let _ = writeln!(
                output,
                "nmem_edge_sync_stage_duration_seconds{{stage=\"{}\",outcome=\"{}\"}} {:.3}",
                duration.stage.as_str(),
                duration.outcome,
                duration.total_ms as f64 / 1_000.0
            );
            let _ = writeln!(
                output,
                "nmem_edge_sync_stage_transitions_total{{stage=\"{}\",outcome=\"{}\"}} {}",
                duration.stage.as_str(),
                duration.outcome,
                duration.count
            );
        }
        for (state, value) in [
            ("selected", sync.batch_size as u64),
            ("in_flight", sync.in_flight as u64),
            ("backlog", sync.backlog_total),
            ("completed", sync.completed_total),
            ("conflict", sync.conflict_total),
        ] {
            let _ = writeln!(
                output,
                "nmem_edge_sync_batch_items{{state=\"{state}\"}} {value}"
            );
        }
        for (trigger, value) in sync.trigger_counts.entries() {
            let _ = writeln!(
                output,
                "nmem_edge_sync_triggers_total{{trigger=\"{trigger}\"}} {value}"
            );
        }
        let _ = writeln!(
            output,
            "nmem_edge_sync_next_repair_timestamp_seconds {:.3}",
            sync.next_repair_at_unix_ms.unwrap_or_default() as f64 / 1_000.0
        );
        let _ = writeln!(
            output,
            "nmem_edge_sync_stalled_epochs {}",
            sync.stalled_epochs
        );
        for state in SyncExportState::ALL {
            let _ = writeln!(
                output,
                "nmem_edge_sync_export_state{{state=\"{}\"}} {}",
                state.as_str(),
                u8::from(sync.export_state == state)
            );
        }
        for (outcome, value) in [
            ("attempted", sync.export_attempts_total),
            ("succeeded", sync.export_succeeded_total),
            ("failed", sync.export_failed_total),
        ] {
            let _ = writeln!(
                output,
                "nmem_edge_sync_export_attempts_total{{outcome=\"{outcome}\"}} {value}"
            );
        }
        for (purpose, outcome, value) in sync.export_counts.entries() {
            let _ = writeln!(
                output,
                "nmem_edge_sync_exports_total{{purpose=\"{purpose}\",outcome=\"{outcome}\"}} {value}"
            );
        }
        for state in EventStreamState::ALL {
            let _ = writeln!(
                output,
                "nmem_edge_sync_event_stream_state{{state=\"{}\"}} {}",
                state.as_str(),
                u8::from(sync.event_stream_state == state)
            );
        }
        for (outcome, value) in [
            ("accepted", sync.events_accepted_total),
            ("rejected", sync.events_rejected_total),
            ("suppressed", sync.events_suppressed_total),
        ] {
            let _ = writeln!(
                output,
                "nmem_edge_sync_events_total{{outcome=\"{outcome}\"}} {value}"
            );
        }
        for (transition, value) in [
            ("reconnect", sync.event_reconnect_total),
            ("disconnect", sync.event_disconnect_total),
        ] {
            let _ = writeln!(
                output,
                "nmem_edge_sync_event_stream_transitions_total{{transition=\"{transition}\"}} {value}"
            );
        }
        for state in CompatibilityState::ALL {
            let _ = writeln!(
                output,
                "nmem_edge_sync_compatibility_state{{state=\"{}\"}} {}",
                state.as_str(),
                u8::from(sync.compatibility_state == state)
            );
        }
        for (result, value) in sync.compatibility_counts.entries() {
            let _ = writeln!(
                output,
                "nmem_edge_sync_compatibility_checks_total{{result=\"{result}\"}} {value}"
            );
        }
        for (direction, current) in [
            ("push", sync.push_compatibility),
            ("pull", sync.pull_compatibility),
        ] {
            for state in DirectionCompatibility::ALL {
                let _ = writeln!(
                    output,
                    "nmem_edge_sync_direction_state{{direction=\"{direction}\",state=\"{}\"}} {}",
                    state.as_str(),
                    u8::from(current == state)
                );
            }
        }
        for (state, value) in [
            ("started", sync.effects_started),
            ("completed", sync.effects_completed),
        ] {
            let _ = writeln!(
                output,
                "nmem_edge_sync_remote_effect_attempts_total{{state=\"{state}\"}} {value}"
            );
        }
        for (operation_class, outcome, value) in sync.effect_counts.entries() {
            let _ = writeln!(
                output,
                "nmem_edge_sync_remote_effects_total{{operation_class=\"{operation_class}\",outcome=\"{outcome}\"}} {value}"
            );
        }
        let _ = writeln!(
            output,
            "nmem_edge_sync_progress_timestamp_seconds {:.3}",
            sync.last_progress_at_unix_ms as f64 / 1_000.0
        );
        for (kind, value) in [
            ("compressed", sync.last_export_compressed_bytes),
            ("uncompressed", sync.last_export_uncompressed_bytes),
        ] {
            let _ = writeln!(
                output,
                "nmem_edge_sync_export_bytes{{kind=\"{kind}\"}} {value}"
            );
        }
        let _ = writeln!(
            output,
            "nmem_edge_sync_snapshot_objects {}",
            sync.last_export_snapshot_objects
        );
        let _ = writeln!(
            output,
            "nmem_edge_sync_parse_duration_seconds {:.3}",
            sync.last_export_parse_duration_ms as f64 / 1_000.0
        );
        output.push_str(
            "# HELP nmem_edge_mcp_requests_total MCP protocol requests by bounded method and outcome.\n\
             # TYPE nmem_edge_mcp_requests_total counter\n\
             # HELP nmem_edge_mcp_http_responses_total MCP HTTP responses by bounded method and status.\n\
             # TYPE nmem_edge_mcp_http_responses_total counter\n\
             # HELP nmem_edge_mcp_session_errors_total MCP session errors by bounded method, reason, and HTTP status.\n\
             # TYPE nmem_edge_mcp_session_errors_total counter\n\
             # HELP nmem_edge_mcp_requests_in_flight MCP protocol requests currently executing.\n\
             # TYPE nmem_edge_mcp_requests_in_flight gauge\n\
             # HELP nmem_edge_mcp_request_duration_seconds MCP protocol handler latency by bounded method.\n\
             # TYPE nmem_edge_mcp_request_duration_seconds histogram\n\
             # HELP nmem_edge_mcp_request_duration_seconds_max Maximum observed MCP protocol handler latency.\n\
             # TYPE nmem_edge_mcp_request_duration_seconds_max gauge\n",
        );
        for (method, metrics) in self.requests.iter() {
            for (outcome, counter) in [
                (ToolOutcome::Success, &metrics.success),
                (ToolOutcome::Error, &metrics.error),
                (ToolOutcome::Timeout, &metrics.timeout),
                (ToolOutcome::Cancelled, &metrics.cancelled),
            ] {
                let _ = writeln!(
                    output,
                    "nmem_edge_mcp_requests_total{{method=\"{}\",outcome=\"{}\"}} {}",
                    method.as_str(),
                    outcome.as_str(),
                    counter.load(Ordering::Relaxed)
                );
            }
            for status in McpHttpStatus::ALL {
                let value = self
                    .http_responses
                    .get(&(*method, status))
                    .map(|counter| counter.load(Ordering::Relaxed))
                    .unwrap_or_default();
                let _ = writeln!(
                    output,
                    "nmem_edge_mcp_http_responses_total{{method=\"{}\",status=\"{}\"}} {value}",
                    method.as_str(),
                    status.as_str()
                );
            }
            for reason in McpSessionErrorKind::ALL {
                for status in McpHttpStatus::ALL {
                    let value = self
                        .session_errors
                        .get(&(*method, reason, status))
                        .map(|counter| counter.load(Ordering::Relaxed))
                        .unwrap_or_default();
                    let _ = writeln!(
                        output,
                        "nmem_edge_mcp_session_errors_total{{method=\"{}\",reason=\"{}\",status=\"{}\"}} {value}",
                        method.as_str(),
                        reason.as_str(),
                        status.as_str()
                    );
                }
            }
            let _ = writeln!(
                output,
                "nmem_edge_mcp_requests_in_flight{{method=\"{}\"}} {}",
                method.as_str(),
                metrics.in_flight.load(Ordering::Relaxed)
            );
            metrics.duration.render(
                &mut output,
                "nmem_edge_mcp_request_duration_seconds",
                &format!("method=\"{}\"", method.as_str()),
            );
        }
        output.push_str(
            "# HELP nmem_edge_session_capsule_operations_total Session capsule restore and touch outcomes.\n\
             # TYPE nmem_edge_session_capsule_operations_total counter\n\
             # HELP nmem_edge_session_capsule_duration_seconds Session capsule store latency.\n\
             # TYPE nmem_edge_session_capsule_duration_seconds histogram\n\
             # HELP nmem_edge_session_capsule_duration_seconds_max Maximum observed session capsule store latency.\n\
             # TYPE nmem_edge_session_capsule_duration_seconds_max gauge\n\
             # HELP nmem_edge_session_touch_pending Session capsule touches queued or executing.\n\
             # TYPE nmem_edge_session_touch_pending gauge\n\
             # HELP nmem_edge_mcp_session_removals_total MCP sessions removed from the live registry by cause.\n\
             # TYPE nmem_edge_mcp_session_removals_total counter\n",
        );
        for operation in SessionCapsuleOperation::ALL {
            for outcome in SessionCapsuleOutcome::ALL {
                let value = self
                    .sessions
                    .events
                    .get(&(operation, outcome))
                    .map(|counter| counter.load(Ordering::Relaxed))
                    .unwrap_or_default();
                let _ = writeln!(
                    output,
                    "nmem_edge_session_capsule_operations_total{{operation=\"{}\",outcome=\"{}\"}} {value}",
                    operation.as_str(),
                    outcome.as_str()
                );
            }
            if let Some(metrics) = self.sessions.durations.get(&operation) {
                for (outcome, histogram) in
                    [("success", &metrics.success), ("error", &metrics.error)]
                {
                    histogram.render(
                        &mut output,
                        "nmem_edge_session_capsule_duration_seconds",
                        &format!("operation=\"{}\",outcome=\"{outcome}\"", operation.as_str()),
                    );
                }
            }
        }
        let _ = writeln!(
            output,
            "nmem_edge_session_touch_pending {}",
            self.sessions.touch_pending.load(Ordering::Relaxed)
        );
        for cause in SessionRemovalCause::ALL {
            let value = self
                .sessions
                .removals
                .get(&cause)
                .map(|counter| counter.load(Ordering::Relaxed))
                .unwrap_or_default();
            let _ = writeln!(
                output,
                "nmem_edge_mcp_session_removals_total{{cause=\"{}\"}} {value}",
                cause.as_str()
            );
        }
        output.push_str(
            "# HELP nmem_edge_mcp_tool_calls_total MCP tool calls by bounded outcome.\n\
             # TYPE nmem_edge_mcp_tool_calls_total counter\n\
             # HELP nmem_edge_mcp_tool_in_flight MCP tool calls currently executing.\n\
             # TYPE nmem_edge_mcp_tool_in_flight gauge\n\
             # HELP nmem_edge_mcp_tool_duration_seconds MCP tool execution latency.\n\
             # TYPE nmem_edge_mcp_tool_duration_seconds histogram\n\
             # HELP nmem_edge_mcp_tool_duration_seconds_max Maximum observed MCP tool latency.\n\
             # TYPE nmem_edge_mcp_tool_duration_seconds_max gauge\n\
             # HELP nmem_edge_mcp_tool_schema_compatible Pinned schema compatibility by tool.\n\
             # TYPE nmem_edge_mcp_tool_schema_compatible gauge\n",
        );
        for (tool, metrics) in self.tools.iter() {
            let execution_metrics = &self.executions[tool];
            let tool = escape_label(tool);
            for (source, execution) in execution_metrics {
                let (source, fallback) = source.labels();
                for (outcome, counter) in [
                    (ToolOutcome::Success, &execution.success),
                    (ToolOutcome::Error, &execution.error),
                    (ToolOutcome::Timeout, &execution.timeout),
                    (ToolOutcome::Cancelled, &execution.cancelled),
                ] {
                    let _ = writeln!(
                    output,
                    "nmem_edge_mcp_tool_calls_total{{tool=\"{tool}\",outcome=\"{}\",execution_source=\"{source}\",fallback_mode=\"{fallback}\"}} {}",
                    outcome.as_str(),
                    counter.load(Ordering::Relaxed)
                );
                }
                execution.duration.render(
                &mut output,
                "nmem_edge_mcp_tool_duration_seconds",
                &format!("tool=\"{tool}\",execution_source=\"{source}\",fallback_mode=\"{fallback}\""),
            );
            }
            let _ = writeln!(
                output,
                "nmem_edge_mcp_tool_in_flight{{tool=\"{tool}\"}} {}",
                metrics.in_flight.load(Ordering::Relaxed)
            );
            let _ = writeln!(
                output,
                "nmem_edge_mcp_tool_schema_compatible{{tool=\"{tool}\"}} 1"
            );
        }
        if let Some(phases) = phases {
            phases.render(&mut output);
        }
        if let Some(store) = store {
            output.push_str(
                "# HELP nmem_edge_store_objects Canonical objects retained locally.\n\
                 # TYPE nmem_edge_store_objects gauge\n\
                 # HELP nmem_edge_store_outbox_pending Pending or claimed synchronization intents.\n\
                 # TYPE nmem_edge_store_outbox_pending gauge\n\
                 # HELP nmem_edge_store_outbox_oldest_age_seconds Age of the oldest pending synchronization intent.\n\
                 # TYPE nmem_edge_store_outbox_oldest_age_seconds gauge\n\
                 # HELP nmem_edge_store_unresolved_conflicts Unresolved synchronization conflicts.\n\
                 # TYPE nmem_edge_store_unresolved_conflicts gauge\n\
                 # HELP nmem_edge_store_tombstones Retained deletion tombstones.\n\
                 # TYPE nmem_edge_store_tombstones gauge\n\
                 # HELP nmem_edge_store_generation Current canonical store generation.\n\
                 # TYPE nmem_edge_store_generation gauge\n\
                 # HELP nmem_edge_store_index_generation Current search index generation.\n\
                 # TYPE nmem_edge_store_index_generation gauge\n\
                 # HELP nmem_edge_store_index_lag_generations Store generations not reflected in the search index.\n\
                 # TYPE nmem_edge_store_index_lag_generations gauge\n\
                 # HELP nmem_edge_store_index_missing_objects Active memories absent from the synchronous search projection.\n\
                 # TYPE nmem_edge_store_index_missing_objects gauge\n\
                 # HELP nmem_edge_store_index_stale_entries Search entries without a corresponding active memory.\n\
                 # TYPE nmem_edge_store_index_stale_entries gauge\n\
                 # HELP nmem_edge_store_sync_lag_generations Store generations newer than verified remote convergence.\n\
                 # TYPE nmem_edge_store_sync_lag_generations gauge\n\
                 # HELP nmem_edge_store_replica_initialized Whether a verified bootstrap snapshot exists.\n\
                 # TYPE nmem_edge_store_replica_initialized gauge\n\
                 # HELP nmem_edge_store_integrity_verified Whether startup or explicit integrity verification remains valid.\n\
                 # TYPE nmem_edge_store_integrity_verified gauge\n\
                 # HELP nmem_edge_store_database_bytes SQLite storage bytes by file class.\n\
                 # TYPE nmem_edge_store_database_bytes gauge\n\
                 # HELP nmem_edge_sync_retained_records Retained synchronization records by kind.\n\
                 # TYPE nmem_edge_sync_retained_records gauge\n\
                 # HELP nmem_edge_reconciliation_runs Reconciliation runs by bounded durable state.\n\
                 # TYPE nmem_edge_reconciliation_runs gauge\n",
            );
            let _ = writeln!(output, "nmem_edge_store_objects {}", store.objects);
            let _ = writeln!(
                output,
                "nmem_edge_store_outbox_pending {}",
                store.outbox_pending
            );
            let _ = writeln!(
                output,
                "nmem_edge_store_outbox_oldest_age_seconds {:.3}",
                store.outbox_oldest_age_ms as f64 / 1_000.0
            );
            let _ = writeln!(
                output,
                "nmem_edge_store_unresolved_conflicts {}",
                store.unresolved_conflicts
            );
            let _ = writeln!(output, "nmem_edge_store_tombstones {}", store.tombstones);
            let _ = writeln!(
                output,
                "nmem_edge_store_generation {}",
                store.store_generation
            );
            let _ = writeln!(
                output,
                "nmem_edge_store_index_generation {}",
                store.index_generation
            );
            let _ = writeln!(
                output,
                "nmem_edge_store_index_lag_generations {}",
                store
                    .store_generation
                    .saturating_sub(store.index_generation)
            );
            let _ = writeln!(
                output,
                "nmem_edge_store_index_missing_objects {}",
                store.index_missing_objects
            );
            let _ = writeln!(
                output,
                "nmem_edge_store_index_stale_entries {}",
                store.index_stale_entries
            );
            if service.remote_convergence_applicable {
                let _ = writeln!(
                    output,
                    "nmem_edge_store_sync_lag_generations {}",
                    store
                        .store_generation
                        .saturating_sub(store.remote_converged_generation)
                );
            }
            let _ = writeln!(
                output,
                "nmem_edge_store_replica_initialized {}",
                u8::from(store.replica_initialized)
            );
            let _ = writeln!(
                output,
                "nmem_edge_store_integrity_verified {}",
                u8::from(store.integrity_verified)
            );
            let _ = writeln!(
                output,
                "nmem_edge_store_database_bytes{{file=\"main\"}} {}",
                store.database_bytes
            );
            let _ = writeln!(
                output,
                "nmem_edge_store_database_bytes{{file=\"wal\"}} {}",
                store.wal_bytes
            );
            let _ = writeln!(
                output,
                "nmem_edge_store_database_bytes{{file=\"freelist\"}} {}",
                store.freelist_bytes
            );
            for (kind, value) in [
                ("snapshot", store.retained_snapshots),
                ("decision", store.retained_decisions),
                ("attempt", store.retained_attempts),
            ] {
                let _ = writeln!(
                    output,
                    "nmem_edge_sync_retained_records{{kind=\"{kind}\"}} {value}"
                );
            }
            for (index, state) in RECONCILIATION_STATES.iter().enumerate() {
                let _ = writeln!(
                    output,
                    "nmem_edge_reconciliation_runs{{state=\"{state}\"}} {}",
                    store.reconciliation_runs[index]
                );
            }
        }
        output
    }
}

fn observe_tool(metrics: &ToolMetrics, outcome: ToolOutcome, duration: Duration) {
    match outcome {
        ToolOutcome::Success => &metrics.success,
        ToolOutcome::Error => &metrics.error,
        ToolOutcome::Timeout => &metrics.timeout,
        ToolOutcome::Cancelled => &metrics.cancelled,
    }
    .fetch_add(1, Ordering::Relaxed);
    metrics.duration.observe(duration);
}

pub(crate) fn process_resident_memory_bytes() -> Option<u64> {
    process_status_bytes("VmRSS:")
}

pub(crate) fn process_peak_resident_memory_bytes() -> Option<u64> {
    process_status_bytes("VmHWM:")
}

fn process_status_bytes(label: &str) -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    let kibibytes = status
        .lines()
        .find_map(|line| line.strip_prefix(label))?
        .split_whitespace()
        .next()?
        .parse::<u64>()
        .ok()?;
    kibibytes.checked_mul(1_024)
}

fn escape_label(value: &str) -> String {
    value
        .replace('\\', r"\\")
        .replace('"', r#"\""#)
        .replace('\n', r"\n")
}

#[cfg(test)]
mod execution_tests {
    use super::*;

    #[test]
    fn observation_retains_owner_success_and_backup_cancellation_source() {
        let metrics = Metrics::new(["memory_search".to_owned()]);
        metrics
            .start_tool_traced("memory_search", ExecutionTrace::new(ToolExecution::Owner))
            .finish(ToolOutcome::Success);
        let trace = ExecutionTrace::new(ToolExecution::Owner);
        let observation = metrics.start_tool_traced("memory_search", trace.clone());
        trace.set(ToolExecution::Backup);
        drop(observation);
        let executions = &metrics.executions["memory_search"];
        assert_eq!(
            executions[&ToolExecution::Owner]
                .success
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            executions[&ToolExecution::Backup]
                .cancelled
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            executions[&ToolExecution::Local]
                .success
                .load(Ordering::Relaxed),
            0
        );
        assert_eq!(
            metrics.tools["memory_search"]
                .in_flight
                .load(Ordering::Relaxed),
            0
        );
    }
}
