use std::collections::VecDeque;
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use sha2::{Digest, Sha256};

use super::compatibility::{CompatibilityReport, CompatibilityState, DirectionCompatibility};
use super::state::RefreshHintSnapshot;
use super::transport::{CircuitPhase, TransportKind, TransportPool, TransportState};
use super::{SyncOutcome, VerifiedSnapshot};

const RECENT_EPOCH_LIMIT: usize = 24;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeTransportStatus {
    Disabled,
    Healthy,
    Degraded,
    Down,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncPhase {
    Disabled,
    Idle,
    Recovering,
    ExportInitial,
    Planning,
    Applying,
    Checkpointing,
    ExportVerify1,
    ExportVerify2,
    Committing,
    Degraded,
    Stopped,
}

impl SyncPhase {
    pub(crate) const ALL: [Self; 12] = [
        Self::Disabled,
        Self::Idle,
        Self::Recovering,
        Self::ExportInitial,
        Self::Planning,
        Self::Applying,
        Self::Checkpointing,
        Self::ExportVerify1,
        Self::ExportVerify2,
        Self::Committing,
        Self::Degraded,
        Self::Stopped,
    ];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Idle => "idle",
            Self::Recovering => "recovering",
            Self::ExportInitial => "export_initial",
            Self::Planning => "planning",
            Self::Applying => "applying",
            Self::Checkpointing => "checkpointing",
            Self::ExportVerify1 => "export_verify_1",
            Self::ExportVerify2 => "export_verify_2",
            Self::Committing => "committing",
            Self::Degraded => "degraded",
            Self::Stopped => "stopped",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncExportState {
    Idle,
    Initial,
    Verify1,
    Verify2,
}

impl SyncExportState {
    pub(crate) const ALL: [Self; 4] = [Self::Idle, Self::Initial, Self::Verify1, Self::Verify2];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Initial => "initial",
            Self::Verify1 => "verify_1",
            Self::Verify2 => "verify_2",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventStreamState {
    Disabled,
    Connecting,
    Connected,
    Reconnecting,
    Down,
}

impl EventStreamState {
    pub(crate) const ALL: [Self; 5] = [
        Self::Disabled,
        Self::Connecting,
        Self::Connected,
        Self::Reconnecting,
        Self::Down,
    ];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Connecting => "connecting",
            Self::Connected => "connected",
            Self::Reconnecting => "reconnecting",
            Self::Down => "down",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncTrigger {
    Recovery,
    Reconnect,
    Local,
    Remote,
    Repair,
}

impl SyncTrigger {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Recovery => "recovery",
            Self::Reconnect => "reconnect",
            Self::Local => "local",
            Self::Remote => "remote",
            Self::Repair => "repair",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SyncTriggerCounts {
    pub recovery: u64,
    pub reconnect: u64,
    pub local: u64,
    pub remote: u64,
    pub repair: u64,
}

impl SyncTriggerCounts {
    fn zero() -> Self {
        Self {
            recovery: 0,
            reconnect: 0,
            local: 0,
            remote: 0,
            repair: 0,
        }
    }

    fn increment(&mut self, trigger: SyncTrigger) {
        let counter = match trigger {
            SyncTrigger::Recovery => &mut self.recovery,
            SyncTrigger::Reconnect => &mut self.reconnect,
            SyncTrigger::Local => &mut self.local,
            SyncTrigger::Remote => &mut self.remote,
            SyncTrigger::Repair => &mut self.repair,
        };
        *counter = counter.saturating_add(1);
    }

    pub(crate) fn entries(&self) -> [(&'static str, u64); 5] {
        [
            ("recovery", self.recovery),
            ("reconnect", self.reconnect),
            ("local", self.local),
            ("remote", self.remote),
            ("repair", self.repair),
        ]
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SyncCompatibilityCounts {
    pub compatible: u64,
    pub additive: u64,
    pub push_blocked: u64,
    pub pull_blocked: u64,
    pub split_brain: u64,
    pub unreachable: u64,
}

impl SyncCompatibilityCounts {
    fn zero() -> Self {
        Self {
            compatible: 0,
            additive: 0,
            push_blocked: 0,
            pull_blocked: 0,
            split_brain: 0,
            unreachable: 0,
        }
    }

    fn increment(&mut self, state: CompatibilityState) {
        let counter = match state {
            CompatibilityState::Unknown => return,
            CompatibilityState::Compatible => &mut self.compatible,
            CompatibilityState::Additive => &mut self.additive,
            CompatibilityState::PushBlocked => &mut self.push_blocked,
            CompatibilityState::PullBlocked => &mut self.pull_blocked,
            CompatibilityState::SplitBrain => &mut self.split_brain,
            CompatibilityState::Unreachable => &mut self.unreachable,
        };
        *counter = counter.saturating_add(1);
    }

    pub(crate) fn entries(&self) -> [(&'static str, u64); 6] {
        [
            ("compatible", self.compatible),
            ("additive", self.additive),
            ("push_blocked", self.push_blocked),
            ("pull_blocked", self.pull_blocked),
            ("split_brain", self.split_brain),
            ("unreachable", self.unreachable),
        ]
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SyncEpochSummary {
    pub epoch_id: String,
    pub outcome: String,
    pub batch_size: usize,
    pub completed: u64,
    pub conflicts: u64,
    pub started_at_unix_ms: i64,
    pub finished_at_unix_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SyncStageDuration {
    pub stage: SyncPhase,
    pub outcome: String,
    pub count: u64,
    pub total_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SyncEpochCounts {
    pub offline: u64,
    pub idle: u64,
    pub remote_applied: u64,
    pub pending: u64,
    pub verified: u64,
    pub conflict: u64,
    pub push_blocked: u64,
    pub error: u64,
}

impl SyncEpochCounts {
    fn zero() -> Self {
        Self {
            offline: 0,
            idle: 0,
            remote_applied: 0,
            pending: 0,
            verified: 0,
            conflict: 0,
            push_blocked: 0,
            error: 0,
        }
    }

    pub(crate) fn entries(&self) -> [(&'static str, u64); 8] {
        [
            ("offline", self.offline),
            ("idle", self.idle),
            ("remote_applied", self.remote_applied),
            ("pending", self.pending),
            ("verified", self.verified),
            ("conflict", self.conflict),
            ("push_blocked", self.push_blocked),
            ("error", self.error),
        ]
    }

    fn increment(&mut self, outcome: SyncOutcome) {
        let counter = match outcome {
            SyncOutcome::Offline => &mut self.offline,
            SyncOutcome::Idle => &mut self.idle,
            SyncOutcome::RemoteApplied => &mut self.remote_applied,
            SyncOutcome::Pending => &mut self.pending,
            SyncOutcome::Verified => &mut self.verified,
            SyncOutcome::Conflict => &mut self.conflict,
            SyncOutcome::PushBlocked => &mut self.push_blocked,
        };
        *counter = counter.saturating_add(1);
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SyncOperationCounts {
    pub applied: u64,
    pub pending: u64,
    pub conflict: u64,
    pub error: u64,
}

impl SyncOperationCounts {
    fn zero() -> Self {
        Self {
            applied: 0,
            pending: 0,
            conflict: 0,
            error: 0,
        }
    }

    fn increment(&mut self, outcome: &'static str) {
        let counter = match outcome {
            "applied" => &mut self.applied,
            "pending" => &mut self.pending,
            "conflict" => &mut self.conflict,
            "error" => &mut self.error,
            _ => return,
        };
        *counter = counter.saturating_add(1);
    }

    fn entries(&self) -> [(&'static str, u64); 4] {
        [
            ("applied", self.applied),
            ("pending", self.pending),
            ("conflict", self.conflict),
            ("error", self.error),
        ]
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SyncEffectCounts {
    pub exact: SyncOperationCounts,
    pub non_retry: SyncOperationCounts,
    pub plan_based: SyncOperationCounts,
}

impl SyncEffectCounts {
    fn zero() -> Self {
        Self {
            exact: SyncOperationCounts::zero(),
            non_retry: SyncOperationCounts::zero(),
            plan_based: SyncOperationCounts::zero(),
        }
    }

    pub(crate) fn entries(&self) -> Vec<(&'static str, &'static str, u64)> {
        [
            ("exact", &self.exact),
            ("non_retry", &self.non_retry),
            ("plan_based", &self.plan_based),
        ]
        .into_iter()
        .flat_map(|(class, counts)| {
            counts
                .entries()
                .into_iter()
                .map(move |(outcome, value)| (class, outcome, value))
        })
        .collect()
    }

    fn increment(&mut self, operation_class: &'static str, outcome: &'static str) {
        match operation_class {
            "exact" => self.exact.increment(outcome),
            "non_retry" => self.non_retry.increment(outcome),
            "plan_based" => self.plan_based.increment(outcome),
            _ => {}
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SyncExportCounts {
    pub initial_success: u64,
    pub initial_error: u64,
    pub verify_1_success: u64,
    pub verify_1_error: u64,
    pub verify_2_success: u64,
    pub verify_2_error: u64,
}

impl SyncExportCounts {
    fn zero() -> Self {
        Self {
            initial_success: 0,
            initial_error: 0,
            verify_1_success: 0,
            verify_1_error: 0,
            verify_2_success: 0,
            verify_2_error: 0,
        }
    }

    pub(crate) fn entries(&self) -> [(&'static str, &'static str, u64); 6] {
        [
            ("initial", "success", self.initial_success),
            ("initial", "error", self.initial_error),
            ("verify_1", "success", self.verify_1_success),
            ("verify_1", "error", self.verify_1_error),
            ("verify_2", "success", self.verify_2_success),
            ("verify_2", "error", self.verify_2_error),
        ]
    }

    fn increment(&mut self, phase: SyncPhase, success: bool) {
        let counter = match (phase, success) {
            (SyncPhase::ExportInitial, true) => &mut self.initial_success,
            (SyncPhase::ExportInitial, false) => &mut self.initial_error,
            (SyncPhase::ExportVerify1, true) => &mut self.verify_1_success,
            (SyncPhase::ExportVerify1, false) => &mut self.verify_1_error,
            (SyncPhase::ExportVerify2, true) => &mut self.verify_2_success,
            (SyncPhase::ExportVerify2, false) => &mut self.verify_2_error,
            _ => return,
        };
        *counter = counter.saturating_add(1);
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SyncRuntimeSnapshot {
    pub enabled: bool,
    pub phase: SyncPhase,
    pub tailscale: RuntimeTransportStatus,
    pub cloudflare: RuntimeTransportStatus,
    pub epoch_id: Option<String>,
    pub run_id: Option<String>,
    pub transport: Option<String>,
    pub batch_size: usize,
    pub max_in_flight: usize,
    pub in_flight: usize,
    pub backlog_total: u64,
    pub completed_total: u64,
    pub conflict_total: u64,
    pub current_operation_class: Option<String>,
    pub current_outbox_digest: Option<String>,
    pub initial_snapshot_id: Option<String>,
    pub verification_pass: u8,
    pub epoch_started_at_unix_ms: i64,
    pub stage_started_at_unix_ms: i64,
    pub last_progress_at_unix_ms: i64,
    pub latest_trigger: Option<SyncTrigger>,
    pub trigger_counts: SyncTriggerCounts,
    pub next_repair_at_unix_ms: Option<i64>,
    /// Consecutive synchronization epochs that ended without verified progress.
    /// Non-zero means the pipeline is stalled and backing off.
    pub stalled_epochs: u32,
    pub export_state: SyncExportState,
    pub export_attempts_total: u64,
    pub export_succeeded_total: u64,
    pub export_failed_total: u64,
    pub event_stream_state: EventStreamState,
    pub event_transport: Option<TransportKind>,
    pub event_generation: u64,
    pub events_accepted_total: u64,
    pub events_rejected_total: u64,
    pub events_suppressed_total: u64,
    pub event_reconnect_total: u64,
    pub event_disconnect_total: u64,
    pub compatibility_state: CompatibilityState,
    pub push_compatibility: DirectionCompatibility,
    pub pull_compatibility: DirectionCompatibility,
    pub upstream_version: Option<String>,
    pub required_contract_fingerprint: Option<String>,
    pub compatibility_counts: SyncCompatibilityCounts,
    pub effects_started: u64,
    pub effects_completed: u64,
    pub last_export_compressed_bytes: u64,
    pub last_export_uncompressed_bytes: u64,
    pub last_export_snapshot_objects: u64,
    pub last_export_parse_duration_ms: u64,
    pub last_outcome: Option<String>,
    pub last_error_class: Option<String>,
    pub epoch_counts: SyncEpochCounts,
    pub effect_counts: SyncEffectCounts,
    pub export_counts: SyncExportCounts,
    pub stage_durations: Vec<SyncStageDuration>,
    pub recent_epochs: Vec<SyncEpochSummary>,
}

#[derive(Clone)]
pub struct SyncRuntimeStatus {
    state: Arc<RwLock<SyncRuntimeSnapshot>>,
}

impl SyncRuntimeStatus {
    pub fn disabled() -> Self {
        Self::from_snapshot(SyncRuntimeSnapshot {
            enabled: false,
            phase: SyncPhase::Disabled,
            tailscale: RuntimeTransportStatus::Disabled,
            cloudflare: RuntimeTransportStatus::Disabled,
            epoch_id: None,
            run_id: None,
            transport: None,
            batch_size: 0,
            max_in_flight: 0,
            in_flight: 0,
            backlog_total: 0,
            completed_total: 0,
            conflict_total: 0,
            current_operation_class: None,
            current_outbox_digest: None,
            initial_snapshot_id: None,
            verification_pass: 0,
            epoch_started_at_unix_ms: 0,
            stage_started_at_unix_ms: 0,
            last_progress_at_unix_ms: 0,
            latest_trigger: None,
            trigger_counts: SyncTriggerCounts::zero(),
            next_repair_at_unix_ms: None,
            stalled_epochs: 0,
            export_state: SyncExportState::Idle,
            export_attempts_total: 0,
            export_succeeded_total: 0,
            export_failed_total: 0,
            event_stream_state: EventStreamState::Disabled,
            event_transport: None,
            event_generation: 0,
            events_accepted_total: 0,
            events_rejected_total: 0,
            events_suppressed_total: 0,
            event_reconnect_total: 0,
            event_disconnect_total: 0,
            compatibility_state: CompatibilityState::Unknown,
            push_compatibility: DirectionCompatibility::Unchecked,
            pull_compatibility: DirectionCompatibility::Unchecked,
            upstream_version: None,
            required_contract_fingerprint: None,
            compatibility_counts: SyncCompatibilityCounts::zero(),
            effects_started: 0,
            effects_completed: 0,
            last_export_compressed_bytes: 0,
            last_export_uncompressed_bytes: 0,
            last_export_snapshot_objects: 0,
            last_export_parse_duration_ms: 0,
            last_outcome: None,
            last_error_class: None,
            epoch_counts: SyncEpochCounts::zero(),
            effect_counts: SyncEffectCounts::zero(),
            export_counts: SyncExportCounts::zero(),
            stage_durations: stage_duration_slots(),
            recent_epochs: Vec::new(),
        })
    }

    pub(crate) fn enabled(max_in_flight: usize) -> Self {
        let mut snapshot = Self::disabled().snapshot();
        snapshot.enabled = true;
        snapshot.phase = SyncPhase::Idle;
        snapshot.event_stream_state = EventStreamState::Connecting;
        snapshot.tailscale = RuntimeTransportStatus::Degraded;
        snapshot.cloudflare = RuntimeTransportStatus::Degraded;
        snapshot.max_in_flight = max_in_flight;
        Self::from_snapshot(snapshot)
    }

    fn from_snapshot(snapshot: SyncRuntimeSnapshot) -> Self {
        Self {
            state: Arc::new(RwLock::new(snapshot)),
        }
    }

    pub fn snapshot(&self) -> SyncRuntimeSnapshot {
        self.state
            .read()
            .map(|state| state.clone())
            .unwrap_or_else(|_| {
                let mut snapshot = Self::disabled().snapshot();
                snapshot.enabled = true;
                snapshot.phase = SyncPhase::Degraded;
                snapshot.tailscale = RuntimeTransportStatus::Down;
                snapshot.cloudflare = RuntimeTransportStatus::Down;
                snapshot.last_error_class = Some("progress_lock_poisoned".to_string());
                snapshot
            })
    }

    pub(crate) fn begin_epoch(&self, epoch_id: &str, backlog: u64, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            state.phase = SyncPhase::ExportInitial;
            state.epoch_id = Some(epoch_id.to_string());
            state.run_id = None;
            state.batch_size = 0;
            state.in_flight = 0;
            state.backlog_total = backlog;
            state.current_operation_class = None;
            state.current_outbox_digest = None;
            state.initial_snapshot_id = None;
            state.verification_pass = 0;
            state.epoch_started_at_unix_ms = now_unix_ms;
            state.last_error_class = None;
        });
    }

    pub(crate) fn begin_initial_export(&self, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            state.phase = SyncPhase::ExportInitial;
            state.export_state = SyncExportState::Initial;
            state.export_attempts_total = state.export_attempts_total.saturating_add(1);
        });
    }

    pub(crate) fn record_trigger(
        &self,
        trigger: SyncTrigger,
        next_repair_at_unix_ms: Option<i64>,
        now_unix_ms: i64,
    ) {
        self.update(now_unix_ms, |state| {
            state.latest_trigger = Some(trigger);
            state.trigger_counts.increment(trigger);
            state.next_repair_at_unix_ms = next_repair_at_unix_ms;
        });
    }

    pub(crate) fn set_next_repair_at(&self, next_repair_at_unix_ms: i64, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            state.next_repair_at_unix_ms = Some(next_repair_at_unix_ms);
        });
    }

    /// Records how many consecutive epochs have stalled without progress.
    pub(crate) fn set_stalled_epochs(&self, stalled_epochs: u32, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            state.stalled_epochs = stalled_epochs;
        });
    }

    pub(crate) fn observe_events(
        &self,
        events: RefreshHintSnapshot,
        stream_state: EventStreamState,
        now_unix_ms: i64,
    ) {
        self.update(now_unix_ms, |state| {
            state.event_stream_state = stream_state;
            state.event_transport = events.active_transport;
            state.event_generation = events.generation;
            state.events_accepted_total = events.accepted_total;
            state.events_rejected_total = events.rejected_total;
            state.events_suppressed_total = events.suppressed_total;
            state.event_reconnect_total = events.reconnect_total;
            state.event_disconnect_total = events.disconnect_total;
        });
    }

    pub(crate) fn set_event_stream_state(&self, stream_state: EventStreamState, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            state.event_stream_state = stream_state;
        });
    }

    pub(crate) fn observe_compatibility(
        &self,
        report: &CompatibilityReport,
        compatibility_state: CompatibilityState,
        now_unix_ms: i64,
    ) {
        self.update(now_unix_ms, |state| {
            state.compatibility_state = compatibility_state;
            state.push_compatibility = report.push;
            state.pull_compatibility = report.pull;
            state.upstream_version = Some(report.server_version.clone());
            state.required_contract_fingerprint = Some(report.required_fingerprint.clone());
            state.compatibility_counts.increment(compatibility_state);
        });
    }

    pub(crate) fn set_compatibility_state(
        &self,
        compatibility_state: CompatibilityState,
        now_unix_ms: i64,
    ) {
        self.update(now_unix_ms, |state| {
            state.compatibility_state = compatibility_state;
            state.compatibility_counts.increment(compatibility_state);
            match compatibility_state {
                CompatibilityState::PushBlocked => {
                    state.push_compatibility = DirectionCompatibility::Blocked;
                }
                CompatibilityState::PullBlocked => {
                    state.pull_compatibility = DirectionCompatibility::Blocked;
                }
                CompatibilityState::SplitBrain => {
                    state.push_compatibility = DirectionCompatibility::Blocked;
                    state.pull_compatibility = DirectionCompatibility::Blocked;
                }
                CompatibilityState::Unknown | CompatibilityState::Unreachable => {
                    state.push_compatibility = DirectionCompatibility::Unchecked;
                    state.pull_compatibility = DirectionCompatibility::Unchecked;
                }
                CompatibilityState::Compatible => {
                    state.push_compatibility = DirectionCompatibility::Compatible;
                    state.pull_compatibility = DirectionCompatibility::Compatible;
                }
                CompatibilityState::Additive => {
                    state.push_compatibility = DirectionCompatibility::Compatible;
                }
            }
        });
    }

    pub(crate) fn set_pull_compatible(&self, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            state.pull_compatibility = DirectionCompatibility::Compatible;
            if state.compatibility_state == CompatibilityState::PullBlocked {
                state.compatibility_state =
                    if state.push_compatibility == DirectionCompatibility::Blocked {
                        CompatibilityState::PushBlocked
                    } else {
                        CompatibilityState::Compatible
                    };
            }
        });
    }

    pub(crate) fn set_phase(&self, phase: SyncPhase, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| state.phase = phase);
    }

    pub(crate) fn set_plan(&self, run_id: &str, snapshot_id: &str, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            state.phase = SyncPhase::Planning;
            state.run_id = Some(run_id.to_string());
            state.initial_snapshot_id = Some(snapshot_id.to_string());
        });
    }

    pub(crate) fn set_batch(&self, batch_size: usize, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            state.phase = SyncPhase::Applying;
            state.batch_size = batch_size;
        });
    }

    pub(crate) fn begin_effect(&self, outbox_id: &str, operation_class: &str, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            state.phase = SyncPhase::Applying;
            state.in_flight = state.in_flight.saturating_add(1);
            state.effects_started = state.effects_started.saturating_add(1);
            state.current_operation_class = Some(operation_class.to_string());
            state.current_outbox_digest = Some(short_digest(outbox_id));
        });
    }

    pub(crate) fn finish_effect(
        &self,
        operation_class: &'static str,
        outcome: &'static str,
        now_unix_ms: i64,
    ) {
        self.update(now_unix_ms, |state| {
            state.in_flight = state.in_flight.saturating_sub(1);
            state.effects_completed = state.effects_completed.saturating_add(1);
            state.effect_counts.increment(operation_class, outcome);
            if outcome != "applied" {
                state.last_error_class = Some(format!("remote_effect_{outcome}"));
            }
            state.current_operation_class = None;
            state.current_outbox_digest = None;
        });
    }

    pub(crate) fn begin_verification(&self, pass: u8, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            state.phase = if pass == 1 {
                SyncPhase::ExportVerify1
            } else {
                SyncPhase::ExportVerify2
            };
            state.export_state = if pass == 1 {
                SyncExportState::Verify1
            } else {
                SyncExportState::Verify2
            };
            state.verification_pass = pass;
            state.export_attempts_total = state.export_attempts_total.saturating_add(1);
        });
    }

    pub(crate) fn finish_export(&self, snapshot: &VerifiedSnapshot, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            state.export_state = SyncExportState::Idle;
            state.export_succeeded_total = state.export_succeeded_total.saturating_add(1);
            let phase = state.phase;
            state.export_counts.increment(phase, true);
            state.last_export_compressed_bytes = snapshot.resource_stats.compressed_bytes;
            state.last_export_uncompressed_bytes = snapshot.resource_stats.uncompressed_bytes;
            state.last_export_snapshot_objects =
                u64::try_from(snapshot.objects.len()).unwrap_or(u64::MAX);
            state.last_export_parse_duration_ms = snapshot.resource_stats.parse_duration_ms;
        });
    }

    pub(crate) fn fail_export(&self, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            state.export_state = SyncExportState::Idle;
            state.export_failed_total = state.export_failed_total.saturating_add(1);
            let phase = state.phase;
            state.export_counts.increment(phase, false);
        });
    }

    pub(crate) fn observe(
        &self,
        pool: &TransportPool,
        outcome: Option<SyncOutcome>,
        now_unix_ms: i64,
    ) {
        self.update(now_unix_ms, |state| {
            let active = pool.active_session().map(|session| session.transport);
            state.tailscale = transport_status(
                pool.state(TransportKind::Tailscale),
                active == Some(TransportKind::Tailscale),
            );
            state.cloudflare = transport_status(
                pool.state(TransportKind::Cloudflare),
                active == Some(TransportKind::Cloudflare),
            );
            state.transport = active.map(|transport| format!("{transport:?}").to_lowercase());
            state.last_outcome = outcome.map(|value| value.as_str().to_string());
        });
    }

    pub(crate) fn fail(&self, error_class: &str, now_unix_ms: i64) {
        self.update_with_stage_outcome(now_unix_ms, "error", |state| {
            state.phase = SyncPhase::Degraded;
            state.last_error_class = Some(error_class.to_string());
            state.epoch_counts.error = state.epoch_counts.error.saturating_add(1);
            state.in_flight = 0;
            state.current_operation_class = None;
            state.current_outbox_digest = None;
        });
    }

    pub(crate) fn clear_failure(&self, error_class: &str, now_unix_ms: i64) {
        self.update(now_unix_ms, |state| {
            if state.last_error_class.as_deref() == Some(error_class) {
                state.last_error_class = None;
                state.phase = SyncPhase::Idle;
            }
        });
    }

    pub(crate) fn finish_epoch(
        &self,
        outcome: SyncOutcome,
        completed: usize,
        conflicts: usize,
        backlog: u64,
        now_unix_ms: i64,
    ) {
        let degraded = matches!(outcome, SyncOutcome::Offline | SyncOutcome::PushBlocked);
        let stage_outcome = if degraded { "error" } else { "success" };
        self.update_with_stage_outcome(now_unix_ms, stage_outcome, |state| {
            state.completed_total = state
                .completed_total
                .saturating_add(u64::try_from(completed).unwrap_or(u64::MAX));
            state.conflict_total = state
                .conflict_total
                .saturating_add(u64::try_from(conflicts).unwrap_or(u64::MAX));
            state.backlog_total = backlog;
            state.epoch_counts.increment(outcome);
            if let Some(epoch_id) = state.epoch_id.clone() {
                let summary = SyncEpochSummary {
                    epoch_id,
                    outcome: outcome.as_str().to_string(),
                    batch_size: state.batch_size,
                    completed: u64::try_from(completed).unwrap_or(u64::MAX),
                    conflicts: u64::try_from(conflicts).unwrap_or(u64::MAX),
                    started_at_unix_ms: state.epoch_started_at_unix_ms,
                    finished_at_unix_ms: now_unix_ms,
                };
                let mut recent = VecDeque::from(std::mem::take(&mut state.recent_epochs));
                recent.push_front(summary);
                recent.truncate(RECENT_EPOCH_LIMIT);
                state.recent_epochs = recent.into();
            }
            state.phase = if degraded {
                SyncPhase::Degraded
            } else {
                SyncPhase::Idle
            };
            state.last_outcome = Some(outcome.as_str().to_string());
            state.in_flight = 0;
            state.current_operation_class = None;
            state.current_outbox_digest = None;
        });
    }

    fn update(&self, now_unix_ms: i64, update: impl FnOnce(&mut SyncRuntimeSnapshot)) {
        self.update_with_stage_outcome(now_unix_ms, "success", update);
    }

    fn update_with_stage_outcome(
        &self,
        now_unix_ms: i64,
        stage_outcome: &'static str,
        update: impl FnOnce(&mut SyncRuntimeSnapshot),
    ) {
        let Ok(mut state) = self.state.write() else {
            return;
        };
        let prior_phase = state.phase;
        update(&mut state);
        if state.phase != prior_phase {
            let elapsed = now_unix_ms.saturating_sub(state.stage_started_at_unix_ms) as u64;
            if let Some(duration) = state
                .stage_durations
                .iter_mut()
                .find(|duration| duration.stage == prior_phase && duration.outcome == stage_outcome)
            {
                duration.count = duration.count.saturating_add(1);
                duration.total_ms = duration.total_ms.saturating_add(elapsed);
            }
            state.stage_started_at_unix_ms = now_unix_ms;
        }
        state.last_progress_at_unix_ms = now_unix_ms;
    }
}

fn stage_duration_slots() -> Vec<SyncStageDuration> {
    SyncPhase::ALL
        .into_iter()
        .flat_map(|stage| {
            ["success", "error"]
                .into_iter()
                .map(move |outcome| SyncStageDuration {
                    stage,
                    outcome: outcome.to_string(),
                    count: 0,
                    total_ms: 0,
                })
        })
        .collect()
}

fn transport_status(state: Option<&TransportState>, active: bool) -> RuntimeTransportStatus {
    let Some(state) = state else {
        return RuntimeTransportStatus::Disabled;
    };
    match state.phase {
        CircuitPhase::Open => RuntimeTransportStatus::Down,
        CircuitPhase::HalfOpen => RuntimeTransportStatus::Degraded,
        CircuitPhase::Closed if state.last_failure.is_some() => RuntimeTransportStatus::Down,
        CircuitPhase::Closed if active || state.last_latency_ms.is_some() => {
            RuntimeTransportStatus::Healthy
        }
        CircuitPhase::Closed => RuntimeTransportStatus::Degraded,
    }
}

fn short_digest(value: &str) -> String {
    Sha256::digest(value.as_bytes())
        .iter()
        .take(8)
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(crate) fn runtime_now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::{EventStreamState, SyncExportState, SyncPhase, SyncRuntimeStatus, SyncTrigger};
    use crate::sync::compatibility::{
        CompatibilityReport, CompatibilityState, DirectionCompatibility,
    };
    use crate::sync::state::{RefreshHintSnapshot, VerifiedSnapshot};
    use crate::sync::transport::TransportKind;
    use crate::sync::SyncOutcome;

    #[test]
    fn progress_snapshot_bounds_history_and_redacts_outbox_identity() {
        let status = SyncRuntimeStatus::enabled(4);
        status.begin_epoch("epoch-a", 17, 100);
        status.set_plan("run-a", "snapshot-a", 110);
        status.set_batch(8, 120);
        status.begin_effect("outbox-private", "exact", 130);
        let active = status.snapshot();
        assert_eq!(active.phase, SyncPhase::Applying);
        assert_eq!(active.in_flight, 1);
        assert_ne!(
            active.current_outbox_digest.as_deref(),
            Some("outbox-private")
        );
        status.finish_effect("exact", "applied", 140);
        status.finish_epoch(SyncOutcome::Verified, 1, 0, 0, 150);
        let finished = status.snapshot();
        assert_eq!(finished.phase, SyncPhase::Idle);
        assert_eq!(finished.recent_epochs.len(), 1);
        assert_eq!(finished.recent_epochs[0].outcome, "verified");
        assert_eq!(finished.recent_epochs[0].started_at_unix_ms, 100);
        assert_eq!(finished.recent_epochs[0].finished_at_unix_ms, 150);
    }

    #[test]
    fn export_trigger_event_and_compatibility_state_are_truthful() {
        let status = SyncRuntimeStatus::enabled(4);
        status.begin_epoch("epoch-a", 0, 100);
        status.record_trigger(SyncTrigger::Local, Some(1_800_100), 100);
        status.begin_initial_export(110);
        let started = status.snapshot();
        assert_eq!(started.export_state, SyncExportState::Initial);
        assert_eq!(started.export_attempts_total, 1);
        assert_eq!(started.export_succeeded_total, 0);
        assert_eq!(started.export_failed_total, 0);

        status.fail_export(120);
        let failed = status.snapshot();
        assert_eq!(failed.export_state, SyncExportState::Idle);
        assert_eq!(failed.export_attempts_total, 1);
        assert_eq!(failed.export_succeeded_total, 0);
        assert_eq!(failed.export_failed_total, 1);

        status.begin_verification(1, 130);
        let snapshot = VerifiedSnapshot::new(
            "snapshot-a",
            "remote-primary",
            None,
            BTreeSet::new(),
            BTreeMap::new(),
            130,
        )
        .unwrap();
        status.finish_export(&snapshot, 140);
        let succeeded = status.snapshot();
        assert_eq!(succeeded.export_state, SyncExportState::Idle);
        assert_eq!(succeeded.export_attempts_total, 2);
        assert_eq!(succeeded.export_succeeded_total, 1);
        assert_eq!(succeeded.export_failed_total, 1);
        assert_eq!(succeeded.latest_trigger, Some(SyncTrigger::Local));
        assert_eq!(succeeded.trigger_counts.local, 1);
        assert_eq!(succeeded.next_repair_at_unix_ms, Some(1_800_100));

        status.observe_events(
            RefreshHintSnapshot {
                generation: 7,
                accepted_total: 5,
                rejected_total: 1,
                suppressed_total: 2,
                reconnect_total: 2,
                disconnect_total: 1,
                active_transport: Some(TransportKind::Tailscale),
            },
            EventStreamState::Connected,
            150,
        );
        let required_fingerprint = "b".repeat(64);
        let report = CompatibilityReport {
            state: CompatibilityState::Additive,
            push: DirectionCompatibility::Compatible,
            pull: DirectionCompatibility::Compatible,
            server_version: "0.10.91".to_string(),
            remote_tool_count: 69,
            added_tool_count: 6,
            added_tools: vec![],
            removed_tool_count: 0,
            removed_tools: vec![],
            missing_required_tools: vec![],
            changed_required_tools: vec![],
            manifest_fingerprint: "a".repeat(64),
            required_fingerprint: required_fingerprint.clone(),
        };
        status.observe_compatibility(&report, CompatibilityState::Additive, 160);
        let observed = status.snapshot();
        assert_eq!(observed.event_stream_state, EventStreamState::Connected);
        assert_eq!(observed.event_generation, 7);
        assert_eq!(observed.events_accepted_total, 5);
        assert_eq!(observed.events_rejected_total, 1);
        assert_eq!(observed.events_suppressed_total, 2);
        assert_eq!(observed.compatibility_state, CompatibilityState::Additive);
        assert_eq!(
            observed.push_compatibility,
            DirectionCompatibility::Compatible
        );
        assert_eq!(
            observed.pull_compatibility,
            DirectionCompatibility::Compatible
        );
        assert_eq!(observed.upstream_version.as_deref(), Some("0.10.91"));
        assert_eq!(
            observed.required_contract_fingerprint.as_deref(),
            Some(required_fingerprint.as_str())
        );
        assert_eq!(observed.compatibility_counts.additive, 1);

        status.set_compatibility_state(CompatibilityState::Unreachable, 170);
        let unreachable = status.snapshot();
        assert_eq!(
            unreachable.push_compatibility,
            DirectionCompatibility::Unchecked
        );
        assert_eq!(
            unreachable.pull_compatibility,
            DirectionCompatibility::Unchecked
        );
    }
}
