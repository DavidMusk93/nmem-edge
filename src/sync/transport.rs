use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::compatibility::{compare_transport_contracts, CompatibilityReport, CompatibilityState};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportKind {
    Tailscale,
    Cloudflare,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CircuitConfig {
    pub failure_threshold: u32,
    pub open_for: Duration,
}

impl Default for CircuitConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 3,
            open_for: Duration::from_secs(30),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CircuitPhase {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TransportFailure {
    Unreachable,
    Timeout,
    HttpStatus(u16),
    Protocol,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransportState {
    pub phase: CircuitPhase,
    pub consecutive_failures: u32,
    pub open_until_unix_ms: Option<i64>,
    pub last_latency_ms: Option<u64>,
    pub latency_window_ms: Vec<u64>,
    pub last_failure: Option<TransportFailure>,
}

impl Default for TransportState {
    fn default() -> Self {
        Self {
            phase: CircuitPhase::Closed,
            consecutive_failures: 0,
            open_until_unix_ms: None,
            last_latency_ms: None,
            latency_window_ms: Vec::new(),
            last_failure: None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpstreamSession {
    pub transport: TransportKind,
    pub session_id: String,
    pub remote_identity: String,
    pub initialized_at_unix_ms: i64,
    pub compatibility: Option<CompatibilityReport>,
}

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("remote identity must not be empty")]
    EmptyRemoteIdentity,
    #[error("transport set must contain each path exactly once")]
    InvalidTransportSet,
    #[error("circuit failure threshold must be positive")]
    InvalidCircuitThreshold,
    #[error("no transport is currently available")]
    Offline,
    #[error("transport {0:?} is not configured")]
    UnknownTransport(TransportKind),
    #[error("upstream session id must not be empty")]
    EmptySessionId,
    #[error("remote identity mismatch: expected {expected}, observed {observed}")]
    RemoteIdentityMismatch { expected: String, observed: String },
}

#[derive(Clone, Debug)]
pub struct TransportPool {
    expected_remote_identity: String,
    order: Vec<TransportKind>,
    states: BTreeMap<TransportKind, TransportState>,
    compatibility_reports: BTreeMap<TransportKind, CompatibilityReport>,
    circuit: CircuitConfig,
    active_session: Option<UpstreamSession>,
}

impl TransportPool {
    pub fn new(
        expected_remote_identity: impl Into<String>,
        transports: impl IntoIterator<Item = TransportKind>,
        circuit: CircuitConfig,
    ) -> Result<Self, TransportError> {
        let expected_remote_identity = expected_remote_identity.into();
        if expected_remote_identity.trim().is_empty() {
            return Err(TransportError::EmptyRemoteIdentity);
        }
        if circuit.failure_threshold == 0 {
            return Err(TransportError::InvalidCircuitThreshold);
        }
        let order = transports.into_iter().collect::<Vec<_>>();
        if order.len() != 2
            || !order.contains(&TransportKind::Tailscale)
            || !order.contains(&TransportKind::Cloudflare)
        {
            return Err(TransportError::InvalidTransportSet);
        }
        let states = order
            .iter()
            .copied()
            .map(|kind| (kind, TransportState::default()))
            .collect();
        Ok(Self {
            expected_remote_identity,
            order,
            states,
            compatibility_reports: BTreeMap::new(),
            circuit,
            active_session: None,
        })
    }

    pub fn expected_remote_identity(&self) -> &str {
        &self.expected_remote_identity
    }

    pub fn select(&mut self, now_unix_ms: i64) -> Result<TransportKind, TransportError> {
        if let Some(session) = &self.active_session {
            let state = self
                .states
                .get(&session.transport)
                .ok_or(TransportError::UnknownTransport(session.transport))?;
            if state.phase == CircuitPhase::Closed {
                return Ok(session.transport);
            }
        }
        for prefer_clean in [true, false] {
            for kind in self.order.iter().copied() {
                let state = self
                    .states
                    .get_mut(&kind)
                    .ok_or(TransportError::UnknownTransport(kind))?;
                if prefer_clean && state.last_failure.is_some() {
                    continue;
                }
                if !prefer_clean && state.last_failure.is_none() {
                    continue;
                }
                match state.phase {
                    CircuitPhase::Closed | CircuitPhase::HalfOpen => return Ok(kind),
                    CircuitPhase::Open
                        if state
                            .open_until_unix_ms
                            .is_some_and(|until| until <= now_unix_ms) =>
                    {
                        state.phase = CircuitPhase::HalfOpen;
                        return Ok(kind);
                    }
                    CircuitPhase::Open => {}
                }
            }
        }
        Err(TransportError::Offline)
    }

    pub fn select_session(&mut self, now_unix_ms: i64) -> Result<&UpstreamSession, TransportError> {
        let selected = self.select(now_unix_ms)?;
        self.active_session
            .as_ref()
            .filter(|session| session.transport == selected)
            .ok_or(TransportError::Offline)
    }

    pub fn bind_session(
        &mut self,
        transport: TransportKind,
        session_id: impl Into<String>,
        observed_remote_identity: impl Into<String>,
        now_unix_ms: i64,
    ) -> Result<(), TransportError> {
        self.bind_session_inner(
            transport,
            session_id.into(),
            observed_remote_identity.into(),
            None,
            now_unix_ms,
        )
    }

    pub fn bind_session_with_compatibility(
        &mut self,
        transport: TransportKind,
        session_id: impl Into<String>,
        observed_remote_identity: impl Into<String>,
        compatibility: CompatibilityReport,
        now_unix_ms: i64,
    ) -> Result<(), TransportError> {
        self.bind_session_inner(
            transport,
            session_id.into(),
            observed_remote_identity.into(),
            Some(compatibility),
            now_unix_ms,
        )
    }

    fn bind_session_inner(
        &mut self,
        transport: TransportKind,
        session_id: String,
        observed: String,
        compatibility: Option<CompatibilityReport>,
        now_unix_ms: i64,
    ) -> Result<(), TransportError> {
        if !self.states.contains_key(&transport) {
            return Err(TransportError::UnknownTransport(transport));
        }
        if session_id.trim().is_empty() {
            return Err(TransportError::EmptySessionId);
        }
        if observed != self.expected_remote_identity {
            return Err(TransportError::RemoteIdentityMismatch {
                expected: self.expected_remote_identity.clone(),
                observed,
            });
        }
        self.record_success(transport, None);
        if let Some(report) = &compatibility {
            self.compatibility_reports.insert(transport, report.clone());
        }
        self.active_session = Some(UpstreamSession {
            transport,
            session_id,
            remote_identity: observed,
            initialized_at_unix_ms: now_unix_ms,
            compatibility,
        });
        Ok(())
    }

    pub fn update_active_compatibility(
        &mut self,
        transport: TransportKind,
        compatibility: CompatibilityReport,
    ) -> Result<(), TransportError> {
        let session = self
            .active_session
            .as_mut()
            .filter(|session| session.transport == transport)
            .ok_or(TransportError::Offline)?;
        session.compatibility = Some(compatibility.clone());
        self.compatibility_reports.insert(transport, compatibility);
        Ok(())
    }

    pub fn compatibility_state(&self) -> CompatibilityState {
        match (
            self.compatibility_reports.get(&TransportKind::Tailscale),
            self.compatibility_reports.get(&TransportKind::Cloudflare),
        ) {
            (Some(left), Some(right)) => compare_transport_contracts(left, right),
            _ => CompatibilityState::Compatible,
        }
    }

    pub fn record_compatibility(
        &mut self,
        transport: TransportKind,
        compatibility: CompatibilityReport,
    ) -> Result<(), TransportError> {
        if !self.states.contains_key(&transport) {
            return Err(TransportError::UnknownTransport(transport));
        }
        self.compatibility_reports.insert(transport, compatibility);
        Ok(())
    }

    pub fn alternate(&self, transport: TransportKind) -> Result<TransportKind, TransportError> {
        match transport {
            TransportKind::Tailscale if self.states.contains_key(&TransportKind::Cloudflare) => {
                Ok(TransportKind::Cloudflare)
            }
            TransportKind::Cloudflare if self.states.contains_key(&TransportKind::Tailscale) => {
                Ok(TransportKind::Tailscale)
            }
            _ => Err(TransportError::UnknownTransport(transport)),
        }
    }

    pub fn record_success(&mut self, transport: TransportKind, latency_ms: Option<u64>) {
        if let Some(state) = self.states.get_mut(&transport) {
            state.phase = CircuitPhase::Closed;
            state.consecutive_failures = 0;
            state.open_until_unix_ms = None;
            state.last_latency_ms = latency_ms;
            if let Some(latency_ms) = latency_ms {
                state.latency_window_ms.push(latency_ms);
                if state.latency_window_ms.len() > 32 {
                    state.latency_window_ms.remove(0);
                }
            }
            state.last_failure = None;
        }
    }

    pub fn record_failure(
        &mut self,
        transport: TransportKind,
        failure: TransportFailure,
        now_unix_ms: i64,
    ) {
        let Some(state) = self.states.get_mut(&transport) else {
            return;
        };
        state.consecutive_failures = state.consecutive_failures.saturating_add(1);
        state.last_failure = Some(failure);
        if state.consecutive_failures >= self.circuit.failure_threshold {
            state.phase = CircuitPhase::Open;
            let open_ms = i64::try_from(self.circuit.open_for.as_millis()).unwrap_or(i64::MAX);
            state.open_until_unix_ms = Some(now_unix_ms.saturating_add(open_ms));
        }
        if self
            .active_session
            .as_ref()
            .is_some_and(|session| session.transport == transport)
        {
            self.active_session = None;
        }
    }

    pub fn invalidate_session(&mut self, transport: TransportKind) {
        if self
            .active_session
            .as_ref()
            .is_some_and(|session| session.transport == transport)
        {
            self.active_session = None;
        }
    }

    pub fn active_session(&self) -> Option<&UpstreamSession> {
        self.active_session.as_ref()
    }

    pub fn state(&self, transport: TransportKind) -> Option<&TransportState> {
        self.states.get(&transport)
    }
}
