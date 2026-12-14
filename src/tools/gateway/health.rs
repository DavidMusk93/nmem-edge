//! Bounded, process-local evidence from completed foreground owner attempts.
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

use crate::observability::TransportStatus;
use crate::sync::transport::TransportKind;

const MAX_OBSERVATION_AGE: Duration = Duration::from_secs(5 * 60);

#[derive(Default)]
pub(super) struct OwnerHealth(Mutex<[Option<(Instant, TransportStatus)>; 2]>);

impl OwnerHealth {
    pub(super) fn record(&self, kind: TransportKind, status: TransportStatus) {
        let index = match kind {
            TransportKind::Tailscale => 0,
            TransportKind::Cloudflare => 1,
        };
        if let Ok(mut observations) = self.0.lock() {
            observations[index] = Some((Instant::now(), status));
        }
    }

    pub(super) fn snapshot(&self, now: Instant) -> [TransportStatus; 2] {
        let Ok(observations) = self.0.lock() else {
            return [TransportStatus::Unknown; 2];
        };
        observations.map(|observation| match observation {
            Some((observed_at, status))
                if now.saturating_duration_since(observed_at) < MAX_OBSERVATION_AGE =>
            {
                status
            }
            _ => TransportStatus::Unknown,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_health_expires_without_changing_unobserved_paths() {
        let health = OwnerHealth::default();
        assert_eq!(
            health.snapshot(Instant::now()),
            [TransportStatus::Unknown; 2]
        );
        health.record(TransportKind::Tailscale, TransportStatus::Healthy);
        let now = Instant::now();
        assert_eq!(
            health.snapshot(now),
            [TransportStatus::Healthy, TransportStatus::Unknown]
        );
        assert_eq!(
            health.snapshot(now + MAX_OBSERVATION_AGE),
            [TransportStatus::Unknown; 2]
        );
        health.record(TransportKind::Cloudflare, TransportStatus::Down);
        assert_eq!(
            health.snapshot(Instant::now()),
            [TransportStatus::Healthy, TransportStatus::Down]
        );
    }
}
