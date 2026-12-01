use std::time::Duration;

use nmem_edge::sync::compatibility::{
    classify_pinned_tools_contract, CompatibilityState, DirectionCompatibility,
};
use nmem_edge::sync::transport::{
    CircuitConfig, CircuitPhase, TransportFailure, TransportKind, TransportPool,
};
use serde_json::Value;

const TOOLS_FIXTURE: &[u8] = nmem_edge::contract::PINNED_TOOLS_FIXTURE;

#[test]
fn cloudflare_530_opens_only_its_circuit_and_rebinds_a_fresh_tailscale_session() {
    let mut pool = TransportPool::new(
        "remote-primary",
        [TransportKind::Cloudflare, TransportKind::Tailscale],
        CircuitConfig {
            failure_threshold: 1,
            open_for: Duration::from_secs(30),
        },
    )
    .unwrap();

    let first = pool.select(1_000).unwrap();
    assert_eq!(first, TransportKind::Cloudflare);
    pool.bind_session(first, "cloudflare-session", "remote-primary", 1_000)
        .unwrap();
    assert_eq!(
        pool.select_session(1_001).unwrap().session_id,
        "cloudflare-session"
    );

    pool.record_failure(
        TransportKind::Cloudflare,
        TransportFailure::HttpStatus(530),
        1_002,
    );
    assert_eq!(
        pool.state(TransportKind::Cloudflare).unwrap().phase,
        CircuitPhase::Open
    );
    assert_eq!(
        pool.state(TransportKind::Tailscale).unwrap().phase,
        CircuitPhase::Closed
    );
    assert!(pool.active_session().is_none());

    let failover = pool.select(1_003).unwrap();
    assert_eq!(failover, TransportKind::Tailscale);
    pool.bind_session(failover, "tailscale-session", "remote-primary", 1_003)
        .unwrap();
    let rebound = pool.select_session(1_004).unwrap();
    assert_eq!(rebound.transport, TransportKind::Tailscale);
    assert_eq!(rebound.session_id, "tailscale-session");
}

#[test]
fn sessions_are_sticky_and_remote_identity_mismatch_is_rejected() {
    let mut pool = TransportPool::new(
        "remote-primary",
        [TransportKind::Tailscale, TransportKind::Cloudflare],
        CircuitConfig::default(),
    )
    .unwrap();
    let selected = pool.select(10).unwrap();
    pool.bind_session(selected, "session-a", "remote-primary", 10)
        .unwrap();
    assert_eq!(pool.select(11).unwrap(), selected);
    assert_eq!(pool.select_session(11).unwrap().session_id, "session-a");

    let error = pool
        .bind_session(
            TransportKind::Cloudflare,
            "wrong-session",
            "another-remote",
            12,
        )
        .unwrap_err();
    assert!(error.to_string().contains("remote identity"));
    assert_eq!(pool.select_session(13).unwrap().session_id, "session-a");
}

#[test]
fn a_single_failure_prefers_the_clean_alternate_before_circuit_opens() {
    let mut pool = TransportPool::new(
        "remote-primary",
        [TransportKind::Tailscale, TransportKind::Cloudflare],
        CircuitConfig::default(),
    )
    .unwrap();
    assert_eq!(pool.select(10).unwrap(), TransportKind::Tailscale);
    pool.record_failure(TransportKind::Tailscale, TransportFailure::Unreachable, 11);
    assert_eq!(
        pool.state(TransportKind::Tailscale).unwrap().phase,
        CircuitPhase::Closed
    );
    assert_eq!(pool.select(12).unwrap(), TransportKind::Cloudflare);
}

#[test]
fn health_and_latency_windows_are_independent_and_bounded() {
    let mut pool = TransportPool::new(
        "remote-primary",
        [TransportKind::Tailscale, TransportKind::Cloudflare],
        CircuitConfig::default(),
    )
    .unwrap();
    for latency in 0..40 {
        pool.record_success(TransportKind::Tailscale, Some(latency));
    }
    pool.record_success(TransportKind::Cloudflare, Some(999));
    pool.record_failure(
        TransportKind::Cloudflare,
        TransportFailure::HttpStatus(530),
        1_000,
    );

    let tailscale = pool.state(TransportKind::Tailscale).unwrap();
    let cloudflare = pool.state(TransportKind::Cloudflare).unwrap();
    assert_eq!(tailscale.latency_window_ms.len(), 32);
    assert_eq!(tailscale.latency_window_ms[0], 8);
    assert_eq!(cloudflare.latency_window_ms, vec![999]);
    assert_eq!(tailscale.phase, CircuitPhase::Closed);
    assert_eq!(cloudflare.consecutive_failures, 1);
}

#[test]
fn active_transport_session_retains_its_compatibility_report() {
    let fixture: Value = serde_json::from_slice(TOOLS_FIXTURE).unwrap();
    let report = classify_pinned_tools_contract(&fixture, "0.10.91").unwrap();
    let mut pool = TransportPool::new(
        "remote-primary",
        [TransportKind::Tailscale, TransportKind::Cloudflare],
        CircuitConfig::default(),
    )
    .unwrap();

    pool.bind_session_with_compatibility(
        TransportKind::Tailscale,
        "session-with-contract",
        "remote-primary",
        report,
        10,
    )
    .unwrap();

    let retained = pool
        .active_session()
        .unwrap()
        .compatibility
        .as_ref()
        .unwrap();
    assert_eq!(retained.state, CompatibilityState::Compatible);
    assert_eq!(retained.push, DirectionCompatibility::Compatible);
    assert_eq!(retained.pull, DirectionCompatibility::Unchecked);
    assert_eq!(retained.remote_tool_count, 63);
}

#[test]
fn differing_required_contracts_are_split_brain_not_transport_failure() {
    let fixture: Value = serde_json::from_slice(TOOLS_FIXTURE).unwrap();
    let tailscale = classify_pinned_tools_contract(&fixture, "0.10.91").unwrap();
    let mut cloudflare = tailscale.clone();
    cloudflare.required_fingerprint = "f".repeat(64);
    let mut pool = TransportPool::new(
        "remote-primary",
        [TransportKind::Tailscale, TransportKind::Cloudflare],
        CircuitConfig::default(),
    )
    .unwrap();

    pool.bind_session_with_compatibility(
        TransportKind::Tailscale,
        "tailscale-session",
        "remote-primary",
        tailscale,
        10,
    )
    .unwrap();
    pool.bind_session_with_compatibility(
        TransportKind::Cloudflare,
        "cloudflare-session",
        "remote-primary",
        cloudflare,
        11,
    )
    .unwrap();

    assert_eq!(pool.compatibility_state(), CompatibilityState::SplitBrain);
    assert_eq!(
        pool.state(TransportKind::Tailscale).unwrap().phase,
        CircuitPhase::Closed
    );
    assert_eq!(
        pool.state(TransportKind::Cloudflare).unwrap().phase,
        CircuitPhase::Closed
    );
}
