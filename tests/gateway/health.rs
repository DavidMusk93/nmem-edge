use super::*;
use axum::body::{to_bytes, Body};
use axum::extract::ConnectInfo;
use axum::http::Request;
use nmem_edge::auth::{Authenticator, CredentialStore, Principal};
use nmem_edge::mcp::McpService;
use tower::ServiceExt;

fn service(rig: &Rig, gateway: Arc<OwnerGateway>) -> Router {
    let principal = Principal::new("local", "default", ["default"], "agent", "test").unwrap();
    // The handler already owns the loopback mock endpoints. The service's
    // production configuration still passes the normal endpoint safety gate.
    let mut config = rig.config.clone();
    config.remote_tailscale_url = Some("https://owner.example/mcp".to_owned());
    config.remote_cloudflare_url = Some("https://alternate.example/mcp".to_owned());
    McpService::new(
        config,
        Authenticator::new(principal, CredentialStore::default()),
        gateway,
    )
    .unwrap()
    .router()
}

async fn status(app: &Router, path: &str) -> String {
    let mut request = Request::builder().uri(path).body(Body::empty()).unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:41000".parse::<std::net::SocketAddr>().unwrap(),
    ));
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    String::from_utf8(
        to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap()
}

#[tokio::test]
async fn foreground_health_reaches_readiness_metrics_and_passport_without_export() {
    let mut rig = Rig::new().await;
    let stalled = Rig::new().await;
    stalled
        .owner
        .preparation_delay_ms
        .store(60_000, Ordering::Relaxed);
    rig.config.remote_cloudflare_url = stalled.config.remote_cloudflare_url.clone();
    let gateway = Arc::new(rig.gateway());
    let app = service(&rig, gateway.clone());
    let before: Value = serde_json::from_str(&status(&app, "/readyz").await).unwrap();
    assert_eq!(
        before["transports"],
        json!({"tailscale":"unknown","cloudflare":"unknown"})
    );
    gateway
        .call(context(), "get_memory_by_id", json!({"memory_id":"remote"}))
        .await
        .unwrap();
    let ready: Value = serde_json::from_str(&status(&app, "/readyz").await).unwrap();
    assert_eq!(
        ready["transports"],
        json!({"tailscale":"healthy","cloudflare":"unknown"})
    );
    assert_eq!(ready["synchronization"]["enabled"], false);
    assert_eq!(ready["synchronization"]["lag_generations"], Value::Null);
    let metrics = status(&app, "/metrics").await;
    assert!(
        metrics.contains("nmem_edge_transport_state{transport=\"tailscale\",state=\"healthy\"} 1")
    );
    assert!(
        metrics.contains("nmem_edge_transport_state{transport=\"cloudflare\",state=\"unknown\"} 1")
    );
    let debug: Value = serde_json::from_str(&status(&app, "/debug/sync").await).unwrap();
    assert_eq!(
        debug["capability_passport"]["dimensions"]["remote_convergence"]["tailscale"],
        "healthy"
    );
    assert_eq!(rig.owner.calls.lock().unwrap().len(), 1);
    assert_eq!(rig.owner.exports.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn foreground_failure_and_recovery_preserve_independent_paths() {
    let mut rig = Rig::new().await;
    let alternate = Rig::new().await;
    rig.config.remote_cloudflare_url = alternate.config.remote_cloudflare_url.clone();
    rig.owner.status.store(503, Ordering::Relaxed);
    let gateway = Arc::new(rig.gateway());
    let app = service(&rig, gateway.clone());
    gateway
        .call(context(), "get_memory_by_id", json!({"memory_id":"remote"}))
        .await
        .unwrap();
    let ready: Value = serde_json::from_str(&status(&app, "/readyz").await).unwrap();
    assert_eq!(
        ready["transports"],
        json!({"tailscale":"down","cloudflare":"healthy"})
    );
    alternate.owner.status.store(503, Ordering::Relaxed);
    rig.owner.status.store(0, Ordering::Relaxed);
    gateway
        .call(context(), "get_memory_by_id", json!({"memory_id":"remote"}))
        .await
        .unwrap();
    let ready: Value = serde_json::from_str(&status(&app, "/readyz").await).unwrap();
    assert_eq!(
        ready["transports"],
        json!({"tailscale":"healthy","cloudflare":"down"})
    );
    rig.owner.domain_error.store(1, Ordering::Relaxed);
    assert_eq!(
        gateway
            .call(
                context(),
                "get_memory_by_id",
                json!({"memory_id":"missing"})
            )
            .await
            .unwrap()["isError"],
        true
    );
    let ready: Value = serde_json::from_str(&status(&app, "/readyz").await).unwrap();
    assert_eq!(ready["transports"]["tailscale"], "healthy");
    rig.owner.status.store(403, Ordering::Relaxed);
    assert!(gateway
        .call(context(), "get_memory_by_id", json!({"memory_id":"remote"}))
        .await
        .is_err());
    let ready: Value = serde_json::from_str(&status(&app, "/readyz").await).unwrap();
    assert_eq!(ready["transports"]["tailscale"], "degraded");
    assert_eq!(ready["ready"], true);
    rig.owner.status.store(503, Ordering::Relaxed);
    assert!(gateway
        .call(context(), "get_memory_by_id", json!({"memory_id":"remote"}))
        .await
        .is_err());
    let ready: Value = serde_json::from_str(&status(&app, "/readyz").await).unwrap();
    assert_eq!(
        ready["transports"],
        json!({"tailscale":"down","cloudflare":"down"})
    );
}

#[tokio::test]
async fn gateway_store_generations_do_not_report_legacy_convergence_lag() {
    let rig = Rig::new().await;
    let temp = TempDir::new().unwrap();
    let state_root = temp.path().join("state");
    {
        let store = Store::open(&state_root).unwrap();
        seed_backup(&store).await;
    }
    let mut config = rig.config.clone();
    config.state_root = state_root;
    config.remote_tailscale_url = Some("https://owner.example/mcp".to_owned());
    config.remote_cloudflare_url = Some("https://alternate.example/mcp".to_owned());
    let app = McpService::production(config).unwrap().router();
    let ready: Value = serde_json::from_str(&status(&app, "/readyz").await).unwrap();
    assert!(ready["local"]["store_generation"].as_u64().unwrap() > 0);
    assert_eq!(ready["synchronization"]["lag_generations"], Value::Null);
    let metrics = status(&app, "/metrics").await;
    assert!(metrics.contains("nmem_edge_remote_convergence_applicable 0"));
    assert!(!metrics
        .lines()
        .any(|line| line.starts_with("nmem_edge_store_sync_lag_generations ")));
}
