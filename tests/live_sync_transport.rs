use std::path::PathBuf;
use std::time::Duration;

use nmem_edge::store::Store;
use nmem_edge::sync::compatibility::DirectionCompatibility;
use nmem_edge::sync::http::HttpRemoteReplica;
use nmem_edge::sync::transport::TransportKind;
use nmem_edge::sync::RemoteReplica;
use tempfile::TempDir;

fn required(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is required"))
}

#[tokio::test]
#[ignore = "requires explicitly supplied live synchronization credentials and endpoints"]
async fn both_live_transports_initialize_and_export_without_mutation() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let identity = required("NMEM_EDGE_LIVE_REMOTE_IDENTITY");
    let remote = HttpRemoteReplica::new(
        store,
        &identity,
        &required("NMEM_EDGE_LIVE_TAILSCALE_URL"),
        &required("NMEM_EDGE_LIVE_CLOUDFLARE_URL"),
        &PathBuf::from(required("NMEM_EDGE_LIVE_CREDENTIAL_FILE")),
        Duration::from_secs(60),
    )
    .unwrap();

    let mut required_fingerprint = None;
    for (index, transport) in [TransportKind::Tailscale, TransportKind::Cloudflare]
        .into_iter()
        .enumerate()
    {
        let session = remote.initialize(transport).await.unwrap();
        assert_eq!(session.remote_identity, identity);
        assert_eq!(
            session.compatibility.push,
            DirectionCompatibility::Compatible
        );
        match &required_fingerprint {
            Some(expected) => {
                assert_eq!(expected, &session.compatibility.required_fingerprint);
            }
            None => {
                required_fingerprint = Some(session.compatibility.required_fingerprint.clone());
            }
        }
        let snapshot = remote.export(&session, 1_000 + index as i64).await.unwrap();
        assert_eq!(snapshot.remote_identity, identity);
        assert!(snapshot.complete_families.contains("Memory"));
        assert!(!snapshot.objects.is_empty());
    }
}
