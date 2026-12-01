use std::io::{Cursor, Write};

use nmem_edge::contract::generate_minimal_export_v3;
use nmem_edge::store::{ImportLimits, ImportMode, PublicationFault, Store, StoreError};
use serde_json::{json, Value};
use tempfile::TempDir;
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipArchive, ZipWriter};

fn rewrite_archive<F>(source: &[u8], mut edit: F) -> Vec<u8>
where
    F: FnMut(&str, &[u8]) -> Option<(String, Vec<u8>, SimpleFileOptions)>,
{
    let mut input = ZipArchive::new(Cursor::new(source)).unwrap();
    let mut output = ZipWriter::new(Cursor::new(Vec::new()));
    for index in 0..input.len() {
        let mut entry = input.by_index(index).unwrap();
        let mut body = Vec::new();
        std::io::copy(&mut entry, &mut body).unwrap();
        if let Some((name, body, options)) = edit(entry.name(), &body) {
            output.start_file(name, options).unwrap();
            output.write_all(&body).unwrap();
        }
    }
    output.finish().unwrap().into_inner()
}

fn archive_with_snapshot_metadata() -> Vec<u8> {
    rewrite_archive(&generate_minimal_export_v3().unwrap(), |name, body| {
        let options = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Stored)
            .unix_permissions(0o600);
        let body = if name == "manifest.json" {
            let mut manifest: Value = serde_json::from_slice(body).unwrap();
            manifest["checkpoint"] = json!("checkpoint-1");
            manifest["complete"] = json!(true);
            serde_json::to_vec(&manifest).unwrap()
        } else {
            body.to_vec()
        };
        Some((name.to_string(), body, options))
    })
}

fn archive_with_empty_entity_space() -> Vec<u8> {
    rewrite_archive(&archive_with_snapshot_metadata(), |name, body| {
        let options = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Stored)
            .unix_permissions(0o600);
        let body = if name == "nodes/Entity.jsonl" {
            serde_json::to_vec(&json!({
                "id": "fixture-entity",
                "space_id": "",
                "name": "Fixture Entity",
                "entity_type": "CONCEPT"
            }))
            .unwrap()
        } else {
            body.to_vec()
        };
        Some((name.to_string(), body, options))
    })
}

#[tokio::test]
async fn completeness_requires_every_declared_export_family() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let archive = rewrite_archive(&archive_with_snapshot_metadata(), |name, body| {
        if name == "nodes/Memory.jsonl" {
            return None;
        }
        Some((
            name.to_string(),
            body.to_vec(),
            SimpleFileOptions::default()
                .compression_method(CompressionMethod::Stored)
                .unix_permissions(0o600),
        ))
    });

    let error = store
        .import_archive(
            archive,
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::InvalidArchive(_)));
    assert!(error
        .to_string()
        .contains("claims completeness without every required export family"));
}

#[tokio::test]
async fn malicious_archives_are_rejected_before_publication() {
    let cases = [("traversal", "../escape"), ("absolute", "/absolute")];
    for (case, malicious_name) in cases {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        let mut archive = ZipWriter::new(Cursor::new(Vec::new()));
        let options = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Stored)
            .unix_permissions(0o600);
        archive.start_file("manifest.json", options).unwrap();
        archive
            .write_all(
                br#"{"format":"nowledge-mem-export","format_version":3,"remote_identity":"remote-primary","checkpoint":"c","complete":true}"#,
            )
            .unwrap();
        archive.start_file(malicious_name, options).unwrap();
        archive.write_all(b"bad").unwrap();
        let bytes = archive.finish().unwrap().into_inner();
        let error = store
            .import_archive(
                bytes,
                "remote-primary",
                ImportMode::Bootstrap,
                ImportLimits::default(),
                PublicationFault::None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, StoreError::InvalidArchive(_)),
            "{case}: {error}"
        );
        assert_eq!(store.counts().await.unwrap().objects, 0);
    }

    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let mut archive = ZipWriter::new(Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default()
        .compression_method(CompressionMethod::Stored)
        .unix_permissions(0o600);
    archive.start_file("manifest.json", options).unwrap();
    archive.write_all(b"first").unwrap();
    archive.start_file("manifest.jsox", options).unwrap();
    archive.write_all(b"second").unwrap();
    let mut bytes = archive.finish().unwrap().into_inner();
    for offset in 0..=bytes.len() - "manifest.jsox".len() {
        if &bytes[offset..offset + "manifest.jsox".len()] == b"manifest.jsox" {
            bytes[offset..offset + "manifest.jsox".len()].copy_from_slice(b"manifest.json");
        }
    }
    let error = store
        .import_archive(
            bytes,
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::InvalidArchive(_)));

    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    let mut archive = ZipWriter::new(Cursor::new(Vec::new()));
    let symlink = SimpleFileOptions::default().unix_permissions(0o120777);
    archive.start_file("manifest.json", symlink).unwrap();
    archive.write_all(b"target").unwrap();
    let error = store
        .import_archive(
            archive.finish().unwrap().into_inner(),
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::InvalidArchive(_)));
}

#[tokio::test]
async fn archive_count_size_and_ratio_limits_are_enforced() {
    let bytes = archive_with_snapshot_metadata();
    for limits in [
        ImportLimits {
            max_entries: 1,
            ..ImportLimits::default()
        },
        ImportLimits {
            max_total_uncompressed: 10,
            ..ImportLimits::default()
        },
        ImportLimits {
            max_entry_uncompressed: 10,
            ..ImportLimits::default()
        },
        ImportLimits {
            max_compression_ratio: 0,
            ..ImportLimits::default()
        },
    ] {
        let temp = TempDir::new().unwrap();
        let store = Store::open(temp.path().join("state")).unwrap();
        assert!(matches!(
            store
                .import_archive(
                    bytes.clone(),
                    "remote-primary",
                    ImportMode::Bootstrap,
                    limits,
                    PublicationFault::None,
                )
                .await,
            Err(StoreError::InvalidArchive(_))
        ));
        assert_eq!(store.counts().await.unwrap().objects, 0);
    }
}

#[tokio::test]
async fn deterministic_bootstrap_imports_all_families_and_recovers_publication() {
    let bytes = archive_with_snapshot_metadata();
    let first_temp = TempDir::new().unwrap();
    let first_root = first_temp.path().join("state");
    let first = Store::open(&first_root).unwrap();
    let error = first
        .import_archive(
            bytes.clone(),
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::AfterOldRenamed,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, StoreError::Injected(_)));
    drop(first);
    let recovered = Store::open(&first_root).unwrap();
    assert!(recovered.is_admitted().await.unwrap());
    let first_digest = recovered.canonical_digest().await.unwrap();
    let first_counts = recovered.counts().await.unwrap();
    assert!(first_counts.objects >= 8);
    assert!(first_counts.relationships >= 13);

    let second_temp = TempDir::new().unwrap();
    let second = Store::open(second_temp.path().join("state")).unwrap();
    second
        .import_archive(
            bytes,
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();
    assert_eq!(first_counts, second.counts().await.unwrap());
    assert_eq!(first_digest, second.canonical_digest().await.unwrap());
}

#[tokio::test]
async fn repair_merge_preserves_post_snapshot_local_writes_and_rejects_replacement() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .memory_add(
            nmem_edge::store::MemoryAddRequest {
                receipt_id: "local-receipt".to_string(),
                edge_id: Some("local-edge".to_string()),
                space_id: "fixture-space".to_string(),
                content: "local write after snapshot".to_string(),
                title: None,
                labels: vec![],
                unit_type: None,
                recorded_at_unix_ms: 10,
                event_start: None,
            },
            nmem_edge::store::MutationFault::None,
        )
        .await
        .unwrap();
    store
        .import_archive(
            archive_with_snapshot_metadata(),
            "remote-primary",
            ImportMode::Repair,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();
    let counts = store.counts().await.unwrap();
    assert!(counts.objects >= 9);
    assert_eq!(counts.receipts, 1);
    assert_eq!(counts.events, 1);
    assert_eq!(counts.outbox_pending, 1);
    assert!(matches!(
        store
            .import_archive(
                archive_with_snapshot_metadata(),
                "remote-primary",
                ImportMode::Bootstrap,
                ImportLimits::default(),
                PublicationFault::None,
            )
            .await,
        Err(StoreError::AlreadyAdmitted)
    ));
}

#[tokio::test]
async fn verified_snapshot_maps_stable_memory_id_and_ignores_volatile_remote_fields() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .import_archive(
            archive_with_empty_entity_space(),
            "remote-primary",
            ImportMode::Bootstrap,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();
    store
        .memory_add(
            nmem_edge::store::MemoryAddRequest {
                receipt_id: "snapshot-local-receipt".to_string(),
                edge_id: Some("snapshot-local-memory".to_string()),
                space_id: "fixture-space".to_string(),
                content: "stable semantic content".to_string(),
                title: Some("Stable title".to_string()),
                labels: vec![],
                unit_type: Some("learning".to_string()),
                recorded_at_unix_ms: 10,
                event_start: None,
            },
            nmem_edge::store::MutationFault::None,
        )
        .await
        .unwrap();
    let archive = rewrite_archive(&archive_with_empty_entity_space(), |name, body| {
        let options = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Stored)
            .unix_permissions(0o600);
        let body = match name {
            "manifest.json" => {
                let mut manifest: Value = serde_json::from_slice(body).unwrap();
                manifest["export_id"] = json!("snapshot-after-local-write");
                serde_json::to_vec(&manifest).unwrap()
            }
            "nodes/Memory.jsonl" => serde_json::to_vec(&json!({
                "id": "snapshot-local-memory",
                "space_id": "fixture-space",
                "title": "Stable title",
                "content": "stable semantic content",
                "unit_type": "learning",
                "importance": 0.5,
                "created_at": "2000-01-01T00:00:00Z",
                "updated_at": "2099-01-01T00:00:00Z",
                "access_count": 999
            }))
            .unwrap(),
            _ => body.to_vec(),
        };
        Some((name.to_string(), body, options))
    });

    let snapshot = store
        .verified_snapshot_from_archive(archive, "remote-primary", 20, ImportLimits::default())
        .await
        .unwrap();
    let remote = &snapshot.objects["snapshot-local-memory"];
    let local = store
        .read_object("fixture-space", "snapshot-local-memory")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(remote.remote_id.as_deref(), Some("snapshot-local-memory"));
    assert_eq!(remote.canonical_digest, local.canonical_digest);
    let entity = snapshot
        .objects
        .values()
        .find(|object| object.remote_id.as_deref() == Some("fixture-entity"))
        .unwrap();
    assert_eq!(entity.space_id, "default");
    assert_eq!(entity.canonical["space_id"], "default");
    assert!(snapshot.complete_families.contains("Memory"));
}

#[tokio::test]
async fn incomplete_repair_snapshot_never_creates_tombstones() {
    let bytes = rewrite_archive(&archive_with_snapshot_metadata(), |name, body| {
        let options = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Stored)
            .unix_permissions(0o600);
        let body = if name == "manifest.json" {
            let mut manifest: Value = serde_json::from_slice(body).unwrap();
            manifest["complete"] = json!(false);
            serde_json::to_vec(&manifest).unwrap()
        } else {
            body.to_vec()
        };
        Some((name.to_string(), body, options))
    });
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .import_archive(
            bytes,
            "remote-primary",
            ImportMode::Repair,
            ImportLimits::default(),
            PublicationFault::None,
        )
        .await
        .unwrap();
    assert_eq!(store.counts().await.unwrap().tombstones, 0);
}
