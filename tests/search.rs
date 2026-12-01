use nmem_edge::store::{MemoryAddRequest, MutationFault, SearchQuery, Store};
use tempfile::TempDir;

fn memory(
    receipt: &str,
    edge: &str,
    space: &str,
    content: &str,
    labels: &[&str],
    recorded_at: i64,
) -> MemoryAddRequest {
    MemoryAddRequest {
        receipt_id: receipt.to_string(),
        edge_id: Some(edge.to_string()),
        space_id: space.to_string(),
        content: content.to_string(),
        title: Some(content.to_string()),
        labels: labels.iter().map(|value| (*value).to_string()).collect(),
        unit_type: Some("learning".to_string()),
        recorded_at_unix_ms: recorded_at,
        event_start: Some(format!("2026-10-0{}", recorded_at)),
    }
}

#[tokio::test]
async fn bm25_ranks_unique_terms_and_honors_all_filters() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    for request in [
        memory(
            "r1",
            "edge-1",
            "space-a",
            "quasar quasar quasar sqlite durability",
            &["db", "critical"],
            1,
        ),
        memory("r2", "edge-2", "space-a", "quasar appears once", &["db"], 2),
        memory(
            "r3",
            "edge-3",
            "space-b",
            "quasar quasar quasar quasar",
            &["db", "critical"],
            3,
        ),
    ] {
        store
            .memory_add(request, MutationFault::None)
            .await
            .unwrap();
    }

    let results = store
        .memory_search(SearchQuery {
            query: Some("quasar".to_string()),
            space_id: "space-a".to_string(),
            labels: vec!["db".to_string(), "critical".to_string()],
            unit_types: vec![],
            temporal_contexts: vec![],
            metadata_filters: Default::default(),
            recorded_from_unix_ms: Some(1),
            recorded_to_unix_ms: Some(1),
            event_start_from: Some("2026-10-01".to_string()),
            event_start_to: Some("2026-10-01".to_string()),
            confidence_threshold: 0.0,
            limit: 1,
        })
        .await
        .unwrap();
    assert_eq!(results.results.len(), 1);
    assert_eq!(results.results[0].edge_id, "edge-1");
    assert_eq!(results.results[0].retrieval_mode, "local_bm25");
    assert_eq!(results.receipt.examined, 1);
    assert_eq!(results.receipt.matched, 1);

    let unfiltered = store
        .memory_search(SearchQuery {
            query: Some("quasar".to_string()),
            space_id: "space-a".to_string(),
            labels: vec![],
            unit_types: vec![],
            temporal_contexts: vec![],
            metadata_filters: Default::default(),
            recorded_from_unix_ms: None,
            recorded_to_unix_ms: None,
            event_start_from: None,
            event_start_to: None,
            confidence_threshold: 0.0,
            limit: 2,
        })
        .await
        .unwrap();
    let relevances = unfiltered
        .results
        .iter()
        .map(|result| result.relevance)
        .collect::<Vec<_>>();
    assert!(relevances[0] > relevances[1]);
    let threshold = (relevances[0] + relevances[1]) / 2.0;
    let expected_id = unfiltered.results[0].edge_id.clone();
    let thresholded = store
        .memory_search(SearchQuery {
            confidence_threshold: threshold,
            limit: 1,
            ..SearchQuery {
                query: Some("quasar".to_string()),
                space_id: "space-a".to_string(),
                labels: vec![],
                unit_types: vec![],
                temporal_contexts: vec![],
                metadata_filters: Default::default(),
                recorded_from_unix_ms: None,
                recorded_to_unix_ms: None,
                event_start_from: None,
                event_start_to: None,
                confidence_threshold: 0.0,
                limit: 2,
            }
        })
        .await
        .unwrap();
    assert_eq!(thresholded.results[0].edge_id, expected_id);
    assert_eq!(thresholded.receipt.examined, 2);
    assert_eq!(thresholded.receipt.matched, 1);
    assert_eq!(thresholded.receipt.returned, 1);

    let recent_with_strict_threshold = store
        .memory_search(SearchQuery {
            query: None,
            space_id: "space-a".to_string(),
            labels: vec![],
            unit_types: vec![],
            temporal_contexts: vec![],
            metadata_filters: Default::default(),
            recorded_from_unix_ms: None,
            recorded_to_unix_ms: None,
            event_start_from: None,
            event_start_to: None,
            confidence_threshold: 0.6,
            limit: 1,
        })
        .await
        .unwrap();
    assert!(recent_with_strict_threshold.results.is_empty());
    assert_eq!(recent_with_strict_threshold.receipt.examined, 2);
    assert_eq!(recent_with_strict_threshold.receipt.matched, 0);
    assert_eq!(recent_with_strict_threshold.receipt.omitted, 0);
}

#[tokio::test]
async fn memory_add_search_fake_effect_and_restart_form_one_vertical_slice() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("state");
    let store = Store::open(&root).unwrap();
    let added = store
        .memory_add(
            memory(
                "receipt-vertical",
                "edge-vertical",
                "space-a",
                "restartable vertical needle",
                &["slice"],
                4,
            ),
            MutationFault::None,
        )
        .await
        .unwrap();
    let claim = store.claim_outbox(store.fence()).await.unwrap().unwrap();
    assert_eq!(claim.edge_id, added.edge_id);
    store
        .complete_outbox(&claim, "fake-effect-ok")
        .await
        .unwrap();
    drop(store);

    let reopened = Store::open(&root).unwrap();
    let results = reopened
        .memory_search(SearchQuery {
            query: Some("needle".to_string()),
            space_id: "space-a".to_string(),
            labels: vec![],
            unit_types: vec![],
            temporal_contexts: vec![],
            metadata_filters: Default::default(),
            recorded_from_unix_ms: None,
            recorded_to_unix_ms: None,
            event_start_from: None,
            event_start_to: None,
            confidence_threshold: 0.0,
            limit: 20,
        })
        .await
        .unwrap();
    assert_eq!(results.results.len(), 1);
    assert_eq!(results.results[0].edge_id, "edge-vertical");
    assert_eq!(reopened.counts().await.unwrap().outbox_applied, 1);
}

#[tokio::test]
async fn startup_verifies_fts5_and_projection_rebuild_is_deterministic() {
    let temp = TempDir::new().unwrap();
    let store = Store::open(temp.path().join("state")).unwrap();
    store
        .memory_add(
            memory(
                "receipt-rebuild",
                "edge-rebuild",
                "space-a",
                "projection rebuild marker",
                &["index"],
                5,
            ),
            MutationFault::None,
        )
        .await
        .unwrap();
    let before = store.canonical_digest().await.unwrap();
    store.rebuild_search_projection().await.unwrap();
    store.verify_integrity().await.unwrap();
    assert_eq!(before, store.canonical_digest().await.unwrap());
    assert_eq!(
        store
            .memory_search(SearchQuery {
                query: Some("marker".to_string()),
                space_id: "space-a".to_string(),
                labels: vec![],
                unit_types: vec![],
                temporal_contexts: vec![],
                metadata_filters: Default::default(),
                recorded_from_unix_ms: None,
                recorded_to_unix_ms: None,
                event_start_from: None,
                event_start_to: None,
                confidence_threshold: 0.0,
                limit: 20,
            })
            .await
            .unwrap()
            .results
            .len(),
        1
    );
}
