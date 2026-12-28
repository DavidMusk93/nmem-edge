use super::*;

#[tokio::test]
async fn current_artifact_tools_forward_with_authenticated_scope_and_no_local_write() {
    let rig = Rig::new().await;
    rig.owner.current_contract.store(1, Ordering::Relaxed);
    let gateway = rig.gateway();
    for (name, arguments) in [
        (
            "artifact_add",
            json!({"filename":"notes.md","content":"authored document"}),
        ),
        ("artifact_read", json!({"source_id":"artifact"})),
        (
            "artifact_update",
            json!({"artifact_id":"artifact","base_revision":1,"content":"revision"}),
        ),
    ] {
        let result = gateway.call(context(), name, arguments).await.unwrap();
        assert_eq!(result["_meta"]["nmem-edge"]["execution_source"], "owner");
        assert_eq!(result["_meta"]["owner-marker"], "preserved");
    }
    {
        let calls = rig.owner.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0]["arguments"]["space_id"], "default");
        assert_eq!(calls[1]["arguments"]["space_id"], "default");
        assert!(calls[2]["arguments"].get("space_id").is_none());
    }
    assert_eq!(rig.store.counts().await.unwrap().outbox_pending, 0);
    assert_eq!(rig.store.counts().await.unwrap().operations, 0);
}

#[tokio::test]
async fn missing_or_changed_current_tool_blocks_dispatch_but_not_unrelated_capture() {
    for missing in [false, true] {
        let rig = Rig::new().await;
        rig.owner.current_contract.store(1, Ordering::Relaxed);
        if missing {
            rig.owner.missing_artifact.store(1, Ordering::Relaxed);
        } else {
            rig.owner.drift_artifact.store(1, Ordering::Relaxed);
        }
        let gateway = rig.gateway();
        let error = gateway
            .call(
                context(),
                "artifact_add",
                json!({"filename":"notes.md","content":"document"}),
            )
            .await
            .unwrap_err();
        assert!(error.message.contains("contract is incompatible"));
        if missing {
            let error = gateway
                .call(context(), "artifact_read", json!({"source_id":"artifact"}))
                .await
                .unwrap_err();
            assert!(error.message.contains("contract is incompatible"));
        }
        gateway
            .call(context(), "memory_add", json!({"content":"authored"}))
            .await
            .unwrap();
        assert_eq!(rig.owner.calls.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn current_revision_and_identity_guards_are_validated_and_preserved() {
    let rig = Rig::new().await;
    rig.owner.current_contract.store(1, Ordering::Relaxed);
    let gateway = rig.gateway();
    let revision = format!("memory-state-v1:{}", "a".repeat(64));
    gateway
        .call(
            context(),
            "memory_update",
            json!({
                "memory_id":"memory","expected_revision":revision,"content":"updated"
            }),
        )
        .await
        .unwrap();
    gateway
        .call(
            context(),
            "memory_delete",
            json!({
                "memory_ids":["short"],"expected_memory_ids":{"short":"canonical"}
            }),
        )
        .await
        .unwrap();
    gateway.call(context(), "report_skill_outcome", json!({
        "skill_id":"skill","skill_version":1,"outcome":"completed","request_id":"report-once"
    })).await.unwrap();
    {
        let calls = rig.owner.calls.lock().unwrap();
        assert_eq!(calls[0]["arguments"]["expected_revision"], revision);
        assert_eq!(
            calls[1]["arguments"]["expected_memory_ids"]["short"],
            "canonical"
        );
        assert_eq!(calls[2]["arguments"]["request_id"], "report-once");
    }
    for (name, arguments) in [
        (
            "memory_update",
            json!({"memory_id":"memory","expected_revision":"invalid"}),
        ),
        (
            "memory_delete",
            json!({"memory_ids":["short"],"expected_memory_ids":{"short":1}}),
        ),
        (
            "artifact_update",
            json!({"artifact_id":"artifact","base_revision":0,"content":"bad"}),
        ),
        (
            "artifact_update",
            json!({"artifact_id":"artifact","base_revision":1,"edits":[{"old_text":"x","new_text":"y","extra":true}]}),
        ),
        (
            "artifact_add",
            json!({"filename":"notes.md","content":"doc","space_id":"other"}),
        ),
    ] {
        assert!(
            gateway.call(context(), name, arguments).await.is_err(),
            "{name}"
        );
    }
    assert_eq!(rig.owner.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn owner_only_tools_have_no_offline_backup() {
    let rig = Rig::new().await;
    seed_backup(&rig.store).await;
    rig.owner.status.store(503, Ordering::Relaxed);
    let gateway = rig.gateway();
    let error = gateway
        .call(context(), "artifact_read", json!({"source_id":"artifact"}))
        .await
        .unwrap_err();
    assert!(error.message.contains("no local backup"));
    let error = gateway
        .call(
            context(),
            "artifact_add",
            json!({"filename":"notes.md","content":"document"}),
        )
        .await
        .unwrap_err();
    assert!(error.message.contains("no local backup"));
    assert!(rig.owner.calls.lock().unwrap().is_empty());
    assert_eq!(rig.store.counts().await.unwrap().outbox_pending, 0);
}

#[tokio::test]
async fn owner_only_guards_do_not_silently_degrade_to_local_writes() {
    let rig = Rig::new().await;
    rig.owner.status.store(503, Ordering::Relaxed);
    let gateway = rig.gateway();
    let error = gateway
        .call(
            context(),
            "memory_update",
            json!({
                "memory_id":"memory",
                "expected_revision":format!("memory-state-v1:{}", "a".repeat(64)),
                "content":"updated"
            }),
        )
        .await
        .unwrap_err();
    assert!(error.message.contains("requires the owner"));
    let error = gateway
        .call(
            context(),
            "memory_delete",
            json!({"memory_ids":["short"],"expected_memory_ids":{"short":"canonical"}}),
        )
        .await
        .unwrap_err();
    assert!(error.message.contains("requires the owner"));
    let error = gateway
        .call(context(), "report_skill_outcome", json!({
            "skill_id":"skill","skill_version":1,"outcome":"completed","request_id":"report-once"
        })).await.unwrap_err();
    assert!(error.message.contains("requires the owner"));
    assert_eq!(rig.store.counts().await.unwrap().outbox_pending, 0);
    assert_eq!(rig.store.counts().await.unwrap().operations, 0);
}

#[tokio::test]
async fn owner_only_tools_without_space_argument_require_the_bound_owner_space() {
    let rig = Rig::new().await;
    rig.owner.current_contract.store(1, Ordering::Relaxed);
    let mut other = context();
    other.space_id = "other".to_owned();
    let error = rig
        .gateway()
        .call(
            other,
            "artifact_update",
            json!({
                "artifact_id":"artifact","base_revision":1,"content":"revision"
            }),
        )
        .await
        .unwrap_err();
    assert!(error.message.contains("cannot bind"));
    assert!(rig.owner.calls.lock().unwrap().is_empty());
}
