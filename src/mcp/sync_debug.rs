use std::convert::Infallible;
use std::net::SocketAddr;
use std::time::Duration;

use axum::extract::{ConnectInfo, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::stream;
use serde_json::{json, Value};

use crate::observability::{process_peak_resident_memory_bytes, process_resident_memory_bytes};

use super::passport::capability_passport_from_snapshot;
use super::{
    response, service_snapshot, status_auth_error, status_principal, AppState, STATUS_STORE_TIMEOUT,
};

const DASHBOARD: &str = include_str!("../../assets/sync-dashboard.html");
const RECENT_OPERATION_LIMIT: usize = 24;
const MAX_OPERATION_ID_BYTES: usize = 128;

pub(super) async fn sync_status(
    State(state): State<AppState>,
    connect: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
) -> Response {
    let principal = match status_principal(&state, connect, &headers) {
        Ok(principal) => principal,
        Err(response) => return *response,
    };
    response(
        StatusCode::OK,
        "application/json",
        serde_json::to_vec(&status_payload(&state, &principal).await).unwrap_or_default(),
        None,
        None,
    )
}

pub(super) async fn sync_events(
    State(state): State<AppState>,
    connect: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
) -> Response {
    let principal = match status_principal(&state, connect, &headers) {
        Ok(principal) => principal,
        Err(response) => return *response,
    };
    let events = stream::unfold(
        (state, principal, true),
        |(state, principal, first)| async move {
            if !first {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            let payload = serde_json::to_string(&status_payload(&state, &principal).await)
                .unwrap_or_else(|_| "{}".to_string());
            let event = Event::default()
                .event("sync")
                .retry(Duration::from_secs(1))
                .data(payload);
            Some((Ok::<_, Infallible>(event), (state, principal, false)))
        },
    );
    Sse::new(events)
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("sync-heartbeat"),
        )
        .into_response()
}

pub(super) async fn operation_status(
    State(state): State<AppState>,
    Path(operation_id): Path<String>,
    connect: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
) -> Response {
    let principal = match status_principal(&state, connect, &headers) {
        Ok(principal) => principal,
        Err(response) => return *response,
    };
    if operation_id.is_empty() || operation_id.len() > MAX_OPERATION_ID_BYTES {
        return response(
            StatusCode::BAD_REQUEST,
            "application/json",
            br#"{"error":"operation id is invalid"}"#.to_vec(),
            None,
            None,
        );
    }
    let Some(store) = &state.store else {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            "application/json",
            br#"{"error":"operation status unavailable"}"#.to_vec(),
            None,
            None,
        );
    };
    let status = tokio::time::timeout(
        STATUS_STORE_TIMEOUT,
        store.mutation_status(&operation_id, &principal.id, &principal.spaces),
    )
    .await;
    match status {
        Ok(Ok(Some(status))) => response(
            StatusCode::OK,
            "application/json",
            serde_json::to_vec(&status).unwrap_or_default(),
            None,
            None,
        ),
        Ok(Ok(None)) => response(
            StatusCode::NOT_FOUND,
            "application/json",
            br#"{"error":"operation not found"}"#.to_vec(),
            None,
            None,
        ),
        Ok(Err(_)) | Err(_) => response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "application/json",
            br#"{"error":"operation status unavailable"}"#.to_vec(),
            None,
            None,
        ),
    }
}

pub(super) async fn sync_ui(
    State(state): State<AppState>,
    connect: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
) -> Response {
    if let Some(response) = status_auth_error(&state, connect, &headers) {
        return response;
    }
    response(
        StatusCode::OK,
        "text/html; charset=utf-8",
        DASHBOARD.as_bytes().to_vec(),
        None,
        None,
    )
}

async fn status_payload(state: &AppState, principal: &crate::auth::Principal) -> Value {
    let progress = state.sync_status.snapshot();
    let snapshot = service_snapshot(state).await;
    let passport =
        capability_passport_from_snapshot(state, &principal.default_space, &snapshot).await;
    let mut payload = serde_json::to_value(progress).unwrap_or_else(|_| json!({}));
    if let Some(payload) = payload.as_object_mut() {
        payload.insert("revision".to_string(), json!(crate::BUILD_REVISION));
        if state.config.owner_gateway() {
            if let (Some(store), Some(identity)) = (&state.store, &state.config.remote_identity) {
                let repair =
                    tokio::time::timeout(STATUS_STORE_TIMEOUT, store.cache_repair_status(identity))
                        .await;
                payload.insert(
                    "incremental".into(),
                    match repair {
                        Ok(Ok(status)) => serde_json::to_value(status).unwrap_or(Value::Null),
                        _ => Value::Null,
                    },
                );
                payload.insert("change_log_complete".into(), json!(false));
                payload.insert("full_fallback_min_interval_seconds".into(), json!(86400));
            }
        }
        payload.insert(
            "capability_passport".to_string(),
            serde_json::to_value(passport).unwrap_or_else(|_| json!({})),
        );
        let store = snapshot.store;
        payload.insert(
            "resources".to_string(),
            json!({
                "resident_memory_bytes": process_resident_memory_bytes(),
                "peak_resident_memory_bytes": process_peak_resident_memory_bytes(),
                "database_bytes": store.as_ref().map(|metrics| metrics.database_bytes),
                "wal_bytes": store.as_ref().map(|metrics| metrics.wal_bytes),
                "freelist_bytes": store.as_ref().map(|metrics| metrics.freelist_bytes),
                "retained_snapshots": store.as_ref().map(|metrics| metrics.retained_snapshots),
                "retained_decisions": store.as_ref().map(|metrics| metrics.retained_decisions),
                "retained_attempts": store.as_ref().map(|metrics| metrics.retained_attempts),
                "objects": store.as_ref().map(|metrics| metrics.objects),
                "pending": store.as_ref().map(|metrics| metrics.outbox_pending),
                "unresolved_conflicts": store
                    .as_ref()
                    .map(|metrics| metrics.unresolved_conflicts),
            }),
        );
        let (recent_operations, recent_operations_available) = match &state.store {
            Some(store) => match tokio::time::timeout(
                STATUS_STORE_TIMEOUT,
                store.recent_mutation_statuses(
                    &principal.id,
                    &principal.spaces,
                    RECENT_OPERATION_LIMIT,
                ),
            )
            .await
            {
                Ok(Ok(operations)) => (operations, true),
                Ok(Err(_)) | Err(_) => (Vec::new(), false),
            },
            None => (Vec::new(), false),
        };
        payload.insert(
            "recent_operations".to_string(),
            serde_json::to_value(recent_operations).unwrap_or_else(|_| json!([])),
        );
        payload.insert(
            "recent_operations_available".to_string(),
            json!(recent_operations_available),
        );
    }
    payload
}
