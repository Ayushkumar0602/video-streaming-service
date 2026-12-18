//! ABR config, deep-link `/watch/{id}`, and playback-plane health/metrics handlers.

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::Json;
use serde::Serialize;
use stream_core::{authorize_tenant_access, CoreError, StorageKeys, VideoStatus};
use stream_http_core::{probe_readiness, render_prometheus_response, ApiError, ReadinessResponse};

use super::common::{authorize_stream_access, StreamAuthQuery};
use super::signing::resolve_effective_delivery;
use crate::PlaybackState;

/// `GET /v1/videos/{id}/abr-config` returns the active YouTube-grade ABR player policy
/// and rendition ladder metadata for `id` (respecting stream auth & tenant isolation).
pub async fn get_video_abr_config(
    State(state): State<PlaybackState>,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<StreamAuthQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let stream_auth =
        authorize_stream_access(&state, &id, &headers, query.token.as_deref()).await?;
    StorageKeys::video_root(&id)?;
    let video = state.metadata.get_video(&id).await?;
    if matches!(video.status, VideoStatus::Deleted | VideoStatus::Deleting) {
        return Err(ApiError(CoreError::NotFound(format!("video '{id}'"))));
    }
    if let Some(caller) = stream_auth.scope.as_ref() {
        authorize_tenant_access(caller, video.tenant_id.as_deref(), &format!("video '{id}'"))?;
    }
    let runtime_policy = state.runtime_policy.get().await;
    let delivery = resolve_effective_delivery(&state, &video.storage_location, &runtime_policy);
    let abr = runtime_policy.abr_player;
    let renditions = state.metadata.get_renditions(&id).await.unwrap_or_default();
    let mut ladder: Vec<serde_json::Value> = renditions
        .into_iter()
        .map(|r| {
            serde_json::json!({
                "profile_name": r.profile_name,
                "width": r.width,
                "height": r.height,
                "bitrate_kbps": r.bitrate_kbps,
            })
        })
        .collect();
    ladder.sort_by_key(|v| v["bitrate_kbps"].as_u64().unwrap_or(0));

    let direct_segment_uris = delivery.direct_segment_uris
        && !delivery.is_proxy_forced()
        && (state.effective_allow_public_streams()
            || delivery.is_presigned_forced()
            || delivery.requires_dynamic_segment_signing(&state));

    let payload = serde_json::json!({
        "video_id": id,
        "strategy": abr.strategy,
        "default_bandwidth_bps": abr.default_bandwidth_bps,
        "min_payload_sample_bytes": abr.min_payload_sample_bytes,
        "min_buffer_secs": abr.min_buffer_secs,
        "max_buffer_secs": abr.max_buffer_secs,
        "direct_segment_uris": direct_segment_uris,
        "renditions": ladder,
    });
    Ok((
        StatusCode::OK,
        [(header::CACHE_CONTROL, "private, max-age=30")],
        axum::Json(payload),
    )
        .into_response())
}

/// `GET /watch/{id}` validates the video ID and redirects to the web player deep link.
pub async fn watch_video(AxumPath(id): AxumPath<String>) -> Result<Redirect, ApiError> {
    StorageKeys::video_root(&id)?;
    Ok(Redirect::temporary(&format!("/?video={id}")))
}

/// Response payload returned by `GET /healthz` on the playback plane.
#[derive(Debug, Serialize)]
pub struct PlaybackHealthResponse {
    pub status: &'static str,
    pub mode: &'static str,
    pub worker_enabled: bool,
    pub storage_backend: &'static str,
    pub profiles: Vec<String>,
}

/// `GET /healthz` liveness and runtime metadata probe for the playback plane.
pub async fn playback_healthz(State(state): State<PlaybackState>) -> Json<PlaybackHealthResponse> {
    Json(PlaybackHealthResponse {
        status: "ok",
        mode: "playback",
        worker_enabled: false,
        storage_backend: state.config.storage.backend.as_str(),
        profiles: state.config.transcoder.profiles.clone(),
    })
}

/// `GET /healthz/ready` readiness probe for the playback plane.
pub async fn playback_healthz_ready(
    State(state): State<PlaybackState>,
) -> (StatusCode, Json<ReadinessResponse>) {
    probe_readiness(
        &state.shutting_down,
        state.config.server.readiness_timeout_ms,
        state.metadata.as_ref(),
    )
    .await
}

/// `GET /metrics` Prometheus text exposition endpoint (`0.0.4`) for the playback plane.
pub async fn playback_metrics(State(state): State<PlaybackState>, headers: HeaderMap) -> Response {
    render_prometheus_response(
        state.metrics.as_ref(),
        state.config.observability.metrics_enabled,
        state.config.observability.metrics_auth_token.as_deref(),
        &headers,
    )
}
