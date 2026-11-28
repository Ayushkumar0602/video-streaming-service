//! Health and media-capability diagnostics endpoint.

use axum::extract::State;
use axum::Json;
use serde::Serialize;

use crate::AppState;

/// Response payload returned by `GET /healthz`.
#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub mode: &'static str,
    pub storage_backend: &'static str,
    pub ffmpeg_available: bool,
    pub ffprobe_available: bool,
    pub shaka_available: bool,
    pub encoder: &'static str,
    pub max_concurrent_jobs: usize,
    pub profiles: Vec<String>,
}

/// `GET /healthz` liveness and runtime capability probe.
pub async fn healthz(State(state): State<AppState>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        mode: state.config.server.mode.as_str(),
        storage_backend: state.config.storage.backend.as_str(),
        ffmpeg_available: state.capabilities.ffmpeg_available,
        ffprobe_available: state.capabilities.ffprobe_available,
        shaka_available: state.capabilities.shaka_available,
        encoder: state.capabilities.encoder.as_str(),
        max_concurrent_jobs: state.config.transcoder.max_concurrent_jobs,
        profiles: state.config.transcoder.profiles.clone(),
    })
}
