//! Health, media-capability, and runtime log diagnostics endpoints.

use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::Json;
use serde::{Deserialize, Serialize};
use stream_core::{AuthMode, CoreError, DiagnosticLogEntry, ServerMode};

use crate::error::ApiError;
use crate::state::auth_context_from_headers;
use crate::AppState;

const DEFAULT_DIAGNOSTICS_LOGS_LIMIT: usize = 100;
const MAX_DIAGNOSTICS_LOGS_LIMIT: usize = 500;

/// Response payload returned by `GET /healthz`.
#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub mode: &'static str,
    pub worker_enabled: bool,
    pub storage_backend: &'static str,
    pub ffmpeg_available: bool,
    pub ffprobe_available: bool,
    pub shaka_available: bool,
    pub encoder: &'static str,
    pub max_concurrent_jobs: usize,
    pub profiles: Vec<String>,
}

/// Query parameters for `GET /v1/diagnostics/logs`.
#[derive(Debug, Default, Deserialize)]
pub struct DiagnosticsLogsQuery {
    pub limit: Option<usize>,
}

/// Response payload returned by `GET /v1/diagnostics/logs` (ordered newest-first).
#[derive(Debug, Serialize)]
pub struct DiagnosticsLogsResponse {
    pub logs: Vec<DiagnosticLogEntry>,
}

/// `GET /healthz` liveness and runtime capability probe.
pub async fn healthz(State(state): State<AppState>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        mode: state.config.server.mode.as_str(),
        worker_enabled: state.config.server.mode != ServerMode::Api,
        storage_backend: state.config.storage.backend.as_str(),
        ffmpeg_available: state.capabilities.ffmpeg_available,
        ffprobe_available: state.capabilities.ffprobe_available,
        shaka_available: state.capabilities.shaka_available,
        encoder: state.capabilities.encoder.as_str(),
        max_concurrent_jobs: state.config.transcoder.max_concurrent_jobs,
        profiles: state.config.transcoder.profiles.clone(),
    })
}

/// `GET /v1/diagnostics/logs` returns recent server diagnostic logs ordered newest-first.
pub async fn diagnostics_logs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<DiagnosticsLogsQuery>,
) -> Result<Json<DiagnosticsLogsResponse>, ApiError> {
    let scope = state
        .auth
        .authorize(auth_context_from_headers(&headers))
        .await?;
    if state.config.auth.mode != AuthMode::Disabled && !scope.is_admin() {
        return Err(ApiError(CoreError::Forbidden(
            "admin role required to inspect diagnostic logs".into(),
        )));
    }

    let limit = query
        .limit
        .unwrap_or(DEFAULT_DIAGNOSTICS_LOGS_LIMIT)
        .clamp(1, MAX_DIAGNOSTICS_LOGS_LIMIT);
    let logs = state.diagnostics_logs.recent(limit);

    Ok(Json(DiagnosticsLogsResponse { logs }))
}
