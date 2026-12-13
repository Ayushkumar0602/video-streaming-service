//! Health, readiness, Prometheus metrics, media-capability, and runtime log diagnostics endpoints.

use axum::extract::{Extension, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::Json;
use serde::{Deserialize, Serialize};
use stream_core::{
    DiagnosticLogEntry, ExecutionLogEntry, ExecutionLogFilter, ServerMode, TenantScope,
};
use stream_http_core::probe_readiness;

pub use stream_http_core::{
    build_worker_metrics_router, healthz_live, render_prometheus_response, LivenessResponse,
    ReadinessResponse,
};

use crate::error::ApiError;
use crate::state::{authorize_admin_or_request, require_admin_access};
use crate::AppState;

const DEFAULT_DIAGNOSTICS_LOGS_LIMIT: usize = 100;
const MAX_DIAGNOSTICS_LOGS_LIMIT: usize = 500;

/// Response payload returned by `GET /healthz`.
#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage_backend: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ffmpeg_available: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ffprobe_available: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shaka_available: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encoder: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrent_jobs: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profiles: Option<Vec<String>>,
}

/// Query parameters for `GET /v1/diagnostics/logs`.
#[derive(Debug, Default, Deserialize)]
pub struct DiagnosticsLogsQuery {
    pub limit: Option<usize>,
    pub video_id: Option<String>,
    pub job_id: Option<String>,
    pub upload_id: Option<String>,
    pub worker_id: Option<String>,
    pub level: Option<String>,
}

/// Response payload returned by `GET /v1/diagnostics/logs` (ordered newest-first).
#[derive(Debug, Serialize)]
pub struct DiagnosticsLogsResponse {
    pub logs: Vec<DiagnosticLogEntry>,
    #[serde(default)]
    pub execution_logs: Vec<ExecutionLogEntry>,
}

/// `GET /healthz/ready` readiness probe checking graceful shutdown drain state and database health.
pub async fn healthz_ready(State(state): State<AppState>) -> (StatusCode, Json<ReadinessResponse>) {
    probe_readiness(
        &state.shutting_down,
        state.config.server.readiness_timeout_ms,
        state.metadata.as_ref(),
    )
    .await
}

/// `GET /metrics` Prometheus text exposition endpoint (`0.0.4`).
pub async fn metrics(State(state): State<AppState>, headers: HeaderMap) -> Response {
    render_prometheus_response(
        state.metrics.as_ref(),
        state.config.observability.metrics_enabled,
        state.config.observability.metrics_auth_token.as_deref(),
        &headers,
    )
}

/// `GET /healthz` liveness and (in non-hardened or operator-authenticated requests) runtime capability probe.
pub async fn healthz(State(state): State<AppState>, headers: HeaderMap) -> Json<HealthResponse> {
    let expose_details = if state.config.security.hardened {
        match authorize_admin_or_request(&state, &headers, None).await {
            Ok(scope) => {
                crate::state::require_operator_access(&state, &headers, &scope, "inspect healthz")
                    .is_ok()
            }
            Err(_) => false,
        }
    } else {
        true
    };

    if !expose_details {
        return Json(HealthResponse {
            status: "ok",
            mode: None,
            worker_enabled: None,
            storage_backend: None,
            ffmpeg_available: None,
            ffprobe_available: None,
            shaka_available: None,
            encoder: None,
            max_concurrent_jobs: None,
            profiles: None,
        });
    }

    Json(HealthResponse {
        status: "ok",
        mode: Some(state.config.server.mode.as_str()),
        worker_enabled: Some(state.config.server.mode != ServerMode::Api),
        storage_backend: Some(state.config.storage.backend.as_str()),
        ffmpeg_available: Some(state.capabilities.ffmpeg_available),
        ffprobe_available: Some(state.capabilities.ffprobe_available),
        shaka_available: Some(state.capabilities.shaka_available),
        encoder: Some(state.capabilities.encoder.as_str()),
        max_concurrent_jobs: Some(state.config.transcoder.max_concurrent_jobs),
        profiles: Some(state.config.transcoder.profiles.clone()),
    })
}

/// `GET /v1/diagnostics/logs` returns recent server diagnostic logs ordered newest-first.
pub async fn diagnostics_logs(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<DiagnosticsLogsQuery>,
) -> Result<Json<DiagnosticsLogsResponse>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "inspect diagnostic logs")?;

    let limit = query
        .limit
        .unwrap_or(DEFAULT_DIAGNOSTICS_LOGS_LIMIT)
        .clamp(1, MAX_DIAGNOSTICS_LOGS_LIMIT);

    let execution_logs = state
        .metadata
        .list_execution_logs(&ExecutionLogFilter {
            video_id: query.video_id.clone(),
            job_id: query.job_id.clone(),
            upload_id: query.upload_id.clone(),
            worker_id: query.worker_id.clone(),
            level: query.level.clone(),
            limit: limit as u32,
        })
        .await
        .unwrap_or_default();

    let has_entity_filter = [
        &query.video_id,
        &query.job_id,
        &query.upload_id,
        &query.worker_id,
    ]
    .iter()
    .any(|v| v.as_deref().is_some_and(|s| !s.trim().is_empty()));

    let mut logs: Vec<DiagnosticLogEntry> = execution_logs
        .iter()
        .map(|e| DiagnosticLogEntry {
            timestamp: e.occurred_at,
            level: e.level.clone(),
            target: e.target.clone(),
            message: match (&e.stage, &e.video_id) {
                (Some(stage), Some(vid)) => format!("[{stage} video={vid}] {}", e.message),
                (Some(stage), None) => format!("[{stage}] {}", e.message),
                (None, Some(vid)) => format!("[video={vid}] {}", e.message),
                (None, None) => e.message.clone(),
            },
        })
        .collect();

    if !has_entity_filter {
        let level_filter = query
            .level
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_uppercase);
        for entry in state.diagnostics_logs.recent(limit) {
            if let Some(ref lvl) = level_filter {
                if !entry.level.eq_ignore_ascii_case(lvl) {
                    continue;
                }
            }
            logs.push(entry);
        }
        logs.sort_by_key(|a| std::cmp::Reverse(a.timestamp));
        logs.truncate(limit);
    }

    Ok(Json(DiagnosticsLogsResponse {
        logs,
        execution_logs,
    }))
}
