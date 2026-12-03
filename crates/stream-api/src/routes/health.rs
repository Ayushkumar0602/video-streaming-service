//! Health, readiness, Prometheus metrics, media-capability, and runtime log diagnostics endpoints.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Extension, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use stream_core::{
    DiagnosticLogEntry, ExecutionLogEntry, ExecutionLogFilter, MetricsRecorder, ServerMode,
    TenantScope,
};
use subtle::ConstantTimeEq;

use crate::error::ApiError;
use crate::state::{auth_context_from_headers, authorize_admin_or_request, require_admin_access};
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

/// Response payload returned by `GET /healthz/live`.
#[derive(Debug, Serialize)]
pub struct LivenessResponse {
    pub status: &'static str,
}

/// Response payload returned by `GET /healthz/ready`.
#[derive(Debug, Serialize)]
pub struct ReadinessResponse {
    pub status: &'static str,
    pub database: &'static str,
}

/// `GET /healthz/live` fast process-liveness probe (performs zero database/storage calls).
pub async fn healthz_live() -> Json<LivenessResponse> {
    Json(LivenessResponse { status: "alive" })
}

/// `GET /healthz/ready` readiness probe checking graceful shutdown drain state and database health.
pub async fn healthz_ready(State(state): State<AppState>) -> (StatusCode, Json<ReadinessResponse>) {
    if state.shutting_down.load(Ordering::Acquire) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ReadinessResponse {
                status: "draining",
                database: "skipped",
            }),
        );
    }

    let timeout = Duration::from_millis(state.config.server.readiness_timeout_ms.max(1));
    match tokio::time::timeout(timeout, state.metadata.health_check()).await {
        Ok(Ok(())) => (
            StatusCode::OK,
            Json(ReadinessResponse {
                status: "ready",
                database: "ok",
            }),
        ),
        Ok(Err(_)) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ReadinessResponse {
                status: "unready",
                database: "error",
            }),
        ),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ReadinessResponse {
                status: "unready",
                database: "timeout",
            }),
        ),
    }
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

/// Shared Prometheus `0.0.4` exposition responder enforcing `metrics_enabled` and constant-time Bearer token auth.
pub fn render_prometheus_response(
    metrics: &dyn MetricsRecorder,
    metrics_enabled: bool,
    metrics_auth_token: Option<&str>,
    headers: &HeaderMap,
) -> Response {
    if !metrics_enabled {
        return StatusCode::NOT_FOUND.into_response();
    }

    if let Some(expected) = metrics_auth_token.map(str::trim).filter(|s| !s.is_empty()) {
        let provided = auth_context_from_headers(headers).bearer_token;
        let authorized = provided
            .as_deref()
            .is_some_and(|tok| constant_time_hash_eq(tok.as_bytes(), expected.as_bytes()));
        if !authorized {
            return (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"))],
                "unauthorized",
            )
                .into_response();
        }
    }

    let body = metrics.render_prometheus();
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        body,
    )
        .into_response()
}

/// Builds a lightweight HTTP router for standalone worker nodes exposing `/healthz`, `/healthz/live`, and `/metrics`.
pub fn build_worker_metrics_router(
    metrics: Arc<dyn MetricsRecorder>,
    metrics_enabled: bool,
    metrics_auth_token: Option<String>,
) -> Router {
    #[derive(Clone)]
    struct WorkerMetricsState {
        metrics: Arc<dyn MetricsRecorder>,
        metrics_enabled: bool,
        metrics_auth_token: Option<String>,
    }

    let state = WorkerMetricsState {
        metrics,
        metrics_enabled,
        metrics_auth_token,
    };

    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/healthz/live", get(|| async { "ok" }))
        .route(
            "/metrics",
            get(
                |State(st): State<WorkerMetricsState>, headers: HeaderMap| async move {
                    render_prometheus_response(
                        st.metrics.as_ref(),
                        st.metrics_enabled,
                        st.metrics_auth_token.as_deref(),
                        &headers,
                    )
                },
            ),
        )
        .with_state(state)
}

fn constant_time_hash_eq(a: &[u8], b: &[u8]) -> bool {
    let digest_a = Sha256::digest(a);
    let digest_b = Sha256::digest(b);
    bool::from(digest_a.ct_eq(&digest_b))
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
