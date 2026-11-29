//! Health, readiness, Prometheus metrics, media-capability, and runtime log diagnostics endpoints.

use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::extract::{Extension, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use stream_core::{CoreError, ServerMode, TenantScope};
use subtle::ConstantTimeEq;

use crate::error::ApiError;
use crate::state::{auth_context_from_headers, authorize_request};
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
    pub logs: Vec<stream_core::DiagnosticLogEntry>,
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
    if !state.config.observability.metrics_enabled {
        return StatusCode::NOT_FOUND.into_response();
    }

    if let Some(expected) = state
        .config
        .observability
        .metrics_auth_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let provided = auth_context_from_headers(&headers).bearer_token;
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

    let body = state.metrics.render_prometheus();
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
    let scope = authorize_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    if state.auth.is_enforced() && !scope.is_admin() {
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
