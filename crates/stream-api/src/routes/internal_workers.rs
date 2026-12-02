//! Vendor-neutral internal callback routes and stateless HTTP worker router
//! supporting serverless/function/remote execution (`--mode worker-http` + `SignedExecutionEnvelope`).

use std::sync::Arc;

use async_trait::async_trait;
use axum::extract::{Path as AxumPath, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use stream_core::{
    verify_job_token, ClusterEvent, CoreError, CoreResult, Rendition, SignedExecutionEnvelope,
    SignedJobClaims, VideoStatus, MIN_HMAC_SECRET_BYTES,
};

use crate::error::ApiError;
use crate::AppState;

/// Routes mounted on the control plane for scoped remote/serverless worker callbacks.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/v1/internal/workers/jobs/{job_id}/progress",
            post(report_worker_progress),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/complete",
            post(report_worker_complete),
        )
}

#[derive(Debug, Deserialize)]
pub struct WorkerProgressPayload {
    pub progress_pct: u8,
    pub stage_detail: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct WorkerCompletePayload {
    pub ok: bool,
    pub error_message: Option<String>,
    pub duration_secs: Option<f64>,
    pub source_width: Option<u32>,
    pub source_height: Option<u32>,
    pub has_dash: Option<bool>,
    pub poster_key: Option<String>,
    pub storyboard_vtt_key: Option<String>,
    #[serde(default)]
    pub encryption_mode: Option<String>,
    #[serde(default)]
    pub renditions: Vec<Rendition>,
}

#[derive(Debug, Serialize)]
pub struct WorkerCallbackAck {
    pub ok: bool,
    pub job_id: String,
    pub video_id: String,
}

fn resolve_job_token_secret(state: &AppState) -> Option<String> {
    for env_key in ["STREAM_MASTER_KEY", "STREAM_DISPATCH_WEBHOOK_SECRET"] {
        if let Ok(v) = std::env::var(env_key) {
            let trimmed = v.trim();
            if trimmed.len() >= MIN_HMAC_SECRET_BYTES {
                return Some(trimmed.to_string());
            }
        }
    }
    state
        .config
        .auth
        .jwt_hs256_secret
        .as_deref()
        .map(str::trim)
        .filter(|s| s.len() >= MIN_HMAC_SECRET_BYTES)
        .map(ToOwned::to_owned)
}

fn verify_worker_bearer(
    state: &AppState,
    headers: &HeaderMap,
    job_id: &str,
) -> Result<SignedJobClaims, ApiError> {
    let secret = resolve_job_token_secret(state).ok_or_else(|| {
        ApiError(CoreError::Unauthorized(
            "worker job token verifier secret is not configured".into(),
        ))
    })?;
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| {
            let trimmed = raw.trim();
            trimmed
                .get(..7)
                .filter(|p| p.eq_ignore_ascii_case("bearer "))
                .map(|_| trimmed[7..].trim())
        })
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ApiError(CoreError::Unauthorized(
                "missing worker job bearer token".into(),
            ))
        })?;

    verify_job_token(&secret, token, job_id, Utc::now().timestamp()).map_err(ApiError)
}

async fn report_worker_progress(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerProgressPayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    let claims = verify_worker_bearer(&state, &headers, &job_id)?;
    let pct = body.progress_pct.min(100);
    state
        .metadata
        .set_video_stage_progress(&claims.video_id, pct, body.stage_detail.as_deref())
        .await?;
    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id: claims.video_id,
    }))
}

async fn report_worker_complete(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerCompletePayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    let claims = verify_worker_bearer(&state, &headers, &job_id)?;
    if body.ok {
        if !body.renditions.is_empty() {
            state
                .metadata
                .save_renditions(&claims.video_id, &body.renditions)
                .await?;
        }
        state
            .metadata
            .set_video_metadata(
                &claims.video_id,
                body.duration_secs.unwrap_or(0.0),
                body.source_width.unwrap_or(0),
                body.source_height.unwrap_or(0),
                body.has_dash.unwrap_or(false),
            )
            .await?;
        if body.storyboard_vtt_key.is_some() {
            state
                .metadata
                .set_storyboard_key(&claims.video_id, body.storyboard_vtt_key.as_deref())
                .await?;
        }
        if let Some(ref mode) = body.encryption_mode {
            let trimmed = mode.trim();
            if !trimmed.is_empty() {
                state
                    .metadata
                    .set_video_encryption_mode(&claims.video_id, trimmed)
                    .await?;
            }
        }
        state
            .metadata
            .transition_video_status(&claims.video_id, VideoStatus::Ready, Some(100), None)
            .await?;
        state.ready_cache.invalidate(&claims.video_id);
        state.manifest_cache.invalidate_video(&claims.video_id);
        let _ = state
            .control_bus
            .publish(ClusterEvent::VideoInvalidated {
                video_id: claims.video_id.clone(),
            })
            .await;
    } else {
        let msg = body
            .error_message
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("remote worker execution failed");
        state
            .metadata
            .transition_video_status(&claims.video_id, VideoStatus::Failed, None, Some(msg))
            .await?;
    }

    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id: claims.video_id,
    }))
}

/// Port decoupling `--mode worker-http` HTTP transport (`stream-api`) from job execution (`stream-worker`).
#[async_trait]
pub trait WorkerHttpHandler: Send + Sync {
    async fn execute_job_id(&self, job_id: &str) -> CoreResult<String>;
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum WorkerInvokePayload {
    Envelope(SignedExecutionEnvelope),
    Direct { job_id: String },
}

#[derive(Clone)]
struct WorkerHttpState {
    handler: Arc<dyn WorkerHttpHandler>,
    signing_secret: Option<String>,
    metrics: Option<Arc<dyn stream_core::MetricsRecorder>>,
    metrics_enabled: bool,
    metrics_auth_token: Option<String>,
}

/// Builds the stateless HTTP serverless worker router (`--mode worker-http`).
pub fn build_worker_http_router(
    handler: Arc<dyn WorkerHttpHandler>,
    signing_secret: Option<String>,
) -> Router {
    build_worker_http_router_with_metrics(handler, signing_secret, None, false, None)
}

/// Builds the stateless HTTP serverless worker router (`--mode worker-http`) with optional `/metrics`.
pub fn build_worker_http_router_with_metrics(
    handler: Arc<dyn WorkerHttpHandler>,
    signing_secret: Option<String>,
    metrics: Option<Arc<dyn stream_core::MetricsRecorder>>,
    metrics_enabled: bool,
    metrics_auth_token: Option<String>,
) -> Router {
    let state = WorkerHttpState {
        handler,
        signing_secret: signing_secret
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
        metrics,
        metrics_enabled,
        metrics_auth_token,
    };
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/healthz/live", get(|| async { "ok" }))
        .route("/healthz/ready", get(|| async { "ready" }))
        .route(
            "/metrics",
            get(
                |State(st): State<WorkerHttpState>, headers: HeaderMap| async move {
                    match st.metrics {
                        Some(ref rec) => crate::routes::health::render_prometheus_response(
                            rec.as_ref(),
                            st.metrics_enabled,
                            st.metrics_auth_token.as_deref(),
                            &headers,
                        ),
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                },
            ),
        )
        .route("/invoke", post(handle_worker_invoke))
        .with_state(state)
}

async fn handle_worker_invoke(
    State(state): State<WorkerHttpState>,
    headers: HeaderMap,
    Json(payload): Json<WorkerInvokePayload>,
) -> (StatusCode, Json<serde_json::Value>) {
    let (job_id, maybe_token) = match payload {
        WorkerInvokePayload::Envelope(env) => (env.dispatch.job_id, env.job_token),
        WorkerInvokePayload::Direct { job_id } => (job_id, None),
    };

    let Some(ref secret) = state.signing_secret else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "ok": false,
                "error": "worker-http signing secret is not configured; refusing unauthenticated execution"
            })),
        );
    };
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| {
            let t = raw.trim();
            t.get(..7)
                .filter(|p| p.eq_ignore_ascii_case("bearer "))
                .map(|_| t[7..].trim())
        });
    let tok_opt = maybe_token.as_deref().or(bearer);
    let Some(tok) = tok_opt else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({ "ok": false, "error": "missing signed worker job token" })),
        );
    };
    if let Err(err) = verify_job_token(secret, tok, &job_id, Utc::now().timestamp()) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
        );
    }

    match state.handler.execute_job_id(&job_id).await {
        Ok(execution_ref) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "ok": true,
                "job_id": job_id,
                "execution_ref": execution_ref,
            })),
        ),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({
                "ok": false,
                "job_id": job_id,
                "error": err.to_string(),
            })),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use stream_core::{mint_job_token, ComputeDispatchRequest};
    use tower::ServiceExt;

    struct StubWorkerHandler;
    #[async_trait]
    impl WorkerHttpHandler for StubWorkerHandler {
        async fn execute_job_id(&self, job_id: &str) -> CoreResult<String> {
            Ok(format!("done-{job_id}"))
        }
    }

    #[tokio::test]
    async fn worker_http_callback_rejects_tampered_or_expired_job_token_401_and_accepts_valid_200()
    {
        let secret = "0123456789abcdef0123456789abcdef".to_string();
        let app = build_worker_http_router(Arc::new(StubWorkerHandler), Some(secret.clone()));

        // Missing token -> 401
        let unauth = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/invoke")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"job_id":"job_1"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        // Expired envelope -> 401
        let expired_tok = mint_job_token(
            &secret,
            &SignedJobClaims {
                job_id: "job_1".into(),
                video_id: "vid_1".into(),
                tenant_id: None,
                exp_unix: 100,
            },
        )
        .unwrap();
        let expired_env = SignedExecutionEnvelope {
            dispatch: ComputeDispatchRequest {
                job_id: "job_1".into(),
                video_id: "vid_1".into(),
                storage_location: "s3".into(),
                tenant_id: None,
            },
            envelope_mode: "signed_stateless".into(),
            job_token: Some(expired_tok),
            progress_callback_url: None,
            completion_callback_url: None,
        };
        let expired_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/invoke")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&expired_env).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(expired_resp.status(), StatusCode::UNAUTHORIZED);

        // Valid signed envelope -> 200
        let valid_tok = mint_job_token(
            &secret,
            &SignedJobClaims {
                job_id: "job_1".into(),
                video_id: "vid_1".into(),
                tenant_id: None,
                exp_unix: Utc::now().timestamp() + 300,
            },
        )
        .unwrap();
        let valid_env = SignedExecutionEnvelope {
            job_token: Some(valid_tok),
            ..expired_env
        };
        let ok_resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/invoke")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&valid_env).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn worker_http_fails_closed_without_signing_secret() {
        let app = build_worker_http_router(Arc::new(StubWorkerHandler), None);
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/invoke")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"job_id":"job_1"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}
