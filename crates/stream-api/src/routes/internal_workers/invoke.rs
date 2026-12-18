//! Stateless `--mode worker-http` / `--mode worker` HTTP invoke router & HMAC verification.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use chrono::Utc;
use hmac::{Hmac, Mac};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use stream_core::{verify_job_token, CoreResult, SignedExecutionEnvelope, MIN_HMAC_SECRET_BYTES};
use subtle::ConstantTimeEq;
use tracing::warn;

use super::auth::extract_bearer_token;

type HmacSha256 = Hmac<Sha256>;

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

const WORKER_INVOKE_REPLAY_CACHE_CAP: usize = 10_000;

struct BoundedReplayCache {
    entries: std::sync::Mutex<HashMap<String, i64>>,
    max_entries: usize,
}

impl BoundedReplayCache {
    fn new(max_entries: usize) -> Self {
        Self {
            entries: std::sync::Mutex::new(HashMap::new()),
            max_entries: max_entries.max(16),
        }
    }

    fn check_and_record(&self, replay_key: &str, expires_at: i64, now: i64) -> bool {
        let mut guard = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() >= self.max_entries {
            guard.retain(|_, exp| *exp >= now);
            if guard.len() >= self.max_entries {
                if let Some(oldest_key) = guard
                    .iter()
                    .min_by_key(|(_, exp)| **exp)
                    .map(|(k, _)| k.clone())
                {
                    guard.remove(&oldest_key);
                }
            }
        }
        if let Some(&existing_exp) = guard.get(replay_key) {
            if existing_exp >= now {
                return false;
            }
        }
        guard.insert(replay_key.to_string(), expires_at.max(now));
        true
    }
}

#[derive(Clone, Debug, Default, serde::Deserialize)]
struct WorkerInvokeQuery {
    #[serde(default)]
    sync: bool,
}

#[derive(Clone)]
struct WorkerHttpState {
    handler: Arc<dyn WorkerHttpHandler>,
    signing_secret: Option<String>,
    replay_cache: Arc<BoundedReplayCache>,
    concurrency: Arc<tokio::sync::Semaphore>,
    metrics: Option<Arc<dyn stream_core::MetricsRecorder>>,
    metrics_enabled: bool,
    metrics_auth_token: Option<String>,
}

const DEFAULT_WORKER_HTTP_CONCURRENCY: usize = 4;

fn configured_worker_http_concurrency() -> usize {
    std::env::var("STREAM_TRANSCODER__MAX_CONCURRENT_JOBS")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_WORKER_HTTP_CONCURRENCY)
        .clamp(1, 64)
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
    build_worker_http_router_with_limits(
        handler,
        signing_secret,
        metrics,
        metrics_enabled,
        metrics_auth_token,
        configured_worker_http_concurrency(),
    )
}

/// Builds the stateless HTTP serverless worker router with an explicit concurrency bound.
pub fn build_worker_http_router_with_limits(
    handler: Arc<dyn WorkerHttpHandler>,
    signing_secret: Option<String>,
    metrics: Option<Arc<dyn stream_core::MetricsRecorder>>,
    metrics_enabled: bool,
    metrics_auth_token: Option<String>,
    max_concurrent: usize,
) -> Router {
    let signing_secret = signing_secret.map(|s| s.trim().to_string()).filter(|s| {
        if s.is_empty() {
            return false;
        }
        if s.len() < MIN_HMAC_SECRET_BYTES {
            warn!(
                min_bytes = MIN_HMAC_SECRET_BYTES,
                "ignoring worker-http signing secret shorter than minimum required bytes"
            );
            return false;
        }
        true
    });
    let state = WorkerHttpState {
        handler,
        signing_secret,
        replay_cache: Arc::new(BoundedReplayCache::new(WORKER_INVOKE_REPLAY_CACHE_CAP)),
        concurrency: Arc::new(tokio::sync::Semaphore::new(max_concurrent.clamp(1, 64))),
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

const WORKER_WEBHOOK_REPLAY_WINDOW_SECS: i64 = 300;

fn verify_stream_webhook_hmac(
    secret: &str,
    headers: &HeaderMap,
    raw_body: &[u8],
) -> Result<(), &'static str> {
    let ts_raw = headers
        .get("x-stream-timestamp")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or("missing X-Stream-Timestamp header")?;
    let sig_raw = headers
        .get("x-stream-signature")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or("missing X-Stream-Signature header")?;
    let ts_unix: i64 = ts_raw
        .parse()
        .map_err(|_| "invalid X-Stream-Timestamp header")?;
    let now = Utc::now().timestamp();
    if (now - ts_unix).abs() > WORKER_WEBHOOK_REPLAY_WINDOW_SECS {
        return Err("expired X-Stream-Timestamp outside replay window");
    }
    let hex_sig = sig_raw
        .strip_prefix("sha256=")
        .ok_or("X-Stream-Signature must start with sha256=")?;
    let provided = hex::decode(hex_sig).map_err(|_| "invalid X-Stream-Signature hex encoding")?;

    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).map_err(|_| "invalid HMAC signing key")?;
    mac.update(ts_raw.as_bytes());
    mac.update(b".");
    mac.update(raw_body);
    let expected = mac.finalize().into_bytes();
    if bool::from(expected.ct_eq(&provided)) {
        Ok(())
    } else {
        Err("invalid X-Stream-Signature")
    }
}

async fn handle_worker_invoke(
    State(state): State<WorkerHttpState>,
    axum::extract::Query(query): axum::extract::Query<WorkerInvokeQuery>,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, HeaderMap, Json<serde_json::Value>) {
    let (status, json) = handle_worker_invoke_inner(state, query, headers, body).await;
    let mut resp_headers = HeaderMap::new();
    if status == StatusCode::SERVICE_UNAVAILABLE {
        if let Ok(v) = axum::http::HeaderValue::from_str("5") {
            resp_headers.insert(axum::http::header::RETRY_AFTER, v);
        }
    }
    (status, resp_headers, json)
}

async fn handle_worker_invoke_inner(
    state: WorkerHttpState,
    query: WorkerInvokeQuery,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, Json<serde_json::Value>) {
    let Some(ref secret) = state.signing_secret else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "ok": false,
                "error": "worker-http signing secret is not configured; refusing unauthenticated execution"
            })),
        );
    };

    let now = Utc::now().timestamp();
    let has_sig_headers =
        headers.contains_key("x-stream-signature") || headers.contains_key("x-stream-timestamp");
    let hmac_verified = if has_sig_headers {
        match verify_stream_webhook_hmac(secret, &headers, &body) {
            Ok(()) => {
                let ts_raw = headers
                    .get("x-stream-timestamp")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .trim();
                let sig_raw = headers
                    .get("x-stream-signature")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .trim();
                let replay_key = format!(
                    "hmac:{}",
                    hex::encode(Sha256::digest(format!("{ts_raw}.{sig_raw}").as_bytes()))
                );
                if !state.replay_cache.check_and_record(
                    &replay_key,
                    now + WORKER_WEBHOOK_REPLAY_WINDOW_SECS,
                    now,
                ) {
                    return (
                        StatusCode::UNAUTHORIZED,
                        Json(serde_json::json!({
                            "ok": false,
                            "error": "replayed X-Stream-Signature request"
                        })),
                    );
                }
                true
            }
            Err(msg) => {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(serde_json::json!({ "ok": false, "error": msg })),
                );
            }
        }
    } else {
        false
    };

    let payload: WorkerInvokePayload = match serde_json::from_slice(&body) {
        Ok(p) => p,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "ok": false,
                    "error": format!("invalid worker invoke JSON payload: {err}")
                })),
            );
        }
    };
    let (job_id, maybe_token) = match payload {
        WorkerInvokePayload::Envelope(env) => (env.dispatch.job_id, env.job_token),
        WorkerInvokePayload::Direct { job_id } => (job_id, None),
    };

    let bearer = extract_bearer_token(&headers);
    let tok_opt = maybe_token.as_deref().or(bearer);
    if !hmac_verified || tok_opt.is_some() {
        let Some(tok) = tok_opt else {
            return (
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({
                    "ok": false,
                    "error": "missing X-Stream-Signature or signed worker job token"
                })),
            );
        };
        let claims = match verify_job_token(secret, tok, &job_id, now) {
            Ok(c) => c,
            Err(err) => {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(serde_json::json!({ "ok": false, "error": err.to_string() })),
                );
            }
        };
        let tok_replay_key = format!("tok:{}", hex::encode(Sha256::digest(tok.as_bytes())));
        if !state
            .replay_cache
            .check_and_record(&tok_replay_key, claims.exp_unix, now)
        {
            return (
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({
                    "ok": false,
                    "error": "replayed signed worker job token"
                })),
            );
        }
    }

    let trimmed_job_id = job_id.trim();
    if trimmed_job_id.is_empty()
        || trimmed_job_id == "."
        || trimmed_job_id == ".."
        || trimmed_job_id.contains('/')
        || trimmed_job_id.contains('\\')
        || trimmed_job_id.bytes().any(|b| b.is_ascii_control())
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "ok": false,
                "error": "invalid job_id in worker-http invoke payload",
            })),
        );
    }

    let Ok(permit) = Arc::clone(&state.concurrency).try_acquire_owned() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "ok": false,
                "job_id": job_id,
                "error": "worker concurrency saturated; retry after backoff",
            })),
        );
    };

    if query.sync {
        let _permit = permit;
        return match state.handler.execute_job_id(&job_id).await {
            Ok(execution_ref) => (
                StatusCode::OK,
                Json(serde_json::json!({
                    "ok": true,
                    "job_id": job_id,
                    "execution_ref": execution_ref,
                })),
            ),
            Err(err) => {
                tracing::error!(error = %err, job_id = %job_id, "worker-http invoke failed");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({
                        "ok": false,
                        "job_id": job_id,
                        "error": "internal worker execution error",
                    })),
                )
            }
        };
    }

    let handler = Arc::clone(&state.handler);
    let bg_job_id = job_id.clone();
    tokio::spawn(async move {
        let _permit = permit;
        if let Err(err) = handler.execute_job_id(&bg_job_id).await {
            tracing::error!(error = %err, job_id = %bg_job_id, "worker-http async invoke failed");
        }
    });

    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "ok": true,
            "accepted": true,
            "status": "accepted",
            "job_id": job_id,
            "execution_ref": format!("async:{job_id}"),
        })),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use stream_core::{mint_job_token, ComputeDispatchRequest, SignedJobClaims};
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
                worker_id: None,
                attempt: None,
                dispatch_generation: None,
            },
        )
        .unwrap();
        let expired_env = SignedExecutionEnvelope {
            dispatch: ComputeDispatchRequest {
                job_id: "job_1".into(),
                video_id: "vid_1".into(),
                storage_location: "s3".into(),
                tenant_id: None,
                attempt: None,
                dispatch_generation: None,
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
                worker_id: None,
                attempt: None,
                dispatch_generation: None,
            },
        )
        .unwrap();
        let valid_env = SignedExecutionEnvelope {
            job_token: Some(valid_tok),
            ..expired_env
        };
        let valid_env_bytes = serde_json::to_vec(&valid_env).unwrap();
        let ok_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/invoke")
                    .header("content-type", "application/json")
                    .body(Body::from(valid_env_bytes.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_resp.status(), StatusCode::ACCEPTED);

        // Replaying the same SignedExecutionEnvelope job_token MUST fail 401
        let replay_tok_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/invoke")
                    .header("content-type", "application/json")
                    .body(Body::from(valid_env_bytes))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(replay_tok_resp.status(), StatusCode::UNAUTHORIZED);

        // Forged X-Stream-Signature -> 401
        let bad_sig_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/invoke")
                    .header("content-type", "application/json")
                    .header("x-stream-timestamp", Utc::now().timestamp().to_string())
                    .header("x-stream-signature", "sha256=deadbeef")
                    .body(Body::from(r#"{"job_id":"job_1"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_sig_resp.status(), StatusCode::UNAUTHORIZED);

        // Valid X-Stream-Signature + fresh timestamp authenticates Direct db_poll invoke -> 200
        let direct_body = br#"{"job_id":"job_direct"}"#;
        let ts_now = Utc::now().timestamp().to_string();
        let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(ts_now.as_bytes());
        mac.update(b".");
        mac.update(direct_body);
        let sig_hdr = format!("sha256={}", hex::encode(mac.finalize().into_bytes()));
        let direct_ok = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/invoke?sync=true")
                    .header("content-type", "application/json")
                    .header("x-stream-timestamp", ts_now.clone())
                    .header("x-stream-signature", sig_hdr.clone())
                    .body(Body::from(&direct_body[..]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(direct_ok.status(), StatusCode::OK);

        // Replaying the same X-Stream-Signature MUST fail 401
        let replay_sig_resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/invoke")
                    .header("content-type", "application/json")
                    .header("x-stream-timestamp", ts_now)
                    .header("x-stream-signature", sig_hdr)
                    .body(Body::from(&direct_body[..]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(replay_sig_resp.status(), StatusCode::UNAUTHORIZED);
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

        let short_app =
            build_worker_http_router(Arc::new(StubWorkerHandler), Some("too-short".into()));
        let short_resp = short_app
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
        assert_eq!(short_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn worker_http_invoke_async_returns_202_immediately_and_enforces_backpressure() {
        use tokio::sync::Notify;

        struct SlowWorkerHandler {
            release: Arc<Notify>,
        }
        #[async_trait]
        impl WorkerHttpHandler for SlowWorkerHandler {
            async fn execute_job_id(&self, job_id: &str) -> CoreResult<String> {
                self.release.notified().await;
                Ok(format!("done-{job_id}"))
            }
        }

        let release = Arc::new(Notify::new());
        let secret = "0123456789abcdef0123456789abcdef".to_string();
        let app = build_worker_http_router_with_limits(
            Arc::new(SlowWorkerHandler {
                release: Arc::clone(&release),
            }),
            Some(secret.clone()),
            None,
            false,
            None,
            1,
        );

        let sign = |body: &[u8]| -> (String, String) {
            let ts = Utc::now().timestamp().to_string();
            let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).unwrap();
            mac.update(ts.as_bytes());
            mac.update(b".");
            mac.update(body);
            (
                ts,
                format!("sha256={}", hex::encode(mac.finalize().into_bytes())),
            )
        };

        let body1 = br#"{"job_id":"job_slow_1"}"#;
        let (ts1, sig1) = sign(body1);
        let resp1 = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            app.clone().oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/invoke")
                    .header("content-type", "application/json")
                    .header("x-stream-timestamp", ts1)
                    .header("x-stream-signature", sig1)
                    .body(Body::from(&body1[..]))
                    .unwrap(),
            ),
        )
        .await
        .expect("async /invoke must return 202 without waiting for transcode")
        .unwrap();
        assert_eq!(resp1.status(), StatusCode::ACCEPTED);

        // Second concurrent invoke when capacity=1 must fail fast with 503 + Retry-After.
        let body2 = br#"{"job_id":"job_slow_2"}"#;
        let (ts2, sig2) = sign(body2);
        let resp2 = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/invoke")
                    .header("content-type", "application/json")
                    .header("x-stream-timestamp", ts2)
                    .header("x-stream-signature", sig2)
                    .body(Body::from(&body2[..]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp2.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp2
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("5")
        );

        release.notify_waiters();
    }
}
