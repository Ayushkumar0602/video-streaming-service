//! Control Plane Worker Protocol (`/v1/internal/workers/*`) and stateless HTTP worker
//! router (`--mode worker-http` + `SignedExecutionEnvelope`).

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use chrono::{Duration as ChronoDuration, Utc};
use futures_util::StreamExt;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;
use stream_core::{
    is_aes128_encryption_mode, mint_job_token_with_generation, new_id,
    resolve_aes128_derivation_secret,
    resolve_effective_packaging_layout, verify_job_token, AdminJobRecord, AdminWorkerRecord,
    AppConfig, ClusterEvent, ComputeDispatchRequest, CoreError, CoreResult, DistributedChunkMeta,
    EncryptionKeyProvider, ExecutionLogEntry, FinalizeVideoCompletion, HeartbeatOutcome, Rendition,
    SignedExecutionEnvelope, SignedJobClaims, StaticAes128KeyProvider, StorageKeys, TranscodeJob,
    VideoAsset, VideoStatus, WebhookEvent, WebhookOutboxEntry, WebhookOutboxStatus,
    WorkerCallbackUrls, WorkerCapabilities, WorkerChunkCompleteRequest, WorkerChunkFanoutRequest,
    WorkerEncryptionSpec, WorkerHeartbeatRequest, WorkerHeartbeatResponse, WorkerHeartbeatStatus,
    WorkerJobManifest, WorkerPresignedDownloadTarget, WorkerPresignedUploadTarget,
    WorkerTranscodeOptions, MIN_HMAC_SECRET_BYTES,
};
use stream_http_core::resolve_storage_with_sync;
use subtle::ConstantTimeEq;
use tracing::warn;

use crate::error::ApiError;
use crate::AppState;

const DEFAULT_WORKER_LEASE_SECS: i64 = 60;
const MIN_WORKER_LEASE_SECS: i64 = 5;
const MAX_WORKER_LEASE_SECS: i64 = 3600;
const DEFAULT_RETRY_AFTER_SECS: i64 = 10;
const DEFAULT_OUTBOX_MAX_ATTEMPTS: u32 = 8;
const MAX_PRESIGN_KEYS_PER_REQUEST: usize = 5000;

/// Routes mounted on the Control Plane for DB-less remote workers and serverless callbacks.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/internal/workers/jobs/claim", post(claim_worker_job))
        .route(
            "/v1/internal/workers/jobs/{job_id}/heartbeat",
            post(heartbeat_worker_job),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/presign-uploads",
            post(presign_worker_uploads),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/presign-downloads",
            post(presign_worker_downloads),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/source",
            get(download_worker_source),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/object/{*key}",
            get(download_worker_object)
                .put(upload_worker_object)
                .layer(DefaultBodyLimit::disable()),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/fanout",
            post(complete_worker_split_fanout),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/chunk-complete",
            post(complete_worker_chunk),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/progress",
            post(report_worker_progress),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/stage-timing",
            post(record_worker_stage_timing),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/status",
            get(get_worker_job_status),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/complete",
            post(report_worker_complete),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/fail",
            post(fail_worker_job),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/release",
            post(release_worker_job),
        )
        .route(
            "/v1/internal/workers/jobs/{job_id}/cleanup",
            post(cleanup_worker_job),
        )
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct WorkerClaimRequest {
    #[serde(flatten)]
    pub capabilities: WorkerCapabilities,
    pub job_id: Option<String>,
    pub lease_secs: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct WorkerPresignUploadsRequest {
    pub keys: Vec<String>,
    #[serde(default)]
    pub worker_id: Option<String>,
    #[serde(default)]
    pub attempt: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct WorkerPresignUploadsResponse {
    pub targets: Vec<WorkerPresignedUploadTarget>,
}

#[derive(Debug, Serialize)]
pub struct WorkerPresignDownloadsResponse {
    pub targets: Vec<WorkerPresignedDownloadTarget>,
}

#[derive(Debug, Serialize)]
pub struct WorkerFanoutAck {
    pub ok: bool,
    pub job_id: String,
    pub video_id: String,
    pub chunk_job_ids: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct WorkerChunkCompleteAck {
    pub ok: bool,
    pub job_id: String,
    pub video_id: String,
    pub stitch_job_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct WorkerObjectQuery {
    pub token: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct WorkerProgressPayload {
    pub progress_pct: u8,
    pub stage_detail: Option<String>,
    #[serde(default)]
    pub stage_timing_ms: Option<u64>,
    #[serde(default)]
    pub worker_id: Option<String>,
    #[serde(default)]
    pub attempt: Option<i32>,
}

#[derive(Debug, Deserialize)]
pub struct WorkerStageTimingPayload {
    pub stage: String,
    pub elapsed_ms: u64,
    #[serde(default)]
    pub worker_id: Option<String>,
    #[serde(default)]
    pub attempt: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct WorkerJobStatusResponse {
    pub state: &'static str,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct WorkerCompletePayload {
    #[serde(default = "default_true")]
    pub ok: bool,
    pub error_message: Option<String>,
    pub duration_secs: Option<f64>,
    pub source_width: Option<u32>,
    pub source_height: Option<u32>,
    pub has_dash: Option<bool>,
    pub poster_key: Option<String>,
    #[serde(alias = "storyboard_key")]
    pub storyboard_vtt_key: Option<String>,
    pub encryption_mode: Option<String>,
    pub renditions: Vec<Rendition>,
    pub stage_timings_ms: HashMap<String, u64>,
    #[serde(default)]
    pub worker_id: Option<String>,
    #[serde(default)]
    pub attempt: Option<i32>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct WorkerFailPayload {
    #[serde(alias = "error_message")]
    pub error: String,
    #[serde(default = "default_true")]
    pub retryable: bool,
    pub worker_id: Option<String>,
    #[serde(default)]
    pub attempt: Option<i32>,
    pub retry_after_secs: Option<i64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct WorkerReleasePayload {
    pub reason: Option<String>,
    pub defer_after_secs: Option<u64>,
    pub worker_id: Option<String>,
    #[serde(default)]
    pub attempt: Option<i32>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct WorkerCleanupPayload {
    pub cmaf_only: bool,
    pub cancel: bool,
    pub reason: Option<String>,
    pub worker_id: Option<String>,
    pub attempt: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct WorkerCallbackAck {
    pub ok: bool,
    pub job_id: String,
    pub video_id: String,
}

fn resolve_job_token_secret(_state: &AppState) -> Option<String> {
    if let Ok(v) = std::env::var("STREAM_WORKER_CONTROL_TOKEN") {
        let trimmed = v.trim();
        if trimmed.len() >= MIN_HMAC_SECRET_BYTES {
            return Some(trimmed.to_string());
        }
        if !trimmed.is_empty() {
            warn!(
                env_var = "STREAM_WORKER_CONTROL_TOKEN",
                min_bytes = MIN_HMAC_SECRET_BYTES,
                "ignoring worker job token secret shorter than minimum required bytes"
            );
        }
    }
    None
}

fn resolve_worker_control_secrets(_state: &AppState) -> Vec<String> {
    let mut secrets = Vec::new();
    if let Ok(v) = std::env::var("STREAM_WORKER_CONTROL_TOKEN") {
        let trimmed = v.trim();
        if trimmed.len() >= MIN_HMAC_SECRET_BYTES {
            secrets.push(trimmed.to_string());
        } else if !trimmed.is_empty() {
            warn!(
                env_var = "STREAM_WORKER_CONTROL_TOKEN",
                min_bytes = MIN_HMAC_SECRET_BYTES,
                "ignoring worker control secret shorter than minimum required bytes"
            );
        }
    }
    secrets
}

fn extract_bearer_token(headers: &HeaderMap) -> Option<&str> {
    headers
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
}

fn ct_eq_secret(expected: &str, candidate: &str) -> bool {
    let expected_digest = Sha256::digest(expected.as_bytes());
    let candidate_digest = Sha256::digest(candidate.as_bytes());
    bool::from(expected_digest.ct_eq(&candidate_digest))
}

fn verify_worker_control_bearer(state: &AppState, headers: &HeaderMap) -> Result<(), ApiError> {
    let secrets = resolve_worker_control_secrets(state);
    if secrets.is_empty() {
        return Err(ApiError(CoreError::Unauthorized(
            "worker control authentication secret is not configured".into(),
        )));
    }
    let token = extract_bearer_token(headers).ok_or_else(|| {
        ApiError(CoreError::Unauthorized(
            "missing worker control bearer token".into(),
        ))
    })?;
    if secrets.iter().any(|expected| ct_eq_secret(expected, token)) {
        Ok(())
    } else {
        Err(ApiError(CoreError::Unauthorized(
            "invalid worker control bearer token".into(),
        )))
    }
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
    let token = extract_bearer_token(headers).ok_or_else(|| {
        ApiError(CoreError::Unauthorized(
            "missing worker job bearer token".into(),
        ))
    })?;

    verify_job_token(&secret, token, job_id, Utc::now().timestamp()).map_err(ApiError)
}

enum WorkerCallerAuth {
    JobToken {
        claims: SignedJobClaims,
        raw_token: String,
    },
    #[allow(dead_code)]
    ControlSecret,
}

fn verify_worker_job_or_control(
    state: &AppState,
    headers: &HeaderMap,
    job_id: &str,
) -> Result<WorkerCallerAuth, ApiError> {
    let token = extract_bearer_token(headers).ok_or_else(|| {
        ApiError(CoreError::Unauthorized(
            "missing worker job bearer token".into(),
        ))
    })?;
    let claims = verify_worker_bearer(state, headers, job_id)?;
    Ok(WorkerCallerAuth::JobToken {
        claims,
        raw_token: token.to_string(),
    })
}

fn verify_scoped_job_token_header_or_query(
    state: &AppState,
    headers: &HeaderMap,
    query_token: Option<&str>,
    job_id: &str,
) -> Result<SignedJobClaims, ApiError> {
    let secret = resolve_job_token_secret(state).ok_or_else(|| {
        ApiError(CoreError::Unauthorized(
            "worker job token verifier secret is not configured".into(),
        ))
    })?;
    let header_token = extract_bearer_token(headers);
    if header_token.is_none()
        && state.config.security.hardened
        && query_token.is_some_and(|s| !s.trim().is_empty())
    {
        return Err(ApiError(CoreError::Unauthorized(
            "query ?token= is disabled on internal worker routes in hardened mode; pass Authorization: Bearer <job_token>".into(),
        )));
    }
    let token = header_token
        .or_else(|| query_token.map(str::trim).filter(|s| !s.is_empty()))
        .ok_or_else(|| {
            ApiError(CoreError::Unauthorized(
                "missing scoped worker job token".into(),
            ))
        })?;
    verify_job_token(&secret, token, job_id, Utc::now().timestamp()).map_err(ApiError)
}

fn validate_job_id_segment(job_id: &str) -> Result<(), ApiError> {
    let trimmed = job_id.trim();
    if trimmed.is_empty()
        || trimmed == "."
        || trimmed == ".."
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains('\0')
        || trimmed.contains("..")
    {
        return Err(ApiError(CoreError::Validation(format!(
            "invalid job_id '{job_id}'"
        ))));
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct VerifiedLeaseOwner {
    worker_id: String,
    attempt: i32,
    dispatch_generation: u32,
}

fn is_leased_job_status(status: &str) -> bool {
    status.eq_ignore_ascii_case("running") || status.eq_ignore_ascii_case("leased")
}

fn verify_active_lease_ownership(
    job_id: &str,
    job_record: Option<&AdminJobRecord>,
    auth: &WorkerCallerAuth,
    payload_worker_id: Option<&str>,
    payload_attempt: Option<i32>,
    allow_already_completed_match: bool,
) -> Result<VerifiedLeaseOwner, ApiError> {
    verify_active_lease_ownership_with_cancel(
        job_id,
        job_record,
        auth,
        payload_worker_id,
        payload_attempt,
        allow_already_completed_match,
        false,
    )
}

fn verify_active_lease_ownership_with_cancel(
    job_id: &str,
    job_record: Option<&AdminJobRecord>,
    auth: &WorkerCallerAuth,
    payload_worker_id: Option<&str>,
    payload_attempt: Option<i32>,
    allow_already_completed_match: bool,
    allow_cancelled_match: bool,
) -> Result<VerifiedLeaseOwner, ApiError> {
    let job = job_record.ok_or_else(|| ApiError(CoreError::NotFound(format!("job '{job_id}'"))))?;
    let status_ok = is_leased_job_status(&job.status)
        || (allow_already_completed_match && job.status.eq_ignore_ascii_case("completed"))
        || (allow_cancelled_match && job.status.eq_ignore_ascii_case("cancelled"));
    if !status_ok {
        return Err(ApiError(CoreError::Conflict(format!(
            "job '{job_id}' is not actively leased (status '{}')",
            job.status
        ))));
    }

    let active_worker_id = job
        .claimed_by
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            ApiError(CoreError::Conflict(format!(
                "job '{job_id}' has no active lease owner (status '{}')",
                job.status
            )))
        })?;
    let active_attempt = i32::try_from(job.attempt).unwrap_or(i32::MAX);
    let active_generation = job.dispatch_generation.max(1);

    match auth {
        WorkerCallerAuth::JobToken { claims, .. } => {
            let token_worker = claims
                .worker_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ApiError(CoreError::Conflict(format!(
                        "job token for '{job_id}' is missing lease worker_id claim"
                    )))
                })?;
            let token_attempt = claims.attempt.ok_or_else(|| {
                ApiError(CoreError::Conflict(format!(
                    "job token for '{job_id}' is missing lease attempt claim"
                )))
            })?;
            if token_worker != active_worker_id
                || token_attempt != active_attempt
                || claims
                    .dispatch_generation
                    .is_some_and(|tok_gen| tok_gen != active_generation)
            {
                return Err(ApiError(CoreError::Conflict(format!(
                    "stale job lease for '{job_id}': token=(worker='{token_worker}', attempt={token_attempt}, gen={:?}), active=(worker='{active_worker_id}', attempt={active_attempt}, gen={active_generation})",
                    claims.dispatch_generation
                ))));
            }
            if let Some(pw) = payload_worker_id.map(str::trim).filter(|s| !s.is_empty()) {
                if pw != token_worker {
                    return Err(ApiError(CoreError::Conflict(format!(
                        "stale job lease worker for '{job_id}': payload worker '{pw}' != active '{token_worker}'"
                    ))));
                }
            }
            if let Some(pa) = payload_attempt {
                if pa != active_attempt {
                    return Err(ApiError(CoreError::Conflict(format!(
                        "stale job attempt for '{job_id}': payload attempt {pa} != active {active_attempt}"
                    ))));
                }
            }
            Ok(VerifiedLeaseOwner {
                worker_id: token_worker.to_string(),
                attempt: token_attempt,
                dispatch_generation: active_generation,
            })
        }
        WorkerCallerAuth::ControlSecret => {
            let pw = payload_worker_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ApiError(CoreError::Conflict(format!(
                        "worker_id is required on ControlSecret lease callbacks for '{job_id}'"
                    )))
                })?;
            if pw != active_worker_id {
                return Err(ApiError(CoreError::Conflict(format!(
                    "stale worker lease for '{job_id}': caller worker '{pw}' != active '{active_worker_id}'"
                ))));
            }
            let pa = payload_attempt.ok_or_else(|| {
                ApiError(CoreError::Conflict(format!(
                    "attempt is required on ControlSecret lease callbacks for '{job_id}'"
                )))
            })?;
            if pa != active_attempt {
                return Err(ApiError(CoreError::Conflict(format!(
                    "stale job attempt for '{job_id}': caller attempt {pa} != active {active_attempt}"
                ))));
            }
            Ok(VerifiedLeaseOwner {
                worker_id: active_worker_id.to_string(),
                attempt: active_attempt,
                dispatch_generation: active_generation,
            })
        }
    }
}

async fn mark_worker_job_finished_heartbeat(state: &AppState, worker_id: &str) {
    let now = Utc::now();
    if let Ok(workers) = state.metadata.list_active_workers(now, 3600, 200).await {
        if let Some(mut record) = workers.into_iter().find(|w| w.worker_id == worker_id) {
            record.active_jobs = record.active_jobs.saturating_sub(1);
            record.last_heartbeat_at = now;
            record.is_stale = false;
            let _ = state.metadata.upsert_worker_heartbeat(&record).await;
        }
    }
}

async fn notify_dispatch_bridge_for_jobs(
    state: &AppState,
    video: &VideoAsset,
    jobs: &[TranscodeJob],
) {
    if jobs.is_empty() {
        return;
    }
    let dispatch_policy = state.runtime_policy.get().await.dispatch;
    for job in jobs {
        state.dispatch_bridge.notify_job_enqueued(
            dispatch_policy.clone(),
            ComputeDispatchRequest {
                job_id: job.id.clone(),
                video_id: job.video_id.clone(),
                storage_location: video.storage_location.clone(),
                tenant_id: video.tenant_id.clone(),
                attempt: Some(job.attempts.max(1)),
                dispatch_generation: Some(job.dispatch_generation.max(1)),
            },
        );
    }
}

fn is_root_or_split_job_kind(job_kind: &str) -> bool {
    matches!(job_kind, "" | "full" | "split")
}

async fn fail_pre_dispatch_job(
    state: &AppState,
    job: &stream_core::TranscodeJob,
    video: &VideoAsset,
    worker_id: &str,
    err: &CoreError,
) {
    let err_msg = err.to_string();
    let _ = state
        .queue
        .fail(&job.id, worker_id, &err_msg, DEFAULT_RETRY_AFTER_SECS)
        .await;
    if job.attempts >= job.max_attempts {
        let outbox_entry = build_webhook_outbox_entry(
            &state.config,
            WebhookEvent::failed(&video.id, &err_msg, video.webhook_url.clone()),
        );
        let _ = state
            .metadata
            .transition_video_status_with_outbox(
                &video.id,
                VideoStatus::Failed,
                None,
                Some(&err_msg),
                outbox_entry.as_ref(),
            )
            .await;
    } else if video.status == VideoStatus::Processing && is_root_or_split_job_kind(&job.job_kind) {
        let _ = state
            .metadata
            .transition_video_status(&video.id, VideoStatus::Queued, Some(0), None)
            .await;
    }
}

async fn resolve_job_context(
    state: &AppState,
    job_id: &str,
    auth: &WorkerCallerAuth,
) -> Result<(String, Option<AdminJobRecord>), ApiError> {
    match auth {
        WorkerCallerAuth::JobToken { claims, .. } => {
            let job = state.metadata.get_admin_job(job_id).await?;
            if let Some(ref j) = job {
                if j.video_id != claims.video_id {
                    return Err(ApiError(CoreError::Forbidden(
                        "job token video_id does not match job record".into(),
                    )));
                }
            }
            Ok((claims.video_id.clone(), job))
        }
        WorkerCallerAuth::ControlSecret => {
            let job = state
                .metadata
                .get_admin_job(job_id)
                .await?
                .ok_or_else(|| ApiError(CoreError::NotFound(format!("job '{job_id}'"))))?;
            Ok((job.video_id.clone(), Some(job)))
        }
    }
}

async fn resolve_control_plane_base_url(
    state: &AppState,
    headers: &HeaderMap,
    uri: &Uri,
    peer_addr: Option<std::net::SocketAddr>,
) -> String {
    if let Ok(env_url) = std::env::var("STREAM_CONTROL_PLANE_URL") {
        let trimmed = env_url.trim().trim_end_matches('/');
        if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            return trimmed.to_string();
        }
    }

    let trust_proxy = super::is_trusted_proxy_ip(peer_addr, &state.config.server.trusted_proxies);
    let forwarded_host = if trust_proxy {
        headers
            .get("x-forwarded-host")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(',').next())
            .map(str::trim)
            .filter(|s| {
                !s.is_empty()
                    && !s.contains('/')
                    && !s.contains('@')
                    && !s.chars().any(char::is_whitespace)
            })
    } else {
        None
    };
    let host_header = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| {
            !s.is_empty()
                && !s.contains('/')
                && !s.contains('@')
                && !s.chars().any(char::is_whitespace)
        });

    if let Some(host) = if trust_proxy {
        forwarded_host.or(host_header)
    } else {
        None
    } {
        let forwarded_proto = stream_http_core::extract_forwarded_proto(headers, trust_proxy);
        let scheme = match uri.scheme_str() {
            Some("https") => "https",
            Some("http") => "http",
            _ => forwarded_proto.unwrap_or("http"),
        };
        return format!("{scheme}://{host}");
    }

    let fallback_host = match state.config.server.host.trim() {
        "" | "0.0.0.0" | "::" | "[::]" => "127.0.0.1",
        other => other,
    };
    format!("http://{fallback_host}:{}", state.config.server.port)
}

async fn resolve_transcode_and_encryption(
    state: &AppState,
    job_id: &str,
    video: &VideoAsset,
) -> CoreResult<(WorkerTranscodeOptions, Option<WorkerEncryptionSpec>)> {
    let mut transcoder = state.config.transcoder.clone();
    let mut gop_size = 0;
    let effective_policy = match state.metadata.get_runtime_policy().await {
        Ok(Some(policy)) => Some(policy),
        Ok(None) => {
            let cached = state.runtime_policy.get().await;
            (cached.version > 0).then_some(cached)
        }
        Err(err) => {
            warn!(
                error = %err,
                job_id = %job_id,
                "failed loading runtime policy; falling back to cached/static transcoder config"
            );
            let cached = state.runtime_policy.get().await;
            (cached.version > 0).then_some(cached)
        }
    };
    if let Some(policy) = effective_policy {
        if !policy.media.profiles.is_empty() {
            transcoder.profiles = policy.media.profiles;
        }
        transcoder.remux_if_compatible = policy.media.remux_if_compatible;
        if !policy.media.encryption_mode.trim().is_empty() {
            transcoder.encryption_mode = policy.media.encryption_mode;
        }
        if !policy.media.encode_preset.trim().is_empty() {
            transcoder.encode_preset = policy.media.encode_preset;
        }
        transcoder.ffmpeg_threads = policy.media.ffmpeg_threads;
        transcoder.max_fps = policy.media.max_fps;
        if policy.media.segment_duration_secs > 0 {
            transcoder.segment_duration_secs = policy.media.segment_duration_secs;
        }
        transcoder.distributed_chunking = policy.media.distributed_chunking;
        if policy.media.distributed_split_min_secs > 0 {
            transcoder.distributed_split_min_secs = policy.media.distributed_split_min_secs;
        }
        gop_size = policy.media.gop_size;
    }

    let profiles = AppConfig::resolve_transcoder_profiles(&transcoder)?;
    let packaging_layout = resolve_effective_packaging_layout(
        video.manifest_mode,
        state.config.transcoder.packaging_layout,
    );
    let opts = WorkerTranscodeOptions {
        profiles,
        remux_if_compatible: transcoder.remux_if_compatible,
        encode_preset: transcoder.encode_preset.clone(),
        ffmpeg_threads: transcoder.ffmpeg_threads,
        max_fps: transcoder.max_fps,
        segment_duration_secs: transcoder.segment_duration_secs,
        gop_size,
        keyframe_interval_secs: transcoder.keyframe_interval_secs,
        packaging_layout,
        manifest_mode: video.manifest_mode,
        packager: state.config.transcoder.packager,
        chunk_split_min_duration_secs: transcoder.chunk_split_min_duration_secs,
        chunk_segment_secs: transcoder.chunk_segment_secs,
        chunk_max_parallel: transcoder.chunk_max_parallel,
        distributed_chunking: transcoder.distributed_chunking,
        distributed_split_min_secs: transcoder.distributed_split_min_secs.max(1),
        probe_timeout_secs: transcoder.probe_timeout_secs,
        transcode_timeout_secs: transcoder.transcode_timeout_secs,
    };

    let encryption = if is_aes128_encryption_mode(&transcoder.encryption_mode) {
        let secret = resolve_aes128_derivation_secret(&state.config, None).ok_or_else(|| {
            CoreError::Validation(
                "encryption_mode = 'aes-128' requires shared STREAM_MASTER_KEY or auth.jwt_hs256_secret on control plane".into(),
            )
        })?;
        let provider = StaticAes128KeyProvider::new(secret)?;
        provider
            .issue_key(&video.id, &transcoder.encryption_mode)
            .await?
            .map(|k| WorkerEncryptionSpec::from_media_key(&transcoder.encryption_mode, &k))
    } else {
        None
    };

    Ok((opts, encryption))
}

fn resolve_source_key(job: &stream_core::TranscodeJob, video: &VideoAsset) -> CoreResult<String> {
    let from_job = job.source_key.trim();
    if !from_job.is_empty() {
        return Ok(from_job.to_string());
    }
    if let Some(from_video) = video
        .source_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Ok(from_video.to_string());
    }
    let ext = resolve_extension(None, video.original_filename.as_deref());
    StorageKeys::raw_source(&video.id, &ext)
}

fn resolve_extension(source_key: Option<&str>, original_filename: Option<&str>) -> String {
    let candidate = source_key
        .and_then(|s| std::path::Path::new(s).extension().and_then(|e| e.to_str()))
        .or_else(|| {
            original_filename
                .and_then(|s| std::path::Path::new(s).extension().and_then(|e| e.to_str()))
        });

    match candidate {
        Some(ext)
            if !ext.is_empty()
                && ext.len() <= 16
                && ext.chars().all(|c| c.is_ascii_alphanumeric()) =>
        {
            ext.to_ascii_lowercase()
        }
        _ => "mp4".to_string(),
    }
}

fn build_webhook_outbox_entry(cfg: &AppConfig, event: WebhookEvent) -> Option<WebhookOutboxEntry> {
    let target_url = event
        .override_url
        .as_deref()
        .or(cfg.webhooks.url.as_deref())
        .map(str::trim)
        .filter(|u| !u.is_empty())?
        .to_string();

    let payload_json = serde_json::to_string(&event).ok()?;
    let now = Utc::now();
    Some(WebhookOutboxEntry {
        id: new_id(),
        video_id: event.video_id,
        event_type: event.event_type,
        target_url,
        payload_json,
        status: WebhookOutboxStatus::Pending,
        attempts: 0,
        max_attempts: DEFAULT_OUTBOX_MAX_ATTEMPTS,
        next_attempt_at: now,
        lease_token: None,
        last_error: None,
        created_at: now,
        updated_at: now,
    })
}

async fn record_worker_log(
    state: &AppState,
    job_id: &str,
    video_id: &str,
    worker_id: Option<&str>,
    level: &str,
    stage: &str,
    message: impl Into<String>,
) {
    let _ = state
        .metadata
        .append_execution_log(&ExecutionLogEntry {
            id: new_id(),
            occurred_at: Utc::now(),
            level: level.to_string(),
            component: "worker".to_string(),
            target: "stream_api::internal_workers".to_string(),
            video_id: Some(video_id.to_string()),
            job_id: Some(job_id.to_string()),
            upload_id: None,
            worker_id: worker_id.map(ToOwned::to_owned),
            stage: Some(stage.to_string()),
            message: message.into(),
            details_json: None,
        })
        .await;
}

async fn cleanup_published_artifacts(
    state: &AppState,
    storage_location: &str,
    tenant_id: Option<&str>,
    video_id: &str,
    cmaf_only: bool,
) {
    let Ok(storage) =
        resolve_storage_with_sync(&state.storage_resolver, storage_location, tenant_id).await
    else {
        return;
    };
    if let Ok(cmaf_prefix) = StorageKeys::cmaf_prefix(video_id) {
        if let Err(err) = storage.delete_prefix(&cmaf_prefix).await {
            warn!(video_id = %video_id, error = %err, "failed cleaning up cmaf prefix");
        }
    }
    if cmaf_only {
        return;
    }
    for prefix in [
        StorageKeys::poster_thumbnail(video_id),
        StorageKeys::storyboard_sprite(video_id),
        StorageKeys::storyboard_vtt(video_id),
        StorageKeys::chunk_tmp_prefix(video_id),
    ]
    .into_iter()
    .flatten()
    {
        if let Err(err) = storage.delete_prefix(&prefix).await {
            warn!(video_id = %video_id, error = %err, "failed cleaning up artifact prefix");
        }
    }
}

enum PrepareHttpJobOutcome {
    Ready(Box<WorkerJobManifest>),
    Skipped,
}

async fn prepare_http_job_manifest(
    state: &AppState,
    job: &stream_core::TranscodeJob,
    cap: &WorkerCapabilities,
    worker_id: &str,
    lease_secs: i64,
    token_secret: &str,
    base_url: &str,
) -> Result<PrepareHttpJobOutcome, ApiError> {
    let video = match state.metadata.get_video(&job.video_id).await {
        Ok(v) => v,
        Err(err) => {
            let _ = state
                .queue
                .fail(
                    &job.id,
                    worker_id,
                    &err.to_string(),
                    DEFAULT_RETRY_AFTER_SECS,
                )
                .await;
            return Err(ApiError(err));
        }
    };

    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        let _ = state.queue.complete(&job.id, worker_id).await;
        record_worker_log(
            state,
            &job.id,
            &job.video_id,
            Some(worker_id),
            "WARN",
            "cancelled",
            "job cancelled or parent video deleted",
        )
        .await;
        return Ok(PrepareHttpJobOutcome::Skipped);
    }

    if video.status == VideoStatus::Ready {
        let _ = state.queue.complete(&job.id, worker_id).await;
        return Ok(PrepareHttpJobOutcome::Skipped);
    }
    if video.status == VideoStatus::Failed {
        let _ = state
            .queue
            .fail_with_options(
                &job.id,
                worker_id,
                video
                    .error_message
                    .as_deref()
                    .unwrap_or("parent video already failed"),
                0,
                false,
            )
            .await;
        return Ok(PrepareHttpJobOutcome::Skipped);
    }

    let storage = match resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await
    {
        Ok(s) => s,
        Err(err) => {
            fail_pre_dispatch_job(state, job, &video, worker_id, &err).await;
            return Err(ApiError(err));
        }
    };

    let source_key = match resolve_source_key(job, &video) {
        Ok(k) => k,
        Err(err) => {
            fail_pre_dispatch_job(state, job, &video, worker_id, &err).await;
            return Err(ApiError(err));
        }
    };
    let source_ext = resolve_extension(Some(&source_key), video.original_filename.as_deref());
    let source_size_bytes = storage.stat(&source_key).await.ok().map(|m| m.size);

    let (transcode, encryption) =
        match resolve_transcode_and_encryption(state, &job.id, &video).await {
            Ok(res) => res,
            Err(err) => {
                fail_pre_dispatch_job(state, job, &video, worker_id, &err).await;
                return Err(ApiError(err));
            }
        };
    let quota_policy = match state
        .metadata
        .resolve_effective_tenant_quota(video.tenant_id.as_deref())
        .await
    {
        Ok(q) => q,
        Err(err) => {
            fail_pre_dispatch_job(state, job, &video, worker_id, &err).await;
            return Err(ApiError(err));
        }
    };

    let attempt = i32::try_from(job.attempts.max(1)).unwrap_or(i32::MAX);
    let claimed_worker_id = job
        .claimed_by
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(worker_id);

    let token_ttl_secs = i64::try_from(state.config.transcoder.transcode_timeout_secs.max(3600))
        .unwrap_or(7200)
        .max(lease_secs * 2);
    let exp_unix = Utc::now().timestamp() + token_ttl_secs;
    let job_token = match mint_job_token_with_generation(
        token_secret,
        job.id.clone(),
        job.video_id.clone(),
        video.tenant_id.clone(),
        exp_unix,
        claimed_worker_id,
        attempt,
        Some(job.dispatch_generation.max(1)),
    ) {
        Ok(tok) => tok,
        Err(err) => {
            release_claimed_manifest_on_error(
                state,
                &job.id,
                &job.video_id,
                &job.job_kind,
                worker_id,
                &err,
            )
            .await;
            return Err(ApiError(err));
        }
    };

    let presign_ttl = state.config.effective_presigned_ttl_secs().max(600);
    let source_get_url = match storage.presign_get(&source_key, presign_ttl).await {
        Ok(Some(url)) => Some(url),
        Ok(None) => Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/source",
            job.id
        )),
        Err(err) => {
            release_claimed_manifest_on_error(
                state,
                &job.id,
                &job.video_id,
                &job.job_kind,
                worker_id,
                &err,
            )
            .await;
            return Err(ApiError(err));
        }
    };

    let progress_init = (video.status != VideoStatus::Processing).then_some(0);
    if let Err(err) = state
        .metadata
        .transition_video_status(&job.video_id, VideoStatus::Processing, progress_init, None)
        .await
    {
        if matches!(err, CoreError::InvalidState { .. }) {
            if let Ok(latest) = state.metadata.get_video(&job.video_id).await {
                if latest.status == VideoStatus::Failed {
                    let _ = state
                        .queue
                        .fail_with_options(
                            &job.id,
                            worker_id,
                            latest
                                .error_message
                                .as_deref()
                                .unwrap_or("parent video already failed"),
                            0,
                            false,
                        )
                        .await;
                    return Ok(PrepareHttpJobOutcome::Skipped);
                }
                if matches!(
                    latest.status,
                    VideoStatus::Ready | VideoStatus::Deleting | VideoStatus::Deleted
                ) {
                    let _ = state.queue.complete(&job.id, worker_id).await;
                    return Ok(PrepareHttpJobOutcome::Skipped);
                }
            }
        }
        fail_pre_dispatch_job(state, job, &video, worker_id, &err).await;
        return Err(ApiError(err));
    }

    let now = Utc::now();
    let _ = state
        .metadata
        .upsert_worker_heartbeat(&AdminWorkerRecord {
            worker_id: claimed_worker_id.to_string(),
            hostname: if cap.hostname.trim().is_empty() {
                "remote".to_string()
            } else {
                cap.hostname.trim().to_string()
            },
            server_mode: if cap.worker_mode.trim().is_empty() {
                "worker-http".to_string()
            } else {
                cap.worker_mode.trim().to_string()
            },
            executor_kind: if cap.executor_kind.trim().is_empty() {
                "remote_http".to_string()
            } else {
                cap.executor_kind.trim().to_string()
            },
            accel: if cap.accel.trim().is_empty() {
                "auto".to_string()
            } else {
                cap.accel.trim().to_string()
            },
            active_jobs: 1,
            max_concurrent_jobs: cap.max_concurrent_jobs.max(1),
            free_staging_bytes: cap.free_staging_bytes,
            total_staging_bytes: cap.total_staging_bytes,
            last_heartbeat_at: now,
            started_at: now,
            is_stale: false,
        })
        .await;

    record_worker_log(
        state,
        &job.id,
        &job.video_id,
        Some(claimed_worker_id),
        "INFO",
        "claim",
        format!(
            "remote worker '{}' claimed transcode job (attempt {}/{})",
            claimed_worker_id, job.attempts, job.max_attempts
        ),
    )
    .await;

    let delete_raw_after_ready = state
        .storage_resolver
        .delete_raw_after_ready(&video.storage_location)
        .unwrap_or(state.config.storage.delete_raw_after_ready);

    let callbacks = WorkerCallbackUrls {
        heartbeat_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/heartbeat",
            job.id
        )),
        presign_uploads_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/presign-uploads",
            job.id
        )),
        presign_downloads_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/presign-downloads",
            job.id
        )),
        progress_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/progress",
            job.id
        )),
        fanout_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/fanout",
            job.id
        )),
        chunk_complete_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/chunk-complete",
            job.id
        )),
        complete_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/complete",
            job.id
        )),
        fail_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/fail",
            job.id
        )),
    };

    let parsed_chunk_meta: Option<DistributedChunkMeta> = job
        .chunk_meta_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok());

    Ok(PrepareHttpJobOutcome::Ready(Box::new(WorkerJobManifest {
        job_id: job.id.clone(),
        video_id: job.video_id.clone(),
        tenant_id: video.tenant_id,
        storage_location: video.storage_location,
        source_key,
        source_ext,
        source_get_url,
        source_size_bytes,
        attempt: job.attempts.max(1),
        max_attempts: job.max_attempts.max(1),
        lease_token: job_token,
        lease_expires_at: job.lease_expires_at,
        lease_secs: u64::try_from(lease_secs).unwrap_or(60),
        delete_raw_after_ready,
        transcode,
        encryption,
        job_kind: job.job_kind.clone(),
        parent_job_id: job.parent_job_id.clone(),
        chunk_index: job.chunk_index,
        chunk_meta: parsed_chunk_meta,
        callbacks: Some(callbacks),
        max_video_duration_secs: quota_policy
            .as_ref()
            .and_then(|q| q.max_video_duration_secs),
        max_source_pixels: quota_policy.as_ref().and_then(|q| q.max_source_pixels),
    })))
}

async fn claim_worker_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: Uri,
    connect_info: Option<
        axum::extract::Extension<axum::extract::ConnectInfo<std::net::SocketAddr>>,
    >,
    body: Bytes,
) -> Result<Response, ApiError> {
    verify_worker_control_bearer(&state, &headers)?;
    let token_secret = resolve_job_token_secret(&state).ok_or_else(|| {
        ApiError(CoreError::Unauthorized(
            "worker job token signing secret is not configured".into(),
        ))
    })?;

    let req: WorkerClaimRequest = if body.is_empty() {
        WorkerClaimRequest::default()
    } else {
        serde_json::from_slice(&body).map_err(|err| {
            ApiError(CoreError::Validation(format!(
                "invalid claim request payload: {err}"
            )))
        })?
    };

    let worker_id = if req.capabilities.worker_id.trim().is_empty() {
        "worker-http-default".to_string()
    } else {
        req.capabilities.worker_id.trim().to_string()
    };
    let lease_secs = req
        .lease_secs
        .unwrap_or(DEFAULT_WORKER_LEASE_SECS)
        .clamp(MIN_WORKER_LEASE_SECS, MAX_WORKER_LEASE_SECS);
    let peer_addr =
        connect_info.map(|axum::extract::Extension(axum::extract::ConnectInfo(addr))| addr);
    let base_url = resolve_control_plane_base_url(&state, &headers, &uri, peer_addr).await;

    if let Some(target_job_id) = req
        .job_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        validate_job_id_segment(target_job_id)?;
        let Some(job) = state
            .queue
            .claim_job_by_id(target_job_id, &worker_id, lease_secs)
            .await?
        else {
            return Ok(StatusCode::NO_CONTENT.into_response());
        };
        return match prepare_http_job_manifest(
            &state,
            &job,
            &req.capabilities,
            &worker_id,
            lease_secs,
            &token_secret,
            &base_url,
        )
        .await?
        {
            PrepareHttpJobOutcome::Ready(manifest) => {
                Ok((StatusCode::OK, Json(*manifest)).into_response())
            }
            PrepareHttpJobOutcome::Skipped => Ok(StatusCode::NO_CONTENT.into_response()),
        };
    }

    for _ in 0..5 {
        let Some(job) = state.queue.claim_next(&worker_id, lease_secs).await? else {
            return Ok(StatusCode::NO_CONTENT.into_response());
        };
        if let PrepareHttpJobOutcome::Ready(manifest) = prepare_http_job_manifest(
            &state,
            &job,
            &req.capabilities,
            &worker_id,
            lease_secs,
            &token_secret,
            &base_url,
        )
        .await?
        {
            return Ok((StatusCode::OK, Json(*manifest)).into_response());
        }
    }

    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn heartbeat_worker_job(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(req): Json<WorkerHeartbeatRequest>,
) -> Result<Json<WorkerHeartbeatResponse>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;

    if let Some(lt) = req
        .lease_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        match &auth {
            WorkerCallerAuth::JobToken { raw_token, .. } => {
                if !ct_eq_secret(raw_token, lt) {
                    let secret = resolve_job_token_secret(&state).ok_or_else(|| {
                        ApiError(CoreError::Unauthorized(
                            "worker job token verifier secret is not configured".into(),
                        ))
                    })?;
                    verify_job_token(&secret, lt, &job_id, Utc::now().timestamp())
                        .map_err(ApiError)?;
                }
            }
            WorkerCallerAuth::ControlSecret => {
                let secret = resolve_job_token_secret(&state).ok_or_else(|| {
                    ApiError(CoreError::Unauthorized(
                        "worker job token verifier secret is not configured".into(),
                    ))
                })?;
                verify_job_token(&secret, lt, &job_id, Utc::now().timestamp()).map_err(ApiError)?;
            }
        }
    }

    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = match verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        (!req.worker_id.trim().is_empty()).then_some(req.worker_id.trim()),
        req.attempt,
        false,
    ) {
        Ok(v) => v,
        Err(err) => {
            if let Some(ref j) = job_record {
                if j.status.eq_ignore_ascii_case("cancelled") {
                    let owner_matches = match &auth {
                        WorkerCallerAuth::JobToken { claims, .. } => {
                            let active_attempt = i32::try_from(j.attempt).unwrap_or(i32::MAX);
                            let claim_worker_ok = claims
                                .worker_id
                                .as_deref()
                                .map(str::trim)
                                .is_some_and(|w| !w.is_empty())
                                && j.claimed_by
                                    .as_deref()
                                    .is_none_or(|c| Some(c) == claims.worker_id.as_deref());
                            let req_worker_ok = req.worker_id.trim().is_empty()
                                || Some(req.worker_id.trim()) == claims.worker_id.as_deref();
                            claim_worker_ok
                                && req_worker_ok
                                && claims.attempt == Some(active_attempt)
                                && claims
                                    .dispatch_generation
                                    .is_none_or(|g| g == j.dispatch_generation.max(1))
                        }
                        WorkerCallerAuth::ControlSecret => {
                            req.worker_id.trim().is_empty()
                                || j.claimed_by
                                    .as_deref()
                                    .is_none_or(|c| c == req.worker_id.trim())
                        }
                    };
                    if owner_matches {
                        return Ok(Json(WorkerHeartbeatResponse {
                            status: WorkerHeartbeatStatus::Cancel,
                            lease_expires_at: None,
                        }));
                    }
                }
            }
            return Err(err);
        }
    };
    let worker_id = verified.worker_id;

    let lease_secs = i64::try_from(req.lease_secs)
        .unwrap_or(DEFAULT_WORKER_LEASE_SECS)
        .clamp(MIN_WORKER_LEASE_SECS, MAX_WORKER_LEASE_SECS);

    let now = Utc::now();
    let _ = state
        .metadata
        .upsert_worker_heartbeat(&AdminWorkerRecord {
            worker_id: worker_id.clone(),
            hostname: if req.hostname.trim().is_empty() {
                "remote".to_string()
            } else {
                req.hostname.trim().to_string()
            },
            server_mode: if req.worker_mode.trim().is_empty() {
                "worker-http".to_string()
            } else {
                req.worker_mode.trim().to_string()
            },
            executor_kind: if req.executor_kind.trim().is_empty() {
                "remote_http".to_string()
            } else {
                req.executor_kind.trim().to_string()
            },
            accel: if req.accel.trim().is_empty() {
                "auto".to_string()
            } else {
                req.accel.trim().to_string()
            },
            active_jobs: req.active_jobs,
            max_concurrent_jobs: req.max_concurrent_jobs.max(1),
            free_staging_bytes: req.free_staging_bytes,
            total_staging_bytes: req.total_staging_bytes,
            last_heartbeat_at: now,
            started_at: now,
            is_stale: false,
        })
        .await;

    let expected_attempt = u32::try_from(verified.attempt.max(1)).ok();
    match state
        .queue
        .heartbeat_checked_fenced(
            &job_id,
            &worker_id,
            lease_secs,
            expected_attempt,
            Some(verified.dispatch_generation),
        )
        .await
    {
        Ok(HeartbeatOutcome::Continue) => Ok(Json(WorkerHeartbeatResponse {
            status: WorkerHeartbeatStatus::Continue,
            lease_expires_at: Some(now + ChronoDuration::seconds(lease_secs)),
        })),
        Ok(HeartbeatOutcome::CancelRequested) => Ok(Json(WorkerHeartbeatResponse {
            status: WorkerHeartbeatStatus::Cancel,
            lease_expires_at: None,
        })),
        Err(CoreError::Conflict(msg)) => {
            let video_deleted = matches!(
                state.metadata.get_video(&video_id).await.map(|v| v.status),
                Ok(VideoStatus::Deleting | VideoStatus::Deleted)
            );
            let job_cancelled = job_record
                .as_ref()
                .is_some_and(|j| j.status.eq_ignore_ascii_case("cancelled"));
            if video_deleted || job_cancelled {
                Ok(Json(WorkerHeartbeatResponse {
                    status: WorkerHeartbeatStatus::Cancel,
                    lease_expires_at: None,
                }))
            } else {
                Err(ApiError(CoreError::Conflict(msg)))
            }
        }
        Err(err) => Err(ApiError(err)),
    }
}

async fn presign_worker_uploads(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    uri: Uri,
    connect_info: Option<
        axum::extract::Extension<axum::extract::ConnectInfo<std::net::SocketAddr>>,
    >,
    Json(req): Json<WorkerPresignUploadsRequest>,
) -> Result<Json<WorkerPresignUploadsResponse>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let peer_addr =
        connect_info.map(|axum::extract::Extension(axum::extract::ConnectInfo(addr))| addr);
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    if req.keys.len() > MAX_PRESIGN_KEYS_PER_REQUEST {
        return Err(ApiError(CoreError::Validation(format!(
            "too many keys in presign-uploads request (max {MAX_PRESIGN_KEYS_PER_REQUEST})"
        ))));
    }

    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        req.worker_id.as_deref(),
        req.attempt,
        false,
    )?;
    let expected_prefix = StorageKeys::video_root(&video_id)?;

    let mut validated_keys = Vec::with_capacity(req.keys.len());
    for raw_key in &req.keys {
        if raw_key.contains("..") {
            return Err(ApiError(CoreError::Validation(format!(
                "upload key '{raw_key}' contains forbidden traversal sequence"
            ))));
        }
        let Some(rel) = raw_key.strip_prefix(&expected_prefix) else {
            return Err(ApiError(CoreError::Validation(format!(
                "upload key '{raw_key}' escapes video prefix '{expected_prefix}'"
            ))));
        };
        let normalized_rel = StorageKeys::validate_relative_path(rel)?;
        let canonical = format!("{expected_prefix}{normalized_rel}");
        if canonical != *raw_key {
            return Err(ApiError(CoreError::Validation(format!(
                "upload key '{raw_key}' is not canonical under '{expected_prefix}'"
            ))));
        }
        validated_keys.push((canonical, normalized_rel));
    }

    let video = state.metadata.get_video(&video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::Conflict(format!(
            "video '{video_id}' is deleting or deleted"
        ))));
    }
    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;

    let presign_ttl = state.config.effective_presigned_ttl_secs().max(600);
    let base_url = resolve_control_plane_base_url(&state, &headers, &uri, peer_addr).await;
    let mut fallback_token: Option<String> = None;
    let mut targets = Vec::with_capacity(validated_keys.len());

    for (full_key, normalized_rel) in validated_keys {
        if let Some(signed) = storage.presign_put(&full_key, presign_ttl).await? {
            targets.push(WorkerPresignedUploadTarget {
                key: full_key,
                put_url: signed.url,
                headers: signed.headers.into_iter().collect(),
            });
        } else {
            let token = match &fallback_token {
                Some(tok) => tok.clone(),
                None => {
                    let tok = match &auth {
                        WorkerCallerAuth::JobToken { raw_token, .. } => raw_token.clone(),
                        WorkerCallerAuth::ControlSecret => {
                            let secret = resolve_job_token_secret(&state).ok_or_else(|| {
                                ApiError(CoreError::Unauthorized(
                                    "worker job token signing secret is not configured".into(),
                                ))
                            })?;
                            mint_job_token_with_generation(
                                &secret,
                                job_id.clone(),
                                video_id.clone(),
                                video.tenant_id.clone(),
                                Utc::now().timestamp() + presign_ttl as i64,
                                verified.worker_id.clone(),
                                verified.attempt,
                                Some(verified.dispatch_generation),
                            )?
                        }
                    };
                    fallback_token = Some(tok.clone());
                    tok
                }
            };
            targets.push(WorkerPresignedUploadTarget {
                key: full_key,
                put_url: format!(
                    "{base_url}/v1/internal/workers/jobs/{job_id}/object/{normalized_rel}"
                ),
                headers: HashMap::from([("authorization".to_string(), format!("Bearer {token}"))]),
            });
        }
    }

    Ok(Json(WorkerPresignUploadsResponse { targets }))
}

fn validate_chunk_intermediate_key(
    video_id: &str,
    raw_key: &str,
    field: &str,
) -> Result<(String, String), ApiError> {
    if raw_key.contains("..") {
        return Err(ApiError(CoreError::Validation(format!(
            "{field} '{raw_key}' contains forbidden traversal sequence"
        ))));
    }
    let tmp_prefix = StorageKeys::chunk_tmp_prefix(video_id).map_err(ApiError)?;
    let Some(tmp_rel) = raw_key.strip_prefix(&tmp_prefix) else {
        return Err(ApiError(CoreError::Forbidden(format!(
            "{field} '{raw_key}' escapes intermediate prefix '{tmp_prefix}'"
        ))));
    };
    let canonical = StorageKeys::chunk_intermediate(video_id, tmp_rel).map_err(ApiError)?;
    if canonical != *raw_key {
        return Err(ApiError(CoreError::Validation(format!(
            "{field} '{raw_key}' is not canonical under '{tmp_prefix}'"
        ))));
    }
    let video_root = StorageKeys::video_root(video_id).map_err(ApiError)?;
    let rel_under_video = canonical
        .strip_prefix(&video_root)
        .unwrap_or("")
        .to_string();
    Ok((canonical, rel_under_video))
}

async fn presign_worker_downloads(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    uri: Uri,
    connect_info: Option<
        axum::extract::Extension<axum::extract::ConnectInfo<std::net::SocketAddr>>,
    >,
    Json(req): Json<WorkerPresignUploadsRequest>,
) -> Result<Json<WorkerPresignDownloadsResponse>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let peer_addr =
        connect_info.map(|axum::extract::Extension(axum::extract::ConnectInfo(addr))| addr);
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    if req.keys.len() > MAX_PRESIGN_KEYS_PER_REQUEST {
        return Err(ApiError(CoreError::Validation(format!(
            "too many keys in presign-downloads request (max {MAX_PRESIGN_KEYS_PER_REQUEST})"
        ))));
    }

    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        req.worker_id.as_deref(),
        req.attempt,
        false,
    )?;

    let mut validated_keys = Vec::with_capacity(req.keys.len());
    for raw_key in &req.keys {
        validated_keys.push(validate_chunk_intermediate_key(
            &video_id,
            raw_key,
            "download key",
        )?);
    }

    let video = state.metadata.get_video(&video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::Conflict(format!(
            "video '{video_id}' is deleting or deleted"
        ))));
    }
    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;

    let presign_ttl = state.config.effective_presigned_ttl_secs().max(600);
    let base_url = resolve_control_plane_base_url(&state, &headers, &uri, peer_addr).await;
    let mut fallback_token: Option<String> = None;
    let mut targets = Vec::with_capacity(validated_keys.len());

    for (full_key, rel_under_video) in validated_keys {
        if let Some(signed_url) = storage.presign_get(&full_key, presign_ttl).await? {
            targets.push(WorkerPresignedDownloadTarget {
                key: full_key,
                get_url: signed_url,
                headers: HashMap::new(),
            });
        } else {
            let token = match &fallback_token {
                Some(tok) => tok.clone(),
                None => {
                    let tok = match &auth {
                        WorkerCallerAuth::JobToken { raw_token, .. } => raw_token.clone(),
                        WorkerCallerAuth::ControlSecret => {
                            let secret = resolve_job_token_secret(&state).ok_or_else(|| {
                                ApiError(CoreError::Unauthorized(
                                    "worker job token signing secret is not configured".into(),
                                ))
                            })?;
                            mint_job_token_with_generation(
                                &secret,
                                job_id.clone(),
                                video_id.clone(),
                                video.tenant_id.clone(),
                                Utc::now().timestamp() + presign_ttl as i64,
                                verified.worker_id.clone(),
                                verified.attempt,
                                Some(verified.dispatch_generation),
                            )?
                        }
                    };
                    fallback_token = Some(tok.clone());
                    tok
                }
            };
            targets.push(WorkerPresignedDownloadTarget {
                key: full_key,
                get_url: format!(
                    "{base_url}/v1/internal/workers/jobs/{job_id}/object/{rel_under_video}"
                ),
                headers: HashMap::from([("authorization".to_string(), format!("Bearer {token}"))]),
            });
        }
    }

    Ok(Json(WorkerPresignDownloadsResponse { targets }))
}

async fn download_worker_source(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    Query(query): Query<WorkerObjectQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    validate_job_id_segment(&job_id)?;
    let claims =
        verify_scoped_job_token_header_or_query(&state, &headers, query.token.as_deref(), &job_id)?;
    let job_record = state.metadata.get_admin_job(&job_id).await?;
    let token_auth = WorkerCallerAuth::JobToken {
        claims: claims.clone(),
        raw_token: String::new(),
    };
    let _ = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &token_auth,
        None,
        None,
        false,
    )?;

    let video = state.metadata.get_video(&claims.video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::NotFound(format!(
            "video '{}'",
            claims.video_id
        ))));
    }

    let source_key = if let Some(job) = state.queue.get_job(&job_id).await? {
        if job.video_id != claims.video_id {
            return Err(ApiError(CoreError::Forbidden(
                "job token video_id does not match job record".into(),
            )));
        }
        resolve_source_key(&job, &video)?
    } else if let Some(key) = video
        .source_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        key.to_string()
    } else {
        let ext = resolve_extension(None, video.original_filename.as_deref());
        StorageKeys::raw_source(&video.id, &ext)?
    };

    let expected_root = StorageKeys::video_root(&claims.video_id)?;
    if !source_key.starts_with(&expected_root) {
        return Err(ApiError(CoreError::Forbidden(format!(
            "source key '{source_key}' escapes video prefix '{expected_root}'"
        ))));
    }

    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;
    let meta = storage.stat(&source_key).await?;
    let byte_stream = storage
        .open_read_known_size(&source_key, meta.size, None)
        .await?;

    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(header::CONTENT_LENGTH, HeaderValue::from(meta.size));
    resp_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    let content_type = meta
        .content_type
        .as_deref()
        .and_then(|ct| HeaderValue::from_str(ct).ok())
        .unwrap_or_else(|| HeaderValue::from_static("application/octet-stream"));
    resp_headers.insert(header::CONTENT_TYPE, content_type);

    let body = Body::from_stream(
        byte_stream.map(|res| res.map_err(|err| std::io::Error::other(err.to_string()))),
    );
    Ok((StatusCode::OK, resp_headers, body).into_response())
}

async fn download_worker_object(
    State(state): State<AppState>,
    AxumPath((job_id, key)): AxumPath<(String, String)>,
    Query(query): Query<WorkerObjectQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    validate_job_id_segment(&job_id)?;
    let claims =
        verify_scoped_job_token_header_or_query(&state, &headers, query.token.as_deref(), &job_id)?;
    let job_record = state.metadata.get_admin_job(&job_id).await?;
    let token_auth = WorkerCallerAuth::JobToken {
        claims: claims.clone(),
        raw_token: String::new(),
    };
    let _ = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &token_auth,
        None,
        None,
        false,
    )?;

    if key.contains("..") {
        return Err(ApiError(CoreError::Validation(format!(
            "object key '{key}' contains forbidden traversal sequence"
        ))));
    }
    let normalized_rel = StorageKeys::validate_relative_path(&key)?;
    let full_key = format!(
        "{}{normalized_rel}",
        StorageKeys::video_root(&claims.video_id)?
    );

    let video = state.metadata.get_video(&claims.video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::NotFound(format!(
            "video '{}'",
            claims.video_id
        ))));
    }
    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;
    let meta = storage.stat(&full_key).await?;
    let byte_stream = storage
        .open_read_known_size(&full_key, meta.size, None)
        .await?;

    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(header::CONTENT_LENGTH, HeaderValue::from(meta.size));
    resp_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    let content_type = meta
        .content_type
        .as_deref()
        .and_then(|ct| HeaderValue::from_str(ct).ok())
        .unwrap_or_else(|| HeaderValue::from_static("application/octet-stream"));
    resp_headers.insert(header::CONTENT_TYPE, content_type);

    let body = Body::from_stream(
        byte_stream.map(|res| res.map_err(|err| std::io::Error::other(err.to_string()))),
    );
    Ok((StatusCode::OK, resp_headers, body).into_response())
}

async fn upload_worker_object(
    State(state): State<AppState>,
    AxumPath((job_id, key)): AxumPath<(String, String)>,
    Query(query): Query<WorkerObjectQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<serde_json::Value>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let claims =
        verify_scoped_job_token_header_or_query(&state, &headers, query.token.as_deref(), &job_id)?;
    let job_record = state.metadata.get_admin_job(&job_id).await?;
    let token_auth = WorkerCallerAuth::JobToken {
        claims: claims.clone(),
        raw_token: String::new(),
    };
    let _ = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &token_auth,
        None,
        None,
        false,
    )?;

    if key.contains("..") {
        return Err(ApiError(CoreError::Validation(format!(
            "object key '{key}' contains forbidden traversal sequence"
        ))));
    }
    let normalized_rel = StorageKeys::validate_relative_path(&key)?;
    let full_key = format!(
        "{}{normalized_rel}",
        StorageKeys::video_root(&claims.video_id)?
    );

    let video = state.metadata.get_video(&claims.video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::Conflict(format!(
            "video '{}' is deleting or deleted",
            claims.video_id
        ))));
    }
    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;

    let max_bytes = state.config.server.max_upload_bytes;
    if let Some(content_len) =
        super::uploads::parse_optional_u64_header(&headers, header::CONTENT_LENGTH.as_str())?
    {
        if content_len > max_bytes {
            return Err(ApiError(CoreError::PayloadTooLarge(format!(
                "Content-Length {content_len} exceeds max_upload_bytes {max_bytes}"
            ))));
        }
    }

    let idle_secs = state.config.server.chunk_idle_timeout_secs.max(1);
    let idle_timeout = std::time::Duration::from_secs(idle_secs);
    let max_duration = std::time::Duration::from_secs(idle_secs.saturating_mul(60).max(3600));
    let (reader, exceeded, timed_out) =
        super::uploads::bounded_body_reader(body, max_bytes, idle_timeout, max_duration);
    let written = storage.put_stream(&full_key, reader).await.map_err(|err| {
        ApiError(super::uploads::map_stream_read_err(
            err,
            &exceeded,
            &timed_out,
            format!("worker object body exceeds max_upload_bytes ({max_bytes})"),
            format!("worker object upload timed out after {idle_secs}s of inactivity"),
        ))
    })?;
    Ok(Json(serde_json::json!({
        "ok": true,
        "key": full_key,
        "bytes_written": written,
    })))
}

async fn report_worker_progress(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerProgressPayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let _ = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        false,
    )?;
    let pct = body.progress_pct.min(100);
    state
        .metadata
        .set_video_stage_progress(&video_id, pct, body.stage_detail.as_deref())
        .await?;
    if let (Some(stage), Some(elapsed_ms)) = (body.stage_detail.as_deref(), body.stage_timing_ms) {
        let trimmed = stage.trim();
        if !trimmed.is_empty() {
            let _ = state
                .metadata
                .record_video_stage_timing(&video_id, trimmed, elapsed_ms, Utc::now())
                .await;
        }
    }
    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id,
    }))
}

async fn record_worker_stage_timing(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerStageTimingPayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let _ = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        false,
    )?;
    let stage = body.stage.trim();
    if stage.is_empty() {
        return Err(ApiError(CoreError::Validation(
            "stage must not be empty".into(),
        )));
    }
    state
        .metadata
        .record_video_stage_timing(&video_id, stage, body.elapsed_ms, Utc::now())
        .await?;
    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id,
    }))
}

async fn get_worker_job_status(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
) -> Result<Json<WorkerJobStatusResponse>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let _ = verify_active_lease_ownership_with_cancel(
        &job_id,
        job_record.as_ref(),
        &auth,
        None,
        None,
        true,
        true,
    )?;
    let video = state.metadata.get_video(&video_id).await?;
    let job_cancelled = job_record
        .as_ref()
        .is_some_and(|j| j.status.eq_ignore_ascii_case("cancelled"));
    let status =
        if job_cancelled || matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
            "cancelled"
        } else if video.status == VideoStatus::Ready {
            "already_ready"
        } else {
            "active"
        };
    Ok(Json(WorkerJobStatusResponse { state: status }))
}

fn validate_video_artifact_key(video_id: &str, raw: &str, field: &str) -> CoreResult<()> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(CoreError::Validation(format!("{field} must not be empty")));
    }
    if trimmed.contains("..") {
        return Err(CoreError::Validation(format!(
            "{field} '{trimmed}' contains forbidden traversal sequence"
        )));
    }
    let expected_prefix = StorageKeys::video_root(video_id)?;
    let rel = trimmed.strip_prefix(&expected_prefix).ok_or_else(|| {
        CoreError::Validation(format!(
            "{field} '{trimmed}' escapes video prefix '{expected_prefix}'"
        ))
    })?;
    StorageKeys::validate_relative_path(rel)?;
    Ok(())
}

fn validate_optional_video_artifact_key(
    video_id: &str,
    key: Option<&str>,
    field: &str,
) -> CoreResult<()> {
    let Some(raw) = key.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    validate_video_artifact_key(video_id, raw, field)
}

async fn release_claimed_manifest_on_error(
    state: &AppState,
    job_id: &str,
    video_id: &str,
    job_kind: &str,
    worker_id: &str,
    err: &CoreError,
) {
    if is_root_or_split_job_kind(job_kind) {
        let _ = state
            .metadata
            .transition_video_status(video_id, VideoStatus::Queued, Some(0), None)
            .await;
    }
    if state.queue.release_lease(job_id, worker_id).await.is_err() {
        let _ = state
            .queue
            .fail(
                job_id,
                worker_id,
                &err.to_string(),
                DEFAULT_RETRY_AFTER_SECS,
            )
            .await;
    }
}

async fn complete_worker_split_fanout(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerChunkFanoutRequest>,
) -> Result<Json<WorkerFanoutAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        false,
    )?;

    stream_core::validate_unique_chunk_fanout_indices(&body.chunks).map_err(ApiError)?;

    let video = state.metadata.get_video(&video_id).await?;
    if matches!(
        video.status,
        VideoStatus::Deleting | VideoStatus::Deleted | VideoStatus::Ready | VideoStatus::Failed
    ) {
        return Err(ApiError(CoreError::Conflict(format!(
            "video '{video_id}' is in terminal status '{}'",
            video.status
        ))));
    }

    for chunk in &body.chunks {
        let (canonical_src, _) = validate_chunk_intermediate_key(
            &video_id,
            &chunk.chunk_source_key,
            "chunk_source_key",
        )?;
        let parsed_child: DistributedChunkMeta = serde_json::from_str(&chunk.chunk_meta_json)
            .map_err(|err| {
                ApiError(CoreError::Validation(format!(
                    "invalid child chunk_meta_json for chunk {}: {err}",
                    chunk.chunk_index
                )))
            })?;
        if let Some(child_idx) = parsed_child.chunk_index {
            if child_idx != chunk.chunk_index {
                return Err(ApiError(CoreError::Validation(format!(
                    "chunk {} chunk_meta.chunk_index ({child_idx}) mismatch",
                    chunk.chunk_index
                ))));
            }
        }
        if let Some(ref inner_src) = parsed_child.chunk_source_key {
            let (canonical_inner, _) = validate_chunk_intermediate_key(
                &video_id,
                inner_src,
                "chunk_meta.chunk_source_key",
            )?;
            if canonical_inner != canonical_src {
                return Err(ApiError(CoreError::Validation(format!(
                    "chunk {} chunk_meta.chunk_source_key mismatch",
                    chunk.chunk_index
                ))));
            }
        }
    }

    if let Some(ref audio_key) = body.parent_meta.audio_key {
        let _ = validate_chunk_intermediate_key(&video_id, audio_key, "audio_key")?;
    }
    validate_optional_video_artifact_key(
        &video_id,
        body.parent_meta.poster_key.as_deref(),
        "poster_key",
    )?;
    validate_optional_video_artifact_key(
        &video_id,
        body.parent_meta.storyboard_sprite_key.as_deref(),
        "storyboard_sprite_key",
    )?;
    validate_optional_video_artifact_key(
        &video_id,
        body.parent_meta.storyboard_vtt_key.as_deref(),
        "storyboard_vtt_key",
    )?;

    let parent_meta_json = serde_json::to_string(&body.parent_meta).map_err(|err| {
        ApiError(CoreError::External(format!(
            "failed serializing parent chunk meta: {err}"
        )))
    })?;
    let expected_attempt = u32::try_from(verified.attempt.max(1)).unwrap_or(1);
    let created = state
        .queue
        .enqueue_chunk_fanout_fenced(
            &job_id,
            &verified.worker_id,
            expected_attempt,
            Some(verified.dispatch_generation),
            Some(&parent_meta_json),
            &body.chunks,
        )
        .await?;

    let now = Utc::now();
    for (stage, elapsed_ms) in &body.parent_meta.stage_timings_ms {
        let trimmed = stage.trim();
        if !trimmed.is_empty() {
            let _ = state
                .metadata
                .record_video_stage_timing(&video_id, trimmed, *elapsed_ms, now)
                .await;
        }
    }
    let _ = state
        .metadata
        .set_video_stage_progress(&video_id, 20, Some("transcoding_chunks"))
        .await;

    mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;
    notify_dispatch_bridge_for_jobs(&state, &video, &created).await;
    record_worker_log(
        &state,
        &job_id,
        &video_id,
        Some(verified.worker_id.as_str()),
        "INFO",
        "split_fanout",
        format!(
            "fanned out {} distributed GOP chunk sub-jobs",
            created.len()
        ),
    )
    .await;

    Ok(Json(WorkerFanoutAck {
        ok: true,
        job_id,
        video_id,
        chunk_job_ids: created.into_iter().map(|j| j.id).collect(),
    }))
}

async fn complete_worker_chunk(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerChunkCompleteRequest>,
) -> Result<Json<WorkerChunkCompleteAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        false,
    )?;

    let job = job_record
        .as_ref()
        .ok_or_else(|| ApiError(CoreError::NotFound(format!("job '{job_id}'"))))?;
    if job.job_kind != "chunk" {
        return Err(ApiError(CoreError::Validation(format!(
            "job '{job_id}' has kind '{}', expected 'chunk'",
            job.job_kind
        ))));
    }
    if job.chunk_index != Some(body.chunk_index) {
        return Err(ApiError(CoreError::Validation(format!(
            "chunk_index mismatch for job '{job_id}': payload={}, expected={:?}",
            body.chunk_index, job.chunk_index
        ))));
    }
    if body.tracks.is_empty() {
        return Err(ApiError(CoreError::Validation(
            "chunk completion requires at least one encoded track".into(),
        )));
    }

    let video = state.metadata.get_video(&video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::Conflict(format!(
            "video '{video_id}' is deleting or deleted"
        ))));
    }

    for (idx, track) in body.tracks.iter().enumerate() {
        stream_core::StorageKeys::validate_profile_segment(&track.profile_name)
            .map_err(ApiError)?;
        let _ = validate_chunk_intermediate_key(
            &video_id,
            &track.object_key,
            &format!("tracks[{idx}].object_key"),
        )?;
    }

    let chunk_meta = DistributedChunkMeta {
        chunk_index: Some(body.chunk_index),
        chunk_output_keys: body.tracks.clone(),
        stage_timings_ms: body.stage_timings_ms.clone(),
        ..Default::default()
    };
    let chunk_meta_json = serde_json::to_string(&chunk_meta).map_err(|err| {
        ApiError(CoreError::External(format!(
            "failed serializing chunk completion meta: {err}"
        )))
    })?;
    let expected_attempt = u32::try_from(verified.attempt.max(1)).unwrap_or(1);
    let stitch_opt = state
        .queue
        .try_complete_chunk_and_enqueue_stitch_fenced(
            &job_id,
            &verified.worker_id,
            expected_attempt,
            Some(verified.dispatch_generation),
            &chunk_meta_json,
        )
        .await?;

    let now = Utc::now();
    for (stage, elapsed_ms) in &body.stage_timings_ms {
        let trimmed = stage.trim();
        if !trimmed.is_empty() {
            let _ = state
                .metadata
                .record_video_stage_timing(
                    &video_id,
                    &format!("chunk_{}_{}", body.chunk_index, trimmed),
                    *elapsed_ms,
                    now,
                )
                .await;
        }
    }

    mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;
    if let Some(ref stitch_job) = stitch_opt {
        notify_dispatch_bridge_for_jobs(&state, &video, std::slice::from_ref(stitch_job)).await;
    }
    record_worker_log(
        &state,
        &job_id,
        &video_id,
        Some(verified.worker_id.as_str()),
        "INFO",
        "chunk_completed",
        format!(
            "completed distributed chunk {} (enqueued_stitch={})",
            body.chunk_index,
            stitch_opt.is_some()
        ),
    )
    .await;

    Ok(Json(WorkerChunkCompleteAck {
        ok: true,
        job_id,
        video_id,
        stitch_job_id: stitch_opt.map(|j| j.id),
    }))
}

async fn complete_job_if_leased(
    state: &AppState,
    job_id: &str,
    video_already_ready: bool,
    job_record: Option<&AdminJobRecord>,
    verified_owner: &VerifiedLeaseOwner,
) -> Result<bool, ApiError> {
    if job_record.is_some_and(|j| {
        j.status.eq_ignore_ascii_case("completed")
            && j.claimed_by.as_deref().map(str::trim) == Some(verified_owner.worker_id.as_str())
            && i32::try_from(j.attempt).unwrap_or(i32::MAX) == verified_owner.attempt
            && j.dispatch_generation.max(1) == verified_owner.dispatch_generation
    }) {
        return Ok(false);
    }
    let expected_attempt = u32::try_from(verified_owner.attempt.max(1)).ok();
    match state
        .queue
        .complete_fenced(
            job_id,
            &verified_owner.worker_id,
            expected_attempt,
            Some(verified_owner.dispatch_generation),
        )
        .await
    {
        Ok(()) => Ok(true),
        Err(CoreError::Conflict(msg)) => {
            let latest_matching_completed = state
                .metadata
                .get_admin_job(job_id)
                .await?
                .is_some_and(|j| {
                    j.status.eq_ignore_ascii_case("completed")
                        && j.claimed_by.as_deref().map(str::trim)
                            == Some(verified_owner.worker_id.as_str())
                        && i32::try_from(j.attempt).unwrap_or(i32::MAX) == verified_owner.attempt
                        && j.dispatch_generation.max(1) == verified_owner.dispatch_generation
                });
            if video_already_ready && latest_matching_completed {
                Ok(false)
            } else {
                Err(ApiError(CoreError::Conflict(msg)))
            }
        }
        Err(err) => Err(ApiError(err)),
    }
}

async fn report_worker_complete(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerCompletePayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;

    if !body.ok {
        let msg = body
            .error_message
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("remote worker execution failed");
        fail_worker_job_inner(
            &state,
            &job_id,
            &video_id,
            job_record.as_ref(),
            &auth,
            msg,
            false,
            body.worker_id.as_deref(),
            body.attempt,
            DEFAULT_RETRY_AFTER_SECS,
        )
        .await?;
        return Ok(Json(WorkerCallbackAck {
            ok: true,
            job_id,
            video_id,
        }));
    }

    let video = state.metadata.get_video(&video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::Conflict(format!(
            "video '{video_id}' is deleting or deleted"
        ))));
    }

    let job_already_completed_by_owner = job_record
        .as_ref()
        .is_some_and(|j| j.status.eq_ignore_ascii_case("completed"));
    let verified = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        video.status == VideoStatus::Ready || job_already_completed_by_owner,
    )?;

    validate_optional_video_artifact_key(
        &video_id,
        body.storyboard_vtt_key.as_deref(),
        "storyboard_key",
    )?;
    validate_optional_video_artifact_key(&video_id, body.poster_key.as_deref(), "poster_key")?;
    for (idx, rendition) in body.renditions.iter().enumerate() {
        validate_video_artifact_key(
            &video_id,
            &rendition.playlist_key,
            &format!("renditions[{idx}].playlist_key"),
        )?;
    }

    if video.status == VideoStatus::Ready {
        let transitioned =
            complete_job_if_leased(&state, &job_id, true, job_record.as_ref(), &verified).await?;
        if transitioned {
            mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;
        }
        return Ok(Json(WorkerCallbackAck {
            ok: true,
            job_id,
            video_id,
        }));
    }

    let enc_mode = body
        .encryption_mode
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("none");
    let outbox_entry = build_webhook_outbox_entry(
        &state.config,
        WebhookEvent::ready(&video_id, video.webhook_url.clone()),
    );
    let finalize_input = FinalizeVideoCompletion {
        job_id: &job_id,
        worker_id: &verified.worker_id,
        attempt: verified.attempt,
        expected_dispatch_generation: Some(verified.dispatch_generation),
        video_id: &video_id,
        duration_secs: body.duration_secs.unwrap_or(0.0),
        source_width: body.source_width.unwrap_or(0),
        source_height: body.source_height.unwrap_or(0),
        has_dash: body.has_dash.unwrap_or(false),
        encryption_mode: enc_mode,
        storyboard_vtt_key: body.storyboard_vtt_key.as_deref(),
        renditions: &body.renditions,
        stage_timings_ms: &body.stage_timings_ms,
        outbox_entry: outbox_entry.as_ref(),
    };
    if let Err(err) = state
        .metadata
        .finalize_leased_video_artifacts(&finalize_input)
        .await
    {
        if let Ok(latest) = state.metadata.get_video(&video_id).await {
            if latest.status == VideoStatus::Ready {
                let transitioned =
                    complete_job_if_leased(&state, &job_id, true, job_record.as_ref(), &verified)
                        .await?;
                if transitioned {
                    mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;
                }
                return Ok(Json(WorkerCallbackAck {
                    ok: true,
                    job_id,
                    video_id,
                }));
            }
        }
        return Err(ApiError(err));
    }

    let transitioned =
        complete_job_if_leased(&state, &job_id, true, job_record.as_ref(), &verified).await?;

    if transitioned {
        mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;
    }

    let delete_raw_after_ready = state
        .storage_resolver
        .delete_raw_after_ready(&video.storage_location)
        .unwrap_or(state.config.storage.delete_raw_after_ready);
    let is_stitch_job = job_record.as_ref().is_some_and(|j| j.job_kind == "stitch");
    if delete_raw_after_ready || is_stitch_job {
        if let Ok(job_storage) = resolve_storage_with_sync(
            &state.storage_resolver,
            &video.storage_location,
            video.tenant_id.as_deref(),
        )
        .await
        {
            if delete_raw_after_ready {
                if let Ok(raw_prefix) = StorageKeys::raw_prefix(&video_id) {
                    if let Err(err) = job_storage.delete_prefix(&raw_prefix).await {
                        warn!(
                            job_id = %job_id,
                            video_id = %video_id,
                            error = %err,
                            "failed deleting raw prefix after video became ready"
                        );
                    }
                }
            }
            if is_stitch_job {
                if let Ok(tmp_prefix) = StorageKeys::chunk_tmp_prefix(&video_id) {
                    if let Err(err) = job_storage.delete_prefix(&tmp_prefix).await {
                        warn!(
                            job_id = %job_id,
                            video_id = %video_id,
                            error = %err,
                            "failed deleting tmp_chunks prefix after stitch completion"
                        );
                    }
                }
            }
        }
    }

    state.ready_cache.invalidate(&video_id);
    state.manifest_cache.invalidate_video(&video_id);
    let _ = state
        .control_bus
        .publish(ClusterEvent::VideoInvalidated {
            video_id: video_id.clone(),
        })
        .await;

    record_worker_log(
        &state,
        &job_id,
        &video_id,
        Some(verified.worker_id.as_str()),
        "INFO",
        "completed",
        "transcode pipeline completed cleanly",
    )
    .await;

    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn fail_worker_job_inner(
    state: &AppState,
    job_id: &str,
    video_id: &str,
    job_record: Option<&AdminJobRecord>,
    auth: &WorkerCallerAuth,
    error_message: &str,
    retryable: bool,
    explicit_worker_id: Option<&str>,
    explicit_attempt: Option<i32>,
    retry_after_secs: i64,
) -> Result<(), ApiError> {
    let verified = verify_active_lease_ownership(
        job_id,
        job_record,
        auth,
        explicit_worker_id,
        explicit_attempt,
        false,
    )?;

    let video = state.metadata.get_video(video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        cleanup_published_artifacts(
            state,
            &video.storage_location,
            video.tenant_id.as_deref(),
            video_id,
            false,
        )
        .await;
        if complete_job_if_leased(state, job_id, false, job_record, &verified)
            .await
            .is_ok_and(|t| t)
        {
            mark_worker_job_finished_heartbeat(state, &verified.worker_id).await;
        }
        return Err(ApiError(CoreError::Conflict(
            "job cancelled or parent video deleted".into(),
        )));
    }

    let expected_attempt = u32::try_from(verified.attempt.max(1)).ok();
    if let Err(err) = state
        .queue
        .fail_with_options_fenced(
            job_id,
            &verified.worker_id,
            error_message,
            retry_after_secs.max(0),
            retryable,
            expected_attempt,
            Some(verified.dispatch_generation),
        )
        .await
    {
        return Err(ApiError(err));
    }

    let attempts = job_record.map(|j| j.attempt).unwrap_or(1);
    let max_attempts = job_record.map(|j| j.max_attempts).unwrap_or(1);
    let permanent = !retryable || attempts >= max_attempts;

    mark_worker_job_finished_heartbeat(state, &verified.worker_id).await;

    record_worker_log(
        state,
        job_id,
        video_id,
        Some(verified.worker_id.as_str()),
        "ERROR",
        if permanent {
            "dead_letter"
        } else {
            "retry_scheduled"
        },
        format!("pipeline attempt {attempts}/{max_attempts} failed: {error_message}"),
    )
    .await;

    if permanent {
        cleanup_published_artifacts(
            state,
            &video.storage_location,
            video.tenant_id.as_deref(),
            video_id,
            false,
        )
        .await;
        let outbox_entry = build_webhook_outbox_entry(
            &state.config,
            WebhookEvent::failed(video_id, error_message, video.webhook_url.clone()),
        );
        state
            .metadata
            .transition_video_status_with_outbox(
                video_id,
                VideoStatus::Failed,
                None,
                Some(error_message),
                outbox_entry.as_ref(),
            )
            .await?;
        state.ready_cache.invalidate(video_id);
        state.manifest_cache.invalidate_video(video_id);
        let _ = state
            .control_bus
            .publish(ClusterEvent::VideoInvalidated {
                video_id: video_id.to_string(),
            })
            .await;
    } else if video.status == VideoStatus::Processing
        && job_record
            .as_ref()
            .is_none_or(|j| is_root_or_split_job_kind(&j.job_kind))
    {
        let _ = state
            .metadata
            .transition_video_status(video_id, VideoStatus::Queued, Some(0), None)
            .await;
    }

    Ok(())
}

async fn fail_worker_job(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerFailPayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let err_msg = if body.error.trim().is_empty() {
        "remote worker execution failed"
    } else {
        body.error.trim()
    };
    let retry_after = body.retry_after_secs.unwrap_or(DEFAULT_RETRY_AFTER_SECS);
    fail_worker_job_inner(
        &state,
        &job_id,
        &video_id,
        job_record.as_ref(),
        &auth,
        err_msg,
        body.retryable,
        body.worker_id.as_deref(),
        body.attempt,
        retry_after,
    )
    .await?;
    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id,
    }))
}

async fn release_worker_job(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerReleasePayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        false,
    )?;

    let video = state.metadata.get_video(&video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        cleanup_published_artifacts(
            &state,
            &video.storage_location,
            video.tenant_id.as_deref(),
            &video_id,
            false,
        )
        .await;
        if complete_job_if_leased(&state, &job_id, false, job_record.as_ref(), &verified)
            .await
            .is_ok_and(|t| t)
        {
            mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;
        }
        return Ok(Json(WorkerCallbackAck {
            ok: true,
            job_id,
            video_id,
        }));
    }

    let expected_attempt = u32::try_from(verified.attempt.max(1)).ok();
    let defer_delay = body
        .defer_after_secs
        .filter(|&s| s > 0)
        .map(std::time::Duration::from_secs)
        .unwrap_or(std::time::Duration::ZERO);
    let release_res = state
        .queue
        .release_lease_after_fenced(
            &job_id,
            &verified.worker_id,
            defer_delay,
            expected_attempt,
            Some(verified.dispatch_generation),
        )
        .await;
    if let Err(err) = release_res {
        return Err(ApiError(err));
    }

    if video.status == VideoStatus::Processing
        && job_record
            .as_ref()
            .is_none_or(|j| is_root_or_split_job_kind(&j.job_kind))
    {
        let _ = state
            .metadata
            .transition_video_status(&video_id, VideoStatus::Queued, Some(0), None)
            .await;
    }

    mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;

    let msg = body
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("released job lease back to pending queue (shutdown or staging deferral)");
    record_worker_log(
        &state,
        &job_id,
        &video_id,
        Some(verified.worker_id.as_str()),
        "WARN",
        "lease_released",
        msg,
    )
    .await;

    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id,
    }))
}

async fn cleanup_worker_job(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerCleanupPayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = verify_active_lease_ownership_with_cancel(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        !body.cancel,
        body.cancel,
    )?;

    let video = state.metadata.get_video(&video_id).await?;
    if video.status != VideoStatus::Ready {
        let terminal_or_cancel = body.cancel
            || matches!(
                video.status,
                VideoStatus::Deleting | VideoStatus::Deleted | VideoStatus::Failed
            );
        if terminal_or_cancel {
            cleanup_published_artifacts(
                &state,
                &video.storage_location,
                video.tenant_id.as_deref(),
                &video_id,
                body.cmaf_only,
            )
            .await;
        } else if let Some(ref jr) = job_record {
            match jr.job_kind.as_str() {
                "chunk" => {
                    if !body.cmaf_only {
                        if let (Some(chunk_idx), Ok(storage)) = (
                            jr.chunk_index,
                            resolve_storage_with_sync(
                                &state.storage_resolver,
                                &video.storage_location,
                                video.tenant_id.as_deref(),
                            )
                            .await,
                        ) {
                            if let Ok(chunk_out_prefix) = StorageKeys::chunk_intermediate(
                                &video_id,
                                &format!("out_{chunk_idx:04}"),
                            ) {
                                let _ =
                                    storage.delete_prefix(&format!("{chunk_out_prefix}/")).await;
                            }
                        }
                    }
                }
                "stitch" => {
                    cleanup_published_artifacts(
                        &state,
                        &video.storage_location,
                        video.tenant_id.as_deref(),
                        &video_id,
                        true,
                    )
                    .await;
                }
                _ => {
                    cleanup_published_artifacts(
                        &state,
                        &video.storage_location,
                        video.tenant_id.as_deref(),
                        &video_id,
                        body.cmaf_only,
                    )
                    .await;
                }
            }
        } else {
            cleanup_published_artifacts(
                &state,
                &video.storage_location,
                video.tenant_id.as_deref(),
                &video_id,
                body.cmaf_only,
            )
            .await;
        }
    }

    if body.cancel {
        let _ = state.queue.complete(&job_id, &verified.worker_id).await;
        let msg = body
            .reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("job cancelled or parent video deleted");
        record_worker_log(
            &state,
            &job_id,
            &video_id,
            Some(verified.worker_id.as_str()),
            "WARN",
            "cancelled",
            msg,
        )
        .await;
    }

    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id,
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
            (ts, format!("sha256={}", hex::encode(mac.finalize().into_bytes())))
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
