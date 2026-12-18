//! Control Plane Worker Protocol (`/v1/internal/workers/*`) and stateless HTTP worker
//! router (`--mode worker-http` + `SignedExecutionEnvelope`).

mod auth;
mod callbacks;
mod invoke;
mod jobs;

use std::collections::HashMap;

use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use axum::Router;
use serde::{Deserialize, Serialize};
use stream_core::{
    Rendition, WorkerCapabilities, WorkerPresignedDownloadTarget, WorkerPresignedUploadTarget,
};

use crate::AppState;

use callbacks::{
    cleanup_worker_job, complete_worker_chunk, complete_worker_split_fanout, fail_worker_job,
    get_worker_job_status, record_worker_stage_timing, release_worker_job, report_worker_complete,
    report_worker_progress,
};
pub use invoke::{
    build_worker_http_router, build_worker_http_router_with_limits,
    build_worker_http_router_with_metrics, WorkerHttpHandler,
};
use jobs::{
    claim_worker_job, download_worker_object, download_worker_source, heartbeat_worker_job,
    presign_worker_downloads, presign_worker_uploads, upload_worker_object,
};

pub(super) const DEFAULT_WORKER_LEASE_SECS: i64 = 60;
pub(super) const MIN_WORKER_LEASE_SECS: i64 = 5;
pub(super) const MAX_WORKER_LEASE_SECS: i64 = 3600;
pub(super) const DEFAULT_RETRY_AFTER_SECS: i64 = 10;
pub(super) const DEFAULT_OUTBOX_MAX_ATTEMPTS: u32 = 8;
pub(super) const MAX_PRESIGN_KEYS_PER_REQUEST: usize = 5000;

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
