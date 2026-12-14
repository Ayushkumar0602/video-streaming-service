//! Pure HTTPS [`WorkerControlClient`] communicating with the Control Plane Worker API
//! (`/v1/internal/workers/*`) without any database or `STREAM_MASTER_KEY` access.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use stream_core::{
    AppConfig, CoreError, CoreResult, StorageKeys, WorkerCapabilities, WorkerChunkCompleteRequest,
    WorkerChunkFanoutRequest, WorkerCompletionReport, WorkerHeartbeatRequest,
    WorkerHeartbeatResponse, WorkerHeartbeatStatus, WorkerJobManifest,
};
use tracing::warn;

use crate::control_client::{
    PresignedDownloadTarget, PresignedUploadTarget, WorkerActiveState, WorkerControlClient,
};

const DEFAULT_HTTP_TIMEOUT_SECS: u64 = 60;
const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 15;
const DEFAULT_MAX_RETRIES: usize = 2;
const DEFAULT_LEASE_SECS: u64 = 60;

#[derive(Debug, Serialize)]
struct ClaimByIdBody<'a> {
    #[serde(flatten)]
    capabilities: &'a WorkerCapabilities,
    job_id: &'a str,
    lease_secs: u64,
}

#[derive(Debug, Serialize)]
struct ClaimNextBody<'a> {
    #[serde(flatten)]
    capabilities: &'a WorkerCapabilities,
    lease_secs: u64,
}

#[derive(Debug, Serialize)]
struct PresignUploadsBody<'a> {
    keys: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt: Option<i32>,
}

#[derive(Debug, Deserialize)]
struct PresignUploadsResponse {
    targets: Vec<PresignedUploadTarget>,
}

#[derive(Debug, Deserialize)]
struct PresignDownloadsResponse {
    targets: Vec<PresignedDownloadTarget>,
}

#[derive(Debug, Deserialize)]
struct FanoutResponse {
    #[serde(default)]
    chunk_job_ids: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct ChunkCompleteResponse {
    #[serde(default)]
    stitch_job_id: Option<String>,
}

#[derive(Debug, Serialize)]
struct ProgressBody<'a> {
    progress_pct: u8,
    stage_detail: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt: Option<i32>,
}

#[derive(Debug, Serialize)]
struct StageTimingBody<'a> {
    stage: &'a str,
    elapsed_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt: Option<i32>,
}

#[derive(Debug, Serialize)]
struct FailBody<'a> {
    error: &'a str,
    retryable: bool,
    worker_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_after_secs: Option<i64>,
}

#[derive(Debug, Serialize)]
struct ReleaseBody<'a> {
    reason: &'a str,
    defer_after_secs: Option<u64>,
    worker_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt: Option<i32>,
}

#[derive(Debug, Serialize)]
struct CleanupBody<'a> {
    cmaf_only: bool,
    cancel: bool,
    reason: Option<&'a str>,
    worker_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt: Option<i32>,
}

#[derive(Debug, Serialize)]
struct CompleteBody<'a> {
    #[serde(flatten)]
    report: &'a WorkerCompletionReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    worker_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt: Option<i32>,
}

#[derive(Debug, Deserialize)]
struct JobStatusResponse {
    state: String,
}

#[derive(Debug, Deserialize)]
struct ApiErrorPayload {
    #[serde(default)]
    error: String,
    #[serde(default)]
    message: String,
}

/// Pure HTTPS [`WorkerControlClient`] communicating with the Control Plane Worker API.
///
/// Connects to zero databases, requires zero `STREAM_MASTER_KEY`, and uses scoped per-job
/// `lease_token`s returned by `/v1/internal/workers/jobs/claim`.
#[derive(Clone)]
pub struct HttpWorkerControlClient {
    base_url: String,
    control_token: Option<String>,
    worker_id: String,
    lease_secs: u64,
    max_retries: usize,
    retry_after_secs: Option<i64>,
    http: reqwest::Client,
    job_tokens: Arc<Mutex<HashMap<String, String>>>,
    job_leases: Arc<Mutex<HashMap<String, (String, i32)>>>,
    cancelled_jobs: Arc<Mutex<HashSet<String>>>,
}

impl fmt::Debug for HttpWorkerControlClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let token_count = self.job_tokens.lock().map(|m| m.len()).unwrap_or_default();
        f.debug_struct("HttpWorkerControlClient")
            .field("base_url", &self.base_url)
            .field(
                "control_token",
                &self.control_token.as_ref().map(|_| "[redacted]"),
            )
            .field("worker_id", &self.worker_id)
            .field("lease_secs", &self.lease_secs)
            .field("max_retries", &self.max_retries)
            .field("active_job_tokens", &token_count)
            .finish()
    }
}

impl HttpWorkerControlClient {
    /// Creates an [`HttpWorkerControlClient`] targeting `base_url` with optional worker control bearer token.
    pub fn new(base_url: impl Into<String>, control_token: Option<String>) -> CoreResult<Self> {
        let normalized = normalize_control_plane_url(&base_url.into())?;
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS))
            .timeout(Duration::from_secs(DEFAULT_HTTP_TIMEOUT_SECS))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|err| {
                CoreError::External(format!("failed building HTTP worker control client: {err}"))
            })?;
        Ok(Self {
            base_url: normalized,
            control_token: control_token
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            worker_id: "worker-http-default".to_string(),
            lease_secs: DEFAULT_LEASE_SECS,
            max_retries: DEFAULT_MAX_RETRIES,
            retry_after_secs: None,
            http,
            job_tokens: Arc::new(Mutex::new(HashMap::new())),
            job_leases: Arc::new(Mutex::new(HashMap::new())),
            cancelled_jobs: Arc::new(Mutex::new(HashSet::new())),
        })
    }

    /// Resolves an [`HttpWorkerControlClient`] from `STREAM_CONTROL_PLANE_URL` if configured.
    ///
    /// Resolves the worker control bearer token (>=32 bytes) from `STREAM_WORKER_CONTROL_TOKEN` or
    /// `STREAM_DISPATCH_WEBHOOK_SECRET`.
    pub fn from_env(cfg: &AppConfig) -> CoreResult<Option<Self>> {
        let Some(raw_url) = std::env::var("STREAM_CONTROL_PLANE_URL")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        else {
            return Ok(None);
        };

        let token = resolve_worker_control_token_from_env(cfg);
        Ok(Some(Self::new(raw_url, token)?))
    }

    /// Sets the default `worker_id` used for `claim_by_id` and fail/release metadata.
    pub fn with_worker_id(mut self, worker_id: impl Into<String>) -> Self {
        let trimmed = worker_id.into().trim().to_string();
        if !trimmed.is_empty() {
            self.worker_id = trimmed;
        }
        self
    }

    /// Sets the lease duration (in seconds) requested on job claim.
    pub fn with_lease_secs(mut self, lease_secs: u64) -> Self {
        self.lease_secs = lease_secs.max(5);
        self
    }

    /// Caps transient HTTP retries on network/5xx errors (default 2 retries = 3 attempts).
    pub fn with_max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries.min(10);
        self
    }

    /// Overrides `retry_after_secs` sent to `/fail` on transient job failures.
    pub fn with_retry_after_secs(mut self, retry_after_secs: i64) -> Self {
        self.retry_after_secs = Some(retry_after_secs.max(0));
        self
    }

    /// Overrides the underlying [`reqwest::Client`].
    pub fn with_http_client(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    fn endpoint(&self, path: &str) -> String {
        format!("{}{}", self.base_url, path)
    }

    fn resolve_url(&self, raw: &str) -> String {
        let trimmed = raw.trim();
        if trimmed.starts_with('/') {
            format!("{}{trimmed}", self.base_url)
        } else {
            trimmed.to_string()
        }
    }

    fn store_job_token(&self, job_id: &str, token: &str) {
        if !token.trim().is_empty() {
            let mut guard = self
                .job_tokens
                .lock()
                .expect("HttpWorkerControlClient job_tokens lock poisoned");
            guard.insert(job_id.to_string(), token.to_string());
        }
    }

    fn store_job_lease(&self, job_id: &str, worker_id: &str, attempt: u32) {
        let attempt_i32 = i32::try_from(attempt).unwrap_or(1);
        let wid = worker_id.trim();
        let resolved_wid = if wid.is_empty() {
            self.worker_id.clone()
        } else {
            wid.to_string()
        };
        if let Ok(mut guard) = self.job_leases.lock() {
            guard.insert(job_id.to_string(), (resolved_wid, attempt_i32));
        }
    }

    fn job_lease_identity(&self, job_id: &str) -> (Option<String>, Option<i32>) {
        if let Ok(guard) = self.job_leases.lock() {
            if let Some((wid, attempt)) = guard.get(job_id) {
                return (Some(wid.clone()), Some(*attempt));
            }
        }
        (Some(self.worker_id.clone()), None)
    }

    fn forget_job(&self, job_id: &str) {
        if let Ok(mut guard) = self.job_tokens.lock() {
            guard.remove(job_id);
        }
        if let Ok(mut guard) = self.job_leases.lock() {
            guard.remove(job_id);
        }
        if let Ok(mut guard) = self.cancelled_jobs.lock() {
            guard.remove(job_id);
        }
    }

    fn mark_cancelled(&self, job_id: &str) {
        if let Ok(mut guard) = self.cancelled_jobs.lock() {
            guard.insert(job_id.to_string());
        }
    }

    fn is_locally_cancelled(&self, job_id: &str) -> bool {
        self.cancelled_jobs
            .lock()
            .map(|g| g.contains(job_id))
            .unwrap_or(false)
    }

    fn bearer_for_job(&self, job_id: &str, override_token: Option<&str>) -> Option<String> {
        override_token
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| {
                self.job_tokens
                    .lock()
                    .ok()
                    .and_then(|g| g.get(job_id).cloned())
            })
            .or_else(|| self.control_token.clone())
    }

    async fn send_with_retry<F>(
        &self,
        op_name: &str,
        mut build_req: F,
    ) -> CoreResult<reqwest::Response>
    where
        F: FnMut() -> reqwest::RequestBuilder,
    {
        let mut attempt = 0usize;
        loop {
            match build_req().send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_server_error() && attempt < self.max_retries {
                        attempt += 1;
                        warn!(
                            op = op_name,
                            status = %status,
                            attempt,
                            "control plane HTTP 5xx; retrying"
                        );
                        tokio::time::sleep(Duration::from_millis(100 * attempt as u64)).await;
                        continue;
                    }
                    return Ok(resp);
                }
                Err(err) => {
                    if attempt < self.max_retries {
                        attempt += 1;
                        warn!(
                            op = op_name,
                            error = %err,
                            attempt,
                            "control plane HTTP transport error; retrying"
                        );
                        tokio::time::sleep(Duration::from_millis(100 * attempt as u64)).await;
                        continue;
                    }
                    return Err(CoreError::External(format!(
                        "control plane {op_name} request failed: {err}"
                    )));
                }
            }
        }
    }

    async fn parse_claim_response(
        &self,
        resp: reqwest::Response,
        claimed_worker_id: &str,
    ) -> CoreResult<Option<WorkerJobManifest>> {
        let status = resp.status();
        if status == StatusCode::NO_CONTENT {
            return Ok(None);
        }
        if !status.is_success() {
            let body = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &body, "claim"));
        }
        let bytes = resp.bytes().await.map_err(|err| {
            CoreError::External(format!("failed reading claim response body: {err}"))
        })?;
        if bytes.is_empty() || bytes.as_ref() == b"null" {
            return Ok(None);
        }
        let mut manifest: WorkerJobManifest = serde_json::from_slice(&bytes).map_err(|err| {
            CoreError::External(format!(
                "failed decoding WorkerJobManifest from claim: {err}"
            ))
        })?;
        manifest.source_get_url = manifest.source_get_url.take().map(|u| self.resolve_url(&u));
        self.store_job_token(&manifest.job_id, &manifest.lease_token);
        self.store_job_lease(&manifest.job_id, claimed_worker_id, manifest.attempt);
        Ok(Some(manifest))
    }
}

/// Resolves the optional >=32-byte worker control bearer token from worker-control environment
/// variables (`STREAM_WORKER_CONTROL_TOKEN`, `STREAM_DISPATCH_WEBHOOK_SECRET`).
pub fn resolve_worker_control_token_from_env(_cfg: &AppConfig) -> Option<String> {
    for env_key in [
        "STREAM_WORKER_CONTROL_TOKEN",
        "STREAM_DISPATCH_WEBHOOK_SECRET",
    ] {
        if let Ok(v) = std::env::var(env_key) {
            let trimmed = v.trim();
            if trimmed.len() >= stream_core::MIN_HMAC_SECRET_BYTES {
                return Some(trimmed.to_string());
            }
            if !trimmed.is_empty() {
                warn!(
                    env_var = env_key,
                    min_bytes = stream_core::MIN_HMAC_SECRET_BYTES,
                    "ignoring worker control token shorter than minimum required bytes"
                );
            }
        }
    }
    None
}

fn normalize_control_plane_url(raw: &str) -> CoreResult<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
        return Err(CoreError::Validation(format!(
            "STREAM_CONTROL_PLANE_URL must use http:// or https:// (got '{raw}')"
        )));
    }
    let parsed = reqwest::Url::parse(trimmed).map_err(|err| {
        CoreError::Validation(format!("invalid STREAM_CONTROL_PLANE_URL '{raw}': {err}"))
    })?;
    if parsed.host_str().is_none() {
        return Err(CoreError::Validation(format!(
            "STREAM_CONTROL_PLANE_URL '{raw}' is missing a host"
        )));
    }
    Ok(trimmed.to_string())
}

fn validate_job_id(job_id: &str) -> CoreResult<()> {
    let trimmed = job_id.trim();
    if trimmed.is_empty()
        || trimmed == "."
        || trimmed == ".."
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains('\0')
        || trimmed.contains("..")
    {
        return Err(CoreError::Validation(format!(
            "job_id contains forbidden path characters: '{job_id}'"
        )));
    }
    Ok(())
}

fn validate_upload_keys(keys: &[String]) -> CoreResult<()> {
    for key in keys {
        if key.contains("..") {
            return Err(CoreError::Validation(format!(
                "upload key '{key}' contains forbidden traversal sequence"
            )));
        }
        let rest = key.strip_prefix("videos/").ok_or_else(|| {
            CoreError::Validation(format!(
                "upload key '{key}' must be scoped under videos/{{video_id}}/"
            ))
        })?;
        let (video_id, rel) = rest.split_once('/').ok_or_else(|| {
            CoreError::Validation(format!(
                "upload key '{key}' must be scoped under videos/{{video_id}}/"
            ))
        })?;
        let expected_prefix = StorageKeys::video_root(video_id)?;
        if !key.starts_with(&expected_prefix) {
            return Err(CoreError::Validation(format!(
                "upload key '{key}' escapes video prefix '{expected_prefix}'"
            )));
        }
        StorageKeys::validate_relative_path(rel)?;
    }
    Ok(())
}

fn map_http_error(status: StatusCode, body: &[u8], op: &str) -> CoreError {
    let parsed = serde_json::from_slice::<ApiErrorPayload>(body).ok();
    let msg = parsed
        .as_ref()
        .map(|p| p.message.trim())
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| {
            let text = String::from_utf8_lossy(body).trim().to_string();
            if text.is_empty() {
                format!("control plane {op} returned HTTP {status}")
            } else {
                text
            }
        });
    let code = parsed.as_ref().map(|p| p.error.as_str()).unwrap_or("");

    match status {
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => CoreError::Validation(msg),
        StatusCode::UNAUTHORIZED => CoreError::Unauthorized(msg),
        StatusCode::FORBIDDEN => CoreError::Forbidden(msg),
        StatusCode::NOT_FOUND => CoreError::NotFound(msg),
        StatusCode::CONFLICT => {
            if op == "progress" || code == "invalid_state" {
                CoreError::InvalidState {
                    from: "terminal".into(),
                    to: "processing".into(),
                }
            } else if op == "fail"
                && (msg.to_ascii_lowercase().contains("cancelled")
                    || msg.to_ascii_lowercase().contains("deleted"))
            {
                CoreError::Cancelled
            } else {
                CoreError::Conflict(msg)
            }
        }
        StatusCode::REQUEST_TIMEOUT => CoreError::Timeout(msg),
        _ => CoreError::External(msg),
    }
}

#[async_trait]
impl WorkerControlClient for HttpWorkerControlClient {
    async fn claim_next(&self, cap: &WorkerCapabilities) -> CoreResult<Option<WorkerJobManifest>> {
        let url = self.endpoint("/v1/internal/workers/jobs/claim");
        let body = ClaimNextBody {
            capabilities: cap,
            lease_secs: self.lease_secs,
        };
        let resp = self
            .send_with_retry("claim_next", || {
                let mut req = self.http.post(&url).json(&body);
                if let Some(ref tok) = self.control_token {
                    req = req.bearer_auth(tok);
                }
                req
            })
            .await?;
        self.parse_claim_response(resp, &cap.worker_id).await
    }

    async fn claim_by_id(
        &self,
        job_id: &str,
        cap: &WorkerCapabilities,
    ) -> CoreResult<Option<WorkerJobManifest>> {
        validate_job_id(job_id)?;
        let url = self.endpoint("/v1/internal/workers/jobs/claim");
        let mut effective_cap = cap.clone();
        if effective_cap.worker_id.trim().is_empty() && !self.worker_id.trim().is_empty() {
            effective_cap.worker_id = self.worker_id.clone();
        }
        let body = ClaimByIdBody {
            capabilities: &effective_cap,
            job_id,
            lease_secs: self.lease_secs,
        };
        let resp = self
            .send_with_retry("claim_by_id", || {
                let mut req = self.http.post(&url).json(&body);
                if let Some(ref tok) = self.control_token {
                    req = req.bearer_auth(tok);
                }
                req
            })
            .await?;
        self.parse_claim_response(resp, &effective_cap.worker_id)
            .await
    }

    async fn heartbeat(
        &self,
        job_id: &str,
        req: &WorkerHeartbeatRequest,
    ) -> CoreResult<WorkerHeartbeatResponse> {
        validate_job_id(job_id)?;
        let url = self.endpoint(&format!("/v1/internal/workers/jobs/{job_id}/heartbeat"));
        let bearer = self.bearer_for_job(job_id, req.lease_token.as_deref());
        let resp = self
            .send_with_retry("heartbeat", || {
                let mut r = self.http.post(&url).json(req);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &body, "heartbeat"));
        }
        let parsed: WorkerHeartbeatResponse = resp.json().await.map_err(|err| {
            CoreError::External(format!("failed decoding heartbeat response: {err}"))
        })?;
        if parsed.status == WorkerHeartbeatStatus::Cancel {
            self.mark_cancelled(job_id);
        }
        Ok(parsed)
    }

    async fn presign_uploads(
        &self,
        job_id: &str,
        keys: &[String],
    ) -> CoreResult<Vec<PresignedUploadTarget>> {
        validate_job_id(job_id)?;
        validate_upload_keys(keys)?;
        let url = self.endpoint(&format!(
            "/v1/internal/workers/jobs/{job_id}/presign-uploads"
        ));
        let bearer = self.bearer_for_job(job_id, None);
        let (lease_wid, lease_attempt) = self.job_lease_identity(job_id);
        let body = PresignUploadsBody {
            keys,
            worker_id: lease_wid.as_deref(),
            attempt: lease_attempt,
        };
        let resp = self
            .send_with_retry("presign_uploads", || {
                let mut r = self.http.post(&url).json(&body);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "presign_uploads"));
        }
        let parsed: PresignUploadsResponse = resp.json().await.map_err(|err| {
            CoreError::External(format!("failed decoding presign-uploads response: {err}"))
        })?;
        Ok(parsed
            .targets
            .into_iter()
            .map(|mut t| {
                t.put_url = self.resolve_url(&t.put_url);
                t
            })
            .collect())
    }

    async fn presign_downloads(
        &self,
        job_id: &str,
        keys: &[String],
    ) -> CoreResult<Vec<PresignedDownloadTarget>> {
        validate_job_id(job_id)?;
        validate_upload_keys(keys)?;
        let url = self.endpoint(&format!(
            "/v1/internal/workers/jobs/{job_id}/presign-downloads"
        ));
        let bearer = self.bearer_for_job(job_id, None);
        let (lease_wid, lease_attempt) = self.job_lease_identity(job_id);
        let body = PresignUploadsBody {
            keys,
            worker_id: lease_wid.as_deref(),
            attempt: lease_attempt,
        };
        let resp = self
            .send_with_retry("presign_downloads", || {
                let mut r = self.http.post(&url).json(&body);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "presign_downloads"));
        }
        let parsed: PresignDownloadsResponse = resp.json().await.map_err(|err| {
            CoreError::External(format!("failed decoding presign-downloads response: {err}"))
        })?;
        Ok(parsed
            .targets
            .into_iter()
            .map(|mut t| {
                t.get_url = self.resolve_url(&t.get_url);
                t
            })
            .collect())
    }

    async fn complete_split_fanout(
        &self,
        job_id: &str,
        req: &WorkerChunkFanoutRequest,
    ) -> CoreResult<Vec<String>> {
        validate_job_id(job_id)?;
        let url = self.endpoint(&format!("/v1/internal/workers/jobs/{job_id}/fanout"));
        let bearer = self.bearer_for_job(job_id, None);
        let resp = self
            .send_with_retry("fanout", || {
                let mut r = self.http.post(&url).json(req);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "fanout"));
        }
        let parsed: FanoutResponse = resp.json().await.map_err(|err| {
            CoreError::External(format!("failed decoding fanout response: {err}"))
        })?;
        self.forget_job(job_id);
        Ok(parsed.chunk_job_ids)
    }

    async fn complete_chunk(
        &self,
        job_id: &str,
        req: &WorkerChunkCompleteRequest,
    ) -> CoreResult<Option<String>> {
        validate_job_id(job_id)?;
        let url = self.endpoint(&format!(
            "/v1/internal/workers/jobs/{job_id}/chunk-complete"
        ));
        let bearer = self.bearer_for_job(job_id, None);
        let resp = self
            .send_with_retry("chunk_complete", || {
                let mut r = self.http.post(&url).json(req);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "chunk_complete"));
        }
        let parsed: ChunkCompleteResponse = resp.json().await.map_err(|err| {
            CoreError::External(format!("failed decoding chunk-complete response: {err}"))
        })?;
        self.forget_job(job_id);
        Ok(parsed.stitch_job_id)
    }

    async fn report_progress(&self, job_id: &str, pct: u8, stage: &str) -> CoreResult<()> {
        validate_job_id(job_id)?;
        let url = self.endpoint(&format!("/v1/internal/workers/jobs/{job_id}/progress"));
        let bearer = self.bearer_for_job(job_id, None);
        let (lease_wid, lease_attempt) = self.job_lease_identity(job_id);
        let body = ProgressBody {
            progress_pct: pct.min(100),
            stage_detail: stage,
            worker_id: lease_wid.as_deref(),
            attempt: lease_attempt,
        };
        let resp = self
            .send_with_retry("progress", || {
                let mut r = self.http.post(&url).json(&body);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "progress"));
        }
        Ok(())
    }

    async fn complete(&self, job_id: &str, report: &WorkerCompletionReport) -> CoreResult<()> {
        validate_job_id(job_id)?;
        let url = self.endpoint(&format!("/v1/internal/workers/jobs/{job_id}/complete"));
        let bearer = self.bearer_for_job(job_id, None);
        let (lease_wid, lease_attempt) = self.job_lease_identity(job_id);
        let body = CompleteBody {
            report,
            worker_id: lease_wid.as_deref(),
            attempt: lease_attempt,
        };
        let resp = self
            .send_with_retry("complete", || {
                let mut r = self.http.post(&url).json(&body);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "complete"));
        }
        self.forget_job(job_id);
        Ok(())
    }

    async fn fail(&self, job_id: &str, err: &str, retryable: bool) -> CoreResult<()> {
        validate_job_id(job_id)?;
        let url = self.endpoint(&format!("/v1/internal/workers/jobs/{job_id}/fail"));
        let bearer = self.bearer_for_job(job_id, None);
        let (lease_wid, lease_attempt) = self.job_lease_identity(job_id);
        let wid = lease_wid.as_deref().unwrap_or(self.worker_id.as_str());
        let body = FailBody {
            error: err,
            retryable,
            worker_id: wid,
            attempt: lease_attempt,
            retry_after_secs: self.retry_after_secs,
        };
        let resp = self
            .send_with_retry("fail", || {
                let mut r = self.http.post(&url).json(&body);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        let status = resp.status();
        self.forget_job(job_id);
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "fail"));
        }
        Ok(())
    }

    async fn release_lease(
        &self,
        job_id: &str,
        reason: &str,
        defer_after: Option<Duration>,
    ) -> CoreResult<()> {
        validate_job_id(job_id)?;
        let url = self.endpoint(&format!("/v1/internal/workers/jobs/{job_id}/release"));
        let bearer = self.bearer_for_job(job_id, None);
        let (lease_wid, lease_attempt) = self.job_lease_identity(job_id);
        let wid = lease_wid.as_deref().unwrap_or(self.worker_id.as_str());
        let body = ReleaseBody {
            reason,
            defer_after_secs: defer_after.map(|d| d.as_secs().max(1)),
            worker_id: wid,
            attempt: lease_attempt,
        };
        let resp = self
            .send_with_retry("release", || {
                let mut r = self.http.post(&url).json(&body);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        let status = resp.status();
        self.forget_job(job_id);
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "release"));
        }
        Ok(())
    }

    async fn cancel_job(&self, job_id: &str, reason: &str) -> CoreResult<()> {
        validate_job_id(job_id)?;
        let url = self.endpoint(&format!("/v1/internal/workers/jobs/{job_id}/cleanup"));
        let bearer = self.bearer_for_job(job_id, None);
        let (lease_wid, lease_attempt) = self.job_lease_identity(job_id);
        let wid = lease_wid.as_deref().unwrap_or(self.worker_id.as_str());
        let body = CleanupBody {
            cmaf_only: false,
            cancel: true,
            reason: Some(reason),
            worker_id: wid,
            attempt: lease_attempt,
        };
        let resp = self
            .send_with_retry("cancel_job", || {
                let mut r = self.http.post(&url).json(&body);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        self.forget_job(job_id);
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "cancel_job"));
        }
        Ok(())
    }

    async fn cleanup_partial_uploads(
        &self,
        job_id: &str,
        _manifest: &WorkerJobManifest,
        cmaf_only: bool,
    ) -> CoreResult<()> {
        validate_job_id(job_id)?;
        let url = self.endpoint(&format!("/v1/internal/workers/jobs/{job_id}/cleanup"));
        let bearer = self.bearer_for_job(job_id, None);
        let (lease_wid, lease_attempt) = self.job_lease_identity(job_id);
        let wid = lease_wid.as_deref().unwrap_or(self.worker_id.as_str());
        let body = CleanupBody {
            cmaf_only,
            cancel: false,
            reason: None,
            worker_id: wid,
            attempt: lease_attempt,
        };
        let resp = self
            .send_with_retry("cleanup_partial_uploads", || {
                let mut r = self.http.post(&url).json(&body);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "cleanup"));
        }
        Ok(())
    }

    async fn record_stage_timing(
        &self,
        job_id: &str,
        stage: &str,
        elapsed_ms: u64,
    ) -> CoreResult<()> {
        validate_job_id(job_id)?;
        let url = self.endpoint(&format!("/v1/internal/workers/jobs/{job_id}/stage-timing"));
        let bearer = self.bearer_for_job(job_id, None);
        let (lease_wid, lease_attempt) = self.job_lease_identity(job_id);
        let body = StageTimingBody {
            stage,
            elapsed_ms,
            worker_id: lease_wid.as_deref(),
            attempt: lease_attempt,
        };
        let resp = self
            .send_with_retry("record_stage_timing", || {
                let mut r = self.http.post(&url).json(&body);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "record_stage_timing"));
        }
        Ok(())
    }

    async fn check_video_active(&self, job_id: &str) -> CoreResult<WorkerActiveState> {
        validate_job_id(job_id)?;
        if self.is_locally_cancelled(job_id) {
            return Ok(WorkerActiveState::Cancelled);
        }
        let url = self.endpoint(&format!("/v1/internal/workers/jobs/{job_id}/status"));
        let bearer = self.bearer_for_job(job_id, None);
        let resp = self
            .send_with_retry("check_video_active", || {
                let mut r = self.http.get(&url);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "check_video_active"));
        }
        let parsed: JobStatusResponse = resp.json().await.map_err(|err| {
            CoreError::External(format!("failed decoding job status response: {err}"))
        })?;
        match parsed.state.as_str() {
            "cancelled" => Ok(WorkerActiveState::Cancelled),
            "already_ready" => Ok(WorkerActiveState::AlreadyReady),
            _ => Ok(WorkerActiveState::Active),
        }
    }

    async fn commit_already_ready(&self, job_id: &str) -> CoreResult<()> {
        validate_job_id(job_id)?;
        let url = self.endpoint(&format!("/v1/internal/workers/jobs/{job_id}/complete"));
        let bearer = self.bearer_for_job(job_id, None);
        let body = serde_json::json!({ "ok": true });
        let resp = self
            .send_with_retry("commit_already_ready", || {
                let mut r = self.http.post(&url).json(&body);
                if let Some(ref tok) = bearer {
                    r = r.bearer_auth(tok);
                }
                r
            })
            .await?;
        self.forget_job(job_id);
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp.bytes().await.unwrap_or_default();
            return Err(map_http_error(status, &bytes, "commit_already_ready"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_worker_control_client_blocks_traversal_and_invalid_urls() {
        assert!(HttpWorkerControlClient::new("ftp://example.com", None).is_err());
        assert!(HttpWorkerControlClient::new("not-a-url", None).is_err());

        let client =
            HttpWorkerControlClient::new("https://cp.example.com/", Some("secret".into())).unwrap();
        assert_eq!(client.base_url, "https://cp.example.com");
        assert!(validate_job_id("../etc").is_err());
        assert!(validate_job_id("job/1").is_err());
        assert!(validate_upload_keys(&["../escape".into()]).is_err());
        assert!(validate_upload_keys(&["videos/v1/../escape".into()]).is_err());
        assert!(validate_upload_keys(&["cmaf/master.m3u8".into()]).is_err());
        assert!(validate_upload_keys(&["videos/v1/cmaf/master.m3u8".into()]).is_ok());
    }
}
