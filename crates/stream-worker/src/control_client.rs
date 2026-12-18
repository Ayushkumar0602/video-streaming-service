//! Worker Control Plane protocol trait, object transfer adapters, and direct-SQL legacy client.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use futures_util::StreamExt;
use stream_core::{
    new_id, AdminWorkerRecord, AppConfig, BoxAsyncRead, ComputeDispatchRequest, CoreError,
    CoreResult, DistributedChunkMeta, DistributedJobKind, EncryptionKeyProvider, ExecutionLogEntry,
    HeartbeatOutcome, JobDispatcherPort, JobQueue, MetadataStore, ProgressSink, StorageBackend,
    StorageKeys, StorageResolver, TranscodeJob, VideoAsset, VideoStatus, WebhookEvent,
    WorkerCapabilities, WorkerChunkCompleteRequest, WorkerChunkFanoutRequest,
    WorkerCompletionReport, WorkerEncryptionSpec, WorkerHeartbeatRequest, WorkerHeartbeatResponse,
    WorkerHeartbeatStatus, WorkerJobManifest, WorkerPresignedDownloadTarget,
    WorkerPresignedUploadTarget, WorkerTranscodeOptions,
};
use tokio::io::AsyncWriteExt;
use tokio_util::io::{ReaderStream, StreamReader};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::orchestrator::{build_webhook_outbox_entry, WorkerConfig};
use crate::OutboxDispatcher;

/// Wire DTO describing a Control-Plane-signed object PUT target for worker artifact uploads.
pub type PresignedUploadTarget = WorkerPresignedUploadTarget;

/// Wire DTO describing a Control-Plane-signed object GET target for worker intermediate downloads.
pub type PresignedDownloadTarget = WorkerPresignedDownloadTarget;

/// Lifecycle state of the parent video observed from the Control Plane during job execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerActiveState {
    Active,
    AlreadyReady,
    Cancelled,
}

/// Control-plane protocol port decoupling transcode execution (`MediaPipelineRunner`) from
/// direct SQL databases, `STREAM_MASTER_KEY`, and object-store root credentials.
#[async_trait]
pub trait WorkerControlClient: Send + Sync {
    async fn claim_next(&self, cap: &WorkerCapabilities) -> CoreResult<Option<WorkerJobManifest>>;
    async fn claim_by_id(
        &self,
        job_id: &str,
        cap: &WorkerCapabilities,
    ) -> CoreResult<Option<WorkerJobManifest>>;
    async fn heartbeat(
        &self,
        job_id: &str,
        req: &WorkerHeartbeatRequest,
    ) -> CoreResult<WorkerHeartbeatResponse>;
    async fn presign_uploads(
        &self,
        job_id: &str,
        keys: &[String],
    ) -> CoreResult<Vec<PresignedUploadTarget>>;
    async fn presign_downloads(
        &self,
        _job_id: &str,
        _keys: &[String],
    ) -> CoreResult<Vec<PresignedDownloadTarget>> {
        Err(CoreError::Validation(
            "presign_downloads is not implemented on this worker control client".into(),
        ))
    }
    async fn complete_split_fanout(
        &self,
        _job_id: &str,
        _req: &WorkerChunkFanoutRequest,
    ) -> CoreResult<Vec<String>> {
        Err(CoreError::Validation(
            "complete_split_fanout is not implemented on this worker control client".into(),
        ))
    }
    async fn complete_chunk(
        &self,
        _job_id: &str,
        _req: &WorkerChunkCompleteRequest,
    ) -> CoreResult<Option<String>> {
        Err(CoreError::Validation(
            "complete_chunk is not implemented on this worker control client".into(),
        ))
    }
    async fn report_progress(&self, job_id: &str, pct: u8, stage: &str) -> CoreResult<()>;
    async fn complete(&self, job_id: &str, report: &WorkerCompletionReport) -> CoreResult<()>;
    async fn fail(&self, job_id: &str, err: &str, retryable: bool) -> CoreResult<()>;

    /// Releases a claimed lease cleanly back to pending (used on shutdown or staging deferral).
    async fn release_lease(
        &self,
        job_id: &str,
        reason: &str,
        _defer_after: Option<Duration>,
    ) -> CoreResult<()> {
        self.fail(job_id, reason, true).await
    }

    /// Acknowledges job cancellation (local signal, heartbeat cancel, or parent video deleted).
    async fn cancel_job(&self, _job_id: &str, _reason: &str) -> CoreResult<()> {
        Ok(())
    }

    /// Cleans up partial or stale output prefixes for `job_id` when a retry or mid-upload
    /// failure/cancellation occurs. When `cmaf_only` is true (pre-upload retry cleanup),
    /// only the CMAF prefix is cleared; otherwise all published artifact prefixes are removed.
    async fn cleanup_partial_uploads(
        &self,
        _job_id: &str,
        _manifest: &WorkerJobManifest,
        _cmaf_only: bool,
    ) -> CoreResult<()> {
        Ok(())
    }

    /// Persists an incremental stage timing measurement while the job is still running.
    async fn record_stage_timing(
        &self,
        _job_id: &str,
        _stage: &str,
        _elapsed_ms: u64,
    ) -> CoreResult<()> {
        Ok(())
    }

    /// Checks whether the parent video is still active, already ready, or deleted/cancelled.
    async fn check_video_active(&self, _job_id: &str) -> CoreResult<WorkerActiveState> {
        Ok(WorkerActiveState::Active)
    }

    /// Marks a duplicate job complete idempotently when another worker already finished the video.
    async fn commit_already_ready(&self, _job_id: &str) -> CoreResult<()> {
        Ok(())
    }
}

/// Transport abstraction for staging source media and uploading packaged artifacts.
///
/// DB-less remote workers use [`HttpObjectTransfer`] (presigned GET/PUT over HTTP); legacy
/// `--mode all` / SQL workers use [`DirectSqlTransferAdapter`] supporting local hardlinks and
/// in-memory test backends.
#[async_trait]
pub trait WorkerTransferAdapter: Send + Sync {
    /// Returns expected source size in bytes if available before staging.
    async fn source_size(&self, manifest: &WorkerJobManifest) -> Option<u64> {
        manifest.source_size_bytes
    }

    /// Stages the job's source media file into `dest_path`.
    async fn download_source(
        &self,
        manifest: &WorkerJobManifest,
        dest_path: &Path,
        progress: ProgressSink,
        cancel: &CancellationToken,
    ) -> CoreResult<()>;

    /// Uploads a single packaged artifact file to `target`.
    async fn upload_file(
        &self,
        manifest: &WorkerJobManifest,
        target: &PresignedUploadTarget,
        src_path: &Path,
        cancel: &CancellationToken,
    ) -> CoreResult<()>;

    /// Downloads an intermediate object (chunk source, encoded chunk track, audio) to `dest_path`.
    async fn download_key_to_file(
        &self,
        _manifest: &WorkerJobManifest,
        _target: &PresignedDownloadTarget,
        _dest_path: &Path,
        _cancel: &CancellationToken,
    ) -> CoreResult<()> {
        Err(CoreError::Validation(
            "download_key_to_file is not implemented on this transfer adapter".into(),
        ))
    }
}

/// Default maximum HTTP object download size (`64 GiB`) enforced by [`HttpObjectTransfer`].
pub const DEFAULT_MAX_DOWNLOAD_BYTES: u64 = 64 * 1024 * 1024 * 1024;

fn configured_max_download_bytes() -> u64 {
    std::env::var("STREAM_WORKER__MAX_DOWNLOAD_BYTES")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_MAX_DOWNLOAD_BYTES)
}

/// Pure HTTP object transfer adapter using presigned `GET source_get_url` and `PUT put_url`.
///
/// Requires zero storage credentials, zero `StorageBackend`, and zero database connections.
#[derive(Clone)]
pub struct HttpObjectTransfer {
    http: reqwest::Client,
    max_download_bytes: u64,
}

impl Default for HttpObjectTransfer {
    fn default() -> Self {
        Self::try_default().expect("failed to build HttpObjectTransfer HTTP client")
    }
}

impl HttpObjectTransfer {
    /// Fallible constructor building an HTTP transfer client with redirects disabled.
    pub fn try_default() -> CoreResult<Self> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(600))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|err| {
                CoreError::External(format!("failed building HttpObjectTransfer client: {err}"))
            })?;
        Ok(Self::new(client))
    }

    /// Creates an [`HttpObjectTransfer`] backed by `http`.
    pub fn new(http: reqwest::Client) -> Self {
        Self {
            http,
            max_download_bytes: configured_max_download_bytes(),
        }
    }

    /// Overrides the maximum allowed downloaded object size in bytes.
    pub fn with_max_download_bytes(mut self, max_download_bytes: u64) -> Self {
        self.max_download_bytes = max_download_bytes.max(1);
        self
    }

    async fn stream_response_to_file<F>(
        &self,
        mut resp: reqwest::Response,
        dest_path: &Path,
        label: &str,
        cancel: &CancellationToken,
        mut on_progress: F,
    ) -> CoreResult<u64>
    where
        F: FnMut(u64),
    {
        if let Some(content_len) = resp.content_length() {
            if content_len > self.max_download_bytes {
                return Err(CoreError::PayloadTooLarge(format!(
                    "{label} Content-Length {content_len} exceeds max_download_bytes ({})",
                    self.max_download_bytes
                )));
            }
        }

        let mut file = tokio::fs::File::create(dest_path).await.map_err(|err| {
            CoreError::Storage(format!(
                "failed creating file '{}' for {label}: {err}",
                dest_path.display()
            ))
        })?;

        let mut copied: u64 = 0;
        loop {
            let chunk_opt = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    drop(file);
                    let _ = tokio::fs::remove_file(dest_path).await;
                    return Err(CoreError::Cancelled);
                }
                res = resp.chunk() => match res {
                    Ok(chunk) => chunk,
                    Err(err) => {
                        drop(file);
                        let _ = tokio::fs::remove_file(dest_path).await;
                        return Err(CoreError::Storage(format!(
                            "failed streaming {label}: {err}"
                        )));
                    }
                },
            };
            let Some(chunk) = chunk_opt else {
                break;
            };
            let next_copied = copied.saturating_add(chunk.len() as u64);
            if next_copied > self.max_download_bytes {
                drop(file);
                let _ = tokio::fs::remove_file(dest_path).await;
                return Err(CoreError::PayloadTooLarge(format!(
                    "{label} streamed size {next_copied} exceeds max_download_bytes ({})",
                    self.max_download_bytes
                )));
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    drop(file);
                    let _ = tokio::fs::remove_file(dest_path).await;
                    return Err(CoreError::Cancelled);
                }
                res = file.write_all(&chunk) => if let Err(err) = res {
                    drop(file);
                    let _ = tokio::fs::remove_file(dest_path).await;
                    return Err(CoreError::Storage(format!(
                        "failed writing file '{}' for {label}: {err}",
                        dest_path.display()
                    )));
                },
            }
            copied = next_copied;
            on_progress(copied);
        }

        if let Err(err) = file.flush().await {
            drop(file);
            let _ = tokio::fs::remove_file(dest_path).await;
            return Err(CoreError::Storage(format!(
                "failed flushing file '{}' for {label}: {err}",
                dest_path.display()
            )));
        }

        Ok(copied)
    }
}

#[async_trait]
impl WorkerTransferAdapter for HttpObjectTransfer {
    async fn download_source(
        &self,
        manifest: &WorkerJobManifest,
        dest_path: &Path,
        progress: ProgressSink,
        cancel: &CancellationToken,
    ) -> CoreResult<()> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let url = manifest
            .source_get_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                CoreError::Validation(format!(
                    "job '{}' manifest is missing source_get_url for HTTP transfer",
                    manifest.job_id
                ))
            })?;

        progress(1);
        let is_internal_source =
            url.contains("/v1/internal/workers/jobs/") && !url.contains("token=");
        let resp = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(CoreError::Cancelled),
            res = async {
                let mut req = self.http.get(url);
                if is_internal_source {
                    req = req.bearer_auth(&manifest.lease_token);
                }
                req.send().await
            } => res.map_err(|err| {
                CoreError::Storage(format!(
                    "failed downloading source '{}' via HTTP: {err}",
                    manifest.source_key
                ))
            })?,
        };
        if !resp.status().is_success() {
            return Err(CoreError::Storage(format!(
                "source download for '{}' failed with HTTP {}",
                manifest.source_key,
                resp.status()
            )));
        }

        let expected_size = resp.content_length().or(manifest.source_size_bytes);
        if expected_size == Some(0) {
            return Err(CoreError::Validation(format!(
                "source object '{}' is empty (0 bytes)",
                manifest.source_key
            )));
        }

        let mut last_reported_pct: u8 = 1;
        let label = format!("source '{}'", manifest.source_key);
        let copied = self
            .stream_response_to_file(resp, dest_path, &label, cancel, |copied| {
                if let Some(total) = expected_size.filter(|&s| s > 0) {
                    let pct = (1 + ((copied.min(total) * 9) / total)).min(10) as u8;
                    if pct >= last_reported_pct.saturating_add(2) || copied >= total {
                        last_reported_pct = pct;
                        progress(pct);
                    }
                }
            })
            .await?;

        if copied == 0 {
            let _ = tokio::fs::remove_file(dest_path).await;
            return Err(CoreError::Validation(format!(
                "source object '{}' is empty (0 bytes)",
                manifest.source_key
            )));
        }
        Ok(())
    }

    async fn upload_file(
        &self,
        _manifest: &WorkerJobManifest,
        target: &PresignedUploadTarget,
        src_path: &Path,
        cancel: &CancellationToken,
    ) -> CoreResult<()> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let put_url = target.put_url.trim();
        if !(put_url.starts_with("http://") || put_url.starts_with("https://")) {
            return Err(CoreError::Validation(format!(
                "presigned upload target for '{}' has unsupported put_url scheme",
                target.key
            )));
        }
        let file = tokio::fs::File::open(src_path).await.map_err(|err| {
            CoreError::Storage(format!(
                "failed opening packaged file '{}' for HTTP upload: {err}",
                src_path.display()
            ))
        })?;
        let file_len = file
            .metadata()
            .await
            .map_err(|err| {
                CoreError::Storage(format!(
                    "failed inspecting packaged file '{}' size for HTTP upload: {err}",
                    src_path.display()
                ))
            })?
            .len();
        let body = reqwest::Body::wrap_stream(ReaderStream::new(file));
        let mut req = self
            .http
            .put(put_url)
            .header(reqwest::header::CONTENT_LENGTH, file_len)
            .body(body);
        for (name, value) in &target.headers {
            req = req.header(name, value);
        }
        let resp = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(CoreError::Cancelled),
            res = req.send() => res.map_err(|err| {
                CoreError::Storage(format!(
                    "failed uploading artifact '{}' via HTTP PUT: {err}",
                    target.key
                ))
            })?,
        };
        if !resp.status().is_success() {
            return Err(CoreError::Storage(format!(
                "HTTP PUT for artifact '{}' failed with status {}",
                target.key,
                resp.status()
            )));
        }
        Ok(())
    }

    async fn download_key_to_file(
        &self,
        _manifest: &WorkerJobManifest,
        target: &PresignedDownloadTarget,
        dest_path: &Path,
        cancel: &CancellationToken,
    ) -> CoreResult<()> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let get_url = target.get_url.trim();
        if !(get_url.starts_with("http://") || get_url.starts_with("https://")) {
            return Err(CoreError::Validation(format!(
                "presigned download target for '{}' has unsupported get_url scheme",
                target.key
            )));
        }
        if let Some(parent) = dest_path.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|err| {
                CoreError::Storage(format!(
                    "failed creating parent directory for '{}': {err}",
                    dest_path.display()
                ))
            })?;
        }

        let mut req = self.http.get(get_url);
        for (name, value) in &target.headers {
            req = req.header(name, value);
        }
        let resp = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(CoreError::Cancelled),
            res = req.send() => res.map_err(|err| {
                CoreError::Storage(format!(
                    "failed downloading intermediate '{}' via HTTP: {err}",
                    target.key
                ))
            })?,
        };
        if !resp.status().is_success() {
            return Err(CoreError::Storage(format!(
                "intermediate download for '{}' failed with HTTP {}",
                target.key,
                resp.status()
            )));
        }

        let label = format!("intermediate '{}'", target.key);
        let _ = self
            .stream_response_to_file(resp, dest_path, &label, cancel, |_| {})
            .await?;
        Ok(())
    }
}

/// Direct [`StorageResolver`] transfer adapter used by [`PipelineOrchestrator`] in embedded /
/// `--mode all` deployments (supports local hardlink staging and in-memory test storage).
#[derive(Clone)]
pub struct DirectSqlTransferAdapter {
    storage_resolver: Arc<dyn StorageResolver>,
}

impl DirectSqlTransferAdapter {
    /// Creates a [`DirectSqlTransferAdapter`] resolving tenant/location backends from `storage_resolver`.
    pub fn new(storage_resolver: Arc<dyn StorageResolver>) -> Self {
        Self { storage_resolver }
    }

    async fn resolve_storage(
        &self,
        manifest: &WorkerJobManifest,
    ) -> CoreResult<Arc<dyn StorageBackend>> {
        match self
            .storage_resolver
            .resolve_for_tenant(&manifest.storage_location, manifest.tenant_id.as_deref())
        {
            Ok(s) => Ok(s),
            Err(_) => {
                let _ = self.storage_resolver.sync_from_store().await;
                self.storage_resolver
                    .resolve_for_tenant(&manifest.storage_location, manifest.tenant_id.as_deref())
            }
        }
    }
}

#[async_trait]
impl WorkerTransferAdapter for DirectSqlTransferAdapter {
    async fn source_size(&self, manifest: &WorkerJobManifest) -> Option<u64> {
        let storage = self.resolve_storage(manifest).await.ok()?;
        storage
            .stat(&manifest.source_key)
            .await
            .ok()
            .map(|m| m.size)
    }

    async fn download_source(
        &self,
        manifest: &WorkerJobManifest,
        dest_path: &Path,
        progress: ProgressSink,
        cancel: &CancellationToken,
    ) -> CoreResult<()> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let storage = self.resolve_storage(manifest).await?;

        if let Some(src) = storage.local_file_path(&manifest.source_key) {
            match tokio::fs::symlink_metadata(&src).await {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        return Err(CoreError::Validation(format!(
                            "refusing to stage symlink source '{}'",
                            src.display()
                        )));
                    }
                    if meta.file_type().is_file() {
                        match tokio::fs::hard_link(&src, dest_path).await {
                            Ok(()) => {
                                debug!(
                                    source_key = %manifest.source_key,
                                    src = %src.display(),
                                    dest = %dest_path.display(),
                                    "staged source via local hardlink"
                                );
                                return Ok(());
                            }
                            Err(err) => {
                                debug!(
                                    source_key = %manifest.source_key,
                                    src = %src.display(),
                                    dest = %dest_path.display(),
                                    error = %err,
                                    "hardlink staging failed; falling back to streaming copy"
                                );
                            }
                        }
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    debug!(
                        source_key = %manifest.source_key,
                        src = %src.display(),
                        error = %err,
                        "symlink_metadata failed; falling back to streaming copy"
                    );
                }
            }
        }

        progress(1);
        let expected_size = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(CoreError::Cancelled),
            res = storage.stat(&manifest.source_key) => res.ok().map(|m| m.size),
        };
        if expected_size == Some(0) {
            return Err(CoreError::Validation(format!(
                "source object '{}' is empty (0 bytes)",
                manifest.source_key
            )));
        }
        let byte_stream = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(CoreError::Cancelled),
            res = async {
                match expected_size {
                    Some(sz) => storage.open_read_known_size(&manifest.source_key, sz, None).await,
                    None => storage.open_read(&manifest.source_key, None).await,
                }
            } => res?,
        };

        let mut file = tokio::fs::File::create(dest_path).await.map_err(|err| {
            CoreError::Storage(format!(
                "failed to create staged source '{}': {err}",
                dest_path.display()
            ))
        })?;

        let mut reader = StreamReader::new(
            byte_stream.map(|res| res.map_err(|err| std::io::Error::other(err.to_string()))),
        );
        let mut buf = vec![0u8; 1024 * 1024];
        let mut copied: u64 = 0;
        let mut last_reported_pct: u8 = 1;
        loop {
            let n = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(CoreError::Cancelled),
                res = tokio::io::AsyncReadExt::read(&mut reader, &mut buf) => {
                    res.map_err(|err| {
                        CoreError::Storage(format!(
                            "failed streaming source '{}' to '{}': {err}",
                            manifest.source_key,
                            dest_path.display()
                        ))
                    })?
                }
            };
            if n == 0 {
                break;
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(CoreError::Cancelled),
                res = file.write_all(&buf[..n]) => {
                    res.map_err(|err| {
                        CoreError::Storage(format!(
                            "failed writing staged source '{}': {err}",
                            dest_path.display()
                        ))
                    })?;
                }
            }
            copied += n as u64;
            if let Some(total) = expected_size.filter(|&s| s > 0) {
                let pct = (1 + ((copied.min(total) * 9) / total)).min(10) as u8;
                if pct >= last_reported_pct.saturating_add(2) || copied >= total {
                    last_reported_pct = pct;
                    progress(pct);
                }
            }
        }

        file.flush().await.map_err(|err| {
            CoreError::Storage(format!(
                "failed flushing staged source '{}': {err}",
                dest_path.display()
            ))
        })?;
        Ok(())
    }

    async fn upload_file(
        &self,
        manifest: &WorkerJobManifest,
        target: &PresignedUploadTarget,
        src_path: &Path,
        cancel: &CancellationToken,
    ) -> CoreResult<()> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let storage = self.resolve_storage(manifest).await?;
        let file = tokio::fs::File::open(src_path).await.map_err(|err| {
            CoreError::Storage(format!(
                "failed to open packaged file '{}' for upload: {err}",
                src_path.display()
            ))
        })?;
        let reader: BoxAsyncRead = Box::new(file);
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(CoreError::Cancelled),
            res = storage.put_stream(&target.key, reader) => res.map(|_| ()),
        }
    }

    async fn download_key_to_file(
        &self,
        manifest: &WorkerJobManifest,
        target: &PresignedDownloadTarget,
        dest_path: &Path,
        cancel: &CancellationToken,
    ) -> CoreResult<()> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let expected_prefix = StorageKeys::video_root(&manifest.video_id)?;
        let rel = target.key.strip_prefix(&expected_prefix).ok_or_else(|| {
            CoreError::Forbidden(format!(
                "download key '{}' escapes video prefix '{expected_prefix}'",
                target.key
            ))
        })?;
        StorageKeys::validate_relative_path(rel)?;

        if let Some(parent) = dest_path.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|err| {
                CoreError::Storage(format!(
                    "failed creating parent directory for '{}': {err}",
                    dest_path.display()
                ))
            })?;
        }

        let storage = self.resolve_storage(manifest).await?;
        if let Some(src) = storage.local_file_path(&target.key) {
            if let Ok(meta) = tokio::fs::symlink_metadata(&src).await {
                if meta.file_type().is_file() && tokio::fs::hard_link(&src, dest_path).await.is_ok()
                {
                    return Ok(());
                }
            }
        }

        let byte_stream = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(CoreError::Cancelled),
            res = storage.open_read(&target.key, None) => res?,
        };
        let mut file = tokio::fs::File::create(dest_path).await.map_err(|err| {
            CoreError::Storage(format!(
                "failed creating intermediate destination '{}': {err}",
                dest_path.display()
            ))
        })?;
        let mut reader = StreamReader::new(
            byte_stream.map(|res| res.map_err(|err| std::io::Error::other(err.to_string()))),
        );
        let mut buf = vec![0u8; 1024 * 1024];
        loop {
            let n = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(CoreError::Cancelled),
                res = tokio::io::AsyncReadExt::read(&mut reader, &mut buf) => {
                    res.map_err(|err| CoreError::Storage(format!("failed reading '{}': {err}", target.key)))?
                }
            };
            if n == 0 {
                break;
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(CoreError::Cancelled),
                res = file.write_all(&buf[..n]) => {
                    res.map_err(|err| CoreError::Storage(format!("failed writing '{}': {err}", dest_path.display())))?
                }
            }
        }
        file.flush().await.map_err(|err| {
            CoreError::Storage(format!(
                "failed flushing intermediate '{}': {err}",
                dest_path.display()
            ))
        })?;
        Ok(())
    }
}

/// Outcome of preparing a claimed [`TranscodeJob`] inside [`DirectSqlWorkerClient`].
pub enum PreparedSqlJob {
    Ready(Box<WorkerJobManifest>),
    AlreadyReady,
}

#[derive(Clone)]
struct SqlJobContext {
    job: TranscodeJob,
    worker_id: String,
    tenant_id: Option<String>,
    storage_location: String,
    webhook_url: Option<String>,
    delete_raw_after_ready: bool,
}

/// [`WorkerControlClient`] implementation backed directly by SQL [`MetadataStore`], [`JobQueue`],
/// [`StorageResolver`], and [`EncryptionKeyProvider`] for `--mode all` and embedded workers.
#[derive(Clone)]
pub struct DirectSqlWorkerClient {
    metadata: Arc<dyn MetadataStore>,
    queue: Arc<dyn JobQueue>,
    storage_resolver: Arc<dyn StorageResolver>,
    encryption_provider: Option<Arc<dyn EncryptionKeyProvider>>,
    outbox: OutboxDispatcher,
    config: AppConfig,
    worker: WorkerConfig,
    worker_loop_active: Arc<AtomicBool>,
    dispatch_bridge: Option<Arc<dyn JobDispatcherPort>>,
    jobs: Arc<Mutex<HashMap<String, SqlJobContext>>>,
}

impl DirectSqlWorkerClient {
    /// Creates a [`DirectSqlWorkerClient`] wrapping the local database, queue, and storage ports.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        metadata: Arc<dyn MetadataStore>,
        queue: Arc<dyn JobQueue>,
        storage_resolver: Arc<dyn StorageResolver>,
        encryption_provider: Option<Arc<dyn EncryptionKeyProvider>>,
        outbox: OutboxDispatcher,
        config: AppConfig,
        worker: WorkerConfig,
        worker_loop_active: Arc<AtomicBool>,
    ) -> Self {
        Self {
            metadata,
            queue,
            storage_resolver,
            encryption_provider,
            outbox,
            config,
            worker,
            worker_loop_active,
            dispatch_bridge: None,
            jobs: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Attaches an optional [`JobDispatcherPort`] so distributed fan-out/fan-in sub-jobs trigger
    /// eager compute dispatch wakeups in SQL mode.
    pub fn with_dispatch_bridge(mut self, bridge: Arc<dyn JobDispatcherPort>) -> Self {
        self.dispatch_bridge = Some(bridge);
        self
    }

    async fn notify_dispatched_jobs(&self, ctx: &SqlJobContext, jobs: &[TranscodeJob]) {
        let Some(ref bridge) = self.dispatch_bridge else {
            return;
        };
        if jobs.is_empty() {
            return;
        }
        let dispatch_spec = self
            .metadata
            .get_runtime_policy()
            .await
            .ok()
            .flatten()
            .map(|p| p.dispatch)
            .unwrap_or_default();
        for job in jobs {
            bridge.notify_job_enqueued(
                dispatch_spec.clone(),
                ComputeDispatchRequest {
                    job_id: job.id.clone(),
                    video_id: job.video_id.clone(),
                    storage_location: ctx.storage_location.clone(),
                    tenant_id: ctx.tenant_id.clone(),
                    attempt: Some(job.attempts.max(1)),
                    dispatch_generation: Some(job.dispatch_generation.max(1)),
                },
            );
        }
    }

    async fn dispatch_or_wake_outbox(&self) {
        if self.worker_loop_active.load(Ordering::Acquire) {
            self.outbox.notify_wake();
        } else if let Err(err) = self.outbox.dispatch_due_once().await {
            warn!(error = %err, "failed to dispatch webhook outbox batch");
        }
    }

    async fn record_job_log(
        &self,
        job_id: &str,
        video_id: &str,
        worker_id: &str,
        level: &str,
        stage: &str,
        message: impl Into<String>,
    ) {
        let _ = self
            .metadata
            .append_execution_log(&ExecutionLogEntry {
                id: new_id(),
                occurred_at: Utc::now(),
                level: level.to_string(),
                component: "worker".to_string(),
                target: "stream_worker::orchestrator".to_string(),
                video_id: Some(video_id.to_string()),
                job_id: Some(job_id.to_string()),
                upload_id: None,
                worker_id: Some(worker_id.to_string()),
                stage: Some(stage.to_string()),
                message: message.into(),
                details_json: None,
            })
            .await;
    }

    fn insert_context(&self, ctx: SqlJobContext) {
        self.jobs
            .lock()
            .expect("DirectSqlWorkerClient jobs lock poisoned")
            .insert(ctx.job.id.clone(), ctx);
    }

    fn get_context(&self, job_id: &str) -> CoreResult<SqlJobContext> {
        self.jobs
            .lock()
            .expect("DirectSqlWorkerClient jobs lock poisoned")
            .get(job_id)
            .cloned()
            .ok_or_else(|| {
                CoreError::NotFound(format!(
                    "job '{job_id}' is not registered in DirectSqlWorkerClient"
                ))
            })
    }

    fn remove_context(&self, job_id: &str) {
        self.jobs
            .lock()
            .expect("DirectSqlWorkerClient jobs lock poisoned")
            .remove(job_id);
    }

    /// Returns the number of currently active in-flight job contexts retained in memory.
    pub fn active_job_context_count(&self) -> usize {
        self.jobs
            .lock()
            .expect("DirectSqlWorkerClient jobs lock poisoned")
            .len()
    }

    async fn resolve_transcode_and_encryption(
        &self,
        job_id: &str,
        video: &VideoAsset,
    ) -> CoreResult<(WorkerTranscodeOptions, Option<WorkerEncryptionSpec>)> {
        let mut transcoder = self.config.transcoder.clone();
        let mut gop_size = 0;
        match self.metadata.get_runtime_policy().await {
            Ok(Some(policy)) => {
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
            Ok(None) => {}
            Err(err) => {
                warn!(
                    error = %err,
                    job_id = %job_id,
                    "failed loading runtime policy; falling back to static transcoder config"
                );
            }
        }

        let profiles = AppConfig::resolve_transcoder_profiles(&transcoder)?;
        let packaging_layout = stream_core::resolve_effective_packaging_layout(
            video.manifest_mode,
            self.config.transcoder.packaging_layout,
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
            packager: self.config.transcoder.packager,
            chunk_split_min_duration_secs: transcoder.chunk_split_min_duration_secs,
            chunk_segment_secs: transcoder.chunk_segment_secs,
            chunk_max_parallel: transcoder.chunk_max_parallel,
            distributed_chunking: transcoder.distributed_chunking,
            distributed_split_min_secs: transcoder.distributed_split_min_secs.max(1),
            probe_timeout_secs: transcoder.probe_timeout_secs,
            transcode_timeout_secs: transcoder.transcode_timeout_secs,
        };

        let encryption = if let Some(ref provider) = self.encryption_provider {
            provider
                .issue_key(&video.id, &transcoder.encryption_mode)
                .await?
                .map(|k| WorkerEncryptionSpec::from_media_key(&transcoder.encryption_mode, &k))
        } else if crate::compute::is_aes128_encryption_mode(&transcoder.encryption_mode) {
            // Preserve legacy failure timing/message inside the pipeline so job.fail & video=Failed run.
            Some(WorkerEncryptionSpec {
                mode: transcoder.encryption_mode.clone(),
                key_b64: None,
                key_hex: None,
                iv_hex: None,
                key_uri: None,
                key_id: None,
            })
        } else {
            None
        };

        Ok((opts, encryption))
    }

    async fn resolve_storage_for_video(
        &self,
        storage_location: &str,
        tenant_id: Option<&str>,
    ) -> CoreResult<Arc<dyn StorageBackend>> {
        match self
            .storage_resolver
            .resolve_for_tenant(storage_location, tenant_id)
        {
            Ok(s) => Ok(s),
            Err(_) => {
                let _ = self.storage_resolver.sync_from_store().await;
                match self
                    .storage_resolver
                    .resolve_for_tenant(storage_location, tenant_id)
                {
                    Ok(s) => Ok(s),
                    Err(_) => self.storage_resolver.resolve_internal(storage_location),
                }
            }
        }
    }

    async fn cleanup_published_artifacts(
        &self,
        storage_location: &str,
        tenant_id: Option<&str>,
        video_id: &str,
    ) {
        let storage = match self
            .resolve_storage_for_video(storage_location, tenant_id)
            .await
        {
            Ok(storage) => storage,
            Err(err) => {
                warn!(
                    video_id = %video_id,
                    storage_location = %storage_location,
                    error = %err,
                    "failed to resolve storage backend for published artifact cleanup"
                );
                return;
            }
        };
        if let Ok(cmaf_prefix) = StorageKeys::cmaf_prefix(video_id) {
            if let Err(err) = storage.delete_prefix(&cmaf_prefix).await {
                warn!(video_id = %video_id, error = %err, "failed to clean up cmaf prefix");
            }
        }
        if let Ok(poster_key) = StorageKeys::poster_thumbnail(video_id) {
            if let Err(err) = storage.delete_prefix(&poster_key).await {
                warn!(video_id = %video_id, error = %err, "failed to clean up poster thumbnail");
            }
        }
        if let Ok(sprite_key) = StorageKeys::storyboard_sprite(video_id) {
            if let Err(err) = storage.delete_prefix(&sprite_key).await {
                warn!(video_id = %video_id, error = %err, "failed to clean up storyboard sprite");
            }
        }
        if let Ok(vtt_key) = StorageKeys::storyboard_vtt(video_id) {
            if let Err(err) = storage.delete_prefix(&vtt_key).await {
                warn!(video_id = %video_id, error = %err, "failed to clean up storyboard vtt");
            }
        }
        if let Ok(tmp_prefix) = StorageKeys::chunk_tmp_prefix(video_id) {
            if let Err(err) = storage.delete_prefix(&tmp_prefix).await {
                warn!(video_id = %video_id, error = %err, "failed to clean up tmp_chunks prefix");
            }
        }
    }

    async fn is_video_deleted(&self, video_id: &str) -> CoreResult<bool> {
        let video = self.metadata.get_video(video_id).await?;
        Ok(matches!(
            video.status,
            VideoStatus::Deleting | VideoStatus::Deleted
        ))
    }

    /// Validates, transitions `video` to `Processing`, resolves runtime policy + encryption key,
    /// and returns a [`WorkerJobManifest`] for an already-claimed [`TranscodeJob`].
    pub async fn prepare_manifest_for_job(
        &self,
        job: &TranscodeJob,
        worker_id: &str,
    ) -> CoreResult<PreparedSqlJob> {
        let prelim_ctx = SqlJobContext {
            job: job.clone(),
            worker_id: worker_id.to_string(),
            tenant_id: None,
            storage_location: "local".to_string(),
            webhook_url: None,
            delete_raw_after_ready: self.config.storage.delete_raw_after_ready,
        };
        self.insert_context(prelim_ctx);

        self.record_job_log(
            &job.id,
            &job.video_id,
            worker_id,
            "INFO",
            "claim",
            format!(
                "worker '{}' claimed transcode job (attempt {}/{})",
                worker_id, job.attempts, job.max_attempts
            ),
        )
        .await;

        let video = match self.metadata.get_video(&job.video_id).await {
            Ok(v) => v,
            Err(err) => {
                let _ = self.fail(&job.id, &err.to_string(), true).await;
                return Err(err);
            }
        };

        let delete_raw_after_ready = self
            .storage_resolver
            .delete_raw_after_ready(&video.storage_location)
            .unwrap_or(self.config.storage.delete_raw_after_ready);

        self.insert_context(SqlJobContext {
            job: job.clone(),
            worker_id: worker_id.to_string(),
            tenant_id: video.tenant_id.clone(),
            storage_location: video.storage_location.clone(),
            webhook_url: video.webhook_url.clone(),
            delete_raw_after_ready,
        });

        if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
            self.cancel_job(&job.id, "job cancelled or parent video deleted")
                .await?;
            return Err(CoreError::Cancelled);
        }
        if video.status == VideoStatus::Ready {
            self.commit_already_ready(&job.id).await?;
            return Ok(PreparedSqlJob::AlreadyReady);
        }
        if video.status == VideoStatus::Failed {
            let _ = self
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
            self.remove_context(&job.id);
            return Ok(PreparedSqlJob::AlreadyReady);
        }

        // Resolve quota and storage before transitioning to Processing so errors never leave a
        // claimed job leased against a transitioned video without cleanup.
        let quota_policy = match self
            .metadata
            .resolve_effective_tenant_quota(video.tenant_id.as_deref())
            .await
        {
            Ok(q) => q,
            Err(err) => {
                let _ = self.fail(&job.id, &err.to_string(), true).await;
                return Err(err);
            }
        };

        // Ensure storage location resolves before transitioning to Processing.
        if let Err(err) = self
            .storage_resolver
            .resolve_for_tenant(&video.storage_location, video.tenant_id.as_deref())
        {
            let _ = self.storage_resolver.sync_from_store().await;
            if let Err(retry_err) = self
                .storage_resolver
                .resolve_for_tenant(&video.storage_location, video.tenant_id.as_deref())
            {
                let _ = self.fail(&job.id, &retry_err.to_string(), true).await;
                return Err(err);
            }
        }

        let progress_init = if video.status == VideoStatus::Processing {
            None
        } else {
            Some(0)
        };
        if let Err(err) = self
            .metadata
            .transition_video_status(&job.video_id, VideoStatus::Processing, progress_init, None)
            .await
        {
            if matches!(err, CoreError::InvalidState { .. }) {
                match self.check_video_active(&job.id).await {
                    Ok(WorkerActiveState::AlreadyReady) => {
                        self.commit_already_ready(&job.id).await?;
                        return Ok(PreparedSqlJob::AlreadyReady);
                    }
                    Ok(WorkerActiveState::Cancelled) => {
                        self.cancel_job(&job.id, "job cancelled or parent video deleted")
                            .await?;
                        return Err(CoreError::Cancelled);
                    }
                    _ => {}
                }
            }
            let _ = self.fail(&job.id, &err.to_string(), true).await;
            return Err(err);
        }

        let source_key = match resolve_source_key(job, &video) {
            Ok(k) => k,
            Err(err) => {
                let _ = self.fail(&job.id, &err.to_string(), false).await;
                return Err(err);
            }
        };
        let source_ext = resolve_extension(Some(&source_key), video.original_filename.as_deref());
        let (transcode, encryption) =
            match self.resolve_transcode_and_encryption(&job.id, &video).await {
                Ok(res) => res,
                Err(err) => {
                    let _ = self.fail(&job.id, &err.to_string(), false).await;
                    return Err(err);
                }
            };

        let parsed_chunk_meta: Option<DistributedChunkMeta> = job
            .chunk_meta_json
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok());

        let lease_secs = u64::try_from(self.worker.lease_secs.max(1)).unwrap_or(60);
        Ok(PreparedSqlJob::Ready(Box::new(WorkerJobManifest {
            job_id: job.id.clone(),
            video_id: job.video_id.clone(),
            tenant_id: video.tenant_id,
            storage_location: video.storage_location,
            source_key,
            source_ext,
            source_get_url: None,
            source_size_bytes: None,
            attempt: job.attempts.max(1),
            max_attempts: job.max_attempts.max(1),
            lease_token: format!("sql:{}:{}", job.id, worker_id),
            lease_expires_at: job.lease_expires_at,
            lease_secs,
            delete_raw_after_ready,
            transcode,
            encryption,
            job_kind: job.job_kind.clone(),
            parent_job_id: job.parent_job_id.clone(),
            chunk_index: job.chunk_index,
            chunk_meta: parsed_chunk_meta,
            callbacks: None,
            max_video_duration_secs: quota_policy
                .as_ref()
                .and_then(|q| q.max_video_duration_secs),
            max_source_pixels: quota_policy.as_ref().and_then(|q| q.max_source_pixels),
        })))
    }
}

#[async_trait]
impl WorkerControlClient for DirectSqlWorkerClient {
    async fn claim_next(&self, cap: &WorkerCapabilities) -> CoreResult<Option<WorkerJobManifest>> {
        let lease_secs = self.worker.lease_secs.max(1);
        let worker_id = if cap.worker_id.trim().is_empty() {
            self.worker.worker_id.as_str()
        } else {
            cap.worker_id.as_str()
        };
        let Some(job) = self.queue.claim_next(worker_id, lease_secs).await? else {
            return Ok(None);
        };
        match self.prepare_manifest_for_job(&job, worker_id).await? {
            PreparedSqlJob::Ready(manifest) => Ok(Some(*manifest)),
            PreparedSqlJob::AlreadyReady => Ok(None),
        }
    }

    async fn claim_by_id(
        &self,
        job_id: &str,
        cap: &WorkerCapabilities,
    ) -> CoreResult<Option<WorkerJobManifest>> {
        let lease_secs = self.worker.lease_secs.max(1);
        let worker_id = if cap.worker_id.trim().is_empty() {
            self.worker.worker_id.as_str()
        } else {
            cap.worker_id.as_str()
        };
        let Some(job) = self
            .queue
            .claim_job_by_id(job_id, worker_id, lease_secs)
            .await?
        else {
            return Ok(None);
        };
        match self.prepare_manifest_for_job(&job, worker_id).await? {
            PreparedSqlJob::Ready(manifest) => Ok(Some(*manifest)),
            PreparedSqlJob::AlreadyReady => Ok(None),
        }
    }

    async fn heartbeat(
        &self,
        job_id: &str,
        req: &WorkerHeartbeatRequest,
    ) -> CoreResult<WorkerHeartbeatResponse> {
        let worker_id = self
            .get_context(job_id)
            .map(|c| c.worker_id)
            .unwrap_or_else(|_| req.worker_id.clone());
        let lease_secs = i64::try_from(req.lease_secs.max(1)).unwrap_or(60);
        let outcome = self
            .queue
            .heartbeat_checked_fenced(
                job_id,
                &worker_id,
                lease_secs,
                self.get_context(job_id)
                    .ok()
                    .map(|c| c.job.attempts.max(1)),
                self.get_context(job_id)
                    .ok()
                    .map(|c| c.job.dispatch_generation.max(1)),
            )
            .await?;

        // Single-shot / worker-once / worker-http runs do not spawn the outer loop's 20s
        // heartbeat task, so keep worker_heartbeats fresh on every job lease tick.
        if !self.worker_loop_active.load(Ordering::Acquire) {
            let now = Utc::now();
            let hostname = if req.hostname.trim().is_empty() {
                "local".to_string()
            } else {
                req.hostname.trim().to_string()
            };
            let server_mode = if req.worker_mode.trim().is_empty() {
                self.config.server.mode.as_str().to_string()
            } else {
                req.worker_mode.trim().to_string()
            };
            let executor_kind = if req.executor_kind.trim().is_empty() {
                "embedded".to_string()
            } else {
                req.executor_kind.trim().to_string()
            };
            let accel = if req.accel.trim().is_empty() {
                self.config.transcoder.accel.as_str().to_string()
            } else {
                req.accel.trim().to_string()
            };
            if let Err(err) = self
                .metadata
                .upsert_worker_heartbeat(&AdminWorkerRecord {
                    worker_id: worker_id.clone(),
                    hostname,
                    server_mode,
                    executor_kind,
                    accel,
                    active_jobs: req.active_jobs.max(1),
                    max_concurrent_jobs: req.max_concurrent_jobs.max(1),
                    free_staging_bytes: req.free_staging_bytes,
                    total_staging_bytes: req.total_staging_bytes,
                    last_heartbeat_at: now,
                    started_at: now,
                    is_stale: false,
                })
                .await
            {
                debug!(
                    worker_id = %worker_id,
                    job_id = %job_id,
                    error = %err,
                    "failed upserting worker heartbeat during job lease renewal"
                );
            }
        }

        match outcome {
            HeartbeatOutcome::Continue => Ok(WorkerHeartbeatResponse {
                status: WorkerHeartbeatStatus::Continue,
                lease_expires_at: Some(Utc::now() + chrono::Duration::seconds(lease_secs.max(1))),
            }),
            HeartbeatOutcome::CancelRequested => Ok(WorkerHeartbeatResponse {
                status: WorkerHeartbeatStatus::Cancel,
                lease_expires_at: None,
            }),
        }
    }

    async fn presign_uploads(
        &self,
        job_id: &str,
        keys: &[String],
    ) -> CoreResult<Vec<PresignedUploadTarget>> {
        let ctx = self.get_context(job_id)?;
        let expected_prefix = StorageKeys::video_root(&ctx.job.video_id)?;
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            if !key.starts_with(&expected_prefix) {
                return Err(CoreError::Validation(format!(
                    "upload key '{key}' escapes video prefix '{expected_prefix}'"
                )));
            }
            let rel = key.strip_prefix(&expected_prefix).unwrap_or("");
            StorageKeys::validate_relative_path(rel)?;
            out.push(PresignedUploadTarget {
                key: key.clone(),
                put_url: format!("direct://{key}"),
                headers: HashMap::new(),
            });
        }
        Ok(out)
    }

    async fn presign_downloads(
        &self,
        job_id: &str,
        keys: &[String],
    ) -> CoreResult<Vec<PresignedDownloadTarget>> {
        let ctx = self.get_context(job_id)?;
        let expected_prefix = StorageKeys::video_root(&ctx.job.video_id)?;
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            if !key.starts_with(&expected_prefix) {
                return Err(CoreError::Forbidden(format!(
                    "download key '{key}' escapes video prefix '{expected_prefix}'"
                )));
            }
            let rel = key.strip_prefix(&expected_prefix).unwrap_or("");
            StorageKeys::validate_relative_path(rel)?;
            out.push(PresignedDownloadTarget {
                key: key.clone(),
                get_url: format!("direct://{key}"),
                headers: HashMap::new(),
            });
        }
        Ok(out)
    }

    async fn complete_split_fanout(
        &self,
        job_id: &str,
        req: &WorkerChunkFanoutRequest,
    ) -> CoreResult<Vec<String>> {
        let ctx = self.get_context(job_id)?;
        let video_id = &ctx.job.video_id;
        stream_core::validate_unique_chunk_fanout_indices(&req.chunks)?;
        let tmp_prefix = StorageKeys::chunk_tmp_prefix(video_id)?;
        let video_root = StorageKeys::video_root(video_id)?;
        for chunk in &req.chunks {
            let Some(rel) = chunk.chunk_source_key.strip_prefix(&tmp_prefix) else {
                return Err(CoreError::Validation(format!(
                    "chunk source key '{}' must be under '{tmp_prefix}'",
                    chunk.chunk_source_key
                )));
            };
            let canonical = StorageKeys::chunk_intermediate(video_id, rel)?;
            if canonical != chunk.chunk_source_key {
                return Err(CoreError::Validation(format!(
                    "chunk source key '{}' is not canonical under '{tmp_prefix}'",
                    chunk.chunk_source_key
                )));
            }
        }
        if let Some(ref audio_key) = req.parent_meta.audio_key {
            let Some(rel) = audio_key.strip_prefix(&tmp_prefix) else {
                return Err(CoreError::Validation(format!(
                    "audio key '{audio_key}' must be under '{tmp_prefix}'"
                )));
            };
            let canonical = StorageKeys::chunk_intermediate(video_id, rel)?;
            if canonical != *audio_key {
                return Err(CoreError::Validation(format!(
                    "audio key '{audio_key}' is not canonical under '{tmp_prefix}'"
                )));
            }
        }
        for key_opt in [
            req.parent_meta.poster_key.as_deref(),
            req.parent_meta.storyboard_sprite_key.as_deref(),
            req.parent_meta.storyboard_vtt_key.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            let Some(rel) = key_opt.strip_prefix(&video_root) else {
                return Err(CoreError::Validation(format!(
                    "artifact key '{key_opt}' escapes '{video_root}'"
                )));
            };
            StorageKeys::validate_relative_path(rel)?;
        }

        let parent_meta_json = serde_json::to_string(&req.parent_meta).map_err(|err| {
            CoreError::External(format!("failed serializing parent chunk meta: {err}"))
        })?;
        let created = self
            .queue
            .enqueue_chunk_fanout_fenced(
                job_id,
                &ctx.worker_id,
                ctx.job.attempts.max(1),
                Some(ctx.job.dispatch_generation.max(1)),
                Some(&parent_meta_json),
                &req.chunks,
            )
            .await?;

        let now = Utc::now();
        for (stage, elapsed_ms) in &req.parent_meta.stage_timings_ms {
            let trimmed = stage.trim();
            if !trimmed.is_empty() {
                let _ = self
                    .metadata
                    .record_video_stage_timing(video_id, trimmed, *elapsed_ms, now)
                    .await;
            }
        }
        let _ = self
            .metadata
            .set_video_stage_progress(video_id, 20, Some("transcoding_chunks"))
            .await;

        self.notify_dispatched_jobs(&ctx, &created).await;
        self.record_job_log(
            job_id,
            video_id,
            &ctx.worker_id,
            "INFO",
            "split_fanout",
            format!(
                "fanned out {} distributed GOP chunk sub-jobs",
                created.len()
            ),
        )
        .await;
        self.remove_context(job_id);
        Ok(created.into_iter().map(|j| j.id).collect())
    }

    async fn complete_chunk(
        &self,
        job_id: &str,
        req: &WorkerChunkCompleteRequest,
    ) -> CoreResult<Option<String>> {
        let ctx = self.get_context(job_id)?;
        if ctx.job.job_kind != "chunk" {
            return Err(CoreError::Validation(format!(
                "job '{job_id}' has kind '{}', expected 'chunk'",
                ctx.job.job_kind
            )));
        }
        if ctx.job.chunk_index != Some(req.chunk_index) {
            return Err(CoreError::Validation(format!(
                "chunk_index mismatch for job '{job_id}': payload={}, expected={:?}",
                req.chunk_index, ctx.job.chunk_index
            )));
        }
        if req.tracks.is_empty() {
            return Err(CoreError::Validation(
                "chunk completion requires at least one encoded track".to_string(),
            ));
        }
        let video_id = &ctx.job.video_id;
        let tmp_prefix = StorageKeys::chunk_tmp_prefix(video_id)?;
        for track in &req.tracks {
            StorageKeys::validate_profile_segment(&track.profile_name)?;
            let Some(rel) = track.object_key.strip_prefix(&tmp_prefix) else {
                return Err(CoreError::Validation(format!(
                    "chunk track key '{}' must be under '{tmp_prefix}'",
                    track.object_key
                )));
            };
            let canonical = StorageKeys::chunk_intermediate(video_id, rel)?;
            if canonical != track.object_key {
                return Err(CoreError::Validation(format!(
                    "chunk track key '{}' is not canonical under '{tmp_prefix}'",
                    track.object_key
                )));
            }
        }

        let chunk_meta = DistributedChunkMeta {
            chunk_index: Some(req.chunk_index),
            chunk_output_keys: req.tracks.clone(),
            stage_timings_ms: req.stage_timings_ms.clone(),
            ..Default::default()
        };
        let chunk_meta_json = serde_json::to_string(&chunk_meta).map_err(|err| {
            CoreError::External(format!("failed serializing chunk completion meta: {err}"))
        })?;

        let stitch_opt = self
            .queue
            .try_complete_chunk_and_enqueue_stitch_fenced(
                job_id,
                &ctx.worker_id,
                ctx.job.attempts.max(1),
                Some(ctx.job.dispatch_generation.max(1)),
                &chunk_meta_json,
            )
            .await?;

        let now = Utc::now();
        for (stage, elapsed_ms) in &req.stage_timings_ms {
            let trimmed = stage.trim();
            if !trimmed.is_empty() {
                let _ = self
                    .metadata
                    .record_video_stage_timing(
                        video_id,
                        &format!("chunk_{}_{}", req.chunk_index, trimmed),
                        *elapsed_ms,
                        now,
                    )
                    .await;
            }
        }

        if let Some(ref stitch_job) = stitch_opt {
            self.notify_dispatched_jobs(&ctx, std::slice::from_ref(stitch_job))
                .await;
        }
        self.record_job_log(
            job_id,
            video_id,
            &ctx.worker_id,
            "INFO",
            "chunk_completed",
            format!(
                "completed distributed chunk {} (enqueued_stitch={})",
                req.chunk_index,
                stitch_opt.is_some()
            ),
        )
        .await;
        self.remove_context(job_id);
        Ok(stitch_opt.map(|j| j.id))
    }

    async fn report_progress(&self, job_id: &str, pct: u8, stage: &str) -> CoreResult<()> {
        let ctx = self.get_context(job_id)?;
        match self
            .metadata
            .set_video_stage_progress(&ctx.job.video_id, pct, Some(stage))
            .await
        {
            Ok(()) => Ok(()),
            Err(CoreError::InvalidState { .. } | CoreError::NotFound(_)) => {
                Err(CoreError::InvalidState {
                    from: "terminal".into(),
                    to: "processing".into(),
                })
            }
            Err(err) => {
                warn!(
                    video_id = %ctx.job.video_id,
                    pct,
                    stage,
                    error = %err,
                    "failed to persist transcode progress"
                );
                Ok(())
            }
        }
    }

    async fn complete(&self, job_id: &str, report: &WorkerCompletionReport) -> CoreResult<()> {
        let ctx = self.get_context(job_id)?;
        let video_id = &ctx.job.video_id;
        let enc_mode = if report.encryption_mode.trim().is_empty() {
            "none"
        } else {
            report.encryption_mode.trim()
        };

        let commit_res: CoreResult<bool> = async {
            self.metadata
                .set_video_metadata(
                    video_id,
                    report.duration_secs,
                    report.source_width,
                    report.source_height,
                    report.has_dash,
                )
                .await?;
            self.metadata
                .set_video_encryption_mode(video_id, enc_mode)
                .await?;
            if let Some(ref sb_key) = report.storyboard_key {
                self.metadata
                    .set_storyboard_key(video_id, Some(sb_key))
                    .await?;
            }
            self.metadata
                .save_renditions(video_id, &report.renditions)
                .await?;
            let outbox_entry = build_webhook_outbox_entry(
                &self.config,
                WebhookEvent::ready(video_id, ctx.webhook_url.clone()),
            );
            self.metadata
                .transition_video_status_with_outbox(
                    video_id,
                    VideoStatus::Ready,
                    Some(100),
                    None,
                    outbox_entry.as_ref(),
                )
                .await?;
            Ok(outbox_entry.is_some())
        }
        .await;

        let has_outbox = match commit_res {
            Ok(has_outbox) => has_outbox,
            Err(err) => {
                if let Ok(video) = self.metadata.get_video(video_id).await {
                    if video.status == VideoStatus::Ready {
                        self.commit_already_ready(job_id).await?;
                        return Ok(());
                    }
                }
                return Err(err);
            }
        };

        if ctx.delete_raw_after_ready {
            if let Ok(job_storage) = match self
                .storage_resolver
                .resolve_for_tenant(&ctx.storage_location, ctx.tenant_id.as_deref())
            {
                Ok(s) => Ok(s),
                Err(_) => {
                    let _ = self.storage_resolver.sync_from_store().await;
                    self.storage_resolver
                        .resolve_for_tenant(&ctx.storage_location, ctx.tenant_id.as_deref())
                }
            } {
                if let Ok(raw_prefix) = StorageKeys::raw_prefix(video_id) {
                    if let Err(err) = job_storage.delete_prefix(&raw_prefix).await {
                        warn!(
                            job_id = %job_id,
                            video_id = %video_id,
                            error = %err,
                            "failed to delete raw prefix after video became ready"
                        );
                    }
                }
            }
        }

        if let Err(err) = self
            .queue
            .complete_fenced(
                job_id,
                &ctx.worker_id,
                Some(ctx.job.attempts.max(1)),
                Some(ctx.job.dispatch_generation.max(1)),
            )
            .await
        {
            warn!(
                job_id = %job_id,
                worker_id = %ctx.worker_id,
                error = %err,
                "failed to mark job complete after video became ready"
            );
        }

        if ctx.job.job_kind == "stitch" {
            if let Ok(job_storage) = self
                .storage_resolver
                .resolve_for_tenant(&ctx.storage_location, ctx.tenant_id.as_deref())
            {
                if let Ok(tmp_prefix) = StorageKeys::chunk_tmp_prefix(video_id) {
                    if let Err(err) = job_storage.delete_prefix(&tmp_prefix).await {
                        warn!(
                            job_id = %job_id,
                            video_id = %video_id,
                            error = %err,
                            "failed to clean up tmp_chunks prefix after stitch completion"
                        );
                    }
                }
            }
        }

        if has_outbox {
            self.dispatch_or_wake_outbox().await;
        }
        self.record_job_log(
            job_id,
            video_id,
            &ctx.worker_id,
            "INFO",
            "completed",
            "transcode pipeline completed cleanly",
        )
        .await;
        self.remove_context(job_id);
        Ok(())
    }

    async fn fail(&self, job_id: &str, err: &str, retryable: bool) -> CoreResult<()> {
        let ctx = self.get_context(job_id)?;
        let video_id = &ctx.job.video_id;

        if let Ok(video) = self.metadata.get_video(video_id).await {
            if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
                self.cleanup_published_artifacts(
                    &video.storage_location,
                    video.tenant_id.as_deref(),
                    video_id,
                )
                .await;
                self.cancel_job(job_id, "job cancelled or parent video deleted")
                    .await?;
                return Err(CoreError::Cancelled);
            }
        }

        let permanent = !retryable || ctx.job.attempts >= ctx.job.max_attempts;

        self.record_job_log(
            job_id,
            video_id,
            &ctx.worker_id,
            "ERROR",
            if permanent {
                "dead_letter"
            } else {
                "retry_scheduled"
            },
            format!(
                "pipeline attempt {}/{} failed: {err}",
                ctx.job.attempts, ctx.job.max_attempts
            ),
        )
        .await;

        if let Err(q_err) = self
            .queue
            .fail_with_options_fenced(
                job_id,
                &ctx.worker_id,
                err,
                self.worker.retry_after_secs,
                retryable,
                Some(ctx.job.attempts.max(1)),
                Some(ctx.job.dispatch_generation.max(1)),
            )
            .await
        {
            warn!(
                job_id = %job_id,
                worker_id = %ctx.worker_id,
                error = %q_err,
                "failed to record job failure in queue"
            );
        }

        if permanent {
            self.cleanup_published_artifacts(
                &ctx.storage_location,
                ctx.tenant_id.as_deref(),
                video_id,
            )
            .await;
            let outbox_entry = build_webhook_outbox_entry(
                &self.config,
                WebhookEvent::failed(video_id, err, ctx.webhook_url.clone()),
            );
            match self
                .metadata
                .transition_video_status_with_outbox(
                    video_id,
                    VideoStatus::Failed,
                    None,
                    Some(err),
                    outbox_entry.as_ref(),
                )
                .await
            {
                Ok(()) => {
                    if outbox_entry.is_some() {
                        self.dispatch_or_wake_outbox().await;
                    }
                }
                Err(CoreError::InvalidState { .. })
                    if self.is_video_deleted(video_id).await.unwrap_or(false) =>
                {
                    self.remove_context(job_id);
                    return Err(CoreError::Cancelled);
                }
                Err(meta_err) => {
                    warn!(
                        job_id = %job_id,
                        video_id = %video_id,
                        error = %meta_err,
                        "failed to transition exhausted video to failed status"
                    );
                }
            }
        } else if matches!(ctx.job.job_kind.as_str(), "full" | "split") {
            if let Ok(current) = self.metadata.get_video(video_id).await {
                if current.status == VideoStatus::Processing {
                    let _ = self
                        .metadata
                        .transition_video_status(video_id, VideoStatus::Queued, Some(0), None)
                        .await;
                }
            }
        }
        self.remove_context(job_id);
        Ok(())
    }

    async fn release_lease(
        &self,
        job_id: &str,
        _reason: &str,
        defer_after: Option<Duration>,
    ) -> CoreResult<()> {
        let ctx = self.get_context(job_id)?;
        let video_id = &ctx.job.video_id;

        if let Ok(video) = self.metadata.get_video(video_id).await {
            if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
                self.cleanup_published_artifacts(
                    &video.storage_location,
                    video.tenant_id.as_deref(),
                    video_id,
                )
                .await;
                self.cancel_job(job_id, "job cancelled or parent video deleted")
                    .await?;
                return Ok(());
            }
        }

        warn!(
            job_id = %job_id,
            video_id = %video_id,
            worker_id = %ctx.worker_id,
            defer_lease_secs = defer_after.map(|d| d.as_secs()),
            "releasing job lease cleanly back to pending queue"
        );
        if matches!(ctx.job.job_kind.as_str(), "full" | "split") {
            let _ = self
                .metadata
                .transition_video_status(video_id, VideoStatus::Queued, Some(0), None)
                .await;
        }
        let release_res = self
            .queue
            .release_lease_after_fenced(
                job_id,
                &ctx.worker_id,
                defer_after.unwrap_or(Duration::ZERO),
                Some(ctx.job.attempts.max(1)),
                Some(ctx.job.dispatch_generation.max(1)),
            )
            .await;
        if let Err(err) = release_res {
            warn!(
                job_id = %job_id,
                worker_id = %ctx.worker_id,
                error = %err,
                "failed releasing lease; fallback expiry reaper will recover"
            );
        }
        self.record_job_log(
            job_id,
            video_id,
            &ctx.worker_id,
            "WARN",
            "lease_released",
            "released job lease back to pending queue (shutdown or staging deferral)",
        )
        .await;
        self.remove_context(job_id);
        Ok(())
    }

    async fn cancel_job(&self, job_id: &str, _reason: &str) -> CoreResult<()> {
        let ctx = self.get_context(job_id)?;
        if let Ok(video) = self.metadata.get_video(&ctx.job.video_id).await {
            if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
                self.cleanup_published_artifacts(
                    &video.storage_location,
                    video.tenant_id.as_deref(),
                    &ctx.job.video_id,
                )
                .await;
            }
        }
        if let Err(err) = self
            .queue
            .complete_fenced(
                job_id,
                &ctx.worker_id,
                Some(ctx.job.attempts.max(1)),
                Some(ctx.job.dispatch_generation.max(1)),
            )
            .await
        {
            warn!(
                job_id = %job_id,
                worker_id = %ctx.worker_id,
                error = %err,
                "failed to complete cancelled job"
            );
        }
        self.record_job_log(
            job_id,
            &ctx.job.video_id,
            &ctx.worker_id,
            "WARN",
            "cancelled",
            "job cancelled or parent video deleted",
        )
        .await;
        self.remove_context(job_id);
        Ok(())
    }

    async fn cleanup_partial_uploads(
        &self,
        job_id: &str,
        manifest: &WorkerJobManifest,
        cmaf_only: bool,
    ) -> CoreResult<()> {
        // When `cmaf_only` is true (`attempt > 1` pre-upload cleanup), clear only the CMAF prefix;
        // on failure/deletion cleanup, clear all published artifact prefixes unless video is Ready.
        let (ctx_loc, ctx_tenant) = self
            .get_context(job_id)
            .map(|c| (c.storage_location, c.tenant_id))
            .unwrap_or_else(|_| {
                (
                    manifest.storage_location.clone(),
                    manifest.tenant_id.clone(),
                )
            });
        if let Ok(video) = self.metadata.get_video(&manifest.video_id).await {
            if video.status == VideoStatus::Ready {
                return Ok(());
            }
            if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
                self.cleanup_published_artifacts(
                    &ctx_loc,
                    video.tenant_id.as_deref().or(ctx_tenant.as_deref()),
                    &manifest.video_id,
                )
                .await;
                return Ok(());
            }
        }

        match manifest.parsed_job_kind() {
            Ok(DistributedJobKind::Chunk) => {
                if !cmaf_only {
                    if let (Some(chunk_idx), Ok(storage)) = (
                        manifest.chunk_index,
                        self.resolve_storage_for_video(&ctx_loc, ctx_tenant.as_deref())
                            .await,
                    ) {
                        if let Ok(chunk_out_prefix) = StorageKeys::chunk_intermediate(
                            &manifest.video_id,
                            &format!("out_{chunk_idx:04}"),
                        ) {
                            let _ = storage.delete_prefix(&format!("{chunk_out_prefix}/")).await;
                        }
                    }
                }
            }
            Ok(DistributedJobKind::Stitch) => {
                if let Ok(storage) = self
                    .resolve_storage_for_video(&ctx_loc, ctx_tenant.as_deref())
                    .await
                {
                    if let Ok(cmaf_prefix) = StorageKeys::cmaf_prefix(&manifest.video_id) {
                        if let Err(err) = storage.delete_prefix(&cmaf_prefix).await {
                            warn!(
                                video_id = %manifest.video_id,
                                error = %err,
                                "failed to clean up cmaf prefix on stitch cleanup"
                            );
                        }
                    }
                }
            }
            Ok(DistributedJobKind::Full | DistributedJobKind::Split) | Err(_) => {
                if cmaf_only {
                    match self
                        .resolve_storage_for_video(&ctx_loc, ctx_tenant.as_deref())
                        .await
                    {
                        Ok(storage) => {
                            if let Ok(cmaf_prefix) = StorageKeys::cmaf_prefix(&manifest.video_id) {
                                if let Err(err) = storage.delete_prefix(&cmaf_prefix).await {
                                    warn!(
                                        video_id = %manifest.video_id,
                                        error = %err,
                                        "failed to clean up cmaf prefix before retry upload"
                                    );
                                }
                            }
                        }
                        Err(err) => {
                            warn!(
                                video_id = %manifest.video_id,
                                storage_location = %ctx_loc,
                                error = %err,
                                "failed to resolve storage backend for cmaf pre-upload cleanup"
                            );
                        }
                    }
                } else {
                    self.cleanup_published_artifacts(
                        &ctx_loc,
                        ctx_tenant.as_deref(),
                        &manifest.video_id,
                    )
                    .await;
                }
            }
        }
        Ok(())
    }

    async fn record_stage_timing(
        &self,
        job_id: &str,
        stage: &str,
        elapsed_ms: u64,
    ) -> CoreResult<()> {
        let ctx = self.get_context(job_id)?;
        if let Err(err) = self
            .metadata
            .record_video_stage_timing(&ctx.job.video_id, stage, elapsed_ms, Utc::now())
            .await
        {
            debug!(
                video_id = %ctx.job.video_id,
                stage,
                error = %err,
                "failed persisting video stage timing"
            );
        }
        Ok(())
    }

    async fn check_video_active(&self, job_id: &str) -> CoreResult<WorkerActiveState> {
        let ctx = self.get_context(job_id)?;
        let video = self.metadata.get_video(&ctx.job.video_id).await?;
        match video.status {
            VideoStatus::Deleting | VideoStatus::Deleted => Ok(WorkerActiveState::Cancelled),
            VideoStatus::Ready => Ok(WorkerActiveState::AlreadyReady),
            _ => Ok(WorkerActiveState::Active),
        }
    }

    async fn commit_already_ready(&self, job_id: &str) -> CoreResult<()> {
        let ctx = self.get_context(job_id)?;
        info!(
            job_id = %job_id,
            video_id = %ctx.job.video_id,
            "video already ready; completing duplicate job idempotently"
        );
        if let Err(err) = self
            .queue
            .complete_fenced(
                job_id,
                &ctx.worker_id,
                Some(ctx.job.attempts.max(1)),
                Some(ctx.job.dispatch_generation.max(1)),
            )
            .await
        {
            warn!(
                job_id = %job_id,
                worker_id = %ctx.worker_id,
                error = %err,
                "failed to mark duplicate job complete for ready video"
            );
        }
        self.remove_context(job_id);
        Ok(())
    }
}

fn resolve_source_key(job: &TranscodeJob, video: &VideoAsset) -> CoreResult<String> {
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
        .and_then(|s| Path::new(s).extension().and_then(|e| e.to_str()))
        .or_else(|| {
            original_filename.and_then(|s| Path::new(s).extension().and_then(|e| e.to_str()))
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

#[cfg(test)]
mod tests {
    use std::ops::RangeInclusive;
    use std::sync::atomic::AtomicBool;

    use bytes::Bytes;
    use futures_util::stream;
    use stream_core::{
        ByteStream, DefaultStorageResolver, NoopMetricsRecorder, NoopWebhookNotifier, ObjectMeta,
        UploadHandle, UploadSession,
    };
    use stream_metadata::SqliteMetadataStore;
    use stream_queue::SqliteJobQueue;

    use super::*;

    #[derive(Default)]
    struct RecordingStorage {
        deleted_prefixes: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl StorageBackend for RecordingStorage {
        async fn put_stream(&self, _key: &str, _reader: BoxAsyncRead) -> CoreResult<u64> {
            Ok(0)
        }
        async fn put_bytes(&self, _key: &str, _bytes: Bytes) -> CoreResult<()> {
            Ok(())
        }
        async fn open_read(
            &self,
            _key: &str,
            _range: Option<RangeInclusive<u64>>,
        ) -> CoreResult<ByteStream> {
            Ok(Box::pin(stream::empty()))
        }
        async fn stat(&self, _key: &str) -> CoreResult<ObjectMeta> {
            Err(CoreError::NotFound("unused".into()))
        }
        async fn delete_prefix(&self, prefix: &str) -> CoreResult<()> {
            self.deleted_prefixes
                .lock()
                .unwrap()
                .push(prefix.to_string());
            Ok(())
        }
        async fn init_upload(&self, _id: &str, _target_key: &str) -> CoreResult<UploadHandle> {
            Err(CoreError::Storage("unused".into()))
        }
        async fn append_upload_chunk(
            &self,
            _handle: &UploadHandle,
            _offset: u64,
            _reader: BoxAsyncRead,
        ) -> CoreResult<u64> {
            Ok(0)
        }
        async fn copy_object(&self, _src_key: &str, _dst_key: &str) -> CoreResult<()> {
            Ok(())
        }
        async fn finalize_upload(
            &self,
            _handle: &UploadHandle,
            _target_key: &str,
        ) -> CoreResult<()> {
            Ok(())
        }
        async fn abort_upload(&self, _handle: &UploadHandle) -> CoreResult<()> {
            Ok(())
        }
        fn public_url(&self, _key: &str) -> Option<String> {
            None
        }
    }

    async fn setup_direct_sql_client() -> (
        DirectSqlWorkerClient,
        Arc<SqliteMetadataStore>,
        Arc<SqliteJobQueue>,
        Arc<RecordingStorage>,
    ) {
        let meta = Arc::new(
            SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
                .await
                .unwrap(),
        );
        let queue = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
        let storage = Arc::new(RecordingStorage::default());
        let resolver: Arc<dyn StorageResolver> = Arc::new(DefaultStorageResolver::new(
            Arc::clone(&storage) as Arc<dyn StorageBackend>,
            "local",
        ));
        let outbox = OutboxDispatcher::new(
            Arc::clone(&meta) as Arc<dyn MetadataStore>,
            Arc::new(NoopWebhookNotifier),
        )
        .with_metrics(Arc::new(NoopMetricsRecorder));
        let mut cfg = AppConfig::default();
        cfg.transcoder.encryption_mode = "none".into();
        let client = DirectSqlWorkerClient::new(
            Arc::clone(&meta) as Arc<dyn MetadataStore>,
            Arc::clone(&queue) as Arc<dyn JobQueue>,
            resolver,
            None,
            outbox,
            cfg,
            WorkerConfig::default(),
            Arc::new(AtomicBool::new(false)),
        );
        (client, meta, queue, storage)
    }

    async fn seed_queued_video_and_job(
        meta: &SqliteMetadataStore,
        queue: &SqliteJobQueue,
        video_id: &str,
    ) -> String {
        let now = Utc::now();
        let video = VideoAsset::new_vod(video_id, None, Some("clip.mp4".into()), None);
        let upload = UploadSession {
            id: format!("up_{video_id}"),
            video_id: video_id.to_string(),
            target_key: StorageKeys::raw_source(video_id, "mp4").unwrap(),
            storage_upload_id: None,
            total_bytes: 128,
            received_bytes: 128,
            completed: true,
            created_at: now,
            updated_at: now,
        };
        meta.create_video(&video, &upload).await.unwrap();
        meta.transition_video_status(video_id, VideoStatus::Queued, None, None)
            .await
            .unwrap();
        queue.enqueue(video_id, 2).await.unwrap()
    }

    #[tokio::test]
    async fn direct_sql_worker_client_evicts_job_context_across_terminal_lifecycles() {
        let (client, meta, queue, storage) = setup_direct_sql_client().await;
        let cap = WorkerCapabilities {
            worker_id: "w-evict".into(),
            ..Default::default()
        };

        // 1) claim_next -> complete evicts context and leaves gop_size = 0 when no runtime policy exists
        let job_ok = seed_queued_video_and_job(&meta, &queue, "vid_evict_complete").await;
        let manifest_ok = client.claim_next(&cap).await.unwrap().unwrap();
        assert_eq!(manifest_ok.job_id, job_ok);
        assert_eq!(manifest_ok.transcode.gop_size, 0);
        assert_eq!(client.active_job_context_count(), 1);

        client
            .complete(
                &job_ok,
                &WorkerCompletionReport {
                    duration_secs: 10.0,
                    source_width: 1280,
                    source_height: 720,
                    has_dash: false,
                    encryption_mode: "none".into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(client.active_job_context_count(), 0);
        assert!(client.jobs.lock().unwrap().is_empty());

        // 2) claim_next -> fail evicts context
        let job_fail = seed_queued_video_and_job(&meta, &queue, "vid_evict_fail").await;
        let manifest_fail = client.claim_next(&cap).await.unwrap().unwrap();
        assert_eq!(manifest_fail.job_id, job_fail);
        assert_eq!(client.active_job_context_count(), 1);
        client.fail(&job_fail, "boom", true).await.unwrap();
        assert_eq!(client.active_job_context_count(), 0);

        // 3) claim_next -> release_lease evicts context
        let job_rel = seed_queued_video_and_job(&meta, &queue, "vid_evict_rel").await;
        let _ = client.claim_next(&cap).await.unwrap().unwrap();
        assert_eq!(client.active_job_context_count(), 1);
        client
            .release_lease(&job_rel, "shutdown", None)
            .await
            .unwrap();
        assert_eq!(client.active_job_context_count(), 0);

        // 4) claim_by_id -> cancel_job evicts context
        let _ = client.claim_by_id(&job_rel, &cap).await.unwrap().unwrap();
        assert_eq!(client.active_job_context_count(), 1);
        client.cancel_job(&job_rel, "cancelled").await.unwrap();
        assert_eq!(client.active_job_context_count(), 0);

        // 5) cleanup_partial_uploads(cmaf_only = true) removes only CMAF prefix
        let job_retry = seed_queued_video_and_job(&meta, &queue, "vid_cmaf_only").await;
        let manifest_retry = client.claim_by_id(&job_retry, &cap).await.unwrap().unwrap();
        client
            .cleanup_partial_uploads(&job_retry, &manifest_retry, true)
            .await
            .unwrap();
        {
            let deleted = storage.deleted_prefixes.lock().unwrap();
            assert_eq!(
                deleted.as_slice(),
                &[StorageKeys::cmaf_prefix("vid_cmaf_only").unwrap()]
            );
        }
        client.cancel_job(&job_retry, "done").await.unwrap();
        assert_eq!(client.active_job_context_count(), 0);
    }
}
