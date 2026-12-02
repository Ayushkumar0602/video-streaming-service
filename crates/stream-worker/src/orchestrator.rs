//! Worker pipeline orchestration with lease heartbeats, active cancellation, and RAII cleanup.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures_util::StreamExt;
use stream_core::{
    new_id, resolve_effective_packaging_layout, AbrProfile, AppConfig, BoxAsyncRead,
    ClusterControlBus, ClusterEvent, CoreError, CoreResult, EncryptionKeyProvider, EncryptionSpec,
    HeartbeatOutcome, JobQueue, MediaInspector, MediaProbe, MetadataStore, MetricsRecorder,
    PackageArtifacts, PackageRequest, Packager, ProgressSink, StagingDiskProbe, StorageBackend,
    StorageKeys, StorageResolver, TranscodeArtifacts, TranscodeEngine, TranscodeJob,
    TranscodeRequest, TranscoderConfig, UploadHandle, VideoStatus, WebhookEvent, WebhookNotifier,
    WebhookOutboxEntry, WebhookOutboxStatus,
};
use stream_media::AbrLadderPlanner;
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, Semaphore};
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tokio_util::io::StreamReader;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::disk::{cleanup_stale_staging_dirs, OsStagingDiskProbe};
use crate::{CancellationRegistry, OutboxDispatcher, DEFAULT_OUTBOX_MAX_ATTEMPTS};

const DEFAULT_LEASE_SECS: i64 = 60;
const DEFAULT_POLL_INTERVAL_MS: u64 = 500;
const MAX_IDLE_BACKOFF_MS: u64 = 4000;
const MAX_CONCURRENT_ARTIFACT_UPLOADS: usize = 8;
const DEFAULT_RETRY_AFTER_SECS: i64 = 10;
const DEFAULT_PROGRESS_STEP_PCT: u8 = 5;
const DEFAULT_EXPIRED_UPLOAD_SWEEP_INTERVAL_SECS: u64 = 300;
const DEFAULT_EXPIRED_UPLOAD_BATCH_LIMIT: u32 = 50;

/// Runtime tuning parameters for [`PipelineOrchestrator`] lease renewal, polling, and retries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerConfig {
    /// Fallback worker identifier used when [`PipelineOrchestrator::process_job`] is invoked
    /// on a job whose `claimed_by` is `None`.
    pub worker_id: String,
    /// Duration in seconds for claimed job leases.
    pub lease_secs: i64,
    /// Optional explicit heartbeat cadence; defaults to `(lease_secs / 3).max(1)` seconds.
    pub heartbeat_interval: Option<Duration>,
    /// Delay between idle queue polls when no pending jobs are available.
    pub poll_interval: Duration,
    /// Delay in seconds before a failed retryable job is eligible for re-claim.
    pub retry_after_secs: i64,
    /// Minimum progress percentage delta before persisting a `Processing` update.
    pub progress_step_pct: u8,
    /// Optional explicit drain timeout on shutdown before releasing active leases back to pending.
    pub shutdown_drain_timeout: Option<Duration>,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            worker_id: "worker-default".to_string(),
            lease_secs: DEFAULT_LEASE_SECS,
            heartbeat_interval: None,
            poll_interval: Duration::from_millis(DEFAULT_POLL_INTERVAL_MS),
            retry_after_secs: DEFAULT_RETRY_AFTER_SECS,
            progress_step_pct: DEFAULT_PROGRESS_STEP_PCT,
            shutdown_drain_timeout: None,
        }
    }
}

impl WorkerConfig {
    fn effective_lease_secs(&self) -> i64 {
        self.lease_secs.max(1)
    }

    fn effective_heartbeat_interval(&self) -> Duration {
        self.heartbeat_interval.unwrap_or_else(|| {
            let secs = (self.effective_lease_secs() / 3).max(1) as u64;
            Duration::from_secs(secs)
        })
    }
}

/// Port dependencies injected into [`PipelineOrchestrator`].
#[derive(Clone)]
pub struct OrchestratorDeps {
    pub storage: Arc<dyn StorageBackend>,
    pub storage_resolver: Arc<dyn StorageResolver>,
    pub metadata: Arc<dyn MetadataStore>,
    pub queue: Arc<dyn JobQueue>,
    pub inspector: Arc<dyn MediaInspector>,
    pub transcoder: Arc<dyn TranscodeEngine>,
    pub packager: Arc<dyn Packager>,
    pub webhook: Arc<dyn WebhookNotifier>,
    pub cancellation: Arc<CancellationRegistry>,
    pub metrics: Arc<dyn MetricsRecorder>,
}

/// Coordinates end-to-end transcode job execution, lease heartbeats, cancellation, and storage cleanup.
#[derive(Clone)]
pub struct PipelineOrchestrator {
    deps: OrchestratorDeps,
    config: AppConfig,
    worker: WorkerConfig,
    outbox: OutboxDispatcher,
    worker_loop_active: Arc<AtomicBool>,
    disk_probe: Arc<dyn StagingDiskProbe>,
    control_bus: Option<Arc<dyn ClusterControlBus>>,
    encryption_provider: Option<Arc<dyn EncryptionKeyProvider>>,
}

impl PipelineOrchestrator {
    /// Creates a [`PipelineOrchestrator`] with default [`WorkerConfig`].
    pub fn new(deps: OrchestratorDeps, config: AppConfig) -> Self {
        Self::with_worker_config(deps, config, WorkerConfig::default())
    }

    /// Creates a [`PipelineOrchestrator`] with custom [`WorkerConfig`].
    pub fn with_worker_config(
        deps: OrchestratorDeps,
        config: AppConfig,
        worker: WorkerConfig,
    ) -> Self {
        let outbox = OutboxDispatcher::new(Arc::clone(&deps.metadata), Arc::clone(&deps.webhook))
            .with_metrics(Arc::clone(&deps.metrics));
        Self {
            deps,
            config,
            worker,
            outbox,
            worker_loop_active: Arc::new(AtomicBool::new(false)),
            disk_probe: Arc::new(OsStagingDiskProbe),
            control_bus: None,
            encryption_provider: None,
        }
    }

    /// Injects a custom [`StagingDiskProbe`] (useful for deterministic low-disk tests).
    pub fn with_disk_probe(mut self, disk_probe: Arc<dyn StagingDiskProbe>) -> Self {
        self.disk_probe = disk_probe;
        self
    }

    /// Attaches a [`ClusterControlBus`] so peer worker pods receive instant cancellations and
    /// storage profile updates.
    pub fn with_control_bus(mut self, control_bus: Arc<dyn ClusterControlBus>) -> Self {
        self.control_bus = Some(control_bus);
        self
    }

    /// Attaches an [`EncryptionKeyProvider`] used when `transcoder.encryption_mode` is enabled.
    pub fn with_encryption_provider(mut self, provider: Arc<dyn EncryptionKeyProvider>) -> Self {
        self.encryption_provider = Some(provider);
        self
    }

    async fn run_claimed_once_with_shutdown(
        &self,
        job: TranscodeJob,
        worker_id: &str,
        shutdown: CancellationToken,
    ) -> CoreResult<String> {
        let job_id = job.id.clone();
        self.process_job_with_worker_and_shutdown(job, worker_id.to_string(), shutdown)
            .await?;
        let _ = self.outbox.dispatch_due_once().await;
        Ok(job_id)
    }

    /// Claims and executes a single job by `job_id` (`ServerMode::WorkerOnce`).
    ///
    /// Returns `Ok(true)` if the job was claimed and processed, or `Ok(false)` idempotently if
    /// another worker has already completed or currently holds the lease on `job_id`.
    pub async fn execute_single_job(&self, worker_id: &str, job_id: &str) -> CoreResult<bool> {
        self.execute_single_job_with_shutdown(worker_id, job_id, CancellationToken::new())
            .await
    }

    /// Claims and executes a single job by `job_id`, honoring `shutdown` cancellation for clean
    /// lease release (`ServerMode::WorkerOnce` / `ServerMode::WorkerHttp`).
    pub async fn execute_single_job_with_shutdown(
        &self,
        worker_id: &str,
        job_id: &str,
        shutdown: CancellationToken,
    ) -> CoreResult<bool> {
        let lease_secs = self.worker.effective_lease_secs();
        let Some(job) = self
            .deps
            .queue
            .claim_job_by_id(job_id, worker_id, lease_secs)
            .await?
        else {
            info!(job_id = %job_id, worker_id = %worker_id, "job already claimed or finished; worker-once exiting idempotently");
            return Ok(false);
        };
        let _ = self
            .run_claimed_once_with_shutdown(job, worker_id, shutdown)
            .await?;
        Ok(true)
    }

    /// Atomically claims and executes the next pending job from the queue (`ServerMode::WorkerOnce --claim-next`).
    ///
    /// Returns `Ok(Some(job_id))` if a job was claimed and processed, or `Ok(None)` idempotently
    /// when the queue has no ready jobs.
    pub async fn execute_next_job(&self, worker_id: &str) -> CoreResult<Option<String>> {
        self.execute_next_job_with_shutdown(worker_id, CancellationToken::new())
            .await
    }

    /// Atomically claims and executes the next pending job, honoring `shutdown` cancellation.
    pub async fn execute_next_job_with_shutdown(
        &self,
        worker_id: &str,
        shutdown: CancellationToken,
    ) -> CoreResult<Option<String>> {
        let lease_secs = self.worker.effective_lease_secs();
        let Some(job) = self.deps.queue.claim_next(worker_id, lease_secs).await? else {
            info!(worker_id = %worker_id, "no pending job available; worker-once --claim-next exiting idempotently");
            return Ok(None);
        };
        let job_id = self
            .run_claimed_once_with_shutdown(job, worker_id, shutdown)
            .await?;
        Ok(Some(job_id))
    }

    /// Returns the shared [`OutboxDispatcher`].
    pub fn outbox_dispatcher(&self) -> &OutboxDispatcher {
        &self.outbox
    }

    async fn dispatch_or_wake_outbox(&self) {
        if self.worker_loop_active.load(Ordering::Acquire) {
            self.outbox.notify_wake();
        } else if let Err(err) = self.outbox.dispatch_due_once().await {
            warn!(error = %err, "failed to dispatch webhook outbox batch");
        }
    }

    /// Returns the shared [`CancellationRegistry`].
    pub fn cancellation(&self) -> &Arc<CancellationRegistry> {
        &self.deps.cancellation
    }

    /// Returns the application configuration.
    pub fn config(&self) -> &AppConfig {
        &self.config
    }

    /// Returns the worker runtime configuration.
    pub fn worker_config(&self) -> &WorkerConfig {
        &self.worker
    }

    /// Executes a single claimed [`TranscodeJob`] through staging, probing, transcoding,
    /// CMAF packaging, upload, metadata commit, and best-effort webhook notification.
    pub async fn process_job(&self, job: TranscodeJob) -> CoreResult<()> {
        let worker_id = job
            .claimed_by
            .clone()
            .filter(|id| !id.trim().is_empty())
            .unwrap_or_else(|| self.worker.worker_id.clone());
        self.process_job_with_worker(job, worker_id).await
    }

    /// Reaps incomplete upload sessions older than runtime `retention.upload_retention_secs`
    /// (falling back to `server.upload_expiry_secs`), aborts staged storage uploads, deletes orphan
    /// prefixes safely excluding active sessions, and marks expired videos failed.
    pub async fn cleanup_expired_uploads(&self) -> CoreResult<u64> {
        let retention_secs = match self.deps.metadata.get_runtime_policy().await {
            Ok(Some(policy)) => policy.retention.upload_retention_secs.max(60),
            _ => self.config.server.upload_expiry_secs,
        };
        let expiry_secs = i64::try_from(retention_secs).unwrap_or(i64::MAX);
        let now_ts = chrono::Utc::now();
        let cutoff = now_ts - chrono::Duration::seconds(expiry_secs);
        let expired = self
            .deps
            .metadata
            .find_expired_uploads(cutoff, DEFAULT_EXPIRED_UPLOAD_BATCH_LIMIT)
            .await?;

        let mut cleaned: u64 = 0;
        for session in expired {
            let reaper_token = new_id();
            match self
                .deps
                .metadata
                .acquire_upload_writer(&session.id, session.received_bytes, &reaper_token, 60)
                .await
            {
                Ok(()) => {}
                Err(CoreError::Conflict(_) | CoreError::NotFound(_)) => continue,
                Err(err) => {
                    warn!(
                        upload_id = %session.id,
                        video_id = %session.video_id,
                        error = %err,
                        "failed to lock expired upload session for reaping"
                    );
                    continue;
                }
            }

            let video = match self.deps.metadata.get_video(&session.video_id).await {
                Ok(v) => v,
                Err(CoreError::NotFound(_)) => {
                    let _ = self
                        .deps
                        .metadata
                        .release_upload_writer(&session.id, &reaper_token)
                        .await;
                    continue;
                }
                Err(err) => {
                    warn!(
                        upload_id = %session.id,
                        video_id = %session.video_id,
                        error = %err,
                        "failed to load video for expired upload session"
                    );
                    let _ = self
                        .deps
                        .metadata
                        .release_upload_writer(&session.id, &reaper_token)
                        .await;
                    continue;
                }
            };

            if video.status != VideoStatus::Uploading {
                let _ = self
                    .deps
                    .metadata
                    .release_upload_writer(&session.id, &reaper_token)
                    .await;
                continue;
            }

            let storage = match self
                .deps
                .storage_resolver
                .resolve_for_tenant(&video.storage_location, video.tenant_id.as_deref())
            {
                Ok(storage) => storage,
                Err(err) => {
                    warn!(
                        upload_id = %session.id,
                        video_id = %session.video_id,
                        storage_location = %video.storage_location,
                        error = %err,
                        "failed to resolve storage backend for expired upload cleanup"
                    );
                    let _ = self
                        .deps
                        .metadata
                        .release_upload_writer(&session.id, &reaper_token)
                        .await;
                    continue;
                }
            };

            // Clean storage BEFORE closing the upload session / marking Failed so any transient
            // storage deletion error leaves the session eligible for retry on the next sweep.
            let handle = UploadHandle {
                upload_id: session.id.clone(),
                target_key: session.target_key.clone(),
                backend_upload_id: session.storage_upload_id.clone(),
            };
            let mut storage_ok = true;
            if let Ok(Some(meta)) = self
                .deps
                .metadata
                .get_upload_resumption_meta(&session.id)
                .await
            {
                if let Some(ref mp_id) = meta.multipart_upload_id {
                    if let Err(err) = storage
                        .abort_multipart_upload_by_key(&session.target_key, mp_id)
                        .await
                    {
                        if !matches!(err, CoreError::NotFound(_)) {
                            warn!(
                                upload_id = %session.id,
                                multipart_upload_id = %mp_id,
                                error = %err,
                                "failed to abort expired multipart upload; will retry on next sweep"
                            );
                            storage_ok = false;
                        }
                    }
                }
            }
            if storage_ok {
                if let Err(err) = storage.abort_upload(&handle).await {
                    if !matches!(err, CoreError::NotFound(_)) {
                        warn!(
                            upload_id = %session.id,
                            video_id = %session.video_id,
                            error = %err,
                            "failed to abort expired upload storage handle; will retry on next sweep"
                        );
                        storage_ok = false;
                    }
                }
            }
            if storage_ok {
                if let Ok(upload_prefix) = StorageKeys::upload_prefix(&session.id) {
                    if let Err(err) = storage.delete_prefix(&upload_prefix).await {
                        if !matches!(err, CoreError::NotFound(_)) {
                            warn!(
                                upload_id = %session.id,
                                prefix = %upload_prefix,
                                error = %err,
                                "failed to delete expired upload staging prefix; will retry on next sweep"
                            );
                            storage_ok = false;
                        }
                    }
                }
            }
            if storage_ok {
                if let Ok(video_root) = StorageKeys::video_root(&session.video_id) {
                    if let Err(err) = storage.delete_prefix(&video_root).await {
                        if !matches!(err, CoreError::NotFound(_)) {
                            warn!(
                                video_id = %session.video_id,
                                prefix = %video_root,
                                error = %err,
                                "failed to delete expired upload video root prefix; will retry on next sweep"
                            );
                            storage_ok = false;
                        }
                    }
                }
            }

            if !storage_ok {
                let _ = self
                    .deps
                    .metadata
                    .release_upload_writer(&session.id, &reaper_token)
                    .await;
                continue;
            }

            match self
                .deps
                .metadata
                .mark_upload_expired(&session.id, &reaper_token)
                .await
            {
                Ok(()) => {
                    cleaned += 1;
                    self.deps.metrics.record_expired_upload_reaped();
                    info!(
                        upload_id = %session.id,
                        video_id = %session.video_id,
                        "reaped expired incomplete upload"
                    );
                }
                Err(
                    CoreError::InvalidState { .. }
                    | CoreError::NotFound(_)
                    | CoreError::Conflict(_),
                ) => {
                    let _ = self
                        .deps
                        .metadata
                        .release_upload_writer(&session.id, &reaper_token)
                        .await;
                }
                Err(err) => {
                    warn!(
                        upload_id = %session.id,
                        video_id = %session.video_id,
                        error = %err,
                        "failed to mark expired upload session failed"
                    );
                    let _ = self
                        .deps
                        .metadata
                        .release_upload_writer(&session.id, &reaper_token)
                        .await;
                }
            }
        }

        if cleaned > 0 {
            self.dispatch_or_wake_outbox().await;
        }

        // Sweep un-tracked orphan staged objects/prefixes older than upload retention, excluding active uploads.
        let stale_secs = match self.deps.metadata.get_runtime_policy().await {
            Ok(Some(policy)) => policy.retention.upload_retention_secs.max(60),
            _ => self.config.server.upload_expiry_secs.max(60),
        };
        const ACTIVE_UPLOAD_GUARD_LIMIT: u32 = 10_000;
        let active_cutoff = chrono::Utc::now()
            - chrono::Duration::seconds(i64::try_from(stale_secs).unwrap_or(i64::MAX));
        match self
            .deps
            .metadata
            .list_active_upload_ids(active_cutoff, chrono::Utc::now(), ACTIVE_UPLOAD_GUARD_LIMIT)
            .await
        {
            Ok(active_ids) if active_ids.len() < ACTIVE_UPLOAD_GUARD_LIMIT as usize => {
                let protected_prefixes: Vec<String> = active_ids
                    .iter()
                    .filter_map(|id| StorageKeys::upload_prefix(id).ok())
                    .collect();
                for target in self.deps.storage_resolver.status().available_targets {
                    if let Ok(storage) = self.deps.storage_resolver.resolve_internal(&target) {
                        if let Ok(extra) = storage
                            .cleanup_stale_staging_excluding(stale_secs, &protected_prefixes)
                            .await
                        {
                            cleaned = cleaned.saturating_add(extra);
                        }
                    }
                }
            }
            Ok(_) => {
                warn!(
                    "active upload guard saturated (>= 10000); skipping stale upload prefix sweep"
                );
            }
            Err(err) => {
                warn!(error = %err, "failed listing active uploads; skipping stale upload prefix sweep");
            }
        }

        Ok(cleaned)
    }

    async fn run_deletion_sweep(&self, worker_id: &str) {
        let (batch_size, max_retries) = match self.deps.metadata.get_runtime_policy().await {
            Ok(Some(policy)) => (
                policy.retention.deletion_batch_size.clamp(1, 5_000),
                policy.retention.deletion_max_retries.max(1),
            ),
            _ => (16usize, 12u32),
        };
        let deletion_svc = crate::deletion::VideoDeletionSubService::new(
            Arc::clone(&self.deps.metadata),
            Arc::clone(&self.deps.storage_resolver),
            Arc::clone(&self.deps.metrics),
        )
        .with_max_retries(max_retries);
        if let Err(err) = deletion_svc.drain_due_jobs(batch_size).await {
            warn!(worker_id = %worker_id, error = %err, "video deletion outbox sweep failed");
        }
    }

    fn staging_disk_has_headroom(&self) -> bool {
        let min_free = self.config.transcoder.min_free_staging_bytes;
        if min_free == 0 {
            self.deps.metrics.record_worker_staging_pressure(false);
            return true;
        }
        let path = Path::new(&self.config.transcoder.raw_staging_dir);
        match self.disk_probe.free_bytes(path) {
            Ok(free) if free >= min_free => {
                self.deps.metrics.record_worker_staging_pressure(false);
                true
            }
            Ok(free) => {
                warn!(
                    free_bytes = free,
                    min_free_staging_bytes = min_free,
                    staging_dir = %self.config.transcoder.raw_staging_dir,
                    "worker staging disk below watermark; skipping job claim"
                );
                self.deps.metrics.record_worker_staging_pressure(true);
                self.deps.metrics.record_worker_disk_deferral();
                false
            }
            Err(err) => {
                warn!(
                    error = %err,
                    staging_dir = %self.config.transcoder.raw_staging_dir,
                    "failed probing staging free disk space; pausing job claim safely"
                );
                false
            }
        }
    }

    /// Polls `JobQueue::claim_next` up to `max_concurrent_jobs` concurrently until `shutdown`
    /// is cancelled, then drains all active job tasks gracefully before returning.
    pub async fn run_worker_loop(&self, worker_id: String, shutdown: CancellationToken) {
        struct LoopActiveGuard(Arc<AtomicBool>);
        impl Drop for LoopActiveGuard {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        self.worker_loop_active.store(true, Ordering::Release);
        let _loop_guard = LoopActiveGuard(Arc::clone(&self.worker_loop_active));

        let outbox_shutdown = CancellationToken::new();
        let outbox_task = tokio::spawn({
            let outbox = self.outbox.clone();
            let token = outbox_shutdown.clone();
            async move { outbox.run_loop(token).await }
        });

        let lease_secs = self.worker.effective_lease_secs();
        let stale_dirs = cleanup_stale_staging_dirs(
            Path::new(&self.config.transcoder.raw_staging_dir),
            Duration::from_secs(lease_secs.max(60) as u64),
        )
        .await;
        if stale_dirs > 0 {
            info!(
                worker_id = %worker_id,
                removed = stale_dirs,
                "swept orphan staging directories from prior worker crash"
            );
        }

        let bus_task = self.control_bus.as_ref().map(|bus| {
            let mut rx = bus.subscribe();
            let cancel_reg = Arc::clone(&self.deps.cancellation);
            let resolver = Arc::clone(&self.deps.storage_resolver);
            let token = shutdown.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = token.cancelled() => break,
                        res = rx.recv() => match res {
                            Ok(ClusterEvent::VideoCancelled { video_id }) => {
                                cancel_reg.cancel(&video_id);
                            }
                            Ok(ClusterEvent::StorageProfileChanged { .. }) => {
                                let _ = resolver.sync_from_store().await;
                            }
                            Ok(ClusterEvent::RuntimePolicyChanged { .. })
                            | Ok(ClusterEvent::AuthPolicyChanged { .. })
                            | Ok(ClusterEvent::ApiKeyRevoked { .. }) => {}
                            Ok(ClusterEvent::VideoInvalidated { .. }) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                let _ = resolver.sync_from_store().await;
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            })
        });

        let max_concurrent = self.config.transcoder.max_concurrent_jobs.max(1);
        let semaphore = Arc::new(Semaphore::new(max_concurrent));
        let mut tasks = JoinSet::new();
        let sweep_interval = Duration::from_secs(DEFAULT_EXPIRED_UPLOAD_SWEEP_INTERVAL_SECS);
        let sync_interval = Duration::from_secs(30);
        let mut next_reap_at = tokio::time::Instant::now() + sweep_interval;
        let mut next_sync_at = tokio::time::Instant::now() + sync_interval;
        let base_backoff = self.worker.poll_interval;
        let max_backoff = Duration::from_millis(MAX_IDLE_BACKOFF_MS).max(base_backoff);
        let mut idle_backoff = base_backoff;
        let mut idle_attempt: u64 = 0;

        let force_abort = CancellationToken::new();

        if !shutdown.is_cancelled() {
            self.run_deletion_sweep(&worker_id).await;
        }

        loop {
            while let Some(res) = tasks.try_join_next() {
                log_spawned_job_exit(res);
            }

            let now = tokio::time::Instant::now();
            if now >= next_sync_at {
                next_sync_at = now + sync_interval;
                let _ = self.deps.storage_resolver.sync_from_store().await;
            }
            if now >= next_reap_at {
                next_reap_at = now + sweep_interval;
                if let Err(err) = self.cleanup_expired_uploads().await {
                    warn!(worker_id = %worker_id, error = %err, "expired upload reaper sweep failed");
                }
                self.run_deletion_sweep(&worker_id).await;
                if let Err(err) = self
                    .deps
                    .metadata
                    .prune_expired_idempotency_keys(Utc::now(), 500)
                    .await
                {
                    warn!(worker_id = %worker_id, error = %err, "idempotency key pruning failed");
                }
            }

            let permit = tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                res = Arc::clone(&semaphore).acquire_owned() => match res {
                    Ok(permit) => permit,
                    Err(_) => break,
                },
            };

            if shutdown.is_cancelled() {
                drop(permit);
                break;
            }

            if !self.staging_disk_has_headroom() {
                drop(permit);
                let sleep_dur = jittered_backoff(idle_backoff, &worker_id, idle_attempt);
                idle_attempt = idle_attempt.wrapping_add(1);
                idle_backoff = idle_backoff.saturating_mul(2).min(max_backoff);
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(sleep_dur) => {}
                }
                continue;
            }

            match self.deps.queue.claim_next(&worker_id, lease_secs).await {
                Ok(Some(job)) => {
                    idle_backoff = base_backoff;
                    idle_attempt = 0;
                    let wait_secs =
                        (Utc::now() - job.next_run_at).num_milliseconds().max(0) as f64 / 1000.0;
                    self.deps.metrics.record_queue_claim_wait(wait_secs);
                    let orchestrator = self.clone();
                    let task_worker_id = worker_id.clone();
                    let task_abort = force_abort.clone();
                    tasks.spawn(async move {
                        let _permit = permit;
                        let job_id = job.id.clone();
                        let video_id = job.video_id.clone();
                        if let Err(err) = orchestrator
                            .process_job_with_worker_and_shutdown(job, task_worker_id, task_abort)
                            .await
                        {
                            if matches!(err, CoreError::Cancelled) {
                                info!(job_id = %job_id, video_id = %video_id, "job cancelled");
                            } else {
                                warn!(job_id = %job_id, video_id = %video_id, error = %err, "job failed");
                            }
                        }
                    });
                }
                Ok(None) => {
                    drop(permit);
                    let sleep_dur = jittered_backoff(idle_backoff, &worker_id, idle_attempt);
                    idle_attempt = idle_attempt.wrapping_add(1);
                    idle_backoff = idle_backoff.saturating_mul(2).min(max_backoff);
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => break,
                        _ = self.deps.queue.wait_until_ready(sleep_dur) => {}
                    }
                }
                Err(err) => {
                    drop(permit);
                    warn!(worker_id = %worker_id, error = %err, "failed to claim next transcode job");
                    let sleep_dur = jittered_backoff(idle_backoff, &worker_id, idle_attempt);
                    idle_attempt = idle_attempt.wrapping_add(1);
                    idle_backoff = idle_backoff.saturating_mul(2).min(max_backoff);
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => break,
                        _ = tokio::time::sleep(sleep_dur) => {}
                    }
                }
            }
        }

        let drain_grace = self.worker.shutdown_drain_timeout.unwrap_or_else(|| {
            Duration::from_secs(
                self.config
                    .server
                    .shutdown_grace_secs
                    .saturating_sub(2)
                    .max(1),
            )
        });
        let drain_fut = async {
            while let Some(res) = tasks.join_next().await {
                log_spawned_job_exit(res);
            }
        };
        if tokio::time::timeout(drain_grace, drain_fut).await.is_err() {
            warn!(
                drain_grace_secs = drain_grace.as_secs(),
                "worker drain grace expired; cancelling active jobs and releasing leases"
            );
            force_abort.cancel();
            while let Some(res) = tasks.join_next().await {
                log_spawned_job_exit(res);
            }
        }

        outbox_shutdown.cancel();
        let _ = outbox_task.await;
        if let Some(bt) = bus_task {
            let _ = bt.await;
        }
        if let Err(err) = self.outbox.dispatch_due_once().await {
            warn!(error = %err, "final webhook outbox drain on shutdown failed");
        }
    }

    async fn process_job_with_worker(
        &self,
        job: TranscodeJob,
        worker_id: String,
    ) -> CoreResult<()> {
        self.process_job_with_worker_and_shutdown(job, worker_id, CancellationToken::new())
            .await
    }

    async fn process_job_with_worker_and_shutdown(
        &self,
        job: TranscodeJob,
        worker_id: String,
        shutdown: CancellationToken,
    ) -> CoreResult<()> {
        struct ActiveJobGuard(Arc<dyn MetricsRecorder>);
        impl Drop for ActiveJobGuard {
            fn drop(&mut self) {
                self.0.record_worker_job_active(false);
            }
        }
        self.deps.metrics.record_worker_job_active(true);
        let _active_job_guard = ActiveJobGuard(Arc::clone(&self.deps.metrics));

        let job_started = std::time::Instant::now();
        validate_path_segment(&job.id, "job.id")?;
        StorageKeys::cmaf_master_hls(&job.video_id)?;

        let cancel = self.deps.cancellation.register(&job.video_id);
        let _cancel_guard = CancelRegistrationGuard {
            registry: Arc::clone(&self.deps.cancellation),
            video_id: job.video_id.clone(),
            token: cancel.clone(),
        };

        let shutdown_triggered = Arc::new(AtomicBool::new(false));
        let shutdown_flag = Arc::clone(&shutdown_triggered);
        let shutdown_child = cancel.clone();
        let shutdown_watcher = tokio::spawn(async move {
            shutdown.cancelled().await;
            shutdown_flag.store(true, Ordering::Release);
            shutdown_child.cancel();
        });

        let mut heartbeat = HeartbeatGuard::spawn(
            Arc::clone(&self.deps.queue),
            job.id.clone(),
            worker_id.clone(),
            self.worker.effective_lease_secs(),
            self.worker.effective_heartbeat_interval(),
            cancel.clone(),
        );

        let staging =
            TempDirGuard::create(Path::new(&self.config.transcoder.raw_staging_dir), &job.id).await;
        let mut upload_started = false;
        let outcome = match staging {
            Ok(staging) => {
                let res = self
                    .execute_pipeline(
                        &job,
                        &worker_id,
                        &cancel,
                        &mut heartbeat,
                        staging.path(),
                        &mut upload_started,
                    )
                    .await;
                staging.cleanup().await;
                res
            }
            Err(err) => Err(PipelineFailure::without_hook(err)),
        };

        shutdown_watcher.abort();
        heartbeat.stop_and_await().await;

        let final_res = match outcome {
            Ok(has_outbox_event) => {
                if has_outbox_event {
                    self.dispatch_or_wake_outbox().await;
                }
                Ok(())
            }
            Err(failure) => {
                self.handle_pipeline_failure(
                    &job,
                    &worker_id,
                    &cancel,
                    shutdown_triggered.load(Ordering::Acquire),
                    upload_started,
                    failure,
                )
                .await
            }
        };

        let status_label = match &final_res {
            Ok(()) => "ready",
            Err(CoreError::Cancelled) => "cancelled",
            Err(_) => "failed",
        };
        self.deps.metrics.record_transcode_job(
            status_label,
            self.config.transcoder.accel.as_str(),
            Some(job_started.elapsed().as_secs_f64()),
        );
        final_res
    }

    async fn resolve_effective_transcoder_config(
        &self,
        job_id: &str,
        source_fps: Option<f64>,
    ) -> TranscoderConfig {
        let mut transcoder = self.config.transcoder.clone();
        match self.deps.metadata.get_runtime_policy().await {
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
                if policy.media.segment_duration_secs > 0 {
                    transcoder.segment_duration_secs = policy.media.segment_duration_secs;
                }
                let fps = source_fps
                    .filter(|f| f.is_finite() && *f > 0.0)
                    .map(|f| f.round().clamp(1.0, 120.0) as u32)
                    .unwrap_or(24);
                let target_kf = if policy.media.gop_size > 0 {
                    (policy.media.gop_size / fps).max(1)
                } else {
                    transcoder.keyframe_interval_secs.max(1)
                };
                // Pick the largest divisor of segment_duration_secs <= target_kf so planner
                // divisibility invariants always hold across arbitrary FPS and GOP settings.
                let aligned_kf = (1..=target_kf.min(transcoder.segment_duration_secs))
                    .rev()
                    .find(|d| transcoder.segment_duration_secs.is_multiple_of(*d))
                    .unwrap_or(1);
                transcoder.keyframe_interval_secs = aligned_kf;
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
        transcoder
    }

    async fn execute_pipeline(
        &self,
        job: &TranscodeJob,
        worker_id: &str,
        cancel: &CancellationToken,
        heartbeat: &mut HeartbeatGuard,
        staging_dir: &Path,
        upload_started: &mut bool,
    ) -> Result<bool, PipelineFailure> {
        let video = self
            .deps
            .metadata
            .get_video(&job.video_id)
            .await
            .map_err(PipelineFailure::without_hook)?;

        let webhook_url = video.webhook_url.clone();
        let wrap_err = |err: CoreError| PipelineFailure {
            err,
            webhook_url: webhook_url.clone(),
            defer_lease_after: None,
        };

        if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted)
            || cancel.is_cancelled()
        {
            return Err(wrap_err(CoreError::Cancelled));
        }
        if video.status == VideoStatus::Ready {
            self.complete_already_ready_job(job, worker_id, Some(heartbeat))
                .await;
            return Ok(false);
        }

        let job_storage = match self
            .deps
            .storage_resolver
            .resolve_for_tenant(&video.storage_location, video.tenant_id.as_deref())
        {
            Ok(s) => s,
            Err(_) => {
                let _ = self.deps.storage_resolver.sync_from_store().await;
                self.deps
                    .storage_resolver
                    .resolve_for_tenant(&video.storage_location, video.tenant_id.as_deref())
                    .map_err(&wrap_err)?
            }
        };

        if let Err(err) = self
            .deps
            .metadata
            .transition_video_status(&job.video_id, VideoStatus::Processing, Some(0), None)
            .await
        {
            if matches!(err, CoreError::InvalidState { .. }) {
                match self
                    .check_active_state(job, worker_id, cancel, heartbeat)
                    .await
                    .map_err(&wrap_err)?
                {
                    ActiveState::AlreadyReady => return Ok(false),
                    ActiveState::Active => {}
                }
            }
            return Err(wrap_err(err));
        }

        let source_key = resolve_source_key(job, &video)?;
        if let Ok(source_meta) = job_storage.stat(&source_key).await {
            if let Ok(false) = crate::disk::has_staging_headroom_for_job(
                self.disk_probe.as_ref(),
                Path::new(&self.config.transcoder.raw_staging_dir),
                source_meta.size,
                self.config.transcoder.min_free_staging_bytes,
            ) {
                self.deps.metrics.record_worker_staging_pressure(true);
                let defer_secs =
                    u64::try_from(self.worker.retry_after_secs.clamp(5, 60)).unwrap_or(15);
                return Err(PipelineFailure {
                    err: CoreError::Storage(format!(
                        "insufficient staging disk space for {} byte source '{}'",
                        source_meta.size, source_key
                    )),
                    webhook_url: None,
                    defer_lease_after: Some(Duration::from_secs(defer_secs)),
                });
            }
        }
        let input_ext = resolve_extension(Some(&source_key), video.original_filename.as_deref());
        let input_path = staging_dir.join(format!("input.{input_ext}"));

        self.stage_source(
            &job_storage,
            &job.video_id,
            &source_key,
            &input_path,
            cancel,
        )
        .await
        .map_err(&wrap_err)?;
        if matches!(
            self.check_active_state(job, worker_id, cancel, heartbeat)
                .await
                .map_err(&wrap_err)?,
            ActiveState::AlreadyReady
        ) {
            return Ok(false);
        }

        let _ =
            persist_stage_progress(&*self.deps.metadata, &job.video_id, 12, Some("probing")).await;
        let probe = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(wrap_err(CoreError::Cancelled)),
            res = self.deps.inspector.probe(&input_path) => res.map_err(&wrap_err)?,
        };

        let effective_transcoder = self
            .resolve_effective_transcoder_config(&job.id, Some(probe.fps))
            .await;
        let profiles =
            AppConfig::resolve_transcoder_profiles(&effective_transcoder).map_err(&wrap_err)?;
        let plan =
            AbrLadderPlanner::plan(&probe, &profiles, &effective_transcoder).map_err(&wrap_err)?;
        let planned_profiles: Vec<AbrProfile> =
            plan.rungs.iter().map(|r| r.profile.clone()).collect();

        let _ =
            persist_stage_progress(&*self.deps.metadata, &job.video_id, 15, Some("transcoding"))
                .await;
        let transcode_dir = staging_dir.join("transcoded");
        let transcode_artifacts = self
            .run_transcode_with_progress(
                TranscodeRequest {
                    video_id: job.video_id.clone(),
                    input_path,
                    output_dir: transcode_dir,
                    probe: probe.clone(),
                    profiles: planned_profiles,
                    accel: effective_transcoder.accel,
                    segment_duration_secs: effective_transcoder.segment_duration_secs,
                    keyframe_interval_secs: effective_transcoder.keyframe_interval_secs,
                    chunk_split_min_duration_secs: effective_transcoder
                        .chunk_split_min_duration_secs,
                    chunk_segment_secs: effective_transcoder.chunk_segment_secs,
                    chunk_max_parallel: effective_transcoder.chunk_max_parallel,
                    remux_if_compatible: effective_transcoder.remux_if_compatible,
                    encode_preset: Some(effective_transcoder.encode_preset.clone()),
                    ffmpeg_threads: effective_transcoder.ffmpeg_threads,
                    encryption: None,
                },
                cancel,
            )
            .await
            .map_err(&wrap_err)?;

        if matches!(
            self.check_active_state(job, worker_id, cancel, heartbeat)
                .await
                .map_err(&wrap_err)?,
            ActiveState::AlreadyReady
        ) {
            return Ok(false);
        }

        let _ = persist_stage_progress(&*self.deps.metadata, &job.video_id, 88, Some("packaging"))
            .await;
        let encryption = if let Some(ref provider) = self.encryption_provider {
            provider
                .issue_key(&job.video_id, &effective_transcoder.encryption_mode)
                .await
                .map_err(&wrap_err)?
                .map(|k| EncryptionSpec {
                    scheme: k.scheme,
                    key_id: Some(k.key_id),
                    license_url: Some(k.key_uri),
                    key_hex: Some(k.key_hex),
                    iv_hex: k.iv_hex,
                })
        } else if crate::compute::is_aes128_encryption_mode(&effective_transcoder.encryption_mode) {
            return Err(wrap_err(CoreError::Validation(
                "runtime policy requires aes128 encryption, but worker has no EncryptionKeyProvider configured (configure STREAM_MASTER_KEY or auth.jwt_hs256_secret)".into(),
            )));
        } else {
            None
        };
        let is_encrypted = encryption.is_some();
        let cmaf_dir = staging_dir.join("cmaf");
        let pkg_artifacts = self
            .deps
            .packager
            .package(
                PackageRequest {
                    video_id: job.video_id.clone(),
                    tracks: transcode_artifacts.tracks,
                    output_dir: cmaf_dir,
                    manifest_mode: video.manifest_mode,
                    packager: self.config.transcoder.packager,
                    packaging_layout: resolve_effective_packaging_layout(
                        video.manifest_mode,
                        self.config.transcoder.packaging_layout,
                    ),
                    segment_duration_secs: effective_transcoder.segment_duration_secs,
                    encryption,
                },
                cancel.clone(),
            )
            .await
            .map_err(&wrap_err)?;

        if matches!(
            self.check_active_state(job, worker_id, cancel, heartbeat)
                .await
                .map_err(&wrap_err)?,
            ActiveState::AlreadyReady
        ) {
            return Ok(false);
        }

        *upload_started = true;
        if job.attempts > 1 {
            let cmaf_prefix = StorageKeys::cmaf_prefix(&job.video_id).map_err(&wrap_err)?;
            let _ = job_storage.delete_prefix(&cmaf_prefix).await;
        }

        let uploaded_storyboard_key = self
            .upload_artifacts(
                &job_storage,
                &job.video_id,
                transcode_artifacts.poster_path.as_deref(),
                transcode_artifacts.storyboard_sprite_path.as_deref(),
                transcode_artifacts.storyboard_vtt_path.as_deref(),
                &pkg_artifacts,
                cancel,
            )
            .await
            .map_err(&wrap_err)?;

        if matches!(
            self.check_active_state(job, worker_id, cancel, heartbeat)
                .await
                .map_err(&wrap_err)?,
            ActiveState::AlreadyReady
        ) {
            return Ok(false);
        }

        let persisted_encryption_mode = if is_encrypted { "aes128" } else { "none" };
        let has_outbox = match self
            .commit_ready_metadata(
                &job.video_id,
                &probe,
                &pkg_artifacts,
                uploaded_storyboard_key.as_deref(),
                persisted_encryption_mode,
                webhook_url.as_deref(),
            )
            .await
        {
            Ok(has_outbox) => has_outbox,
            Err(err) => {
                if self.is_video_ready(&job.video_id).await.unwrap_or(false) {
                    self.complete_already_ready_job(job, worker_id, Some(heartbeat))
                        .await;
                    return Ok(false);
                }
                return Err(wrap_err(err));
            }
        };

        let should_delete_raw = self
            .deps
            .storage_resolver
            .delete_raw_after_ready(&video.storage_location)
            .unwrap_or(self.config.storage.delete_raw_after_ready);
        if should_delete_raw {
            if let Ok(raw_prefix) = StorageKeys::raw_prefix(&job.video_id) {
                if let Err(err) = job_storage.delete_prefix(&raw_prefix).await {
                    warn!(
                        job_id = %job.id,
                        video_id = %job.video_id,
                        error = %err,
                        "failed to delete raw prefix after video became ready"
                    );
                }
            }
        }

        heartbeat.stop_and_await().await;
        if let Err(err) = self.deps.queue.complete(&job.id, worker_id).await {
            warn!(
                job_id = %job.id,
                worker_id = %worker_id,
                error = %err,
                "failed to mark job complete after video became ready"
            );
        }

        Ok(has_outbox)
    }

    async fn stage_source(
        &self,
        storage: &Arc<dyn StorageBackend>,
        video_id: &str,
        source_key: &str,
        input_path: &Path,
        cancel: &CancellationToken,
    ) -> CoreResult<()> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        if let Some(src) = storage.local_file_path(source_key) {
            match tokio::fs::symlink_metadata(&src).await {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        return Err(CoreError::Validation(format!(
                            "refusing to stage symlink source '{}'",
                            src.display()
                        )));
                    }
                    if meta.file_type().is_file() {
                        match tokio::fs::hard_link(&src, input_path).await {
                            Ok(()) => {
                                debug!(
                                    source_key,
                                    src = %src.display(),
                                    dest = %input_path.display(),
                                    "staged source via local hardlink"
                                );
                                return Ok(());
                            }
                            Err(err) => {
                                debug!(
                                    source_key,
                                    src = %src.display(),
                                    dest = %input_path.display(),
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
                        source_key,
                        src = %src.display(),
                        error = %err,
                        "symlink_metadata failed; falling back to streaming copy"
                    );
                }
            }
        }

        let _ = persist_stage_progress(
            &*self.deps.metadata,
            video_id,
            1,
            Some("downloading_source"),
        )
        .await;
        let expected_size = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(CoreError::Cancelled),
            res = storage.stat(source_key) => res.ok().map(|m| m.size),
        };
        if expected_size == Some(0) {
            return Err(CoreError::Validation(format!(
                "source object '{source_key}' is empty (0 bytes)"
            )));
        }
        let byte_stream = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(CoreError::Cancelled),
            res = async {
                match expected_size {
                    Some(sz) => storage.open_read_known_size(source_key, sz, None).await,
                    None => storage.open_read(source_key, None).await,
                }
            } => res?,
        };

        let mut file = tokio::fs::File::create(input_path).await.map_err(|err| {
            CoreError::Storage(format!(
                "failed to create staged source '{}': {err}",
                input_path.display()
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
                            "failed streaming source '{source_key}' to '{}': {err}",
                            input_path.display()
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
                            input_path.display()
                        ))
                    })?;
                }
            }
            copied += n as u64;
            if let Some(total) = expected_size.filter(|&s| s > 0) {
                let pct = (1 + ((copied.min(total) * 9) / total)) as u8;
                if pct >= last_reported_pct.saturating_add(2) || copied >= total {
                    last_reported_pct = pct;
                    let _ = persist_stage_progress(
                        &*self.deps.metadata,
                        video_id,
                        pct.min(10),
                        Some("downloading_source"),
                    )
                    .await;
                }
            }
        }

        file.flush().await.map_err(|err| {
            CoreError::Storage(format!(
                "failed flushing staged source '{}': {err}",
                input_path.display()
            ))
        })?;
        Ok(())
    }

    async fn run_transcode_with_progress(
        &self,
        req: TranscodeRequest,
        cancel: &CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        let (tx, mut rx) = mpsc::unbounded_channel::<u8>();
        let stop_progress = CancellationToken::new();
        let last_pct = Arc::new(AtomicU8::new(15));
        let step = self.worker.progress_step_pct.max(1);

        let progress_sink: ProgressSink = Arc::new(move |pct| {
            let clamped = pct.min(100);
            let mapped = 15 + ((u16::from(clamped) * 70) / 100) as u8;
            let mut prev = last_pct.load(Ordering::Acquire);
            while mapped >= prev.saturating_add(step) || (clamped == 100 && prev < 85) {
                match last_pct.compare_exchange_weak(
                    prev,
                    mapped,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        let _ = tx.send(mapped);
                        break;
                    }
                    Err(actual) => prev = actual,
                }
            }
        });

        let metadata = Arc::clone(&self.deps.metadata);
        let video_id = req.video_id.clone();
        let task_cancel = cancel.clone();
        let task_stop = stop_progress.clone();

        let progress_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = task_cancel.cancelled() => break,
                    maybe_pct = rx.recv() => match maybe_pct {
                        Some(pct) => {
                            if !persist_stage_progress(&*metadata, &video_id, pct, Some("transcoding")).await {
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = task_stop.cancelled() => {
                        while let Ok(pct) = rx.try_recv() {
                            if task_cancel.is_cancelled() || !persist_stage_progress(&*metadata, &video_id, pct, Some("transcoding")).await {
                                break;
                            }
                        }
                        break;
                    }
                }
            }
        });

        let result = self
            .deps
            .transcoder
            .transcode(req, progress_sink, cancel.clone())
            .await;

        stop_progress.cancel();
        let _ = progress_task.await;
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn upload_artifacts(
        &self,
        storage: &Arc<dyn StorageBackend>,
        video_id: &str,
        poster_path: Option<&Path>,
        storyboard_sprite_path: Option<&Path>,
        storyboard_vtt_path: Option<&Path>,
        pkg_artifacts: &PackageArtifacts,
        cancel: &CancellationToken,
    ) -> CoreResult<Option<String>> {
        let mut phase1_media = Vec::new();
        let mut phase2_playlists = Vec::new();
        let mut phase3_root_manifests = Vec::new();

        if let Some(poster) = poster_path {
            if tokio::fs::try_exists(poster).await.unwrap_or(false) {
                let poster_key = StorageKeys::poster_thumbnail(video_id)?;
                phase1_media.push((poster_key, poster.to_path_buf()));
            }
        }

        if let Some(sprite) = storyboard_sprite_path {
            if tokio::fs::try_exists(sprite).await.unwrap_or(false) {
                let sprite_key = StorageKeys::storyboard_sprite(video_id)?;
                phase1_media.push((sprite_key, sprite.to_path_buf()));
            }
        }

        let mut uploaded_storyboard_key = None;
        if let Some(vtt) = storyboard_vtt_path {
            if tokio::fs::try_exists(vtt).await.unwrap_or(false) {
                let vtt_key = StorageKeys::storyboard_vtt(video_id)?;
                phase2_playlists.push((vtt_key.clone(), vtt.to_path_buf()));
                uploaded_storyboard_key = Some(vtt_key);
            }
        }

        let files = collect_relative_files(&pkg_artifacts.output_dir).await?;
        for rel_path in files {
            let key = StorageKeys::cmaf_file(video_id, &rel_path)?;
            let full_path = pkg_artifacts.output_dir.join(&rel_path);
            if is_root_manifest(&rel_path) {
                phase3_root_manifests.push((key, full_path));
            } else if is_playlist_or_manifest(&rel_path) {
                phase2_playlists.push((key, full_path));
            } else {
                phase1_media.push((key, full_path));
            }
        }

        let total_files =
            (phase1_media.len() + phase2_playlists.len() + phase3_root_manifests.len()).max(1);
        let completed_files = Arc::new(AtomicUsize::new(0));
        let last_upload_pct = Arc::new(AtomicU8::new(90));
        let _ = persist_stage_progress(
            &*self.deps.metadata,
            video_id,
            90,
            Some("uploading_artifacts"),
        )
        .await;

        // Phase 1: binary segments, init boxes, and thumbnails concurrently.
        self.upload_artifact_batch(
            storage,
            video_id,
            phase1_media,
            &completed_files,
            total_files,
            &last_upload_pct,
            cancel,
        )
        .await?;
        // Phase 2: variant playlists and VTT after all binary media objects are durable.
        self.upload_artifact_batch(
            storage,
            video_id,
            phase2_playlists,
            &completed_files,
            total_files,
            &last_upload_pct,
            cancel,
        )
        .await?;
        // Phase 3: root manifests (master.m3u8 / manifest.mpd) strictly last.
        self.upload_artifact_batch(
            storage,
            video_id,
            phase3_root_manifests,
            &completed_files,
            total_files,
            &last_upload_pct,
            cancel,
        )
        .await?;

        Ok(uploaded_storyboard_key)
    }

    #[allow(clippy::too_many_arguments)]
    async fn upload_artifact_batch(
        &self,
        storage: &Arc<dyn StorageBackend>,
        video_id: &str,
        items: Vec<(String, PathBuf)>,
        completed_files: &Arc<AtomicUsize>,
        total_files: usize,
        last_upload_pct: &Arc<AtomicU8>,
        cancel: &CancellationToken,
    ) -> CoreResult<()> {
        if items.is_empty() {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        let batch_cancel = cancel.child_token();
        let mut uploads = futures_util::stream::iter(items.into_iter().map(|(key, path)| {
            let orchestrator = self.clone();
            let task_storage = Arc::clone(storage);
            let task_cancel = batch_cancel.clone();
            async move {
                orchestrator
                    .upload_file_stream(&task_storage, &key, &path, &task_cancel)
                    .await
            }
        }))
        .buffer_unordered(MAX_CONCURRENT_ARTIFACT_UPLOADS);

        while let Some(res) = uploads.next().await {
            if let Err(err) = res {
                batch_cancel.cancel();
                return Err(err);
            }
            let done = completed_files.fetch_add(1, Ordering::AcqRel) + 1;
            let pct = (90 + ((done.min(total_files) * 9) / total_files)) as u8;
            let prev = last_upload_pct.load(Ordering::Acquire);
            if pct > prev
                && last_upload_pct
                    .compare_exchange(prev, pct, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                let _ = persist_stage_progress(
                    &*self.deps.metadata,
                    video_id,
                    pct.min(99),
                    Some("uploading_artifacts"),
                )
                .await;
            }
        }

        Ok(())
    }

    async fn upload_file_stream(
        &self,
        storage: &Arc<dyn StorageBackend>,
        key: &str,
        path: &Path,
        cancel: &CancellationToken,
    ) -> CoreResult<()> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        let file = tokio::fs::File::open(path).await.map_err(|err| {
            CoreError::Storage(format!(
                "failed to open packaged file '{}' for upload: {err}",
                path.display()
            ))
        })?;
        let reader: BoxAsyncRead = Box::new(file);

        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(CoreError::Cancelled),
            res = storage.put_stream(key, reader) => res.map(|_| ()),
        }
    }

    async fn commit_ready_metadata(
        &self,
        video_id: &str,
        probe: &MediaProbe,
        pkg_artifacts: &PackageArtifacts,
        storyboard_key: Option<&str>,
        encryption_mode: &str,
        webhook_url: Option<&str>,
    ) -> CoreResult<bool> {
        self.deps
            .metadata
            .set_video_metadata(
                video_id,
                probe.duration_secs,
                probe.display_width,
                probe.display_height,
                pkg_artifacts.has_dash,
            )
            .await?;

        self.deps
            .metadata
            .set_video_encryption_mode(video_id, encryption_mode)
            .await?;

        if let Some(sb_key) = storyboard_key {
            self.deps
                .metadata
                .set_storyboard_key(video_id, Some(sb_key))
                .await?;
        }

        self.deps
            .metadata
            .save_renditions(video_id, &pkg_artifacts.renditions)
            .await?;

        let outbox_entry = build_webhook_outbox_entry(
            &self.config,
            WebhookEvent::ready(video_id, webhook_url.map(ToOwned::to_owned)),
        );
        self.deps
            .metadata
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

    async fn check_active_state(
        &self,
        job: &TranscodeJob,
        worker_id: &str,
        cancel: &CancellationToken,
        heartbeat: &mut HeartbeatGuard,
    ) -> CoreResult<ActiveState> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        let video = self.deps.metadata.get_video(&job.video_id).await?;
        match video.status {
            VideoStatus::Deleting | VideoStatus::Deleted => Err(CoreError::Cancelled),
            VideoStatus::Ready => {
                self.complete_already_ready_job(job, worker_id, Some(heartbeat))
                    .await;
                Ok(ActiveState::AlreadyReady)
            }
            _ => Ok(ActiveState::Active),
        }
    }

    async fn complete_already_ready_job(
        &self,
        job: &TranscodeJob,
        worker_id: &str,
        heartbeat: Option<&mut HeartbeatGuard>,
    ) {
        info!(
            job_id = %job.id,
            video_id = %job.video_id,
            "video already ready; completing duplicate job idempotently"
        );
        if let Some(hb) = heartbeat {
            hb.stop_and_await().await;
        }
        if let Err(err) = self.deps.queue.complete(&job.id, worker_id).await {
            warn!(
                job_id = %job.id,
                worker_id = %worker_id,
                error = %err,
                "failed to mark duplicate job complete for ready video"
            );
        }
    }

    async fn is_video_deleted(&self, video_id: &str) -> CoreResult<bool> {
        let video = self.deps.metadata.get_video(video_id).await?;
        Ok(matches!(
            video.status,
            VideoStatus::Deleting | VideoStatus::Deleted
        ))
    }

    async fn is_video_ready(&self, video_id: &str) -> CoreResult<bool> {
        let video = self.deps.metadata.get_video(video_id).await?;
        Ok(video.status == VideoStatus::Ready)
    }

    async fn cleanup_published_artifacts(&self, storage_location: &str, video_id: &str) {
        let storage = match self
            .deps
            .storage_resolver
            .resolve_internal(storage_location)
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
    }

    async fn handle_pipeline_failure(
        &self,
        job: &TranscodeJob,
        worker_id: &str,
        cancel: &CancellationToken,
        shutdown_triggered: bool,
        upload_started: bool,
        failure: PipelineFailure,
    ) -> CoreResult<()> {
        let video_opt = self.deps.metadata.get_video(&job.video_id).await.ok();
        let video_status = video_opt.as_ref().map(|v| v.status);
        let storage_location = video_opt
            .as_ref()
            .map(|v| v.storage_location.as_str())
            .unwrap_or("local");
        let deleted_in_db = matches!(
            video_status,
            Some(VideoStatus::Deleting | VideoStatus::Deleted)
        );
        let ready_in_db = video_status == Some(VideoStatus::Ready);

        if ready_in_db {
            self.complete_already_ready_job(job, worker_id, None).await;
            return Ok(());
        }

        if (upload_started || deleted_in_db) && video_status.is_some() {
            self.cleanup_published_artifacts(storage_location, &job.video_id)
                .await;
        }

        if !deleted_in_db && (failure.defer_lease_after.is_some() || shutdown_triggered) {
            warn!(
                job_id = %job.id,
                video_id = %job.video_id,
                worker_id = %worker_id,
                defer_lease_secs = failure.defer_lease_after.map(|d| d.as_secs()),
                shutdown_triggered,
                "releasing job lease cleanly back to pending queue"
            );
            let _ = self
                .deps
                .metadata
                .transition_video_status(&job.video_id, VideoStatus::Queued, Some(0), None)
                .await;
            let release_res = if let Some(delay) = failure.defer_lease_after {
                self.deps
                    .queue
                    .release_lease_after(&job.id, worker_id, delay)
                    .await
            } else {
                self.deps.queue.release_lease(&job.id, worker_id).await
            };
            if let Err(err) = release_res {
                warn!(
                    job_id = %job.id,
                    worker_id = %worker_id,
                    error = %err,
                    "failed releasing lease; fallback expiry reaper will recover"
                );
            }
            return Err(CoreError::Cancelled);
        }

        let is_cancelled =
            matches!(failure.err, CoreError::Cancelled) || cancel.is_cancelled() || deleted_in_db;

        if is_cancelled {
            if let Err(err) = self.deps.queue.complete(&job.id, worker_id).await {
                warn!(
                    job_id = %job.id,
                    worker_id = %worker_id,
                    error = %err,
                    "failed to complete cancelled job"
                );
            }
            return Err(CoreError::Cancelled);
        }

        let err_msg = failure.err.to_string();
        if let Err(q_err) = self
            .deps
            .queue
            .fail(&job.id, worker_id, &err_msg, self.worker.retry_after_secs)
            .await
        {
            warn!(
                job_id = %job.id,
                worker_id = %worker_id,
                error = %q_err,
                "failed to record job failure in queue"
            );
        }

        if job.attempts >= job.max_attempts {
            let outbox_entry = build_webhook_outbox_entry(
                &self.config,
                WebhookEvent::failed(&job.video_id, &err_msg, failure.webhook_url),
            );
            match self
                .deps
                .metadata
                .transition_video_status_with_outbox(
                    &job.video_id,
                    VideoStatus::Failed,
                    None,
                    Some(&err_msg),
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
                    if self.is_video_deleted(&job.video_id).await.unwrap_or(false) =>
                {
                    return Err(CoreError::Cancelled);
                }
                Err(meta_err) => {
                    warn!(
                        job_id = %job.id,
                        video_id = %job.video_id,
                        error = %meta_err,
                        "failed to transition exhausted video to failed status"
                    );
                }
            }
        } else if let Ok(current) = self.deps.metadata.get_video(&job.video_id).await {
            if current.status == VideoStatus::Processing {
                let _ = self
                    .deps
                    .metadata
                    .transition_video_status(&job.video_id, VideoStatus::Queued, Some(0), None)
                    .await;
            }
        }

        Err(failure.err)
    }
}

enum ActiveState {
    Active,
    AlreadyReady,
}

struct PipelineFailure {
    err: CoreError,
    webhook_url: Option<String>,
    defer_lease_after: Option<Duration>,
}

impl PipelineFailure {
    fn without_hook(err: CoreError) -> Self {
        Self {
            err,
            webhook_url: None,
            defer_lease_after: None,
        }
    }
}

struct CancelRegistrationGuard {
    registry: Arc<CancellationRegistry>,
    video_id: String,
    token: CancellationToken,
}

impl Drop for CancelRegistrationGuard {
    fn drop(&mut self) {
        self.registry.remove(&self.video_id, &self.token);
    }
}

struct HeartbeatGuard {
    stop_token: CancellationToken,
    locally_completed: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl HeartbeatGuard {
    fn spawn(
        queue: Arc<dyn JobQueue>,
        job_id: String,
        worker_id: String,
        lease_secs: i64,
        interval: Duration,
        cancel: CancellationToken,
    ) -> Self {
        let stop_token = CancellationToken::new();
        let loop_token = stop_token.clone();
        let locally_completed = Arc::new(AtomicBool::new(false));
        let loop_completed = Arc::clone(&locally_completed);

        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                tokio::select! {
                    biased;
                    _ = loop_token.cancelled() => break,
                    _ = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        match queue.heartbeat_checked(&job_id, &worker_id, lease_secs).await {
                            Ok(HeartbeatOutcome::Continue) => {
                                debug!(job_id = %job_id, worker_id = %worker_id, "renewed job lease");
                            }
                            Ok(HeartbeatOutcome::CancelRequested) => {
                                info!(
                                    job_id = %job_id,
                                    worker_id = %worker_id,
                                    "remote cancellation requested via heartbeat; cancelling active job"
                                );
                                cancel.cancel();
                                break;
                            }
                            Err(err @ (CoreError::Conflict(_) | CoreError::NotFound(_))) => {
                                if !loop_completed.load(Ordering::Acquire) && !loop_token.is_cancelled() {
                                    warn!(
                                        job_id = %job_id,
                                        worker_id = %worker_id,
                                        error = %err,
                                        "stopping heartbeat and cancelling active job after lease loss"
                                    );
                                    cancel.cancel();
                                }
                                break;
                            }
                            Err(err) => {
                                warn!(job_id = %job_id, worker_id = %worker_id, error = %err, "job lease heartbeat failed");
                            }
                        }
                    }
                }
            }
        });

        Self {
            stop_token,
            locally_completed,
            handle: Some(handle),
        }
    }

    async fn stop_and_await(&mut self) {
        self.locally_completed.store(true, Ordering::Release);
        self.stop_token.cancel();
        if let Some(handle) = self.handle.take() {
            handle.abort();
            let _ = handle.await;
        }
    }

    fn stop(&mut self) {
        self.locally_completed.store(true, Ordering::Release);
        self.stop_token.cancel();
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

impl Drop for HeartbeatGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

/// RAII temporary staging directory guard guaranteeing cleanup via async `cleanup` or sync `Drop`.
struct TempDirGuard {
    path: Option<PathBuf>,
}

impl TempDirGuard {
    async fn create(base_dir: &Path, job_id: &str) -> CoreResult<Self> {
        let dir = base_dir.join(format!("{job_id}-{}", new_id()));
        tokio::fs::create_dir_all(&dir).await.map_err(|err| {
            CoreError::Storage(format!(
                "failed to create staging directory '{}': {err}",
                dir.display()
            ))
        })?;

        Ok(Self { path: Some(dir) })
    }

    fn path(&self) -> &Path {
        self.path
            .as_deref()
            .expect("staging dir guard already cleaned up")
    }

    async fn cleanup(mut self) {
        if let Some(dir) = self.path.take() {
            if let Err(err) = tokio::fs::remove_dir_all(&dir).await {
                if err.kind() != std::io::ErrorKind::NotFound {
                    warn!(path = %dir.display(), error = %err, "failed to remove staging directory");
                }
            }
        }
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        if let Some(dir) = self.path.take() {
            if let Err(err) = std::fs::remove_dir_all(&dir) {
                if err.kind() != std::io::ErrorKind::NotFound {
                    warn!(
                        path = %dir.display(),
                        error = %err,
                        "failed to remove staging directory on drop"
                    );
                }
            }
        }
    }
}

async fn persist_stage_progress(
    store: &dyn MetadataStore,
    video_id: &str,
    pct: u8,
    stage_detail: Option<&str>,
) -> bool {
    match store
        .set_video_stage_progress(video_id, pct, stage_detail)
        .await
    {
        Ok(()) => true,
        Err(CoreError::InvalidState { .. } | CoreError::NotFound(_)) => false,
        Err(err) => {
            warn!(video_id = %video_id, pct, stage = ?stage_detail, error = %err, "failed to persist transcode progress");
            true
        }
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

fn validate_path_segment(value: &str, field: &str) -> CoreResult<()> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.contains('/')
        || value.contains('\\')
        || value.contains('\0')
    {
        return Err(CoreError::Validation(format!(
            "{field} contains forbidden path characters: '{value}'"
        )));
    }
    Ok(())
}

fn resolve_source_key(
    job: &TranscodeJob,
    video: &stream_core::VideoAsset,
) -> Result<String, PipelineFailure> {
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
    StorageKeys::raw_source(&video.id, &ext).map_err(|err| PipelineFailure {
        err,
        webhook_url: video.webhook_url.clone(),
        defer_lease_after: None,
    })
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

async fn collect_relative_files(root: &Path) -> CoreResult<Vec<String>> {
    let mut files = Vec::new();
    let mut queue = VecDeque::new();
    queue.push_back(root.to_path_buf());

    while let Some(dir) = queue.pop_front() {
        let mut entries = tokio::fs::read_dir(&dir).await.map_err(|err| {
            CoreError::Storage(format!(
                "failed to read packaged output directory '{}': {err}",
                dir.display()
            ))
        })?;

        let mut child_dirs = Vec::new();
        let mut child_files = Vec::new();

        while let Some(entry) = entries.next_entry().await.map_err(|err| {
            CoreError::Storage(format!(
                "failed reading entry in '{}': {err}",
                dir.display()
            ))
        })? {
            let file_type = entry.file_type().await.map_err(|err| {
                CoreError::Storage(format!(
                    "failed inspecting entry '{}': {err}",
                    entry.path().display()
                ))
            })?;

            if file_type.is_dir() {
                child_dirs.push(entry.path());
            } else if file_type.is_file() {
                let entry_path = entry.path();
                let rel = entry_path.strip_prefix(root).map_err(|err| {
                    CoreError::Storage(format!("failed computing relative path: {err}"))
                })?;
                let parts: Result<Vec<&str>, CoreError> = rel
                    .iter()
                    .map(|part| {
                        part.to_str().ok_or_else(|| {
                            CoreError::Storage("non-UTF-8 path in packaged output".to_string())
                        })
                    })
                    .collect();
                child_files.push(parts?.join("/"));
            }
        }

        child_dirs.sort();
        child_files.sort();
        queue.extend(child_dirs);
        files.extend(child_files);
    }

    // Upload segments & variant playlists before top-level manifests.
    files.sort_by_key(|rel| {
        let is_top_manifest = matches!(rel.as_str(), "master.m3u8" | "manifest.mpd");
        (is_top_manifest, rel.clone())
    });

    Ok(files)
}

fn is_root_manifest(rel_path: &str) -> bool {
    matches!(rel_path, "master.m3u8" | "manifest.mpd")
}

fn is_playlist_or_manifest(rel_path: &str) -> bool {
    Path::new(rel_path)
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            ext.eq_ignore_ascii_case("m3u8")
                || ext.eq_ignore_ascii_case("mpd")
                || ext.eq_ignore_ascii_case("vtt")
        })
}

fn jittered_backoff(delay: Duration, worker_id: &str, attempt: u64) -> Duration {
    if delay.is_zero() {
        return Duration::ZERO;
    }
    // Deterministic FNV-1a mix spreads worker poll wakeups across ±15% without RNG dependencies.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in worker_id.as_bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    for b in attempt.to_le_bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    let permille = u128::from(850 + (hash % 301));
    let jittered_nanos = (delay.as_nanos().saturating_mul(permille)) / 1000;
    Duration::from_nanos(jittered_nanos.min(u128::from(u64::MAX)) as u64)
}

fn log_spawned_job_exit(res: Result<(), JoinError>) {
    if let Err(err) = res {
        if err.is_panic() {
            warn!(error = %err, "worker job task panicked");
        }
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[tokio::test]
    async fn temp_dir_guard_removes_directory_on_drop_without_cleanup() {
        let root = TempDir::new().unwrap();
        let created_path;

        {
            let guard = TempDirGuard::create(root.path(), "job_drop").await.unwrap();
            created_path = guard.path().to_path_buf();
            assert!(created_path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("job_drop-")));
            tokio::fs::write(guard.path().join("temp.txt"), b"data")
                .await
                .unwrap();
            assert!(created_path.exists());
        }

        assert!(!created_path.exists());
    }

    #[test]
    fn jittered_backoff_stays_within_expected_bounds() {
        assert_eq!(
            jittered_backoff(Duration::ZERO, "worker-a", 0),
            Duration::ZERO
        );
        let base = Duration::from_millis(500);
        let min_bound = Duration::from_millis(425);
        let max_bound = Duration::from_millis(575);
        for attempt in 0..32 {
            let d = jittered_backoff(base, "worker-1", attempt);
            assert!(
                d >= min_bound && d <= max_bound,
                "jittered duration {d:?} out of ±15% bounds for attempt {attempt}"
            );
        }
    }
}
