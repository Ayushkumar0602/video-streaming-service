//! Worker pipeline orchestration with lease heartbeats, active cancellation, and RAII cleanup.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use stream_core::{
    new_id, AdminWorkerRecord, AppConfig, ClusterControlBus, ClusterEvent, CoreError, CoreResult,
    EncryptionKeyProvider, JobQueue, MediaInspector, MetadataStore, MetricsRecorder, Packager,
    StagingDiskProbe, StorageBackend, StorageKeys, StorageResolver, TranscodeEngine, TranscodeJob,
    WebhookEvent, WebhookNotifier, WebhookOutboxEntry, WebhookOutboxStatus,
};
use tokio::sync::Semaphore;
use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::control_client::{DirectSqlTransferAdapter, DirectSqlWorkerClient, PreparedSqlJob};
use crate::disk::{cleanup_stale_staging_dirs, OsStagingDiskProbe};
use crate::media_runner::{resolve_executor_kind, MediaPipelineRunner, MediaRunnerConfig};
use crate::{CancellationRegistry, OutboxDispatcher, DEFAULT_OUTBOX_MAX_ATTEMPTS};

const DEFAULT_LEASE_SECS: i64 = 60;
const DEFAULT_POLL_INTERVAL_MS: u64 = 500;
const MAX_IDLE_BACKOFF_MS: u64 = 4000;
const DEFAULT_RETRY_AFTER_SECS: i64 = 10;
const DEFAULT_PROGRESS_STEP_PCT: u8 = 5;
const DEFAULT_EXPIRED_UPLOAD_SWEEP_INTERVAL_SECS: u64 = 300;
pub(crate) const DEFAULT_EXPIRED_UPLOAD_BATCH_LIMIT: u32 = 50;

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
        let started_at = Utc::now();
        let max_concurrent: u32 = 1;
        self.record_worker_heartbeat(worker_id, 1, max_concurrent, started_at)
            .await;
        let job_id = job.id.clone();
        let res = self
            .process_job_with_worker_and_shutdown(job, worker_id.to_string(), shutdown)
            .await;
        self.record_worker_heartbeat(worker_id, 0, max_concurrent, started_at)
            .await;
        let _ = self.outbox.dispatch_due_once().await;
        res?;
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
        let dispatcher_opt = if !self.worker_loop_active.load(Ordering::Acquire) {
            Some(&self.outbox)
        } else {
            None
        };
        let cleaned = crate::maintenance::cleanup_expired_uploads_with(
            &self.config,
            &*self.deps.metadata,
            &*self.deps.storage_resolver,
            &*self.deps.metrics,
            dispatcher_opt,
        )
        .await?;
        if cleaned > 0 && dispatcher_opt.is_none() {
            self.dispatch_or_wake_outbox().await;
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
                            Ok(ClusterEvent::ControlBusResynced)
                            | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                let _ = resolver.sync_from_store().await;
                            }
                            Ok(ClusterEvent::RuntimePolicyChanged { .. })
                            | Ok(ClusterEvent::AuthPolicyChanged { .. })
                            | Ok(ClusterEvent::ApiKeyRevoked { .. }) => {}
                            Ok(ClusterEvent::VideoInvalidated { .. }) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            })
        });

        let max_concurrent = self.config.transcoder.max_concurrent_jobs.max(1);
        let semaphore = Arc::new(Semaphore::new(max_concurrent));
        let worker_started_at = Utc::now();
        self.record_worker_heartbeat(&worker_id, 0, max_concurrent as u32, worker_started_at)
            .await;

        let hb_shutdown = CancellationToken::new();
        let hb_task = tokio::spawn({
            let orch = self.clone();
            let hb_worker_id = worker_id.clone();
            let hb_sem = Arc::clone(&semaphore);
            let hb_token = hb_shutdown.clone();
            async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(20));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        biased;
                        _ = hb_token.cancelled() => break,
                        _ = ticker.tick() => {
                            let active = max_concurrent.saturating_sub(hb_sem.available_permits()) as u32;
                            orch.record_worker_heartbeat(
                                &hb_worker_id,
                                active,
                                max_concurrent as u32,
                                worker_started_at,
                            )
                            .await;
                        }
                    }
                }
            }
        });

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
            if let Ok(Some(guard)) = self
                .deps
                .metadata
                .try_acquire_maintenance_leader(crate::maintenance::MAINTENANCE_LEADER_LOCK_ID)
                .await
            {
                self.run_deletion_sweep(&worker_id).await;
                guard.release().await;
            }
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
                if let Ok(Some(guard)) = self
                    .deps
                    .metadata
                    .try_acquire_maintenance_leader(crate::maintenance::MAINTENANCE_LEADER_LOCK_ID)
                    .await
                {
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
                    if let Err(err) = self
                        .deps
                        .metadata
                        .reconcile_tenant_usage_counters(Utc::now())
                        .await
                    {
                        warn!(worker_id = %worker_id, error = %err, "tenant usage counter reconciliation failed");
                    }
                    guard.release().await;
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
            let post_abort_timeout = Duration::from_secs(10);
            if tokio::time::timeout(post_abort_timeout, async {
                while let Some(res) = tasks.join_next().await {
                    log_spawned_job_exit(res);
                }
            })
            .await
            .is_err()
            {
                let remaining = tasks.len();
                warn!(
                    remaining_tasks = remaining,
                    timeout_secs = post_abort_timeout.as_secs(),
                    "post-abort worker drain timed out; aborting remaining tasks to avoid SIGKILL stall"
                );
                tasks.abort_all();
            }
        }

        outbox_shutdown.cancel();
        let _ = outbox_task.await;
        hb_shutdown.cancel();
        let _ = hb_task.await;
        self.record_worker_heartbeat(&worker_id, 0, max_concurrent as u32, worker_started_at)
            .await;
        if let Some(bt) = bus_task {
            let _ = bt.await;
        }
        if let Err(err) = self.outbox.dispatch_due_once().await {
            warn!(error = %err, "final webhook outbox drain on shutdown failed");
        }
    }

    fn build_direct_sql_client(&self) -> DirectSqlWorkerClient {
        DirectSqlWorkerClient::new(
            Arc::clone(&self.deps.metadata),
            Arc::clone(&self.deps.queue),
            Arc::clone(&self.deps.storage_resolver),
            self.encryption_provider.clone(),
            self.outbox.clone(),
            self.config.clone(),
            self.worker.clone(),
            Arc::clone(&self.worker_loop_active),
        )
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
        let job_started = std::time::Instant::now();
        validate_path_segment(&job.id, "job.id")?;
        StorageKeys::cmaf_master_hls(&job.video_id)?;

        let control = Arc::new(self.build_direct_sql_client());
        let manifest = match control.prepare_manifest_for_job(&job, &worker_id).await {
            Ok(PreparedSqlJob::Ready(manifest)) => *manifest,
            Ok(PreparedSqlJob::AlreadyReady) => {
                self.deps.metrics.record_transcode_job(
                    "ready",
                    self.config.transcoder.accel.as_str(),
                    Some(job_started.elapsed().as_secs_f64()),
                );
                return Ok(());
            }
            Err(err) => {
                let status_label = if matches!(err, CoreError::Cancelled) {
                    "cancelled"
                } else {
                    "failed"
                };
                self.deps.metrics.record_transcode_job(
                    status_label,
                    self.config.transcoder.accel.as_str(),
                    Some(job_started.elapsed().as_secs_f64()),
                );
                return Err(err);
            }
        };

        let mut runner_cfg =
            MediaRunnerConfig::from_app_and_worker(&self.config, &self.worker, worker_id);
        if !self.worker_loop_active.load(Ordering::Acquire)
            || self.config.server.mode == stream_core::ServerMode::WorkerOnce
        {
            runner_cfg.max_concurrent_jobs = 1;
        }
        let runner = MediaPipelineRunner::new(
            control,
            Arc::clone(&self.deps.inspector),
            Arc::clone(&self.deps.transcoder),
            Arc::clone(&self.deps.packager),
            runner_cfg,
        )
        .with_transfer_adapter(Arc::new(DirectSqlTransferAdapter::new(Arc::clone(
            &self.deps.storage_resolver,
        ))))
        .with_cancellation(Arc::clone(&self.deps.cancellation))
        .with_metrics(Arc::clone(&self.deps.metrics))
        .with_disk_probe(Arc::clone(&self.disk_probe));

        runner
            .execute_manifest(manifest, shutdown)
            .await
            .map(|_| ())
    }

    async fn record_worker_heartbeat(
        &self,
        worker_id: &str,
        active_jobs: u32,
        max_concurrent_jobs: u32,
        started_at: DateTime<Utc>,
    ) {
        let staging_path = Path::new(&self.config.transcoder.raw_staging_dir);
        let free_staging_bytes = self.disk_probe.free_bytes(staging_path).unwrap_or(0);
        let total_staging_bytes = self.disk_probe.total_bytes(staging_path).unwrap_or(0);
        let hostname = std::env::var("HOSTNAME")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "local".to_string());
        let default_executor = if self.config.server.mode == stream_core::ServerMode::WorkerOnce {
            "worker-once"
        } else {
            "embedded"
        };
        if let Err(err) = self
            .deps
            .metadata
            .upsert_worker_heartbeat(&AdminWorkerRecord {
                worker_id: worker_id.to_string(),
                hostname,
                server_mode: self.config.server.mode.as_str().to_string(),
                executor_kind: resolve_executor_kind(default_executor),
                accel: self.config.transcoder.accel.as_str().to_string(),
                active_jobs,
                max_concurrent_jobs,
                free_staging_bytes,
                total_staging_bytes,
                last_heartbeat_at: Utc::now(),
                started_at,
                is_stale: false,
            })
            .await
        {
            debug!(worker_id = %worker_id, error = %err, "failed upserting worker heartbeat");
        }
    }
}

pub(crate) fn build_webhook_outbox_entry(
    cfg: &AppConfig,
    event: WebhookEvent,
) -> Option<WebhookOutboxEntry> {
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
    use crate::media_runner::TempDirGuard;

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

    #[test]
    fn resolve_executor_kind_prefers_non_empty_env_and_falls_back() {
        static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        struct EnvRestoreGuard(Option<String>);
        impl Drop for EnvRestoreGuard {
            fn drop(&mut self) {
                if let Some(ref val) = self.0 {
                    std::env::set_var("STREAM_WORKER__EXECUTOR_KIND", val);
                } else {
                    std::env::remove_var("STREAM_WORKER__EXECUTOR_KIND");
                }
            }
        }

        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _restore = EnvRestoreGuard(std::env::var("STREAM_WORKER__EXECUTOR_KIND").ok());

        std::env::remove_var("STREAM_WORKER__EXECUTOR_KIND");
        assert_eq!(resolve_executor_kind("worker-once"), "worker-once");

        std::env::set_var("STREAM_WORKER__EXECUTOR_KIND", "   ");
        assert_eq!(resolve_executor_kind("embedded"), "embedded");

        std::env::set_var("STREAM_WORKER__EXECUTOR_KIND", "kubernetes_job");
        assert_eq!(resolve_executor_kind("worker-once"), "kubernetes_job");
    }
}
