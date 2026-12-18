//! Database-free, secret-free media transcoding & packaging runner backed by [`WorkerControlClient`].

mod distributed;
mod heartbeat;
mod single_pass;
mod uploader;

#[cfg(test)]
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use stream_core::{
    AccelMode, AppConfig, CoreError, CoreResult, DetectedEncoder, MediaInspector, MetricsRecorder,
    NoopMetricsRecorder, Packager, StagingDiskProbe, StorageKeys, TranscodeEngine,
    TranscoderConfig, WorkerCapabilities, WorkerCompletionReport, WorkerJobManifest,
};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::control_client::{
    HttpObjectTransfer, WorkerActiveState, WorkerControlClient, WorkerTransferAdapter,
};
use crate::disk::OsStagingDiskProbe;
use crate::orchestrator::WorkerConfig;
use crate::CancellationRegistry;

use heartbeat::{
    backoff_with_jitter, validate_path_segment, CancelRegistrationGuard, RunnerFailure,
    RunnerHeartbeatGuard,
};
pub(crate) use heartbeat::{resolve_executor_kind, TempDirGuard};
pub use uploader::{ArtifactUploadItem, StreamArtifactUploader, StreamUploaderConfig, UploadPhase};

/// Runtime configuration for [`MediaPipelineRunner`] without database or secret fields.
#[derive(Debug, Clone)]
pub struct MediaRunnerConfig {
    pub worker_id: String,
    pub hostname: String,
    pub worker_mode: String,
    pub executor_kind: String,
    pub accel: AccelMode,
    pub raw_staging_dir: PathBuf,
    pub min_free_staging_bytes: u64,
    pub max_concurrent_jobs: u32,
    pub lease_secs: i64,
    pub heartbeat_interval: Option<Duration>,
    pub progress_step_pct: u8,
    pub retry_after_secs: i64,
    pub poll_interval: Duration,
    pub shutdown_drain_timeout: Option<Duration>,
    pub supports_ffmpeg: bool,
    pub supports_shaka: bool,
    pub encoder: String,
}

impl Default for MediaRunnerConfig {
    fn default() -> Self {
        let hostname = std::env::var("HOSTNAME")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "local".to_string());
        Self {
            worker_id: "worker-default".to_string(),
            hostname,
            worker_mode: "worker".to_string(),
            executor_kind: "embedded".to_string(),
            accel: AccelMode::Auto,
            raw_staging_dir: PathBuf::from("./data/staging"),
            min_free_staging_bytes: 0,
            max_concurrent_jobs: 1,
            lease_secs: 60,
            heartbeat_interval: None,
            progress_step_pct: 5,
            retry_after_secs: 10,
            poll_interval: Duration::from_millis(500),
            shutdown_drain_timeout: None,
            supports_ffmpeg: true,
            supports_shaka: false,
            encoder: DetectedEncoder::Libx264.as_str().to_string(),
        }
    }
}

impl MediaRunnerConfig {
    /// Builds a [`MediaRunnerConfig`] from [`AppConfig`] and [`WorkerConfig`] for local composition.
    pub fn from_app_and_worker(
        app: &AppConfig,
        worker: &WorkerConfig,
        worker_id: impl Into<String>,
    ) -> Self {
        let hostname = std::env::var("HOSTNAME")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "local".to_string());
        Self {
            worker_id: worker_id.into(),
            hostname,
            worker_mode: app.server.mode.as_str().to_string(),
            executor_kind: resolve_executor_kind(
                if app.server.mode == stream_core::ServerMode::WorkerOnce {
                    "worker-once"
                } else {
                    "embedded"
                },
            ),
            accel: app.transcoder.accel,
            raw_staging_dir: PathBuf::from(&app.transcoder.raw_staging_dir),
            min_free_staging_bytes: app.transcoder.min_free_staging_bytes,
            max_concurrent_jobs: if app.server.mode == stream_core::ServerMode::WorkerOnce {
                1
            } else {
                app.transcoder.max_concurrent_jobs.max(1) as u32
            },
            lease_secs: worker.lease_secs.max(1),
            heartbeat_interval: worker.heartbeat_interval,
            progress_step_pct: worker.progress_step_pct.max(1),
            retry_after_secs: worker.retry_after_secs,
            poll_interval: worker.poll_interval,
            shutdown_drain_timeout: worker.shutdown_drain_timeout,
            supports_ffmpeg: true,
            supports_shaka: false,
            encoder: DetectedEncoder::Libx264.as_str().to_string(),
        }
    }

    fn effective_heartbeat_interval(&self, manifest_lease_secs: u64) -> Duration {
        self.heartbeat_interval.unwrap_or_else(|| {
            let secs = (manifest_lease_secs.max(1) / 3).max(1);
            Duration::from_secs(secs)
        })
    }
}

/// Executes transcode, package, and artifact upload pipelines via [`WorkerControlClient`] and
/// [`WorkerTransferAdapter`] with zero direct database or `STREAM_MASTER_KEY` access.
#[derive(Clone)]
pub struct MediaPipelineRunner {
    control: Arc<dyn WorkerControlClient>,
    inspector: Arc<dyn MediaInspector>,
    transcoder: Arc<dyn TranscodeEngine>,
    packager: Arc<dyn Packager>,
    transfer: Arc<dyn WorkerTransferAdapter>,
    cancellation: Arc<CancellationRegistry>,
    metrics: Arc<dyn MetricsRecorder>,
    disk_probe: Arc<dyn StagingDiskProbe>,
    config: MediaRunnerConfig,
    active_jobs: Arc<AtomicU32>,
}

impl MediaPipelineRunner {
    /// Creates a DB-less [`MediaPipelineRunner`] using [`HttpObjectTransfer`] for presigned
    /// HTTP source downloads and artifact uploads.
    pub fn new(
        control: Arc<dyn WorkerControlClient>,
        inspector: Arc<dyn MediaInspector>,
        transcoder: Arc<dyn TranscodeEngine>,
        packager: Arc<dyn Packager>,
        config: MediaRunnerConfig,
    ) -> Self {
        Self {
            control,
            inspector,
            transcoder,
            packager,
            transfer: Arc::new(HttpObjectTransfer::default()),
            cancellation: Arc::new(CancellationRegistry::new()),
            metrics: Arc::new(NoopMetricsRecorder),
            disk_probe: Arc::new(OsStagingDiskProbe),
            config,
            active_jobs: Arc::new(AtomicU32::new(0)),
        }
    }

    /// Overrides the object transfer adapter (used by [`crate::PipelineOrchestrator`] for local
    /// hardlink staging and direct [`stream_core::StorageBackend`] tests).
    pub fn with_transfer_adapter(mut self, transfer: Arc<dyn WorkerTransferAdapter>) -> Self {
        self.transfer = transfer;
        self
    }

    /// Attaches a shared [`CancellationRegistry`].
    pub fn with_cancellation(mut self, cancellation: Arc<CancellationRegistry>) -> Self {
        self.cancellation = cancellation;
        self
    }

    /// Attaches a [`MetricsRecorder`].
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Attaches a custom [`StagingDiskProbe`].
    pub fn with_disk_probe(mut self, disk_probe: Arc<dyn StagingDiskProbe>) -> Self {
        self.disk_probe = disk_probe;
        self
    }

    /// Returns the current worker capabilities snapshot for job claiming.
    pub fn capabilities(&self) -> WorkerCapabilities {
        let free_staging_bytes = self
            .disk_probe
            .free_bytes(&self.config.raw_staging_dir)
            .unwrap_or(0);
        let total_staging_bytes = self
            .disk_probe
            .total_bytes(&self.config.raw_staging_dir)
            .unwrap_or(0);
        WorkerCapabilities {
            worker_id: self.config.worker_id.clone(),
            hostname: self.config.hostname.clone(),
            worker_mode: self.config.worker_mode.clone(),
            executor_kind: self.config.executor_kind.clone(),
            accel: self.config.accel.as_str().to_string(),
            max_concurrent_jobs: self.config.max_concurrent_jobs.max(1),
            free_staging_bytes,
            total_staging_bytes,
            supports_ffmpeg: self.config.supports_ffmpeg,
            supports_shaka: self.config.supports_shaka,
            encoder: self.config.encoder.clone(),
        }
    }

    async fn capabilities_async(&self) -> WorkerCapabilities {
        let probe = Arc::clone(&self.disk_probe);
        let dir = self.config.raw_staging_dir.clone();
        let (free_staging_bytes, total_staging_bytes) = tokio::task::spawn_blocking(move || {
            (
                probe.free_bytes(&dir).unwrap_or(0),
                probe.total_bytes(&dir).unwrap_or(0),
            )
        })
        .await
        .unwrap_or((0, 0));
        WorkerCapabilities {
            worker_id: self.config.worker_id.clone(),
            hostname: self.config.hostname.clone(),
            worker_mode: self.config.worker_mode.clone(),
            executor_kind: self.config.executor_kind.clone(),
            accel: self.config.accel.as_str().to_string(),
            max_concurrent_jobs: self.config.max_concurrent_jobs.max(1),
            free_staging_bytes,
            total_staging_bytes,
            supports_ffmpeg: self.config.supports_ffmpeg,
            supports_shaka: self.config.supports_shaka,
            encoder: self.config.encoder.clone(),
        }
    }

    async fn free_staging_bytes_async(&self) -> CoreResult<u64> {
        let probe = Arc::clone(&self.disk_probe);
        let dir = self.config.raw_staging_dir.clone();
        tokio::task::spawn_blocking(move || probe.free_bytes(&dir))
            .await
            .map_err(|err| CoreError::Internal(format!("disk probe task failed: {err}")))?
    }

    /// Claims the next compatible job via [`WorkerControlClient::claim_next`] and executes it.
    pub async fn execute_next(&self, shutdown: CancellationToken) -> CoreResult<Option<String>> {
        let cap = self.capabilities_async().await;
        let Some(manifest) = self.control.claim_next(&cap).await? else {
            return Ok(None);
        };
        let job_id = manifest.job_id.clone();
        self.execute_manifest(manifest, shutdown).await?;
        Ok(Some(job_id))
    }

    /// Claims a specific `job_id` via [`WorkerControlClient::claim_by_id`] and executes it.
    pub async fn execute_by_id(
        &self,
        job_id: &str,
        shutdown: CancellationToken,
    ) -> CoreResult<bool> {
        let cap = self.capabilities_async().await;
        let Some(manifest) = self.control.claim_by_id(job_id, &cap).await? else {
            return Ok(false);
        };
        self.execute_manifest(manifest, shutdown).await?;
        Ok(true)
    }

    /// Runs a concurrent DB-less worker polling loop via [`WorkerControlClient::claim_next`]
    /// until `shutdown` is cancelled, draining active jobs gracefully before releasing leases.
    pub async fn run_worker_loop(&self, shutdown: CancellationToken, shutdown_grace_secs: u64) {
        let max_concurrent = self.config.max_concurrent_jobs.max(1) as usize;
        let semaphore = Arc::new(Semaphore::new(max_concurrent));
        let mut tasks = JoinSet::new();
        let base_backoff = self.config.poll_interval.max(Duration::from_millis(50));
        let max_backoff = Duration::from_millis(4000).max(base_backoff);
        let mut idle_backoff = base_backoff;
        let mut idle_attempt: u64 = 0;
        let force_abort = CancellationToken::new();

        loop {
            while let Some(res) = tasks.try_join_next() {
                if let Err(join_err) = res {
                    warn!(error = %join_err, "remote worker job task panicked");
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

            if self.config.min_free_staging_bytes > 0 {
                if let Ok(free) = self.free_staging_bytes_async().await {
                    if free < self.config.min_free_staging_bytes {
                        drop(permit);
                        let sleep_dur =
                            backoff_with_jitter(idle_backoff, &self.config.worker_id, idle_attempt);
                        idle_attempt = idle_attempt.wrapping_add(1);
                        idle_backoff = idle_backoff.saturating_mul(2).min(max_backoff);
                        tokio::select! {
                            biased;
                            _ = shutdown.cancelled() => break,
                            _ = tokio::time::sleep(sleep_dur) => {}
                        }
                        continue;
                    }
                }
            }

            let cap = self.capabilities_async().await;
            match self.control.claim_next(&cap).await {
                Ok(Some(manifest)) => {
                    idle_backoff = base_backoff;
                    idle_attempt = 0;
                    let runner = self.clone();
                    let task_abort = force_abort.clone();
                    tasks.spawn(async move {
                        let _permit = permit;
                        let job_id = manifest.job_id.clone();
                        let video_id = manifest.video_id.clone();
                        if let Err(err) = runner.execute_manifest(manifest, task_abort).await {
                            if matches!(err, CoreError::Cancelled) {
                                info!(job_id = %job_id, video_id = %video_id, "remote worker job cancelled");
                            } else {
                                warn!(job_id = %job_id, video_id = %video_id, error = %err, "remote worker job failed");
                            }
                        }
                    });
                }
                Ok(None) => {
                    drop(permit);
                    let sleep_dur =
                        backoff_with_jitter(idle_backoff, &self.config.worker_id, idle_attempt);
                    idle_attempt = idle_attempt.wrapping_add(1);
                    idle_backoff = idle_backoff.saturating_mul(2).min(max_backoff);
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => break,
                        _ = tokio::time::sleep(sleep_dur) => {}
                    }
                }
                Err(err) => {
                    drop(permit);
                    warn!(worker_id = %self.config.worker_id, error = %err, "failed claiming next job from control plane");
                    let sleep_dur =
                        backoff_with_jitter(idle_backoff, &self.config.worker_id, idle_attempt);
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

        let drain_grace = self
            .config
            .shutdown_drain_timeout
            .unwrap_or_else(|| Duration::from_secs(shutdown_grace_secs.saturating_sub(2).max(1)));
        let drain_fut = async {
            while let Some(res) = tasks.join_next().await {
                if let Err(join_err) = res {
                    warn!(error = %join_err, "remote worker job task panicked during drain");
                }
            }
        };
        if tokio::time::timeout(drain_grace, drain_fut).await.is_err() {
            warn!(
                drain_grace_secs = drain_grace.as_secs(),
                "remote worker drain grace expired; cancelling active jobs and releasing leases"
            );
            force_abort.cancel();
            while let Some(res) = tasks.join_next().await {
                if let Err(join_err) = res {
                    warn!(error = %join_err, "remote worker job task panicked during force abort");
                }
            }
        }
    }

    /// Executes a claimed [`WorkerJobManifest`] end-to-end: stage source, probe, ABR plan,
    /// transcode, package (using pre-derived [`stream_core::WorkerEncryptionSpec`]), presign+upload,
    /// and complete/fail reporting.
    pub async fn execute_manifest(
        &self,
        manifest: WorkerJobManifest,
        shutdown: CancellationToken,
    ) -> CoreResult<WorkerCompletionReport> {
        struct ActiveJobGuard {
            metrics: Arc<dyn MetricsRecorder>,
            active_jobs: Arc<AtomicU32>,
        }
        impl Drop for ActiveJobGuard {
            fn drop(&mut self) {
                self.active_jobs.fetch_sub(1, Ordering::AcqRel);
                self.metrics.record_worker_job_active(false);
            }
        }

        self.active_jobs.fetch_add(1, Ordering::AcqRel);
        self.metrics.record_worker_job_active(true);
        let _active_guard = ActiveJobGuard {
            metrics: Arc::clone(&self.metrics),
            active_jobs: Arc::clone(&self.active_jobs),
        };

        let job_started = std::time::Instant::now();
        validate_path_segment(&manifest.job_id, "job.id")?;
        StorageKeys::cmaf_master_hls(&manifest.video_id)?;

        let cancel = self.cancellation.register(&manifest.video_id);
        let _cancel_guard = CancelRegistrationGuard {
            registry: Arc::clone(&self.cancellation),
            video_id: manifest.video_id.clone(),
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

        let mut heartbeat = RunnerHeartbeatGuard::spawn(
            Arc::clone(&self.control),
            manifest.clone(),
            self.config.clone(),
            Arc::clone(&self.disk_probe),
            Arc::clone(&self.active_jobs),
            self.config
                .effective_heartbeat_interval(manifest.lease_secs),
            cancel.clone(),
        );

        let staging = TempDirGuard::create(&self.config.raw_staging_dir, &manifest.job_id).await;
        let mut upload_started = false;
        let outcome = match staging {
            Ok(staging) => {
                let res = self
                    .run_manifest_pipeline(
                        &manifest,
                        &cancel,
                        &mut heartbeat,
                        staging.path(),
                        &mut upload_started,
                    )
                    .await;
                staging.cleanup().await;
                res
            }
            Err(err) => Err(RunnerFailure::plain(err)),
        };

        shutdown_watcher.abort();
        heartbeat.stop_and_await().await;
        let lease_lost = heartbeat.is_lease_lost();

        let final_res = match outcome {
            Ok(Some(report)) => Ok(report),
            Ok(None) => Ok(WorkerCompletionReport::default()),
            Err(failure) => {
                self.handle_runner_failure(
                    &manifest,
                    &cancel,
                    shutdown_triggered.load(Ordering::Acquire),
                    lease_lost,
                    upload_started,
                    failure,
                )
                .await
            }
        };

        let status_label = match &final_res {
            Ok(_) => "ready",
            Err(CoreError::Cancelled) => "cancelled",
            Err(CoreError::Conflict(_)) => "lease_lost",
            Err(_) => "failed",
        };
        self.metrics.record_transcode_job(
            status_label,
            self.config.accel.as_str(),
            Some(job_started.elapsed().as_secs_f64()),
        );
        final_res
    }
}

impl MediaPipelineRunner {
    fn build_effective_transcoder_config(
        &self,
        manifest: &WorkerJobManifest,
        source_fps: f64,
    ) -> TranscoderConfig {
        let seg_dur = manifest.transcode.segment_duration_secs.max(1);
        let capped_source_fps = match manifest.transcode.max_fps {
            Some(cap) if cap > 0 => source_fps.min(f64::from(cap)),
            _ => source_fps,
        };
        let fps = Some(capped_source_fps)
            .filter(|f| f.is_finite() && *f > 0.0)
            .map(|f| f.round().clamp(1.0, 120.0) as u32)
            .unwrap_or(24);
        let target_kf = if manifest.transcode.gop_size > 0 {
            (manifest.transcode.gop_size / fps).max(1)
        } else {
            manifest.transcode.keyframe_interval_secs.max(1)
        };
        let aligned_kf = (1..=target_kf.min(seg_dur))
            .rev()
            .find(|d| seg_dur.is_multiple_of(*d))
            .unwrap_or(1);

        TranscoderConfig {
            accel: self.config.accel,
            packager: manifest.transcode.packager,
            packaging_layout: manifest.transcode.packaging_layout,
            max_concurrent_jobs: self.config.max_concurrent_jobs.max(1) as usize,
            segment_duration_secs: seg_dur,
            keyframe_interval_secs: aligned_kf,
            chunk_split_min_duration_secs: manifest.transcode.chunk_split_min_duration_secs,
            chunk_segment_secs: manifest.transcode.chunk_segment_secs.max(1),
            chunk_max_parallel: manifest.transcode.chunk_max_parallel.max(1),
            distributed_chunking: manifest.transcode.distributed_chunking,
            distributed_split_min_secs: manifest.transcode.distributed_split_min_secs.max(1),
            profiles: manifest
                .transcode
                .profiles
                .iter()
                .map(|p| p.name.clone())
                .collect(),
            raw_staging_dir: self.config.raw_staging_dir.to_string_lossy().into_owned(),
            min_free_staging_bytes: self.config.min_free_staging_bytes,
            remux_if_compatible: manifest.transcode.remux_if_compatible,
            encryption_mode: manifest
                .encryption
                .as_ref()
                .map(|e| e.mode.clone())
                .unwrap_or_else(|| "none".to_string()),
            encode_preset: manifest.transcode.encode_preset.clone(),
            ffmpeg_threads: manifest.transcode.ffmpeg_threads,
            max_fps: manifest.transcode.max_fps,
            probe_timeout_secs: manifest.transcode.probe_timeout_secs.max(1),
            transcode_timeout_secs: manifest.transcode.transcode_timeout_secs.max(1),
            custom_profiles: Default::default(),
        }
    }

    async fn check_active_state(
        &self,
        manifest: &WorkerJobManifest,
        cancel: &CancellationToken,
        heartbeat: &mut RunnerHeartbeatGuard,
    ) -> Result<WorkerActiveState, RunnerFailure> {
        if cancel.is_cancelled() {
            return Err(RunnerFailure::plain(CoreError::Cancelled));
        }
        let state = self
            .control
            .check_video_active(&manifest.job_id)
            .await
            .map_err(RunnerFailure::plain)?;
        match state {
            WorkerActiveState::Cancelled => Err(RunnerFailure::plain(CoreError::Cancelled)),
            WorkerActiveState::AlreadyReady => {
                heartbeat.stop_and_await().await;
                let _ = self.control.commit_already_ready(&manifest.job_id).await;
                Ok(WorkerActiveState::AlreadyReady)
            }
            WorkerActiveState::Active => Ok(WorkerActiveState::Active),
        }
    }

    async fn handle_runner_failure(
        &self,
        manifest: &WorkerJobManifest,
        cancel: &CancellationToken,
        shutdown_triggered: bool,
        lease_lost: bool,
        upload_started: bool,
        failure: RunnerFailure,
    ) -> CoreResult<WorkerCompletionReport> {
        let active_state = self.control.check_video_active(&manifest.job_id).await;
        if matches!(active_state, Ok(WorkerActiveState::AlreadyReady)) {
            let _ = self.control.commit_already_ready(&manifest.job_id).await;
            return Ok(WorkerCompletionReport::default());
        }

        let deleted_remotely = matches!(active_state, Ok(WorkerActiveState::Cancelled));
        if lease_lost && !deleted_remotely {
            // Another worker reclaimed the job lease; stop local work cleanly without
            // mutating remote uploads, job status, or cancellation flags.
            return Err(CoreError::Conflict(
                "worker lease lost during transcode execution".into(),
            ));
        }

        if upload_started || deleted_remotely {
            let _ = self
                .control
                .cleanup_partial_uploads(&manifest.job_id, manifest, false)
                .await;
        }

        if !deleted_remotely && (failure.defer_lease_after.is_some() || shutdown_triggered) {
            let _ = self
                .control
                .release_lease(
                    &manifest.job_id,
                    "released job lease back to pending queue (shutdown or staging deferral)",
                    failure.defer_lease_after,
                )
                .await;
            return Err(CoreError::Cancelled);
        }

        let is_cancelled = matches!(failure.err, CoreError::Cancelled)
            || cancel.is_cancelled()
            || deleted_remotely;
        if is_cancelled {
            let _ = self
                .control
                .cancel_job(&manifest.job_id, "job cancelled or parent video deleted")
                .await;
            return Err(CoreError::Cancelled);
        }

        let err_msg = failure.err.to_string();
        let retryable = !matches!(
            failure.err,
            CoreError::Validation(_) | CoreError::QuotaExceeded(_)
        );
        if let Err(CoreError::Cancelled) = self
            .control
            .fail(&manifest.job_id, &err_msg, retryable)
            .await
        {
            return Err(CoreError::Cancelled);
        }
        Err(failure.err)
    }
}

impl MediaPipelineRunner {
    async fn check_staging_headroom_async(
        &self,
        estimated_source_bytes: u64,
        source_desc: &str,
    ) -> Result<(), RunnerFailure> {
        let probe = Arc::clone(&self.disk_probe);
        let dir = self.config.raw_staging_dir.clone();
        let min_free = self.config.min_free_staging_bytes;
        let has_headroom = tokio::task::spawn_blocking(move || {
            crate::disk::has_staging_headroom_for_job(
                probe.as_ref(),
                &dir,
                estimated_source_bytes,
                min_free,
            )
        })
        .await
        .ok()
        .and_then(Result::ok);

        if matches!(has_headroom, Some(false)) {
            self.metrics.record_worker_staging_pressure(true);
            let defer_secs = u64::try_from(self.config.retry_after_secs.clamp(5, 60)).unwrap_or(15);
            return Err(RunnerFailure {
                err: CoreError::Storage(format!(
                    "insufficient staging disk space for {estimated_source_bytes} byte {source_desc}"
                )),
                defer_lease_after: Some(Duration::from_secs(defer_secs)),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod headroom_tests {
    use super::*;
    use crate::control_client::PresignedUploadTarget;
    use stream_core::{StagingDiskProbe, WorkerHeartbeatRequest};

    struct LowDiskProbe(u64);
    impl StagingDiskProbe for LowDiskProbe {
        fn free_bytes(&self, _path: &Path) -> CoreResult<u64> {
            Ok(self.0)
        }
    }

    #[test]
    fn check_staging_headroom_enforces_chunk_and_stitch_thresholds() {
        let low = LowDiskProbe(128);
        assert!(
            !crate::disk::has_staging_headroom_for_job(&low, Path::new("/tmp"), 512, 1024).unwrap()
        );
        let ok = LowDiskProbe(8 * 1024);
        assert!(
            crate::disk::has_staging_headroom_for_job(&ok, Path::new("/tmp"), 512, 1024).unwrap()
        );
    }

    #[tokio::test]
    async fn lease_loss_on_heartbeat_returns_conflict_without_cancelling_or_cleaning_remote_job() {
        use std::sync::atomic::AtomicUsize;

        #[derive(Default)]
        struct ConflictHeartbeatControl {
            cancel_calls: AtomicUsize,
            fail_calls: AtomicUsize,
            cleanup_calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl WorkerControlClient for ConflictHeartbeatControl {
            async fn claim_next(
                &self,
                _cap: &WorkerCapabilities,
            ) -> CoreResult<Option<WorkerJobManifest>> {
                Ok(None)
            }
            async fn claim_by_id(
                &self,
                _job_id: &str,
                _cap: &WorkerCapabilities,
            ) -> CoreResult<Option<WorkerJobManifest>> {
                Ok(None)
            }
            async fn heartbeat(
                &self,
                _job_id: &str,
                _req: &WorkerHeartbeatRequest,
            ) -> CoreResult<stream_core::WorkerHeartbeatResponse> {
                Err(CoreError::Conflict(
                    "lease stolen by newer generation".into(),
                ))
            }
            async fn presign_uploads(
                &self,
                _job_id: &str,
                _keys: &[String],
            ) -> CoreResult<Vec<PresignedUploadTarget>> {
                Ok(Vec::new())
            }
            async fn report_progress(
                &self,
                _job_id: &str,
                _pct: u8,
                _stage: &str,
            ) -> CoreResult<()> {
                Ok(())
            }
            async fn complete(
                &self,
                _job_id: &str,
                _report: &WorkerCompletionReport,
            ) -> CoreResult<()> {
                Ok(())
            }
            async fn fail(&self, _job_id: &str, _err: &str, _retryable: bool) -> CoreResult<()> {
                self.fail_calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            async fn cancel_job(&self, _job_id: &str, _reason: &str) -> CoreResult<()> {
                self.cancel_calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            async fn cleanup_partial_uploads(
                &self,
                _job_id: &str,
                _manifest: &WorkerJobManifest,
                _cmaf_only: bool,
            ) -> CoreResult<()> {
                self.cleanup_calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }

        struct NoopInspector;
        #[async_trait::async_trait]
        impl stream_core::MediaInspector for NoopInspector {
            async fn probe(&self, _input: &Path) -> CoreResult<stream_core::MediaProbe> {
                unreachable!()
            }
        }
        struct NoopTranscoder;
        #[async_trait::async_trait]
        impl stream_core::TranscodeEngine for NoopTranscoder {
            async fn transcode(
                &self,
                _req: stream_core::TranscodeRequest,
                _progress: stream_core::ProgressSink,
                _cancel: CancellationToken,
            ) -> CoreResult<stream_core::TranscodeArtifacts> {
                unreachable!()
            }
        }
        struct NoopPackager;
        #[async_trait::async_trait]
        impl stream_core::Packager for NoopPackager {
            async fn package(
                &self,
                _req: stream_core::PackageRequest,
                _cancel: CancellationToken,
            ) -> CoreResult<stream_core::PackageArtifacts> {
                unreachable!()
            }
        }

        let control = Arc::new(ConflictHeartbeatControl::default());
        let manifest = WorkerJobManifest {
            job_id: "job_lease_lost_1".into(),
            video_id: "vid_lease_lost_1".into(),
            storage_location: "local".into(),
            source_key: "uploads/raw.mp4".into(),
            source_ext: "mp4".into(),
            source_size_bytes: Some(1024),
            attempt: 1,
            lease_token: "tok".into(),
            lease_secs: 30,
            ..WorkerJobManifest::default()
        };
        let mut cfg = MediaRunnerConfig::from_app_and_worker(
            &stream_core::AppConfig::default(),
            &crate::WorkerConfig::default(),
            "w1",
        );
        cfg.max_concurrent_jobs = 1;
        let cancel = CancellationToken::new();
        let active_jobs = Arc::new(AtomicU32::new(1));
        let mut hb = RunnerHeartbeatGuard::spawn(
            control.clone(),
            manifest.clone(),
            cfg.clone(),
            Arc::new(LowDiskProbe(10 * 1024 * 1024)),
            active_jobs,
            Duration::from_millis(15),
            cancel.clone(),
        );
        tokio::time::timeout(Duration::from_secs(2), cancel.cancelled())
            .await
            .expect("heartbeat 409 conflict must cancel local token promptly");
        hb.stop_and_await().await;
        assert!(hb.is_lease_lost());

        let runner = MediaPipelineRunner::new(
            control.clone(),
            Arc::new(NoopInspector),
            Arc::new(NoopTranscoder),
            Arc::new(NoopPackager),
            cfg,
        );
        let err = runner
            .handle_runner_failure(
                &manifest,
                &cancel,
                false,
                hb.is_lease_lost(),
                true,
                RunnerFailure::plain(CoreError::Cancelled),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::Conflict(_)), "got {err:?}");
        assert_eq!(control.cancel_calls.load(Ordering::SeqCst), 0);
        assert_eq!(control.fail_calls.load(Ordering::SeqCst), 0);
        assert_eq!(control.cleanup_calls.load(Ordering::SeqCst), 0);
    }
}
