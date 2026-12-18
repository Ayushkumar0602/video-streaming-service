//! Database-free, secret-free media transcoding & packaging runner backed by [`WorkerControlClient`].

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use stream_core::{
    built_in_profiles, new_id, resolve_effective_packaging_layout, AbrProfile, AccelMode,
    AppConfig, ChunkFanoutItem, ChunkOutputTrack, ConcatChunksRequest, ConcatRungSpec, CoreError,
    CoreResult, DetectedEncoder, DistributedChunkMeta, DistributedJobKind, MediaInspector,
    MetricsRecorder, NoopMetricsRecorder, PackageArtifacts, PackageRequest, Packager, ProgressSink,
    SplitChunksRequest, StagingDiskProbe, StorageKeys, TranscodeArtifacts, TranscodeEngine,
    TranscodeRequest, TranscoderConfig, WorkerCapabilities, WorkerChunkCompleteRequest,
    WorkerChunkFanoutRequest, WorkerCompletionReport, WorkerHeartbeatRequest,
    WorkerHeartbeatStatus, WorkerJobManifest, WorkerPresignedDownloadTarget,
};
use stream_media::{
    can_remux_compatible_rung_with_constraints, max_fps_exceeds_cap, AbrLadderPlanner,
    FfprobeInspector,
};
use tokio::sync::{mpsc, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::control_client::{
    HttpObjectTransfer, PresignedUploadTarget, WorkerActiveState, WorkerControlClient,
    WorkerTransferAdapter,
};
use crate::disk::OsStagingDiskProbe;
use crate::orchestrator::WorkerConfig;
use crate::CancellationRegistry;

const MAX_CONCURRENT_ARTIFACT_UPLOADS: usize = 8;
const STREAM_UPLOADER_CHANNEL_CAPACITY: usize = 32;
const STREAM_UPLOADER_PRESIGN_BATCH_SIZE: usize = 32;
const MAX_PRESIGN_BATCH_SIZE: usize = 1000;

/// Upload ordering phase enforcing `Media -> Playlist -> RootManifest` barriers so
/// HLS/DASH playlists and root manifests are never published before their referenced segments.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum UploadPhase {
    Media = 1,
    Playlist = 2,
    RootManifest = 3,
}

/// Single staged artifact queued into [`StreamArtifactUploader`].
#[derive(Debug, Clone)]
pub struct ArtifactUploadItem {
    pub key: String,
    pub path: PathBuf,
    pub phase: UploadPhase,
}

/// Tuning parameters for [`StreamArtifactUploader`].
#[derive(Debug, Clone, Copy)]
pub struct StreamUploaderConfig {
    pub max_concurrency: usize,
    pub channel_capacity: usize,
    pub presign_batch_size: usize,
}

impl Default for StreamUploaderConfig {
    fn default() -> Self {
        Self {
            max_concurrency: MAX_CONCURRENT_ARTIFACT_UPLOADS,
            channel_capacity: STREAM_UPLOADER_CHANNEL_CAPACITY,
            presign_batch_size: STREAM_UPLOADER_PRESIGN_BATCH_SIZE,
        }
    }
}

#[derive(Clone)]
struct UploadProgressTracker {
    control: Arc<dyn WorkerControlClient>,
    job_id: String,
    total_files: Arc<AtomicUsize>,
    completed_files: Arc<AtomicUsize>,
    last_upload_pct: Arc<AtomicU8>,
    enabled: Arc<AtomicBool>,
}

impl UploadProgressTracker {
    fn new(control: Arc<dyn WorkerControlClient>, job_id: String) -> Self {
        Self {
            control,
            job_id,
            total_files: Arc::new(AtomicUsize::new(0)),
            completed_files: Arc::new(AtomicUsize::new(0)),
            last_upload_pct: Arc::new(AtomicU8::new(90)),
            enabled: Arc::new(AtomicBool::new(false)),
        }
    }

    async fn enable_with_total(&self, total_files: usize) {
        self.total_files
            .store(total_files.max(1), Ordering::Release);
        self.enabled.store(true, Ordering::Release);
        let _ = self
            .control
            .report_progress(&self.job_id, 90, "uploading_artifacts")
            .await;
    }

    async fn record_completed(&self) {
        let done = self.completed_files.fetch_add(1, Ordering::AcqRel) + 1;
        if !self.enabled.load(Ordering::Acquire) {
            return;
        }
        let total = self.total_files.load(Ordering::Acquire).max(1);
        let pct = (90 + ((done.min(total) * 9) / total)) as u8;
        let prev = self.last_upload_pct.load(Ordering::Acquire);
        if pct > prev
            && self
                .last_upload_pct
                .compare_exchange(prev, pct, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            let _ = self
                .control
                .report_progress(&self.job_id, pct.min(99), "uploading_artifacts")
                .await;
        }
    }
}

enum UploaderMsg {
    Upload(ArtifactUploadItem),
}

#[derive(Debug, Clone)]
enum TerminalFailure {
    Cancelled,
    Other(String),
}

impl TerminalFailure {
    fn from_error(err: &CoreError) -> Self {
        match err {
            CoreError::Cancelled => Self::Cancelled,
            other => Self::Other(other.to_string()),
        }
    }

    fn into_error(self) -> CoreError {
        match self {
            Self::Cancelled => CoreError::Cancelled,
            Self::Other(msg) => CoreError::Storage(msg),
        }
    }
}

/// Bounded streaming artifact uploader backed by a bounded `mpsc` queue, incremental
/// `presign_uploads` batching, a bounded worker pool, and strict phase barriers.
pub struct StreamArtifactUploader {
    tx: Option<mpsc::Sender<UploaderMsg>>,
    upload_cancel: CancellationToken,
    external_cancel: CancellationToken,
    handle: Option<JoinHandle<CoreResult<()>>>,
    terminal_failure: Option<TerminalFailure>,
}

impl StreamArtifactUploader {
    /// Spawns a [`StreamArtifactUploader`] coordinator + bounded upload worker pool.
    pub fn spawn(
        control: Arc<dyn WorkerControlClient>,
        transfer: Arc<dyn WorkerTransferAdapter>,
        manifest: Arc<WorkerJobManifest>,
        config: StreamUploaderConfig,
        cancel: CancellationToken,
    ) -> Self {
        Self::spawn_inner(control, transfer, manifest, config, cancel, None)
    }

    fn spawn_with_progress(
        control: Arc<dyn WorkerControlClient>,
        transfer: Arc<dyn WorkerTransferAdapter>,
        manifest: Arc<WorkerJobManifest>,
        config: StreamUploaderConfig,
        cancel: CancellationToken,
        progress: UploadProgressTracker,
    ) -> Self {
        Self::spawn_inner(control, transfer, manifest, config, cancel, Some(progress))
    }

    fn spawn_inner(
        control: Arc<dyn WorkerControlClient>,
        transfer: Arc<dyn WorkerTransferAdapter>,
        manifest: Arc<WorkerJobManifest>,
        config: StreamUploaderConfig,
        cancel: CancellationToken,
        progress: Option<UploadProgressTracker>,
    ) -> Self {
        let max_concurrency = config.max_concurrency.max(1);
        let channel_capacity = config.channel_capacity.max(1);
        let presign_batch_size = config.presign_batch_size.clamp(1, MAX_PRESIGN_BATCH_SIZE);
        let (tx, rx) = mpsc::channel(channel_capacity);
        let upload_cancel = cancel.child_token();
        let task_upload_cancel = upload_cancel.clone();
        let task_external_cancel = cancel.clone();

        let handle = tokio::spawn(async move {
            run_stream_uploader_coordinator(
                control,
                transfer,
                manifest,
                rx,
                max_concurrency,
                presign_batch_size,
                task_external_cancel,
                task_upload_cancel,
                progress,
            )
            .await
        });

        Self {
            tx: Some(tx),
            upload_cancel,
            external_cancel: cancel,
            handle: Some(handle),
            terminal_failure: None,
        }
    }

    /// Checks whether the background coordinator has already terminated with an error before
    /// starting a new pipeline stage.
    async fn ensure_running(&mut self) -> CoreResult<()> {
        if let Some(ref failure) = self.terminal_failure {
            return Err(failure.clone().into_error());
        }
        if self.handle.as_ref().is_some_and(JoinHandle::is_finished) {
            return Err(self.shutdown_on_cancel_or_error().await);
        }
        Ok(())
    }

    /// Enqueues an artifact for presigning and upload, applying backpressure if the bounded
    /// channel is full and surfacing any prior worker/presign failure immediately.
    pub async fn enqueue(&mut self, item: ArtifactUploadItem) -> CoreResult<()> {
        if let Some(ref failure) = self.terminal_failure {
            return Err(failure.clone().into_error());
        }
        if self.external_cancel.is_cancelled() {
            return Err(self.shutdown_on_cancel_or_error().await);
        }
        let Some(ref tx) = self.tx else {
            return Err(CoreError::Storage(
                "artifact uploader already finished or aborted".to_string(),
            ));
        };

        let send_res = tokio::select! {
            biased;
            _ = self.external_cancel.cancelled() => Err(()),
            res = tx.send(UploaderMsg::Upload(item)) => res.map_err(|_| ()),
        };

        if send_res.is_err() {
            return Err(self.shutdown_on_cancel_or_error().await);
        }
        Ok(())
    }

    /// Signals completion of artifact submission, drains all queued phases in order, and
    /// awaits clean shutdown of every worker task.
    pub async fn finish(mut self) -> CoreResult<()> {
        drop(self.tx.take());
        if let Some(failure) = self.terminal_failure.take() {
            return Err(failure.into_error());
        }
        let Some(handle) = self.handle.take() else {
            return Ok(());
        };
        match handle.await {
            Ok(res) => res,
            Err(join_err) => Err(CoreError::Storage(format!(
                "artifact uploader coordinator task panicked: {join_err}"
            ))),
        }
    }

    /// Cancels all in-flight uploads and awaits clean worker shutdown (e.g., if packaging fails).
    pub async fn abort(mut self) {
        self.upload_cancel.cancel();
        drop(self.tx.take());
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }

    async fn shutdown_on_cancel_or_error(&mut self) -> CoreError {
        self.upload_cancel.cancel();
        drop(self.tx.take());
        let err = if let Some(handle) = self.handle.take() {
            match handle.await {
                Ok(Err(err)) => err,
                Ok(Ok(())) => {
                    if self.external_cancel.is_cancelled() {
                        CoreError::Cancelled
                    } else {
                        CoreError::Storage("artifact uploader stopped unexpectedly".to_string())
                    }
                }
                Err(join_err) => CoreError::Storage(format!(
                    "artifact uploader coordinator task panicked: {join_err}"
                )),
            }
        } else if let Some(ref failure) = self.terminal_failure {
            return failure.clone().into_error();
        } else if self.external_cancel.is_cancelled() {
            CoreError::Cancelled
        } else {
            CoreError::Storage("artifact uploader stopped unexpectedly".to_string())
        };
        self.terminal_failure = Some(TerminalFailure::from_error(&err));
        err
    }
}

impl Drop for StreamArtifactUploader {
    fn drop(&mut self) {
        self.upload_cancel.cancel();
        drop(self.tx.take());
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_stream_uploader_coordinator(
    control: Arc<dyn WorkerControlClient>,
    transfer: Arc<dyn WorkerTransferAdapter>,
    manifest: Arc<WorkerJobManifest>,
    mut rx: mpsc::Receiver<UploaderMsg>,
    max_concurrency: usize,
    presign_batch_size: usize,
    external_cancel: CancellationToken,
    upload_cancel: CancellationToken,
    progress: Option<UploadProgressTracker>,
) -> CoreResult<()> {
    let mut current_phase: Option<UploadPhase> = None;
    let mut pending_presign: Vec<ArtifactUploadItem> = Vec::new();
    let mut presigned_queue: VecDeque<(ArtifactUploadItem, PresignedUploadTarget)> =
        VecDeque::new();
    let mut held_next_phase: Option<ArtifactUploadItem> = None;
    let mut workers: JoinSet<CoreResult<()>> = JoinSet::new();
    let mut first_err: Option<CoreError> = None;
    let mut rx_closed = false;

    loop {
        if external_cancel.is_cancelled() {
            if first_err.is_none() {
                first_err = Some(CoreError::Cancelled);
            }
            break;
        }
        if first_err.is_some() {
            break;
        }

        if held_next_phase.is_none() && !rx_closed && presigned_queue.len() < presign_batch_size {
            while pending_presign.len() < presign_batch_size {
                match rx.try_recv() {
                    Ok(UploaderMsg::Upload(item)) => match current_phase {
                        None => {
                            current_phase = Some(item.phase);
                            pending_presign.push(item);
                        }
                        Some(cur) if item.phase == cur => {
                            pending_presign.push(item);
                        }
                        Some(cur) if item.phase > cur => {
                            held_next_phase = Some(item);
                            break;
                        }
                        Some(cur) => {
                            first_err = Some(CoreError::Validation(format!(
                                "upload phase regression from {cur:?} to {:?}",
                                item.phase
                            )));
                            break;
                        }
                    },
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        rx_closed = true;
                        break;
                    }
                }
            }
        }

        if first_err.is_some() {
            break;
        }

        if !pending_presign.is_empty() {
            let batch = std::mem::take(&mut pending_presign);
            match presign_batch_cancellable(
                control.as_ref(),
                &manifest.job_id,
                batch,
                &external_cancel,
                &upload_cancel,
                &mut workers,
            )
            .await
            {
                Ok(paired) => presigned_queue.extend(paired),
                Err(err) => {
                    first_err = Some(err);
                    break;
                }
            }
        }

        while workers.len() < max_concurrency {
            let Some((item, target)) = presigned_queue.pop_front() else {
                break;
            };
            let task_transfer = Arc::clone(&transfer);
            let task_manifest = Arc::clone(&manifest);
            let task_cancel = upload_cancel.clone();
            let task_progress = progress.clone();
            workers.spawn(async move {
                task_transfer
                    .upload_file(&task_manifest, &target, &item.path, &task_cancel)
                    .await?;
                if let Some(ref tracker) = task_progress {
                    tracker.record_completed().await;
                }
                Ok(())
            });
        }

        if held_next_phase.is_some() {
            if pending_presign.is_empty() && presigned_queue.is_empty() && workers.is_empty() {
                let next = held_next_phase
                    .take()
                    .expect("held_next_phase checked above");
                current_phase = Some(next.phase);
                pending_presign.push(next);
                continue;
            }
        } else if rx_closed
            && pending_presign.is_empty()
            && presigned_queue.is_empty()
            && workers.is_empty()
        {
            break;
        }

        let accept_rx =
            !rx_closed && held_next_phase.is_none() && presigned_queue.len() < presign_batch_size;

        tokio::select! {
            biased;
            _ = external_cancel.cancelled() => {
                first_err = Some(CoreError::Cancelled);
                break;
            }
            _ = upload_cancel.cancelled() => {
                if first_err.is_none() {
                    first_err = Some(CoreError::Cancelled);
                }
                break;
            }
            Some(join_res) = workers.join_next(), if !workers.is_empty() => {
                if let Err(err) = extract_worker_result(join_res) {
                    first_err = Some(err);
                    break;
                }
            }
            maybe_msg = rx.recv(), if accept_rx => match maybe_msg {
                Some(UploaderMsg::Upload(item)) => {
                    match current_phase {
                        None => {
                            current_phase = Some(item.phase);
                            pending_presign.push(item);
                        }
                        Some(cur) if item.phase == cur => {
                            pending_presign.push(item);
                        }
                        Some(cur) if item.phase > cur => {
                            held_next_phase = Some(item);
                        }
                        Some(cur) => {
                            first_err = Some(CoreError::Validation(format!(
                                "upload phase regression from {cur:?} to {:?}",
                                item.phase
                            )));
                            break;
                        }
                    }
                }
                None => {
                    rx_closed = true;
                }
            }
        }
    }

    rx.close();
    if let Some(err) = first_err {
        upload_cancel.cancel();
        while workers.join_next().await.is_some() {}
        return Err(err);
    }

    Ok(())
}

fn extract_worker_result(
    join_res: Result<CoreResult<()>, tokio::task::JoinError>,
) -> CoreResult<()> {
    match join_res {
        Ok(res) => res,
        Err(join_err) => {
            if join_err.is_cancelled() {
                Err(CoreError::Cancelled)
            } else {
                Err(CoreError::Storage(format!(
                    "artifact upload task panicked: {join_err}"
                )))
            }
        }
    }
}

async fn presign_batch_cancellable(
    control: &dyn WorkerControlClient,
    job_id: &str,
    batch: Vec<ArtifactUploadItem>,
    external_cancel: &CancellationToken,
    upload_cancel: &CancellationToken,
    workers: &mut JoinSet<CoreResult<()>>,
) -> CoreResult<Vec<(ArtifactUploadItem, PresignedUploadTarget)>> {
    let keys: Vec<String> = batch.iter().map(|item| item.key.clone()).collect();
    let presign_fut = control.presign_uploads(job_id, &keys);
    tokio::pin!(presign_fut);

    let targets = loop {
        tokio::select! {
            biased;
            _ = external_cancel.cancelled() => return Err(CoreError::Cancelled),
            _ = upload_cancel.cancelled() => return Err(CoreError::Cancelled),
            Some(join_res) = workers.join_next(), if !workers.is_empty() => {
                extract_worker_result(join_res)?;
            }
            res = &mut presign_fut => {
                break res?;
            }
        }
    };

    let target_map: HashMap<String, PresignedUploadTarget> =
        targets.into_iter().map(|t| (t.key.clone(), t)).collect();
    let mut paired = Vec::with_capacity(batch.len());
    for item in batch {
        let target = target_map.get(&item.key).cloned().ok_or_else(|| {
            CoreError::Storage(format!(
                "control plane presign_uploads omitted target for key '{}'",
                item.key
            ))
        })?;
        paired.push((item, target));
    }
    Ok(paired)
}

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

    async fn run_manifest_pipeline(
        &self,
        manifest: &WorkerJobManifest,
        cancel: &CancellationToken,
        heartbeat: &mut RunnerHeartbeatGuard,
        staging_dir: &Path,
        upload_started: &mut bool,
    ) -> Result<Option<WorkerCompletionReport>, RunnerFailure> {
        let job_kind = manifest
            .parsed_job_kind()
            .map_err(RunnerFailure::plain)?;
        match job_kind {
            DistributedJobKind::Chunk => {
                return self
                    .run_chunk_pipeline(manifest, cancel, heartbeat, staging_dir, upload_started)
                    .await;
            }
            DistributedJobKind::Stitch => {
                return self
                    .run_stitch_pipeline(manifest, cancel, heartbeat, staging_dir, upload_started)
                    .await;
            }
            DistributedJobKind::Full | DistributedJobKind::Split => {}
        }

        match self.check_active_state(manifest, cancel, heartbeat).await? {
            WorkerActiveState::AlreadyReady => return Ok(None),
            WorkerActiveState::Cancelled => return Err(RunnerFailure::plain(CoreError::Cancelled)),
            WorkerActiveState::Active => {}
        }

        let unknown_source_floor = self.config.min_free_staging_bytes / 4;
        let est_source_bytes = self
            .transfer
            .source_size(manifest)
            .await
            .unwrap_or(unknown_source_floor);
        self.check_staging_headroom_async(
            est_source_bytes,
            &format!("source '{}'", manifest.source_key),
        )
        .await?;

        let input_ext = sanitize_extension(&manifest.source_ext);
        let input_path = staging_dir.join(format!("input.{input_ext}"));
        let input_path_cleanup = input_path.clone();
        let mut stage_timings_ms = HashMap::new();

        // Stage 1: Download / hardlink source media
        let download_started = std::time::Instant::now();
        self.stage_source_with_progress(manifest, &input_path, cancel)
            .await
            .map_err(RunnerFailure::plain)?;
        let dl_ms = u64::try_from(download_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("download".to_string(), dl_ms);
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "download", dl_ms)
            .await;

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        // Stage 2: Probe
        let _ = self
            .control
            .report_progress(&manifest.job_id, 12, "probing")
            .await;
        let probe_started = std::time::Instant::now();
        let probe = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(RunnerFailure::plain(CoreError::Cancelled)),
            res = self.inspector.probe_with_cancel(&input_path, cancel.clone()) => res.map_err(RunnerFailure::plain)?,
        };
        let probe_ms = u64::try_from(probe_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("probe".to_string(), probe_ms);
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "probe", probe_ms)
            .await;

        if let Some(max_duration_secs) = manifest.max_video_duration_secs {
            if probe.duration_secs.is_finite() && probe.duration_secs > max_duration_secs as f64 {
                return Err(RunnerFailure::plain(CoreError::QuotaExceeded(format!(
                    "video duration {:.2}s exceeds tenant quota max_video_duration_secs ({max_duration_secs}s)",
                    probe.duration_secs
                ))));
            }
        }
        if let Some(max_source_pixels) = manifest.max_source_pixels {
            let display_pixels =
                u64::from(probe.display_width).saturating_mul(u64::from(probe.display_height));
            let raw_pixels = u64::from(probe.width).saturating_mul(u64::from(probe.height));
            let (source_pixels, log_w, log_h) = if display_pixels >= raw_pixels {
                (display_pixels, probe.display_width, probe.display_height)
            } else {
                (raw_pixels, probe.width, probe.height)
            };
            if source_pixels > max_source_pixels {
                return Err(RunnerFailure::plain(CoreError::QuotaExceeded(format!(
                    "source resolution {log_w}x{log_h} ({source_pixels} pixels) exceeds tenant quota max_source_pixels ({max_source_pixels})"
                ))));
            }
        }

        // Stage 3: ABR ladder plan + Transcode
        let effective_transcoder = self.build_effective_transcoder_config(manifest, probe.fps);
        let profiles: Vec<AbrProfile> = if manifest.transcode.profiles.is_empty() {
            built_in_profiles()
                .into_iter()
                .filter(|p| matches!(p.name.as_str(), "360p" | "480p" | "720p" | "1080p"))
                .collect()
        } else {
            manifest.transcode.profiles.clone()
        };
        let plan = AbrLadderPlanner::plan(&probe, &profiles, &effective_transcoder)
            .map_err(RunnerFailure::plain)?;
        let planned_profiles: Vec<AbrProfile> =
            plan.rungs.iter().map(|r| r.profile.clone()).collect();

        let max_fps_blocks_remux = max_fps_exceeds_cap(probe.fps, effective_transcoder.max_fps);
        let remux_candidate = !max_fps_blocks_remux
            && effective_transcoder.remux_if_compatible
            && plan.rungs.len() == 1;
        let remux_only = if remux_candidate {
            let constraints = FfprobeInspector::new()
                .probe_remux_constraints(&input_path, cancel)
                .await;
            can_remux_compatible_rung_with_constraints(
                &probe,
                &plan.rungs[0],
                constraints,
                effective_transcoder.segment_duration_secs,
            )
        } else {
            false
        };
        let should_try_distributed = !remux_only
            && manifest.transcode.distributed_chunking
            && probe.duration_secs.is_finite()
            && probe.duration_secs >= manifest.transcode.distributed_split_min_secs as f64;

        if should_try_distributed
            && self
                .try_run_distributed_split(
                    manifest,
                    &input_path,
                    &probe,
                    &profiles,
                    &effective_transcoder,
                    &mut stage_timings_ms,
                    cancel,
                    heartbeat,
                    staging_dir,
                    upload_started,
                )
                .await?
        {
            return Ok(None);
        }

        let _ = self
            .control
            .report_progress(&manifest.job_id, 15, "transcoding")
            .await;
        let transcode_dir = staging_dir.join("transcoded");
        let transcode_dir_cleanup = transcode_dir.clone();
        let transcode_started = std::time::Instant::now();
        let transcode_artifacts = self
            .run_transcode_with_progress(
                &manifest.job_id,
                TranscodeRequest {
                    video_id: manifest.video_id.clone(),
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
                    max_fps: effective_transcoder.max_fps,
                    encryption: None,
                },
                cancel,
            )
            .await
            .map_err(RunnerFailure::plain)?;
        let tx_ms = u64::try_from(transcode_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("transcode".to_string(), tx_ms);
        let _ = tokio::fs::remove_file(&input_path_cleanup).await;
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "transcode", tx_ms)
            .await;

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        // Resolve Stage 3 upload keys before spawning the uploader so key-validation errors
        // never abort an active coordinator via Drop without draining workers cleanly.
        let mut uploaded_poster_key = None;
        let mut pre_media_items = Vec::new();
        if let Some(poster) = transcode_artifacts.poster_path.as_deref() {
            if tokio::fs::try_exists(poster).await.unwrap_or(false) {
                let poster_key = StorageKeys::poster_thumbnail(&manifest.video_id)
                    .map_err(RunnerFailure::plain)?;
                uploaded_poster_key = Some(poster_key.clone());
                pre_media_items.push(ArtifactUploadItem {
                    key: poster_key,
                    path: poster.to_path_buf(),
                    phase: UploadPhase::Media,
                });
            }
        }

        if let Some(sprite) = transcode_artifacts.storyboard_sprite_path.as_deref() {
            if tokio::fs::try_exists(sprite).await.unwrap_or(false) {
                let sprite_key = StorageKeys::storyboard_sprite(&manifest.video_id)
                    .map_err(RunnerFailure::plain)?;
                pre_media_items.push(ArtifactUploadItem {
                    key: sprite_key,
                    path: sprite.to_path_buf(),
                    phase: UploadPhase::Media,
                });
            }
        }

        let mut uploaded_storyboard_key = None;
        let mut vtt_playlist_item = None;
        if let Some(vtt) = transcode_artifacts.storyboard_vtt_path.as_deref() {
            if tokio::fs::try_exists(vtt).await.unwrap_or(false) {
                let vtt_key = StorageKeys::storyboard_vtt(&manifest.video_id)
                    .map_err(RunnerFailure::plain)?;
                uploaded_storyboard_key = Some(vtt_key.clone());
                vtt_playlist_item = Some(ArtifactUploadItem {
                    key: vtt_key,
                    path: vtt.to_path_buf(),
                    phase: UploadPhase::Playlist,
                });
            }
        }

        // Retry attempts (`attempt > 1`) MUST clear stale CMAF artifacts strictly BEFORE
        // `*upload_started = true` and before pushing any new artifacts for this attempt.
        if manifest.attempt > 1 {
            let _ = self
                .control
                .cleanup_partial_uploads(&manifest.job_id, manifest, true)
                .await;
        }

        let manifest_arc = Arc::new(manifest.clone());
        let upload_progress =
            UploadProgressTracker::new(Arc::clone(&self.control), manifest.job_id.clone());
        let mut uploader = StreamArtifactUploader::spawn_with_progress(
            Arc::clone(&self.control),
            Arc::clone(&self.transfer),
            Arc::clone(&manifest_arc),
            StreamUploaderConfig::default(),
            cancel.clone(),
            upload_progress.clone(),
        );

        let pre_submitted_media_count = pre_media_items.len();
        if !pre_media_items.is_empty() {
            *upload_started = true;
            for item in pre_media_items {
                if let Err(err) = uploader.enqueue(item).await {
                    uploader.abort().await;
                    return Err(RunnerFailure::plain(err));
                }
            }
        }

        // Stage 4: Package using pre-derived per-job encryption spec (zero STREAM_MASTER_KEY)
        let _ = self
            .control
            .report_progress(&manifest.job_id, 88, "packaging")
            .await;
        let encryption = match manifest
            .encryption
            .as_ref()
            .map(|spec| spec.to_encryption_spec())
            .transpose()
        {
            Ok(enc) => enc.flatten(),
            Err(err) => {
                uploader.abort().await;
                return Err(RunnerFailure::plain(err));
            }
        };
        let is_encrypted = encryption.is_some();
        let cmaf_dir = staging_dir.join("cmaf");
        let package_started = std::time::Instant::now();
        let pkg_artifacts = match self
            .packager
            .package(
                PackageRequest {
                    video_id: manifest.video_id.clone(),
                    tracks: transcode_artifacts.tracks.clone(),
                    output_dir: cmaf_dir,
                    manifest_mode: manifest.transcode.manifest_mode,
                    packager: manifest.transcode.packager,
                    packaging_layout: resolve_effective_packaging_layout(
                        manifest.transcode.manifest_mode,
                        manifest.transcode.packaging_layout,
                    ),
                    segment_duration_secs: effective_transcoder.segment_duration_secs,
                    encryption,
                },
                cancel.clone(),
            )
            .await
        {
            Ok(artifacts) => artifacts,
            Err(err) => {
                uploader.abort().await;
                return Err(RunnerFailure::plain(err));
            }
        };
        // Eagerly reclaim intermediate transcoded MP4 tracks before Stage 5 uploads to lower peak staging disk usage.
        for track in &transcode_artifacts.tracks {
            let _ = tokio::fs::remove_file(&track.file_path).await;
        }
        let pkg_ms = u64::try_from(package_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("package".to_string(), pkg_ms);
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "package", pkg_ms)
            .await;

        match self.check_active_state(manifest, cancel, heartbeat).await {
            Ok(WorkerActiveState::AlreadyReady) => {
                uploader.abort().await;
                return Ok(None);
            }
            Ok(WorkerActiveState::Cancelled) => {
                uploader.abort().await;
                return Err(RunnerFailure::plain(CoreError::Cancelled));
            }
            Ok(WorkerActiveState::Active) => {}
            Err(err) => {
                uploader.abort().await;
                return Err(err);
            }
        }

        // Stage 5: Stream remaining CMAF segments, playlists, and root manifests in strict phases
        let upload_started_inst = std::time::Instant::now();
        if let Err(err) = self
            .stream_packaged_artifacts(
                manifest,
                &pkg_artifacts,
                vtt_playlist_item,
                pre_submitted_media_count,
                &upload_progress,
                upload_started,
                uploader,
            )
            .await
        {
            return Err(RunnerFailure::plain(err));
        }
        let up_ms = u64::try_from(upload_started_inst.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("upload".to_string(), up_ms);
        let _ = tokio::fs::remove_dir_all(&transcode_dir_cleanup).await;
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "upload", up_ms)
            .await;

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        // Stage 6: Stop heartbeat before committing completion to Control Plane
        heartbeat.stop_and_await().await;

        let report = WorkerCompletionReport {
            duration_secs: probe.duration_secs,
            source_width: probe.display_width,
            source_height: probe.display_height,
            has_dash: pkg_artifacts.has_dash,
            encryption_mode: if is_encrypted {
                "aes128".to_string()
            } else {
                "none".to_string()
            },
            storyboard_key: uploaded_storyboard_key,
            poster_key: uploaded_poster_key,
            renditions: pkg_artifacts.renditions,
            stage_timings_ms,
        };

        if let Err(err) = self.control.complete(&manifest.job_id, &report).await {
            if matches!(
                self.control.check_video_active(&manifest.job_id).await,
                Ok(WorkerActiveState::AlreadyReady)
            ) {
                let _ = self.control.commit_already_ready(&manifest.job_id).await;
                return Ok(None);
            }
            return Err(RunnerFailure::plain(err));
        }

        Ok(Some(report))
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_run_distributed_split(
        &self,
        manifest: &WorkerJobManifest,
        input_path: &Path,
        probe: &stream_core::MediaProbe,
        profiles: &[AbrProfile],
        effective_transcoder: &TranscoderConfig,
        stage_timings_ms: &mut HashMap<String, u64>,
        cancel: &CancellationToken,
        heartbeat: &mut RunnerHeartbeatGuard,
        staging_dir: &Path,
        upload_started: &mut bool,
    ) -> Result<bool, RunnerFailure> {
        let _ = self
            .control
            .report_progress(&manifest.job_id, 14, "splitting_chunks")
            .await;
        let split_dir = staging_dir.join("split");
        let split_dir_cleanup = split_dir.clone();
        let split_started = std::time::Instant::now();
        let split_artifacts = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(RunnerFailure::plain(CoreError::Cancelled)),
            res = self.transcoder.split_source_chunks(
                SplitChunksRequest {
                    video_id: manifest.video_id.clone(),
                    input_path: input_path.to_path_buf(),
                    output_dir: split_dir,
                    probe: probe.clone(),
                    profiles: profiles.to_vec(),
                    segment_duration_secs: effective_transcoder.segment_duration_secs,
                    keyframe_interval_secs: effective_transcoder.keyframe_interval_secs,
                    chunk_segment_secs: effective_transcoder.chunk_segment_secs,
                    chunk_max_parallel: effective_transcoder.chunk_max_parallel,
                    max_fps: effective_transcoder.max_fps,
                },
                cancel.clone(),
            ) => res.map_err(RunnerFailure::plain)?,
        };
        if split_artifacts.chunk_paths.len() <= 1 {
            let _ = tokio::fs::remove_dir_all(&split_dir_cleanup).await;
            return Ok(false);
        }
        let split_ms = u64::try_from(split_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("split".to_string(), split_ms);

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(true);
        }

        if manifest.attempt > 1 {
            let _ = self
                .control
                .cleanup_partial_uploads(&manifest.job_id, manifest, false)
                .await;
        }

        let mut upload_items = Vec::new();
        let mut chunk_source_keys = Vec::with_capacity(split_artifacts.chunk_paths.len());
        for (idx, chunk_path) in split_artifacts.chunk_paths.iter().enumerate() {
            let rel = format!("chunk_{idx:04}.mkv");
            let key = StorageKeys::chunk_intermediate(&manifest.video_id, &rel)
                .map_err(RunnerFailure::plain)?;
            chunk_source_keys.push((idx as u32, key.clone()));
            upload_items.push(ArtifactUploadItem {
                key,
                path: chunk_path.clone(),
                phase: UploadPhase::Media,
            });
        }

        let mut audio_key = None;
        if let Some(audio_path) = split_artifacts.audio_path.as_deref() {
            if tokio::fs::try_exists(audio_path).await.unwrap_or(false) {
                let key = StorageKeys::chunk_intermediate(&manifest.video_id, "audio.m4a")
                    .map_err(RunnerFailure::plain)?;
                audio_key = Some(key.clone());
                upload_items.push(ArtifactUploadItem {
                    key,
                    path: audio_path.to_path_buf(),
                    phase: UploadPhase::Media,
                });
            }
        }

        let mut poster_key = None;
        if let Some(poster_path) = split_artifacts.poster_path.as_deref() {
            if tokio::fs::try_exists(poster_path).await.unwrap_or(false) {
                let key = StorageKeys::poster_thumbnail(&manifest.video_id)
                    .map_err(RunnerFailure::plain)?;
                poster_key = Some(key.clone());
                upload_items.push(ArtifactUploadItem {
                    key,
                    path: poster_path.to_path_buf(),
                    phase: UploadPhase::Media,
                });
            }
        }

        let mut storyboard_sprite_key = None;
        if let Some(sprite_path) = split_artifacts.storyboard_sprite_path.as_deref() {
            if tokio::fs::try_exists(sprite_path).await.unwrap_or(false) {
                let key = StorageKeys::storyboard_sprite(&manifest.video_id)
                    .map_err(RunnerFailure::plain)?;
                storyboard_sprite_key = Some(key.clone());
                upload_items.push(ArtifactUploadItem {
                    key,
                    path: sprite_path.to_path_buf(),
                    phase: UploadPhase::Media,
                });
            }
        }

        let mut storyboard_vtt_key = None;
        if let Some(vtt_path) = split_artifacts.storyboard_vtt_path.as_deref() {
            if tokio::fs::try_exists(vtt_path).await.unwrap_or(false) {
                let key = StorageKeys::storyboard_vtt(&manifest.video_id)
                    .map_err(RunnerFailure::plain)?;
                storyboard_vtt_key = Some(key.clone());
                upload_items.push(ArtifactUploadItem {
                    key,
                    path: vtt_path.to_path_buf(),
                    phase: UploadPhase::Playlist,
                });
            }
        }

        let upload_started_inst = std::time::Instant::now();
        let manifest_arc = Arc::new(manifest.clone());
        let mut uploader = StreamArtifactUploader::spawn(
            Arc::clone(&self.control),
            Arc::clone(&self.transfer),
            manifest_arc,
            StreamUploaderConfig::default(),
            cancel.clone(),
        );
        *upload_started = true;
        for item in upload_items {
            if let Err(err) = uploader.enqueue(item).await {
                uploader.abort().await;
                return Err(RunnerFailure::plain(err));
            }
        }
        uploader.finish().await.map_err(RunnerFailure::plain)?;
        let _ = tokio::fs::remove_dir_all(&split_dir_cleanup).await;
        let split_upload_ms =
            u64::try_from(upload_started_inst.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("split_upload".to_string(), split_upload_ms);

        let total_chunks = chunk_source_keys.len() as u32;
        let parent_meta = DistributedChunkMeta {
            chunk_index: None,
            total_chunks: Some(total_chunks),
            chunk_source_key: None,
            audio_key: audio_key.clone(),
            poster_key: poster_key.clone(),
            storyboard_sprite_key: storyboard_sprite_key.clone(),
            storyboard_vtt_key: storyboard_vtt_key.clone(),
            duration_secs: Some(probe.duration_secs),
            source_width: Some(probe.display_width),
            source_height: Some(probe.display_height),
            target_fps: Some(split_artifacts.target_fps),
            target_fps_rational: split_artifacts.target_fps_rational,
            include_audio: split_artifacts.include_audio,
            profiles: split_artifacts.planned_profiles.clone(),
            chunk_output_keys: Vec::new(),
            completed_chunks: Vec::new(),
            stage_timings_ms: stage_timings_ms.clone(),
        };

        let mut chunks = Vec::with_capacity(chunk_source_keys.len());
        for (chunk_idx, chunk_key) in chunk_source_keys {
            let child_meta = DistributedChunkMeta {
                chunk_index: Some(chunk_idx),
                total_chunks: Some(total_chunks),
                chunk_source_key: Some(chunk_key.clone()),
                source_width: Some(probe.display_width),
                source_height: Some(probe.display_height),
                target_fps: Some(split_artifacts.target_fps),
                target_fps_rational: split_artifacts.target_fps_rational,
                include_audio: false,
                profiles: split_artifacts.planned_profiles.clone(),
                ..Default::default()
            };
            let chunk_meta_json = serde_json::to_string(&child_meta).map_err(|err| {
                RunnerFailure::plain(CoreError::External(format!(
                    "failed serializing child chunk meta: {err}"
                )))
            })?;
            chunks.push(ChunkFanoutItem {
                chunk_index: chunk_idx,
                chunk_source_key: chunk_key,
                chunk_meta_json,
            });
        }

        heartbeat.stop_and_await().await;
        let fanout_req = WorkerChunkFanoutRequest {
            parent_meta,
            chunks,
            worker_id: Some(self.config.worker_id.clone()),
            attempt: Some(i32::try_from(manifest.attempt).unwrap_or(i32::MAX)),
        };
        if let Err(err) = self
            .control
            .complete_split_fanout(&manifest.job_id, &fanout_req)
            .await
        {
            if matches!(
                self.control.check_video_active(&manifest.job_id).await,
                Ok(WorkerActiveState::AlreadyReady)
            ) {
                let _ = self.control.commit_already_ready(&manifest.job_id).await;
                return Ok(true);
            }
            return Err(RunnerFailure::plain(err));
        }

        Ok(true)
    }

    async fn run_chunk_pipeline(
        &self,
        manifest: &WorkerJobManifest,
        cancel: &CancellationToken,
        heartbeat: &mut RunnerHeartbeatGuard,
        staging_dir: &Path,
        upload_started: &mut bool,
    ) -> Result<Option<WorkerCompletionReport>, RunnerFailure> {
        match self.check_active_state(manifest, cancel, heartbeat).await? {
            WorkerActiveState::AlreadyReady => return Ok(None),
            WorkerActiveState::Cancelled => return Err(RunnerFailure::plain(CoreError::Cancelled)),
            WorkerActiveState::Active => {}
        }

        let chunk_meta = manifest.chunk_meta.as_ref();
        let unknown_chunk_floor = self.config.min_free_staging_bytes / 4;
        let est_chunk_bytes = self
            .transfer
            .source_size(manifest)
            .await
            .unwrap_or(unknown_chunk_floor);
        self.check_staging_headroom_async(est_chunk_bytes, &format!("chunk '{}'", manifest.source_key))
            .await?;
        let chunk_idx = manifest
            .chunk_index
            .or_else(|| chunk_meta.and_then(|m| m.chunk_index))
            .unwrap_or(0);
        let chunk_filename = format!("chunk_{chunk_idx:04}.mkv");
        let chunk_path = staging_dir.join(&chunk_filename);
        let mut stage_timings_ms = HashMap::new();

        let dl_started = std::time::Instant::now();
        let noop_progress: ProgressSink = Arc::new(|_| {});
        self.transfer
            .download_source(manifest, &chunk_path, noop_progress.clone(), cancel)
            .await
            .map_err(RunnerFailure::plain)?;
        stage_timings_ms.insert(
            "download".to_string(),
            u64::try_from(dl_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        );

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        let probe_started = std::time::Instant::now();
        let mut probe = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(RunnerFailure::plain(CoreError::Cancelled)),
            res = self.inspector.probe_with_cancel(&chunk_path, cancel.clone()) => res.map_err(RunnerFailure::plain)?,
        };
        stage_timings_ms.insert(
            "probe".to_string(),
            u64::try_from(probe_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        );

        // Lock target FPS and target display geometry to split's authoritative plan so every
        // chunk encodes identical timebase/GOP/dimensions even on VFR or short-tail sources.
        let planned_rational_fps = chunk_meta
            .and_then(|m| m.target_fps_rational)
            .filter(|&(n, d)| n > 0 && d > 0);
        let planned_fps = chunk_meta.and_then(|m| m.target_fps).filter(|&f| f > 0);
        if let Some((num, den)) = planned_rational_fps {
            probe.fps = f64::from(num) / f64::from(den);
        } else if let Some(fps) = planned_fps {
            probe.fps = f64::from(fps);
        }
        if let (Some(w), Some(h)) = (
            chunk_meta.and_then(|m| m.source_width).filter(|&w| w > 0),
            chunk_meta.and_then(|m| m.source_height).filter(|&h| h > 0),
        ) {
            probe.display_width = w;
            probe.display_height = h;
        }
        let mut effective_transcoder = self.build_effective_transcoder_config(manifest, probe.fps);
        if let Some(fps) = planned_fps.or_else(|| {
            planned_rational_fps.map(|(n, d)| (f64::from(n) / f64::from(d)).round().max(1.0) as u32)
        }) {
            effective_transcoder.max_fps =
                Some(planned_rational_fps.map_or(fps, |(n, d)| fps.max(n.div_ceil(d))));
        }
        let profiles = chunk_meta
            .filter(|m| !m.profiles.is_empty())
            .map(|m| m.profiles.clone())
            .unwrap_or_else(|| {
                if manifest.transcode.profiles.is_empty() {
                    built_in_profiles()
                        .into_iter()
                        .filter(|p| matches!(p.name.as_str(), "360p" | "480p" | "720p" | "1080p"))
                        .collect()
                } else {
                    manifest.transcode.profiles.clone()
                }
            });
        for profile in &profiles {
            StorageKeys::validate_profile_segment(&profile.name).map_err(RunnerFailure::plain)?;
        }

        let chunk_out_dir = staging_dir.join(format!("out_{chunk_idx:04}"));
        let tx_started = std::time::Instant::now();
        let artifacts = self
            .transcoder
            .transcode_chunk_video(
                TranscodeRequest {
                    video_id: manifest.video_id.clone(),
                    input_path: chunk_path.clone(),
                    output_dir: chunk_out_dir,
                    probe,
                    profiles,
                    accel: effective_transcoder.accel,
                    segment_duration_secs: effective_transcoder.segment_duration_secs,
                    keyframe_interval_secs: effective_transcoder.keyframe_interval_secs,
                    chunk_split_min_duration_secs: 0,
                    chunk_segment_secs: effective_transcoder.chunk_segment_secs,
                    chunk_max_parallel: 1,
                    remux_if_compatible: false,
                    encode_preset: Some(effective_transcoder.encode_preset.clone()),
                    ffmpeg_threads: effective_transcoder.ffmpeg_threads,
                    max_fps: effective_transcoder.max_fps,
                    encryption: None,
                },
                noop_progress,
                cancel.clone(),
            )
            .await
            .map_err(RunnerFailure::plain)?;
        let _ = tokio::fs::remove_file(&chunk_path).await;
        stage_timings_ms.insert(
            "transcode".to_string(),
            u64::try_from(tx_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        );

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        if manifest.attempt > 1 {
            let _ = self
                .control
                .cleanup_partial_uploads(&manifest.job_id, manifest, false)
                .await;
        }

        let mut output_tracks = Vec::with_capacity(artifacts.tracks.len());
        let mut upload_items = Vec::with_capacity(artifacts.tracks.len());
        for track in &artifacts.tracks {
            let rel = format!("out_{chunk_idx:04}/video_{}.mp4", track.profile_name);
            let key = StorageKeys::chunk_intermediate(&manifest.video_id, &rel)
                .map_err(RunnerFailure::plain)?;
            output_tracks.push(ChunkOutputTrack {
                profile_name: track.profile_name.clone(),
                object_key: key.clone(),
                width: track.width,
                height: track.height,
                bitrate_kbps: track.bitrate_kbps,
                fps: track.fps.map(|f| f.round().max(1.0) as u32),
                fps_rational: planned_rational_fps,
            });
            upload_items.push(ArtifactUploadItem {
                key,
                path: track.file_path.clone(),
                phase: UploadPhase::Media,
            });
        }

        let up_started = std::time::Instant::now();
        let manifest_arc = Arc::new(manifest.clone());
        let mut uploader = StreamArtifactUploader::spawn(
            Arc::clone(&self.control),
            Arc::clone(&self.transfer),
            manifest_arc,
            StreamUploaderConfig::default(),
            cancel.clone(),
        );
        *upload_started = true;
        for item in upload_items {
            if let Err(err) = uploader.enqueue(item).await {
                uploader.abort().await;
                return Err(RunnerFailure::plain(err));
            }
        }
        uploader.finish().await.map_err(RunnerFailure::plain)?;
        stage_timings_ms.insert(
            "upload".to_string(),
            u64::try_from(up_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        );

        heartbeat.stop_and_await().await;
        let complete_req = WorkerChunkCompleteRequest {
            chunk_index: chunk_idx,
            tracks: output_tracks,
            stage_timings_ms,
            worker_id: Some(self.config.worker_id.clone()),
            attempt: Some(i32::try_from(manifest.attempt).unwrap_or(i32::MAX)),
        };
        if let Err(err) = self
            .control
            .complete_chunk(&manifest.job_id, &complete_req)
            .await
        {
            if matches!(
                self.control.check_video_active(&manifest.job_id).await,
                Ok(WorkerActiveState::AlreadyReady)
            ) {
                let _ = self.control.commit_already_ready(&manifest.job_id).await;
                return Ok(None);
            }
            return Err(RunnerFailure::plain(err));
        }

        Ok(None)
    }

    async fn run_stitch_pipeline(
        &self,
        manifest: &WorkerJobManifest,
        cancel: &CancellationToken,
        heartbeat: &mut RunnerHeartbeatGuard,
        staging_dir: &Path,
        upload_started: &mut bool,
    ) -> Result<Option<WorkerCompletionReport>, RunnerFailure> {
        match self.check_active_state(manifest, cancel, heartbeat).await? {
            WorkerActiveState::AlreadyReady => return Ok(None),
            WorkerActiveState::Cancelled => return Err(RunnerFailure::plain(CoreError::Cancelled)),
            WorkerActiveState::Active => {}
        }

        let meta = manifest.chunk_meta.as_ref().ok_or_else(|| {
            RunnerFailure::plain(CoreError::Validation(format!(
                "stitch job '{}' is missing chunk_meta",
                manifest.job_id
            )))
        })?;
        if meta.completed_chunks.is_empty() {
            return Err(RunnerFailure::plain(CoreError::Validation(format!(
                "stitch job '{}' has empty completed_chunks",
                manifest.job_id
            ))));
        }

        let _ = self
            .control
            .report_progress(&manifest.job_id, 82, "downloading_chunks")
            .await;

        let chunks_root = staging_dir.join("chunks");
        let transcoded_dir = staging_dir.join("transcoded");
        tokio::fs::create_dir_all(&chunks_root)
            .await
            .map_err(|err| {
                RunnerFailure::plain(CoreError::Storage(format!(
                    "failed creating stitch chunks directory: {err}"
                )))
            })?;
        tokio::fs::create_dir_all(&transcoded_dir)
            .await
            .map_err(|err| {
                RunnerFailure::plain(CoreError::Storage(format!(
                    "failed creating stitch transcoded directory: {err}"
                )))
            })?;

        let mut completed_chunks = meta.completed_chunks.clone();
        completed_chunks.sort_by_key(|c| c.chunk_index);

        let est_chunk_secs = u64::from(manifest.transcode.chunk_segment_secs.max(1));
        let est_stitch_bytes: u64 = completed_chunks
            .iter()
            .flat_map(|c| c.tracks.iter())
            .map(|t| (u64::from(t.bitrate_kbps).saturating_mul(125)).saturating_mul(est_chunk_secs))
            .fold(0u64, u64::saturating_add);
        self.check_staging_headroom_async(est_stitch_bytes, &format!("stitch '{}'", manifest.job_id))
            .await?;

        let mut download_plan: Vec<(String, PathBuf)> = Vec::new();
        for chunk in &completed_chunks {
            for track in &chunk.tracks {
                let profile_name = StorageKeys::validate_profile_segment(&track.profile_name)
                    .map_err(RunnerFailure::plain)?;
                let rel = format!("out_{:04}/video_{profile_name}.mp4", chunk.chunk_index);
                download_plan.push((track.object_key.clone(), chunks_root.join(rel)));
            }
        }
        if let Some(ref audio_key) = meta.audio_key {
            download_plan.push((audio_key.clone(), transcoded_dir.join("audio.m4a")));
        }

        let dl_started = std::time::Instant::now();
        let keys: Vec<String> = download_plan.iter().map(|(k, _)| k.clone()).collect();
        let mut target_map: HashMap<String, WorkerPresignedDownloadTarget> =
            HashMap::with_capacity(keys.len());
        for key_batch in keys.chunks(1000) {
            let targets = self
                .control
                .presign_downloads(&manifest.job_id, key_batch)
                .await
                .map_err(RunnerFailure::plain)?;
            for t in targets {
                target_map.insert(t.key.clone(), t);
            }
        }

        let dl_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_ARTIFACT_UPLOADS));
        let mut dl_tasks = JoinSet::new();
        let manifest_arc = Arc::new(manifest.clone());
        let child_cancel = cancel.child_token();
        for (key, dest_path) in download_plan {
            let target = target_map.get(&key).cloned().ok_or_else(|| {
                RunnerFailure::plain(CoreError::Storage(format!(
                    "presign_downloads omitted target for '{key}'"
                )))
            })?;
            let sem = Arc::clone(&dl_sem);
            let transfer = Arc::clone(&self.transfer);
            let task_manifest = Arc::clone(&manifest_arc);
            let task_cancel = child_cancel.clone();
            dl_tasks.spawn(async move {
                let _permit = sem
                    .acquire_owned()
                    .await
                    .map_err(|_| CoreError::Cancelled)?;
                transfer
                    .download_key_to_file(&task_manifest, &target, &dest_path, &task_cancel)
                    .await
            });
        }
        let mut dl_err: Option<CoreError> = None;
        while let Some(res) = dl_tasks.join_next().await {
            match res {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    if dl_err.is_none() {
                        dl_err = Some(err);
                    }
                    child_cancel.cancel();
                }
                Err(join_err) => {
                    if dl_err.is_none() {
                        dl_err = Some(CoreError::Storage(format!(
                            "chunk download task panicked: {join_err}"
                        )));
                    }
                    child_cancel.cancel();
                }
            }
        }
        if let Some(err) = dl_err {
            return Err(RunnerFailure::plain(err));
        }

        let mut stage_timings_ms = meta.stage_timings_ms.clone();
        stage_timings_ms.insert(
            "stitch_download".to_string(),
            u64::try_from(dl_started.elapsed().as_millis()).unwrap_or(u64::MAX),
        );

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        let _ = self
            .control
            .report_progress(&manifest.job_id, 85, "concatenating_chunks")
            .await;
        let concat_started = std::time::Instant::now();
        let mut concat_rungs = Vec::with_capacity(meta.profiles.len());
        for profile in &meta.profiles {
            let profile_name = StorageKeys::validate_profile_segment(&profile.name)
                .map_err(RunnerFailure::plain)?;
            let mut rel_paths = Vec::with_capacity(completed_chunks.len());
            let mut sample_track: Option<&ChunkOutputTrack> = None;
            for chunk in &completed_chunks {
                let track = chunk
                    .tracks
                    .iter()
                    .find(|t| t.profile_name == profile_name)
                    .ok_or_else(|| {
                        RunnerFailure::plain(CoreError::Validation(format!(
                            "chunk {} missing output track for profile '{profile_name}'",
                            chunk.chunk_index
                        )))
                    })?;
                if sample_track.is_none() {
                    sample_track = Some(track);
                }
                rel_paths.push(PathBuf::from(format!(
                    "out_{:04}/video_{profile_name}.mp4",
                    chunk.chunk_index
                )));
            }
            let sample = sample_track.ok_or_else(|| {
                RunnerFailure::plain(CoreError::Validation(format!(
                    "missing sample track for profile '{profile_name}'"
                )))
            })?;
            concat_rungs.push(ConcatRungSpec {
                profile_name: profile_name.to_string(),
                codec: profile.codec,
                width: sample.width,
                height: sample.height,
                bitrate_kbps: sample.bitrate_kbps,
                audio_kbps: meta.include_audio.then_some(profile.audio_kbps),
                fps: sample.fps.or(meta.target_fps),
                fps_rational: sample.fps_rational.or(meta.target_fps_rational),
                chunk_rel_paths: rel_paths,
            });
        }

        let tracks = self
            .transcoder
            .concat_chunk_rungs(
                ConcatChunksRequest {
                    video_id: manifest.video_id.clone(),
                    chunks_root_dir: chunks_root.clone(),
                    output_dir: transcoded_dir.clone(),
                    include_audio: meta.include_audio,
                    rungs: concat_rungs,
                },
                cancel.clone(),
            )
            .await
            .map_err(RunnerFailure::plain)?;
        let _ = tokio::fs::remove_dir_all(&chunks_root).await;
        let concat_ms = u64::try_from(concat_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("stitch_concat".to_string(), concat_ms);
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "stitch_concat", concat_ms)
            .await;

        if manifest.attempt > 1 {
            let _ = self
                .control
                .cleanup_partial_uploads(&manifest.job_id, manifest, true)
                .await;
        }

        let _ = self
            .control
            .report_progress(&manifest.job_id, 88, "packaging")
            .await;
        let encryption = manifest
            .encryption
            .as_ref()
            .map(|spec| spec.to_encryption_spec())
            .transpose()
            .map_err(RunnerFailure::plain)?
            .flatten();
        let is_encrypted = encryption.is_some();

        let cmaf_dir = staging_dir.join("cmaf");
        let package_started = std::time::Instant::now();
        let pkg_artifacts = self
            .packager
            .package(
                PackageRequest {
                    video_id: manifest.video_id.clone(),
                    tracks,
                    output_dir: cmaf_dir,
                    manifest_mode: manifest.transcode.manifest_mode,
                    packager: manifest.transcode.packager,
                    packaging_layout: resolve_effective_packaging_layout(
                        manifest.transcode.manifest_mode,
                        manifest.transcode.packaging_layout,
                    ),
                    segment_duration_secs: manifest.transcode.segment_duration_secs.max(1),
                    encryption,
                },
                cancel.clone(),
            )
            .await
            .map_err(RunnerFailure::plain)?;
        let pkg_ms = u64::try_from(package_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("package".to_string(), pkg_ms);
        let _ = self
            .control
            .record_stage_timing(&manifest.job_id, "package", pkg_ms)
            .await;
        let _ = tokio::fs::remove_dir_all(&transcoded_dir).await;

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        let upload_progress =
            UploadProgressTracker::new(Arc::clone(&self.control), manifest.job_id.clone());
        let uploader = StreamArtifactUploader::spawn_with_progress(
            Arc::clone(&self.control),
            Arc::clone(&self.transfer),
            manifest_arc,
            StreamUploaderConfig::default(),
            cancel.clone(),
            upload_progress.clone(),
        );
        let up_started = std::time::Instant::now();
        self.stream_packaged_artifacts(
            manifest,
            &pkg_artifacts,
            None,
            0,
            &upload_progress,
            upload_started,
            uploader,
        )
        .await
        .map_err(RunnerFailure::plain)?;
        let up_ms = u64::try_from(up_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        stage_timings_ms.insert("upload".to_string(), up_ms);

        if matches!(
            self.check_active_state(manifest, cancel, heartbeat).await?,
            WorkerActiveState::AlreadyReady
        ) {
            return Ok(None);
        }

        heartbeat.stop_and_await().await;

        let report = WorkerCompletionReport {
            duration_secs: meta.duration_secs.unwrap_or(0.0),
            source_width: meta.source_width.unwrap_or(0),
            source_height: meta.source_height.unwrap_or(0),
            has_dash: pkg_artifacts.has_dash,
            encryption_mode: if is_encrypted {
                "aes128".to_string()
            } else {
                "none".to_string()
            },
            storyboard_key: meta.storyboard_vtt_key.clone(),
            poster_key: meta.poster_key.clone(),
            renditions: pkg_artifacts.renditions,
            stage_timings_ms,
        };

        if let Err(err) = self.control.complete(&manifest.job_id, &report).await {
            if matches!(
                self.control.check_video_active(&manifest.job_id).await,
                Ok(WorkerActiveState::AlreadyReady)
            ) {
                let _ = self.control.commit_already_ready(&manifest.job_id).await;
                return Ok(None);
            }
            return Err(RunnerFailure::plain(err));
        }

        Ok(Some(report))
    }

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

    async fn stage_source_with_progress(
        &self,
        manifest: &WorkerJobManifest,
        dest_path: &Path,
        cancel: &CancellationToken,
    ) -> CoreResult<()> {
        let (tx, mut rx) = mpsc::unbounded_channel::<u8>();
        let stop_progress = CancellationToken::new();
        let control = Arc::clone(&self.control);
        let job_id = manifest.job_id.clone();
        let task_cancel = cancel.clone();
        let task_stop = stop_progress.clone();

        let progress_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = task_cancel.cancelled() => break,
                    maybe_pct = rx.recv() => match maybe_pct {
                        Some(pct) => {
                            if is_terminal_progress_err(control.report_progress(&job_id, pct, "downloading_source").await) {
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = task_stop.cancelled() => {
                        while let Ok(pct) = rx.try_recv() {
                            if task_cancel.is_cancelled()
                                || is_terminal_progress_err(control.report_progress(&job_id, pct, "downloading_source").await)
                            {
                                break;
                            }
                        }
                        break;
                    }
                }
            }
        });

        let sink: ProgressSink = Arc::new(move |pct| {
            let _ = tx.send(pct.min(10));
        });

        let res = self
            .transfer
            .download_source(manifest, dest_path, sink, cancel)
            .await;

        stop_progress.cancel();
        let _ = progress_task.await;
        res
    }

    async fn run_transcode_with_progress(
        &self,
        job_id: &str,
        req: TranscodeRequest,
        cancel: &CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        let (tx, mut rx) = mpsc::unbounded_channel::<u8>();
        let stop_progress = CancellationToken::new();
        let last_pct = Arc::new(AtomicU8::new(15));
        let step = self.config.progress_step_pct.max(1);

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

        let control = Arc::clone(&self.control);
        let owned_job_id = job_id.to_string();
        let task_cancel = cancel.clone();
        let task_stop = stop_progress.clone();

        let progress_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = task_cancel.cancelled() => break,
                    maybe_pct = rx.recv() => match maybe_pct {
                        Some(pct) => {
                            if is_terminal_progress_err(control.report_progress(&owned_job_id, pct, "transcoding").await) {
                                break;
                            }
                        }
                        None => break,
                    },
                    _ = task_stop.cancelled() => {
                        while let Ok(pct) = rx.try_recv() {
                            if task_cancel.is_cancelled()
                                || is_terminal_progress_err(control.report_progress(&owned_job_id, pct, "transcoding").await)
                            {
                                break;
                            }
                        }
                        break;
                    }
                }
            }
        });

        let result = self
            .transcoder
            .transcode(req, progress_sink, cancel.clone())
            .await;

        stop_progress.cancel();
        let _ = progress_task.await;
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn stream_packaged_artifacts(
        &self,
        manifest: &WorkerJobManifest,
        pkg_artifacts: &PackageArtifacts,
        vtt_playlist_item: Option<ArtifactUploadItem>,
        pre_submitted_media_count: usize,
        upload_progress: &UploadProgressTracker,
        upload_started: &mut bool,
        mut uploader: StreamArtifactUploader,
    ) -> CoreResult<()> {
        let files = match collect_relative_files(&pkg_artifacts.output_dir).await {
            Ok(files) => files,
            Err(err) => {
                uploader.abort().await;
                return Err(err);
            }
        };

        let mut phase1_media = Vec::new();
        let mut phase2_playlists = Vec::new();
        if let Some(vtt) = vtt_playlist_item {
            phase2_playlists.push(vtt);
        }
        let mut phase3_root_manifests = Vec::new();

        for rel_path in files {
            let key = match StorageKeys::cmaf_file(&manifest.video_id, &rel_path) {
                Ok(key) => key,
                Err(err) => {
                    uploader.abort().await;
                    return Err(err);
                }
            };
            let full_path = pkg_artifacts.output_dir.join(&rel_path);
            if is_root_manifest(&rel_path) {
                phase3_root_manifests.push(ArtifactUploadItem {
                    key,
                    path: full_path,
                    phase: UploadPhase::RootManifest,
                });
            } else if is_playlist_or_manifest(&rel_path) {
                phase2_playlists.push(ArtifactUploadItem {
                    key,
                    path: full_path,
                    phase: UploadPhase::Playlist,
                });
            } else {
                phase1_media.push(ArtifactUploadItem {
                    key,
                    path: full_path,
                    phase: UploadPhase::Media,
                });
            }
        }

        // Surface any overlapped Stage 3/4 thumbnail upload error BEFORE emitting a 90%
        // "uploading_artifacts" progress update or marking Stage 5 uploads started.
        if let Err(err) = uploader.ensure_running().await {
            uploader.abort().await;
            return Err(err);
        }

        let stage5_count =
            phase1_media.len() + phase2_playlists.len() + phase3_root_manifests.len();
        if stage5_count > 0 {
            *upload_started = true;
        }

        let total_files = pre_submitted_media_count + stage5_count;
        upload_progress.enable_with_total(total_files.max(1)).await;

        for item in phase1_media {
            uploader.enqueue(item).await?;
        }
        for item in phase2_playlists {
            uploader.enqueue(item).await?;
        }
        for item in phase3_root_manifests {
            uploader.enqueue(item).await?;
        }

        uploader.finish().await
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

struct RunnerFailure {
    err: CoreError,
    defer_lease_after: Option<Duration>,
}

impl RunnerFailure {
    fn plain(err: CoreError) -> Self {
        Self {
            err,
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

struct RunnerHeartbeatGuard {
    stop_token: CancellationToken,
    locally_completed: Arc<AtomicBool>,
    lease_lost: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl RunnerHeartbeatGuard {
    #[allow(clippy::too_many_arguments)]
    fn spawn(
        control: Arc<dyn WorkerControlClient>,
        manifest: WorkerJobManifest,
        config: MediaRunnerConfig,
        disk_probe: Arc<dyn StagingDiskProbe>,
        active_jobs: Arc<AtomicU32>,
        interval: Duration,
        cancel: CancellationToken,
    ) -> Self {
        let stop_token = CancellationToken::new();
        let loop_token = stop_token.clone();
        let locally_completed = Arc::new(AtomicBool::new(false));
        let loop_completed = Arc::clone(&locally_completed);
        let lease_lost = Arc::new(AtomicBool::new(false));
        let loop_lease_lost = Arc::clone(&lease_lost);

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
                        let req = WorkerHeartbeatRequest {
                            worker_id: config.worker_id.clone(),
                            hostname: config.hostname.clone(),
                            worker_mode: config.worker_mode.clone(),
                            executor_kind: config.executor_kind.clone(),
                            accel: config.accel.as_str().to_string(),
                            active_jobs: active_jobs.load(Ordering::Acquire).max(1),
                            max_concurrent_jobs: config.max_concurrent_jobs.max(1),
                            free_staging_bytes: disk_probe
                                .free_bytes(&config.raw_staging_dir)
                                .unwrap_or(0),
                            total_staging_bytes: disk_probe
                                .total_bytes(&config.raw_staging_dir)
                                .unwrap_or(0),
                            lease_secs: manifest.lease_secs.max(1),
                            lease_token: Some(manifest.lease_token.clone()),
                            attempt: i32::try_from(manifest.attempt).ok(),
                        };
                        match control.heartbeat(&manifest.job_id, &req).await {
                            Ok(resp) if resp.status == WorkerHeartbeatStatus::Continue => {
                                debug!(job_id = %manifest.job_id, worker_id = %config.worker_id, "renewed job lease");
                            }
                            Ok(_) => {
                                info!(
                                    job_id = %manifest.job_id,
                                    worker_id = %config.worker_id,
                                    "remote cancellation requested via heartbeat; cancelling active job"
                                );
                                cancel.cancel();
                                break;
                            }
                            Err(err @ (CoreError::Conflict(_) | CoreError::NotFound(_))) => {
                                if !loop_completed.load(Ordering::Acquire) && !loop_token.is_cancelled() {
                                    warn!(
                                        job_id = %manifest.job_id,
                                        worker_id = %config.worker_id,
                                        error = %err,
                                        "stopping heartbeat and aborting local execution after lease loss"
                                    );
                                    loop_lease_lost.store(true, Ordering::Release);
                                    cancel.cancel();
                                }
                                break;
                            }
                            Err(err) => {
                                warn!(job_id = %manifest.job_id, worker_id = %config.worker_id, error = %err, "job lease heartbeat failed");
                            }
                        }
                    }
                }
            }
        });

        Self {
            stop_token,
            locally_completed,
            lease_lost,
            handle: Some(handle),
        }
    }

    fn is_lease_lost(&self) -> bool {
        self.lease_lost.load(Ordering::Acquire)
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

impl Drop for RunnerHeartbeatGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

pub(crate) struct TempDirGuard {
    path: Option<PathBuf>,
}

impl TempDirGuard {
    pub(crate) async fn create(base_dir: &Path, job_id: &str) -> CoreResult<Self> {
        let dir = base_dir.join(format!("{job_id}-{}", new_id()));
        tokio::fs::create_dir_all(&dir).await.map_err(|err| {
            CoreError::Storage(format!(
                "failed to create staging directory '{}': {err}",
                dir.display()
            ))
        })?;

        Ok(Self { path: Some(dir) })
    }

    pub(crate) fn path(&self) -> &Path {
        self.path
            .as_deref()
            .expect("staging dir guard already cleaned up")
    }

    pub(crate) async fn cleanup(mut self) {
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
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
                    handle.spawn_blocking(move || {
                        if let Err(err) = std::fs::remove_dir_all(&dir) {
                            if err.kind() != std::io::ErrorKind::NotFound {
                                warn!(
                                    path = %dir.display(),
                                    error = %err,
                                    "failed to remove staging directory on async drop"
                                );
                            }
                        }
                    });
                    return;
                }
            }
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

fn is_terminal_progress_err(res: CoreResult<()>) -> bool {
    matches!(
        res,
        Err(CoreError::InvalidState { .. } | CoreError::NotFound(_))
    )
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

fn sanitize_extension(ext: &str) -> String {
    let trimmed = ext.trim().trim_start_matches('.');
    if !trimmed.is_empty()
        && trimmed.len() <= 16
        && trimmed.chars().all(|c| c.is_ascii_alphanumeric())
    {
        trimmed.to_ascii_lowercase()
    } else {
        "mp4".to_string()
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

pub(crate) fn resolve_executor_kind(default_kind: &str) -> String {
    std::env::var("STREAM_WORKER__EXECUTOR_KIND")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default_kind.to_string())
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
    use stream_core::StagingDiskProbe;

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
                Err(CoreError::Conflict("lease stolen by newer generation".into()))
            }
            async fn presign_uploads(
                &self,
                _job_id: &str,
                _keys: &[String],
            ) -> CoreResult<Vec<PresignedUploadTarget>> {
                Ok(Vec::new())
            }
            async fn report_progress(&self, _job_id: &str, _pct: u8, _stage: &str) -> CoreResult<()> {
                Ok(())
            }
            async fn complete(&self, _job_id: &str, _report: &WorkerCompletionReport) -> CoreResult<()> {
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

fn backoff_with_jitter(base: Duration, worker_id: &str, attempt: u64) -> Duration {
    let base_ms = base.as_millis().clamp(50, 10_000) as u64;
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325 ^ attempt;
    for b in worker_id.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x100_0000_01b3);
    }
    let jitter_pct = hash % 30;
    let jitter_ms = (base_ms * jitter_pct) / 100;
    Duration::from_millis(base_ms + jitter_ms)
}
