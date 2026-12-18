//! Ordered artifact upload pipeline (`Media -> Playlist -> RootManifest`) with presign batching.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;

use stream_core::{
    CoreError, CoreResult, PackageArtifacts, StorageKeys, WorkerJobManifest,
};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::control_client::{PresignedUploadTarget, WorkerControlClient, WorkerTransferAdapter};

use super::MediaPipelineRunner;

pub(super) const MAX_CONCURRENT_ARTIFACT_UPLOADS: usize = 8;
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
pub(super) struct UploadProgressTracker {
    control: Arc<dyn WorkerControlClient>,
    job_id: String,
    total_files: Arc<AtomicUsize>,
    completed_files: Arc<AtomicUsize>,
    last_upload_pct: Arc<AtomicU8>,
    enabled: Arc<AtomicBool>,
}

impl UploadProgressTracker {
    pub(super) fn new(control: Arc<dyn WorkerControlClient>, job_id: String) -> Self {
        Self {
            control,
            job_id,
            total_files: Arc::new(AtomicUsize::new(0)),
            completed_files: Arc::new(AtomicUsize::new(0)),
            last_upload_pct: Arc::new(AtomicU8::new(90)),
            enabled: Arc::new(AtomicBool::new(false)),
        }
    }

    pub(super) async fn enable_with_total(&self, total_files: usize) {
        self.total_files
            .store(total_files.max(1), Ordering::Release);
        self.enabled.store(true, Ordering::Release);
        let _ = self
            .control
            .report_progress(&self.job_id, 90, "uploading_artifacts")
            .await;
    }

    pub(super) async fn record_completed(&self) {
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

    pub(super) fn spawn_with_progress(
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
    pub(super) async fn ensure_running(&mut self) -> CoreResult<()> {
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

pub(super) fn is_root_manifest(rel_path: &str) -> bool {
    matches!(rel_path, "master.m3u8" | "manifest.mpd")
}

pub(super) fn is_playlist_or_manifest(rel_path: &str) -> bool {
    Path::new(rel_path)
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            ext.eq_ignore_ascii_case("m3u8")
                || ext.eq_ignore_ascii_case("mpd")
                || ext.eq_ignore_ascii_case("vtt")
        })
}

impl MediaPipelineRunner {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn stream_packaged_artifacts(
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
}
