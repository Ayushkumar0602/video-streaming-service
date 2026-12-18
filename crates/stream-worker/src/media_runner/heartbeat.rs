//! Cancellation/heartbeat/staging-dir RAII guards and retry/path helper primitives.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use stream_core::{
    new_id, CoreError, CoreResult, StagingDiskProbe, WorkerHeartbeatRequest, WorkerHeartbeatStatus,
    WorkerJobManifest,
};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::control_client::WorkerControlClient;
use crate::CancellationRegistry;

use super::MediaRunnerConfig;

pub(super) struct RunnerFailure {
    pub(super) err: CoreError,
    pub(super) defer_lease_after: Option<Duration>,
}

impl RunnerFailure {
    pub(super) fn plain(err: CoreError) -> Self {
        Self {
            err,
            defer_lease_after: None,
        }
    }
}

pub(super) struct CancelRegistrationGuard {
    pub(super) registry: Arc<CancellationRegistry>,
    pub(super) video_id: String,
    pub(super) token: CancellationToken,
}

impl Drop for CancelRegistrationGuard {
    fn drop(&mut self) {
        self.registry.remove(&self.video_id, &self.token);
    }
}

pub(super) struct RunnerHeartbeatGuard {
    stop_token: CancellationToken,
    locally_completed: Arc<AtomicBool>,
    lease_lost: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl RunnerHeartbeatGuard {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn spawn(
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

    pub(super) fn is_lease_lost(&self) -> bool {
        self.lease_lost.load(Ordering::Acquire)
    }

    pub(super) async fn stop_and_await(&mut self) {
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

pub(super) fn is_terminal_progress_err(res: CoreResult<()>) -> bool {
    matches!(
        res,
        Err(CoreError::InvalidState { .. } | CoreError::NotFound(_))
    )
}

pub(super) fn validate_path_segment(value: &str, field: &str) -> CoreResult<()> {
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

pub(super) fn sanitize_extension(ext: &str) -> String {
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

pub(crate) fn resolve_executor_kind(default_kind: &str) -> String {
    std::env::var("STREAM_WORKER__EXECUTOR_KIND")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default_kind.to_string())
}

pub(super) fn backoff_with_jitter(base: Duration, worker_id: &str, attempt: u64) -> Duration {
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
