//! Chunk collection, symlink verification, and bounded-parallel concatenation helpers.

use std::path::{Path, PathBuf};
use std::time::Duration;

use stream_core::{CoreError, CoreResult};
use tokio::process::Command;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::process::{
    harden_user_media_input_args, run_sandboxed_command, validate_existing_media_input_path,
    validate_local_media_input_path, SubprocessLimits,
};
use crate::splitter::{build_direct_cmaf_concat_args, parse_chunk_index};

use super::ffmpeg_args::run_ffmpeg_subprocess;
use super::MAX_PARALLEL_CONCAT_RUNGS;

pub(super) struct ChunksDirGuard {
    path: PathBuf,
    armed: bool,
}

impl ChunksDirGuard {
    pub(super) fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) async fn cleanup(&mut self) {
        if self.armed {
            self.armed = false;
            let _ = tokio::fs::remove_dir_all(&self.path).await;
        }
    }
}

impl Drop for ChunksDirGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let path = std::mem::take(&mut self.path);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
                handle.spawn_blocking(move || {
                    let _ = std::fs::remove_dir_all(&path);
                });
                return;
            }
        }
        let _ = std::fs::remove_dir_all(&path);
    }
}

#[derive(Debug, Clone)]
pub(super) struct RungConcatJob {
    pub(super) list_file: PathBuf,
    pub(super) list_content: String,
    pub(super) out_mp4: PathBuf,
}

pub(super) fn resolve_concat_concurrency(rung_count: usize) -> usize {
    let cpu_cap = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(2)
        .clamp(1, MAX_PARALLEL_CONCAT_RUNGS);
    cpu_cap.min(rung_count.max(1))
}

pub(super) async fn run_direct_cmaf_concat_job(
    job: RungConcatJob,
    timeout: Duration,
    cancel: &CancellationToken,
) -> CoreResult<Option<u64>> {
    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    validate_local_media_input_path(&job.list_file)?;
    validate_local_media_input_path(&job.out_mp4)?;

    tokio::fs::write(&job.list_file, job.list_content.as_bytes())
        .await
        .map_err(|err| {
            CoreError::Media(format!(
                "failed to write concat list '{}': {err}",
                job.list_file.display()
            ))
        })?;

    let concat_args = build_direct_cmaf_concat_args(&job.list_file, &job.out_mp4);
    run_ffmpeg_subprocess(&concat_args, None, timeout, cancel).await?;

    Ok(tokio::fs::metadata(&job.out_mp4)
        .await
        .ok()
        .map(|m| m.len()))
}

/// Concatenates ABR rungs concurrently with bounded parallelism (`concurrency`), preserving the
/// deterministic input rung order and cancelling siblings on cancellation or first failure.
pub async fn concat_rungs_parallel_with<T, R, F, Fut>(
    rungs: Vec<T>,
    concurrency: usize,
    cancel: &CancellationToken,
    concat_fn: F,
) -> CoreResult<Vec<R>>
where
    T: Send + 'static,
    R: Send + 'static,
    F: FnMut(T, CancellationToken) -> Fut,
    Fut: std::future::Future<Output = CoreResult<R>> + Send + 'static,
{
    concat_rungs_parallel_with_progress(rungs, concurrency, cancel, concat_fn, |_, _| {}).await
}

pub(super) async fn concat_rungs_parallel_with_progress<T, R, F, Fut, P>(
    rungs: Vec<T>,
    concurrency: usize,
    cancel: &CancellationToken,
    mut concat_fn: F,
    mut on_complete: P,
) -> CoreResult<Vec<R>>
where
    T: Send + 'static,
    R: Send + 'static,
    F: FnMut(T, CancellationToken) -> Fut,
    Fut: std::future::Future<Output = CoreResult<R>> + Send + 'static,
    P: FnMut(usize, usize),
{
    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let total = rungs.len();
    if total == 0 {
        return Ok(Vec::new());
    }

    let max_in_flight = concurrency.max(1);
    let mut result_slots: Vec<Option<R>> = (0..total).map(|_| None).collect();
    let child_cancel = cancel.child_token();
    let mut pending = rungs.into_iter().enumerate();
    let mut tasks = JoinSet::new();
    let mut completed = 0usize;
    let mut first_err: Option<CoreError> = None;

    for _ in 0..max_in_flight {
        let Some((idx, rung)) = pending.next() else {
            break;
        };
        let fut = concat_fn(rung, child_cancel.clone());
        tasks.spawn(async move {
            let output = fut.await?;
            Ok::<(usize, R), CoreError>((idx, output))
        });
    }

    while !tasks.is_empty() {
        let next = tokio::select! {
            biased;
            _ = cancel.cancelled(), if first_err.is_none() => {
                first_err = Some(CoreError::Cancelled);
                child_cancel.cancel();
                continue;
            }
            res = tasks.join_next() => res,
        };

        let Some(join_res) = next else {
            break;
        };

        match join_res {
            Ok(Ok((idx, output))) => {
                result_slots[idx] = Some(output);
                completed += 1;
                on_complete(completed, total);

                if first_err.is_none() && !cancel.is_cancelled() {
                    if let Some((next_idx, next_rung)) = pending.next() {
                        let fut = concat_fn(next_rung, child_cancel.clone());
                        tasks.spawn(async move {
                            let output = fut.await?;
                            Ok::<(usize, R), CoreError>((next_idx, output))
                        });
                    }
                }
            }
            Ok(Err(err)) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
                child_cancel.cancel();
            }
            Err(join_err) => {
                if first_err.is_none() {
                    if join_err.is_cancelled() {
                        first_err = Some(CoreError::Cancelled);
                    } else {
                        first_err = Some(CoreError::Media(format!(
                            "rung concat task panicked: {join_err}"
                        )));
                    }
                }
                child_cancel.cancel();
            }
        }
    }

    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if let Some(err) = first_err {
        return Err(err);
    }

    Ok(result_slots
        .into_iter()
        .map(|slot| slot.expect("every completed rung slot must be populated"))
        .collect())
}

pub(super) fn resolve_chunk_probe_concurrency(chunk_max_parallel: usize) -> usize {
    let cpu_cap = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(4)
        .clamp(1, 8);
    if chunk_max_parallel > 0 {
        cpu_cap.max(chunk_max_parallel).min(16)
    } else {
        cpu_cap
    }
}

pub(super) async fn collect_sorted_chunks(
    src_chunks_dir: &Path,
    concurrency: usize,
    probe_timeout: Duration,
    cancel: &CancellationToken,
) -> CoreResult<Vec<PathBuf>> {
    collect_sorted_chunks_with(
        src_chunks_dir,
        concurrency,
        cancel,
        move |path, task_cancel| async move {
            chunk_has_video_packets(&path, probe_timeout, &task_cancel).await
        },
    )
    .await
}

/// Scans `src_chunks_dir` for non-empty `chunk_*.mkv` files in numeric chunk index order and
/// validates them concurrently via `probe_fn` with bounded parallelism.
pub async fn collect_sorted_chunks_with<F, Fut>(
    src_chunks_dir: &Path,
    concurrency: usize,
    cancel: &CancellationToken,
    probe_fn: F,
) -> CoreResult<Vec<PathBuf>>
where
    F: FnMut(PathBuf, CancellationToken) -> Fut,
    Fut: std::future::Future<Output = CoreResult<bool>> + Send + 'static,
{
    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }

    let mut entries = tokio::fs::read_dir(src_chunks_dir).await.map_err(|err| {
        CoreError::Media(format!(
            "failed to read chunk split directory '{}': {err}",
            src_chunks_dir.display()
        ))
    })?;

    let mut candidate_chunks = Vec::new();
    while let Some(entry) = entries.next_entry().await.map_err(|err| {
        CoreError::Media(format!(
            "failed to iterate chunk split directory '{}': {err}",
            src_chunks_dir.display()
        ))
    })? {
        let path = entry.path();
        let is_chunk = path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|name| name.starts_with("chunk_") && name.ends_with(".mkv"));
        if !is_chunk {
            continue;
        }
        if let Ok(meta) = entry.metadata().await {
            if meta.is_file() && meta.len() > 0 {
                candidate_chunks.push(path);
            }
        }
    }

    candidate_chunks.sort_by_key(|p| (parse_chunk_index(p).unwrap_or(u64::MAX), p.clone()));

    collect_valid_chunks_parallel_with(candidate_chunks, concurrency, cancel, probe_fn).await
}

/// Probes candidate GOP chunks concurrently with bounded `ffprobe` parallelism (`concurrency`),
/// dropping zero-packet chunks while preserving the deterministic input sequence order.
pub async fn collect_valid_chunks_parallel(
    chunks: Vec<PathBuf>,
    concurrency: usize,
    probe_timeout: Duration,
    cancel: &CancellationToken,
) -> CoreResult<Vec<PathBuf>> {
    collect_valid_chunks_parallel_with(
        chunks,
        concurrency,
        cancel,
        move |path, task_cancel| async move {
            chunk_has_video_packets(&path, probe_timeout, &task_cancel).await
        },
    )
    .await
}

/// Concurrent bounded chunk validator parameterized by `probe_fn`, preserving input sequence order
/// and cancelling all in-flight probes on external cancellation or the first probe error.
pub async fn collect_valid_chunks_parallel_with<F, Fut>(
    chunks: Vec<PathBuf>,
    concurrency: usize,
    cancel: &CancellationToken,
    mut probe_fn: F,
) -> CoreResult<Vec<PathBuf>>
where
    F: FnMut(PathBuf, CancellationToken) -> Fut,
    Fut: std::future::Future<Output = CoreResult<bool>> + Send + 'static,
{
    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if chunks.is_empty() {
        return Ok(Vec::new());
    }

    let max_in_flight = concurrency.max(1);
    let mut valid_slots: Vec<Option<PathBuf>> = vec![None; chunks.len()];
    let child_cancel = cancel.child_token();
    let mut pending = chunks.into_iter().enumerate();
    let mut tasks = JoinSet::new();
    let mut first_err: Option<CoreError> = None;

    for _ in 0..max_in_flight {
        let Some((idx, path)) = pending.next() else {
            break;
        };
        let fut = probe_fn(path.clone(), child_cancel.clone());
        tasks.spawn(async move {
            let is_valid = fut.await?;
            Ok::<(usize, PathBuf, bool), CoreError>((idx, path, is_valid))
        });
    }

    while !tasks.is_empty() {
        let next = tokio::select! {
            biased;
            _ = cancel.cancelled(), if first_err.is_none() => {
                first_err = Some(CoreError::Cancelled);
                child_cancel.cancel();
                continue;
            }
            res = tasks.join_next() => res,
        };

        let Some(join_res) = next else {
            break;
        };

        match join_res {
            Ok(Ok((idx, path, is_valid))) => {
                if is_valid {
                    valid_slots[idx] = Some(path);
                } else {
                    tracing::debug!(
                        chunk = %path.display(),
                        "skipping empty or zero-packet GOP chunk"
                    );
                }
                if first_err.is_none() && !cancel.is_cancelled() {
                    if let Some((next_idx, next_path)) = pending.next() {
                        let fut = probe_fn(next_path.clone(), child_cancel.clone());
                        tasks.spawn(async move {
                            let is_valid = fut.await?;
                            Ok::<(usize, PathBuf, bool), CoreError>((next_idx, next_path, is_valid))
                        });
                    }
                }
            }
            Ok(Err(err)) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
                child_cancel.cancel();
            }
            Err(join_err) => {
                if first_err.is_none() {
                    if join_err.is_cancelled() {
                        first_err = Some(CoreError::Cancelled);
                    } else {
                        first_err = Some(CoreError::Media(format!(
                            "chunk probe task panicked: {join_err}"
                        )));
                    }
                }
                child_cancel.cancel();
            }
        }
    }

    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if let Some(err) = first_err {
        return Err(err);
    }

    Ok(valid_slots.into_iter().flatten().collect())
}

async fn chunk_has_video_packets(
    path: &Path,
    probe_timeout: Duration,
    cancel: &CancellationToken,
) -> CoreResult<bool> {
    validate_existing_media_input_path(path)?;
    let mut args = vec![
        "-v".to_string(),
        "error".to_string(),
        "-select_streams".to_string(),
        "V:0".to_string(),
        "-count_packets".to_string(),
        "-show_entries".to_string(),
        "stream=nb_read_packets".to_string(),
        "-of".to_string(),
        "csv=p=0".to_string(),
        "-i".to_string(),
        path.to_string_lossy().into_owned(),
    ];
    harden_user_media_input_args(&mut args);

    let mut cmd = Command::new("ffprobe");
    cmd.args(&args);

    let output = match run_sandboxed_command(
        cmd,
        SubprocessLimits::for_probe(probe_timeout),
        cancel,
        None,
    )
    .await
    {
        Ok(out) => out,
        Err(CoreError::Cancelled) => return Err(CoreError::Cancelled),
        Err(err @ CoreError::Timeout(_)) => return Err(err),
        Err(err) => {
            tracing::warn!(
                chunk = %path.display(),
                error = %err,
                "failed running ffprobe chunk packet check; skipping chunk"
            );
            return Ok(false);
        }
    };

    if !output.status.success() {
        tracing::debug!(
            chunk = %path.display(),
            status = %output.status,
            stderr = output.stderr_tail_joined().trim(),
            "ffprobe rejected chunk; filtering out"
        );
        return Ok(false);
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let packets: u64 = stdout
        .lines()
        .next()
        .map(str::trim)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    Ok(packets > 0)
}

pub(super) fn validate_concat_rel_paths_no_symlinks(
    chunks_root_dir: &Path,
    rel_paths: &[PathBuf],
) -> CoreResult<()> {
    for rel_path in rel_paths {
        let mut cur = chunks_root_dir.to_path_buf();
        for comp in rel_path.components() {
            match comp {
                std::path::Component::Normal(part) => {
                    cur.push(part);
                    match std::fs::symlink_metadata(&cur) {
                        Ok(meta) if meta.file_type().is_symlink() => {
                            return Err(CoreError::Validation(format!(
                                "concat chunk path component must not be a symbolic link: '{}'",
                                cur.display()
                            )));
                        }
                        Ok(_) => {}
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                        Err(err) => {
                            return Err(CoreError::Validation(format!(
                                "cannot inspect concat chunk path '{}': {err}",
                                cur.display()
                            )));
                        }
                    }
                }
                std::path::Component::CurDir => {}
                _ => {
                    return Err(CoreError::Validation(format!(
                        "concat chunk path must be relative without '..': '{}'",
                        rel_path.display()
                    )));
                }
            }
        }
    }
    Ok(())
}

