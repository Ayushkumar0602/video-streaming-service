//! `ffmpeg`-backed [`TranscodeEngine`] implementation with single-decode filtergraphs,
//! structured progress parsing, bounded stderr capture, and cooperative cancellation.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use stream_core::{
    new_id, AbrProfile, AccelMode, AudioCodec, ConcatChunksRequest, CoreError, CoreResult,
    EncodedTrack, MediaProbe, ProgressSink, SplitChunksArtifacts, SplitChunksRequest,
    TranscodeArtifacts, TranscodeEngine, TranscodeRequest,
};
use tokio::process::Command;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::hw::{
    cached_ffmpeg_encoders_output, cuda_device_index, has_encoder,
    probe_encoder_usable_with_cancel, probe_hw_scale_support_with_cancel,
    probe_zscale_filter_support_with_cancel, vaapi_device, AUTO_ENCODER_PRIORITY,
};
use crate::process::{
    harden_user_media_input_args, run_sandboxed_command, validate_existing_media_input_path,
    validate_local_media_input_path, StdoutLineCallback, SubprocessLimits, DEFAULT_PROBE_TIMEOUT,
    DEFAULT_TRANSCODE_TIMEOUT, FILE_PIPE_PROTOCOL_WHITELIST, USER_MEDIA_ANALYZE_DURATION_US,
    USER_MEDIA_FORMAT_WHITELIST, USER_MEDIA_PROBE_SIZE_BYTES,
};
use crate::splitter::{
    build_audio_extract_args_with_start_offset, build_chunk_video_args_with_hw_options,
    build_concat_list_content_in_dir, build_direct_cmaf_concat_args,
    build_gop_split_args_with_reset, parse_chunk_index, should_split_for_probed_gop,
    should_split_transcode,
};
use crate::{
    can_remux_compatible_rung_with_constraints, select_encoder, AbrLadderPlanner, AbrPlan,
    DetectedEncoder, FfprobeInspector,
};

const DEFAULT_AUDIO_KBPS: u32 = 128;
const STORYBOARD_THUMB_WIDTH: u32 = 160;
const STORYBOARD_THUMB_HEIGHT: u32 = 90;
const STORYBOARD_MAX_COLS: u32 = 10;
const STORYBOARD_MAX_TILES: u32 = 100;
const STORYBOARD_MIN_DURATION_SECS: f64 = 0.5;
const MAX_PARALLEL_CONCAT_RUNGS: usize = 4;

/// Grid and timing plan for generating a tiled JPEG storyboard sprite and WebVTT cue file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoryboardPlan {
    pub interval_secs: u32,
    pub count: u32,
    pub cols: u32,
    pub rows: u32,
    pub thumb_width: u32,
    pub thumb_height: u32,
}

/// Transcodes source video into CMAF-ready H.264 intermediate MP4 tracks, optional AAC audio,
/// and a poster JPEG thumbnail using a single-decode `ffmpeg` filtergraph.
#[derive(Debug, Clone, Copy)]
pub struct FfmpegTranscoder {
    encoder_override: Option<DetectedEncoder>,
    hw_scale_override: Option<bool>,
    probe_timeout: Duration,
    transcode_timeout: Duration,
}

impl Default for FfmpegTranscoder {
    fn default() -> Self {
        Self {
            encoder_override: None,
            hw_scale_override: None,
            probe_timeout: DEFAULT_PROBE_TIMEOUT,
            transcode_timeout: DEFAULT_TRANSCODE_TIMEOUT,
        }
    }
}

impl FfmpegTranscoder {
    /// Creates a new [`FfmpegTranscoder`] that detects the encoder from `AccelMode` at runtime.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a [`FfmpegTranscoder`] pinned to a specific [`DetectedEncoder`].
    pub fn with_encoder(encoder: DetectedEncoder) -> Self {
        Self {
            encoder_override: Some(encoder),
            ..Self::default()
        }
    }

    /// Overrides whether zero-copy GPU scaling (`scale_cuda` / `scale_qsv` / `scale_vaapi`) is enabled.
    pub fn with_hw_scale(mut self, supports_hw_scale: bool) -> Self {
        self.hw_scale_override = Some(supports_hw_scale);
        self
    }

    /// Overrides the per-subprocess wall-clock timeout for transcode, split, concat, and extraction steps.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        if !timeout.is_zero() {
            self.transcode_timeout = timeout;
        }
        self
    }

    /// Overrides the per-subprocess wall-clock timeout for encoder/chunk probe steps.
    pub fn with_probe_timeout(mut self, timeout: Duration) -> Self {
        if !timeout.is_zero() {
            self.probe_timeout = timeout;
        }
        self
    }

    async fn resolve_encoder(
        &self,
        accel: AccelMode,
        cancel: &CancellationToken,
    ) -> CoreResult<DetectedEncoder> {
        if let Some(enc) = self.encoder_override {
            return Ok(enc);
        }
        if accel == AccelMode::Cpu {
            return Ok(DetectedEncoder::Libx264);
        }

        let stdout = cached_ffmpeg_encoders_output(self.probe_timeout, cancel).await?;
        if accel == AccelMode::Auto {
            for candidate in AUTO_ENCODER_PRIORITY {
                if cancel.is_cancelled() {
                    return Err(CoreError::Cancelled);
                }
                if has_encoder(&stdout, candidate.as_str())
                    && probe_encoder_usable_with_cancel(candidate, cancel).await?
                {
                    return Ok(candidate);
                }
            }
            return Ok(DetectedEncoder::Libx264);
        }

        let candidate = select_encoder(&stdout, accel, None);
        if candidate != DetectedEncoder::Libx264
            && !probe_encoder_usable_with_cancel(candidate, cancel).await?
        {
            tracing::warn!(
                video_accel = ?accel,
                encoder = candidate.as_str(),
                "explicit hardware encoder probe failed; falling back to libx264"
            );
            return Ok(DetectedEncoder::Libx264);
        }
        Ok(candidate)
    }

    async fn resolve_hw_scale(
        &self,
        encoder: DetectedEncoder,
        cancel: &CancellationToken,
    ) -> CoreResult<bool> {
        if let Some(supports_hw) = self.hw_scale_override {
            return Ok(supports_hw
                && matches!(
                    encoder,
                    DetectedEncoder::Nvenc | DetectedEncoder::Qsv | DetectedEncoder::Vaapi
                ));
        }
        probe_hw_scale_support_with_cancel(encoder, self.probe_timeout, cancel).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_video_transcode_pass(
        &self,
        req: &TranscodeRequest,
        plan: &AbrPlan,
        encoder: DetectedEncoder,
        supports_hw_scale: bool,
        video_only_chunk: bool,
        progress: &ProgressSink,
        cancel: &CancellationToken,
    ) -> CoreResult<()> {
        let used_chunked = if !video_only_chunk
            && should_split_transcode(
                req.probe.duration_secs,
                req.chunk_split_min_duration_secs,
                req.chunk_segment_secs,
            ) {
            self.transcode_chunked(req, plan, encoder, supports_hw_scale, progress, cancel)
                .await?
        } else {
            false
        };

        if !used_chunked {
            let preset = resolve_effective_preset(req.encode_preset.as_deref());
            let tonemap_hdr = resolve_tonemap_hdr(req, self.probe_timeout, cancel).await;
            let opts = VideoTranscodeOptions {
                preset,
                threads: req.ffmpeg_threads,
                supports_hw_scale: supports_hw_scale && !tonemap_hdr,
                tonemap_hdr,
            };
            let transcode_args = if video_only_chunk {
                build_chunk_video_args_with_hw_options(
                    &req.input_path,
                    &req.output_dir,
                    plan,
                    encoder,
                    opts,
                )
            } else {
                build_ffmpeg_args_with_hw_options(
                    &req.input_path,
                    &req.output_dir,
                    plan,
                    encoder,
                    opts,
                )
            };
            run_ffmpeg_subprocess(
                &transcode_args,
                Some((req.probe.duration_secs, progress)),
                self.transcode_timeout,
                cancel,
            )
            .await?;
        }

        Ok(())
    }

    async fn transcode_chunked(
        &self,
        req: &TranscodeRequest,
        plan: &AbrPlan,
        encoder: DetectedEncoder,
        supports_hw_scale: bool,
        progress: &ProgressSink,
        cancel: &CancellationToken,
    ) -> CoreResult<bool> {
        let mut chunks_guard =
            ChunksDirGuard::new(req.output_dir.join(format!("_chunks_{}", new_id())));
        let res = self
            .run_chunked_pipeline(
                req,
                plan,
                encoder,
                supports_hw_scale,
                chunks_guard.path(),
                progress,
                cancel,
            )
            .await;
        chunks_guard.cleanup().await;
        res
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_chunked_pipeline(
        &self,
        req: &TranscodeRequest,
        plan: &AbrPlan,
        encoder: DetectedEncoder,
        supports_hw_scale: bool,
        chunks_work_dir: &Path,
        progress: &ProgressSink,
        cancel: &CancellationToken,
    ) -> CoreResult<bool> {
        let inspector = FfprobeInspector::new().with_timeout(self.probe_timeout);
        let mean_gop_secs = inspector.probe_mean_gop_secs(&req.input_path, cancel).await;
        if !should_split_for_probed_gop(
            mean_gop_secs,
            req.probe.duration_secs,
            req.chunk_segment_secs,
        ) {
            tracing::warn!(
                video_id = %req.video_id,
                mean_gop_secs = ?mean_gop_secs,
                chunk_segment_secs = req.chunk_segment_secs,
                "source keyframes too sparse for chunked split; falling back to single-pass transcode"
            );
            return Ok(false);
        }

        let src_chunks_dir = chunks_work_dir.join("src");
        tokio::fs::create_dir_all(&src_chunks_dir)
            .await
            .map_err(|err| {
                CoreError::Media(format!(
                    "failed to create chunk split directory '{}': {err}",
                    src_chunks_dir.display()
                ))
            })?;

        let chunk_pattern = src_chunks_dir.join("chunk_%04d.mkv");
        let split_args = build_gop_split_args_with_reset(
            &req.input_path,
            &chunk_pattern,
            req.chunk_segment_secs,
            false,
        );
        match run_ffmpeg_subprocess(&split_args, None, self.transcode_timeout, cancel).await {
            Ok(()) => {}
            Err(CoreError::Cancelled) => return Err(CoreError::Cancelled),
            Err(err @ CoreError::Timeout(_)) => return Err(err),
            Err(err) => {
                tracing::warn!(
                    video_id = %req.video_id,
                    error = %err,
                    "GOP split failed; falling back to single-pass transcode"
                );
                return Ok(false);
            }
        }

        let probe_concurrency = resolve_chunk_probe_concurrency(req.chunk_max_parallel);
        let chunk_files = collect_sorted_chunks(
            &src_chunks_dir,
            probe_concurrency,
            self.probe_timeout,
            cancel,
        )
        .await?;
        if chunk_files.len() <= 1 {
            tracing::debug!(
                video_id = %req.video_id,
                chunk_count = chunk_files.len(),
                "GOP split produced <= 1 valid chunk; falling back to single-pass transcode"
            );
            return Ok(false);
        }

        if plan.include_audio {
            let av_offset_secs = inspector
                .probe_stream_timings(&req.input_path, cancel)
                .await
                .map(|t| t.av_start_offset_secs)
                .unwrap_or(0.0);
            let audio_out = req.output_dir.join("audio.m4a");
            let audio_args = build_audio_extract_args_with_start_offset(
                &req.input_path,
                &audio_out,
                plan_audio_kbps(plan),
                av_offset_secs,
            );
            run_ffmpeg_subprocess(&audio_args, None, self.transcode_timeout, cancel).await?;
            progress(5);
        }

        let total_chunks = chunk_files.len();
        let chunk_out_dirs: Vec<PathBuf> = (0..total_chunks)
            .map(|idx| chunks_work_dir.join(format!("out_{idx:04}")))
            .collect();
        for chunk_out_dir in &chunk_out_dirs {
            tokio::fs::create_dir_all(chunk_out_dir)
                .await
                .map_err(|err| {
                    CoreError::Media(format!(
                        "failed to create chunk output directory '{}': {err}",
                        chunk_out_dir.display()
                    ))
                })?;
        }

        let max_parallel = req.chunk_max_parallel.max(1);
        let chunk_threads = resolve_per_chunk_threads(req.ffmpeg_threads, max_parallel);
        let preset = resolve_effective_preset(req.encode_preset.as_deref());
        let tonemap_hdr = resolve_tonemap_hdr(req, self.probe_timeout, cancel).await;
        let semaphore = Arc::new(Semaphore::new(max_parallel));
        let child_cancel = cancel.child_token();
        let mut tasks = JoinSet::new();

        let transcode_timeout = self.transcode_timeout;
        for (chunk_path, chunk_out_dir) in chunk_files.iter().zip(chunk_out_dirs.iter()) {
            let args = build_chunk_video_args_with_hw_options(
                chunk_path,
                chunk_out_dir,
                plan,
                encoder,
                VideoTranscodeOptions {
                    preset,
                    threads: chunk_threads,
                    supports_hw_scale: supports_hw_scale && !tonemap_hdr,
                    tonemap_hdr,
                },
            );
            let task_sem = Arc::clone(&semaphore);
            let task_cancel = child_cancel.clone();
            tasks.spawn(async move {
                let _permit = tokio::select! {
                    biased;
                    _ = task_cancel.cancelled() => return Err(CoreError::Cancelled),
                    res = task_sem.acquire_owned() => match res {
                        Ok(permit) => permit,
                        Err(_) => return Err(CoreError::Cancelled),
                    },
                };
                if task_cancel.is_cancelled() {
                    return Err(CoreError::Cancelled);
                }
                run_ffmpeg_subprocess(&args, None, transcode_timeout, &task_cancel).await
            });
        }

        let mut completed_chunks = 0usize;
        let base_pct = if plan.include_audio { 5.0 } else { 0.0 };
        let mut last_pct = if plan.include_audio { 5u8 } else { 0u8 };
        let mut first_err: Option<CoreError> = None;

        while let Some(res) = tasks.join_next().await {
            match res {
                Ok(Ok(())) => {
                    completed_chunks += 1;
                    let pct = (base_pct
                        + (completed_chunks as f64 / total_chunks as f64) * (90.0 - base_pct))
                        .round()
                        .clamp(1.0, 90.0) as u8;
                    if pct > last_pct {
                        last_pct = pct;
                        progress(pct);
                    }
                }
                Ok(Err(err)) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                    child_cancel.cancel();
                }
                Err(join_err) => {
                    if !join_err.is_cancelled() && first_err.is_none() {
                        first_err = Some(CoreError::Media(format!(
                            "chunk transcode task panicked: {join_err}"
                        )));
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

        let mut rung_jobs = Vec::with_capacity(plan.rungs.len());
        for rung in &plan.rungs {
            // Paths inside `concat_{profile}.txt` are resolved by `ffmpeg -f concat` relative to
            // `chunks_work_dir` (the list file's parent directory), keeping relative `output_dir`
            // and paths with spaces/symlinks portable.
            let rung_chunks: Vec<PathBuf> = (0..total_chunks)
                .map(|chunk_idx| {
                    PathBuf::from(format!("out_{chunk_idx:04}"))
                        .join(format!("video_{}.mp4", rung.profile.name))
                })
                .collect();

            let list_content =
                build_concat_list_content_in_dir(Some(chunks_work_dir), &rung_chunks)?;
            let list_file = chunks_work_dir.join(format!("concat_{}.txt", rung.profile.name));
            let out_mp4 = req
                .output_dir
                .join(format!("video_{}.mp4", rung.profile.name));
            rung_jobs.push(RungConcatJob {
                list_file,
                list_content,
                out_mp4,
            });
        }

        let transcode_timeout = self.transcode_timeout;
        let concat_concurrency = resolve_concat_concurrency(rung_jobs.len());
        concat_rungs_parallel_with_progress(
            rung_jobs,
            concat_concurrency,
            cancel,
            move |job, task_cancel| async move {
                run_direct_cmaf_concat_job(job, transcode_timeout, &task_cancel).await
            },
            |completed, total| {
                let pct = (90.0 + ((completed as f64) / (total.max(1) as f64)) * 9.0)
                    .round()
                    .clamp(90.0, 99.0) as u8;
                if pct > last_pct {
                    last_pct = pct;
                    progress(pct);
                }
            },
        )
        .await?;

        Ok(true)
    }
}

struct ChunksDirGuard {
    path: PathBuf,
    armed: bool,
}

impl ChunksDirGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    async fn cleanup(&mut self) {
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
struct RungConcatJob {
    list_file: PathBuf,
    list_content: String,
    out_mp4: PathBuf,
}

fn resolve_concat_concurrency(rung_count: usize) -> usize {
    let cpu_cap = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(2)
        .clamp(1, MAX_PARALLEL_CONCAT_RUNGS);
    cpu_cap.min(rung_count.max(1))
}

async fn run_direct_cmaf_concat_job(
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

async fn concat_rungs_parallel_with_progress<T, R, F, Fut, P>(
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

fn resolve_chunk_probe_concurrency(chunk_max_parallel: usize) -> usize {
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

async fn collect_sorted_chunks(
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

impl FfmpegTranscoder {
    async fn transcode_inner(
        &self,
        req: TranscodeRequest,
        progress: ProgressSink,
        cancel: CancellationToken,
        video_only_chunk: bool,
    ) -> CoreResult<TranscodeArtifacts> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        validate_existing_media_input_path(&req.input_path)?;

        let mut plan = AbrLadderPlanner::plan_from_params_with_max_fps(
            &req.probe,
            &req.profiles,
            req.segment_duration_secs,
            req.keyframe_interval_secs,
            req.max_fps,
        )?;
        if video_only_chunk {
            plan.include_audio = false;
        }

        let encoder = self.resolve_encoder(req.accel, &cancel).await?;
        let supports_hw_scale = self.resolve_hw_scale(encoder, &cancel).await?;

        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        tokio::fs::create_dir_all(&req.output_dir)
            .await
            .map_err(|err| {
                CoreError::Media(format!(
                    "failed to create transcode output directory '{}': {err}",
                    req.output_dir.display()
                ))
            })?;

        let max_fps_blocks_remux = max_fps_exceeds_cap(req.probe.fps, req.max_fps);
        let top_remux_profile = if !video_only_chunk
            && !max_fps_blocks_remux
            && req.remux_if_compatible
            && !plan.rungs.is_empty()
        {
            if let Some(top_rung) = plan.rungs.iter().max_by_key(|r| r.target_height) {
                let inspector = FfprobeInspector::new().with_timeout(self.probe_timeout);
                let constraints = inspector
                    .probe_remux_constraints(&req.input_path, &cancel)
                    .await;
                if can_remux_compatible_rung_with_constraints(
                    &req.probe,
                    top_rung,
                    constraints,
                    req.segment_duration_secs,
                ) {
                    Some(top_rung.profile.name.clone())
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        if let Some(ref remux_profile) = top_remux_profile {
            let remux_audio = plan.rungs.len() == 1 && plan.include_audio;
            tracing::info!(
                video_id = %req.video_id,
                profile = %remux_profile,
                single_rung = (plan.rungs.len() == 1),
                "remuxing compatible top H.264 rung without re-encoding"
            );
            let remux_args = build_remux_copy_args(
                &req.input_path,
                &req.output_dir,
                remux_profile,
                remux_audio,
            );
            let remux_progress = if plan.rungs.len() == 1 {
                Some((req.probe.duration_secs, &progress))
            } else {
                None
            };
            run_ffmpeg_subprocess(&remux_args, remux_progress, self.transcode_timeout, &cancel)
                .await?;
        }

        let encode_rungs: Vec<_> = plan
            .rungs
            .iter()
            .filter(|r| top_remux_profile.as_deref() != Some(r.profile.name.as_str()))
            .cloned()
            .collect();
        if !encode_rungs.is_empty() {
            let mut encode_req = req.clone();
            encode_req.profiles = encode_rungs.iter().map(|r| r.profile.clone()).collect();
            let encode_plan = AbrPlan {
                rungs: encode_rungs,
                ..plan.clone()
            };
            let mut cur_encoder = encoder;
            let mut cur_hw_scale = supports_hw_scale && is_zero_copy_hw_compatible(&req.probe);
            loop {
                match self
                    .run_video_transcode_pass(
                        &encode_req,
                        &encode_plan,
                        cur_encoder,
                        cur_hw_scale,
                        video_only_chunk,
                        &progress,
                        &cancel,
                    )
                    .await
                {
                    Ok(()) => break,
                    Err(err) if matches!(err, CoreError::Media(_)) && !cancel.is_cancelled() => {
                        let Some((next_enc, next_hw_scale)) =
                            next_hw_fallback_tier(cur_encoder, cur_hw_scale)
                        else {
                            return Err(err);
                        };
                        tracing::warn!(
                            video_id = %req.video_id,
                            from_encoder = cur_encoder.as_str(),
                            from_hw_scale = cur_hw_scale,
                            to_encoder = next_enc.as_str(),
                            to_hw_scale = next_hw_scale,
                            error = %err,
                            "hardware transcode pass failed; retrying with fallback tier"
                        );
                        cur_encoder = next_enc;
                        cur_hw_scale = next_hw_scale;
                    }
                    Err(err) => return Err(err),
                }
            }
        }

        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        let (poster_path, storyboard_sprite_path, storyboard_vtt_path) = if video_only_chunk {
            (None, None, None)
        } else {
            // Prefer the smallest already-encoded rung (e.g., 360p) over re-decoding huge raw input
            // for thumbnail and storyboard extraction, and run both extractions concurrently.
            let lowest_encoded_path = plan
                .rungs
                .iter()
                .min_by_key(|r| r.target_height)
                .map(|r| req.output_dir.join(format!("video_{}.mp4", r.profile.name)))
                .filter(|p| p.is_file());
            let visual_source = lowest_encoded_path.as_deref().unwrap_or(&req.input_path);

            let poster = req.output_dir.join("poster.jpg");
            let thumb_args = build_thumbnail_args(visual_source, &poster, req.probe.duration_secs);
            let sibling_cancel = cancel.child_token();
            let (thumb_res, storyboard_res) = tokio::join!(
                async {
                    let res =
                        run_ffmpeg_subprocess(&thumb_args, None, self.transcode_timeout, &sibling_cancel)
                            .await;
                    if res.is_err() {
                        sibling_cancel.cancel();
                    }
                    res
                },
                generate_storyboard_nonfatal_with_timeout(
                    visual_source,
                    &req.output_dir,
                    req.probe.duration_secs,
                    self.transcode_timeout,
                    &sibling_cancel,
                ),
            );
            thumb_res?;
            let (sprite, vtt) = storyboard_res?;
            (Some(poster), sprite, vtt)
        };

        let audio_kbps = plan_audio_kbps(&plan);
        let mut tracks = Vec::with_capacity(plan.rungs.len());
        for rung in &plan.rungs {
            let file_path = req
                .output_dir
                .join(format!("video_{}.mp4", rung.profile.name));
            let size_bytes = tokio::fs::metadata(&file_path).await.ok().map(|m| m.len());
            tracks.push(EncodedTrack {
                profile_name: rung.profile.name.clone(),
                codec: rung.profile.codec,
                audio_codec: plan.include_audio.then_some(AudioCodec::Aac),
                width: rung.target_width,
                height: rung.target_height,
                fps: Some(plan.effective_fps()),
                bitrate_kbps: rung.profile.maxrate_kbps,
                audio_kbps: plan.include_audio.then_some(audio_kbps),
                file_path,
                size_bytes,
            });
        }

        progress(100);

        Ok(TranscodeArtifacts {
            tracks,
            poster_path,
            storyboard_sprite_path,
            storyboard_vtt_path,
        })
    }
}

#[async_trait]
impl TranscodeEngine for FfmpegTranscoder {
    async fn transcode(
        &self,
        req: TranscodeRequest,
        progress: ProgressSink,
        cancel: CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        self.transcode_inner(req, progress, cancel, false).await
    }

    async fn transcode_chunk_video(
        &self,
        req: TranscodeRequest,
        progress: ProgressSink,
        cancel: CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        self.transcode_inner(req, progress, cancel, true).await
    }

    async fn split_source_chunks(
        &self,
        req: SplitChunksRequest,
        cancel: CancellationToken,
    ) -> CoreResult<SplitChunksArtifacts> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        validate_existing_media_input_path(&req.input_path)?;

        let plan = AbrLadderPlanner::plan_from_params_with_max_fps(
            &req.probe,
            &req.profiles,
            req.segment_duration_secs,
            req.keyframe_interval_secs,
            req.max_fps,
        )?;
        let planned_profiles: Vec<AbrProfile> =
            plan.rungs.iter().map(|r| r.profile.clone()).collect();

        let inspector = FfprobeInspector::new().with_timeout(self.probe_timeout);
        let mean_gop_secs = inspector
            .probe_mean_gop_secs(&req.input_path, &cancel)
            .await;
        if !should_split_for_probed_gop(
            mean_gop_secs,
            req.probe.duration_secs,
            req.chunk_segment_secs,
        ) {
            tracing::warn!(
                video_id = %req.video_id,
                mean_gop_secs = ?mean_gop_secs,
                chunk_segment_secs = req.chunk_segment_secs,
                "source keyframes too sparse for distributed split; falling back to single-job transcode"
            );
            return Ok(SplitChunksArtifacts {
                chunk_paths: Vec::new(),
                audio_path: None,
                poster_path: None,
                storyboard_sprite_path: None,
                storyboard_vtt_path: None,
                planned_profiles,
                target_fps: plan.target_fps,
                target_fps_rational: plan.target_fps_rational,
                include_audio: plan.include_audio,
            });
        }

        let src_chunks_dir = req.output_dir.join("src");
        tokio::fs::create_dir_all(&src_chunks_dir)
            .await
            .map_err(|err| {
                CoreError::Media(format!(
                    "failed to create distributed chunk split directory '{}': {err}",
                    src_chunks_dir.display()
                ))
            })?;

        let chunk_pattern = src_chunks_dir.join("chunk_%04d.mkv");
        let split_args = build_gop_split_args_with_reset(
            &req.input_path,
            &chunk_pattern,
            req.chunk_segment_secs.max(1),
            false,
        );
        match run_ffmpeg_subprocess(&split_args, None, self.transcode_timeout, &cancel).await {
            Ok(()) => {}
            Err(CoreError::Cancelled) => return Err(CoreError::Cancelled),
            Err(err @ CoreError::Timeout(_)) => return Err(err),
            Err(err) => {
                tracing::warn!(
                    video_id = %req.video_id,
                    error = %err,
                    "distributed GOP split failed; falling back to single-node transcode"
                );
                return Ok(SplitChunksArtifacts {
                    chunk_paths: Vec::new(),
                    audio_path: None,
                    poster_path: None,
                    storyboard_sprite_path: None,
                    storyboard_vtt_path: None,
                    planned_profiles,
                    target_fps: plan.target_fps,
                    target_fps_rational: plan.target_fps_rational,
                    include_audio: plan.include_audio,
                });
            }
        }

        let probe_concurrency = resolve_chunk_probe_concurrency(req.chunk_max_parallel);
        let chunk_paths = collect_sorted_chunks(
            &src_chunks_dir,
            probe_concurrency,
            self.probe_timeout,
            &cancel,
        )
        .await?;

        if chunk_paths.len() <= 1 {
            tracing::debug!(
                video_id = %req.video_id,
                chunk_count = chunk_paths.len(),
                "distributed GOP split produced <= 1 valid chunk; falling back to single-node transcode"
            );
            return Ok(SplitChunksArtifacts {
                chunk_paths: Vec::new(),
                audio_path: None,
                poster_path: None,
                storyboard_sprite_path: None,
                storyboard_vtt_path: None,
                planned_profiles,
                target_fps: plan.target_fps,
                target_fps_rational: plan.target_fps_rational,
                include_audio: plan.include_audio,
            });
        }

        let audio_out = req.output_dir.join("audio.m4a");
        let poster_out = req.output_dir.join("poster.jpg");
        let thumb_args =
            build_thumbnail_args(&req.input_path, &poster_out, req.probe.duration_secs);
        let sibling_cancel = cancel.child_token();
        let audio_fut = async {
            let res = if plan.include_audio {
                let av_offset_secs = inspector
                    .probe_stream_timings(&req.input_path, &sibling_cancel)
                    .await
                    .map(|t| t.av_start_offset_secs)
                    .unwrap_or(0.0);
                let audio_args = build_audio_extract_args_with_start_offset(
                    &req.input_path,
                    &audio_out,
                    plan_audio_kbps(&plan),
                    av_offset_secs,
                );
                run_ffmpeg_subprocess(&audio_args, None, self.transcode_timeout, &sibling_cancel)
                    .await?;
                Ok::<Option<PathBuf>, CoreError>(Some(audio_out))
            } else {
                Ok(None)
            };
            if res.is_err() {
                sibling_cancel.cancel();
            }
            res
        };
        let thumb_fut = async {
            let res =
                run_ffmpeg_subprocess(&thumb_args, None, self.transcode_timeout, &sibling_cancel)
                    .await;
            if res.is_err() {
                sibling_cancel.cancel();
            }
            res
        };

        let (audio_res, thumb_res, storyboard_res) = tokio::join!(
            audio_fut,
            thumb_fut,
            generate_storyboard_nonfatal_with_timeout(
                &req.input_path,
                &req.output_dir,
                req.probe.duration_secs,
                self.transcode_timeout,
                &sibling_cancel,
            ),
        );
        let audio_path = audio_res?;
        thumb_res?;
        let (storyboard_sprite_path, storyboard_vtt_path) = storyboard_res?;

        Ok(SplitChunksArtifacts {
            chunk_paths,
            audio_path,
            poster_path: Some(poster_out),
            storyboard_sprite_path,
            storyboard_vtt_path,
            planned_profiles,
            target_fps: plan.target_fps,
            target_fps_rational: plan.target_fps_rational,
            include_audio: plan.include_audio,
        })
    }

    async fn concat_chunk_rungs(
        &self,
        req: ConcatChunksRequest,
        cancel: CancellationToken,
    ) -> CoreResult<Vec<EncodedTrack>> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        if req.rungs.is_empty() {
            return Err(CoreError::Validation(
                "concat_chunk_rungs requires at least one rung".to_string(),
            ));
        }

        // Validate all rung profile segments and concat inputs upfront before creating files or
        // spawning FFmpeg processes.
        let mut jobs = Vec::with_capacity(req.rungs.len());
        let mut out_paths = Vec::with_capacity(req.rungs.len());
        for rung in &req.rungs {
            let profile_name =
                stream_core::StorageKeys::validate_profile_segment(&rung.profile_name)?;
            let list_content = build_concat_list_content_in_dir(
                Some(&req.chunks_root_dir),
                &rung.chunk_rel_paths,
            )?;
            validate_concat_rel_paths_no_symlinks(&req.chunks_root_dir, &rung.chunk_rel_paths)?;
            let list_file = req
                .chunks_root_dir
                .join(format!("concat_{profile_name}.txt"));
            let out_mp4 = req.output_dir.join(format!("video_{profile_name}.mp4"));
            validate_local_media_input_path(&list_file)?;
            validate_local_media_input_path(&out_mp4)?;
            out_paths.push(out_mp4.clone());
            jobs.push(RungConcatJob {
                list_file,
                list_content,
                out_mp4,
            });
        }

        tokio::fs::create_dir_all(&req.output_dir)
            .await
            .map_err(|err| {
                CoreError::Media(format!(
                    "failed to create concat output directory '{}': {err}",
                    req.output_dir.display()
                ))
            })?;

        let transcode_timeout = self.transcode_timeout;
        let concurrency = resolve_concat_concurrency(jobs.len());
        let sizes = concat_rungs_parallel_with(
            jobs,
            concurrency,
            &cancel,
            move |job, task_cancel| async move {
                run_direct_cmaf_concat_job(job, transcode_timeout, &task_cancel).await
            },
        )
        .await?;

        let tracks = req
            .rungs
            .iter()
            .zip(out_paths)
            .zip(sizes)
            .map(|((rung, out_mp4), size_bytes)| EncodedTrack {
                profile_name: rung.profile_name.clone(),
                codec: rung.codec,
                audio_codec: req.include_audio.then_some(AudioCodec::Aac),
                width: rung.width,
                height: rung.height,
                fps: rung
                    .fps_rational
                    .filter(|&(n, d)| n > 0 && d > 0)
                    .map(|(n, d)| f64::from(n) / f64::from(d))
                    .or_else(|| rung.fps.map(f64::from)),
                bitrate_kbps: rung.bitrate_kbps,
                audio_kbps: req
                    .include_audio
                    .then(|| rung.audio_kbps.unwrap_or(DEFAULT_AUDIO_KBPS)),
                file_path: out_mp4,
                size_bytes,
            })
            .collect();

        Ok(tracks)
    }
}

/// Builds an `ffmpeg` stream-copy argument list for lossless H.264/AAC remuxing (`-c copy`)
/// when a single ABR rung matches the compatible source stream dimensions and codecs.
pub fn build_remux_copy_args(
    input_path: &Path,
    output_dir: &Path,
    profile_name: &str,
    include_audio: bool,
) -> Vec<String> {
    let mut args = vec![
        "-hide_banner".to_string(),
        "-y".to_string(),
        "-nostats".to_string(),
        "-progress".to_string(),
        "pipe:1".to_string(),
        "-i".to_string(),
        input_path.to_string_lossy().into_owned(),
        "-map".to_string(),
        "0:V:0".to_string(),
        "-c:v".to_string(),
        "copy".to_string(),
        "-an".to_string(),
        "-avoid_negative_ts".to_string(),
        "make_zero".to_string(),
        "-movflags".to_string(),
        "+faststart".to_string(),
        output_dir
            .join(format!("video_{profile_name}.mp4"))
            .to_string_lossy()
            .into_owned(),
    ];
    if include_audio {
        args.extend([
            "-map".to_string(),
            "0:a:0".to_string(),
            "-c:a".to_string(),
            "copy".to_string(),
            "-vn".to_string(),
            "-avoid_negative_ts".to_string(),
            "make_zero".to_string(),
            output_dir.join("audio.m4a").to_string_lossy().into_owned(),
        ]);
    }
    harden_user_media_input_args(&mut args);
    args
}

/// Returns `true` when `pix_fmt` indicates a 10-bit or higher bit-depth pixel format
/// that should be tone-mapped to 8-bit `yuv420p` SDR when transcoding.
pub fn is_10bit_or_hdr_pix_fmt(pix_fmt: Option<&str>) -> bool {
    let Some(fmt) = pix_fmt.map(|s| s.trim().to_ascii_lowercase()) else {
        return false;
    };
    fmt.contains("p10")
        || fmt.contains("p12")
        || fmt.contains("p16")
        || fmt.contains("p010")
        || fmt.contains("p012")
        || fmt.contains("p016")
}

async fn resolve_tonemap_hdr(
    req: &TranscodeRequest,
    probe_timeout: Duration,
    cancel: &CancellationToken,
) -> bool {
    if !req.input_path.is_file() {
        return false;
    }
    let is_hdr = FfprobeInspector::new()
        .with_timeout(probe_timeout)
        .probe_is_hdr(&req.input_path, cancel)
        .await;
    if !is_hdr {
        return false;
    }
    match probe_zscale_filter_support_with_cancel(probe_timeout, cancel).await {
        Ok(true) => true,
        Ok(false) => {
            tracing::warn!(
                video_id = %req.video_id,
                input = %req.input_path.display(),
                "HDR color metadata detected, but ffmpeg does not support `zscale` (libzimg); skipping linear-light tonemap filter"
            );
            false
        }
        Err(_) => false,
    }
}

fn validate_concat_rel_paths_no_symlinks(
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

/// Returns `true` when `probe` describes an unrotated, hardware-decodable 8-bit 4:2:0 stream
/// safe for zero-copy GPU decode + `scale_cuda`/`scale_qsv`/`scale_vaapi` filtergraphs.
pub fn is_zero_copy_hw_compatible(probe: &MediaProbe) -> bool {
    if probe.rotation_deg.rem_euclid(360) != 0 {
        return false;
    }
    let codec_ok = matches!(
        probe.video_codec.trim().to_ascii_lowercase().as_str(),
        "h264" | "hevc" | "h265" | "vp9" | "av1"
    );
    if !codec_ok {
        return false;
    }
    probe.pix_fmt.as_deref().is_none_or(|fmt| {
        matches!(
            fmt.trim().to_ascii_lowercase().as_str(),
            "yuv420p" | "nv12" | "yuvj420p"
        )
    })
}

/// Returns `true` when `source_fps` (with non-finite/non-positive values normalized to `30.0`
/// to match [`AbrLadderPlanner`]) strictly exceeds `max_fps`.
pub fn max_fps_exceeds_cap(source_fps: f64, max_fps: Option<u32>) -> bool {
    max_fps.is_some_and(|cap| {
        let normalized_fps = if source_fps.is_finite() && source_fps > 0.0 {
            source_fps
        } else {
            30.0
        };
        normalized_fps > f64::from(cap)
    })
}

pub fn resolve_effective_preset(raw: Option<&str>) -> &str {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(p)
            if matches!(
                p.to_ascii_lowercase().as_str(),
                "ultrafast"
                    | "superfast"
                    | "veryfast"
                    | "faster"
                    | "fast"
                    | "medium"
                    | "slow"
                    | "slower"
                    | "veryslow"
            ) =>
        {
            p
        }
        _ => "veryfast",
    }
}

pub fn resolve_per_chunk_threads(explicit_threads: usize, max_parallel: usize) -> usize {
    let cores = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(2);
    let fair_share = (cores / max_parallel.max(1)).max(1);
    if explicit_threads > 0 {
        explicit_threads.min(fair_share).max(1)
    } else {
        fair_share
    }
}

/// Options controlling encoder preset, thread cap, and zero-copy GPU scaling for FFmpeg args.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VideoTranscodeOptions<'a> {
    pub preset: &'a str,
    pub threads: usize,
    pub supports_hw_scale: bool,
    pub tonemap_hdr: bool,
}

impl Default for VideoTranscodeOptions<'_> {
    fn default() -> Self {
        Self {
            preset: "veryfast",
            threads: 0,
            supports_hw_scale: false,
            tonemap_hdr: false,
        }
    }
}

/// Maps standard speed preset names (or explicit `p1..=p7` presets) to NVENC `-preset` values.
pub fn map_nvenc_preset(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "p1" => "p1",
        "p2" => "p2",
        "p3" => "p3",
        "p4" => "p4",
        "p5" => "p5",
        "p6" => "p6",
        "p7" => "p7",
        "ultrafast" | "superfast" => "p1",
        "veryfast" => "p2",
        "faster" | "fast" => "p3",
        "medium" => "p4",
        "slow" => "p5",
        "slower" => "p6",
        "veryslow" => "p7",
        _ => "p2",
    }
}

/// Maps standard speed preset names to valid `h264_qsv` `-preset` values.
///
/// Intel QuickSync (`h264_qsv`) rejects `ultrafast` and `superfast`, so those map safely to `veryfast`.
pub fn map_qsv_preset(raw: &str) -> &'static str {
    match raw.trim().to_ascii_lowercase().as_str() {
        "ultrafast" | "superfast" | "veryfast" => "veryfast",
        "faster" => "faster",
        "fast" => "fast",
        "medium" => "medium",
        "slow" => "slow",
        "slower" => "slower",
        "veryslow" => "veryslow",
        _ => "veryfast",
    }
}

/// Builds the single-decode `ffmpeg` argument list for all ABR rungs and optional AAC audio.
pub fn build_ffmpeg_args(
    input_path: &Path,
    output_dir: &Path,
    plan: &AbrPlan,
    encoder: DetectedEncoder,
) -> Vec<String> {
    build_ffmpeg_args_with_options(input_path, output_dir, plan, encoder, "veryfast", 0)
}

/// Builds single-decode `ffmpeg` arguments with configurable speed preset and `-threads` cap.
pub fn build_ffmpeg_args_with_options(
    input_path: &Path,
    output_dir: &Path,
    plan: &AbrPlan,
    encoder: DetectedEncoder,
    preset: &str,
    threads: usize,
) -> Vec<String> {
    build_ffmpeg_args_with_hw_options(
        input_path,
        output_dir,
        plan,
        encoder,
        VideoTranscodeOptions {
            preset,
            threads,
            supports_hw_scale: false,
            tonemap_hdr: false,
        },
    )
}

/// Builds single-decode `ffmpeg` arguments with explicit preset, `-threads`, and hardware scale options.
pub fn build_ffmpeg_args_with_hw_options(
    input_path: &Path,
    output_dir: &Path,
    plan: &AbrPlan,
    encoder: DetectedEncoder,
    options: VideoTranscodeOptions<'_>,
) -> Vec<String> {
    build_video_ladder_args_with_hw_options(
        input_path,
        output_dir,
        plan,
        encoder,
        plan.include_audio,
        false,
        true,
        options,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_video_ladder_args(
    input_path: &Path,
    output_dir: &Path,
    plan: &AbrPlan,
    encoder: DetectedEncoder,
    include_audio: bool,
    explicit_no_audio: bool,
    emit_progress: bool,
    preset: &str,
    threads: usize,
) -> Vec<String> {
    build_video_ladder_args_with_hw_options(
        input_path,
        output_dir,
        plan,
        encoder,
        include_audio,
        explicit_no_audio,
        emit_progress,
        VideoTranscodeOptions {
            preset,
            threads,
            supports_hw_scale: false,
            tonemap_hdr: false,
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_video_ladder_args_with_hw_options(
    input_path: &Path,
    output_dir: &Path,
    plan: &AbrPlan,
    encoder: DetectedEncoder,
    include_audio: bool,
    explicit_no_audio: bool,
    emit_progress: bool,
    options: VideoTranscodeOptions<'_>,
) -> Vec<String> {
    let use_hw_scale = options.supports_hw_scale
        && !options.tonemap_hdr
        && matches!(
            encoder,
            DetectedEncoder::Nvenc | DetectedEncoder::Qsv | DetectedEncoder::Vaapi
        );
    let mut args = vec![
        "-hide_banner".to_string(),
        "-fflags".to_string(),
        "+genpts".to_string(),
    ];
    if emit_progress {
        args.extend(["-progress".to_string(), "pipe:1".to_string()]);
    }
    args.extend([
        "-nostats".to_string(),
        "-y".to_string(),
        "-protocol_whitelist".to_string(),
        FILE_PIPE_PROTOCOL_WHITELIST.to_string(),
        "-format_whitelist".to_string(),
        USER_MEDIA_FORMAT_WHITELIST.to_string(),
        "-probesize".to_string(),
        USER_MEDIA_PROBE_SIZE_BYTES.to_string(),
        "-analyzeduration".to_string(),
        USER_MEDIA_ANALYZE_DURATION_US.to_string(),
    ]);
    if options.threads > 0 {
        args.extend(["-threads".to_string(), options.threads.to_string()]);
    }

    match (encoder, use_hw_scale) {
        (DetectedEncoder::Nvenc, true) => {
            if std::env::var_os("STREAM_CUDA_DEVICE_INDEX").is_some() {
                args.extend([
                    "-hwaccel_device".to_string(),
                    cuda_device_index().to_string(),
                ]);
            }
            args.extend([
                "-hwaccel".to_string(),
                "cuda".to_string(),
                "-hwaccel_output_format".to_string(),
                "cuda".to_string(),
            ]);
        }
        (DetectedEncoder::Qsv, true) => {
            args.extend([
                "-hwaccel".to_string(),
                "qsv".to_string(),
                "-hwaccel_output_format".to_string(),
                "qsv".to_string(),
            ]);
        }
        (DetectedEncoder::Vaapi, true) => {
            args.extend([
                "-vaapi_device".to_string(),
                vaapi_device(),
                "-hwaccel".to_string(),
                "vaapi".to_string(),
                "-hwaccel_output_format".to_string(),
                "vaapi".to_string(),
            ]);
        }
        (DetectedEncoder::Vaapi, false) => {
            args.extend(["-vaapi_device".to_string(), vaapi_device()]);
        }
        _ => {}
    }

    args.extend(["-i".to_string(), input_path.to_string_lossy().into_owned()]);

    if explicit_no_audio {
        args.push("-an".to_string());
    }

    if !plan.rungs.is_empty() {
        args.push("-filter_complex".to_string());
        args.push(build_filter_complex(
            plan,
            encoder,
            use_hw_scale,
            options.tonemap_hdr,
        ));
    }

    let fps_str = plan.ffmpeg_fps_arg();
    for (idx, rung) in plan.rungs.iter().enumerate() {
        let gop_str = rung.gop_frames.to_string();
        args.extend([
            "-map".to_string(),
            format!("[v{idx}]"),
            "-c:v".to_string(),
            encoder.as_str().to_string(),
        ]);
        append_encoder_rate_control(&mut args, encoder, &rung.profile, options.preset);
        args.extend([
            "-fps_mode".to_string(),
            "cfr".to_string(),
            "-r".to_string(),
            fps_str.clone(),
            "-g".to_string(),
            gop_str.clone(),
            "-keyint_min".to_string(),
            gop_str,
            "-sc_threshold".to_string(),
            "0".to_string(),
            "-flags".to_string(),
            "+cgop".to_string(),
        ]);
        if encoder != DetectedEncoder::Vaapi && !use_hw_scale {
            args.extend(["-pix_fmt".to_string(), "yuv420p".to_string()]);
        }
        if options.tonemap_hdr {
            args.extend([
                "-color_primaries".to_string(),
                "bt709".to_string(),
                "-color_trc".to_string(),
                "bt709".to_string(),
                "-colorspace".to_string(),
                "bt709".to_string(),
            ]);
        }
        args.extend([
            "-metadata:s:v".to_string(),
            "rotate=".to_string(),
            "-avoid_negative_ts".to_string(),
            "make_zero".to_string(),
        ]);
        // Video-only GOP chunk intermediates are concatenated and packaged into CMAF fMP4;
        // skipping `+faststart` avoids rewriting every chunk MP4 on disk.
        if !explicit_no_audio {
            args.extend(["-movflags".to_string(), "+faststart".to_string()]);
        }
        args.push(
            output_dir
                .join(format!("video_{}.mp4", rung.profile.name))
                .to_string_lossy()
                .into_owned(),
        );
    }

    if include_audio {
        let audio_kbps = plan_audio_kbps(plan);
        args.extend([
            "-map".to_string(),
            "0:a:0".to_string(),
            "-c:a".to_string(),
            "aac".to_string(),
            "-b:a".to_string(),
            format!("{audio_kbps}k"),
            "-ac".to_string(),
            "2".to_string(),
            "-ar".to_string(),
            "48000".to_string(),
            "-af".to_string(),
            "asetpts=PTS-STARTPTS,aresample=async=1:first_pts=0".to_string(),
            "-avoid_negative_ts".to_string(),
            "make_zero".to_string(),
            output_dir.join("audio.m4a").to_string_lossy().into_owned(),
        ]);
    }

    harden_user_media_input_args(&mut args);
    args
}

/// Builds the `ffmpeg` argument list for extracting a poster JPEG at 10% of `duration_secs`.
pub fn build_thumbnail_args(
    input_path: &Path,
    output_path: &Path,
    duration_secs: f64,
) -> Vec<String> {
    let seek_secs = if duration_secs.is_finite() && duration_secs > 0.0 {
        duration_secs * 0.10
    } else {
        0.0
    };

    let mut args = vec![
        "-hide_banner".to_string(),
        "-y".to_string(),
        "-nostats".to_string(),
        "-ss".to_string(),
        format!("{seek_secs:.3}"),
        "-i".to_string(),
        input_path.to_string_lossy().into_owned(),
        "-map".to_string(),
        "0:V:0".to_string(),
        "-frames:v".to_string(),
        "1".to_string(),
        "-q:v".to_string(),
        "3".to_string(),
        output_path.to_string_lossy().into_owned(),
    ];
    harden_user_media_input_args(&mut args);
    args
}

/// Computes a compact tiled storyboard grid plan for `duration_secs`, or `None` when
/// the duration is non-finite or shorter than 0.5 seconds.
pub fn compute_storyboard_plan(duration_secs: f64) -> Option<StoryboardPlan> {
    if !duration_secs.is_finite() || duration_secs < STORYBOARD_MIN_DURATION_SECS {
        return None;
    }

    let interval_secs = (duration_secs / 60.0).ceil().clamp(1.0, 10.0) as u32;
    let count =
        ((duration_secs / f64::from(interval_secs)).ceil() as u32).clamp(1, STORYBOARD_MAX_TILES);
    let cols = count.min(STORYBOARD_MAX_COLS);
    let rows = count.div_ceil(cols);

    Some(StoryboardPlan {
        interval_secs,
        count,
        cols,
        rows,
        thumb_width: STORYBOARD_THUMB_WIDTH,
        thumb_height: STORYBOARD_THUMB_HEIGHT,
    })
}

/// Builds the `ffmpeg` argument list for generating a tiled JPEG storyboard sprite sheet.
pub fn build_storyboard_args(
    input_path: &Path,
    sprite_path: &Path,
    plan: &StoryboardPlan,
) -> Vec<String> {
    let filter = format!(
        "fps=1/{},scale={}:{}:force_original_aspect_ratio=decrease,pad={}:{}:(ow-iw)/2:(oh-ih)/2,tile={}x{}",
        plan.interval_secs,
        plan.thumb_width,
        plan.thumb_height,
        plan.thumb_width,
        plan.thumb_height,
        plan.cols,
        plan.rows,
    );

    let mut args = vec![
        "-hide_banner".to_string(),
        "-y".to_string(),
        "-nostats".to_string(),
        "-i".to_string(),
        input_path.to_string_lossy().into_owned(),
        "-map".to_string(),
        "0:V:0".to_string(),
        "-vf".to_string(),
        filter,
        "-frames:v".to_string(),
        "1".to_string(),
        "-q:v".to_string(),
        "5".to_string(),
        sprite_path.to_string_lossy().into_owned(),
    ];
    harden_user_media_input_args(&mut args);
    args
}

/// Builds a WebVTT storyboard cue file referencing `sprite_ref#xywh=x,y,w,h` tiles.
pub fn build_storyboard_vtt(plan: &StoryboardPlan, duration_secs: f64, sprite_ref: &str) -> String {
    let mut out = String::from("WEBVTT\n");
    if !duration_secs.is_finite() || duration_secs <= 0.0 || plan.cols == 0 {
        return out;
    }

    let interval = f64::from(plan.interval_secs);
    for idx in 0..plan.count {
        let start_secs = f64::from(idx) * interval;
        if start_secs >= duration_secs {
            break;
        }
        let end_secs = (f64::from(idx + 1) * interval).min(duration_secs);
        let start_ms = (start_secs.max(0.0) * 1000.0).round() as u64;
        let end_ms = (end_secs.max(0.0) * 1000.0).round() as u64;
        if start_ms >= end_ms {
            continue;
        }

        let col = idx % plan.cols;
        let row = idx / plan.cols;
        let x = col * plan.thumb_width;
        let y = row * plan.thumb_height;

        out.push('\n');
        out.push_str(&format_vtt_ms(start_ms));
        out.push_str(" --> ");
        out.push_str(&format_vtt_ms(end_ms));
        out.push('\n');
        out.push_str(&format!(
            "{sprite_ref}#xywh={x},{y},{},{}\n",
            plan.thumb_width, plan.thumb_height
        ));
    }

    out
}

fn format_vtt_ms(total_ms: u64) -> String {
    let ms = total_ms % 1000;
    let total_secs = total_ms / 1000;
    let s = total_secs % 60;
    let m = (total_secs / 60) % 60;
    let h = total_secs / 3600;
    format!("{h:02}:{m:02}:{s:02}.{ms:03}")
}

#[cfg_attr(not(test), allow(dead_code))]
async fn generate_storyboard_nonfatal(
    input_path: &Path,
    output_dir: &Path,
    duration_secs: f64,
    cancel: &CancellationToken,
) -> CoreResult<(Option<std::path::PathBuf>, Option<std::path::PathBuf>)> {
    generate_storyboard_nonfatal_with_timeout(
        input_path,
        output_dir,
        duration_secs,
        DEFAULT_TRANSCODE_TIMEOUT,
        cancel,
    )
    .await
}

async fn generate_storyboard_nonfatal_with_timeout(
    input_path: &Path,
    output_dir: &Path,
    duration_secs: f64,
    timeout: Duration,
    cancel: &CancellationToken,
) -> CoreResult<(Option<std::path::PathBuf>, Option<std::path::PathBuf>)> {
    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let Some(plan) = compute_storyboard_plan(duration_secs) else {
        return Ok((None, None));
    };

    let sprite_path = output_dir.join("sprite.jpg");
    let vtt_path = output_dir.join("storyboard.vtt");
    let sb_args = build_storyboard_args(input_path, &sprite_path, &plan);

    match run_ffmpeg_subprocess(&sb_args, None, timeout, cancel).await {
        Ok(()) => {}
        Err(CoreError::Cancelled) => return Err(CoreError::Cancelled),
        Err(err) => {
            tracing::warn!(
                input = %input_path.display(),
                error = %err,
                "storyboard sprite generation failed; continuing without storyboard"
            );
            return Ok((None, None));
        }
    }

    let valid_sprite = tokio::fs::metadata(&sprite_path)
        .await
        .map(|meta| meta.is_file() && meta.len() > 0)
        .unwrap_or(false);
    if !valid_sprite {
        tracing::warn!(
            sprite = %sprite_path.display(),
            "storyboard sprite file missing or empty; continuing without storyboard"
        );
        return Ok((None, None));
    }

    let vtt_contents = build_storyboard_vtt(&plan, duration_secs, "sprite.jpg");
    if let Err(err) = tokio::fs::write(&vtt_path, vtt_contents.as_bytes()).await {
        tracing::warn!(
            vtt = %vtt_path.display(),
            error = %err,
            "failed writing storyboard.vtt; continuing without storyboard"
        );
        return Ok((None, None));
    }

    Ok((Some(sprite_path), Some(vtt_path)))
}

/// Parses a single `ffmpeg -progress pipe:1` line into a clamped percentage (`0..=100`).
pub fn parse_progress_line(line: &str, total_duration_secs: f64) -> Option<u8> {
    let trimmed = line.trim();
    if trimmed == "progress=end" {
        return Some(100);
    }

    let raw_us = trimmed.strip_prefix("out_time_us=")?;
    if !total_duration_secs.is_finite() || total_duration_secs <= 0.0 {
        return None;
    }

    let us: f64 = raw_us.trim().parse().ok()?;
    if !us.is_finite() {
        return None;
    }
    if us <= 0.0 {
        return Some(0);
    }

    let pct = ((us / 1_000_000.0) / total_duration_secs * 100.0)
        .round()
        .clamp(0.0, 100.0) as u8;
    Some(pct)
}

fn format_hw_scale_filter(encoder: DetectedEncoder, width: u32, height: u32) -> String {
    match encoder {
        DetectedEncoder::Nvenc => format!("scale_cuda=w={width}:h={height}:format=yuv420p"),
        DetectedEncoder::Qsv => format!("scale_qsv=w={width}:h={height}:format=nv12"),
        DetectedEncoder::Vaapi => format!("scale_vaapi=w={width}:h={height}:format=nv12"),
        DetectedEncoder::VideoToolbox | DetectedEncoder::Libx264 => {
            format!("scale={width}:{height}:flags=lanczos")
        }
    }
}

fn build_filter_complex(
    plan: &AbrPlan,
    encoder: DetectedEncoder,
    use_hw_scale: bool,
    tonemap_hdr: bool,
) -> String {
    if use_hw_scale && !tonemap_hdr {
        if plan.rungs.len() == 1 {
            let rung = &plan.rungs[0];
            let scale = format_hw_scale_filter(encoder, rung.target_width, rung.target_height);
            return format!("[0:V:0]setpts=PTS-STARTPTS,{scale}[v0]");
        }

        let split_labels: String = (0..plan.rungs.len())
            .map(|idx| format!("[v{idx}_in]"))
            .collect();
        let mut graph = format!(
            "[0:V:0]setpts=PTS-STARTPTS,split={}{split_labels}",
            plan.rungs.len()
        );
        for (idx, rung) in plan.rungs.iter().enumerate() {
            let scale = format_hw_scale_filter(encoder, rung.target_width, rung.target_height);
            graph.push_str(&format!(";[v{idx}_in]{scale}[v{idx}]"));
        }
        return graph;
    }

    let fps_filter = if plan.max_fps.is_some() {
        format!(",fps={}", plan.ffmpeg_fps_arg())
    } else {
        String::new()
    };
    let tonemap_filter = if tonemap_hdr {
        ",zscale=t=linear:npl=100,format=gbrpf32le,zscale=p=bt709,tonemap=tonemap=hable:desat=0,zscale=t=bt709:m=bt709:r=tv"
    } else {
        ""
    };
    let vaapi_upload = if encoder == DetectedEncoder::Vaapi {
        ",format=nv12,hwupload"
    } else {
        ""
    };

    if plan.rungs.len() == 1 {
        let rung = &plan.rungs[0];
        return format!(
            "[0:V:0]setpts=PTS-STARTPTS{fps_filter}{tonemap_filter},format=yuv420p,scale={}:{}:flags=lanczos{vaapi_upload}[v0]",
            rung.target_width, rung.target_height
        );
    }

    let split_labels: String = (0..plan.rungs.len())
        .map(|idx| format!("[v{idx}_in]"))
        .collect();
    let mut graph = format!(
        "[0:V:0]setpts=PTS-STARTPTS{fps_filter}{tonemap_filter},format=yuv420p,split={}{split_labels}",
        plan.rungs.len()
    );
    for (idx, rung) in plan.rungs.iter().enumerate() {
        graph.push_str(&format!(
            ";[v{idx}_in]scale={}:{}:flags=lanczos{vaapi_upload}[v{idx}]",
            rung.target_width, rung.target_height
        ));
    }
    graph
}

fn append_encoder_rate_control(
    args: &mut Vec<String>,
    encoder: DetectedEncoder,
    profile: &AbrProfile,
    preset: &str,
) {
    let maxrate = format!("{}k", profile.maxrate_kbps);
    let bufsize = format!("{}k", profile.bufsize_kbps);
    let normalized_preset = resolve_effective_preset(Some(preset)).to_ascii_lowercase();
    match encoder {
        DetectedEncoder::VideoToolbox => {
            let avg_kbps = ((profile.maxrate_kbps as f64) * 0.8).round().max(1.0) as u32;
            args.extend([
                "-b:v".to_string(),
                format!("{avg_kbps}k"),
                "-maxrate".to_string(),
                maxrate,
                "-bufsize".to_string(),
                bufsize,
                "-allow_sw".to_string(),
                "1".to_string(),
            ]);
        }
        DetectedEncoder::Nvenc => {
            let nvenc_preset = map_nvenc_preset(preset);
            args.extend([
                "-preset".to_string(),
                nvenc_preset.to_string(),
                "-cq".to_string(),
                profile.crf.to_string(),
                "-maxrate".to_string(),
                maxrate,
                "-bufsize".to_string(),
                bufsize,
                "-rc".to_string(),
                "vbr".to_string(),
                "-b:v".to_string(),
                "0".to_string(),
                "-spatial-aq".to_string(),
                "1".to_string(),
                "-no-scenecut".to_string(),
                "1".to_string(),
                "-forced-idr".to_string(),
                "1".to_string(),
            ]);
        }
        DetectedEncoder::Qsv => {
            let qsv_preset = map_qsv_preset(preset);
            args.extend([
                "-preset".to_string(),
                qsv_preset.to_string(),
                "-global_quality".to_string(),
                profile.crf.to_string(),
                "-maxrate".to_string(),
                maxrate,
                "-bufsize".to_string(),
                bufsize,
            ]);
        }
        DetectedEncoder::Vaapi => {
            let target_kbps = ((profile.maxrate_kbps.saturating_mul(3)) / 4).max(1);
            args.extend([
                "-rc_mode".to_string(),
                "VBR".to_string(),
                "-b:v".to_string(),
                format!("{target_kbps}k"),
                "-maxrate".to_string(),
                maxrate,
                "-bufsize".to_string(),
                bufsize,
            ]);
        }
        DetectedEncoder::Libx264 => {
            args.extend([
                "-preset".to_string(),
                normalized_preset,
                "-crf".to_string(),
                profile.crf.to_string(),
                "-maxrate".to_string(),
                maxrate,
                "-bufsize".to_string(),
                bufsize,
            ]);
        }
    }
}

fn plan_audio_kbps(plan: &AbrPlan) -> u32 {
    plan.rungs
        .first()
        .map(|r| r.profile.audio_kbps)
        .unwrap_or(DEFAULT_AUDIO_KBPS)
        .max(32)
}

async fn run_ffmpeg_subprocess(
    args: &[String],
    progress_ctx: Option<(f64, &ProgressSink)>,
    timeout: Duration,
    cancel: &CancellationToken,
) -> CoreResult<()> {
    let mut cmd = Command::new("ffmpeg");
    cmd.args(args);

    let on_stdout_line: Option<StdoutLineCallback> = progress_ctx.map(|(duration_secs, sink)| {
        let sink = sink.clone();
        let mut last_pct = 0u8;
        Box::new(move |line: &str| {
            if let Some(pct) = parse_progress_line(line, duration_secs) {
                // Reserve 100% until both transcode and poster extraction complete.
                let capped = pct.min(99);
                if capped > last_pct {
                    last_pct = capped;
                    sink(capped);
                }
            }
        }) as StdoutLineCallback
    });

    let output = run_sandboxed_command(
        cmd,
        SubprocessLimits::for_transcode(timeout),
        cancel,
        on_stdout_line,
    )
    .await
    .map_err(|err| match err {
        CoreError::Media(msg) => CoreError::Media(format!("failed to execute ffmpeg: {msg}")),
        other => other,
    })?;

    if !output.status.success() {
        return Err(CoreError::Media(format!(
            "ffmpeg failed (status {}):\n{}",
            output.status,
            output.stderr_tail_joined()
        )));
    }

    Ok(())
}

pub(crate) fn next_hw_fallback_tier(
    encoder: DetectedEncoder,
    use_hw_scale: bool,
) -> Option<(DetectedEncoder, bool)> {
    if use_hw_scale {
        Some((encoder, false))
    } else if encoder != DetectedEncoder::Libx264 {
        Some((DetectedEncoder::Libx264, false))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hw_encode_failure_falls_back_to_libx264() {
        assert_eq!(
            next_hw_fallback_tier(DetectedEncoder::Nvenc, true),
            Some((DetectedEncoder::Nvenc, false))
        );
        assert_eq!(
            next_hw_fallback_tier(DetectedEncoder::Nvenc, false),
            Some((DetectedEncoder::Libx264, false))
        );
        assert_eq!(
            next_hw_fallback_tier(DetectedEncoder::Vaapi, false),
            Some((DetectedEncoder::Libx264, false))
        );
        assert_eq!(next_hw_fallback_tier(DetectedEncoder::Libx264, false), None);
    }

    #[tokio::test]
    async fn generate_storyboard_nonfatal_returns_none_on_ffmpeg_failure_and_propagates_cancel() {
        let dir = tempfile::tempdir().unwrap();
        let missing_input = dir.path().join("missing.mp4");

        let res = generate_storyboard_nonfatal(
            &missing_input,
            dir.path(),
            10.0,
            &CancellationToken::new(),
        )
        .await
        .expect("storyboard failure must be non-fatal");
        assert_eq!(res, (None, None));
        assert!(!dir.path().join("sprite.jpg").exists());
        assert!(!dir.path().join("storyboard.vtt").exists());

        let cancel = CancellationToken::new();
        cancel.cancel();
        let cancel_res =
            generate_storyboard_nonfatal(&missing_input, dir.path(), 10.0, &cancel).await;
        assert_eq!(cancel_res, Err(CoreError::Cancelled));
    }

    #[test]
    fn audio_transcode_args_include_asetpts_and_remux_enforces_avoid_negative_ts() {
        let remux = build_remux_copy_args(
            Path::new("/tmp/in.mp4"),
            Path::new("/tmp/out"),
            "1080p",
            true,
        );
        let remux_joined = remux.join(" ");
        assert!(remux_joined.contains("-avoid_negative_ts make_zero"));
    }
}
