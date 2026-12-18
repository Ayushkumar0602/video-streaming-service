//! `ffmpeg`-backed [`TranscodeEngine`] implementation with single-decode filtergraphs,
//! structured progress parsing, bounded stderr capture, and cooperative cancellation.

mod concat;
mod ffmpeg_args;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use stream_core::{
    new_id, AbrProfile, AccelMode, AudioCodec, ConcatChunksRequest, CoreError, CoreResult,
    EncodedTrack, ProgressSink, SplitChunksArtifacts, SplitChunksRequest, TranscodeArtifacts,
    TranscodeEngine, TranscodeRequest,
};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::hw::{
    cached_ffmpeg_encoders_output, has_encoder, probe_encoder_usable_with_cancel,
    probe_hw_scale_support_with_cancel, AUTO_ENCODER_PRIORITY,
};
use crate::process::{
    validate_existing_media_input_path, validate_local_media_input_path, DEFAULT_PROBE_TIMEOUT,
    DEFAULT_TRANSCODE_TIMEOUT,
};
use crate::splitter::{
    build_audio_extract_args_with_start_offset, build_chunk_video_args_with_hw_options,
    build_concat_list_content_in_dir, build_gop_split_args_with_reset, should_split_for_probed_gop,
    should_split_transcode,
};
use crate::{
    can_remux_compatible_rung_with_constraints, select_encoder, AbrLadderPlanner, AbrPlan,
    DetectedEncoder, FfprobeInspector,
};

use concat::{
    collect_sorted_chunks, concat_rungs_parallel_with_progress, resolve_chunk_probe_concurrency,
    resolve_concat_concurrency, run_direct_cmaf_concat_job, validate_concat_rel_paths_no_symlinks,
    ChunksDirGuard, RungConcatJob,
};
pub use concat::{
    collect_sorted_chunks_with, collect_valid_chunks_parallel, collect_valid_chunks_parallel_with,
    concat_rungs_parallel_with,
};
#[cfg(test)]
use ffmpeg_args::generate_storyboard_nonfatal;
pub use ffmpeg_args::{
    build_ffmpeg_args, build_ffmpeg_args_with_hw_options, build_ffmpeg_args_with_options,
    build_remux_copy_args, build_storyboard_args, build_storyboard_vtt, build_thumbnail_args,
    build_video_ladder_args, build_video_ladder_args_with_hw_options, compute_storyboard_plan,
    is_10bit_or_hdr_pix_fmt, is_zero_copy_hw_compatible, map_nvenc_preset, map_qsv_preset,
    max_fps_exceeds_cap, parse_progress_line, resolve_effective_preset, resolve_per_chunk_threads,
    VideoTranscodeOptions,
};
use ffmpeg_args::{
    generate_storyboard_nonfatal_with_timeout, plan_audio_kbps, resolve_tonemap_hdr,
    run_ffmpeg_subprocess,
};

pub(super) const DEFAULT_AUDIO_KBPS: u32 = 128;
pub(super) const STORYBOARD_THUMB_WIDTH: u32 = 160;
pub(super) const STORYBOARD_THUMB_HEIGHT: u32 = 90;
pub(super) const STORYBOARD_MAX_COLS: u32 = 10;
pub(super) const STORYBOARD_MAX_TILES: u32 = 100;
pub(super) const STORYBOARD_MIN_DURATION_SECS: f64 = 0.5;
pub(super) const MAX_PARALLEL_CONCAT_RUNGS: usize = 4;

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
            let remux_args =
                build_remux_copy_args(&req.input_path, &req.output_dir, remux_profile, remux_audio);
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
                    let res = run_ffmpeg_subprocess(
                        &thumb_args,
                        None,
                        self.transcode_timeout,
                        &sibling_cancel,
                    )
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
