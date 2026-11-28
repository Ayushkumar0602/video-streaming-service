//! `ffmpeg`-backed [`TranscodeEngine`] implementation with single-decode filtergraphs,
//! structured progress parsing, bounded stderr capture, and cooperative cancellation.

use std::collections::VecDeque;
use std::path::Path;
use std::process::Stdio;

use async_trait::async_trait;
use stream_core::{
    AbrProfile, AccelMode, AudioCodec, CoreError, CoreResult, EncodedTrack, ProgressSink,
    TranscodeArtifacts, TranscodeEngine, TranscodeRequest,
};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::hw::{has_encoder, vaapi_device, AUTO_ENCODER_PRIORITY};
use crate::{probe_encoder_usable, select_encoder, AbrLadderPlanner, AbrPlan, DetectedEncoder};

const STDERR_TAIL_LINES: usize = 30;
const DEFAULT_AUDIO_KBPS: u32 = 128;
const STORYBOARD_THUMB_WIDTH: u32 = 160;
const STORYBOARD_THUMB_HEIGHT: u32 = 90;
const STORYBOARD_MAX_COLS: u32 = 10;
const STORYBOARD_MAX_TILES: u32 = 100;
const STORYBOARD_MIN_DURATION_SECS: f64 = 0.5;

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
#[derive(Debug, Clone, Copy, Default)]
pub struct FfmpegTranscoder {
    encoder_override: Option<DetectedEncoder>,
}

impl FfmpegTranscoder {
    /// Creates a new [`FfmpegTranscoder`] that detects the encoder from `AccelMode` at runtime.
    pub fn new() -> Self {
        Self {
            encoder_override: None,
        }
    }

    /// Creates a [`FfmpegTranscoder`] pinned to a specific [`DetectedEncoder`].
    pub fn with_encoder(encoder: DetectedEncoder) -> Self {
        Self {
            encoder_override: Some(encoder),
        }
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

        let mut cmd = Command::new("ffmpeg");
        cmd.args(["-hide_banner", "-encoders"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let child = cmd.spawn().map_err(|err| {
            CoreError::Media(format!(
                "failed to spawn ffmpeg for encoder detection: {err}"
            ))
        })?;

        let output = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(CoreError::Cancelled);
            }
            res = child.wait_with_output() => {
                res.map_err(|err| CoreError::Media(format!("failed probing ffmpeg encoders: {err}")))?
            }
        };

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(CoreError::Media(format!(
                "ffmpeg encoder probe failed (status {}): {}",
                output.status,
                stderr.trim()
            )));
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        if accel == AccelMode::Auto {
            for candidate in AUTO_ENCODER_PRIORITY {
                if cancel.is_cancelled() {
                    return Err(CoreError::Cancelled);
                }
                if has_encoder(&stdout, candidate.as_str()) {
                    let usable = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Err(CoreError::Cancelled),
                        ok = probe_encoder_usable(candidate) => ok,
                    };
                    if usable {
                        return Ok(candidate);
                    }
                }
            }
            return Ok(DetectedEncoder::Libx264);
        }

        Ok(select_encoder(&stdout, accel, None))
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
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        let plan = AbrLadderPlanner::plan_from_params(
            &req.probe,
            &req.profiles,
            req.segment_duration_secs,
            req.keyframe_interval_secs,
        )?;

        let encoder = self.resolve_encoder(req.accel, &cancel).await?;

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

        let transcode_args = build_ffmpeg_args(&req.input_path, &req.output_dir, &plan, encoder);
        run_ffmpeg_subprocess(
            &transcode_args,
            Some((req.probe.duration_secs, &progress)),
            &cancel,
        )
        .await?;

        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        let poster_path = req.output_dir.join("poster.jpg");
        let thumb_args =
            build_thumbnail_args(&req.input_path, &poster_path, req.probe.duration_secs);
        run_ffmpeg_subprocess(&thumb_args, None, &cancel).await?;

        let (storyboard_sprite_path, storyboard_vtt_path) = generate_storyboard_nonfatal(
            &req.input_path,
            &req.output_dir,
            req.probe.duration_secs,
            &cancel,
        )
        .await?;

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
                bitrate_kbps: rung.profile.maxrate_kbps,
                audio_kbps: plan.include_audio.then_some(audio_kbps),
                file_path,
                size_bytes,
            });
        }

        progress(100);

        Ok(TranscodeArtifacts {
            tracks,
            poster_path: Some(poster_path),
            storyboard_sprite_path,
            storyboard_vtt_path,
        })
    }
}

/// Builds the single-decode `ffmpeg` argument list for all ABR rungs and optional AAC audio.
pub fn build_ffmpeg_args(
    input_path: &Path,
    output_dir: &Path,
    plan: &AbrPlan,
    encoder: DetectedEncoder,
) -> Vec<String> {
    let mut args = vec![
        "-hide_banner".to_string(),
        "-fflags".to_string(),
        "+genpts".to_string(),
        "-progress".to_string(),
        "pipe:1".to_string(),
        "-nostats".to_string(),
        "-y".to_string(),
    ];

    if encoder == DetectedEncoder::Vaapi {
        args.extend(["-vaapi_device".to_string(), vaapi_device()]);
    }

    args.extend(["-i".to_string(), input_path.to_string_lossy().into_owned()]);

    if !plan.rungs.is_empty() {
        args.push("-filter_complex".to_string());
        args.push(build_filter_complex(plan, encoder));
    }

    let fps_str = plan.target_fps.to_string();
    for (idx, rung) in plan.rungs.iter().enumerate() {
        let gop_str = rung.gop_frames.to_string();
        args.extend([
            "-map".to_string(),
            format!("[v{idx}]"),
            "-c:v".to_string(),
            encoder.as_str().to_string(),
        ]);
        append_encoder_rate_control(&mut args, encoder, &rung.profile);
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
        if encoder != DetectedEncoder::Vaapi {
            args.extend(["-pix_fmt".to_string(), "yuv420p".to_string()]);
        }
        args.extend([
            "-metadata:s:v".to_string(),
            "rotate=".to_string(),
            "-avoid_negative_ts".to_string(),
            "make_zero".to_string(),
            "-movflags".to_string(),
            "+faststart".to_string(),
            output_dir
                .join(format!("video_{}.mp4", rung.profile.name))
                .to_string_lossy()
                .into_owned(),
        ]);
    }

    if plan.include_audio {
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
            "-avoid_negative_ts".to_string(),
            "make_zero".to_string(),
            output_dir.join("audio.m4a").to_string_lossy().into_owned(),
        ]);
    }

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

    vec![
        "-hide_banner".to_string(),
        "-y".to_string(),
        "-nostats".to_string(),
        "-ss".to_string(),
        format!("{seek_secs:.3}"),
        "-i".to_string(),
        input_path.to_string_lossy().into_owned(),
        "-frames:v".to_string(),
        "1".to_string(),
        "-q:v".to_string(),
        "3".to_string(),
        output_path.to_string_lossy().into_owned(),
    ]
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

    vec![
        "-hide_banner".to_string(),
        "-y".to_string(),
        "-nostats".to_string(),
        "-i".to_string(),
        input_path.to_string_lossy().into_owned(),
        "-vf".to_string(),
        filter,
        "-frames:v".to_string(),
        "1".to_string(),
        "-q:v".to_string(),
        "5".to_string(),
        sprite_path.to_string_lossy().into_owned(),
    ]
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

async fn generate_storyboard_nonfatal(
    input_path: &Path,
    output_dir: &Path,
    duration_secs: f64,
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

    match run_ffmpeg_subprocess(&sb_args, None, cancel).await {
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

fn build_filter_complex(plan: &AbrPlan, encoder: DetectedEncoder) -> String {
    let vaapi_upload = if encoder == DetectedEncoder::Vaapi {
        ",format=nv12,hwupload"
    } else {
        ""
    };

    if plan.rungs.len() == 1 {
        let rung = &plan.rungs[0];
        return format!(
            "[0:v]format=yuv420p,scale={}:{}:flags=lanczos{vaapi_upload}[v0]",
            rung.target_width, rung.target_height
        );
    }

    let split_labels: String = (0..plan.rungs.len())
        .map(|idx| format!("[v{idx}_in]"))
        .collect();
    let mut graph = format!(
        "[0:v]format=yuv420p,split={}{split_labels}",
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
) {
    let maxrate = format!("{}k", profile.maxrate_kbps);
    let bufsize = format!("{}k", profile.bufsize_kbps);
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
            ]);
        }
        DetectedEncoder::Nvenc => {
            args.extend([
                "-preset".to_string(),
                "p4".to_string(),
                "-cq".to_string(),
                profile.crf.to_string(),
                "-maxrate".to_string(),
                maxrate,
                "-bufsize".to_string(),
                bufsize,
            ]);
        }
        DetectedEncoder::Qsv => {
            args.extend([
                "-preset".to_string(),
                "veryfast".to_string(),
                "-global_quality".to_string(),
                profile.crf.to_string(),
                "-maxrate".to_string(),
                maxrate,
                "-bufsize".to_string(),
                bufsize,
            ]);
        }
        DetectedEncoder::Vaapi => {
            args.extend([
                "-qp".to_string(),
                profile.crf.to_string(),
                "-maxrate".to_string(),
                maxrate,
                "-bufsize".to_string(),
                bufsize,
            ]);
        }
        DetectedEncoder::Libx264 => {
            args.extend([
                "-preset".to_string(),
                "veryfast".to_string(),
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
    cancel: &CancellationToken,
) -> CoreResult<()> {
    let mut cmd = Command::new("ffmpeg");
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(if progress_ctx.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = cmd
        .spawn()
        .map_err(|err| CoreError::Media(format!("failed to execute ffmpeg: {err}")))?;

    let stdout_task = match (progress_ctx, child.stdout.take()) {
        (Some((duration_secs, sink)), Some(stdout)) => {
            let sink = sink.clone();
            Some(tokio::spawn(async move {
                let mut lines = BufReader::new(stdout).lines();
                let mut last_pct = 0u8;
                while let Ok(Some(line)) = lines.next_line().await {
                    if let Some(pct) = parse_progress_line(&line, duration_secs) {
                        // Reserve 100% until both transcode and poster extraction complete.
                        let capped = pct.min(99);
                        if capped > last_pct {
                            last_pct = capped;
                            sink(capped);
                        }
                    }
                }
            }))
        }
        _ => None,
    };

    let stderr = child.stderr.take();
    let stderr_task = tokio::spawn(async move {
        let mut tail = VecDeque::with_capacity(STDERR_TAIL_LINES);
        if let Some(err_stream) = stderr {
            let mut lines = BufReader::new(err_stream).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if tail.len() == STDERR_TAIL_LINES {
                    tail.pop_front();
                }
                tail.push_back(line);
            }
        }
        tail
    });

    let status = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            if let Some(task) = stdout_task {
                task.abort();
            }
            stderr_task.abort();
            return Err(CoreError::Cancelled);
        }
        res = child.wait() => {
            res.map_err(|err| CoreError::Media(format!("failed awaiting ffmpeg: {err}")))?
        }
    };

    if let Some(task) = stdout_task {
        let _ = task.await;
    }
    let tail = stderr_task.await.unwrap_or_default();

    if !status.success() {
        let tail_joined: String = tail.into_iter().collect::<Vec<_>>().join("\n");
        return Err(CoreError::Media(format!(
            "ffmpeg failed (status {status}):\n{tail_joined}"
        )));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
