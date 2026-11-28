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
            storyboard_sprite_path: None,
            storyboard_vtt_path: None,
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
