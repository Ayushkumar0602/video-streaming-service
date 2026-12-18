//! `ffmpeg` CLI argument builders, filtergraphs, storyboards, and sandboxed subprocess runner.

use std::path::Path;
use std::time::Duration;

use stream_core::{AbrProfile, CoreError, CoreResult, MediaProbe, ProgressSink, TranscodeRequest};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::hw::{cuda_device_index, probe_zscale_filter_support_with_cancel, vaapi_device};
use crate::process::{
    harden_user_media_input_args, run_sandboxed_command, StdoutLineCallback, SubprocessLimits,
    DEFAULT_TRANSCODE_TIMEOUT, FILE_PIPE_PROTOCOL_WHITELIST, USER_MEDIA_ANALYZE_DURATION_US,
    USER_MEDIA_FORMAT_WHITELIST, USER_MEDIA_PROBE_SIZE_BYTES,
};
use crate::{AbrPlan, DetectedEncoder, FfprobeInspector};

use super::StoryboardPlan;
use super::{
    DEFAULT_AUDIO_KBPS, STORYBOARD_MAX_COLS, STORYBOARD_MAX_TILES, STORYBOARD_MIN_DURATION_SECS,
    STORYBOARD_THUMB_HEIGHT, STORYBOARD_THUMB_WIDTH,
};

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

pub(super) async fn resolve_tonemap_hdr(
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
pub(super) async fn generate_storyboard_nonfatal(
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

pub(super) async fn generate_storyboard_nonfatal_with_timeout(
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

pub(super) fn plan_audio_kbps(plan: &AbrPlan) -> u32 {
    plan.rungs
        .first()
        .map(|r| r.profile.audio_kbps)
        .unwrap_or(DEFAULT_AUDIO_KBPS)
        .max(32)
}

pub(super) async fn run_ffmpeg_subprocess(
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
