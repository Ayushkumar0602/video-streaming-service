//! Hardware encoder and external media binary capability detection.

use std::collections::HashSet;
use std::fmt;

use serde::{Deserialize, Serialize};
use stream_core::{AccelMode, CoreError, CoreResult, PackagerMode};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::process::{
    harden_ffmpeg_input_args_with_whitelist, run_sandboxed_command, SubprocessLimits,
    DEFAULT_PROBE_TIMEOUT, FILE_PIPE_LAVFI_PROTOCOL_WHITELIST,
};

/// Default Linux VAAPI render node device path.
pub const DEFAULT_VAAPI_DEVICE: &str = "/dev/dri/renderD128";

/// Priority order of hardware H.264 encoders evaluated in [`AccelMode::Auto`].
pub const AUTO_ENCODER_PRIORITY: [DetectedEncoder; 4] = [
    DetectedEncoder::VideoToolbox,
    DetectedEncoder::Nvenc,
    DetectedEncoder::Qsv,
    DetectedEncoder::Vaapi,
];

/// Returns the configured VAAPI device path (`VAAPI_DEVICE` env var or [`DEFAULT_VAAPI_DEVICE`]).
pub fn vaapi_device() -> String {
    std::env::var("VAAPI_DEVICE")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_VAAPI_DEVICE.to_string())
}

/// Selected H.264 video encoder backend for FFmpeg transcoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum DetectedEncoder {
    #[serde(rename = "h264_videotoolbox")]
    VideoToolbox,
    #[serde(rename = "h264_nvenc")]
    Nvenc,
    #[serde(rename = "h264_qsv")]
    Qsv,
    #[serde(rename = "h264_vaapi")]
    Vaapi,
    #[default]
    #[serde(rename = "libx264")]
    Libx264,
}

impl DetectedEncoder {
    /// Returns the FFmpeg `-c:v` encoder identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::VideoToolbox => "h264_videotoolbox",
            Self::Nvenc => "h264_nvenc",
            Self::Qsv => "h264_qsv",
            Self::Vaapi => "h264_vaapi",
            Self::Libx264 => "libx264",
        }
    }
}

impl fmt::Display for DetectedEncoder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Runtime availability of external media tooling and the selected H.264 encoder.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct MediaCapabilities {
    pub ffmpeg_available: bool,
    pub ffprobe_available: bool,
    pub shaka_available: bool,
    pub encoder: DetectedEncoder,
}

/// Selects the best H.264 encoder from `ffmpeg -hide_banner -encoders` output, `AccelMode`,
/// and an optional set of encoders verified to initialize on this host.
pub fn select_encoder(
    encoders_output: &str,
    accel: AccelMode,
    usable_encoders: Option<&HashSet<DetectedEncoder>>,
) -> DetectedEncoder {
    match accel {
        AccelMode::Cpu => DetectedEncoder::Libx264,
        AccelMode::VideoToolbox => select_or_fallback(
            encoders_output,
            "h264_videotoolbox",
            DetectedEncoder::VideoToolbox,
        ),
        AccelMode::Nvenc => {
            select_or_fallback(encoders_output, "h264_nvenc", DetectedEncoder::Nvenc)
        }
        AccelMode::Qsv => select_or_fallback(encoders_output, "h264_qsv", DetectedEncoder::Qsv),
        AccelMode::Vaapi => {
            select_or_fallback(encoders_output, "h264_vaapi", DetectedEncoder::Vaapi)
        }
        AccelMode::Auto => {
            for encoder in AUTO_ENCODER_PRIORITY {
                let is_reported = has_encoder(encoders_output, encoder.as_str());
                let is_usable = usable_encoders.is_none_or(|usable| usable.contains(&encoder));
                if is_reported && is_usable {
                    return encoder;
                }
            }
            DetectedEncoder::Libx264
        }
    }
}

fn select_or_fallback(
    encoders_output: &str,
    name: &str,
    encoder: DetectedEncoder,
) -> DetectedEncoder {
    if has_encoder(encoders_output, name) {
        encoder
    } else {
        tracing::warn!(
            requested_encoder = name,
            "requested hardware encoder not reported by ffmpeg; falling back to libx264"
        );
        DetectedEncoder::Libx264
    }
}

pub(crate) fn has_encoder(encoders_output: &str, name: &str) -> bool {
    encoders_output.lines().any(|line| {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('-') {
            return false;
        }
        let mut parts = trimmed.split_whitespace();
        match (parts.next(), parts.next()) {
            (Some(_flags), Some(enc_name)) => enc_name == name,
            (Some(enc_name), None) => enc_name == name,
            _ => false,
        }
    })
}

/// Builds the `ffmpeg` 1-frame null-sink arguments used to verify encoder initialization.
pub fn build_encoder_probe_args(enc: DetectedEncoder) -> Vec<String> {
    let mut args = vec!["-v".to_string(), "error".to_string()];
    if enc == DetectedEncoder::Vaapi {
        args.extend(["-vaapi_device".to_string(), vaapi_device()]);
    }
    args.extend([
        "-protocol_whitelist".to_string(),
        FILE_PIPE_LAVFI_PROTOCOL_WHITELIST.to_string(),
        "-f".to_string(),
        "lavfi".to_string(),
        "-i".to_string(),
        "nullsrc=s=64x64:d=0.1".to_string(),
    ]);
    if enc == DetectedEncoder::Vaapi {
        args.extend(["-vf".to_string(), "format=nv12,hwupload".to_string()]);
    }
    args.extend([
        "-frames:v".to_string(),
        "1".to_string(),
        "-c:v".to_string(),
        enc.as_str().to_string(),
        "-f".to_string(),
        "null".to_string(),
        "-".to_string(),
    ]);
    harden_ffmpeg_input_args_with_whitelist(&mut args, FILE_PIPE_LAVFI_PROTOCOL_WHITELIST);
    args
}

/// Probes whether `enc` can initialize and encode a single null frame via `ffmpeg`.
pub async fn probe_encoder_usable(enc: DetectedEncoder) -> bool {
    probe_encoder_usable_with_cancel(enc, &CancellationToken::new())
        .await
        .unwrap_or(false)
}

pub(crate) async fn probe_encoder_usable_with_cancel(
    enc: DetectedEncoder,
    cancel: &CancellationToken,
) -> CoreResult<bool> {
    let args = build_encoder_probe_args(enc);
    let mut cmd = Command::new("ffmpeg");
    cmd.args(&args);

    match run_sandboxed_command(
        cmd,
        SubprocessLimits::for_probe(DEFAULT_PROBE_TIMEOUT),
        cancel,
        None,
    )
    .await
    {
        Ok(out) if out.status.success() => Ok(true),
        Ok(out) => {
            tracing::debug!(
                encoder = enc.as_str(),
                status = %out.status,
                stderr = out.stderr_tail_joined().trim(),
                "hardware encoder probe failed; encoder is unusable on this host"
            );
            Ok(false)
        }
        Err(CoreError::Cancelled) => Err(CoreError::Cancelled),
        Err(err) => {
            tracing::debug!(
                encoder = enc.as_str(),
                error = %err,
                "failed to run ffmpeg for encoder probe"
            );
            Ok(false)
        }
    }
}

/// Probes local binaries (`ffmpeg`, `ffprobe`, `packager`) and selects the H.264 encoder.
pub async fn detect_capabilities(accel: AccelMode, _packager: PackagerMode) -> MediaCapabilities {
    let cancel = CancellationToken::new();
    let limits = SubprocessLimits::for_probe(DEFAULT_PROBE_TIMEOUT);

    let mut ffmpeg_cmd = Command::new("ffmpeg");
    ffmpeg_cmd.args(["-hide_banner", "-encoders"]);
    let mut ffprobe_cmd = Command::new("ffprobe");
    ffprobe_cmd.arg("-version");
    let mut shaka_cmd = Command::new("packager");
    shaka_cmd.arg("--version");

    let (ffmpeg_res, ffprobe_res, shaka_res) = tokio::join!(
        run_sandboxed_command(ffmpeg_cmd, limits, &cancel, None),
        run_sandboxed_command(ffprobe_cmd, limits, &cancel, None),
        run_sandboxed_command(shaka_cmd, limits, &cancel, None),
    );

    let (ffmpeg_available, encoders_output) = match ffmpeg_res {
        Ok(out) if out.status.success() => {
            (true, String::from_utf8_lossy(&out.stdout).into_owned())
        }
        _ => (false, String::new()),
    };

    let ffprobe_available = matches!(ffprobe_res, Ok(out) if out.status.success());
    let shaka_available = matches!(shaka_res, Ok(out) if out.status.success());
    let encoder = if !ffmpeg_available {
        DetectedEncoder::Libx264
    } else if accel == AccelMode::Auto {
        let mut usable = HashSet::new();
        for candidate in AUTO_ENCODER_PRIORITY {
            if has_encoder(&encoders_output, candidate.as_str())
                && probe_encoder_usable(candidate).await
            {
                usable.insert(candidate);
                break;
            }
        }
        select_encoder(&encoders_output, accel, Some(&usable))
    } else {
        select_encoder(&encoders_output, accel, None)
    };

    MediaCapabilities {
        ffmpeg_available,
        ffprobe_available,
        shaka_available,
        encoder,
    }
}
