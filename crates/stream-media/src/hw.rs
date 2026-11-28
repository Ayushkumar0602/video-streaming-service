//! Hardware encoder and external media binary capability detection.

use std::fmt;

use serde::{Deserialize, Serialize};
use stream_core::{AccelMode, PackagerMode};
use tokio::process::Command;

/// Selected H.264 video encoder backend for FFmpeg transcoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DetectedEncoder {
    #[serde(rename = "h264_videotoolbox")]
    VideoToolbox,
    #[serde(rename = "h264_nvenc")]
    Nvenc,
    #[serde(rename = "h264_qsv")]
    Qsv,
    #[serde(rename = "h264_vaapi")]
    Vaapi,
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MediaCapabilities {
    pub ffmpeg_available: bool,
    pub ffprobe_available: bool,
    pub shaka_available: bool,
    pub encoder: DetectedEncoder,
}

/// Selects the best H.264 encoder from `ffmpeg -hide_banner -encoders` output and `AccelMode`.
pub fn select_encoder(encoders_output: &str, accel: AccelMode) -> DetectedEncoder {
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
            const PRIORITY: [(&str, DetectedEncoder); 4] = [
                ("h264_videotoolbox", DetectedEncoder::VideoToolbox),
                ("h264_nvenc", DetectedEncoder::Nvenc),
                ("h264_qsv", DetectedEncoder::Qsv),
                ("h264_vaapi", DetectedEncoder::Vaapi),
            ];
            for (name, encoder) in PRIORITY {
                if has_encoder(encoders_output, name) {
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

fn has_encoder(encoders_output: &str, name: &str) -> bool {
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

/// Probes local binaries (`ffmpeg`, `ffprobe`, `packager`) and selects the H.264 encoder.
pub async fn detect_capabilities(accel: AccelMode, _packager: PackagerMode) -> MediaCapabilities {
    let (ffmpeg_res, ffprobe_res, shaka_res) = tokio::join!(
        Command::new("ffmpeg")
            .args(["-hide_banner", "-encoders"])
            .output(),
        Command::new("ffprobe").arg("-version").output(),
        Command::new("packager").arg("--version").output(),
    );

    let (ffmpeg_available, encoders_output) = match ffmpeg_res {
        Ok(out) if out.status.success() => {
            (true, String::from_utf8_lossy(&out.stdout).into_owned())
        }
        _ => (false, String::new()),
    };

    let ffprobe_available = matches!(ffprobe_res, Ok(out) if out.status.success());
    let shaka_available = matches!(shaka_res, Ok(out) if out.status.success());
    let encoder = if ffmpeg_available {
        select_encoder(&encoders_output, accel)
    } else {
        DetectedEncoder::Libx264
    };

    MediaCapabilities {
        ffmpeg_available,
        ffprobe_available,
        shaka_available,
        encoder,
    }
}
