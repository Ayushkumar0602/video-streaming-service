//! `ffprobe`-backed [`MediaInspector`] implementation and JSON metadata parser.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;
use stream_core::{CoreError, CoreResult, MediaInspector, MediaProbe};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::process::{
    harden_user_media_input_args, run_sandboxed_command, validate_local_media_input_path,
    SubprocessLimits, DEFAULT_PROBE_TIMEOUT,
};

/// Inspects source media files via `ffprobe` JSON output.
#[derive(Debug, Clone, Copy)]
pub struct FfprobeInspector {
    timeout: Duration,
}

impl Default for FfprobeInspector {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_PROBE_TIMEOUT,
        }
    }
}

impl FfprobeInspector {
    /// Creates a new [`FfprobeInspector`] with the default probe timeout (`60s`).
    pub fn new() -> Self {
        Self::default()
    }

    /// Overrides the per-probe wall-clock timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        if !timeout.is_zero() {
            self.timeout = timeout;
        }
        self
    }

    /// Builds hardened `ffprobe` arguments restricting input protocols to `file,pipe`
    /// and input demuxers to safe container formats (`USER_MEDIA_FORMAT_WHITELIST`).
    pub fn build_probe_args(input_path: &Path) -> Vec<String> {
        let mut args = vec![
            "-v".to_string(),
            "quiet".to_string(),
            "-print_format".to_string(),
            "json".to_string(),
            "-show_format".to_string(),
            "-show_streams".to_string(),
            "-i".to_string(),
            input_path.to_string_lossy().into_owned(),
        ];
        harden_user_media_input_args(&mut args);
        args
    }

    /// Parses raw `ffprobe -v quiet -print_format json -show_format -show_streams` output
    /// into a canonical [`MediaProbe`].
    pub fn parse_ffprobe_json(json: &str) -> CoreResult<MediaProbe> {
        let parsed: FfprobeOutput = serde_json::from_str(json)
            .map_err(|err| CoreError::Media(format!("invalid ffprobe JSON: {err}")))?;

        let video_stream = parsed
            .streams
            .iter()
            .find(|s| s.codec_type.as_deref() == Some("video"))
            .ok_or_else(|| CoreError::Media("no video stream found in media".to_string()))?;

        let width = video_stream.width.unwrap_or(0);
        let height = video_stream.height.unwrap_or(0);
        if width == 0 || height == 0 {
            return Err(CoreError::Media(format!(
                "invalid video dimensions: {width}x{height}"
            )));
        }

        let duration_secs = resolve_duration(
            parsed.format.as_ref().and_then(|f| f.duration.as_ref()),
            video_stream.duration.as_ref(),
        )?;

        let rotation_deg = extract_rotation(video_stream);
        let (display_width, display_height) = if matches!(rotation_deg.rem_euclid(360), 90 | 270) {
            (height, width)
        } else {
            (width, height)
        };

        let fps = parse_valid_fps(video_stream.avg_frame_rate.as_deref())
            .or_else(|| parse_valid_fps(video_stream.r_frame_rate.as_deref()))
            .unwrap_or(30.0);

        let video_codec = video_stream
            .codec_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("unknown")
            .to_string();

        let pix_fmt = video_stream
            .pix_fmt
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());

        let audio_stream = parsed
            .streams
            .iter()
            .find(|s| s.codec_type.as_deref() == Some("audio"));
        let has_audio = audio_stream.is_some();
        let audio_codec = audio_stream
            .and_then(|s| s.codec_name.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        Ok(MediaProbe {
            width,
            height,
            rotation_deg,
            display_width,
            display_height,
            fps,
            duration_secs,
            has_audio,
            video_codec,
            audio_codec,
            pix_fmt,
        })
    }
}

#[async_trait]
impl MediaInspector for FfprobeInspector {
    async fn probe(&self, input_path: &Path) -> CoreResult<MediaProbe> {
        validate_local_media_input_path(input_path)?;
        let args = Self::build_probe_args(input_path);
        let mut cmd = Command::new("ffprobe");
        cmd.args(&args);

        let cancel = CancellationToken::new();
        let output = run_sandboxed_command(
            cmd,
            SubprocessLimits::for_probe(self.timeout),
            &cancel,
            None,
        )
        .await
        .map_err(|err| match err {
            CoreError::Media(msg) => CoreError::Media(format!("failed to execute ffprobe: {msg}")),
            other => other,
        })?;

        if !output.status.success() {
            return Err(CoreError::Media(format!(
                "ffprobe failed for '{}' (status {}): {}",
                input_path.display(),
                output.status,
                output.stderr_tail_joined().trim()
            )));
        }

        if output.stdout_truncated {
            return Err(CoreError::Media(
                "ffprobe JSON output exceeded maximum bounded capture limit".to_string(),
            ));
        }

        let stdout = String::from_utf8(output.stdout).map_err(|err| {
            CoreError::Media(format!("ffprobe output was not valid UTF-8: {err}"))
        })?;
        Self::parse_ffprobe_json(&stdout)
    }
}

#[derive(Debug, Deserialize)]
struct FfprobeOutput {
    #[serde(default)]
    streams: Vec<FfprobeStream>,
    format: Option<FfprobeFormat>,
}

#[derive(Debug, Deserialize)]
struct FfprobeFormat {
    duration: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct FfprobeStream {
    codec_type: Option<String>,
    codec_name: Option<String>,
    pix_fmt: Option<String>,
    width: Option<u32>,
    height: Option<u32>,
    avg_frame_rate: Option<String>,
    r_frame_rate: Option<String>,
    duration: Option<Value>,
    #[serde(default)]
    side_data_list: Vec<FfprobeSideData>,
    #[serde(default)]
    tags: BTreeMap<String, Value>,
}

#[derive(Debug, Deserialize)]
struct FfprobeSideData {
    side_data_type: Option<String>,
    rotation: Option<Value>,
}

fn resolve_duration(format_dur: Option<&Value>, stream_dur: Option<&Value>) -> CoreResult<f64> {
    let candidate = match format_dur.and_then(parse_duration_value) {
        Some(res) => res?,
        None => match stream_dur.and_then(parse_duration_value) {
            Some(res) => res?,
            None => {
                return Err(CoreError::Media(
                    "missing media duration in format and video stream".to_string(),
                ));
            }
        },
    };

    if !candidate.is_finite() || candidate <= 0.0 {
        return Err(CoreError::Media(format!(
            "invalid media duration: {candidate}"
        )));
    }

    Ok(candidate)
}

fn parse_duration_value(val: &Value) -> Option<CoreResult<f64>> {
    match val {
        Value::Null => None,
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("N/A") {
                None
            } else {
                Some(
                    trimmed
                        .parse::<f64>()
                        .map_err(|err| CoreError::Media(format!("invalid duration '{s}': {err}"))),
                )
            }
        }
        Value::Number(n) => Some(
            n.as_f64()
                .ok_or_else(|| CoreError::Media(format!("invalid numeric duration '{n}'"))),
        ),
        other => Some(Err(CoreError::Media(format!(
            "unexpected duration JSON value: {other}"
        )))),
    }
}

fn extract_rotation(stream: &FfprobeStream) -> i32 {
    for sd in &stream.side_data_list {
        if sd
            .side_data_type
            .as_deref()
            .is_some_and(|t| t.eq_ignore_ascii_case("Display Matrix"))
        {
            if let Some(rot) = sd.rotation.as_ref().and_then(parse_rotation_value) {
                return rot;
            }
        }
    }

    for (k, v) in &stream.tags {
        if k.eq_ignore_ascii_case("rotate") {
            if let Some(rot) = parse_rotation_value(v) {
                return rot;
            }
        }
    }

    0
}

fn parse_rotation_value(val: &Value) -> Option<i32> {
    match val {
        Value::Number(n) => n.as_i64().map(|v| v as i32).or_else(|| {
            n.as_f64()
                .filter(|f| f.is_finite())
                .map(|f| f.round() as i32)
        }),
        Value::String(s) => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .map(|f| f.round() as i32),
        _ => None,
    }
}

fn parse_valid_fps(raw: Option<&str>) -> Option<f64> {
    let raw = raw?.trim();
    if raw.is_empty() {
        return None;
    }

    let fps = if let Some((num_s, den_s)) = raw.split_once('/') {
        let num: f64 = num_s.trim().parse().ok()?;
        let den: f64 = den_s.trim().parse().ok()?;
        if den == 0.0 {
            return None;
        }
        num / den
    } else {
        raw.parse::<f64>().ok()?
    };

    if fps.is_finite() && (1.0..=120.0).contains(&fps) {
        Some(fps)
    } else {
        None
    }
}
