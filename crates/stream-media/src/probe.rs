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

use crate::planner::RemuxConstraints;
use crate::process::{
    harden_user_media_input_args, run_sandboxed_command, validate_existing_media_input_path,
    SubprocessLimits, DEFAULT_PROBE_TIMEOUT,
};

/// Container initial presentation start timestamps extracted for A/V sync alignment.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct SourceStreamTiming {
    pub video_start_time: f64,
    pub audio_start_time: Option<f64>,
    /// `video_start_time - audio_start_time` (positive means audio begins earlier than video).
    pub av_start_offset_secs: f64,
}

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
            .find(|s| {
                s.codec_type.as_deref() == Some("video")
                    && s.disposition.as_ref().and_then(|d| d.attached_pic) != Some(1)
            })
            .or_else(|| {
                parsed
                    .streams
                    .iter()
                    .find(|s| s.codec_type.as_deref() == Some("video"))
            })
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

impl FfprobeInspector {
    /// Probes `input_path` while respecting an external [`CancellationToken`].
    pub async fn probe_with_cancel(
        &self,
        input_path: &Path,
        cancel: CancellationToken,
    ) -> CoreResult<MediaProbe> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        validate_existing_media_input_path(input_path)?;
        let args = Self::build_probe_args(input_path);
        let mut cmd = Command::new("ffprobe");
        cmd.args(&args);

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

    /// Parses [`RemuxConstraints`] from raw `ffprobe -show_format -show_streams` JSON.
    pub fn parse_remux_constraints(
        json: &str,
        file_size_bytes: Option<u64>,
    ) -> CoreResult<RemuxConstraints> {
        let parsed: FfprobeOutput = serde_json::from_str(json)
            .map_err(|err| CoreError::Media(format!("invalid ffprobe JSON: {err}")))?;

        let video_stream = select_primary_video_stream(&parsed.streams)
            .ok_or_else(|| CoreError::Media("no video stream found in media".to_string()))?;

        let h264_level = video_stream
            .level
            .filter(|&lvl| lvl > 0)
            .and_then(|lvl| u32::try_from(lvl).ok());

        let duration_secs = resolve_duration(
            parsed.format.as_ref().and_then(|f| f.duration.as_ref()),
            video_stream.duration.as_ref(),
        )
        .ok();

        let stream_bps = video_stream.bit_rate.as_ref().and_then(parse_positive_bps);
        let format_bps = parsed
            .format
            .as_ref()
            .and_then(|f| f.bit_rate.as_ref())
            .and_then(parse_positive_bps);
        let size_bps = match (file_size_bytes, duration_secs) {
            (Some(bytes), Some(dur)) if bytes > 0 && dur.is_finite() && dur > 0.0 => {
                Some(((bytes as f64) * 8.0 / dur).round() as u64)
            }
            _ => None,
        };
        let video_bitrate_kbps = stream_bps
            .or(format_bps)
            .or(size_bps)
            .and_then(|bps| u32::try_from(bps / 1000).ok())
            .filter(|&kbps| kbps > 0);

        Ok(RemuxConstraints {
            h264_level,
            video_bitrate_kbps,
            avg_gop_secs: None,
        })
    }

    /// Parses video/audio stream initial `start_time` offsets from `ffprobe` JSON.
    pub fn parse_stream_timings(json: &str) -> CoreResult<SourceStreamTiming> {
        let parsed: FfprobeOutput = serde_json::from_str(json)
            .map_err(|err| CoreError::Media(format!("invalid ffprobe JSON: {err}")))?;
        let video_start_time = select_primary_video_stream(&parsed.streams)
            .and_then(|s| s.start_time.as_ref())
            .and_then(|v| parse_duration_value(v))
            .transpose()
            .ok()
            .flatten()
            .filter(|v| v.is_finite())
            .unwrap_or(0.0);
        let audio_start_time = parsed
            .streams
            .iter()
            .find(|s| s.codec_type.as_deref() == Some("audio"))
            .and_then(|s| s.start_time.as_ref())
            .and_then(|v| parse_duration_value(v))
            .transpose()
            .ok()
            .flatten()
            .filter(|v| v.is_finite());
        let av_start_offset_secs = audio_start_time
            .map(|a| video_start_time - a)
            .filter(|d| d.is_finite())
            .unwrap_or(0.0);
        Ok(SourceStreamTiming {
            video_start_time,
            audio_start_time,
            av_start_offset_secs,
        })
    }

    /// Best-effort probe returning [`RemuxConstraints`] for `-c copy` safety validation.
    pub async fn probe_remux_constraints(
        &self,
        input_path: &Path,
        cancel: &CancellationToken,
    ) -> Option<RemuxConstraints> {
        let stdout = self.run_raw_probe_json(input_path, cancel).await.ok()?;
        let size_bytes = tokio::fs::metadata(input_path).await.ok().map(|m| m.len());
        let mut constraints = Self::parse_remux_constraints(&stdout, size_bytes).ok()?;
        constraints.avg_gop_secs = self.probe_mean_gop_secs(input_path, cancel).await;
        Some(constraints)
    }

    /// Best-effort probe returning initial video/audio stream `start_time` offsets.
    pub async fn probe_stream_timings(
        &self,
        input_path: &Path,
        cancel: &CancellationToken,
    ) -> CoreResult<SourceStreamTiming> {
        let stdout = self.run_raw_probe_json(input_path, cancel).await?;
        Self::parse_stream_timings(&stdout)
    }

    /// Best-effort probe estimating mean GOP interval (seconds between keyframes over first 60s).
    pub async fn probe_mean_gop_secs(
        &self,
        input_path: &Path,
        cancel: &CancellationToken,
    ) -> Option<f64> {
        validate_existing_media_input_path(input_path).ok()?;
        let mut args = vec![
            "-v".to_string(),
            "quiet".to_string(),
            "-read_intervals".to_string(),
            "%+60".to_string(),
            "-select_streams".to_string(),
            "V:0".to_string(),
            "-skip_frame".to_string(),
            "nokey".to_string(),
            "-show_entries".to_string(),
            "frame=pts_time".to_string(),
            "-of".to_string(),
            "csv=p=0".to_string(),
            "-i".to_string(),
            input_path.to_string_lossy().into_owned(),
        ];
        harden_user_media_input_args(&mut args);
        let mut cmd = Command::new("ffprobe");
        cmd.args(&args);
        let output =
            run_sandboxed_command(cmd, SubprocessLimits::for_probe(self.timeout), cancel, None)
                .await
                .ok()?;
        if !output.status.success() {
            return None;
        }
        let text = String::from_utf8(output.stdout).ok()?;
        parse_mean_gop_from_keyframe_csv(&text)
    }

    /// Returns `true` when raw `ffprobe` JSON reports 10-bit pixel format or HDR color transfer/primaries.
    pub fn is_hdr_stream_json(json: &str) -> bool {
        let Ok(parsed) = serde_json::from_str::<FfprobeOutput>(json) else {
            return false;
        };
        let Some(video_stream) = select_primary_video_stream(&parsed.streams) else {
            return false;
        };
        is_hdr_stream(video_stream)
    }

    /// Best-effort check returning `true` when `input_path` carries 10-bit/HDR stream metadata.
    pub async fn probe_is_hdr(&self, input_path: &Path, cancel: &CancellationToken) -> bool {
        let Ok(stdout) = self.run_raw_probe_json(input_path, cancel).await else {
            return false;
        };
        Self::is_hdr_stream_json(&stdout)
    }

    async fn run_raw_probe_json(
        &self,
        input_path: &Path,
        cancel: &CancellationToken,
    ) -> CoreResult<String> {
        validate_existing_media_input_path(input_path)?;
        let args = Self::build_probe_args(input_path);
        let mut cmd = Command::new("ffprobe");
        cmd.args(&args);
        let output =
            run_sandboxed_command(cmd, SubprocessLimits::for_probe(self.timeout), cancel, None)
                .await
                .map_err(|err| match err {
                    CoreError::Media(msg) => {
                        CoreError::Media(format!("failed to execute ffprobe: {msg}"))
                    }
                    other => other,
                })?;
        if !output.status.success() {
            return Err(CoreError::Media(format!(
                "ffprobe failed for '{}' (status {})",
                input_path.display(),
                output.status
            )));
        }
        if output.stdout_truncated {
            return Err(CoreError::Media(
                "ffprobe JSON output exceeded maximum bounded capture limit".to_string(),
            ));
        }
        String::from_utf8(output.stdout)
            .map_err(|err| CoreError::Media(format!("ffprobe output was not valid UTF-8: {err}")))
    }
}

fn select_primary_video_stream(streams: &[FfprobeStream]) -> Option<&FfprobeStream> {
    streams
        .iter()
        .find(|s| {
            s.codec_type.as_deref() == Some("video")
                && s.disposition.as_ref().and_then(|d| d.attached_pic) != Some(1)
        })
        .or_else(|| {
            streams
                .iter()
                .find(|s| s.codec_type.as_deref() == Some("video"))
        })
}

fn is_hdr_stream(stream: &FfprobeStream) -> bool {
    let transfer_hdr = stream.color_transfer.as_deref().is_some_and(|t| {
        matches!(
            t.trim().to_ascii_lowercase().as_str(),
            "smpte2084" | "arib-std-b67" | "smpte428"
        )
    });
    let primaries_hdr = stream
        .color_primaries
        .as_deref()
        .is_some_and(|p| p.trim().eq_ignore_ascii_case("bt2020"));
    let space_hdr = stream.color_space.as_deref().is_some_and(|s| {
        let low = s.trim().to_ascii_lowercase();
        low.starts_with("bt2020")
    });
    let pix_10bit = crate::transcoder::is_10bit_or_hdr_pix_fmt(stream.pix_fmt.as_deref());
    transfer_hdr || primaries_hdr || space_hdr || pix_10bit
}

fn parse_positive_bps(val: &Value) -> Option<u64> {
    match val {
        Value::Number(n) => n.as_u64().filter(|&v| v > 0),
        Value::String(s) => s.trim().parse::<u64>().ok().filter(|&v| v > 0),
        _ => None,
    }
}

pub(crate) fn parse_mean_gop_from_keyframe_csv(csv: &str) -> Option<f64> {
    let times: Vec<f64> = csv
        .lines()
        .filter_map(|line| line.trim().trim_end_matches(',').parse::<f64>().ok())
        .filter(|t| t.is_finite())
        .collect();
    if times.len() < 2 {
        return None;
    }
    let span = times.last()? - times.first()?;
    if !span.is_finite() || span <= 0.0 {
        return None;
    }
    Some(span / ((times.len() - 1) as f64))
}

#[async_trait]
impl MediaInspector for FfprobeInspector {
    async fn probe(&self, input_path: &Path) -> CoreResult<MediaProbe> {
        FfprobeInspector::probe_with_cancel(self, input_path, CancellationToken::new()).await
    }

    async fn probe_with_cancel(
        &self,
        input_path: &Path,
        cancel: CancellationToken,
    ) -> CoreResult<MediaProbe> {
        FfprobeInspector::probe_with_cancel(self, input_path, cancel).await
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
    bit_rate: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct FfprobeStream {
    codec_type: Option<String>,
    codec_name: Option<String>,
    pix_fmt: Option<String>,
    color_transfer: Option<String>,
    color_primaries: Option<String>,
    color_space: Option<String>,
    level: Option<i32>,
    bit_rate: Option<Value>,
    start_time: Option<Value>,
    width: Option<u32>,
    height: Option<u32>,
    avg_frame_rate: Option<String>,
    r_frame_rate: Option<String>,
    duration: Option<Value>,
    disposition: Option<FfprobeDisposition>,
    #[serde(default)]
    side_data_list: Vec<FfprobeSideData>,
    #[serde(default)]
    tags: BTreeMap<String, Value>,
}

#[derive(Debug, Deserialize)]
struct FfprobeDisposition {
    attached_pic: Option<i64>,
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
