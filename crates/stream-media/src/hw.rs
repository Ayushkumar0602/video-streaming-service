//! Hardware encoder and external media binary capability detection.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex as StdMutex, OnceLock};

use stream_core::{AccelMode, CoreError, CoreResult, PackagerMode};
pub use stream_core::{DetectedEncoder, MediaCapabilities};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::process::{
    harden_ffmpeg_input_args_with_whitelist, run_sandboxed_command, SubprocessLimits,
    DEFAULT_PROBE_TIMEOUT, FILE_PIPE_LAVFI_PROTOCOL_WHITELIST,
};

/// Default Linux VAAPI render node device path.
pub const DEFAULT_VAAPI_DEVICE: &str = "/dev/dri/renderD128";
/// Default CUDA GPU device index (`STREAM_CUDA_DEVICE_INDEX` override supported).
pub const DEFAULT_CUDA_DEVICE_INDEX: u32 = 0;

/// Returns the configured CUDA GPU device index (`STREAM_CUDA_DEVICE_INDEX`, default `0`).
pub fn cuda_device_index() -> u32 {
    std::env::var("STREAM_CUDA_DEVICE_INDEX")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse::<u32>().ok())
        .filter(|&idx| idx <= 64)
        .unwrap_or(DEFAULT_CUDA_DEVICE_INDEX)
}

/// Priority order of hardware H.264 encoders evaluated in [`AccelMode::Auto`].
pub const AUTO_ENCODER_PRIORITY: [DetectedEncoder; 4] = [
    DetectedEncoder::VideoToolbox,
    DetectedEncoder::Nvenc,
    DetectedEncoder::Qsv,
    DetectedEncoder::Vaapi,
];

/// Validates a configured VAAPI render node device path (`VAAPI_DEVICE`), blocking flag
/// injection (`-foo`), traversal (`..`), control chars, and non-`/dev/dri/` paths.
pub fn validate_vaapi_device(raw: &str) -> stream_core::CoreResult<String> {
    if raw.chars().any(char::is_control) {
        return Err(stream_core::CoreError::Validation(
            "invalid VAAPI_DEVICE path: control characters are not allowed".to_string(),
        ));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || !trimmed.starts_with("/dev/dri/")
        || trimmed.starts_with('-')
        || trimmed.contains("..")
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
    {
        return Err(stream_core::CoreError::Validation(format!(
            "invalid VAAPI_DEVICE path '{trimmed}': expected '/dev/dri/<node>'"
        )));
    }
    Ok(trimmed.to_string())
}

/// Returns the validated VAAPI device path (`VAAPI_DEVICE` env var or [`DEFAULT_VAAPI_DEVICE`]).
pub fn vaapi_device() -> String {
    match std::env::var("VAAPI_DEVICE") {
        Ok(raw) if !raw.trim().is_empty() => match validate_vaapi_device(&raw) {
            Ok(valid) => valid,
            Err(err) => {
                tracing::warn!(error = %err, "ignoring unsafe VAAPI_DEVICE; using default");
                DEFAULT_VAAPI_DEVICE.to_string()
            }
        },
        _ => DEFAULT_VAAPI_DEVICE.to_string(),
    }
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

static ENCODERS_OUTPUT_CACHE: OnceLock<String> = OnceLock::new();
static FILTERS_OUTPUT_CACHE: OnceLock<String> = OnceLock::new();
static HWACCELS_OUTPUT_CACHE: OnceLock<String> = OnceLock::new();
static USABLE_ENCODER_CACHE: OnceLock<StdMutex<HashMap<DetectedEncoder, bool>>> = OnceLock::new();
static HW_SCALE_SUPPORT_CACHE: OnceLock<StdMutex<HashMap<DetectedEncoder, bool>>> = OnceLock::new();
static FFPROBE_AVAILABLE_CACHE: OnceLock<bool> = OnceLock::new();
static SHAKA_AVAILABLE_CACHE: OnceLock<bool> = OnceLock::new();

async fn cached_ffmpeg_flag_output(
    flag: &str,
    cache: &OnceLock<String>,
    timeout: std::time::Duration,
    cancel: &CancellationToken,
) -> CoreResult<String> {
    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if let Some(cached) = cache.get() {
        return Ok(cached.clone());
    }
    let mut cmd = Command::new("ffmpeg");
    cmd.args(["-hide_banner", flag]);
    let out =
        run_sandboxed_command(cmd, SubprocessLimits::for_probe(timeout), cancel, None).await?;
    if !out.status.success() {
        return Err(CoreError::Media(format!(
            "ffmpeg {flag} probe failed (status {}): {}",
            out.status,
            out.stderr_tail_joined().trim()
        )));
    }
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let _ = cache.set(stdout.clone());
    Ok(stdout)
}

pub(crate) async fn cached_ffmpeg_encoders_output(
    timeout: std::time::Duration,
    cancel: &CancellationToken,
) -> CoreResult<String> {
    cached_ffmpeg_flag_output("-encoders", &ENCODERS_OUTPUT_CACHE, timeout, cancel).await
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
    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let cache = USABLE_ENCODER_CACHE.get_or_init(|| StdMutex::new(HashMap::new()));
    if let Some(&cached) = cache.lock().unwrap_or_else(|p| p.into_inner()).get(&enc) {
        return Ok(cached);
    }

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
        Ok(out) if out.status.success() => {
            cache
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(enc, true);
            Ok(true)
        }
        Ok(out) => {
            tracing::debug!(
                encoder = enc.as_str(),
                status = %out.status,
                stderr = out.stderr_tail_joined().trim(),
                "hardware encoder probe failed; encoder is unusable on this host"
            );
            cache
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(enc, false);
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

/// Returns the hardware scale filter name corresponding to `enc`, if zero-copy GPU scaling is supported.
pub fn hw_scale_filter_name(enc: DetectedEncoder) -> Option<&'static str> {
    match enc {
        DetectedEncoder::Nvenc => Some("scale_cuda"),
        DetectedEncoder::Qsv => Some("scale_qsv"),
        DetectedEncoder::Vaapi => Some("scale_vaapi"),
        DetectedEncoder::VideoToolbox | DetectedEncoder::Libx264 => None,
    }
}

/// Returns the FFmpeg `-hwaccel` backend name corresponding to `enc`, if zero-copy GPU decode/scaling applies.
pub fn hwaccel_name(enc: DetectedEncoder) -> Option<&'static str> {
    match enc {
        DetectedEncoder::Nvenc => Some("cuda"),
        DetectedEncoder::Qsv => Some("qsv"),
        DetectedEncoder::Vaapi => Some("vaapi"),
        DetectedEncoder::VideoToolbox | DetectedEncoder::Libx264 => None,
    }
}

/// Parses `ffmpeg -hide_banner -filters` output to check whether `name` is compiled in.
pub fn has_filter(filters_output: &str, name: &str) -> bool {
    filters_output.lines().any(|line| {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('-') {
            return false;
        }
        let mut parts = trimmed.split_whitespace();
        match (parts.next(), parts.next()) {
            (Some(flags), Some(filter_name)) => {
                !flags.ends_with(':') && filter_name != "=" && filter_name == name
            }
            (Some(filter_name), None) => !filter_name.ends_with(':') && filter_name == name,
            _ => false,
        }
    })
}

/// Parses `ffmpeg -hide_banner -hwaccels` output to check whether `name` is available.
pub fn has_hwaccel(hwaccels_output: &str, name: &str) -> bool {
    hwaccels_output.lines().any(|line| {
        let trimmed = line.trim();
        !trimmed.is_empty() && !trimmed.ends_with(':') && trimmed == name
    })
}

/// Returns `true` when `filters_output` includes the hardware scale filter for `encoder`.
pub fn supports_hw_scale_from_filters(filters_output: &str, encoder: DetectedEncoder) -> bool {
    hw_scale_filter_name(encoder).is_some_and(|filter| has_filter(filters_output, filter))
}

/// Returns `true` when both the hardware scale filter (`-filters`) and hwaccel backend (`-hwaccels`)
/// matching `encoder` are supported by the FFmpeg binary.
pub fn supports_hw_scale_from_probes(
    filters_output: &str,
    hwaccels_output: &str,
    encoder: DetectedEncoder,
) -> bool {
    let Some(filter) = hw_scale_filter_name(encoder) else {
        return false;
    };
    let Some(hwaccel) = hwaccel_name(encoder) else {
        return false;
    };
    has_filter(filters_output, filter) && has_hwaccel(hwaccels_output, hwaccel)
}

/// Builds a 1-frame `ffmpeg` null-sink probe command testing real GPU scale filter initialization
/// (`scale_cuda`, `scale_qsv`, or `scale_vaapi`), returning `None` for CPU/VideoToolbox encoders.
pub fn build_hw_scale_probe_args(enc: DetectedEncoder) -> Option<Vec<String>> {
    let mut args = vec!["-v".to_string(), "error".to_string()];
    let vf = match enc {
        DetectedEncoder::Nvenc => {
            args.extend([
                "-init_hw_device".to_string(),
                format!("cuda=cu:{}", cuda_device_index()),
                "-filter_hw_device".to_string(),
                "cu".to_string(),
            ]);
            "format=yuv420p,hwupload_cuda,scale_cuda=w=32:h=32:format=yuv420p"
        }
        DetectedEncoder::Qsv => {
            args.extend([
                "-init_hw_device".to_string(),
                "qsv=hw".to_string(),
                "-filter_hw_device".to_string(),
                "hw".to_string(),
            ]);
            "format=nv12,hwupload=extra_hw_frames=64,scale_qsv=w=32:h=32:format=nv12"
        }
        DetectedEncoder::Vaapi => {
            args.extend(["-vaapi_device".to_string(), vaapi_device()]);
            "format=nv12,hwupload,scale_vaapi=w=32:h=32:format=nv12"
        }
        DetectedEncoder::VideoToolbox | DetectedEncoder::Libx264 => return None,
    };

    args.extend([
        "-protocol_whitelist".to_string(),
        FILE_PIPE_LAVFI_PROTOCOL_WHITELIST.to_string(),
        "-f".to_string(),
        "lavfi".to_string(),
        "-i".to_string(),
        "nullsrc=s=64x64:d=0.1".to_string(),
        "-vf".to_string(),
        vf.to_string(),
        "-frames:v".to_string(),
        "1".to_string(),
        "-c:v".to_string(),
        enc.as_str().to_string(),
        "-f".to_string(),
        "null".to_string(),
        "-".to_string(),
    ]);
    harden_ffmpeg_input_args_with_whitelist(&mut args, FILE_PIPE_LAVFI_PROTOCOL_WHITELIST);
    Some(args)
}

pub(crate) async fn probe_hw_scale_init_with_cancel(
    enc: DetectedEncoder,
    timeout: std::time::Duration,
    cancel: &CancellationToken,
) -> CoreResult<bool> {
    let Some(args) = build_hw_scale_probe_args(enc) else {
        return Ok(false);
    };
    let mut cmd = Command::new("ffmpeg");
    cmd.args(&args);

    match run_sandboxed_command(cmd, SubprocessLimits::for_probe(timeout), cancel, None).await {
        Ok(out) if out.status.success() => Ok(true),
        Ok(out) => {
            tracing::debug!(
                encoder = enc.as_str(),
                status = %out.status,
                stderr = out.stderr_tail_joined().trim(),
                "hardware scale filter probe failed; falling back to CPU scaling"
            );
            Ok(false)
        }
        Err(CoreError::Cancelled) => Err(CoreError::Cancelled),
        Err(err) => {
            tracing::debug!(
                encoder = enc.as_str(),
                error = %err,
                "failed to run ffmpeg for hardware scale filter probe"
            );
            Ok(false)
        }
    }
}

pub(crate) async fn probe_hw_scale_support_with_cancel(
    enc: DetectedEncoder,
    timeout: std::time::Duration,
    cancel: &CancellationToken,
) -> CoreResult<bool> {
    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if hw_scale_filter_name(enc).is_none() {
        return Ok(false);
    }
    let cache = HW_SCALE_SUPPORT_CACHE.get_or_init(|| StdMutex::new(HashMap::new()));
    if let Some(&cached) = cache.lock().unwrap_or_else(|p| p.into_inner()).get(&enc) {
        return Ok(cached);
    }

    let (filters_res, hwaccels_res) = tokio::join!(
        cached_ffmpeg_flag_output("-filters", &FILTERS_OUTPUT_CACHE, timeout, cancel),
        cached_ffmpeg_flag_output("-hwaccels", &HWACCELS_OUTPUT_CACHE, timeout, cancel),
    );

    let filters_output = match filters_res {
        Ok(s) => s,
        Err(CoreError::Cancelled) => return Err(CoreError::Cancelled),
        _ => return Ok(false),
    };
    let hwaccels_output = match hwaccels_res {
        Ok(s) => s,
        Err(CoreError::Cancelled) => return Err(CoreError::Cancelled),
        _ => return Ok(false),
    };

    if !supports_hw_scale_from_probes(&filters_output, &hwaccels_output, enc) {
        cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(enc, false);
        return Ok(false);
    }

    let supported = probe_hw_scale_init_with_cancel(enc, timeout, cancel).await?;
    cache
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(enc, supported);
    Ok(supported)
}

static ZSCALE_FILTER_SUPPORT_CACHE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

pub(crate) async fn probe_zscale_filter_support_with_cancel(
    timeout: std::time::Duration,
    cancel: &CancellationToken,
) -> CoreResult<bool> {
    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    if let Some(&supported) = ZSCALE_FILTER_SUPPORT_CACHE.get() {
        return Ok(supported);
    }

    let limits = SubprocessLimits::for_probe(timeout);
    let mut filters_cmd = Command::new("ffmpeg");
    filters_cmd.args(["-hide_banner", "-filters"]);
    match run_sandboxed_command(filters_cmd, limits, cancel, None).await {
        Ok(out) if out.status.success() => {
            let filters_output = String::from_utf8_lossy(&out.stdout);
            let supported = has_filter(&filters_output, "zscale");
            let _ = ZSCALE_FILTER_SUPPORT_CACHE.set(supported);
            Ok(supported)
        }
        Err(CoreError::Cancelled) => Err(CoreError::Cancelled),
        _ => Ok(false),
    }
}

/// Probes local binaries (`ffmpeg`, `ffprobe`, `packager`), selects the H.264 encoder,
/// and checks hardware scale filter availability (`scale_cuda` / `scale_qsv` / `scale_vaapi`).
pub async fn detect_capabilities(accel: AccelMode, _packager: PackagerMode) -> MediaCapabilities {
    let cancel = CancellationToken::new();
    let limits = SubprocessLimits::for_probe(DEFAULT_PROBE_TIMEOUT);

    let ffprobe_fut = async {
        if let Some(&v) = FFPROBE_AVAILABLE_CACHE.get() {
            return v;
        }
        let mut cmd = Command::new("ffprobe");
        cmd.arg("-version");
        let ok = matches!(
            run_sandboxed_command(cmd, limits, &cancel, None).await,
            Ok(out) if out.status.success()
        );
        let _ = FFPROBE_AVAILABLE_CACHE.set(ok);
        ok
    };
    let shaka_fut = async {
        if let Some(&v) = SHAKA_AVAILABLE_CACHE.get() {
            return v;
        }
        let mut cmd = Command::new("packager");
        cmd.arg("--version");
        let ok = matches!(
            run_sandboxed_command(cmd, limits, &cancel, None).await,
            Ok(out) if out.status.success()
        );
        let _ = SHAKA_AVAILABLE_CACHE.set(ok);
        ok
    };

    let (encoders_res, filters_res, hwaccels_res, ffprobe_available, shaka_available) = tokio::join!(
        cached_ffmpeg_flag_output(
            "-encoders",
            &ENCODERS_OUTPUT_CACHE,
            DEFAULT_PROBE_TIMEOUT,
            &cancel
        ),
        cached_ffmpeg_flag_output(
            "-filters",
            &FILTERS_OUTPUT_CACHE,
            DEFAULT_PROBE_TIMEOUT,
            &cancel
        ),
        cached_ffmpeg_flag_output(
            "-hwaccels",
            &HWACCELS_OUTPUT_CACHE,
            DEFAULT_PROBE_TIMEOUT,
            &cancel
        ),
        ffprobe_fut,
        shaka_fut,
    );

    let (ffmpeg_available, encoders_output) = match encoders_res {
        Ok(out) => (true, out),
        _ => (false, String::new()),
    };
    let filters_output = filters_res.unwrap_or_default();
    let hwaccels_output = hwaccels_res.unwrap_or_default();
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
        let candidate = select_encoder(&encoders_output, accel, None);
        if candidate != DetectedEncoder::Libx264 && !probe_encoder_usable(candidate).await {
            tracing::warn!(
                requested = ?accel,
                encoder = candidate.as_str(),
                "explicit hardware encoder probe failed; falling back to libx264"
            );
            DetectedEncoder::Libx264
        } else {
            candidate
        }
    };
    let supports_hw_scale = if ffmpeg_available
        && supports_hw_scale_from_probes(&filters_output, &hwaccels_output, encoder)
    {
        probe_hw_scale_support_with_cancel(encoder, DEFAULT_PROBE_TIMEOUT, &cancel)
            .await
            .unwrap_or(false)
    } else {
        false
    };

    MediaCapabilities {
        ffmpeg_available,
        ffprobe_available,
        shaka_available,
        encoder,
        supports_hw_scale,
    }
}

#[cfg(test)]
mod tests {
    use super::validate_vaapi_device;

    #[test]
    fn vaapi_device_validation_accepts_render_node_and_blocks_injection() {
        assert_eq!(
            validate_vaapi_device("/dev/dri/renderD128").unwrap(),
            "/dev/dri/renderD128"
        );
        assert_eq!(
            validate_vaapi_device(" /dev/dri/card0 ").unwrap(),
            "/dev/dri/card0"
        );
        for bad in [
            "",
            "-hwaccel",
            "/dev/dri/../etc/passwd",
            "/tmp/renderD128",
            "/dev/dri/renderD128 --extra",
            "/dev/dri/renderD128\n",
        ] {
            assert!(
                validate_vaapi_device(bad).is_err(),
                "expected validate_vaapi_device to reject {bad:?}"
            );
        }
    }
}
