//! CMAF HLS/DASH packagers (`ShakaPackager`, `FfmpegHlsFallbackPackager`, and `AutoPackager`).

use std::collections::HashSet;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use stream_core::{
    new_id, resolve_effective_packaging_layout, CoreError, CoreResult, EncodedTrack,
    EncryptionSpec, ManifestMode, PackageArtifacts, PackageRequest, Packager, PackagerMode,
    PackagingLayout, Rendition, StorageKeys,
};
use tokio::process::Command;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

use crate::process::{
    harden_user_media_input_args, run_sandboxed_command, validate_existing_media_input_path,
    validate_local_media_input_path, SubprocessLimits, DEFAULT_PROBE_TIMEOUT,
    DEFAULT_TRANSCODE_TIMEOUT,
};

const DEFAULT_AUDIO_KBPS: u32 = 128;
const MAX_PARALLEL_PACKAGER_TRACKS: usize = 4;

/// Packages transcoded ABR tracks into CMAF HLS + MPEG-DASH using Shaka `packager`.
#[derive(Debug, Clone, Copy)]
pub struct ShakaPackager {
    timeout: Duration,
}

impl Default for ShakaPackager {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_TRANSCODE_TIMEOUT,
        }
    }
}

impl ShakaPackager {
    /// Creates a new [`ShakaPackager`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Overrides the per-subprocess wall-clock timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        if !timeout.is_zero() {
            self.timeout = timeout;
        }
        self
    }
}

#[async_trait]
impl Packager for ShakaPackager {
    async fn package(
        &self,
        req: PackageRequest,
        cancel: CancellationToken,
    ) -> CoreResult<PackageArtifacts> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        validate_package_request(&req)?;
        if req.encryption.is_some() {
            return Err(CoreError::Media(
                "ShakaPackager does not support AES-128 key URI encryption; configure packager = 'auto' or 'ffmpeg'"
                    .to_string(),
            ));
        }

        let audio_path = resolve_existing_audio_path(&req.tracks);
        validate_shaka_paths(&req, audio_path.as_deref())?;
        prepare_output_dirs(&req.output_dir, &req.tracks, audio_path.is_some()).await?;

        let args = build_shaka_args_for_layout(&req, &req.output_dir, audio_path.as_deref());
        run_packager_subprocess("packager", &args, self.timeout, &cancel).await?;

        let mpd_path = req.output_dir.join("manifest.mpd");
        if tokio::fs::try_exists(&mpd_path).await.unwrap_or(false) {
            let raw_mpd = tokio::fs::read_to_string(&mpd_path).await.map_err(|err| {
                CoreError::Media(format!(
                    "failed to read DASH manifest '{}': {err}",
                    mpd_path.display()
                ))
            })?;
            let normalized = normalize_shaka_mpd_base_urls(&raw_mpd);
            if normalized != raw_mpd {
                tokio::fs::write(&mpd_path, normalized.as_bytes())
                    .await
                    .map_err(|err| {
                        CoreError::Media(format!(
                            "failed to write normalized DASH manifest '{}': {err}",
                            mpd_path.display()
                        ))
                    })?;
            }
        }

        let renditions = build_renditions(
            &req.video_id,
            &req.tracks,
            &req.output_dir,
            audio_path.is_some(),
        )
        .await?;

        Ok(PackageArtifacts {
            output_dir: req.output_dir,
            hls_master_rel_path: "master.m3u8".to_string(),
            dash_manifest_rel_path: Some("manifest.mpd".to_string()),
            renditions,
            has_dash: true,
        })
    }
}

/// Packages transcoded ABR tracks into fMP4 HLS (`v_{profile}/` + `master.m3u8`) using `ffmpeg`.
#[derive(Debug, Clone, Copy)]
pub struct FfmpegHlsFallbackPackager {
    timeout: Duration,
}

impl Default for FfmpegHlsFallbackPackager {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_TRANSCODE_TIMEOUT,
        }
    }
}

impl FfmpegHlsFallbackPackager {
    /// Creates a new [`FfmpegHlsFallbackPackager`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Overrides the per-subprocess wall-clock timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        if !timeout.is_zero() {
            self.timeout = timeout;
        }
        self
    }
}

#[async_trait]
impl Packager for FfmpegHlsFallbackPackager {
    async fn package(
        &self,
        req: PackageRequest,
        cancel: CancellationToken,
    ) -> CoreResult<PackageArtifacts> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        validate_package_request(&req)?;

        let audio_path = resolve_existing_audio_path(&req.tracks);
        let layout = resolve_effective_packaging_layout(req.manifest_mode, req.packaging_layout);
        prepare_output_dirs(&req.output_dir, &req.tracks, false).await?;

        let aes_key_guard = if let Some(ref enc) = req.encryption {
            prepare_aes128_key_files(&req.output_dir, enc).await?
        } else {
            None
        };
        let key_info_path = aes_key_guard.as_ref().map(|g| g.key_info_path.clone());

        let child_cancel = cancel.child_token();
        let semaphore = Arc::new(Semaphore::new(resolve_packager_concurrency(
            req.tracks.len(),
        )));
        let mut tasks = JoinSet::new();
        let timeout = self.timeout;

        for track in &req.tracks {
            let args = build_ffmpeg_packager_args_for_manifest_mode(
                track,
                audio_path.as_deref(),
                &req.output_dir,
                req.segment_duration_secs,
                layout,
                key_info_path.as_deref(),
                req.manifest_mode,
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
                run_packager_subprocess("ffmpeg", &args, timeout, &task_cancel).await
            });
        }

        let mut first_err: Option<CoreError> = None;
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
                Ok(Ok(())) => {}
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
                                "packager worker task panicked: {join_err}"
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
        drop(aes_key_guard);

        let mut h264_profile_levels = Vec::with_capacity(req.tracks.len());
        for track in &req.tracks {
            let profile_level =
                probe_track_h264_profile_and_level(&track.file_path, self.timeout, &cancel).await?;
            h264_profile_levels.push(profile_level);
        }

        let master_playlist = build_hls_master_playlist_with_profile_levels(
            &req.tracks,
            audio_path.is_some(),
            &h264_profile_levels,
        );
        let master_path = req.output_dir.join("master.m3u8");
        tokio::fs::write(&master_path, master_playlist.as_bytes())
            .await
            .map_err(|err| {
                CoreError::Media(format!(
                    "failed to write HLS master playlist '{}': {err}",
                    master_path.display()
                ))
            })?;

        let renditions = build_renditions(
            &req.video_id,
            &req.tracks,
            &req.output_dir,
            audio_path.is_some(),
        )
        .await?;

        Ok(PackageArtifacts {
            output_dir: req.output_dir,
            hls_master_rel_path: "master.m3u8".to_string(),
            dash_manifest_rel_path: None,
            renditions,
            has_dash: false,
        })
    }
}

/// Selects between [`ShakaPackager`] and [`FfmpegHlsFallbackPackager`] per [`PackagerMode`].
#[derive(Debug, Clone, Copy)]
pub struct AutoPackager {
    shaka_available_override: Option<bool>,
    timeout: Duration,
}

impl Default for AutoPackager {
    fn default() -> Self {
        Self {
            shaka_available_override: None,
            timeout: DEFAULT_TRANSCODE_TIMEOUT,
        }
    }
}

impl AutoPackager {
    /// Creates an [`AutoPackager`] that probes `packager --version` at runtime.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an [`AutoPackager`] with a pre-determined Shaka availability flag.
    pub fn with_shaka_available(available: bool) -> Self {
        Self {
            shaka_available_override: Some(available),
            ..Self::default()
        }
    }

    /// Overrides the per-subprocess wall-clock timeout passed to underlying packagers.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        if !timeout.is_zero() {
            self.timeout = timeout;
        }
        self
    }

    async fn is_shaka_available(&self, cancel: &CancellationToken) -> CoreResult<bool> {
        static SHAKA_AVAILABLE_CACHE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        if let Some(available) = self.shaka_available_override {
            return Ok(available);
        }
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        if let Some(&cached) = SHAKA_AVAILABLE_CACHE.get() {
            return Ok(cached);
        }

        let mut cmd = Command::new("packager");
        cmd.arg("--version");

        match run_sandboxed_command(
            cmd,
            SubprocessLimits::for_probe(DEFAULT_PROBE_TIMEOUT),
            cancel,
            None,
        )
        .await
        {
            Ok(out) => {
                let ok = out.status.success();
                let _ = SHAKA_AVAILABLE_CACHE.set(ok);
                Ok(ok)
            }
            Err(CoreError::Cancelled) => Err(CoreError::Cancelled),
            Err(_) => {
                let _ = SHAKA_AVAILABLE_CACHE.set(false);
                Ok(false)
            }
        }
    }
}

#[async_trait]
impl Packager for AutoPackager {
    async fn package(
        &self,
        req: PackageRequest,
        cancel: CancellationToken,
    ) -> CoreResult<PackageArtifacts> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        match req.packager {
            PackagerMode::Shaka => {
                if self.shaka_available_override == Some(false) {
                    return Err(CoreError::Media(
                        "Shaka packager requested, but 'packager' binary is not available"
                            .to_string(),
                    ));
                }
                ShakaPackager::new()
                    .with_timeout(self.timeout)
                    .package(req, cancel)
                    .await
            }
            PackagerMode::Ffmpeg => {
                FfmpegHlsFallbackPackager::new()
                    .with_timeout(self.timeout)
                    .package(req, cancel)
                    .await
            }
            PackagerMode::Auto => {
                if req
                    .encryption
                    .as_ref()
                    .is_some_and(|e| e.scheme.eq_ignore_ascii_case("aes-128"))
                {
                    return FfmpegHlsFallbackPackager::new()
                        .with_timeout(self.timeout)
                        .package(req, cancel)
                        .await;
                }
                let shaka_available = self.is_shaka_available(&cancel).await?;
                if !shaka_available {
                    tracing::warn!(
                        "Shaka 'packager' binary unavailable; falling back to FFmpeg fMP4 HLS packager"
                    );
                }
                select_packager_with_timeout(PackagerMode::Auto, shaka_available, self.timeout)
                    .package(req, cancel)
                    .await
            }
        }
    }
}

/// Selects the concrete [`Packager`] implementation for `mode` and Shaka availability.
pub fn select_packager(mode: PackagerMode, shaka_available: bool) -> Arc<dyn Packager> {
    select_packager_with_timeout(mode, shaka_available, DEFAULT_TRANSCODE_TIMEOUT)
}

fn select_packager_with_timeout(
    mode: PackagerMode,
    shaka_available: bool,
    timeout: Duration,
) -> Arc<dyn Packager> {
    match mode {
        PackagerMode::Shaka => Arc::new(ShakaPackager::new().with_timeout(timeout)),
        PackagerMode::Ffmpeg => Arc::new(FfmpegHlsFallbackPackager::new().with_timeout(timeout)),
        PackagerMode::Auto => {
            if shaka_available {
                Arc::new(ShakaPackager::new().with_timeout(timeout))
            } else {
                Arc::new(FfmpegHlsFallbackPackager::new().with_timeout(timeout))
            }
        }
    }
}

/// Builds the Shaka `packager` CLI argument list for CMAF HLS + MPEG-DASH output.
pub fn build_shaka_args(req: &PackageRequest, out_dir: &Path) -> Vec<String> {
    let audio_path = derive_audio_path(&req.tracks);
    build_shaka_args_for_layout(req, out_dir, audio_path.as_deref())
}

/// Builds the Shaka `packager` CLI argument list respecting the resolved [`PackagingLayout`].
pub fn build_shaka_args_for_layout(
    req: &PackageRequest,
    out_dir: &Path,
    audio_path: Option<&Path>,
) -> Vec<String> {
    let layout = resolve_effective_packaging_layout(req.manifest_mode, req.packaging_layout);
    let mut args = Vec::with_capacity(req.tracks.len() + 10);

    for track in &req.tracks {
        let name = &track.profile_name;
        let stream_spec = match layout {
            PackagingLayout::MultiSegment => {
                let init_seg = out_dir.join(format!("v_{name}/init.mp4"));
                let seg_template = out_dir.join(format!("v_{name}/seg_$Number%05d$.m4s"));
                format!(
                    "in={},stream=video,init_segment={},segment_template={},playlist_name=v_{name}/playlist.m3u8,iframe_playlist_name=v_{name}/iframe.m3u8",
                    track.file_path.to_string_lossy(),
                    init_seg.to_string_lossy(),
                    seg_template.to_string_lossy(),
                )
            }
            PackagingLayout::SingleFileByteRange => {
                let media_file = out_dir.join(format!("v_{name}/media.mp4"));
                format!(
                    "in={},stream=video,output={},playlist_name=v_{name}/playlist.m3u8,iframe_playlist_name=v_{name}/iframe.m3u8",
                    track.file_path.to_string_lossy(),
                    media_file.to_string_lossy(),
                )
            }
        };
        args.push(stream_spec);
    }

    if let Some(audio) = audio_path {
        let audio_spec = match layout {
            PackagingLayout::MultiSegment => {
                let init_seg = out_dir.join("a_default/init.mp4");
                let seg_template = out_dir.join("a_default/seg_$Number%05d$.m4s");
                format!(
                    "in={},stream=audio,init_segment={},segment_template={},playlist_name=a_default/playlist.m3u8,hls_group_id=audio,hls_name=Default",
                    audio.to_string_lossy(),
                    init_seg.to_string_lossy(),
                    seg_template.to_string_lossy(),
                )
            }
            PackagingLayout::SingleFileByteRange => {
                let media_file = out_dir.join("a_default/media.mp4");
                format!(
                    "in={},stream=audio,output={},playlist_name=a_default/playlist.m3u8,hls_group_id=audio,hls_name=Default",
                    audio.to_string_lossy(),
                    media_file.to_string_lossy(),
                )
            }
        };
        args.push(audio_spec);
    }

    let seg_secs = req.segment_duration_secs.to_string();
    args.extend([
        "--segment_duration".to_string(),
        seg_secs.clone(),
        "--fragment_duration".to_string(),
        seg_secs,
        "--hls_master_playlist_output".to_string(),
        out_dir.join("master.m3u8").to_string_lossy().into_owned(),
        "--mpd_output".to_string(),
        out_dir.join("manifest.mpd").to_string_lossy().into_owned(),
        "--hls_playlist_type".to_string(),
        match req.manifest_mode {
            ManifestMode::Vod => "VOD".to_string(),
            ManifestMode::LiveSlidingWindow => "LIVE".to_string(),
        },
    ]);

    args
}

/// Replaces percent-encoded slashes (`%2F` / `%2f`) inside `<BaseURL>...</BaseURL>` tags
/// with `/` so single-file DASH representations resolve cleanly against Axum `*path` routes.
pub fn normalize_shaka_mpd_base_urls(mpd_xml: &str) -> String {
    let mut out = String::with_capacity(mpd_xml.len());
    let mut rest = mpd_xml;

    while let Some(open_idx) = rest.find("<BaseURL") {
        let after_name = &rest[open_idx + "<BaseURL".len()..];
        let Some(first_ch) = after_name.chars().next() else {
            out.push_str(rest);
            return out;
        };
        if first_ch != '>' && !first_ch.is_ascii_whitespace() {
            out.push_str(&rest[..open_idx + "<BaseURL".len()]);
            rest = after_name;
            continue;
        }
        let Some(gt_rel) = after_name.find('>') else {
            out.push_str(rest);
            return out;
        };
        let tag_end = open_idx + "<BaseURL".len() + gt_rel + 1;
        out.push_str(&rest[..tag_end]);
        let is_self_closing = rest[..tag_end - 1].trim_end().ends_with('/');
        rest = &rest[tag_end..];
        if is_self_closing {
            continue;
        }

        if let Some(close_rel) = rest.find("</BaseURL>") {
            let inner = &rest[..close_rel];
            let normalized = inner.replace("%2F", "/").replace("%2f", "/");
            out.push_str(&normalized);
            out.push_str("</BaseURL>");
            rest = &rest[close_rel + "</BaseURL>".len()..];
        } else {
            out.push_str(rest);
            return out;
        }
    }

    out.push_str(rest);
    out
}

/// Builds the `ffmpeg` CLI argument list for packaging a single ABR track into multi-segment fMP4 HLS.
pub fn build_ffmpeg_packager_args(
    track: &EncodedTrack,
    audio_path: Option<&Path>,
    out_dir: &Path,
    segment_duration_secs: u32,
) -> Vec<String> {
    build_ffmpeg_packager_args_for_layout(
        track,
        audio_path,
        out_dir,
        segment_duration_secs,
        PackagingLayout::MultiSegment,
    )
}

/// Builds the `ffmpeg` CLI argument list for packaging a single ABR track into fMP4 HLS
/// according to the given [`PackagingLayout`].
pub fn build_ffmpeg_packager_args_for_layout(
    track: &EncodedTrack,
    audio_path: Option<&Path>,
    out_dir: &Path,
    segment_duration_secs: u32,
    layout: PackagingLayout,
) -> Vec<String> {
    build_ffmpeg_packager_args_with_encryption(
        track,
        audio_path,
        out_dir,
        segment_duration_secs,
        layout,
        None,
    )
}

/// Builds the `ffmpeg` CLI argument list for packaging a single ABR track into fMP4 HLS
/// with optional AES-128 `#EXT-X-KEY` key info file.
pub fn build_ffmpeg_packager_args_with_encryption(
    track: &EncodedTrack,
    audio_path: Option<&Path>,
    out_dir: &Path,
    segment_duration_secs: u32,
    layout: PackagingLayout,
    key_info_path: Option<&Path>,
) -> Vec<String> {
    build_ffmpeg_packager_args_for_manifest_mode(
        track,
        audio_path,
        out_dir,
        segment_duration_secs,
        layout,
        key_info_path,
        ManifestMode::Vod,
    )
}

/// Builds the `ffmpeg` CLI argument list for packaging a single ABR track into fMP4 HLS
/// honoring [`ManifestMode`] (`Vod` -> `vod`, `Live` -> `event`).
pub fn build_ffmpeg_packager_args_for_manifest_mode(
    track: &EncodedTrack,
    audio_path: Option<&Path>,
    out_dir: &Path,
    segment_duration_secs: u32,
    layout: PackagingLayout,
    key_info_path: Option<&Path>,
    manifest_mode: ManifestMode,
) -> Vec<String> {
    let track_dir = out_dir.join(format!("v_{}", track.profile_name));
    let playlist_path = track_dir.join("playlist.m3u8");

    let mut args = vec![
        "-hide_banner".to_string(),
        "-y".to_string(),
        "-nostats".to_string(),
        "-i".to_string(),
        track.file_path.to_string_lossy().into_owned(),
    ];

    if let Some(audio) = audio_path {
        args.extend([
            "-i".to_string(),
            audio.to_string_lossy().into_owned(),
            "-map".to_string(),
            "0:v:0".to_string(),
            "-map".to_string(),
            "1:a:0".to_string(),
        ]);
    } else {
        args.extend(["-map".to_string(), "0:v:0".to_string()]);
    }

    args.extend(["-c".to_string(), "copy".to_string()]);

    if audio_path.is_some() {
        args.push("-shortest".to_string());
    }

    // FFmpeg's HLS muxer does not support encrypted fMP4 (`Encrypted fmp4 not yet supported`),
    // so AES-128 HLS output uses MPEG-TS segments while unencrypted output stays CMAF fMP4.
    let encrypted_hls = key_info_path.is_some();
    let playlist_type = match manifest_mode {
        ManifestMode::Vod => "vod",
        ManifestMode::LiveSlidingWindow => "event",
    };
    args.extend([
        "-f".to_string(),
        "hls".to_string(),
        "-hls_time".to_string(),
        segment_duration_secs.to_string(),
        "-hls_segment_type".to_string(),
        if encrypted_hls { "mpegts" } else { "fmp4" }.to_string(),
        "-hls_playlist_type".to_string(),
        playlist_type.to_string(),
    ]);

    match layout {
        PackagingLayout::MultiSegment => {
            if encrypted_hls {
                let seg_pattern = track_dir.join("seg_%05d.ts");
                args.extend([
                    "-hls_flags".to_string(),
                    "independent_segments".to_string(),
                    "-hls_segment_filename".to_string(),
                    seg_pattern.to_string_lossy().into_owned(),
                ]);
            } else {
                let seg_pattern = track_dir.join("seg_%05d.m4s");
                args.extend([
                    "-hls_flags".to_string(),
                    "independent_segments".to_string(),
                    "-hls_fmp4_init_filename".to_string(),
                    "init.mp4".to_string(),
                    "-hls_segment_filename".to_string(),
                    seg_pattern.to_string_lossy().into_owned(),
                ]);
            }
        }
        PackagingLayout::SingleFileByteRange => {
            let media_file = track_dir.join(if encrypted_hls {
                "media.ts"
            } else {
                "media.mp4"
            });
            args.extend([
                "-hls_flags".to_string(),
                "single_file+independent_segments".to_string(),
                "-hls_segment_filename".to_string(),
                media_file.to_string_lossy().into_owned(),
            ]);
        }
    }

    if let Some(key_info) = key_info_path {
        args.extend([
            "-hls_key_info_file".to_string(),
            key_info.to_string_lossy().into_owned(),
        ]);
    }

    args.push(playlist_path.to_string_lossy().into_owned());
    harden_user_media_input_args(&mut args);
    args
}

#[derive(Debug)]
struct AesKeyFilesGuard {
    key_path: PathBuf,
    key_info_path: PathBuf,
    _temp_dir: tempfile::TempDir,
}

impl Drop for AesKeyFilesGuard {
    fn drop(&mut self) {
        let key_path = std::mem::take(&mut self.key_path);
        let key_info_path = std::mem::take(&mut self.key_info_path);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
                handle.spawn_blocking(move || {
                    let _ = std::fs::remove_file(&key_path);
                    let _ = std::fs::remove_file(&key_info_path);
                });
                return;
            }
        }
        let _ = std::fs::remove_file(&key_path);
        let _ = std::fs::remove_file(&key_info_path);
    }
}

async fn prepare_aes128_key_files(
    output_dir: &Path,
    enc: &EncryptionSpec,
) -> CoreResult<Option<AesKeyFilesGuard>> {
    if !enc.scheme.eq_ignore_ascii_case("aes-128") {
        return Err(CoreError::Validation(format!(
            "unsupported encryption scheme '{}' (expected 'aes-128')",
            enc.scheme
        )));
    }
    let key_hex = enc
        .key_hex
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            CoreError::Validation("aes-128 encryption requires 16-byte key_hex".to_string())
        })?;
    let key_bytes = Zeroizing::new(decode_hex_16(key_hex, "encryption.key_hex")?);
    let raw_key_uri = enc.license_url.as_deref().ok_or_else(|| {
        CoreError::Validation(
            "aes-128 encryption requires non-empty license_url (key URI)".to_string(),
        )
    })?;
    if raw_key_uri
        .chars()
        .any(|c| c == '\n' || c == '\r' || c == '"' || c.is_control())
    {
        return Err(CoreError::Validation(
            "aes-128 license_url must not contain newlines, quotes, or control characters"
                .to_string(),
        ));
    }
    let key_uri = raw_key_uri.trim();
    if key_uri.is_empty() {
        return Err(CoreError::Validation(
            "aes-128 encryption requires non-empty license_url (key URI)".to_string(),
        ));
    }

    let parent_dir = output_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let temp_dir = tempfile::Builder::new()
        .prefix(".stream_aes128_")
        .tempdir_in(parent_dir)
        .map_err(|err| {
            CoreError::Media(format!(
                "failed creating private temporary AES-128 key directory in '{}': {err}",
                parent_dir.display()
            ))
        })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(temp_dir.path(), std::fs::Permissions::from_mode(0o700))
            .await
            .map_err(|err| {
                CoreError::Media(format!(
                    "failed setting 0700 permissions on temporary AES-128 key directory '{}': {err}",
                    temp_dir.path().display()
                ))
            })?;
    }

    let key_path = temp_dir.path().join("_aes128.key");
    let key_info_path = temp_dir.path().join("_aes128.keyinfo");
    write_private_file(&key_path, key_bytes.as_slice())
        .await
        .map_err(|err| {
            CoreError::Media(format!(
                "failed writing temporary AES-128 key file '{}': {err}",
                key_path.display()
            ))
        })?;

    let mut info_txt = Zeroizing::new(format!("{key_uri}\n{}\n", key_path.display()));
    if let Some(iv) = enc
        .iv_hex
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let iv_bytes = Zeroizing::new(decode_hex_16(iv, "encryption.iv_hex")?);
        for byte in *iv_bytes {
            let _ = write!(info_txt, "{byte:02x}");
        }
        info_txt.push('\n');
    }
    write_private_file(&key_info_path, info_txt.as_bytes())
        .await
        .map_err(|err| {
            let _ = std::fs::remove_file(&key_path);
            CoreError::Media(format!(
                "failed writing temporary AES-128 keyinfo file '{}': {err}",
                key_info_path.display()
            ))
        })?;

    Ok(Some(AesKeyFilesGuard {
        key_path,
        key_info_path,
        _temp_dir: temp_dir,
    }))
}

async fn write_private_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut opts = tokio::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        opts.mode(0o600);
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let mut file = opts.open(path).await?;
    file.write_all(bytes).await?;
    file.flush().await?;
    Ok(())
}

fn decode_hex_16(raw: &str, field: &str) -> CoreResult<[u8; 16]> {
    let trimmed = raw
        .strip_prefix("0x")
        .or_else(|| raw.strip_prefix("0X"))
        .unwrap_or(raw);
    if trimmed.len() != 32 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(CoreError::Validation(format!(
            "{field} must be exactly 32 hex characters (16 bytes)"
        )));
    }
    let mut out = [0u8; 16];
    for (idx, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&trimmed[idx * 2..idx * 2 + 2], 16)
            .map_err(|_| CoreError::Validation(format!("invalid hex byte in {field}")))?;
    }
    Ok(out)
}

fn h264_level_hex(width: u32, height: u32, fps: Option<f64>) -> &'static str {
    let max_dim = width.max(height);
    let mb_w = u64::from(width).div_ceil(16);
    let mb_h = u64::from(height).div_ceil(16);
    let macroblocks = mb_w.saturating_mul(mb_h);
    let effective_fps = fps.filter(|v| v.is_finite() && *v > 0.0).unwrap_or(30.0);
    let mbps = (macroblocks as f64) * effective_fps;

    if macroblocks <= 1620 && mbps <= 40_500.0 && max_dim <= 854 {
        "1e"
    } else if macroblocks <= 3600 && mbps <= 108_000.0 && max_dim <= 1280 {
        "1f"
    } else if macroblocks <= 8192 && mbps <= 245_760.0 && max_dim <= 2048 {
        "28"
    } else if macroblocks <= 8704 && mbps <= 522_240.0 {
        "2a"
    } else if macroblocks <= 36_864 && mbps <= 983_040.0 {
        "33"
    } else {
        "34"
    }
}

fn h264_profile_idc_hex(h264_profile: Option<&str>) -> &'static str {
    match h264_profile
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("constrained baseline") => "42e0",
        Some("baseline") => "4200",
        Some("extended") => "5800",
        Some("main") => "4d40",
        Some("high 10") => "6e00",
        Some("high 4:2:2") => "7a00",
        Some("high 4:4:4" | "high 4:4:4 predictive") => "f400",
        _ => "6400",
    }
}

/// Computes the RFC 6381 H.264 High Profile `CODECS` attribute for a track resolution and frame rate.
///
/// Uses `width.max(height)`, macroblock frame size (`w.div_ceil(16) * h.div_ceil(16)`), and
/// macroblocks-per-second (`mb * effective_fps`) so landscape, portrait, and high-frame-rate
/// streams resolve to accurate H.264 levels.
pub fn h264_codec_tag(width: u32, height: u32, fps: Option<f64>) -> &'static str {
    match h264_level_hex(width, height, fps) {
        "1e" => "avc1.64001e",
        "1f" => "avc1.64001f",
        "28" => "avc1.640028",
        "2a" => "avc1.64002a",
        "33" => "avc1.640033",
        _ => "avc1.640034",
    }
}

/// Computes the RFC 6381 H.264 `CODECS` attribute preserving the track's actual H.264 profile
/// (`Constrained Baseline`, `Baseline`, `Main`, `High`, etc.), defaulting to High (`6400`) if unknown.
pub fn h264_codec_tag_for_profile(
    width: u32,
    height: u32,
    fps: Option<f64>,
    h264_profile: Option<&str>,
) -> String {
    h264_codec_tag_for_profile_and_level(width, height, fps, h264_profile, None)
}

/// Computes the RFC 6381 H.264 `CODECS` attribute preserving both the probed H.264 profile and
/// integer `level_idc` (e.g., `30` -> `1e`, `31` -> `1f`, `40` -> `28`), falling back to macroblock
/// estimation when `h264_level` is absent or invalid.
pub fn h264_codec_tag_for_profile_and_level(
    width: u32,
    height: u32,
    fps: Option<f64>,
    h264_profile: Option<&str>,
    h264_level: Option<i32>,
) -> String {
    let profile_hex = h264_profile_idc_hex(h264_profile);
    let probed_level_hex = h264_level
        .filter(|&lvl| (9..=62).contains(&lvl))
        .map(|lvl| format!("{lvl:02x}"));
    let level_hex = probed_level_hex
        .as_deref()
        .unwrap_or_else(|| h264_level_hex(width, height, fps));
    format!("avc1.{profile_hex}{level_hex}")
}

/// Generates an HLS v7 multivariant `master.m3u8` referencing `v_{profile}/playlist.m3u8`.
pub fn build_hls_master_playlist(tracks: &[EncodedTrack], has_audio: bool) -> String {
    build_hls_master_playlist_with_profiles(tracks, has_audio, &[])
}

/// Generates an HLS v7 multivariant `master.m3u8` referencing `v_{profile}/playlist.m3u8`
/// using per-track H.264 profiles when supplied.
pub fn build_hls_master_playlist_with_profiles(
    tracks: &[EncodedTrack],
    has_audio: bool,
    h264_profiles: &[Option<String>],
) -> String {
    let pairs: Vec<(Option<String>, Option<i32>)> =
        h264_profiles.iter().map(|p| (p.clone(), None)).collect();
    build_hls_master_playlist_with_profile_levels(tracks, has_audio, &pairs)
}

/// Generates an HLS v7 multivariant `master.m3u8` referencing `v_{profile}/playlist.m3u8`
/// using per-track probed `(profile, level)` pairs when supplied.
pub fn build_hls_master_playlist_with_profile_levels(
    tracks: &[EncodedTrack],
    has_audio: bool,
    h264_profile_levels: &[(Option<String>, Option<i32>)],
) -> String {
    let mut out = String::from("#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n");

    for (idx, track) in tracks.iter().enumerate() {
        let (profile, level) = h264_profile_levels
            .get(idx)
            .map(|(p, l)| (p.as_deref(), *l))
            .unwrap_or((None, None));
        let v_codec = h264_codec_tag_for_profile_and_level(
            track.width,
            track.height,
            track.fps,
            profile,
            level,
        );
        let codecs = if has_audio {
            format!("{v_codec},mp4a.40.2")
        } else {
            v_codec
        };
        let audio_kbps = if has_audio {
            track.audio_kbps.unwrap_or(DEFAULT_AUDIO_KBPS)
        } else {
            0
        };
        let bandwidth_bps = u64::from(track.bitrate_kbps.saturating_add(audio_kbps)) * 1000;
        out.push_str(&format!(
            "#EXT-X-STREAM-INF:BANDWIDTH={bandwidth_bps},RESOLUTION={}x{},CODECS=\"{codecs}\"\nv_{}/playlist.m3u8\n",
            track.width, track.height, track.profile_name
        ));
    }

    out
}

async fn probe_track_h264_profile_and_level(
    track_path: &Path,
    timeout: Duration,
    cancel: &CancellationToken,
) -> CoreResult<(Option<String>, Option<i32>)> {
    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }
    let mut args = vec![
        "-v".to_string(),
        "quiet".to_string(),
        "-select_streams".to_string(),
        "V:0".to_string(),
        "-show_entries".to_string(),
        "stream=profile,level".to_string(),
        "-of".to_string(),
        "default=noprint_wrappers=1".to_string(),
        "-i".to_string(),
        track_path.to_string_lossy().into_owned(),
    ];
    harden_user_media_input_args(&mut args);
    let mut cmd = Command::new("ffprobe");
    cmd.args(&args);

    match run_sandboxed_command(
        cmd,
        SubprocessLimits::for_probe(timeout.min(DEFAULT_PROBE_TIMEOUT)),
        cancel,
        None,
    )
    .await
    {
        Ok(out) if out.status.success() => {
            let stdout = String::from_utf8_lossy(&out.stdout);
            let mut profile = None;
            let mut level = None;
            for line in stdout.lines() {
                let line = line.trim();
                if let Some(val) = line.strip_prefix("profile=") {
                    let v = val.trim();
                    if !v.is_empty() && !v.eq_ignore_ascii_case("unknown") {
                        profile = Some(v.to_string());
                    }
                } else if let Some(val) = line.strip_prefix("level=") {
                    if let Ok(parsed) = val.trim().parse::<i32>() {
                        if (9..=62).contains(&parsed) {
                            level = Some(parsed);
                        }
                    }
                }
            }
            Ok((profile, level))
        }
        Err(CoreError::Cancelled) => Err(CoreError::Cancelled),
        _ => Ok((None, None)),
    }
}

fn validate_safe_output_dir(output_dir: &Path) -> CoreResult<()> {
    let raw = output_dir.to_string_lossy();
    if raw.is_empty()
        || raw.starts_with('-')
        || raw.contains('\0')
        || raw.contains('\n')
        || raw.contains('\r')
        || raw.contains("://")
    {
        return Err(CoreError::Validation(format!(
            "output_dir contains unsafe characters or URI scheme: '{raw}'"
        )));
    }
    Ok(())
}

fn validate_shaka_paths(req: &PackageRequest, audio_path: Option<&Path>) -> CoreResult<()> {
    validate_safe_output_dir(&req.output_dir)?;
    let check = |label: &str, value: &str| -> CoreResult<()> {
        if value.contains(',') || value.contains('=') {
            return Err(CoreError::Validation(format!(
                "Shaka {label} must not contain ',' or '=' characters: '{value}'"
            )));
        }
        Ok(())
    };
    check("output_dir", &req.output_dir.to_string_lossy())?;
    for track in &req.tracks {
        check("track.profile_name", &track.profile_name)?;
        check("track.file_path", &track.file_path.to_string_lossy())?;
    }
    if let Some(audio) = audio_path {
        check("audio_path", &audio.to_string_lossy())?;
    }
    Ok(())
}

fn resolve_packager_concurrency(track_count: usize) -> usize {
    let cpu_cap = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(MAX_PARALLEL_PACKAGER_TRACKS)
        .clamp(1, MAX_PARALLEL_PACKAGER_TRACKS);
    cpu_cap.min(track_count.max(1))
}

fn validate_package_request(req: &PackageRequest) -> CoreResult<()> {
    StorageKeys::cmaf_master_hls(&req.video_id)?;
    validate_safe_output_dir(&req.output_dir)?;
    if req.tracks.is_empty() {
        return Err(CoreError::Validation(
            "package request must contain at least one encoded track".to_string(),
        ));
    }
    if req.segment_duration_secs == 0 {
        return Err(CoreError::Validation(
            "segment_duration_secs must be greater than 0".to_string(),
        ));
    }
    let mut seen_profiles = HashSet::with_capacity(req.tracks.len());
    for track in &req.tracks {
        if !seen_profiles.insert(track.profile_name.as_str()) {
            return Err(CoreError::Validation(format!(
                "duplicate track profile_name '{}' in package request",
                track.profile_name
            )));
        }
        validate_local_media_input_path(&track.file_path)?;
        StorageKeys::cmaf_file(
            &req.video_id,
            &format!("v_{}/playlist.m3u8", track.profile_name),
        )?;
    }
    for track in &req.tracks {
        validate_existing_media_input_path(&track.file_path)?;
    }
    if let Some(audio) = resolve_existing_audio_path(&req.tracks) {
        validate_existing_media_input_path(&audio)?;
    }
    Ok(())
}

fn derive_audio_path(tracks: &[EncodedTrack]) -> Option<PathBuf> {
    let first = tracks.first()?;
    first.audio_codec?;
    let parent = first.file_path.parent()?;
    Some(parent.join("audio.m4a"))
}

fn resolve_existing_audio_path(tracks: &[EncodedTrack]) -> Option<PathBuf> {
    derive_audio_path(tracks).filter(|path| path.is_file())
}

async fn prepare_output_dirs(
    out_dir: &Path,
    tracks: &[EncodedTrack],
    create_audio_dir: bool,
) -> CoreResult<()> {
    tokio::fs::create_dir_all(out_dir).await.map_err(|err| {
        CoreError::Media(format!(
            "failed to create package output directory '{}': {err}",
            out_dir.display()
        ))
    })?;

    for track in tracks {
        let track_dir = out_dir.join(format!("v_{}", track.profile_name));
        tokio::fs::create_dir_all(&track_dir).await.map_err(|err| {
            CoreError::Media(format!(
                "failed to create track output directory '{}': {err}",
                track_dir.display()
            ))
        })?;
    }

    if create_audio_dir {
        let audio_dir = out_dir.join("a_default");
        tokio::fs::create_dir_all(&audio_dir).await.map_err(|err| {
            CoreError::Media(format!(
                "failed to create audio output directory '{}': {err}",
                audio_dir.display()
            ))
        })?;
    }

    Ok(())
}

async fn build_renditions(
    video_id: &str,
    tracks: &[EncodedTrack],
    out_dir: &Path,
    has_audio: bool,
) -> CoreResult<Vec<Rendition>> {
    let now = Utc::now();
    let mut renditions = Vec::with_capacity(tracks.len());

    for track in tracks {
        let rel_playlist = format!("v_{}/playlist.m3u8", track.profile_name);
        let playlist_key = StorageKeys::cmaf_file(video_id, &rel_playlist)?;
        let rendition_dir = out_dir.join(format!("v_{}", track.profile_name));
        let size_bytes = dir_size_bytes(&rendition_dir).await;

        renditions.push(Rendition {
            id: new_id(),
            video_id: video_id.to_string(),
            profile_name: track.profile_name.clone(),
            codec: track.codec,
            audio_codec: if has_audio { track.audio_codec } else { None },
            width: track.width,
            height: track.height,
            bitrate_kbps: track.bitrate_kbps,
            audio_kbps: if has_audio { track.audio_kbps } else { None },
            playlist_key,
            size_bytes: Some(size_bytes),
            created_at: now,
        });
    }

    Ok(renditions)
}

async fn dir_size_bytes(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(mut entries) = tokio::fs::read_dir(dir).await else {
        return 0;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        if let Ok(meta) = entry.metadata().await {
            if meta.is_file() {
                total = total.saturating_add(meta.len());
            }
        }
    }
    total
}

async fn run_packager_subprocess(
    binary: &str,
    args: &[String],
    timeout: Duration,
    cancel: &CancellationToken,
) -> CoreResult<()> {
    let mut cmd = Command::new(binary);
    cmd.args(args);

    let output = run_sandboxed_command(cmd, SubprocessLimits::for_transcode(timeout), cancel, None)
        .await
        .map_err(|err| match err {
            CoreError::Media(msg) => CoreError::Media(format!("failed to execute {binary}: {msg}")),
            other => other,
        })?;

    if !output.status.success() {
        return Err(CoreError::Media(format!(
            "{binary} failed (status {}):\n{}",
            output.status,
            output.stderr_tail_joined()
        )));
    }

    Ok(())
}

#[cfg(test)]
mod aes128_tests {
    use super::*;
    use stream_core::{AudioCodec, Codec};

    #[tokio::test]
    async fn prepare_aes128_key_files_writes_keyinfo_and_cleans_up_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let enc = EncryptionSpec {
            scheme: "aes-128".into(),
            key_id: Some("k1".into()),
            license_url: Some("/streams/vid1/encryption.key".into()),
            key_hex: Some("00112233445566778899aabbccddeeff".into()),
            iv_hex: Some("ffeeddccbbaa99887766554433221100".into()),
        };
        let guard = prepare_aes128_key_files(dir.path(), &enc)
            .await
            .unwrap()
            .unwrap();
        let info_txt = tokio::fs::read_to_string(&guard.key_info_path)
            .await
            .unwrap();
        assert!(info_txt.starts_with("/streams/vid1/encryption.key\n"));
        assert!(info_txt.contains("_aes128.key"));
        assert!(info_txt.ends_with("ffeeddccbbaa99887766554433221100\n"));

        let track = EncodedTrack {
            profile_name: "720p".into(),
            codec: Codec::H264,
            audio_codec: Some(AudioCodec::Aac),
            width: 1280,
            height: 720,
            fps: Some(30.0),
            bitrate_kbps: 2800,
            audio_kbps: Some(128),
            file_path: dir.path().join("video_720p.mp4"),
            size_bytes: Some(1024),
        };
        let args = build_ffmpeg_packager_args_with_encryption(
            &track,
            None,
            dir.path(),
            4,
            PackagingLayout::MultiSegment,
            Some(&guard.key_info_path),
        );
        assert!(args
            .windows(2)
            .any(|w| w[0] == "-hls_key_info_file" && w[1].ends_with("_aes128.keyinfo")));

        let key_path = guard.key_path.clone();
        let keyinfo_path = guard.key_info_path.clone();
        drop(guard);
        assert!(!key_path.exists());
        assert!(!keyinfo_path.exists());
    }

    #[tokio::test]
    async fn shaka_packager_rejects_unimplemented_encryption_request() {
        let dir = tempfile::tempdir().unwrap();
        let track_path = dir.path().join("video_360p.mp4");
        tokio::fs::write(&track_path, b"dummy").await.unwrap();
        let out_dir = dir.path().join("out");
        let req = PackageRequest {
            video_id: "vid_enc".to_string(),
            tracks: vec![EncodedTrack {
                profile_name: "360p".into(),
                codec: Codec::H264,
                audio_codec: None,
                width: 640,
                height: 360,
                fps: Some(30.0),
                bitrate_kbps: 800,
                audio_kbps: None,
                file_path: track_path,
                size_bytes: Some(5),
            }],
            output_dir: out_dir.clone(),
            manifest_mode: ManifestMode::Vod,
            packager: PackagerMode::Shaka,
            packaging_layout: PackagingLayout::MultiSegment,
            segment_duration_secs: 2,
            encryption: Some(EncryptionSpec {
                scheme: "aes-128".into(),
                key_id: Some("k1".into()),
                license_url: Some("/streams/vid_enc/encryption.key".into()),
                key_hex: Some("00112233445566778899aabbccddeeff".into()),
                iv_hex: Some("ffeeddccbbaa99887766554433221100".into()),
            }),
        };

        let err = ShakaPackager::new()
            .package(req, CancellationToken::new())
            .await
            .unwrap_err();
        assert!(
            matches!(err, CoreError::Media(_)),
            "unexpected error: {err:?}"
        );
        assert!(
            err.to_string().contains("does not support"),
            "unexpected message: {err}"
        );
        assert!(
            !out_dir.exists(),
            "packager must fail before creating output dir"
        );
    }

    #[tokio::test]
    async fn ffmpeg_and_auto_packagers_execute_aes128_key_prep_instead_of_shaka_guard() {
        let dir = tempfile::tempdir().unwrap();
        let track_path = dir.path().join("video_360p.mp4");
        tokio::fs::write(&track_path, b"dummy").await.unwrap();

        let base_req = |packager, out_dir: PathBuf, key_hex: &str| PackageRequest {
            video_id: "vid_reg01".to_string(),
            tracks: vec![EncodedTrack {
                profile_name: "360p".into(),
                codec: Codec::H264,
                audio_codec: None,
                width: 640,
                height: 360,
                fps: Some(30.0),
                bitrate_kbps: 800,
                audio_kbps: None,
                file_path: track_path.clone(),
                size_bytes: Some(5),
            }],
            output_dir: out_dir,
            manifest_mode: ManifestMode::Vod,
            packager,
            packaging_layout: PackagingLayout::MultiSegment,
            segment_duration_secs: 2,
            encryption: Some(EncryptionSpec {
                scheme: "aes-128".into(),
                key_id: Some("k1".into()),
                license_url: Some("/streams/vid_reg01/encryption.key".into()),
                key_hex: Some(key_hex.into()),
                iv_hex: Some("0xffeeddccbbaa99887766554433221100".into()),
            }),
        };

        // Invalid key_hex proves prepare_aes128_key_files executes (returns Validation, not Shaka guard error).
        let err_ffmpeg = FfmpegHlsFallbackPackager::new()
            .package(
                base_req(
                    PackagerMode::Ffmpeg,
                    dir.path().join("out_ffmpeg_bad_key"),
                    "bad",
                ),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err_ffmpeg, CoreError::Validation(_)),
            "expected Validation from prepare_aes128_key_files, got: {err_ffmpeg:?}"
        );

        let err_auto = AutoPackager::with_shaka_available(true)
            .package(
                base_req(
                    PackagerMode::Auto,
                    dir.path().join("out_auto_bad_key"),
                    "bad",
                ),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err_auto, CoreError::Validation(_)),
            "expected Validation from AutoPackager->Ffmpeg prepare_aes128_key_files, got: {err_auto:?}"
        );

        // Valid EncryptionSpec with dummy track bytes proceeds to ffmpeg invocation (not Shaka guard).
        let out_valid = dir.path().join("out_auto_valid_key");
        let err_valid = AutoPackager::with_shaka_available(true)
            .package(
                base_req(
                    PackagerMode::Auto,
                    out_valid.clone(),
                    "00112233445566778899aabbccddeeff",
                ),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(
            !err_valid.to_string().contains("does not support"),
            "must not hit Shaka guard: {err_valid}"
        );
        // Output dir must never contain plaintext .key or .keyinfo files.
        for entry in std::fs::read_dir(&out_valid).unwrap().flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            assert!(
                !name.ends_with(".key") && !name.ends_with(".keyinfo"),
                "found plaintext key artifact in publishable output_dir: {name}"
            );
        }
    }

    #[tokio::test]
    async fn prepare_aes128_key_files_uses_sibling_private_dir_strips_0x_iv_and_rejects_bad_uri() {
        let root = tempfile::tempdir().unwrap();
        let out_dir = root.path().join("publish_out");
        tokio::fs::create_dir_all(&out_dir).await.unwrap();

        for bad_uri in [
            "https://example.com/key\n#EXT-X-ENDLIST",
            "https://example.com/key\r",
            "https://example.com/\"key\"",
            "\nhttps://example.com/key",
        ] {
            let enc = EncryptionSpec {
                scheme: "aes-128".into(),
                key_id: Some("k1".into()),
                license_url: Some(bad_uri.into()),
                key_hex: Some("00112233445566778899aabbccddeeff".into()),
                iv_hex: None,
            };
            let err = prepare_aes128_key_files(&out_dir, &enc).await.unwrap_err();
            assert!(
                matches!(err, CoreError::Validation(_)),
                "expected rejection for license_url {bad_uri:?}, got {err:?}"
            );
        }

        for iv in [
            "0xffeeddccbbaa99887766554433221100",
            "0XFFEEDDCCBBAA99887766554433221100",
        ] {
            let enc = EncryptionSpec {
                scheme: "aes-128".into(),
                key_id: Some("k1".into()),
                license_url: Some("/streams/vid1/encryption.key".into()),
                key_hex: Some("0x00112233445566778899aabbccddeeff".into()),
                iv_hex: Some(iv.into()),
            };
            let guard = prepare_aes128_key_files(&out_dir, &enc)
                .await
                .unwrap()
                .unwrap();

            assert!(
                !guard.key_path.starts_with(&out_dir),
                "key_path '{}' must not be inside output_dir '{}'",
                guard.key_path.display(),
                out_dir.display()
            );
            assert!(
                !guard.key_info_path.starts_with(&out_dir),
                "key_info_path '{}' must not be inside output_dir '{}'",
                guard.key_info_path.display(),
                out_dir.display()
            );
            assert_eq!(std::fs::read_dir(&out_dir).unwrap().count(), 0);

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let dir_mode = std::fs::metadata(guard.key_path.parent().unwrap())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777;
                assert_eq!(dir_mode, 0o700);
                let key_mode = std::fs::metadata(&guard.key_path)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777;
                assert_eq!(key_mode, 0o600);
                let info_mode = std::fs::metadata(&guard.key_info_path)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777;
                assert_eq!(info_mode, 0o600);
            }

            let info_txt = tokio::fs::read_to_string(&guard.key_info_path)
                .await
                .unwrap();
            assert!(
                info_txt.ends_with("ffeeddccbbaa99887766554433221100\n"),
                "expected stripped lowercase 32-hex IV without 0x, got: {info_txt:?}"
            );
            assert!(!info_txt.contains("0x") && !info_txt.contains("0X"));
        }
    }

    #[tokio::test]
    async fn shaka_packager_rejects_comma_and_equals_in_paths() {
        let dir = tempfile::tempdir().unwrap();
        for bad_name in ["video,360p.mp4", "video=360p.mp4"] {
            let track_path = dir.path().join(bad_name);
            tokio::fs::write(&track_path, b"dummy").await.unwrap();
            let out_dir = dir.path().join("out");
            let req = PackageRequest {
                video_id: "vid_shaka_bad_path".to_string(),
                tracks: vec![EncodedTrack {
                    profile_name: "360p".into(),
                    codec: Codec::H264,
                    audio_codec: None,
                    width: 640,
                    height: 360,
                    fps: Some(30.0),
                    bitrate_kbps: 800,
                    audio_kbps: None,
                    file_path: track_path,
                    size_bytes: Some(5),
                }],
                output_dir: out_dir.clone(),
                manifest_mode: ManifestMode::Vod,
                packager: PackagerMode::Shaka,
                packaging_layout: PackagingLayout::MultiSegment,
                segment_duration_secs: 2,
                encryption: None,
            };
            let err = ShakaPackager::new()
                .package(req, CancellationToken::new())
                .await
                .unwrap_err();
            assert!(
                matches!(err, CoreError::Validation(_)),
                "expected Validation for '{bad_name}', got {err:?}"
            );
            assert!(!out_dir.exists());
        }

        let good_track = dir.path().join("video_360p.mp4");
        tokio::fs::write(&good_track, b"dummy").await.unwrap();
        for bad_out in ["out,dir", "out=dir"] {
            let out_dir = dir.path().join(bad_out);
            let req = PackageRequest {
                video_id: "vid_shaka_bad_out".to_string(),
                tracks: vec![EncodedTrack {
                    profile_name: "360p".into(),
                    codec: Codec::H264,
                    audio_codec: None,
                    width: 640,
                    height: 360,
                    fps: Some(30.0),
                    bitrate_kbps: 800,
                    audio_kbps: None,
                    file_path: good_track.clone(),
                    size_bytes: Some(5),
                }],
                output_dir: out_dir.clone(),
                manifest_mode: ManifestMode::Vod,
                packager: PackagerMode::Shaka,
                packaging_layout: PackagingLayout::MultiSegment,
                segment_duration_secs: 2,
                encryption: None,
            };
            let err = ShakaPackager::new()
                .package(req, CancellationToken::new())
                .await
                .unwrap_err();
            assert!(
                matches!(err, CoreError::Validation(_)),
                "expected Validation for '{bad_out}', got {err:?}"
            );
            assert!(!out_dir.exists());
        }
    }

    #[tokio::test]
    async fn packager_rejects_unsafe_output_dir_and_private_write_blocks_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let good_track = dir.path().join("video_360p.mp4");
        tokio::fs::write(&good_track, b"dummy").await.unwrap();

        for bad_out in ["-rf", "http://evil.invalid/out", "bad\nout"] {
            let req = PackageRequest {
                video_id: "vid_unsafe_out".to_string(),
                tracks: vec![EncodedTrack {
                    profile_name: "360p".into(),
                    codec: Codec::H264,
                    audio_codec: None,
                    width: 640,
                    height: 360,
                    fps: Some(30.0),
                    bitrate_kbps: 800,
                    audio_kbps: None,
                    file_path: good_track.clone(),
                    size_bytes: Some(5),
                }],
                output_dir: PathBuf::from(bad_out),
                manifest_mode: ManifestMode::Vod,
                packager: PackagerMode::Ffmpeg,
                packaging_layout: PackagingLayout::MultiSegment,
                segment_duration_secs: 2,
                encryption: None,
            };
            let err = FfmpegHlsFallbackPackager::new()
                .package(req, CancellationToken::new())
                .await
                .unwrap_err();
            assert!(
                matches!(err, CoreError::Validation(_)),
                "expected Validation for unsafe output_dir '{bad_out}', got {err:?}"
            );
        }

        // `prepare_aes128_key_files` must not fall back to system /tmp when parent_dir does not exist.
        let missing_parent = dir.path().join("does_not_exist").join("out");
        let enc = EncryptionSpec {
            scheme: "aes-128".into(),
            key_hex: Some("00112233445566778899aabbccddeeff".into()),
            iv_hex: None,
            license_url: Some("https://cdn.example.com/key".into()),
            key_id: Some("v1:k-test".into()),
        };
        assert!(prepare_aes128_key_files(&missing_parent, &enc)
            .await
            .is_err());

        // Existing file / symlink target must be rejected by create_new + O_NOFOLLOW.
        let target_file = dir.path().join("existing.key");
        tokio::fs::write(&target_file, b"existing").await.unwrap();
        assert!(write_private_file(&target_file, b"new").await.is_err());
    }
}
