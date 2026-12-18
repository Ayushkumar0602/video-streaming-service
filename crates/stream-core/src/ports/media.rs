//! Media inspection, transcoding, packaging, encryption key provisioning, and staging disk probe ports.

use std::path::{Path, PathBuf};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::auth_ops::ProgressSink;
use crate::{
    AbrProfile, AccelMode, AudioCodec, Codec, CoreError, CoreResult, ManifestMode,
    MediaEncryptionKey, MediaProbe, PackagerMode, PackagingLayout, Rendition,
};

/// Encryption configuration passed into transcoding/packaging stages.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncryptionSpec {
    pub scheme: String,
    pub key_id: Option<String>,
    pub license_url: Option<String>,
    #[serde(default)]
    pub key_hex: Option<String>,
    #[serde(default)]
    pub iv_hex: Option<String>,
}

impl std::fmt::Debug for EncryptionSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptionSpec")
            .field("scheme", &self.scheme)
            .field("key_id", &self.key_id)
            .field("license_url", &self.license_url)
            .field("key_hex", &self.key_hex.as_ref().map(|_| "[redacted]"))
            .field("iv_hex", &self.iv_hex.as_ref().map(|_| "[redacted]"))
            .finish()
    }
}

fn default_chunk_segment_secs() -> u32 {
    20
}

fn default_chunk_max_parallel() -> usize {
    2
}

/// Single transcoded ABR intermediate track emitted by [`TranscodeEngine`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EncodedTrack {
    pub profile_name: String,
    pub codec: Codec,
    pub audio_codec: Option<AudioCodec>,
    pub width: u32,
    pub height: u32,
    #[serde(default)]
    pub fps: Option<f64>,
    pub bitrate_kbps: u32,
    pub audio_kbps: Option<u32>,
    pub file_path: PathBuf,
    pub size_bytes: Option<u64>,
}

/// Input specification for transcoding a staged source video into ABR ladder tracks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TranscodeRequest {
    pub video_id: String,
    pub input_path: PathBuf,
    pub output_dir: PathBuf,
    pub probe: MediaProbe,
    pub profiles: Vec<AbrProfile>,
    pub accel: AccelMode,
    pub segment_duration_secs: u32,
    pub keyframe_interval_secs: u32,
    #[serde(default)]
    pub chunk_split_min_duration_secs: u32,
    #[serde(default = "default_chunk_segment_secs")]
    pub chunk_segment_secs: u32,
    #[serde(default = "default_chunk_max_parallel")]
    pub chunk_max_parallel: usize,
    #[serde(default)]
    pub remux_if_compatible: bool,
    /// Optional encoder speed preset (`ultrafast`, `superfast`, `veryfast`, `faster`, `fast`, `medium`, `slow`, `slower`, `veryslow`).
    #[serde(default)]
    pub encode_preset: Option<String>,
    /// Optional ffmpeg `-threads` cap (`0` = auto-balanced).
    #[serde(default)]
    pub ffmpeg_threads: usize,
    /// Optional maximum output framerate cap (`None` = preserve source fps clamped to `15..=60`).
    #[serde(default)]
    pub max_fps: Option<u32>,
    /// Reserved seam for future DRM encryption during transcoding.
    pub encryption: Option<EncryptionSpec>,
}

/// Artifacts produced by [`TranscodeEngine::transcode`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TranscodeArtifacts {
    pub tracks: Vec<EncodedTrack>,
    pub poster_path: Option<PathBuf>,
    pub storyboard_sprite_path: Option<PathBuf>,
    pub storyboard_vtt_path: Option<PathBuf>,
}

/// Input specification for Phase 1 (`split`) of distributed GOP chunked transcoding.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SplitChunksRequest {
    pub video_id: String,
    pub input_path: PathBuf,
    pub output_dir: PathBuf,
    pub probe: MediaProbe,
    pub profiles: Vec<AbrProfile>,
    pub segment_duration_secs: u32,
    pub keyframe_interval_secs: u32,
    pub chunk_segment_secs: u32,
    pub chunk_max_parallel: usize,
    #[serde(default)]
    pub max_fps: Option<u32>,
}

/// Artifacts produced by [`TranscodeEngine::split_source_chunks`].
///
/// If `chunk_paths.len() <= 1`, the caller should fall back to single-node `Full` transcoding.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SplitChunksArtifacts {
    pub chunk_paths: Vec<PathBuf>,
    pub audio_path: Option<PathBuf>,
    pub poster_path: Option<PathBuf>,
    pub storyboard_sprite_path: Option<PathBuf>,
    pub storyboard_vtt_path: Option<PathBuf>,
    pub planned_profiles: Vec<AbrProfile>,
    pub target_fps: u32,
    #[serde(default)]
    pub target_fps_rational: Option<(u32, u32)>,
    pub include_audio: bool,
}

/// Per-rung specification for lossless concat stitching in [`ConcatChunksRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConcatRungSpec {
    pub profile_name: String,
    pub codec: Codec,
    pub width: u32,
    pub height: u32,
    pub bitrate_kbps: u32,
    pub audio_kbps: Option<u32>,
    pub fps: Option<u32>,
    /// Rational fractional FPS (`(num, den)`) if known.
    #[serde(default)]
    pub fps_rational: Option<(u32, u32)>,
    /// Chunk file paths relative to `ConcatChunksRequest::chunks_root_dir`, ordered by `chunk_index`.
    pub chunk_rel_paths: Vec<PathBuf>,
}

/// Input specification for Phase 3 (`stitch`) lossless concat across chunk rungs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConcatChunksRequest {
    pub video_id: String,
    pub chunks_root_dir: PathBuf,
    pub output_dir: PathBuf,
    pub include_audio: bool,
    pub rungs: Vec<ConcatRungSpec>,
}

/// Input specification for packaging transcoded tracks into CMAF HLS/DASH outputs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PackageRequest {
    pub video_id: String,
    pub tracks: Vec<EncodedTrack>,
    pub output_dir: PathBuf,
    pub manifest_mode: ManifestMode,
    pub packager: PackagerMode,
    #[serde(default)]
    pub packaging_layout: PackagingLayout,
    pub segment_duration_secs: u32,
    /// Reserved seam for future CPIX / Common Encryption packaging.
    pub encryption: Option<EncryptionSpec>,
}

/// Packaged CMAF manifests and rendition descriptors emitted by [`Packager::package`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackageArtifacts {
    pub output_dir: PathBuf,
    pub hls_master_rel_path: String,
    pub dash_manifest_rel_path: Option<String>,
    pub renditions: Vec<Rendition>,
    pub has_dash: bool,
}

/// Port for inspecting source media streams and geometry (e.g., via `ffprobe`).
#[async_trait]
pub trait MediaInspector: Send + Sync {
    async fn probe(&self, input_path: &Path) -> CoreResult<MediaProbe>;

    async fn probe_with_cancel(
        &self,
        input_path: &Path,
        _cancel: CancellationToken,
    ) -> CoreResult<MediaProbe> {
        self.probe(input_path).await
    }
}

/// Port for transcoding source media into an ABR ladder and poster thumbnail.
#[async_trait]
pub trait TranscodeEngine: Send + Sync {
    async fn transcode(
        &self,
        req: TranscodeRequest,
        progress: ProgressSink,
        cancel: CancellationToken,
    ) -> CoreResult<TranscodeArtifacts>;

    /// Splits a long source video into GOP-aligned video-only chunks plus optional audio/poster/storyboard.
    async fn split_source_chunks(
        &self,
        _req: SplitChunksRequest,
        _cancel: CancellationToken,
    ) -> CoreResult<SplitChunksArtifacts> {
        Err(CoreError::Media(
            "distributed chunk splitting is not implemented by this transcoder".into(),
        ))
    }

    /// Transcodes a single GOP chunk into video-only ABR rung tracks (`-an`, no poster/storyboard, no re-split).
    async fn transcode_chunk_video(
        &self,
        req: TranscodeRequest,
        progress: ProgressSink,
        cancel: CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        self.transcode(req, progress, cancel).await
    }

    /// Losslessly concatenates per-rung encoded chunk MP4 files (`-c copy`) for `stitch` phase.
    async fn concat_chunk_rungs(
        &self,
        _req: ConcatChunksRequest,
        _cancel: CancellationToken,
    ) -> CoreResult<Vec<EncodedTrack>> {
        Err(CoreError::Media(
            "distributed chunk concatenation is not implemented by this transcoder".into(),
        ))
    }
}

/// Port for packaging encoded tracks into CMAF HLS/DASH playlists and segments.
#[async_trait]
pub trait Packager: Send + Sync {
    async fn package(
        &self,
        req: PackageRequest,
        cancel: CancellationToken,
    ) -> CoreResult<PackageArtifacts>;
}

/// Pluggable key management / encryption key issuer wiring [`EncryptionSpec`] cleanly.
#[async_trait]
pub trait EncryptionKeyProvider: Send + Sync {
    async fn issue_key(&self, video_id: &str, mode: &str)
        -> CoreResult<Option<MediaEncryptionKey>>;
}

/// Port for querying available staging disk capacity before claiming worker transcode jobs.
pub trait StagingDiskProbe: Send + Sync {
    fn free_bytes(&self, path: &Path) -> CoreResult<u64>;
    fn total_bytes(&self, _path: &Path) -> CoreResult<u64> {
        Ok(0)
    }
}

/// Default OS [`StagingDiskProbe`] querying `statvfs` on Unix filesystems.
#[derive(Debug, Clone, Copy, Default)]
pub struct OsStagingDiskProbe;

impl StagingDiskProbe for OsStagingDiskProbe {
    fn free_bytes(&self, path: &Path) -> CoreResult<u64> {
        let probe_path = existing_ancestor(path).ok_or_else(|| {
            CoreError::Storage(format!(
                "staging directory '{}' has no existing filesystem ancestor",
                path.display()
            ))
        })?;
        #[cfg(unix)]
        {
            let stat = statvfs_for_path(probe_path)?;
            #[allow(clippy::unnecessary_cast)]
            let block_size = statvfs_block_size(stat.f_frsize as u64, stat.f_bsize as u64);
            #[allow(clippy::unnecessary_cast)]
            let avail_blocks = stat.f_bavail as u64;
            Ok(block_size.saturating_mul(avail_blocks))
        }
        #[cfg(not(unix))]
        {
            let _ = probe_path;
            Ok(u64::MAX)
        }
    }

    fn total_bytes(&self, path: &Path) -> CoreResult<u64> {
        let probe_path = existing_ancestor(path).ok_or_else(|| {
            CoreError::Storage(format!(
                "staging directory '{}' has no existing filesystem ancestor",
                path.display()
            ))
        })?;
        #[cfg(unix)]
        {
            let stat = statvfs_for_path(probe_path)?;
            #[allow(clippy::unnecessary_cast)]
            let block_size = statvfs_block_size(stat.f_frsize as u64, stat.f_bsize as u64);
            #[allow(clippy::unnecessary_cast)]
            let total_blocks = stat.f_blocks as u64;
            Ok(block_size.saturating_mul(total_blocks))
        }
        #[cfg(not(unix))]
        {
            let _ = probe_path;
            Ok(0)
        }
    }
}

pub(crate) fn statvfs_block_size(f_frsize: u64, f_bsize: u64) -> u64 {
    if f_frsize > 0 {
        f_frsize
    } else {
        f_bsize
    }
}

#[cfg(unix)]
fn statvfs_for_path(probe_path: &Path) -> CoreResult<libc::statvfs> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c_path = CString::new(probe_path.as_os_str().as_bytes()).map_err(|err| {
        CoreError::Validation(format!("staging path contains interior NUL byte: {err}"))
    })?;
    // SAFETY: `c_path` is a valid NUL-terminated CString pointing to an existing directory
    // ancestor, `stat` is a C POD struct zero-initialized on the stack, and return code
    // `rc == 0` is checked immediately before reading any fields.
    // nosemgrep: rust.lang.security.unsafe-usage.unsafe-usage
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    // nosemgrep: rust.lang.security.unsafe-usage.unsafe-usage
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        let err = std::io::Error::last_os_error();
        return Err(CoreError::Storage(format!(
            "statvfs failed on staging directory '{}': {err}",
            probe_path.display()
        )));
    }
    Ok(stat)
}

pub(crate) fn existing_ancestor(path: &Path) -> Option<&Path> {
    if path.as_os_str().is_empty() {
        return None;
    }
    let mut cur = path;
    while !cur.exists() {
        match cur.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => cur = parent,
            _ => return None,
        }
    }
    Some(cur)
}
