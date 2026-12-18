//! Core domain models, ABR presets, and video lifecycle state machine.

use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    is_aes128_encryption_mode, AbrPlayerPolicySpec, AuthIdpAttachmentSpec, CoreError, CoreResult,
    DispatchPolicySpec, EdgeDeliveryPolicySpec, EncryptionSpec, MediaDefaultsSpec,
    ObservabilitySpec, PackagerMode, RetentionPolicySpec, SecurityPolicySpec,
};

/// Generates a time-ordered UUID v7 string identifier for domain entities.
pub fn new_id() -> String {
    Uuid::now_v7().to_string()
}

/// Origin of a video asset's media stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceType {
    /// Video-on-demand file upload (tus v1.0.0 or direct PUT).
    #[default]
    VodUpload,
    /// Reserved for future live stream ingestion (RTMP / WHIP / SRT).
    LiveStream,
}

impl SourceType {
    /// Returns the canonical snake_case identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::VodUpload => "vod_upload",
            Self::LiveStream => "live_stream",
        }
    }
}

impl fmt::Display for SourceType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SourceType {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "vod_upload" => Ok(Self::VodUpload),
            "live_stream" => Ok(Self::LiveStream),
            other => Err(CoreError::Validation(format!(
                "unknown source_type '{other}'"
            ))),
        }
    }
}

/// Packaging manifest mode for playback delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManifestMode {
    /// Static VOD playlist with `#EXT-X-PLAYLIST-TYPE:VOD` and `#EXT-X-ENDLIST`.
    #[default]
    Vod,
    /// Reserved for future live sliding-window playlists.
    LiveSlidingWindow,
}

impl ManifestMode {
    /// Returns the canonical snake_case identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Vod => "vod",
            Self::LiveSlidingWindow => "live_sliding_window",
        }
    }
}

impl fmt::Display for ManifestMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ManifestMode {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "vod" => Ok(Self::Vod),
            "live_sliding_window" => Ok(Self::LiveSlidingWindow),
            other => Err(CoreError::Validation(format!(
                "unknown manifest_mode '{other}'"
            ))),
        }
    }
}

/// CMAF segment packaging layout on storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PackagingLayout {
    /// Separate `.m4s` segment files per segment (`init.mp4` + `seg_00001.m4s`).
    MultiSegment,
    /// Single fragmented MP4 per rendition addressed via `#EXT-X-BYTERANGE` / `SegmentBase`.
    #[default]
    #[serde(rename = "single_file", alias = "single_file_byte_range")]
    SingleFileByteRange,
}

impl PackagingLayout {
    /// Returns the canonical snake_case packaging layout identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::MultiSegment => "multi_segment",
            Self::SingleFileByteRange => "single_file",
        }
    }
}

impl fmt::Display for PackagingLayout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for PackagingLayout {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "multi_segment" => Ok(Self::MultiSegment),
            "single_file" | "single_file_byte_range" => Ok(Self::SingleFileByteRange),
            other => Err(CoreError::Validation(format!(
                "unknown packaging_layout '{other}'"
            ))),
        }
    }
}

/// Resolves the effective [`PackagingLayout`] for a given [`ManifestMode`].
///
/// Live sliding-window playlists always require [`PackagingLayout::MultiSegment`].
pub fn resolve_effective_packaging_layout(
    mode: ManifestMode,
    configured: PackagingLayout,
) -> PackagingLayout {
    match mode {
        ManifestMode::LiveSlidingWindow => PackagingLayout::MultiSegment,
        ManifestMode::Vod => configured,
    }
}

/// Lifecycle states of a [`VideoAsset`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VideoStatus {
    Uploading,
    Queued,
    Processing,
    Ready,
    Failed,
    Deleting,
    Deleted,
}

impl VideoStatus {
    /// Returns the canonical snake_case status name.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Uploading => "uploading",
            Self::Queued => "queued",
            Self::Processing => "processing",
            Self::Ready => "ready",
            Self::Failed => "failed",
            Self::Deleting => "deleting",
            Self::Deleted => "deleted",
        }
    }

    /// Validates whether transitioning from `self` to `next` is permitted.
    ///
    /// `Deleted` is strictly terminal so late workers cannot resurrect deleted videos,
    /// and `Ready` cannot regress to earlier upload or processing states.
    pub fn can_transition_to(&self, next: VideoStatus) -> bool {
        matches!(
            (self, next),
            (
                Self::Uploading,
                Self::Queued | Self::Failed | Self::Deleting | Self::Deleted
            ) | (
                Self::Queued,
                Self::Processing | Self::Failed | Self::Deleting | Self::Deleted
            ) | (
                Self::Processing,
                Self::Processing
                    | Self::Queued
                    | Self::Ready
                    | Self::Failed
                    | Self::Deleting
                    | Self::Deleted
            ) | (Self::Ready, Self::Deleting | Self::Deleted)
                | (
                    Self::Failed,
                    Self::Queued | Self::Processing | Self::Deleting | Self::Deleted,
                )
                | (Self::Deleting, Self::Deleted)
        )
    }

    /// Attempts a validated transition, returning [`CoreError::InvalidState`] if disallowed.
    pub fn transition_to(&self, next: VideoStatus) -> CoreResult<VideoStatus> {
        if self.can_transition_to(next) {
            Ok(next)
        } else {
            Err(CoreError::InvalidState {
                from: self.as_str().to_string(),
                to: next.as_str().to_string(),
            })
        }
    }
}

impl fmt::Display for VideoStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for VideoStatus {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "uploading" => Ok(Self::Uploading),
            "queued" => Ok(Self::Queued),
            "processing" => Ok(Self::Processing),
            "ready" => Ok(Self::Ready),
            "failed" => Ok(Self::Failed),
            "deleting" => Ok(Self::Deleting),
            "deleted" => Ok(Self::Deleted),
            other => Err(CoreError::Validation(format!(
                "unknown video status '{other}'"
            ))),
        }
    }
}

/// Supported video codecs. MVP encodes strictly with [`Codec::H264`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Codec {
    #[default]
    H264,
    /// Reserved for future AV1 encoding support.
    Av1,
}

impl Codec {
    /// Returns the canonical snake_case codec name.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::H264 => "h264",
            Self::Av1 => "av1",
        }
    }
}

impl fmt::Display for Codec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Codec {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "h264" => Ok(Self::H264),
            "av1" => Ok(Self::Av1),
            other => Err(CoreError::Validation(format!("unknown codec '{other}'"))),
        }
    }
}

/// Supported audio codecs. MVP encodes strictly with [`AudioCodec::Aac`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AudioCodec {
    #[default]
    Aac,
}

impl AudioCodec {
    /// Returns the canonical snake_case audio codec name.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Aac => "aac",
        }
    }
}

impl fmt::Display for AudioCodec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AudioCodec {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "aac" => Ok(Self::Aac),
            other => Err(CoreError::Validation(format!(
                "unknown audio_codec '{other}'"
            ))),
        }
    }
}

/// Target ABR encoding rung configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbrProfile {
    pub name: String,
    pub max_width: u32,
    pub max_height: u32,
    pub crf: u8,
    pub maxrate_kbps: u32,
    pub bufsize_kbps: u32,
    pub audio_kbps: u32,
    pub codec: Codec,
}

/// Returns the built-in H.264 ABR ladder presets (`360p`, `480p`, `720p`, `1080p`).
pub fn built_in_profiles() -> Vec<AbrProfile> {
    vec![
        AbrProfile {
            name: "360p".to_string(),
            max_width: 640,
            max_height: 360,
            crf: 24,
            maxrate_kbps: 800,
            bufsize_kbps: 1600,
            audio_kbps: 128,
            codec: Codec::H264,
        },
        AbrProfile {
            name: "480p".to_string(),
            max_width: 854,
            max_height: 480,
            crf: 23,
            maxrate_kbps: 1400,
            bufsize_kbps: 2800,
            audio_kbps: 128,
            codec: Codec::H264,
        },
        AbrProfile {
            name: "720p".to_string(),
            max_width: 1280,
            max_height: 720,
            crf: 22,
            maxrate_kbps: 2800,
            bufsize_kbps: 5600,
            audio_kbps: 128,
            codec: Codec::H264,
        },
        AbrProfile {
            name: "1080p".to_string(),
            max_width: 1920,
            max_height: 1080,
            crf: 21,
            maxrate_kbps: 5000,
            bufsize_kbps: 10000,
            audio_kbps: 128,
            codec: Codec::H264,
        },
        AbrProfile {
            name: "1440p".to_string(),
            max_width: 2560,
            max_height: 1440,
            crf: 20,
            maxrate_kbps: 9000,
            bufsize_kbps: 18000,
            audio_kbps: 128,
            codec: Codec::H264,
        },
        AbrProfile {
            name: "2160p".to_string(),
            max_width: 3840,
            max_height: 2160,
            crf: 19,
            maxrate_kbps: 18000,
            bufsize_kbps: 36000,
            audio_kbps: 128,
            codec: Codec::H264,
        },
    ]
}

/// Canonical metadata extracted from a source media file via `ffprobe`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MediaProbe {
    pub width: u32,
    pub height: u32,
    pub rotation_deg: i32,
    pub display_width: u32,
    pub display_height: u32,
    pub fps: f64,
    pub duration_secs: f64,
    pub has_audio: bool,
    pub video_codec: String,
    pub audio_codec: Option<String>,
    #[serde(default)]
    pub pix_fmt: Option<String>,
}

/// Top-level video asset record tracked through ingestion, transcoding, and delivery.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VideoAsset {
    pub id: String,
    pub tenant_id: Option<String>,
    pub title: Option<String>,
    pub original_filename: Option<String>,
    pub source_type: SourceType,
    pub manifest_mode: ManifestMode,
    pub status: VideoStatus,
    pub progress_pct: u8,
    #[serde(default)]
    pub stage_detail: Option<String>,
    pub source_key: Option<String>,
    pub hls_master_key: Option<String>,
    pub dash_manifest_key: Option<String>,
    pub poster_key: Option<String>,
    pub storyboard_key: Option<String>,
    pub has_dash: bool,
    pub duration_secs: Option<f64>,
    pub source_width: Option<u32>,
    pub source_height: Option<u32>,
    pub webhook_url: Option<String>,
    pub error_message: Option<String>,
    pub storage_location: String,
    #[serde(default)]
    pub encryption_mode: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl VideoAsset {
    /// Creates a new VOD upload [`VideoAsset`] in [`VideoStatus::Uploading`].
    pub fn new_vod(
        id: impl Into<String>,
        title: Option<String>,
        original_filename: Option<String>,
        webhook_url: Option<String>,
    ) -> Self {
        let now = Utc::now();
        Self {
            id: id.into(),
            tenant_id: None,
            title,
            original_filename,
            source_type: SourceType::VodUpload,
            manifest_mode: ManifestMode::Vod,
            status: VideoStatus::Uploading,
            progress_pct: 0,
            stage_detail: None,
            source_key: None,
            hls_master_key: None,
            dash_manifest_key: None,
            poster_key: None,
            storyboard_key: None,
            has_dash: false,
            duration_secs: None,
            source_width: None,
            source_height: None,
            webhook_url,
            error_message: None,
            storage_location: "local".to_string(),
            encryption_mode: None,
            created_at: now,
            updated_at: now,
        }
    }
}

/// Packaged ABR rendition belonging to a [`VideoAsset`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rendition {
    pub id: String,
    pub video_id: String,
    pub profile_name: String,
    pub codec: Codec,
    pub audio_codec: Option<AudioCodec>,
    pub width: u32,
    pub height: u32,
    pub bitrate_kbps: u32,
    pub audio_kbps: Option<u32>,
    pub playlist_key: String,
    pub size_bytes: Option<u64>,
    pub created_at: DateTime<Utc>,
}

/// Resumable (`tus` v1.0.0) or direct upload session tied to a [`VideoAsset`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadSession {
    pub id: String,
    pub video_id: String,
    pub target_key: String,
    pub storage_upload_id: Option<String>,
    pub total_bytes: u64,
    pub received_bytes: u64,
    pub completed: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Recorded staged part belonging to a resumable chunked upload session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadPartRecord {
    pub upload_id: String,
    pub part_number: u32,
    pub storage_key: String,
    pub offset_start: u64,
    pub size_bytes: u64,
}

/// Resumption, 48h archive retention, and multipart state attached to an [`UploadSession`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadResumptionMeta {
    pub upload_id: String,
    pub tenant_id: Option<String>,
    pub upload_fingerprint: Option<String>,
    pub upload_strategy: String,
    pub multipart_upload_id: Option<String>,
    pub last_activity_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

/// Durable deletion outbox job status processed asynchronously by `VideoDeletionSubService`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeletionJobStatus {
    #[default]
    Pending,
    Processing,
    Completed,
    Failed,
    DeadLetter,
}

impl DeletionJobStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Processing => "processing",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::DeadLetter => "dead_letter",
        }
    }
}

impl FromStr for DeletionJobStatus {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "pending" => Ok(Self::Pending),
            "processing" => Ok(Self::Processing),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "dead_letter" => Ok(Self::DeadLetter),
            other => Err(CoreError::Validation(format!(
                "unknown deletion job status '{other}'"
            ))),
        }
    }
}

/// Durable outbox entry for asynchronous batch video deletion and multipart abort cleanup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletionJobRecord {
    pub id: String,
    pub video_id: String,
    pub tenant_id: Option<String>,
    pub storage_location: String,
    pub upload_id: Option<String>,
    pub multipart_upload_id: Option<String>,
    pub status: DeletionJobStatus,
    pub attempts: u32,
    pub next_retry_at: DateTime<Utc>,
    pub last_error: Option<String>,
    pub reclaimed_bytes: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Distributed transcode DAG job kind (`full | split | chunk | stitch`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DistributedJobKind {
    #[default]
    Full,
    Split,
    Chunk,
    Stitch,
}

impl DistributedJobKind {
    /// Returns the canonical snake_case job kind string.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Split => "split",
            Self::Chunk => "chunk",
            Self::Stitch => "stitch",
        }
    }
}

impl fmt::Display for DistributedJobKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for DistributedJobKind {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "full" => Ok(Self::Full),
            "split" => Ok(Self::Split),
            "chunk" => Ok(Self::Chunk),
            "stitch" => Ok(Self::Stitch),
            other => Err(CoreError::Validation(format!(
                "unknown distributed job_kind '{other}'"
            ))),
        }
    }
}

/// Single transcoded video rung output produced by a distributed `'chunk'` worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkOutputTrack {
    pub profile_name: String,
    pub object_key: String,
    pub width: u32,
    pub height: u32,
    pub bitrate_kbps: u32,
    #[serde(default)]
    pub fps: Option<u32>,
    #[serde(default)]
    pub fps_rational: Option<(u32, u32)>,
}

/// Ordered output summary for one completed chunk carried into the `'stitch'` job manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedChunkOutputs {
    pub chunk_index: u32,
    pub tracks: Vec<ChunkOutputTrack>,
    #[serde(default)]
    pub stage_timings_ms: HashMap<String, u64>,
}

/// Metadata attached to distributed `split`, `chunk`, and `stitch` jobs (`jobs.chunk_meta_json`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DistributedChunkMeta {
    pub chunk_index: Option<u32>,
    pub total_chunks: Option<u32>,
    pub chunk_source_key: Option<String>,
    pub audio_key: Option<String>,
    pub poster_key: Option<String>,
    pub storyboard_sprite_key: Option<String>,
    pub storyboard_vtt_key: Option<String>,
    pub duration_secs: Option<f64>,
    pub source_width: Option<u32>,
    pub source_height: Option<u32>,
    pub target_fps: Option<u32>,
    #[serde(default)]
    pub target_fps_rational: Option<(u32, u32)>,
    pub include_audio: bool,
    pub profiles: Vec<AbrProfile>,
    pub chunk_output_keys: Vec<ChunkOutputTrack>,
    pub completed_chunks: Vec<CompletedChunkOutputs>,
    pub stage_timings_ms: HashMap<String, u64>,
}

/// Single child chunk job descriptor submitted during atomic `split -> chunk` fan-out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkFanoutItem {
    pub chunk_index: u32,
    pub chunk_source_key: String,
    pub chunk_meta_json: String,
}

/// Validates that `chunks` is non-empty and contains no duplicate `chunk_index` values.
pub fn validate_unique_chunk_fanout_indices(chunks: &[ChunkFanoutItem]) -> CoreResult<()> {
    if chunks.is_empty() {
        return Err(CoreError::Validation(
            "chunks fan-out list must not be empty".to_string(),
        ));
    }
    let mut seen = std::collections::HashSet::with_capacity(chunks.len());
    for chunk in chunks {
        if !seen.insert(chunk.chunk_index) {
            return Err(CoreError::Validation(format!(
                "duplicate chunk_index {} in fan-out batch",
                chunk.chunk_index
            )));
        }
    }
    Ok(())
}

/// Request payload sent by a `'split'` worker to atomically enqueue `N` `'chunk'` sub-jobs.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerChunkFanoutRequest {
    pub parent_meta: DistributedChunkMeta,
    pub chunks: Vec<ChunkFanoutItem>,
    pub worker_id: Option<String>,
    pub attempt: Option<i32>,
}

/// Request payload sent by a `'chunk'` worker on completing its assigned GOP chunk.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerChunkCompleteRequest {
    pub chunk_index: u32,
    pub tracks: Vec<ChunkOutputTrack>,
    pub stage_timings_ms: HashMap<String, u64>,
    pub worker_id: Option<String>,
    pub attempt: Option<i32>,
}

/// Durable background transcode job claimed with a timed worker lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TranscodeJob {
    pub id: String,
    pub video_id: String,
    pub source_key: String,
    pub attempts: u32,
    pub max_attempts: u32,
    pub claimed_by: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub next_run_at: DateTime<Utc>,
    pub last_error: Option<String>,
    #[serde(default)]
    pub parent_job_id: Option<String>,
    #[serde(default = "default_worker_job_kind")]
    pub job_kind: String,
    #[serde(default)]
    pub chunk_index: Option<u32>,
    #[serde(default)]
    pub chunk_meta_json: Option<String>,
    #[serde(default = "default_dispatch_generation")]
    pub dispatch_generation: u32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Keyset pagination cursor for listing [`VideoAsset`] records newest-first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoCursor {
    pub created_at: DateTime<Utc>,
    pub id: String,
}

/// Cached idempotent response entry persisted for `Idempotency-Key` deduplication.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdempotencyRecord {
    pub tenant_scope: String,
    pub idempotency_key: String,
    pub request_hash: String,
    pub response_status: u16,
    pub response_body: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

/// Delivery lifecycle status of a [`WebhookOutboxEntry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WebhookOutboxStatus {
    #[default]
    Pending,
    Delivered,
    DeadLetter,
}

impl WebhookOutboxStatus {
    /// Returns the canonical snake_case status identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Delivered => "delivered",
            Self::DeadLetter => "dead_letter",
        }
    }
}

impl fmt::Display for WebhookOutboxStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for WebhookOutboxStatus {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "pending" => Ok(Self::Pending),
            "delivered" => Ok(Self::Delivered),
            "dead_letter" => Ok(Self::DeadLetter),
            other => Err(CoreError::Validation(format!(
                "unknown webhook_outbox status '{other}'"
            ))),
        }
    }
}

/// Transactional outbox record for crash-safe webhook notification delivery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookOutboxEntry {
    pub id: String,
    pub video_id: String,
    pub event_type: String,
    pub target_url: String,
    pub payload_json: String,
    pub status: WebhookOutboxStatus,
    pub attempts: u32,
    pub max_attempts: u32,
    pub next_attempt_at: DateTime<Utc>,
    #[serde(default)]
    pub lease_token: Option<String>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Immutable security/control-plane audit event persisted for sensitive mutations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEvent {
    pub id: String,
    pub occurred_at: DateTime<Utc>,
    pub actor_subject: Option<String>,
    pub actor_role: String,
    pub tenant_id: Option<String>,
    pub action: String,
    pub target_type: String,
    pub target_id: Option<String>,
    pub outcome: String,
    pub source_ip: Option<String>,
    pub metadata_json: Option<String>,
}

/// Persistent DB-backed storage profile record (`storage_profiles`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageProfileRecord {
    pub id: String,
    pub tenant_id: Option<String>,
    pub provider: String,
    pub config_json: String,
    pub encrypted_secrets_json: Option<String>,
    pub is_default_upload: bool,
    pub enabled: bool,
    pub version: i64,
    pub last_verified_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl fmt::Debug for StorageProfileRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageProfileRecord")
            .field("id", &self.id)
            .field("tenant_id", &self.tenant_id)
            .field("provider", &self.provider)
            .field("is_default_upload", &self.is_default_upload)
            .field("enabled", &self.enabled)
            .field("version", &self.version)
            .field(
                "has_encrypted_secrets",
                &self.encrypted_secrets_json.is_some(),
            )
            .finish()
    }
}

/// Non-secret storage profile summary returned by `/v1/storage/profiles`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageProfileSummary {
    pub id: String,
    pub tenant_id: Option<String>,
    pub provider: String,
    pub bucket: Option<String>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub public_base_url: Option<String>,
    #[serde(default)]
    pub upload_mode: Option<String>,
    #[serde(default)]
    pub edge_delivery: Option<String>,
    #[serde(default)]
    pub signed_url_ttl_secs: Option<u64>,
    pub delete_raw_after_ready: bool,
    pub access_key_id_masked: Option<String>,
    pub is_default_upload: bool,
    pub enabled: bool,
    pub version: i64,
    pub last_verified_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Control-plane input payload for creating or updating a named storage profile.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageProfileInput {
    pub id: String,
    pub tenant_id: Option<String>,
    pub provider: String,
    pub account_id: Option<String>,
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub public_base_url: Option<String>,
    #[serde(default)]
    pub upload_mode: Option<String>,
    #[serde(default)]
    pub edge_delivery: Option<String>,
    #[serde(default)]
    pub signed_url_ttl_secs: Option<u64>,
    #[serde(default)]
    pub delete_raw_after_ready: bool,
    #[serde(default)]
    pub is_default_upload: bool,
    #[serde(default = "default_true_profile")]
    pub enabled: bool,
}

impl Default for StorageProfileInput {
    fn default() -> Self {
        Self {
            id: String::new(),
            tenant_id: None,
            provider: "r2".to_string(),
            account_id: None,
            endpoint: String::new(),
            bucket: String::new(),
            region: String::new(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            public_base_url: None,
            upload_mode: None,
            edge_delivery: None,
            signed_url_ttl_secs: None,
            delete_raw_after_ready: false,
            is_default_upload: false,
            enabled: true,
        }
    }
}

fn default_true_profile() -> bool {
    true
}

impl fmt::Debug for StorageProfileInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageProfileInput")
            .field("id", &self.id)
            .field("tenant_id", &self.tenant_id)
            .field("provider", &self.provider)
            .field("bucket", &self.bucket)
            .field("endpoint", &self.endpoint)
            .field("secret_access_key", &"[redacted]")
            .finish()
    }
}

/// Non-secret patch payload for updating an existing storage profile's metadata and flags
/// without requiring or overwriting its stored encrypted credentials.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageProfileSettingsPatch {
    pub provider: Option<String>,
    pub account_id: Option<String>,
    pub endpoint: Option<String>,
    pub bucket: Option<String>,
    pub region: Option<String>,
    pub public_base_url: Option<String>,
    pub upload_mode: Option<String>,
    pub edge_delivery: Option<String>,
    pub signed_url_ttl_secs: Option<u64>,
    pub delete_raw_after_ready: Option<bool>,
    pub is_default_upload: Option<bool>,
    pub enabled: Option<bool>,
}

/// Persisted declarative platform deployment manifest revision (`deployment_manifests`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeploymentManifestRecord {
    pub version: i64,
    pub checksum_sha256: String,
    pub manifest_yaml: String,
    pub applied_by: Option<String>,
    pub applied_at: DateTime<Utc>,
    pub status: String,
}

/// Dry-run preflight report returned by `POST /v1/admin/manifest/dry-run`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestDryRunReport {
    pub valid: bool,
    pub checksum_sha256: String,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
    pub redacted_yaml: String,
    pub diff_summary: Vec<String>,
}

fn default_dispatch_generation() -> u32 {
    1
}

/// Request dispatched to a pluggable [`crate::ComputeExecutor`] (K8s Job, ECS RunTask, webhook, or local).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeDispatchRequest {
    pub job_id: String,
    pub video_id: String,
    pub storage_location: String,
    pub tenant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_generation: Option<u32>,
}

/// Execution handle / receipt returned by a [`crate::ComputeExecutor`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeDispatchReceipt {
    pub executor: String,
    pub execution_ref: String,
}

/// Scoped short-lived claims encoded inside a `job_token` for stateless/remote workers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedJobClaims {
    pub job_id: String,
    pub video_id: String,
    pub tenant_id: Option<String>,
    pub exp_unix: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch_generation: Option<u32>,
}

/// Stateless signed execution envelope sent to HTTP/serverless compute workers.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedExecutionEnvelope {
    pub dispatch: ComputeDispatchRequest,
    pub envelope_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_callback_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_callback_url: Option<String>,
}

impl std::fmt::Debug for SignedExecutionEnvelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SignedExecutionEnvelope")
            .field("dispatch", &self.dispatch)
            .field("envelope_mode", &self.envelope_mode)
            .field("job_token", &self.job_token.as_ref().map(|_| "[redacted]"))
            .field("progress_callback_url", &self.progress_callback_url)
            .field("completion_callback_url", &self.completion_callback_url)
            .finish()
    }
}

/// Mints a constant-time-verifiable HMAC-SHA256 `job_token` for remote/serverless workers.
pub fn mint_job_token(secret: &str, claims: &SignedJobClaims) -> CoreResult<String> {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine as _;
    use hmac::{Hmac, Mac};
    use sha2::Sha256;

    let trimmed = secret.trim();
    if trimmed.len() < crate::MIN_HMAC_SECRET_BYTES {
        return Err(CoreError::Validation(format!(
            "job_token signing secret must be at least {} bytes",
            crate::MIN_HMAC_SECRET_BYTES
        )));
    }
    let payload_bytes = serde_json::to_vec(claims)
        .map_err(|err| CoreError::External(format!("failed serializing job claims: {err}")))?;
    let payload_b64 = URL_SAFE_NO_PAD.encode(payload_bytes);
    let mut mac = Hmac::<Sha256>::new_from_slice(trimmed.as_bytes())
        .map_err(|err| CoreError::External(format!("invalid HMAC secret: {err}")))?;
    mac.update(payload_b64.as_bytes());
    let sig_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    Ok(format!("{payload_b64}.{sig_b64}"))
}

/// Mints a lease-bound HMAC-SHA256 `job_token` carrying `worker_id` and `attempt` fencing claims.
pub fn mint_job_token_with_lease(
    secret: &str,
    job_id: impl Into<String>,
    video_id: impl Into<String>,
    tenant_id: Option<String>,
    exp_unix: i64,
    worker_id: impl Into<String>,
    attempt: i32,
) -> CoreResult<String> {
    mint_job_token_with_generation(
        secret,
        job_id,
        video_id,
        tenant_id,
        exp_unix,
        worker_id,
        attempt,
        None,
    )
}

/// Mints a lease-bound HMAC-SHA256 `job_token` carrying `worker_id`, `attempt`, and monotonic `dispatch_generation`.
#[allow(clippy::too_many_arguments)]
pub fn mint_job_token_with_generation(
    secret: &str,
    job_id: impl Into<String>,
    video_id: impl Into<String>,
    tenant_id: Option<String>,
    exp_unix: i64,
    worker_id: impl Into<String>,
    attempt: i32,
    dispatch_generation: Option<u32>,
) -> CoreResult<String> {
    mint_job_token(
        secret,
        &SignedJobClaims {
            job_id: job_id.into(),
            video_id: video_id.into(),
            tenant_id,
            exp_unix,
            worker_id: Some(worker_id.into()),
            attempt: Some(attempt),
            dispatch_generation,
        },
    )
}

/// Verifies an HMAC-SHA256 `job_token`, enforcing constant-time signature comparison,
/// `expected_job_id` match, and expiration against `now_unix`.
pub fn verify_job_token(
    secret: &str,
    token: &str,
    expected_job_id: &str,
    now_unix: i64,
) -> CoreResult<SignedJobClaims> {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine as _;
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    use subtle::ConstantTimeEq;

    let trimmed = secret.trim();
    if trimmed.len() < crate::MIN_HMAC_SECRET_BYTES {
        return Err(CoreError::Unauthorized(format!(
            "job token verifier secret must be at least {} bytes",
            crate::MIN_HMAC_SECRET_BYTES
        )));
    }
    let Some((payload_b64, sig_b64)) = token.trim().split_once('.') else {
        return Err(CoreError::Unauthorized("malformed job token".into()));
    };
    let provided_sig = URL_SAFE_NO_PAD
        .decode(sig_b64.as_bytes())
        .map_err(|_| CoreError::Unauthorized("malformed job token signature".into()))?;
    let mut mac = Hmac::<Sha256>::new_from_slice(trimmed.as_bytes())
        .map_err(|err| CoreError::External(format!("invalid HMAC secret: {err}")))?;
    mac.update(payload_b64.as_bytes());
    let expected_sig = mac.finalize().into_bytes();
    if provided_sig.len() != expected_sig.len()
        || !bool::from(provided_sig.as_slice().ct_eq(expected_sig.as_slice()))
    {
        return Err(CoreError::Unauthorized(
            "invalid job token signature".into(),
        ));
    }
    let payload_bytes = URL_SAFE_NO_PAD
        .decode(payload_b64.as_bytes())
        .map_err(|_| CoreError::Unauthorized("malformed job token payload".into()))?;
    let claims: SignedJobClaims = serde_json::from_slice(&payload_bytes)
        .map_err(|_| CoreError::Unauthorized("invalid job token claims".into()))?;
    if claims.job_id != expected_job_id {
        return Err(CoreError::Forbidden(
            "job token is not scoped to requested job_id".into(),
        ));
    }
    if claims.exp_unix <= now_unix {
        return Err(CoreError::Unauthorized("job token has expired".into()));
    }
    Ok(claims)
}

/// Issued media encryption key returned by [`crate::EncryptionKeyProvider`].
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaEncryptionKey {
    pub scheme: String,
    pub key_id: String,
    pub key_hex: String,
    pub iv_hex: Option<String>,
    pub key_uri: String,
}

impl fmt::Debug for MediaEncryptionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MediaEncryptionKey")
            .field("scheme", &self.scheme)
            .field("key_id", &self.key_id)
            .field("key_hex", &"[redacted]")
            .field("key_uri", &self.key_uri)
            .finish()
    }
}

/// Hot-reloadable control-plane runtime policy persisted in `runtime_policies`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RuntimePolicySnapshot {
    pub media: MediaDefaultsSpec,
    pub auth: AuthIdpAttachmentSpec,
    pub dispatch: DispatchPolicySpec,
    pub retention: RetentionPolicySpec,
    pub abr_player: AbrPlayerPolicySpec,
    pub security: SecurityPolicySpec,
    pub observability: ObservabilitySpec,
    #[serde(default)]
    pub edge_delivery: EdgeDeliveryPolicySpec,
    pub version: i64,
    pub updated_at: DateTime<Utc>,
}

impl Default for RuntimePolicySnapshot {
    fn default() -> Self {
        Self {
            media: MediaDefaultsSpec::default(),
            auth: AuthIdpAttachmentSpec::default(),
            dispatch: DispatchPolicySpec::default(),
            retention: RetentionPolicySpec::default(),
            abr_player: AbrPlayerPolicySpec::default(),
            security: SecurityPolicySpec::default(),
            observability: ObservabilitySpec::default(),
            edge_delivery: EdgeDeliveryPolicySpec::default(),
            version: 0,
            updated_at: DateTime::UNIX_EPOCH,
        }
    }
}

impl RuntimePolicySnapshot {
    /// Derives an initial [`RuntimePolicySnapshot`] from static startup configuration.
    pub fn from_config(cfg: &crate::AppConfig) -> Self {
        Self {
            media: MediaDefaultsSpec {
                profiles: cfg.transcoder.profiles.clone(),
                remux_if_compatible: cfg.transcoder.remux_if_compatible,
                encryption_mode: cfg.transcoder.encryption_mode.clone(),
                encode_preset: cfg.transcoder.encode_preset.clone(),
                ffmpeg_threads: cfg.transcoder.ffmpeg_threads,
                max_fps: cfg.transcoder.max_fps,
                segment_duration_secs: cfg.transcoder.segment_duration_secs,
                gop_size: cfg
                    .transcoder
                    .keyframe_interval_secs
                    .saturating_mul(24)
                    .max(24),
                distributed_chunking: cfg.transcoder.distributed_chunking,
                distributed_split_min_secs: cfg.transcoder.distributed_split_min_secs,
            },
            auth: AuthIdpAttachmentSpec {
                mode: cfg.auth.mode.as_str().to_string(),
                issuer: cfg.auth.jwt_issuer.clone(),
                jwks_uri: cfg.auth.oidc_jwks_uri.clone(),
                audience: cfg.auth.jwt_audience.clone(),
                tenant_claim: cfg.auth.oidc_tenant_claim.clone(),
            },
            dispatch: DispatchPolicySpec {
                topology: cfg.server.mode.as_str().to_string(),
                worker_executor: "embedded".to_string(),
                accel: cfg.transcoder.accel.as_str().to_string(),
                max_concurrent_jobs: cfg.transcoder.max_concurrent_jobs,
                min_free_staging_gb: cfg.transcoder.min_free_staging_bytes / (1024 * 1024 * 1024),
                ..Default::default()
            },
            retention: RetentionPolicySpec {
                upload_retention_secs: cfg.server.upload_expiry_secs,
                enable_upload_resumption: cfg.server.enable_upload_resumption,
                ..Default::default()
            },
            abr_player: AbrPlayerPolicySpec::default(),
            security: SecurityPolicySpec {
                embed_frame_ancestors: cfg.security.embed_frame_ancestors.clone(),
                enable_hsts: cfg.security.enable_hsts,
                csp_extra_media_origins: cfg.security.csp_extra_media_origins.clone(),
            },
            observability: ObservabilitySpec::default(),
            edge_delivery: EdgeDeliveryPolicySpec {
                edge_signing_mode: Some(cfg.storage.edge_signing_mode.as_str().to_string()),
                signed_url_ttl_secs: cfg.storage.signed_url_ttl_secs,
                cloudfront_prefix_bucket_secs: 60,
                redirect_segments_to_public_url: Some(cfg.storage.redirect_segments_to_public_url),
            },
            version: 0,
            updated_at: DateTime::UNIX_EPOCH,
        }
    }

    /// Returns a copy with any URL userinfo credentials scrubbed.
    pub fn redacted(&self) -> Self {
        Self {
            media: self.media.clone(),
            auth: self.auth.clone(),
            dispatch: self.dispatch.redacted(),
            retention: self.retention.clone(),
            abr_player: self.abr_player.clone(),
            security: self.security.clone(),
            observability: self.observability.clone(),
            edge_delivery: self.edge_delivery.clone(),
            version: self.version,
            updated_at: self.updated_at,
        }
    }
}

/// Aggregated queue depth, lease activity, and oldest queued age for `/v1/admin/overview`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobQueueSummary {
    pub queued: u64,
    pub running: u64,
    pub failed: u64,
    pub completed: u64,
    pub cancelled: u64,
    pub active_leases: u64,
    pub oldest_queued_age_secs: Option<u64>,
}

/// Aggregated incomplete and expired upload backlog summary for `/v1/admin/overview`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadBacklogSummary {
    pub active_sessions: u64,
    pub expired_uncleaned: u64,
}

/// Aggregated non-deleted video library status counts for `/v1/admin/overview`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VideoLibrarySummary {
    pub total: u64,
    pub ready: u64,
    pub processing: u64,
    pub failed: u64,
}

/// Actionable storage, egress, or capacity optimization hint surfaced on `/v1/admin/overview`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CostOptimizationHint {
    pub code: String,
    pub severity: String,
    pub profile_id: Option<String>,
    pub message: String,
    pub recommendation: String,
}

/// Bounded control-plane telemetry snapshot returned by `GET /v1/admin/overview`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminOverviewSnapshot {
    pub generated_at: DateTime<Utc>,
    pub server_mode: String,
    pub database_backend: String,
    pub active_default_storage: String,
    pub queue: JobQueueSummary,
    pub uploads: UploadBacklogSummary,
    pub videos: VideoLibrarySummary,
    pub staging_pressure_active: bool,
    pub cost_hints: Vec<CostOptimizationHint>,
    pub runtime_policy_version: Option<i64>,
    #[serde(default)]
    pub zombie_leases: u64,
    #[serde(default)]
    pub online_workers: u64,
    #[serde(default)]
    pub deletion_pending: u64,
    #[serde(default)]
    pub deletion_dead_letter: u64,
    #[serde(default)]
    pub outbox_pending: u64,
    #[serde(default)]
    pub outbox_failed: u64,
}

/// Summary DTO describing a transcode job joined with parent video progress for `/v1/admin/jobs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminJobRecord {
    pub job_id: String,
    pub video_id: String,
    pub status: String,
    pub attempt: u32,
    pub max_attempts: u32,
    pub claimed_by: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub stage_detail: Option<String>,
    pub progress_pct: u8,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default)]
    pub is_lease_expired: bool,
    #[serde(default = "default_worker_job_kind")]
    pub job_kind: String,
    #[serde(default)]
    pub parent_job_id: Option<String>,
    #[serde(default)]
    pub chunk_index: Option<u32>,
    #[serde(default = "default_dispatch_generation")]
    pub dispatch_generation: u32,
}

/// Live upload session visibility record returned by `GET /v1/admin/uploads`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminUploadRecord {
    pub upload_id: String,
    pub video_id: String,
    pub title: Option<String>,
    pub original_filename: Option<String>,
    pub tenant_id: Option<String>,
    pub storage_location: String,
    pub upload_strategy: String,
    pub multipart_upload_id: Option<String>,
    pub received_bytes: u64,
    pub total_bytes: u64,
    pub parts_completed: u32,
    pub progress_pct: u8,
    #[serde(default)]
    pub completed: bool,
    pub is_stalled: bool,
    pub is_expired: bool,
    pub last_activity_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Complete video operational record returned by `GET /v1/admin/videos`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AdminVideoRecord {
    pub id: String,
    pub title: String,
    pub original_filename: Option<String>,
    pub tenant_id: Option<String>,
    pub status: String,
    pub progress_pct: u8,
    pub stage_detail: Option<String>,
    pub storage_location: String,
    pub encryption_mode: Option<String>,
    pub duration_secs: Option<f64>,
    pub source_width: Option<u32>,
    pub source_height: Option<u32>,
    pub has_dash: bool,
    pub error_message: Option<String>,
    pub stage_timings_json: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Live worker node heartbeat snapshot returned by `GET /v1/admin/workers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminWorkerRecord {
    pub worker_id: String,
    pub hostname: String,
    pub server_mode: String,
    pub executor_kind: String,
    pub accel: String,
    pub active_jobs: u32,
    pub max_concurrent_jobs: u32,
    pub free_staging_bytes: u64,
    pub total_staging_bytes: u64,
    pub last_heartbeat_at: DateTime<Utc>,
    pub started_at: DateTime<Utc>,
    #[serde(default)]
    pub is_stale: bool,
}

/// Persistent cross-node execution / error log entry (`execution_logs` table).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionLogEntry {
    pub id: String,
    pub occurred_at: DateTime<Utc>,
    pub level: String,
    pub component: String,
    pub target: String,
    pub video_id: Option<String>,
    pub job_id: Option<String>,
    pub upload_id: Option<String>,
    pub worker_id: Option<String>,
    pub stage: Option<String>,
    pub message: String,
    pub details_json: Option<String>,
}

/// Filter parameters for querying persisted `execution_logs`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecutionLogFilter {
    pub video_id: Option<String>,
    pub job_id: Option<String>,
    pub upload_id: Option<String>,
    pub worker_id: Option<String>,
    pub level: Option<String>,
    pub limit: u32,
}

/// Outcome of sweeping expired job leases (`reclaim_or_deadletter_expired_leases`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExpiredLeaseSweepReport {
    /// `(job_id, video_id)` reset from expired `leased` -> `pending` for re-claim/dispatch.
    pub requeued: Vec<(String, String)>,
    /// `(job_id, video_id, reason)` transitioned to `dead` because `attempts >= max_attempts`.
    pub dead_lettered: Vec<(String, String, String)>,
    /// Monotonic dispatch generation indexed by `job_id` for reclaimed jobs.
    pub requeued_generations: HashMap<String, u32>,
}

/// Diagnostic report returned by `POST /v1/storage/profiles/{id}/verify-playback`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaybackProbeReport {
    pub ok: bool,
    pub profile_id: String,
    pub delivery_mode: String,
    pub presign_ok: bool,
    pub options_status: Option<u16>,
    pub range_status: Option<u16>,
    pub cors_allow_origin: Option<String>,
    pub cors_expose_headers: Option<String>,
    pub remediation: Option<String>,
    pub suggested_cors_json: Option<serde_json::Value>,
}

/// Persisted dynamic API key record (`api_keys` table). Never stores or serializes raw secrets.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    pub id: String,
    pub name: String,
    pub key_prefix: String,
    #[serde(skip_serializing, default)]
    pub key_hash_hex: String,
    pub roles: Vec<String>,
    pub tenant_id: Option<String>,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub last_used_at: Option<DateTime<Utc>>,
}

impl std::fmt::Debug for ApiKeyRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiKeyRecord")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("key_prefix", &self.key_prefix)
            .field("key_hash_hex", &"[redacted]")
            .field("roles", &self.roles)
            .field("tenant_id", &self.tenant_id)
            .field("created_by", &self.created_by)
            .field("created_at", &self.created_at)
            .field("expires_at", &self.expires_at)
            .field("revoked_at", &self.revoked_at)
            .field("last_used_at", &self.last_used_at)
            .finish()
    }
}

impl ApiKeyRecord {
    /// Returns `true` when the key has not been revoked and is not expired at `now`.
    pub fn is_active_at(&self, now: DateTime<Utc>) -> bool {
        if self.revoked_at.is_some() {
            return false;
        }
        match self.expires_at {
            Some(exp) => exp > now,
            None => true,
        }
    }
}

/// Sensitive auth/signing secrets encrypted at rest in `auth_policy_state.encrypted_secrets_json`.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthPolicySecrets {
    pub jwt_hs256_secret: Option<String>,
    pub playback_signing_secret: Option<String>,
}

impl fmt::Debug for AuthPolicySecrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthPolicySecrets")
            .field(
                "jwt_hs256_secret",
                &self.jwt_hs256_secret.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "playback_signing_secret",
                &self.playback_signing_secret.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

/// Persisted runtime access-control and playback-security policy (`auth_policy_state` table).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthPolicyState {
    pub version: i64,
    pub mode: String,
    pub allow_public_streams: bool,
    pub playback_token_ttl_secs: u64,
    pub jwt_issuer: Option<String>,
    pub jwt_audience: Option<String>,
    pub oidc_jwks_uri: Option<String>,
    pub oidc_tenant_claim: Option<String>,
    #[serde(skip_serializing)]
    pub encrypted_secrets_json: Option<String>,
    pub updated_at: DateTime<Utc>,
}

impl Default for AuthPolicyState {
    fn default() -> Self {
        Self {
            version: 0,
            mode: "disabled".to_string(),
            allow_public_streams: true,
            playback_token_ttl_secs: 3600,
            jwt_issuer: None,
            jwt_audience: None,
            oidc_jwks_uri: None,
            oidc_tenant_claim: Some("tenant_id".to_string()),
            encrypted_secrets_json: None,
            updated_at: DateTime::UNIX_EPOCH,
        }
    }
}

impl fmt::Debug for AuthPolicyState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthPolicyState")
            .field("version", &self.version)
            .field("mode", &self.mode)
            .field("allow_public_streams", &self.allow_public_streams)
            .field("playback_token_ttl_secs", &self.playback_token_ttl_secs)
            .field(
                "has_encrypted_secrets",
                &self.encrypted_secrets_json.is_some(),
            )
            .field("updated_at", &self.updated_at)
            .finish()
    }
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
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MediaCapabilities {
    pub ffmpeg_available: bool,
    pub ffprobe_available: bool,
    pub shaka_available: bool,
    pub encoder: DetectedEncoder,
    #[serde(default)]
    pub supports_hw_scale: bool,
}

/// Worker node capabilities and staging capacity sent when claiming jobs via the Worker Control API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerCapabilities {
    pub worker_id: String,
    pub hostname: String,
    pub worker_mode: String,
    pub executor_kind: String,
    pub accel: String,
    pub max_concurrent_jobs: u32,
    pub free_staging_bytes: u64,
    pub total_staging_bytes: u64,
    pub supports_ffmpeg: bool,
    pub supports_shaka: bool,
    pub encoder: String,
}

impl Default for WorkerCapabilities {
    fn default() -> Self {
        Self {
            worker_id: "worker-default".to_string(),
            hostname: "local".to_string(),
            worker_mode: "worker".to_string(),
            executor_kind: "embedded".to_string(),
            accel: "auto".to_string(),
            max_concurrent_jobs: 1,
            free_staging_bytes: 0,
            total_staging_bytes: 0,
            supports_ffmpeg: true,
            supports_shaka: false,
            encoder: DetectedEncoder::Libx264.as_str().to_string(),
        }
    }
}

/// Per-job derived media encryption material issued by the Control Plane.
///
/// Never exposes `STREAM_MASTER_KEY`; carries only the derived 16-byte key scoped to one asset.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerEncryptionSpec {
    #[serde(default)]
    pub mode: String,
    #[serde(default)]
    pub key_b64: Option<String>,
    #[serde(default)]
    pub key_hex: Option<String>,
    #[serde(default)]
    pub iv_hex: Option<String>,
    #[serde(default)]
    pub key_uri: Option<String>,
    #[serde(default)]
    pub key_id: Option<String>,
}

impl Drop for WorkerEncryptionSpec {
    fn drop(&mut self) {
        use zeroize::Zeroize;
        self.key_b64.zeroize();
        self.key_hex.zeroize();
        self.iv_hex.zeroize();
    }
}

impl fmt::Debug for WorkerEncryptionSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerEncryptionSpec")
            .field("mode", &self.mode)
            .field("key_b64", &self.key_b64.as_ref().map(|_| "[redacted]"))
            .field("key_hex", &self.key_hex.as_ref().map(|_| "[redacted]"))
            .field("iv_hex", &self.iv_hex)
            .field("key_uri", &self.key_uri)
            .field("key_id", &self.key_id)
            .finish()
    }
}

impl WorkerEncryptionSpec {
    /// Builds a [`WorkerEncryptionSpec`] from a Control Plane [`MediaEncryptionKey`].
    pub fn from_media_key(mode: &str, key: &MediaEncryptionKey) -> Self {
        use base64::engine::general_purpose::STANDARD;
        use base64::Engine as _;

        let key_b64 = hex::decode(key.key_hex.trim())
            .ok()
            .map(|bytes| STANDARD.encode(bytes));
        Self {
            mode: if mode.trim().is_empty() {
                "aes128".to_string()
            } else {
                mode.trim().to_string()
            },
            key_b64,
            key_hex: Some(key.key_hex.clone()),
            iv_hex: key.iv_hex.clone(),
            key_uri: Some(key.key_uri.clone()),
            key_id: Some(key.key_id.clone()),
        }
    }

    /// Converts this wire specification into a packager [`EncryptionSpec`], returning `Ok(None)`
    /// when encryption is disabled (`"none"`).
    pub fn to_encryption_spec(&self) -> CoreResult<Option<EncryptionSpec>> {
        use base64::engine::general_purpose::STANDARD;
        use base64::Engine as _;

        let trimmed = self.mode.trim();
        if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
            return Ok(None);
        }
        if !is_aes128_encryption_mode(trimmed) {
            return Err(CoreError::Validation(format!(
                "unsupported worker encryption mode '{}'",
                self.mode
            )));
        }

        let resolved_hex = if let Some(ref raw_hex) = self
            .key_hex
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let bytes = hex::decode(raw_hex).map_err(|err| {
                CoreError::Validation(format!("invalid encryption key_hex: {err}"))
            })?;
            if bytes.len() != 16 {
                return Err(CoreError::Validation(format!(
                    "aes128 key_hex must decode to 16 bytes (got {})",
                    bytes.len()
                )));
            }
            hex::encode(bytes)
        } else if let Some(ref raw_b64) = self
            .key_b64
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let bytes = STANDARD.decode(raw_b64).map_err(|err| {
                CoreError::Validation(format!("invalid encryption key_b64: {err}"))
            })?;
            if bytes.len() != 16 {
                return Err(CoreError::Validation(format!(
                    "aes128 key_b64 must decode to 16 bytes (got {})",
                    bytes.len()
                )));
            }
            hex::encode(bytes)
        } else {
            return Err(CoreError::Validation(
                "runtime policy requires aes128 encryption, but worker has no EncryptionKeyProvider configured (configure STREAM_MASTER_KEY)".into(),
            ));
        };

        let key_uri = self
            .key_uri
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                CoreError::Validation("aes128 encryption requires non-empty key_uri".into())
            })?
            .to_string();

        Ok(Some(EncryptionSpec {
            scheme: "aes-128".to_string(),
            key_id: self.key_id.clone(),
            license_url: Some(key_uri),
            key_hex: Some(resolved_hex),
            iv_hex: self.iv_hex.clone(),
        }))
    }
}

fn default_distributed_split_min_secs() -> u64 {
    300
}

/// Transcoding and packaging configuration resolved by the Control Plane for a single job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerTranscodeOptions {
    pub profiles: Vec<AbrProfile>,
    pub remux_if_compatible: bool,
    pub encode_preset: String,
    pub ffmpeg_threads: usize,
    #[serde(default)]
    pub max_fps: Option<u32>,
    pub segment_duration_secs: u32,
    pub gop_size: u32,
    pub keyframe_interval_secs: u32,
    pub packaging_layout: PackagingLayout,
    pub manifest_mode: ManifestMode,
    pub packager: PackagerMode,
    pub chunk_split_min_duration_secs: u32,
    pub chunk_segment_secs: u32,
    pub chunk_max_parallel: usize,
    #[serde(default)]
    pub distributed_chunking: bool,
    #[serde(default = "default_distributed_split_min_secs")]
    pub distributed_split_min_secs: u64,
    pub probe_timeout_secs: u64,
    pub transcode_timeout_secs: u64,
}

impl Default for WorkerTranscodeOptions {
    fn default() -> Self {
        Self {
            profiles: built_in_profiles()
                .into_iter()
                .filter(|p| matches!(p.name.as_str(), "360p" | "480p" | "720p" | "1080p"))
                .collect(),
            remux_if_compatible: false,
            encode_preset: "veryfast".to_string(),
            ffmpeg_threads: 0,
            max_fps: None,
            segment_duration_secs: 2,
            gop_size: 48,
            keyframe_interval_secs: 2,
            packaging_layout: PackagingLayout::default(),
            manifest_mode: ManifestMode::Vod,
            packager: PackagerMode::Auto,
            chunk_split_min_duration_secs: 0,
            chunk_segment_secs: 20,
            chunk_max_parallel: 2,
            distributed_chunking: false,
            distributed_split_min_secs: default_distributed_split_min_secs(),
            probe_timeout_secs: 60,
            transcode_timeout_secs: 7200,
        }
    }
}

/// Optional Control Plane callback URLs supplied inside a claimed [`WorkerJobManifest`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerCallbackUrls {
    pub heartbeat_url: Option<String>,
    pub presign_uploads_url: Option<String>,
    pub presign_downloads_url: Option<String>,
    pub fanout_url: Option<String>,
    pub chunk_complete_url: Option<String>,
    pub progress_url: Option<String>,
    pub complete_url: Option<String>,
    pub fail_url: Option<String>,
}

fn default_worker_job_kind() -> String {
    "full".to_string()
}

fn default_worker_job_attempt() -> u32 {
    1
}

fn default_worker_job_max_attempts() -> u32 {
    3
}

fn default_worker_lease_secs() -> u64 {
    60
}

/// Complete self-contained job manifest returned to a worker on job claim.
///
/// Redacts `lease_token` and `source_get_url` in [`fmt::Debug`] so presigned signatures and
/// scoped tokens never leak into logs.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerJobManifest {
    pub job_id: String,
    pub video_id: String,
    pub tenant_id: Option<String>,
    pub storage_location: String,
    pub source_key: String,
    pub source_ext: String,
    pub source_get_url: Option<String>,
    pub source_size_bytes: Option<u64>,
    #[serde(default = "default_worker_job_attempt")]
    pub attempt: u32,
    #[serde(default = "default_worker_job_max_attempts")]
    pub max_attempts: u32,
    pub lease_token: String,
    pub lease_expires_at: Option<DateTime<Utc>>,
    #[serde(default = "default_worker_lease_secs")]
    pub lease_secs: u64,
    pub delete_raw_after_ready: bool,
    pub transcode: WorkerTranscodeOptions,
    pub encryption: Option<WorkerEncryptionSpec>,
    #[serde(default = "default_worker_job_kind")]
    pub job_kind: String,
    #[serde(default)]
    pub parent_job_id: Option<String>,
    #[serde(default)]
    pub chunk_index: Option<u32>,
    #[serde(default)]
    pub chunk_meta: Option<DistributedChunkMeta>,
    pub callbacks: Option<WorkerCallbackUrls>,
    /// Optional per-tenant maximum source video duration enforced post-probe before transcode.
    #[serde(default)]
    pub max_video_duration_secs: Option<u64>,
    /// Optional per-tenant maximum source frame pixels (`width * height`) enforced post-probe before transcode.
    #[serde(default)]
    pub max_source_pixels: Option<u64>,
}

impl WorkerJobManifest {
    /// Parses [`Self::job_kind`] into [`DistributedJobKind`], rejecting unknown values.
    pub fn parsed_job_kind(&self) -> CoreResult<DistributedJobKind> {
        self.job_kind.parse()
    }
}

/// Clamps transcode/upload progress percentage to `0..=100`.
pub fn clamp_progress_pct(progress_pct: u8) -> u8 {
    progress_pct.min(100)
}

impl Default for WorkerJobManifest {
    fn default() -> Self {
        Self {
            job_id: String::new(),
            video_id: String::new(),
            tenant_id: None,
            storage_location: "local".to_string(),
            source_key: String::new(),
            source_ext: "mp4".to_string(),
            source_get_url: None,
            source_size_bytes: None,
            attempt: default_worker_job_attempt(),
            max_attempts: default_worker_job_max_attempts(),
            lease_token: String::new(),
            lease_expires_at: None,
            lease_secs: default_worker_lease_secs(),
            delete_raw_after_ready: false,
            transcode: WorkerTranscodeOptions::default(),
            encryption: None,
            job_kind: default_worker_job_kind(),
            parent_job_id: None,
            chunk_index: None,
            chunk_meta: None,
            callbacks: None,
            max_video_duration_secs: None,
            max_source_pixels: None,
        }
    }
}

impl fmt::Debug for WorkerJobManifest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerJobManifest")
            .field("job_id", &self.job_id)
            .field("video_id", &self.video_id)
            .field("tenant_id", &self.tenant_id)
            .field("storage_location", &self.storage_location)
            .field("source_key", &self.source_key)
            .field("source_ext", &self.source_ext)
            .field(
                "source_get_url",
                &self.source_get_url.as_ref().map(|_| "[redacted]"),
            )
            .field("source_size_bytes", &self.source_size_bytes)
            .field("attempt", &self.attempt)
            .field("max_attempts", &self.max_attempts)
            .field(
                "lease_token",
                &if self.lease_token.is_empty() {
                    ""
                } else {
                    "[redacted]"
                },
            )
            .field("lease_expires_at", &self.lease_expires_at)
            .field("lease_secs", &self.lease_secs)
            .field("delete_raw_after_ready", &self.delete_raw_after_ready)
            .field("job_kind", &self.job_kind)
            .field("has_encryption", &self.encryption.is_some())
            .field("has_callbacks", &self.callbacks.is_some())
            .field("max_video_duration_secs", &self.max_video_duration_secs)
            .field("max_source_pixels", &self.max_source_pixels)
            .finish()
    }
}

/// Worker lease + capacity heartbeat payload sent to the Control Plane.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerHeartbeatRequest {
    pub worker_id: String,
    pub hostname: String,
    pub worker_mode: String,
    pub executor_kind: String,
    pub accel: String,
    pub active_jobs: u32,
    pub max_concurrent_jobs: u32,
    pub free_staging_bytes: u64,
    pub total_staging_bytes: u64,
    pub lease_secs: u64,
    pub lease_token: Option<String>,
    #[serde(default)]
    pub attempt: Option<i32>,
}

impl fmt::Debug for WorkerHeartbeatRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerHeartbeatRequest")
            .field("worker_id", &self.worker_id)
            .field("hostname", &self.hostname)
            .field("worker_mode", &self.worker_mode)
            .field("executor_kind", &self.executor_kind)
            .field("accel", &self.accel)
            .field("active_jobs", &self.active_jobs)
            .field("max_concurrent_jobs", &self.max_concurrent_jobs)
            .field("free_staging_bytes", &self.free_staging_bytes)
            .field("total_staging_bytes", &self.total_staging_bytes)
            .field("lease_secs", &self.lease_secs)
            .field(
                "lease_token",
                &self.lease_token.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

/// Control Plane directive returned in [`WorkerHeartbeatResponse`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerHeartbeatStatus {
    #[default]
    Continue,
    Cancel,
}

/// Control Plane response to a worker job heartbeat.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerHeartbeatResponse {
    pub status: WorkerHeartbeatStatus,
    pub lease_expires_at: Option<DateTime<Utc>>,
}

/// Presigned object download instruction returned by `/v1/internal/workers/jobs/{id}/presign-downloads`.
///
/// Redacts `get_url` in [`fmt::Debug`] so presigned signatures never leak in logs.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerPresignedDownloadTarget {
    pub key: String,
    pub get_url: String,
    pub headers: HashMap<String, String>,
}

impl fmt::Debug for WorkerPresignedDownloadTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerPresignedDownloadTarget")
            .field("key", &self.key)
            .field(
                "get_url",
                &if self.get_url.is_empty() {
                    ""
                } else {
                    "[redacted]"
                },
            )
            .field("header_count", &self.headers.len())
            .finish()
    }
}

/// Presigned object upload instruction returned by `/v1/internal/workers/jobs/{id}/presign-uploads`.
///
/// Redacts `put_url` in [`fmt::Debug`] so presigned signatures never leak in logs.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerPresignedUploadTarget {
    pub key: String,
    pub put_url: String,
    pub headers: HashMap<String, String>,
}

impl fmt::Debug for WorkerPresignedUploadTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerPresignedUploadTarget")
            .field("key", &self.key)
            .field(
                "put_url",
                &if self.put_url.is_empty() {
                    ""
                } else {
                    "[redacted]"
                },
            )
            .field("header_count", &self.headers.len())
            .finish()
    }
}

/// Per-tenant admission and media processing quota ceilings (`tenant_id = "*"` acts as global default).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantQuotaPolicy {
    pub tenant_id: String,
    #[serde(default)]
    pub max_storage_bytes: Option<u64>,
    #[serde(default)]
    pub max_concurrent_uploads: Option<u32>,
    #[serde(default)]
    pub max_active_jobs: Option<u32>,
    #[serde(default)]
    pub max_video_duration_secs: Option<u64>,
    #[serde(default)]
    pub max_source_pixels: Option<u64>,
    pub updated_at: DateTime<Utc>,
}

/// Real-time tenant resource usage computed from non-deleted videos, active uploads, and active jobs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantUsageSummary {
    pub tenant_id: String,
    pub used_storage_bytes: u64,
    pub active_uploads: u32,
    pub active_jobs: u32,
}

/// Validates and normalizes a tenant quota identifier (`"*"` global default or `[A-Za-z0-9._:-]+`, max 128 chars).
pub fn validate_tenant_quota_id(raw: &str) -> CoreResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(CoreError::Validation(
            "tenant_id must be between 1 and 128 characters".into(),
        ));
    }
    if trimmed == "*" {
        return Ok("*".to_string());
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    {
        return Err(CoreError::Validation(format!(
            "invalid tenant_id '{trimmed}'; expected '*' or [A-Za-z0-9._:-]+"
        )));
    }
    Ok(trimmed.to_string())
}

/// Final pipeline metadata and timing summary submitted by a worker on job completion.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerCompletionReport {
    pub duration_secs: f64,
    pub source_width: u32,
    pub source_height: u32,
    pub has_dash: bool,
    pub encryption_mode: String,
    pub storyboard_key: Option<String>,
    pub poster_key: Option<String>,
    pub renditions: Vec<Rendition>,
    pub stage_timings_ms: HashMap<String, u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn video_status_state_machine_prevents_resurrection_after_delete() {
        assert!(VideoStatus::Uploading.can_transition_to(VideoStatus::Queued));
        assert!(VideoStatus::Queued.can_transition_to(VideoStatus::Processing));
        assert!(VideoStatus::Processing.can_transition_to(VideoStatus::Ready));
        assert!(VideoStatus::Processing.can_transition_to(VideoStatus::Deleted));
        assert!(!VideoStatus::Deleted.can_transition_to(VideoStatus::Ready));
        assert!(!VideoStatus::Ready.can_transition_to(VideoStatus::Uploading));
    }

    #[test]
    fn video_status_state_machine_enforces_full_transition_matrix() {
        let all = [
            VideoStatus::Uploading,
            VideoStatus::Queued,
            VideoStatus::Processing,
            VideoStatus::Ready,
            VideoStatus::Failed,
            VideoStatus::Deleted,
        ];

        for next in all {
            assert!(!VideoStatus::Deleted.can_transition_to(next));
        }

        assert!(VideoStatus::Uploading.can_transition_to(VideoStatus::Failed));
        assert!(VideoStatus::Uploading.can_transition_to(VideoStatus::Deleted));
        assert!(!VideoStatus::Uploading.can_transition_to(VideoStatus::Ready));
        assert!(!VideoStatus::Uploading.can_transition_to(VideoStatus::Processing));

        assert!(VideoStatus::Queued.can_transition_to(VideoStatus::Failed));
        assert!(VideoStatus::Queued.can_transition_to(VideoStatus::Deleted));
        assert!(!VideoStatus::Queued.can_transition_to(VideoStatus::Ready));
        assert!(!VideoStatus::Queued.can_transition_to(VideoStatus::Uploading));

        assert!(VideoStatus::Processing.can_transition_to(VideoStatus::Processing));
        assert!(VideoStatus::Processing.can_transition_to(VideoStatus::Queued));
        assert!(VideoStatus::Processing.can_transition_to(VideoStatus::Failed));
        assert!(!VideoStatus::Processing.can_transition_to(VideoStatus::Uploading));

        assert!(VideoStatus::Ready.can_transition_to(VideoStatus::Deleted));
        assert!(!VideoStatus::Ready.can_transition_to(VideoStatus::Failed));
        assert!(!VideoStatus::Ready.can_transition_to(VideoStatus::Ready));

        assert!(VideoStatus::Failed.can_transition_to(VideoStatus::Queued));
        assert!(VideoStatus::Failed.can_transition_to(VideoStatus::Processing));
        assert!(VideoStatus::Failed.can_transition_to(VideoStatus::Deleted));
        assert!(!VideoStatus::Failed.can_transition_to(VideoStatus::Ready));
        assert!(!VideoStatus::Failed.can_transition_to(VideoStatus::Uploading));

        let err = VideoStatus::Deleted
            .transition_to(VideoStatus::Ready)
            .unwrap_err();
        assert_eq!(
            err,
            CoreError::InvalidState {
                from: "deleted".into(),
                to: "ready".into(),
            }
        );
    }

    #[test]
    fn built_in_profiles_match_exact_abr_spec() {
        let profiles = built_in_profiles();
        assert_eq!(profiles.len(), 6);

        let expected = [
            ("360p", 640, 360, 24, 800, 1600),
            ("480p", 854, 480, 23, 1400, 2800),
            ("720p", 1280, 720, 22, 2800, 5600),
            ("1080p", 1920, 1080, 21, 5000, 10000),
            ("1440p", 2560, 1440, 20, 9000, 18000),
            ("2160p", 3840, 2160, 19, 18000, 36000),
        ];

        for (profile, (name, w, h, crf, maxrate, bufsize)) in profiles.iter().zip(expected) {
            assert_eq!(profile.name, name);
            assert_eq!(profile.max_width, w);
            assert_eq!(profile.max_height, h);
            assert_eq!(profile.crf, crf);
            assert_eq!(profile.maxrate_kbps, maxrate);
            assert_eq!(profile.bufsize_kbps, bufsize);
            assert_eq!(profile.audio_kbps, 128);
            assert_eq!(profile.codec, Codec::H264);
        }
    }

    #[test]
    fn enums_parse_and_display_consistently() {
        assert_eq!(
            VideoStatus::from_str("queued").unwrap(),
            VideoStatus::Queued
        );
        assert_eq!(VideoStatus::Processing.to_string(), "processing");
        assert!(VideoStatus::from_str("invalid").is_err());

        assert_eq!(
            SourceType::from_str("vod_upload").unwrap(),
            SourceType::VodUpload
        );
        assert_eq!(
            ManifestMode::from_str("live_sliding_window").unwrap(),
            ManifestMode::LiveSlidingWindow
        );
        assert_eq!(Codec::from_str("h264").unwrap(), Codec::H264);
        assert_eq!(AudioCodec::from_str("aac").unwrap(), AudioCodec::Aac);

        assert_eq!(
            PackagingLayout::default(),
            PackagingLayout::SingleFileByteRange
        );
        assert_eq!(
            PackagingLayout::SingleFileByteRange.to_string(),
            "single_file"
        );
        assert_eq!(PackagingLayout::MultiSegment.to_string(), "multi_segment");
        assert_eq!(
            PackagingLayout::from_str("single_file").unwrap(),
            PackagingLayout::SingleFileByteRange
        );
        assert_eq!(
            PackagingLayout::from_str("single_file_byte_range").unwrap(),
            PackagingLayout::SingleFileByteRange
        );
        assert_eq!(
            PackagingLayout::from_str("multi_segment").unwrap(),
            PackagingLayout::MultiSegment
        );
        assert!(PackagingLayout::from_str("invalid").is_err());
    }

    #[test]
    fn resolve_effective_packaging_layout_forces_multi_segment_for_live() {
        assert_eq!(
            resolve_effective_packaging_layout(
                ManifestMode::LiveSlidingWindow,
                PackagingLayout::SingleFileByteRange
            ),
            PackagingLayout::MultiSegment
        );
        assert_eq!(
            resolve_effective_packaging_layout(
                ManifestMode::LiveSlidingWindow,
                PackagingLayout::MultiSegment
            ),
            PackagingLayout::MultiSegment
        );
        assert_eq!(
            resolve_effective_packaging_layout(
                ManifestMode::Vod,
                PackagingLayout::SingleFileByteRange
            ),
            PackagingLayout::SingleFileByteRange
        );
        assert_eq!(
            resolve_effective_packaging_layout(ManifestMode::Vod, PackagingLayout::MultiSegment),
            PackagingLayout::MultiSegment
        );
    }

    #[test]
    fn new_id_generates_unique_uuid_v7_strings() {
        let a = new_id();
        let b = new_id();
        assert_ne!(a, b);
        let parsed = Uuid::parse_str(&a).unwrap();
        assert_eq!(parsed.get_version_num(), 7);
    }

    #[test]
    fn job_token_roundtrip_and_tamper_or_expiry_rejected() {
        let secret = "0123456789abcdef0123456789abcdef";
        let claims = SignedJobClaims {
            job_id: "job_123".into(),
            video_id: "vid_456".into(),
            tenant_id: Some("tenant-a".into()),
            exp_unix: 2_000_000_000,
            worker_id: Some("worker-a".into()),
            attempt: Some(2),
            dispatch_generation: None,
        };
        let token = mint_job_token(secret, &claims).unwrap();
        let verified = verify_job_token(secret, &token, "job_123", 1_999_999_000).unwrap();
        assert_eq!(verified, claims);

        let lease_token = mint_job_token_with_lease(
            secret,
            "job_123",
            "vid_456",
            Some("tenant-a".into()),
            2_000_000_000,
            "worker-a",
            2,
        )
        .unwrap();
        let verified_lease =
            verify_job_token(secret, &lease_token, "job_123", 1_999_999_000).unwrap();
        assert_eq!(verified_lease, claims);

        assert!(verify_job_token(secret, &token, "job_other", 1_999_999_000).is_err());
        assert!(verify_job_token(secret, &token, "job_123", 2_000_000_001).is_err());
        let tampered = format!("{token}a");
        assert!(verify_job_token(secret, &tampered, "job_123", 1_999_999_000).is_err());
    }

    #[test]
    fn parsed_job_kind_rejects_unknown_kind_and_progress_clamps_to_100() {
        let manifest = WorkerJobManifest {
            job_kind: "bogus_kind".to_string(),
            ..WorkerJobManifest::default()
        };
        assert!(matches!(manifest.parsed_job_kind(), Err(CoreError::Validation(_))));
        assert_eq!(
            WorkerJobManifest {
                job_kind: "stitch".to_string(),
                ..WorkerJobManifest::default()
            }
            .parsed_job_kind()
            .unwrap(),
            DistributedJobKind::Stitch
        );
        assert_eq!(clamp_progress_pct(0), 0);
        assert_eq!(clamp_progress_pct(99), 99);
        assert_eq!(clamp_progress_pct(100), 100);
        assert_eq!(clamp_progress_pct(250), 100);
    }

    #[test]
    fn worker_transcode_options_default_matches_transcoder_config_defaults() {
        let cfg = crate::config::TranscoderConfig::default();
        let opts = WorkerTranscodeOptions::default();
        assert_eq!(opts.segment_duration_secs, cfg.segment_duration_secs);
        assert_eq!(opts.keyframe_interval_secs, cfg.keyframe_interval_secs);
        assert_eq!(opts.packaging_layout, cfg.packaging_layout);
        assert_eq!(opts.encode_preset, cfg.encode_preset);
        assert_eq!(opts.probe_timeout_secs, cfg.probe_timeout_secs);
        assert_eq!(opts.transcode_timeout_secs, cfg.transcode_timeout_secs);
    }
}
