//! Core domain models, ABR presets, and video lifecycle state machine.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{AuthIdpAttachmentSpec, CoreError, CoreResult, DispatchPolicySpec, MediaDefaultsSpec};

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
            (Self::Uploading, Self::Queued | Self::Failed | Self::Deleted)
                | (
                    Self::Queued,
                    Self::Processing | Self::Failed | Self::Deleted
                )
                | (
                    Self::Processing,
                    Self::Processing | Self::Queued | Self::Ready | Self::Failed | Self::Deleted
                )
                | (Self::Ready, Self::Deleted)
                | (Self::Failed, Self::Deleted)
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
    pub delete_raw_after_ready: bool,
    #[serde(default)]
    pub is_default_upload: bool,
    #[serde(default = "default_true_profile")]
    pub enabled: bool,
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

/// Request dispatched to a pluggable [`crate::ComputeExecutor`] (K8s Job, ECS RunTask, webhook, or local).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeDispatchRequest {
    pub job_id: String,
    pub video_id: String,
    pub storage_location: String,
    pub tenant_id: Option<String>,
}

/// Execution handle / receipt returned by a [`crate::ComputeExecutor`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeDispatchReceipt {
    pub executor: String,
    pub execution_ref: String,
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
    pub version: i64,
    pub updated_at: DateTime<Utc>,
}

impl Default for RuntimePolicySnapshot {
    fn default() -> Self {
        Self {
            media: MediaDefaultsSpec::default(),
            auth: AuthIdpAttachmentSpec::default(),
            dispatch: DispatchPolicySpec::default(),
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
            .field("has_encrypted_secrets", &self.encrypted_secrets_json.is_some())
            .field("updated_at", &self.updated_at)
            .finish()
    }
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

        assert!(VideoStatus::Failed.can_transition_to(VideoStatus::Deleted));
        assert!(!VideoStatus::Failed.can_transition_to(VideoStatus::Ready));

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
        assert_eq!(profiles.len(), 4);

        let expected = [
            ("360p", 640, 360, 24, 800, 1600),
            ("480p", 854, 480, 23, 1400, 2800),
            ("720p", 1280, 720, 22, 2800, 5600),
            ("1080p", 1920, 1080, 21, 5000, 10000),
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
}
