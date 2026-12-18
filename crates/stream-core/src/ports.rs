//! SOLID port traits and DTOs decoupling `stream-core` from storage, DB, media, auth, and webhook adapters.

use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_core::Stream;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncRead;
use tokio_util::sync::CancellationToken;

use crate::{
    AbrProfile, AccelMode, AdminJobRecord, AdminOverviewSnapshot, AdminUploadRecord,
    AdminVideoRecord, AdminWorkerRecord, ApiKeyRecord, AudioCodec, AuditEvent, AuthPolicyState,
    ChunkFanoutItem, Codec, ComputeAttachmentSpec, ComputeDispatchReceipt, ComputeDispatchRequest,
    CoreError, CoreResult, DeletionJobRecord, DeploymentManifestRecord, ExecutionLogEntry,
    ExecutionLogFilter, ExpiredLeaseSweepReport, IdempotencyRecord, ManifestMode,
    MediaEncryptionKey, MediaProbe, PackagerMode, PackagingLayout, Rendition,
    RuntimePolicySnapshot, StorageProfileInput, StorageProfileRecord, StorageProfileSettingsPatch,
    StorageProfileSummary, TenantQuotaPolicy, TenantUsageSummary, TranscodeJob,
    UploadPartRecord, UploadResumptionMeta, UploadSession, VideoAsset,
    VideoCursor, VideoStatus, WebhookOutboxEntry,
};

/// Exclusive lease guard protecting periodic distributed maintenance sweeps.
#[async_trait]
pub trait MaintenanceLockGuard: Send + Sync {
    async fn release(self: Box<Self>);
}

/// Object-safe boxed asynchronous reader used for streaming uploads into storage backends.
pub type BoxAsyncRead = Box<dyn AsyncRead + Send + Unpin>;

/// Object-safe boxed stream of byte chunks returned when reading objects from storage.
pub type ByteStream = Pin<Box<dyn Stream<Item = CoreResult<Bytes>> + Send>>;

/// Thread-safe progress callback reporting integer completion percentage (`0..=100`).
pub type ProgressSink = Arc<dyn Fn(u8) + Send + Sync>;

/// Metadata describing a stored object returned by [`StorageBackend::stat`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectMeta {
    pub size: u64,
    pub content_type: Option<String>,
    pub etag: Option<String>,
    pub last_modified: Option<DateTime<Utc>>,
}

/// Opaque handle representing an active resumable or multipart upload session in storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadHandle {
    pub upload_id: String,
    pub target_key: String,
    pub backend_upload_id: Option<String>,
}

/// Presigned direct-to-object-store upload target returned by [`StorageBackend::presign_put`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresignedUploadTarget {
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
}

/// Signed direct-to-object-store part upload instruction for multipart browser uploads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedPartTarget {
    pub part_number: u32,
    pub method: String,
    pub url: String,
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
    pub expires_in_secs: u64,
}

/// Completed part descriptor supplied when finalizing a vendor-neutral multipart upload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedPartSpec {
    pub part_number: u32,
    pub etag: String,
}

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
    /// Increments completed progress? No — rational fractional FPS (`(num, den)`) if known.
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

/// Lifecycle notification payload delivered by [`WebhookNotifier`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookEvent {
    pub event_type: String,
    pub video_id: String,
    pub status: VideoStatus,
    pub error_message: Option<String>,
    pub override_url: Option<String>,
    pub timestamp: DateTime<Utc>,
}

impl WebhookEvent {
    /// Creates a `video.ready` event for a video that finished packaging.
    pub fn ready(video_id: impl Into<String>, override_url: Option<String>) -> Self {
        Self {
            event_type: "video.ready".to_string(),
            video_id: video_id.into(),
            status: VideoStatus::Ready,
            error_message: None,
            override_url,
            timestamp: Utc::now(),
        }
    }

    /// Creates a `video.failed` event describing why processing failed.
    pub fn failed(
        video_id: impl Into<String>,
        error: impl Into<String>,
        override_url: Option<String>,
    ) -> Self {
        Self {
            event_type: "video.failed".to_string(),
            video_id: video_id.into(),
            status: VideoStatus::Failed,
            error_message: Some(error.into()),
            override_url,
            timestamp: Utc::now(),
        }
    }
}

/// Request authentication context passed to [`AuthPolicy::authorize`].
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthContext {
    pub bearer_token: Option<String>,
    pub api_key: Option<String>,
    pub tenant_hint: Option<String>,
}

impl std::fmt::Debug for AuthContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthContext")
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "[redacted]"),
            )
            .field("api_key", &self.api_key.as_ref().map(|_| "[redacted]"))
            .field("tenant_hint", &self.tenant_hint)
            .finish()
    }
}

/// Resolved caller/tenant identity returned by [`AuthPolicy::authorize`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantScope {
    pub tenant_id: Option<String>,
    pub subject: Option<String>,
    pub roles: Vec<String>,
}

impl TenantScope {
    /// Returns `true` if any assigned role matches `allowed` (case-insensitive).
    pub fn has_any_role(&self, allowed: &[&str]) -> bool {
        self.roles.iter().any(|role| {
            allowed
                .iter()
                .any(|target| role.eq_ignore_ascii_case(target))
        })
    }

    /// Returns `true` when the caller holds the `"admin"` role (case-insensitive).
    pub fn is_admin(&self) -> bool {
        self.has_any_role(&["admin"])
    }

    /// Returns `true` when the caller holds `"admin"` without being scoped to a single tenant.
    pub fn is_global_admin(&self) -> bool {
        self.is_admin() && self.tenant_id.is_none()
    }

    /// Returns `true` when the caller holds `"admin"` or `"operator"`.
    pub fn is_operator(&self) -> bool {
        self.has_any_role(&["admin", "operator"])
    }

    /// Returns `true` when the caller can upload/mutate media in their tenant scope.
    pub fn can_write(&self) -> bool {
        self.has_any_role(&["admin", "operator", "uploader", "writer", "editor"])
    }
}

/// Verifies that `scope` is authorized to access a resource owned by `resource_tenant`.
///
/// Returns [`CoreError::NotFound`] on cross-tenant mismatch to prevent UUID enumeration.
pub fn authorize_tenant_access(
    scope: &TenantScope,
    resource_tenant: Option<&str>,
    resource_label: &str,
) -> CoreResult<()> {
    if scope.is_global_admin() {
        return Ok(());
    }
    if let Some(caller_tenant) = scope.tenant_id.as_deref() {
        if resource_tenant == Some(caller_tenant) {
            return Ok(());
        }
    }
    Err(CoreError::NotFound(resource_label.to_string()))
}

/// Enforces tenant ownership when authentication is enforced or when a caller carries a tenant ID.
pub fn enforce_tenant_isolation(
    auth_enforced: bool,
    scope: &TenantScope,
    resource_tenant: Option<&str>,
    resource_label: &str,
) -> CoreResult<()> {
    if !auth_enforced && scope.tenant_id.is_none() {
        return Ok(());
    }
    authorize_tenant_access(scope, resource_tenant, resource_label)
}

/// Port for object/filesystem storage operations and resumable chunked uploads.
#[async_trait]
pub trait StorageBackend: Send + Sync {
    async fn put_stream(&self, key: &str, reader: BoxAsyncRead) -> CoreResult<u64>;
    async fn put_bytes(&self, key: &str, bytes: Bytes) -> CoreResult<()>;
    async fn open_read(
        &self,
        key: &str,
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream>;
    /// Opens a byte stream for `key` when the caller has already fetched its size via [`Self::stat`],
    /// avoiding a duplicate `HEAD` request on remote object stores.
    ///
    /// Contract: when `known_size == 0` and `range` is `None`, implementations MUST return an
    /// empty stream; when `known_size == 0` and `range` is `Some(_)`, implementations MUST return
    /// [`CoreError::Validation`].
    async fn open_read_known_size(
        &self,
        key: &str,
        _known_size: u64,
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
        self.open_read(key, range).await
    }
    async fn stat(&self, key: &str) -> CoreResult<ObjectMeta>;
    async fn delete_prefix(&self, prefix: &str) -> CoreResult<()>;
    async fn init_upload(&self, upload_id: &str, target_key: &str) -> CoreResult<UploadHandle>;
    async fn append_upload_chunk(
        &self,
        handle: &UploadHandle,
        offset: u64,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64>;
    /// Appends a resumable upload chunk scoped to `writer_token` so expired writers cannot
    /// overwrite or delete a newer writer's staged part objects.
    async fn append_upload_chunk_with_token(
        &self,
        handle: &UploadHandle,
        offset: u64,
        _writer_token: &str,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        self.append_upload_chunk(handle, offset, reader).await
    }
    /// Rolls back an uncommitted upload chunk back to `offset` when metadata persistence fails
    /// after storage bytes were written.
    async fn rollback_upload_chunk(
        &self,
        _handle: &UploadHandle,
        _offset: u64,
        _writer_token: Option<&str>,
    ) -> CoreResult<()> {
        Ok(())
    }
    /// Copies an object from `src_key` to `dst_key` within the storage backend.
    async fn copy_object(&self, src_key: &str, dst_key: &str) -> CoreResult<()>;
    async fn finalize_upload(&self, handle: &UploadHandle, target_key: &str) -> CoreResult<()>;
    async fn finalize_upload_from_parts(
        &self,
        handle: &UploadHandle,
        target_key: &str,
        _parts: &[UploadPartRecord],
    ) -> CoreResult<()> {
        self.finalize_upload(handle, target_key).await
    }
    async fn presign_put(
        &self,
        _key: &str,
        _expires_in_secs: u64,
    ) -> CoreResult<Option<PresignedUploadTarget>> {
        Ok(None)
    }
    /// Generates a short-lived signed read URL directly against the backing object store
    /// (for private S3 / Cloudflare R2 buckets without proxying binary range reads).
    async fn presign_get(&self, _key: &str, _expires_in_secs: u64) -> CoreResult<Option<String>> {
        Ok(None)
    }
    /// Generates a presigned GET URL targeting the public edge/proxy host when configured
    /// (preventing internal-endpoint `Host` header SigV4 mismatches behind reverse proxies).
    async fn presign_get_for_edge(
        &self,
        key: &str,
        expires_in_secs: u64,
    ) -> CoreResult<Option<String>> {
        self.presign_get(key, expires_in_secs).await
    }
    /// Returns the local filesystem path for `key` when backed by local disk storage,
    /// enabling zero-copy hardlink staging. Returns `None` for remote object stores.
    fn local_file_path(&self, _key: &str) -> Option<PathBuf> {
        None
    }
    async fn abort_upload(&self, handle: &UploadHandle) -> CoreResult<()>;
    /// Initializes a multipart upload session directly against an object store (S3/R2/MinIO/GCS/AzBlob).
    async fn init_multipart_upload(
        &self,
        _key: &str,
        _content_type: Option<&str>,
    ) -> CoreResult<Option<String>> {
        Ok(None)
    }
    /// Generates a short-lived signed upload URL (or Azure SAS block URL) for a single part.
    async fn presign_upload_part(
        &self,
        _key: &str,
        _multipart_upload_id: &str,
        _part_number: u32,
        _content_length: Option<u64>,
        _expires_in_secs: u64,
    ) -> CoreResult<Option<SignedPartTarget>> {
        Ok(None)
    }
    /// Completes a previously initialized multipart upload from uploaded `(part_number, etag)` pairs.
    async fn complete_multipart_upload(
        &self,
        _key: &str,
        _multipart_upload_id: &str,
        _parts: &[CompletedPartSpec],
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "multipart_presigned is not supported by this storage backend".into(),
        ))
    }
    /// Aborts a multipart upload by target object key + backend upload ID (for 48h GC / deletion).
    async fn abort_multipart_upload_by_key(
        &self,
        _key: &str,
        _multipart_upload_id: &str,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "abort_multipart_upload_by_key is not supported by this storage backend".into(),
        ))
    }
    /// Reaps orphaned upload staging prefixes/objects older than `older_than_secs` on the backend.
    async fn cleanup_stale_staging(&self, _older_than_secs: u64) -> CoreResult<u64> {
        Err(CoreError::Unsupported(
            "cleanup_stale_staging is not supported by this storage backend".into(),
        ))
    }
    /// Reaps orphaned upload staging objects older than `older_than_secs`, skipping keys matching
    /// any prefix in `protected_prefixes` (e.g. active resumable upload prefixes).
    async fn cleanup_stale_staging_excluding(
        &self,
        older_than_secs: u64,
        _protected_prefixes: &[String],
    ) -> CoreResult<u64> {
        self.cleanup_stale_staging(older_than_secs).await
    }
    /// Deletes all objects matching `prefix` and returns total bytes reclaimed when measurable.
    async fn delete_prefix_reclaimed_bytes(&self, prefix: &str) -> CoreResult<u64> {
        self.delete_prefix(prefix).await?;
        Ok(0)
    }
    fn public_url(&self, key: &str) -> Option<String>;
}

/// Port for persistent video metadata, upload session state, and rendition records.
#[async_trait]
pub trait MetadataStore: Send + Sync {
    async fn create_video(&self, asset: &VideoAsset, upload: &UploadSession) -> CoreResult<()>;
    async fn get_video(&self, video_id: &str) -> CoreResult<VideoAsset>;
    async fn list_videos(&self, limit: u32, offset: u32) -> CoreResult<Vec<VideoAsset>>;
    async fn list_videos_scoped(
        &self,
        tenant_id: Option<&str>,
        cursor: Option<&VideoCursor>,
        limit: u32,
        offset: u32,
    ) -> CoreResult<Vec<VideoAsset>> {
        if tenant_id.is_none() && cursor.is_none() {
            return self.list_videos(limit, offset).await;
        }
        let all = self.list_videos(u32::MAX / 2, 0).await?;
        let filtered = all
            .into_iter()
            .filter(|v| match tenant_id {
                Some(tid) => v.tenant_id.as_deref() == Some(tid),
                None => true,
            })
            .filter(|v| match cursor {
                Some(c) => (v.created_at, v.id.as_str()) < (c.created_at, c.id.as_str()),
                None => true,
            });
        let skip = if cursor.is_some() { 0 } else { offset as usize };
        Ok(filtered.skip(skip).take(limit as usize).collect())
    }
    async fn transition_video_status(
        &self,
        video_id: &str,
        next: VideoStatus,
        progress_pct: Option<u8>,
        error_message: Option<&str>,
    ) -> CoreResult<()>;
    async fn transition_video_status_with_outbox(
        &self,
        video_id: &str,
        next: VideoStatus,
        progress_pct: Option<u8>,
        error_message: Option<&str>,
        outbox: Option<&WebhookOutboxEntry>,
    ) -> CoreResult<()> {
        self.transition_video_status(video_id, next, progress_pct, error_message)
            .await?;
        if let Some(entry) = outbox {
            self.enqueue_webhook_outbox(entry).await?;
        }
        Ok(())
    }
    /// Updates `progress_pct` and `stage_detail` atomically only while the video remains `Processing`.
    async fn set_video_stage_progress(
        &self,
        video_id: &str,
        progress_pct: u8,
        _stage_detail: Option<&str>,
    ) -> CoreResult<()> {
        self.transition_video_status(video_id, VideoStatus::Processing, Some(progress_pct), None)
            .await
    }
    async fn set_video_metadata(
        &self,
        video_id: &str,
        duration_secs: f64,
        width: u32,
        height: u32,
        has_dash: bool,
    ) -> CoreResult<()>;
    async fn set_storyboard_key(
        &self,
        _video_id: &str,
        _storyboard_key: Option<&str>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "set_storyboard_key is not supported on this metadata store".into(),
        ))
    }
    async fn set_video_encryption_mode(
        &self,
        _video_id: &str,
        _encryption_mode: &str,
    ) -> CoreResult<()> {
        Ok(())
    }
    async fn save_renditions(&self, video_id: &str, renditions: &[Rendition]) -> CoreResult<()>;
    async fn get_renditions(&self, video_id: &str) -> CoreResult<Vec<Rendition>>;
    async fn get_upload_session(&self, upload_id: &str) -> CoreResult<UploadSession>;
    async fn get_upload_by_video(&self, video_id: &str) -> CoreResult<Option<UploadSession>>;
    async fn update_upload_offset(
        &self,
        upload_id: &str,
        bytes_received: u64,
        completed_at: Option<DateTime<Utc>>,
    ) -> CoreResult<()>;
    async fn acquire_upload_writer(
        &self,
        upload_id: &str,
        expected_offset: u64,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()>;
    async fn renew_upload_writer(
        &self,
        upload_id: &str,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()>;
    async fn record_upload_chunk(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()>;
    /// Records an upload chunk/write and enforces per-tenant `max_storage_bytes` atomically when
    /// `new_offset` increases the upload's effective reserved byte footprint (e.g. unsized `PUT`).
    async fn record_upload_chunk_with_quota_check(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()> {
        self.record_upload_chunk(upload_id, writer_token, expected_offset, new_offset, part)
            .await
    }
    async fn commit_upload_chunk_and_release(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        completed_at: Option<DateTime<Utc>>,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()>;
    async fn release_upload_writer(&self, upload_id: &str, writer_token: &str) -> CoreResult<()>;
    async fn mark_upload_expired(&self, upload_id: &str, writer_token: &str) -> CoreResult<()>;
    async fn list_upload_parts(&self, upload_id: &str) -> CoreResult<Vec<UploadPartRecord>>;
    async fn find_expired_uploads(
        &self,
        older_than: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<UploadSession>>;
    async fn get_idempotency_record(
        &self,
        _tenant_scope: &str,
        _idempotency_key: &str,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        Err(CoreError::Unsupported(
            "idempotency registry is not supported on this metadata store".into(),
        ))
    }
    async fn put_idempotency_record(&self, _record: &IdempotencyRecord) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "idempotency registry is not supported on this metadata store".into(),
        ))
    }
    async fn create_video_idempotent(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: &IdempotencyRecord,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        if let Some(existing) = self
            .get_idempotency_record(&idempotency.tenant_scope, &idempotency.idempotency_key)
            .await?
        {
            if existing.request_hash != idempotency.request_hash {
                return Err(CoreError::Conflict(
                    "idempotency key already used with different request parameters".to_string(),
                ));
            }
            return Ok(Some(existing));
        }
        self.create_video(asset, upload).await?;
        self.put_idempotency_record(idempotency).await?;
        Ok(None)
    }
    async fn prune_expired_idempotency_keys(
        &self,
        _now: DateTime<Utc>,
        _limit: u32,
    ) -> CoreResult<u64> {
        Err(CoreError::Unsupported(
            "idempotency pruning is not supported on this metadata store".into(),
        ))
    }
    async fn enqueue_webhook_outbox(&self, _entry: &WebhookOutboxEntry) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "webhook_outbox is not supported on this metadata store".into(),
        ))
    }
    async fn claim_due_webhook_outbox(
        &self,
        _now: DateTime<Utc>,
        _limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>> {
        Err(CoreError::Unsupported(
            "webhook_outbox is not supported on this metadata store".into(),
        ))
    }
    async fn mark_webhook_delivered(&self, _id: &str, _lease_token: &str) -> CoreResult<bool> {
        Err(CoreError::Unsupported(
            "webhook_outbox is not supported on this metadata store".into(),
        ))
    }
    async fn reschedule_webhook_outbox(
        &self,
        _id: &str,
        _lease_token: &str,
        _attempts: u32,
        _next_attempt_at: DateTime<Utc>,
        _last_error: &str,
        _dead_letter: bool,
    ) -> CoreResult<bool> {
        Err(CoreError::Unsupported(
            "webhook_outbox is not supported on this metadata store".into(),
        ))
    }
    /// Verifies database connectivity for readiness probes.
    async fn health_check(&self) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "health_check is not implemented on this metadata store".into(),
        ))
    }

    /// Appends an immutable control-plane security/mutation audit record.
    async fn record_audit_event(&self, _event: &AuditEvent) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "audit_events is not supported on this metadata store".into(),
        ))
    }

    /// Lists newest-first audit events, optionally filtered to `tenant_id`.
    async fn list_audit_events(
        &self,
        _tenant_id: Option<&str>,
        _limit: u32,
    ) -> CoreResult<Vec<AuditEvent>> {
        Err(CoreError::Unsupported(
            "audit_events is not supported on this metadata store".into(),
        ))
    }

    /// Lists persisted multi-tenant/global storage profiles ordered by creation time.
    async fn list_storage_profiles(&self) -> CoreResult<Vec<StorageProfileRecord>> {
        Err(CoreError::Unsupported(
            "storage_profiles registry is not supported on this metadata store".into(),
        ))
    }

    /// Loads a persisted storage profile by ID.
    async fn get_storage_profile(&self, _id: &str) -> CoreResult<Option<StorageProfileRecord>> {
        Err(CoreError::Unsupported(
            "storage_profiles registry is not supported on this metadata store".into(),
        ))
    }

    /// Creates or atomically updates a storage profile with optional optimistic CAS `expected_version`.
    async fn upsert_storage_profile(
        &self,
        _profile: &StorageProfileRecord,
        _expected_version: Option<i64>,
    ) -> CoreResult<StorageProfileRecord> {
        Err(CoreError::Unsupported(
            "storage_profiles registry is not supported on this metadata store".into(),
        ))
    }

    /// Atomically sets `id` as the default upload profile (scoped to `tenant_id` or global `None`).
    async fn set_default_storage_profile(
        &self,
        _id: &str,
        _tenant_id: Option<&str>,
    ) -> CoreResult<StorageProfileRecord> {
        Err(CoreError::Unsupported(
            "storage_profiles registry is not supported on this metadata store".into(),
        ))
    }

    /// Deletes a persisted storage profile by ID, returning `true` if a row existed.
    async fn delete_storage_profile(&self, _id: &str) -> CoreResult<bool> {
        Err(CoreError::Unsupported(
            "storage_profiles registry is not supported on this metadata store".into(),
        ))
    }

    /// Lists declarative platform deployment manifest revisions ordered newest-first.
    async fn list_deployment_manifests(
        &self,
        _limit: u32,
    ) -> CoreResult<Vec<DeploymentManifestRecord>> {
        Err(CoreError::Unsupported(
            "deployment_manifests registry is not supported on this metadata store".into(),
        ))
    }

    /// Loads a specific deployment manifest revision by version.
    async fn get_deployment_manifest(
        &self,
        _version: i64,
    ) -> CoreResult<Option<DeploymentManifestRecord>> {
        Err(CoreError::Unsupported(
            "deployment_manifests registry is not supported on this metadata store".into(),
        ))
    }

    /// Loads the currently active deployment manifest revision.
    async fn get_active_deployment_manifest(&self) -> CoreResult<Option<DeploymentManifestRecord>> {
        Err(CoreError::Unsupported(
            "deployment_manifests registry is not supported on this metadata store".into(),
        ))
    }

    /// Persists a new active deployment manifest revision (marking prior active revisions superseded).
    async fn save_deployment_manifest(
        &self,
        _checksum_sha256: &str,
        _manifest_yaml: &str,
        _applied_by: Option<&str>,
    ) -> CoreResult<DeploymentManifestRecord> {
        Err(CoreError::Unsupported(
            "deployment_manifests registry is not supported on this metadata store".into(),
        ))
    }

    /// Marks `version` as the active revision again cleanly cleanly by cloning/activating it as a new revision.
    async fn rollback_deployment_manifest(
        &self,
        _version: i64,
        _applied_by: Option<&str>,
    ) -> CoreResult<DeploymentManifestRecord> {
        Err(CoreError::Unsupported(
            "deployment_manifests rollback is not supported on this metadata store".into(),
        ))
    }

    /// Loads the active hot-reloadable [`RuntimePolicySnapshot`] if one has been persisted.
    async fn get_runtime_policy(&self) -> CoreResult<Option<RuntimePolicySnapshot>> {
        Err(CoreError::Unsupported(
            "runtime_policies registry is not supported on this metadata store".into(),
        ))
    }

    /// Atomically persists the active [`RuntimePolicySnapshot`], incrementing its monotonic `version`.
    async fn upsert_runtime_policy(
        &self,
        _policy: &RuntimePolicySnapshot,
    ) -> CoreResult<RuntimePolicySnapshot> {
        Err(CoreError::Unsupported(
            "runtime_policies registry is not supported on this metadata store".into(),
        ))
    }

    /// Counts live non-deleted videos referencing `storage_location`.
    async fn count_active_videos_by_storage(&self, _storage_location: &str) -> CoreResult<u64> {
        Err(CoreError::Unsupported(
            "count_active_videos_by_storage is not supported on this metadata store".into(),
        ))
    }

    /// Aggregates bounded O(1) queue, upload backlog, and video library telemetry for `/v1/admin/overview`.
    async fn get_admin_overview(&self, _now: DateTime<Utc>) -> CoreResult<AdminOverviewSnapshot> {
        Err(CoreError::Unsupported(
            "get_admin_overview is not supported on this metadata store".into(),
        ))
    }

    /// Lists up to `limit` (clamped `1..=200`) transcode jobs newest-first, optionally filtered by status.
    async fn list_admin_jobs(
        &self,
        _status_filter: Option<&str>,
        _limit: u32,
    ) -> CoreResult<Vec<AdminJobRecord>> {
        Err(CoreError::Unsupported(
            "list_admin_jobs is not supported on this metadata store".into(),
        ))
    }

    /// Lists up to `limit` transcode jobs belonging directly to `video_id` newest-first.
    async fn list_admin_jobs_for_video(
        &self,
        video_id: &str,
        limit: u32,
    ) -> CoreResult<Vec<AdminJobRecord>> {
        let jobs = self.list_admin_jobs(None, limit.max(200)).await?;
        Ok(jobs
            .into_iter()
            .filter(|j| j.video_id == video_id)
            .collect())
    }

    /// Loads a single transcode job by `job_id` directly without scanning bounded lists.
    async fn get_admin_job(&self, job_id: &str) -> CoreResult<Option<AdminJobRecord>> {
        let jobs = self.list_admin_jobs(None, 200).await?;
        Ok(jobs.into_iter().find(|j| j.job_id == job_id))
    }

    /// Resets a `failed` or `cancelled` job back to `queued` and its parent video to `processing` (`queued_for_retry`).
    async fn retry_admin_job(
        &self,
        _job_id: &str,
        _now: DateTime<Utc>,
    ) -> CoreResult<AdminJobRecord> {
        Err(CoreError::Unsupported(
            "retry_admin_job is not supported on this metadata store".into(),
        ))
    }

    /// Transitions a `queued` or `running` job to `cancelled` atomically.
    async fn cancel_admin_job(
        &self,
        _job_id: &str,
        _now: DateTime<Utc>,
    ) -> CoreResult<AdminJobRecord> {
        Err(CoreError::Unsupported(
            "cancel_admin_job is not supported on this metadata store".into(),
        ))
    }

    /// Lists all persisted dynamic API keys newest-first (never returns plaintext keys).
    async fn list_api_keys(&self) -> CoreResult<Vec<ApiKeyRecord>> {
        Err(CoreError::Unsupported(
            "api_keys registry is not supported on this metadata store".into(),
        ))
    }

    /// Persists a newly generated dynamic API key record.
    async fn create_api_key(&self, _record: &ApiKeyRecord) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "api_keys registry is not supported on this metadata store".into(),
        ))
    }

    /// Marks an API key `revoked_at = now` if not already revoked; returns `true` if updated.
    async fn revoke_api_key(&self, _id: &str, _now: DateTime<Utc>) -> CoreResult<bool> {
        Err(CoreError::Unsupported(
            "api_keys registry is not supported on this metadata store".into(),
        ))
    }

    /// Updates `last_used_at` timestamp for an authenticated API key.
    async fn touch_api_key_last_used(&self, _id: &str, _now: DateTime<Utc>) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "api_keys registry is not supported on this metadata store".into(),
        ))
    }

    /// Loads persisted access-control policy (`auth_policy_state`), if configured dynamically.
    async fn get_auth_policy_state(&self) -> CoreResult<Option<AuthPolicyState>> {
        Err(CoreError::Unsupported(
            "auth_policy_state is not supported on this metadata store".into(),
        ))
    }

    /// Atomically persists dynamic access-control policy and increments its `version`.
    async fn upsert_auth_policy_state(
        &self,
        _policy: &AuthPolicyState,
    ) -> CoreResult<AuthPolicyState> {
        Err(CoreError::Unsupported(
            "auth_policy_state is not supported on this metadata store".into(),
        ))
    }

    /// Saves fingerprint/multipart/retention metadata for an upload session.
    async fn save_upload_resumption_meta(&self, _meta: &UploadResumptionMeta) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "upload_resumption_meta is not supported on this metadata store".into(),
        ))
    }

    /// Loads fingerprint/multipart/retention metadata attached to `upload_id`.
    async fn get_upload_resumption_meta(
        &self,
        _upload_id: &str,
    ) -> CoreResult<Option<UploadResumptionMeta>> {
        Err(CoreError::Unsupported(
            "upload_resumption_meta is not supported on this metadata store".into(),
        ))
    }

    /// Finds the most recent active/resumable upload matching `(tenant_id, upload_fingerprint, total_bytes)`.
    async fn find_resumable_upload(
        &self,
        _tenant_id: &str,
        _upload_fingerprint: &str,
        _total_bytes: u64,
        _now: DateTime<Utc>,
    ) -> CoreResult<Option<UploadSession>> {
        Err(CoreError::Unsupported(
            "find_resumable_upload is not supported on this metadata store".into(),
        ))
    }

    /// Extends upload chunk retention (`last_activity_at` + `expires_at`) on chunk progress.
    async fn touch_upload_activity(
        &self,
        _upload_id: &str,
        _last_activity_at: DateTime<Utc>,
        _expires_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "touch_upload_activity is not supported on this metadata store".into(),
        ))
    }

    /// Upserts a completed multipart part record (`(upload_id, part_number)` idempotent).
    async fn upsert_multipart_part(&self, _part: &UploadPartRecord) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "upload_parts is not supported on this metadata store".into(),
        ))
    }

    /// Upserts multiple multipart part records in a single batch/transaction.
    async fn upsert_multipart_parts_batch(&self, parts: &[UploadPartRecord]) -> CoreResult<()> {
        for part in parts {
            self.upsert_multipart_part(part).await?;
        }
        Ok(())
    }

    /// Atomically tombstones the video as `deleting`, cancels active transcode jobs, and enqueues deletion outbox work.
    async fn enqueue_video_deletion(&self, job: &DeletionJobRecord) -> CoreResult<()> {
        self.transition_video_status(&job.video_id, VideoStatus::Deleting, None, None)
            .await
    }

    /// Claims the next due deletion outbox job (`status IN ('pending', 'failed') AND next_retry_at <= now`).
    async fn claim_next_deletion_job(
        &self,
        _now: DateTime<Utc>,
    ) -> CoreResult<Option<DeletionJobRecord>> {
        Err(CoreError::Unsupported(
            "deletion_outbox is not supported on this metadata store".into(),
        ))
    }

    /// Marks a deletion job `completed`, records reclaimed bytes, and finalizes the video row to `deleted`.
    async fn complete_deletion_job(
        &self,
        _job_id: &str,
        _video_id: &str,
        _reclaimed_bytes: u64,
        _finished_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "deletion_outbox is not supported on this metadata store".into(),
        ))
    }

    /// Fenced deletion completion verifying `status = 'processing'` and `attempts = expected_attempts`.
    async fn complete_deletion_job_fenced(
        &self,
        job_id: &str,
        video_id: &str,
        reclaimed_bytes: u64,
        _expected_attempts: u32,
        finished_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        self.complete_deletion_job(job_id, video_id, reclaimed_bytes, finished_at)
            .await
    }

    /// Schedules an asynchronous deletion job retry with backoff after a transient storage failure.
    async fn fail_deletion_job(
        &self,
        _job_id: &str,
        _error: &str,
        _next_retry_at: DateTime<Utc>,
        _updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "deletion_outbox is not supported on this metadata store".into(),
        ))
    }

    /// Fenced deletion retry scheduling verifying `status = 'processing'` and `attempts = expected_attempts`.
    async fn fail_deletion_job_fenced(
        &self,
        job_id: &str,
        _expected_attempts: u32,
        error: &str,
        next_retry_at: DateTime<Utc>,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        self.fail_deletion_job(job_id, error, next_retry_at, updated_at)
            .await
    }

    /// Moves a deletion job into permanent `dead_letter` state after exhausting max retries.
    async fn dead_letter_deletion_job(
        &self,
        job_id: &str,
        error: &str,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        self.fail_deletion_job(
            job_id,
            error,
            updated_at + chrono::Duration::days(3650),
            updated_at,
        )
        .await
    }

    /// Fenced deletion dead-letter transition verifying `status = 'processing'` and `attempts = expected_attempts`.
    async fn dead_letter_deletion_job_fenced(
        &self,
        job_id: &str,
        _expected_attempts: u32,
        error: &str,
        updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        self.dead_letter_deletion_job(job_id, error, updated_at)
            .await
    }

    /// Returns active incomplete upload session IDs whose sessions have not expired yet.
    async fn list_active_upload_ids(
        &self,
        _cutoff: DateTime<Utc>,
        _now: DateTime<Utc>,
        _limit: u32,
    ) -> CoreResult<Vec<String>> {
        Err(CoreError::Unsupported(
            "list_active_upload_ids is not supported on this metadata store".into(),
        ))
    }

    /// Upserts a live worker heartbeat snapshot for `/v1/admin/workers` and fleet telemetry.
    async fn upsert_worker_heartbeat(&self, _worker: &AdminWorkerRecord) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "upsert_worker_heartbeat is not supported on this metadata store".into(),
        ))
    }

    /// Lists worker heartbeats ordered newest-first, flagging entries older than `stale_after_secs`.
    async fn list_active_workers(
        &self,
        _now: DateTime<Utc>,
        _stale_after_secs: i64,
        _limit: u32,
    ) -> CoreResult<Vec<AdminWorkerRecord>> {
        Err(CoreError::Unsupported(
            "list_active_workers is not supported on this metadata store".into(),
        ))
    }

    /// Persists a cross-node execution/error log entry into `execution_logs`.
    async fn append_execution_log(&self, _entry: &ExecutionLogEntry) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "execution_logs is not supported on this metadata store".into(),
        ))
    }

    /// Queries persisted `execution_logs` ordered newest-first matching optional filters.
    async fn list_execution_logs(
        &self,
        _filter: &ExecutionLogFilter,
    ) -> CoreResult<Vec<ExecutionLogEntry>> {
        Err(CoreError::Unsupported(
            "execution_logs is not supported on this metadata store".into(),
        ))
    }

    /// Deletes persisted `execution_logs` older than `cutoff`, returning rows deleted.
    async fn prune_execution_logs(&self, _cutoff: DateTime<Utc>) -> CoreResult<u64> {
        Err(CoreError::Unsupported(
            "execution_logs is not supported on this metadata store".into(),
        ))
    }

    /// Merges a stage duration (`stage -> duration_ms`) into `videos.stage_timings_json`.
    async fn record_video_stage_timing(
        &self,
        _video_id: &str,
        _stage: &str,
        _duration_ms: u64,
        _updated_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "record_video_stage_timing is not supported on this metadata store".into(),
        ))
    }

    /// Returns serialized `videos.stage_timings_json` for a video.
    async fn get_video_stage_timings(&self, _video_id: &str) -> CoreResult<String> {
        Err(CoreError::Unsupported(
            "get_video_stage_timings is not supported on this metadata store".into(),
        ))
    }

    /// Updates client-reported upload progress (`received_bytes`, `progress_pct`) for live tracking.
    async fn update_upload_client_progress(
        &self,
        _upload_id: &str,
        _received_bytes: u64,
        _progress_pct: u8,
        _stage_detail: Option<&str>,
        _now: DateTime<Utc>,
        _expires_at: DateTime<Utc>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "update_upload_client_progress is not supported on this metadata store".into(),
        ))
    }

    /// Lists upload sessions with progress/stall/expiry indicators for `/v1/admin/uploads`.
    async fn list_admin_uploads(
        &self,
        _status_filter: Option<&str>,
        _limit: u32,
        _now: DateTime<Utc>,
    ) -> CoreResult<Vec<AdminUploadRecord>> {
        Err(CoreError::Unsupported(
            "list_admin_uploads is not supported on this metadata store".into(),
        ))
    }

    /// Lists video assets with operational telemetry and stage timings for `/v1/admin/videos`.
    async fn list_admin_videos(
        &self,
        _status_filter: Option<&str>,
        _limit: u32,
    ) -> CoreResult<Vec<AdminVideoRecord>> {
        Err(CoreError::Unsupported(
            "list_admin_videos is not supported on this metadata store".into(),
        ))
    }

    /// Lists deletion outbox jobs newest-first for `/v1/admin/deletions`.
    async fn list_admin_deletions(
        &self,
        _status_filter: Option<&str>,
        _limit: u32,
    ) -> CoreResult<Vec<DeletionJobRecord>> {
        Err(CoreError::Unsupported(
            "list_admin_deletions is not supported on this metadata store".into(),
        ))
    }

    /// Re-queues a `failed` or `dead_letter` deletion job immediately for `/v1/admin/deletions/{id}/retry`.
    async fn retry_admin_deletion(
        &self,
        _deletion_id: &str,
        _now: DateTime<Utc>,
    ) -> CoreResult<DeletionJobRecord> {
        Err(CoreError::Unsupported(
            "retry_admin_deletion is not supported on this metadata store".into(),
        ))
    }

    /// Lists webhook outbox entries newest-first for `/v1/admin/webhooks/outbox`.
    async fn list_admin_outbox(
        &self,
        _status_filter: Option<&str>,
        _limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>> {
        Err(CoreError::Unsupported(
            "list_admin_outbox is not supported on this metadata store".into(),
        ))
    }

    /// Re-queues a `failed` or `delivered` webhook outbox entry for replay.
    async fn replay_admin_outbox(
        &self,
        _outbox_id: &str,
        _now: DateTime<Utc>,
    ) -> CoreResult<WebhookOutboxEntry> {
        Err(CoreError::Unsupported(
            "replay_admin_outbox is not supported on this metadata store".into(),
        ))
    }

    /// Marks an exhausted zombie video as `failed` and enqueues an optional `video.failed` webhook.
    async fn force_fail_exhausted_video(
        &self,
        video_id: &str,
        error_message: &str,
        _updated_at: DateTime<Utc>,
        outbox: Option<&WebhookOutboxEntry>,
    ) -> CoreResult<()> {
        self.transition_video_status_with_outbox(
            video_id,
            VideoStatus::Failed,
            None,
            Some(error_message),
            outbox,
        )
        .await
    }

    /// Acquires a distributed or process-local maintenance leader lock (returns `None` when busy).
    async fn try_acquire_maintenance_leader(
        &self,
        _lock_key: i64,
    ) -> CoreResult<Option<Box<dyn MaintenanceLockGuard>>> {
        Err(CoreError::Unsupported(
            "try_acquire_maintenance_leader is not supported on this metadata store".into(),
        ))
    }

    /// Loads an explicit [`TenantQuotaPolicy`] row for `tenant_id` (`"*"` for global default).
    async fn get_tenant_quota(&self, _tenant_id: &str) -> CoreResult<Option<TenantQuotaPolicy>> {
        Err(CoreError::Unsupported(
            "tenant_quotas registry is not supported on this metadata store".into(),
        ))
    }

    /// Resolves the effective [`TenantQuotaPolicy`] for `tenant_id`, falling back to `"*"` if present.
    async fn resolve_effective_tenant_quota(
        &self,
        tenant_id: Option<&str>,
    ) -> CoreResult<Option<TenantQuotaPolicy>> {
        if let Some(tid) = tenant_id.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(specific) = self.get_tenant_quota(tid).await? {
                return Ok(Some(specific));
            }
        }
        self.get_tenant_quota("*").await
    }

    /// Lists all configured [`TenantQuotaPolicy`] rows ordered by `tenant_id`.
    async fn list_tenant_quotas(&self) -> CoreResult<Vec<TenantQuotaPolicy>> {
        Err(CoreError::Unsupported(
            "tenant_quotas registry is not supported on this metadata store".into(),
        ))
    }

    /// Creates or updates a [`TenantQuotaPolicy`] for `policy.tenant_id`.
    async fn upsert_tenant_quota(
        &self,
        _policy: &TenantQuotaPolicy,
    ) -> CoreResult<TenantQuotaPolicy> {
        Err(CoreError::Unsupported(
            "tenant_quotas registry is not supported on this metadata store".into(),
        ))
    }

    /// Deletes a custom [`TenantQuotaPolicy`] row for `tenant_id`, returning `true` if a row existed.
    async fn delete_tenant_quota(&self, _tenant_id: &str) -> CoreResult<bool> {
        Err(CoreError::Unsupported(
            "tenant_quotas registry is not supported on this metadata store".into(),
        ))
    }

    /// Computes current storage bytes, active uploads, and active jobs for `tenant_id`.
    async fn get_tenant_usage(&self, _tenant_id: &str) -> CoreResult<TenantUsageSummary> {
        Err(CoreError::Unsupported(
            "tenant usage tracking is not supported on this metadata store".into(),
        ))
    }

    /// Atomically checks the tenant's effective quota and inserts `asset` + `upload` (and optional `idempotency`),
    /// returning `Ok(Some(existing))` on idempotency hit without double-counting quota.
    async fn check_and_reserve_tenant_quota(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: Option<&IdempotencyRecord>,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        match idempotency {
            Some(record) => self.create_video_idempotent(asset, upload, record).await,
            None => {
                self.create_video(asset, upload).await?;
                Ok(None)
            }
        }
    }

    /// Recomputes `tenant_usage_counters.used_storage_bytes` from authoritative active rows.
    async fn reconcile_tenant_usage_counters(&self, _now: DateTime<Utc>) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "reconcile_tenant_usage_counters is not supported on this metadata store".into(),
        ))
    }

    /// Atomically verifies the active worker lease and commits all video completion artifacts,
    /// `VideoStatus::Ready`, and optional `WebhookOutboxEntry` in a single transaction.
    async fn finalize_leased_video_artifacts(
        &self,
        _input: &FinalizeVideoCompletion<'_>,
    ) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "finalize_leased_video_artifacts is not supported on this metadata store".into(),
        ))
    }
}

/// Input parameters for [`MetadataStore::finalize_leased_video_artifacts`].
pub struct FinalizeVideoCompletion<'a> {
    pub job_id: &'a str,
    pub worker_id: &'a str,
    pub attempt: i32,
    pub expected_dispatch_generation: Option<u32>,
    pub video_id: &'a str,
    pub duration_secs: f64,
    pub source_width: u32,
    pub source_height: u32,
    pub has_dash: bool,
    pub encryption_mode: &'a str,
    pub storyboard_vtt_key: Option<&'a str>,
    pub renditions: &'a [Rendition],
    pub stage_timings_ms: &'a std::collections::HashMap<String, u64>,
    pub outbox_entry: Option<&'a WebhookOutboxEntry>,
}

/// Outcome returned by [`JobQueue::heartbeat_checked`] indicating whether a leased job should
/// continue executing or abort due to remote cancellation/deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeartbeatOutcome {
    Continue,
    CancelRequested,
}

/// Port for durable transcode job queueing and lease-based worker execution.
#[async_trait]
pub trait JobQueue: Send + Sync {
    async fn enqueue(&self, video_id: &str, max_attempts: u32) -> CoreResult<String>;
    /// Atomically checks per-tenant `max_active_jobs` quota, transitions `video_id` from
    /// `uploading` to `queued`, and inserts a pending transcode job. Returns `Ok(None)` when
    /// the video is already `ready`, `processing`, or `queued` with an existing active job.
    async fn enqueue_admitted_job(
        &self,
        video_id: &str,
        max_attempts: u32,
    ) -> CoreResult<Option<String>> {
        self.enqueue(video_id, max_attempts).await.map(Some)
    }
    async fn claim_next(
        &self,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>>;
    /// Claims a specific `job_id` atomically for single-shot compute execution (`--mode worker-once`).
    async fn claim_job_by_id(
        &self,
        _job_id: &str,
        _worker_id: &str,
        _lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>> {
        Err(CoreError::Unsupported(
            "claim_job_by_id is not supported on this job queue".into(),
        ))
    }
    /// Looks up a single durable job record by `job_id` without modifying its lease state.
    async fn get_job(&self, _job_id: &str) -> CoreResult<Option<TranscodeJob>> {
        Err(CoreError::Unsupported(
            "get_job is not supported on this job queue".into(),
        ))
    }
    async fn heartbeat(&self, job_id: &str, worker_id: &str, lease_secs: i64) -> CoreResult<()>;
    /// Renews the worker lease for `job_id` and checks whether the parent video was deleted or
    /// cancelled remotely, returning [`HeartbeatOutcome::CancelRequested`] if so.
    async fn heartbeat_checked(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<HeartbeatOutcome> {
        self.heartbeat(job_id, worker_id, lease_secs)
            .await
            .map(|()| HeartbeatOutcome::Continue)
    }
    /// Lease-fenced heartbeat enforcing expected `(attempt, dispatch_generation)` when provided.
    async fn heartbeat_checked_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
        _expected_attempt: Option<u32>,
        _expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<HeartbeatOutcome> {
        self.heartbeat_checked(job_id, worker_id, lease_secs).await
    }
    async fn complete(&self, job_id: &str, worker_id: &str) -> CoreResult<()>;
    /// Lease-fenced completion enforcing expected `(attempt, dispatch_generation)` when provided.
    async fn complete_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        _expected_attempt: Option<u32>,
        _expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.complete(job_id, worker_id).await
    }
    async fn fail(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
    ) -> CoreResult<()>;
    /// Records a job failure, immediately transitioning to `dead` when `retryable == false`
    /// even if `attempts < max_attempts`.
    async fn fail_with_options(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
        _retryable: bool,
    ) -> CoreResult<()> {
        self.fail(job_id, worker_id, error, retry_after_secs).await
    }
    /// Lease-fenced failure transition enforcing expected `(attempt, dispatch_generation)` when provided.
    #[allow(clippy::too_many_arguments)]
    async fn fail_with_options_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
        retryable: bool,
        _expected_attempt: Option<u32>,
        _expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.fail_with_options(job_id, worker_id, error, retry_after_secs, retryable)
            .await
    }
    /// Releases a claimed lease cleanly back to `pending` (for SIGTERM / Spot / disk deferral)
    /// without consuming a retry attempt.
    async fn release_lease(&self, _job_id: &str, _worker_id: &str) -> CoreResult<()> {
        Err(CoreError::Unsupported(
            "release_lease is not supported on this job queue".into(),
        ))
    }
    /// Releases a claimed lease cleanly back to `pending`, deferring re-claim by `delay`.
    async fn release_lease_after(
        &self,
        job_id: &str,
        worker_id: &str,
        _delay: Duration,
    ) -> CoreResult<()> {
        self.release_lease(job_id, worker_id).await
    }
    /// Lease-fenced release enforcing expected `(attempt, dispatch_generation)` when provided.
    async fn release_lease_after_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: Duration,
        _expected_attempt: Option<u32>,
        _expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.release_lease_after(job_id, worker_id, delay).await
    }
    /// Waits up to `max_wait` for a newly enqueued job signal (push wake via `LISTEN/NOTIFY` or fallback sleep).
    async fn wait_until_ready(&self, max_wait: Duration) {
        tokio::time::sleep(max_wait).await;
    }

    /// Sweeps expired `leased` jobs: re-queues those with remaining attempts and dead-letters exhausted ones.
    async fn reclaim_or_deadletter_expired_leases(
        &self,
        _now: DateTime<Utc>,
        _retry_after_secs: i64,
    ) -> CoreResult<ExpiredLeaseSweepReport> {
        Err(CoreError::Unsupported(
            "reclaim_or_deadletter_expired_leases is not supported on this job queue".into(),
        ))
    }

    /// Atomically transitions a leased `'full'`/`'split'` parent job to `'completed'` (`job_kind = 'split'`)
    /// and inserts `N` pending `'chunk'` sub-jobs while keeping `videos.status = 'processing'`.
    async fn enqueue_chunk_fanout(
        &self,
        _parent_job_id: &str,
        _worker_id: &str,
        _expected_attempt: u32,
        _parent_meta_json: Option<&str>,
        _chunks: &[ChunkFanoutItem],
    ) -> CoreResult<Vec<TranscodeJob>> {
        Err(CoreError::Unsupported(
            "distributed chunk fan-out is not supported on this job queue".into(),
        ))
    }

    async fn enqueue_chunk_fanout_fenced(
        &self,
        parent_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        _expected_dispatch_generation: Option<u32>,
        parent_meta_json: Option<&str>,
        chunks: &[ChunkFanoutItem],
    ) -> CoreResult<Vec<TranscodeJob>> {
        self.enqueue_chunk_fanout(
            parent_job_id,
            worker_id,
            expected_attempt,
            parent_meta_json,
            chunks,
        )
        .await
    }

    /// Atomically marks a leased `'chunk'` job completed with `chunk_meta_json` and, when all
    /// sibling `'chunk'` jobs sharing `parent_job_id` are completed, atomically inserts 1 `'stitch'`
    /// job guarded by `idx_jobs_unique_stitch_per_parent`.
    async fn try_complete_chunk_and_enqueue_stitch(
        &self,
        _chunk_job_id: &str,
        _worker_id: &str,
        _expected_attempt: u32,
        _chunk_meta_json: &str,
    ) -> CoreResult<Option<TranscodeJob>> {
        Err(CoreError::Unsupported(
            "distributed chunk fan-in is not supported on this job queue".into(),
        ))
    }

    async fn try_complete_chunk_and_enqueue_stitch_fenced(
        &self,
        chunk_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        _expected_dispatch_generation: Option<u32>,
        chunk_meta_json: &str,
    ) -> CoreResult<Option<TranscodeJob>> {
        self.try_complete_chunk_and_enqueue_stitch(
            chunk_job_id,
            worker_id,
            expected_attempt,
            chunk_meta_json,
        )
        .await
    }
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

/// Port for request authentication and tenant scoping.
#[async_trait]
pub trait AuthPolicy: Send + Sync {
    async fn authorize(&self, ctx: AuthContext) -> CoreResult<TenantScope>;

    /// Returns `true` if this policy enforces authentication/tenant/role checks.
    ///
    /// Returns `false` only for [`AllowAllAuthPolicy`] so custom injected policies cannot be
    /// bypassed when `config.auth.mode == AuthMode::Disabled`.
    fn is_enforced(&self) -> bool {
        true
    }
    /// Returns an optional `Any` handle for concrete policy downcasting (ISP).
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }
}

/// Default permissive [`AuthPolicy`] allowing unauthenticated single-tenant MVP access.
#[derive(Debug, Clone, Copy, Default)]
pub struct AllowAllAuthPolicy;

#[async_trait]
impl AuthPolicy for AllowAllAuthPolicy {
    async fn authorize(&self, _ctx: AuthContext) -> CoreResult<TenantScope> {
        Ok(TenantScope::default())
    }

    fn is_enforced(&self) -> bool {
        false
    }
}

/// Port for delivering asynchronous video lifecycle webhook events.
#[async_trait]
pub trait WebhookNotifier: Send + Sync {
    async fn notify(&self, event: WebhookEvent) -> CoreResult<()>;

    /// Performs a single non-retrying delivery attempt; used by `OutboxDispatcher`.
    async fn deliver_once(&self, event: WebhookEvent) -> CoreResult<()> {
        self.notify(event).await
    }
}

/// No-op [`WebhookNotifier`] used when webhook delivery is disabled.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopWebhookNotifier;

#[async_trait]
impl WebhookNotifier for NoopWebhookNotifier {
    async fn notify(&self, _event: WebhookEvent) -> CoreResult<()> {
        Ok(())
    }
}

/// Structured diagnostic log entry captured from server and API runtime events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosticLogEntry {
    pub timestamp: DateTime<Utc>,
    pub level: String,
    pub target: String,
    pub message: String,
}

/// Port for recording and querying recent runtime diagnostic log entries.
pub trait DiagnosticsLogStore: Send + Sync {
    fn push(&self, entry: DiagnosticLogEntry);
    fn recent(&self, limit: usize) -> Vec<DiagnosticLogEntry>;
}

/// No-op [`DiagnosticsLogStore`] used when in-memory log capture is disabled.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopDiagnosticsLogStore;

impl DiagnosticsLogStore for NoopDiagnosticsLogStore {
    fn push(&self, _entry: DiagnosticLogEntry) {}

    fn recent(&self, _limit: usize) -> Vec<DiagnosticLogEntry> {
        Vec::new()
    }
}

/// Composite cache key identifying a packaged manifest variant for a video.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ManifestCacheKey {
    pub video_id: String,
    pub artifact_path: String,
    pub variant_key: String,
}

/// Cached manifest response payload with precomputed ETag and metadata.
#[derive(Debug, Clone)]
pub struct CachedManifest {
    pub body: Arc<str>,
    pub etag: String,
    pub content_type: &'static str,
    pub manifest_mode: ManifestMode,
}

/// Port for caching rendered manifest payloads in memory or external stores.
pub trait ManifestCache: Send + Sync {
    fn get(&self, key: &ManifestCacheKey) -> Option<CachedManifest>;
    fn put(&self, key: ManifestCacheKey, value: CachedManifest);
    /// Returns the current invalidation generation for `video_id`.
    ///
    /// Callers filling the cache after an async read should snapshot this generation beforehand
    /// and write via [`Self::put_if_unchanged`] so concurrent invalidations are never overwritten.
    fn generation(&self, _video_id: &str) -> u64 {
        0
    }
    /// Stores `value` only if `video_id`'s invalidation generation still equals `expected_generation`.
    fn put_if_unchanged(
        &self,
        key: ManifestCacheKey,
        value: CachedManifest,
        expected_generation: u64,
    ) {
        if self.generation(&key.video_id) == expected_generation {
            self.put(key, value);
        }
    }
    fn invalidate_video(&self, video_id: &str);
    /// Clears all cached manifests and bumps the global epoch to prevent stale concurrent fills.
    fn invalidate_all(&self) {}
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }
}

/// No-op [`ManifestCache`] used when manifest caching is disabled or in unit tests.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopManifestCache;

impl ManifestCache for NoopManifestCache {
    fn get(&self, _key: &ManifestCacheKey) -> Option<CachedManifest> {
        None
    }

    fn put(&self, _key: ManifestCacheKey, _value: CachedManifest) {}

    fn invalidate_video(&self, _video_id: &str) {}
}

/// Lightweight metadata summary cached for ready VOD videos on the hot playback path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadyVideoSummary {
    pub tenant_id: Option<String>,
    pub manifest_mode: ManifestMode,
    pub has_dash: bool,
    pub storage_location: String,
}

/// Port for caching ready VOD video status summaries to eliminate per-segment DB lookups.
pub trait ReadyStatusCache: Send + Sync {
    fn get(&self, video_id: &str) -> Option<Arc<ReadyVideoSummary>>;
    fn put(&self, video_id: &str, summary: Arc<ReadyVideoSummary>);
    /// Returns the current invalidation generation for `video_id`.
    ///
    /// Callers filling the cache after an async DB lookup should snapshot this generation beforehand
    /// and write via [`Self::put_if_unchanged`] so concurrent invalidations cannot be resurrected.
    fn generation(&self, _video_id: &str) -> u64 {
        0
    }
    /// Stores `summary` only if `video_id`'s invalidation generation still equals `expected_generation`.
    fn put_if_unchanged(
        &self,
        video_id: &str,
        summary: Arc<ReadyVideoSummary>,
        expected_generation: u64,
    ) {
        if self.generation(video_id) == expected_generation {
            self.put(video_id, summary);
        }
    }
    fn invalidate(&self, video_id: &str);
    fn invalidate_all(&self) {}
}

/// No-op [`ReadyStatusCache`] used when ready-status caching is disabled or in unit tests.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopReadyStatusCache;

impl ReadyStatusCache for NoopReadyStatusCache {
    fn get(&self, _video_id: &str) -> Option<Arc<ReadyVideoSummary>> {
        None
    }

    fn put(&self, _video_id: &str, _summary: Arc<ReadyVideoSummary>) {}

    fn invalidate(&self, _video_id: &str) {}
}

/// Port for signing CDN/edge URLs when redirecting segment requests to public storage/CDN origins.
#[async_trait]
pub trait EdgeUrlSigner: Send + Sync {
    async fn sign_url(&self, raw_url: &str, expires_in_secs: u64) -> CoreResult<String>;
    /// Optionally generates a deterministic prefix-scoped signed query string (e.g. CloudFront
    /// custom policy on `https://cdn.example.com/videos/<id>/cmaf/*`) valid for all files under
    /// that prefix during the bucket window.
    async fn sign_prefix_query(
        &self,
        _raw_prefix_wildcard_url: &str,
        _expires_in_secs: u64,
        _bucket_secs: u64,
    ) -> CoreResult<Option<String>> {
        Ok(None)
    }
    /// Applies a signed query string returned by [`Self::sign_prefix_query`] onto a target URL.
    fn apply_prefix_query(&self, raw_url: &str, prefix_query: &str) -> String {
        let trimmed = raw_url.trim();
        let q = prefix_query.trim().trim_start_matches(['?', '&']);
        if q.is_empty() {
            trimmed.to_string()
        } else if trimmed.contains('?') {
            format!("{trimmed}&{q}")
        } else {
            format!("{trimmed}?{q}")
        }
    }
    /// Returns `true` when returned URLs embed per-request expiring credentials and MUST NOT be
    /// cached publicly (`Cache-Control: private, no-store`).
    fn is_per_request_signed(&self) -> bool {
        false
    }
    /// Returns `true` when this signer actively signs URLs (returns `false` for [`NoopEdgeUrlSigner`]).
    fn is_active(&self) -> bool {
        true
    }
    /// Returns `true` when this signer supports wildcard prefix signing via [`Self::sign_prefix_query`].
    fn supports_prefix_signing(&self) -> bool {
        false
    }
}

/// Default pass-through [`EdgeUrlSigner`] that returns the unsigned public URL unchanged.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopEdgeUrlSigner;

#[async_trait]
impl EdgeUrlSigner for NoopEdgeUrlSigner {
    async fn sign_url(&self, raw_url: &str, _expires_in_secs: u64) -> CoreResult<String> {
        Ok(raw_url.to_string())
    }

    fn is_active(&self) -> bool {
        false
    }
}

/// Sealed AEAD/envelope ciphertext payload stored on disk or in database secret columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncryptedSecret {
    pub provider: String,
    pub key_id: String,
    pub algorithm: String,
    pub nonce_b64: String,
    pub ciphertext_b64: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wrapped_dek_b64: Option<String>,
}

/// Port for envelope encryption/decryption of stored storage credentials and signing keys.
#[async_trait]
pub trait SecretCipher: Send + Sync {
    fn provider_name(&self) -> &'static str;
    async fn encrypt(&self, context: &str, plaintext: &[u8]) -> CoreResult<EncryptedSecret>;
    async fn decrypt(&self, context: &str, blob: &EncryptedSecret) -> CoreResult<Vec<u8>>;
}

/// Port for recording runtime HTTP, cache, upload, transcode, queue, and outbox metrics.
pub trait MetricsRecorder: Send + Sync {
    fn record_http_request(&self, _route: &str, _status: u16, _duration_secs: f64) {}
    fn record_cache_lookup(&self, _cache: &str, _hit: bool) {}
    fn record_rate_limit_rejected(&self, _scope_kind: &str) {}
    fn record_upload_bytes(&self, _method: &str, _bytes: u64) {}
    fn record_transcode_job(&self, _status: &str, _encoder: &str, _duration_secs: Option<f64>) {}
    fn record_queue_claim_wait(&self, _wait_secs: f64) {}
    fn record_webhook_outbox(&self, _outcome: &str) {}
    fn record_compute_dispatch(&self, _executor: &str, _outcome: &str) {}
    fn record_storage_error(&self, _op: &str) {}
    fn record_worker_staging_pressure(&self, _under_pressure: bool) {}
    fn record_worker_job_active(&self, _active: bool) {}
    fn record_worker_disk_deferral(&self) {}
    fn record_upload_resumed(&self, _bytes_saved: u64) {}
    fn record_expired_upload_reaped(&self) {}
    fn record_deletion_job(&self, _outcome: &str, _reclaimed_bytes: u64) {}
    fn record_manifest_singleflight_coalesced(&self) {}
    fn render_prometheus(&self) -> String {
        String::new()
    }
}

/// Default no-op [`MetricsRecorder`] for lightweight test harnesses and CLI defaults.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopMetricsRecorder;

impl MetricsRecorder for NoopMetricsRecorder {}

/// Runtime Cloudflare R2 configuration supplied dynamically via control-plane API or UI.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeR2Config {
    pub account_id: Option<String>,
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub public_base_url: Option<String>,
    #[serde(default)]
    pub delete_raw_after_ready: bool,
}

impl std::fmt::Debug for RuntimeR2Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeR2Config")
            .field("account_id", &self.account_id)
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("access_key_id", &mask_secret(&self.access_key_id))
            .field("secret_access_key", &"[redacted]")
            .field("public_base_url", &self.public_base_url)
            .field("delete_raw_after_ready", &self.delete_raw_after_ready)
            .finish()
    }
}

/// Non-secret summary of runtime Cloudflare R2 connection status.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct R2StatusSummary {
    pub configured: bool,
    pub bucket: Option<String>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub public_base_url: Option<String>,
    pub access_key_id_masked: Option<String>,
    #[serde(default)]
    pub delete_raw_after_ready: bool,
    pub last_verified_at: Option<DateTime<Utc>>,
}

/// Non-secret summary of active primary and external storage backends.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageRuntimeStatus {
    pub default_backend: String,
    pub active_upload_target: String,
    pub available_targets: Vec<String>,
    #[serde(default)]
    pub presigned_targets: Vec<String>,
    pub r2: R2StatusSummary,
}

/// Masks a credential identifier showing at most its first 4 and last 4 characters.
pub fn mask_secret(raw: &str) -> String {
    let trimmed = raw.trim();
    let len = trimmed.chars().count();
    if len <= 8 {
        return "*".repeat(len.max(4));
    }
    let prefix: String = trimmed.chars().take(4).collect();
    let suffix: String = trimmed
        .chars()
        .rev()
        .take(4)
        .collect::<String>()
        .chars()
        .rev()
        .collect();
    format!("{prefix}...{suffix}")
}

/// Per-profile edge delivery & upload mode metadata resolved dynamically by [`StorageResolver`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageDeliveryHints {
    pub upload_mode: Option<String>,
    pub edge_delivery: Option<String>,
    pub signed_url_ttl_secs: Option<u64>,
    pub public_base_url: Option<String>,
}

/// Port resolving storage backends per video `storage_location` (`"local"`, `"s3"`, `"r2"`,
/// or named multi-tenant BYOS profile IDs) and managing optional runtime connectivity.
#[async_trait]
pub trait StorageResolver: Send + Sync {
    fn default_upload_location(&self) -> String;
    /// Resolves the default upload profile ID for an authenticated tenant (or global fallback).
    fn default_upload_location_for_tenant(&self, _tenant_id: Option<&str>) -> String {
        self.default_upload_location()
    }
    fn resolve(&self, location: &str) -> CoreResult<Arc<dyn StorageBackend>>;
    /// Resolves `location` while enforcing tenant ownership for BYOS profiles (`tenant_id`).
    fn resolve_for_tenant(
        &self,
        location: &str,
        _tenant_id: Option<&str>,
    ) -> CoreResult<Arc<dyn StorageBackend>> {
        self.resolve(location)
    }
    /// Resolves `location` for trusted background system tasks (worker sweeps/purges) without
    /// enforcing a caller-tenant ownership guard.
    fn resolve_internal(&self, location: &str) -> CoreResult<Arc<dyn StorageBackend>> {
        self.resolve(location)
    }
    /// Reloads profile state from backing cluster store when present.
    async fn sync_from_store(&self) -> CoreResult<()> {
        Ok(())
    }
    /// Returns optional control-plane profile registry capability via ISP.
    fn as_profile_registry(&self) -> Option<&dyn StorageProfileRegistry> {
        None
    }
    /// Returns optional shared secret cipher for encrypting control-plane credentials.
    fn secret_cipher(&self) -> Option<Arc<dyn SecretCipher>> {
        None
    }
    fn status(&self) -> StorageRuntimeStatus;
    fn delete_raw_after_ready(&self, _location: &str) -> Option<bool> {
        None
    }
    /// Returns optional per-profile edge delivery / upload mode / TTL settings.
    fn profile_delivery_hints(&self, _location: &str) -> Option<StorageDeliveryHints> {
        None
    }
    fn supports_presigned(&self, location: &str) -> bool {
        let normalized = location.trim().to_ascii_lowercase();
        self.status()
            .presigned_targets
            .iter()
            .any(|t| t == &normalized)
    }
    async fn set_active_upload_target(&self, target: &str) -> CoreResult<StorageRuntimeStatus> {
        let normalized = target.trim().to_ascii_lowercase();
        let status = self.status();
        if status.active_upload_target == normalized {
            return Ok(status);
        }
        Err(CoreError::Validation(format!(
            "cannot switch active upload target to '{normalized}' on static storage resolver"
        )))
    }
    async fn test_r2_connection(&self, _cfg: &RuntimeR2Config) -> CoreResult<u64> {
        Err(CoreError::Validation(
            "runtime R2 storage configuration is not enabled".to_string(),
        ))
    }
    async fn configure_r2(
        &self,
        _cfg: RuntimeR2Config,
        _make_active: bool,
    ) -> CoreResult<StorageRuntimeStatus> {
        Err(CoreError::Validation(
            "runtime R2 storage configuration is not enabled".to_string(),
        ))
    }
    async fn clear_r2(&self) -> CoreResult<StorageRuntimeStatus> {
        Err(CoreError::Validation(
            "runtime R2 storage configuration is not enabled".to_string(),
        ))
    }
    /// Returns in-memory public/endpoint origins from active storage backends & profiles
    /// for dynamic `Content-Security-Policy` header synthesis without DB roundtrips.
    fn active_storage_origins(&self) -> Vec<String> {
        Vec::new()
    }
}

/// Interface-segregated control-plane port for managing named global and tenant BYOS storage profiles.
#[async_trait]
pub trait StorageProfileRegistry: Send + Sync {
    async fn list_profiles(
        &self,
        scope: &TenantScope,
        auth_enforced: bool,
    ) -> CoreResult<Vec<StorageProfileSummary>>;
    async fn upsert_profile(
        &self,
        input: StorageProfileInput,
        expected_version: Option<i64>,
    ) -> CoreResult<StorageProfileSummary>;
    async fn update_profile_settings(
        &self,
        id: &str,
        patch: StorageProfileSettingsPatch,
        actor_tenant: Option<&str>,
    ) -> CoreResult<StorageProfileSummary>;
    async fn delete_profile(
        &self,
        id: &str,
        scope: &TenantScope,
        auth_enforced: bool,
    ) -> CoreResult<()>;
    async fn test_profile_connection(&self, input: &StorageProfileInput) -> CoreResult<u64>;
    async fn set_default_profile(
        &self,
        id: &str,
        tenant_id: Option<&str>,
    ) -> CoreResult<StorageProfileSummary>;
    /// Validates and constructs the backend for a full profile input without mutating state.
    async fn preflight_profile_input(&self, _input: &StorageProfileInput) -> CoreResult<()> {
        Ok(())
    }
    /// Validates and constructs the backend for a partial profile patch without mutating state.
    async fn preflight_profile_patch(
        &self,
        _id: &str,
        _patch: &StorageProfileSettingsPatch,
    ) -> CoreResult<()> {
        Ok(())
    }
}

/// Cross-pod control-plane cluster synchronization event published over [`ClusterControlBus`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClusterEvent {
    StorageProfileChanged { profile_id: String, version: i64 },
    RuntimePolicyChanged { version: i64 },
    AuthPolicyChanged { version: i64 },
    ApiKeyRevoked { key_id: String },
    VideoInvalidated { video_id: String },
    VideoCancelled { video_id: String },
    ControlBusResynced,
}

/// Port for cross-pod cache invalidation, storage profile hot-reload, and job cancellation sync.
#[async_trait]
pub trait ClusterControlBus: Send + Sync {
    async fn publish(&self, event: ClusterEvent) -> CoreResult<()>;
    fn subscribe(&self) -> tokio::sync::broadcast::Receiver<ClusterEvent>;
}

/// Single-process / multi-runtime-in-process [`ClusterControlBus`] backed by `tokio::sync::broadcast`.
#[derive(Clone)]
pub struct InProcessControlBus {
    tx: tokio::sync::broadcast::Sender<ClusterEvent>,
}

impl Default for InProcessControlBus {
    fn default() -> Self {
        let (tx, _) = tokio::sync::broadcast::channel(512);
        Self { tx }
    }
}

impl std::fmt::Debug for InProcessControlBus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessControlBus").finish()
    }
}

#[async_trait]
impl ClusterControlBus for InProcessControlBus {
    async fn publish(&self, event: ClusterEvent) -> CoreResult<()> {
        let _ = self.tx.send(event);
        Ok(())
    }

    fn subscribe(&self) -> tokio::sync::broadcast::Receiver<ClusterEvent> {
        self.tx.subscribe()
    }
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

fn statvfs_block_size(f_frsize: u64, f_bsize: u64) -> u64 {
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

fn existing_ancestor(path: &Path) -> Option<&Path> {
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

/// Non-blocking port for pushing newly queued transcode jobs to external compute backends.
#[async_trait]
pub trait JobDispatcherPort: Send + Sync {
    /// Asynchronously dispatches `req` to the executor configured by `spec` after a job
    /// has been durably committed to the queue. Never blocks or fails the caller.
    fn notify_job_enqueued(&self, spec: ComputeAttachmentSpec, req: ComputeDispatchRequest);
}

/// No-op [`JobDispatcherPort`] used in tests or API deployments without eager push dispatch.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopJobDispatcher;

impl JobDispatcherPort for NoopJobDispatcher {
    fn notify_job_enqueued(&self, _spec: ComputeAttachmentSpec, _req: ComputeDispatchRequest) {}
}

/// Strategy port for dispatching transcode execution onto Embedded workers, EKS K8s Jobs, ECS Tasks, or webhooks.
#[async_trait]
pub trait ComputeExecutor: Send + Sync {
    fn executor_name(&self) -> &'static str;
    async fn dispatch_job(&self, req: ComputeDispatchRequest)
        -> CoreResult<ComputeDispatchReceipt>;
}

/// Pluggable key management / encryption key issuer wiring [`EncryptionSpec`] cleanly.
#[async_trait]
pub trait EncryptionKeyProvider: Send + Sync {
    async fn issue_key(&self, video_id: &str, mode: &str)
        -> CoreResult<Option<MediaEncryptionKey>>;
}

/// Static single-backend [`StorageResolver`] used when only a primary [`StorageBackend`] is present.
#[derive(Clone)]
pub struct DefaultStorageResolver {
    primary: Arc<dyn StorageBackend>,
    location: String,
}

impl DefaultStorageResolver {
    /// Creates a [`DefaultStorageResolver`] serving a single static backend (`"local"` or `"s3"`).
    pub fn new(primary: Arc<dyn StorageBackend>, location: impl Into<String>) -> Self {
        let loc = location.into().trim().to_ascii_lowercase();
        let location = if loc.is_empty() {
            "local".to_string()
        } else {
            loc
        };
        Self { primary, location }
    }
}

#[async_trait]
impl StorageResolver for DefaultStorageResolver {
    fn default_upload_location(&self) -> String {
        self.location.clone()
    }

    fn resolve(&self, location: &str) -> CoreResult<Arc<dyn StorageBackend>> {
        let normalized = location.trim().to_ascii_lowercase();
        if normalized.is_empty() || normalized == self.location {
            return Ok(Arc::clone(&self.primary));
        }
        Err(CoreError::Validation(format!(
            "storage location '{location}' is not configured on this server"
        )))
    }

    fn status(&self) -> StorageRuntimeStatus {
        let presigned_targets = if self.location == "s3" {
            vec!["s3".to_string()]
        } else {
            Vec::new()
        };
        StorageRuntimeStatus {
            default_backend: self.location.clone(),
            active_upload_target: self.location.clone(),
            available_targets: vec![self.location.clone()],
            presigned_targets,
            r2: R2StatusSummary::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU8, Ordering};
    use std::sync::Arc;

    use super::*;

    #[tokio::test]
    async fn default_auth_and_noop_webhook_are_object_safe() {
        let auth: Arc<dyn AuthPolicy> = Arc::new(AllowAllAuthPolicy);
        let hook: Arc<dyn WebhookNotifier> = Arc::new(NoopWebhookNotifier);
        assert!(auth.authorize(AuthContext::default()).await.is_ok());
        assert!(hook
            .notify(WebhookEvent::ready("vid_1", None))
            .await
            .is_ok());
    }

    #[test]
    fn all_port_traits_compile_as_trait_objects() {
        let _storage: Option<Arc<dyn StorageBackend>> = None;
        let _metadata: Option<Arc<dyn MetadataStore>> = None;
        let _queue: Option<Arc<dyn JobQueue>> = None;
        let _inspector: Option<Arc<dyn MediaInspector>> = None;
        let _transcoder: Option<Arc<dyn TranscodeEngine>> = None;
        let _packager: Option<Arc<dyn Packager>> = None;
        let _auth: Option<Arc<dyn AuthPolicy>> = None;
        let _webhook: Option<Arc<dyn WebhookNotifier>> = None;
        let _diagnostics: Option<Arc<dyn DiagnosticsLogStore>> = None;
        let _manifest_cache: Option<Arc<dyn ManifestCache>> = None;
        let _ready_cache: Option<Arc<dyn ReadyStatusCache>> = None;
        let _url_signer: Option<Arc<dyn EdgeUrlSigner>> = None;
        let _metrics: Option<Arc<dyn MetricsRecorder>> = None;
        let _dispatcher: Option<Arc<dyn JobDispatcherPort>> = None;
    }

    #[test]
    fn noop_metrics_recorder_is_safe_and_empty() {
        let recorder = NoopMetricsRecorder;
        recorder.record_http_request("/v1/videos", 200, 0.012);
        recorder.record_cache_lookup("manifest", true);
        recorder.record_rate_limit_rejected("tenant");
        recorder.record_upload_bytes("tus", 1024);
        recorder.record_transcode_job("ready", "cpu", Some(1.5));
        recorder.record_queue_claim_wait(0.005);
        recorder.record_webhook_outbox("delivered");
        recorder.record_storage_error("put");
        assert!(recorder.render_prometheus().is_empty());
    }

    #[tokio::test]
    async fn noop_ready_cache_and_noop_url_signer_work_as_expected() {
        let ready_cache = NoopReadyStatusCache;
        assert!(ready_cache.get("vid_1").is_none());
        ready_cache.put(
            "vid_1",
            Arc::new(ReadyVideoSummary {
                tenant_id: Some("tenant_a".to_string()),
                manifest_mode: ManifestMode::Vod,
                has_dash: true,
                storage_location: "local".to_string(),
            }),
        );
        assert!(ready_cache.get("vid_1").is_none());
        assert_eq!(ready_cache.generation("vid_1"), 0);
        ready_cache.put_if_unchanged(
            "vid_1",
            Arc::new(ReadyVideoSummary {
                tenant_id: None,
                manifest_mode: ManifestMode::Vod,
                has_dash: false,
                storage_location: "local".to_string(),
            }),
            0,
        );
        assert!(ready_cache.get("vid_1").is_none());
        ready_cache.invalidate("vid_1");

        let signer = NoopEdgeUrlSigner;
        let signed = signer
            .sign_url("https://cdn.example.com/videos/vid_1/cmaf/seg.m4s", 300)
            .await
            .unwrap();
        assert_eq!(signed, "https://cdn.example.com/videos/vid_1/cmaf/seg.m4s");
    }

    #[test]
    fn noop_manifest_cache_returns_none_and_accepts_writes() {
        let cache = NoopManifestCache;
        let key = ManifestCacheKey {
            video_id: "vid_1".to_string(),
            artifact_path: "master.m3u8".to_string(),
            variant_key: "default".to_string(),
        };
        assert!(cache.get(&key).is_none());
        cache.put(
            key.clone(),
            CachedManifest {
                body: Arc::from("#EXTM3U\n"),
                etag: "\"abc\"".to_string(),
                content_type: "application/vnd.apple.mpegurl",
                manifest_mode: ManifestMode::Vod,
            },
        );
        assert!(cache.get(&key).is_none());
        cache.invalidate_video("vid_1");
    }

    #[test]
    fn noop_diagnostics_log_store_ignores_entries_and_returns_empty() {
        let store = NoopDiagnosticsLogStore;
        store.push(DiagnosticLogEntry {
            timestamp: Utc::now(),
            level: "INFO".to_string(),
            target: "stream_api::routes::streams".to_string(),
            message: "test".to_string(),
        });
        assert!(store.recent(10).is_empty());
    }

    #[test]
    fn webhook_event_constructors_populate_expected_fields() {
        let ready = WebhookEvent::ready("vid_123", Some("https://example.com/hook".into()));
        assert_eq!(ready.event_type, "video.ready");
        assert_eq!(ready.video_id, "vid_123");
        assert_eq!(ready.status, VideoStatus::Ready);
        assert_eq!(ready.error_message, None);
        assert_eq!(
            ready.override_url.as_deref(),
            Some("https://example.com/hook")
        );

        let failed = WebhookEvent::failed("vid_456", "ffprobe failed", None);
        assert_eq!(failed.event_type, "video.failed");
        assert_eq!(failed.video_id, "vid_456");
        assert_eq!(failed.status, VideoStatus::Failed);
        assert_eq!(failed.error_message.as_deref(), Some("ffprobe failed"));
        assert_eq!(failed.override_url, None);
    }

    #[test]
    fn progress_sink_invokes_thread_safe_callback() {
        let latest = Arc::new(AtomicU8::new(0));
        let latest_clone = Arc::clone(&latest);
        let sink: ProgressSink = Arc::new(move |pct| {
            latest_clone.store(pct, Ordering::SeqCst);
        });
        sink(75);
        assert_eq!(latest.load(Ordering::SeqCst), 75);
    }

    #[test]
    fn auth_context_and_tenant_scope_support_default_debug_clone() {
        let ctx = AuthContext::default();
        let cloned_ctx = ctx.clone();
        assert_eq!(ctx, cloned_ctx);
        assert!(!format!("{ctx:?}").is_empty());

        let scope = TenantScope::default();
        let cloned_scope = scope.clone();
        assert_eq!(scope, cloned_scope);
        assert!(!format!("{scope:?}").is_empty());

        let tenant_admin = TenantScope {
            tenant_id: Some("tenant-a".into()),
            subject: Some("sub-1".into()),
            roles: vec!["admin".into()],
        };
        assert!(!tenant_admin.is_global_admin());
        assert!(authorize_tenant_access(&tenant_admin, Some("tenant-a"), "video").is_ok());
        assert!(authorize_tenant_access(&tenant_admin, Some("tenant-b"), "video").is_err());
        assert!(authorize_tenant_access(&tenant_admin, None, "video").is_err());

        let global_admin = TenantScope {
            tenant_id: None,
            subject: Some("sub-root".into()),
            roles: vec!["admin".into()],
        };
        assert!(global_admin.is_global_admin());
        assert!(authorize_tenant_access(&global_admin, Some("tenant-b"), "video").is_ok());
    }

    #[test]
    fn os_staging_disk_probe_uses_f_frsize_over_f_bsize_and_rejects_relative_missing_ancestor() {
        // When f_bsize (64 KiB preferred I/O) exceeds f_frsize (4 KiB fragment size), POSIX
        // statvfs counts f_bavail/f_blocks in f_frsize units.
        assert_eq!(statvfs_block_size(4096, 65536), 4096);
        assert_eq!(statvfs_block_size(0, 8192), 8192);
        assert!(existing_ancestor(Path::new("nonexistent-dir-xyz/sub")).is_none());
        assert!(OsStagingDiskProbe
            .free_bytes(Path::new("nonexistent-dir-xyz/sub"))
            .is_err());
        assert!(OsStagingDiskProbe
            .total_bytes(Path::new("nonexistent-dir-xyz/sub"))
            .is_err());
    }
}
