//! Object/filesystem storage ports, ISP capability sub-traits, envelope encryption, and BYOS storage resolution.

use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::auth_ops::{BoxAsyncRead, ByteStream, TenantScope};
use crate::{
    CoreError, CoreResult, StorageProfileInput, StorageProfileSettingsPatch, StorageProfileSummary,
    UploadPartRecord,
};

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

/// Narrow ISP port for basic object read/write/stat/copy/delete operations.
#[async_trait]
pub trait StorageObjectIo: Send + Sync {
    async fn put_stream(&self, key: &str, reader: BoxAsyncRead) -> CoreResult<u64>;
    async fn put_bytes(&self, key: &str, bytes: Bytes) -> CoreResult<()>;
    async fn open_read(
        &self,
        key: &str,
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream>;
    async fn open_read_known_size(
        &self,
        key: &str,
        known_size: u64,
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream>;
    async fn stat(&self, key: &str) -> CoreResult<ObjectMeta>;
    async fn delete_prefix(&self, prefix: &str) -> CoreResult<()>;
    async fn copy_object(&self, src_key: &str, dst_key: &str) -> CoreResult<()>;
    fn local_file_path(&self, key: &str) -> Option<PathBuf>;
    fn public_url(&self, key: &str) -> Option<String>;
}

/// Narrow ISP port for generating direct presigned object-store URLs.
#[async_trait]
pub trait PresignedUrlStorage: Send + Sync {
    async fn presign_put(
        &self,
        key: &str,
        expires_in_secs: u64,
    ) -> CoreResult<Option<PresignedUploadTarget>>;
    async fn presign_get(&self, key: &str, expires_in_secs: u64) -> CoreResult<Option<String>>;
    async fn presign_get_for_edge(
        &self,
        key: &str,
        expires_in_secs: u64,
    ) -> CoreResult<Option<String>>;
}

/// Narrow ISP port for chunked/multipart upload lifecycle operations.
#[async_trait]
pub trait MultipartUploadStorage: Send + Sync {
    async fn init_upload(&self, upload_id: &str, target_key: &str) -> CoreResult<UploadHandle>;
    async fn append_upload_chunk(
        &self,
        handle: &UploadHandle,
        offset: u64,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64>;
    async fn append_upload_chunk_with_token(
        &self,
        handle: &UploadHandle,
        offset: u64,
        writer_token: &str,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64>;
    async fn rollback_upload_chunk(
        &self,
        handle: &UploadHandle,
        offset: u64,
        writer_token: Option<&str>,
    ) -> CoreResult<()>;
    async fn finalize_upload(&self, handle: &UploadHandle, target_key: &str) -> CoreResult<()>;
    async fn finalize_upload_from_parts(
        &self,
        handle: &UploadHandle,
        target_key: &str,
        parts: &[UploadPartRecord],
    ) -> CoreResult<()>;
    async fn abort_upload(&self, handle: &UploadHandle) -> CoreResult<()>;
    async fn init_multipart_upload(
        &self,
        key: &str,
        content_type: Option<&str>,
    ) -> CoreResult<Option<String>>;
    async fn presign_upload_part(
        &self,
        key: &str,
        multipart_upload_id: &str,
        part_number: u32,
        content_length: Option<u64>,
        expires_in_secs: u64,
    ) -> CoreResult<Option<SignedPartTarget>>;
    async fn complete_multipart_upload(
        &self,
        key: &str,
        multipart_upload_id: &str,
        parts: &[CompletedPartSpec],
    ) -> CoreResult<()>;
    async fn abort_multipart_upload_by_key(
        &self,
        key: &str,
        multipart_upload_id: &str,
    ) -> CoreResult<()>;
}

/// Narrow ISP port for reaping orphaned staging objects and measuring reclaimed storage bytes.
#[async_trait]
pub trait StagingGarbageCollector: Send + Sync {
    async fn cleanup_stale_staging(&self, older_than_secs: u64) -> CoreResult<u64>;
    async fn cleanup_stale_staging_excluding(
        &self,
        older_than_secs: u64,
        protected_prefixes: &[String],
    ) -> CoreResult<u64>;
    async fn delete_prefix_reclaimed_bytes(&self, prefix: &str) -> CoreResult<u64>;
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

#[async_trait]
impl<T: StorageBackend + ?Sized> StorageObjectIo for T {
    async fn put_stream(&self, key: &str, reader: BoxAsyncRead) -> CoreResult<u64> {
        StorageBackend::put_stream(self, key, reader).await
    }
    async fn put_bytes(&self, key: &str, bytes: Bytes) -> CoreResult<()> {
        StorageBackend::put_bytes(self, key, bytes).await
    }
    async fn open_read(
        &self,
        key: &str,
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
        StorageBackend::open_read(self, key, range).await
    }
    async fn open_read_known_size(
        &self,
        key: &str,
        known_size: u64,
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
        StorageBackend::open_read_known_size(self, key, known_size, range).await
    }
    async fn stat(&self, key: &str) -> CoreResult<ObjectMeta> {
        StorageBackend::stat(self, key).await
    }
    async fn delete_prefix(&self, prefix: &str) -> CoreResult<()> {
        StorageBackend::delete_prefix(self, prefix).await
    }
    async fn copy_object(&self, src_key: &str, dst_key: &str) -> CoreResult<()> {
        StorageBackend::copy_object(self, src_key, dst_key).await
    }
    fn local_file_path(&self, key: &str) -> Option<PathBuf> {
        StorageBackend::local_file_path(self, key)
    }
    fn public_url(&self, key: &str) -> Option<String> {
        StorageBackend::public_url(self, key)
    }
}

#[async_trait]
impl<T: StorageBackend + ?Sized> PresignedUrlStorage for T {
    async fn presign_put(
        &self,
        key: &str,
        expires_in_secs: u64,
    ) -> CoreResult<Option<PresignedUploadTarget>> {
        StorageBackend::presign_put(self, key, expires_in_secs).await
    }
    async fn presign_get(&self, key: &str, expires_in_secs: u64) -> CoreResult<Option<String>> {
        StorageBackend::presign_get(self, key, expires_in_secs).await
    }
    async fn presign_get_for_edge(
        &self,
        key: &str,
        expires_in_secs: u64,
    ) -> CoreResult<Option<String>> {
        StorageBackend::presign_get_for_edge(self, key, expires_in_secs).await
    }
}

#[async_trait]
impl<T: StorageBackend + ?Sized> MultipartUploadStorage for T {
    async fn init_upload(&self, upload_id: &str, target_key: &str) -> CoreResult<UploadHandle> {
        StorageBackend::init_upload(self, upload_id, target_key).await
    }
    async fn append_upload_chunk(
        &self,
        handle: &UploadHandle,
        offset: u64,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        StorageBackend::append_upload_chunk(self, handle, offset, reader).await
    }
    async fn append_upload_chunk_with_token(
        &self,
        handle: &UploadHandle,
        offset: u64,
        writer_token: &str,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        StorageBackend::append_upload_chunk_with_token(self, handle, offset, writer_token, reader)
            .await
    }
    async fn rollback_upload_chunk(
        &self,
        handle: &UploadHandle,
        offset: u64,
        writer_token: Option<&str>,
    ) -> CoreResult<()> {
        StorageBackend::rollback_upload_chunk(self, handle, offset, writer_token).await
    }
    async fn finalize_upload(&self, handle: &UploadHandle, target_key: &str) -> CoreResult<()> {
        StorageBackend::finalize_upload(self, handle, target_key).await
    }
    async fn finalize_upload_from_parts(
        &self,
        handle: &UploadHandle,
        target_key: &str,
        parts: &[UploadPartRecord],
    ) -> CoreResult<()> {
        StorageBackend::finalize_upload_from_parts(self, handle, target_key, parts).await
    }
    async fn abort_upload(&self, handle: &UploadHandle) -> CoreResult<()> {
        StorageBackend::abort_upload(self, handle).await
    }
    async fn init_multipart_upload(
        &self,
        key: &str,
        content_type: Option<&str>,
    ) -> CoreResult<Option<String>> {
        StorageBackend::init_multipart_upload(self, key, content_type).await
    }
    async fn presign_upload_part(
        &self,
        key: &str,
        multipart_upload_id: &str,
        part_number: u32,
        content_length: Option<u64>,
        expires_in_secs: u64,
    ) -> CoreResult<Option<SignedPartTarget>> {
        StorageBackend::presign_upload_part(
            self,
            key,
            multipart_upload_id,
            part_number,
            content_length,
            expires_in_secs,
        )
        .await
    }
    async fn complete_multipart_upload(
        &self,
        key: &str,
        multipart_upload_id: &str,
        parts: &[CompletedPartSpec],
    ) -> CoreResult<()> {
        StorageBackend::complete_multipart_upload(self, key, multipart_upload_id, parts).await
    }
    async fn abort_multipart_upload_by_key(
        &self,
        key: &str,
        multipart_upload_id: &str,
    ) -> CoreResult<()> {
        StorageBackend::abort_multipart_upload_by_key(self, key, multipart_upload_id).await
    }
}

#[async_trait]
impl<T: StorageBackend + ?Sized> StagingGarbageCollector for T {
    async fn cleanup_stale_staging(&self, older_than_secs: u64) -> CoreResult<u64> {
        StorageBackend::cleanup_stale_staging(self, older_than_secs).await
    }
    async fn cleanup_stale_staging_excluding(
        &self,
        older_than_secs: u64,
        protected_prefixes: &[String],
    ) -> CoreResult<u64> {
        StorageBackend::cleanup_stale_staging_excluding(self, older_than_secs, protected_prefixes)
            .await
    }
    async fn delete_prefix_reclaimed_bytes(&self, prefix: &str) -> CoreResult<u64> {
        StorageBackend::delete_prefix_reclaimed_bytes(self, prefix).await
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
