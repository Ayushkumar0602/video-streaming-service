//! OpenDAL-backed [`StorageBackend`] implementation for LocalFS and S3-compatible object stores.

pub mod aws_creds;
pub mod cipher;
pub mod cluster;
pub mod edge;
pub mod factory;
pub mod kms;
pub mod multipart;
pub mod playback_probe;
pub mod runtime;
pub mod ssrf;
mod upload;

use std::ops::{Range, RangeInclusive};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
pub use aws_creds::{AwsCredentialChain, ResolvedAwsCredentials};
use bytes::Bytes;
use chrono::{DateTime, Utc};
pub use cipher::{
    validate_cipher_for_config, EnvelopeSecretCipher, KmsKeyWrapper, LocalAesGcmCipher,
    NoopDevCipher,
};
pub use cluster::{probe_storage_roundtrip, ClusterStorageResolver};
pub use edge::{build_edge_url_signer, CloudFrontSignedUrlSigner, CloudflareHmacSigner};
pub use factory::{
    AzureBlobSasSigner, CustomObjectPresigner, GcsV4SignedUrlSigner, StorageProviderFactory,
};
use futures_util::StreamExt;
pub use kms::{
    build_kms_secret_cipher, AwsKmsCredentials, AwsKmsHttpWrapper, VaultTransitKmsWrapper,
};
pub use multipart::S3MultipartSigner;
use opendal::layers::{LoggingLayer, RetryLayer};
use opendal::services::{Fs, S3};
use opendal::{ErrorKind, OperationContext, Operator};
pub use playback_probe::probe_storage_playback_cors;
pub use runtime::RuntimeStorageResolver;
pub use ssrf::{
    build_ssrf_safe_http_client, build_ssrf_safe_http_transporter, ValidatedPublicDnsResolver,
};
use stream_core::{
    validate_webhook_target_url, BoxAsyncRead, ByteStream, CompletedPartSpec, CoreError,
    CoreResult, ObjectMeta, PresignedUploadTarget, SignedPartTarget, StorageBackend,
    StorageBackendKind, StorageConfig, UploadHandle, UploadPartRecord,
};
use tokio::io::AsyncReadExt;

use crate::upload::UploadCoordinator;

/// Bounded buffer size (64 KiB) used for streaming reads and writes.
pub(crate) const IO_CHUNK_SIZE: usize = 64 * 1024;

/// Uniform multipart upload part size (5 MiB) matching `upload.rs` (`5 MiB x 2` bounded buffers),
/// satisfying S3/R2 minimum 5 MiB part size while keeping per-stream memory bounded at 10 MiB.
pub(crate) const S3_MULTIPART_CHUNK_SIZE: usize = 5 * 1024 * 1024;
pub(crate) const S3_MULTIPART_CONCURRENT: usize = 2;

/// Object/filesystem storage adapter implementing [`StorageBackend`] via Apache OpenDAL.
#[derive(Clone, Debug)]
pub struct OpenDalStorage {
    op: Operator,
    local_root: Option<PathBuf>,
    backend: StorageBackendKind,
    public_base_url: Option<String>,
    upload: UploadCoordinator,
    custom_presigner: Option<Arc<dyn CustomObjectPresigner>>,
    s3_multipart: Option<Arc<S3MultipartSigner>>,
}

impl OpenDalStorage {
    /// Builds an [`OpenDalStorage`] instance from [`StorageConfig`].
    ///
    /// For [`StorageBackendKind::Local`], ensures `cfg.local_root` exists before initializing
    /// OpenDAL's filesystem backend. For [`StorageBackendKind::S3`], configures bucket, region,
    /// and optional custom endpoint while preserving standard AWS environment/credential lookup.
    pub async fn from_config(cfg: &StorageConfig) -> CoreResult<Self> {
        let public_base_url = cfg
            .public_base_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.trim_end_matches('/').to_string());

        let (base_op, local_root) = match cfg.backend {
            StorageBackendKind::Local => {
                let (op, root) = build_local_operator(cfg).await?;
                (op, Some(root))
            }
            StorageBackendKind::S3 => (build_s3_operator(cfg)?, None),
            StorageBackendKind::Azblob => (factory::build_azblob_operator_from_config(cfg)?, None),
            StorageBackendKind::Gcs => (factory::build_gcs_operator_from_config(cfg)?, None),
        };

        let base_op = if cfg.backend == StorageBackendKind::Local {
            base_op
        } else {
            let transport = build_ssrf_safe_http_transporter(None, cfg.allow_private_endpoints)?;
            base_op.with_context(OperationContext::new().with_http_transport(transport))
        };

        let op = base_op
            .layer(LoggingLayer::default())
            .layer(RetryLayer::default());

        let upload = UploadCoordinator::new(cfg.backend, op.clone(), local_root.clone())?;
        let custom_presigner = factory::build_custom_presigner_from_config(cfg)?;
        let s3_multipart = build_s3_multipart_from_config(cfg);

        Ok(Self {
            op,
            local_root,
            backend: cfg.backend,
            public_base_url,
            upload,
            custom_presigner,
            s3_multipart,
        })
    }

    /// Builds an S3-compatible [`OpenDalStorage`] instance (such as Cloudflare R2) with explicit
    /// credentials, disabling EC2 IMDS and default AWS profile fallback so EC2 IAM roles cannot leak.
    ///
    /// Enforces socket-level anti-SSRF DNS validation on all HTTP calls by default.
    pub fn from_s3_credentials(
        bucket: &str,
        region: &str,
        endpoint: &str,
        access_key_id: &str,
        secret_access_key: &str,
        public_base_url: Option<&str>,
    ) -> CoreResult<Self> {
        Self::from_s3_credentials_with_options(
            bucket,
            region,
            endpoint,
            access_key_id,
            secret_access_key,
            public_base_url,
            false,
        )
    }

    /// Builds an S3-compatible [`OpenDalStorage`] instance with explicit SSRF private-endpoint policy.
    pub fn from_s3_credentials_with_options(
        bucket: &str,
        region: &str,
        endpoint: &str,
        access_key_id: &str,
        secret_access_key: &str,
        public_base_url: Option<&str>,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let bucket = bucket.trim();
        let endpoint = endpoint.trim();
        let region = region.trim();
        let access_key_id = access_key_id.trim();
        let secret_access_key = secret_access_key.trim();

        if bucket.is_empty() {
            return Err(CoreError::Validation("bucket must not be empty".into()));
        }
        if endpoint.is_empty() {
            return Err(CoreError::Validation("endpoint must not be empty".into()));
        }
        if access_key_id.is_empty() || secret_access_key.is_empty() {
            return Err(CoreError::Validation(
                "access_key_id and secret_access_key must not be empty".into(),
            ));
        }
        validate_webhook_target_url("s3.endpoint", endpoint, allow_private_endpoints)?;

        let effective_region = if region.is_empty() { "auto" } else { region };
        let builder = S3::default()
            .bucket(bucket)
            .endpoint(endpoint)
            .region(effective_region)
            .access_key_id(access_key_id)
            .secret_access_key(secret_access_key)
            .disable_config_load()
            .disable_ec2_metadata();

        let transport = build_ssrf_safe_http_transporter(None, allow_private_endpoints)?;
        let base_op = Operator::new(builder)
            .map_err(map_opendal_err)?
            .with_context(OperationContext::new().with_http_transport(transport));
        let op = base_op
            .layer(LoggingLayer::default())
            .layer(RetryLayer::default());
        let upload = UploadCoordinator::new(StorageBackendKind::S3, op.clone(), None)?;
        let s3_multipart = S3MultipartSigner::new(
            endpoint,
            bucket,
            effective_region,
            access_key_id,
            secret_access_key,
            allow_private_endpoints,
        )
        .ok()
        .map(Arc::new);
        let clean_public_url = public_base_url
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.trim_end_matches('/').to_string());

        Ok(Self {
            op,
            local_root: None,
            backend: StorageBackendKind::S3,
            public_base_url: clean_public_url,
            upload,
            custom_presigner: None,
            s3_multipart,
        })
    }

    /// Returns the configured storage backend kind.
    pub fn backend(&self) -> StorageBackendKind {
        self.backend
    }

    /// Returns the local filesystem root when running with [`StorageBackendKind::Local`].
    pub fn local_root(&self) -> Option<&Path> {
        self.local_root.as_deref()
    }
}

async fn build_local_operator(cfg: &StorageConfig) -> CoreResult<(Operator, PathBuf)> {
    let root = cfg.local_root.trim();
    if root.is_empty() {
        return Err(CoreError::Validation(
            "storage.local_root must not be empty when backend is 'local'".into(),
        ));
    }

    tokio::fs::create_dir_all(root).await.map_err(|err| {
        CoreError::Storage(format!(
            "failed to create local storage root '{root}': {err}"
        ))
    })?;

    let builder = Fs::default().root(root);
    let op = Operator::new(builder).map_err(map_opendal_err)?;
    Ok((op, PathBuf::from(root)))
}

fn build_s3_operator(cfg: &StorageConfig) -> CoreResult<Operator> {
    let bucket = cfg
        .s3_bucket
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            CoreError::Validation(
                "storage.s3_bucket must be non-empty when storage.backend is 's3'".into(),
            )
        })?;

    let mut builder = S3::default().bucket(bucket);

    if let Some(region) = cfg
        .s3_region
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        builder = builder.region(region);
    }

    if let Some(endpoint) = cfg
        .s3_endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        builder = builder.endpoint(endpoint);
    }

    if cfg.s3_virtual_host_style {
        builder = builder.enable_virtual_host_style();
    }

    Operator::new(builder).map_err(map_opendal_err)
}

fn build_s3_multipart_from_config(cfg: &StorageConfig) -> Option<Arc<S3MultipartSigner>> {
    if cfg.backend != StorageBackendKind::S3 {
        return None;
    }
    let bucket = cfg.s3_bucket.as_deref()?.trim();
    if bucket.is_empty() {
        return None;
    }
    let region = cfg
        .s3_region
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("us-east-1");
    let default_endpoint = format!("https://s3.{region}.amazonaws.com");
    let endpoint = cfg
        .s3_endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&default_endpoint);
    if let (Ok(access_key), Ok(secret_key)) = (
        std::env::var("AWS_ACCESS_KEY_ID").or_else(|_| std::env::var("S3_ACCESS_KEY_ID")),
        std::env::var("AWS_SECRET_ACCESS_KEY").or_else(|_| std::env::var("S3_SECRET_ACCESS_KEY")),
    ) {
        let session_token = std::env::var("AWS_SESSION_TOKEN")
            .or_else(|_| std::env::var("S3_SESSION_TOKEN"))
            .ok();
        return S3MultipartSigner::new(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            cfg.allow_private_endpoints,
        )
        .ok()
        .map(|signer| {
            Arc::new(
                signer
                    .with_session_token(session_token)
                    .with_virtual_host_style(cfg.s3_virtual_host_style),
            )
        });
    }
    S3MultipartSigner::from_credential_chain(
        endpoint,
        bucket,
        region,
        AwsCredentialChain::new().with_default_region(region),
        cfg.allow_private_endpoints,
    )
    .ok()
    .map(|signer| Arc::new(signer.with_virtual_host_style(cfg.s3_virtual_host_style)))
}

/// RAII guard that aborts an uncommitted `put_stream` writer and deletes any partial object
/// if the streaming upload fails or its future is cancelled/dropped before `close()` completes.
struct PutStreamAbortGuard {
    op: Operator,
    key: String,
    writer: Option<opendal::Writer>,
    committed: bool,
}

impl PutStreamAbortGuard {
    async fn abort_now(&mut self) {
        self.committed = true;
        if let Some(mut writer) = self.writer.take() {
            let _ = writer.abort().await;
        }
        let _ = self.op.delete(&self.key).await;
    }
}

impl Drop for PutStreamAbortGuard {
    fn drop(&mut self) {
        if !self.committed {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let op = self.op.clone();
                let key = self.key.clone();
                let writer = self.writer.take();
                handle.spawn(async move {
                    if let Some(mut writer) = writer {
                        let _ = writer.abort().await;
                    }
                    let _ = op.delete(&key).await;
                });
            }
        }
    }
}

#[async_trait]
impl StorageBackend for OpenDalStorage {
    async fn put_stream(&self, key: &str, mut reader: BoxAsyncRead) -> CoreResult<u64> {
        let key = normalize_key(key)?;
        let writer = if self.backend == StorageBackendKind::S3 {
            self.op
                .writer_with(key)
                .chunk(S3_MULTIPART_CHUNK_SIZE)
                .concurrent(S3_MULTIPART_CONCURRENT)
                .await
        } else {
            self.op.writer(key).await
        }
        .map_err(map_opendal_err)?;
        let mut abort_guard = PutStreamAbortGuard {
            op: self.op.clone(),
            key: key.to_owned(),
            writer: Some(writer),
            committed: false,
        };
        let mut buf = vec![0u8; IO_CHUNK_SIZE];
        let mut total_bytes: u64 = 0;

        loop {
            let n = match reader.read(&mut buf).await {
                Ok(n) => n,
                Err(err) => {
                    abort_guard.abort_now().await;
                    return Err(CoreError::Storage(format!(
                        "failed reading input stream for '{key}': {err}"
                    )));
                }
            };

            if n == 0 {
                break;
            }

            let writer = abort_guard
                .writer
                .as_mut()
                .expect("put_stream writer must exist before close");
            if let Err(err) = writer.write(Bytes::copy_from_slice(&buf[..n])).await {
                abort_guard.abort_now().await;
                return Err(map_opendal_err(err));
            }
            total_bytes += n as u64;
        }

        let mut writer = abort_guard
            .writer
            .take()
            .expect("put_stream writer must exist before close");
        if let Err(err) = writer.close().await {
            let _ = writer.abort().await;
            abort_guard.abort_now().await;
            return Err(map_opendal_err(err));
        }
        abort_guard.committed = true;
        Ok(total_bytes)
    }

    async fn put_bytes(&self, key: &str, bytes: Bytes) -> CoreResult<()> {
        let key = normalize_key(key)?;
        self.op.write(key, bytes).await.map_err(map_opendal_err)?;
        Ok(())
    }

    async fn open_read(
        &self,
        key: &str,
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
        let key = normalize_key(key)?;
        let meta = self.stat(key).await?;
        self.open_read_known_size(key, meta.size, range).await
    }

    async fn open_read_known_size(
        &self,
        key: &str,
        known_size: u64,
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
        let key = normalize_key(key)?;
        let Some(read_range) = validate_read_range(key, known_size, range)? else {
            return Ok(Box::pin(futures_util::stream::empty()));
        };

        let reader = if self.backend == StorageBackendKind::S3 {
            self.op.reader(key).await.map_err(map_opendal_err)?
        } else {
            self.op
                .reader_with(key)
                .chunk(IO_CHUNK_SIZE)
                .await
                .map_err(map_opendal_err)?
        };

        let byte_stream = reader
            .into_bytes_stream(read_range)
            .await
            .map_err(map_opendal_err)?;

        let owned_key = key.to_owned();
        let mapped = byte_stream.map(move |res| {
            res.map_err(|err| CoreError::Storage(format!("failed reading '{owned_key}': {err}")))
        });

        Ok(Box::pin(mapped))
    }

    async fn stat(&self, key: &str) -> CoreResult<ObjectMeta> {
        let key = normalize_key(key)?;
        let meta = self.op.stat(key).await.map_err(map_opendal_err)?;
        Ok(ObjectMeta {
            size: meta.content_length(),
            content_type: meta.content_type().map(ToOwned::to_owned),
            etag: meta.etag().map(ToOwned::to_owned),
            last_modified: meta.last_modified().map(|ts| {
                let sys_time: SystemTime = ts.into();
                DateTime::<Utc>::from(sys_time)
            }),
        })
    }

    async fn delete_prefix(&self, prefix: &str) -> CoreResult<()> {
        let normalized = normalize_delete_prefix(prefix)?;
        self.op
            .delete_with(normalized)
            .recursive(true)
            .await
            .map_err(map_opendal_err)
    }

    async fn init_upload(&self, upload_id: &str, target_key: &str) -> CoreResult<UploadHandle> {
        self.upload.init_upload(upload_id, target_key).await
    }

    async fn append_upload_chunk(
        &self,
        handle: &UploadHandle,
        offset: u64,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        self.upload
            .append_upload_chunk(handle, offset, reader)
            .await
    }

    async fn append_upload_chunk_with_token(
        &self,
        handle: &UploadHandle,
        offset: u64,
        writer_token: &str,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        self.upload
            .append_upload_chunk_with_token(handle, offset, writer_token, reader)
            .await
    }

    async fn rollback_upload_chunk(
        &self,
        handle: &UploadHandle,
        offset: u64,
        writer_token: Option<&str>,
    ) -> CoreResult<()> {
        self.upload
            .rollback_upload_chunk(handle, offset, writer_token)
            .await
    }

    async fn copy_object(&self, src_key: &str, dst_key: &str) -> CoreResult<()> {
        const MAX_SINGLE_COPY_BYTES: u64 = 5 * 1024 * 1024 * 1024;
        const MULTIPART_COPY_PART_BYTES: u64 = 64 * 1024 * 1024;

        let src = normalize_key(src_key)?;
        let dst = normalize_key(dst_key)?;
        let meta = self.op.stat(src).await.map_err(map_opendal_err)?;
        let size = meta.content_length();
        if size <= MAX_SINGLE_COPY_BYTES || self.backend != StorageBackendKind::S3 {
            return self
                .op
                .copy(src, dst)
                .await
                .map(|_| ())
                .map_err(map_opendal_err);
        }

        let writer = self
            .op
            .writer_with(dst)
            .chunk(MULTIPART_COPY_PART_BYTES as usize)
            .concurrent(4)
            .await
            .map_err(map_opendal_err)?;
        let mut abort_guard = PutStreamAbortGuard {
            op: self.op.clone(),
            key: dst.to_owned(),
            writer: Some(writer),
            committed: false,
        };
        let mut offset = 0u64;
        while offset < size {
            let end = (offset + MULTIPART_COPY_PART_BYTES).min(size);
            if let Err(err) = abort_guard
                .writer
                .as_mut()
                .expect("writer present")
                .copy_from(src, offset..end)
                .await
            {
                abort_guard.abort_now().await;
                return Err(map_opendal_err(err));
            }
            offset = end;
        }
        let close_res = abort_guard
            .writer
            .as_mut()
            .expect("writer present")
            .close()
            .await;
        if let Err(err) = close_res {
            abort_guard.abort_now().await;
            return Err(map_opendal_err(err));
        }
        abort_guard.committed = true;
        Ok(())
    }

    async fn finalize_upload(&self, handle: &UploadHandle, target_key: &str) -> CoreResult<()> {
        self.upload.finalize_upload(handle, target_key).await
    }

    async fn finalize_upload_from_parts(
        &self,
        handle: &UploadHandle,
        target_key: &str,
        parts: &[UploadPartRecord],
    ) -> CoreResult<()> {
        self.upload
            .finalize_upload_from_parts(handle, target_key, parts)
            .await
    }

    async fn presign_put(
        &self,
        key: &str,
        expires_in_secs: u64,
    ) -> CoreResult<Option<PresignedUploadTarget>> {
        if expires_in_secs == 0 {
            return Err(CoreError::Validation(
                "presigned upload expiration must be greater than 0 seconds".to_string(),
            ));
        }
        let key = normalize_key(key)?;
        if let Some(ref signer) = self.custom_presigner {
            return signer.presign_put(key, expires_in_secs).await.map(Some);
        }
        if self.backend != StorageBackendKind::S3 {
            return Ok(None);
        }
        let req = self
            .op
            .presign_write(key, Duration::from_secs(expires_in_secs))
            .await
            .map_err(map_opendal_err)?;
        let headers = req
            .header()
            .iter()
            .filter_map(|(name, value)| {
                value
                    .to_str()
                    .ok()
                    .map(|val| (name.as_str().to_string(), val.to_string()))
            })
            .collect();
        Ok(Some(PresignedUploadTarget {
            method: req.method().as_str().to_string(),
            url: req.uri().to_string(),
            headers,
        }))
    }

    async fn presign_get(&self, key: &str, expires_in_secs: u64) -> CoreResult<Option<String>> {
        if expires_in_secs == 0 {
            return Err(CoreError::Validation(
                "presigned download expiration must be greater than 0 seconds".to_string(),
            ));
        }
        let key = normalize_key(key)?;
        if let Some(ref signer) = self.custom_presigner {
            return signer.presign_get(key, expires_in_secs).await.map(Some);
        }
        if self.backend != StorageBackendKind::S3 {
            return Ok(None);
        }
        let req = self
            .op
            .presign_read(key, Duration::from_secs(expires_in_secs))
            .await
            .map_err(map_opendal_err)?;
        Ok(Some(req.uri().to_string()))
    }

    async fn presign_get_for_edge(
        &self,
        key: &str,
        expires_in_secs: u64,
    ) -> CoreResult<Option<String>> {
        if expires_in_secs == 0 {
            return Err(CoreError::Validation(
                "presigned download expiration must be greater than 0 seconds".to_string(),
            ));
        }
        let clean = normalize_key(key)?;
        if self.backend == StorageBackendKind::S3 {
            if let (Some(ref signer), Some(ref pub_base)) =
                (&self.s3_multipart, &self.public_base_url)
            {
                return signer
                    .presign_get_at_async(Some(pub_base), clean, expires_in_secs, Utc::now())
                    .await
                    .map(Some);
            }
        }
        self.presign_get(clean, expires_in_secs).await
    }

    fn local_file_path(&self, key: &str) -> Option<PathBuf> {
        if self.backend != StorageBackendKind::Local {
            return None;
        }
        let root = self.local_root.as_deref()?;
        let clean = normalize_key(key).ok()?;
        let path = upload::join_validated_relative(root, clean).ok()?;
        let canon_root = std::fs::canonicalize(root).ok()?;
        match std::fs::symlink_metadata(&path) {
            Ok(meta) => {
                if !meta.file_type().is_file() {
                    return None;
                }
                let canon_path = std::fs::canonicalize(&path).ok()?;
                if !canon_path.starts_with(&canon_root) {
                    return None;
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                // Verify deepest existing ancestor resolves within canonical storage root
                // so missing target paths under a symlinked subdir cannot escape `root`.
                let mut ancestor = path.parent();
                while let Some(dir) = ancestor {
                    match std::fs::symlink_metadata(dir) {
                        Ok(_) => {
                            let canon_dir = std::fs::canonicalize(dir).ok()?;
                            if !canon_dir.starts_with(&canon_root) {
                                return None;
                            }
                            break;
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            ancestor = dir.parent();
                        }
                        Err(_) => return None,
                    }
                }
            }
            Err(_) => return None,
        }
        Some(path)
    }

    async fn abort_upload(&self, handle: &UploadHandle) -> CoreResult<()> {
        self.upload.abort_upload(handle).await
    }

    async fn init_multipart_upload(
        &self,
        key: &str,
        content_type: Option<&str>,
    ) -> CoreResult<Option<String>> {
        let key = normalize_key(key)?;
        if let Some(ref signer) = self.custom_presigner {
            return signer.init_multipart_upload(key, content_type).await;
        }
        if let Some(ref signer) = self.s3_multipart {
            return signer
                .init_multipart_upload(key, content_type)
                .await
                .map(Some);
        }
        Ok(None)
    }

    async fn presign_upload_part(
        &self,
        key: &str,
        multipart_upload_id: &str,
        part_number: u32,
        content_length: Option<u64>,
        expires_in_secs: u64,
    ) -> CoreResult<Option<SignedPartTarget>> {
        if expires_in_secs == 0 {
            return Err(CoreError::Validation(
                "presigned upload expiration must be greater than 0 seconds".to_string(),
            ));
        }
        let key = normalize_key(key)?;
        if let Some(ref signer) = self.custom_presigner {
            return signer
                .presign_upload_part(
                    key,
                    multipart_upload_id,
                    part_number,
                    content_length,
                    expires_in_secs,
                )
                .await;
        }
        if let Some(ref signer) = self.s3_multipart {
            return signer
                .presign_upload_part_async(
                    key,
                    multipart_upload_id,
                    part_number,
                    content_length,
                    expires_in_secs,
                    Utc::now(),
                )
                .await
                .map(Some);
        }
        Ok(None)
    }

    async fn complete_multipart_upload(
        &self,
        key: &str,
        multipart_upload_id: &str,
        parts: &[CompletedPartSpec],
    ) -> CoreResult<()> {
        let key = normalize_key(key)?;
        if let Some(ref signer) = self.custom_presigner {
            return signer
                .complete_multipart_upload(key, multipart_upload_id, parts)
                .await;
        }
        if let Some(ref signer) = self.s3_multipart {
            return signer
                .complete_multipart_upload(key, multipart_upload_id, parts)
                .await;
        }
        Err(CoreError::Validation(
            "multipart_presigned is not supported by this storage backend".into(),
        ))
    }

    async fn abort_multipart_upload_by_key(
        &self,
        key: &str,
        multipart_upload_id: &str,
    ) -> CoreResult<()> {
        let key = normalize_key(key)?;
        if let Some(ref signer) = self.custom_presigner {
            return signer
                .abort_multipart_upload_by_key(key, multipart_upload_id)
                .await;
        }
        if let Some(ref signer) = self.s3_multipart {
            return signer
                .abort_multipart_upload(key, multipart_upload_id)
                .await;
        }
        Ok(())
    }

    async fn delete_prefix_reclaimed_bytes(&self, prefix: &str) -> CoreResult<u64> {
        let normalized = normalize_delete_prefix(prefix)?;
        let mut reclaimed: u64 = 0;
        if let Ok(mut lister) = self.op.lister_with(normalized).recursive(true).await {
            while let Some(entry_res) = lister.next().await {
                if let Ok(entry) = entry_res {
                    if entry.metadata().is_file() {
                        reclaimed = reclaimed.saturating_add(entry.metadata().content_length());
                    }
                }
            }
        }
        self.op
            .delete_with(normalized)
            .recursive(true)
            .await
            .map_err(map_opendal_err)?;
        Ok(reclaimed)
    }

    async fn cleanup_stale_staging(&self, older_than_secs: u64) -> CoreResult<u64> {
        self.cleanup_stale_staging_excluding(older_than_secs, &[])
            .await
    }

    async fn cleanup_stale_staging_excluding(
        &self,
        older_than_secs: u64,
        protected_prefixes: &[String],
    ) -> CoreResult<u64> {
        let cutoff = Utc::now() - chrono::Duration::seconds(older_than_secs.max(1) as i64);
        let mut lister = match self.op.lister_with("uploads/").recursive(true).await {
            Ok(l) => l,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(0),
            Err(err) => return Err(map_opendal_err(err)),
        };
        let mut cleaned: u64 = 0;
        while let Some(entry_res) = lister.next().await {
            let entry = entry_res.map_err(map_opendal_err)?;
            let path = entry.path();
            if protected_prefixes.iter().any(|p| path.starts_with(p)) {
                continue;
            }
            let meta = entry.metadata();
            if !meta.is_file() {
                continue;
            }
            let modified = match meta.last_modified() {
                Some(ts) => {
                    let sys = SystemTime::from(ts);
                    DateTime::<Utc>::from(sys)
                }
                None => continue,
            };
            if modified < cutoff && self.op.delete(path).await.is_ok() {
                cleaned = cleaned.saturating_add(1);
            }
        }
        Ok(cleaned)
    }

    fn public_url(&self, key: &str) -> Option<String> {
        let base = self.public_base_url.as_ref()?;
        let clean = normalize_key(key).ok()?;
        let encoded = encode_url_path_segments(clean);
        Some(format!("{base}/{encoded}"))
    }
}

fn encode_url_path_segments(clean_key: &str) -> String {
    let mut out = String::with_capacity(clean_key.len());
    for byte in clean_key.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(byte as char);
        } else {
            use std::fmt::Write;
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

pub(crate) fn validate_read_range(
    key: &str,
    size: u64,
    range: Option<RangeInclusive<u64>>,
) -> CoreResult<Option<Range<u64>>> {
    match range {
        Some(r) => {
            let start = *r.start();
            let end = *r.end();
            if size == 0 {
                return Err(CoreError::Validation(format!(
                    "cannot read byte range {start}..={end} from empty object '{key}'"
                )));
            }
            if start > end {
                return Err(CoreError::Validation(format!(
                    "invalid byte range {start}..={end} for '{key}': start > end"
                )));
            }
            if end >= size {
                return Err(CoreError::Validation(format!(
                    "byte range {start}..={end} out of bounds for '{key}' of size {size}"
                )));
            }
            // Safe from overflow because `end < size <= u64::MAX`.
            Ok(Some(start..end + 1))
        }
        None => {
            if size == 0 {
                Ok(None)
            } else {
                Ok(Some(0..size))
            }
        }
    }
}

pub(crate) fn normalize_delete_prefix(prefix: &str) -> CoreResult<&str> {
    let trimmed = prefix.trim_start_matches('/');
    if trimmed.is_empty()
        || trimmed
            .split(['/', '\\'])
            .any(|seg| seg == ".." || seg == ".")
        || trimmed.bytes().any(|b| {
            matches!(b, b'\\' | b'?' | b'#' | b'&' | b'=')
                || b.is_ascii_whitespace()
                || b.is_ascii_control()
        })
    {
        return Err(CoreError::Validation(format!(
            "invalid object storage delete prefix: '{prefix}'"
        )));
    }
    Ok(trimmed)
}

pub(crate) fn normalize_key(key: &str) -> CoreResult<&str> {
    let trimmed = key.trim_start_matches('/');
    if trimmed.is_empty()
        || trimmed.ends_with('/')
        || trimmed.contains("..")
        || trimmed.bytes().any(|b| {
            matches!(b, b'\\' | b'?' | b'#' | b'&' | b'=')
                || b.is_ascii_whitespace()
                || b.is_ascii_control()
        })
        || trimmed.split('/').any(|seg| seg.is_empty() || seg == ".")
    {
        return Err(CoreError::Validation(format!(
            "invalid object storage key: '{key}'"
        )));
    }
    if Path::new(trimmed)
        .components()
        .any(|c| !matches!(c, Component::Normal(_)))
    {
        return Err(CoreError::Validation(format!(
            "invalid object storage key: '{key}'"
        )));
    }
    Ok(trimmed)
}

pub(crate) fn map_opendal_err(err: opendal::Error) -> CoreError {
    match err.kind() {
        ErrorKind::NotFound => CoreError::NotFound(err.to_string()),
        ErrorKind::ConfigInvalid | ErrorKind::RangeNotSatisfied => {
            CoreError::Validation(err.to_string())
        }
        ErrorKind::PermissionDenied => CoreError::Unauthorized(err.to_string()),
        _ => CoreError::Storage(err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_read_range_handles_bounds_and_edge_cases() {
        // Empty object (size == 0)
        assert_eq!(validate_read_range("k", 0, None).unwrap(), None);
        assert!(matches!(
            validate_read_range("k", 0, Some(0..=0)),
            Err(CoreError::Validation(_))
        ));

        // Full read
        assert_eq!(validate_read_range("k", 10, None).unwrap(), Some(0..10));
        assert_eq!(
            validate_read_range("k", 10, Some(0..=9)).unwrap(),
            Some(0..10)
        );

        // Exact single-byte range
        assert_eq!(
            validate_read_range("k", 1, Some(0..=0)).unwrap(),
            Some(0..1)
        );
        assert_eq!(
            validate_read_range("k", 10, Some(9..=9)).unwrap(),
            Some(9..10)
        );

        // start > end
        assert!(matches!(
            validate_read_range("k", 10, Some(std::ops::RangeInclusive::new(5, 3))),
            Err(CoreError::Validation(_))
        ));

        // end >= size
        assert!(matches!(
            validate_read_range("k", 10, Some(0..=10)),
            Err(CoreError::Validation(_))
        ));
        assert!(matches!(
            validate_read_range("k", 10, Some(10..=10)),
            Err(CoreError::Validation(_))
        ));

        // u64::MAX overflow check
        assert!(matches!(
            validate_read_range("k", u64::MAX, Some(0..=u64::MAX)),
            Err(CoreError::Validation(_))
        ));
        assert_eq!(
            validate_read_range("k", u64::MAX, Some(0..=u64::MAX - 1)).unwrap(),
            Some(0..u64::MAX)
        );
    }

    #[tokio::test]
    async fn cleanup_stale_staging_excluding_preserves_protected_prefixes() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = StorageConfig {
            backend: StorageBackendKind::Local,
            local_root: tmp.path().to_string_lossy().into_owned(),
            ..StorageConfig::default()
        };
        let storage = OpenDalStorage::from_config(&cfg).await.unwrap();
        storage
            .put_bytes("uploads/active_up/staging", Bytes::from_static(b"active"))
            .await
            .unwrap();
        storage
            .put_bytes("uploads/orphan_up/staging", Bytes::from_static(b"orphan"))
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(1200)).await;

        let cleaned = storage
            .cleanup_stale_staging_excluding(1, &["uploads/active_up/".to_string()])
            .await
            .unwrap();
        assert_eq!(cleaned, 1);
        assert!(storage.stat("uploads/active_up/staging").await.is_ok());
        assert!(matches!(
            storage.stat("uploads/orphan_up/staging").await,
            Err(CoreError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn from_config_honors_allow_private_endpoints_for_s3_transport() {
        use http_body_util::Full;
        use hyper::service::service_fn;
        use hyper::{Request, Response};
        use hyper_util::rt::TokioIo;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let svc = service_fn(|_req: Request<hyper::body::Incoming>| async {
                        Ok::<_, hyper::Error>(Response::new(Full::new(Bytes::from_static(b"ok"))))
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let mut cfg = StorageConfig {
            backend: StorageBackendKind::S3,
            s3_bucket: Some("private-bucket".into()),
            s3_region: Some("us-east-1".into()),
            s3_endpoint: Some(format!("http://{addr}")),
            allow_private_endpoints: false,
            ..StorageConfig::default()
        };
        let blocked = OpenDalStorage::from_config(&cfg).await.unwrap();
        let blocked_err = blocked
            .put_bytes("videos/v1/test.txt", Bytes::from_static(b"hi"))
            .await
            .unwrap_err();
        assert!(
            matches!(blocked_err, CoreError::Unauthorized(_)),
            "got {blocked_err:?}"
        );

        cfg.allow_private_endpoints = true;
        let allowed = OpenDalStorage::from_config(&cfg).await.unwrap();
        // With allow_private_endpoints = true, request reaches mock S3 (does not fail with SSRF PermissionDenied).
        let res = allowed
            .put_bytes("videos/v1/test.txt", Bytes::from_static(b"hi"))
            .await;
        assert!(
            !matches!(res, Err(CoreError::Unauthorized(_))),
            "private endpoint should not be SSRF-blocked when allow_private_endpoints=true: {res:?}"
        );
    }

    #[cfg(feature = "azblob")]
    #[tokio::test]
    async fn from_config_wires_azblob_credentials_and_sas_presigner() {
        use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
        use base64::Engine as _;

        let key_b64 = BASE64_STANDARD.encode(b"0123456789abcdef0123456789abcdef");
        std::env::set_var("AZURE_STORAGE_ACCOUNT_NAME", "acctcfg");
        std::env::set_var("AZURE_STORAGE_ACCOUNT_KEY", &key_b64);
        let cfg = StorageConfig {
            backend: StorageBackendKind::Azblob,
            s3_bucket: Some("media-container".into()),
            s3_endpoint: Some("http://127.0.0.1:10000/acctcfg".into()),
            allow_private_endpoints: true,
            ..StorageConfig::default()
        };
        let storage = OpenDalStorage::from_config(&cfg).await.unwrap();
        std::env::remove_var("AZURE_STORAGE_ACCOUNT_NAME");
        std::env::remove_var("AZURE_STORAGE_ACCOUNT_KEY");

        let presigned = storage
            .presign_get("videos/v1/master.m3u8", 300)
            .await
            .unwrap()
            .expect("from_config azblob should wire AzureBlobSasSigner");
        assert!(presigned.contains("sv=2022-11-02"));
        assert!(presigned.contains("sig="));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_file_path_rejects_symlink_ancestor_when_target_does_not_exist() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("storage_root");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(&outside, root.join("videos")).unwrap();

        let cfg = StorageConfig {
            backend: StorageBackendKind::Local,
            local_root: root.to_string_lossy().into_owned(),
            ..StorageConfig::default()
        };
        let storage = OpenDalStorage::from_config(&cfg).await.unwrap();
        assert!(
            storage
                .local_file_path("videos/v1/new_output.mp4")
                .is_none(),
            "missing target under symlinked ancestor escaping root must be rejected"
        );
    }
}
