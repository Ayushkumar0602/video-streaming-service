//! OpenDAL-backed [`StorageBackend`] implementation for LocalFS and S3-compatible object stores.

use std::ops::RangeInclusive;
use std::time::SystemTime;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use opendal::layers::{LoggingLayer, RetryLayer};
use opendal::services::{Fs, S3};
use opendal::{ErrorKind, Operator};
use stream_core::{
    BoxAsyncRead, ByteStream, CoreError, CoreResult, ObjectMeta, StorageBackend,
    StorageBackendKind, StorageConfig, UploadHandle,
};
use tokio::io::AsyncReadExt;

/// Bounded buffer size (64 KiB) used for streaming reads and writes.
const IO_CHUNK_SIZE: usize = 64 * 1024;

/// Object/filesystem storage adapter implementing [`StorageBackend`] via Apache OpenDAL.
#[derive(Clone, Debug)]
pub struct OpenDalStorage {
    op: Operator,
    public_base_url: Option<String>,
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

        let base_op = match cfg.backend {
            StorageBackendKind::Local => build_local_operator(cfg).await?,
            StorageBackendKind::S3 => build_s3_operator(cfg)?,
        };

        let op = base_op
            .layer(LoggingLayer::default())
            .layer(RetryLayer::default());

        Ok(Self {
            op,
            public_base_url,
        })
    }
}

async fn build_local_operator(cfg: &StorageConfig) -> CoreResult<Operator> {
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
    Operator::new(builder).map_err(map_opendal_err)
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

    Operator::new(builder).map_err(map_opendal_err)
}

#[async_trait]
impl StorageBackend for OpenDalStorage {
    async fn put_stream(&self, key: &str, mut reader: BoxAsyncRead) -> CoreResult<u64> {
        let key = normalize_key(key)?;
        let mut writer = self.op.writer(key).await.map_err(map_opendal_err)?;
        let mut buf = vec![0u8; IO_CHUNK_SIZE];
        let mut total_bytes: u64 = 0;

        loop {
            let n = match reader.read(&mut buf).await {
                Ok(n) => n,
                Err(err) => {
                    let _ = writer.abort().await;
                    return Err(CoreError::Storage(format!(
                        "failed reading input stream for '{key}': {err}"
                    )));
                }
            };

            if n == 0 {
                break;
            }

            if let Err(err) = writer.write(Bytes::copy_from_slice(&buf[..n])).await {
                let _ = writer.abort().await;
                return Err(map_opendal_err(err));
            }
            total_bytes += n as u64;
        }

        writer.close().await.map_err(map_opendal_err)?;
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

        let read_range = match range {
            Some(r) => {
                let start = *r.start();
                let end = *r.end();
                if meta.size == 0 {
                    return Err(CoreError::Validation(format!(
                        "cannot read byte range {start}..={end} from empty object '{key}'"
                    )));
                }
                if start > end {
                    return Err(CoreError::Validation(format!(
                        "invalid byte range {start}..={end} for '{key}': start > end"
                    )));
                }
                if end >= meta.size {
                    return Err(CoreError::Validation(format!(
                        "byte range {start}..={end} out of bounds for '{key}' of size {}",
                        meta.size
                    )));
                }
                let exclusive_end = end.checked_add(1).ok_or_else(|| {
                    CoreError::Validation(format!("byte range end {end} overflows u64"))
                })?;
                start..exclusive_end
            }
            None => {
                if meta.size == 0 {
                    return Ok(Box::pin(futures_util::stream::empty()));
                }
                0..meta.size
            }
        };

        let reader = self
            .op
            .reader_with(key)
            .chunk(IO_CHUNK_SIZE)
            .await
            .map_err(map_opendal_err)?;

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
        let normalized = prefix.trim_start_matches('/');
        if normalized.is_empty() {
            return Err(CoreError::Validation(
                "storage delete prefix must not be empty".into(),
            ));
        }
        self.op
            .delete_with(normalized)
            .recursive(true)
            .await
            .map_err(map_opendal_err)
    }

    async fn init_upload(&self, _upload_id: &str, _target_key: &str) -> CoreResult<UploadHandle> {
        Err(CoreError::External(
            "upload lifecycle implemented in Task 2".into(),
        ))
    }

    async fn append_upload_chunk(
        &self,
        _handle: &UploadHandle,
        _offset: u64,
        _reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        Err(CoreError::External(
            "upload lifecycle implemented in Task 2".into(),
        ))
    }

    async fn finalize_upload(&self, _handle: &UploadHandle, _target_key: &str) -> CoreResult<()> {
        Err(CoreError::External(
            "upload lifecycle implemented in Task 2".into(),
        ))
    }

    async fn abort_upload(&self, _handle: &UploadHandle) -> CoreResult<()> {
        Err(CoreError::External(
            "upload lifecycle implemented in Task 2".into(),
        ))
    }

    fn public_url(&self, key: &str) -> Option<String> {
        let base = self.public_base_url.as_ref()?;
        let clean = key.trim_start_matches('/');
        if clean.is_empty() {
            Some(base.clone())
        } else {
            Some(format!("{base}/{clean}"))
        }
    }
}

fn normalize_key(key: &str) -> CoreResult<&str> {
    let trimmed = key.trim_start_matches('/');
    if trimmed.is_empty() || trimmed.ends_with('/') {
        return Err(CoreError::Validation(format!(
            "invalid object storage key: '{key}'"
        )));
    }
    Ok(trimmed)
}

fn map_opendal_err(err: opendal::Error) -> CoreError {
    match err.kind() {
        ErrorKind::NotFound => CoreError::NotFound(err.to_string()),
        ErrorKind::ConfigInvalid | ErrorKind::RangeNotSatisfied => {
            CoreError::Validation(err.to_string())
        }
        ErrorKind::PermissionDenied => CoreError::Unauthorized(err.to_string()),
        _ => CoreError::Storage(err.to_string()),
    }
}
