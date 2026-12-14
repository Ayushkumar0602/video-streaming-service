//! Resumable chunked upload lifecycle strategies for LocalFS and S3-compatible backends.

use std::collections::HashMap;
use std::io::{ErrorKind as IoErrorKind, SeekFrom};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};

use bytes::Bytes;
use futures_util::StreamExt;
use opendal::{ErrorKind as OpendalErrorKind, Operator};
use stream_core::{
    BoxAsyncRead, CoreError, CoreResult, StorageBackendKind, StorageKeys, UploadHandle,
    UploadPartRecord,
};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use crate::{map_opendal_err, normalize_key, IO_CHUNK_SIZE};

const OPENDAL_PART_CHUNK_SIZE: usize = 5 * 1024 * 1024;
const OPENDAL_PART_CONCURRENT: usize = 2;

/// Per-`upload_id` async mutex registry preventing concurrent chunk races within a process.
#[derive(Clone, Debug, Default)]
struct UploadLockRegistry {
    locks: Arc<StdMutex<HashMap<String, Arc<AsyncMutex<()>>>>>,
}

impl UploadLockRegistry {
    async fn lock(&self, upload_id: &str) -> UploadLockGuard {
        let lock = {
            let mut guard = self
                .locks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            Arc::clone(
                guard
                    .entry(upload_id.to_owned())
                    .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
            )
        };
        let owned_guard = Arc::clone(&lock).lock_owned().await;
        UploadLockGuard {
            registry: self.clone(),
            upload_id: upload_id.to_owned(),
            lock,
            guard: Some(owned_guard),
        }
    }

    fn release_if_unused(&self, upload_id: &str, lock: &Arc<AsyncMutex<()>>) {
        let mut guard = self
            .locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(entry) = guard.get(upload_id) {
            if Arc::ptr_eq(entry, lock) && Arc::strong_count(entry) == 2 {
                guard.remove(upload_id);
            }
        }
    }

    fn release_exact(&self, upload_id: &str, lock: &Arc<AsyncMutex<()>>) {
        let mut guard = self
            .locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(entry) = guard.get(upload_id) {
            if Arc::ptr_eq(entry, lock) {
                guard.remove(upload_id);
            }
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }
}

/// RAII guard holding a per-`upload_id` async mutex and pruning unused registry entries on drop.
struct UploadLockGuard {
    registry: UploadLockRegistry,
    upload_id: String,
    lock: Arc<AsyncMutex<()>>,
    guard: Option<OwnedMutexGuard<()>>,
}

impl UploadLockGuard {
    /// Drops the async mutex guard and evicts this exact lock entry from the registry.
    fn release_on_completion(mut self) {
        drop(self.guard.take());
        self.registry.release_exact(&self.upload_id, &self.lock);
    }
}

impl Drop for UploadLockGuard {
    fn drop(&mut self) {
        drop(self.guard.take());
        self.registry.release_if_unused(&self.upload_id, &self.lock);
    }
}

/// Backend-specific strategy for staging and finalizing resumable chunked uploads.
#[derive(Clone, Debug)]
enum UploadStrategy {
    Local { root: PathBuf },
    S3 { op: Operator },
}

/// Coordinates resumable chunked upload lifecycle operations behind [`UploadStrategy`].
#[derive(Clone, Debug)]
pub(crate) struct UploadCoordinator {
    strategy: UploadStrategy,
    locks: UploadLockRegistry,
}

impl UploadCoordinator {
    /// Creates an [`UploadCoordinator`] for the configured storage backend.
    pub(crate) fn new(
        backend: StorageBackendKind,
        op: Operator,
        local_root: Option<PathBuf>,
    ) -> CoreResult<Self> {
        let strategy = match backend {
            StorageBackendKind::Local => {
                let root = local_root.ok_or_else(|| {
                    CoreError::Validation(
                        "storage.local_root must be set when backend is 'local'".into(),
                    )
                })?;
                UploadStrategy::Local { root }
            }
            StorageBackendKind::S3 | StorageBackendKind::Azblob | StorageBackendKind::Gcs => {
                UploadStrategy::S3 { op }
            }
        };
        Ok(Self {
            strategy,
            locks: UploadLockRegistry::default(),
        })
    }

    pub(crate) async fn init_upload(
        &self,
        upload_id: &str,
        target_key: &str,
    ) -> CoreResult<UploadHandle> {
        let upload_id = validate_upload_id(upload_id)?;
        let normalized_target = normalize_key(target_key)?;
        let _guard = self.locks.lock(upload_id).await;

        match &self.strategy {
            UploadStrategy::Local { root } => {
                init_local_upload(root, upload_id, normalized_target).await
            }
            UploadStrategy::S3 { op } => init_s3_upload(op, upload_id, normalized_target).await,
        }
    }

    pub(crate) async fn append_upload_chunk(
        &self,
        handle: &UploadHandle,
        offset: u64,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        self.append_upload_chunk_inner(handle, offset, None, reader)
            .await
    }

    pub(crate) async fn append_upload_chunk_with_token(
        &self,
        handle: &UploadHandle,
        offset: u64,
        writer_token: &str,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        self.append_upload_chunk_inner(handle, offset, Some(writer_token), reader)
            .await
    }

    async fn append_upload_chunk_inner(
        &self,
        handle: &UploadHandle,
        offset: u64,
        writer_token: Option<&str>,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        let upload_id = validate_upload_id(&handle.upload_id)?;
        if !handle.target_key.is_empty() {
            normalize_key(&handle.target_key)?;
        }
        let _guard = self.locks.lock(upload_id).await;

        match &self.strategy {
            UploadStrategy::Local { root } => {
                append_local_chunk(root, upload_id, offset, reader).await
            }
            UploadStrategy::S3 { op } => {
                append_s3_chunk(op, upload_id, offset, writer_token, reader).await
            }
        }
    }

    pub(crate) async fn rollback_upload_chunk(
        &self,
        handle: &UploadHandle,
        offset: u64,
        writer_token: Option<&str>,
    ) -> CoreResult<()> {
        let upload_id = validate_upload_id(&handle.upload_id)?;
        let _guard = self.locks.lock(upload_id).await;

        match &self.strategy {
            UploadStrategy::Local { root } => rollback_local_chunk(root, upload_id, offset).await,
            UploadStrategy::S3 { op } => {
                rollback_s3_chunk(op, upload_id, offset, writer_token).await
            }
        }
    }

    pub(crate) async fn finalize_upload(
        &self,
        handle: &UploadHandle,
        target_key: &str,
    ) -> CoreResult<()> {
        let (upload_id, normalized_target) = validate_finalize_target(handle, target_key)?;
        let guard = self.locks.lock(upload_id).await;

        let res = match &self.strategy {
            UploadStrategy::Local { root } => {
                finalize_local_upload(root, upload_id, normalized_target).await
            }
            UploadStrategy::S3 { op } => finalize_s3_upload(op, upload_id, normalized_target).await,
        };

        if res.is_ok() {
            guard.release_on_completion();
        }
        res
    }

    pub(crate) async fn finalize_upload_from_parts(
        &self,
        handle: &UploadHandle,
        target_key: &str,
        parts: &[UploadPartRecord],
    ) -> CoreResult<()> {
        let (upload_id, normalized_target) = validate_finalize_target(handle, target_key)?;
        let guard = self.locks.lock(upload_id).await;

        let res = match &self.strategy {
            UploadStrategy::Local { root } => {
                finalize_local_upload(root, upload_id, normalized_target).await
            }
            UploadStrategy::S3 { op } => {
                finalize_s3_upload_from_parts(op, upload_id, normalized_target, parts).await
            }
        };

        if res.is_ok() {
            guard.release_on_completion();
        }
        res
    }

    pub(crate) async fn abort_upload(&self, handle: &UploadHandle) -> CoreResult<()> {
        let upload_id = validate_upload_id(&handle.upload_id)?;
        let guard = self.locks.lock(upload_id).await;

        let res = match &self.strategy {
            UploadStrategy::Local { root } => abort_local_upload(root, upload_id).await,
            UploadStrategy::S3 { op } => abort_s3_upload(op, upload_id).await,
        };

        if res.is_ok() {
            guard.release_on_completion();
        }
        res
    }
}

async fn init_local_upload(
    root: &Path,
    upload_id: &str,
    target_key: &str,
) -> CoreResult<UploadHandle> {
    let staging_dir = local_staging_dir(root, upload_id);
    let part_path = local_part_path(&staging_dir);

    tokio::fs::create_dir_all(&staging_dir)
        .await
        .map_err(|err| {
            CoreError::Storage(format!(
                "failed to create upload staging dir '{}': {err}",
                staging_dir.display()
            ))
        })?;

    let file = tokio::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&part_path)
        .await
        .map_err(|err| {
            CoreError::Storage(format!(
                "failed to create staging file '{}': {err}",
                part_path.display()
            ))
        })?;
    file.sync_all().await.map_err(|err| {
        CoreError::Storage(format!(
            "failed to sync staging file '{}': {err}",
            part_path.display()
        ))
    })?;

    tracing::debug!(
        upload_id,
        target_key,
        staging_dir = %staging_dir.display(),
        "initialized local chunked upload"
    );

    Ok(UploadHandle {
        upload_id: upload_id.to_owned(),
        target_key: target_key.to_owned(),
        backend_upload_id: None,
    })
}

async fn append_local_chunk(
    root: &Path,
    upload_id: &str,
    offset: u64,
    mut reader: BoxAsyncRead,
) -> CoreResult<u64> {
    let part_path = local_part_path(&local_staging_dir(root, upload_id));
    let mut file = tokio::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&part_path)
        .await
        .map_err(|err| {
            if err.kind() == IoErrorKind::NotFound {
                CoreError::NotFound(format!("upload '{upload_id}' staging file not found"))
            } else {
                CoreError::Storage(format!(
                    "failed to open staging file '{}': {err}",
                    part_path.display()
                ))
            }
        })?;

    let current_len = file
        .metadata()
        .await
        .map_err(|err| {
            CoreError::Storage(format!(
                "failed to stat staging file '{}': {err}",
                part_path.display()
            ))
        })?
        .len();

    if current_len != offset {
        return Err(CoreError::Conflict(format!(
            "upload '{upload_id}' offset mismatch: expected {current_len}, got {offset}"
        )));
    }

    file.seek(SeekFrom::Start(offset)).await.map_err(|err| {
        CoreError::Storage(format!(
            "failed to seek staging file '{}' to {offset}: {err}",
            part_path.display()
        ))
    })?;

    let mut buf = vec![0u8; IO_CHUNK_SIZE];
    let mut total_written: u64 = 0;

    loop {
        let n = match reader.read(&mut buf).await {
            Ok(n) => n,
            Err(err) => {
                // Roll back any partial chunk bytes so the upload remains resumable from `offset`.
                let _ = file.set_len(offset).await;
                let _ = file.sync_data().await;
                return Err(CoreError::Storage(format!(
                    "failed reading chunk for upload '{upload_id}': {err}"
                )));
            }
        };

        if n == 0 {
            break;
        }

        if let Err(err) = file.write_all(&buf[..n]).await {
            let _ = file.set_len(offset).await;
            let _ = file.sync_data().await;
            return Err(CoreError::Storage(format!(
                "failed writing chunk to '{}': {err}",
                part_path.display()
            )));
        }

        total_written += n as u64;
    }

    file.flush().await.map_err(|err| {
        CoreError::Storage(format!(
            "failed flushing staging file '{}': {err}",
            part_path.display()
        ))
    })?;
    file.sync_data().await.map_err(|err| {
        CoreError::Storage(format!(
            "failed syncing staging file '{}': {err}",
            part_path.display()
        ))
    })?;

    let new_offset = current_len + total_written;
    tracing::debug!(
        upload_id,
        offset,
        new_offset,
        bytes = total_written,
        "appended local upload chunk"
    );
    Ok(new_offset)
}

async fn rollback_local_chunk(root: &Path, upload_id: &str, offset: u64) -> CoreResult<()> {
    let part_path = local_part_path(&local_staging_dir(root, upload_id));
    let file = match tokio::fs::OpenOptions::new()
        .write(true)
        .open(&part_path)
        .await
    {
        Ok(file) => file,
        Err(err) if err.kind() == IoErrorKind::NotFound => return Ok(()),
        Err(err) => {
            return Err(CoreError::Storage(format!(
                "failed to open staging file '{}' for rollback: {err}",
                part_path.display()
            )));
        }
    };
    file.set_len(offset).await.map_err(|err| {
        CoreError::Storage(format!(
            "failed to truncate staging file '{}' to {offset}: {err}",
            part_path.display()
        ))
    })?;
    file.sync_data().await.map_err(|err| {
        CoreError::Storage(format!(
            "failed to sync rolled-back staging file '{}': {err}",
            part_path.display()
        ))
    })?;
    tracing::debug!(upload_id, offset, "rolled back local upload staging chunk");
    Ok(())
}

async fn finalize_local_upload(root: &Path, upload_id: &str, target_key: &str) -> CoreResult<()> {
    let staging_dir = local_staging_dir(root, upload_id);
    let part_path = local_part_path(&staging_dir);

    tokio::fs::metadata(&part_path).await.map_err(|err| {
        if err.kind() == IoErrorKind::NotFound {
            CoreError::NotFound(format!("upload '{upload_id}' staging file not found"))
        } else {
            CoreError::Storage(format!(
                "failed to stat staging file '{}': {err}",
                part_path.display()
            ))
        }
    })?;

    let dest_path = join_validated_relative(root, target_key)?;
    if let Some(parent) = dest_path.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(|err| {
            CoreError::Storage(format!(
                "failed to create target parent dir '{}': {err}",
                parent.display()
            ))
        })?;
    }

    tokio::fs::rename(&part_path, &dest_path)
        .await
        .map_err(|err| {
            CoreError::Storage(format!(
                "failed to move '{}' to '{}': {err}",
                part_path.display(),
                dest_path.display()
            ))
        })?;

    remove_dir_if_exists(&staging_dir).await?;

    tracing::info!(
        upload_id,
        target_key,
        dest = %dest_path.display(),
        "finalized local chunked upload"
    );
    Ok(())
}

async fn abort_local_upload(root: &Path, upload_id: &str) -> CoreResult<()> {
    let staging_dir = local_staging_dir(root, upload_id);
    remove_dir_if_exists(&staging_dir).await?;
    tracing::info!(upload_id, "aborted local chunked upload");
    Ok(())
}

async fn remove_dir_if_exists(dir: &Path) -> CoreResult<()> {
    match tokio::fs::remove_dir_all(dir).await {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == IoErrorKind::NotFound => Ok(()),
        Err(err) => Err(CoreError::Storage(format!(
            "failed to remove staging directory '{}': {err}",
            dir.display()
        ))),
    }
}

async fn init_s3_upload(
    op: &Operator,
    upload_id: &str,
    target_key: &str,
) -> CoreResult<UploadHandle> {
    let meta_key = s3_meta_key(upload_id);
    op.write(&meta_key, Bytes::copy_from_slice(target_key.as_bytes()))
        .await
        .map_err(map_opendal_err)?;

    tracing::debug!(upload_id, target_key, "initialized S3 staged upload");

    Ok(UploadHandle {
        upload_id: upload_id.to_owned(),
        target_key: target_key.to_owned(),
        backend_upload_id: Some(upload_id.to_owned()),
    })
}

/// RAII guard that aborts an uncommitted OpenDAL writer (cancelling S3 multipart uploads) and
/// deletes any partial/staged object if the upload/assemble task is dropped or cancelled.
struct AbortOnDropWriter {
    op: Operator,
    target_key: String,
    writer: Option<opendal::Writer>,
}

impl AbortOnDropWriter {
    fn new(op: Operator, target_key: String, writer: opendal::Writer) -> Self {
        Self {
            op,
            target_key,
            writer: Some(writer),
        }
    }

    async fn write(&mut self, bs: Bytes) -> CoreResult<()> {
        let Some(writer) = self.writer.as_mut() else {
            return Err(CoreError::Storage(
                "writer already closed or aborted".into(),
            ));
        };
        if let Err(err) = writer.write(bs).await {
            self.abort_and_delete().await;
            return Err(map_opendal_err(err));
        }
        Ok(())
    }

    async fn copy_from(&mut self, from: &str, range: std::ops::Range<u64>) -> CoreResult<()> {
        let Some(writer) = self.writer.as_mut() else {
            return Err(CoreError::Storage(
                "writer already closed or aborted".into(),
            ));
        };
        if let Err(err) = writer.copy_from(from, range).await {
            self.abort_and_delete().await;
            return Err(map_opendal_err(err));
        }
        Ok(())
    }

    async fn close(mut self) -> CoreResult<()> {
        if let Some(mut writer) = self.writer.take() {
            if let Err(err) = writer.close().await {
                let _ = writer.abort().await;
                let _ = self.op.delete(&self.target_key).await;
                return Err(map_opendal_err(err));
            }
        }
        Ok(())
    }

    async fn abort_and_delete(&mut self) {
        if let Some(mut writer) = self.writer.take() {
            let _ = writer.abort().await;
            let _ = self.op.delete(&self.target_key).await;
        }
    }
}

impl Drop for AbortOnDropWriter {
    fn drop(&mut self) {
        if let Some(mut writer) = self.writer.take() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let op = self.op.clone();
                let target_key = self.target_key.clone();
                handle.spawn(async move {
                    let _ = writer.abort().await;
                    let _ = op.delete(&target_key).await;
                });
            }
        }
    }
}

/// RAII guard that deletes an uncommitted staged S3 part object if the chunk task exits early.
struct S3PartAbortGuard {
    op: Operator,
    part_key: String,
    committed: bool,
}

impl Drop for S3PartAbortGuard {
    fn drop(&mut self) {
        if !self.committed {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let op = self.op.clone();
                let part_key = self.part_key.clone();
                handle.spawn(async move {
                    let _ = op.delete(&part_key).await;
                });
            }
        }
    }
}

async fn append_s3_chunk(
    op: &Operator,
    upload_id: &str,
    offset: u64,
    writer_token: Option<&str>,
    mut reader: BoxAsyncRead,
) -> CoreResult<u64> {
    let meta_key = s3_meta_key(upload_id);
    op.stat(&meta_key).await.map_err(map_opendal_err)?;

    let mut buf = vec![0u8; IO_CHUNK_SIZE];
    let first_n = reader.read(&mut buf).await.map_err(|err| {
        CoreError::Storage(format!(
            "failed reading chunk for upload '{upload_id}': {err}"
        ))
    })?;

    // Short-circuit 0-byte PATCH chunks without opening an S3 writer or leaving an orphan part.
    if first_n == 0 {
        tracing::debug!(upload_id, offset, "skipped 0-byte S3 upload chunk");
        return Ok(offset);
    }

    let part_key = match writer_token {
        Some(token) => StorageKeys::upload_part_unique(upload_id, offset, token)?,
        None => s3_part_key(upload_id, offset),
    };
    let mut abort_guard = S3PartAbortGuard {
        op: op.clone(),
        part_key: part_key.clone(),
        committed: false,
    };

    let raw_writer = op
        .writer_with(&part_key)
        .chunk(OPENDAL_PART_CHUNK_SIZE)
        .concurrent(OPENDAL_PART_CONCURRENT)
        .await
        .map_err(map_opendal_err)?;
    let mut writer = AbortOnDropWriter::new(op.clone(), part_key.clone(), raw_writer);

    if let Err(err) = writer.write(Bytes::copy_from_slice(&buf[..first_n])).await {
        abort_guard.committed = true;
        return Err(err);
    }

    let mut total_written: u64 = first_n as u64;

    loop {
        let n = match reader.read(&mut buf).await {
            Ok(n) => n,
            Err(err) => {
                writer.abort_and_delete().await;
                abort_guard.committed = true;
                return Err(CoreError::Storage(format!(
                    "failed reading chunk for upload '{upload_id}': {err}"
                )));
            }
        };

        if n == 0 {
            break;
        }

        if let Err(err) = writer.write(Bytes::copy_from_slice(&buf[..n])).await {
            abort_guard.committed = true;
            return Err(err);
        }

        total_written += n as u64;
    }

    if let Err(err) = writer.close().await {
        abort_guard.committed = true;
        return Err(err);
    }
    abort_guard.committed = true;

    let new_offset = offset + total_written;
    tracing::debug!(
        upload_id,
        offset,
        new_offset,
        bytes = total_written,
        part_key,
        "appended S3 staged upload chunk"
    );
    Ok(new_offset)
}

async fn rollback_s3_chunk(
    op: &Operator,
    upload_id: &str,
    offset: u64,
    writer_token: Option<&str>,
) -> CoreResult<()> {
    if let Some(token) = writer_token {
        let part_key = StorageKeys::upload_part_unique(upload_id, offset, token)?;
        match op.delete(&part_key).await {
            Ok(()) => {}
            Err(err) if err.kind() == OpendalErrorKind::NotFound => {}
            Err(err) => return Err(map_opendal_err(err)),
        }
    }
    Ok(())
}

async fn finalize_s3_upload_from_parts(
    op: &Operator,
    upload_id: &str,
    target_key: &str,
    parts: &[UploadPartRecord],
) -> CoreResult<()> {
    let meta_key = s3_meta_key(upload_id);
    op.stat(&meta_key).await.map_err(map_opendal_err)?;

    let mut ordered_parts: Vec<&UploadPartRecord> = parts.iter().collect();
    ordered_parts.sort_by_key(|part| part.part_number);

    let mut expected_offset = 0u64;
    let mut part_slices = Vec::with_capacity(ordered_parts.len());
    for part in &ordered_parts {
        if part.size_bytes == 0 {
            return Err(CoreError::Validation(format!(
                "upload '{upload_id}' part {} must have non-zero size",
                part.part_number
            )));
        }
        if part.offset_start != expected_offset {
            return Err(CoreError::Validation(format!(
                "upload '{upload_id}' part {} offset mismatch: expected {expected_offset}, got {}",
                part.part_number, part.offset_start
            )));
        }
        expected_offset = expected_offset
            .checked_add(part.size_bytes)
            .ok_or_else(|| {
                CoreError::Validation(format!("upload '{upload_id}' part sizes overflow u64"))
            })?;
        let part_key = normalize_key(&part.storage_key)?.to_owned();
        part_slices.push((part_key, part.size_bytes));
    }

    assemble_s3_parts(op, upload_id, target_key, &part_slices).await?;

    tracing::info!(
        upload_id,
        target_key,
        parts = ordered_parts.len(),
        "finalized S3 staged upload from parts"
    );
    Ok(())
}

async fn finalize_s3_upload(op: &Operator, upload_id: &str, target_key: &str) -> CoreResult<()> {
    let meta_key = s3_meta_key(upload_id);
    op.stat(&meta_key).await.map_err(map_opendal_err)?;

    let part_slices: Vec<(String, u64)> = list_s3_parts(op, upload_id)
        .await?
        .into_iter()
        .filter(|(_, size)| *size > 0)
        .collect();

    let part_count = part_slices.len();
    assemble_s3_parts(op, upload_id, target_key, &part_slices).await?;

    tracing::info!(
        upload_id,
        target_key,
        parts = part_count,
        "finalized S3 staged upload"
    );
    Ok(())
}

async fn assemble_s3_parts(
    op: &Operator,
    upload_id: &str,
    target_key: &str,
    parts: &[(String, u64)],
) -> CoreResult<()> {
    const MAX_S3_SINGLE_COPY_BYTES: u64 = 5 * 1024 * 1024 * 1024;
    const S3_MULTIPART_COPY_SLICE_BYTES: u64 = 1024 * 1024 * 1024;

    match parts {
        [] => {
            op.write(target_key, Bytes::new())
                .await
                .map_err(map_opendal_err)?;
        }
        [(part_key, size_bytes)] if *size_bytes <= MAX_S3_SINGLE_COPY_BYTES => {
            op.copy(part_key, target_key)
                .await
                .map_err(map_opendal_err)?;
        }
        [(part_key, size_bytes)] if op.info().capability().write_can_copy_from => {
            let slice_size =
                usize::try_from(S3_MULTIPART_COPY_SLICE_BYTES).unwrap_or(OPENDAL_PART_CHUNK_SIZE);
            let raw_writer = op
                .writer_with(target_key)
                .chunk(slice_size)
                .concurrent(OPENDAL_PART_CONCURRENT)
                .await
                .map_err(map_opendal_err)?;
            let mut writer = AbortOnDropWriter::new(op.clone(), target_key.to_string(), raw_writer);
            let mut offset = 0u64;
            while offset < *size_bytes {
                let end = offset
                    .saturating_add(S3_MULTIPART_COPY_SLICE_BYTES)
                    .min(*size_bytes);
                writer.copy_from(part_key, offset..end).await?;
                offset = end;
            }
            writer.close().await?;
        }
        many => {
            if op.info().capability().write_can_copy_from {
                if let Some(copy_chunk_size) = uniform_s3_copy_part_size(many) {
                    let raw_writer = op
                        .writer_with(target_key)
                        .chunk(copy_chunk_size)
                        .concurrent(OPENDAL_PART_CONCURRENT)
                        .await
                        .map_err(map_opendal_err)?;
                    let mut writer =
                        AbortOnDropWriter::new(op.clone(), target_key.to_string(), raw_writer);
                    for (part_key, size_bytes) in many {
                        if *size_bytes == 0 {
                            continue;
                        }
                        writer.copy_from(part_key, 0..*size_bytes).await?;
                    }
                    writer.close().await?;
                    return finalize_cleanup_after_assemble(op, upload_id, target_key).await;
                }
            }

            let raw_writer = op
                .writer_with(target_key)
                .chunk(OPENDAL_PART_CHUNK_SIZE)
                .concurrent(OPENDAL_PART_CONCURRENT)
                .await
                .map_err(map_opendal_err)?;
            let mut writer = AbortOnDropWriter::new(op.clone(), target_key.to_string(), raw_writer);

            for (part_key, size_bytes) in many {
                if *size_bytes == 0 {
                    continue;
                }
                let reader = match op.reader(part_key).await {
                    Ok(reader) => reader,
                    Err(err) => {
                        writer.abort_and_delete().await;
                        return Err(map_opendal_err(err));
                    }
                };

                let mut stream = match reader.into_bytes_stream(0..*size_bytes).await {
                    Ok(stream) => stream,
                    Err(err) => {
                        writer.abort_and_delete().await;
                        return Err(map_opendal_err(err));
                    }
                };

                while let Some(chunk_res) = stream.next().await {
                    let chunk = match chunk_res {
                        Ok(chunk) => chunk,
                        Err(err) => {
                            writer.abort_and_delete().await;
                            return Err(CoreError::Storage(format!(
                                "failed reading staged part '{part_key}': {err}"
                            )));
                        }
                    };
                    writer.write(chunk).await?;
                }
            }

            writer.close().await?;
        }
    }

    finalize_cleanup_after_assemble(op, upload_id, target_key).await
}

fn uniform_s3_copy_part_size(parts: &[(String, u64)]) -> Option<usize> {
    const MIN_S3_PART_BYTES: u64 = 5 * 1024 * 1024;
    const MAX_S3_COPY_BYTES: u64 = 5 * 1024 * 1024 * 1024;
    if parts.len() < 2 {
        return None;
    }
    let non_trailing = &parts[..parts.len() - 1];
    let first_size = non_trailing[0].1;
    if !(MIN_S3_PART_BYTES..=MAX_S3_COPY_BYTES).contains(&first_size) {
        return None;
    }
    if non_trailing.iter().any(|(_, sz)| *sz != first_size) {
        return None;
    }
    let trailing_size = parts[parts.len() - 1].1;
    if trailing_size == 0 || trailing_size > MAX_S3_COPY_BYTES {
        return None;
    }
    usize::try_from(first_size).ok()
}

async fn finalize_cleanup_after_assemble(
    op: &Operator,
    upload_id: &str,
    target_key: &str,
) -> CoreResult<()> {
    if let Err(err) = cleanup_s3_staging(op, upload_id).await {
        tracing::warn!(
            upload_id,
            target_key,
            error = %err,
            "failed to clean up S3 upload staging after finalizing target"
        );
    }

    Ok(())
}

async fn abort_s3_upload(op: &Operator, upload_id: &str) -> CoreResult<()> {
    cleanup_s3_staging(op, upload_id).await?;
    tracing::info!(upload_id, "aborted S3 staged upload");
    Ok(())
}

async fn list_s3_parts(op: &Operator, upload_id: &str) -> CoreResult<Vec<(String, u64)>> {
    let prefix = s3_parts_prefix(upload_id);
    let entries = match op.list(&prefix).await {
        Ok(entries) => entries,
        Err(err) if err.kind() == OpendalErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(map_opendal_err(err)),
    };

    let mut parts: Vec<(String, u64)> = entries
        .into_iter()
        .filter(|entry| entry.metadata().is_file() && entry.path().starts_with(&prefix))
        .map(|entry| (entry.path().to_owned(), entry.metadata().content_length()))
        .collect();
    parts.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(parts)
}

async fn cleanup_s3_staging(op: &Operator, upload_id: &str) -> CoreResult<()> {
    let prefix = format!("uploads/{upload_id}/");
    match op.delete_with(&prefix).recursive(true).await {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == OpendalErrorKind::NotFound => Ok(()),
        Err(err) => Err(map_opendal_err(err)),
    }
}

fn validate_finalize_target<'a>(
    handle: &'a UploadHandle,
    target_key: &'a str,
) -> CoreResult<(&'a str, &'a str)> {
    let upload_id = validate_upload_id(&handle.upload_id)?;
    let normalized_target = normalize_key(target_key)?;
    if !handle.target_key.is_empty() {
        let handle_target = normalize_key(&handle.target_key)?;
        if handle_target != normalized_target {
            return Err(CoreError::Validation(format!(
                "finalize target_key '{normalized_target}' does not match upload handle target_key '{handle_target}'"
            )));
        }
    }
    Ok((upload_id, normalized_target))
}

pub(crate) fn validate_upload_id(upload_id: &str) -> CoreResult<&str> {
    if upload_id.is_empty()
        || upload_id == "."
        || upload_id.contains('/')
        || upload_id.contains('\\')
        || upload_id.contains("..")
        || upload_id.contains('\0')
    {
        return Err(CoreError::Validation(format!(
            "invalid upload_id: '{upload_id}'"
        )));
    }
    Ok(upload_id)
}

fn local_staging_dir(root: &Path, upload_id: &str) -> PathBuf {
    root.join("uploads").join(upload_id)
}

fn local_part_path(staging_dir: &Path) -> PathBuf {
    staging_dir.join("part.bin")
}

pub(crate) fn join_validated_relative(root: &Path, rel_key: &str) -> CoreResult<PathBuf> {
    let mut out = root.to_path_buf();
    for component in Path::new(rel_key).components() {
        match component {
            Component::Normal(seg) => out.push(seg),
            _ => {
                return Err(CoreError::Validation(format!(
                    "invalid object storage key: '{rel_key}'"
                )))
            }
        }
    }
    Ok(out)
}

fn s3_meta_key(upload_id: &str) -> String {
    format!("uploads/{upload_id}/meta")
}

fn s3_parts_prefix(upload_id: &str) -> String {
    format!("uploads/{upload_id}/parts/")
}

fn s3_part_key(upload_id: &str, offset: u64) -> String {
    StorageKeys::upload_part(upload_id, offset)
        .unwrap_or_else(|_| format!("uploads/{upload_id}/parts/{offset:020}"))
}

#[cfg(test)]
mod tests {
    use opendal::services::Fs;

    use super::*;

    fn fs_operator(root: &Path) -> Operator {
        let builder = Fs::default().root(&root.to_string_lossy());
        Operator::new(builder).unwrap()
    }

    #[tokio::test]
    async fn s3_strategy_stages_parts_directly_and_assembles_from_parts() {
        let dir = tempfile::tempdir().unwrap();
        let op = fs_operator(dir.path());
        let coord = UploadCoordinator {
            strategy: UploadStrategy::S3 { op: op.clone() },
            locks: UploadLockRegistry::default(),
        };

        let handle = coord
            .init_upload("up_s3_1", "videos/v1/raw/source.mp4")
            .await
            .unwrap();
        assert_eq!(handle.backend_upload_id.as_deref(), Some("up_s3_1"));

        let payload_part1: Vec<u8> = (0..80_000).map(|i| (i % 251) as u8).collect();
        let off1 = coord
            .append_upload_chunk(
                &handle,
                0,
                Box::new(std::io::Cursor::new(payload_part1.clone())),
            )
            .await
            .unwrap();
        assert_eq!(off1, 80_000);
        assert!(op.stat(&s3_part_key("up_s3_1", 0)).await.is_ok());

        let off2 = coord
            .append_upload_chunk(&handle, 80_000, Box::new(std::io::Cursor::new(b"tail")))
            .await
            .unwrap();
        assert_eq!(off2, 80_004);
        assert!(op.stat(&s3_part_key("up_s3_1", 80_000)).await.is_ok());

        let parts = vec![
            UploadPartRecord {
                upload_id: "up_s3_1".into(),
                part_number: 1,
                storage_key: s3_part_key("up_s3_1", 0),
                offset_start: 0,
                size_bytes: 80_000,
            },
            UploadPartRecord {
                upload_id: "up_s3_1".into(),
                part_number: 2,
                storage_key: s3_part_key("up_s3_1", 80_000),
                offset_start: 80_000,
                size_bytes: 4,
            },
        ];

        coord
            .finalize_upload_from_parts(&handle, "videos/v1/raw/source.mp4", &parts)
            .await
            .unwrap();

        let assembled = op.read("videos/v1/raw/source.mp4").await.unwrap();
        let mut expected = payload_part1;
        expected.extend_from_slice(b"tail");
        assert_eq!(assembled.to_bytes().as_ref(), &expected[..]);
        assert!(!dir.path().join("uploads/up_s3_1").exists());
    }

    #[tokio::test]
    async fn s3_strategy_finalize_from_parts_handles_zero_and_single_part() {
        let dir = tempfile::tempdir().unwrap();
        let op = fs_operator(dir.path());
        let coord = UploadCoordinator {
            strategy: UploadStrategy::S3 { op: op.clone() },
            locks: UploadLockRegistry::default(),
        };

        // 0-byte upload (no parts)
        let empty_handle = coord
            .init_upload("up_s3_empty", "videos/v0/raw/source.mp4")
            .await
            .unwrap();
        coord
            .finalize_upload_from_parts(&empty_handle, "videos/v0/raw/source.mp4", &[])
            .await
            .unwrap();
        assert_eq!(
            op.read("videos/v0/raw/source.mp4")
                .await
                .unwrap()
                .to_bytes()
                .len(),
            0
        );
        assert!(!dir.path().join("uploads/up_s3_empty").exists());

        // 1-part upload (server-side copy path)
        let single_handle = coord
            .init_upload("up_s3_single", "videos/v1s/raw/source.mp4")
            .await
            .unwrap();
        let off = coord
            .append_upload_chunk(
                &single_handle,
                0,
                Box::new(std::io::Cursor::new(b"single-part-bytes")),
            )
            .await
            .unwrap();
        assert_eq!(off, 17);
        coord
            .finalize_upload_from_parts(
                &single_handle,
                "videos/v1s/raw/source.mp4",
                &[UploadPartRecord {
                    upload_id: "up_s3_single".into(),
                    part_number: 1,
                    storage_key: s3_part_key("up_s3_single", 0),
                    offset_start: 0,
                    size_bytes: 17,
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            op.read("videos/v1s/raw/source.mp4")
                .await
                .unwrap()
                .to_bytes()
                .as_ref(),
            b"single-part-bytes"
        );
        assert!(!dir.path().join("uploads/up_s3_single").exists());
    }

    #[tokio::test]
    async fn s3_strategy_abort_cleans_up_staged_parts() {
        let dir = tempfile::tempdir().unwrap();
        let op = fs_operator(dir.path());
        let coord = UploadCoordinator {
            strategy: UploadStrategy::S3 { op },
            locks: UploadLockRegistry::default(),
        };

        let handle = coord
            .init_upload("up_s3_abort", "videos/v1/raw/aborted.mp4")
            .await
            .unwrap();
        coord
            .append_upload_chunk(&handle, 0, Box::new(std::io::Cursor::new(b"partial")))
            .await
            .unwrap();
        coord.abort_upload(&handle).await.unwrap();
        assert!(!dir.path().join("uploads/up_s3_abort").exists());
        assert!(matches!(
            coord
                .finalize_upload(&handle, "videos/v1/raw/aborted.mp4")
                .await,
            Err(CoreError::NotFound(_))
        ));
        assert_eq!(coord.locks.len(), 0);
    }

    #[tokio::test]
    async fn lock_registry_does_not_leak_on_not_found_or_evict_reused_upload_id() {
        let dir = tempfile::tempdir().unwrap();
        let coord = UploadCoordinator::new(
            StorageBackendKind::Local,
            fs_operator(dir.path()),
            Some(dir.path().to_path_buf()),
        )
        .unwrap();

        let missing = UploadHandle {
            upload_id: "missing_up".into(),
            target_key: "videos/v1/raw/missing.mp4".into(),
            backend_upload_id: None,
        };
        assert!(matches!(
            coord
                .append_upload_chunk(&missing, 0, Box::new(std::io::Cursor::new(b"abc")))
                .await,
            Err(CoreError::NotFound(_))
        ));
        assert_eq!(coord.locks.len(), 0);

        assert!(matches!(
            coord
                .finalize_upload(&missing, "videos/v1/raw/missing.mp4")
                .await,
            Err(CoreError::NotFound(_))
        ));
        assert_eq!(coord.locks.len(), 0);

        // Full lifecycle + conflict path also leaves zero leaked entries.
        let handle = coord
            .init_upload("up_cycle", "videos/v1/raw/cycle.mp4")
            .await
            .unwrap();
        assert!(matches!(
            coord
                .append_upload_chunk(&handle, 5, Box::new(std::io::Cursor::new(b"bad")))
                .await,
            Err(CoreError::Conflict(_))
        ));
        coord
            .append_upload_chunk(&handle, 0, Box::new(std::io::Cursor::new(b"ok")))
            .await
            .unwrap();
        coord
            .finalize_upload(&handle, "videos/v1/raw/cycle.mp4")
            .await
            .unwrap();
        assert_eq!(coord.locks.len(), 0);

        // Verify release_exact and release_if_unused never evict a newer Arc for the same upload_id.
        let registry = UploadLockRegistry::default();
        let stale_arc = Arc::new(AsyncMutex::new(()));
        let newer_guard = registry.lock("reused_up").await;
        assert_eq!(registry.len(), 1);

        registry.release_exact("reused_up", &stale_arc);
        registry.release_if_unused("reused_up", &stale_arc);
        assert_eq!(registry.len(), 1);

        // A second waiter keeps strong_count > 2 so release_if_unused does not evict while held.
        let current_arc = {
            let map = registry
                .locks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            Arc::clone(map.get("reused_up").unwrap())
        };
        registry.release_if_unused("reused_up", &current_arc);
        assert_eq!(registry.len(), 1);

        drop(current_arc);
        newer_guard.release_on_completion();
        assert_eq!(registry.len(), 0);
    }

    #[tokio::test]
    async fn s3_strategy_checks_meta_skips_zero_byte_patch_and_validates_part_contiguity() {
        let dir = tempfile::tempdir().unwrap();
        let op = fs_operator(dir.path());
        let coord = UploadCoordinator {
            strategy: UploadStrategy::S3 { op: op.clone() },
            locks: UploadLockRegistry::default(),
        };

        // 1. append_s3_chunk on aborted/missing upload returns NotFound.
        let handle = coord
            .init_upload("up_s3_val", "videos/v1/raw/source.mp4")
            .await
            .unwrap();
        coord.abort_upload(&handle).await.unwrap();
        assert!(matches!(
            coord
                .append_upload_chunk_with_token(
                    &handle,
                    0,
                    "tok_1",
                    Box::new(std::io::Cursor::new(b"abc")),
                )
                .await,
            Err(CoreError::NotFound(_))
        ));

        // 2. 0-byte PATCH creates no orphan part object.
        let handle = coord
            .init_upload("up_s3_zero_patch", "videos/v2/raw/source.mp4")
            .await
            .unwrap();
        let off = coord
            .append_upload_chunk_with_token(
                &handle,
                0,
                "tok_zero",
                Box::new(std::io::Cursor::new(b"")),
            )
            .await
            .unwrap();
        assert_eq!(off, 0);
        assert!(list_s3_parts(&op, "up_s3_zero_patch")
            .await
            .unwrap()
            .is_empty());

        // 3. Unique writer-token-scoped part keys isolate concurrent/stale writers.
        let off1 = coord
            .append_upload_chunk_with_token(
                &handle,
                0,
                "tok_a",
                Box::new(std::io::Cursor::new(b"hello ")),
            )
            .await
            .unwrap();
        assert_eq!(off1, 6);
        let key1 = StorageKeys::upload_part_unique("up_s3_zero_patch", 0, "tok_a").unwrap();
        assert!(op.stat(&key1).await.is_ok());

        let off2 = coord
            .append_upload_chunk_with_token(
                &handle,
                6,
                "tok_b",
                Box::new(std::io::Cursor::new(b"world")),
            )
            .await
            .unwrap();
        assert_eq!(off2, 11);
        let key2 = StorageKeys::upload_part_unique("up_s3_zero_patch", 6, "tok_b").unwrap();
        let listed = list_s3_parts(&op, "up_s3_zero_patch").await.unwrap();
        assert_eq!(listed, vec![(key1.clone(), 6), (key2.clone(), 5)]);

        // 4. Reject non-contiguous, out-of-order, or zero-size upload_parts.
        let gap_parts = vec![
            UploadPartRecord {
                upload_id: "up_s3_zero_patch".into(),
                part_number: 1,
                storage_key: key1.clone(),
                offset_start: 0,
                size_bytes: 6,
            },
            UploadPartRecord {
                upload_id: "up_s3_zero_patch".into(),
                part_number: 2,
                storage_key: key2.clone(),
                offset_start: 8,
                size_bytes: 5,
            },
        ];
        assert!(matches!(
            coord
                .finalize_upload_from_parts(&handle, "videos/v2/raw/source.mp4", &gap_parts)
                .await,
            Err(CoreError::Validation(_))
        ));

        let zero_size_parts = vec![UploadPartRecord {
            upload_id: "up_s3_zero_patch".into(),
            part_number: 1,
            storage_key: key1.clone(),
            offset_start: 0,
            size_bytes: 0,
        }];
        assert!(matches!(
            coord
                .finalize_upload_from_parts(&handle, "videos/v2/raw/source.mp4", &zero_size_parts)
                .await,
            Err(CoreError::Validation(_))
        ));

        // 5. Valid contiguous parts succeed even when passed out-of-order (sorted by part_number).
        let valid_parts = vec![
            UploadPartRecord {
                upload_id: "up_s3_zero_patch".into(),
                part_number: 2,
                storage_key: key2,
                offset_start: 6,
                size_bytes: 5,
            },
            UploadPartRecord {
                upload_id: "up_s3_zero_patch".into(),
                part_number: 1,
                storage_key: key1,
                offset_start: 0,
                size_bytes: 6,
            },
        ];
        coord
            .finalize_upload_from_parts(&handle, "videos/v2/raw/source.mp4", &valid_parts)
            .await
            .unwrap();
        assert_eq!(
            op.read("videos/v2/raw/source.mp4")
                .await
                .unwrap()
                .to_bytes()
                .as_ref(),
            b"hello world"
        );
    }

    #[tokio::test]
    async fn local_rollback_truncates_part_file_back_to_offset() {
        let dir = tempfile::tempdir().unwrap();
        let coord = UploadCoordinator::new(
            StorageBackendKind::Local,
            fs_operator(dir.path()),
            Some(dir.path().to_path_buf()),
        )
        .unwrap();
        let handle = coord
            .init_upload("up_rb", "videos/v1/raw/source.mp4")
            .await
            .unwrap();
        let off = coord
            .append_upload_chunk(&handle, 0, Box::new(std::io::Cursor::new(b"abcdef")))
            .await
            .unwrap();
        assert_eq!(off, 6);
        let off2 = coord
            .append_upload_chunk(&handle, 6, Box::new(std::io::Cursor::new(b"ghij")))
            .await
            .unwrap();
        assert_eq!(off2, 10);

        coord.rollback_upload_chunk(&handle, 6, None).await.unwrap();
        let part_path = local_part_path(&local_staging_dir(dir.path(), "up_rb"));
        assert_eq!(tokio::fs::metadata(&part_path).await.unwrap().len(), 6);
    }

    #[test]
    fn uniform_s3_copy_part_size_validates_bounds_and_equality() {
        const FIVE_MIB: u64 = 5 * 1024 * 1024;
        const EIGHT_MIB: u64 = 8 * 1024 * 1024;

        // Single part uses op.copy, not multipart UploadPartCopy.
        assert_eq!(uniform_s3_copy_part_size(&[("p1".into(), EIGHT_MIB)]), None);
        // Non-trailing parts >= 5 MiB and equal, trailing <= 5 GiB -> eligible.
        assert_eq!(
            uniform_s3_copy_part_size(&[
                ("p1".into(), EIGHT_MIB),
                ("p2".into(), EIGHT_MIB),
                ("p3".into(), 123_456),
            ]),
            Some(EIGHT_MIB as usize)
        );
        // Sub-5 MiB non-trailing part -> must fall back to buffered 8 MiB re-chunking.
        assert_eq!(
            uniform_s3_copy_part_size(&[
                ("p1".into(), 2 * 1024 * 1024),
                ("p2".into(), 2 * 1024 * 1024),
                ("p3".into(), 100),
            ]),
            None
        );
        // Unequal non-trailing parts -> must fall back so Cloudflare R2 InvalidPart is impossible.
        assert_eq!(
            uniform_s3_copy_part_size(&[
                ("p1".into(), EIGHT_MIB),
                ("p2".into(), FIVE_MIB),
                ("p3".into(), 100),
            ]),
            None
        );
    }
}
