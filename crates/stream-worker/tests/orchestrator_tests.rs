use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use futures_util::stream;
use stream_core::{
    AppConfig, AudioCodec, BoxAsyncRead, ByteStream, Codec, CoreError, CoreResult, EncodedTrack,
    HeartbeatOutcome, JobQueue, MediaInspector, MediaProbe, MetadataStore, ObjectMeta,
    PackageArtifacts, PackageRequest, Packager, ProgressSink, Rendition, StorageBackend,
    StorageKeys, TranscodeArtifacts, TranscodeEngine, TranscodeJob, TranscodeRequest, UploadHandle,
    UploadPartRecord, UploadSession, VideoAsset, VideoStatus, WebhookEvent, WebhookNotifier,
    WebhookOutboxEntry, WebhookOutboxStatus,
};
use stream_worker::{CancellationRegistry, OrchestratorDeps, PipelineOrchestrator, WorkerConfig};
use tempfile::TempDir;
use tokio::io::AsyncReadExt;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

type PutHook = (String, Box<dyn Fn() + Send + Sync>);
type TransitionRecord = (VideoStatus, Option<u8>, Option<String>);

#[derive(Default)]
struct InMemoryStorage {
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
    delete_prefix_calls: Mutex<Vec<String>>,
    abort_upload_calls: Mutex<Vec<String>>,
    stale_excluded_calls: Mutex<Vec<Vec<String>>>,
    fail_delete_prefix: Mutex<Option<String>>,
    fail_put_stream_after: Mutex<Option<usize>>,
    fail_put_stream_key_suffix: Mutex<Option<String>>,
    put_stream_calls: AtomicUsize,
    put_stream_order: Mutex<Vec<String>>,
    put_stream_delay: Mutex<Option<Duration>>,
    put_stream_in_flight: AtomicUsize,
    put_stream_max_in_flight: AtomicUsize,
    open_read_calls: AtomicUsize,
    local_root: Mutex<Option<PathBuf>>,
    on_put_stream_key_prefix: Mutex<Option<PutHook>>,
}

impl InMemoryStorage {
    fn new() -> Self {
        Self::default()
    }

    fn seed(&self, key: &str, data: &[u8]) {
        self.objects
            .lock()
            .unwrap()
            .insert(key.to_string(), data.to_vec());
    }

    fn get(&self, key: &str) -> Option<Vec<u8>> {
        self.objects.lock().unwrap().get(key).cloned()
    }

    fn keys_with_prefix(&self, prefix: &str) -> Vec<String> {
        self.objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect()
    }

    fn set_fail_put_stream_after(&self, count: usize) {
        *self.fail_put_stream_after.lock().unwrap() = Some(count);
    }

    fn set_fail_put_stream_key_suffix(&self, suffix: &str) {
        *self.fail_put_stream_key_suffix.lock().unwrap() = Some(suffix.to_string());
    }

    fn set_put_stream_delay(&self, delay: Duration) {
        *self.put_stream_delay.lock().unwrap() = Some(delay);
    }

    fn set_local_root(&self, root: PathBuf) {
        *self.local_root.lock().unwrap() = Some(root);
    }

    fn put_stream_order(&self) -> Vec<String> {
        self.put_stream_order.lock().unwrap().clone()
    }

    fn set_on_put_prefix_hook<F>(&self, prefix: &str, hook: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        *self.on_put_stream_key_prefix.lock().unwrap() = Some((prefix.to_string(), Box::new(hook)));
    }
}

#[async_trait]
impl StorageBackend for InMemoryStorage {
    async fn put_stream(&self, key: &str, mut reader: BoxAsyncRead) -> CoreResult<u64> {
        let in_flight = self.put_stream_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.put_stream_max_in_flight
            .fetch_max(in_flight, Ordering::SeqCst);

        let call_num = self.put_stream_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(limit) = *self.fail_put_stream_after.lock().unwrap() {
            if call_num > limit {
                self.put_stream_in_flight.fetch_sub(1, Ordering::SeqCst);
                return Err(CoreError::Storage(format!(
                    "simulated upload failure at call {call_num} for '{key}'"
                )));
            }
        }
        if let Some(suffix) = self.fail_put_stream_key_suffix.lock().unwrap().as_deref() {
            if key.ends_with(suffix) {
                self.put_stream_in_flight.fetch_sub(1, Ordering::SeqCst);
                return Err(CoreError::Storage(format!(
                    "simulated upload failure matching suffix '{suffix}' for '{key}'"
                )));
            }
        }
        let delay = *self.put_stream_delay.lock().unwrap();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        let mut buf = Vec::new();
        let read_res = reader.read_to_end(&mut buf).await;
        self.put_stream_in_flight.fetch_sub(1, Ordering::SeqCst);
        read_res.map_err(|e| CoreError::Storage(e.to_string()))?;
        let len = buf.len() as u64;
        self.objects.lock().unwrap().insert(key.to_string(), buf);
        self.put_stream_order.lock().unwrap().push(key.to_string());

        let hook = self.on_put_stream_key_prefix.lock().unwrap();
        if let Some((prefix, f)) = hook.as_ref() {
            if key.starts_with(prefix) {
                f();
            }
        }
        Ok(len)
    }

    async fn put_bytes(&self, key: &str, bytes: Bytes) -> CoreResult<()> {
        self.objects
            .lock()
            .unwrap()
            .insert(key.to_string(), bytes.to_vec());
        Ok(())
    }

    async fn open_read(
        &self,
        key: &str,
        _range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
        self.open_read_calls.fetch_add(1, Ordering::SeqCst);
        let data = self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .ok_or_else(|| CoreError::NotFound(format!("object '{key}'")))?;
        let chunk = Bytes::from(data);
        Ok(Box::pin(stream::once(async move { Ok(chunk) })))
    }

    async fn stat(&self, key: &str) -> CoreResult<ObjectMeta> {
        let size = self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .map(|v| v.len() as u64)
            .ok_or_else(|| CoreError::NotFound(format!("object '{key}'")))?;
        Ok(ObjectMeta {
            size,
            content_type: None,
            etag: None,
            last_modified: None,
        })
    }

    async fn delete_prefix(&self, prefix: &str) -> CoreResult<()> {
        self.delete_prefix_calls
            .lock()
            .unwrap()
            .push(prefix.to_string());
        if let Some(fail_prefix) = self.fail_delete_prefix.lock().unwrap().as_deref() {
            if prefix.starts_with(fail_prefix) {
                return Err(CoreError::Storage(format!(
                    "simulated delete_prefix failure for '{prefix}'"
                )));
            }
        }
        let mut map = self.objects.lock().unwrap();
        map.retain(|k, _| !k.starts_with(prefix));
        Ok(())
    }

    async fn init_upload(&self, upload_id: &str, target_key: &str) -> CoreResult<UploadHandle> {
        Ok(UploadHandle {
            upload_id: upload_id.to_string(),
            target_key: target_key.to_string(),
            backend_upload_id: None,
        })
    }

    async fn append_upload_chunk(
        &self,
        _handle: &UploadHandle,
        _offset: u64,
        _reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        Ok(0)
    }

    async fn copy_object(&self, src_key: &str, dst_key: &str) -> CoreResult<()> {
        let data = self
            .objects
            .lock()
            .unwrap()
            .get(src_key)
            .cloned()
            .ok_or_else(|| CoreError::NotFound(format!("object '{src_key}'")))?;
        self.objects
            .lock()
            .unwrap()
            .insert(dst_key.to_string(), data);
        Ok(())
    }

    async fn finalize_upload(&self, _handle: &UploadHandle, _target_key: &str) -> CoreResult<()> {
        Ok(())
    }

    async fn abort_upload(&self, handle: &UploadHandle) -> CoreResult<()> {
        self.abort_upload_calls
            .lock()
            .unwrap()
            .push(handle.upload_id.clone());
        Ok(())
    }

    async fn cleanup_stale_staging(&self, _older_than_secs: u64) -> CoreResult<u64> {
        Ok(0)
    }

    async fn cleanup_stale_staging_excluding(
        &self,
        _older_than_secs: u64,
        protected_prefixes: &[String],
    ) -> CoreResult<u64> {
        self.stale_excluded_calls
            .lock()
            .unwrap()
            .push(protected_prefixes.to_vec());
        Ok(0)
    }

    fn public_url(&self, _key: &str) -> Option<String> {
        None
    }

    fn local_file_path(&self, key: &str) -> Option<PathBuf> {
        self.local_root
            .lock()
            .unwrap()
            .as_ref()
            .map(|root| root.join(key))
    }
}

#[derive(Default)]
struct InMemoryMetadata {
    videos: Mutex<HashMap<String, VideoAsset>>,
    uploads: Mutex<HashMap<String, UploadSession>>,
    upload_leases: Mutex<HashMap<String, (String, chrono::DateTime<Utc>)>>,
    upload_parts: Mutex<HashMap<String, Vec<UploadPartRecord>>>,
    renditions: Mutex<HashMap<String, Vec<Rendition>>>,
    status_transitions: Mutex<Vec<TransitionRecord>>,
    outbox: Mutex<Vec<WebhookOutboxEntry>>,
    runtime_policy: Mutex<Option<stream_core::RuntimePolicySnapshot>>,
}

impl InMemoryMetadata {
    fn new() -> Self {
        Self::default()
    }

    fn insert_video(&self, asset: VideoAsset) {
        self.videos.lock().unwrap().insert(asset.id.clone(), asset);
    }

    fn insert_upload(&self, upload: UploadSession) {
        self.uploads
            .lock()
            .unwrap()
            .insert(upload.id.clone(), upload);
    }

    fn mark_deleted_sync(&self, video_id: &str) {
        if let Some(v) = self.videos.lock().unwrap().get_mut(video_id) {
            v.status = VideoStatus::Deleted;
        }
    }

    fn transitions(&self) -> Vec<TransitionRecord> {
        self.status_transitions.lock().unwrap().clone()
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_upload_chunk_in_memory(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        completed_at: Option<chrono::DateTime<Utc>>,
        part: Option<&UploadPartRecord>,
        release_lease: bool,
    ) -> CoreResult<()> {
        let mut leases = self.upload_leases.lock().unwrap();
        let Some((tok, _)) = leases.get(upload_id) else {
            return Err(CoreError::Conflict("writer lease missing".into()));
        };
        if tok != writer_token {
            return Err(CoreError::Conflict("writer lease mismatch".into()));
        }
        let mut uploads = self.uploads.lock().unwrap();
        let u = uploads
            .get_mut(upload_id)
            .ok_or_else(|| CoreError::NotFound(upload_id.to_string()))?;
        if u.completed || u.received_bytes != expected_offset {
            return Err(CoreError::Conflict("upload state/offset mismatch".into()));
        }
        u.received_bytes = new_offset;
        if completed_at.is_some() {
            u.completed = true;
        }
        u.updated_at = Utc::now();
        if let Some(p) = part {
            self.upload_parts
                .lock()
                .unwrap()
                .entry(upload_id.to_string())
                .or_default()
                .push(p.clone());
        }
        if release_lease {
            leases.remove(upload_id);
        }
        Ok(())
    }
}

#[async_trait]
impl MetadataStore for InMemoryMetadata {
    async fn create_video(&self, asset: &VideoAsset, _upload: &UploadSession) -> CoreResult<()> {
        self.videos
            .lock()
            .unwrap()
            .insert(asset.id.clone(), asset.clone());
        Ok(())
    }

    async fn get_video(&self, video_id: &str) -> CoreResult<VideoAsset> {
        self.videos
            .lock()
            .unwrap()
            .get(video_id)
            .cloned()
            .ok_or_else(|| CoreError::NotFound(format!("video '{video_id}'")))
    }

    async fn list_videos(&self, _limit: u32, _offset: u32) -> CoreResult<Vec<VideoAsset>> {
        Ok(self.videos.lock().unwrap().values().cloned().collect())
    }

    async fn transition_video_status(
        &self,
        video_id: &str,
        next: VideoStatus,
        progress_pct: Option<u8>,
        error_message: Option<&str>,
    ) -> CoreResult<()> {
        let mut videos = self.videos.lock().unwrap();
        let video = videos
            .get_mut(video_id)
            .ok_or_else(|| CoreError::NotFound(format!("video '{video_id}'")))?;
        video.status.transition_to(next)?;
        video.status = next;
        if let Some(pct) = progress_pct {
            video.progress_pct = pct;
        }
        if let Some(msg) = error_message {
            video.error_message = Some(msg.to_string());
        } else if next == VideoStatus::Ready {
            video.error_message = None;
        }
        video.updated_at = Utc::now();
        self.status_transitions.lock().unwrap().push((
            next,
            progress_pct,
            error_message.map(ToOwned::to_owned),
        ));
        Ok(())
    }

    async fn set_video_stage_progress(
        &self,
        video_id: &str,
        progress_pct: u8,
        stage_detail: Option<&str>,
    ) -> CoreResult<()> {
        let mut videos = self.videos.lock().unwrap();
        let video = videos
            .get_mut(video_id)
            .ok_or_else(|| CoreError::NotFound(format!("video '{video_id}'")))?;
        if video.status != VideoStatus::Processing {
            return Err(CoreError::InvalidState {
                from: video.status.as_str().to_string(),
                to: VideoStatus::Processing.as_str().to_string(),
            });
        }
        video.progress_pct = progress_pct;
        if let Some(detail) = stage_detail {
            video.stage_detail = Some(detail.to_string());
        }
        video.updated_at = Utc::now();
        self.status_transitions.lock().unwrap().push((
            VideoStatus::Processing,
            Some(progress_pct),
            stage_detail.map(ToOwned::to_owned),
        ));
        Ok(())
    }

    async fn set_video_metadata(
        &self,
        video_id: &str,
        duration_secs: f64,
        width: u32,
        height: u32,
        has_dash: bool,
    ) -> CoreResult<()> {
        let mut videos = self.videos.lock().unwrap();
        let video = videos
            .get_mut(video_id)
            .ok_or_else(|| CoreError::NotFound(format!("video '{video_id}'")))?;
        video.duration_secs = Some(duration_secs);
        video.source_width = Some(width);
        video.source_height = Some(height);
        video.has_dash = has_dash;
        video.hls_master_key = Some(StorageKeys::cmaf_master_hls(video_id)?);
        video.dash_manifest_key = has_dash
            .then(|| StorageKeys::cmaf_manifest_dash(video_id))
            .transpose()?;
        video.poster_key = Some(StorageKeys::poster_thumbnail(video_id)?);
        Ok(())
    }

    async fn set_storyboard_key(
        &self,
        video_id: &str,
        storyboard_key: Option<&str>,
    ) -> CoreResult<()> {
        let mut videos = self.videos.lock().unwrap();
        let video = videos
            .get_mut(video_id)
            .ok_or_else(|| CoreError::NotFound(format!("video '{video_id}'")))?;
        video.storyboard_key = storyboard_key.map(ToOwned::to_owned);
        Ok(())
    }

    async fn save_renditions(&self, video_id: &str, renditions: &[Rendition]) -> CoreResult<()> {
        self.renditions
            .lock()
            .unwrap()
            .insert(video_id.to_string(), renditions.to_vec());
        Ok(())
    }

    async fn get_renditions(&self, video_id: &str) -> CoreResult<Vec<Rendition>> {
        Ok(self
            .renditions
            .lock()
            .unwrap()
            .get(video_id)
            .cloned()
            .unwrap_or_default())
    }

    async fn get_upload_session(&self, upload_id: &str) -> CoreResult<UploadSession> {
        self.uploads
            .lock()
            .unwrap()
            .get(upload_id)
            .cloned()
            .ok_or_else(|| CoreError::NotFound(upload_id.to_string()))
    }

    async fn get_upload_by_video(&self, video_id: &str) -> CoreResult<Option<UploadSession>> {
        Ok(self
            .uploads
            .lock()
            .unwrap()
            .values()
            .find(|u| u.video_id == video_id)
            .cloned())
    }

    async fn update_upload_offset(
        &self,
        upload_id: &str,
        bytes_received: u64,
        completed_at: Option<chrono::DateTime<Utc>>,
    ) -> CoreResult<()> {
        let mut uploads = self.uploads.lock().unwrap();
        let u = uploads
            .get_mut(upload_id)
            .ok_or_else(|| CoreError::NotFound(upload_id.to_string()))?;
        u.received_bytes = bytes_received;
        if completed_at.is_some() {
            u.completed = true;
        }
        u.updated_at = Utc::now();
        Ok(())
    }

    async fn acquire_upload_writer(
        &self,
        upload_id: &str,
        expected_offset: u64,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()> {
        let uploads = self.uploads.lock().unwrap();
        let u = uploads
            .get(upload_id)
            .ok_or_else(|| CoreError::NotFound(upload_id.to_string()))?;
        if u.completed || u.received_bytes != expected_offset {
            return Err(CoreError::Conflict("upload state/offset mismatch".into()));
        }
        let now = Utc::now();
        let mut leases = self.upload_leases.lock().unwrap();
        if let Some((_, exp)) = leases.get(upload_id) {
            if *exp > now {
                return Err(CoreError::Conflict("active writer lease".into()));
            }
        }
        leases.insert(
            upload_id.to_string(),
            (
                writer_token.to_string(),
                now + chrono::Duration::seconds(lease_secs),
            ),
        );
        Ok(())
    }

    async fn renew_upload_writer(
        &self,
        upload_id: &str,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()> {
        let uploads = self.uploads.lock().unwrap();
        let u = uploads
            .get(upload_id)
            .ok_or_else(|| CoreError::NotFound(upload_id.to_string()))?;
        if u.completed {
            return Err(CoreError::Conflict("upload already completed".into()));
        }
        let mut leases = self.upload_leases.lock().unwrap();
        let Some((tok, exp)) = leases.get_mut(upload_id) else {
            return Err(CoreError::Conflict("lease missing".into()));
        };
        if tok != writer_token {
            return Err(CoreError::Conflict("lease mismatch".into()));
        }
        *exp = Utc::now() + chrono::Duration::seconds(lease_secs);
        Ok(())
    }

    async fn record_upload_chunk(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()> {
        self.commit_upload_chunk_in_memory(
            upload_id,
            writer_token,
            expected_offset,
            new_offset,
            None,
            part,
            false,
        )
    }

    async fn commit_upload_chunk_and_release(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        completed_at: Option<chrono::DateTime<Utc>>,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()> {
        self.commit_upload_chunk_in_memory(
            upload_id,
            writer_token,
            expected_offset,
            new_offset,
            completed_at,
            part,
            true,
        )
    }

    async fn release_upload_writer(&self, upload_id: &str, writer_token: &str) -> CoreResult<()> {
        let mut leases = self.upload_leases.lock().unwrap();
        if leases
            .get(upload_id)
            .is_some_and(|(tok, _)| tok == writer_token)
        {
            leases.remove(upload_id);
        }
        Ok(())
    }

    async fn mark_upload_expired(&self, upload_id: &str, writer_token: &str) -> CoreResult<()> {
        let video_id = {
            let mut leases = self.upload_leases.lock().unwrap();
            let Some((tok, _)) = leases.get(upload_id) else {
                return Err(CoreError::Conflict("writer lease missing".into()));
            };
            if tok != writer_token {
                return Err(CoreError::Conflict("writer lease mismatch".into()));
            }
            let mut uploads = self.uploads.lock().unwrap();
            let u = uploads
                .get_mut(upload_id)
                .ok_or_else(|| CoreError::NotFound(upload_id.to_string()))?;
            if u.completed {
                return Err(CoreError::Conflict("upload already completed".into()));
            }
            let mut videos = self.videos.lock().unwrap();
            let v = videos
                .get_mut(&u.video_id)
                .ok_or_else(|| CoreError::NotFound(u.video_id.clone()))?;
            v.status.transition_to(VideoStatus::Failed)?;
            v.status = VideoStatus::Failed;
            v.error_message = Some("upload expired".to_string());
            v.updated_at = Utc::now();
            u.completed = true;
            u.updated_at = Utc::now();
            leases.remove(upload_id);
            u.video_id.clone()
        };
        let _ = video_id;
        self.status_transitions.lock().unwrap().push((
            VideoStatus::Failed,
            None,
            Some("upload expired".to_string()),
        ));
        Ok(())
    }

    async fn list_upload_parts(&self, upload_id: &str) -> CoreResult<Vec<UploadPartRecord>> {
        Ok(self
            .upload_parts
            .lock()
            .unwrap()
            .get(upload_id)
            .cloned()
            .unwrap_or_default())
    }

    async fn find_expired_uploads(
        &self,
        older_than: chrono::DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<UploadSession>> {
        let now = Utc::now();
        let leases = self.upload_leases.lock().unwrap();
        let videos = self.videos.lock().unwrap();
        let mut expired: Vec<UploadSession> = self
            .uploads
            .lock()
            .unwrap()
            .values()
            .filter(|u| {
                !u.completed
                    && u.updated_at < older_than
                    && !leases.get(&u.id).is_some_and(|(_, exp)| *exp > now)
                    && videos
                        .get(&u.video_id)
                        .is_some_and(|v| v.status == VideoStatus::Uploading)
            })
            .cloned()
            .collect();
        expired.sort_by(|a, b| {
            a.updated_at
                .cmp(&b.updated_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        expired.truncate(limit as usize);
        Ok(expired)
    }

    async fn enqueue_webhook_outbox(&self, entry: &WebhookOutboxEntry) -> CoreResult<()> {
        self.outbox.lock().unwrap().push(entry.clone());
        Ok(())
    }

    async fn claim_due_webhook_outbox(
        &self,
        now: chrono::DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>> {
        let videos = self.videos.lock().unwrap();
        let mut outbox = self.outbox.lock().unwrap();
        let mut claimed = Vec::new();
        for entry in outbox.iter_mut() {
            let not_deleted = videos
                .get(&entry.video_id)
                .is_none_or(|v| v.status != VideoStatus::Deleted);
            if not_deleted
                && entry.status == WebhookOutboxStatus::Pending
                && entry.next_attempt_at <= now
            {
                let lease_token = stream_core::new_id();
                entry.lease_token = Some(lease_token);
                entry.next_attempt_at = now + chrono::Duration::seconds(60);
                claimed.push(entry.clone());
                if claimed.len() >= limit as usize {
                    break;
                }
            }
        }
        Ok(claimed)
    }

    async fn mark_webhook_delivered(&self, id: &str, lease_token: &str) -> CoreResult<bool> {
        let mut outbox = self.outbox.lock().unwrap();
        let Some(entry) = outbox.iter_mut().find(|e| e.id == id) else {
            return Ok(false);
        };
        if entry.status != WebhookOutboxStatus::Pending
            || entry.lease_token.as_deref() != Some(lease_token)
        {
            return Ok(false);
        }
        entry.status = WebhookOutboxStatus::Delivered;
        entry.lease_token = None;
        entry.last_error = None;
        entry.updated_at = Utc::now();
        Ok(true)
    }

    async fn reschedule_webhook_outbox(
        &self,
        id: &str,
        lease_token: &str,
        attempts: u32,
        next_attempt_at: chrono::DateTime<Utc>,
        last_error: &str,
        dead_letter: bool,
    ) -> CoreResult<bool> {
        let mut outbox = self.outbox.lock().unwrap();
        let Some(entry) = outbox.iter_mut().find(|e| e.id == id) else {
            return Ok(false);
        };
        if entry.status != WebhookOutboxStatus::Pending
            || entry.lease_token.as_deref() != Some(lease_token)
        {
            return Ok(false);
        }
        entry.attempts = attempts;
        entry.next_attempt_at = next_attempt_at;
        entry.lease_token = None;
        entry.last_error = Some(last_error.to_string());
        entry.status = if dead_letter {
            WebhookOutboxStatus::DeadLetter
        } else {
            WebhookOutboxStatus::Pending
        };
        entry.updated_at = Utc::now();
        Ok(true)
    }

    async fn get_runtime_policy(&self) -> CoreResult<Option<stream_core::RuntimePolicySnapshot>> {
        Ok(self.runtime_policy.lock().unwrap().clone())
    }

    async fn upsert_runtime_policy(
        &self,
        policy: &stream_core::RuntimePolicySnapshot,
    ) -> CoreResult<stream_core::RuntimePolicySnapshot> {
        let mut guard = self.runtime_policy.lock().unwrap();
        let next_ver = guard.as_ref().map_or(1, |p| p.version + 1);
        let mut saved = policy.clone();
        saved.version = next_ver;
        saved.updated_at = Utc::now();
        *guard = Some(saved.clone());
        Ok(saved)
    }

    async fn list_storage_profiles(&self) -> CoreResult<Vec<stream_core::StorageProfileRecord>> {
        Ok(Vec::new())
    }

    async fn get_storage_profile(
        &self,
        _id: &str,
    ) -> CoreResult<Option<stream_core::StorageProfileRecord>> {
        Ok(None)
    }

    async fn list_active_upload_ids(
        &self,
        _cutoff: chrono::DateTime<Utc>,
        _now: chrono::DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<String>> {
        let uploads = self.uploads.lock().unwrap();
        Ok(uploads
            .values()
            .filter(|u| !u.completed)
            .take(limit as usize)
            .map(|u| u.id.clone())
            .collect())
    }

    async fn upsert_worker_heartbeat(
        &self,
        _worker: &stream_core::AdminWorkerRecord,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn append_execution_log(
        &self,
        _entry: &stream_core::ExecutionLogEntry,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn prune_execution_logs(&self, _cutoff: chrono::DateTime<Utc>) -> CoreResult<u64> {
        Ok(0)
    }

    async fn record_video_stage_timing(
        &self,
        _video_id: &str,
        _stage: &str,
        _duration_ms: u64,
        _updated_at: chrono::DateTime<Utc>,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn get_tenant_quota(
        &self,
        _tenant_id: &str,
    ) -> CoreResult<Option<stream_core::TenantQuotaPolicy>> {
        Ok(None)
    }

    async fn claim_next_deletion_job(
        &self,
        _now: chrono::DateTime<Utc>,
    ) -> CoreResult<Option<stream_core::DeletionJobRecord>> {
        Ok(None)
    }

    async fn finalize_leased_video_artifacts(
        &self,
        input: &stream_core::FinalizeVideoCompletion<'_>,
    ) -> CoreResult<()> {
        self.set_video_metadata(
            input.video_id,
            input.duration_secs,
            input.source_width,
            input.source_height,
            input.has_dash,
        )
        .await?;
        self.set_storyboard_key(input.video_id, input.storyboard_vtt_key)
            .await?;
        self.save_renditions(input.video_id, input.renditions)
            .await?;
        self.transition_video_status_with_outbox(
            input.video_id,
            VideoStatus::Ready,
            Some(100),
            None,
            input.outbox_entry,
        )
        .await
    }
}

#[derive(Default)]
struct InMemoryQueue {
    pending: Mutex<VecDeque<TranscodeJob>>,
    completed: Mutex<Vec<(String, String)>>,
    failed: Mutex<Vec<(String, String, String, i64)>>,
    released_after: Mutex<Vec<(String, String, Duration)>>,
    heartbeats: Mutex<Vec<(String, String, i64)>>,
    claimed_count: AtomicUsize,
    cancel_on_heartbeat: AtomicBool,
    conflict_on_heartbeat: AtomicBool,
}

impl InMemoryQueue {
    fn new() -> Self {
        Self::default()
    }

    fn push_job(&self, job: TranscodeJob) {
        self.pending.lock().unwrap().push_back(job);
    }

    fn completed_jobs(&self) -> Vec<(String, String)> {
        self.completed.lock().unwrap().clone()
    }

    fn failed_jobs(&self) -> Vec<(String, String, String, i64)> {
        self.failed.lock().unwrap().clone()
    }

    fn heartbeats(&self) -> Vec<(String, String, i64)> {
        self.heartbeats.lock().unwrap().clone()
    }

    fn request_remote_cancel(&self) {
        self.cancel_on_heartbeat.store(true, Ordering::SeqCst);
    }

    fn force_heartbeat_conflict(&self) {
        self.conflict_on_heartbeat.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl JobQueue for InMemoryQueue {
    async fn enqueue(&self, video_id: &str, max_attempts: u32) -> CoreResult<String> {
        let mut job = test_job(video_id);
        job.max_attempts = max_attempts;
        job.attempts = 0;
        let id = job.id.clone();
        self.pending.lock().unwrap().push_back(job);
        Ok(id)
    }

    async fn claim_next(
        &self,
        worker_id: &str,
        _lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>> {
        let mut pending = self.pending.lock().unwrap();
        let Some(mut job) = pending.pop_front() else {
            return Ok(None);
        };
        job.attempts += 1;
        job.claimed_by = Some(worker_id.to_string());
        self.claimed_count.fetch_add(1, Ordering::SeqCst);
        Ok(Some(job))
    }

    async fn heartbeat(&self, job_id: &str, worker_id: &str, lease_secs: i64) -> CoreResult<()> {
        self.heartbeats.lock().unwrap().push((
            job_id.to_string(),
            worker_id.to_string(),
            lease_secs,
        ));
        Ok(())
    }

    async fn heartbeat_checked(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<HeartbeatOutcome> {
        self.heartbeat(job_id, worker_id, lease_secs).await?;
        if self.conflict_on_heartbeat.load(Ordering::SeqCst) {
            return Err(CoreError::Conflict(format!(
                "simulated lease loss for job '{job_id}'"
            )));
        }
        if self.cancel_on_heartbeat.load(Ordering::SeqCst) {
            Ok(HeartbeatOutcome::CancelRequested)
        } else {
            Ok(HeartbeatOutcome::Continue)
        }
    }

    async fn complete(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        self.completed
            .lock()
            .unwrap()
            .push((job_id.to_string(), worker_id.to_string()));
        Ok(())
    }

    async fn fail(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
    ) -> CoreResult<()> {
        self.failed.lock().unwrap().push((
            job_id.to_string(),
            worker_id.to_string(),
            error.to_string(),
            retry_after_secs,
        ));
        Ok(())
    }

    async fn release_lease(&self, job_id: &str, _worker_id: &str) -> CoreResult<()> {
        let mut job = test_job(&format!("vid_{}", job_id));
        job.id = job_id.to_string();
        job.claimed_by = None;
        job.attempts = 0;
        self.pending.lock().unwrap().push_back(job);
        Ok(())
    }

    async fn release_lease_after(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: Duration,
    ) -> CoreResult<()> {
        self.released_after.lock().unwrap().push((
            job_id.to_string(),
            worker_id.to_string(),
            delay,
        ));
        self.release_lease(job_id, worker_id).await
    }

    async fn reclaim_or_deadletter_expired_leases(
        &self,
        _now: chrono::DateTime<Utc>,
        _retry_after_secs: i64,
    ) -> CoreResult<stream_core::ExpiredLeaseSweepReport> {
        Ok(stream_core::ExpiredLeaseSweepReport::default())
    }
}

struct MockInspector {
    result: Mutex<Option<CoreResult<MediaProbe>>>,
}

impl MockInspector {
    fn ok() -> Self {
        Self {
            result: Mutex::new(Some(Ok(MediaProbe {
                width: 1280,
                height: 720,
                rotation_deg: 0,
                display_width: 1280,
                display_height: 720,
                fps: 30.0,
                duration_secs: 12.5,
                has_audio: true,
                video_codec: "h264".to_string(),
                audio_codec: Some("aac".to_string()),
                pix_fmt: Some("yuv420p".to_string()),
            }))),
        }
    }

    fn failing(msg: &str) -> Self {
        Self {
            result: Mutex::new(Some(Err(CoreError::Media(msg.to_string())))),
        }
    }
}

#[async_trait]
impl MediaInspector for MockInspector {
    async fn probe(&self, _input_path: &Path) -> CoreResult<MediaProbe> {
        self.result
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| Err(CoreError::Media("no probe configured".into())))
    }
}

enum TranscodeBehavior {
    EmitProgressAndFiles {
        progress_steps: Vec<u8>,
        delay: Duration,
    },
    EmitProgressFilesAndStoryboard {
        progress_steps: Vec<u8>,
    },
    DeleteVideoMidTranscode {
        meta: Arc<InMemoryMetadata>,
    },
    WaitForCancellation {
        started: Arc<Notify>,
    },
    TrackConcurrency {
        in_flight: Arc<AtomicUsize>,
        max_seen: Arc<AtomicUsize>,
        delay: Duration,
        started: Option<Arc<Notify>>,
    },
}

struct MockTranscoder {
    behavior: TranscodeBehavior,
}

#[async_trait]
impl TranscodeEngine for MockTranscoder {
    async fn transcode(
        &self,
        req: TranscodeRequest,
        progress: ProgressSink,
        cancel: CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        tokio::fs::create_dir_all(&req.output_dir)
            .await
            .map_err(|e| CoreError::Media(e.to_string()))?;

        match &self.behavior {
            TranscodeBehavior::EmitProgressAndFiles {
                progress_steps,
                delay,
            } => {
                for &pct in progress_steps {
                    progress(pct);
                }
                if !delay.is_zero() {
                    tokio::select! {
                        _ = cancel.cancelled() => return Err(CoreError::Cancelled),
                        _ = tokio::time::sleep(*delay) => {}
                    }
                }
            }
            TranscodeBehavior::EmitProgressFilesAndStoryboard { progress_steps } => {
                for &pct in progress_steps {
                    progress(pct);
                }
            }
            TranscodeBehavior::DeleteVideoMidTranscode { meta } => {
                progress(25);
                meta.mark_deleted_sync(&req.video_id);
            }
            TranscodeBehavior::WaitForCancellation { started } => {
                started.notify_one();
                cancel.cancelled().await;
                return Err(CoreError::Cancelled);
            }
            TranscodeBehavior::TrackConcurrency {
                in_flight,
                max_seen,
                delay,
                started,
            } => {
                let current = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                max_seen.fetch_max(current, Ordering::SeqCst);
                if let Some(notify) = started {
                    notify.notify_one();
                }
                tokio::time::sleep(*delay).await;
                in_flight.fetch_sub(1, Ordering::SeqCst);
                progress(100);
            }
        }

        let poster_path = req.output_dir.join("poster.jpg");
        tokio::fs::write(&poster_path, b"jpeg-poster-bytes")
            .await
            .map_err(|e| CoreError::Media(e.to_string()))?;

        let mut tracks = Vec::new();
        for profile in &req.profiles {
            let track_path = req.output_dir.join(format!("video_{}.mp4", profile.name));
            tokio::fs::write(&track_path, b"mp4-track-bytes")
                .await
                .map_err(|e| CoreError::Media(e.to_string()))?;
            tracks.push(EncodedTrack {
                profile_name: profile.name.clone(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: profile.max_width,
                height: profile.max_height,
                fps: Some(30.0),
                bitrate_kbps: profile.maxrate_kbps,
                audio_kbps: Some(profile.audio_kbps),
                file_path: track_path,
                size_bytes: Some(15),
            });
        }

        let (storyboard_sprite_path, storyboard_vtt_path) = if matches!(
            self.behavior,
            TranscodeBehavior::EmitProgressFilesAndStoryboard { .. }
        ) {
            let sprite_path = req.output_dir.join("sprite.jpg");
            let vtt_path = req.output_dir.join("storyboard.vtt");
            tokio::fs::write(&sprite_path, b"jpeg-sprite-bytes")
                .await
                .map_err(|e| CoreError::Media(e.to_string()))?;
            tokio::fs::write(
                &vtt_path,
                b"WEBVTT\n\n00:00:00.000 --> 00:00:01.000\nsprite.jpg#xywh=0,0,160,90\n",
            )
            .await
            .map_err(|e| CoreError::Media(e.to_string()))?;
            (Some(sprite_path), Some(vtt_path))
        } else {
            (None, None)
        };

        Ok(TranscodeArtifacts {
            tracks,
            poster_path: Some(poster_path),
            storyboard_sprite_path,
            storyboard_vtt_path,
        })
    }
}

struct MockPackager {
    has_dash: bool,
}

#[async_trait]
impl Packager for MockPackager {
    async fn package(
        &self,
        req: PackageRequest,
        cancel: CancellationToken,
    ) -> CoreResult<PackageArtifacts> {
        if cancel.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        tokio::fs::create_dir_all(&req.output_dir)
            .await
            .map_err(|e| CoreError::Media(e.to_string()))?;
        tokio::fs::write(req.output_dir.join("master.m3u8"), b"#EXTM3U\n")
            .await
            .map_err(|e| CoreError::Media(e.to_string()))?;

        let dash_manifest_rel_path = if self.has_dash {
            tokio::fs::write(req.output_dir.join("manifest.mpd"), b"<MPD/>")
                .await
                .map_err(|e| CoreError::Media(e.to_string()))?;
            Some("manifest.mpd".to_string())
        } else {
            None
        };

        let mut renditions = Vec::new();
        for track in &req.tracks {
            let dir_name = format!("v_{}", track.profile_name);
            let sub = req.output_dir.join(&dir_name);
            tokio::fs::create_dir_all(&sub)
                .await
                .map_err(|e| CoreError::Media(e.to_string()))?;
            tokio::fs::write(sub.join("playlist.m3u8"), b"#EXTM3U\n")
                .await
                .map_err(|e| CoreError::Media(e.to_string()))?;
            tokio::fs::write(sub.join("init.mp4"), b"init-box")
                .await
                .map_err(|e| CoreError::Media(e.to_string()))?;
            tokio::fs::write(sub.join("seg_00001.m4s"), b"seg-data")
                .await
                .map_err(|e| CoreError::Media(e.to_string()))?;

            renditions.push(Rendition {
                id: format!("ren_{}", track.profile_name),
                video_id: req.video_id.clone(),
                profile_name: track.profile_name.clone(),
                codec: track.codec,
                audio_codec: track.audio_codec,
                width: track.width,
                height: track.height,
                bitrate_kbps: track.bitrate_kbps,
                audio_kbps: track.audio_kbps,
                playlist_key: StorageKeys::cmaf_file(
                    &req.video_id,
                    &format!("{dir_name}/playlist.m3u8"),
                )?,
                size_bytes: Some(26),
                created_at: Utc::now(),
            });
        }

        Ok(PackageArtifacts {
            output_dir: req.output_dir,
            hls_master_rel_path: "master.m3u8".to_string(),
            dash_manifest_rel_path,
            renditions,
            has_dash: self.has_dash,
        })
    }
}

#[derive(Default)]
struct RecordingWebhook {
    events: Mutex<Vec<WebhookEvent>>,
    should_fail: AtomicBool,
}

impl RecordingWebhook {
    fn new(should_fail: bool) -> Self {
        Self {
            events: Mutex::new(Vec::new()),
            should_fail: AtomicBool::new(should_fail),
        }
    }

    fn events(&self) -> Vec<WebhookEvent> {
        self.events.lock().unwrap().clone()
    }
}

#[async_trait]
impl WebhookNotifier for RecordingWebhook {
    async fn notify(&self, event: WebhookEvent) -> CoreResult<()> {
        self.events.lock().unwrap().push(event);
        if self.should_fail.load(Ordering::SeqCst) {
            return Err(CoreError::External("webhook endpoint down".into()));
        }
        Ok(())
    }
}

fn test_video(video_id: &str) -> VideoAsset {
    let mut asset = VideoAsset::new_vod(
        video_id,
        Some("Demo".into()),
        Some("demo.mp4".into()),
        Some("https://example.com/hook".into()),
    );
    asset.status = VideoStatus::Queued;
    asset.source_key = Some(StorageKeys::raw_source(video_id, "mp4").unwrap());
    asset
}

fn test_job(video_id: &str) -> TranscodeJob {
    let now = Utc::now();
    TranscodeJob {
        id: "job_1".to_string(),
        video_id: video_id.to_string(),
        source_key: StorageKeys::raw_source(video_id, "mp4").unwrap(),
        attempts: 1,
        max_attempts: 3,
        dispatch_generation: 1,
        claimed_by: Some("worker-test".to_string()),
        lease_expires_at: None,
        next_run_at: now,
        last_error: None,
        parent_job_id: None,
        job_kind: "full".to_string(),
        chunk_index: None,
        chunk_meta_json: None,
        created_at: now,
        updated_at: now,
    }
}

struct TestHarness {
    _staging_root: TempDir,
    staging_path: PathBuf,
    storage: Arc<InMemoryStorage>,
    meta: Arc<InMemoryMetadata>,
    queue: Arc<InMemoryQueue>,
    webhook: Arc<RecordingWebhook>,
    cancellation: Arc<CancellationRegistry>,
    orchestrator: PipelineOrchestrator,
}

impl TestHarness {
    async fn new() -> Self {
        Self::builder().build().await
    }

    async fn new_with_delete_mid_transcode(video_id: &str) -> Self {
        let meta = Arc::new(InMemoryMetadata::new());
        let mut video = test_video(video_id);
        video.id = video_id.to_string();
        meta.insert_video(video);
        Self::builder()
            .with_meta(meta.clone())
            .with_transcoder(Arc::new(MockTranscoder {
                behavior: TranscodeBehavior::DeleteVideoMidTranscode { meta },
            }))
            .build()
            .await
    }

    fn builder() -> HarnessBuilder {
        HarnessBuilder::default()
    }

    fn staging_exists(&self, job_id: &str) -> bool {
        let prefix = format!("{job_id}-");
        std::fs::read_dir(&self.staging_path)
            .ok()
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .any(|entry| {
                entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name == job_id || name.starts_with(&prefix))
            })
    }

    fn storage_has_cmaf(&self, video_id: &str) -> bool {
        let prefix = StorageKeys::cmaf_prefix(video_id).unwrap();
        !self.storage.keys_with_prefix(&prefix).is_empty()
    }
}

#[derive(Default)]
struct HarnessBuilder {
    storage: Option<Arc<InMemoryStorage>>,
    meta: Option<Arc<InMemoryMetadata>>,
    queue: Option<Arc<InMemoryQueue>>,
    inspector: Option<Arc<dyn MediaInspector>>,
    transcoder: Option<Arc<dyn TranscodeEngine>>,
    packager: Option<Arc<dyn Packager>>,
    webhook: Option<Arc<RecordingWebhook>>,
    cancellation: Option<Arc<CancellationRegistry>>,
    delete_raw_after_ready: bool,
    max_concurrent_jobs: Option<usize>,
    worker_config: Option<WorkerConfig>,
    seed_default_video: bool,
}

impl HarnessBuilder {
    fn with_meta(mut self, meta: Arc<InMemoryMetadata>) -> Self {
        self.meta = Some(meta);
        self
    }

    fn with_transcoder(mut self, transcoder: Arc<dyn TranscodeEngine>) -> Self {
        self.transcoder = Some(transcoder);
        self
    }

    fn with_inspector(mut self, inspector: Arc<dyn MediaInspector>) -> Self {
        self.inspector = Some(inspector);
        self
    }

    fn with_packager(mut self, packager: Arc<dyn Packager>) -> Self {
        self.packager = Some(packager);
        self
    }

    fn with_webhook(mut self, webhook: Arc<RecordingWebhook>) -> Self {
        self.webhook = Some(webhook);
        self
    }

    fn with_storage(mut self, storage: Arc<InMemoryStorage>) -> Self {
        self.storage = Some(storage);
        self
    }

    fn with_delete_raw(mut self, delete_raw: bool) -> Self {
        self.delete_raw_after_ready = delete_raw;
        self
    }

    fn with_max_concurrent(mut self, max: usize) -> Self {
        self.max_concurrent_jobs = Some(max);
        self
    }

    fn with_worker_config(mut self, cfg: WorkerConfig) -> Self {
        self.worker_config = Some(cfg);
        self
    }

    async fn build(self) -> TestHarness {
        let staging_root = TempDir::new().unwrap();
        let staging_path = staging_root.path().to_path_buf();

        let storage = self
            .storage
            .unwrap_or_else(|| Arc::new(InMemoryStorage::new()));
        if storage.get("videos/vid_1/raw/source.mp4").is_none() {
            storage.seed("videos/vid_1/raw/source.mp4", b"raw-video-bytes");
        }

        let meta = self.meta.unwrap_or_else(|| {
            let m = Arc::new(InMemoryMetadata::new());
            m.insert_video(test_video("vid_1"));
            m
        });
        let _ = self.seed_default_video;

        let queue = self.queue.unwrap_or_else(|| Arc::new(InMemoryQueue::new()));
        let inspector = self
            .inspector
            .unwrap_or_else(|| Arc::new(MockInspector::ok()));
        let transcoder = self.transcoder.unwrap_or_else(|| {
            Arc::new(MockTranscoder {
                behavior: TranscodeBehavior::EmitProgressAndFiles {
                    progress_steps: vec![0, 2, 5, 7, 35, 38, 100],
                    delay: Duration::ZERO,
                },
            })
        });
        let packager = self
            .packager
            .unwrap_or_else(|| Arc::new(MockPackager { has_dash: true }));
        let webhook = self
            .webhook
            .unwrap_or_else(|| Arc::new(RecordingWebhook::new(false)));
        let cancellation = self
            .cancellation
            .unwrap_or_else(|| Arc::new(CancellationRegistry::new()));

        let mut cfg = AppConfig::default();
        cfg.transcoder.raw_staging_dir = staging_path.to_string_lossy().into_owned();
        cfg.storage.delete_raw_after_ready = self.delete_raw_after_ready;
        if let Some(max) = self.max_concurrent_jobs {
            cfg.transcoder.max_concurrent_jobs = max;
        }

        let deps = OrchestratorDeps {
            storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(
                storage.clone(),
                "local",
            )),
            storage: storage.clone(),
            metadata: meta.clone(),
            queue: queue.clone(),
            inspector,
            transcoder,
            packager,
            webhook: webhook.clone(),
            cancellation: cancellation.clone(),
            metrics: Arc::new(stream_core::NoopMetricsRecorder),
        };

        let orchestrator = match self.worker_config {
            Some(wcfg) => PipelineOrchestrator::with_worker_config(deps, cfg, wcfg),
            None => PipelineOrchestrator::new(deps, cfg),
        };

        TestHarness {
            _staging_root: staging_root,
            staging_path,
            storage,
            meta,
            queue,
            webhook,
            cancellation,
            orchestrator,
        }
    }
}

#[tokio::test]
async fn orchestrator_processes_job_uploads_cmaf_and_cleans_staging() {
    let ctx = TestHarness::new().await;
    ctx.orchestrator
        .process_job(test_job("vid_1"))
        .await
        .unwrap();

    let video = ctx.meta.get_video("vid_1").await.unwrap();
    assert_eq!(video.status, VideoStatus::Ready);
    assert_eq!(video.progress_pct, 100);
    assert_eq!(video.duration_secs, Some(12.5));
    assert_eq!(video.source_width, Some(1280));
    assert_eq!(video.source_height, Some(720));
    assert!(video.has_dash);
    assert_eq!(
        video.hls_master_key.as_deref(),
        Some("videos/vid_1/cmaf/master.m3u8")
    );
    assert_eq!(
        video.dash_manifest_key.as_deref(),
        Some("videos/vid_1/cmaf/manifest.mpd")
    );
    assert_eq!(
        video.poster_key.as_deref(),
        Some("videos/vid_1/thumbnails/poster.jpg")
    );
    assert!(!ctx.staging_exists("job_1"));

    let renditions = ctx.meta.get_renditions("vid_1").await.unwrap();
    assert_eq!(renditions.len(), 3); // 720p, 480p, 360p (1080p skipped by no-upscale!)

    assert!(ctx.storage.get("videos/vid_1/cmaf/master.m3u8").is_some());
    assert!(ctx.storage.get("videos/vid_1/cmaf/manifest.mpd").is_some());
    assert!(ctx
        .storage
        .get("videos/vid_1/cmaf/v_720p/seg_00001.m4s")
        .is_some());
    assert!(ctx
        .storage
        .get("videos/vid_1/thumbnails/poster.jpg")
        .is_some());
    assert!(ctx.storage.get("videos/vid_1/raw/source.mp4").is_some());

    // Sub-stage progress updates remain monotonic and throttle intra-transcode updates to >=5% steps.
    let processing_pcts: Vec<u8> = ctx
        .meta
        .transitions()
        .into_iter()
        .filter(|(s, _, _)| *s == VideoStatus::Processing)
        .filter_map(|(_, pct, _)| pct)
        .collect();
    assert_eq!(processing_pcts.first().copied(), Some(0));
    assert!(processing_pcts.windows(2).all(|w| w[0] < w[1]));
    assert!(processing_pcts.contains(&12)); // probing
    assert!(processing_pcts.contains(&39)); // 35% transcoding -> 15 + (35*70/100)
    assert!(!processing_pcts.contains(&41)); // 38% skipped due to 5% throttle
    assert!(processing_pcts.contains(&85)); // 100% transcoding
    assert!(processing_pcts.contains(&88)); // packaging
    assert!(processing_pcts.last().copied().unwrap_or(0) >= 90);

    assert_eq!(
        ctx.queue.completed_jobs(),
        vec![("job_1".into(), "worker-test".into())]
    );
    assert!(ctx.queue.failed_jobs().is_empty());

    let hooks = ctx.webhook.events();
    assert_eq!(hooks.len(), 1);
    assert_eq!(hooks[0].event_type, "video.ready");
    assert_eq!(hooks[0].video_id, "vid_1");
}

#[tokio::test]
async fn orchestrator_deletes_raw_source_when_configured_and_ignores_webhook_failure() {
    let ctx = TestHarness::builder()
        .with_packager(Arc::new(MockPackager { has_dash: false }))
        .with_webhook(Arc::new(RecordingWebhook::new(true)))
        .with_delete_raw(true)
        .build()
        .await;

    ctx.orchestrator
        .process_job(test_job("vid_1"))
        .await
        .unwrap();

    let video = ctx.meta.get_video("vid_1").await.unwrap();
    assert_eq!(video.status, VideoStatus::Ready);
    assert!(!video.has_dash);
    assert_eq!(video.dash_manifest_key, None);
    assert!(ctx.storage.get("videos/vid_1/raw/source.mp4").is_none());
    assert_eq!(ctx.webhook.events().len(), 1);
    assert!(!ctx.staging_exists("job_1"));
}

#[tokio::test]
async fn orchestrator_aborts_commit_if_video_deleted_mid_processing() {
    let ctx = TestHarness::new_with_delete_mid_transcode("vid_1").await;
    let res = ctx.orchestrator.process_job(test_job("vid_1")).await;
    assert!(matches!(res, Err(CoreError::Cancelled)));
    assert!(!ctx.storage_has_cmaf("vid_1"));
    assert!(ctx
        .storage
        .get("videos/vid_1/thumbnails/poster.jpg")
        .is_none());
    assert_eq!(
        ctx.meta.get_video("vid_1").await.unwrap().status,
        VideoStatus::Deleted
    );
    assert_eq!(
        ctx.queue.completed_jobs(),
        vec![("job_1".into(), "worker-test".into())]
    );
    assert!(ctx.webhook.events().is_empty());
    assert!(!ctx.staging_exists("job_1"));
}

#[tokio::test]
async fn orchestrator_cancels_active_transcode_via_cancellation_registry() {
    let started = Arc::new(Notify::new());
    let ctx = TestHarness::builder()
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::WaitForCancellation {
                started: Arc::clone(&started),
            },
        }))
        .build()
        .await;

    let cancel_reg = Arc::clone(&ctx.cancellation);
    let handle = tokio::spawn({
        let orch = ctx.orchestrator.clone();
        async move { orch.process_job(test_job("vid_1")).await }
    });

    started.notified().await;
    cancel_reg.cancel("vid_1");

    let res = handle.await.unwrap();
    assert!(matches!(res, Err(CoreError::Cancelled)));
    assert!(!ctx.storage_has_cmaf("vid_1"));
    assert!(!ctx.staging_exists("job_1"));
    assert!(!ctx.cancellation.is_registered("vid_1"));
}

#[tokio::test]
async fn orchestrator_cleans_partial_cmaf_uploads_on_mid_upload_failure_and_retries() {
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_1/raw/source.mp4", b"raw");
    storage.set_fail_put_stream_after(2);

    let ctx = TestHarness::builder().with_storage(storage).build().await;

    let res = ctx.orchestrator.process_job(test_job("vid_1")).await;
    assert!(matches!(res, Err(CoreError::Storage(_))));
    assert!(!ctx.storage_has_cmaf("vid_1"));
    assert!(ctx
        .storage
        .get("videos/vid_1/thumbnails/poster.jpg")
        .is_none());
    assert_eq!(ctx.queue.failed_jobs().len(), 1);
    assert_eq!(
        ctx.meta.get_video("vid_1").await.unwrap().status,
        VideoStatus::Queued
    );
    assert!(ctx.webhook.events().is_empty());
    assert!(!ctx.staging_exists("job_1"));
}

#[tokio::test]
async fn orchestrator_marks_video_failed_and_sends_webhook_when_attempts_exhausted() {
    let ctx = TestHarness::builder()
        .with_inspector(Arc::new(MockInspector::failing("corrupt header")))
        .build()
        .await;

    let mut job = test_job("vid_1");
    job.attempts = 3;
    job.max_attempts = 3;

    let res = ctx.orchestrator.process_job(job).await;
    assert!(matches!(res, Err(CoreError::Media(_))));

    let video = ctx.meta.get_video("vid_1").await.unwrap();
    assert_eq!(video.status, VideoStatus::Failed);
    assert!(video
        .error_message
        .as_deref()
        .unwrap_or_default()
        .contains("corrupt header"));

    assert_eq!(ctx.queue.failed_jobs().len(), 1);
    let hooks = ctx.webhook.events();
    assert_eq!(hooks.len(), 1);
    assert_eq!(hooks[0].event_type, "video.failed");
    assert_eq!(
        hooks[0].override_url.as_deref(),
        Some("https://example.com/hook")
    );
    assert!(!ctx.staging_exists("job_1"));
}

#[tokio::test]
async fn orchestrator_aborts_if_deleted_after_upload_before_db_commit() {
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_1/raw/source.mp4", b"raw");
    let meta = Arc::new(InMemoryMetadata::new());
    meta.insert_video(test_video("vid_1"));

    let meta_hook = Arc::clone(&meta);
    storage.set_on_put_prefix_hook("videos/vid_1/cmaf/master.m3u8", move || {
        meta_hook.mark_deleted_sync("vid_1");
    });

    let ctx = TestHarness::builder()
        .with_storage(storage)
        .with_meta(meta)
        .build()
        .await;

    let res = ctx.orchestrator.process_job(test_job("vid_1")).await;
    assert!(matches!(res, Err(CoreError::Cancelled)));
    assert!(!ctx.storage_has_cmaf("vid_1"));
    assert!(ctx
        .storage
        .get("videos/vid_1/thumbnails/poster.jpg")
        .is_none());
    assert_eq!(
        ctx.meta.get_video("vid_1").await.unwrap().status,
        VideoStatus::Deleted
    );
    assert!(ctx.webhook.events().is_empty());
}

#[tokio::test]
async fn orchestrator_renews_lease_via_background_heartbeat_and_stops_on_finish() {
    let wcfg = WorkerConfig {
        lease_secs: 3,
        heartbeat_interval: Some(Duration::from_millis(25)),
        ..WorkerConfig::default()
    };

    let ctx = TestHarness::builder()
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressAndFiles {
                progress_steps: vec![50, 100],
                delay: Duration::from_millis(120),
            },
        }))
        .with_worker_config(wcfg)
        .build()
        .await;

    ctx.orchestrator
        .process_job(test_job("vid_1"))
        .await
        .unwrap();

    let count_after_finish = ctx.queue.heartbeats().len();
    assert!(
        count_after_finish >= 2,
        "expected >= 2 heartbeats, got {count_after_finish}"
    );
    assert!(ctx
        .queue
        .heartbeats()
        .iter()
        .all(|(jid, wid, lease)| jid == "job_1" && wid == "worker-test" && *lease == 3));

    tokio::time::sleep(Duration::from_millis(75)).await;
    assert_eq!(
        ctx.queue.heartbeats().len(),
        count_after_finish,
        "heartbeat task continued running after process_job finished"
    );
}

#[tokio::test]
async fn orchestrator_uses_source_key_fallback_when_job_source_key_empty() {
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_1/raw/source.mov", b"mov-bytes");

    let meta = Arc::new(InMemoryMetadata::new());
    let mut video = test_video("vid_1");
    video.source_key = None;
    video.original_filename = Some("clip.mov".into());
    meta.insert_video(video);

    let ctx = TestHarness::builder()
        .with_storage(storage)
        .with_meta(meta)
        .build()
        .await;

    let mut job = test_job("vid_1");
    job.source_key.clear();

    ctx.orchestrator.process_job(job).await.unwrap();
    assert_eq!(
        ctx.meta.get_video("vid_1").await.unwrap().status,
        VideoStatus::Ready
    );
}

#[tokio::test]
async fn worker_loop_respects_max_concurrent_jobs_semaphore() {
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let wcfg = WorkerConfig {
        poll_interval: Duration::from_millis(10),
        ..WorkerConfig::default()
    };

    let ctx = TestHarness::builder()
        .with_max_concurrent(2)
        .with_worker_config(wcfg)
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::TrackConcurrency {
                in_flight: Arc::clone(&in_flight),
                max_seen: Arc::clone(&max_seen),
                delay: Duration::from_millis(45),
                started: None,
            },
        }))
        .build()
        .await;

    for i in 1..=4 {
        let vid = format!("vid_{i}");
        ctx.storage
            .seed(&StorageKeys::raw_source(&vid, "mp4").unwrap(), b"raw");
        ctx.meta.insert_video(test_video(&vid));
        let mut job = test_job(&vid);
        job.id = format!("job_{i}");
        job.attempts = 0;
        job.claimed_by = None;
        ctx.queue.push_job(job);
    }

    let shutdown = CancellationToken::new();
    let loop_handle = tokio::spawn({
        let orch = ctx.orchestrator.clone();
        let token = shutdown.clone();
        async move { orch.run_worker_loop("loop-worker".into(), token).await }
    });

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if ctx.queue.completed_jobs().len() == 4 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("timed out waiting for 4 jobs");

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(2), loop_handle)
        .await
        .expect("worker loop did not exit on shutdown")
        .unwrap();

    assert_eq!(max_seen.load(Ordering::SeqCst), 2);
    for i in 1..=4 {
        let vid = format!("vid_{i}");
        assert_eq!(
            ctx.meta.get_video(&vid).await.unwrap().status,
            VideoStatus::Ready
        );
    }
}

#[tokio::test]
async fn worker_loop_drains_active_tasks_on_graceful_shutdown() {
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let wcfg = WorkerConfig {
        poll_interval: Duration::from_millis(10),
        ..WorkerConfig::default()
    };

    let ctx = TestHarness::builder()
        .with_max_concurrent(1)
        .with_worker_config(wcfg)
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::TrackConcurrency {
                in_flight: Arc::clone(&in_flight),
                max_seen: Arc::clone(&max_seen),
                delay: Duration::from_millis(60),
                started: Some(Arc::clone(&started)),
            },
        }))
        .build()
        .await;

    for i in 1..=2 {
        let vid = format!("vid_{i}");
        ctx.storage
            .seed(&StorageKeys::raw_source(&vid, "mp4").unwrap(), b"raw");
        ctx.meta.insert_video(test_video(&vid));
        let mut job = test_job(&vid);
        job.id = format!("job_{i}");
        job.attempts = 0;
        job.claimed_by = None;
        ctx.queue.push_job(job);
    }

    let shutdown = CancellationToken::new();
    let loop_handle = tokio::spawn({
        let orch = ctx.orchestrator.clone();
        let token = shutdown.clone();
        async move { orch.run_worker_loop("loop-worker".into(), token).await }
    });

    started.notified().await;
    shutdown.cancel();
    loop_handle.await.unwrap();

    // Job 1 finished gracefully; job 2 was never claimed after shutdown.
    assert_eq!(
        ctx.meta.get_video("vid_1").await.unwrap().status,
        VideoStatus::Ready
    );
    assert_eq!(
        ctx.meta.get_video("vid_2").await.unwrap().status,
        VideoStatus::Queued
    );
    assert_eq!(ctx.queue.claimed_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn worker_sigterm_releases_lease_when_grace_timeout_expires() {
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_seen = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let wcfg = WorkerConfig {
        poll_interval: Duration::from_millis(10),
        shutdown_drain_timeout: Some(Duration::from_millis(50)),
        ..WorkerConfig::default()
    };

    let ctx = TestHarness::builder()
        .with_worker_config(wcfg)
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::TrackConcurrency {
                in_flight,
                max_seen,
                delay: Duration::from_secs(10),
                started: Some(Arc::clone(&started)),
            },
        }))
        .build()
        .await;

    ctx.storage
        .seed(&StorageKeys::raw_source("vid_slow", "mp4").unwrap(), b"raw");
    ctx.meta.insert_video(test_video("vid_slow"));
    let mut job = test_job("vid_slow");
    job.id = "job_slow".into();
    job.attempts = 0;
    job.claimed_by = None;
    ctx.queue.push_job(job);

    let shutdown = CancellationToken::new();
    let loop_handle = tokio::spawn({
        let orch = ctx.orchestrator.clone();
        let token = shutdown.clone();
        async move { orch.run_worker_loop("spot-worker".into(), token).await }
    });

    started.notified().await;
    shutdown.cancel();
    loop_handle.await.unwrap();

    // Job aborted at grace timeout must revert to Queued and release lease to pending (not complete/fail!).
    assert_eq!(
        ctx.meta.get_video("vid_slow").await.unwrap().status,
        VideoStatus::Queued
    );
    assert!(ctx.queue.completed.lock().unwrap().is_empty());
    assert!(ctx.queue.failed.lock().unwrap().is_empty());
    assert_eq!(ctx.queue.pending.lock().unwrap().len(), 1);
}

#[test]
fn cancellation_registry_ignores_stale_token_removal() {
    let reg = CancellationRegistry::new();
    let t1 = reg.register("vid_1");
    let t2 = reg.register("vid_1");

    reg.remove("vid_1", &t1);
    assert!(reg.is_registered("vid_1"));

    reg.cancel("vid_1");
    assert!(!t1.is_cancelled());
    assert!(t2.is_cancelled());
    assert!(!reg.is_registered("vid_1"));

    reg.cancel("nonexistent");
}

#[tokio::test]
async fn orchestrator_completes_duplicate_job_idempotently_when_video_already_ready() {
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_1/raw/source.mp4", b"raw-bytes");
    storage.seed("videos/vid_1/cmaf/master.m3u8", b"#EXTM3U\nlive-master\n");
    storage.seed("videos/vid_1/cmaf/v_360p/seg_00001.m4s", b"live-seg");
    storage.seed("videos/vid_1/thumbnails/poster.jpg", b"live-poster");

    let meta = Arc::new(InMemoryMetadata::new());
    let mut ready_video = test_video("vid_1");
    ready_video.status = VideoStatus::Ready;
    ready_video.progress_pct = 100;
    ready_video.has_dash = true;
    ready_video.hls_master_key = Some("videos/vid_1/cmaf/master.m3u8".into());
    ready_video.dash_manifest_key = Some("videos/vid_1/cmaf/manifest.mpd".into());
    ready_video.poster_key = Some("videos/vid_1/thumbnails/poster.jpg".into());
    meta.insert_video(ready_video);

    let ctx = TestHarness::builder()
        .with_storage(storage)
        .with_meta(meta)
        .with_inspector(Arc::new(MockInspector::failing(
            "inspector must not be called for ready video",
        )))
        .build()
        .await;

    let mut job = test_job("vid_1");
    job.attempts = 2;
    job.max_attempts = 3;

    ctx.orchestrator.process_job(job).await.unwrap();

    assert_eq!(
        ctx.meta.get_video("vid_1").await.unwrap().status,
        VideoStatus::Ready
    );
    assert_eq!(
        ctx.storage.get("videos/vid_1/cmaf/master.m3u8").as_deref(),
        Some(&b"#EXTM3U\nlive-master\n"[..])
    );
    assert_eq!(
        ctx.storage
            .get("videos/vid_1/cmaf/v_360p/seg_00001.m4s")
            .as_deref(),
        Some(&b"live-seg"[..])
    );
    assert_eq!(
        ctx.storage
            .get("videos/vid_1/thumbnails/poster.jpg")
            .as_deref(),
        Some(&b"live-poster"[..])
    );
    assert!(ctx.storage.delete_prefix_calls.lock().unwrap().is_empty());
    assert_eq!(
        ctx.queue.completed_jobs(),
        vec![("job_1".into(), "worker-test".into())]
    );
    assert!(ctx.queue.failed_jobs().is_empty());
    assert!(ctx.webhook.events().is_empty());
    assert!(!ctx.staging_exists("job_1"));
}

#[tokio::test]
async fn orchestrator_preserves_ready_artifacts_if_another_worker_marks_ready_mid_failure() {
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_1/raw/source.mp4", b"raw-bytes");
    // Phase 1 uploads 7 binary objects concurrently (poster + 3*(init + seg)); fail on Phase 2.
    storage.set_fail_put_stream_after(7);

    let meta = Arc::new(InMemoryMetadata::new());
    meta.insert_video(test_video("vid_1"));

    let storage_hook = Arc::clone(&storage);
    let meta_hook = Arc::clone(&meta);
    storage.set_on_put_prefix_hook("videos/vid_1/thumbnails/poster.jpg", move || {
        storage_hook.seed("videos/vid_1/cmaf/master.m3u8", b"#EXTM3U\nwinner\n");
        let mut guard = meta_hook.videos.lock().unwrap();
        if let Some(v) = guard.get_mut("vid_1") {
            v.status = VideoStatus::Ready;
            v.progress_pct = 100;
        }
    });

    let ctx = TestHarness::builder()
        .with_storage(storage)
        .with_meta(meta)
        .with_inspector(Arc::new(MockInspector::ok()))
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressAndFiles {
                progress_steps: vec![50],
                delay: Duration::ZERO,
            },
        }))
        .build()
        .await;

    ctx.orchestrator
        .process_job(test_job("vid_1"))
        .await
        .unwrap();

    assert_eq!(
        ctx.meta.get_video("vid_1").await.unwrap().status,
        VideoStatus::Ready
    );
    assert_eq!(
        ctx.storage.get("videos/vid_1/cmaf/master.m3u8").as_deref(),
        Some(&b"#EXTM3U\nwinner\n"[..])
    );
    assert!(ctx
        .storage
        .get("videos/vid_1/thumbnails/poster.jpg")
        .is_some());
    assert!(ctx.storage.delete_prefix_calls.lock().unwrap().is_empty());
    assert_eq!(
        ctx.queue.completed_jobs(),
        vec![("job_1".into(), "worker-test".into())]
    );
    assert!(ctx.queue.failed_jobs().is_empty());
    assert!(!ctx.staging_exists("job_1"));
}

#[tokio::test]
async fn orchestrator_uploads_storyboard_artifacts_and_persists_storyboard_key() {
    let ctx = TestHarness::builder()
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressFilesAndStoryboard {
                progress_steps: vec![25, 100],
            },
        }))
        .build()
        .await;

    ctx.orchestrator
        .process_job(test_job("vid_1"))
        .await
        .unwrap();

    let video = ctx.meta.get_video("vid_1").await.unwrap();
    assert_eq!(video.status, VideoStatus::Ready);
    assert_eq!(
        video.storyboard_key.as_deref(),
        Some("videos/vid_1/thumbnails/storyboard.vtt")
    );
    assert_eq!(
        ctx.storage
            .get("videos/vid_1/thumbnails/sprite.jpg")
            .as_deref(),
        Some(&b"jpeg-sprite-bytes"[..])
    );
    assert_eq!(
        ctx.storage
            .get("videos/vid_1/thumbnails/storyboard.vtt")
            .as_deref(),
        Some(&b"WEBVTT\n\n00:00:00.000 --> 00:00:01.000\nsprite.jpg#xywh=0,0,160,90\n"[..])
    );
}

#[tokio::test]
async fn orchestrator_cleans_up_storyboard_artifacts_when_deleted_before_commit() {
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_1/raw/source.mp4", b"raw");
    let meta = Arc::new(InMemoryMetadata::new());
    meta.insert_video(test_video("vid_1"));

    let meta_hook = Arc::clone(&meta);
    storage.set_on_put_prefix_hook("videos/vid_1/cmaf/master.m3u8", move || {
        meta_hook.mark_deleted_sync("vid_1");
    });

    let ctx = TestHarness::builder()
        .with_storage(storage)
        .with_meta(meta)
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressFilesAndStoryboard {
                progress_steps: vec![100],
            },
        }))
        .build()
        .await;

    let res = ctx.orchestrator.process_job(test_job("vid_1")).await;
    assert!(matches!(res, Err(CoreError::Cancelled)));
    assert!(!ctx.storage_has_cmaf("vid_1"));
    assert!(ctx
        .storage
        .get("videos/vid_1/thumbnails/sprite.jpg")
        .is_none());
    assert!(ctx
        .storage
        .get("videos/vid_1/thumbnails/storyboard.vtt")
        .is_none());
    assert_eq!(
        ctx.meta.get_video("vid_1").await.unwrap().storyboard_key,
        None
    );
}

#[tokio::test]
async fn cleanup_expired_uploads_aborts_staging_and_fails_expired_videos() {
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("uploads/up_expired/part.bin", b"stale-chunk");
    storage.seed("videos/vid_expired/raw/source.mp4", b"stale-raw");
    storage.seed("uploads/up_fresh/part.bin", b"active-chunk");

    let meta = Arc::new(InMemoryMetadata::new());
    let now = Utc::now();
    let expired_ts = now - chrono::Duration::seconds(180_000);
    let fresh_ts = now - chrono::Duration::seconds(90_000);

    let mut expired_video = VideoAsset::new_vod("vid_expired", None, None, None);
    expired_video.created_at = expired_ts;
    expired_video.updated_at = expired_ts;
    meta.insert_video(expired_video);
    meta.insert_upload(UploadSession {
        id: "up_expired".into(),
        video_id: "vid_expired".into(),
        target_key: "videos/vid_expired/raw/source.mp4".into(),
        storage_upload_id: Some("up_expired".into()),
        total_bytes: 1000,
        received_bytes: 11,
        completed: false,
        created_at: expired_ts,
        updated_at: expired_ts,
    });

    let mut fresh_video = VideoAsset::new_vod("vid_fresh", None, None, None);
    fresh_video.created_at = fresh_ts;
    fresh_video.updated_at = fresh_ts;
    meta.insert_video(fresh_video);
    meta.insert_upload(UploadSession {
        id: "up_fresh".into(),
        video_id: "vid_fresh".into(),
        target_key: "videos/vid_fresh/raw/source.mp4".into(),
        storage_upload_id: Some("up_fresh".into()),
        total_bytes: 1000,
        received_bytes: 12,
        completed: false,
        created_at: fresh_ts,
        updated_at: fresh_ts,
    });

    let ctx = TestHarness::builder()
        .with_storage(Arc::clone(&storage))
        .with_meta(Arc::clone(&meta))
        .build()
        .await;

    let cleaned = ctx.orchestrator.cleanup_expired_uploads().await.unwrap();
    assert_eq!(cleaned, 1);

    let expired_after = ctx.meta.get_video("vid_expired").await.unwrap();
    assert_eq!(expired_after.status, VideoStatus::Failed);
    assert_eq!(
        expired_after.error_message.as_deref(),
        Some("upload expired")
    );
    assert!(storage.get("uploads/up_expired/part.bin").is_none());
    assert!(storage.get("videos/vid_expired/raw/source.mp4").is_none());
    assert_eq!(
        *storage.abort_upload_calls.lock().unwrap(),
        vec!["up_expired".to_string()]
    );

    let fresh_after = ctx.meta.get_video("vid_fresh").await.unwrap();
    assert_eq!(fresh_after.status, VideoStatus::Uploading);
    assert!(storage.get("uploads/up_fresh/part.bin").is_some());

    // Subsequent sweep is a no-op because expired video is now Failed.
    assert_eq!(ctx.orchestrator.cleanup_expired_uploads().await.unwrap(), 0);
}

#[tokio::test]
async fn cleanup_expired_uploads_retries_on_storage_failure_and_skips_active_leases() {
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("uploads/up_retry_reap/part.bin", b"stale");
    storage.seed("videos/vid_retry_reap/raw/source.mp4", b"stale-raw");
    *storage.fail_delete_prefix.lock().unwrap() = Some("videos/vid_retry_reap/".into());

    let meta = Arc::new(InMemoryMetadata::new());
    let expired_ts = Utc::now() - chrono::Duration::seconds(180_000);
    let mut video = VideoAsset::new_vod("vid_retry_reap", None, None, None);
    video.created_at = expired_ts;
    video.updated_at = expired_ts;
    meta.insert_video(video);
    meta.insert_upload(UploadSession {
        id: "up_retry_reap".into(),
        video_id: "vid_retry_reap".into(),
        target_key: "videos/vid_retry_reap/raw/source.mp4".into(),
        storage_upload_id: Some("up_retry_reap".into()),
        total_bytes: 1000,
        received_bytes: 5,
        completed: false,
        created_at: expired_ts,
        updated_at: expired_ts,
    });

    let ctx = TestHarness::builder()
        .with_storage(Arc::clone(&storage))
        .with_meta(Arc::clone(&meta))
        .build()
        .await;

    // Storage deletion fails -> reaper releases lease and keeps video Uploading & completed=false.
    assert_eq!(ctx.orchestrator.cleanup_expired_uploads().await.unwrap(), 0);
    assert_eq!(
        ctx.meta.get_video("vid_retry_reap").await.unwrap().status,
        VideoStatus::Uploading
    );
    assert!(
        !ctx.meta
            .get_upload_session("up_retry_reap")
            .await
            .unwrap()
            .completed
    );

    // Once storage recovers, next sweep succeeds and marks completed + Failed.
    *storage.fail_delete_prefix.lock().unwrap() = None;
    assert_eq!(ctx.orchestrator.cleanup_expired_uploads().await.unwrap(), 1);
    let after = ctx.meta.get_video("vid_retry_reap").await.unwrap();
    assert_eq!(after.status, VideoStatus::Failed);
    assert_eq!(after.error_message.as_deref(), Some("upload expired"));
    assert!(
        ctx.meta
            .get_upload_session("up_retry_reap")
            .await
            .unwrap()
            .completed
    );
}

struct HardlinkCheckInspector {
    expected_source_path: PathBuf,
    saw_hardlink: Arc<AtomicBool>,
}

#[async_trait]
impl MediaInspector for HardlinkCheckInspector {
    async fn probe(&self, input_path: &Path) -> CoreResult<MediaProbe> {
        let staged_meta = tokio::fs::metadata(input_path)
            .await
            .map_err(|e| CoreError::Media(e.to_string()))?;
        let src_meta = tokio::fs::metadata(&self.expected_source_path)
            .await
            .map_err(|e| CoreError::Media(e.to_string()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(
                staged_meta.ino(),
                src_meta.ino(),
                "staged input.mp4 should hardlink directly to raw/source.mp4 inode"
            );
            assert!(src_meta.nlink() >= 2);
        }
        assert_eq!(staged_meta.len(), src_meta.len());
        self.saw_hardlink.store(true, Ordering::SeqCst);

        Ok(MediaProbe {
            width: 1280,
            height: 720,
            rotation_deg: 0,
            display_width: 1280,
            display_height: 720,
            fps: 30.0,
            duration_secs: 10.0,
            has_audio: true,
            video_codec: "h264".to_string(),
            audio_codec: Some("aac".to_string()),
            pix_fmt: Some("yuv420p".to_string()),
        })
    }
}

#[tokio::test]
async fn orchestrator_stages_via_local_hardlink_and_preserves_raw_source_on_cleanup() {
    let local_root = TempDir::new().unwrap();
    let raw_rel = "videos/vid_1/raw/source.mp4";
    let raw_abs = local_root.path().join(raw_rel);
    tokio::fs::create_dir_all(raw_abs.parent().unwrap())
        .await
        .unwrap();
    let raw_bytes = b"hardlink-source-payload";
    tokio::fs::write(&raw_abs, raw_bytes).await.unwrap();

    let storage = Arc::new(InMemoryStorage::new());
    storage.set_local_root(local_root.path().to_path_buf());
    storage.seed(raw_rel, raw_bytes);

    let saw_hardlink = Arc::new(AtomicBool::new(false));
    let inspector = Arc::new(HardlinkCheckInspector {
        expected_source_path: raw_abs.clone(),
        saw_hardlink: Arc::clone(&saw_hardlink),
    });

    let ctx = TestHarness::builder()
        .with_storage(Arc::clone(&storage))
        .with_inspector(inspector)
        .with_delete_raw(false)
        .build()
        .await;

    ctx.orchestrator
        .process_job(test_job("vid_1"))
        .await
        .unwrap();

    assert!(saw_hardlink.load(Ordering::SeqCst));
    assert_eq!(
        storage.open_read_calls.load(Ordering::SeqCst),
        0,
        "hardlink staging must bypass open_read streaming copy"
    );
    assert!(!ctx.staging_exists("job_1"));
    assert_eq!(tokio::fs::read(&raw_abs).await.unwrap(), raw_bytes);
}

#[tokio::test]
async fn orchestrator_uploads_segments_concurrently_before_playlists_and_root_manifests() {
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_1/raw/source.mp4", b"raw");
    storage.set_put_stream_delay(Duration::from_millis(15));

    let ctx = TestHarness::builder()
        .with_storage(Arc::clone(&storage))
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressFilesAndStoryboard {
                progress_steps: vec![100],
            },
        }))
        .build()
        .await;

    ctx.orchestrator
        .process_job(test_job("vid_1"))
        .await
        .unwrap();

    let order = storage.put_stream_order();
    assert!(order.len() >= 12);

    let max_in_flight = storage.put_stream_max_in_flight.load(Ordering::SeqCst);
    assert!(
        (2..=8).contains(&max_in_flight),
        "expected bounded concurrent uploads in 2..=8, observed {max_in_flight}"
    );

    let first_phase2_idx = order
        .iter()
        .position(|k| k.ends_with(".m3u8") || k.ends_with(".mpd") || k.ends_with(".vtt"))
        .expect("expected playlist/manifest uploads");
    let last_media_idx = order
        .iter()
        .rposition(|k| !k.ends_with(".m3u8") && !k.ends_with(".mpd") && !k.ends_with(".vtt"))
        .expect("expected media object uploads");
    assert!(
        last_media_idx < first_phase2_idx,
        "all binary objects must finish before any playlist/manifest: {order:?}"
    );

    let master_idx = order
        .iter()
        .position(|k| k == "videos/vid_1/cmaf/master.m3u8")
        .unwrap();
    let dash_idx = order
        .iter()
        .position(|k| k == "videos/vid_1/cmaf/manifest.mpd")
        .unwrap();
    let last_variant_idx = order
        .iter()
        .rposition(|k| {
            (k.ends_with("/playlist.m3u8") || k.ends_with("/storyboard.vtt"))
                && k != "videos/vid_1/cmaf/master.m3u8"
        })
        .unwrap();
    assert!(
        last_variant_idx < master_idx && last_variant_idx < dash_idx,
        "variant playlists/vtt must finish before root manifests: {order:?}"
    );
}

#[tokio::test]
async fn orchestrator_cancels_active_transcode_via_remote_heartbeat_outcome() {
    let started = Arc::new(Notify::new());
    let wcfg = WorkerConfig {
        lease_secs: 3,
        heartbeat_interval: Some(Duration::from_millis(20)),
        ..WorkerConfig::default()
    };

    let ctx = TestHarness::builder()
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::WaitForCancellation {
                started: Arc::clone(&started),
            },
        }))
        .with_worker_config(wcfg)
        .build()
        .await;

    let handle = tokio::spawn({
        let orch = ctx.orchestrator.clone();
        async move { orch.process_job(test_job("vid_1")).await }
    });

    started.notified().await;
    // Simulate remote API pod deleting the video without touching worker's CancellationRegistry.
    ctx.meta.mark_deleted_sync("vid_1");
    ctx.queue.request_remote_cancel();

    let res = tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("remote heartbeat cancellation timed out")
        .unwrap();
    assert!(matches!(res, Err(CoreError::Cancelled)));
    assert!(!ctx.storage_has_cmaf("vid_1"));
    assert!(!ctx.staging_exists("job_1"));
    assert!(!ctx.cancellation.is_registered("vid_1"));
    assert!(ctx.webhook.events().is_empty());
    assert_eq!(
        ctx.queue.completed_jobs(),
        vec![("job_1".into(), "worker-test".into())]
    );
}

#[tokio::test]
async fn orchestrator_phase1_concurrent_upload_failure_aborts_siblings_and_skips_phase2_and_3() {
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_1/raw/source.mp4", b"raw");
    storage.set_put_stream_delay(Duration::from_millis(25));
    storage.set_fail_put_stream_after(2);

    let ctx = TestHarness::builder()
        .with_storage(Arc::clone(&storage))
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressFilesAndStoryboard {
                progress_steps: vec![100],
            },
        }))
        .build()
        .await;

    let err = ctx
        .orchestrator
        .process_job(test_job("vid_1"))
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Storage(_)));

    let order = storage.put_stream_order();
    assert!(
        !order
            .iter()
            .any(|k| k.ends_with(".m3u8") || k.ends_with(".mpd") || k.ends_with(".vtt")),
        "Phase 2/3 playlist/manifest uploads must be skipped when Phase 1 fails: {order:?}"
    );
    assert!(!ctx.storage_has_cmaf("vid_1"));
    assert!(storage.get("videos/vid_1/poster.jpg").is_none());
    assert!(storage.get("videos/vid_1/sprite.jpg").is_none());
    assert!(!ctx.staging_exists("job_1"));

    // Verify single gated cleanup in handle_pipeline_failure (no duplicate delete_prefix pass).
    let cmaf_prefix = StorageKeys::cmaf_prefix("vid_1").unwrap();
    let cmaf_cleanups = storage
        .delete_prefix_calls
        .lock()
        .unwrap()
        .iter()
        .filter(|p| p.as_str() == cmaf_prefix)
        .count();
    assert_eq!(cmaf_cleanups, 1);

    let video = ctx.meta.get_video("vid_1").await.unwrap();
    assert_eq!(video.status, VideoStatus::Queued);
}

#[tokio::test]
async fn orchestrator_phase2_upload_failure_cleans_up_published_artifacts_while_processing() {
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_1/raw/source.mp4", b"raw");
    storage.set_fail_put_stream_key_suffix("playlist.m3u8");

    let ctx = TestHarness::builder()
        .with_storage(Arc::clone(&storage))
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressFilesAndStoryboard {
                progress_steps: vec![100],
            },
        }))
        .build()
        .await;

    let job = test_job("vid_1");
    let err = ctx.orchestrator.process_job(job).await.unwrap_err();
    assert!(matches!(err, CoreError::Storage(_)));

    let order = storage.put_stream_order();
    assert!(
        order
            .iter()
            .any(|k| k.ends_with(".m4s") || k.ends_with("init.mp4")),
        "expected Phase 1 binary uploads before Phase 2 failure: {order:?}"
    );
    assert!(
        !order
            .iter()
            .any(|k| k.ends_with("master.m3u8") || k.ends_with("manifest.mpd")),
        "Phase 3 root manifests must be skipped after Phase 2 failure: {order:?}"
    );
    assert!(!ctx.storage_has_cmaf("vid_1"));
    assert!(storage.get("videos/vid_1/poster.jpg").is_none());
    assert!(storage.get("videos/vid_1/sprite.jpg").is_none());
    assert!(storage.get("videos/vid_1/storyboard.vtt").is_none());
    assert!(!ctx.staging_exists("job_1"));

    let cmaf_prefix = StorageKeys::cmaf_prefix("vid_1").unwrap();
    let cmaf_cleanups = storage
        .delete_prefix_calls
        .lock()
        .unwrap()
        .iter()
        .filter(|p| p.as_str() == cmaf_prefix)
        .count();
    assert_eq!(cmaf_cleanups, 1);

    let video = ctx.meta.get_video("vid_1").await.unwrap();
    assert_eq!(video.status, VideoStatus::Queued);
}

#[cfg(unix)]
#[tokio::test]
async fn orchestrator_stage_source_rejects_symlink_via_symlink_metadata() {
    let outside_dir = TempDir::new().unwrap();
    let outside_file = outside_dir.path().join("secret.mp4");
    tokio::fs::write(&outside_file, b"outside-secret")
        .await
        .unwrap();

    let local_root = TempDir::new().unwrap();
    let raw_rel = "videos/vid_1/raw/source.mp4";
    let raw_abs = local_root.path().join(raw_rel);
    tokio::fs::create_dir_all(raw_abs.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::symlink(&outside_file, &raw_abs).await.unwrap();

    let storage = Arc::new(InMemoryStorage::new());
    storage.set_local_root(local_root.path().to_path_buf());
    storage.seed(raw_rel, b"fallback-bytes-must-not-mask-symlink");

    let ctx = TestHarness::builder()
        .with_storage(Arc::clone(&storage))
        .build()
        .await;

    let err = ctx
        .orchestrator
        .process_job(test_job("vid_1"))
        .await
        .unwrap_err();
    assert!(
        matches!(err, CoreError::Validation(_)),
        "expected symlink rejection validation error, got {err:?}"
    );
    assert_eq!(storage.open_read_calls.load(Ordering::SeqCst), 0);
    assert!(!ctx.staging_exists("job_1"));
}

#[tokio::test]
async fn orchestrator_stages_via_local_hardlink_and_deletes_raw_after_ready() {
    let local_root = TempDir::new().unwrap();
    let raw_rel = "videos/vid_1/raw/source.mp4";
    let raw_abs = local_root.path().join(raw_rel);
    tokio::fs::create_dir_all(raw_abs.parent().unwrap())
        .await
        .unwrap();
    let raw_bytes = b"hardlink-delete-raw-payload";
    tokio::fs::write(&raw_abs, raw_bytes).await.unwrap();

    let storage = Arc::new(InMemoryStorage::new());
    storage.set_local_root(local_root.path().to_path_buf());
    storage.seed(raw_rel, raw_bytes);

    let saw_hardlink = Arc::new(AtomicBool::new(false));
    let inspector = Arc::new(HardlinkCheckInspector {
        expected_source_path: raw_abs.clone(),
        saw_hardlink: Arc::clone(&saw_hardlink),
    });

    let ctx = TestHarness::builder()
        .with_storage(Arc::clone(&storage))
        .with_inspector(inspector)
        .with_delete_raw(true)
        .build()
        .await;

    ctx.orchestrator
        .process_job(test_job("vid_1"))
        .await
        .unwrap();

    assert!(saw_hardlink.load(Ordering::SeqCst));
    assert_eq!(storage.open_read_calls.load(Ordering::SeqCst), 0);
    assert!(!ctx.staging_exists("job_1"));
    assert!(
        storage
            .keys_with_prefix(&StorageKeys::raw_prefix("vid_1").unwrap())
            .is_empty(),
        "raw source prefix must be deleted when delete_raw_after_ready is true"
    );
    assert_eq!(
        ctx.meta.get_video("vid_1").await.unwrap().status,
        VideoStatus::Ready
    );
}

#[tokio::test]
async fn orchestrator_heartbeat_guard_cancels_token_on_lease_conflict() {
    let started = Arc::new(Notify::new());
    let wcfg = WorkerConfig {
        lease_secs: 3,
        heartbeat_interval: Some(Duration::from_millis(20)),
        ..WorkerConfig::default()
    };

    let ctx = TestHarness::builder()
        .with_transcoder(Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::WaitForCancellation {
                started: Arc::clone(&started),
            },
        }))
        .with_worker_config(wcfg)
        .build()
        .await;

    let handle = tokio::spawn({
        let orch = ctx.orchestrator.clone();
        async move { orch.process_job(test_job("vid_1")).await }
    });

    started.notified().await;
    ctx.queue.force_heartbeat_conflict();

    let res = tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("lease conflict cancellation timed out")
        .unwrap();
    assert!(
        matches!(res, Err(CoreError::Conflict(_))),
        "lease loss on heartbeat must surface CoreError::Conflict instead of Cancelled, got: {res:?}"
    );
    assert!(!ctx.staging_exists("job_1"));
    assert!(!ctx.cancellation.is_registered("vid_1"));
}

#[tokio::test]
async fn orchestrator_reports_substage_progress_and_respects_resolver_delete_raw_override() {
    struct DeleteRawOverrideResolver {
        inner: Arc<dyn StorageBackend>,
    }

    #[async_trait]
    impl stream_core::StorageResolver for DeleteRawOverrideResolver {
        fn default_upload_location(&self) -> String {
            "r2".to_string()
        }
        fn resolve(&self, _location: &str) -> CoreResult<Arc<dyn StorageBackend>> {
            Ok(Arc::clone(&self.inner))
        }
        fn status(&self) -> stream_core::StorageRuntimeStatus {
            stream_core::StorageRuntimeStatus {
                default_backend: "local".to_string(),
                active_upload_target: "r2".to_string(),
                available_targets: vec!["local".into(), "r2".into()],
                presigned_targets: vec!["r2".into()],
                r2: stream_core::R2StatusSummary::default(),
            }
        }
        fn delete_raw_after_ready(&self, location: &str) -> Option<bool> {
            if location == "r2" {
                Some(true)
            } else {
                None
            }
        }
    }

    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_sub/raw/source.mp4", b"remote-r2-raw-bytes");
    let meta = Arc::new(InMemoryMetadata::new());
    let mut video = test_video("vid_sub");
    video.storage_location = "r2".to_string();
    meta.insert_video(video);
    let queue = Arc::new(InMemoryQueue::new());

    let mut cfg = AppConfig::default();
    let staging = tempfile::tempdir().unwrap();
    cfg.transcoder.raw_staging_dir = staging.path().to_string_lossy().into_owned();
    cfg.storage.delete_raw_after_ready = false; // global is false, resolver override for r2 is true

    let deps = OrchestratorDeps {
        storage: Arc::clone(&storage) as Arc<dyn StorageBackend>,
        storage_resolver: Arc::new(DeleteRawOverrideResolver {
            inner: Arc::clone(&storage) as Arc<dyn StorageBackend>,
        }),
        metadata: Arc::clone(&meta) as Arc<dyn MetadataStore>,
        queue: Arc::clone(&queue) as Arc<dyn JobQueue>,
        inspector: Arc::new(MockInspector::ok()),
        transcoder: Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressAndFiles {
                progress_steps: vec![20, 60, 100],
                delay: Duration::from_millis(0),
            },
        }),
        packager: Arc::new(MockPackager { has_dash: true }),
        webhook: Arc::new(stream_core::NoopWebhookNotifier),
        cancellation: Arc::new(CancellationRegistry::new()),
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
    };
    let orchestrator = PipelineOrchestrator::new(deps, cfg);
    orchestrator.process_job(test_job("vid_sub")).await.unwrap();

    let transitions = meta.status_transitions.lock().unwrap().clone();
    let stages: Vec<String> = transitions
        .iter()
        .filter_map(|(st, _, msg)| {
            (*st == VideoStatus::Processing)
                .then(|| msg.clone())
                .flatten()
        })
        .collect();
    assert!(stages.iter().any(|s| s == "downloading_source"));
    assert!(stages.iter().any(|s| s == "probing"));
    assert!(stages.iter().any(|s| s == "transcoding"));
    assert!(stages.iter().any(|s| s == "packaging"));
    assert!(stages.iter().any(|s| s == "uploading_artifacts"));
    assert!(
        storage
            .keys_with_prefix(&StorageKeys::raw_prefix("vid_sub").unwrap())
            .is_empty(),
        "resolver delete_raw_after_ready override must purge raw/ prefix"
    );
}

#[tokio::test]
async fn worker_loop_skips_claim_under_low_staging_disk_and_sets_pressure_metric() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    struct ToggleDiskProbe {
        free_bytes: AtomicU64,
    }
    impl stream_core::StagingDiskProbe for ToggleDiskProbe {
        fn free_bytes(&self, _path: &Path) -> CoreResult<u64> {
            Ok(self.free_bytes.load(Ordering::Relaxed))
        }
    }

    struct PressureMetrics {
        under_pressure: AtomicBool,
    }
    impl stream_core::MetricsRecorder for PressureMetrics {
        fn record_worker_staging_pressure(&self, under_pressure: bool) {
            self.under_pressure.store(under_pressure, Ordering::Relaxed);
        }
    }

    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("disk_guard.db");
    let metadata_store = stream_metadata::SqliteMetadataStore::connect_and_migrate(&format!(
        "sqlite://{}?mode=rwc",
        db_path.display()
    ))
    .await
    .unwrap();
    let queue_store = stream_queue::SqliteJobQueue::new(metadata_store.pool().clone());

    let storage = Arc::new(InMemoryStorage::default());
    storage
        .put_bytes("videos/vid_disk/raw/source.mp4", Bytes::from_static(b"src"))
        .await
        .unwrap();
    let now = Utc::now();
    metadata_store
        .create_video(
            &VideoAsset {
                id: "vid_disk".into(),
                tenant_id: None,
                title: Some("Disk Guard".into()),
                original_filename: Some("src.mp4".into()),
                source_type: stream_core::SourceType::VodUpload,
                manifest_mode: stream_core::ManifestMode::Vod,
                status: VideoStatus::Queued,
                progress_pct: 0,
                stage_detail: None,
                source_key: Some("videos/vid_disk/raw/source.mp4".into()),
                hls_master_key: None,
                dash_manifest_key: None,
                poster_key: None,
                storyboard_key: None,
                has_dash: false,
                duration_secs: None,
                source_width: None,
                source_height: None,
                webhook_url: None,
                error_message: None,
                storage_location: "local".into(),
                encryption_mode: None,
                created_at: now,
                updated_at: now,
            },
            &UploadSession {
                id: "up_disk".into(),
                video_id: "vid_disk".into(),
                target_key: "videos/vid_disk/raw/source.mp4".into(),
                storage_upload_id: None,
                total_bytes: 3,
                received_bytes: 3,
                completed: true,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();
    queue_store.enqueue("vid_disk", 3).await.unwrap();

    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = tmp.path().join("staging").to_string_lossy().into_owned();
    cfg.transcoder.min_free_staging_bytes = 1_000_000_000;

    let probe = Arc::new(ToggleDiskProbe {
        free_bytes: AtomicU64::new(100_000_000), // below 1 GB watermark
    });
    let metrics = Arc::new(PressureMetrics {
        under_pressure: AtomicBool::new(false),
    });

    let deps = OrchestratorDeps {
        storage: storage.clone(),
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(storage, "local")),
        metadata: Arc::new(metadata_store.clone()),
        queue: Arc::new(queue_store),
        inspector: Arc::new(MockInspector::ok()),
        transcoder: Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressAndFiles {
                progress_steps: vec![100],
                delay: Duration::from_millis(0),
            },
        }),
        packager: Arc::new(MockPackager { has_dash: false }),
        webhook: Arc::new(stream_core::NoopWebhookNotifier),
        cancellation: Arc::new(CancellationRegistry::new()),
        metrics: metrics.clone(),
    };
    let orchestrator = PipelineOrchestrator::with_worker_config(
        deps,
        cfg,
        WorkerConfig {
            poll_interval: Duration::from_millis(15),
            ..Default::default()
        },
    )
    .with_disk_probe(probe.clone());

    let shutdown = CancellationToken::new();
    let orch_task = orchestrator.clone();
    let tok = shutdown.clone();
    let handle = tokio::spawn(async move {
        orch_task.run_worker_loop("w-disk".into(), tok).await;
    });

    // Give worker several poll cycles under low disk: must NOT claim job!
    tokio::time::sleep(Duration::from_millis(90)).await;
    assert!(metrics.under_pressure.load(Ordering::Relaxed));
    assert_eq!(
        metadata_store.get_video("vid_disk").await.unwrap().status,
        VideoStatus::Queued
    );

    // Reclaim disk above watermark -> worker clears pressure and processes job!
    probe.free_bytes.store(2_000_000_000, Ordering::Relaxed);
    for _ in 0..40 {
        if metadata_store.get_video("vid_disk").await.unwrap().status == VideoStatus::Ready {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        metadata_store.get_video("vid_disk").await.unwrap().status,
        VideoStatus::Ready
    );
    assert!(!metrics.under_pressure.load(Ordering::Relaxed));

    shutdown.cancel();
    let _ = handle.await;
}

#[tokio::test]
async fn orchestrator_reads_runtime_policy_overrides_at_job_claim_time() {
    use stream_core::{
        EncryptionKeyProvider, MediaDefaultsSpec, MediaEncryptionKey, RuntimePolicySnapshot,
    };

    struct CapturingTranscoder {
        captured: Mutex<Vec<TranscodeRequest>>,
    }

    #[async_trait]
    impl TranscodeEngine for CapturingTranscoder {
        async fn transcode(
            &self,
            req: TranscodeRequest,
            progress: ProgressSink,
            _cancel: CancellationToken,
        ) -> CoreResult<TranscodeArtifacts> {
            self.captured.lock().unwrap().push(req.clone());
            progress(100);
            tokio::fs::create_dir_all(&req.output_dir)
                .await
                .map_err(|e| CoreError::Media(e.to_string()))?;
            let poster_path = req.output_dir.join("poster.jpg");
            tokio::fs::write(&poster_path, b"poster")
                .await
                .map_err(|e| CoreError::Media(e.to_string()))?;
            let mut tracks = Vec::new();
            for p in &req.profiles {
                let p_path = req.output_dir.join(format!("{}.mp4", p.name));
                tokio::fs::write(&p_path, b"track")
                    .await
                    .map_err(|e| CoreError::Media(e.to_string()))?;
                tracks.push(EncodedTrack {
                    profile_name: p.name.clone(),
                    codec: Codec::H264,
                    audio_codec: Some(AudioCodec::Aac),
                    width: p.max_width,
                    height: p.max_height,
                    fps: Some(30.0),
                    bitrate_kbps: p.maxrate_kbps,
                    audio_kbps: Some(p.audio_kbps),
                    file_path: p_path,
                    size_bytes: Some(5),
                });
            }
            Ok(TranscodeArtifacts {
                tracks,
                poster_path: Some(poster_path),
                storyboard_sprite_path: None,
                storyboard_vtt_path: None,
            })
        }
    }

    struct CapturingKeyProvider {
        modes: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl EncryptionKeyProvider for CapturingKeyProvider {
        async fn issue_key(
            &self,
            video_id: &str,
            mode: &str,
        ) -> CoreResult<Option<MediaEncryptionKey>> {
            self.modes.lock().unwrap().push(mode.to_string());
            if mode == "none" {
                return Ok(None);
            }
            Ok(Some(MediaEncryptionKey {
                scheme: mode.to_string(),
                key_id: "kid-rt".into(),
                key_hex: "00112233445566778899aabbccddeeff".into(),
                iv_hex: None,
                key_uri: format!("/streams/{video_id}/encryption.key"),
            }))
        }
    }

    let tmp = TempDir::new().unwrap();
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_rt/raw/source.mp4", b"raw");

    let metadata_store = Arc::new(InMemoryMetadata::new());
    let now = Utc::now();
    metadata_store
        .create_video(
            &VideoAsset {
                id: "vid_rt".into(),
                tenant_id: None,
                title: Some("Runtime Policy".into()),
                original_filename: Some("source.mp4".into()),
                source_type: stream_core::SourceType::VodUpload,
                manifest_mode: stream_core::ManifestMode::Vod,
                status: VideoStatus::Queued,
                progress_pct: 0,
                stage_detail: None,
                source_key: Some("videos/vid_rt/raw/source.mp4".into()),
                hls_master_key: None,
                dash_manifest_key: None,
                poster_key: None,
                storyboard_key: None,
                has_dash: false,
                duration_secs: None,
                source_width: None,
                source_height: None,
                webhook_url: None,
                error_message: None,
                storage_location: "local".into(),
                encryption_mode: None,
                created_at: now,
                updated_at: now,
            },
            &UploadSession {
                id: "up_rt".into(),
                video_id: "vid_rt".into(),
                target_key: "videos/vid_rt/raw/source.mp4".into(),
                storage_upload_id: None,
                total_bytes: 3,
                received_bytes: 3,
                completed: true,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();

    // Upsert hot-reloaded RuntimePolicy overriding static AppConfig defaults!
    metadata_store
        .upsert_runtime_policy(&RuntimePolicySnapshot {
            media: MediaDefaultsSpec {
                profiles: vec!["360p".into(), "720p".into()],
                remux_if_compatible: true,
                encryption_mode: "aes128".into(),
                max_fps: Some(30),
                ..Default::default()
            },
            ..Default::default()
        })
        .await
        .unwrap();

    let queue_store = Arc::new(InMemoryQueue::new());
    let job = TranscodeJob {
        id: "job_rt".into(),
        video_id: "vid_rt".into(),
        source_key: "videos/vid_rt/raw/source.mp4".into(),
        attempts: 1,
        max_attempts: 3,
        dispatch_generation: 1,
        claimed_by: Some("w-rt".into()),
        lease_expires_at: Some(now + chrono::Duration::seconds(60)),
        next_run_at: now,
        last_error: None,
        parent_job_id: None,
        job_kind: "full".to_string(),
        chunk_index: None,
        chunk_meta_json: None,
        created_at: now,
        updated_at: now,
    };

    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = tmp.path().join("staging").to_string_lossy().into_owned();
    cfg.transcoder.profiles = vec!["360p".into(), "480p".into(), "720p".into(), "1080p".into()];
    cfg.transcoder.remux_if_compatible = false;
    cfg.transcoder.encryption_mode = "none".into();

    let transcoder = Arc::new(CapturingTranscoder {
        captured: Mutex::new(Vec::new()),
    });
    let key_provider = Arc::new(CapturingKeyProvider {
        modes: Mutex::new(Vec::new()),
    });

    let deps = OrchestratorDeps {
        storage: storage.clone(),
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(storage, "local")),
        metadata: metadata_store.clone(),
        queue: queue_store,
        inspector: Arc::new(MockInspector::ok()),
        transcoder: transcoder.clone(),
        packager: Arc::new(MockPackager { has_dash: false }),
        webhook: Arc::new(stream_core::NoopWebhookNotifier),
        cancellation: Arc::new(CancellationRegistry::new()),
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
    };
    let orchestrator = PipelineOrchestrator::with_worker_config(deps, cfg, WorkerConfig::default())
        .with_encryption_provider(key_provider.clone());

    orchestrator.process_job(job).await.unwrap();

    let reqs = transcoder.captured.lock().unwrap();
    assert_eq!(reqs.len(), 1);
    assert!(
        reqs[0].remux_if_compatible,
        "expected runtime policy remux_if_compatible=true"
    );
    assert_eq!(
        reqs[0].max_fps,
        Some(30),
        "expected runtime policy max_fps=Some(30)"
    );
    let profile_names: Vec<&str> = reqs[0].profiles.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(profile_names, vec!["720p", "360p"]);
    assert_eq!(
        key_provider.modes.lock().unwrap().as_slice(),
        &["aes128".to_string()]
    );
}

#[tokio::test]
async fn execute_next_job_claims_one_pending_job_and_returns_none_when_empty() {
    let tmp = TempDir::new().unwrap();
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_next/raw/source.mp4", b"raw");

    let metadata_store = Arc::new(InMemoryMetadata::new());
    let now = Utc::now();
    metadata_store
        .create_video(
            &VideoAsset {
                id: "vid_next".into(),
                tenant_id: None,
                title: Some("Next Job".into()),
                original_filename: Some("source.mp4".into()),
                source_type: stream_core::SourceType::VodUpload,
                manifest_mode: stream_core::ManifestMode::Vod,
                status: VideoStatus::Queued,
                progress_pct: 0,
                stage_detail: None,
                source_key: Some("videos/vid_next/raw/source.mp4".into()),
                hls_master_key: None,
                dash_manifest_key: None,
                poster_key: None,
                storyboard_key: None,
                has_dash: false,
                duration_secs: None,
                source_width: None,
                source_height: None,
                webhook_url: None,
                error_message: None,
                storage_location: "local".into(),
                encryption_mode: None,
                created_at: now,
                updated_at: now,
            },
            &UploadSession {
                id: "up_next".into(),
                video_id: "vid_next".into(),
                target_key: "videos/vid_next/raw/source.mp4".into(),
                storage_upload_id: None,
                total_bytes: 3,
                received_bytes: 3,
                completed: true,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();

    let queue_store = Arc::new(InMemoryQueue::new());
    let enqueued = queue_store.enqueue("vid_next", 3).await.unwrap();

    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = tmp.path().join("staging").to_string_lossy().into_owned();
    cfg.transcoder.profiles = vec!["360p".into()];

    let deps = OrchestratorDeps {
        storage: storage.clone(),
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(storage, "local")),
        metadata: metadata_store.clone(),
        queue: queue_store,
        inspector: Arc::new(MockInspector::ok()),
        transcoder: Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressAndFiles {
                progress_steps: vec![50, 100],
                delay: std::time::Duration::ZERO,
            },
        }),
        packager: Arc::new(MockPackager { has_dash: false }),
        webhook: Arc::new(stream_core::NoopWebhookNotifier),
        cancellation: Arc::new(CancellationRegistry::new()),
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
    };
    let orchestrator = PipelineOrchestrator::with_worker_config(deps, cfg, WorkerConfig::default());

    let claimed = orchestrator
        .execute_next_job("worker-once-1")
        .await
        .unwrap();
    assert_eq!(claimed.as_deref(), Some(enqueued.as_str()));
    assert_eq!(
        metadata_store.get_video("vid_next").await.unwrap().status,
        VideoStatus::Ready
    );

    let empty = orchestrator
        .execute_next_job("worker-once-2")
        .await
        .unwrap();
    assert_eq!(empty, None);
}

#[tokio::test]
async fn worker_fails_job_if_runtime_policy_enables_aes128_without_key_provider() {
    let tmp = TempDir::new().unwrap();
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_aes_err/raw/source.mp4", b"raw");

    let metadata_store = Arc::new(InMemoryMetadata::new());
    let now = Utc::now();
    metadata_store
        .create_video(
            &VideoAsset {
                id: "vid_aes_err".into(),
                tenant_id: None,
                title: Some("aes missing provider".into()),
                original_filename: Some("source.mp4".into()),
                source_type: stream_core::SourceType::VodUpload,
                manifest_mode: stream_core::ManifestMode::Vod,
                status: VideoStatus::Queued,
                progress_pct: 0,
                stage_detail: None,
                source_key: Some("videos/vid_aes_err/raw/source.mp4".into()),
                hls_master_key: None,
                dash_manifest_key: None,
                poster_key: None,
                storyboard_key: None,
                has_dash: false,
                duration_secs: None,
                source_width: None,
                source_height: None,
                webhook_url: None,
                error_message: None,
                storage_location: "local".into(),
                encryption_mode: None,
                created_at: now,
                updated_at: now,
            },
            &UploadSession {
                id: "up_aes_err".into(),
                video_id: "vid_aes_err".into(),
                target_key: "videos/vid_aes_err/raw/source.mp4".into(),
                storage_upload_id: None,
                total_bytes: 3,
                received_bytes: 3,
                completed: true,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();

    let mut policy = stream_core::RuntimePolicySnapshot::default();
    policy.media.encryption_mode = "aes128".into();
    metadata_store.upsert_runtime_policy(&policy).await.unwrap();

    let queue_store = Arc::new(InMemoryQueue::new());
    let _ = queue_store.enqueue("vid_aes_err", 1).await.unwrap();

    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = tmp.path().join("staging").to_string_lossy().into_owned();
    cfg.transcoder.profiles = vec!["360p".into()];

    let deps = OrchestratorDeps {
        storage: storage.clone(),
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(storage, "local")),
        metadata: metadata_store.clone(),
        queue: Arc::clone(&queue_store) as Arc<dyn JobQueue>,
        inspector: Arc::new(MockInspector::ok()),
        transcoder: Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressAndFiles {
                progress_steps: vec![50],
                delay: std::time::Duration::ZERO,
            },
        }),
        packager: Arc::new(MockPackager { has_dash: false }),
        webhook: Arc::new(stream_core::NoopWebhookNotifier),
        cancellation: Arc::new(CancellationRegistry::new()),
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
    };
    let orchestrator = PipelineOrchestrator::with_worker_config(deps, cfg, WorkerConfig::default());
    let err = orchestrator
        .execute_next_job("worker-once-aes")
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("no EncryptionKeyProvider configured"),
        "unexpected error: {err}"
    );
    let video = metadata_store.get_video("vid_aes_err").await.unwrap();
    assert_eq!(video.status, VideoStatus::Failed);
    let failed = queue_store.failed_jobs();
    assert_eq!(failed.len(), 1);
    assert!(failed[0].2.contains("no EncryptionKeyProvider configured"));
}

#[tokio::test]
async fn deletion_subservice_retries_transient_s3_failure_until_clean_purge() {
    let meta = Arc::new(
        stream_metadata::SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
            .await
            .unwrap(),
    );
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_purge/cmaf/master.m3u8", b"#EXTM3U");
    storage.seed("uploads/up_purge/part_0001", b"chunk-bytes");
    *storage.fail_delete_prefix.lock().unwrap() = Some("videos/vid_purge/".into());

    let now = Utc::now();
    let asset = VideoAsset::new_vod("vid_purge", Some("tenant-a".into()), None, None);
    let upload = UploadSession {
        id: "up_purge".into(),
        video_id: "vid_purge".into(),
        target_key: "videos/vid_purge/raw/source.mp4".into(),
        storage_upload_id: None,
        total_bytes: 100,
        received_bytes: 100,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    meta.create_video(&asset, &upload).await.unwrap();
    meta.enqueue_video_deletion(&stream_core::DeletionJobRecord {
        id: "del_sub_1".into(),
        video_id: "vid_purge".into(),
        tenant_id: Some("tenant-a".into()),
        storage_location: "local".into(),
        upload_id: Some("up_purge".into()),
        multipart_upload_id: None,
        status: stream_core::DeletionJobStatus::Pending,
        attempts: 0,
        next_retry_at: now,
        last_error: None,
        reclaimed_bytes: 0,
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();

    let svc = stream_worker::deletion::VideoDeletionSubService::new(
        meta.clone(),
        Arc::new(stream_core::DefaultStorageResolver::new(
            storage.clone(),
            "local",
        )),
        Arc::new(stream_core::NoopMetricsRecorder),
    );

    // Attempt 1 hits transient storage failure -> stays Deleting and backoff prevents immediate reclaim.
    let first = svc.process_next_job(now).await.unwrap();
    assert!(first.is_some());
    assert_eq!(
        meta.get_video("vid_purge").await.unwrap().status,
        VideoStatus::Deleting
    );
    assert!(svc
        .process_next_job(now + chrono::Duration::seconds(1))
        .await
        .unwrap()
        .is_none());

    // Recover storage and run after backoff -> purges all prefixes and marks VideoStatus::Deleted.
    *storage.fail_delete_prefix.lock().unwrap() = None;
    let second = svc
        .process_next_job(now + chrono::Duration::seconds(10))
        .await
        .unwrap();
    assert!(second.is_some());
    assert_eq!(
        meta.get_video("vid_purge").await.unwrap().status,
        VideoStatus::Deleted
    );
    assert!(matches!(
        storage.stat("videos/vid_purge/cmaf/master.m3u8").await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        storage.stat("uploads/up_purge/part_0001").await,
        Err(CoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn runtime_policy_segment_duration_secs_propagates_to_packager_with_gop_alignment() {
    struct CapturingPackager {
        captured_seg_secs: Mutex<Vec<u32>>,
    }
    #[async_trait]
    impl Packager for CapturingPackager {
        async fn package(
            &self,
            req: PackageRequest,
            cancel: CancellationToken,
        ) -> CoreResult<PackageArtifacts> {
            self.captured_seg_secs
                .lock()
                .unwrap()
                .push(req.segment_duration_secs);
            MockPackager { has_dash: false }.package(req, cancel).await
        }
    }

    let tmp = TempDir::new().unwrap();
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_seg/raw/source.mp4", b"raw");

    let metadata_store = Arc::new(InMemoryMetadata::new());
    let now = Utc::now();
    metadata_store
        .create_video(
            &VideoAsset {
                id: "vid_seg".into(),
                tenant_id: None,
                title: None,
                original_filename: Some("clip.mp4".into()),
                source_type: stream_core::SourceType::VodUpload,
                manifest_mode: stream_core::ManifestMode::Vod,
                status: VideoStatus::Queued,
                progress_pct: 0,
                stage_detail: None,
                source_key: Some("videos/vid_seg/raw/source.mp4".into()),
                hls_master_key: None,
                dash_manifest_key: None,
                poster_key: None,
                storyboard_key: None,
                has_dash: false,
                duration_secs: None,
                source_width: None,
                source_height: None,
                webhook_url: None,
                error_message: None,
                storage_location: "local".into(),
                encryption_mode: None,
                created_at: now,
                updated_at: now,
            },
            &UploadSession {
                id: "up_seg".into(),
                video_id: "vid_seg".into(),
                target_key: "videos/vid_seg/raw/source.mp4".into(),
                storage_upload_id: None,
                total_bytes: 3,
                received_bytes: 3,
                completed: true,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();

    let mut policy = stream_core::RuntimePolicySnapshot::default();
    policy.media.profiles = vec!["360p".into(), "720p".into()];
    policy.media.segment_duration_secs = 6;
    policy.media.gop_size = 96; // 30fps default probe -> 3s kf -> divides 6 cleanly!
    metadata_store.upsert_runtime_policy(&policy).await.unwrap();

    let job = TranscodeJob {
        id: "job_seg".into(),
        video_id: "vid_seg".into(),
        source_key: "videos/vid_seg/raw/source.mp4".into(),
        attempts: 1,
        max_attempts: 3,
        dispatch_generation: 1,
        claimed_by: Some("w-seg".into()),
        lease_expires_at: Some(now + chrono::Duration::seconds(60)),
        next_run_at: now,
        last_error: None,
        parent_job_id: None,
        job_kind: "full".to_string(),
        chunk_index: None,
        chunk_meta_json: None,
        created_at: now,
        updated_at: now,
    };

    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = tmp.path().join("staging").to_string_lossy().into_owned();
    cfg.transcoder.segment_duration_secs = 2; // intentionally different from RuntimePolicy's 6s

    let packager = Arc::new(CapturingPackager {
        captured_seg_secs: Mutex::new(Vec::new()),
    });
    let deps = OrchestratorDeps {
        storage: storage.clone(),
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(storage, "local")),
        metadata: metadata_store.clone(),
        queue: Arc::new(InMemoryQueue::new()),
        inspector: Arc::new(MockInspector::ok()),
        transcoder: Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressAndFiles {
                progress_steps: vec![50, 100],
                delay: Duration::ZERO,
            },
        }),
        packager: packager.clone(),
        webhook: Arc::new(stream_core::NoopWebhookNotifier),
        cancellation: Arc::new(CancellationRegistry::new()),
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
    };
    let orchestrator = PipelineOrchestrator::with_worker_config(deps, cfg, WorkerConfig::default());
    orchestrator.process_job(job).await.unwrap();
    assert_eq!(packager.captured_seg_secs.lock().unwrap().as_slice(), &[6]);
}

#[tokio::test]
async fn worker_preserves_deleting_status_without_reverting_to_queued() {
    let tmp = TempDir::new().unwrap();
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_deleting/raw/source.mp4", b"raw");

    let metadata_store = Arc::new(InMemoryMetadata::new());
    let now = Utc::now();
    metadata_store
        .create_video(
            &VideoAsset {
                id: "vid_deleting".into(),
                tenant_id: None,
                title: Some("Deleting Race".into()),
                original_filename: Some("clip.mp4".into()),
                source_type: stream_core::SourceType::VodUpload,
                manifest_mode: stream_core::ManifestMode::Vod,
                status: VideoStatus::Deleting,
                progress_pct: 0,
                stage_detail: None,
                source_key: Some("videos/vid_deleting/raw/source.mp4".into()),
                hls_master_key: None,
                dash_manifest_key: None,
                poster_key: None,
                storyboard_key: None,
                has_dash: false,
                duration_secs: None,
                source_width: None,
                source_height: None,
                webhook_url: None,
                error_message: None,
                storage_location: "local".into(),
                encryption_mode: None,
                created_at: now,
                updated_at: now,
            },
            &UploadSession {
                id: "up_deleting".into(),
                video_id: "vid_deleting".into(),
                target_key: "videos/vid_deleting/raw/source.mp4".into(),
                storage_upload_id: None,
                total_bytes: 3,
                received_bytes: 3,
                completed: true,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();

    let queue = Arc::new(InMemoryQueue::new());
    let job = test_job("vid_deleting");
    let job_id = job.id.clone();

    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = tmp.path().join("staging").to_string_lossy().into_owned();

    let deps = OrchestratorDeps {
        storage: storage.clone(),
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(storage, "local")),
        metadata: metadata_store.clone(),
        queue: queue.clone(),
        inspector: Arc::new(MockInspector::ok()),
        transcoder: Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressAndFiles {
                progress_steps: vec![100],
                delay: Duration::ZERO,
            },
        }),
        packager: Arc::new(MockPackager { has_dash: false }),
        webhook: Arc::new(stream_core::NoopWebhookNotifier),
        cancellation: Arc::new(CancellationRegistry::new()),
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
    };
    let orchestrator = PipelineOrchestrator::with_worker_config(deps, cfg, WorkerConfig::default());
    let err = orchestrator.process_job(job).await.unwrap_err();
    assert!(matches!(err, CoreError::Cancelled));
    assert_eq!(
        metadata_store
            .get_video("vid_deleting")
            .await
            .unwrap()
            .status,
        VideoStatus::Deleting
    );
    assert_eq!(queue.completed.lock().unwrap().len(), 1);
    assert_eq!(queue.completed.lock().unwrap()[0].0, job_id);
}

#[tokio::test]
async fn worker_defers_job_with_delay_when_staging_headroom_is_insufficient() {
    struct FixedDiskProbe(u64);
    impl stream_core::StagingDiskProbe for FixedDiskProbe {
        fn free_bytes(&self, _path: &Path) -> CoreResult<u64> {
            Ok(self.0)
        }
    }

    let tmp = TempDir::new().unwrap();
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_disk/raw/source.mp4", &vec![b'x'; 2_000_000]);

    let metadata_store = Arc::new(InMemoryMetadata::new());
    let now = Utc::now();
    metadata_store
        .create_video(
            &VideoAsset {
                id: "vid_disk".into(),
                tenant_id: None,
                title: Some("Low Staging Headroom".into()),
                original_filename: Some("clip.mp4".into()),
                source_type: stream_core::SourceType::VodUpload,
                manifest_mode: stream_core::ManifestMode::Vod,
                status: VideoStatus::Queued,
                progress_pct: 0,
                stage_detail: None,
                source_key: Some("videos/vid_disk/raw/source.mp4".into()),
                hls_master_key: None,
                dash_manifest_key: None,
                poster_key: None,
                storyboard_key: None,
                has_dash: false,
                duration_secs: None,
                source_width: None,
                source_height: None,
                webhook_url: None,
                error_message: None,
                storage_location: "local".into(),
                encryption_mode: None,
                created_at: now,
                updated_at: now,
            },
            &UploadSession {
                id: "up_disk".into(),
                video_id: "vid_disk".into(),
                target_key: "videos/vid_disk/raw/source.mp4".into(),
                storage_upload_id: None,
                total_bytes: 2_000_000,
                received_bytes: 2_000_000,
                completed: true,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();

    let queue = Arc::new(InMemoryQueue::new());
    let job = test_job("vid_disk");
    let job_id = job.id.clone();

    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = tmp.path().join("staging").to_string_lossy().into_owned();
    cfg.transcoder.min_free_staging_bytes = 500_000;

    let deps = OrchestratorDeps {
        storage: storage.clone(),
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(storage, "local")),
        metadata: metadata_store.clone(),
        queue: queue.clone(),
        inspector: Arc::new(MockInspector::ok()),
        transcoder: Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressAndFiles {
                progress_steps: vec![100],
                delay: Duration::ZERO,
            },
        }),
        packager: Arc::new(MockPackager { has_dash: false }),
        webhook: Arc::new(stream_core::NoopWebhookNotifier),
        cancellation: Arc::new(CancellationRegistry::new()),
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
    };
    let worker_cfg = WorkerConfig {
        retry_after_secs: 15,
        ..WorkerConfig::default()
    };
    let orchestrator = PipelineOrchestrator::with_worker_config(deps, cfg, worker_cfg)
        .with_disk_probe(Arc::new(FixedDiskProbe(1_000_000)));
    let err = orchestrator.process_job(job).await.unwrap_err();
    assert!(matches!(err, CoreError::Cancelled));

    let released = queue.released_after.lock().unwrap();
    assert_eq!(released.len(), 1);
    assert_eq!(released[0].0, job_id);
    assert!(released[0].2 >= Duration::from_secs(5));
}

#[tokio::test]
async fn deletion_subservice_dead_letters_after_max_retries() {
    let meta = Arc::new(
        stream_metadata::SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
            .await
            .unwrap(),
    );
    let storage = Arc::new(InMemoryStorage::new());
    storage.seed("videos/vid_dlq/cmaf/master.m3u8", b"#EXTM3U");
    *storage.fail_delete_prefix.lock().unwrap() = Some("videos/vid_dlq/".into());

    let now = Utc::now();
    let asset = VideoAsset::new_vod("vid_dlq", None, None, None);
    let upload = UploadSession {
        id: "up_dlq".into(),
        video_id: "vid_dlq".into(),
        target_key: "videos/vid_dlq/raw/source.mp4".into(),
        storage_upload_id: None,
        total_bytes: 100,
        received_bytes: 100,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    meta.create_video(&asset, &upload).await.unwrap();
    meta.enqueue_video_deletion(&stream_core::DeletionJobRecord {
        id: "del_dlq_1".into(),
        video_id: "vid_dlq".into(),
        tenant_id: None,
        storage_location: "local".into(),
        upload_id: Some("up_dlq".into()),
        multipart_upload_id: None,
        status: stream_core::DeletionJobStatus::Pending,
        attempts: 0,
        next_retry_at: now,
        last_error: None,
        reclaimed_bytes: 0,
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();

    let svc = stream_worker::deletion::VideoDeletionSubService::new(
        meta.clone(),
        Arc::new(stream_core::DefaultStorageResolver::new(storage, "local")),
        Arc::new(stream_core::NoopMetricsRecorder),
    )
    .with_max_retries(2);

    // Attempt 1 -> scheduled retry (`failed`).
    assert!(svc.process_next_job(now).await.unwrap().is_some());
    // Attempt 2 -> hits max_retries(2), transitions row to `dead_letter`.
    assert!(svc
        .process_next_job(now + chrono::Duration::seconds(10))
        .await
        .unwrap()
        .is_some());
    // Subsequent sweeps must never claim a dead-lettered deletion job.
    assert!(svc
        .process_next_job(now + chrono::Duration::seconds(100_000))
        .await
        .unwrap()
        .is_none());

    let status: String =
        sqlx::query_scalar("SELECT status FROM deletion_jobs WHERE id = 'del_dlq_1'")
            .fetch_one(meta.pool())
            .await
            .unwrap();
    assert_eq!(status, "dead_letter");
    assert_eq!(
        meta.get_video("vid_dlq").await.unwrap().status,
        VideoStatus::Deleting
    );
}

#[tokio::test]
async fn cleanup_expired_uploads_uses_runtime_retention_and_protects_active_staging() {
    let tmp = TempDir::new().unwrap();
    let storage = Arc::new(InMemoryStorage::new());
    let meta = Arc::new(
        stream_metadata::SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
            .await
            .unwrap(),
    );

    let now = Utc::now();
    // Static config upload_expiry_secs = 86400s, while RuntimePolicy.retention = 120s.
    // Expired session updated 300s ago MUST be reaped because RuntimePolicy wins.
    let exp_video = VideoAsset::new_vod("vid_ret_exp", None, Some("exp.mp4".into()), None);
    let exp_upload = UploadSession {
        id: "up_ret_exp".into(),
        video_id: "vid_ret_exp".into(),
        target_key: "videos/vid_ret_exp/raw/source.mp4".into(),
        storage_upload_id: None,
        total_bytes: 100,
        received_bytes: 10,
        completed: false,
        created_at: now - chrono::Duration::seconds(400),
        updated_at: now - chrono::Duration::seconds(300),
    };
    meta.create_video(&exp_video, &exp_upload).await.unwrap();
    storage.seed("uploads/up_ret_exp/staging", b"partial-exp");

    // Active upload with future expires_at MUST remain in list_active_upload_ids and keep staging.
    let act_video = VideoAsset::new_vod("vid_ret_act", None, Some("act.mp4".into()), None);
    let act_upload = UploadSession {
        id: "up_ret_act".into(),
        video_id: "vid_ret_act".into(),
        target_key: "videos/vid_ret_act/raw/source.mp4".into(),
        storage_upload_id: None,
        total_bytes: 100,
        received_bytes: 10,
        completed: false,
        created_at: now - chrono::Duration::seconds(400),
        updated_at: now - chrono::Duration::seconds(10),
    };
    meta.create_video(&act_video, &act_upload).await.unwrap();
    meta.save_upload_resumption_meta(&stream_core::UploadResumptionMeta {
        upload_id: "up_ret_act".into(),
        tenant_id: None,
        upload_fingerprint: None,
        upload_strategy: "tus".into(),
        multipart_upload_id: None,
        last_activity_at: now,
        expires_at: now + chrono::Duration::seconds(3600),
    })
    .await
    .unwrap();
    storage.seed("uploads/up_ret_act/staging", b"partial-act");

    let mut policy = stream_core::RuntimePolicySnapshot::default();
    policy.retention.upload_retention_secs = 120;
    meta.upsert_runtime_policy(&policy).await.unwrap();

    let mut cfg = AppConfig::default();
    cfg.server.upload_expiry_secs = 86_400;
    cfg.transcoder.raw_staging_dir = tmp.path().join("staging").to_string_lossy().into_owned();

    let deps = OrchestratorDeps {
        storage: storage.clone(),
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(
            storage.clone(),
            "local",
        )),
        metadata: meta.clone(),
        queue: Arc::new(InMemoryQueue::new()),
        inspector: Arc::new(MockInspector::ok()),
        transcoder: Arc::new(MockTranscoder {
            behavior: TranscodeBehavior::EmitProgressAndFiles {
                progress_steps: vec![100],
                delay: Duration::ZERO,
            },
        }),
        packager: Arc::new(MockPackager { has_dash: false }),
        webhook: Arc::new(stream_core::NoopWebhookNotifier),
        cancellation: Arc::new(CancellationRegistry::new()),
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
    };
    let orchestrator = PipelineOrchestrator::with_worker_config(deps, cfg, WorkerConfig::default());
    let cleaned = orchestrator.cleanup_expired_uploads().await.unwrap();
    assert_eq!(cleaned, 1);
    assert_eq!(
        meta.get_video("vid_ret_exp").await.unwrap().status,
        VideoStatus::Failed
    );
    assert_eq!(
        meta.get_video("vid_ret_act").await.unwrap().status,
        VideoStatus::Uploading
    );
    let excluded_calls = storage.stale_excluded_calls.lock().unwrap();
    assert_eq!(excluded_calls.len(), 1);
    assert_eq!(excluded_calls[0], vec!["uploads/up_ret_act/".to_string()]);
}

#[tokio::test]
async fn orchestrator_and_deletion_resolve_tenant_byos_storage() {
    struct TenantByosResolver {
        byos: Arc<dyn StorageBackend>,
    }

    #[async_trait]
    impl stream_core::StorageResolver for TenantByosResolver {
        fn default_upload_location(&self) -> String {
            "local".to_string()
        }

        fn resolve(&self, location: &str) -> CoreResult<Arc<dyn StorageBackend>> {
            self.resolve_for_tenant(location, None)
        }

        fn resolve_for_tenant(
            &self,
            location: &str,
            tenant_id: Option<&str>,
        ) -> CoreResult<Arc<dyn StorageBackend>> {
            if location == "tenant-b-byos" {
                if tenant_id == Some("tenant-b") {
                    return Ok(Arc::clone(&self.byos));
                }
                return Err(CoreError::Forbidden(
                    "storage profile 'tenant-b-byos' belongs to another tenant".into(),
                ));
            }
            Err(CoreError::Validation(format!(
                "unknown location {location}"
            )))
        }

        fn resolve_internal(&self, location: &str) -> CoreResult<Arc<dyn StorageBackend>> {
            if location == "tenant-b-byos" {
                return Ok(Arc::clone(&self.byos));
            }
            Err(CoreError::Validation(format!(
                "unknown location {location}"
            )))
        }

        fn status(&self) -> stream_core::StorageRuntimeStatus {
            stream_core::StorageRuntimeStatus {
                default_backend: "local".to_string(),
                active_upload_target: "local".to_string(),
                available_targets: vec!["local".to_string(), "tenant-b-byos".to_string()],
                presigned_targets: vec!["tenant-b-byos".to_string()],
                r2: Default::default(),
            }
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let byos = Arc::new(InMemoryStorage::new());
    byos.seed("videos/vid_byos_1/raw/source.mp4", b"raw-byos-video");
    let meta = Arc::new(
        stream_metadata::SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
            .await
            .unwrap(),
    );
    let now = Utc::now();
    let mut video = VideoAsset::new_vod("vid_byos_1", None, None, None);
    video.tenant_id = Some("tenant-b".to_string());
    video.storage_location = "tenant-b-byos".to_string();
    video.status = VideoStatus::Queued;
    let upload = UploadSession {
        id: "up_byos_1".into(),
        video_id: "vid_byos_1".into(),
        target_key: "videos/vid_byos_1/raw/source.mp4".into(),
        storage_upload_id: None,
        total_bytes: 14,
        received_bytes: 14,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    meta.create_video(&video, &upload).await.unwrap();

    let resolver: Arc<dyn stream_core::StorageResolver> =
        Arc::new(TenantByosResolver { byos: byos.clone() });
    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = tmp.path().join("staging").to_string_lossy().into_owned();

    let orchestrator = PipelineOrchestrator::with_worker_config(
        OrchestratorDeps {
            storage: Arc::clone(&byos) as Arc<dyn StorageBackend>,
            storage_resolver: Arc::clone(&resolver),
            metadata: meta.clone(),
            queue: Arc::new(InMemoryQueue::new()),
            inspector: Arc::new(MockInspector::ok()),
            transcoder: Arc::new(MockTranscoder {
                behavior: TranscodeBehavior::EmitProgressAndFiles {
                    progress_steps: vec![100],
                    delay: Duration::ZERO,
                },
            }),
            packager: Arc::new(MockPackager { has_dash: false }),
            webhook: Arc::new(stream_core::NoopWebhookNotifier),
            cancellation: Arc::new(CancellationRegistry::new()),
            metrics: Arc::new(stream_core::NoopMetricsRecorder),
        },
        cfg,
        WorkerConfig::default(),
    );

    let mut job = test_job("vid_byos_1");
    job.source_key = "videos/vid_byos_1/raw/source.mp4".to_string();
    orchestrator.process_job(job).await.unwrap();
    assert_eq!(
        meta.get_video("vid_byos_1").await.unwrap().status,
        VideoStatus::Ready
    );

    // Also verify VideoDeletionSubService resolves tenant-owned BYOS profiles via resolve_internal
    meta.enqueue_video_deletion(&stream_core::DeletionJobRecord {
        id: "del_byos_1".into(),
        video_id: "vid_byos_1".into(),
        tenant_id: Some("tenant-b".into()),
        storage_location: "tenant-b-byos".into(),
        upload_id: None,
        multipart_upload_id: None,
        status: stream_core::DeletionJobStatus::Pending,
        attempts: 0,
        next_retry_at: now,
        last_error: None,
        reclaimed_bytes: 0,
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();
    let svc = stream_worker::deletion::VideoDeletionSubService::new(
        meta.clone(),
        resolver,
        Arc::new(stream_core::NoopMetricsRecorder),
    );
    assert!(svc.process_next_job(now).await.unwrap().is_some());
    assert!(byos.get("videos/vid_byos_1/cmaf/master.m3u8").is_none());
}

#[tokio::test]
async fn maintenance_coordinator_sweeps_zombies_and_records_logs_and_outbox() {
    use stream_core::ExecutionLogFilter;
    use stream_metadata::SqliteMetadataStore;
    use stream_queue::SqliteJobQueue;
    use stream_worker::MaintenanceCoordinator;

    let meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
            .await
            .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
    let now = Utc::now();

    let v = VideoAsset::new_vod("vid_maint_zombie", None, Some("z.mp4".into()), None);
    let mut v_hook = v;
    v_hook.webhook_url = Some("https://example.invalid/zombie-hook".into());
    let up = UploadSession {
        id: "up_maint_z".into(),
        video_id: "vid_maint_zombie".into(),
        target_key: StorageKeys::raw_source("vid_maint_zombie", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 128,
        received_bytes: 128,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    meta.create_video(&v_hook, &up).await.unwrap();
    meta.transition_video_status("vid_maint_zombie", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    meta.transition_video_status("vid_maint_zombie", VideoStatus::Processing, None, None)
        .await
        .unwrap();

    let job_id = queue.enqueue("vid_maint_zombie", 1).await.unwrap();
    let _claimed = queue
        .claim_job_by_id(&job_id, "oom-worker-9", 0)
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;

    let tmp = tempfile::tempdir().unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(InMemoryStorage::default());
    let resolver: Arc<dyn stream_core::StorageResolver> =
        Arc::new(stream_core::DefaultStorageResolver::new(storage, "local"));
    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = tmp.path().to_string_lossy().into_owned();

    let coordinator = MaintenanceCoordinator::new(
        cfg,
        meta.clone(),
        queue.clone(),
        resolver,
        Arc::new(stream_core::NoopWebhookNotifier),
        Arc::new(stream_core::NoopMetricsRecorder),
    );
    let swept = coordinator.run_zombie_lease_sweep().await.unwrap();
    assert_eq!(swept, 1);

    let updated = meta.get_video("vid_maint_zombie").await.unwrap();
    assert_eq!(updated.status, VideoStatus::Failed);
    let logs = meta
        .list_execution_logs(&ExecutionLogFilter {
            video_id: Some("vid_maint_zombie".into()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].level, "ERROR");
    assert_eq!(logs[0].stage.as_deref(), Some("dead_letter"));
    let outbox = meta.list_admin_outbox(None, 10).await.unwrap();
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0].event_type, "video.failed");
}

#[tokio::test]
async fn orchestrator_persists_stage_timings_worker_heartbeat_and_execution_logs() {
    use stream_core::ExecutionLogFilter;
    use stream_metadata::SqliteMetadataStore;
    use stream_queue::SqliteJobQueue;

    let meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
            .await
            .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
    let now = Utc::now();
    let source_key = StorageKeys::raw_source("vid_timings", "mp4").unwrap();
    let video = VideoAsset::new_vod("vid_timings", None, Some("timings.mp4".into()), None);
    let upload = UploadSession {
        id: "up_timings".into(),
        video_id: "vid_timings".into(),
        target_key: source_key.clone(),
        storage_upload_id: None,
        total_bytes: 5,
        received_bytes: 5,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    meta.create_video(&video, &upload).await.unwrap();
    meta.transition_video_status("vid_timings", VideoStatus::Queued, None, None)
        .await
        .unwrap();

    let storage = Arc::new(InMemoryStorage::default());
    storage
        .put_bytes(&source_key, bytes::Bytes::from_static(b"video"))
        .await
        .unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = tmp.path().to_string_lossy().into_owned();

    let orchestrator = PipelineOrchestrator::with_worker_config(
        OrchestratorDeps {
            storage: storage.clone(),
            storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(storage, "local")),
            metadata: meta.clone(),
            queue: queue.clone(),
            inspector: Arc::new(MockInspector::ok()),
            transcoder: Arc::new(MockTranscoder {
                behavior: TranscodeBehavior::EmitProgressAndFiles {
                    progress_steps: vec![100],
                    delay: Duration::ZERO,
                },
            }),
            packager: Arc::new(MockPackager { has_dash: false }),
            webhook: Arc::new(stream_core::NoopWebhookNotifier),
            cancellation: Arc::new(CancellationRegistry::new()),
            metrics: Arc::new(stream_core::NoopMetricsRecorder),
        },
        cfg,
        WorkerConfig::default(),
    );

    let job_id = queue.enqueue("vid_timings", 2).await.unwrap();
    assert!(orchestrator
        .execute_single_job("wrk-timings-1", &job_id)
        .await
        .unwrap());

    let timings_raw = meta.get_video_stage_timings("vid_timings").await.unwrap();
    let timings: serde_json::Value = serde_json::from_str(&timings_raw).unwrap();
    for stage in ["download", "probe", "transcode", "package", "upload"] {
        assert!(
            timings[stage].is_number(),
            "missing timing for stage {stage}: {timings}"
        );
    }

    let workers = meta.list_active_workers(Utc::now(), 90, 10).await.unwrap();
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].worker_id, "wrk-timings-1");

    let logs = meta
        .list_execution_logs(&ExecutionLogFilter {
            video_id: Some("vid_timings".into()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(logs.iter().any(|l| l.stage.as_deref() == Some("claim")));
    assert!(logs.iter().any(|l| l.stage.as_deref() == Some("completed")));
}
