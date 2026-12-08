use std::collections::HashMap;
use std::ops::RangeInclusive;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use futures_util::stream;
use stream_core::{
    AppConfig, AudioCodec, BoxAsyncRead, ByteStream, Codec, ComputeAttachmentSpec,
    ComputeDispatchRequest, CoreError, CoreResult, DefaultStorageResolver, DispatchPolicySpec,
    EncodedTrack, JobDispatcherPort, JobQueue, MediaInspector, MediaProbe, MetadataStore,
    NoopMetricsRecorder, NoopWebhookNotifier, ObjectMeta, PackageArtifacts, PackageRequest,
    Packager, ProgressSink, Rendition, RuntimePolicySnapshot, ServerMode, StorageBackend,
    StorageKeys, StorageResolver, TranscodeArtifacts, TranscodeEngine, TranscodeRequest,
    UploadHandle, UploadSession, VideoAsset, VideoStatus,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_worker::{
    CancellationRegistry, MaintenanceCoordinator, OrchestratorDeps, PipelineOrchestrator,
    WorkerConfig,
};
use tempfile::TempDir;
use tokio::io::AsyncReadExt;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct MemStorage {
    objects: Mutex<HashMap<String, Vec<u8>>>,
}

#[async_trait]
impl StorageBackend for MemStorage {
    async fn put_stream(&self, key: &str, mut reader: BoxAsyncRead) -> CoreResult<u64> {
        let mut buf = Vec::new();
        reader
            .read_to_end(&mut buf)
            .await
            .map_err(|e| CoreError::Storage(e.to_string()))?;
        let len = buf.len() as u64;
        self.objects.lock().unwrap().insert(key.to_string(), buf);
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
        let data = self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .ok_or_else(|| CoreError::NotFound(key.to_string()))?;
        Ok(Box::pin(stream::once(async move { Ok(Bytes::from(data)) })))
    }

    async fn stat(&self, key: &str) -> CoreResult<ObjectMeta> {
        let size = self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .map(|v| v.len() as u64)
            .ok_or_else(|| CoreError::NotFound(key.to_string()))?;
        Ok(ObjectMeta {
            size,
            content_type: Some("video/mp4".into()),
            etag: None,
            last_modified: None,
        })
    }

    async fn delete_prefix(&self, prefix: &str) -> CoreResult<()> {
        self.objects
            .lock()
            .unwrap()
            .retain(|k, _| !k.starts_with(prefix));
        Ok(())
    }

    async fn init_upload(&self, _id: &str, _target_key: &str) -> CoreResult<UploadHandle> {
        Err(CoreError::Storage("unused".into()))
    }

    async fn append_upload_chunk(
        &self,
        _handle: &UploadHandle,
        _offset: u64,
        _reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        Ok(0)
    }

    async fn copy_object(&self, _src_key: &str, _dst_key: &str) -> CoreResult<()> {
        Ok(())
    }

    async fn finalize_upload(&self, _handle: &UploadHandle, _target_key: &str) -> CoreResult<()> {
        Ok(())
    }

    async fn abort_upload(&self, _handle: &UploadHandle) -> CoreResult<()> {
        Ok(())
    }

    fn public_url(&self, _key: &str) -> Option<String> {
        None
    }
}

struct StubInspector;

#[async_trait]
impl MediaInspector for StubInspector {
    async fn probe(&self, _input_path: &Path) -> CoreResult<MediaProbe> {
        Ok(MediaProbe {
            width: 1280,
            height: 720,
            rotation_deg: 0,
            display_width: 1280,
            display_height: 720,
            fps: 30.0,
            duration_secs: 5.0,
            has_audio: true,
            video_codec: "h264".into(),
            audio_codec: Some("aac".into()),
            pix_fmt: Some("yuv420p".into()),
        })
    }
}

struct GatedSlowTranscoder {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl TranscodeEngine for GatedSlowTranscoder {
    async fn transcode(
        &self,
        req: TranscodeRequest,
        progress: ProgressSink,
        cancel: CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        tokio::fs::create_dir_all(&req.output_dir)
            .await
            .map_err(|e| CoreError::Media(e.to_string()))?;
        self.started.notify_one();
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(CoreError::Cancelled),
            _ = self.release.notified() => {}
        }
        progress(100);
        let p = req.profiles.first().expect("at least one profile");
        let track_path = req.output_dir.join(format!("{}.mp4", p.name));
        tokio::fs::write(&track_path, b"track-bytes")
            .await
            .map_err(|e| CoreError::Media(e.to_string()))?;
        Ok(TranscodeArtifacts {
            tracks: vec![EncodedTrack {
                profile_name: p.name.clone(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: p.max_width,
                height: p.max_height,
                fps: Some(30.0),
                bitrate_kbps: p.maxrate_kbps,
                audio_kbps: Some(p.audio_kbps),
                file_path: track_path,
                size_bytes: Some(11),
            }],
            poster_path: None,
            storyboard_sprite_path: None,
            storyboard_vtt_path: None,
        })
    }
}

struct StubPackager;

#[async_trait]
impl Packager for StubPackager {
    async fn package(
        &self,
        req: PackageRequest,
        _cancel: CancellationToken,
    ) -> CoreResult<PackageArtifacts> {
        tokio::fs::create_dir_all(&req.output_dir).await.unwrap();
        tokio::fs::write(req.output_dir.join("master.m3u8"), b"#EXTM3U\n")
            .await
            .unwrap();
        let mut renditions = Vec::new();
        for t in &req.tracks {
            let dir = req.output_dir.join(format!("v_{}", t.profile_name));
            tokio::fs::create_dir_all(&dir).await.unwrap();
            tokio::fs::write(dir.join("prog_index.m3u8"), b"#EXTM3U\n")
                .await
                .unwrap();
            renditions.push(Rendition {
                id: format!("ren_{}", t.profile_name),
                video_id: req.video_id.clone(),
                profile_name: t.profile_name.clone(),
                codec: t.codec,
                audio_codec: t.audio_codec,
                width: t.width,
                height: t.height,
                bitrate_kbps: t.bitrate_kbps,
                audio_kbps: t.audio_kbps,
                playlist_key: StorageKeys::cmaf_file(
                    &req.video_id,
                    &format!("v_{}/prog_index.m3u8", t.profile_name),
                )?,
                size_bytes: Some(8),
                created_at: Utc::now(),
            });
        }
        Ok(PackageArtifacts {
            output_dir: req.output_dir,
            hls_master_rel_path: "master.m3u8".into(),
            dash_manifest_rel_path: None,
            has_dash: false,
            renditions,
        })
    }
}

#[derive(Default)]
struct RecordingDispatcher {
    calls: Mutex<Vec<(ComputeAttachmentSpec, ComputeDispatchRequest)>>,
}

impl JobDispatcherPort for RecordingDispatcher {
    fn notify_job_enqueued(&self, spec: ComputeAttachmentSpec, req: ComputeDispatchRequest) {
        self.calls.lock().unwrap().push((spec, req));
    }
}

#[tokio::test]
async fn worker_once_reports_one_slot_and_refreshes_worker_heartbeat() {
    let meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
            .await
            .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
    let now = Utc::now();
    let source_key = StorageKeys::raw_source("vid_hb_once", "mp4").unwrap();
    let video = VideoAsset::new_vod("vid_hb_once", None, Some("once.mp4".into()), None);
    let upload = UploadSession {
        id: "up_hb_once".into(),
        video_id: "vid_hb_once".into(),
        target_key: source_key.clone(),
        storage_upload_id: None,
        total_bytes: 5,
        received_bytes: 5,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    meta.create_video(&video, &upload).await.unwrap();
    meta.transition_video_status("vid_hb_once", VideoStatus::Queued, None, None)
        .await
        .unwrap();

    let storage = Arc::new(MemStorage::default());
    storage
        .put_bytes(&source_key, Bytes::from_static(b"video"))
        .await
        .unwrap();

    let tmp = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.server.mode = ServerMode::WorkerOnce;
    cfg.transcoder.max_concurrent_jobs = 2;
    cfg.transcoder.encryption_mode = "none".into();
    cfg.transcoder.raw_staging_dir = tmp.path().to_string_lossy().into_owned();

    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let heartbeat_interval = Duration::from_millis(35);

    let orchestrator = PipelineOrchestrator::with_worker_config(
        OrchestratorDeps {
            storage: storage.clone(),
            storage_resolver: Arc::new(DefaultStorageResolver::new(storage, "local")),
            metadata: meta.clone(),
            queue: queue.clone(),
            inspector: Arc::new(StubInspector),
            transcoder: Arc::new(GatedSlowTranscoder {
                started: Arc::clone(&started),
                release: Arc::clone(&release),
            }),
            packager: Arc::new(StubPackager),
            webhook: Arc::new(NoopWebhookNotifier),
            cancellation: Arc::new(CancellationRegistry::new()),
            metrics: Arc::new(NoopMetricsRecorder),
        },
        cfg,
        WorkerConfig {
            worker_id: "wrk-once-slot".into(),
            lease_secs: 60,
            heartbeat_interval: Some(heartbeat_interval),
            ..Default::default()
        },
    );

    let job_id = queue.enqueue("vid_hb_once", 2).await.unwrap();
    let exec_handle = tokio::spawn({
        let orch = orchestrator.clone();
        let jid = job_id.clone();
        async move { orch.execute_single_job("wrk-once-slot", &jid).await }
    });

    started.notified().await;

    let initial_workers = meta.list_active_workers(Utc::now(), 90, 10).await.unwrap();
    assert_eq!(initial_workers.len(), 1);
    let w_initial = &initial_workers[0];
    assert_eq!(w_initial.worker_id, "wrk-once-slot");
    assert_eq!(w_initial.max_concurrent_jobs, 1);
    assert_eq!(w_initial.active_jobs, 1);
    assert_eq!(w_initial.executor_kind, "worker-once");
    assert!(!w_initial.is_stale);

    // Wait > 2x heartbeat_interval while transcode is still blocked mid-job.
    tokio::time::sleep(heartbeat_interval * 3).await;

    let mid_workers = meta.list_active_workers(Utc::now(), 90, 10).await.unwrap();
    assert_eq!(mid_workers.len(), 1);
    let w_mid = &mid_workers[0];
    assert_eq!(w_mid.max_concurrent_jobs, 1);
    assert_eq!(w_mid.active_jobs, 1);
    assert!(!w_mid.is_stale);
    assert!(
        w_mid.last_heartbeat_at > w_initial.last_heartbeat_at,
        "expected mid-job heartbeat timestamp {} > initial {}",
        w_mid.last_heartbeat_at,
        w_initial.last_heartbeat_at
    );

    release.notify_one();
    assert!(exec_handle.await.unwrap().unwrap());

    let final_workers = meta.list_active_workers(Utc::now(), 90, 10).await.unwrap();
    assert_eq!(final_workers.len(), 1);
    assert_eq!(final_workers[0].active_jobs, 0);
    assert_eq!(final_workers[0].max_concurrent_jobs, 1);
}

#[tokio::test]
async fn maintenance_coordinator_zombie_sweep_notifies_dispatcher_for_requeued_jobs() {
    let meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
            .await
            .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
    let now = Utc::now();

    let mut video = VideoAsset::new_vod(
        "vid_zombie_wake",
        Some("Zombie Wake".into()),
        Some("z.mp4".into()),
        None,
    );
    video.storage_location = "r2-prod".into();
    video.tenant_id = Some("tenant-z".into());
    let upload = UploadSession {
        id: "up_zombie_wake".into(),
        video_id: "vid_zombie_wake".into(),
        target_key: StorageKeys::raw_source("vid_zombie_wake", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 128,
        received_bytes: 128,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    meta.create_video(&video, &upload).await.unwrap();
    meta.transition_video_status("vid_zombie_wake", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    meta.transition_video_status("vid_zombie_wake", VideoStatus::Processing, None, None)
        .await
        .unwrap();

    meta.upsert_runtime_policy(&RuntimePolicySnapshot {
        dispatch: DispatchPolicySpec {
            worker_executor: "external_webhook".into(),
            webhook_url: Some("https://workers.example.invalid/run".into()),
            ..Default::default()
        },
        ..Default::default()
    })
    .await
    .unwrap();

    let job_id = queue.enqueue("vid_zombie_wake", 3).await.unwrap();
    let _claimed = queue
        .claim_job_by_id(&job_id, "dead-worker-1", 0)
        .await
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;

    let tmp = TempDir::new().unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(MemStorage::default());
    let resolver: Arc<dyn StorageResolver> =
        Arc::new(DefaultStorageResolver::new(storage, "local"));
    let mut cfg = AppConfig::default();
    cfg.server.mode = ServerMode::Worker;
    cfg.transcoder.raw_staging_dir = tmp.path().to_string_lossy().into_owned();

    let dispatcher = Arc::new(RecordingDispatcher::default());
    let coordinator = MaintenanceCoordinator::new(
        cfg,
        meta.clone(),
        queue.clone(),
        resolver,
        Arc::new(NoopWebhookNotifier),
        Arc::new(NoopMetricsRecorder),
    )
    .with_dispatcher(Arc::clone(&dispatcher) as Arc<dyn JobDispatcherPort>);

    let swept = coordinator.run_zombie_lease_sweep().await.unwrap();
    assert_eq!(swept, 1);

    let calls = dispatcher.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0.worker_executor, "external_webhook");
    assert_eq!(calls[0].1.job_id, job_id);
    assert_eq!(calls[0].1.video_id, "vid_zombie_wake");
    assert_eq!(calls[0].1.storage_location, "r2-prod");
    assert_eq!(calls[0].1.tenant_id.as_deref(), Some("tenant-z"));
}
