use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::Utc;
use futures_util::stream;
use sqlx::Row;
use stream_core::{
    AppConfig, BoxAsyncRead, ByteStream, CancellationRegistry, ConcatChunksRequest, CoreError,
    CoreResult, DefaultStorageResolver, EncodedTrack, JobQueue, MetadataStore, NoopMetricsRecorder,
    NoopWebhookNotifier, ObjectMeta, PackagerMode, ProgressSink, SplitChunksArtifacts,
    SplitChunksRequest, StorageBackend, StorageKeys, StorageResolver, TranscodeArtifacts,
    TranscodeEngine, TranscodeRequest, UploadHandle, UploadSession, VideoAsset, VideoStatus,
};
use stream_media::{AutoPackager, FfmpegTranscoder, FfprobeInspector};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_worker::{OrchestratorDeps, PipelineOrchestrator, WorkerConfig};
use tempfile::TempDir;
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct InMemoryStorage {
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
}

impl InMemoryStorage {
    fn seed(&self, key: &str, data: Vec<u8>) {
        self.objects.lock().unwrap().insert(key.to_string(), data);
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

    fn get(&self, key: &str) -> Option<Vec<u8>> {
        self.objects.lock().unwrap().get(key).cloned()
    }
}

#[async_trait]
impl StorageBackend for InMemoryStorage {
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
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
        let data = self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .ok_or_else(|| CoreError::NotFound(format!("object '{key}'")))?;
        let slice = match range {
            Some(r) => {
                let start = (*r.start() as usize).min(data.len());
                let end = (*r.end() as usize).min(data.len().saturating_sub(1));
                if start > end || data.is_empty() {
                    Vec::new()
                } else {
                    data[start..=end].to_vec()
                }
            }
            None => data,
        };
        Ok(Box::pin(stream::once(
            async move { Ok(Bytes::from(slice)) },
        )))
    }

    async fn stat(&self, key: &str) -> CoreResult<ObjectMeta> {
        let data = self
            .objects
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .ok_or_else(|| CoreError::NotFound(format!("object '{key}'")))?;
        Ok(ObjectMeta {
            size: data.len() as u64,
            content_type: None,
            etag: Some("etag-mem".into()),
            last_modified: Some(Utc::now()),
        })
    }

    async fn delete_prefix(&self, prefix: &str) -> CoreResult<()> {
        let mut guard = self.objects.lock().unwrap();
        let to_remove: Vec<String> = guard
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect();
        for k in to_remove {
            guard.remove(&k);
        }
        Ok(())
    }

    async fn init_upload(&self, id: &str, target_key: &str) -> CoreResult<UploadHandle> {
        Ok(UploadHandle {
            upload_id: id.to_string(),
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
        let mut guard = self.objects.lock().unwrap();
        let data = guard
            .get(src_key)
            .cloned()
            .ok_or_else(|| CoreError::NotFound(src_key.to_string()))?;
        guard.insert(dst_key.to_string(), data);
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

/// Wraps [`FfmpegTranscoder`] to inject a single simulated crash on chunk #1's first attempt
/// and record every chunk execution for assertions.
struct CrashOnceChunkTranscoder {
    inner: FfmpegTranscoder,
    chunk1_crashed_once: AtomicBool,
    chunk_calls: Mutex<Vec<String>>,
    split_calls: AtomicUsize,
    concat_calls: AtomicUsize,
}

impl CrashOnceChunkTranscoder {
    fn new() -> Self {
        Self {
            inner: FfmpegTranscoder::new(),
            chunk1_crashed_once: AtomicBool::new(false),
            chunk_calls: Mutex::new(Vec::new()),
            split_calls: AtomicUsize::new(0),
            concat_calls: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl TranscodeEngine for CrashOnceChunkTranscoder {
    async fn transcode(
        &self,
        req: TranscodeRequest,
        progress: ProgressSink,
        cancel: CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        self.inner.transcode(req, progress, cancel).await
    }

    async fn split_source_chunks(
        &self,
        req: SplitChunksRequest,
        cancel: CancellationToken,
    ) -> CoreResult<SplitChunksArtifacts> {
        self.split_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.split_source_chunks(req, cancel).await
    }

    async fn transcode_chunk_video(
        &self,
        req: TranscodeRequest,
        progress: ProgressSink,
        cancel: CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        let name = req
            .input_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("unknown")
            .to_string();
        self.chunk_calls.lock().unwrap().push(name.clone());
        if name.contains("chunk_0001") && !self.chunk1_crashed_once.swap(true, Ordering::SeqCst) {
            return Err(CoreError::Media(
                "simulated worker crash during chunk_0001 transcode".into(),
            ));
        }
        self.inner
            .transcode_chunk_video(req, progress, cancel)
            .await
    }

    async fn concat_chunk_rungs(
        &self,
        req: ConcatChunksRequest,
        cancel: CancellationToken,
    ) -> CoreResult<Vec<EncodedTrack>> {
        self.concat_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.concat_chunk_rungs(req, cancel).await
    }
}

fn generate_synthetic_multi_gop_mp4(dest: &Path, duration_secs: u32) {
    let status = Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-y",
            "-f",
            "lavfi",
            "-i",
            &format!("testsrc=duration={duration_secs}:size=320x240:rate=24"),
            "-f",
            "lavfi",
            "-i",
            &format!("sine=frequency=440:duration={duration_secs}"),
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-g",
            "24",
            "-keyint_min",
            "24",
            "-sc_threshold",
            "0",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-b:a",
            "96k",
            "-movflags",
            "+faststart",
        ])
        .arg(dest)
        .status()
        .expect("ffmpeg must be installed to run distributed_chunk_e2e_tests");
    assert!(status.success(), "ffmpeg synthetic video generation failed");
}

async fn seed_video_and_job(
    meta: &SqliteMetadataStore,
    queue: &SqliteJobQueue,
    storage: &InMemoryStorage,
    video_id: &str,
    mp4_bytes: Vec<u8>,
) -> String {
    let now = Utc::now();
    let source_key = StorageKeys::raw_source(video_id, "mp4").unwrap();
    storage.seed(&source_key, mp4_bytes.clone());

    let mut asset = VideoAsset::new_vod(
        video_id,
        Some("DistTest".into()),
        Some("src.mp4".into()),
        None,
    );
    asset.source_key = Some(source_key.clone());
    let upload = UploadSession {
        id: format!("up_{video_id}"),
        video_id: video_id.to_string(),
        target_key: source_key,
        storage_upload_id: None,
        total_bytes: mp4_bytes.len() as u64,
        received_bytes: mp4_bytes.len() as u64,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    meta.create_video(&asset, &upload).await.unwrap();
    meta.transition_video_status(video_id, VideoStatus::Queued, None, None)
        .await
        .unwrap();
    queue.enqueue(video_id, 3).await.unwrap()
}

#[allow(clippy::too_many_arguments)]
fn build_orchestrator(
    dir: &TempDir,
    worker_id: &str,
    meta: Arc<SqliteMetadataStore>,
    queue: Arc<SqliteJobQueue>,
    storage: Arc<InMemoryStorage>,
    transcoder: Arc<dyn TranscodeEngine>,
    distributed_chunking: bool,
    distributed_split_min_secs: u64,
) -> PipelineOrchestrator {
    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = dir
        .path()
        .join(format!("staging_{worker_id}"))
        .to_string_lossy()
        .into_owned();
    std::fs::create_dir_all(&cfg.transcoder.raw_staging_dir).unwrap();
    cfg.transcoder.min_free_staging_bytes = 0;
    cfg.transcoder.max_concurrent_jobs = 1;
    cfg.transcoder.profiles = vec!["360p".into()];
    cfg.transcoder.packager = PackagerMode::Ffmpeg;
    cfg.transcoder.segment_duration_secs = 2;
    cfg.transcoder.keyframe_interval_secs = 2;
    cfg.transcoder.chunk_segment_secs = 2;
    cfg.transcoder.distributed_chunking = distributed_chunking;
    cfg.transcoder.distributed_split_min_secs = distributed_split_min_secs;
    cfg.transcoder.encryption_mode = "none".into();

    let storage_dyn: Arc<dyn StorageBackend> = storage;
    let resolver: Arc<dyn StorageResolver> = Arc::new(DefaultStorageResolver::new(
        Arc::clone(&storage_dyn),
        "local",
    ));

    let deps = OrchestratorDeps {
        storage: storage_dyn,
        storage_resolver: resolver,
        metadata: meta,
        queue,
        inspector: Arc::new(FfprobeInspector::new()),
        transcoder,
        packager: Arc::new(AutoPackager::with_shaka_available(false)),
        webhook: Arc::new(NoopWebhookNotifier),
        cancellation: Arc::new(CancellationRegistry::new()),
        metrics: Arc::new(NoopMetricsRecorder),
    };

    PipelineOrchestrator::with_worker_config(
        deps,
        cfg,
        WorkerConfig {
            worker_id: worker_id.to_string(),
            lease_secs: 30,
            heartbeat_interval: Some(Duration::from_secs(5)),
            poll_interval: Duration::from_millis(25),
            retry_after_secs: 0,
            progress_step_pct: 5,
            shutdown_drain_timeout: Some(Duration::from_secs(5)),
        },
    )
}

#[tokio::test]
async fn distributed_chunk_direct_sql_e2e_two_workers_with_retry_and_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let src_mp4 = dir.path().join("synthetic_6s.mp4");
    generate_synthetic_multi_gop_mp4(&src_mp4, 6);
    let mp4_bytes = std::fs::read(&src_mp4).unwrap();

    let db_url = format!("sqlite://{}?mode=rwc", dir.path().join("dist.db").display());
    let meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
    let storage = Arc::new(InMemoryStorage::default());
    let transcoder = Arc::new(CrashOnceChunkTranscoder::new());

    let root_job_id = seed_video_and_job(&meta, &queue, &storage, "vid_dist_1", mp4_bytes).await;

    let orch_a = build_orchestrator(
        &dir,
        "worker-a",
        Arc::clone(&meta),
        Arc::clone(&queue),
        Arc::clone(&storage),
        Arc::clone(&transcoder) as Arc<dyn TranscodeEngine>,
        true,
        4,
    );
    let orch_b = build_orchestrator(
        &dir,
        "worker-b",
        Arc::clone(&meta),
        Arc::clone(&queue),
        Arc::clone(&storage),
        Arc::clone(&transcoder) as Arc<dyn TranscodeEngine>,
        true,
        4,
    );

    // Phase 1: Worker A claims and executes the initial job -> splits and fans out N chunk jobs
    let first_claimed = orch_a.execute_next_job("worker-a").await.unwrap();
    assert_eq!(first_claimed.as_deref(), Some(root_job_id.as_str()));

    let video_after_split = meta.get_video("vid_dist_1").await.unwrap();
    assert_eq!(
        video_after_split.status,
        VideoStatus::Processing,
        "video must stay in processing after split fan-out"
    );

    let tmp_prefix = StorageKeys::chunk_tmp_prefix("vid_dist_1").unwrap();
    let tmp_keys = storage.keys_with_prefix(&tmp_prefix);
    assert!(
        tmp_keys.iter().any(|k| k.ends_with("chunk_0000.mkv"))
            && tmp_keys.iter().any(|k| k.ends_with("chunk_0001.mkv"))
            && tmp_keys.iter().any(|k| k.ends_with("chunk_0002.mkv")),
        "expected 3 chunk sources in tmp_chunks, got {tmp_keys:?}"
    );
    assert!(
        tmp_keys.iter().any(|k| k.ends_with("audio.m4a")),
        "expected audio.m4a in tmp_chunks, got {tmp_keys:?}"
    );

    let chunk_job_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM jobs WHERE parent_job_id = ?1 AND job_kind = 'chunk' AND status = 'pending'",
    )
    .bind(&root_job_id)
    .fetch_one(meta.pool())
    .await
    .unwrap();
    assert!(
        chunk_job_count >= 2,
        "expected >= 2 chunk sub-jobs, got {chunk_job_count}"
    );

    // Phase 2 & 3: Run Worker A and Worker B concurrently until video becomes Ready
    let shutdown = CancellationToken::new();
    let loop_a = tokio::spawn({
        let o = orch_a.clone();
        let s = shutdown.clone();
        async move { o.run_worker_loop("worker-a".into(), s).await }
    });
    let loop_b = tokio::spawn({
        let o = orch_b.clone();
        let s = shutdown.clone();
        async move { o.run_worker_loop("worker-b".into(), s).await }
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let v = meta.get_video("vid_dist_1").await.unwrap();
        if v.status == VideoStatus::Ready {
            break;
        }
        assert_ne!(
            v.status,
            VideoStatus::Failed,
            "video unexpectedly failed: {:?}",
            v.error_message
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for distributed transcode to reach Ready (status={:?}, stage={:?})",
            v.status,
            v.stage_detail
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    shutdown.cancel();
    let _ = tokio::join!(loop_a, loop_b);

    // Verify DAG job records: 1 split + N chunks + exactly 1 stitch, all completed!
    let rows = sqlx::query(
        "SELECT job_kind, status, attempts, chunk_index FROM jobs WHERE video_id = 'vid_dist_1' ORDER BY created_at ASC",
    )
    .fetch_all(meta.pool())
    .await
    .unwrap();

    let mut split_cnt = 0;
    let mut chunk_cnt = 0;
    let mut stitch_cnt = 0;
    for r in &rows {
        let kind: String = r.try_get("job_kind").unwrap();
        let status: String = r.try_get("status").unwrap();
        assert_eq!(status, "completed", "job kind '{kind}' not completed");
        match kind.as_str() {
            "split" => split_cnt += 1,
            "chunk" => chunk_cnt += 1,
            "stitch" => stitch_cnt += 1,
            other => panic!("unexpected job_kind '{other}'"),
        }
    }
    assert_eq!(split_cnt, 1);
    assert_eq!(chunk_cnt, chunk_job_count);
    assert_eq!(stitch_cnt, 1, "stitch MUST execute exactly once");

    // Verify ONLY chunk_0001 retried (chunks 0 and 2 ran once; chunk 1 ran twice)
    let calls = transcoder.chunk_calls.lock().unwrap().clone();
    let c0 = calls.iter().filter(|n| n.contains("chunk_0000")).count();
    let c1 = calls.iter().filter(|n| n.contains("chunk_0001")).count();
    let c2 = calls.iter().filter(|n| n.contains("chunk_0002")).count();
    assert_eq!(c0, 1, "chunk_0000 should run once: {calls:?}");
    assert_eq!(
        c1, 2,
        "chunk_0001 should run twice (crash + retry): {calls:?}"
    );
    assert_eq!(c2, 1, "chunk_0002 should run once: {calls:?}");
    assert_eq!(transcoder.split_calls.load(Ordering::SeqCst), 1);
    assert_eq!(transcoder.concat_calls.load(Ordering::SeqCst), 1);

    // Verify final CMAF artifacts and poster exist, and tmp_chunks/ was completely cleaned up!
    assert!(storage
        .get(&StorageKeys::cmaf_master_hls("vid_dist_1").unwrap())
        .is_some());
    assert!(storage
        .get(&StorageKeys::poster_thumbnail("vid_dist_1").unwrap())
        .is_some());
    assert!(
        storage.keys_with_prefix(&tmp_prefix).is_empty(),
        "tmp_chunks/ must be cleaned after stitch completion"
    );
}

#[tokio::test]
async fn distributed_chunk_falls_back_to_single_node_when_below_threshold_or_disabled() {
    let dir = tempfile::tempdir().unwrap();
    let src_mp4 = dir.path().join("synthetic_3s.mp4");
    generate_synthetic_multi_gop_mp4(&src_mp4, 3);
    let mp4_bytes = std::fs::read(&src_mp4).unwrap();

    let db_url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("fallback.db").display()
    );
    let meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
    let storage = Arc::new(InMemoryStorage::default());
    let transcoder = Arc::new(CrashOnceChunkTranscoder::new());

    // Duration 3s < distributed_split_min_secs 300 -> fast path full job!
    let job_id = seed_video_and_job(&meta, &queue, &storage, "vid_short", mp4_bytes).await;
    let orch = build_orchestrator(
        &dir,
        "worker-single",
        Arc::clone(&meta),
        Arc::clone(&queue),
        Arc::clone(&storage),
        Arc::clone(&transcoder) as Arc<dyn TranscodeEngine>,
        true,
        300,
    );

    let claimed = orch.execute_next_job("worker-single").await.unwrap();
    assert_eq!(claimed.as_deref(), Some(job_id.as_str()));
    assert_eq!(
        meta.get_video("vid_short").await.unwrap().status,
        VideoStatus::Ready
    );
    assert_eq!(transcoder.split_calls.load(Ordering::SeqCst), 0);
    assert_eq!(transcoder.concat_calls.load(Ordering::SeqCst), 0);
    assert!(transcoder.chunk_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn distributed_chunk_concurrent_cas_fan_in_race_creates_exactly_one_stitch_job() {
    let dir = tempfile::tempdir().unwrap();
    let db_url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("cas_race.db").display()
    );
    let meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
    let storage = Arc::new(InMemoryStorage::default());

    let root_job_id = seed_video_and_job(
        &meta,
        &queue,
        &storage,
        "vid_cas_race",
        b"raw-video".to_vec(),
    )
    .await;
    let claimed_root = queue
        .claim_job_by_id(&root_job_id, "split-w", 30)
        .await
        .unwrap()
        .unwrap();
    meta.transition_video_status("vid_cas_race", VideoStatus::Processing, Some(10), None)
        .await
        .unwrap();

    let total_chunks = 8u32;
    let chunks: Vec<stream_core::ChunkFanoutItem> = (0..total_chunks)
        .map(|idx| {
            let src_key =
                StorageKeys::chunk_intermediate("vid_cas_race", &format!("chunk_{idx:04}.mkv"))
                    .unwrap();
            let child_meta = stream_core::DistributedChunkMeta {
                chunk_index: Some(idx),
                total_chunks: Some(total_chunks),
                chunk_source_key: Some(src_key.clone()),
                ..Default::default()
            };
            stream_core::ChunkFanoutItem {
                chunk_index: idx,
                chunk_source_key: src_key,
                chunk_meta_json: serde_json::to_string(&child_meta).unwrap(),
            }
        })
        .collect();

    let parent_meta = stream_core::DistributedChunkMeta {
        total_chunks: Some(total_chunks),
        duration_secs: Some(120.0),
        include_audio: true,
        ..Default::default()
    };
    let created = queue
        .enqueue_chunk_fanout(
            &claimed_root.id,
            "split-w",
            claimed_root.attempts,
            Some(&serde_json::to_string(&parent_meta).unwrap()),
            &chunks,
        )
        .await
        .unwrap();
    assert_eq!(created.len(), total_chunks as usize);

    // Claim all 8 chunks first, then race try_complete_chunk_and_enqueue_stitch concurrently!
    let mut claimed_chunks = Vec::with_capacity(created.len());
    for (i, child) in created.iter().enumerate() {
        let worker_name = format!("chunk-w-{i}");
        let leased = queue
            .claim_job_by_id(&child.id, &worker_name, 30)
            .await
            .unwrap()
            .unwrap();
        claimed_chunks.push((leased, worker_name));
    }

    let barrier = Arc::new(tokio::sync::Barrier::new(claimed_chunks.len()));
    let mut join_set = tokio::task::JoinSet::new();
    for (leased, worker_name) in claimed_chunks {
        let q = Arc::clone(&queue);
        let b = Arc::clone(&barrier);
        let c_idx = leased.chunk_index.unwrap();
        let meta_json = serde_json::to_string(&stream_core::DistributedChunkMeta {
            chunk_index: Some(c_idx),
            chunk_output_keys: vec![stream_core::ChunkOutputTrack {
                profile_name: "360p".into(),
                object_key: StorageKeys::chunk_intermediate(
                    "vid_cas_race",
                    &format!("out_{c_idx:04}/video_360p.mp4"),
                )
                .unwrap(),
                width: 640,
                height: 360,
                bitrate_kbps: 800,
                fps: Some(24),
                fps_rational: None,
            }],
            ..Default::default()
        })
        .unwrap();
        join_set.spawn(async move {
            b.wait().await;
            q.try_complete_chunk_and_enqueue_stitch(
                &leased.id,
                &worker_name,
                leased.attempts,
                &meta_json,
            )
            .await
        });
    }

    let mut stitch_jobs = Vec::new();
    while let Some(res) = join_set.join_next().await {
        if let Some(sj) = res.unwrap().unwrap() {
            stitch_jobs.push(sj);
        }
    }

    assert_eq!(
        stitch_jobs.len(),
        1,
        "concurrent fan-in race must enqueue stitch exactly once"
    );
    let db_stitch_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM jobs WHERE parent_job_id = ?1 AND job_kind = 'stitch'",
    )
    .bind(&root_job_id)
    .fetch_one(meta.pool())
    .await
    .unwrap();
    assert_eq!(db_stitch_count, 1);

    let stitch_meta: stream_core::DistributedChunkMeta =
        serde_json::from_str(stitch_jobs[0].chunk_meta_json.as_deref().unwrap()).unwrap();
    let indices: Vec<u32> = stitch_meta
        .completed_chunks
        .iter()
        .map(|c| c.chunk_index)
        .collect();
    assert_eq!(indices, (0..total_chunks).collect::<Vec<_>>());
}

#[tokio::test]
async fn distributed_chunk_tenant_quota_and_permanent_failure_cancels_siblings() {
    let dir = tempfile::tempdir().unwrap();
    let db_url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("quota.db").display()
    );
    let meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(meta.pool().clone()));

    meta.upsert_tenant_quota(&stream_core::TenantQuotaPolicy {
        tenant_id: "tenant-dist".into(),
        max_storage_bytes: None,
        max_concurrent_uploads: None,
        max_active_jobs: Some(1),
        max_video_duration_secs: None,
        max_source_pixels: None,
        updated_at: Utc::now(),
    })
    .await
    .unwrap();

    let now = Utc::now();
    for vid in ["vid_q_1", "vid_q_2"] {
        let mut asset = VideoAsset::new_vod(vid, Some(vid.into()), Some("s.mp4".into()), None);
        asset.tenant_id = Some("tenant-dist".into());
        asset.source_key = Some(StorageKeys::raw_source(vid, "mp4").unwrap());
        let upload = UploadSession {
            id: format!("up_{vid}"),
            video_id: vid.into(),
            target_key: asset.source_key.clone().unwrap(),
            storage_upload_id: None,
            total_bytes: 100,
            received_bytes: 100,
            completed: true,
            created_at: now,
            updated_at: now,
        };
        meta.create_video(&asset, &upload).await.unwrap();
    }

    let root_job_id = queue
        .enqueue_admitted_job("vid_q_1", 3)
        .await
        .unwrap()
        .unwrap();
    let claimed_root = queue
        .claim_job_by_id(&root_job_id, "w1", 30)
        .await
        .unwrap()
        .unwrap();
    meta.transition_video_status("vid_q_1", VideoStatus::Processing, Some(10), None)
        .await
        .unwrap();

    let chunks: Vec<stream_core::ChunkFanoutItem> = (0..3u32)
        .map(|idx| stream_core::ChunkFanoutItem {
            chunk_index: idx,
            chunk_source_key: StorageKeys::chunk_intermediate(
                "vid_q_1",
                &format!("chunk_{idx:04}.mkv"),
            )
            .unwrap(),
            chunk_meta_json: "{}".into(),
        })
        .collect();
    let created = queue
        .enqueue_chunk_fanout(&claimed_root.id, "w1", claimed_root.attempts, None, &chunks)
        .await
        .unwrap();
    assert_eq!(created.len(), 3);

    // 3 pending chunk sub-jobs for 1 video MUST count as 1 active job against tenant_quotas!
    let usage = meta.get_tenant_usage("tenant-dist").await.unwrap();
    assert_eq!(usage.active_jobs, 1);

    // A second video for the same tenant is still blocked by max_active_jobs = 1.
    let second_err = queue.enqueue_admitted_job("vid_q_2", 3).await.unwrap_err();
    assert!(matches!(second_err, CoreError::QuotaExceeded(_)));

    // Permanent failure of chunk #0 cancels pending sibling chunks #1 and #2.
    let c0 = queue
        .claim_job_by_id(&created[0].id, "w-c0", 30)
        .await
        .unwrap()
        .unwrap();
    queue
        .fail_with_options(&c0.id, "w-c0", "corrupt GOP", 0, false)
        .await
        .unwrap();

    let sib_statuses: Vec<String> = sqlx::query_scalar(
        "SELECT status FROM jobs WHERE parent_job_id = ?1 AND job_kind = 'chunk' ORDER BY chunk_index ASC",
    )
    .bind(&root_job_id)
    .fetch_all(meta.pool())
    .await
    .unwrap();
    assert_eq!(sib_statuses, vec!["dead", "cancelled", "cancelled"]);
}

#[tokio::test]
async fn distributed_chunk_rejects_duplicate_chunk_index_and_uses_authoritative_db_index_on_fanin()
{
    let dir = tempfile::tempdir().unwrap();
    let db_url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("dup_idx.db").display()
    );
    let meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
    let storage = Arc::new(InMemoryStorage::default());

    let root_job_id =
        seed_video_and_job(&meta, &queue, &storage, "vid_dup_idx", b"raw".to_vec()).await;
    let claimed_root = queue
        .claim_job_by_id(&root_job_id, "split-w", 30)
        .await
        .unwrap()
        .unwrap();
    meta.transition_video_status("vid_dup_idx", VideoStatus::Processing, Some(10), None)
        .await
        .unwrap();

    // Duplicate chunk_index in enqueue_chunk_fanout MUST fail with Validation before inserting any child jobs
    let dup_chunks = vec![
        stream_core::ChunkFanoutItem {
            chunk_index: 0,
            chunk_source_key: StorageKeys::chunk_intermediate("vid_dup_idx", "chunk_0000.mkv")
                .unwrap(),
            chunk_meta_json: "{}".into(),
        },
        stream_core::ChunkFanoutItem {
            chunk_index: 0,
            chunk_source_key: StorageKeys::chunk_intermediate("vid_dup_idx", "chunk_0001.mkv")
                .unwrap(),
            chunk_meta_json: "{}".into(),
        },
    ];
    let dup_err = queue
        .enqueue_chunk_fanout(
            &claimed_root.id,
            "split-w",
            claimed_root.attempts,
            None,
            &dup_chunks,
        )
        .await
        .unwrap_err();
    assert!(matches!(dup_err, CoreError::Validation(_)));

    // Valid fanout of chunks 0 and 1 succeeds
    let valid_chunks = vec![
        stream_core::ChunkFanoutItem {
            chunk_index: 0,
            chunk_source_key: StorageKeys::chunk_intermediate("vid_dup_idx", "chunk_0000.mkv")
                .unwrap(),
            chunk_meta_json: "{}".into(),
        },
        stream_core::ChunkFanoutItem {
            chunk_index: 1,
            chunk_source_key: StorageKeys::chunk_intermediate("vid_dup_idx", "chunk_0001.mkv")
                .unwrap(),
            chunk_meta_json: "{}".into(),
        },
    ];
    let created = queue
        .enqueue_chunk_fanout(
            &claimed_root.id,
            "split-w",
            claimed_root.attempts,
            None,
            &valid_chunks,
        )
        .await
        .unwrap();
    assert_eq!(created.len(), 2);

    // Partial unique index idx_jobs_unique_chunk_index_per_parent blocks duplicate chunk_index in SQL
    let now_ts = Utc::now().to_rfc3339();
    let idx_violation = sqlx::query(
        "INSERT INTO jobs (id, video_id, source_key, status, attempts, max_attempts, next_run_at, parent_job_id, job_kind, chunk_index, created_at, updated_at)
         VALUES ('dup_sql', 'vid_dup_idx', 'videos/vid_dup_idx/tmp_chunks/chunk_0000.mkv', 'pending', 0, 3, ?1, ?2, 'chunk', 0, ?1, ?1)",
    )
    .bind(&now_ts)
    .bind(&root_job_id)
    .execute(meta.pool())
    .await;
    assert!(
        idx_violation.is_err(),
        "partial unique index must reject duplicate (parent_job_id, chunk_index)"
    );

    // Even if chunk_meta_json contains a mismatched chunk_index, stitch assembly uses authoritative DB jobs.chunk_index
    let c0 = queue
        .claim_job_by_id(&created[0].id, "w0", 30)
        .await
        .unwrap()
        .unwrap();
    let c1 = queue
        .claim_job_by_id(&created[1].id, "w1", 30)
        .await
        .unwrap()
        .unwrap();

    let forged_meta_0 = serde_json::to_string(&stream_core::DistributedChunkMeta {
        chunk_index: Some(99),
        chunk_output_keys: vec![stream_core::ChunkOutputTrack {
            profile_name: "360p".into(),
            object_key: StorageKeys::chunk_intermediate("vid_dup_idx", "out_0000/video_360p.mp4")
                .unwrap(),
            width: 640,
            height: 360,
            bitrate_kbps: 800,
            fps: Some(24),
            fps_rational: None,
        }],
        ..Default::default()
    })
    .unwrap();
    assert!(queue
        .try_complete_chunk_and_enqueue_stitch(&c0.id, "w0", c0.attempts, &forged_meta_0)
        .await
        .unwrap()
        .is_none());

    let forged_meta_1 = serde_json::to_string(&stream_core::DistributedChunkMeta {
        chunk_index: Some(42),
        chunk_output_keys: vec![stream_core::ChunkOutputTrack {
            profile_name: "360p".into(),
            object_key: StorageKeys::chunk_intermediate("vid_dup_idx", "out_0001/video_360p.mp4")
                .unwrap(),
            width: 640,
            height: 360,
            bitrate_kbps: 800,
            fps: Some(24),
            fps_rational: None,
        }],
        ..Default::default()
    })
    .unwrap();
    let stitch_job = queue
        .try_complete_chunk_and_enqueue_stitch(&c1.id, "w1", c1.attempts, &forged_meta_1)
        .await
        .unwrap()
        .expect("second chunk completion must enqueue stitch");
    let stitch_meta: stream_core::DistributedChunkMeta =
        serde_json::from_str(stitch_job.chunk_meta_json.as_deref().unwrap()).unwrap();
    let indices: Vec<u32> = stitch_meta
        .completed_chunks
        .iter()
        .map(|c| c.chunk_index)
        .collect();
    assert_eq!(
        indices,
        vec![0, 1],
        "stitch must use authoritative DB chunk_index"
    );
}

#[tokio::test]
async fn distributed_chunk_honors_split_target_fps_geometry_and_rejects_traversal_profile_names() {
    struct CapturingChunkTranscoder {
        captured_reqs: Mutex<Vec<TranscodeRequest>>,
    }

    #[async_trait]
    impl TranscodeEngine for CapturingChunkTranscoder {
        async fn transcode(
            &self,
            _req: TranscodeRequest,
            _progress: ProgressSink,
            _cancel: CancellationToken,
        ) -> CoreResult<TranscodeArtifacts> {
            unreachable!()
        }

        async fn transcode_chunk_video(
            &self,
            req: TranscodeRequest,
            progress: ProgressSink,
            _cancel: CancellationToken,
        ) -> CoreResult<TranscodeArtifacts> {
            tokio::fs::create_dir_all(&req.output_dir).await.unwrap();
            let out = req.output_dir.join("video_720p.mp4");
            tokio::fs::write(&out, b"encoded").await.unwrap();
            self.captured_reqs.lock().unwrap().push(req);
            progress(100);
            Ok(TranscodeArtifacts {
                tracks: vec![EncodedTrack {
                    profile_name: "720p".into(),
                    codec: stream_core::Codec::H264,
                    audio_codec: None,
                    width: 1280,
                    height: 720,
                    fps: Some(30.0),
                    bitrate_kbps: 2800,
                    audio_kbps: None,
                    file_path: out,
                    size_bytes: Some(7),
                }],
                poster_path: None,
                storyboard_sprite_path: None,
                storyboard_vtt_path: None,
            })
        }
    }

    struct VfrChunkInspector;
    #[async_trait]
    impl stream_core::MediaInspector for VfrChunkInspector {
        async fn probe(&self, _input_path: &Path) -> CoreResult<stream_core::MediaProbe> {
            // Simulate a VFR/short-tail chunk reporting different FPS & dimensions than the split plan!
            Ok(stream_core::MediaProbe {
                duration_secs: 1.5,
                width: 640,
                height: 480,
                display_width: 640,
                display_height: 480,
                rotation_deg: 0,
                fps: 24.0,
                video_codec: "h264".into(),
                audio_codec: None,
                has_audio: false,
                pix_fmt: Some("yuv420p".into()),
            })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db_url = format!("sqlite://{}?mode=rwc", dir.path().join("geom.db").display());
    let meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
    let storage = Arc::new(InMemoryStorage::default());

    let root_job_id =
        seed_video_and_job(&meta, &queue, &storage, "vid_geom", b"raw".to_vec()).await;
    let claimed_root = queue
        .claim_job_by_id(&root_job_id, "split-w", 30)
        .await
        .unwrap()
        .unwrap();
    meta.transition_video_status("vid_geom", VideoStatus::Processing, Some(10), None)
        .await
        .unwrap();

    let chunk_key = StorageKeys::chunk_intermediate("vid_geom", "chunk_0000.mkv").unwrap();
    storage.seed(&chunk_key, b"chunk-bytes".to_vec());

    let child_meta = stream_core::DistributedChunkMeta {
        chunk_index: Some(0),
        total_chunks: Some(1),
        chunk_source_key: Some(chunk_key.clone()),
        source_width: Some(1280),
        source_height: Some(720),
        target_fps: Some(30),
        target_fps_rational: Some((30000, 1001)),
        profiles: stream_core::built_in_profiles()
            .into_iter()
            .filter(|p| p.name == "720p")
            .collect(),
        ..Default::default()
    };
    let created = queue
        .enqueue_chunk_fanout(
            &claimed_root.id,
            "split-w",
            claimed_root.attempts,
            None,
            &[stream_core::ChunkFanoutItem {
                chunk_index: 0,
                chunk_source_key: chunk_key,
                chunk_meta_json: serde_json::to_string(&child_meta).unwrap(),
            }],
        )
        .await
        .unwrap();

    let capturer = Arc::new(CapturingChunkTranscoder {
        captured_reqs: Mutex::new(Vec::new()),
    });
    let mut cfg = AppConfig::default();
    cfg.transcoder.raw_staging_dir = dir.path().join("staging").to_string_lossy().into_owned();
    std::fs::create_dir_all(&cfg.transcoder.raw_staging_dir).unwrap();
    cfg.transcoder.min_free_staging_bytes = 0;
    cfg.transcoder.encryption_mode = "none".into();

    let storage_dyn: Arc<dyn StorageBackend> = storage;
    let resolver: Arc<dyn StorageResolver> = Arc::new(DefaultStorageResolver::new(
        Arc::clone(&storage_dyn),
        "local",
    ));
    let deps = OrchestratorDeps {
        storage: storage_dyn,
        storage_resolver: resolver,
        metadata: Arc::clone(&meta) as Arc<dyn MetadataStore>,
        queue: Arc::clone(&queue) as Arc<dyn JobQueue>,
        inspector: Arc::new(VfrChunkInspector),
        transcoder: Arc::clone(&capturer) as Arc<dyn TranscodeEngine>,
        packager: Arc::new(AutoPackager::with_shaka_available(false)),
        webhook: Arc::new(NoopWebhookNotifier),
        cancellation: Arc::new(CancellationRegistry::new()),
        metrics: Arc::new(NoopMetricsRecorder),
    };
    let orch = PipelineOrchestrator::with_worker_config(
        deps,
        cfg,
        WorkerConfig {
            worker_id: "chunk-geom-w".into(),
            lease_secs: 30,
            heartbeat_interval: None,
            poll_interval: Duration::from_millis(25),
            retry_after_secs: 0,
            progress_step_pct: 5,
            shutdown_drain_timeout: None,
        },
    );

    let claimed = orch.execute_next_job("chunk-geom-w").await.unwrap();
    assert_eq!(claimed.as_deref(), Some(created[0].id.as_str()));

    let reqs = capturer.captured_reqs.lock().unwrap().clone();
    assert_eq!(reqs.len(), 1);
    let expected_ntsc_fps = 30000.0 / 1001.0;
    assert!(
        (reqs[0].probe.fps - expected_ntsc_fps).abs() < 1e-6,
        "chunk must preserve exact rational target_fps ({expected_ntsc_fps}), got {}",
        reqs[0].probe.fps
    );
    assert_eq!(
        reqs[0].max_fps,
        Some(30),
        "chunk max_fps must lock to split target_fps"
    );
    assert_eq!(
        reqs[0].probe.display_width, 1280,
        "chunk must preserve split display_width"
    );
    assert_eq!(
        reqs[0].probe.display_height, 720,
        "chunk must preserve split display_height"
    );

    // Verify FfmpegTranscoder::concat_chunk_rungs rejects path-traversal profile_name before touching disk
    let ffmpeg = FfmpegTranscoder::new();
    for bad_profile in ["../escape", "sub/dir", "", ".."] {
        let err = ffmpeg
            .concat_chunk_rungs(
                ConcatChunksRequest {
                    video_id: "vid_geom".into(),
                    chunks_root_dir: dir.path().to_path_buf(),
                    output_dir: dir.path().join("concat_out"),
                    include_audio: false,
                    rungs: vec![stream_core::ConcatRungSpec {
                        profile_name: bad_profile.into(),
                        codec: stream_core::Codec::H264,
                        width: 640,
                        height: 360,
                        bitrate_kbps: 800,
                        audio_kbps: None,
                        fps: Some(30),
                        fps_rational: None,
                        chunk_rel_paths: vec![std::path::PathBuf::from("out_0000/video_360p.mp4")],
                    }],
                },
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, CoreError::Validation(_)),
            "expected Validation for bad profile_name '{bad_profile}', got {err:?}"
        );
    }
}
