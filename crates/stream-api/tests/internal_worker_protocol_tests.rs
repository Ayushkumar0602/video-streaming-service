use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use stream_api::{
    build_admin_router, build_auth_policy, build_control_plane_router, AppState,
    BoundedManifestCache, BoundedReadyStatusCache, IdempotencyLockPool, PrometheusMetricsRecorder,
    TokenBucketRateLimiter,
};
use stream_core::{
    mint_job_token, AppConfig, AudioCodec, CancellationRegistry, Codec, CoreResult, EncodedTrack,
    ExecutionLogFilter, InProcessControlBus, JobQueue, MediaCapabilities, MediaInspector,
    MediaProbe, MetadataStore, NoopDiagnosticsLogStore, NoopEdgeUrlSigner, NoopJobDispatcher,
    PackageArtifacts, PackageRequest, Packager, ProgressSink, Rendition, SignedJobClaims,
    StorageBackend, StorageBackendKind, StorageKeys, StorageResolver, TranscodeArtifacts,
    TranscodeEngine, TranscodeRequest, UploadSession, VideoAsset, VideoStatus, WorkerCapabilities,
    WorkerCompletionReport, WorkerHeartbeatRequest, WorkerHeartbeatResponse, WorkerHeartbeatStatus,
    WorkerJobManifest, WorkerPresignedUploadTarget,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{ClusterStorageResolver, LocalAesGcmCipher, OpenDalStorage};
use stream_worker::{HttpWorkerControlClient, MediaPipelineRunner, MediaRunnerConfig};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const WORKER_SECRET: &str = "0123456789abcdef0123456789abcdef";

async fn setup_control_plane(
    dir: &TempDir,
    delete_raw_after_ready: bool,
    encryption_mode: &str,
) -> (
    AppState,
    Arc<SqliteMetadataStore>,
    Arc<dyn StorageBackend>,
    axum::Router,
) {
    let mut cfg = AppConfig::default();
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.storage.delete_raw_after_ready = delete_raw_after_ready;
    cfg.transcoder.raw_staging_dir = dir.path().join("staging").to_string_lossy().into_owned();
    cfg.transcoder.encryption_mode = encryption_mode.to_string();
    std::fs::create_dir_all(&cfg.transcoder.raw_staging_dir).unwrap();
    cfg.auth.jwt_hs256_secret = Some(WORKER_SECRET.to_string());
    cfg.webhooks.allow_private_urls = true;
    cfg.security.allow_unauthenticated_admin = true;

    let db_path = dir.path().join("cp.db");
    let metadata = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&format!(
            "sqlite://{}?mode=rwc",
            db_path.display()
        ))
        .await
        .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(metadata.pool().clone()));
    let storage: Arc<dyn StorageBackend> =
        Arc::new(OpenDalStorage::from_config(&cfg.storage).await.unwrap());
    let cipher = Arc::new(LocalAesGcmCipher::from_key_bytes("cp-test-key", [7u8; 32]));
    let control_bus = Arc::new(InProcessControlBus::default());
    let storage_resolver: Arc<dyn StorageResolver> = Arc::new(
        ClusterStorageResolver::new(
            StorageBackendKind::Local,
            Arc::clone(&storage),
            Arc::clone(&metadata) as Arc<dyn MetadataStore>,
            cipher,
            Some(control_bus.clone()),
            None,
            true,
            false,
        )
        .await
        .unwrap(),
    );

    let auth = build_auth_policy(&cfg.auth).unwrap();
    let state = AppState {
        config: cfg.clone(),
        storage: Arc::clone(&storage),
        storage_resolver,
        metadata: Arc::clone(&metadata) as Arc<dyn MetadataStore>,
        queue: queue as Arc<dyn JobQueue>,
        auth,
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus,
        runtime_policy: stream_api::RuntimePolicyCache::from_config(&cfg),
        dispatch_bridge: Arc::new(NoopJobDispatcher),
        capabilities: MediaCapabilities::default(),
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: None,
        metrics: Arc::new(PrometheusMetricsRecorder::new()),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let router = build_control_plane_router(state.clone(), None);
    (state, metadata, storage, router)
}

async fn seed_queued_job(
    state: &AppState,
    storage: &dyn StorageBackend,
    video_id: &str,
    webhook_url: Option<&str>,
    max_attempts: u32,
    raw_bytes: &[u8],
) -> String {
    let source_key = StorageKeys::raw_source(video_id, "mp4").unwrap();
    storage
        .put_bytes(&source_key, bytes::Bytes::copy_from_slice(raw_bytes))
        .await
        .unwrap();
    let now = Utc::now();
    let mut asset = VideoAsset::new_vod(
        video_id,
        Some("Protocol Test Video".into()),
        Some("clip.mp4".into()),
        webhook_url.map(ToOwned::to_owned),
    );
    asset.source_key = Some(source_key.clone());
    asset.created_at = now;
    asset.updated_at = now;
    let upload = UploadSession {
        id: format!("up_{video_id}"),
        video_id: video_id.to_string(),
        target_key: source_key,
        storage_upload_id: None,
        total_bytes: raw_bytes.len() as u64,
        received_bytes: raw_bytes.len() as u64,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    state.metadata.create_video(&asset, &upload).await.unwrap();
    state
        .metadata
        .transition_video_status(video_id, VideoStatus::Queued, Some(0), None)
        .await
        .unwrap();
    state.queue.enqueue(video_id, max_attempts).await.unwrap()
}

fn path_and_query(url: &str) -> String {
    if let Ok(parsed) = url.parse::<axum::http::Uri>() {
        parsed
            .path_and_query()
            .map(|pq| pq.as_str().to_string())
            .unwrap_or_else(|| url.to_string())
    } else {
        url.to_string()
    }
}

#[tokio::test]
async fn http_worker_protocol_full_lifecycle() {
    let dir = TempDir::new().unwrap();
    let (state, metadata, storage, app) = setup_control_plane(&dir, true, "aes128").await;
    let raw_payload = b"simulated-raw-mp4-bytes-0123456789";
    let job_id = seed_queued_job(
        &state,
        storage.as_ref(),
        "vid_proto_1",
        Some("https://hooks.example.test/vod"),
        3,
        raw_payload,
    )
    .await;

    // 1. Unauthenticated /claim -> 401
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "ext-w1".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Authenticated /claim -> 200 WorkerJobManifest with source_get_url + AES-128 + callbacks
    let claim_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "ext-w1".into(),
                        hostname: "gpu-node-1".into(),
                        worker_mode: "worker-http".into(),
                        executor_kind: "byo".into(),
                        accel: "cpu".into(),
                        max_concurrent_jobs: 2,
                        free_staging_bytes: 10_000_000,
                        total_staging_bytes: 20_000_000,
                        supports_ffmpeg: true,
                        supports_shaka: true,
                        encoder: "libx264".into(),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_res.status(), StatusCode::OK);
    let claim_bytes = claim_res.into_body().collect().await.unwrap().to_bytes();
    let manifest: WorkerJobManifest = serde_json::from_slice(&claim_bytes).unwrap();
    assert_eq!(manifest.job_id, job_id);
    assert_eq!(manifest.video_id, "vid_proto_1");
    assert!(!manifest.lease_token.is_empty());
    assert!(manifest.delete_raw_after_ready);
    assert!(manifest.encryption.is_some());
    assert!(manifest.callbacks.is_some());

    let job_token = manifest.lease_token.clone();
    let source_url = manifest.source_get_url.clone().expect("source_get_url");
    let src_uri = path_and_query(&source_url);

    // 3. Download source via source_get_url (fallback /source endpoint gated by job_token)
    let src_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(&src_uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(src_res.status(), StatusCode::OK);
    let downloaded = src_res.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(downloaded.as_ref(), raw_payload);

    // 4. Heartbeat updates lease and worker_heartbeats table
    let hb_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/heartbeat"))
                .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerHeartbeatRequest {
                        worker_id: "ext-w1".into(),
                        hostname: "gpu-node-1".into(),
                        worker_mode: "worker-http".into(),
                        executor_kind: "byo".into(),
                        accel: "cpu".into(),
                        active_jobs: 1,
                        max_concurrent_jobs: 2,
                        free_staging_bytes: 9_000_000,
                        total_staging_bytes: 20_000_000,
                        lease_secs: 60,
                        lease_token: Some(job_token.clone()),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(hb_res.status(), StatusCode::OK);
    let hb_body: WorkerHeartbeatResponse =
        serde_json::from_slice(&hb_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(hb_body.status, WorkerHeartbeatStatus::Continue);
    assert!(hb_body.lease_expires_at.is_some());

    let workers = metadata.list_active_workers(Utc::now(), 60, 10).await.unwrap();
    assert!(workers.iter().any(|w| w.worker_id == "ext-w1"));

    // 5. presign-uploads rejects path traversal & cross-video escape with 400
    for bad_key in [
        "../escape",
        "videos/vid_proto_1/../escape",
        "videos/other_video/cmaf/master.m3u8",
    ] {
        let bad_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/v1/internal/workers/jobs/{job_id}/presign-uploads"))
                    .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&json!({ "keys": [bad_key] })).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            bad_res.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for bad presign key '{bad_key}'"
        );
    }

    // 6. presign-uploads returns targets for valid scoped keys & PUT uploads them
    let master_key = StorageKeys::cmaf_master_hls("vid_proto_1").unwrap();
    let poster_key = StorageKeys::poster_thumbnail("vid_proto_1").unwrap();
    let presign_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/presign-uploads"))
                .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "keys": [master_key, poster_key] })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(presign_res.status(), StatusCode::OK);
    let presign_json: Value =
        serde_json::from_slice(&presign_res.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let targets: Vec<WorkerPresignedUploadTarget> =
        serde_json::from_value(presign_json["targets"].clone()).unwrap();
    assert_eq!(targets.len(), 2);

    for target in &targets {
        let mut req_builder = Request::builder()
            .method(Method::PUT)
            .uri(path_and_query(&target.put_url));
        for (k, v) in &target.headers {
            req_builder = req_builder.header(k.as_str(), v.as_str());
        }
        let put_res = app
            .clone()
            .oneshot(
                req_builder
                    .body(Body::from(format!("content-for-{}", target.key)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put_res.status(), StatusCode::OK);
    }
    assert!(storage.stat(&master_key).await.is_ok());
    assert!(storage.stat(&poster_key).await.is_ok());

    // 7. Report progress
    let prog_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/progress"))
                .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "progress_pct": 65,
                        "stage_detail": "transcoding"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(prog_res.status(), StatusCode::OK);
    let vid_mid = metadata.get_video("vid_proto_1").await.unwrap();
    assert_eq!(vid_mid.progress_pct, 65);

    // 8. Complete twice (idempotent 200, completes transcode_jobs + emits single webhook_outbox + deletes raw)
    let report = WorkerCompletionReport {
        duration_secs: 42.5,
        source_width: 1920,
        source_height: 1080,
        has_dash: true,
        encryption_mode: "aes128".into(),
        storyboard_key: Some(StorageKeys::storyboard_vtt("vid_proto_1").unwrap()),
        poster_key: Some(poster_key.clone()),
        renditions: vec![Rendition {
            id: "ren_720".into(),
            video_id: "vid_proto_1".into(),
            profile_name: "720p".into(),
            codec: Codec::H264,
            audio_codec: Some(AudioCodec::Aac),
            width: 1280,
            height: 720,
            bitrate_kbps: 2800,
            audio_kbps: Some(128),
            playlist_key: StorageKeys::cmaf_file("vid_proto_1", "720p/media.m3u8").unwrap(),
            size_bytes: Some(1024),
            created_at: Utc::now(),
        }],
        stage_timings_ms: HashMap::from([("transcode".to_string(), 1234)]),
    };

    for attempt in 0..2 {
        let comp_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/v1/internal/workers/jobs/{job_id}/complete"))
                    .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&report).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            comp_res.status(),
            StatusCode::OK,
            "complete attempt {attempt} failed"
        );
    }

    let vid_done = metadata.get_video("vid_proto_1").await.unwrap();
    assert_eq!(vid_done.status, VideoStatus::Ready);
    assert_eq!(vid_done.progress_pct, 100);
    assert_eq!(vid_done.source_width, Some(1920));
    assert!(vid_done.has_dash);

    let jobs = metadata
        .list_admin_jobs_for_video("vid_proto_1", 10)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].status, "completed");

    let outbox = metadata.list_admin_outbox(None, 20).await.unwrap();
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0].video_id, "vid_proto_1");
    assert_eq!(outbox[0].event_type, "video.ready");

    // Raw source was deleted because delete_raw_after_ready = true
    assert!(
        storage
            .stat(&StorageKeys::raw_source("vid_proto_1", "mp4").unwrap())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn http_worker_heartbeat_signals_cancel_after_admin_delete() {
    let dir = TempDir::new().unwrap();
    let (state, _metadata, storage, app) = setup_control_plane(&dir, false, "none").await;
    let job_id =
        seed_queued_job(&state, storage.as_ref(), "vid_cancel_1", None, 3, b"raw-bytes").await;

    let claim_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "ext-w-cancel".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_res.status(), StatusCode::OK);
    let manifest: WorkerJobManifest = serde_json::from_slice(
        &claim_res.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    let job_token = manifest.lease_token.clone();

    // Delete video mid-job via public API
    let del_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/videos/vid_cancel_1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);

    // Next /heartbeat returns { "status": "cancel" }
    let hb_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/heartbeat"))
                .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerHeartbeatRequest {
                        worker_id: "ext-w-cancel".into(),
                        lease_secs: 60,
                        lease_token: Some(job_token),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(hb_res.status(), StatusCode::OK);
    let hb_json: Value =
        serde_json::from_slice(&hb_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(hb_json["status"], "cancel");
}

#[tokio::test]
async fn http_worker_fail_records_retry_and_dead_letter_outbox() {
    let dir = TempDir::new().unwrap();
    let (state, metadata, storage, app) = setup_control_plane(&dir, false, "none").await;
    let job_id = seed_queued_job(
        &state,
        storage.as_ref(),
        "vid_fail_1",
        Some("https://hooks.example.test/fail"),
        2,
        b"raw-bytes",
    )
    .await;

    // Attempt 1 claim
    let claim1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "ext-w-fail".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim1.status(), StatusCode::OK);
    let m1: WorkerJobManifest =
        serde_json::from_slice(&claim1.into_body().collect().await.unwrap().to_bytes()).unwrap();

    // Retryable fail with retry_after_secs = 0 so attempt 2 is immediately claimable
    let fail1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/fail"))
                .header(header::AUTHORIZATION, format!("Bearer {}", m1.lease_token))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "error": "transient ffmpeg error",
                        "retryable": true,
                        "retry_after_secs": 0
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail1.status(), StatusCode::OK);
    assert_eq!(
        metadata.get_video("vid_fail_1").await.unwrap().status,
        VideoStatus::Queued
    );
    assert!(metadata.list_admin_outbox(None, 10).await.unwrap().is_empty());

    // Attempt 2 claim and exhaust
    let claim2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "ext-w-fail".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim2.status(), StatusCode::OK);
    let m2: WorkerJobManifest =
        serde_json::from_slice(&claim2.into_body().collect().await.unwrap().to_bytes()).unwrap();

    let fail2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/fail"))
                .header(header::AUTHORIZATION, format!("Bearer {}", m2.lease_token))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "error": "fatal decode failure",
                        "retryable": false
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail2.status(), StatusCode::OK);

    let vid_failed = metadata.get_video("vid_fail_1").await.unwrap();
    assert_eq!(vid_failed.status, VideoStatus::Failed);
    let outbox = metadata.list_admin_outbox(None, 10).await.unwrap();
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0].event_type, "video.failed");

    let logs = metadata
        .list_execution_logs(&ExecutionLogFilter {
            video_id: Some("vid_fail_1".into()),
            job_id: Some(job_id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(logs.iter().any(|l| l.stage.as_deref() == Some("dead_letter")));
}

struct StubInspector;
#[async_trait]
impl MediaInspector for StubInspector {
    async fn probe(&self, _input_path: &std::path::Path) -> CoreResult<MediaProbe> {
        Ok(MediaProbe {
            duration_secs: 18.0,
            width: 1280,
            height: 720,
            display_width: 1280,
            display_height: 720,
            rotation_deg: 0,
            fps: 30.0,
            video_codec: "h264".into(),
            audio_codec: Some("aac".into()),
            has_audio: true,
        })
    }
}

struct StubTranscoder;
#[async_trait]
impl TranscodeEngine for StubTranscoder {
    async fn transcode(
        &self,
        req: TranscodeRequest,
        progress: ProgressSink,
        _cancel: CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        tokio::fs::create_dir_all(&req.output_dir).await.unwrap();
        let track_path = req.output_dir.join("720p.mp4");
        tokio::fs::write(&track_path, b"encoded-720p").await.unwrap();
        let poster_path = req.output_dir.join("poster.jpg");
        tokio::fs::write(&poster_path, b"jpeg-poster").await.unwrap();
        progress(100);
        Ok(TranscodeArtifacts {
            tracks: vec![EncodedTrack {
                profile_name: "720p".into(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: 1280,
                height: 720,
                fps: Some(30.0),
                bitrate_kbps: 2800,
                audio_kbps: Some(128),
                file_path: track_path,
                size_bytes: Some(12),
            }],
            poster_path: Some(poster_path),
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
        tokio::fs::create_dir_all(req.output_dir.join("720p"))
            .await
            .unwrap();
        tokio::fs::write(req.output_dir.join("master.m3u8"), b"#EXTM3U\n")
            .await
            .unwrap();
        tokio::fs::write(req.output_dir.join("720p/media.m3u8"), b"#EXTM3U\n#EXT-X-ENDLIST\n")
            .await
            .unwrap();
        tokio::fs::write(req.output_dir.join("720p/init.mp4"), b"ftypmp42")
            .await
            .unwrap();
        Ok(PackageArtifacts {
            output_dir: req.output_dir,
            hls_master_rel_path: "master.m3u8".into(),
            dash_manifest_rel_path: None,
            renditions: vec![Rendition {
                id: "ren_e2e_720".into(),
                video_id: req.video_id.clone(),
                profile_name: "720p".into(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: 1280,
                height: 720,
                bitrate_kbps: 2800,
                audio_kbps: Some(128),
                playlist_key: StorageKeys::cmaf_file(&req.video_id, "720p/media.m3u8").unwrap(),
                size_bytes: Some(28),
                created_at: Utc::now(),
            }],
            has_dash: false,
        })
    }
}

#[tokio::test]
async fn http_worker_control_client_and_runner_e2e_over_tcp() {
    let dir = TempDir::new().unwrap();
    let (state, metadata, storage, app) = setup_control_plane(&dir, true, "aes128").await;
    let raw_payload = b"e2e-http-worker-raw-source-bytes";
    let job_id = seed_queued_job(
        &state,
        storage.as_ref(),
        "vid_e2e_http_1",
        Some("https://hooks.example.test/e2e"),
        3,
        raw_payload,
    )
    .await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // DB-less, secret-less worker connecting ONLY over HTTP via HttpWorkerControlClient
    let worker_staging = dir.path().join("remote-worker-staging");
    std::fs::create_dir_all(&worker_staging).unwrap();
    let control_client = Arc::new(
        HttpWorkerControlClient::new(format!("http://{addr}"), Some(WORKER_SECRET.to_string()))
            .unwrap()
            .with_worker_id("remote-byo-1"),
    );
    let runner_cfg = MediaRunnerConfig {
        worker_id: "remote-byo-1".into(),
        executor_kind: "remote_http".into(),
        raw_staging_dir: worker_staging,
        ..Default::default()
    };
    let runner = MediaPipelineRunner::new(
        control_client,
        Arc::new(StubInspector),
        Arc::new(StubTranscoder),
        Arc::new(StubPackager),
        runner_cfg,
    );

    let executed = runner
        .execute_next(CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(executed.as_deref(), Some(job_id.as_str()));

    let vid = metadata.get_video("vid_e2e_http_1").await.unwrap();
    assert_eq!(vid.status, VideoStatus::Ready);
    assert_eq!(vid.progress_pct, 100);
    assert_eq!(vid.encryption_mode.as_deref(), Some("aes128"));

    let jobs = metadata
        .list_admin_jobs_for_video("vid_e2e_http_1", 10)
        .await
        .unwrap();
    assert_eq!(jobs[0].status, "completed");

    let outbox = metadata.list_admin_outbox(None, 10).await.unwrap();
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0].event_type, "video.ready");

    // Packaged artifacts landed in Control Plane storage via HTTP PUT fallback
    assert!(
        storage
            .stat(&StorageKeys::cmaf_master_hls("vid_e2e_http_1").unwrap())
            .await
            .is_ok()
    );
    assert!(
        storage
            .stat(&StorageKeys::poster_thumbnail("vid_e2e_http_1").unwrap())
            .await
            .is_ok()
    );

    server_handle.abort();
}

#[tokio::test]
async fn http_worker_rejects_tampered_tokens_and_object_traversal() {
    let dir = TempDir::new().unwrap();
    let (state, _metadata, storage, _app) = setup_control_plane(&dir, false, "none").await;
    let admin_app = build_admin_router(state.clone(), None);
    let job_id =
        seed_queued_job(&state, storage.as_ref(), "vid_sec_1", None, 3, b"sec-raw").await;

    // 1. Dedicated admin listener mounts /v1/internal/workers/* and enforces bearer auth
    let claim_unauth = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_unauth.status(), StatusCode::UNAUTHORIZED);

    let claim_ok = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_ok.status(), StatusCode::OK);
    let manifest: WorkerJobManifest = serde_json::from_slice(
        &claim_ok.into_body().collect().await.unwrap().to_bytes(),
    )
    .unwrap();
    let valid_tok = manifest.lease_token.clone();

    // 2. Scoped /source and /object reject static control secret (must be job_token!) & wrong job_id
    let wrong_job_tok = mint_job_token(
        WORKER_SECRET,
        &SignedJobClaims {
            job_id: "other_job".into(),
            video_id: "vid_sec_1".into(),
            tenant_id: None,
            exp_unix: Utc::now().timestamp() + 300,
        },
    )
    .unwrap();
    let src_wrong = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/source"))
                .header(header::AUTHORIZATION, format!("Bearer {wrong_job_tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(src_wrong.status(), StatusCode::FORBIDDEN);

    let src_static = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/source"))
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(src_static.status(), StatusCode::UNAUTHORIZED);

    // 3. Direct PUT /object/../escape is rejected with 400
    let put_escape = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!(
                    "/v1/internal/workers/jobs/{job_id}/object/cmaf/..%2Fescape"
                ))
                .header(header::AUTHORIZATION, format!("Bearer {valid_tok}"))
                .body(Body::from("bad"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_escape.status(), StatusCode::BAD_REQUEST);

    // 4. Direct PUT /object/../raw-escape without %2F also rejected with 400
    let put_raw_dots = admin_app
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/object/.."))
                .header(header::AUTHORIZATION, format!("Bearer {valid_tok}"))
                .body(Body::from("bad"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_raw_dots.status(), StatusCode::BAD_REQUEST);
}
