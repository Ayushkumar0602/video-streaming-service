use std::collections::HashMap;
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use bytes::Bytes;
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use stream_api::{
    build_admin_router, build_auth_policy, build_control_plane_router, AppState,
    BoundedManifestCache, BoundedReadyStatusCache, IdempotencyLockPool, PrometheusMetricsRecorder,
    TokenBucketRateLimiter,
};
use stream_core::{
    mint_job_token, AbrProfile, AppConfig, AudioCodec, BoxAsyncRead, ByteStream,
    CancellationRegistry, Codec, ComputeAttachmentSpec, ComputeDispatchRequest,
    ConcatChunksRequest, CoreError, CoreResult, DefaultStorageResolver, EncodedTrack,
    ExecutionLogFilter, HeartbeatOutcome, InProcessControlBus, JobDispatcherPort, JobQueue,
    MediaCapabilities, MediaInspector, MediaProbe, MetadataStore, NoopDiagnosticsLogStore,
    NoopEdgeUrlSigner, NoopJobDispatcher, ObjectMeta, PackageArtifacts, PackageRequest, Packager,
    ProgressSink, Rendition, SignedJobClaims, SplitChunksArtifacts, SplitChunksRequest,
    StorageBackend, StorageBackendKind, StorageKeys, StorageResolver, TranscodeArtifacts,
    TranscodeEngine, TranscodeJob, TranscodeRequest, UploadHandle, UploadSession, VideoAsset,
    VideoStatus, WorkerCapabilities, WorkerChunkCompleteRequest, WorkerChunkFanoutRequest,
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

static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct WorkerEnvGuard {
    prev: Vec<(&'static str, Option<String>)>,
}

impl WorkerEnvGuard {
    fn set(vars: &[(&'static str, Option<&str>)]) -> Self {
        let mut prev = Vec::with_capacity(vars.len());
        for &(key, val) in vars {
            prev.push((key, std::env::var(key).ok()));
            match val {
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
        }
        Self { prev }
    }

    fn with_control_token(token: Option<&str>) -> Self {
        Self::set(&[
            ("STREAM_WORKER_CONTROL_TOKEN", token),
            ("STREAM_DISPATCH_WEBHOOK_SECRET", None),
            ("STREAM_MASTER_KEY", None),
        ])
    }
}

impl Drop for WorkerEnvGuard {
    fn drop(&mut self) {
        for (key, prev_val) in self.prev.drain(..).rev() {
            match prev_val {
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
        }
    }
}

async fn setup_control_plane_with_cfg<F>(
    dir: &TempDir,
    customize: F,
) -> (
    AppState,
    Arc<SqliteMetadataStore>,
    Arc<dyn StorageBackend>,
    axum::Router,
)
where
    F: FnOnce(&mut AppConfig),
{
    let mut cfg = AppConfig::default();
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.transcoder.raw_staging_dir = dir.path().join("staging").to_string_lossy().into_owned();
    std::fs::create_dir_all(&cfg.transcoder.raw_staging_dir).unwrap();
    cfg.auth.jwt_hs256_secret = Some(WORKER_SECRET.to_string());
    cfg.webhooks.allow_private_urls = true;
    cfg.security.allow_unauthenticated_admin = true;
    customize(&mut cfg);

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
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: None,
        metrics: Arc::new(PrometheusMetricsRecorder::new()),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let router = build_control_plane_router(state.clone(), None);
    (state, metadata, storage, router)
}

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
    setup_control_plane_with_cfg(dir, |cfg| {
        cfg.storage.delete_raw_after_ready = delete_raw_after_ready;
        cfg.transcoder.encryption_mode = encryption_mode.to_string();
    })
    .await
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
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::set(&[
        ("STREAM_WORKER_CONTROL_TOKEN", Some(WORKER_SECRET)),
        ("STREAM_DISPATCH_WEBHOOK_SECRET", None),
        ("STREAM_MASTER_KEY", Some(WORKER_SECRET)),
        ("STREAM_CONTROL_PLANE_URL", None),
    ]);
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
    assert!(
        !source_url.contains("token="),
        "source_get_url leaked query token: {source_url}"
    );
    let src_uri = path_and_query(&source_url);

    // 3. Download source via source_get_url (fallback /source endpoint gated by Bearer job_token)
    let src_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(&src_uri)
                .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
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
                        attempt: None,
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

    let workers = metadata
        .list_active_workers(Utc::now(), 60, 10)
        .await
        .unwrap();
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
                    .uri(format!(
                        "/v1/internal/workers/jobs/{job_id}/presign-uploads"
                    ))
                    .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&json!({ "keys": [bad_key] })).unwrap(),
                    ))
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
                .uri(format!(
                    "/v1/internal/workers/jobs/{job_id}/presign-uploads"
                ))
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
    assert!(storage
        .stat(&StorageKeys::raw_source("vid_proto_1", "mp4").unwrap())
        .await
        .is_err());
}

#[tokio::test]
async fn http_worker_heartbeat_signals_cancel_after_admin_delete() {
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
    let dir = TempDir::new().unwrap();
    let (state, _metadata, storage, app) = setup_control_plane(&dir, false, "none").await;
    let job_id = seed_queued_job(
        &state,
        storage.as_ref(),
        "vid_cancel_1",
        None,
        3,
        b"raw-bytes",
    )
    .await;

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
    let manifest: WorkerJobManifest =
        serde_json::from_slice(&claim_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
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
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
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
    assert!(metadata
        .list_admin_outbox(None, 10)
        .await
        .unwrap()
        .is_empty());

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
    assert!(logs
        .iter()
        .any(|l| l.stage.as_deref() == Some("dead_letter")));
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
            pix_fmt: Some("yuv420p".into()),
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
        tokio::fs::write(&track_path, b"encoded-720p")
            .await
            .unwrap();
        let poster_path = req.output_dir.join("poster.jpg");
        tokio::fs::write(&poster_path, b"jpeg-poster")
            .await
            .unwrap();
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
        tokio::fs::write(
            req.output_dir.join("720p/media.m3u8"),
            b"#EXTM3U\n#EXT-X-ENDLIST\n",
        )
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
    let _env_lock = ENV_LOCK.lock().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cp_url = format!("http://{addr}");
    let _env = WorkerEnvGuard::set(&[
        ("STREAM_WORKER_CONTROL_TOKEN", Some(WORKER_SECRET)),
        ("STREAM_DISPATCH_WEBHOOK_SECRET", None),
        ("STREAM_MASTER_KEY", Some(WORKER_SECRET)),
        ("STREAM_CONTROL_PLANE_URL", Some(&cp_url)),
    ]);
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

    let executed = runner.execute_next(CancellationToken::new()).await.unwrap();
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
    assert!(storage
        .stat(&StorageKeys::cmaf_master_hls("vid_e2e_http_1").unwrap())
        .await
        .is_ok());
    assert!(storage
        .stat(&StorageKeys::poster_thumbnail("vid_e2e_http_1").unwrap())
        .await
        .is_ok());

    server_handle.abort();
}

#[tokio::test]
async fn http_worker_rejects_tampered_tokens_and_object_traversal() {
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
    let dir = TempDir::new().unwrap();
    let (state, _metadata, storage, _app) = setup_control_plane(&dir, false, "none").await;
    let admin_app = build_admin_router(state.clone(), None);
    let job_id = seed_queued_job(&state, storage.as_ref(), "vid_sec_1", None, 3, b"sec-raw").await;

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
    let manifest: WorkerJobManifest =
        serde_json::from_slice(&claim_ok.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let valid_tok = manifest.lease_token.clone();

    // 2. Scoped /source and /object reject static control secret (must be job_token!) & wrong job_id
    let wrong_job_tok = mint_job_token(
        WORKER_SECRET,
        &SignedJobClaims {
            job_id: "other_job".into(),
            video_id: "vid_sec_1".into(),
            tenant_id: None,
            exp_unix: Utc::now().timestamp() + 300,
            worker_id: None,
            attempt: None,
            dispatch_generation: None,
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

#[tokio::test]
async fn control_secret_resolves_job_beyond_200_job_cap() {
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
    let dir = TempDir::new().unwrap();
    let (state, metadata, storage, app) = setup_control_plane(&dir, false, "none").await;

    let oldest_job_id =
        seed_queued_job(&state, storage.as_ref(), "vid_cap_000", None, 3, b"raw-0").await;

    // Insert 205 newer jobs directly so oldest_job_id falls outside list_admin_jobs(None, 200)
    let now = Utc::now();
    for idx in 1..=205 {
        let vid_id = format!("vid_cap_{idx:03}");
        let job_id = format!("job_cap_{idx:03}");
        let mut asset = VideoAsset::new_vod(&vid_id, None, None, None);
        asset.created_at = now + chrono::Duration::seconds(idx);
        asset.updated_at = asset.created_at;
        let upload = UploadSession {
            id: format!("up_cap_{idx:03}"),
            video_id: vid_id.clone(),
            target_key: StorageKeys::raw_source(&vid_id, "mp4").unwrap(),
            storage_upload_id: None,
            total_bytes: 4,
            received_bytes: 4,
            completed: true,
            created_at: asset.created_at,
            updated_at: asset.created_at,
        };
        metadata.create_video(&asset, &upload).await.unwrap();
        let ts = asset.created_at.to_rfc3339();
        sqlx::query(
            "INSERT INTO jobs (
                id, video_id, source_key, status, attempts, max_attempts,
                claimed_by, lease_expires_at, next_run_at, last_error,
                created_at, updated_at
             ) VALUES (?1, ?2, ?3, 'pending', 0, 3, NULL, NULL, ?4, NULL, ?4, ?4)",
        )
        .bind(&job_id)
        .bind(&vid_id)
        .bind(format!("videos/{vid_id}/raw/source.mp4"))
        .bind(&ts)
        .execute(metadata.pool())
        .await
        .unwrap();
    }

    // ControlSecret is rejected on per-job /status (401), while /jobs/{id}/claim resolves jobs > 200 cap
    // and issues a lease-bound job_token that authorizes /status.
    let raw_ctrl_status = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/internal/workers/jobs/{oldest_job_id}/status"))
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(raw_ctrl_status.status(), StatusCode::UNAUTHORIZED);

    let claim_oldest = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "oldest-worker".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_oldest.status(), StatusCode::OK);
    let oldest_manifest: WorkerJobManifest =
        serde_json::from_slice(&claim_oldest.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(oldest_manifest.job_id, oldest_job_id);

    let status_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/internal/workers/jobs/{oldest_job_id}/status"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", oldest_manifest.lease_token),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(status_res.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&status_res.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(body["state"], "active");
}

struct FailingOnceQueue {
    inner: Arc<SqliteJobQueue>,
    fail_next_complete: AtomicBool,
    complete_calls: AtomicUsize,
}

#[async_trait]
impl JobQueue for FailingOnceQueue {
    async fn enqueue(&self, video_id: &str, max_attempts: u32) -> CoreResult<String> {
        self.inner.enqueue(video_id, max_attempts).await
    }
    async fn claim_next(
        &self,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>> {
        self.inner.claim_next(worker_id, lease_secs).await
    }
    async fn claim_job_by_id(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>> {
        self.inner
            .claim_job_by_id(job_id, worker_id, lease_secs)
            .await
    }
    async fn heartbeat(&self, job_id: &str, worker_id: &str, lease_secs: i64) -> CoreResult<()> {
        self.inner.heartbeat(job_id, worker_id, lease_secs).await
    }
    async fn heartbeat_checked(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<HeartbeatOutcome> {
        self.inner
            .heartbeat_checked(job_id, worker_id, lease_secs)
            .await
    }
    async fn heartbeat_checked_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<HeartbeatOutcome> {
        self.inner
            .heartbeat_checked_fenced(
                job_id,
                worker_id,
                lease_secs,
                expected_attempt,
                expected_dispatch_generation,
            )
            .await
    }
    async fn complete(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        self.complete_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_next_complete.swap(false, Ordering::SeqCst) {
            return Err(CoreError::Database("simulated transient DB failure".into()));
        }
        self.inner.complete(job_id, worker_id).await
    }
    async fn complete_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.complete_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_next_complete.swap(false, Ordering::SeqCst) {
            return Err(CoreError::Database("simulated transient DB failure".into()));
        }
        self.inner
            .complete_fenced(
                job_id,
                worker_id,
                expected_attempt,
                expected_dispatch_generation,
            )
            .await
    }
    async fn fail(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
    ) -> CoreResult<()> {
        self.inner
            .fail(job_id, worker_id, error, retry_after_secs)
            .await
    }
    async fn fail_with_options(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
        retryable: bool,
    ) -> CoreResult<()> {
        self.inner
            .fail_with_options(job_id, worker_id, error, retry_after_secs, retryable)
            .await
    }
    async fn fail_with_options_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
        retryable: bool,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.inner
            .fail_with_options_fenced(
                job_id,
                worker_id,
                error,
                retry_after_secs,
                retryable,
                expected_attempt,
                expected_dispatch_generation,
            )
            .await
    }
    async fn release_lease(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        self.inner.release_lease(job_id, worker_id).await
    }
    async fn release_lease_after(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: std::time::Duration,
    ) -> CoreResult<()> {
        self.inner
            .release_lease_after(job_id, worker_id, delay)
            .await
    }
    async fn release_lease_after_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: std::time::Duration,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.inner
            .release_lease_after_fenced(
                job_id,
                worker_id,
                delay,
                expected_attempt,
                expected_dispatch_generation,
            )
            .await
    }
}

#[tokio::test]
async fn complete_propagates_transient_queue_error_and_allows_clean_idempotent_retry() {
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
    let dir = TempDir::new().unwrap();
    let (mut state, metadata, storage, _) = setup_control_plane(&dir, false, "none").await;
    let failing_queue = Arc::new(FailingOnceQueue {
        inner: Arc::new(SqliteJobQueue::new(metadata.pool().clone())),
        fail_next_complete: AtomicBool::new(true),
        complete_calls: AtomicUsize::new(0),
    });
    state.queue = Arc::clone(&failing_queue) as Arc<dyn JobQueue>;
    let app = build_control_plane_router(state.clone(), None);

    let job_id = seed_queued_job(
        &state,
        storage.as_ref(),
        "vid_retry_complete",
        Some("https://hooks.example.test/retry"),
        3,
        b"raw-bytes",
    )
    .await;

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
                        worker_id: "w-retry-comp".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_res.status(), StatusCode::OK);
    let manifest: WorkerJobManifest =
        serde_json::from_slice(&claim_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let job_token = manifest.lease_token.clone();

    let report = WorkerCompletionReport {
        duration_secs: 10.0,
        source_width: 1280,
        source_height: 720,
        has_dash: false,
        encryption_mode: "none".into(),
        storyboard_key: None,
        poster_key: None,
        renditions: Vec::new(),
        stage_timings_ms: HashMap::new(),
    };

    // 1. First /complete sees transient DB error on queue.complete -> returns 500 so worker retries!
    let comp1 = app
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
    assert_eq!(comp1.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(failing_queue.complete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        metadata
            .get_admin_job(&job_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "running" // still leased in DB!
    );

    // 2. Second /complete succeeds (completes the job, does NOT duplicate webhook_outbox!)
    let comp2 = app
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
    assert_eq!(comp2.status(), StatusCode::OK);
    assert_eq!(failing_queue.complete_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        metadata
            .get_admin_job(&job_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "completed"
    );
    assert_eq!(metadata.list_admin_outbox(None, 10).await.unwrap().len(), 1);

    // 3. Third /complete is clean idempotent 200 without invoking queue.complete again
    let comp3 = app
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
    assert_eq!(comp3.status(), StatusCode::OK);
    assert_eq!(failing_queue.complete_calls.load(Ordering::SeqCst), 2);
}

struct PresignFailStorage {
    inner: Arc<dyn StorageBackend>,
}

#[async_trait]
impl StorageBackend for PresignFailStorage {
    async fn put_stream(&self, key: &str, reader: BoxAsyncRead) -> CoreResult<u64> {
        self.inner.put_stream(key, reader).await
    }
    async fn put_bytes(&self, key: &str, bytes: Bytes) -> CoreResult<()> {
        self.inner.put_bytes(key, bytes).await
    }
    async fn open_read(
        &self,
        key: &str,
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
        self.inner.open_read(key, range).await
    }
    async fn stat(&self, key: &str) -> CoreResult<ObjectMeta> {
        self.inner.stat(key).await
    }
    async fn delete_prefix(&self, prefix: &str) -> CoreResult<()> {
        self.inner.delete_prefix(prefix).await
    }
    async fn init_upload(&self, id: &str, target_key: &str) -> CoreResult<UploadHandle> {
        self.inner.init_upload(id, target_key).await
    }
    async fn append_upload_chunk(
        &self,
        handle: &UploadHandle,
        offset: u64,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        self.inner.append_upload_chunk(handle, offset, reader).await
    }
    async fn copy_object(&self, src_key: &str, dst_key: &str) -> CoreResult<()> {
        self.inner.copy_object(src_key, dst_key).await
    }
    async fn finalize_upload(&self, handle: &UploadHandle, target_key: &str) -> CoreResult<()> {
        self.inner.finalize_upload(handle, target_key).await
    }
    async fn presign_get(&self, _key: &str, _expires_in_secs: u64) -> CoreResult<Option<String>> {
        Err(CoreError::Storage("simulated presign_get failure".into()))
    }
    async fn abort_upload(&self, handle: &UploadHandle) -> CoreResult<()> {
        self.inner.abort_upload(handle).await
    }
    fn public_url(&self, key: &str) -> Option<String> {
        self.inner.public_url(key)
    }
}

#[tokio::test]
async fn complete_rejects_cross_video_playlist_key_and_presign_error_releases_lease() {
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
    let dir = TempDir::new().unwrap();
    let (mut state, metadata, base_storage, _) = setup_control_plane(&dir, false, "none").await;

    // Part A: cross-video rendition.playlist_key is rejected with 400
    let app_normal = build_control_plane_router(state.clone(), None);
    let job_a = seed_queued_job(
        &state,
        base_storage.as_ref(),
        "vid_pl_guard",
        None,
        3,
        b"raw",
    )
    .await;
    let claim_a = app_normal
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
    assert_eq!(claim_a.status(), StatusCode::OK);
    let m_a: WorkerJobManifest =
        serde_json::from_slice(&claim_a.into_body().collect().await.unwrap().to_bytes()).unwrap();

    for bad_pl in [
        "videos/other_video/cmaf/720p/media.m3u8",
        "videos/vid_pl_guard/cmaf/../escape.m3u8",
    ] {
        let bad_report = WorkerCompletionReport {
            duration_secs: 5.0,
            source_width: 1280,
            source_height: 720,
            has_dash: false,
            encryption_mode: "none".into(),
            storyboard_key: None,
            poster_key: None,
            renditions: vec![Rendition {
                id: "ren_bad".into(),
                video_id: "vid_pl_guard".into(),
                profile_name: "720p".into(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: 1280,
                height: 720,
                bitrate_kbps: 2800,
                audio_kbps: Some(128),
                playlist_key: bad_pl.into(),
                size_bytes: None,
                created_at: Utc::now(),
            }],
            stage_timings_ms: HashMap::new(),
        };
        let res = app_normal
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/v1/internal/workers/jobs/{job_a}/complete"))
                    .header(header::AUTHORIZATION, format!("Bearer {}", m_a.lease_token))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&bad_report).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for bad playlist_key '{bad_pl}'"
        );
    }

    // Complete job_a cleanly so queue is empty for Part B
    let _ = state.queue.complete(&job_a, "worker-http-default").await;
    let _ = metadata
        .transition_video_status("vid_pl_guard", VideoStatus::Ready, Some(100), None)
        .await;

    // Part B: presign_get error during /claim releases job lease back to queued/pending
    let fail_storage: Arc<dyn StorageBackend> = Arc::new(PresignFailStorage {
        inner: Arc::clone(&base_storage),
    });
    state.storage = Arc::clone(&fail_storage);
    state.storage_resolver = Arc::new(DefaultStorageResolver::new(fail_storage, "local"));
    let app_fail_presign = build_control_plane_router(state.clone(), None);

    let job_b = seed_queued_job(
        &state,
        base_storage.as_ref(),
        "vid_presign_err",
        None,
        3,
        b"raw-b",
    )
    .await;
    let claim_b = app_fail_presign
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
    assert_eq!(claim_b.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let job_record = metadata.get_admin_job(&job_b).await.unwrap().unwrap();
    assert_eq!(job_record.status, "queued");
    assert_eq!(job_record.claimed_by, None);
    assert_eq!(job_record.attempt, 0);
    assert_eq!(
        metadata.get_video("vid_presign_err").await.unwrap().status,
        VideoStatus::Queued
    );
}

#[tokio::test]
async fn stale_worker_token_fenced_after_lease_expiry_and_reclaim() {
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
    let dir = TempDir::new().unwrap();
    let (state, metadata, storage, app) = setup_control_plane(&dir, true, "none").await;

    let job_id = seed_queued_job(
        &state,
        storage.as_ref(),
        "vid_fence_1",
        Some("https://hooks.example.test/fence"),
        3,
        b"raw-fence-bytes",
    )
    .await;

    // 1. Worker A claims Attempt 1
    let claim_a = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "worker-A".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_a.status(), StatusCode::OK);
    let manifest_a: WorkerJobManifest =
        serde_json::from_slice(&claim_a.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(manifest_a.attempt, 1);

    // 2. Simulate lease expiry in SQLite and Worker B claiming Attempt 2
    sqlx::query("UPDATE jobs SET lease_expires_at = '2020-01-01T00:00:00Z' WHERE id = ?1")
        .bind(&job_id)
        .execute(metadata.pool())
        .await
        .unwrap();

    let claim_b = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "worker-B".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_b.status(), StatusCode::OK);
    let manifest_b: WorkerJobManifest =
        serde_json::from_slice(&claim_b.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(manifest_b.attempt, 2);

    // 3. Stale Worker A tries /presign-uploads, /complete, /fail, /release with its unexpired Attempt 1 token -> all 409 Conflict!
    let stale_presign = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "/v1/internal/workers/jobs/{job_id}/presign-uploads"
                ))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", manifest_a.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "keys": [StorageKeys::cmaf_master_hls("vid_fence_1").unwrap()]
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_presign.status(), StatusCode::CONFLICT);

    let stale_complete_report = WorkerCompletionReport {
        duration_secs: 15.0,
        source_width: 640,
        source_height: 360,
        has_dash: false,
        encryption_mode: "none".into(),
        storyboard_key: None,
        poster_key: None,
        renditions: vec![Rendition {
            id: "ren_stale_a".into(),
            video_id: "vid_fence_1".into(),
            profile_name: "360p".into(),
            codec: Codec::H264,
            audio_codec: Some(AudioCodec::Aac),
            width: 640,
            height: 360,
            bitrate_kbps: 800,
            audio_kbps: Some(96),
            playlist_key: StorageKeys::cmaf_file("vid_fence_1", "360p/media.m3u8").unwrap(),
            size_bytes: Some(100),
            created_at: Utc::now(),
        }],
        stage_timings_ms: HashMap::new(),
    };
    let stale_complete = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/complete"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", manifest_a.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&stale_complete_report).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_complete.status(), StatusCode::CONFLICT);

    let stale_fail = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/fail"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", manifest_a.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "error": "stale worker A failure",
                        "retryable": false
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_fail.status(), StatusCode::CONFLICT);

    let stale_release = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/release"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", manifest_a.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "reason": "stale worker A shutdown"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_release.status(), StatusCode::CONFLICT);

    // Stale Worker A also CANNOT bypass lease fencing via /cleanup, /heartbeat, /source, or /objects/*
    let stale_cleanup = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/cleanup"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", manifest_a.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"cancel":true}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_cleanup.status(), StatusCode::CONFLICT);

    let stale_hb = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/heartbeat"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", manifest_a.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "worker_id": "worker-B", "lease_secs": 300 }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_hb.status(), StatusCode::CONFLICT);

    let stale_obj_put = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!(
                    "/v1/internal/workers/jobs/{job_id}/object/cmaf/hijack.txt"
                ))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", manifest_a.lease_token),
                )
                .body(Body::from("pwned"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_obj_put.status(), StatusCode::CONFLICT);

    // Unsigned-lease token (worker_id: None, attempt: None) must ALSO be fenced on /source and /objects/*.
    let no_lease_claims_tok = mint_job_token(
        WORKER_SECRET,
        &SignedJobClaims {
            job_id: job_id.clone(),
            video_id: "vid_fence_1".into(),
            tenant_id: None,
            exp_unix: Utc::now().timestamp() + 300,
            worker_id: None,
            attempt: None,
            dispatch_generation: None,
        },
    )
    .unwrap();
    let no_lease_src = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/source"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {no_lease_claims_tok}"),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(no_lease_src.status(), StatusCode::CONFLICT);

    // Worker B's lease and video Processing state remain intact
    let mid_job = metadata.get_admin_job(&job_id).await.unwrap().unwrap();
    assert_eq!(mid_job.status, "running");
    assert_eq!(mid_job.claimed_by.as_deref(), Some("worker-B"));
    assert_eq!(mid_job.attempt, 2);
    let mid_video = metadata.get_video("vid_fence_1").await.unwrap();
    assert_eq!(mid_video.status, VideoStatus::Processing);
    assert!(metadata
        .get_renditions("vid_fence_1")
        .await
        .unwrap()
        .is_empty());
    assert!(storage
        .stat(&StorageKeys::raw_source("vid_fence_1", "mp4").unwrap())
        .await
        .is_ok());

    // 4. Worker B completes Attempt 2 cleanly -> 200 OK
    let valid_b_report = WorkerCompletionReport {
        duration_secs: 45.0,
        source_width: 1280,
        source_height: 720,
        has_dash: false,
        encryption_mode: "none".into(),
        storyboard_key: None,
        poster_key: None,
        renditions: vec![Rendition {
            id: "ren_valid_b".into(),
            video_id: "vid_fence_1".into(),
            profile_name: "720p".into(),
            codec: Codec::H264,
            audio_codec: Some(AudioCodec::Aac),
            width: 1280,
            height: 720,
            bitrate_kbps: 2800,
            audio_kbps: Some(128),
            playlist_key: StorageKeys::cmaf_file("vid_fence_1", "720p/media.m3u8").unwrap(),
            size_bytes: Some(2048),
            created_at: Utc::now(),
        }],
        stage_timings_ms: HashMap::new(),
    };
    let comp_b = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/complete"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", manifest_b.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(serde_json::to_vec(&valid_b_report).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(comp_b.status(), StatusCode::OK);

    // 5. Stale Worker A still cannot call /complete even after video is Ready -> 409 Conflict
    let stale_post_ready = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/complete"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", manifest_a.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&stale_complete_report).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_post_ready.status(), StatusCode::CONFLICT);

    let done_video = metadata.get_video("vid_fence_1").await.unwrap();
    assert_eq!(done_video.status, VideoStatus::Ready);
    let done_renditions = metadata.get_renditions("vid_fence_1").await.unwrap();
    assert_eq!(done_renditions.len(), 1);
    assert_eq!(done_renditions[0].profile_name, "720p");
}

#[tokio::test]
async fn worker_control_rejects_webhook_jwt_and_short_secrets() {
    let _env_lock = ENV_LOCK.lock().await;
    let webhook_secret = "webhook-secret-0123456789abcdef012345";
    let jwt_secret = "jwt-hs256-secret-0123456789abcdef0123";
    let dir = TempDir::new().unwrap();
    let (state, _metadata, storage, app) = setup_control_plane_with_cfg(&dir, |cfg| {
        cfg.webhooks.secret = Some(webhook_secret.into());
        cfg.auth.jwt_hs256_secret = Some(jwt_secret.into());
    })
    .await;
    let _job_id = seed_queued_job(&state, storage.as_ref(), "vid_sec_iso", None, 3, b"raw").await;

    // 1. With worker env vars unset, neither webhooks.secret nor jwt_hs256_secret may claim jobs
    {
        let _env = WorkerEnvGuard::with_control_token(None);
        for leaked in [webhook_secret, jwt_secret] {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/v1/internal/workers/jobs/claim")
                        .header(header::AUTHORIZATION, format!("Bearer {leaked}"))
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        }
    }

    // 2. <32-byte STREAM_WORKER_CONTROL_TOKEN and STREAM_DISPATCH_WEBHOOK_SECRET are rejected (401)
    {
        let short_ctrl = "short-control-token-under-32b";
        let _env = WorkerEnvGuard::set(&[
            ("STREAM_WORKER_CONTROL_TOKEN", Some(short_ctrl)),
            ("STREAM_DISPATCH_WEBHOOK_SECRET", None),
            ("STREAM_MASTER_KEY", None),
        ]);
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/internal/workers/jobs/claim")
                    .header(header::AUTHORIZATION, format!("Bearer {short_ctrl}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }

    {
        let short_dispatch = "short-dispatch-secret-under32";
        let _env = WorkerEnvGuard::set(&[
            ("STREAM_WORKER_CONTROL_TOKEN", None),
            ("STREAM_DISPATCH_WEBHOOK_SECRET", Some(short_dispatch)),
            ("STREAM_MASTER_KEY", None),
        ]);
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/internal/workers/jobs/claim")
                    .header(header::AUTHORIZATION, format!("Bearer {short_dispatch}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }

    // 3. Valid >=32-byte STREAM_DISPATCH_WEBHOOK_SECRET MUST NOT authenticate /claim (even when STREAM_WORKER_CONTROL_TOKEN is unset)
    {
        let dispatch_secret = "dispatch-webhook-secret-at-least-32-bytes-long";
        let _env = WorkerEnvGuard::set(&[
            ("STREAM_WORKER_CONTROL_TOKEN", None),
            ("STREAM_DISPATCH_WEBHOOK_SECRET", Some(dispatch_secret)),
            ("STREAM_MASTER_KEY", None),
        ]);
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/internal/workers/jobs/claim")
                    .header(header::AUTHORIZATION, format!("Bearer {dispatch_secret}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }

    // 4. Valid >=32-byte STREAM_WORKER_CONTROL_TOKEN succeeds while webhook/jwt secrets still fail 401
    {
        let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
        for leaked in [webhook_secret, jwt_secret] {
            let res = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/v1/internal/workers/jobs/claim")
                        .header(header::AUTHORIZATION, format!("Bearer {leaked}"))
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        }

        let ok_res = app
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
        assert_eq!(ok_res.status(), StatusCode::OK);
    }
}

#[tokio::test]
async fn pre_dispatch_prep_error_does_not_leave_video_stuck_processing() {
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
    let dir = TempDir::new().unwrap();
    // aes128 without STREAM_MASTER_KEY or jwt_hs256_secret triggers prep error in resolve_transcode_and_encryption
    let (state, metadata, storage, app) = setup_control_plane_with_cfg(&dir, |cfg| {
        cfg.transcoder.encryption_mode = "aes128".into();
        cfg.auth.jwt_hs256_secret = None;
    })
    .await;

    // Case A: retryable attempts remaining -> video stays Queued (never Processing)
    let job_retryable = seed_queued_job(
        &state,
        storage.as_ref(),
        "vid_prep_retry",
        None,
        3,
        b"raw-bytes",
    )
    .await;
    let claim1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "job_id": job_retryable })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim1.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        metadata.get_video("vid_prep_retry").await.unwrap().status,
        VideoStatus::Queued
    );

    // Case B: exhausted attempts (max_attempts = 1) -> video transitions cleanly to Failed (never stuck Processing)
    let job_exhausted = seed_queued_job(
        &state,
        storage.as_ref(),
        "vid_prep_exhaust",
        Some("https://hooks.example.test/prep-fail"),
        1,
        b"raw-bytes",
    )
    .await;
    let claim2 = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "job_id": job_exhausted })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim2.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        metadata.get_video("vid_prep_exhaust").await.unwrap().status,
        VideoStatus::Failed
    );
    assert_eq!(
        metadata
            .get_admin_job(&job_exhausted)
            .await
            .unwrap()
            .unwrap()
            .status,
        "failed"
    );
}

#[tokio::test]
async fn worker_heartbeat_resets_active_jobs_on_finish_and_ignores_byo_without_disk_telemetry() {
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
    let dir = TempDir::new().unwrap();
    let (state, metadata, storage, app) = setup_control_plane_with_cfg(&dir, |cfg| {
        cfg.server.mode = stream_core::ServerMode::Api;
        cfg.transcoder.min_free_staging_bytes = 1_000_000_000;
    })
    .await;

    let job_ok = seed_queued_job(&state, storage.as_ref(), "vid_hb_ok", None, 2, b"raw-ok").await;
    let job_fail = seed_queued_job(
        &state,
        storage.as_ref(),
        "vid_hb_fail",
        None,
        1,
        b"raw-fail",
    )
    .await;

    // Claim job_ok with total_staging_bytes = 0 (BYO worker without disk telemetry)
    let claim_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "byo-no-disk".into(),
                        total_staging_bytes: 0,
                        free_staging_bytes: 0,
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_ok.status(), StatusCode::OK);
    let m_ok: WorkerJobManifest =
        serde_json::from_slice(&claim_ok.into_body().collect().await.unwrap().to_bytes()).unwrap();

    // Overview must NOT report staging pressure for BYO worker omitting disk stats (total_staging_bytes == 0)
    let overview_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/admin/overview")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(overview_res.status(), StatusCode::OK);
    let overview_json: Value =
        serde_json::from_slice(&overview_res.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(overview_json["staging_pressure_active"], false);

    // While running, active_jobs == 1
    let workers_mid = metadata
        .list_active_workers(Utc::now(), 90, 10)
        .await
        .unwrap();
    let byo_mid = workers_mid
        .iter()
        .find(|w| w.worker_id == "byo-no-disk")
        .unwrap();
    assert_eq!(byo_mid.active_jobs, 1);

    // Completing the job immediately resets active_jobs to 0
    let comp_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_ok}/complete"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", m_ok.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCompletionReport::default()).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(comp_res.status(), StatusCode::OK);
    let workers_after = metadata
        .list_active_workers(Utc::now(), 90, 10)
        .await
        .unwrap();
    let byo_after = workers_after
        .iter()
        .find(|w| w.worker_id == "byo-no-disk")
        .unwrap();
    assert_eq!(byo_after.active_jobs, 0);

    // Claim job_fail as a second worker and fail it -> active_jobs resets to 0 immediately
    let claim_fail = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "byo-fail-w".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_fail.status(), StatusCode::OK);
    let m_fail: WorkerJobManifest =
        serde_json::from_slice(&claim_fail.into_body().collect().await.unwrap().to_bytes())
            .unwrap();

    let fail_res = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_fail}/fail"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", m_fail.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({ "error": "boom", "retryable": false })).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail_res.status(), StatusCode::OK);
    let workers_fail = metadata
        .list_active_workers(Utc::now(), 90, 10)
        .await
        .unwrap();
    let fail_w = workers_fail
        .iter()
        .find(|w| w.worker_id == "byo-fail-w")
        .unwrap();
    assert_eq!(fail_w.active_jobs, 0);
}

#[derive(Default)]
struct RecordingDispatcher {
    dispatched: std::sync::Mutex<Vec<ComputeDispatchRequest>>,
}

impl RecordingDispatcher {
    fn take_job_ids(&self) -> Vec<String> {
        let mut guard = self.dispatched.lock().unwrap();
        let ids = guard.iter().map(|r| r.job_id.clone()).collect();
        guard.clear();
        ids
    }
}

impl JobDispatcherPort for RecordingDispatcher {
    fn notify_job_enqueued(&self, _spec: ComputeAttachmentSpec, req: ComputeDispatchRequest) {
        self.dispatched.lock().unwrap().push(req);
    }
}

struct DistributedStubTranscoder {
    chunk1_failed_once: AtomicBool,
    chunk_inputs_seen: std::sync::Mutex<Vec<String>>,
    concat_saw_chunks: std::sync::Mutex<Vec<String>>,
}

impl DistributedStubTranscoder {
    fn new() -> Self {
        Self {
            chunk1_failed_once: AtomicBool::new(false),
            chunk_inputs_seen: std::sync::Mutex::new(Vec::new()),
            concat_saw_chunks: std::sync::Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl TranscodeEngine for DistributedStubTranscoder {
    async fn transcode(
        &self,
        _req: TranscodeRequest,
        _progress: ProgressSink,
        _cancel: CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        panic!("distributed HTTP test should not fall back to single-node transcode");
    }

    async fn split_source_chunks(
        &self,
        req: SplitChunksRequest,
        _cancel: CancellationToken,
    ) -> CoreResult<SplitChunksArtifacts> {
        let raw_bytes = tokio::fs::read(&req.input_path).await.unwrap();
        assert_eq!(raw_bytes, b"distributed-http-raw-source");

        tokio::fs::create_dir_all(&req.output_dir).await.unwrap();
        let mut chunk_paths = Vec::new();
        for idx in 0..3u32 {
            let p = req.output_dir.join(format!("chunk_{idx:04}.mkv"));
            tokio::fs::write(&p, format!("raw-chunk-{idx}").as_bytes())
                .await
                .unwrap();
            chunk_paths.push(p);
        }
        let audio_path = req.output_dir.join("audio.m4a");
        tokio::fs::write(&audio_path, b"extracted-audio-aac")
            .await
            .unwrap();
        let poster_path = req.output_dir.join("poster.jpg");
        tokio::fs::write(&poster_path, b"jpeg-poster")
            .await
            .unwrap();

        let planned_profiles = vec![AbrProfile {
            name: "720p".into(),
            max_width: 1280,
            max_height: 720,
            crf: 22,
            maxrate_kbps: 2800,
            bufsize_kbps: 5600,
            audio_kbps: 128,
            codec: Codec::H264,
        }];
        Ok(SplitChunksArtifacts {
            chunk_paths,
            audio_path: Some(audio_path),
            poster_path: Some(poster_path),
            storyboard_sprite_path: None,
            storyboard_vtt_path: None,
            planned_profiles,
            target_fps: 30,
            target_fps_rational: Some((30, 1)),
            include_audio: true,
        })
    }

    async fn transcode_chunk_video(
        &self,
        req: TranscodeRequest,
        progress: ProgressSink,
        _cancel: CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        let input_bytes = tokio::fs::read(&req.input_path).await.unwrap();
        let input_str = String::from_utf8_lossy(&input_bytes).to_string();
        let fname = req
            .input_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap()
            .to_string();
        self.chunk_inputs_seen
            .lock()
            .unwrap()
            .push(format!("{fname}:{input_str}"));

        // Verify chunk_0001 receives ONLY its own chunk bytes (not raw source), and simulate one transient crash
        assert!(
            input_str.starts_with("raw-chunk-"),
            "chunk worker downloaded wrong source payload: {input_str}"
        );
        if fname.contains("chunk_0001") && !self.chunk1_failed_once.swap(true, Ordering::SeqCst) {
            return Err(CoreError::Media("transient HTTP chunk_0001 error".into()));
        }

        tokio::fs::create_dir_all(&req.output_dir).await.unwrap();
        let out_path = req.output_dir.join("video_720p.mp4");
        tokio::fs::write(&out_path, format!("encoded-{input_str}").as_bytes())
            .await
            .unwrap();
        progress(100);
        Ok(TranscodeArtifacts {
            tracks: vec![EncodedTrack {
                profile_name: "720p".into(),
                codec: Codec::H264,
                audio_codec: None,
                width: 1280,
                height: 720,
                fps: Some(30.0),
                bitrate_kbps: 2800,
                audio_kbps: None,
                file_path: out_path,
                size_bytes: Some(18),
            }],
            poster_path: None,
            storyboard_sprite_path: None,
            storyboard_vtt_path: None,
        })
    }

    async fn concat_chunk_rungs(
        &self,
        req: ConcatChunksRequest,
        _cancel: CancellationToken,
    ) -> CoreResult<Vec<EncodedTrack>> {
        assert!(req.include_audio);
        assert!(req.output_dir.join("audio.m4a").is_file());
        tokio::fs::create_dir_all(&req.output_dir).await.unwrap();

        let rung = &req.rungs[0];
        let mut combined = Vec::new();
        for rel in &rung.chunk_rel_paths {
            let bytes = tokio::fs::read(req.chunks_root_dir.join(rel))
                .await
                .unwrap();
            let s = String::from_utf8_lossy(&bytes).to_string();
            self.concat_saw_chunks.lock().unwrap().push(s.clone());
            combined.extend_from_slice(bytes.as_slice());
        }
        let out_path = req
            .output_dir
            .join(format!("video_{}.mp4", rung.profile_name));
        tokio::fs::write(&out_path, &combined).await.unwrap();
        Ok(vec![EncodedTrack {
            profile_name: rung.profile_name.clone(),
            codec: rung.codec,
            audio_codec: Some(AudioCodec::Aac),
            width: rung.width,
            height: rung.height,
            fps: rung.fps.map(f64::from),
            bitrate_kbps: rung.bitrate_kbps,
            audio_kbps: rung.audio_kbps,
            file_path: out_path,
            size_bytes: Some(combined.len() as u64),
        }])
    }
}

#[tokio::test]
async fn distributed_chunk_http_worker_dag_e2e_with_dispatch_bridge_and_security_fencing() {
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
    let dir = TempDir::new().unwrap();
    let dispatcher = Arc::new(RecordingDispatcher::default());

    let (mut state, metadata, storage, _) = setup_control_plane_with_cfg(&dir, |cfg| {
        cfg.storage.delete_raw_after_ready = false;
        cfg.transcoder.encryption_mode = "none".into();
        cfg.transcoder.distributed_chunking = true;
        cfg.transcoder.distributed_split_min_secs = 10;
        cfg.transcoder.profiles = vec!["720p".into()];
    })
    .await;
    state.dispatch_bridge = Arc::clone(&dispatcher) as Arc<dyn JobDispatcherPort>;
    let app = build_control_plane_router(state.clone(), None);

    let root_job_id = seed_queued_job(
        &state,
        storage.as_ref(),
        "vid_http_dist",
        Some("https://hooks.example.test/http-dist"),
        3,
        b"distributed-http-raw-source",
    )
    .await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cp_url = format!("http://{addr}");
    let _cp_url_env = WorkerEnvGuard::set(&[("STREAM_CONTROL_PLANE_URL", Some(&cp_url))]);
    let server_handle = tokio::spawn(async move {
        axum::serve(listener, app.clone()).await.unwrap();
    });

    let transcoder = Arc::new(DistributedStubTranscoder::new());
    let staging_a = dir.path().join("http-worker-a");
    let staging_b = dir.path().join("http-worker-b");
    std::fs::create_dir_all(&staging_a).unwrap();
    std::fs::create_dir_all(&staging_b).unwrap();

    let client_a = Arc::new(
        HttpWorkerControlClient::new(format!("http://{addr}"), Some(WORKER_SECRET.to_string()))
            .unwrap()
            .with_worker_id("http-dist-a")
            .with_retry_after_secs(0),
    );
    let client_b = Arc::new(
        HttpWorkerControlClient::new(format!("http://{addr}"), Some(WORKER_SECRET.to_string()))
            .unwrap()
            .with_worker_id("http-dist-b")
            .with_retry_after_secs(0),
    );

    let runner_a = MediaPipelineRunner::new(
        client_a,
        Arc::new(StubInspector),
        Arc::clone(&transcoder) as Arc<dyn TranscodeEngine>,
        Arc::new(StubPackager),
        MediaRunnerConfig {
            worker_id: "http-dist-a".into(),
            executor_kind: "remote_http".into(),
            raw_staging_dir: staging_a,
            retry_after_secs: 0,
            ..Default::default()
        },
    );
    let runner_b = MediaPipelineRunner::new(
        client_b,
        Arc::new(StubInspector),
        Arc::clone(&transcoder) as Arc<dyn TranscodeEngine>,
        Arc::new(StubPackager),
        MediaRunnerConfig {
            worker_id: "http-dist-b".into(),
            executor_kind: "remote_http".into(),
            raw_staging_dir: staging_b,
            retry_after_secs: 0,
            ..Default::default()
        },
    );

    // Phase 1: Worker A claims and executes root job -> /fanout enqueues 3 chunk jobs & wakes DispatchBridge
    let executed_root = runner_a
        .execute_next(CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(executed_root.as_deref(), Some(root_job_id.as_str()));

    let fanned_dispatches = dispatcher.take_job_ids();
    assert_eq!(
        fanned_dispatches.len(),
        3,
        "DispatchBridge must wake for all 3 chunk sub-jobs: {fanned_dispatches:?}"
    );
    assert_eq!(
        metadata.get_video("vid_http_dist").await.unwrap().status,
        VideoStatus::Processing
    );

    // Security fencing check on HTTP endpoints before running chunks:
    // Claim chunk 0 directly with a test worker and probe cross-video + stale-lease guards
    let http = reqwest::Client::new();
    let probe_claim = http
        .post(format!("http://{addr}/v1/internal/workers/jobs/claim"))
        .bearer_auth(WORKER_SECRET)
        .json(&serde_json::json!({
            "worker_id": "sec-probe-worker",
            "job_id": fanned_dispatches[0],
            "lease_secs": 30
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(probe_claim.status(), StatusCode::OK);
    let probe_manifest: WorkerJobManifest = probe_claim.json().await.unwrap();
    assert_eq!(probe_manifest.job_kind, "chunk");
    assert_eq!(probe_manifest.chunk_index, Some(0));

    // Cross-video key in /presign-downloads MUST return 403 Forbidden
    let xvid_dl = http
        .post(format!(
            "http://{addr}/v1/internal/workers/jobs/{}/presign-downloads",
            probe_manifest.job_id
        ))
        .bearer_auth(&probe_manifest.lease_token)
        .json(&serde_json::json!({
            "keys": ["videos/other_video/tmp_chunks/chunk_0000.mkv"]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(xvid_dl.status(), StatusCode::FORBIDDEN);

    // Cross-video key in /chunk-complete MUST return 403 Forbidden
    let xvid_cc = http
        .post(format!(
            "http://{addr}/v1/internal/workers/jobs/{}/chunk-complete",
            probe_manifest.job_id
        ))
        .bearer_auth(&probe_manifest.lease_token)
        .json(&WorkerChunkCompleteRequest {
            chunk_index: 0,
            tracks: vec![stream_core::ChunkOutputTrack {
                profile_name: "720p".into(),
                object_key: "videos/other_video/tmp_chunks/out_0000/video_720p.mp4".into(),
                width: 1280,
                height: 720,
                bitrate_kbps: 2800,
                fps: Some(30),
                fps_rational: None,
            }],
            stage_timings_ms: HashMap::new(),
            worker_id: Some("sec-probe-worker".into()),
            attempt: Some(1),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(xvid_cc.status(), StatusCode::FORBIDDEN);

    // Stale attempt in /chunk-complete MUST return 409 Conflict
    let stale_cc = http
        .post(format!(
            "http://{addr}/v1/internal/workers/jobs/{}/chunk-complete",
            probe_manifest.job_id
        ))
        .bearer_auth(&probe_manifest.lease_token)
        .json(&WorkerChunkCompleteRequest {
            chunk_index: 0,
            tracks: vec![],
            stage_timings_ms: HashMap::new(),
            worker_id: Some("sec-probe-worker".into()),
            attempt: Some(99),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(stale_cc.status(), StatusCode::CONFLICT);

    // Cross-video /fanout guard using stale/wrong path on probe job
    let bad_fanout = http
        .post(format!(
            "http://{addr}/v1/internal/workers/jobs/{}/fanout",
            probe_manifest.job_id
        ))
        .bearer_auth(&probe_manifest.lease_token)
        .json(&WorkerChunkFanoutRequest {
            chunks: vec![stream_core::ChunkFanoutItem {
                chunk_index: 0,
                chunk_source_key: "videos/other_video/tmp_chunks/chunk_0000.mkv".into(),
                chunk_meta_json: "{}".into(),
            }],
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_fanout.status(), StatusCode::FORBIDDEN);

    // Release probe lease cleanly and verify video remains Processing
    let rel_res = http
        .post(format!(
            "http://{addr}/v1/internal/workers/jobs/{}/release",
            probe_manifest.job_id
        ))
        .bearer_auth(&probe_manifest.lease_token)
        .json(&serde_json::json!({ "reason": "probe done" }))
        .send()
        .await
        .unwrap();
    assert_eq!(rel_res.status(), StatusCode::OK);
    assert_eq!(
        metadata.get_video("vid_http_dist").await.unwrap().status,
        VideoStatus::Processing
    );

    // Phase 2 & 3: Drive HTTP workers A and B until video reaches Ready (includes transient chunk_0001 retry!)
    for step in 0..20 {
        if metadata.get_video("vid_http_dist").await.unwrap().status == VideoStatus::Ready {
            break;
        }
        let res = if step % 2 == 0 {
            runner_a.execute_next(CancellationToken::new()).await
        } else {
            runner_b.execute_next(CancellationToken::new()).await
        };
        if let Err(err) = res {
            // Transient chunk_0001 error keeps video in Processing (NEVER reverts to Queued!)
            assert!(err.to_string().contains("transient HTTP chunk_0001 error"));
            assert_eq!(
                metadata.get_video("vid_http_dist").await.unwrap().status,
                VideoStatus::Processing
            );
        }
    }

    let vid_done = metadata.get_video("vid_http_dist").await.unwrap();
    assert_eq!(vid_done.status, VideoStatus::Ready);
    assert_eq!(vid_done.progress_pct, 100);

    // DispatchBridge must have fired 1 more time for the stitch job!
    let stitch_dispatches = dispatcher.take_job_ids();
    assert_eq!(
        stitch_dispatches.len(),
        1,
        "DispatchBridge must wake once for stitch job: {stitch_dispatches:?}"
    );

    // Verify chunk_0001 retried once, chunks 0 and 2 ran once, and stitch concatenated chunks 0, 1, 2 in order
    let seen_chunks = transcoder.chunk_inputs_seen.lock().unwrap().clone();
    assert_eq!(
        seen_chunks.len(),
        4,
        "3 chunks + 1 retry = 4 executions: {seen_chunks:?}"
    );
    let concat_seen = transcoder.concat_saw_chunks.lock().unwrap().clone();
    assert_eq!(
        concat_seen,
        vec![
            "encoded-raw-chunk-0",
            "encoded-raw-chunk-1",
            "encoded-raw-chunk-2"
        ]
    );

    // Verify CMAF + poster exist and tmp_chunks/ was completely cleaned up after stitch!
    assert!(storage
        .stat(&StorageKeys::cmaf_master_hls("vid_http_dist").unwrap())
        .await
        .is_ok());
    assert!(storage
        .stat(&StorageKeys::poster_thumbnail("vid_http_dist").unwrap())
        .await
        .is_ok());
    for idx in 0..3u32 {
        assert!(
            storage
                .stat(
                    &StorageKeys::chunk_intermediate(
                        "vid_http_dist",
                        &format!("chunk_{idx:04}.mkv")
                    )
                    .unwrap()
                )
                .await
                .is_err(),
            "chunk_{idx:04}.mkv must be deleted after stitch"
        );
        assert!(
            storage
                .stat(
                    &StorageKeys::chunk_intermediate(
                        "vid_http_dist",
                        &format!("out_{idx:04}/video_720p.mp4")
                    )
                    .unwrap()
                )
                .await
                .is_err(),
            "out_{idx:04}/video_720p.mp4 must be deleted after stitch"
        );
    }
    assert!(storage
        .stat(&StorageKeys::chunk_intermediate("vid_http_dist", "audio.m4a").unwrap())
        .await
        .is_err());

    server_handle.abort();
}

#[tokio::test]
async fn distributed_chunk_http_validation_guards_and_runtime_policy_disable_toggle() {
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
    let dir = TempDir::new().unwrap();
    let (state, metadata, storage, app) = setup_control_plane_with_cfg(&dir, |cfg| {
        cfg.transcoder.encryption_mode = "none".into();
        cfg.transcoder.distributed_chunking = true;
        cfg.transcoder.distributed_split_min_secs = 10;
    })
    .await;

    // 1. RuntimePolicy disabling distributed_chunking MUST override static config = true
    let mut policy = state.runtime_policy.get().await;
    policy.media.distributed_chunking = false;
    metadata.upsert_runtime_policy(&policy).await.unwrap();

    let root_job_id = seed_queued_job(
        &state,
        storage.as_ref(),
        "vid_http_guards",
        None,
        3,
        b"raw-src",
    )
    .await;
    let claim_root_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "guard-w".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_root_res.status(), StatusCode::OK);
    let root_manifest: WorkerJobManifest = serde_json::from_slice(
        &claim_root_res
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert!(
        !root_manifest.transcode.distributed_chunking,
        "RuntimePolicy.media.distributed_chunking = false must disable distributed_chunking even when static config is true"
    );

    // 2. Calling /chunk-complete on a 'full' job MUST fail with 400 Bad Request
    let wrong_kind_cc = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "/v1/internal/workers/jobs/{root_job_id}/chunk-complete"
                ))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", root_manifest.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerChunkCompleteRequest {
                        chunk_index: 0,
                        tracks: vec![stream_core::ChunkOutputTrack {
                            profile_name: "720p".into(),
                            object_key: StorageKeys::chunk_intermediate(
                                "vid_http_guards",
                                "out_0000/video_720p.mp4",
                            )
                            .unwrap(),
                            width: 1280,
                            height: 720,
                            bitrate_kbps: 2800,
                            fps: Some(30),
                            fps_rational: None,
                        }],
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong_kind_cc.status(), StatusCode::BAD_REQUEST);

    // 3. Duplicate chunk_index in /fanout MUST fail with 400 Bad Request
    let dup_fanout_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{root_job_id}/fanout"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", root_manifest.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerChunkFanoutRequest {
                        chunks: vec![
                            stream_core::ChunkFanoutItem {
                                chunk_index: 0,
                                chunk_source_key: StorageKeys::chunk_intermediate(
                                    "vid_http_guards",
                                    "chunk_0000.mkv",
                                )
                                .unwrap(),
                                chunk_meta_json: "{}".into(),
                            },
                            stream_core::ChunkFanoutItem {
                                chunk_index: 0,
                                chunk_source_key: StorageKeys::chunk_intermediate(
                                    "vid_http_guards",
                                    "chunk_0001.mkv",
                                )
                                .unwrap(),
                                chunk_meta_json: "{}".into(),
                            },
                        ],
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_fanout_res.status(), StatusCode::BAD_REQUEST);

    // 4. Valid /fanout creates chunk 0; then test chunk_index mismatch, empty tracks, and traversal profile_name
    let valid_fanout_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{root_job_id}/fanout"))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", root_manifest.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerChunkFanoutRequest {
                        chunks: vec![stream_core::ChunkFanoutItem {
                            chunk_index: 0,
                            chunk_source_key: StorageKeys::chunk_intermediate(
                                "vid_http_guards",
                                "chunk_0000.mkv",
                            )
                            .unwrap(),
                            chunk_meta_json: "{}".into(),
                        }],
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(valid_fanout_res.status(), StatusCode::OK);
    let fanout_json: Value = serde_json::from_slice(
        &valid_fanout_res
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    let chunk0_id = fanout_json["chunk_job_ids"][0]
        .as_str()
        .unwrap()
        .to_string();

    let claim_c0_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "worker_id": "guard-c0",
                        "job_id": chunk0_id,
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_c0_res.status(), StatusCode::OK);
    let c0_manifest: WorkerJobManifest =
        serde_json::from_slice(&claim_c0_res.into_body().collect().await.unwrap().to_bytes())
            .unwrap();

    // chunk_index mismatch (1 != Some(0)) -> 400 Bad Request
    let mismatch_cc = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "/v1/internal/workers/jobs/{chunk0_id}/chunk-complete"
                ))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", c0_manifest.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerChunkCompleteRequest {
                        chunk_index: 1,
                        tracks: vec![stream_core::ChunkOutputTrack {
                            profile_name: "720p".into(),
                            object_key: StorageKeys::chunk_intermediate(
                                "vid_http_guards",
                                "out_0000/video_720p.mp4",
                            )
                            .unwrap(),
                            width: 1280,
                            height: 720,
                            bitrate_kbps: 2800,
                            fps: Some(30),
                            fps_rational: None,
                        }],
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mismatch_cc.status(), StatusCode::BAD_REQUEST);

    // empty tracks -> 400 Bad Request
    let empty_tracks_cc = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "/v1/internal/workers/jobs/{chunk0_id}/chunk-complete"
                ))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", c0_manifest.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerChunkCompleteRequest {
                        chunk_index: 0,
                        tracks: vec![],
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(empty_tracks_cc.status(), StatusCode::BAD_REQUEST);

    // invalid profile_name traversal -> 400 Bad Request
    let bad_profile_cc = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "/v1/internal/workers/jobs/{chunk0_id}/chunk-complete"
                ))
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", c0_manifest.lease_token),
                )
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerChunkCompleteRequest {
                        chunk_index: 0,
                        tracks: vec![stream_core::ChunkOutputTrack {
                            profile_name: "../escape".into(),
                            object_key: StorageKeys::chunk_intermediate(
                                "vid_http_guards",
                                "out_0000/video_720p.mp4",
                            )
                            .unwrap(),
                            width: 1280,
                            height: 720,
                            bitrate_kbps: 2800,
                            fps: Some(30),
                            fps_rational: None,
                        }],
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_profile_cc.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn worker_protocol_blocks_forwarded_host_spoofing_and_master_key_fallback() {
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
    let dir = TempDir::new().unwrap();
    let (state, _metadata, storage, app) = setup_control_plane(&dir, true, "none").await;

    let _job_id = seed_queued_job(
        &state,
        storage.as_ref(),
        "vid_xff_sec",
        None,
        3,
        b"raw-xff-bytes",
    )
    .await;

    // 1. SEC-07: Untrusted peer X-Forwarded-Host must never appear in claimed worker URLs.
    let mut claim_req = Request::builder()
        .method(Method::POST)
        .uri("/v1/internal/workers/jobs/claim")
        .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-forwarded-host", "attacker.evil")
        .header("x-forwarded-proto", "https")
        .body(Body::from(
            serde_json::to_vec(&WorkerCapabilities {
                worker_id: "worker-xff".into(),
                ..Default::default()
            })
            .unwrap(),
        ))
        .unwrap();
    claim_req
        .extensions_mut()
        .insert(axum::extract::ConnectInfo::<std::net::SocketAddr>(
            "203.0.113.99:4444".parse().unwrap(),
        ));
    let claim_res = app.clone().oneshot(claim_req).await.unwrap();
    assert_eq!(claim_res.status(), StatusCode::OK);
    let body_text = String::from_utf8(
        claim_res
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        !body_text.contains("attacker.evil"),
        "untrusted X-Forwarded-Host must not inject attacker host into worker URLs: {body_text}"
    );

    // 2. SEC-09: STREAM_MASTER_KEY alone must NOT authenticate /v1/internal/workers/*.
    std::env::remove_var("STREAM_WORKER_CONTROL_TOKEN");
    std::env::remove_var("STREAM_DISPATCH_WEBHOOK_SECRET");
    let master_secret = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";
    std::env::set_var("STREAM_MASTER_KEY", master_secret);
    let master_claim = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header(header::AUTHORIZATION, format!("Bearer {master_secret}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    std::env::remove_var("STREAM_MASTER_KEY");
    assert_eq!(master_claim.status(), StatusCode::UNAUTHORIZED);

    // 3. SEC-09: Short HMAC secrets rejected on mint_job_token.
    let short_res = mint_job_token(
        "too-short",
        &SignedJobClaims {
            job_id: "j1".into(),
            video_id: "v1".into(),
            tenant_id: None,
            exp_unix: Utc::now().timestamp() + 300,
            worker_id: Some("w1".into()),
            attempt: Some(1),
            dispatch_generation: None,
        },
    );
    assert!(
        short_res.is_err(),
        "mint_job_token must reject < 32-byte secrets"
    );
}

#[tokio::test]
async fn control_secret_callbacks_require_attempt_and_cancel_preserves_cleanup_owner() {
    let _env_lock = ENV_LOCK.lock().await;
    let _env = WorkerEnvGuard::with_control_token(Some(WORKER_SECRET));
    let dir = TempDir::new().unwrap();
    let (state, metadata, storage, app) = setup_control_plane(&dir, true, "none").await;

    let job_id = seed_queued_job(&state, storage.as_ref(), "vid_r3_cs", None, 3, b"raw-r3").await;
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
                        worker_id: "cs-worker-1".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_res.status(), StatusCode::OK);
    let manifest: WorkerJobManifest =
        serde_json::from_slice(&claim_res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(manifest.attempt, 1);

    let job_token = manifest.lease_token.clone();

    // Shared ControlSecret MUST be rejected (401) on per-job routes (/progress, /stage-timing);
    // only lease-bound job_token is accepted, and stale attempt / cross-worker mismatches fail 409.
    let prog_ctrl = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/progress"))
                .header(header::AUTHORIZATION, format!("Bearer {WORKER_SECRET}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "progress_pct": 25,
                        "stage_detail": "transcoding",
                        "worker_id": "cs-worker-1",
                        "attempt": manifest.attempt
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(prog_ctrl.status(), StatusCode::UNAUTHORIZED);

    let prog_stale_attempt = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/progress"))
                .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "progress_pct": 25,
                        "stage_detail": "transcoding",
                        "worker_id": "cs-worker-1",
                        "attempt": 99
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(prog_stale_attempt.status(), StatusCode::CONFLICT);

    let prog_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/progress"))
                .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "progress_pct": 30,
                        "stage_detail": "transcoding",
                        "worker_id": "cs-worker-1",
                        "attempt": manifest.attempt
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(prog_ok.status(), StatusCode::OK);

    let timing_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/stage-timing"))
                .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "stage": "probe",
                        "elapsed_ms": 42,
                        "worker_id": "cs-worker-1",
                        "attempt": manifest.attempt
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(timing_ok.status(), StatusCode::OK);

    // Admin cancelling a leased job preserves claimed_by so cleanup { cancel: true } succeeds (200)
    // and stale-attempt callers still get 409.
    let cancelled = metadata
        .cancel_admin_job(&job_id, Utc::now())
        .await
        .unwrap();
    assert_eq!(cancelled.status, "cancelled");
    assert_eq!(cancelled.claimed_by.as_deref(), Some("cs-worker-1"));

    let bad_cleanup = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/cleanup"))
                .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "cancel": true,
                        "cmaf_only": false,
                        "worker_id": "cs-worker-1",
                        "attempt": 99
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_cleanup.status(), StatusCode::CONFLICT);

    let ok_cleanup = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/internal/workers/jobs/{job_id}/cleanup"))
                .header(header::AUTHORIZATION, format!("Bearer {job_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "cancel": true,
                        "cmaf_only": false,
                        "attempt": manifest.attempt
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_cleanup.status(), StatusCode::OK);
}
