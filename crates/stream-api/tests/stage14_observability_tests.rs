use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use stream_api::{
    build_router, AppState, BoundedManifestCache, BoundedReadyStatusCache, IdempotencyLockPool,
    PrometheusMetricsRecorder, TokenBucketRateLimiter,
};
use stream_core::{
    AllowAllAuthPolicy, AppConfig, CancellationRegistry, CoreError, CoreResult, DetectedEncoder,
    IdempotencyRecord, ManifestMode, MediaCapabilities, MetadataStore, NoopDiagnosticsLogStore,
    NoopEdgeUrlSigner, NoopJobDispatcher, Rendition, StorageBackend, StorageKeys, UploadPartRecord,
    UploadSession, VideoAsset, VideoStatus, WebhookOutboxEntry,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::OpenDalStorage;
use tempfile::TempDir;
use tower::ServiceExt;

#[derive(Clone, Copy, PartialEq, Eq)]
enum HealthMode {
    Ok,
    Fail,
    Hang,
}

struct ConfigurableHealthMeta {
    inner: SqliteMetadataStore,
    mode: Arc<AtomicU8>,
}

impl ConfigurableHealthMeta {
    fn set_mode(&self, mode: HealthMode) {
        let raw = match mode {
            HealthMode::Ok => 0,
            HealthMode::Fail => 1,
            HealthMode::Hang => 2,
        };
        self.mode.store(raw, Ordering::SeqCst);
    }
}

#[async_trait]
impl MetadataStore for ConfigurableHealthMeta {
    async fn create_video(&self, asset: &VideoAsset, upload: &UploadSession) -> CoreResult<()> {
        self.inner.create_video(asset, upload).await
    }
    async fn get_video(&self, video_id: &str) -> CoreResult<VideoAsset> {
        self.inner.get_video(video_id).await
    }
    async fn list_videos(&self, limit: u32, offset: u32) -> CoreResult<Vec<VideoAsset>> {
        self.inner.list_videos(limit, offset).await
    }
    async fn transition_video_status(
        &self,
        video_id: &str,
        next: VideoStatus,
        progress_pct: Option<u8>,
        error_message: Option<&str>,
    ) -> CoreResult<()> {
        self.inner
            .transition_video_status(video_id, next, progress_pct, error_message)
            .await
    }
    async fn set_video_metadata(
        &self,
        video_id: &str,
        duration_secs: f64,
        width: u32,
        height: u32,
        has_dash: bool,
    ) -> CoreResult<()> {
        self.inner
            .set_video_metadata(video_id, duration_secs, width, height, has_dash)
            .await
    }
    async fn save_renditions(&self, video_id: &str, renditions: &[Rendition]) -> CoreResult<()> {
        self.inner.save_renditions(video_id, renditions).await
    }
    async fn get_renditions(&self, video_id: &str) -> CoreResult<Vec<Rendition>> {
        self.inner.get_renditions(video_id).await
    }
    async fn get_upload_session(&self, upload_id: &str) -> CoreResult<UploadSession> {
        self.inner.get_upload_session(upload_id).await
    }
    async fn get_upload_by_video(&self, video_id: &str) -> CoreResult<Option<UploadSession>> {
        self.inner.get_upload_by_video(video_id).await
    }
    async fn update_upload_offset(
        &self,
        upload_id: &str,
        bytes_received: u64,
        completed_at: Option<chrono::DateTime<chrono::Utc>>,
    ) -> CoreResult<()> {
        self.inner
            .update_upload_offset(upload_id, bytes_received, completed_at)
            .await
    }
    async fn acquire_upload_writer(
        &self,
        upload_id: &str,
        expected_offset: u64,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()> {
        self.inner
            .acquire_upload_writer(upload_id, expected_offset, writer_token, lease_secs)
            .await
    }
    async fn renew_upload_writer(
        &self,
        upload_id: &str,
        writer_token: &str,
        lease_secs: i64,
    ) -> CoreResult<()> {
        self.inner
            .renew_upload_writer(upload_id, writer_token, lease_secs)
            .await
    }
    async fn record_upload_chunk(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()> {
        self.inner
            .record_upload_chunk(upload_id, writer_token, expected_offset, new_offset, part)
            .await
    }
    async fn commit_upload_chunk_and_release(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        completed_at: Option<chrono::DateTime<chrono::Utc>>,
        part: Option<&UploadPartRecord>,
    ) -> CoreResult<()> {
        self.inner
            .commit_upload_chunk_and_release(
                upload_id,
                writer_token,
                expected_offset,
                new_offset,
                completed_at,
                part,
            )
            .await
    }
    async fn release_upload_writer(&self, upload_id: &str, writer_token: &str) -> CoreResult<()> {
        self.inner
            .release_upload_writer(upload_id, writer_token)
            .await
    }
    async fn mark_upload_expired(&self, upload_id: &str, writer_token: &str) -> CoreResult<()> {
        self.inner
            .mark_upload_expired(upload_id, writer_token)
            .await
    }
    async fn list_upload_parts(&self, upload_id: &str) -> CoreResult<Vec<UploadPartRecord>> {
        self.inner.list_upload_parts(upload_id).await
    }
    async fn find_expired_uploads(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> CoreResult<Vec<UploadSession>> {
        self.inner.find_expired_uploads(older_than, limit).await
    }
    async fn get_idempotency_record(
        &self,
        tenant_scope: &str,
        idempotency_key: &str,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        self.inner
            .get_idempotency_record(tenant_scope, idempotency_key)
            .await
    }
    async fn put_idempotency_record(&self, record: &IdempotencyRecord) -> CoreResult<()> {
        self.inner.put_idempotency_record(record).await
    }
    async fn create_video_idempotent(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: &IdempotencyRecord,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        self.inner
            .create_video_idempotent(asset, upload, idempotency)
            .await
    }
    async fn enqueue_webhook_outbox(&self, entry: &WebhookOutboxEntry) -> CoreResult<()> {
        self.inner.enqueue_webhook_outbox(entry).await
    }
    async fn health_check(&self) -> CoreResult<()> {
        match self.mode.load(Ordering::SeqCst) {
            0 => self.inner.health_check().await,
            1 => Err(CoreError::Database("simulated connection lost".into())),
            _ => {
                tokio::time::sleep(Duration::from_secs(5)).await;
                Ok(())
            }
        }
    }
}

async fn setup(
    mut config: AppConfig,
) -> (TempDir, AppState, Arc<ConfigurableHealthMeta>, axum::Router) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("stage14.db");
    let storage_root = dir.path().join("storage");
    config.storage.local_root = storage_root.to_string_lossy().into_owned();
    config.database.url = format!("sqlite://{}?mode=rwc", db_path.display());

    let sqlite = SqliteMetadataStore::connect_and_migrate(&config.database.url)
        .await
        .unwrap();
    let queue = Arc::new(SqliteJobQueue::new(sqlite.pool().clone()));
    let meta = Arc::new(ConfigurableHealthMeta {
        inner: sqlite,
        mode: Arc::new(AtomicU8::new(0)),
    });
    let storage: Arc<dyn StorageBackend> =
        Arc::new(OpenDalStorage::from_config(&config.storage).await.unwrap());
    let rate_limiter = Arc::new(TokenBucketRateLimiter::from_config(&config.server));
    let streams_rate_limiter =
        Arc::new(TokenBucketRateLimiter::streams_from_config(&config.server));
    let state = AppState {
        config,
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(
            Arc::clone(&storage),
            "local",
        )),
        storage,
        metadata: meta.clone(),
        queue,
        auth: Arc::new(AllowAllAuthPolicy),
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus: Arc::new(stream_core::InProcessControlBus::default()),
        runtime_policy: stream_api::RuntimePolicyCache::default(),
        dispatch_bridge: Arc::new(NoopJobDispatcher),
        capabilities: MediaCapabilities {
            ffmpeg_available: true,
            ffprobe_available: true,
            shaka_available: false,
            encoder: DetectedEncoder::VideoToolbox,
            supports_hw_scale: false,
        },
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter,
        streams_rate_limiter,
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: None,
        metrics: Arc::new(PrometheusMetricsRecorder::new()),
        shutting_down: Arc::new(AtomicBool::new(false)),
    };
    let router = build_router(state.clone(), None);
    (dir, state, meta, router)
}

#[tokio::test]
async fn healthz_live_and_ready_handle_drain_db_failure_and_timeout() {
    let mut cfg = AppConfig::default();
    cfg.server.readiness_timeout_ms = 50;
    let (_dir, state, meta, router) = setup(cfg).await;

    // 1. Healthy live + ready -> 200 OK
    let live = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz/live")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(live.status(), StatusCode::OK);

    let ready = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&ready.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["status"], "ready");
    assert_eq!(body["database"], "ok");

    // 2. DB error -> ready is 503 ("error"), live stays 200.
    meta.set_mode(HealthMode::Fail);
    let unready = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unready.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value =
        serde_json::from_slice(&unready.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["database"], "error");

    let live_during_db_err = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz/live")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(live_during_db_err.status(), StatusCode::OK);

    // 3. DB hang -> ready times out at 50ms -> 503 ("timeout").
    meta.set_mode(HealthMode::Hang);
    let timed_out = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(timed_out.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value =
        serde_json::from_slice(&timed_out.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["database"], "timeout");

    // 4. Graceful drain flag -> ready is immediately 503 ("draining"), live stays 200.
    meta.set_mode(HealthMode::Ok);
    state.shutting_down.store(true, Ordering::SeqCst);
    let draining = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(draining.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value =
        serde_json::from_slice(&draining.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["status"], "draining");
    assert_eq!(body["database"], "skipped");

    let live_during_drain = router
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz/live")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(live_during_drain.status(), StatusCode::OK);
}

#[tokio::test]
async fn prometheus_metrics_records_http_cache_rate_limit_and_uploads_and_enforces_token() {
    let mut cfg = AppConfig::default();
    cfg.server.rate_limit_rps = 1;
    cfg.server.rate_limit_burst = 3;
    cfg.observability.metrics_auth_token = Some("scrape-token-secret".into());
    let (_dir, state, _meta, router) = setup(cfg).await;

    // Seed a Ready video with master.m3u8 so stream delivery populates ready_status + manifest caches.
    let mut asset = VideoAsset::new_vod("vid-metrics", None, Some("clip.mp4".into()), None);
    asset.manifest_mode = ManifestMode::Vod;
    asset.status = VideoStatus::Ready;
    asset.progress_pct = 100;
    asset.hls_master_key = Some(StorageKeys::cmaf_master_hls("vid-metrics").unwrap());
    let now = chrono::Utc::now();
    let upload = UploadSession {
        id: "up-metrics".to_string(),
        video_id: "vid-metrics".to_string(),
        target_key: "videos/vid-metrics/raw.mp4".to_string(),
        storage_upload_id: None,
        total_bytes: 4,
        received_bytes: 0,
        completed: false,
        created_at: now,
        updated_at: now,
    };
    state.metadata.create_video(&asset, &upload).await.unwrap();
    state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-metrics").unwrap(),
            axum::body::Bytes::from_static(b"#EXTM3U\n#EXT-X-VERSION:6\n"),
        )
        .await
        .unwrap();

    // Two stream requests -> first misses caches, second hits both caches.
    for _ in 0..2 {
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/streams/vid-metrics/master.m3u8")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    // Create + PUT upload (2 requests) then hit rate-limit burst on 4th control-plane call.
    let create_req = json!({
        "upload_length": 4,
        "title": "metrics upload",
        "filename": "m.mp4"
    });
    let created = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(create_req.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    let created_json: Value =
        serde_json::from_slice(&created.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let upload_id = created_json["upload_id"].as_str().unwrap();

    let put_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("/v1/uploads/{upload_id}"))
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .body(Body::from("abcd"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_res.status(), StatusCode::OK);

    // Exhaust burst (3rd + 4th GET /v1/videos -> at least one 429).
    let mut saw_429 = false;
    for _ in 0..4 {
        let r = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/videos")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        if r.status() == StatusCode::TOO_MANY_REQUESTS {
            saw_429 = true;
            break;
        }
    }
    assert!(saw_429, "expected control-plane rate limit 429");

    // Unauthenticated, wrong token, and non-Bearer scheme on /metrics -> 401
    let unauth_metrics = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_metrics.status(), StatusCode::UNAUTHORIZED);

    let wrong_tok = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/metrics")
                .header(header::AUTHORIZATION, "Bearer wrong-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong_tok.status(), StatusCode::UNAUTHORIZED);

    let basic_auth = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/metrics")
                .header(header::AUTHORIZATION, "Basic dXNlcjpwYXNz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(basic_auth.status(), StatusCode::UNAUTHORIZED);

    // Missing stream artifact (404) should NOT inflate storage_errors_total.
    let missing_artifact = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-metrics/v_360p/missing.m4s")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_artifact.status(), StatusCode::NOT_FOUND);

    // Valid bearer token -> 200 OK with Prometheus 0.0.4 exposition.
    let metrics_res = router
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/metrics")
                .header(header::AUTHORIZATION, "Bearer scrape-token-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(metrics_res.status(), StatusCode::OK);
    assert_eq!(
        metrics_res
            .headers()
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "text/plain; version=0.0.4; charset=utf-8"
    );
    let body = String::from_utf8(
        metrics_res
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();

    assert!(
        body.contains("http_requests_total{route=\"/streams/{id}/master.m3u8\",status=\"200\"} 2")
    );
    assert!(body.contains("stream_cache_hits_total{cache=\"ready_status\",result=\"miss\"} 1"));
    // 2nd master.m3u8 request + missing.m4s request both hit ReadyStatusCache
    assert!(body.contains("stream_cache_hits_total{cache=\"ready_status\",result=\"hit\"} 2"));
    assert!(body.contains("stream_cache_hits_total{cache=\"manifest\",result=\"miss\"} 1"));
    assert!(body.contains("stream_cache_hits_total{cache=\"manifest\",result=\"hit\"} 1"));
    assert!(body.contains("uploads_bytes_total{method=\"put\"} 4"));
    assert!(body.contains("rate_limit_rejected_total{scope=\"ip\"} 1"));
    assert!(!body.contains("storage_errors_total{op=\"stat\"}"));
}

#[tokio::test]
async fn metrics_disabled_returns_not_found() {
    let mut cfg = AppConfig::default();
    cfg.observability.metrics_enabled = false;
    let (_dir, _state, _meta, router) = setup(cfg).await;

    let res = router
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn tus_uploads_and_unexpected_artifact_storage_errors_increment_metrics() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("tus_metrics.db");
    let storage_root = dir.path().join("storage");
    let mut cfg = AppConfig::default();
    cfg.storage.local_root = storage_root.to_string_lossy().into_owned();
    cfg.database.url = format!("sqlite://{}?mode=rwc", db_path.display());

    let sqlite = SqliteMetadataStore::connect_and_migrate(&cfg.database.url)
        .await
        .unwrap();
    let queue = Arc::new(SqliteJobQueue::new(sqlite.pool().clone()));
    let meta: Arc<dyn MetadataStore> = Arc::new(sqlite);

    struct FailingArtifactStorage;
    #[async_trait]
    impl StorageBackend for FailingArtifactStorage {
        async fn put_stream(
            &self,
            _key: &str,
            _reader: stream_core::BoxAsyncRead,
        ) -> CoreResult<u64> {
            Ok(0)
        }
        async fn put_bytes(&self, _key: &str, _bytes: axum::body::Bytes) -> CoreResult<()> {
            Ok(())
        }
        async fn open_read(
            &self,
            _key: &str,
            _range: Option<std::ops::RangeInclusive<u64>>,
        ) -> CoreResult<stream_core::ByteStream> {
            Err(CoreError::Storage("backend IO timeout".into()))
        }
        async fn stat(&self, _key: &str) -> CoreResult<stream_core::ObjectMeta> {
            Err(CoreError::Storage("S3 503 SlowDown".into()))
        }
        async fn delete_prefix(&self, _prefix: &str) -> CoreResult<()> {
            Ok(())
        }
        async fn init_upload(
            &self,
            upload_id: &str,
            target_key: &str,
        ) -> CoreResult<stream_core::UploadHandle> {
            Ok(stream_core::UploadHandle {
                upload_id: upload_id.to_string(),
                target_key: target_key.to_string(),
                backend_upload_id: None,
            })
        }
        async fn append_upload_chunk(
            &self,
            _handle: &stream_core::UploadHandle,
            offset: u64,
            mut reader: stream_core::BoxAsyncRead,
        ) -> CoreResult<u64> {
            let n = tokio::io::copy(&mut reader, &mut tokio::io::sink())
                .await
                .map_err(|err| CoreError::Storage(err.to_string()))?;
            Ok(offset.saturating_add(n))
        }
        async fn copy_object(&self, _src_key: &str, _dst_key: &str) -> CoreResult<()> {
            Ok(())
        }
        async fn finalize_upload(
            &self,
            _handle: &stream_core::UploadHandle,
            _target_key: &str,
        ) -> CoreResult<()> {
            Ok(())
        }
        async fn abort_upload(&self, _handle: &stream_core::UploadHandle) -> CoreResult<()> {
            Ok(())
        }
        fn public_url(&self, _key: &str) -> Option<String> {
            None
        }
    }

    let failing_storage: Arc<dyn StorageBackend> = Arc::new(FailingArtifactStorage);
    let state = AppState {
        config: cfg.clone(),
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(
            Arc::clone(&failing_storage),
            "local",
        )),
        storage: failing_storage,
        metadata: meta.clone(),
        queue,
        auth: Arc::new(AllowAllAuthPolicy),
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus: Arc::new(stream_core::InProcessControlBus::default()),
        runtime_policy: stream_api::RuntimePolicyCache::default(),
        dispatch_bridge: Arc::new(NoopJobDispatcher),
        capabilities: MediaCapabilities {
            ffmpeg_available: true,
            ffprobe_available: true,
            shaka_available: false,
            encoder: DetectedEncoder::VideoToolbox,
            supports_hw_scale: false,
        },
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: None,
        metrics: Arc::new(PrometheusMetricsRecorder::new()),
        shutting_down: Arc::new(AtomicBool::new(false)),
    };
    let mut asset = VideoAsset::new_vod("vid-err", None, Some("e.mp4".into()), None);
    asset.manifest_mode = ManifestMode::Vod;
    asset.status = VideoStatus::Ready;
    asset.progress_pct = 100;
    let now = chrono::Utc::now();
    let upload = UploadSession {
        id: "up-err".into(),
        video_id: "vid-err".into(),
        target_key: "videos/vid-err/raw.mp4".into(),
        storage_upload_id: None,
        total_bytes: 5,
        received_bytes: 0,
        completed: false,
        created_at: now,
        updated_at: now,
    };
    state.metadata.create_video(&asset, &upload).await.unwrap();
    let router = build_router(state, None);

    // Perform tus POST + partial PATCH (3 bytes of 5) -> increments uploads_bytes_total{method="tus"} 3
    let tus_create = json!({
        "title": "tus metrics",
        "filename": "t.mp4"
    });
    let tus_created = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "5")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(tus_create.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tus_created.status(), StatusCode::CREATED);
    let created_json: Value =
        serde_json::from_slice(&tus_created.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let tus_uid = created_json["upload_id"].as_str().unwrap();
    let patch_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/v1/uploads/{tus_uid}"))
                .header("tus-resumable", "1.0.0")
                .header("upload-offset", "0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .body(Body::from("hel"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_res.status(), StatusCode::NO_CONTENT);

    let err_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-err/v_360p/init.mp4")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(err_res.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let metrics_res = router
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = String::from_utf8(
        metrics_res
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(body.contains("storage_errors_total{op=\"stat\"} 1"));
    assert!(body.contains("uploads_bytes_total{method=\"tus\"} 3"));
}
