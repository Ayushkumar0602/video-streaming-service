use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use bytes::Bytes;
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use stream_api::{
    build_admin_router, build_router, spawn_api_control_bus_listener, AppState,
    BoundedManifestCache, BoundedReadyStatusCache, HotReloadableAuthPolicy, IdempotencyLockPool,
    PrometheusMetricsRecorder, RuntimePolicyCache, TokenBucketRateLimiter,
};
use stream_core::{
    ApiKeyEntry, AppConfig, AuthMode, BoxAsyncRead, ByteStream, CancellationRegistry, ClusterEvent,
    CoreResult, DetectedEncoder, InProcessControlBus, MediaCapabilities, MetadataStore,
    NoopDiagnosticsLogStore, NoopEdgeUrlSigner, NoopJobDispatcher, ObjectMeta, SecretCipher,
    StorageBackend, StorageBackendKind, StorageKeys, StorageResolver, UploadHandle, UploadSession,
    VideoAsset, VideoStatus,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{ClusterStorageResolver, NoopDevCipher, OpenDalStorage};
use tempfile::TempDir;
use tokio::sync::Barrier;
use tower::ServiceExt;

async fn build_phase3_state(
    auth_mode: AuthMode,
    bootstrap_token: &str,
    storage_override: Option<Arc<dyn StorageBackend>>,
) -> (TempDir, AppState) {
    let dir = TempDir::new().unwrap();
    let web_dir = dir.path().join("web");
    let admin_dir = web_dir.join("admin");
    std::fs::create_dir_all(&admin_dir).unwrap();
    std::fs::write(web_dir.join("index.html"), "<html>ok</html>").unwrap();
    std::fs::write(admin_dir.join("index.html"), "<html>admin</html>").unwrap();

    let mut cfg = AppConfig::default();
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.storage.public_base_url = Some("https://cdn.example.com/media".to_string());
    cfg.security.admin_bootstrap_token = Some(bootstrap_token.to_string());
    cfg.security.public_expose_admin = false;
    cfg.auth.mode = auth_mode;
    if auth_mode == AuthMode::ApiKey {
        cfg.auth.api_keys = vec![ApiKeyEntry {
            key: "sk-initial-static-key".to_string(),
            tenant_id: Some("tenant-a".to_string()),
            roles: vec!["writer".to_string()],
        }];
    }

    let primary_storage = Arc::new(OpenDalStorage::from_config(&cfg.storage).await.unwrap());
    let storage: Arc<dyn StorageBackend> = storage_override.unwrap_or(primary_storage);
    let metadata_store = SqliteMetadataStore::connect_and_migrate("sqlite::memory:")
        .await
        .unwrap();
    let queue = Arc::new(SqliteJobQueue::new(metadata_store.pool().clone()));
    let metadata: Arc<dyn MetadataStore> = Arc::new(metadata_store);
    let cipher: Arc<dyn SecretCipher> = Arc::new(NoopDevCipher);
    let control_bus = Arc::new(InProcessControlBus::default());
    let storage_resolver: Arc<dyn StorageResolver> = Arc::new(
        ClusterStorageResolver::new(
            StorageBackendKind::Local,
            Arc::clone(&storage),
            Arc::clone(&metadata),
            Arc::clone(&cipher),
            Some(Arc::clone(&control_bus) as Arc<dyn stream_core::ClusterControlBus>),
            None,
            true,
            false,
        )
        .await
        .unwrap(),
    );
    let hot_auth = Arc::new(
        HotReloadableAuthPolicy::new(cfg.auth.clone(), metadata.clone(), cipher)
            .await
            .unwrap(),
    );
    let rate_limiter = Arc::new(TokenBucketRateLimiter::from_config(&cfg.server));
    let streams_rate_limiter = Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server));
    let runtime_policy = RuntimePolicyCache::from_config(&cfg);

    let state = AppState {
        config: cfg,
        storage_resolver,
        storage,
        metadata,
        queue,
        auth: hot_auth,
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus,
        runtime_policy,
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
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    (dir, state)
}

async fn read_json(res: axum::response::Response) -> Value {
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn admin_bootstrap_token_never_locks_out_under_api_key_and_admin_redirects_with_security_headers(
) {
    let (dir, state) = build_phase3_state(AuthMode::ApiKey, "boot-secret-9090", None).await;
    let web_dir = dir.path().join("web");
    let public_router = build_router(state.clone(), Some(web_dir.clone()));
    let admin_router = build_admin_router(state.clone(), Some(web_dir));

    // 1. Public listener keeps /admin & /v1/admin hidden (404) when public_expose_admin = false.
    let pub_admin = public_router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/admin/overview")
                .header("x-admin-token", "boot-secret-9090")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pub_admin.status(), StatusCode::NOT_FOUND);

    // 2. Admin listener :9090 redirects GET /admin -> 308 /admin/.
    let redir = admin_router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(redir.status(), StatusCode::PERMANENT_REDIRECT);
    assert_eq!(
        redir
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap(),
        "/admin/"
    );

    // 3. Under auth.mode = "api_key", bootstrap admin token succeeds across all :9090 routes without API key.
    for uri in [
        "/v1/admin/overview",
        "/v1/admin/jobs",
        "/v1/admin/auth/whoami",
        "/v1/admin/auth/keys",
        "/v1/admin/manifest",
        "/v1/storage/profiles",
        "/v1/admin/blueprints/env",
    ] {
        let resp = admin_router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(uri)
                    .header("x-admin-token", "boot-secret-9090")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "expected 200 for {uri} with admin_bootstrap_token under api_key mode"
        );
    }

    // 4. Security headers middleware emits CSP (with cdn.example.com), XFO, X-Content-Type-Options,
    // and ONLY emits HSTS on HTTPS / X-Forwarded-Proto: https.
    let plain_http = public_router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(plain_http
        .headers()
        .get(header::STRICT_TRANSPORT_SECURITY)
        .is_none());
    let csp = plain_http
        .headers()
        .get(header::CONTENT_SECURITY_POLICY)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(csp.contains("https://cdn.example.com"), "csp was: {csp}");
    assert_eq!(
        plain_http
            .headers()
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .unwrap()
            .to_str()
            .unwrap(),
        "nosniff"
    );
    assert_eq!(
        plain_http
            .headers()
            .get(header::X_FRAME_OPTIONS)
            .unwrap()
            .to_str()
            .unwrap(),
        "SAMEORIGIN"
    );

    // Untrusted peer sending X-Forwarded-Proto: https must NOT trick HSTS header emission.
    let untrusted_fwd = public_router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz")
                .header("x-forwarded-proto", "https")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(untrusted_fwd
        .headers()
        .get(header::STRICT_TRANSPORT_SECURITY)
        .is_none());

    // Trusted proxy peer with X-Forwarded-Proto: https emits HSTS cleanly.
    let mut trusted_state = state.clone();
    trusted_state.config.server.trusted_proxies = vec!["10.0.0.0/8".to_string()];
    let trusted_public = build_router(trusted_state, None);
    let mut https_req = Request::builder()
        .method(Method::GET)
        .uri("/healthz")
        .header("x-forwarded-proto", "https")
        .body(Body::empty())
        .unwrap();
    https_req
        .extensions_mut()
        .insert(axum::extract::ConnectInfo::<std::net::SocketAddr>(
            "10.1.2.3:45678".parse().unwrap(),
        ));
    let https_resp = trusted_public.oneshot(https_req).await.unwrap();
    assert!(https_resp
        .headers()
        .get(header::STRICT_TRANSPORT_SECURITY)
        .unwrap()
        .to_str()
        .unwrap()
        .contains("max-age=31536000"));
}

#[tokio::test]
async fn revoked_api_key_is_evicted_immediately_across_control_bus_subscribers() {
    let (_dir, state) = build_phase3_state(AuthMode::ApiKey, "boot-secret-9090", None).await;
    let admin_router = build_admin_router(state.clone(), None);
    let public_router = build_router(state.clone(), None);
    let shutdown = tokio_util::sync::CancellationToken::new();
    let bus_task = spawn_api_control_bus_listener(&state, shutdown.clone());

    // Create a dynamic API key via bootstrap token on :9090.
    let create_res = admin_router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/auth/keys")
                .header("x-admin-token", "boot-secret-9090")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "name": "ci-key", "roles": ["writer"], "tenant_id": "t1" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::OK);
    let created = read_json(create_res).await;
    let key_id = created["api_key"]["id"].as_str().unwrap().to_string();
    let raw_key = created["key"].as_str().unwrap().to_string();

    // Key immediately works on /v1/videos.
    let before_revoke = public_router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos")
                .header("x-api-key", &raw_key)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(before_revoke.status(), StatusCode::OK);

    // Revoke key via admin API + publish ApiKeyRevoked control bus event -> immediately rejected 401!
    let revoke_res = admin_router
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/admin/auth/keys/{key_id}"))
                .header("x-admin-token", "boot-secret-9090")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(revoke_res.status(), StatusCode::OK);

    // Even a manual ApiKeyRevoked broadcast ensures listener evicts without waiting for polling.
    state
        .control_bus
        .publish(ClusterEvent::ApiKeyRevoked { key_id })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;

    let after_revoke = public_router
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos")
                .header("x-api-key", &raw_key)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(after_revoke.status(), StatusCode::UNAUTHORIZED);

    shutdown.cancel();
    let _ = bus_task.await;
}

struct CountingDelayedManifestStorage {
    inner: Arc<OpenDalStorage>,
    read_calls: Arc<AtomicUsize>,
}

#[async_trait]
impl StorageBackend for CountingDelayedManifestStorage {
    async fn put_stream(&self, key: &str, reader: BoxAsyncRead) -> CoreResult<u64> {
        self.inner.put_stream(key, reader).await
    }
    async fn put_bytes(&self, key: &str, bytes: Bytes) -> CoreResult<()> {
        self.inner.put_bytes(key, bytes).await
    }
    async fn open_read(
        &self,
        key: &str,
        range: Option<std::ops::RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(40)).await;
        self.inner.open_read(key, range).await
    }
    async fn stat(&self, key: &str) -> CoreResult<ObjectMeta> {
        self.inner.stat(key).await
    }
    async fn delete_prefix(&self, prefix: &str) -> CoreResult<()> {
        self.inner.delete_prefix(prefix).await
    }
    async fn init_upload(&self, upload_id: &str, target_key: &str) -> CoreResult<UploadHandle> {
        self.inner.init_upload(upload_id, target_key).await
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
    async fn abort_upload(&self, handle: &UploadHandle) -> CoreResult<()> {
        self.inner.abort_upload(handle).await
    }
    fn public_url(&self, key: &str) -> Option<String> {
        self.inner.public_url(key)
    }
}

#[tokio::test]
async fn singleflight_coalesces_cold_manifest_fetches_and_streams_expose_timing_and_abr_config() {
    let dir = TempDir::new().unwrap();
    let mut base_cfg = AppConfig::default();
    base_cfg.storage.backend = StorageBackendKind::Local;
    base_cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    let inner_storage = Arc::new(
        OpenDalStorage::from_config(&base_cfg.storage)
            .await
            .unwrap(),
    );
    let read_calls = Arc::new(AtomicUsize::new(0));
    let counting_storage: Arc<dyn StorageBackend> = Arc::new(CountingDelayedManifestStorage {
        inner: inner_storage,
        read_calls: Arc::clone(&read_calls),
    });

    let (_tmp, state) =
        build_phase3_state(AuthMode::Disabled, "boot", Some(counting_storage)).await;
    let now = Utc::now();
    let asset = VideoAsset::new_vod("vid-sf", None, Some("sf.mp4".into()), None);
    let upload = UploadSession {
        id: "up-sf".into(),
        video_id: "vid-sf".into(),
        target_key: StorageKeys::raw_source("vid-sf", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 100,
        received_bytes: 100,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    state.metadata.create_video(&asset, &upload).await.unwrap();
    state
        .metadata
        .transition_video_status("vid-sf", VideoStatus::Queued, Some(0), None)
        .await
        .unwrap();
    state
        .metadata
        .transition_video_status("vid-sf", VideoStatus::Processing, Some(50), None)
        .await
        .unwrap();
    state
        .metadata
        .transition_video_status("vid-sf", VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();

    state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-sf").unwrap(),
            Bytes::from_static(
                b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=2000000\nv_720p/playlist.m3u8\n",
            ),
        )
        .await
        .unwrap();

    let router = build_router(state.clone(), None);
    let barrier = Arc::new(Barrier::new(16));
    let mut handles = Vec::new();
    for _ in 0..16 {
        let r = router.clone();
        let b = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            b.wait().await;
            r.oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/streams/vid-sf/master.m3u8")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
        }));
    }

    for h in handles {
        let resp = h.await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get("timing-allow-origin")
                .unwrap()
                .to_str()
                .unwrap(),
            "*"
        );
    }
    assert_eq!(
        read_calls.load(Ordering::SeqCst),
        1,
        "16 concurrent cold-cache requests must coalesce into 1 storage read"
    );

    // Verify GET /v1/videos/{id}/abr-config returns policy knobs.
    let abr_res = router
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos/vid-sf/abr-config")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(abr_res.status(), StatusCode::OK);
    let abr_json = read_json(abr_res).await;
    assert_eq!(abr_json["video_id"], "vid-sf");
    assert!(abr_json["default_bandwidth_bps"].as_u64().unwrap() >= 1_000_000);
    assert!(abr_json["min_payload_sample_bytes"].as_u64().unwrap() >= 16_384);
}
