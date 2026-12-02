use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use bytes::Bytes;
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use stream_api::{
    build_router, AppState, BoundedManifestCache, BoundedReadyStatusCache, IdempotencyLockPool,
    TokenBucketRateLimiter,
};
use stream_core::{
    AllowAllAuthPolicy, AppConfig, BoxAsyncRead, ByteStream, CoreResult, EdgeUrlSigner,
    ManifestMode, MetadataStore, NoopDiagnosticsLogStore, NoopEdgeUrlSigner, NoopMetricsRecorder,
    ObjectMeta, Rendition, SourceType, StorageBackend, StorageResolver, UploadHandle, VideoAsset,
    VideoStatus,
};
use stream_media::MediaCapabilities;
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{CloudflareHmacSigner, OpenDalStorage, RuntimeStorageResolver};
use stream_worker::CancellationRegistry;
use tempfile::TempDir;
use tower::ServiceExt;

/// Storage decorator that counts `open_read` calls (to assert zero proxy reads on edge redirect)
/// and provides a simulated private S3/R2 `presign_get` response without real cloud credentials.
struct CountingPresignStorage {
    inner: Arc<dyn StorageBackend>,
    open_read_calls: Arc<AtomicUsize>,
    presign_secret_never_leaked: String,
}

#[async_trait]
impl StorageBackend for CountingPresignStorage {
    async fn stat(&self, key: &str) -> CoreResult<ObjectMeta> {
        self.inner.stat(key).await
    }

    async fn open_read(
        &self,
        key: &str,
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
        self.open_read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.open_read(key, range).await
    }

    async fn put_bytes(&self, key: &str, bytes: Bytes) -> CoreResult<()> {
        self.inner.put_bytes(key, bytes).await
    }

    async fn put_stream(&self, key: &str, reader: BoxAsyncRead) -> CoreResult<u64> {
        self.inner.put_stream(key, reader).await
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

    async fn presign_get(&self, key: &str, expires_in_secs: u64) -> CoreResult<Option<String>> {
        let _ = &self.presign_secret_never_leaked;
        Ok(Some(format!(
            "https://private-bucket.r2.cloudflarestorage.com/{key}?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires={expires_in_secs}&X-Amz-Signature=deadbeef"
        )))
    }

    async fn abort_upload(&self, handle: &UploadHandle) -> CoreResult<()> {
        self.inner.abort_upload(handle).await
    }

    fn public_url(&self, key: &str) -> Option<String> {
        self.inner.public_url(key)
    }
}

async fn setup_test_env(
    cfg: AppConfig,
    url_signer: Option<Arc<dyn EdgeUrlSigner>>,
    with_private_presign_r2: bool,
) -> (TempDir, axum::Router, SqliteMetadataStore, Arc<AtomicUsize>) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("phase1.db");
    let db_cfg = stream_core::DatabaseConfig {
        url: format!("sqlite://{}?mode=rwc", db_path.display()),
        ..Default::default()
    };
    let metadata = SqliteMetadataStore::connect_and_migrate(&db_cfg.url)
        .await
        .unwrap();
    let queue = Arc::new(SqliteJobQueue::new(metadata.pool().clone()));

    let mut primary_cfg = cfg.storage.clone();
    primary_cfg.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    let primary_raw = Arc::new(OpenDalStorage::from_config(&primary_cfg).await.unwrap());
    let open_read_calls = Arc::new(AtomicUsize::new(0));

    let primary: Arc<dyn StorageBackend> = if with_private_presign_r2 {
        Arc::new(CountingPresignStorage {
            inner: primary_raw,
            open_read_calls: Arc::clone(&open_read_calls),
            presign_secret_never_leaked: "ULTRA_SECRET_R2_KEY_DO_NOT_LEAK".to_string(),
        })
    } else {
        Arc::new(CountingPresignStorage {
            inner: primary_raw,
            open_read_calls: Arc::clone(&open_read_calls),
            presign_secret_never_leaked: "ULTRA_SECRET_KEY".to_string(),
        })
    };

    let resolver: Arc<dyn StorageResolver> = Arc::new(
        RuntimeStorageResolver::with_options(
            cfg.storage.backend,
            Arc::clone(&primary),
            Some(dir.path().join("r2-runtime.json")),
            true,
        )
        .await,
    );

    let state = AppState {
        config: cfg.clone(),
        storage: primary,
        storage_resolver: resolver,
        metadata: Arc::new(metadata.clone()),
        queue,
        auth: Arc::new(AllowAllAuthPolicy),
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus: Arc::new(stream_core::InProcessControlBus::default()),
        runtime_policy: stream_api::RuntimePolicyCache::default(),
        dispatch_bridge: Arc::new(stream_worker::ComputeDispatchBridge::default()),
        capabilities: MediaCapabilities::default(),
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: url_signer.unwrap_or_else(|| Arc::new(NoopEdgeUrlSigner)),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: None,
        metrics: Arc::new(NoopMetricsRecorder),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };

    let router = build_router(state, None);
    (dir, router, metadata, open_read_calls)
}

async fn seed_ready_video(
    metadata: &SqliteMetadataStore,
    storage: &Arc<dyn StorageBackend>,
    video_id: &str,
) {
    let now = Utc::now();
    let asset = VideoAsset {
        id: video_id.to_string(),
        tenant_id: None,
        title: Some("Phase 1 Edge Test".into()),
        original_filename: Some("clip.mp4".into()),
        source_type: SourceType::VodUpload,
        manifest_mode: ManifestMode::Vod,
        status: VideoStatus::Ready,
        progress_pct: 100,
        stage_detail: Some("ready".into()),
        source_key: Some(format!("videos/{video_id}/raw/source.mp4")),
        hls_master_key: Some(format!("videos/{video_id}/cmaf/master.m3u8")),
        dash_manifest_key: Some(format!("videos/{video_id}/cmaf/manifest.mpd")),
        poster_key: Some(format!("videos/{video_id}/thumb.jpg")),
        storyboard_key: None,
        has_dash: true,
        duration_secs: Some(10.0),
        source_width: Some(1280),
        source_height: Some(720),
        webhook_url: None,
        error_message: None,
        storage_location: "local".into(),
        encryption_mode: None,
        created_at: now,
        updated_at: now,
    };
    let upload = stream_core::UploadSession {
        id: format!("up_{video_id}"),
        video_id: video_id.to_string(),
        target_key: format!("videos/{video_id}/raw/source.mp4"),
        storage_upload_id: None,
        total_bytes: 128,
        received_bytes: 128,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    metadata.create_video(&asset, &upload).await.unwrap();
    let rendition = Rendition {
        id: format!("ren_{video_id}"),
        video_id: video_id.to_string(),
        profile_name: "720p".into(),
        codec: stream_core::Codec::H264,
        audio_codec: Some(stream_core::AudioCodec::Aac),
        width: 1280,
        height: 720,
        bitrate_kbps: 2800,
        audio_kbps: Some(128),
        playlist_key: format!("videos/{video_id}/cmaf/v_720p/playlist.m3u8"),
        size_bytes: Some(1024),
        created_at: now,
    };
    metadata
        .save_renditions(video_id, &[rendition])
        .await
        .unwrap();

    storage
        .put_bytes(
            &format!("videos/{video_id}/cmaf/master.m3u8"),
            Bytes::from_static(
                b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=2800000\nv_720p/playlist.m3u8\n",
            ),
        )
        .await
        .unwrap();
    storage
        .put_bytes(
            &format!("videos/{video_id}/cmaf/v_720p/media.mp4"),
            Bytes::from_static(b"binary-fmp4-payload-never-proxied"),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn private_storage_presigned_get_redirects_with_zero_proxy_reads_and_no_store_cache() {
    let mut cfg = AppConfig::default();
    cfg.storage.redirect_segments_to_public_url = true;
    cfg.storage.public_base_url = None;

    let (dir, app, metadata, open_read_calls) = setup_test_env(cfg, None, true).await;
    let local_store: Arc<dyn StorageBackend> = Arc::new(
        OpenDalStorage::from_config(&stream_core::StorageConfig {
            local_root: dir.path().join("storage").to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    seed_ready_video(&metadata, &local_store, "vid-p1-presign").await;

    // Manifest still returns 200 directly from API (only 1 open_read for manifest).
    let manifest_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid-p1-presign/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(manifest_resp.status(), StatusCode::OK);
    let reads_after_manifest = open_read_calls.load(Ordering::SeqCst);

    // Segment / media.mp4 MUST redirect 307 to private bucket presigned URL and do ZERO open_read calls.
    let seg_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid-p1-presign/v_720p/media.mp4")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seg_resp.status(), StatusCode::TEMPORARY_REDIRECT);
    let location = seg_resp
        .headers()
        .get(header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(location.contains("X-Amz-Signature="));
    assert!(!location.contains("ULTRA_SECRET_R2_KEY_DO_NOT_LEAK"));
    assert_eq!(
        seg_resp
            .headers()
            .get(header::CACHE_CONTROL)
            .unwrap()
            .to_str()
            .unwrap(),
        "private, no-store"
    );
    assert_eq!(
        open_read_calls.load(Ordering::SeqCst),
        reads_after_manifest,
        "binary media artifact must redirect without calling backend open_read"
    );
}

#[tokio::test]
async fn cloudflare_hmac_edge_signer_redirects_cdn_url_with_no_store_cache() {
    let mut cfg = AppConfig::default();
    cfg.storage.redirect_segments_to_public_url = true;
    cfg.storage.public_base_url = Some("https://cdn.example.com".into());
    let hmac_signer: Arc<dyn EdgeUrlSigner> =
        Arc::new(CloudflareHmacSigner::new(b"0123456789abcdef0123456789abcdef").unwrap());
    let (dir, app, metadata, open_read_calls) = setup_test_env(cfg, Some(hmac_signer), false).await;
    let local_store: Arc<dyn StorageBackend> = Arc::new(
        OpenDalStorage::from_config(&stream_core::StorageConfig {
            local_root: dir.path().join("storage").to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    seed_ready_video(&metadata, &local_store, "vid-p1-cfhmac").await;

    let seg_resp = app
        .oneshot(
            Request::builder()
                .uri("/streams/vid-p1-cfhmac/v_720p/media.mp4")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seg_resp.status(), StatusCode::TEMPORARY_REDIRECT);
    let location = seg_resp
        .headers()
        .get(header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(location
        .starts_with("https://cdn.example.com/videos/vid-p1-cfhmac/cmaf/v_720p/media.mp4?exp="));
    assert!(location.contains("&sig="));
    assert_eq!(
        seg_resp
            .headers()
            .get(header::CACHE_CONTROL)
            .unwrap()
            .to_str()
            .unwrap(),
        "private, no-store"
    );
    assert_eq!(open_read_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn admin_bootstrap_token_fails_closed_and_writes_redacted_audit_events() {
    let mut cfg = AppConfig::default();
    cfg.security.protect_admin_routes = true;
    cfg.security.admin_bootstrap_token = Some("bootstrap_secret_token_987654".into());

    let (dir, app, metadata, _) = setup_test_env(cfg, None, false).await;
    let local_store: Arc<dyn StorageBackend> = Arc::new(
        OpenDalStorage::from_config(&stream_core::StorageConfig {
            local_root: dir.path().join("storage").to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    seed_ready_video(&metadata, &local_store, "vid-p1-audit").await;

    // Missing token -> 401 Unauthorized on protected control-plane routes.
    let unauth_audit = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/audit/events")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_audit.status(), StatusCode::UNAUTHORIZED);

    let unauth_logs = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/diagnostics/logs")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_logs.status(), StatusCode::UNAUTHORIZED);

    // Wrong token -> 403 Forbidden.
    let wrong_target = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/target")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-admin-token", "wrong-token")
                .body(Body::from(json!({ "target": "local" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong_target.status(), StatusCode::FORBIDDEN);

    // Valid token succeeds on /v1/storage/target & records immutable audit event without secrets.
    let ok_target = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/target")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-admin-token", "bootstrap_secret_token_987654")
                .body(Body::from(json!({ "target": "local" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_target.status(), StatusCode::OK);

    // Test R2 validation error (non-existent secret never stored in audit_events!).
    let bad_r2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/v1/storage/r2")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-admin-token", "bootstrap_secret_token_987654")
                .body(Body::from(
                    json!({
                        "bucket": "test-bkt",
                        "access_key_id": "AKIA_TEST",
                        "secret_access_key": "SUPER_SECRET_NEVER_LOGGED"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(bad_r2.status(), StatusCode::OK);

    // Delete video records video.delete audit event.
    let del_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/videos/vid-p1-audit")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::NO_CONTENT);

    // Inspect /v1/audit/events with valid token.
    let audit_resp = app
        .oneshot(
            Request::builder()
                .uri("/v1/audit/events")
                .header(
                    header::AUTHORIZATION,
                    "Bearer bootstrap_secret_token_987654",
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(audit_resp.status(), StatusCode::OK);
    let body_bytes = audit_resp.into_body().collect().await.unwrap().to_bytes();
    let body_text = String::from_utf8(body_bytes.to_vec()).unwrap();
    assert!(!body_text.contains("SUPER_SECRET_NEVER_LOGGED"));
    assert!(!body_text.contains("bootstrap_secret_token_987654"));
    let events: Vec<Value> = serde_json::from_str(&body_text).unwrap();
    assert!(events
        .iter()
        .any(|e| e["action"] == "storage.target.set" && e["outcome"] == "ok"));
    assert!(events
        .iter()
        .any(|e| e["action"] == "storage.r2.configure" && e["outcome"] == "error"));
    assert!(events
        .iter()
        .any(|e| e["action"] == "video.delete" && e["target_id"] == "vid-p1-audit"));
}
