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
    AllowAllAuthPolicy, AppConfig, BoxAsyncRead, ByteStream, CancellationRegistry, CoreResult,
    EdgeUrlSigner, ManifestMode, MediaCapabilities, MetadataStore, NoopDiagnosticsLogStore,
    NoopEdgeUrlSigner, NoopJobDispatcher, NoopMetricsRecorder, ObjectMeta, Rendition, SourceType,
    StorageBackend, StorageResolver, UploadHandle, VideoAsset, VideoStatus,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{CloudflareHmacSigner, OpenDalStorage, RuntimeStorageResolver};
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
        dispatch_bridge: Arc::new(NoopJobDispatcher),
        capabilities: MediaCapabilities::default(),
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: url_signer.unwrap_or_else(|| Arc::new(NoopEdgeUrlSigner)),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: AppState::build_playback_signer(&cfg.auth),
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

#[tokio::test]
async fn private_video_metadata_suppresses_unsigned_direct_origin_urls() {
    let mut cfg = AppConfig::default();
    cfg.storage.public_base_url = Some("https://cdn.example.com".into());
    cfg.auth.allow_public_streams = false;
    cfg.auth.playback_signing_secret = Some("0123456789abcdef0123456789abcdef".into());

    let (dir, app, metadata, _) = setup_test_env(cfg, None, false).await;
    let local_store: Arc<dyn StorageBackend> = Arc::new(
        OpenDalStorage::from_config(&stream_core::StorageConfig {
            local_root: dir.path().join("storage").to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    seed_ready_video(&metadata, &local_store, "vid-p1-priv-nodirect").await;
    local_store
        .put_bytes(
            "videos/vid-p1-priv-nodirect/cmaf/v_720p/playlist.m3u8",
            Bytes::from_static(
                b"#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n",
            ),
        )
        .await
        .unwrap();
    local_store
        .put_bytes(
            "videos/vid-p1-priv-nodirect/cmaf/manifest.mpd",
            Bytes::from_static(
                b"<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\"><Period id=\"0\"/></MPD>",
            ),
        )
        .await
        .unwrap();

    // GET /v1/videos must omit direct_hls_url and direct_dash_url while issuing playback_token.
    let list_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);
    let list_json: Value =
        serde_json::from_slice(&list_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let videos = list_json["videos"].as_array().unwrap();
    assert_eq!(videos.len(), 1);
    let list_item = &videos[0];
    assert!(
        list_item["playback_token"]
            .as_str()
            .is_some_and(|t| !t.is_empty()),
        "private video list response must include playback_token"
    );
    assert!(
        list_item["direct_hls_url"].is_null(),
        "private video must suppress direct_hls_url, got {:?}",
        list_item["direct_hls_url"]
    );
    assert!(
        list_item["direct_dash_url"].is_null(),
        "private video must suppress direct_dash_url, got {:?}",
        list_item["direct_dash_url"]
    );

    // GET /v1/videos/{id} must also omit direct_hls_url and direct_dash_url while issuing playback_token.
    let detail_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos/vid-p1-priv-nodirect")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(detail_resp.status(), StatusCode::OK);
    let detail_json: Value =
        serde_json::from_slice(&detail_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let playback_token = detail_json["playback_token"]
        .as_str()
        .expect("private video detail response must include playback_token")
        .to_string();
    assert!(
        detail_json["direct_hls_url"].is_null(),
        "private video detail must suppress direct_hls_url, got {:?}",
        detail_json["direct_hls_url"]
    );
    assert!(
        detail_json["direct_dash_url"].is_null(),
        "private video detail must suppress direct_dash_url, got {:?}",
        detail_json["direct_dash_url"]
    );

    // Manifest endpoints and abr-config must not leak unsigned public_base_url prefixes.
    let master_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/streams/vid-p1-priv-nodirect/master.m3u8?token={playback_token}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(master_resp.status(), StatusCode::OK);
    let master_body = String::from_utf8(
        master_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        !master_body.contains("https://cdn.example.com"),
        "private master.m3u8 leaked unsigned CDN URL: {master_body}"
    );
    assert!(master_body.contains("v_720p/playlist.m3u8"));

    let mpd_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/streams/vid-p1-priv-nodirect/manifest.mpd?token={playback_token}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mpd_resp.status(), StatusCode::OK);
    let mpd_body = String::from_utf8(
        mpd_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        !mpd_body.contains("https://cdn.example.com"),
        "private manifest.mpd leaked unsigned CDN BaseURL: {mpd_body}"
    );

    let media_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/streams/vid-p1-priv-nodirect/v_720p/playlist.m3u8?token={playback_token}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(media_resp.status(), StatusCode::OK);
    let media_body = String::from_utf8(
        media_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        !media_body.contains("https://cdn.example.com"),
        "private media playlist without edge signer leaked unsigned CDN URL: {media_body}"
    );

    let abr_resp = app
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/videos/vid-p1-priv-nodirect/abr-config?token={playback_token}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(abr_resp.status(), StatusCode::OK);
    let abr_json: Value =
        serde_json::from_slice(&abr_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(
        abr_json["direct_segment_uris"], false,
        "private stream without edge signer or presigned URL must report direct_segment_uris=false"
    );
}

#[tokio::test]
async fn private_stream_with_edge_signer_allows_signed_segments_but_suppresses_unsigned_origin_urls(
) {
    let mut cfg = AppConfig::default();
    cfg.storage.public_base_url = Some("https://cdn.example.com".into());
    cfg.storage.edge_signing_mode = stream_core::EdgeSigningMode::CloudflareHmac;
    cfg.auth.allow_public_streams = false;
    cfg.auth.playback_signing_secret = Some("0123456789abcdef0123456789abcdef".into());

    let hmac_signer: Arc<dyn EdgeUrlSigner> =
        Arc::new(CloudflareHmacSigner::new(b"0123456789abcdef0123456789abcdef").unwrap());
    let (dir, app, metadata, _) = setup_test_env(cfg, Some(hmac_signer), false).await;
    let local_store: Arc<dyn StorageBackend> = Arc::new(
        OpenDalStorage::from_config(&stream_core::StorageConfig {
            local_root: dir.path().join("storage").to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    seed_ready_video(&metadata, &local_store, "vid-p1-priv-signed").await;
    local_store
        .put_bytes(
            "videos/vid-p1-priv-signed/cmaf/v_720p/playlist.m3u8",
            Bytes::from_static(
                b"#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n",
            ),
        )
        .await
        .unwrap();
    local_store
        .put_bytes(
            "videos/vid-p1-priv-signed/cmaf/manifest.mpd",
            Bytes::from_static(
                b"<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\"><Period id=\"0\"/></MPD>",
            ),
        )
        .await
        .unwrap();

    let detail_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos/vid-p1-priv-signed")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(detail_resp.status(), StatusCode::OK);
    let detail_json: Value =
        serde_json::from_slice(&detail_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let playback_token = detail_json["playback_token"].as_str().unwrap().to_string();
    assert!(detail_json["direct_hls_url"].is_null());
    assert!(detail_json["direct_dash_url"].is_null());

    // Media playlist emits edge-signed segment URLs.
    let media_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/streams/vid-p1-priv-signed/v_720p/playlist.m3u8?token={playback_token}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(media_resp.status(), StatusCode::OK);
    let media_body = String::from_utf8(
        media_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(media_body.contains(
        "https://cdn.example.com/videos/vid-p1-priv-signed/cmaf/v_720p/seg_00001.m4s?exp="
    ));
    assert!(media_body.contains("&sig="));

    // abr-config reports direct_segment_uris=true when active edge signing is configured.
    let abr_resp = app
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/videos/vid-p1-priv-signed/abr-config?token={playback_token}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(abr_resp.status(), StatusCode::OK);
    let abr_json: Value =
        serde_json::from_slice(&abr_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(abr_json["direct_segment_uris"], true);
}

static MASTER_KEY_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct MasterKeyEnvGuard(Option<String>);
impl MasterKeyEnvGuard {
    fn set(val: Option<&str>) -> Self {
        let prev = std::env::var("STREAM_MASTER_KEY").ok();
        match val {
            Some(v) => std::env::set_var("STREAM_MASTER_KEY", v),
            None => std::env::remove_var("STREAM_MASTER_KEY"),
        }
        Self(prev)
    }
}
impl Drop for MasterKeyEnvGuard {
    fn drop(&mut self) {
        match self.0.take() {
            Some(v) => std::env::set_var("STREAM_MASTER_KEY", v),
            None => std::env::remove_var("STREAM_MASTER_KEY"),
        }
    }
}

#[tokio::test]
async fn runtime_auth_policy_toggle_to_private_never_serves_cached_public_manifest() {
    use stream_api::{build_admin_router, HotReloadableAuthPolicy};
    use stream_core::{ApiKeyEntry, AuthMode, SecretCipher};
    use stream_storage::NoopDevCipher;

    let _master_lock = MASTER_KEY_ENV_LOCK.lock().await;
    let _master_restore = MasterKeyEnvGuard::set(None);

    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("toggle.db");
    let metadata = SqliteMetadataStore::connect_and_migrate(&format!(
        "sqlite://{}?mode=rwc",
        db_path.display()
    ))
    .await
    .unwrap();
    let queue = Arc::new(SqliteJobQueue::new(metadata.pool().clone()));
    let metadata_arc: Arc<dyn MetadataStore> = Arc::new(metadata.clone());

    let mut cfg = AppConfig::default();
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.storage.public_base_url = Some("https://cdn.example.com".into());
    cfg.auth.mode = AuthMode::ApiKey;
    cfg.auth.allow_public_streams = true;
    cfg.auth.api_keys = vec![ApiKeyEntry {
        key: "sk-admin-toggle".into(),
        tenant_id: None,
        roles: vec!["admin".into()],
    }];
    cfg.security.admin_bootstrap_token = Some("boot-secret-toggle-1234".into());
    cfg.security.allow_plaintext_dev_secrets = true;

    let primary: Arc<dyn StorageBackend> =
        Arc::new(OpenDalStorage::from_config(&cfg.storage).await.unwrap());
    let resolver: Arc<dyn StorageResolver> = Arc::new(
        RuntimeStorageResolver::with_options(
            cfg.storage.backend,
            Arc::clone(&primary),
            Some(dir.path().join("r2-runtime.json")),
            true,
        )
        .await,
    );
    let cipher: Arc<dyn SecretCipher> = Arc::new(NoopDevCipher);
    let hot_auth = Arc::new(
        HotReloadableAuthPolicy::new(cfg.auth.clone(), Arc::clone(&metadata_arc), cipher)
            .await
            .unwrap(),
    );

    let state = AppState {
        config: cfg.clone(),
        storage: Arc::clone(&primary),
        storage_resolver: resolver,
        metadata: metadata_arc,
        queue,
        auth: hot_auth,
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus: Arc::new(stream_core::InProcessControlBus::default()),
        runtime_policy: stream_api::RuntimePolicyCache::default(),
        dispatch_bridge: Arc::new(NoopJobDispatcher),
        capabilities: MediaCapabilities::default(),
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: AppState::build_playback_signer(&cfg.auth),
        metrics: Arc::new(NoopMetricsRecorder),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };

    // Deliberately do NOT spawn `spawn_api_control_bus_listener` so synchronous cache
    // invalidation + key isolation on runtime toggle are both verified without async bus delay.
    let public_app = build_router(state.clone(), None);
    let admin_app = build_admin_router(state.clone(), None);

    seed_ready_video(&metadata, &primary, "vid-p1-toggle").await;
    primary
        .put_bytes(
            "videos/vid-p1-toggle/cmaf/v_720p/playlist.m3u8",
            Bytes::from_static(
                b"#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n",
            ),
        )
        .await
        .unwrap();
    primary
        .put_bytes(
            "videos/vid-p1-toggle/cmaf/manifest.mpd",
            Bytes::from_static(
                b"<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\"><Period id=\"0\"/></MPD>",
            ),
        )
        .await
        .unwrap();
    primary
        .put_bytes(
            "videos/vid-p1-toggle/thumbnails/storyboard.vtt",
            Bytes::from_static(
                b"WEBVTT\n\n00:00:00.000 --> 00:00:02.000\nsprite.jpg#xywh=0,0,160,90\n",
            ),
        )
        .await
        .unwrap();

    // 1. Populate manifest_cache while allow_public_streams == true.
    for uri in [
        "/streams/vid-p1-toggle/master.m3u8",
        "/streams/vid-p1-toggle/manifest.mpd",
        "/streams/vid-p1-toggle/v_720p/playlist.m3u8",
        "/streams/vid-p1-toggle/storyboard.vtt",
    ] {
        let res = public_app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = String::from_utf8(res.into_body().collect().await.unwrap().to_bytes().to_vec())
            .unwrap();
        assert!(
            body.contains("https://cdn.example.com"),
            "public manifest {uri} should contain CDN URL before toggle: {body}"
        );
    }

    // 2. Toggle allow_public_streams -> false via PUT /v1/admin/auth/policy.
    let toggle_res = admin_app
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/v1/admin/auth/policy")
                .header("x-admin-token", "boot-secret-toggle-1234")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "mode": "api_key",
                        "allow_public_streams": false,
                        "playback_token_ttl_secs": 300,
                        "playback_signing_secret": "0123456789abcdef0123456789abcdef"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(toggle_res.status(), StatusCode::OK);
    assert!(!state.effective_allow_public_streams());

    let detail_res = public_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos/vid-p1-toggle")
                .header("x-api-key", "sk-admin-toggle")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(detail_res.status(), StatusCode::OK);
    let detail_json: Value =
        serde_json::from_slice(&detail_res.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let token = detail_json["playback_token"].as_str().unwrap().to_string();

    // 3. Immediately fetch all manifests as private caller -> zero unsigned public_base_url leaks.
    for uri in [
        format!("/streams/vid-p1-toggle/master.m3u8?token={token}"),
        format!("/streams/vid-p1-toggle/manifest.mpd?token={token}"),
        format!("/streams/vid-p1-toggle/v_720p/playlist.m3u8?token={token}"),
        format!("/streams/vid-p1-toggle/storyboard.vtt?token={token}"),
    ] {
        let res = public_app
            .clone()
            .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = String::from_utf8(res.into_body().collect().await.unwrap().to_bytes().to_vec())
            .unwrap();
        assert!(
            !body.contains("https://cdn.example.com"),
            "private manifest {uri} served stale cached public CDN URL: {body}"
        );
    }
}

#[tokio::test]
async fn private_abr_config_reports_false_with_auto_redirect_and_noop_signer() {
    let mut cfg = AppConfig::default();
    cfg.storage.public_base_url = Some("https://cdn.example.com".into());
    cfg.storage.edge_signing_mode = stream_core::EdgeSigningMode::Auto;
    cfg.storage.redirect_segments_to_public_url = true;
    cfg.auth.allow_public_streams = false;
    cfg.auth.playback_signing_secret = Some("0123456789abcdef0123456789abcdef".into());

    let (dir, app, metadata, _) = setup_test_env(cfg, None, false).await;
    let local_store: Arc<dyn StorageBackend> = Arc::new(
        OpenDalStorage::from_config(&stream_core::StorageConfig {
            local_root: dir.path().join("storage").to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    seed_ready_video(&metadata, &local_store, "vid-p1-noop-abr").await;
    local_store
        .put_bytes(
            "videos/vid-p1-noop-abr/cmaf/v_720p/playlist.m3u8",
            Bytes::from_static(
                b"#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n",
            ),
        )
        .await
        .unwrap();

    let detail_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos/vid-p1-noop-abr")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(detail_resp.status(), StatusCode::OK);
    let detail_json: Value =
        serde_json::from_slice(&detail_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let token = detail_json["playback_token"].as_str().unwrap().to_string();

    let abr_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/videos/vid-p1-noop-abr/abr-config?token={token}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(abr_resp.status(), StatusCode::OK);
    let abr_json: Value =
        serde_json::from_slice(&abr_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(
        abr_json["direct_segment_uris"], false,
        "Auto + redirect_segments_to_public_url=true + NoopEdgeUrlSigner must report direct_segment_uris=false on private stream"
    );

    let media_resp = app
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/streams/vid-p1-noop-abr/v_720p/playlist.m3u8?token={token}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(media_resp.status(), StatusCode::OK);
    let cc = media_resp
        .headers()
        .get(header::CACHE_CONTROL)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        cc.starts_with("private, max-age="),
        "expected token-scoped cacheable playlist without unnecessary per-request signing, got Cache-Control={cc}"
    );
    let media_body = String::from_utf8(
        media_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(!media_body.contains("https://cdn.example.com"));
}

async fn setup_private_auth_test_env(
    cfg: AppConfig,
    url_signer: Option<Arc<dyn EdgeUrlSigner>>,
) -> (TempDir, AppState, axum::Router, SqliteMetadataStore) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("phase1-priv.db");
    let metadata = SqliteMetadataStore::connect_and_migrate(&format!(
        "sqlite://{}?mode=rwc",
        db_path.display()
    ))
    .await
    .unwrap();
    let queue = Arc::new(SqliteJobQueue::new(metadata.pool().clone()));

    let mut primary_cfg = cfg.storage.clone();
    primary_cfg.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    let primary: Arc<dyn StorageBackend> =
        Arc::new(OpenDalStorage::from_config(&primary_cfg).await.unwrap());
    let resolver: Arc<dyn StorageResolver> = Arc::new(
        RuntimeStorageResolver::with_options(
            cfg.storage.backend,
            Arc::clone(&primary),
            Some(dir.path().join("r2-runtime.json")),
            true,
        )
        .await,
    );
    let auth = stream_api::build_auth_policy(&cfg.auth).unwrap();

    let state = AppState {
        config: cfg.clone(),
        storage: primary,
        storage_resolver: resolver,
        metadata: Arc::new(metadata.clone()),
        queue,
        auth,
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus: Arc::new(stream_core::InProcessControlBus::default()),
        runtime_policy: stream_api::RuntimePolicyCache::from_config(&cfg),
        dispatch_bridge: Arc::new(NoopJobDispatcher),
        capabilities: MediaCapabilities::default(),
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: url_signer.unwrap_or_else(|| Arc::new(NoopEdgeUrlSigner)),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: AppState::build_playback_signer(&cfg.auth),
        metrics: Arc::new(NoopMetricsRecorder),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };

    let router = build_router(state.clone(), None);
    (dir, state, router, metadata)
}

async fn seed_private_playback_fixture(
    metadata: &SqliteMetadataStore,
    storage: &Arc<dyn StorageBackend>,
    video_id: &str,
    tenant_id: Option<&str>,
) {
    let now = Utc::now();
    let asset = VideoAsset {
        id: video_id.to_string(),
        tenant_id: tenant_id.map(ToOwned::to_owned),
        title: Some("Private Playback Fixture".into()),
        original_filename: Some("clip.mp4".into()),
        source_type: SourceType::VodUpload,
        manifest_mode: ManifestMode::Vod,
        status: VideoStatus::Ready,
        progress_pct: 100,
        stage_detail: Some("ready".into()),
        source_key: Some(format!("videos/{video_id}/raw/source.mp4")),
        hls_master_key: Some(format!("videos/{video_id}/cmaf/master.m3u8")),
        dash_manifest_key: Some(format!("videos/{video_id}/cmaf/manifest.mpd")),
        poster_key: Some(format!("videos/{video_id}/thumbnails/poster.jpg")),
        storyboard_key: Some(format!("videos/{video_id}/thumbnails/storyboard.vtt")),
        has_dash: true,
        duration_secs: Some(10.0),
        source_width: Some(1280),
        source_height: Some(720),
        webhook_url: None,
        error_message: None,
        storage_location: "local".into(),
        encryption_mode: Some("aes128".into()),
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
        profile_name: "360p".into(),
        codec: stream_core::Codec::H264,
        audio_codec: Some(stream_core::AudioCodec::Aac),
        width: 640,
        height: 360,
        bitrate_kbps: 800,
        audio_kbps: Some(96),
        playlist_key: format!("videos/{video_id}/cmaf/v_360p/playlist.m3u8"),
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
                b"#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"aud\",NAME=\"Default\",URI=\"a_default/playlist.m3u8\"\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nv_360p/playlist.m3u8\n",
            ),
        )
        .await
        .unwrap();
    storage
        .put_bytes(
            &format!("videos/{video_id}/cmaf/v_360p/playlist.m3u8"),
            Bytes::from(format!(
                "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"/streams/{video_id}/encryption.key\"\n#EXT-X-MAP:URI=\"media.mp4\"\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n"
            )),
        )
        .await
        .unwrap();
    storage
        .put_bytes(
            &format!("videos/{video_id}/cmaf/v_360p/media.mp4"),
            Bytes::from_static(b"init-media"),
        )
        .await
        .unwrap();
    storage
        .put_bytes(
            &format!("videos/{video_id}/cmaf/v_360p/seg_00001.m4s"),
            Bytes::from_static(b"segment-bytes"),
        )
        .await
        .unwrap();
    storage
        .put_bytes(
            &format!("videos/{video_id}/cmaf/manifest.mpd"),
            Bytes::from_static(
                b"<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\"><Period id=\"0\"/></MPD>",
            ),
        )
        .await
        .unwrap();
    storage
        .put_bytes(
            &format!("videos/{video_id}/thumbnails/storyboard.vtt"),
            Bytes::from_static(
                b"WEBVTT\n\n00:00:00.000 --> 00:00:02.000\nsprite.jpg#xywh=0,0,160,90\n",
            ),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn private_playback_accepts_header_and_cookie_tokens() {
    use stream_core::{ApiKeyEntry, AuthConfig, AuthMode};

    let _master_lock = MASTER_KEY_ENV_LOCK.lock().await;
    let _master_restore = MasterKeyEnvGuard::set(Some(
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    ));

    let mut cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![
                ApiKeyEntry {
                    key: "sk-tenant-a".into(),
                    tenant_id: Some("tenant-a".into()),
                    roles: vec!["viewer".into()],
                },
                ApiKeyEntry {
                    key: "sk-tenant-b".into(),
                    tenant_id: Some("tenant-b".into()),
                    roles: vec!["viewer".into()],
                },
            ],
            jwt_hs256_secret: Some("aes128-master-secret-at-least-32-bytes!".into()),
            allow_public_streams: false,
            playback_signing_secret: Some("0123456789abcdef0123456789abcdef".into()),
            playback_token_ttl_secs: 300,
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.server.cors_allowed_origins = vec!["https://player.example.com".into()];
    cfg.server.trusted_proxies = vec!["10.0.0.0/8".into()];
    cfg.transcoder.encryption_mode = "aes128".into();

    let (_dir, state, app, metadata) = setup_private_auth_test_env(cfg.clone(), None).await;
    seed_private_playback_fixture(&metadata, &state.storage, "vid-p1-cookie", Some("tenant-a"))
        .await;

    // 1. Unauthenticated and cross-tenant playback-session requests fail closed.
    let unauth_session = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos/vid-p1-cookie/playback-session")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_session.status(), StatusCode::UNAUTHORIZED);

    let cross_tenant_session = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos/vid-p1-cookie/playback-session")
                .header("x-api-key", "sk-tenant-b")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cross_tenant_session.status(), StatusCode::NOT_FOUND);

    // Cookie-attribute injection via video id must be rejected.
    let injected_id_session = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos/vid;Domain=evil.com/playback-session")
                .header("x-api-key", "sk-tenant-a")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(injected_id_session.status(), StatusCode::BAD_REQUEST);

    // 2. Authorized playback-session returns 204 + scoped HttpOnly cookie (no Secure on plain HTTP / localhost).
    let session_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos/vid-p1-cookie/playback-session")
                .header("x-api-key", "sk-tenant-a")
                .header(header::ORIGIN, "https://player.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(session_resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        session_resp
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .unwrap(),
        "https://player.example.com"
    );
    assert_eq!(
        session_resp
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
            .unwrap(),
        "true"
    );

    let set_cookie = session_resp
        .headers()
        .get(header::SET_COOKIE)
        .expect("Set-Cookie header must be present")
        .to_str()
        .unwrap()
        .to_string();
    assert!(set_cookie.starts_with("stream_pb="), "got {set_cookie}");
    assert!(
        set_cookie.contains("; Path=/streams/vid-p1-cookie; HttpOnly; SameSite=Lax; Max-Age=300"),
        "unexpected Set-Cookie attributes: {set_cookie}"
    );
    assert!(
        !set_cookie.contains("; Secure"),
        "plain HTTP test must omit Secure: {set_cookie}"
    );

    let cookie_pair = set_cookie.split(';').next().unwrap().trim().to_string();
    let token = cookie_pair.strip_prefix("stream_pb=").unwrap().to_string();

    // 3. Cookie auth grants 200 across master, child playlist, MPD, key, segment, and abr-config without ?token=.
    for uri in [
        "/streams/vid-p1-cookie/master.m3u8",
        "/streams/vid-p1-cookie/v_360p/playlist.m3u8",
        "/streams/vid-p1-cookie/manifest.mpd",
        "/streams/vid-p1-cookie/encryption.key",
        "/streams/vid-p1-cookie/v_360p/seg_00001.m4s",
        "/v1/videos/vid-p1-cookie/abr-config",
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header(
                        header::COOKIE,
                        format!("other=1; {cookie_pair}; trailing=ok"),
                    )
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "Cookie auth failed on {uri}");
        if uri.ends_with(".m3u8") {
            let body = String::from_utf8(
                resp.into_body()
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes()
                    .to_vec(),
            )
            .unwrap();
            assert!(
                !body.contains("?token="),
                "Cookie auth must not propagate ?token= into {uri}: {body}"
            );
        }
    }

    // __Secure-stream_pb cookie name is also accepted cleanly.
    let secure_cookie_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid-p1-cookie/master.m3u8")
                .header(header::COOKIE, format!("__Secure-stream_pb={token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(secure_cookie_resp.status(), StatusCode::OK);

    // Substring-similar cookies must NOT authenticate.
    for bad_cookie in [
        format!("evil_stream_pb={token}"),
        format!("other=stream_pb={token}"),
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/streams/vid-p1-cookie/master.m3u8")
                    .header(header::COOKIE, &bad_cookie)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::UNAUTHORIZED,
            "substring cookie '{bad_cookie}' must not authenticate"
        );
    }

    // 4. X-Playback-Token header auth grants 200 across master, child playlist, key, and abr-config without ?token=.
    for uri in [
        "/streams/vid-p1-cookie/master.m3u8",
        "/streams/vid-p1-cookie/v_360p/playlist.m3u8",
        "/streams/vid-p1-cookie/encryption.key",
        "/v1/videos/vid-p1-cookie/abr-config",
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header("x-playback-token", &token)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "X-Playback-Token auth failed on {uri}"
        );
        if uri.ends_with(".m3u8") {
            let body = String::from_utf8(
                resp.into_body()
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes()
                    .to_vec(),
            )
            .unwrap();
            assert!(
                !body.contains("?token="),
                "Header auth must not propagate ?token= into {uri}: {body}"
            );
        }
    }

    // 5. Precedence: invalid X-Playback-Token fails closed even with valid ?token=;
    //    valid Cookie takes precedence over ?token= (so playlist stays un-tokenized).
    let bad_hdr_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/streams/vid-p1-cookie/master.m3u8?token={token}"))
                .header("x-playback-token", "1234.deadbeef")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_hdr_resp.status(), StatusCode::UNAUTHORIZED);

    let cookie_over_query = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/streams/vid-p1-cookie/master.m3u8?token={token}"))
                .header(header::COOKIE, &cookie_pair)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cookie_over_query.status(), StatusCode::OK);
    let cookie_over_query_body = String::from_utf8(
        cookie_over_query
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(!cookie_over_query_body.contains("?token="));

    // 6. Non-loopback HTTPS emits `; Secure`; loopback HTTPS omits `; Secure`.
    let mut tls_req = Request::builder()
        .method(Method::POST)
        .uri("/v1/videos/vid-p1-cookie/playback-session")
        .header("x-api-key", "sk-tenant-a")
        .header(header::HOST, "media.example.com")
        .header("x-forwarded-proto", "https")
        .body(Body::empty())
        .unwrap();
    tls_req
        .extensions_mut()
        .insert(axum::extract::ConnectInfo::<std::net::SocketAddr>(
            "10.1.2.3:45678".parse().unwrap(),
        ));
    let tls_resp = app.clone().oneshot(tls_req).await.unwrap();
    assert_eq!(tls_resp.status(), StatusCode::NO_CONTENT);
    let tls_cookie = tls_resp
        .headers()
        .get(header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        tls_cookie.contains("; Secure"),
        "non-loopback HTTPS must emit ; Secure: {tls_cookie}"
    );

    for loopback_host in ["localhost:8443", "127.0.0.1:8443", "[::1]:8443"] {
        let mut lb_req = Request::builder()
            .method(Method::POST)
            .uri("/v1/videos/vid-p1-cookie/playback-session")
            .header("x-api-key", "sk-tenant-a")
            .header(header::HOST, loopback_host)
            .header("x-forwarded-proto", "https")
            .body(Body::empty())
            .unwrap();
        lb_req
            .extensions_mut()
            .insert(axum::extract::ConnectInfo::<std::net::SocketAddr>(
                "10.1.2.3:45678".parse().unwrap(),
            ));
        let lb_resp = app.clone().oneshot(lb_req).await.unwrap();
        let lb_cookie = lb_resp
            .headers()
            .get(header::SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(
            !lb_cookie.contains("; Secure"),
            "loopback host {loopback_host} must omit ; Secure: {lb_cookie}"
        );
    }

    // Wildcard CORS must not panic and must not emit Access-Control-Allow-Credentials.
    let mut wildcard_cfg = cfg;
    wildcard_cfg.server.cors_allowed_origins = vec!["*".into()];
    let (_wdir, wstate, wapp, wmeta) = setup_private_auth_test_env(wildcard_cfg, None).await;
    seed_private_playback_fixture(&wmeta, &wstate.storage, "vid-p1-wild", Some("tenant-a")).await;
    let wild_resp = wapp
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos/vid-p1-wild/playback-session")
                .header("x-api-key", "sk-tenant-a")
                .header(header::ORIGIN, "https://player.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wild_resp.status(), StatusCode::NO_CONTENT);
    assert!(wild_resp
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
        .is_none());

    // Disabling origin HSTS (e.g. when ALB/CloudFront terminates and sets HSTS) must STILL emit `; Secure`
    // on non-loopback HTTPS requests.
    let mut no_hsts_cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "sk-tenant-a".into(),
                tenant_id: Some("tenant-a".into()),
                roles: vec!["viewer".into()],
            }],
            allow_public_streams: false,
            playback_signing_secret: Some("0123456789abcdef0123456789abcdef".into()),
            playback_token_ttl_secs: 300,
            ..Default::default()
        },
        ..Default::default()
    };
    no_hsts_cfg.server.trusted_proxies = vec!["10.0.0.0/8".into()];
    no_hsts_cfg.security.enable_hsts = false;
    let (_nhdir, nhstate, nhapp, nhmeta) = setup_private_auth_test_env(no_hsts_cfg, None).await;
    seed_private_playback_fixture(&nhmeta, &nhstate.storage, "vid-p1-nohsts", Some("tenant-a"))
        .await;
    let mut no_hsts_req = Request::builder()
        .method(Method::POST)
        .uri("/v1/videos/vid-p1-nohsts/playback-session")
        .header("x-api-key", "sk-tenant-a")
        .header(header::HOST, "media.example.com")
        .header(header::ORIGIN, "https://player.example.com")
        .header("x-forwarded-proto", "https")
        .body(Body::empty())
        .unwrap();
    no_hsts_req
        .extensions_mut()
        .insert(axum::extract::ConnectInfo::<std::net::SocketAddr>(
            "10.1.2.3:45678".parse().unwrap(),
        ));
    let no_hsts_resp = nhapp.oneshot(no_hsts_req).await.unwrap();
    assert_eq!(no_hsts_resp.status(), StatusCode::NO_CONTENT);
    assert!(
        no_hsts_resp
            .headers()
            .get(header::STRICT_TRANSPORT_SECURITY)
            .is_none(),
        "enable_hsts = false must not emit HSTS header"
    );
    let no_hsts_cookie = no_hsts_resp
        .headers()
        .get(header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        no_hsts_cookie.contains("; Secure"),
        "non-loopback HTTPS must still emit ; Secure when enable_hsts = false: {no_hsts_cookie}"
    );
}

#[tokio::test]
async fn private_master_and_variant_playlist_propagate_query_token_when_used() {
    use stream_core::{ApiKeyEntry, AuthConfig, AuthMode};

    let mut cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "sk-tenant-a".into(),
                tenant_id: Some("tenant-a".into()),
                roles: vec!["viewer".into()],
            }],
            allow_public_streams: false,
            playback_signing_secret: Some("0123456789abcdef0123456789abcdef".into()),
            playback_token_ttl_secs: 300,
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.storage.public_base_url = Some("https://cdn.example.com".into());

    let (_dir, state, app, metadata) = setup_private_auth_test_env(cfg, None).await;
    let mut policy = state.runtime_policy.get().await;
    policy.abr_player.direct_segment_uris = false;
    state.runtime_policy.set(policy).await;

    seed_private_playback_fixture(&metadata, &state.storage, "vid-p1-prop", Some("tenant-a")).await;

    let signer = state.effective_playback_signer().await.unwrap();
    let tok1 = signer.sign("vid-p1-prop", Some(300)).unwrap();
    let tok2 = signer.sign("vid-p1-prop", Some(600)).unwrap();

    // 1. Master playlist propagates ?token=<tok1> onto child variant and media URIs.
    let master_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/streams/vid-p1-prop/master.m3u8?token={tok1}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(master_resp.status(), StatusCode::OK);
    let master_etag1 = master_resp
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let master_body = String::from_utf8(
        master_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        master_body.contains(&format!("v_360p/playlist.m3u8?token={tok1}")),
        "master playlist missing propagated child URI: {master_body}"
    );
    assert!(
        master_body.contains(&format!("URI=\"a_default/playlist.m3u8?token={tok1}\"")),
        "master playlist missing propagated audio URI: {master_body}"
    );

    // 2. Variant media playlist propagates ?token=<tok1> onto #EXT-X-MAP, #EXT-X-KEY, and segments when direct_segment_uris = false.
    let media_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/streams/vid-p1-prop/v_360p/playlist.m3u8?token={tok1}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(media_resp.status(), StatusCode::OK);
    let media_body = String::from_utf8(
        media_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        media_body.contains(&format!("#EXT-X-MAP:URI=\"media.mp4?token={tok1}\"")),
        "media playlist missing propagated EXT-X-MAP URI: {media_body}"
    );
    assert!(
        media_body.contains(&format!(
            "#EXT-X-KEY:METHOD=AES-128,URI=\"/streams/vid-p1-prop/encryption.key?token={tok1}\""
        )),
        "media playlist missing propagated EXT-X-KEY URI: {media_body}"
    );
    assert!(
        media_body.contains(&format!("seg_00001.m4s?token={tok1}")),
        "media playlist missing propagated segment URI: {media_body}"
    );

    // 3. Storyboard VTT propagates ?token=<tok1> before #xywh fragment.
    let vtt_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/streams/vid-p1-prop/storyboard.vtt?token={tok1}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(vtt_resp.status(), StatusCode::OK);
    let vtt_body = String::from_utf8(
        vtt_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        vtt_body.contains(&format!("sprite.jpg?token={tok1}#xywh=0,0,160,90")),
        "storyboard.vtt missing propagated token before fragment: {vtt_body}"
    );

    // 4. Cache and ETag isolation across distinct callers:
    //    - ?token=tok2 with tok1's ETag must NOT 304 and must return tok2 (never tok1).
    let master_tok2_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/streams/vid-p1-prop/master.m3u8?token={tok2}"))
                .header(header::IF_NONE_MATCH, &master_etag1)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(master_tok2_resp.status(), StatusCode::OK);
    let master_tok2_body = String::from_utf8(
        master_tok2_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(master_tok2_body.contains(&format!("v_360p/playlist.m3u8?token={tok2}")));
    assert!(!master_tok2_body.contains(&tok1));

    //    - Header auth after ?token= requests must receive clean un-tokenized manifest from cache.
    let header_master_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid-p1-prop/master.m3u8")
                .header("x-playback-token", &tok2)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(header_master_resp.status(), StatusCode::OK);
    let header_master_body = String::from_utf8(
        header_master_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(header_master_body.contains("v_360p/playlist.m3u8\n"));
    assert!(!header_master_body.contains("?token="));

    // 5. With active edge signer + direct_segment_uris = true, external CDN URLs stay clean while #EXT-X-KEY still gets ?token=.
    let mut edge_cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "sk-tenant-a".into(),
                tenant_id: Some("tenant-a".into()),
                roles: vec!["viewer".into()],
            }],
            allow_public_streams: false,
            playback_signing_secret: Some("0123456789abcdef0123456789abcdef".into()),
            playback_token_ttl_secs: 300,
            ..Default::default()
        },
        ..Default::default()
    };
    edge_cfg.storage.public_base_url = Some("https://cdn.example.com".into());
    edge_cfg.storage.edge_signing_mode = stream_core::EdgeSigningMode::CloudflareHmac;
    let hmac_signer: Arc<dyn EdgeUrlSigner> =
        Arc::new(CloudflareHmacSigner::new(b"0123456789abcdef0123456789abcdef").unwrap());
    let (_edir, estate, eapp, emeta) =
        setup_private_auth_test_env(edge_cfg, Some(hmac_signer)).await;
    seed_private_playback_fixture(&emeta, &estate.storage, "vid-p1-edgeprop", Some("tenant-a"))
        .await;
    let etok = estate
        .effective_playback_signer()
        .await
        .unwrap()
        .sign("vid-p1-edgeprop", None)
        .unwrap();

    let edge_media_resp = eapp
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/streams/vid-p1-edgeprop/v_360p/playlist.m3u8?token={etok}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(edge_media_resp.status(), StatusCode::OK);
    let edge_media_body = String::from_utf8(
        edge_media_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        edge_media_body.contains(&format!(
            "#EXT-X-KEY:METHOD=AES-128,URI=\"/streams/vid-p1-edgeprop/encryption.key?token={etok}\""
        )),
        "API-proxied key URI must still receive ?token=: {edge_media_body}"
    );
    assert!(edge_media_body
        .contains("https://cdn.example.com/videos/vid-p1-edgeprop/cmaf/v_360p/seg_00001.m4s?exp="));
    assert!(
        !edge_media_body.contains(&format!("&token={etok}")),
        "CDN-signed segment URL must NOT receive playback ?token=: {edge_media_body}"
    );
    assert!(
        !edge_media_body.contains(&format!("seg_00001.m4s?token={etok}")),
        "CDN-signed segment URL must stay edge-signed: {edge_media_body}"
    );

    // 6. Existing query parameters preserve '?' and append '&token=<tok>'.
    let existing_query_hls =
        "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nv_360p/playlist.m3u8?profiles=360p\n";
    let propagated_existing =
        stream_api::propagate_playback_token_to_hls(existing_query_hls, &etok);
    assert!(
        propagated_existing.contains(&format!("v_360p/playlist.m3u8?profiles=360p&token={etok}")),
        "expected &token= when query string already exists: {propagated_existing}"
    );
}

#[test]
fn redact_uri_for_logs_strips_playback_token() {
    assert_eq!(
        stream_api::redact_uri_for_logs("/streams/vid1/master.m3u8?token=1234.abcd&profiles=720p"),
        "/streams/vid1/master.m3u8?token=REDACTED&profiles=720p"
    );
    assert_eq!(
        stream_api::redact_uri_for_logs("/streams/vid1/master.m3u8?profiles=720p&token=1234.abcd"),
        "/streams/vid1/master.m3u8?profiles=720p&token=REDACTED"
    );
    assert_eq!(
        stream_api::redact_uri_for_logs("/streams/vid1/master.m3u8?token=1234.abcd"),
        "/streams/vid1/master.m3u8?token=REDACTED"
    );
    assert_eq!(
        stream_api::redact_uri_for_logs("/streams/vid1/master.m3u8?page_token=keep&profiles=720p"),
        "/streams/vid1/master.m3u8?page_token=keep&profiles=720p"
    );
    assert_eq!(
        stream_api::redact_uri_for_logs("/streams/vid1/master.m3u8"),
        "/streams/vid1/master.m3u8"
    );
    assert_eq!(
        stream_api::redact_uri_for_logs(
            "/streams/vid1/master.m3u8?token=a&profiles=360p&token=b#frag"
        ),
        "/streams/vid1/master.m3u8?token=REDACTED&profiles=360p&token=REDACTED#frag"
    );
    assert_eq!(
        stream_api::redact_uri_for_logs("/streams/vid1/master.m3u8?%74oken=123.abc&profiles=720p"),
        "/streams/vid1/master.m3u8?token=REDACTED&profiles=720p"
    );
    assert_eq!(
        stream_api::redact_uri_for_logs(
            "/streams/vid1/master.m3u8?%54OKEN=123.abc&page_%74oken=keep"
        ),
        "/streams/vid1/master.m3u8?token=REDACTED&page_%74oken=keep"
    );
}

#[tokio::test]
async fn trace_layer_redacts_playback_query_token_in_spans() {
    use std::sync::Mutex;
    use tracing::field::{Field, Visit};
    use tracing::instrument::WithSubscriber as _;
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Metadata, Subscriber};

    #[derive(Clone, Default)]
    struct UriCapturingSubscriber {
        uris: Arc<Mutex<Vec<String>>>,
    }

    struct UriVisitor<'a> {
        uris: &'a Mutex<Vec<String>>,
    }

    impl Visit for UriVisitor<'_> {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "uri" {
                self.uris.lock().unwrap().push(format!("{value:?}"));
            }
        }
        fn record_str(&mut self, field: &Field, value: &str) {
            if field.name() == "uri" {
                self.uris.lock().unwrap().push(value.to_string());
            }
        }
    }

    impl Subscriber for UriCapturingSubscriber {
        fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, span: &Attributes<'_>) -> Id {
            span.record(&mut UriVisitor { uris: &self.uris });
            Id::from_u64(1)
        }
        fn record(&self, _span: &Id, values: &Record<'_>) {
            values.record(&mut UriVisitor { uris: &self.uris });
        }
        fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
        fn event(&self, _event: &tracing::Event<'_>) {}
        fn enter(&self, _span: &Id) {}
        fn exit(&self, _span: &Id) {}
    }

    let mut cfg = AppConfig::default();
    cfg.auth.allow_public_streams = false;
    cfg.auth.playback_signing_secret = Some("0123456789abcdef0123456789abcdef".into());
    let (_dir, state, app, metadata) = setup_private_auth_test_env(cfg, None).await;
    seed_private_playback_fixture(&metadata, &state.storage, "vid-p1-trace", None).await;
    let tok = state
        .effective_playback_signer()
        .await
        .unwrap()
        .sign("vid-p1-trace", None)
        .unwrap();

    let subscriber = UriCapturingSubscriber::default();
    let captured = Arc::clone(&subscriber.uris);
    let resp = app
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/streams/vid-p1-trace/master.m3u8?token={tok}&profiles=360p"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .with_subscriber(subscriber)
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let uris = captured.lock().unwrap();
    assert!(
        !uris.is_empty(),
        "expected TraceLayer to record a request span URI"
    );
    assert!(
        uris.iter()
            .all(|u| !u.contains(&tok) && u.contains("token=REDACTED")),
        "TraceLayer logged raw playback token instead of redacting: {uris:?}"
    );
}

#[tokio::test]
async fn playback_session_cookie_secure_flag_cannot_be_downgraded_by_http_origin() {
    use std::net::SocketAddr;
    use stream_core::{ApiKeyEntry, AuthConfig, AuthMode};

    let mut cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "sk-tenant-a".into(),
                tenant_id: Some("tenant-a".into()),
                roles: vec!["viewer".into()],
            }],
            allow_public_streams: false,
            playback_signing_secret: Some("0123456789abcdef0123456789abcdef".into()),
            playback_token_ttl_secs: 300,
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.server.trusted_proxies = vec!["10.0.0.0/8".into()];
    cfg.server.cors_allowed_origins = vec!["*".into()];

    let (_dir, state, app, metadata) = setup_private_auth_test_env(cfg, None).await;
    seed_private_playback_fixture(
        &metadata,
        &state.storage,
        "vid-p1-sec-origin",
        Some("tenant-a"),
    )
    .await;

    let mut req = Request::builder()
        .method(Method::POST)
        .uri("/v1/videos/vid-p1-sec-origin/playback-session")
        .header("x-api-key", "sk-tenant-a")
        .header(header::HOST, "cdn.example.com")
        .header("x-forwarded-proto", "https")
        .header(header::ORIGIN, "http://attacker.example")
        .body(Body::empty())
        .unwrap();
    req.extensions_mut()
        .insert(axum::extract::ConnectInfo::<SocketAddr>(
            "10.1.2.3:443".parse().unwrap(),
        ));

    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    let set_cookie = resp
        .headers()
        .get(header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        set_cookie.contains("; Secure"),
        "forged http:// Origin over HTTPS must NOT downgrade Secure cookie flag: {set_cookie}"
    );
}

#[tokio::test]
async fn hardened_mode_hides_healthz_inventory_denies_empty_cors_and_scrubs_500_errors() {
    use stream_core::{ApiKeyEntry, AuthConfig, AuthMode};

    let mut cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![
                ApiKeyEntry {
                    key: "sk-ops-global".into(),
                    tenant_id: None,
                    roles: vec!["operator".into()],
                },
                ApiKeyEntry {
                    key: "sk-viewer".into(),
                    tenant_id: Some("tenant-a".into()),
                    roles: vec!["viewer".into()],
                },
            ],
            allow_public_streams: false,
            playback_signing_secret: Some("0123456789abcdef0123456789abcdef".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.security.hardened = true;
    cfg.server.cors_allowed_origins = Vec::new();
    cfg.server.rate_limit_rps = 100;
    cfg.server.rate_limit_burst = 100;

    let (_dir, _state, app, _metadata) = setup_private_auth_test_env(cfg, None).await;

    // 1. Unauthenticated /healthz returns minimal { status: "ok" } + strict script-src 'self' CSP + closed CORS.
    let unauth_health = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .header(header::ORIGIN, "https://evil.example")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_health.status(), StatusCode::OK);
    assert!(
        unauth_health
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none(),
        "empty cors_allowed_origins in hardened mode must fail closed"
    );
    let csp = unauth_health
        .headers()
        .get(header::CONTENT_SECURITY_POLICY)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        csp.contains("script-src 'self';") && !csp.contains("cdn.jsdelivr.net"),
        "CSP must self-host scripts without cdn.jsdelivr.net: {csp}"
    );
    let body: serde_json::Value = serde_json::from_slice(
        &unauth_health
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert_eq!(body, serde_json::json!({ "status": "ok" }));

    // 2. Global operator authenticated /healthz still returns runtime inventory.
    let ops_health = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .header("x-api-key", "sk-ops-global")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ops_health.status(), StatusCode::OK);
    let ops_body: serde_json::Value =
        serde_json::from_slice(&ops_health.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(ops_body["status"], "ok");
    assert!(ops_body.get("storage_backend").is_some());

    // 3. Hardened mode blocks non-operator /v1/storage/status with 403 Forbidden.
    let viewer_storage_status = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/storage/status")
                .header("x-api-key", "sk-viewer")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(viewer_storage_status.status(), StatusCode::FORBIDDEN);

    // 4. ApiError scrubs internal details on 500 Internal Server Error.
    use axum::response::IntoResponse;
    let err_resp = stream_http_core::ApiError(stream_core::CoreError::Database(
        "SELECT secret_hash FROM secret_table WHERE password='leaked'".into(),
    ))
    .into_response();
    assert_eq!(err_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let err_json: serde_json::Value =
        serde_json::from_slice(&err_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(err_json["message"], "internal database error");
}

#[tokio::test]
async fn json_complete_upload_enforces_2mib_body_limit_while_put_streams_larger() {
    use stream_core::{ApiKeyEntry, AuthMode};

    let mut cfg = AppConfig::default();
    cfg.auth.mode = AuthMode::ApiKey;
    cfg.auth.api_keys = vec![ApiKeyEntry {
        key: "sk-admin".into(),
        tenant_id: None,
        roles: vec!["admin".into()],
    }];
    let (_tmp, _state, app, _metadata) = setup_private_auth_test_env(cfg, None).await;

    let create_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-admin")
                .header("content-type", "application/json")
                .body(Body::from(
                    r#"{"title":"body-limit","upload_strategy":"tus","size_bytes":2500000}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    let created: Value =
        serde_json::from_slice(&create_res.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let upload_id = created["upload_id"].as_str().unwrap();

    // POST /v1/uploads/{id}/complete with > 2 MiB JSON fails with 413 Payload Too Large.
    let huge_json = format!(r#"{{"parts":[],"padding":"{}"}}"#, "x".repeat(2_500_000));
    let complete_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/uploads/{upload_id}/complete"))
                .header("x-api-key", "sk-admin")
                .header("content-type", "application/json")
                .body(Body::from(huge_json))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(complete_res.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // PUT /v1/uploads/{id} with > 2 MiB raw binary bypasses 2 MiB JSON cap cleanly.
    let large_payload = vec![b'a'; 2_500_000];
    let put_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("/v1/uploads/{upload_id}"))
                .header("x-api-key", "sk-admin")
                .body(Body::from(large_payload))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_res.status(), StatusCode::OK);
}
