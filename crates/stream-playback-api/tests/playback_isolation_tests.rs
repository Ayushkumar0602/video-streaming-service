use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::Value;
use stream_core::{
    AppConfig, AuthMode, ClusterControlBus, EdgeUrlSigner, InProcessControlBus, ManifestCache,
    MetadataStore, MetricsRecorder, NoopEdgeUrlSigner, NoopMetricsRecorder, ReadyStatusCache,
    StorageBackend, StorageBackendKind, StorageKeys, StorageResolver, UploadSession, VideoAsset,
    VideoStatus,
};
use stream_http_core::{
    build_auth_policy, sign_playback_token_at, BoundedManifestCache, BoundedReadyStatusCache,
    RuntimePolicyCache, TokenBucketRateLimiter,
};
use stream_metadata::SqliteMetadataStore;
use stream_playback_api::{build_playback_router, PlaybackState};
use stream_storage::{OpenDalStorage, RuntimeStorageResolver};
use tempfile::TempDir;
use tower::ServiceExt;

async fn setup_playback_state(
    allow_public_streams: bool,
    auth_mode: AuthMode,
    signing_secret: Option<&str>,
) -> (TempDir, PlaybackState, Arc<dyn StorageBackend>) {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("playback.db");
    let metadata_store = SqliteMetadataStore::connect_and_migrate(&format!(
        "sqlite://{}?mode=rwc",
        db_path.display()
    ))
    .await
    .unwrap();
    let metadata: Arc<dyn MetadataStore> = Arc::new(metadata_store);

    let mut cfg = AppConfig::default();
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.auth.mode = auth_mode;
    if auth_mode == AuthMode::ApiKey {
        cfg.auth.api_keys = vec![stream_core::ApiKeyEntry {
            key: "sk-playback-iso-test".into(),
            tenant_id: Some("tenant-iso".into()),
            roles: vec!["reader".into()],
        }];
    }
    cfg.auth.allow_public_streams = allow_public_streams;
    cfg.auth.playback_signing_secret = signing_secret.map(ToOwned::to_owned);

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

    let auth = build_auth_policy(&cfg.auth).unwrap();
    let control_bus: Arc<dyn ClusterControlBus> = Arc::new(InProcessControlBus::default());
    let manifest_cache: Arc<dyn ManifestCache> = Arc::new(BoundedManifestCache::default());
    let ready_cache: Arc<dyn ReadyStatusCache> = Arc::new(BoundedReadyStatusCache::default());
    let url_signer: Arc<dyn EdgeUrlSigner> = Arc::new(NoopEdgeUrlSigner);
    let metrics: Arc<dyn MetricsRecorder> = Arc::new(NoopMetricsRecorder);
    let playback_signer = PlaybackState::build_playback_signer(&cfg.auth);

    let state = PlaybackState {
        config: cfg.clone(),
        storage_resolver: resolver,
        metadata,
        auth,
        control_bus,
        runtime_policy: RuntimePolicyCache::from_config(&cfg),
        manifest_cache,
        ready_cache,
        url_signer,
        playback_signer,
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        metrics,
        shutting_down: Arc::new(AtomicBool::new(false)),
    };

    (dir, state, primary)
}

async fn seed_ready_video(
    metadata: &dyn MetadataStore,
    storage: &dyn StorageBackend,
    video_id: &str,
) {
    let mut video = VideoAsset::new_vod(
        video_id,
        Some("Playback Test Video".into()),
        Some("sample.mp4".into()),
        None,
    );
    video.status = VideoStatus::Ready;
    video.storage_location = "local".to_string();
    let upload = UploadSession {
        id: format!("upl_{video_id}"),
        video_id: video_id.to_string(),
        target_key: StorageKeys::raw_source(video_id, "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 128,
        received_bytes: 128,
        completed: true,
        created_at: chrono::Utc::now(),
        updated_at: chrono::Utc::now(),
    };
    metadata.create_video(&video, &upload).await.unwrap();

    let master_key = StorageKeys::cmaf_master_hls(video_id).unwrap();
    let master_body = "#EXTM3U\n#EXT-X-VERSION:6\n#EXT-X-STREAM-INF:BANDWIDTH=1200000,RESOLUTION=1280x720\nv_720p/prog.m3u8\n";
    storage
        .put_bytes(
            &master_key,
            bytes::Bytes::from_static(master_body.as_bytes()),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn playback_router_serves_streams_and_abr_config_and_rejects_control_admin_worker_routes() {
    let (_dir, state, storage) = setup_playback_state(true, AuthMode::Disabled, None).await;
    seed_ready_video(state.metadata.as_ref(), storage.as_ref(), "vid_pb_iso_1").await;

    let app = build_playback_router(state);

    // Playback endpoints work
    let master_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_pb_iso_1/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(master_res.status(), StatusCode::OK);
    let master_bytes = master_res.into_body().collect().await.unwrap().to_bytes();
    let master_text = String::from_utf8(master_bytes.to_vec()).unwrap();
    assert!(master_text.contains("v_720p/prog.m3u8"));

    let abr_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos/vid_pb_iso_1/abr-config")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(abr_res.status(), StatusCode::OK);
    let abr_bytes = abr_res.into_body().collect().await.unwrap().to_bytes();
    let abr_json: Value = serde_json::from_slice(&abr_bytes).unwrap();
    assert_eq!(abr_json["video_id"], "vid_pb_iso_1");

    // Health probes work
    let health_res = app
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
    assert_eq!(health_res.status(), StatusCode::OK);
    let health_bytes = health_res.into_body().collect().await.unwrap().to_bytes();
    let health_json: Value = serde_json::from_slice(&health_bytes).unwrap();
    assert_eq!(health_json["status"], "ok");
    assert_eq!(health_json["worker_enabled"], false);

    // Control plane, admin, and worker routes MUST all return 404 Not Found
    let forbidden_control_routes = [
        (Method::POST, "/v1/videos"),
        (Method::GET, "/v1/videos"),
        (Method::GET, "/v1/videos/vid_pb_iso_1"),
        (Method::DELETE, "/v1/videos/vid_pb_iso_1"),
        (Method::POST, "/v1/videos/vid_pb_iso_1/playback-session"),
        (Method::GET, "/v1/admin/overview"),
        (Method::GET, "/v1/storage/profiles"),
        (Method::POST, "/v1/internal/workers/jobs/claim"),
        (Method::POST, "/v1/internal/workers/jobs/job1/complete"),
        (Method::GET, "/admin/"),
        (Method::GET, "/admin"),
        (Method::GET, "/v1/diagnostics/logs"),
        (Method::GET, "/v1/audit/events"),
    ];

    for (method, uri) in forbidden_control_routes {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method.clone())
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::NOT_FOUND,
            "expected 404 Not Found for {method} {uri} on playback router"
        );
    }
}

#[tokio::test]
async fn playback_router_enforces_401_on_private_streams_and_accepts_signed_playback_token() {
    let secret = "playback-isolation-secret-32-bytes!";
    let (_dir, state, storage) = setup_playback_state(false, AuthMode::ApiKey, Some(secret)).await;
    seed_ready_video(state.metadata.as_ref(), storage.as_ref(), "vid_pb_priv_1").await;

    let app = build_playback_router(state);

    // Unauthenticated requests to master.m3u8 and abr-config must fail with 401
    for uri in [
        "/streams/vid_pb_priv_1/master.m3u8",
        "/v1/videos/vid_pb_priv_1/abr-config",
    ] {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::UNAUTHORIZED,
            "expected 401 Unauthorized for private {uri}"
        );
    }

    // Signed playback token succeeds on both master.m3u8 and abr-config
    let exp = chrono::Utc::now().timestamp() + 300;
    let tok = sign_playback_token_at(secret, "vid_pb_priv_1", exp);
    let master_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/streams/vid_pb_priv_1/master.m3u8?token={tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(master_ok.status(), StatusCode::OK);

    let abr_ok = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos/vid_pb_priv_1/abr-config")
                .header("x-playback-token", tok)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(abr_ok.status(), StatusCode::OK);
}

#[tokio::test]
async fn streams_burst_rate_limiter_enforces_independent_stream_ceiling() {
    let (_dir, mut state, storage) = setup_playback_state(true, AuthMode::Disabled, None).await;
    seed_ready_video(state.metadata.as_ref(), storage.as_ref(), "vid_pb_burst").await;

    state.config.server.streams_rate_limit_rps = 5;
    state.config.server.streams_rate_limit_burst = 2;
    state.streams_rate_limiter = Arc::new(TokenBucketRateLimiter::streams_from_config(
        &state.config.server,
    ));

    let app = build_playback_router(state);

    for attempt in 0..2 {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/streams/vid_pb_burst/master.m3u8")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::OK,
            "burst attempt {attempt} allowed"
        );
    }

    let limited = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_pb_burst/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(limited.headers().get("retry-after").unwrap(), "1");

    // Non-/streams/* route (/watch/{id}) is unaffected by the /streams/* burst limiter
    let watch = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/watch/vid_pb_burst")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(watch.status(), StatusCode::TEMPORARY_REDIRECT);
}

#[tokio::test]
async fn playback_plane_cookie_enabled_false_rejects_stream_pb_cookie_while_allowing_header_and_query(
) {
    let secret = "0123456789abcdef0123456789abcdef";
    let (_dir, state, storage) =
        setup_playback_state(false, AuthMode::Disabled, Some(secret)).await;
    seed_ready_video(state.metadata.as_ref(), storage.as_ref(), "vid_pb_nocookie").await;

    let mut policy = state.runtime_policy.get().await;
    policy.abr_player.cookie_enabled = false;
    state.runtime_policy.set(policy).await;

    let app = build_playback_router(state);
    let exp = chrono::Utc::now().timestamp() + 300;
    let tok = sign_playback_token_at(secret, "vid_pb_nocookie", exp);

    // Cookie authentication MUST be rejected with 401 when cookie_enabled = false.
    let cookie_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_pb_nocookie/master.m3u8")
                .header("cookie", format!("stream_pb={tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cookie_res.status(), StatusCode::UNAUTHORIZED);

    // X-Playback-Token and ?token= MUST continue working cleanly.
    let hdr_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_pb_nocookie/master.m3u8")
                .header("x-playback-token", &tok)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(hdr_res.status(), StatusCode::OK);

    let qry_res = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/streams/vid_pb_nocookie/master.m3u8?token={tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(qry_res.status(), StatusCode::OK);
}

struct RolloverPrefixSigner {
    bucket: std::sync::atomic::AtomicU64,
}

impl EdgeUrlSigner for RolloverPrefixSigner {
    fn sign_url<'life0, 'life1, 'async_trait>(
        &'life0 self,
        raw_url: &'life1 str,
        _expires_in_secs: u64,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = stream_core::CoreResult<String>> + Send + 'async_trait,
        >,
    >
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let b = self.bucket.load(std::sync::atomic::Ordering::SeqCst);
        let signed = self.apply_prefix_query(
            raw_url,
            &format!("Policy=p{b}&Signature=sig{b}&Key-Pair-Id=K1"),
        );
        Box::pin(async move { Ok(signed) })
    }

    fn sign_prefix_query<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _raw_prefix_wildcard_url: &'life1 str,
        _expires_in_secs: u64,
        _bucket_secs: u64,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = stream_core::CoreResult<Option<String>>>
                + Send
                + 'async_trait,
        >,
    >
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        let b = self.bucket.load(std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move { Ok(Some(format!("Policy=p{b}&Signature=sig{b}&Key-Pair-Id=K1"))) })
    }

    fn is_per_request_signed(&self) -> bool {
        true
    }

    fn supports_prefix_signing(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn warm_manifest_cache_emits_updated_prefix_signatures_after_bucket_rollover() {
    let (_dir, mut state, storage) = setup_playback_state(true, AuthMode::Disabled, None).await;
    seed_ready_video(state.metadata.as_ref(), storage.as_ref(), "vid_pb_rollover").await;

    let variant_key = StorageKeys::cmaf_file("vid_pb_rollover", "v_720p/prog.m3u8").unwrap();
    let variant_body = "#EXTM3U\n#EXT-X-VERSION:6\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n";
    storage
        .put_bytes(
            &variant_key,
            bytes::Bytes::from_static(variant_body.as_bytes()),
        )
        .await
        .unwrap();

    let vtt_key = StorageKeys::storyboard_vtt("vid_pb_rollover").unwrap();
    let vtt_body = "WEBVTT\n\n00:00:00.000 --> 00:00:04.000\nsprite.jpg#xywh=0,0,160,90\n";
    storage
        .put_bytes(&vtt_key, bytes::Bytes::from_static(vtt_body.as_bytes()))
        .await
        .unwrap();

    let signer = Arc::new(RolloverPrefixSigner {
        bucket: std::sync::atomic::AtomicU64::new(1),
    });
    state.config.storage.public_base_url = Some("https://cdn.example.com".to_string());
    state.config.storage.edge_signing_mode = stream_core::EdgeSigningMode::CloudFrontPrefix;
    state.url_signer = signer.clone();
    let mut policy = state.runtime_policy.get().await;
    policy.abr_player.direct_segment_uris = true;
    state.runtime_policy.set(policy).await;

    let manifest_cache = Arc::clone(&state.manifest_cache);
    let app = build_playback_router(state);

    // Bucket 1: warms manifest_cache and serves sig1
    let pl1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_pb_rollover/v_720p/prog.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pl1.status(), StatusCode::OK);
    let pl1_etag = pl1.headers().get(axum::http::header::ETAG).unwrap().clone();
    let pl1_text =
        String::from_utf8(pl1.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    assert!(pl1_text.contains("Signature=sig1"));

    let vtt1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_pb_rollover/storyboard.vtt")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(vtt1.status(), StatusCode::OK);
    let vtt1_text = String::from_utf8(
        vtt1.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(vtt1_text.contains("Signature=sig1"));

    // Verify manifest_cache holds the unsigned template (no baked signature)
    let cached_pl = manifest_cache
        .get(&stream_core::ManifestCacheKey {
            video_id: "vid_pb_rollover".to_string(),
            artifact_path: "v_720p/prog.m3u8".to_string(),
            variant_key: String::new(),
        })
        .expect("variant template should be cached");
    assert!(!cached_pl.body.contains("sig1"));

    // Roll over to bucket 2 WITHOUT clearing manifest_cache
    signer.bucket.store(2, std::sync::atomic::Ordering::SeqCst);

    let pl2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_pb_rollover/v_720p/prog.m3u8")
                .header(axum::http::header::IF_NONE_MATCH, pl1_etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pl2.status(), StatusCode::OK);
    let pl2_text =
        String::from_utf8(pl2.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    assert!(pl2_text.contains("Signature=sig2"), "got: {pl2_text}");
    assert!(!pl2_text.contains("sig1"), "served stale sig1: {pl2_text}");

    let vtt2 = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_pb_rollover/storyboard.vtt")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(vtt2.status(), StatusCode::OK);
    let vtt2_text = String::from_utf8(
        vtt2.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(vtt2_text.contains("Signature=sig2"), "got: {vtt2_text}");
    assert!(
        !vtt2_text.contains("sig1"),
        "served stale sig1: {vtt2_text}"
    );
}

#[tokio::test]
async fn warm_manifest_cache_updates_dash_mpd_prefix_signatures_after_rollover() {
    let (_dir, mut state, storage) = setup_playback_state(true, AuthMode::Disabled, None).await;
    let video_id = "vid_mpd_rollover";
    let mut video = VideoAsset::new_vod(
        video_id,
        Some("DASH Rollover Test".into()),
        Some("sample.mp4".into()),
        None,
    );
    video.status = VideoStatus::Ready;
    video.has_dash = true;
    video.storage_location = "local".to_string();
    let upload = UploadSession {
        id: format!("upl_{video_id}"),
        video_id: video_id.to_string(),
        target_key: StorageKeys::raw_source(video_id, "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 128,
        received_bytes: 128,
        completed: true,
        created_at: chrono::Utc::now(),
        updated_at: chrono::Utc::now(),
    };
    state.metadata.create_video(&video, &upload).await.unwrap();

    let mpd_key = StorageKeys::cmaf_manifest_dash(video_id).unwrap();
    let mpd_raw = r#"<?xml version="1.0" encoding="utf-8"?><MPD type="static"><Period><AdaptationSet mimeType="video/mp4"><Representation id="v_720p"><SegmentTemplate initialization="v_720p/init.mp4" media="v_720p/seg_$Number%05d$.m4s"/></Representation></AdaptationSet></Period></MPD>"#;
    storage
        .put_bytes(&mpd_key, bytes::Bytes::from_static(mpd_raw.as_bytes()))
        .await
        .unwrap();

    let signer = Arc::new(RolloverPrefixSigner {
        bucket: std::sync::atomic::AtomicU64::new(1),
    });
    state.config.storage.public_base_url = Some("https://cdn.example.com".to_string());
    state.config.storage.edge_signing_mode = stream_core::EdgeSigningMode::CloudFrontPrefix;
    state.url_signer = signer.clone();
    let mut policy = state.runtime_policy.get().await;
    policy.abr_player.direct_segment_uris = true;
    state.runtime_policy.set(policy).await;

    let manifest_cache = Arc::clone(&state.manifest_cache);
    let app = build_playback_router(state);

    let mpd1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_mpd_rollover/manifest.mpd")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mpd1.status(), StatusCode::OK);
    let mpd1_etag = mpd1
        .headers()
        .get(axum::http::header::ETAG)
        .unwrap()
        .clone();
    let mpd1_text = String::from_utf8(
        mpd1.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        mpd1_text
            .contains("<BaseURL>https://cdn.example.com/videos/vid_mpd_rollover/cmaf/</BaseURL>"),
        "expected query-free BaseURL in mpd1: {mpd1_text}"
    );
    assert!(
        mpd1_text.contains("v_720p/init.mp4?Policy=p1&amp;Signature=sig1")
            || mpd1_text.contains("v_720p/init.mp4?Policy=p1&Signature=sig1"),
        "expected signed initialization in mpd1: {mpd1_text}"
    );
    assert!(
        mpd1_text.contains("v_720p/seg_$Number%05d$.m4s?Policy=p1&amp;Signature=sig1")
            || mpd1_text.contains("v_720p/seg_$Number%05d$.m4s?Policy=p1&Signature=sig1"),
        "expected signed media template in mpd1: {mpd1_text}"
    );

    let cached_mpd = manifest_cache
        .get(&stream_core::ManifestCacheKey {
            video_id: video_id.to_string(),
            artifact_path: "manifest.mpd".to_string(),
            variant_key: String::new(),
        })
        .expect("mpd template should be cached");
    assert!(!cached_mpd.body.contains("sig1"));

    // Verify API playback ?token= is never leaked onto CDN-routed <SegmentTemplate> URIs
    let mpd_with_tok = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_mpd_rollover/manifest.mpd?token=ignored.when.cdn.prefix")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mpd_with_tok.status(), StatusCode::OK);
    let mpd_tok_text = String::from_utf8(
        mpd_with_tok
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        !mpd_tok_text.contains("token=ignored.when.cdn.prefix"),
        "API token must not be appended to CDN-routed DASH templates: {mpd_tok_text}"
    );

    signer.bucket.store(2, std::sync::atomic::Ordering::SeqCst);

    let mpd2 = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_mpd_rollover/manifest.mpd")
                .header(axum::http::header::IF_NONE_MATCH, mpd1_etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mpd2.status(), StatusCode::OK);
    let mpd2_text = String::from_utf8(
        mpd2.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(mpd2_text.contains("Signature=sig2"), "got: {mpd2_text}");
    assert!(
        !mpd2_text.contains("sig1"),
        "served stale sig1: {mpd2_text}"
    );
}

#[tokio::test]
async fn auto_mode_with_prefix_signer_clamps_mpd_cache_control_ttl_to_bucket() {
    let (_dir, mut state, storage) = setup_playback_state(true, AuthMode::Disabled, None).await;
    let video_id = "vid_auto_ttl";
    let mut video = VideoAsset::new_vod(
        video_id,
        Some("Auto TTL".into()),
        Some("auto.mp4".into()),
        None,
    );
    video.status = VideoStatus::Ready;
    video.has_dash = true;
    video.storage_location = "local".into();
    let upload = UploadSession {
        id: "up_auto_ttl".into(),
        video_id: video_id.into(),
        target_key: StorageKeys::raw_source(video_id, "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 128,
        received_bytes: 128,
        completed: true,
        created_at: chrono::Utc::now(),
        updated_at: chrono::Utc::now(),
    };
    state.metadata.create_video(&video, &upload).await.unwrap();
    let mpd_key = StorageKeys::cmaf_manifest_dash(video_id).unwrap();
    let mpd_raw = r#"<?xml version="1.0" encoding="utf-8"?><MPD type="static"><Period><AdaptationSet mimeType="video/mp4"><Representation id="v_720p"><SegmentTemplate initialization="v_720p/init.mp4" media="v_720p/seg_$Number%05d$.m4s"/></Representation></AdaptationSet></Period></MPD>"#;
    storage
        .put_bytes(&mpd_key, bytes::Bytes::from_static(mpd_raw.as_bytes()))
        .await
        .unwrap();

    state.config.storage.public_base_url = Some("https://cdn.example.com".to_string());
    state.config.storage.edge_signing_mode = stream_core::EdgeSigningMode::Auto;
    state.config.storage.signed_url_ttl_secs = 300;
    state.url_signer = Arc::new(RolloverPrefixSigner {
        bucket: std::sync::atomic::AtomicU64::new(1),
    });
    let mut policy = state.runtime_policy.get().await;
    policy.abr_player.direct_segment_uris = true;
    policy.edge_delivery.edge_signing_mode = Some("auto".into());
    policy.edge_delivery.signed_url_ttl_secs = 300;
    policy.edge_delivery.cloudfront_prefix_bucket_secs = 45;
    state.runtime_policy.set(policy).await;

    let app = build_playback_router(state);
    let res = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_auto_ttl/manifest.mpd")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let cc = res
        .headers()
        .get(axum::http::header::CACHE_CONTROL)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        cc.contains("max-age=22") && !cc.contains("max-age=150"),
        "expected Auto prefix mode Cache-Control clamped to 45s bucket (half-TTL = 22s), got: {cc}"
    );
}

#[tokio::test]
async fn stream_asset_rejects_duplicate_range_headers_and_allows_ows_range() {
    let (_dir, state, storage) = setup_playback_state(true, AuthMode::Disabled, None).await;

    let video_id = "vid_range_dup";
    let mut video = VideoAsset::new_vod(
        video_id,
        Some("Range Test".into()),
        Some("r.mp4".into()),
        None,
    );
    video.status = VideoStatus::Ready;
    video.storage_location = "local".into();
    let upload = UploadSession {
        id: "up_range_dup".into(),
        video_id: video_id.into(),
        target_key: StorageKeys::raw_source(video_id, "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 10,
        received_bytes: 10,
        completed: true,
        created_at: chrono::Utc::now(),
        updated_at: chrono::Utc::now(),
    };
    state.metadata.create_video(&video, &upload).await.unwrap();
    let seg_key = StorageKeys::cmaf_file(video_id, "v_720p/seg.m4s").unwrap();
    storage
        .put_bytes(&seg_key, bytes::Bytes::from_static(b"0123456789"))
        .await
        .unwrap();

    let app = build_playback_router(state);
    let dup_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_range_dup/v_720p/seg.m4s")
                .header(axum::http::header::RANGE, "bytes=0-1")
                .header(axum::http::header::RANGE, "bytes=2-3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_res.status(), StatusCode::BAD_REQUEST);

    let ows_res = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_range_dup/v_720p/seg.m4s")
                .header(axum::http::header::RANGE, "bytes= 0-3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ows_res.status(), StatusCode::PARTIAL_CONTENT);
    let body = ows_res.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"0123");
}
