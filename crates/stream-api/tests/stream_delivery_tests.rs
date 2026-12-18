use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use http_body_util::BodyExt;
use serde_json::Value;
use stream_api::{
    build_router, AppState, BoundedManifestCache, BoundedReadyStatusCache, IdempotencyLockPool,
    TokenBucketRateLimiter,
};
use stream_core::{
    AllowAllAuthPolicy, AppConfig, AuthContext, AuthPolicy, BoxAsyncRead, ByteStream,
    CancellationRegistry, CoreError, CoreResult, DetectedEncoder, EdgeUrlSigner, ManifestCacheKey,
    ManifestMode, MediaCapabilities, MetadataStore, NoopDiagnosticsLogStore, NoopEdgeUrlSigner,
    NoopJobDispatcher, ObjectMeta, ReadyVideoSummary, Rendition, StorageBackend,
    StorageBackendKind, StorageKeys, TenantScope, UploadHandle, UploadPartRecord, UploadSession,
    VideoAsset, VideoStatus,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::OpenDalStorage;
use tempfile::TempDir;
use tower::ServiceExt;

struct TestHarness {
    _dir: TempDir,
    state: AppState,
    router: axum::Router,
}

async fn test_harness(
    public_base_url: Option<&str>,
    cors_allowed_origins: Vec<String>,
    auth: Option<Arc<dyn AuthPolicy>>,
    web_dir: Option<std::path::PathBuf>,
) -> TestHarness {
    let dir = TempDir::new().unwrap();
    let mut config = AppConfig::default();
    config.server.cors_allowed_origins = cors_allowed_origins;
    config.storage.backend = StorageBackendKind::Local;
    config.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    config.storage.public_base_url = public_base_url.map(ToOwned::to_owned);

    let storage = Arc::new(OpenDalStorage::from_config(&config.storage).await.unwrap());
    let db_path = dir.path().join("test.sqlite");
    let metadata_store = SqliteMetadataStore::connect_and_migrate(&format!(
        "sqlite://{}?mode=rwc",
        db_path.display()
    ))
    .await
    .unwrap();
    let queue = Arc::new(SqliteJobQueue::new(metadata_store.pool().clone()));
    let metadata: Arc<dyn MetadataStore> = Arc::new(metadata_store);
    let cancellations = Arc::new(CancellationRegistry::new());
    let capabilities = MediaCapabilities {
        ffmpeg_available: true,
        ffprobe_available: true,
        shaka_available: false,
        encoder: DetectedEncoder::VideoToolbox,
        supports_hw_scale: false,
    };

    let rate_limiter = Arc::new(TokenBucketRateLimiter::from_config(&config.server));
    let streams_rate_limiter =
        Arc::new(TokenBucketRateLimiter::streams_from_config(&config.server));
    let state = AppState {
        config,
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(
            Arc::clone(&storage) as Arc<dyn StorageBackend>,
            "local",
        )),
        storage,
        metadata,
        queue,
        auth: auth.unwrap_or_else(|| Arc::new(AllowAllAuthPolicy)),
        cancellations,
        control_bus: Arc::new(stream_core::InProcessControlBus::default()),
        runtime_policy: stream_api::RuntimePolicyCache::default(),
        dispatch_bridge: Arc::new(NoopJobDispatcher),
        capabilities,
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter,
        streams_rate_limiter,
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: None,
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let router = build_router(state.clone(), web_dir);

    TestHarness {
        _dir: dir,
        state,
        router,
    }
}

async fn seed_video(
    state: &AppState,
    video_id: &str,
    status: VideoStatus,
    progress_pct: u8,
    has_dash: bool,
    error_message: Option<&str>,
) {
    let now = Utc::now();
    let asset = VideoAsset::new_vod(
        video_id,
        Some(format!("Title {video_id}")),
        Some("clip.mp4".to_string()),
        None,
    );
    let upload = UploadSession {
        id: format!("up-{video_id}"),
        video_id: video_id.to_string(),
        target_key: StorageKeys::raw_source(video_id, "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 128,
        received_bytes: 128,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    state.metadata.create_video(&asset, &upload).await.unwrap();

    if status != VideoStatus::Uploading {
        state
            .metadata
            .transition_video_status(video_id, VideoStatus::Queued, Some(0), None)
            .await
            .unwrap();
    }
    if matches!(
        status,
        VideoStatus::Processing | VideoStatus::Ready | VideoStatus::Failed
    ) {
        state
            .metadata
            .transition_video_status(
                video_id,
                VideoStatus::Processing,
                Some(progress_pct.min(99)),
                None,
            )
            .await
            .unwrap();
    }
    match status {
        VideoStatus::Ready => {
            state
                .metadata
                .set_video_metadata(video_id, 12.5, 1280, 720, has_dash)
                .await
                .unwrap();
            state
                .metadata
                .transition_video_status(video_id, VideoStatus::Ready, Some(100), None)
                .await
                .unwrap();
        }
        VideoStatus::Failed => {
            state
                .metadata
                .transition_video_status(
                    video_id,
                    VideoStatus::Failed,
                    None,
                    error_message.or(Some("ffmpeg exited with code 1")),
                )
                .await
                .unwrap();
        }
        VideoStatus::Deleting => {
            state
                .metadata
                .transition_video_status(video_id, VideoStatus::Deleting, None, None)
                .await
                .unwrap();
        }
        VideoStatus::Deleted => {
            state
                .metadata
                .transition_video_status(video_id, VideoStatus::Deleted, None, None)
                .await
                .unwrap();
        }
        VideoStatus::Uploading | VideoStatus::Queued | VideoStatus::Processing => {}
    }
}

async fn read_json(res: axum::response::Response) -> Value {
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

async fn read_text(res: axum::response::Response) -> String {
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn master_m3u8_returns_202_while_processing_and_206_range_for_m4s_when_ready() {
    let h = test_harness(None, vec!["*".into()], None, None).await;

    // 1. Processing(40%) -> 202 Accepted with Retry-After: 2 and progress_pct: 40
    seed_video(
        &h.state,
        "vid-proc",
        VideoStatus::Processing,
        40,
        false,
        None,
    )
    .await;
    let res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-proc/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::ACCEPTED);
    assert_eq!(res.headers().get(header::RETRY_AFTER).unwrap(), "2");
    let body = read_json(res).await;
    assert_eq!(body["video_id"], "vid-proc");
    assert_eq!(body["status"], "processing");
    assert_eq!(body["progress_pct"], 40);

    // Segment access while processing -> 202
    let seg_proc = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-proc/v_360p/seg_00001.m4s")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seg_proc.status(), StatusCode::ACCEPTED);

    // Failed -> 422 processing_failed
    seed_video(
        &h.state,
        "vid-fail",
        VideoStatus::Failed,
        25,
        false,
        Some("codec unsupported"),
    )
    .await;
    let fail_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-fail/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail_res.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let fail_json = read_json(fail_res).await;
    assert_eq!(fail_json["error"], "processing_failed");
    assert!(fail_json["message"]
        .as_str()
        .unwrap()
        .contains("codec unsupported"));

    // Deleted -> 404
    seed_video(&h.state, "vid-del", VideoStatus::Deleted, 0, false, None).await;
    let del_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-del/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_res.status(), StatusCode::NOT_FOUND);

    // 2. Ready (has_dash = false) -> GET /streams/{id}/manifest.mpd -> 404 dash_not_available
    seed_video(&h.state, "vid-nodash", VideoStatus::Ready, 100, false, None).await;
    let nodash_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-nodash/manifest.mpd")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(nodash_res.status(), StatusCode::NOT_FOUND);
    let nodash_json = read_json(nodash_res).await;
    assert_eq!(nodash_json["error"], "dash_not_available");

    // 3. Ready with full CMAF + poster artifacts
    seed_video(&h.state, "vid-ready", VideoStatus::Ready, 100, true, None).await;
    let master_m3u8 = "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=640x360\nv_360p/playlist.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=2800000,RESOLUTION=1280x720\nv_720p/playlist.m3u8\n";
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-ready").unwrap(),
            Bytes::from_static(master_m3u8.as_bytes()),
        )
        .await
        .unwrap();
    let mpd = "<?xml version=\"1.0\"?>\n<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\">\n  <Period id=\"0\"/>\n</MPD>\n";
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_manifest_dash("vid-ready").unwrap(),
            Bytes::from_static(mpd.as_bytes()),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-ready", "v_360p/seg_00001.m4s").unwrap(),
            Bytes::from_static(b"0123456789"),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-ready", "v_360p/init.mp4").unwrap(),
            Bytes::from_static(b"INITMP4DATA"),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::poster_thumbnail("vid-ready").unwrap(),
            Bytes::from_static(b"\xff\xd8\xff\xe0JPEG"),
        )
        .await
        .unwrap();

    // Master playlist filtering
    let master_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-ready/master.m3u8?profiles=360p")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(master_res.status(), StatusCode::OK);
    assert_eq!(
        master_res.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/vnd.apple.mpegurl"
    );
    assert_eq!(
        master_res.headers().get(header::CACHE_CONTROL).unwrap(),
        "public, max-age=300"
    );
    assert_eq!(master_res.headers().get(header::VARY).unwrap(), "Origin");
    assert!(master_res.headers().get(header::ETAG).is_some());
    let master_text = read_text(master_res).await;
    assert!(master_text.contains("v_360p/playlist.m3u8"));
    assert!(!master_text.contains("v_720p"));

    // Invalid profile filter -> 400 Bad Request
    let bad_prof = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-ready/master.m3u8?profiles=4k")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_prof.status(), StatusCode::BAD_REQUEST);

    // DASH manifest
    let mpd_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-ready/manifest.mpd")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mpd_res.status(), StatusCode::OK);
    assert_eq!(
        mpd_res.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/dash+xml"
    );
    assert_eq!(
        mpd_res.headers().get(header::CACHE_CONTROL).unwrap(),
        "public, max-age=300"
    );
    assert_eq!(mpd_res.headers().get(header::VARY).unwrap(), "Origin");
    assert!(mpd_res.headers().get(header::ETAG).is_some());

    // Range request on .m4s -> 206 Partial Content + immutable Cache-Control
    let range_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-ready/v_360p/seg_00001.m4s")
                .header(header::RANGE, "bytes=0-3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(range_res.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        range_res.headers().get(header::ACCEPT_RANGES).unwrap(),
        "bytes"
    );
    assert_eq!(
        range_res.headers().get(header::CONTENT_RANGE).unwrap(),
        "bytes 0-3/10"
    );
    assert_eq!(
        range_res.headers().get(header::CONTENT_LENGTH).unwrap(),
        "4"
    );
    assert_eq!(
        range_res.headers().get(header::CACHE_CONTROL).unwrap(),
        "public, max-age=31536000, immutable"
    );
    assert_eq!(
        range_res.headers().get(header::CONTENT_TYPE).unwrap(),
        "video/iso.segment"
    );
    let partial_bytes = range_res.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(partial_bytes.as_ref(), b"0123");

    // Full request on init.mp4 -> 200 OK + video/mp4 + immutable Cache-Control
    let init_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-ready/v_360p/init.mp4")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(init_res.status(), StatusCode::OK);
    assert_eq!(
        init_res.headers().get(header::ACCEPT_RANGES).unwrap(),
        "bytes"
    );
    assert_eq!(
        init_res.headers().get(header::CONTENT_LENGTH).unwrap(),
        "11"
    );
    assert_eq!(
        init_res.headers().get(header::CACHE_CONTROL).unwrap(),
        "public, max-age=31536000, immutable"
    );
    assert_eq!(
        init_res.headers().get(header::CONTENT_TYPE).unwrap(),
        "video/mp4"
    );

    // HEAD /streams/vid-ready/v_360p/init.mp4 -> 200 OK + Content-Length: 11 + empty body
    let head_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri("/streams/vid-ready/v_360p/init.mp4")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head_res.status(), StatusCode::OK);
    assert_eq!(
        head_res.headers().get(header::CONTENT_LENGTH).unwrap(),
        "11"
    );
    assert!(head_res
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .is_empty());

    // Mismatched If-Range + Range -> 200 OK full entity instead of 206 Partial Content
    let if_range_mismatch = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-ready/v_360p/seg_00001.m4s")
                .header(header::IF_RANGE, "\"stale-etag\"")
                .header(header::RANGE, "bytes=0-3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(if_range_mismatch.status(), StatusCode::OK);
    assert_eq!(
        if_range_mismatch
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .as_ref(),
        b"0123456789"
    );

    // Unsatisfiable range -> 416 Range Not Satisfiable + Content-Range: bytes */10
    let unsat_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-ready/v_360p/seg_00001.m4s")
                .header(header::RANGE, "bytes=999-1000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unsat_res.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(
        unsat_res.headers().get(header::CONTENT_RANGE).unwrap(),
        "bytes */10"
    );

    // Malformed range -> 400 Bad Request
    let mal_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-ready/v_360p/seg_00001.m4s")
                .header(header::RANGE, "items=0-3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mal_res.status(), StatusCode::BAD_REQUEST);

    // Poster thumbnail via both /poster.jpg and /thumbnails/poster.jpg
    for poster_path in [
        "/streams/vid-ready/poster.jpg",
        "/streams/vid-ready/thumbnails/poster.jpg",
    ] {
        let poster_res = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(poster_path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(poster_res.status(), StatusCode::OK);
        assert_eq!(
            poster_res.headers().get(header::CONTENT_TYPE).unwrap(),
            "image/jpeg"
        );
        let bytes = poster_res.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(bytes.as_ref(), b"\xff\xd8\xff\xe0JPEG");
    }

    // Path traversal blocked
    let trav_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-ready/../raw/source.mp4")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        trav_res.status() == StatusCode::BAD_REQUEST || trav_res.status() == StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn cdn_public_base_url_rewrites_master_media_playlist_and_mpd() {
    let h = test_harness(
        Some("https://cdn.example.com/assets"),
        vec!["*".into()],
        None,
        None,
    )
    .await;

    seed_video(&h.state, "vid-cdn", VideoStatus::Ready, 100, true, None).await;
    let master = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=2800000\nv_720p/playlist.m3u8\n";
    let media =
        "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:6.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n";
    let mpd = "<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\"><Period id=\"0\"/></MPD>";

    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-cdn").unwrap(),
            Bytes::from(master),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-cdn", "v_720p/playlist.m3u8").unwrap(),
            Bytes::from(media),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_manifest_dash("vid-cdn").unwrap(),
            Bytes::from(mpd),
        )
        .await
        .unwrap();

    let master_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cdn/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(master_res.status(), StatusCode::OK);
    let master_body = read_text(master_res).await;
    assert!(master_body
        .contains("https://cdn.example.com/assets/videos/vid-cdn/cmaf/v_720p/playlist.m3u8"));

    let media_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cdn/v_720p/playlist.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(media_res.status(), StatusCode::OK);
    assert_eq!(
        media_res.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/vnd.apple.mpegurl"
    );
    let media_body = read_text(media_res).await;
    assert!(media_body.contains(
        "#EXT-X-MAP:URI=\"https://cdn.example.com/assets/videos/vid-cdn/cmaf/v_720p/init.mp4\""
    ));
    assert!(media_body
        .contains("https://cdn.example.com/assets/videos/vid-cdn/cmaf/v_720p/seg_00001.m4s"));

    let mpd_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cdn/manifest.mpd")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mpd_res.status(), StatusCode::OK);
    let mpd_body = read_text(mpd_res).await;
    assert!(
        mpd_body.contains("<BaseURL>https://cdn.example.com/assets/videos/vid-cdn/cmaf/</BaseURL>")
    );
}

struct RejectingAuthPolicy;

#[async_trait]
impl AuthPolicy for RejectingAuthPolicy {
    async fn authorize(&self, ctx: AuthContext) -> CoreResult<TenantScope> {
        if ctx.bearer_token.as_deref() == Some("valid-token") {
            Ok(TenantScope::default())
        } else {
            Err(CoreError::Unauthorized("missing valid bearer token".into()))
        }
    }
}

#[tokio::test]
async fn build_router_configures_cors_headers_auth_and_static_web_dir() {
    let web_temp = TempDir::new().unwrap();
    std::fs::write(web_temp.path().join("index.html"), "<h1>Player</h1>").unwrap();

    let h = test_harness(
        None,
        vec!["https://player.example.com".into()],
        Some(Arc::new(RejectingAuthPolicy)),
        Some(web_temp.path().to_path_buf()),
    )
    .await;

    seed_video(&h.state, "vid-auth", VideoStatus::Ready, 100, false, None).await;
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-auth", "v_360p/seg_00001.m4s").unwrap(),
            Bytes::from_static(b"abcd"),
        )
        .await
        .unwrap();

    // Unauthenticated stream request -> 401
    let unauth = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-auth/v_360p/seg_00001.m4s")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // Authenticated stream request with configured Origin -> CORS headers exposed
    let authed = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-auth/v_360p/seg_00001.m4s")
                .header(header::AUTHORIZATION, "Bearer valid-token")
                .header(header::ORIGIN, "https://player.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(authed.status(), StatusCode::OK);
    assert_eq!(
        authed
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .unwrap(),
        "https://player.example.com"
    );
    let exposed = authed
        .headers()
        .get(header::ACCESS_CONTROL_EXPOSE_HEADERS)
        .unwrap()
        .to_str()
        .unwrap()
        .to_ascii_lowercase();
    for expected_header in [
        "tus-resumable",
        "upload-offset",
        "upload-length",
        "location",
        "content-range",
        "accept-ranges",
        "content-length",
    ] {
        assert!(
            exposed.contains(expected_header),
            "expected '{expected_header}' in Access-Control-Expose-Headers: {exposed}"
        );
    }

    // Static web fallback serves index.html
    let web_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(web_res.status(), StatusCode::OK);
    let html = read_text(web_res).await;
    assert_eq!(html, "<h1>Player</h1>");
}

#[tokio::test]
async fn build_router_serves_real_web_dashboard_and_handles_cors_preflight() {
    let real_web_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../web");
    assert!(
        real_web_dir.join("index.html").is_file(),
        "expected web/index.html at {}",
        real_web_dir.display()
    );

    let h = test_harness(
        None,
        vec!["http://127.0.0.1:5173".into()],
        None,
        Some(real_web_dir),
    )
    .await;

    for (uri, expected_snippet) in [
        ("/", "Stream Studio"),
        ("/styles.css", ".studio-header"),
        ("/app.js", "TUS_VERSION"),
    ] {
        let res = h
            .router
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
        assert_eq!(res.status(), StatusCode::OK, "GET {uri} should return 200");
        let body = read_text(res).await;
        assert!(
            body.contains(expected_snippet),
            "GET {uri} response missing expected snippet '{expected_snippet}'"
        );
    }

    // Verify OPTIONS preflight CORS headers for decoupled browser origin
    let preflight = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::OPTIONS)
                .uri("/v1/videos")
                .header(header::ORIGIN, "http://127.0.0.1:5173")
                .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .header(
                    header::ACCESS_CONTROL_REQUEST_HEADERS,
                    "content-type,tus-resumable,upload-length",
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        preflight.status().is_success(),
        "preflight status was {}",
        preflight.status()
    );
    assert_eq!(
        preflight
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .unwrap(),
        "http://127.0.0.1:5173"
    );
}

#[tokio::test]
async fn build_cors_layer_fails_closed_when_all_configured_origins_are_invalid() {
    let h = test_harness(None, vec!["invalid\norigin".into()], None, None).await;

    let res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz")
                .header(header::ORIGIN, "https://evil.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert!(
        res.headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none(),
        "invalid CORS origins must fail closed, not widen to AllowOrigin::any()"
    );
}

#[tokio::test]
async fn etag_vary_origin_and_if_none_match_304_work_for_manifests_and_segments() {
    let h = test_harness(None, vec!["*".into()], None, None).await;

    seed_video(&h.state, "vid-cache", VideoStatus::Ready, 100, true, None).await;
    let master_m3u8 =
        "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nv_360p/playlist.m3u8\n";
    let media_m3u8 =
        "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:6.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n";
    let mpd = "<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\"><Period id=\"0\"/></MPD>";

    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-cache").unwrap(),
            Bytes::from_static(master_m3u8.as_bytes()),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-cache", "v_360p/playlist.m3u8").unwrap(),
            Bytes::from_static(media_m3u8.as_bytes()),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_manifest_dash("vid-cache").unwrap(),
            Bytes::from_static(mpd.as_bytes()),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-cache", "v_360p/seg_00001.m4s").unwrap(),
            Bytes::from_static(b"SEGMENTBYTES"),
        )
        .await
        .unwrap();

    // 1. master.m3u8 emits ETag + Vary: Origin + Cache-Control: public, max-age=300
    let master_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cache/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(master_res.status(), StatusCode::OK);
    assert_eq!(master_res.headers().get(header::VARY).unwrap(), "Origin");
    assert_eq!(
        master_res.headers().get(header::CACHE_CONTROL).unwrap(),
        "public, max-age=300"
    );
    let master_etag = master_res
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(master_etag.starts_with('"') && master_etag.ends_with('"'));

    // Matching If-None-Match (comma-separated list) -> 304 Not Modified with empty body
    let master_304 = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cache/master.m3u8")
                .header(header::IF_NONE_MATCH, format!("\"stale\", {master_etag}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(master_304.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(
        master_304.headers().get(header::ETAG).unwrap(),
        &master_etag
    );
    assert_eq!(master_304.headers().get(header::VARY).unwrap(), "Origin");
    assert_eq!(
        master_304.headers().get(header::CACHE_CONTROL).unwrap(),
        "public, max-age=300"
    );
    assert!(master_304
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .is_empty());

    // Media playlist without public_base_url also emits ETag + Vary: Origin + 304
    let media_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cache/v_360p/playlist.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(media_res.status(), StatusCode::OK);
    let media_etag = media_res
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let media_304 = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cache/v_360p/playlist.m3u8")
                .header(header::IF_NONE_MATCH, &media_etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(media_304.status(), StatusCode::NOT_MODIFIED);

    // 2. Segment .m4s emits ETag + Vary: Origin + immutable Cache-Control, and 304 on If-None-Match
    let seg_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cache/v_360p/seg_00001.m4s")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seg_res.status(), StatusCode::OK);
    assert_eq!(seg_res.headers().get(header::VARY).unwrap(), "Origin");
    assert_eq!(
        seg_res.headers().get(header::CACHE_CONTROL).unwrap(),
        "public, max-age=31536000, immutable"
    );
    let seg_etag = seg_res
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    let seg_304 = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cache/v_360p/seg_00001.m4s")
                .header(header::IF_NONE_MATCH, &seg_etag)
                .header(header::RANGE, "bytes=0-3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seg_304.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(seg_304.headers().get(header::ETAG).unwrap(), &seg_etag);
    assert_eq!(seg_304.headers().get(header::VARY).unwrap(), "Origin");
    assert_eq!(
        seg_304.headers().get(header::CACHE_CONTROL).unwrap(),
        "public, max-age=31536000, immutable"
    );
    assert!(seg_304
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .is_empty());

    // Wildcard If-None-Match -> 304
    let seg_wildcard_304 = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cache/v_360p/seg_00001.m4s")
                .header(header::IF_NONE_MATCH, "*")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seg_wildcard_304.status(), StatusCode::NOT_MODIFIED);

    // Mismatched If-None-Match -> 200 OK with body
    let seg_miss = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cache/v_360p/seg_00001.m4s")
                .header(header::IF_NONE_MATCH, "\"different-etag\"")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seg_miss.status(), StatusCode::OK);
    assert_eq!(
        seg_miss
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .as_ref(),
        b"SEGMENTBYTES"
    );

    // 3. LiveSlidingWindow manifest emits Cache-Control: no-cache
    let now = Utc::now();
    let mut live_asset = VideoAsset::new_vod(
        "vid-live",
        Some("Live".to_string()),
        Some("live.mp4".to_string()),
        None,
    );
    live_asset.manifest_mode = ManifestMode::LiveSlidingWindow;
    let live_upload = UploadSession {
        id: "up-vid-live".to_string(),
        video_id: "vid-live".to_string(),
        target_key: StorageKeys::raw_source("vid-live", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 10,
        received_bytes: 10,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    h.state
        .metadata
        .create_video(&live_asset, &live_upload)
        .await
        .unwrap();
    h.state
        .metadata
        .transition_video_status("vid-live", VideoStatus::Queued, Some(0), None)
        .await
        .unwrap();
    h.state
        .metadata
        .transition_video_status("vid-live", VideoStatus::Processing, Some(50), None)
        .await
        .unwrap();
    h.state
        .metadata
        .transition_video_status("vid-live", VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-live").unwrap(),
            Bytes::from_static(master_m3u8.as_bytes()),
        )
        .await
        .unwrap();

    let live_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-live/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(live_res.status(), StatusCode::OK);
    assert_eq!(
        live_res.headers().get(header::CACHE_CONTROL).unwrap(),
        "no-cache"
    );
}

struct CountingStorage {
    inner: Arc<dyn StorageBackend>,
    open_read_calls: AtomicUsize,
    open_read_known_size_calls: AtomicUsize,
    stat_calls: AtomicUsize,
}

impl CountingStorage {
    fn new(inner: Arc<dyn StorageBackend>) -> Self {
        Self {
            inner,
            open_read_calls: AtomicUsize::new(0),
            open_read_known_size_calls: AtomicUsize::new(0),
            stat_calls: AtomicUsize::new(0),
        }
    }

    fn read_count(&self) -> usize {
        self.open_read_calls.load(Ordering::SeqCst)
    }

    fn known_size_read_count(&self) -> usize {
        self.open_read_known_size_calls.load(Ordering::SeqCst)
    }

    fn stat_count(&self) -> usize {
        self.stat_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl StorageBackend for CountingStorage {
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
        self.open_read_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.open_read(key, range).await
    }

    async fn open_read_known_size(
        &self,
        key: &str,
        known_size: u64,
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
        self.open_read_known_size_calls
            .fetch_add(1, Ordering::SeqCst);
        self.inner
            .open_read_known_size(key, known_size, range)
            .await
    }

    async fn stat(&self, key: &str) -> CoreResult<ObjectMeta> {
        self.stat_calls.fetch_add(1, Ordering::SeqCst);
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
async fn compression_layer_compresses_manifests_and_vtt_and_skips_binary_and_range_responses() {
    let h = test_harness(None, vec!["https://player.example.com".into()], None, None).await;
    seed_video(&h.state, "vid-comp", VideoStatus::Ready, 100, true, None).await;

    let master = "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=640x360\nv_360p/playlist.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=2800000,RESOLUTION=1280x720\nv_720p/playlist.m3u8\n";
    let vtt = "WEBVTT\n\n00:00:00.000 --> 00:00:02.000\nsprite.jpg#xywh=0,0,160,90\n\n00:00:02.000 --> 00:00:04.000\nsprite.jpg#xywh=160,0,160,90\n";
    let segment_bytes = vec![0x42u8; 2048];
    let sprite_bytes = vec![0xFFu8, 0xD8, 0xFF, 0xE0, 0x00, 0x10];

    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-comp").unwrap(),
            Bytes::from_static(master.as_bytes()),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::storyboard_vtt("vid-comp").unwrap(),
            Bytes::from_static(vtt.as_bytes()),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-comp", "v_360p/seg_00001.m4s").unwrap(),
            Bytes::from(segment_bytes.clone()),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-comp", "v_360p/init.mp4").unwrap(),
            Bytes::from(segment_bytes.clone()),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::storyboard_sprite("vid-comp").unwrap(),
            Bytes::from(sprite_bytes.clone()),
        )
        .await
        .unwrap();

    // master.m3u8 with Accept-Encoding: gzip -> compressed + CORS preserved
    let gzip_m3u8 = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-comp/master.m3u8")
                .header(header::ACCEPT_ENCODING, "gzip")
                .header(header::ORIGIN, "https://player.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(gzip_m3u8.status(), StatusCode::OK);
    assert_eq!(
        gzip_m3u8.headers().get(header::CONTENT_ENCODING).unwrap(),
        "gzip"
    );
    assert_eq!(
        gzip_m3u8
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .unwrap(),
        "https://player.example.com"
    );
    let m3u8_bytes = gzip_m3u8.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&m3u8_bytes[..2], &[0x1f, 0x8b]);

    // storyboard.vtt with Accept-Encoding: gzip -> compressed
    let gzip_vtt = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-comp/storyboard.vtt")
                .header(header::ACCEPT_ENCODING, "gzip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(gzip_vtt.status(), StatusCode::OK);
    assert_eq!(
        gzip_vtt.headers().get(header::CONTENT_TYPE).unwrap(),
        "text/vtt; charset=utf-8"
    );
    assert_eq!(
        gzip_vtt.headers().get(header::CONTENT_ENCODING).unwrap(),
        "gzip"
    );
    let vtt_bytes = gzip_vtt.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&vtt_bytes[..2], &[0x1f, 0x8b]);

    // .mp4, .m4s (full & 206 Range), and sprite.jpg -> NEVER compressed even with Accept-Encoding: gzip, br
    for uri in [
        "/streams/vid-comp/v_360p/init.mp4",
        "/streams/vid-comp/v_360p/seg_00001.m4s",
        "/streams/vid-comp/sprite.jpg",
    ] {
        let res = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(uri)
                    .header(header::ACCEPT_ENCODING, "gzip, br")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert!(
            res.headers().get(header::CONTENT_ENCODING).is_none(),
            "binary asset {uri} must not be compressed"
        );
    }

    let range_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-comp/v_360p/seg_00001.m4s")
                .header(header::ACCEPT_ENCODING, "gzip, br")
                .header(header::RANGE, "bytes=0-15")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(range_res.status(), StatusCode::PARTIAL_CONTENT);
    assert!(range_res.headers().get(header::CONTENT_ENCODING).is_none());
    let range_bytes = range_res.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(range_bytes.as_ref(), &segment_bytes[..16]);
}

#[tokio::test]
async fn vod_manifest_cache_hits_canonicalizes_profiles_invalidates_on_delete_and_skips_live() {
    let dir = TempDir::new().unwrap();
    let mut config = AppConfig::default();
    config.storage.backend = StorageBackendKind::Local;
    config.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();

    let raw_storage = Arc::new(OpenDalStorage::from_config(&config.storage).await.unwrap());
    let counting_storage = Arc::new(CountingStorage::new(raw_storage));
    let db_path = dir.path().join("test.sqlite");
    let metadata_store = SqliteMetadataStore::connect_and_migrate(&format!(
        "sqlite://{}?mode=rwc",
        db_path.display()
    ))
    .await
    .unwrap();
    let queue = Arc::new(SqliteJobQueue::new(metadata_store.pool().clone()));
    let metadata: Arc<dyn MetadataStore> = Arc::new(metadata_store);
    let rate_limiter = Arc::new(TokenBucketRateLimiter::from_config(&config.server));
    let streams_rate_limiter =
        Arc::new(TokenBucketRateLimiter::streams_from_config(&config.server));
    let state = AppState {
        config,
        storage: counting_storage.clone(),
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(
            counting_storage.clone(),
            "local",
        )),
        metadata,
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
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let router = build_router(state.clone(), None);

    seed_video(&state, "vid-vod", VideoStatus::Ready, 100, true, None).await;
    let master_m3u8 = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nv_360p/playlist.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=2800000\nv_720p/playlist.m3u8\n";
    state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-vod").unwrap(),
            Bytes::from_static(master_m3u8.as_bytes()),
        )
        .await
        .unwrap();

    // 1. First filtered request reads storage once and populates canonicalized cache key "360p,720p"
    let first = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-vod/master.m3u8?profiles=720p,360p")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let etag = first
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_eq!(counting_storage.stat_count(), 1);
    assert_eq!(counting_storage.known_size_read_count(), 1);
    assert_eq!(counting_storage.read_count(), 0);

    // 2. Reordered / duplicated / whitespace-padded profiles query hits cache (zero storage reads)
    let second = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-vod/master.m3u8?profiles=%20360p%20,%20720p,360p")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(counting_storage.stat_count(), 1);
    assert_eq!(counting_storage.known_size_read_count(), 1);

    // 3. 304 If-None-Match also hits cache without storage I/O
    let third_304 = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-vod/master.m3u8?profiles=360p,720p")
                .header(header::IF_NONE_MATCH, &etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(third_304.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(counting_storage.stat_count(), 1);
    assert_eq!(counting_storage.known_size_read_count(), 1);

    // 4. Profile query validation guards (> 256 bytes or > 16 comma items -> 400 Bad Request)
    let too_long = "a".repeat(257);
    let long_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/streams/vid-vod/master.m3u8?profiles={too_long}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(long_res.status(), StatusCode::BAD_REQUEST);

    let too_many = vec!["360p"; 17].join(",");
    let many_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/streams/vid-vod/master.m3u8?profiles={too_many}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(many_res.status(), StatusCode::BAD_REQUEST);

    // 5. DELETE /v1/videos/{id} invalidates cache for that video
    let cached_key = ManifestCacheKey {
        video_id: "vid-vod".to_string(),
        artifact_path: "master.m3u8".to_string(),
        variant_key: "360p,720p".to_string(),
    };
    assert!(state.manifest_cache.get(&cached_key).is_some());
    let del_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/videos/vid-vod")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);
    assert!(state.manifest_cache.get(&cached_key).is_none());

    // 6. LiveSlidingWindow bypasses cache completely on repeated reads
    let now = Utc::now();
    let mut live_asset = VideoAsset::new_vod("vid-live-cache", None, None, None);
    live_asset.manifest_mode = ManifestMode::LiveSlidingWindow;
    let live_upload = UploadSession {
        id: "up-vid-live-cache".to_string(),
        video_id: "vid-live-cache".to_string(),
        target_key: StorageKeys::raw_source("vid-live-cache", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 10,
        received_bytes: 10,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    state
        .metadata
        .create_video(&live_asset, &live_upload)
        .await
        .unwrap();
    state
        .metadata
        .transition_video_status("vid-live-cache", VideoStatus::Queued, Some(0), None)
        .await
        .unwrap();
    state
        .metadata
        .transition_video_status("vid-live-cache", VideoStatus::Processing, Some(50), None)
        .await
        .unwrap();
    state
        .metadata
        .transition_video_status("vid-live-cache", VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();
    state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-live-cache").unwrap(),
            Bytes::from_static(master_m3u8.as_bytes()),
        )
        .await
        .unwrap();

    let live_1 = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-live-cache/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(live_1.status(), StatusCode::OK);
    assert_eq!(counting_storage.known_size_read_count(), 2);

    let live_2 = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-live-cache/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(live_2.status(), StatusCode::OK);
    assert_eq!(counting_storage.known_size_read_count(), 3);
    assert_eq!(counting_storage.read_count(), 0);
    assert!(state
        .manifest_cache
        .get(&ManifestCacheKey {
            video_id: "vid-live-cache".to_string(),
            artifact_path: "master.m3u8".to_string(),
            variant_key: String::new(),
        })
        .is_none());
}

#[tokio::test]
async fn storyboard_vtt_and_sprite_delivery_support_cdn_rewriting_etag_and_range() {
    let h = test_harness(
        Some("https://cdn.example.com/assets"),
        vec!["*".into()],
        None,
        None,
    )
    .await;
    seed_video(&h.state, "vid-sb", VideoStatus::Ready, 100, false, None).await;

    let vtt = "WEBVTT\n\n00:00:00.000 --> 00:00:02.000\nsprite.jpg#xywh=0,0,160,90\n";
    let sprite = b"\xff\xd8\xff\xe0SPRITEDATA";

    h.state
        .storage
        .put_bytes(
            &StorageKeys::storyboard_vtt("vid-sb").unwrap(),
            Bytes::from_static(vtt.as_bytes()),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::storyboard_sprite("vid-sb").unwrap(),
            Bytes::from_static(sprite),
        )
        .await
        .unwrap();

    for vtt_path in [
        "/streams/vid-sb/storyboard.vtt",
        "/streams/vid-sb/thumbnails/storyboard.vtt",
    ] {
        let res = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(vtt_path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/vtt; charset=utf-8"
        );
        assert_eq!(
            res.headers().get(header::CACHE_CONTROL).unwrap(),
            "public, max-age=300"
        );
        let etag = res
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let body = read_text(res).await;
        assert!(body.contains(
            "https://cdn.example.com/assets/videos/vid-sb/thumbnails/sprite.jpg#xywh=0,0,160,90"
        ));

        let res_304 = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(vtt_path)
                    .header(header::IF_NONE_MATCH, &etag)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res_304.status(), StatusCode::NOT_MODIFIED);
    }

    for sprite_path in [
        "/streams/vid-sb/sprite.jpg",
        "/streams/vid-sb/thumbnails/sprite.jpg",
    ] {
        let full = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(sprite_path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(full.status(), StatusCode::OK);
        assert_eq!(
            full.headers().get(header::CONTENT_TYPE).unwrap(),
            "image/jpeg"
        );
        assert_eq!(
            full.headers().get(header::CACHE_CONTROL).unwrap(),
            "public, max-age=300"
        );
        let bytes = full.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(bytes.as_ref(), sprite);
    }

    let sprite_range = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-sb/sprite.jpg")
                .header(header::RANGE, "bytes=4-9")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sprite_range.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        sprite_range.headers().get(header::CONTENT_RANGE).unwrap(),
        "bytes 4-9/14"
    );
    let partial = sprite_range.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(partial.as_ref(), b"SPRITE");
}

struct CountingMetadataStore {
    inner: Arc<dyn MetadataStore>,
    get_video_calls: AtomicUsize,
}

impl CountingMetadataStore {
    fn new(inner: Arc<dyn MetadataStore>) -> Self {
        Self {
            inner,
            get_video_calls: AtomicUsize::new(0),
        }
    }

    fn get_video_count(&self) -> usize {
        self.get_video_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl MetadataStore for CountingMetadataStore {
    async fn create_video(&self, asset: &VideoAsset, upload: &UploadSession) -> CoreResult<()> {
        self.inner.create_video(asset, upload).await
    }

    async fn get_video(&self, video_id: &str) -> CoreResult<VideoAsset> {
        self.get_video_calls.fetch_add(1, Ordering::SeqCst);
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

    async fn set_storyboard_key(
        &self,
        video_id: &str,
        storyboard_key: Option<&str>,
    ) -> CoreResult<()> {
        self.inner
            .set_storyboard_key(video_id, storyboard_key)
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
        completed_at: Option<DateTime<Utc>>,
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
        completed_at: Option<DateTime<Utc>>,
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
        older_than: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<UploadSession>> {
        self.inner.find_expired_uploads(older_than, limit).await
    }

    async fn get_upload_resumption_meta(
        &self,
        upload_id: &str,
    ) -> CoreResult<Option<stream_core::UploadResumptionMeta>> {
        self.inner.get_upload_resumption_meta(upload_id).await
    }

    async fn enqueue_video_deletion(
        &self,
        job: &stream_core::DeletionJobRecord,
    ) -> CoreResult<()> {
        self.inner.enqueue_video_deletion(job).await
    }

    async fn record_audit_event(&self, event: &stream_core::AuditEvent) -> CoreResult<()> {
        self.inner.record_audit_event(event).await
    }

    async fn get_runtime_policy(&self) -> CoreResult<Option<stream_core::RuntimePolicySnapshot>> {
        self.inner.get_runtime_policy().await
    }

    async fn list_storage_profiles(
        &self,
    ) -> CoreResult<Vec<stream_core::StorageProfileRecord>> {
        self.inner.list_storage_profiles().await
    }
}

struct QueryParamEdgeUrlSigner;

#[async_trait]
impl EdgeUrlSigner for QueryParamEdgeUrlSigner {
    async fn sign_url(&self, raw_url: &str, expires_in_secs: u64) -> CoreResult<String> {
        Ok(format!("{raw_url}?exp={expires_in_secs}&sig=test_sig"))
    }
}

async fn custom_harness(
    storage: Option<Arc<dyn StorageBackend>>,
    metadata: Option<Arc<dyn MetadataStore>>,
    url_signer: Option<Arc<dyn EdgeUrlSigner>>,
    public_base_url: Option<&str>,
    redirect_segments_to_public_url: bool,
    signed_url_ttl_secs: u64,
) -> (
    TempDir,
    AppState,
    axum::Router,
    Arc<CountingStorage>,
    Arc<CountingMetadataStore>,
) {
    let dir = TempDir::new().unwrap();
    let mut config = AppConfig::default();
    config.storage.backend = StorageBackendKind::Local;
    config.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    config.storage.public_base_url = public_base_url.map(ToOwned::to_owned);
    config.storage.redirect_segments_to_public_url = redirect_segments_to_public_url;
    config.storage.signed_url_ttl_secs = signed_url_ttl_secs;

    let base_storage: Arc<dyn StorageBackend> = match storage {
        Some(s) => s,
        None => Arc::new(OpenDalStorage::from_config(&config.storage).await.unwrap()),
    };
    let counting_storage = Arc::new(CountingStorage::new(base_storage));

    let base_metadata: Arc<dyn MetadataStore> = match metadata {
        Some(m) => m,
        None => {
            let db_path = dir.path().join("test.sqlite");
            Arc::new(
                SqliteMetadataStore::connect_and_migrate(&format!(
                    "sqlite://{}?mode=rwc",
                    db_path.display()
                ))
                .await
                .unwrap(),
            )
        }
    };
    let queue = Arc::new(SqliteJobQueue::new(
        SqliteMetadataStore::connect_and_migrate(&format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("queue.sqlite").display()
        ))
        .await
        .unwrap()
        .pool()
        .clone(),
    ));
    let counting_metadata = Arc::new(CountingMetadataStore::new(base_metadata));

    let rate_limiter = Arc::new(TokenBucketRateLimiter::from_config(&config.server));
    let streams_rate_limiter =
        Arc::new(TokenBucketRateLimiter::streams_from_config(&config.server));
    let state = AppState {
        config,
        storage: counting_storage.clone(),
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(
            counting_storage.clone(),
            "local",
        )),
        metadata: counting_metadata.clone(),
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
        url_signer: url_signer.unwrap_or_else(|| Arc::new(NoopEdgeUrlSigner)),
        rate_limiter,
        streams_rate_limiter,
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: None,
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let router = build_router(state.clone(), None);
    (dir, state, router, counting_storage, counting_metadata)
}

#[tokio::test]
async fn repeated_m4s_range_requests_hit_db_once_and_stat_once_per_range_request() {
    let (_dir, state, router, counting_storage, counting_metadata) =
        custom_harness(None, None, None, None, false, 300).await;

    seed_video(&state, "vid-hot", VideoStatus::Ready, 100, false, None).await;
    let payload: Vec<u8> = (0..1024).map(|i| (i % 251) as u8).collect();
    state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-hot", "v_360p/seg_00001.m4s").unwrap(),
            Bytes::from(payload.clone()),
        )
        .await
        .unwrap();

    assert_eq!(counting_metadata.get_video_count(), 0);
    assert_eq!(counting_storage.stat_count(), 0);

    // 10 consecutive 206 byte-range requests on Ready VOD video
    for i in 0..10usize {
        let start = i * 64;
        let end = start + 63;
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/streams/vid-hot/v_360p/seg_00001.m4s")
                    .header(header::RANGE, format!("bytes={start}-{end}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body.as_ref(), &payload[start..=end]);
    }

    assert_eq!(
        counting_metadata.get_video_count(),
        1,
        "ready_cache must serve requests 2..=10 with zero DB queries"
    );
    assert_eq!(
        counting_storage.stat_count(),
        10,
        "each range request must call storage.stat exactly once"
    );
    assert_eq!(
        counting_storage.known_size_read_count(),
        10,
        "each range request must use open_read_known_size"
    );
    assert_eq!(
        counting_storage.read_count(),
        0,
        "range delivery must not call open_read (which triggers a duplicate stat)"
    );

    // Non-Ready (Processing) and LiveSlidingWindow videos must NEVER be cached in ready_cache
    seed_video(
        &state,
        "vid-proc-nc",
        VideoStatus::Processing,
        25,
        false,
        None,
    )
    .await;
    for _ in 0..3 {
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/streams/vid-proc-nc/master.m3u8")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::ACCEPTED);
    }
    assert_eq!(counting_metadata.get_video_count(), 4);
    assert!(state.ready_cache.get("vid-proc-nc").is_none());

    let now = Utc::now();
    let mut live_asset = VideoAsset::new_vod("vid-live-nc", None, None, None);
    live_asset.manifest_mode = ManifestMode::LiveSlidingWindow;
    let live_upload = UploadSession {
        id: "up-vid-live-nc".to_string(),
        video_id: "vid-live-nc".to_string(),
        target_key: StorageKeys::raw_source("vid-live-nc", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 10,
        received_bytes: 10,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    state
        .metadata
        .create_video(&live_asset, &live_upload)
        .await
        .unwrap();
    state
        .metadata
        .transition_video_status("vid-live-nc", VideoStatus::Queued, Some(0), None)
        .await
        .unwrap();
    state
        .metadata
        .transition_video_status("vid-live-nc", VideoStatus::Processing, Some(50), None)
        .await
        .unwrap();
    state
        .metadata
        .transition_video_status("vid-live-nc", VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();
    state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-live-nc").unwrap(),
            Bytes::from_static(b"#EXTM3U\n"),
        )
        .await
        .unwrap();

    for _ in 0..3 {
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/streams/vid-live-nc/master.m3u8")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }
    assert_eq!(counting_metadata.get_video_count(), 7);
    assert!(state.ready_cache.get("vid-live-nc").is_none());
}

#[tokio::test]
async fn delete_ready_cached_video_immediately_invalidates_ready_and_manifest_caches() {
    let h = test_harness(None, vec!["*".into()], None, None).await;
    seed_video(
        &h.state,
        "vid-del-cache",
        VideoStatus::Ready,
        100,
        false,
        None,
    )
    .await;

    let master = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nv_360p/playlist.m3u8\n";
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-del-cache").unwrap(),
            Bytes::from_static(master.as_bytes()),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-del-cache", "v_360p/seg_00001.m4s").unwrap(),
            Bytes::from_static(b"SEGMENT"),
        )
        .await
        .unwrap();

    // Populate both ready_cache and manifest_cache
    let m_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-del-cache/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(m_res.status(), StatusCode::OK);

    let s_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-del-cache/v_360p/seg_00001.m4s")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(s_res.status(), StatusCode::OK);

    let m_key = ManifestCacheKey {
        video_id: "vid-del-cache".to_string(),
        artifact_path: "master.m3u8".to_string(),
        variant_key: String::new(),
    };
    assert_eq!(
        h.state.ready_cache.get("vid-del-cache").as_deref(),
        Some(&ReadyVideoSummary {
            tenant_id: None,
            manifest_mode: ManifestMode::Vod,
            has_dash: false,
            storage_location: "local".to_string(),
        })
    );
    assert!(h.state.manifest_cache.get(&m_key).is_some());

    // DELETE /v1/videos/{id}
    let del_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/videos/vid-del-cache")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);
    assert!(h.state.ready_cache.get("vid-del-cache").is_none());
    assert!(h.state.manifest_cache.get(&m_key).is_none());

    // Subsequent playback requests must immediately return 404 Not Found
    for uri in [
        "/streams/vid-del-cache/master.m3u8",
        "/streams/vid-del-cache/v_360p/seg_00001.m4s",
    ] {
        let res = h
            .router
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
            StatusCode::NOT_FOUND,
            "expected 404 after deletion for {uri}"
        );
    }
}

#[tokio::test]
async fn oversized_manifest_exceeding_16_mib_is_rejected_cleanly() {
    let h = test_harness(None, vec!["*".into()], None, None).await;
    seed_video(
        &h.state,
        "vid-oversized",
        VideoStatus::Ready,
        100,
        false,
        None,
    )
    .await;

    let oversized = vec![b'#'; (16 * 1024 * 1024) + 1024];
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-oversized").unwrap(),
            Bytes::from(oversized),
        )
        .await
        .unwrap();

    let res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-oversized/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let body = read_json(res).await;
    assert_eq!(body["error"], "payload_too_large");
}

#[tokio::test]
async fn redirect_segments_to_public_url_redirects_binary_assets_through_edge_url_signer() {
    let (_dir, state, router, counting_storage, _counting_metadata) = custom_harness(
        None,
        None,
        Some(Arc::new(QueryParamEdgeUrlSigner)),
        Some("https://cdn.example.com/edge"),
        true,
        120,
    )
    .await;
    let mut strict_policy = state.runtime_policy.get().await;
    strict_policy.abr_player.direct_segment_uris = false;
    state.runtime_policy.set(strict_policy).await;

    seed_video(&state, "vid-redir", VideoStatus::Ready, 100, true, None).await;
    let master = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nv_360p/playlist.m3u8\n";
    let playlist =
        "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:6.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n";
    let mpd = "<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\"><Period id=\"0\"/></MPD>";
    let vtt = "WEBVTT\n\n00:00:00.000 --> 00:00:02.000\nsprite.jpg#xywh=0,0,160,90\n";

    state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-redir").unwrap(),
            Bytes::from_static(master.as_bytes()),
        )
        .await
        .unwrap();
    state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-redir", "v_360p/playlist.m3u8").unwrap(),
            Bytes::from_static(playlist.as_bytes()),
        )
        .await
        .unwrap();
    state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_manifest_dash("vid-redir").unwrap(),
            Bytes::from_static(mpd.as_bytes()),
        )
        .await
        .unwrap();
    state
        .storage
        .put_bytes(
            &StorageKeys::storyboard_vtt("vid-redir").unwrap(),
            Bytes::from_static(vtt.as_bytes()),
        )
        .await
        .unwrap();
    state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-redir", "v_360p/seg_00001.m4s").unwrap(),
            Bytes::from_static(b"SEGMENTDATA"),
        )
        .await
        .unwrap();
    state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-redir", "v_360p/init.mp4").unwrap(),
            Bytes::from_static(b"INITDATA"),
        )
        .await
        .unwrap();
    state
        .storage
        .put_bytes(
            &StorageKeys::poster_thumbnail("vid-redir").unwrap(),
            Bytes::from_static(b"\xff\xd8\xff\xe0JPEG"),
        )
        .await
        .unwrap();
    state
        .storage
        .put_bytes(
            &StorageKeys::storyboard_sprite("vid-redir").unwrap(),
            Bytes::from_static(b"\xff\xd8\xff\xe0SPRITE"),
        )
        .await
        .unwrap();

    // Manifests and storyboard.vtt return 200 OK with relative URIs (never unsigned public_base_url)
    let master_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-redir/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(master_res.status(), StatusCode::OK);
    let master_body = read_text(master_res).await;
    assert!(master_body.contains("v_360p/playlist.m3u8"));
    assert!(!master_body.contains("https://cdn.example.com"));

    let playlist_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-redir/v_360p/playlist.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(playlist_res.status(), StatusCode::OK);
    let playlist_body = read_text(playlist_res).await;
    assert!(playlist_body.contains("#EXT-X-MAP:URI=\"init.mp4\""));
    assert!(playlist_body.contains("seg_00001.m4s"));
    assert!(!playlist_body.contains("https://cdn.example.com"));

    let mpd_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-redir/manifest.mpd")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mpd_res.status(), StatusCode::OK);
    let mpd_body = read_text(mpd_res).await;
    assert!(!mpd_body.contains("<BaseURL>"));
    assert!(!mpd_body.contains("https://cdn.example.com"));

    let vtt_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-redir/storyboard.vtt")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(vtt_res.status(), StatusCode::OK);
    let vtt_body = read_text(vtt_res).await;
    assert!(vtt_body.contains("sprite.jpg#xywh=0,0,160,90"));
    assert!(!vtt_body.contains("https://cdn.example.com"));

    let stat_before = counting_storage.stat_count();
    let known_before = counting_storage.known_size_read_count();

    // Binary assets (.m4s, .mp4, poster.jpg, sprite.jpg) all return 307 signed redirects
    for (uri, expected_loc) in [
        (
            "/streams/vid-redir/v_360p/seg_00001.m4s",
            "https://cdn.example.com/edge/videos/vid-redir/cmaf/v_360p/seg_00001.m4s?exp=120&sig=test_sig",
        ),
        (
            "/streams/vid-redir/v_360p/init.mp4",
            "https://cdn.example.com/edge/videos/vid-redir/cmaf/v_360p/init.mp4?exp=120&sig=test_sig",
        ),
        (
            "/streams/vid-redir/poster.jpg",
            "https://cdn.example.com/edge/videos/vid-redir/thumbnails/poster.jpg?exp=120&sig=test_sig",
        ),
        (
            "/streams/vid-redir/sprite.jpg",
            "https://cdn.example.com/edge/videos/vid-redir/thumbnails/sprite.jpg?exp=120&sig=test_sig",
        ),
    ] {
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(uri)
                    .header(header::RANGE, "bytes=0-3")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(res.headers().get(header::LOCATION).unwrap(), expected_loc);
        let cc = res
            .headers()
            .get(header::CACHE_CONTROL)
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(cc, "private, max-age=60");
    }

    // Zero storage stat/read calls during binary asset redirects
    assert_eq!(counting_storage.stat_count(), stat_before);
    assert_eq!(counting_storage.known_size_read_count(), known_before);

    // signed_url_ttl_secs = 1 -> Cache-Control: no-store
    let (_dir_ttl1, state_ttl1, router_ttl1, _, _) = custom_harness(
        None,
        None,
        Some(Arc::new(QueryParamEdgeUrlSigner)),
        Some("https://cdn.example.com/edge"),
        true,
        1,
    )
    .await;
    seed_video(
        &state_ttl1,
        "vid-ttl1",
        VideoStatus::Ready,
        100,
        false,
        None,
    )
    .await;
    let ttl1_res = router_ttl1
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-ttl1/v_360p/seg_00001.m4s")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ttl1_res.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(
        ttl1_res.headers().get(header::CACHE_CONTROL).unwrap(),
        "no-store"
    );

    // EdgeUrlSigner error propagates cleanly through ApiError
    struct FailingEdgeUrlSigner;

    #[async_trait]
    impl EdgeUrlSigner for FailingEdgeUrlSigner {
        async fn sign_url(&self, _raw_url: &str, _expires_in_secs: u64) -> CoreResult<String> {
            Err(CoreError::Unauthorized("signing key expired".into()))
        }
    }

    let (_dir_err, state_err, router_err, _, _) = custom_harness(
        None,
        None,
        Some(Arc::new(FailingEdgeUrlSigner)),
        Some("https://cdn.example.com/edge"),
        true,
        120,
    )
    .await;
    seed_video(
        &state_err,
        "vid-sign-err",
        VideoStatus::Ready,
        100,
        false,
        None,
    )
    .await;
    let err_res = router_err
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-sign-err/v_360p/seg_00001.m4s")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(err_res.status(), StatusCode::UNAUTHORIZED);
    let err_json = read_json(err_res).await;
    assert_eq!(err_json["error"], "unauthorized");
}

#[tokio::test]
async fn stream_routes_reject_percent_decoded_query_fragment_and_control_char_injections() {
    let (_dir, state, router, _, _) = custom_harness(
        None,
        None,
        Some(Arc::new(QueryParamEdgeUrlSigner)),
        Some("https://cdn.example.com/edge"),
        true,
        120,
    )
    .await;
    seed_video(&state, "vid-inj", VideoStatus::Ready, 100, false, None).await;

    for bad_uri in [
        "/streams/vid-inj/v_360p/seg%3Fexp=9999.m4s",
        "/streams/vid-inj/v_360p/seg%23frag.m4s",
        "/streams/vid-inj/v_360p/seg%26k=1.m4s",
        "/streams/vid-inj/v_360p/seg%0d%0a.m4s",
        "/streams/vid%3Fexp=1/master.m3u8",
        "/streams/vid%23frag/master.m3u8",
    ] {
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(bad_uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 Bad Request for injected path '{bad_uri}'"
        );
    }
}

#[tokio::test]
async fn concurrent_delete_during_slow_db_and_storage_reads_never_resurrects_caches() {
    struct DelayedGetVideoMetadataStore {
        inner: Arc<dyn MetadataStore>,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        delay_next_get: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl MetadataStore for DelayedGetVideoMetadataStore {
        async fn create_video(&self, asset: &VideoAsset, upload: &UploadSession) -> CoreResult<()> {
            self.inner.create_video(asset, upload).await
        }

        async fn get_video(&self, video_id: &str) -> CoreResult<VideoAsset> {
            let asset = self.inner.get_video(video_id).await?;
            if self.delay_next_get.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(asset)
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

        async fn set_storyboard_key(
            &self,
            video_id: &str,
            storyboard_key: Option<&str>,
        ) -> CoreResult<()> {
            self.inner
                .set_storyboard_key(video_id, storyboard_key)
                .await
        }

        async fn save_renditions(
            &self,
            video_id: &str,
            renditions: &[Rendition],
        ) -> CoreResult<()> {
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
            completed_at: Option<DateTime<Utc>>,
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
            completed_at: Option<DateTime<Utc>>,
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

        async fn release_upload_writer(
            &self,
            upload_id: &str,
            writer_token: &str,
        ) -> CoreResult<()> {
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
            older_than: DateTime<Utc>,
            limit: u32,
        ) -> CoreResult<Vec<UploadSession>> {
            self.inner.find_expired_uploads(older_than, limit).await
        }

        async fn get_upload_resumption_meta(
            &self,
            upload_id: &str,
        ) -> CoreResult<Option<stream_core::UploadResumptionMeta>> {
            self.inner.get_upload_resumption_meta(upload_id).await
        }

        async fn enqueue_video_deletion(
            &self,
            job: &stream_core::DeletionJobRecord,
        ) -> CoreResult<()> {
            self.inner.enqueue_video_deletion(job).await
        }

        async fn record_audit_event(&self, event: &stream_core::AuditEvent) -> CoreResult<()> {
            self.inner.record_audit_event(event).await
        }

        async fn get_runtime_policy(&self) -> CoreResult<Option<stream_core::RuntimePolicySnapshot>> {
            self.inner.get_runtime_policy().await
        }

        async fn list_storage_profiles(
            &self,
        ) -> CoreResult<Vec<stream_core::StorageProfileRecord>> {
            self.inner.list_storage_profiles().await
        }
    }

    struct DelayedManifestReadStorage {
        inner: Arc<dyn StorageBackend>,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        delay_next_read: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl StorageBackend for DelayedManifestReadStorage {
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

        async fn open_read_known_size(
            &self,
            key: &str,
            known_size: u64,
            range: Option<RangeInclusive<u64>>,
        ) -> CoreResult<ByteStream> {
            let stream = self
                .inner
                .open_read_known_size(key, known_size, range)
                .await?;
            if self.delay_next_read.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(stream)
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

    // Case 1: Concurrent DELETE during slow metadata.get_video() must NOT resurrect ready_cache
    {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("race-meta.sqlite");
        let base_meta: Arc<dyn MetadataStore> = Arc::new(
            SqliteMetadataStore::connect_and_migrate(&format!(
                "sqlite://{}?mode=rwc",
                db_path.display()
            ))
            .await
            .unwrap(),
        );
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let delayed_meta = Arc::new(DelayedGetVideoMetadataStore {
            inner: base_meta,
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            delay_next_get: std::sync::atomic::AtomicBool::new(false),
        });

        let (_hdir, state, router, _, _) =
            custom_harness(None, Some(delayed_meta.clone()), None, None, false, 300).await;
        seed_video(&state, "vid-race-db", VideoStatus::Ready, 100, false, None).await;
        state
            .storage
            .put_bytes(
                &StorageKeys::cmaf_file("vid-race-db", "v_360p/seg_00001.m4s").unwrap(),
                Bytes::from_static(b"SEGMENT"),
            )
            .await
            .unwrap();

        delayed_meta.delay_next_get.store(true, Ordering::SeqCst);
        let reader_router = router.clone();
        let reader_task = tokio::spawn(async move {
            reader_router
                .oneshot(
                    Request::builder()
                        .method(Method::GET)
                        .uri("/streams/vid-race-db/v_360p/seg_00001.m4s")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
        });

        entered.notified().await;
        let del_res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::DELETE)
                    .uri("/v1/videos/vid-race-db")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(del_res.status(), StatusCode::NO_CONTENT);

        release.notify_one();
        let _ = reader_task.await.unwrap();

        assert!(
            state.ready_cache.get("vid-race-db").is_none(),
            "stale reader must not resurrect ready_cache after DELETE"
        );
        let after_del = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/streams/vid-race-db/v_360p/seg_00001.m4s")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(after_del.status(), StatusCode::NOT_FOUND);
    }

    // Case 2: Concurrent DELETE during slow storage read must NOT resurrect manifest_cache
    {
        let dir = TempDir::new().unwrap();
        let mut storage_cfg = AppConfig::default().storage;
        storage_cfg.backend = StorageBackendKind::Local;
        storage_cfg.local_root = dir.path().join("storage").to_string_lossy().into_owned();
        let base_storage: Arc<dyn StorageBackend> =
            Arc::new(OpenDalStorage::from_config(&storage_cfg).await.unwrap());
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let delayed_storage = Arc::new(DelayedManifestReadStorage {
            inner: base_storage,
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            delay_next_read: std::sync::atomic::AtomicBool::new(false),
        });

        let (_hdir, state, router, _, _) =
            custom_harness(Some(delayed_storage.clone()), None, None, None, false, 300).await;
        seed_video(
            &state,
            "vid-race-manifest",
            VideoStatus::Ready,
            100,
            false,
            None,
        )
        .await;
        state
            .storage
            .put_bytes(
                &StorageKeys::cmaf_master_hls("vid-race-manifest").unwrap(),
                Bytes::from_static(
                    b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nv_360p/playlist.m3u8\n",
                ),
            )
            .await
            .unwrap();

        delayed_storage
            .delay_next_read
            .store(true, Ordering::SeqCst);
        let reader_router = router.clone();
        let reader_task = tokio::spawn(async move {
            reader_router
                .oneshot(
                    Request::builder()
                        .method(Method::GET)
                        .uri("/streams/vid-race-manifest/master.m3u8")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
        });

        entered.notified().await;
        let del_res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::DELETE)
                    .uri("/v1/videos/vid-race-manifest")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(del_res.status(), StatusCode::NO_CONTENT);

        release.notify_one();
        let _ = reader_task.await.unwrap();

        let key = ManifestCacheKey {
            video_id: "vid-race-manifest".to_string(),
            artifact_path: "master.m3u8".to_string(),
            variant_key: String::new(),
        };
        assert!(
            state.manifest_cache.get(&key).is_none(),
            "stale reader must not resurrect manifest_cache after DELETE"
        );
        assert!(
            state.ready_cache.get("vid-race-manifest").is_none(),
            "ready_cache must remain empty after DELETE"
        );
        let after_del = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/streams/vid-race-manifest/master.m3u8")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(after_del.status(), StatusCode::NOT_FOUND);
    }
}
