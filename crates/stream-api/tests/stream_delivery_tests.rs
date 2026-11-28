use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use bytes::Bytes;
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::Value;
use stream_api::{build_router, AppState};
use stream_core::{
    AllowAllAuthPolicy, AppConfig, AuthContext, AuthPolicy, CoreError, CoreResult, ManifestMode,
    MetadataStore, NoopDiagnosticsLogStore, StorageBackendKind, StorageKeys, TenantScope,
    UploadSession, VideoAsset, VideoStatus,
};
use stream_media::{DetectedEncoder, MediaCapabilities};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::OpenDalStorage;
use stream_worker::CancellationRegistry;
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
    };

    let state = AppState {
        config,
        storage,
        metadata,
        queue,
        auth: auth.unwrap_or_else(|| Arc::new(AllowAllAuthPolicy)),
        cancellations,
        capabilities,
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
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
