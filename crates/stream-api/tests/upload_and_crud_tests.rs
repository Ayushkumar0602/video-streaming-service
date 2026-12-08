use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use bytes::Bytes;
use chrono::Utc;
use futures_util::StreamExt;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use stream_api::{
    base_api_router, AppState, BoundedManifestCache, BoundedReadyStatusCache, IdempotencyLockPool,
    TokenBucketRateLimiter,
};
use stream_core::{
    AllowAllAuthPolicy, AppConfig, AudioCodec, AuthContext, AuthPolicy, BoxAsyncRead, ByteStream,
    CancellationRegistry, Codec, CoreError, CoreResult, DetectedEncoder, DiagnosticLogEntry,
    DiagnosticsLogStore, MediaCapabilities, MetadataStore, NoopDiagnosticsLogStore,
    NoopEdgeUrlSigner, NoopJobDispatcher, ObjectMeta, PresignedUploadTarget, Rendition,
    StorageBackend, StorageBackendKind, StorageKeys, TenantScope, UploadHandle, UploadPartRecord,
    VideoStatus,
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
    max_upload_bytes: u64,
    public_base_url: Option<&str>,
    auth: Option<Arc<dyn AuthPolicy>>,
) -> TestHarness {
    test_harness_with_logs(
        max_upload_bytes,
        public_base_url,
        auth,
        Arc::new(NoopDiagnosticsLogStore),
    )
    .await
}

async fn test_harness_with_logs(
    max_upload_bytes: u64,
    public_base_url: Option<&str>,
    auth: Option<Arc<dyn AuthPolicy>>,
    diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
) -> TestHarness {
    let dir = TempDir::new().unwrap();
    let mut config = AppConfig::default();
    config.server.max_upload_bytes = max_upload_bytes;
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
        diagnostics_logs,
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
    let router = base_api_router(state.clone());

    TestHarness {
        _dir: dir,
        state,
        router,
    }
}

async fn read_json(res: axum::response::Response) -> Value {
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

async fn collect_storage_bytes(storage: &dyn StorageBackend, key: &str) -> Vec<u8> {
    let mut stream = storage.open_read(key, None).await.unwrap();
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        out.extend_from_slice(&chunk.unwrap());
    }
    out
}

#[tokio::test]
async fn tus_creation_offset_conflict_and_completion_enqueues_job() {
    let h = test_harness(1024, None, None).await;

    // OPTIONS /v1/videos reports tus v1.0.0 capabilities
    let opt_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::OPTIONS)
                .uri("/v1/videos")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(opt_res.status(), StatusCode::NO_CONTENT);
    assert_eq!(opt_res.headers().get("tus-resumable").unwrap(), "1.0.0");
    assert_eq!(opt_res.headers().get("tus-version").unwrap(), "1.0.0");
    assert_eq!(opt_res.headers().get("tus-extension").unwrap(), "creation");
    assert_eq!(opt_res.headers().get("tus-max-size").unwrap(), "1024");

    // Missing Tus-Resumable on PATCH -> 412
    let pre_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri("/v1/uploads/does-not-matter")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "0")
                .body(Body::from("abc"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pre_res.status(), StatusCode::PRECONDITION_FAILED);
    assert_eq!(pre_res.headers().get("tus-version").unwrap(), "1.0.0");

    // Wrong Tus-Resumable on POST -> 412
    let bad_post = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "0.2.2")
                .header("upload-length", "11")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_post.status(), StatusCode::PRECONDITION_FAILED);
    assert_eq!(bad_post.headers().get("tus-version").unwrap(), "1.0.0");

    // Create video via POST /v1/videos with Upload-Length: 11
    let create_req = Request::builder()
        .method(Method::POST)
        .uri("/v1/videos")
        .header(header::CONTENT_TYPE, "application/json")
        .header("tus-resumable", "1.0.0")
        .header("upload-length", "11")
        .body(Body::from(
            json!({
                "title": "Demo Clip",
                "filename": "demo.mp4",
                "webhook_url": "https://example.com/hook"
            })
            .to_string(),
        ))
        .unwrap();
    let create_res = h.router.clone().oneshot(create_req).await.unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    assert_eq!(create_res.headers().get("tus-resumable").unwrap(), "1.0.0");
    let location = create_res
        .headers()
        .get(header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let create_json = read_json(create_res).await;
    let video_id = create_json["video_id"].as_str().unwrap().to_string();
    let upload_id = create_json["upload_id"].as_str().unwrap().to_string();
    assert_eq!(location, format!("/v1/uploads/{upload_id}"));
    assert_eq!(create_json["upload_url"], location);
    assert_eq!(create_json["upload_method"], "tus");

    // OPTIONS /v1/uploads/{id}
    let opt_up = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::OPTIONS)
                .uri(&location)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(opt_up.status(), StatusCode::NO_CONTENT);
    assert_eq!(opt_up.headers().get("tus-max-size").unwrap(), "1024");

    // HEAD without Tus-Resumable -> 412
    let head_no_tus = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri(&location)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head_no_tus.status(), StatusCode::PRECONDITION_FAILED);

    // HEAD /v1/uploads/{id} -> Upload-Offset: 0
    let head_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri(&location)
                .header("tus-resumable", "1.0.0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head_res.status(), StatusCode::OK);
    assert_eq!(head_res.headers().get("tus-resumable").unwrap(), "1.0.0");
    assert_eq!(head_res.headers().get("upload-offset").unwrap(), "0");
    assert_eq!(head_res.headers().get("upload-length").unwrap(), "11");
    assert_eq!(
        head_res.headers().get(header::CACHE_CONTROL).unwrap(),
        "no-store"
    );

    // PATCH with wrong offset -> 409 Conflict with Upload-Offset: 0
    let conflict_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&location)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "4")
                .body(Body::from("hello "))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(conflict_res.status(), StatusCode::CONFLICT);
    assert_eq!(conflict_res.headers().get("upload-offset").unwrap(), "0");

    // PATCH with wrong Content-Type -> 415
    let ct_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&location)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .header("upload-offset", "0")
                .body(Body::from("hello "))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ct_res.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

    // PATCH 0..6 -> 204, Upload-Offset: 6
    let patch1 = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&location)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "0")
                .body(Body::from("hello "))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch1.status(), StatusCode::NO_CONTENT);
    assert_eq!(patch1.headers().get("tus-resumable").unwrap(), "1.0.0");
    assert_eq!(patch1.headers().get("upload-offset").unwrap(), "6");

    // PATCH exceeding remaining bytes (without Content-Length via chunked stream) -> 413
    let stream_too_big = futures_util::stream::iter(vec![
        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"123")),
        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"456789")),
    ]);
    let over_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&location)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "6")
                .body(Body::from_stream(stream_too_big))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(over_res.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // Offset remained 6 after rollback
    let head2 = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri(&location)
                .header("tus-resumable", "1.0.0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head2.headers().get("upload-offset").unwrap(), "6");

    // PATCH 6..11 -> 204
    let patch2 = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&location)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "6")
                .body(Body::from("world"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch2.status(), StatusCode::NO_CONTENT);
    assert_eq!(patch2.headers().get("upload-offset").unwrap(), "11");

    // GET /v1/videos/{id} shows status == "queued"
    let get_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/videos/{video_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_res.status(), StatusCode::OK);
    let video_json = read_json(get_res).await;
    assert_eq!(video_json["id"], video_id);
    assert_eq!(video_json["status"], "queued");
    assert_eq!(video_json["title"], "Demo Clip");
    assert_eq!(video_json["original_filename"], "demo.mp4");
    assert_eq!(
        video_json["hls_url"],
        format!("/streams/{video_id}/master.m3u8")
    );
    assert_eq!(video_json["renditions"], json!([]));

    let stored = collect_storage_bytes(
        &*h.state.storage,
        &StorageKeys::raw_source(&video_id, "mp4").unwrap(),
    )
    .await;
    assert_eq!(stored, b"hello world");

    let job = h
        .state
        .queue
        .claim_next("worker-test", 30)
        .await
        .unwrap()
        .expect("transcode job should be enqueued");
    assert_eq!(job.video_id, video_id);
    assert_eq!(job.max_attempts, 3);
}

#[tokio::test]
async fn tus_post_supports_upload_metadata_base64_and_rejects_oversized_upload_length() {
    let h = test_harness(100, None, None).await;

    let meta_header = format!(
        "filename {},title {}",
        BASE64_STANDARD.encode("my clip.MOV"),
        BASE64_STANDARD.encode("Holiday Video")
    );

    let res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "5")
                .header("upload-metadata", meta_header)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let body = read_json(res).await;
    let video_id = body["video_id"].as_str().unwrap();

    let stored_video = h.state.metadata.get_video(video_id).await.unwrap();
    assert_eq!(stored_video.title.as_deref(), Some("Holiday Video"));
    assert_eq!(
        stored_video.original_filename.as_deref(),
        Some("my clip.MOV")
    );
    assert_eq!(
        stored_video.source_key.as_deref(),
        Some(StorageKeys::raw_source(video_id, "mov").unwrap().as_str())
    );

    // Oversized Upload-Length -> 413
    let too_big = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "101")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(too_big.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // Invalid base64 in Upload-Metadata -> 400
    let bad_meta = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "5")
                .header("upload-metadata", "filename !!!not-base64!!!")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_meta.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn put_shortcut_streams_upload_enforces_max_size_and_enqueues_job() {
    let h = test_harness(16, None, None).await;

    let create_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "title": "Shortcut",
                        "filename": "clip.mkv"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    let created = read_json(create_res).await;
    let video_id = created["video_id"].as_str().unwrap().to_string();
    let upload_url = created["upload_url"].as_str().unwrap().to_string();

    // PUT exceeding max_upload_bytes via Content-Length -> 413
    let too_big_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&upload_url)
                .header(header::CONTENT_LENGTH, "17")
                .body(Body::from("12345678901234567"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(too_big_res.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // PUT exceeding max_upload_bytes via chunked stream without Content-Length -> 413
    let over_stream = futures_util::stream::iter(vec![
        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"1234567890")),
        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"1234567")),
    ]);
    let too_big_stream_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&upload_url)
                .body(Body::from_stream(over_stream))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(too_big_stream_res.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // Valid PUT upload -> 200 OK { video_id, status: "queued" }
    let put_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&upload_url)
                .body(Body::from("direct-mkv-data!"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_res.status(), StatusCode::OK);
    let put_json = read_json(put_res).await;
    assert_eq!(put_json["video_id"], video_id);
    assert_eq!(put_json["status"], "queued");

    let stored = collect_storage_bytes(
        &*h.state.storage,
        &StorageKeys::raw_source(&video_id, "mkv").unwrap(),
    )
    .await;
    assert_eq!(stored, b"direct-mkv-data!");

    let job = h
        .state
        .queue
        .claim_next("worker-put", 30)
        .await
        .unwrap()
        .expect("PUT shortcut should enqueue job");
    assert_eq!(job.video_id, video_id);
}

#[tokio::test]
async fn videos_list_detail_pagination_urls_and_delete_cancels_and_cleans_storage() {
    let h = test_harness(1024, Some("https://cdn.example.com/media"), None).await;

    // Seed two ready videos via POST + metadata transitions
    let mut ids = Vec::new();
    for i in 0..2 {
        let res = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/videos")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "title": format!("Video {i}"),
                            "filename": "sample.mp4"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = read_json(res).await;
        let vid = body["video_id"].as_str().unwrap().to_string();
        let upload_url = body["upload_url"].as_str().unwrap().to_string();
        let put_res = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::PUT)
                    .uri(&upload_url)
                    .body(Body::from("bytes"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put_res.status(), StatusCode::OK);
        ids.push(vid);
    }

    // Mark second video Ready with DASH + renditions
    let ready_id = &ids[1];
    h.state
        .metadata
        .transition_video_status(ready_id, VideoStatus::Processing, Some(50), None)
        .await
        .unwrap();
    h.state
        .metadata
        .set_video_metadata(ready_id, 42.5, 1280, 720, true)
        .await
        .unwrap();
    let sb_key = StorageKeys::storyboard_vtt(ready_id).unwrap();
    h.state
        .metadata
        .set_storyboard_key(ready_id, Some(&sb_key))
        .await
        .unwrap();
    h.state
        .metadata
        .save_renditions(
            ready_id,
            &[Rendition {
                id: "ren_720".into(),
                video_id: ready_id.clone(),
                profile_name: "720p".into(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: 1280,
                height: 720,
                bitrate_kbps: 2800,
                audio_kbps: Some(128),
                playlist_key: StorageKeys::cmaf_file(ready_id, "v_720p/playlist.m3u8").unwrap(),
                size_bytes: Some(12345),
                created_at: Utc::now(),
            }],
        )
        .await
        .unwrap();
    h.state
        .metadata
        .transition_video_status(ready_id, VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();

    // GET /v1/videos?limit=1&offset=0
    let list_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos?limit=1&offset=0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_res.status(), StatusCode::OK);
    let list_json = read_json(list_res).await;
    let videos = list_json["videos"].as_array().unwrap();
    assert_eq!(videos.len(), 1);
    assert_eq!(videos[0]["id"], *ready_id);
    assert_eq!(
        videos[0]["hls_url"],
        format!("/streams/{ready_id}/master.m3u8")
    );
    assert_eq!(
        videos[0]["dash_url"],
        format!("/streams/{ready_id}/manifest.mpd")
    );
    assert_eq!(
        videos[0]["poster_url"],
        format!("/streams/{ready_id}/poster.jpg")
    );
    assert_eq!(
        videos[0]["storyboard_vtt_url"],
        format!("/streams/{ready_id}/storyboard.vtt")
    );
    assert_eq!(videos[0]["watch_url"], format!("/watch/{ready_id}"));
    assert_eq!(
        videos[0]["direct_hls_url"],
        format!("https://cdn.example.com/media/videos/{ready_id}/cmaf/master.m3u8")
    );
    assert_eq!(
        videos[0]["direct_dash_url"],
        format!("https://cdn.example.com/media/videos/{ready_id}/cmaf/manifest.mpd")
    );

    // GET /v1/videos/{id} includes renditions
    let detail_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/videos/{ready_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(detail_res.status(), StatusCode::OK);
    let detail_json = read_json(detail_res).await;
    assert_eq!(detail_json["watch_url"], format!("/watch/{ready_id}"));
    assert_eq!(
        detail_json["storyboard_vtt_url"],
        format!("/streams/{ready_id}/storyboard.vtt")
    );
    assert_eq!(detail_json["renditions"].as_array().unwrap().len(), 1);
    assert_eq!(detail_json["renditions"][0]["profile_name"], "720p");

    // Register active cancellation token and write CMAF artifact, then DELETE
    let cancel_token = h.state.cancellations.register(ready_id);
    let seg_key = StorageKeys::cmaf_file(ready_id, "v_720p/init.mp4").unwrap();
    h.state
        .storage
        .put_bytes(&seg_key, Bytes::from_static(b"ftyp"))
        .await
        .unwrap();

    let del_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/videos/{ready_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);
    assert!(cancel_token.is_cancelled());
    assert_eq!(
        h.state.metadata.get_video(ready_id).await.unwrap().status,
        stream_core::VideoStatus::Deleting
    );
    drain_next_deletion_job(&h.state).await;
    assert!(matches!(
        h.state.storage.stat(&seg_key).await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        h.state
            .storage
            .stat(&StorageKeys::raw_source(ready_id, "mp4").unwrap())
            .await,
        Err(CoreError::NotFound(_))
    ));

    // GET /v1/videos/{id} after DELETE -> 404
    let after_del = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/videos/{ready_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(after_del.status(), StatusCode::NOT_FOUND);
    let err_json = read_json(after_del).await;
    assert_eq!(err_json["error"], "not_found");

    // Deleted video does not appear in GET /v1/videos
    let list_after = h
        .router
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
    let list_after_json = read_json(list_after).await;
    let remaining = list_after_json["videos"].as_array().unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0]["id"], ids[0]);
    assert!(remaining[0]["storyboard_vtt_url"].is_null());
}

struct BearerAuthPolicy {
    expected: String,
}

#[async_trait]
impl AuthPolicy for BearerAuthPolicy {
    async fn authorize(&self, ctx: AuthContext) -> CoreResult<TenantScope> {
        if ctx.bearer_token.as_deref() == Some(self.expected.as_str()) {
            Ok(TenantScope {
                tenant_id: ctx.tenant_hint,
                subject: Some("tester".into()),
                roles: vec!["admin".into()],
            })
        } else {
            Err(CoreError::Unauthorized(
                "missing or invalid bearer token".into(),
            ))
        }
    }
}

#[tokio::test]
async fn healthz_and_auth_policy_enforcement() {
    let auth: Arc<dyn AuthPolicy> = Arc::new(BearerAuthPolicy {
        expected: "secret-token".into(),
    });
    let h = test_harness(1024, None, Some(auth)).await;

    // GET /healthz succeeds without auth
    let health_res = h
        .router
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
    let health_json = read_json(health_res).await;
    assert_eq!(health_json["status"], "ok");
    assert_eq!(health_json["mode"], "all");
    assert_eq!(health_json["storage_backend"], "local");
    assert_eq!(health_json["ffmpeg_available"], true);
    assert_eq!(health_json["ffprobe_available"], true);
    assert_eq!(health_json["shaka_available"], false);
    assert_eq!(health_json["encoder"], "h264_videotoolbox");
    assert_eq!(health_json["max_concurrent_jobs"], 2);
    assert_eq!(
        health_json["profiles"],
        json!(["360p", "480p", "720p", "1080p"])
    );

    // Unauthenticated API request -> 401 JSON
    let unauth_res = h
        .router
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
    assert_eq!(unauth_res.status(), StatusCode::UNAUTHORIZED);
    let unauth_json = read_json(unauth_res).await;
    assert_eq!(unauth_json["error"], "unauthorized");

    // Authenticated API request -> 200
    let auth_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos")
                .header(header::AUTHORIZATION, "Bearer secret-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(auth_res.status(), StatusCode::OK);
}

#[tokio::test]
async fn list_videos_pagination_ignores_deleted_middle_rows() {
    let h = test_harness(1024, None, None).await;

    for i in 0..5 {
        let res = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/videos")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "title": format!("Paginated {i}"),
                            "filename": "clip.mp4"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
    }

    // Establish initial newest-first ordering across all 5 videos.
    let initial_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos?limit=10&offset=0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(initial_res.status(), StatusCode::OK);
    let initial_ids: Vec<String> = read_json(initial_res).await["videos"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(initial_ids.len(), 5);

    // Delete videos at indices 1 and 3 in the middle of the sorted list.
    for idx in [1, 3] {
        let del_res = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::DELETE)
                    .uri(format!("/v1/videos/{}", initial_ids[idx]))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(del_res.status(), StatusCode::NO_CONTENT);
    }

    // Page 1 (limit=2, offset=0) must still return 2 active videos: [0, 2].
    let page1_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos?limit=2&offset=0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(page1_res.status(), StatusCode::OK);
    let page1_ids: Vec<String> = read_json(page1_res).await["videos"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        page1_ids,
        vec![initial_ids[0].clone(), initial_ids[2].clone()]
    );

    // Page 2 (limit=2, offset=2) must return the remaining active video: [4].
    let page2_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos?limit=2&offset=2")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(page2_res.status(), StatusCode::OK);
    let page2_ids: Vec<String> = read_json(page2_res).await["videos"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(page2_ids, vec![initial_ids[4].clone()]);

    // Page 3 (limit=2, offset=3) must be empty.
    let page3_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos?limit=2&offset=3")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(page3_res.status(), StatusCode::OK);
    let page3_videos = read_json(page3_res).await["videos"]
        .as_array()
        .unwrap()
        .clone();
    assert!(page3_videos.is_empty());
}

#[tokio::test]
async fn tus_requires_upload_length_on_post_supports_zero_byte_and_attaches_tus_header_on_errors() {
    let h = test_harness(1024, None, None).await;

    // POST /v1/videos with Tus-Resumable: 1.0.0 but missing Upload-Length -> 400 + Tus-Resumable
    let missing_len = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "filename": "empty.mp4" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_len.status(), StatusCode::BAD_REQUEST);
    assert_eq!(missing_len.headers().get("tus-resumable").unwrap(), "1.0.0");

    // 0-byte tus upload: POST with Upload-Length: 0 then empty PATCH at offset 0 -> queued
    let zero_create = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "0")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "filename": "zero.mp4" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(zero_create.status(), StatusCode::CREATED);
    let zero_json = read_json(zero_create).await;
    let zero_vid = zero_json["video_id"].as_str().unwrap().to_string();
    let zero_url = zero_json["upload_url"].as_str().unwrap().to_string();

    let zero_patch = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&zero_url)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(zero_patch.status(), StatusCode::NO_CONTENT);
    assert_eq!(zero_patch.headers().get("tus-resumable").unwrap(), "1.0.0");
    assert_eq!(zero_patch.headers().get("upload-offset").unwrap(), "0");

    let zero_video = h.state.metadata.get_video(&zero_vid).await.unwrap();
    assert_eq!(zero_video.status, VideoStatus::Queued);

    // tus error responses attach Tus-Resumable: 1.0.0 (404 / 415)
    let missing_head = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri("/v1/uploads/does-not-exist")
                .header("tus-resumable", "1.0.0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_head.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        missing_head.headers().get("tus-resumable").unwrap(),
        "1.0.0"
    );

    let wrong_ct = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&zero_url)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .header("upload-offset", "0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong_ct.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(wrong_ct.headers().get("tus-resumable").unwrap(), "1.0.0");
}

#[tokio::test]
async fn delete_while_uploading_purges_staging_directory_and_blocks_late_patch() {
    let h = test_harness(1024, None, None).await;

    let create_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "10")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "filename": "partial.mp4" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    let created = read_json(create_res).await;
    let video_id = created["video_id"].as_str().unwrap().to_string();
    let upload_id = created["upload_id"].as_str().unwrap().to_string();
    let upload_url = created["upload_url"].as_str().unwrap().to_string();

    // Upload partial 4 bytes out of 10
    let patch_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&upload_url)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "0")
                .body(Body::from("abcd"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_res.status(), StatusCode::NO_CONTENT);

    let staging_part_key = format!("uploads/{upload_id}/part.bin");
    assert!(h.state.storage.stat(&staging_part_key).await.is_ok());

    // DELETE while Uploading -> staging bytes must be removed
    let del_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/videos/{video_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);
    drain_next_deletion_job(&h.state).await;
    assert!(matches!(
        h.state.storage.stat(&staging_part_key).await,
        Err(CoreError::NotFound(_))
    ));
    assert!(!h
        ._dir
        .path()
        .join("storage/uploads")
        .join(&upload_id)
        .exists());

    // Late PATCH for remaining bytes -> 404 with Tus-Resumable: 1.0.0 and no orphaned raw source
    let late_patch = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&upload_url)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "4")
                .body(Body::from("efghij"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(late_patch.status(), StatusCode::NOT_FOUND);
    assert_eq!(late_patch.headers().get("tus-resumable").unwrap(), "1.0.0");
    assert!(matches!(
        h.state
            .storage
            .stat(&StorageKeys::raw_source(&video_id, "mp4").unwrap())
            .await,
        Err(CoreError::NotFound(_))
    ));
}

#[derive(Default)]
struct InMemoryDiagnosticsStore {
    entries: Mutex<Vec<DiagnosticLogEntry>>,
}

impl DiagnosticsLogStore for InMemoryDiagnosticsStore {
    fn push(&self, entry: DiagnosticLogEntry) {
        self.entries.lock().unwrap().push(entry);
    }

    fn recent(&self, limit: usize) -> Vec<DiagnosticLogEntry> {
        self.entries
            .lock()
            .unwrap()
            .iter()
            .rev()
            .take(limit)
            .cloned()
            .collect()
    }
}

#[tokio::test]
async fn watch_redirect_and_diagnostics_logs_endpoint() {
    let store = Arc::new(InMemoryDiagnosticsStore::default());
    for i in 1..=5 {
        store.push(DiagnosticLogEntry {
            timestamp: Utc::now(),
            level: "INFO".to_string(),
            target: "stream_api::routes::streams".to_string(),
            message: format!("event-{i}"),
        });
    }

    let auth: Arc<dyn AuthPolicy> = Arc::new(BearerAuthPolicy {
        expected: "secret-token".into(),
    });
    let h = test_harness_with_logs(
        1024,
        None,
        Some(auth),
        Arc::clone(&store) as Arc<dyn DiagnosticsLogStore>,
    )
    .await;

    // GET /watch/{id} -> 307 Temporary Redirect to /?video={id}
    let watch_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/watch/vid-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(watch_res.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(
        watch_res.headers().get(header::LOCATION).unwrap(),
        "/?video=vid-123"
    );

    // Invalid id on /watch/{id} -> 400 Bad Request
    let bad_watch = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/watch/vid..bad")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_watch.status(), StatusCode::BAD_REQUEST);

    // GET /v1/diagnostics/logs requires auth -> 401
    let unauth_logs = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/diagnostics/logs")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_logs.status(), StatusCode::UNAUTHORIZED);

    // GET /v1/diagnostics/logs?limit=2 -> 200 newest-first
    let logs_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/diagnostics/logs?limit=2")
                .header(header::AUTHORIZATION, "Bearer secret-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(logs_res.status(), StatusCode::OK);
    let logs_json = read_json(logs_res).await;
    let logs = logs_json["logs"].as_array().unwrap();
    assert_eq!(logs.len(), 2);
    assert_eq!(logs[0]["message"], "event-5");
    assert_eq!(logs[1]["message"], "event-4");

    // limit=0 clamps to 1
    let clamped_min = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/diagnostics/logs?limit=0")
                .header(header::AUTHORIZATION, "Bearer secret-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(clamped_min.status(), StatusCode::OK);
    let min_json = read_json(clamped_min).await;
    assert_eq!(min_json["logs"].as_array().unwrap().len(), 1);
    assert_eq!(min_json["logs"][0]["message"], "event-5");
}

#[tokio::test]
async fn tus_multi_chunk_records_upload_parts_and_enforces_cross_pod_writer_cas() {
    let h = test_harness(1024, None, None).await;

    // Build a second independent AppState/router sharing the same SQLite DB & storage (Pod B).
    let pod_b_router = base_api_router(h.state.clone());

    let create_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "11")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "filename": "parts.mp4" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    let created = read_json(create_res).await;
    let video_id = created["video_id"].as_str().unwrap().to_string();
    let upload_id = created["upload_id"].as_str().unwrap().to_string();
    let upload_url = created["upload_url"].as_str().unwrap().to_string();

    // Simulate Pod A holding an active writer lease -> Pod B PATCH gets 409 Conflict immediately.
    h.state
        .metadata
        .acquire_upload_writer(&upload_id, 0, "pod-a-token", 60)
        .await
        .unwrap();
    let race_patch = pod_b_router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&upload_url)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "0")
                .body(Body::from("hello"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(race_patch.status(), StatusCode::CONFLICT);
    assert_eq!(race_patch.headers().get("upload-offset").unwrap(), "0");

    // Also verify PUT on Pod B gets 409 Conflict while Pod A holds writer lease.
    let race_put = pod_b_router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&upload_url)
                .body(Body::from("hello"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(race_put.status(), StatusCode::CONFLICT);

    h.state
        .metadata
        .release_upload_writer(&upload_id, "pod-a-token")
        .await
        .unwrap();

    // Upload 3 chunks across alternating pods -> 3 upload_parts rows recorded.
    for (router, offset, chunk) in [
        (&h.router, "0", "hel"),
        (&pod_b_router, "3", "lo "),
        (&h.router, "6", "world"),
    ] {
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::PATCH)
                    .uri(&upload_url)
                    .header("tus-resumable", "1.0.0")
                    .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                    .header("upload-offset", offset)
                    .body(Body::from(chunk))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
    }

    let parts = h
        .state
        .metadata
        .list_upload_parts(&upload_id)
        .await
        .unwrap();
    assert_eq!(parts.len(), 3);
    assert_eq!(parts[0].part_number, 1);
    assert_eq!(parts[0].offset_start, 0);
    assert_eq!(parts[0].size_bytes, 3);
    assert!(parts[0].storage_key.starts_with(&format!(
        "{}-",
        StorageKeys::upload_part(&upload_id, 0).unwrap()
    )));
    assert_eq!(parts[1].part_number, 2);
    assert_eq!(parts[1].offset_start, 3);
    assert_eq!(parts[1].size_bytes, 3);
    assert_eq!(parts[2].part_number, 3);
    assert_eq!(parts[2].offset_start, 6);
    assert_eq!(parts[2].size_bytes, 5);

    let stored = collect_storage_bytes(
        &*h.state.storage,
        &StorageKeys::raw_source(&video_id, "mp4").unwrap(),
    )
    .await;
    assert_eq!(stored, b"hello world");
}

#[tokio::test]
async fn put_direct_stream_cleans_staging_and_aborts_target_on_stream_error() {
    let h = test_harness(1024, None, None).await;

    let create_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "filename": "direct.mp4" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    let created = read_json(create_res).await;
    let video_id = created["video_id"].as_str().unwrap().to_string();
    let upload_id = created["upload_id"].as_str().unwrap().to_string();
    let upload_url = created["upload_url"].as_str().unwrap().to_string();

    // Stream fails after first chunk -> target_key must be deleted and writer lock released.
    let failing_stream = futures_util::stream::iter(vec![
        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"partial-")),
        Err(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "client disconnected",
        )),
    ]);
    let fail_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&upload_url)
                .body(Body::from_stream(failing_stream))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail_res.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let target_key = StorageKeys::raw_source(&video_id, "mp4").unwrap();
    assert!(matches!(
        h.state.storage.stat(&target_key).await,
        Err(CoreError::NotFound(_))
    ));

    // Subsequent PUT succeeds cleanly and removes any leftover staging dir + zero upload_parts.
    let ok_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&upload_url)
                .body(Body::from("clean-direct-payload"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_res.status(), StatusCode::OK);
    assert_eq!(
        collect_storage_bytes(&*h.state.storage, &target_key).await,
        b"clean-direct-payload"
    );
    assert!(!h
        ._dir
        .path()
        .join("storage/uploads")
        .join(&upload_id)
        .exists());
    assert!(h
        .state
        .metadata
        .list_upload_parts(&upload_id)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn slow_upload_idle_timeout_returns_408_and_rolls_back_local_offset() {
    let mut h = test_harness(1024, None, None).await;
    h.state.config.server.chunk_idle_timeout_secs = 1;
    h.router = base_api_router(h.state.clone());

    let create_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "10")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "filename": "slow.mp4" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    let created = read_json(create_res).await;
    let video_id = created["video_id"].as_str().unwrap().to_string();
    let upload_id = created["upload_id"].as_str().unwrap().to_string();
    let upload_url = created["upload_url"].as_str().unwrap().to_string();

    // Send 3 bytes then stall longer than chunk_idle_timeout_secs (1s) -> 408 Request Timeout.
    let slow_stream = futures_util::stream::unfold(0u8, |step| async move {
        match step {
            0 => Some((Ok::<Bytes, std::io::Error>(Bytes::from_static(b"abc")), 1)),
            1 => {
                tokio::time::sleep(std::time::Duration::from_millis(1250)).await;
                Some((Ok(Bytes::from_static(b"def")), 2))
            }
            _ => None,
        }
    });

    let slow_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&upload_url)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "0")
                .body(Body::from_stream(slow_stream))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(slow_res.status(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(slow_res.headers().get("tus-resumable").unwrap(), "1.0.0");

    // Verify local staging file was rolled back to 0 bytes and writer lease was released.
    let staging_meta = h
        .state
        .storage
        .stat(&format!("uploads/{upload_id}/part.bin"))
        .await
        .unwrap();
    assert_eq!(staging_meta.size, 0);

    let head_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri(&upload_url)
                .header("tus-resumable", "1.0.0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head_res.headers().get("upload-offset").unwrap(), "0");

    // Resuming from offset 0 after timeout succeeds cleanly.
    let retry_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&upload_url)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "0")
                .body(Body::from("0123456789"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retry_res.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        collect_storage_bytes(
            &*h.state.storage,
            &StorageKeys::raw_source(&video_id, "mp4").unwrap(),
        )
        .await,
        b"0123456789"
    );
}

struct MockPresigningStorage {
    inner: Arc<OpenDalStorage>,
}

#[async_trait]
impl StorageBackend for MockPresigningStorage {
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
    async fn append_upload_chunk_with_token(
        &self,
        handle: &UploadHandle,
        offset: u64,
        writer_token: &str,
        reader: BoxAsyncRead,
    ) -> CoreResult<u64> {
        self.inner
            .append_upload_chunk_with_token(handle, offset, writer_token, reader)
            .await
    }
    async fn rollback_upload_chunk(
        &self,
        handle: &UploadHandle,
        offset: u64,
        writer_token: Option<&str>,
    ) -> CoreResult<()> {
        self.inner
            .rollback_upload_chunk(handle, offset, writer_token)
            .await
    }
    async fn copy_object(&self, src_key: &str, dst_key: &str) -> CoreResult<()> {
        self.inner.copy_object(src_key, dst_key).await
    }
    async fn finalize_upload(&self, handle: &UploadHandle, target_key: &str) -> CoreResult<()> {
        self.inner.finalize_upload(handle, target_key).await
    }
    async fn finalize_upload_from_parts(
        &self,
        handle: &UploadHandle,
        target_key: &str,
        parts: &[UploadPartRecord],
    ) -> CoreResult<()> {
        self.inner
            .finalize_upload_from_parts(handle, target_key, parts)
            .await
    }
    async fn presign_put(
        &self,
        key: &str,
        expires_in_secs: u64,
    ) -> CoreResult<Option<PresignedUploadTarget>> {
        Ok(Some(PresignedUploadTarget {
            method: "PUT".to_string(),
            url: format!("https://s3.example.test/{key}?X-Amz-Expires={expires_in_secs}"),
            headers: vec![("x-amz-acl".to_string(), "private".to_string())],
        }))
    }
    async fn abort_upload(&self, handle: &UploadHandle) -> CoreResult<()> {
        self.inner.abort_upload(handle).await
    }
    fn public_url(&self, key: &str) -> Option<String> {
        self.inner.public_url(key)
    }
}

#[tokio::test]
async fn presigned_upload_rejects_local_backend_and_completes_when_size_matches() {
    // 1. Local backend rejects upload_strategy == "presigned" with 400 Validation and no DB orphans.
    let local_h = test_harness(1024, None, None).await;
    let bad_strategy = local_h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "filename": "clip.mp4",
                        "upload_strategy": "ftp"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_strategy.status(), StatusCode::BAD_REQUEST);

    let local_presigned = local_h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::CONTENT_TYPE, "application/json")
                .header("upload-length", "12")
                .body(Body::from(
                    json!({
                        "filename": "clip.mp4",
                        "upload_strategy": "presigned"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(local_presigned.status(), StatusCode::BAD_REQUEST);
    assert!(local_h
        .state
        .metadata
        .list_videos(10, 0)
        .await
        .unwrap()
        .is_empty());

    // 2. Presign-capable storage returns presigned_put pointing to staging key and verifies size on complete.
    let mut s3_h = test_harness(1024, None, None).await;
    let underlying = Arc::new(
        OpenDalStorage::from_config(&s3_h.state.config.storage)
            .await
            .unwrap(),
    );
    s3_h.state.storage = Arc::new(MockPresigningStorage { inner: underlying });
    s3_h.state.storage_resolver = Arc::new(stream_core::DefaultStorageResolver::new(
        Arc::clone(&s3_h.state.storage),
        "local",
    ));
    s3_h.router = base_api_router(s3_h.state.clone());

    // Missing Upload-Length or Upload-Length: 0 for presigned -> 400 Bad Request.
    for len_hdr in [None, Some("0")] {
        let mut req = Request::builder()
            .method(Method::POST)
            .uri("/v1/videos")
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(v) = len_hdr {
            req = req.header("upload-length", v);
        }
        let bad_res = s3_h
            .router
            .clone()
            .oneshot(
                req.body(Body::from(
                    json!({
                        "filename": "direct.mov",
                        "upload_strategy": "presigned"
                    })
                    .to_string(),
                ))
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_res.status(), StatusCode::BAD_REQUEST);
    }

    let create_res = s3_h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::CONTENT_TYPE, "application/json")
                .header("upload-length", "12")
                .body(Body::from(
                    json!({
                        "title": "Direct S3",
                        "filename": "direct.mov",
                        "upload_strategy": "presigned"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    let created = read_json(create_res).await;
    let video_id = created["video_id"].as_str().unwrap().to_string();
    let upload_id = created["upload_id"].as_str().unwrap().to_string();
    let complete_url = created["complete_url"].as_str().unwrap().to_string();
    let presigned_key = StorageKeys::upload_presigned(&upload_id).unwrap();
    let target_key = StorageKeys::raw_source(&video_id, "mov").unwrap();
    assert_eq!(created["upload_method"], "presigned");
    assert_eq!(complete_url, format!("/v1/uploads/{upload_id}/complete"));
    assert_eq!(created["presigned_put"]["method"], "PUT");
    assert!(created["presigned_put"]["url"]
        .as_str()
        .unwrap()
        .contains(&presigned_key));
    assert!(!created["presigned_put"]["url"]
        .as_str()
        .unwrap()
        .contains(&target_key));

    // Completing before object is uploaded -> 409 Conflict.
    let missing_complete = s3_h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(&complete_url)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_complete.status(), StatusCode::CONFLICT);

    // Upload mismatched byte size to staging key -> 409 Conflict and staged object is deleted.
    s3_h.state
        .storage
        .put_bytes(&presigned_key, Bytes::from_static(b"short"))
        .await
        .unwrap();
    let mismatch_complete = s3_h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(&complete_url)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mismatch_complete.status(), StatusCode::CONFLICT);
    assert!(matches!(
        s3_h.state.storage.stat(&presigned_key).await,
        Err(CoreError::NotFound(_))
    ));

    // Upload oversized object (> max_upload_bytes) -> 413 Payload Too Large and staged object is deleted.
    s3_h.state
        .storage
        .put_bytes(&presigned_key, Bytes::from(vec![b'x'; 1025]))
        .await
        .unwrap();
    let oversized_complete = s3_h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(&complete_url)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(oversized_complete.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert!(matches!(
        s3_h.state.storage.stat(&presigned_key).await,
        Err(CoreError::NotFound(_))
    ));

    // Upload exact 12 bytes to staging key -> copied to target_key, staging deleted, 200 OK + job enqueued.
    s3_h.state
        .storage
        .put_bytes(&presigned_key, Bytes::from_static(b"exactly12byt"))
        .await
        .unwrap();
    let ok_complete = s3_h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(&complete_url)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_complete.status(), StatusCode::OK);
    let complete_json = read_json(ok_complete).await;
    assert_eq!(complete_json["video_id"], video_id);
    assert_eq!(complete_json["status"], "queued");

    assert_eq!(
        collect_storage_bytes(&*s3_h.state.storage, &target_key).await,
        b"exactly12byt"
    );
    assert!(matches!(
        s3_h.state.storage.stat(&presigned_key).await,
        Err(CoreError::NotFound(_))
    ));

    let session = s3_h
        .state
        .metadata
        .get_upload_session(&upload_id)
        .await
        .unwrap();
    assert!(session.completed);
    assert_eq!(session.received_bytes, 12);

    // Repeating complete after completion -> 409 Conflict; raw target cannot be overwritten via complete.
    s3_h.state
        .storage
        .put_bytes(&presigned_key, Bytes::from_static(b"tampered1234"))
        .await
        .unwrap();
    let repeat_complete = s3_h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(&complete_url)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(repeat_complete.status(), StatusCode::CONFLICT);
    assert_eq!(
        collect_storage_bytes(&*s3_h.state.storage, &target_key).await,
        b"exactly12byt"
    );

    let job = s3_h
        .state
        .queue
        .claim_next("worker-presigned", 30)
        .await
        .unwrap()
        .expect("presigned upload completion should enqueue transcode job");
    assert_eq!(job.video_id, video_id);
}

#[tokio::test]
async fn tus_final_patch_and_complete_retry_after_transient_finalize_and_enqueue_failures() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use stream_core::{JobQueue, TranscodeJob};

    struct FailOnceFinalizeStorage {
        inner: Arc<dyn StorageBackend>,
        fail_next_finalize: AtomicBool,
    }

    #[async_trait]
    impl StorageBackend for FailOnceFinalizeStorage {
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
        async fn append_upload_chunk_with_token(
            &self,
            handle: &UploadHandle,
            offset: u64,
            writer_token: &str,
            reader: BoxAsyncRead,
        ) -> CoreResult<u64> {
            self.inner
                .append_upload_chunk_with_token(handle, offset, writer_token, reader)
                .await
        }
        async fn rollback_upload_chunk(
            &self,
            handle: &UploadHandle,
            offset: u64,
            writer_token: Option<&str>,
        ) -> CoreResult<()> {
            self.inner
                .rollback_upload_chunk(handle, offset, writer_token)
                .await
        }
        async fn copy_object(&self, src_key: &str, dst_key: &str) -> CoreResult<()> {
            self.inner.copy_object(src_key, dst_key).await
        }
        async fn finalize_upload(&self, handle: &UploadHandle, target_key: &str) -> CoreResult<()> {
            self.inner.finalize_upload(handle, target_key).await
        }
        async fn finalize_upload_from_parts(
            &self,
            handle: &UploadHandle,
            target_key: &str,
            parts: &[UploadPartRecord],
        ) -> CoreResult<()> {
            if self.fail_next_finalize.swap(false, Ordering::SeqCst) {
                return Err(CoreError::Storage("transient finalize error".into()));
            }
            self.inner
                .finalize_upload_from_parts(handle, target_key, parts)
                .await
        }
        async fn abort_upload(&self, handle: &UploadHandle) -> CoreResult<()> {
            self.inner.abort_upload(handle).await
        }
        fn public_url(&self, key: &str) -> Option<String> {
            self.inner.public_url(key)
        }
    }

    struct FailOnceQueue {
        inner: Arc<dyn JobQueue>,
        fail_next_enqueue: AtomicBool,
        enqueue_success_count: AtomicUsize,
    }

    #[async_trait]
    impl JobQueue for FailOnceQueue {
        async fn enqueue(&self, video_id: &str, max_attempts: u32) -> CoreResult<String> {
            if self.fail_next_enqueue.swap(false, Ordering::SeqCst) {
                return Err(CoreError::Database("transient enqueue error".into()));
            }
            let id = self.inner.enqueue(video_id, max_attempts).await?;
            self.enqueue_success_count.fetch_add(1, Ordering::SeqCst);
            Ok(id)
        }
        async fn claim_next(
            &self,
            worker_id: &str,
            lease_secs: i64,
        ) -> CoreResult<Option<TranscodeJob>> {
            self.inner.claim_next(worker_id, lease_secs).await
        }
        async fn heartbeat(
            &self,
            job_id: &str,
            worker_id: &str,
            lease_secs: i64,
        ) -> CoreResult<()> {
            self.inner.heartbeat(job_id, worker_id, lease_secs).await
        }
        async fn complete(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
            self.inner.complete(job_id, worker_id).await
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
    }

    let mut h = test_harness(1024, None, None).await;
    let fail_storage = Arc::new(FailOnceFinalizeStorage {
        inner: Arc::clone(&h.state.storage),
        fail_next_finalize: AtomicBool::new(true),
    });
    let fail_queue = Arc::new(FailOnceQueue {
        inner: Arc::clone(&h.state.queue),
        fail_next_enqueue: AtomicBool::new(true),
        enqueue_success_count: AtomicUsize::new(0),
    });
    h.state.storage = Arc::clone(&fail_storage) as Arc<dyn StorageBackend>;
    h.state.storage_resolver = Arc::new(stream_core::DefaultStorageResolver::new(
        Arc::clone(&h.state.storage),
        "local",
    ));
    h.state.queue = Arc::clone(&fail_queue) as Arc<dyn JobQueue>;
    h.router = base_api_router(h.state.clone());

    let create_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "11")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "filename": "retry.mp4" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    let created = read_json(create_res).await;
    let video_id = created["video_id"].as_str().unwrap().to_string();
    let upload_id = created["upload_id"].as_str().unwrap().to_string();
    let upload_url = created["upload_url"].as_str().unwrap().to_string();

    // Attempt 1: final PATCH records bytes (11) but fails transiently on finalize_upload_from_parts.
    let patch_fail = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&upload_url)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "0")
                .body(Body::from("hello world"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_fail.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let after_finalize_fail = h
        .state
        .metadata
        .get_upload_session(&upload_id)
        .await
        .unwrap();
    assert!(!after_finalize_fail.completed);
    assert_eq!(after_finalize_fail.received_bytes, 11);
    assert_eq!(
        h.state.metadata.get_video(&video_id).await.unwrap().status,
        VideoStatus::Uploading
    );

    // Attempt 2: retrying via POST /complete runs finalize_upload_from_parts (succeeds),
    // then hits transient enqueue failure -> video stays Uploading and completed remains false!
    let complete_fail = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("{upload_url}/complete"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(complete_fail.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let after_enqueue_fail = h
        .state
        .metadata
        .get_upload_session(&upload_id)
        .await
        .unwrap();
    assert!(!after_enqueue_fail.completed);
    assert_eq!(
        h.state.metadata.get_video(&video_id).await.unwrap().status,
        VideoStatus::Uploading
    );
    assert_eq!(
        collect_storage_bytes(
            &*h.state.storage,
            &StorageKeys::raw_source(&video_id, "mp4").unwrap(),
        )
        .await,
        b"hello world"
    );

    // Attempt 3: retrying final PATCH at offset 11 (empty body) succeeds, enqueues once, sets completed=1.
    let patch_ok = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&upload_url)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "11")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_ok.status(), StatusCode::NO_CONTENT);
    assert!(
        h.state
            .metadata
            .get_upload_session(&upload_id)
            .await
            .unwrap()
            .completed
    );
    assert_eq!(fail_queue.enqueue_success_count.load(Ordering::SeqCst), 1);

    // Attempt 4: subsequent /complete returns 409 Conflict and does NOT enqueue a duplicate job.
    let dup_complete = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("{upload_url}/complete"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_complete.status(), StatusCode::CONFLICT);
    assert_eq!(fail_queue.enqueue_success_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn head_and_patch_reject_expired_reaped_upload_with_409() {
    let h = test_harness(1024, None, None).await;

    let create_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "10")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "filename": "expired.mp4" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let created = read_json(create_res).await;
    let upload_id = created["upload_id"].as_str().unwrap().to_string();
    let upload_url = created["upload_url"].as_str().unwrap().to_string();

    // Simulate reaper acquiring lease and expiring the upload session.
    h.state
        .metadata
        .acquire_upload_writer(&upload_id, 0, "reaper_tok", 60)
        .await
        .unwrap();
    h.state
        .metadata
        .mark_upload_expired(&upload_id, "reaper_tok")
        .await
        .unwrap();

    let head_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri(&upload_url)
                .header("tus-resumable", "1.0.0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head_res.status(), StatusCode::CONFLICT);
    assert_eq!(head_res.headers().get("tus-resumable").unwrap(), "1.0.0");

    let patch_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(&upload_url)
                .header("tus-resumable", "1.0.0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .header("upload-offset", "0")
                .body(Body::from("0123456789"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_res.status(), StatusCode::CONFLICT);
    assert_eq!(patch_res.headers().get("tus-resumable").unwrap(), "1.0.0");
}

#[tokio::test]
async fn put_upload_enforces_idle_timeout_408_and_declared_upload_length_mismatch() {
    let mut h = test_harness(1024, None, None).await;
    h.state.config.server.chunk_idle_timeout_secs = 1;
    h.router = base_api_router(h.state.clone());

    let create_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::CONTENT_TYPE, "application/json")
                .header("upload-length", "10")
                .body(Body::from(
                    json!({ "filename": "put_check.mp4" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    let created = read_json(create_res).await;
    let video_id = created["video_id"].as_str().unwrap().to_string();
    let upload_url = created["upload_url"].as_str().unwrap().to_string();
    let target_key = StorageKeys::raw_source(&video_id, "mp4").unwrap();

    // 1. Streaming PUT with wrong byte count (8 instead of 10) -> 409 Conflict + target cleaned up.
    let wrong_stream = futures_util::stream::iter(vec![Ok::<Bytes, std::io::Error>(
        Bytes::from_static(b"12345678"),
    )]);
    let mismatch_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&upload_url)
                .body(Body::from_stream(wrong_stream))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mismatch_res.status(), StatusCode::CONFLICT);
    assert!(matches!(
        h.state.storage.stat(&target_key).await,
        Err(CoreError::NotFound(_))
    ));

    // 2. Slow PUT stalling past chunk_idle_timeout_secs -> 408 Request Timeout + target cleaned up.
    let slow_put_stream = futures_util::stream::unfold(0u8, |step| async move {
        match step {
            0 => Some((Ok::<Bytes, std::io::Error>(Bytes::from_static(b"1234")), 1)),
            1 => {
                tokio::time::sleep(std::time::Duration::from_millis(1250)).await;
                Some((Ok(Bytes::from_static(b"567890")), 2))
            }
            _ => None,
        }
    });
    let timeout_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&upload_url)
                .body(Body::from_stream(slow_put_stream))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(timeout_res.status(), StatusCode::REQUEST_TIMEOUT);
    assert!(matches!(
        h.state.storage.stat(&target_key).await,
        Err(CoreError::NotFound(_))
    ));

    // 3. Exact 10 bytes succeeds -> 200 OK.
    let ok_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&upload_url)
                .body(Body::from("0123456789"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_res.status(), StatusCode::OK);
}

#[tokio::test]
async fn tus_401_includes_tus_resumable_header_and_create_validates_metadata_bounds() {
    let auth: Arc<dyn AuthPolicy> = Arc::new(BearerAuthPolicy {
        expected: "secret-token".into(),
    });
    let h = test_harness(1024, None, Some(auth)).await;

    // 401 on POST/HEAD/PATCH with Tus-Resumable header includes Tus-Resumable: 1.0.0.
    let unauth_post = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "5")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_post.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(unauth_post.headers().get("tus-resumable").unwrap(), "1.0.0");

    let unauth_head = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri("/v1/uploads/up_1")
                .header("tus-resumable", "1.0.0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_head.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(unauth_head.headers().get("tus-resumable").unwrap(), "1.0.0");

    // Oversized title (> 256) -> 400 Bad Request.
    let long_title = "a".repeat(257);
    let bad_title = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::AUTHORIZATION, "Bearer secret-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "title": long_title }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_title.status(), StatusCode::BAD_REQUEST);

    // Too many Upload-Metadata pairs (> 16) -> 400 Bad Request.
    let many_pairs = (0..17)
        .map(|i| format!("k{i} {}", BASE64_STANDARD.encode("v")))
        .collect::<Vec<_>>()
        .join(",");
    let bad_meta_pairs = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::AUTHORIZATION, "Bearer secret-token")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "5")
                .header("upload-metadata", many_pairs)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_meta_pairs.status(), StatusCode::BAD_REQUEST);
}

async fn drain_next_deletion_job(state: &AppState) {
    let svc = stream_worker::deletion::VideoDeletionSubService::new(
        state.metadata.clone(),
        state.storage_resolver.clone(),
        state.metrics.clone(),
    );
    let processed = svc.process_next_job(Utc::now()).await.unwrap();
    assert!(processed.is_some(), "expected a queued deletion job");
}

#[tokio::test]
async fn fingerprint_resume_on_reupload_continues_from_saved_offset_and_isolates_tenants() {
    let auth: Arc<dyn AuthPolicy> = Arc::new(BearerAuthPolicy {
        expected: "tok_secret".into(),
    });
    let h = test_harness(1024 * 1024, None, Some(auth)).await;

    // Tenant A starts a TUS upload of 11 bytes with an explicit upload_fingerprint.
    let create_a = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::AUTHORIZATION, "Bearer tok_secret")
                .header("x-tenant-id", "tenant-a")
                .header(header::CONTENT_TYPE, "application/json")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "11")
                .body(Body::from(
                    json!({
                        "title": "Drop Resume Test",
                        "filename": "drop.mp4",
                        "upload_fingerprint": "sha256-deadbeef-11"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_a.status(), StatusCode::CREATED);
    let created_a = read_json(create_a).await;
    let upload_id = created_a["upload_id"].as_str().unwrap().to_string();
    let video_id = created_a["video_id"].as_str().unwrap().to_string();

    // Upload first 5 bytes before network drop.
    let patch_1 = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/v1/uploads/{upload_id}"))
                .header(header::AUTHORIZATION, "Bearer tok_secret")
                .header("x-tenant-id", "tenant-a")
                .header("tus-resumable", "1.0.0")
                .header("upload-offset", "0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .body(Body::from(&b"hello"[..]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_1.status(), StatusCode::NO_CONTENT);

    // Tenant B uploading the exact same fingerprint must NOT resume Tenant A's upload.
    let create_b = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::AUTHORIZATION, "Bearer tok_secret")
                .header("x-tenant-id", "tenant-b")
                .header(header::CONTENT_TYPE, "application/json")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "11")
                .body(Body::from(
                    json!({
                        "title": "Tenant B File",
                        "filename": "drop.mp4",
                        "upload_fingerprint": "sha256-deadbeef-11"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_b.status(), StatusCode::CREATED);
    let created_b = read_json(create_b).await;
    assert_ne!(created_b["upload_id"], upload_id);

    // Tenant A re-uploads the exact same file -> resumes at offset 5!
    let resume_a = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::AUTHORIZATION, "Bearer tok_secret")
                .header("x-tenant-id", "tenant-a")
                .header(header::CONTENT_TYPE, "application/json")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "11")
                .body(Body::from(
                    json!({
                        "title": "Drop Resume Test",
                        "filename": "drop.mp4",
                        "upload_fingerprint": "sha256-deadbeef-11"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resume_a.status(), StatusCode::OK);
    let resumed_json = read_json(resume_a).await;
    assert_eq!(resumed_json["resumed"], true);
    assert_eq!(resumed_json["upload_id"], upload_id);
    assert_eq!(resumed_json["upload_offset"], 5);

    // Upload remaining 6 bytes starting from resumed offset 5.
    let patch_2 = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/v1/uploads/{upload_id}"))
                .header(header::AUTHORIZATION, "Bearer tok_secret")
                .header("x-tenant-id", "tenant-a")
                .header("tus-resumable", "1.0.0")
                .header("upload-offset", "5")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .body(Body::from(&b"-world"[..]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_2.status(), StatusCode::NO_CONTENT);

    let target_key = StorageKeys::raw_source(&video_id, "mp4").unwrap();
    let stored = collect_storage_bytes(h.state.storage.as_ref(), &target_key).await;
    assert_eq!(&stored[..], b"hello-world");
}

struct MockMultipartStorage {
    inner: Arc<OpenDalStorage>,
    completed_parts: Mutex<Vec<stream_core::CompletedPartSpec>>,
}

#[async_trait]
impl StorageBackend for MockMultipartStorage {
    async fn put_stream(&self, key: &str, reader: BoxAsyncRead) -> CoreResult<u64> {
        self.inner.put_stream(key, reader).await
    }
    async fn put_bytes(&self, key: &str, data: Bytes) -> CoreResult<()> {
        self.inner.put_bytes(key, data).await
    }
    async fn open_read(
        &self,
        key: &str,
        range: Option<std::ops::RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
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
    async fn init_multipart_upload(
        &self,
        _key: &str,
        _content_type: Option<&str>,
    ) -> CoreResult<Option<String>> {
        Ok(Some("mp-mock-99".to_string()))
    }
    async fn presign_upload_part(
        &self,
        key: &str,
        multipart_upload_id: &str,
        part_number: u32,
        _content_length: Option<u64>,
        expires_in_secs: u64,
    ) -> CoreResult<Option<stream_core::SignedPartTarget>> {
        Ok(Some(stream_core::SignedPartTarget {
            part_number,
            method: "PUT".to_string(),
            url: format!("https://mock-bucket.invalid/{key}?partNumber={part_number}&uploadId={multipart_upload_id}"),
            headers: std::collections::BTreeMap::new(),
            expires_in_secs,
        }))
    }
    async fn complete_multipart_upload(
        &self,
        key: &str,
        _multipart_upload_id: &str,
        parts: &[stream_core::CompletedPartSpec],
    ) -> CoreResult<()> {
        *self.completed_parts.lock().unwrap() = parts.to_vec();
        self.inner
            .put_bytes(key, Bytes::from_static(b"1234567890"))
            .await
    }
    fn public_url(&self, key: &str) -> Option<String> {
        self.inner.public_url(key)
    }
}

#[tokio::test]
async fn multipart_presigned_degrades_on_local_and_completes_skipping_cached_parts() {
    // 1. LocalFS gracefully degrades multipart_presigned -> tus without error.
    let local_h = test_harness(1024 * 1024, None, None).await;
    let fallback_res = local_h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "title": "Local Fallback",
                        "filename": "local.mp4",
                        "size_bytes": 100,
                        "upload_strategy": "multipart_presigned"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fallback_res.status(), StatusCode::CREATED);
    let fallback_json = read_json(fallback_res).await;
    assert_eq!(fallback_json["upload_method"], "tus");

    // 2. Object-store multipart_presigned: create -> presign parts -> skip already-persisted part 1 -> complete.
    let mut s3_h = test_harness(1024 * 1024, None, None).await;
    let underlying = Arc::new(
        OpenDalStorage::from_config(&s3_h.state.config.storage)
            .await
            .unwrap(),
    );
    s3_h.state.storage = Arc::new(MockMultipartStorage {
        inner: underlying,
        completed_parts: Mutex::new(Vec::new()),
    });
    s3_h.state.storage_resolver = Arc::new(stream_core::DefaultStorageResolver::new(
        Arc::clone(&s3_h.state.storage),
        "local",
    ));
    s3_h.router = base_api_router(s3_h.state.clone());

    let create_res = s3_h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "title": "Multipart Object Store",
                        "filename": "mp.mp4",
                        "size_bytes": 10,
                        "upload_fingerprint": "fp-mp-10",
                        "upload_strategy": "multipart_presigned"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    let created = read_json(create_res).await;
    assert_eq!(created["upload_method"], "multipart_presigned");
    let upload_id = created["upload_id"].as_str().unwrap().to_string();
    let video_id = created["video_id"].as_str().unwrap().to_string();

    // Simulate part 1 already uploaded before browser refresh.
    s3_h.state
        .metadata
        .upsert_multipart_part(&UploadPartRecord {
            upload_id: upload_id.clone(),
            part_number: 1,
            storage_key: "etag-part-1".into(),
            offset_start: 0,
            size_bytes: 5,
        })
        .await
        .unwrap();

    // Request parts [1, 2] -> already_completed_parts=[1], urls only signs part 2!
    let parts_res = s3_h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/uploads/{upload_id}/parts"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "part_numbers": [1, 2], "part_size_bytes": 5 }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(parts_res.status(), StatusCode::OK);
    let parts_json = read_json(parts_res).await;
    assert_eq!(parts_json["already_completed_parts"], json!([1]));
    let urls = parts_json["urls"].as_array().unwrap();
    assert_eq!(urls.len(), 1);
    assert_eq!(urls[0]["part_number"], 2);

    // Complete multipart passing only part 2 -> merges part 1 from DB + part 2 and queues transcode!
    let complete_res = s3_h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/uploads/{upload_id}/complete"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "parts": [{ "part_number": 2, "etag": "\"etag-part-2\"", "size_bytes": 5 }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(complete_res.status(), StatusCode::OK);
    let final_video = s3_h.state.metadata.get_video(&video_id).await.unwrap();
    assert_eq!(final_video.status, VideoStatus::Queued);
}
