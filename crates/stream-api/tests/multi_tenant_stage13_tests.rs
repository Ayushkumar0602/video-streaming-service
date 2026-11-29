use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use bytes::Bytes;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use hmac::{Hmac, Mac};
use http_body_util::BodyExt;
use serde::Serialize;
use serde_json::{json, Value};
use sha2::Sha256;
use stream_api::{
    build_auth_policy, build_router, sign_playback_token_at, AppState, BoundedManifestCache,
    BoundedReadyStatusCache, IdempotencyLockPool, PlaybackTokenSigner, TokenBucketRateLimiter,
};
use stream_core::{
    ApiKeyEntry, AppConfig, AuthConfig, AuthMode, CoreResult, DiagnosticLogEntry,
    DiagnosticsLogStore, EdgeUrlSigner, MetadataStore, NoopEdgeUrlSigner, Rendition,
    StorageBackendKind, StorageKeys, UploadPartRecord, UploadSession, VideoAsset, VideoCursor,
    VideoStatus,
};
use stream_media::{DetectedEncoder, MediaCapabilities};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::OpenDalStorage;
use stream_worker::CancellationRegistry;
use tempfile::TempDir;
use tower::ServiceExt;

type HmacSha256 = Hmac<Sha256>;
type MetadataWrapFn = Arc<dyn Fn(Arc<dyn MetadataStore>) -> Arc<dyn MetadataStore>>;

struct TestHarness {
    _dir: TempDir,
    state: AppState,
    router: axum::Router,
    db_pool: sqlx::SqlitePool,
}

async fn build_harness(
    auth_cfg: AuthConfig,
    rate_limit_rps: u32,
    rate_limit_burst: u32,
    metadata_wrap: Option<MetadataWrapFn>,
    url_signer: Option<Arc<dyn EdgeUrlSigner>>,
    public_base_url: Option<&str>,
    redirect_segments: bool,
) -> TestHarness {
    let dir = TempDir::new().unwrap();
    let mut config = AppConfig::default();
    config.server.rate_limit_rps = rate_limit_rps;
    config.server.rate_limit_burst = rate_limit_burst;
    config.storage.backend = StorageBackendKind::Local;
    config.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    config.storage.public_base_url = public_base_url.map(ToOwned::to_owned);
    config.storage.redirect_segments_to_public_url = redirect_segments;
    config.auth = auth_cfg;

    let storage = Arc::new(OpenDalStorage::from_config(&config.storage).await.unwrap());
    let db_path = dir.path().join("stage13.sqlite");
    let metadata_store = SqliteMetadataStore::connect_and_migrate(&format!(
        "sqlite://{}?mode=rwc",
        db_path.display()
    ))
    .await
    .unwrap();
    let db_pool = metadata_store.pool().clone();
    let queue = Arc::new(SqliteJobQueue::new(db_pool.clone()));
    let base_meta: Arc<dyn MetadataStore> = Arc::new(metadata_store);
    let metadata = match metadata_wrap {
        Some(f) => f(base_meta),
        None => base_meta,
    };

    let logs = Arc::new(DummyLogs);
    let auth = build_auth_policy(&config.auth).unwrap();
    let rate_limiter = Arc::new(TokenBucketRateLimiter::from_config(&config.server));

    let state = AppState {
        config,
        storage,
        metadata,
        queue,
        auth,
        cancellations: Arc::new(CancellationRegistry::new()),
        capabilities: MediaCapabilities {
            ffmpeg_available: true,
            ffprobe_available: true,
            shaka_available: false,
            encoder: DetectedEncoder::VideoToolbox,
        },
        diagnostics_logs: logs,
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: url_signer.unwrap_or_else(|| Arc::new(NoopEdgeUrlSigner)),
        rate_limiter,
        idempotency_locks: IdempotencyLockPool::default(),
    };
    let router = build_router(state.clone(), None);

    TestHarness {
        _dir: dir,
        state,
        router,
        db_pool,
    }
}

struct DummyLogs;
impl DiagnosticsLogStore for DummyLogs {
    fn push(&self, _entry: DiagnosticLogEntry) {}
    fn recent(&self, _limit: usize) -> Vec<DiagnosticLogEntry> {
        vec![DiagnosticLogEntry {
            timestamp: Utc::now(),
            level: "INFO".into(),
            target: "test".into(),
            message: "diag-entry".into(),
        }]
    }
}

fn api_key_auth_config(allow_public_streams: bool, playback_secret: Option<&str>) -> AuthConfig {
    AuthConfig {
        mode: AuthMode::ApiKey,
        api_keys: vec![
            ApiKeyEntry {
                key: "sk-tenant-a".into(),
                tenant_id: Some("tenant-a".into()),
                roles: vec!["writer".into()],
            },
            ApiKeyEntry {
                key: "sk-tenant-b".into(),
                tenant_id: Some("tenant-b".into()),
                roles: vec!["writer".into()],
            },
            ApiKeyEntry {
                key: "sk-admin".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            },
        ],
        jwt_hs256_secret: None,
        allow_public_streams,
        playback_signing_secret: playback_secret.map(ToOwned::to_owned),
        playback_token_ttl_secs: 3600,
    }
}

async fn read_json(res: axum::response::Response) -> Value {
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

fn make_jwt(secret: &str, tenant_id: Option<&str>, roles: Vec<&str>) -> String {
    #[derive(Serialize)]
    struct Header<'a> {
        alg: &'a str,
        typ: &'a str,
    }
    #[derive(Serialize)]
    struct Claims<'a> {
        sub: &'a str,
        tenant_id: Option<&'a str>,
        roles: Vec<&'a str>,
        exp: i64,
    }
    let h = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&Header {
            alg: "HS256",
            typ: "JWT",
        })
        .unwrap(),
    );
    let p = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&Claims {
            sub: "usr-1",
            tenant_id,
            roles,
            exp: Utc::now().timestamp() + 3600,
        })
        .unwrap(),
    );
    let input = format!("{h}.{p}");
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(input.as_bytes());
    let sig = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
    format!("{input}.{sig}")
}

#[tokio::test]
async fn multi_tenant_isolation_across_crud_uploads_and_diagnostics() {
    let h = build_harness(
        api_key_auth_config(true, None),
        0,
        60,
        None,
        None,
        None,
        false,
    )
    .await;

    // Tenant A creates a tus video while trying to spoof X-Tenant-Id: tenant-b.
    let create_a = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .header("x-tenant-id", "tenant-b")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "5")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "title": "Tenant A Video", "filename": "a.mp4" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_a.status(), StatusCode::CREATED);
    let body_a = read_json(create_a).await;
    let vid_a = body_a["video_id"].as_str().unwrap().to_string();
    let up_a = body_a["upload_id"].as_str().unwrap().to_string();

    // Verify DB recorded tenant-a (spoofed header ignored).
    let get_a = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/videos/{vid_a}"))
                .header("x-api-key", "sk-tenant-a")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_a.status(), StatusCode::OK);
    assert_eq!(read_json(get_a).await["tenant_id"], "tenant-a");

    // Tenant B creates a video.
    let create_b = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-b")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "5")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_b.status(), StatusCode::CREATED);
    let vid_b = read_json(create_b).await["video_id"]
        .as_str()
        .unwrap()
        .to_string();

    // GET /v1/videos isolates Tenant A vs Tenant B vs Admin.
    let list_a = read_json(
        h.router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/videos")
                    .header("x-api-key", "sk-tenant-a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let ids_a: Vec<&str> = list_a["videos"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids_a, vec![vid_a.as_str()]);

    let list_admin = read_json(
        h.router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/videos")
                    .header("x-api-key", "sk-admin")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(list_admin["videos"].as_array().unwrap().len(), 2);

    // Cross-tenant GET/DELETE/HEAD/PATCH/PUT/complete return 404 NotFound (no UUID enumeration).
    for (method, uri, is_tus) in [
        (Method::GET, format!("/v1/videos/{vid_a}"), false),
        (Method::DELETE, format!("/v1/videos/{vid_a}"), false),
        (Method::HEAD, format!("/v1/uploads/{up_a}"), true),
        (Method::PATCH, format!("/v1/uploads/{up_a}"), true),
        (Method::PUT, format!("/v1/uploads/{up_a}"), false),
        (Method::POST, format!("/v1/uploads/{up_a}/complete"), false),
    ] {
        let mut builder = Request::builder()
            .method(method.clone())
            .uri(uri)
            .header("x-api-key", "sk-tenant-b");
        if is_tus {
            builder = builder.header("tus-resumable", "1.0.0");
            if method == Method::PATCH {
                builder = builder
                    .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                    .header("upload-offset", "0");
            }
        }
        let res = h
            .router
            .clone()
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::NOT_FOUND,
            "expected 404 for cross-tenant {method}"
        );
    }

    // Diagnostics logs require admin role (403 for non-admin, 200 for admin).
    let non_admin_logs = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/diagnostics/logs")
                .header("x-api-key", "sk-tenant-a")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(non_admin_logs.status(), StatusCode::FORBIDDEN);

    let admin_logs = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/diagnostics/logs")
                .header("x-api-key", "sk-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(admin_logs.status(), StatusCode::OK);

    // Admin can delete Tenant B's video.
    let admin_del = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/videos/{vid_b}"))
                .header("x-api-key", "sk-admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(admin_del.status(), StatusCode::NO_CONTENT);
}

struct CountingMeta {
    inner: Arc<dyn MetadataStore>,
    get_video_calls: AtomicUsize,
}

#[async_trait]
impl MetadataStore for CountingMeta {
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
    async fn list_videos_scoped(
        &self,
        tenant_id: Option<&str>,
        cursor: Option<&VideoCursor>,
        limit: u32,
        offset: u32,
    ) -> CoreResult<Vec<VideoAsset>> {
        self.inner
            .list_videos_scoped(tenant_id, cursor, limit, offset)
            .await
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
}

struct StubEdgeSigner;

#[async_trait]
impl EdgeUrlSigner for StubEdgeSigner {
    async fn sign_url(&self, raw_url: &str, _expires_in_secs: u64) -> CoreResult<String> {
        Ok(format!("{raw_url}?edge_sig=cdn123"))
    }
}

#[tokio::test]
async fn private_streams_enforce_tenant_cache_and_hmac_playback_tokens() {
    let counter_holder: Arc<std::sync::Mutex<Option<Arc<CountingMeta>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let holder_clone = Arc::clone(&counter_holder);

    let auth_cfg = AuthConfig {
        mode: AuthMode::Jwt,
        api_keys: vec![],
        jwt_hs256_secret: Some("jwt-secret-123".into()),
        allow_public_streams: false,
        playback_signing_secret: Some("play-secret-456".into()),
        playback_token_ttl_secs: 300,
    };

    let h = build_harness(
        auth_cfg,
        0,
        60,
        Some(Arc::new(move |inner| {
            let wrapped = Arc::new(CountingMeta {
                inner,
                get_video_calls: AtomicUsize::new(0),
            });
            *holder_clone.lock().unwrap() = Some(Arc::clone(&wrapped));
            wrapped
        })),
        Some(Arc::new(StubEdgeSigner)),
        Some("https://cdn.example.com"),
        true,
    )
    .await;

    let counter = counter_holder.lock().unwrap().clone().unwrap();

    // Seed Ready video for tenant-a.
    let mut asset = VideoAsset::new_vod("vid-priv", Some("Private".into()), None, None);
    asset.tenant_id = Some("tenant-a".into());
    let upload = UploadSession {
        id: "up-priv".into(),
        video_id: "vid-priv".into(),
        target_key: StorageKeys::raw_source("vid-priv", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 10,
        received_bytes: 10,
        completed: true,
        created_at: asset.created_at,
        updated_at: asset.updated_at,
    };
    h.state
        .metadata
        .create_video(&asset, &upload)
        .await
        .unwrap();
    h.state
        .metadata
        .transition_video_status("vid-priv", VideoStatus::Queued, Some(0), None)
        .await
        .unwrap();
    h.state
        .metadata
        .transition_video_status("vid-priv", VideoStatus::Processing, Some(50), None)
        .await
        .unwrap();
    h.state
        .metadata
        .transition_video_status("vid-priv", VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-priv").unwrap(),
            Bytes::from_static(b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nv_360p/index.m3u8\n"),
        )
        .await
        .unwrap();
    h.state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_file("vid-priv", "v_360p/seg_00001.m4s").unwrap(),
            Bytes::from_static(b"segmentdata"),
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
                .uri("/streams/vid-priv/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    let jwt_a = make_jwt("jwt-secret-123", Some("tenant-a"), vec!["viewer"]);
    let jwt_b = make_jwt("jwt-secret-123", Some("tenant-b"), vec!["viewer"]);

    // First request by Tenant A populates ReadyStatusCache (1 DB get_video call).
    let ok_a = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-priv/master.m3u8")
                .header(header::AUTHORIZATION, format!("Bearer {jwt_a}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_a.status(), StatusCode::OK);
    assert_eq!(counter.get_video_calls.load(Ordering::SeqCst), 1);

    // Cross-tenant JWT B gets 404 directly from ReadyStatusCache with 0 extra DB calls!
    let cross_b = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-priv/master.m3u8")
                .header(header::AUTHORIZATION, format!("Bearer {jwt_b}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cross_b.status(), StatusCode::NOT_FOUND);
    assert_eq!(counter.get_video_calls.load(Ordering::SeqCst), 1);

    // Valid signed ?token= allows playback without Authorization header, and preserves EdgeUrlSigner cleanliness.
    let signer = PlaybackTokenSigner::new("play-secret-456", 300).unwrap();
    let tok = signer.sign("vid-priv", None).unwrap();

    let tok_master = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/streams/vid-priv/master.m3u8?token={tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tok_master.status(), StatusCode::OK);
    let master_body = String::from_utf8(
        tok_master
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(!master_body.contains(&tok));

    let tok_seg = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!(
                    "/streams/vid-priv/v_360p/seg_00001.m4s?token={tok}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tok_seg.status(), StatusCode::TEMPORARY_REDIRECT);
    let loc = tok_seg
        .headers()
        .get(header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(loc.ends_with("?edge_sig=cdn123"));
    assert!(!loc.contains(&tok));

    // Expired, tampered, and wrong-video tokens -> 401
    let expired = sign_playback_token_at("play-secret-456", "vid-priv", Utc::now().timestamp() - 5);
    let wrong_vid = signer.sign("vid-other", None).unwrap();
    for bad_tok in [expired, wrong_vid, "12345.deadbeef".into()] {
        let res = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/streams/vid-priv/master.m3u8?token={bad_tok}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }
}

#[tokio::test]
async fn idempotency_key_replay_conflict_isolation_and_concurrency() {
    let h = build_harness(
        api_key_auth_config(true, None),
        0,
        60,
        None,
        None,
        None,
        false,
    )
    .await;

    // 1. Sequential replay & conflict
    let req_body = json!({ "title": "Idem Video", "filename": "clip.mp4" }).to_string();
    let r1 = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .header("idempotency-key", "req-key-1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(req_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::CREATED);
    assert!(r1.headers().get("idempotent-replayed").is_none());
    let j1 = read_json(r1).await;

    let r2 = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .header("idempotency-key", "req-key-1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(req_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::CREATED);
    assert_eq!(r2.headers().get("idempotent-replayed").unwrap(), "true");
    let j2 = read_json(r2).await;
    assert_eq!(j1["video_id"], j2["video_id"]);
    assert_eq!(j1["upload_id"], j2["upload_id"]);

    // Different payload with same key -> 409 Conflict
    let r_conflict = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .header("idempotency-key", "req-key-1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "title": "Different Title", "filename": "clip.mp4" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_conflict.status(), StatusCode::CONFLICT);

    // Same key on Tenant B creates its own independent video
    let r_b = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-b")
                .header("idempotency-key", "req-key-1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(req_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_b.status(), StatusCode::CREATED);
    let j_b = read_json(r_b).await;
    assert_ne!(j1["video_id"], j_b["video_id"]);

    // 2. Five concurrent duplicate POST /v1/videos requests produce 1 DB row & identical IDs
    let mut handles = Vec::new();
    for _ in 0..5 {
        let router = h.router.clone();
        handles.push(tokio::spawn(async move {
            let res = router
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/v1/videos")
                        .header("x-api-key", "sk-tenant-a")
                        .header("idempotency-key", "concurrent-key-5")
                        .header("tus-resumable", "1.0.0")
                        .header("upload-length", "128")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(
                            json!({ "title": "Concurrent", "filename": "race.mp4" }).to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::CREATED);
            read_json(res).await
        }));
    }

    let mut video_ids = Vec::new();
    let mut upload_ids = Vec::new();
    for handle in handles {
        let body = handle.await.unwrap();
        video_ids.push(body["video_id"].as_str().unwrap().to_string());
        upload_ids.push(body["upload_id"].as_str().unwrap().to_string());
    }
    assert!(video_ids.windows(2).all(|w| w[0] == w[1]));
    assert!(upload_ids.windows(2).all(|w| w[0] == w[1]));

    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM videos WHERE title = 'Concurrent'")
        .fetch_one(&h.db_pool)
        .await
        .unwrap();
    assert_eq!(count, 1);

    // 3. Expired key can be reused for a new creation
    let past = (Utc::now() - ChronoDuration::hours(1)).to_rfc3339();
    sqlx::query("UPDATE idempotency_keys SET expires_at = ?1 WHERE idempotency_key = 'req-key-1'")
        .bind(past)
        .execute(&h.db_pool)
        .await
        .unwrap();

    let r_after_exp = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .header("idempotency-key", "req-key-1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "title": "Idem Video", "filename": "clip.mp4" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_after_exp.status(), StatusCode::CREATED);
    assert!(r_after_exp.headers().get("idempotent-replayed").is_none());
    let j_exp = read_json(r_after_exp).await;
    assert_ne!(j1["video_id"], j_exp["video_id"]);
}

#[tokio::test]
async fn keyset_cursor_pagination_walks_all_tenant_pages_without_skips_or_dups() {
    let h = build_harness(
        api_key_auth_config(true, None),
        0,
        60,
        None,
        None,
        None,
        false,
    )
    .await;

    let mut expected_ids = Vec::new();
    for i in 0..5 {
        let res = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/videos")
                    .header("x-api-key", "sk-tenant-a")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json!({ "title": format!("V{i}") }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
        expected_ids.push(
            read_json(res).await["video_id"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }
    expected_ids.reverse(); // newest-first

    let mut collected = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let uri = match &cursor {
            Some(c) => format!("/v1/videos?limit=2&cursor={c}"),
            None => "/v1/videos?limit=2".to_string(),
        };
        let res = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(uri)
                    .header("x-api-key", "sk-tenant-a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let json = read_json(res).await;
        for item in json["videos"].as_array().unwrap() {
            collected.push(item["id"].as_str().unwrap().to_string());
        }
        cursor = json["next_cursor"].as_str().map(ToOwned::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(collected, expected_ids);

    // Invalid cursor -> 400 Bad Request
    let bad = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos?cursor=not_valid_base64!!!")
                .header("x-api-key", "sk-tenant-a")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn rate_limiter_returns_429_on_burst_exhaustion_and_refills() {
    let h = build_harness(
        api_key_auth_config(true, None),
        20,
        3,
        None,
        None,
        None,
        false,
    )
    .await;

    for _ in 0..3 {
        let res = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/videos")
                    .header("x-api-key", "sk-tenant-a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    let throttled = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(throttled.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(throttled.headers().get(header::RETRY_AFTER).unwrap(), "1");

    // Different tenant still has full burst quota
    let other_tenant = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-b")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(other_tenant.status(), StatusCode::OK);

    // Wait > 50ms at 20 rps for >= 1 token refill
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    let refilled = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(refilled.status(), StatusCode::OK);
}
