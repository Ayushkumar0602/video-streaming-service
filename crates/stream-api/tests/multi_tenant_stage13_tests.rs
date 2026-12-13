use std::net::SocketAddr;
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{header, HeaderValue, Method, Request, StatusCode};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use bytes::Bytes;
use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};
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
    ApiKeyEntry, AppConfig, AuthConfig, AuthContext, AuthMode, AuthPolicy, BoxAsyncRead,
    ByteStream, CancellationRegistry, CoreError, CoreResult, DetectedEncoder, DiagnosticLogEntry,
    DiagnosticsLogStore, EdgeUrlSigner, IdempotencyRecord, MediaCapabilities, MetadataStore,
    NoopEdgeUrlSigner, NoopJobDispatcher, ObjectMeta, PresignedUploadTarget, Rendition,
    ServerConfig, StorageBackend, StorageBackendKind, StorageKeys, TenantScope, UploadHandle,
    UploadPartRecord, UploadSession, VideoAsset, VideoCursor, VideoStatus, WebhookOutboxEntry,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::OpenDalStorage;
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
    let streams_rate_limiter =
        Arc::new(TokenBucketRateLimiter::streams_from_config(&config.server));
    let playback_signer = AppState::build_playback_signer(&config.auth);

    let state = AppState {
        config,
        storage_resolver: Arc::new(stream_core::DefaultStorageResolver::new(
            Arc::clone(&storage) as Arc<dyn StorageBackend>,
            "local",
        )),
        storage,
        metadata,
        queue,
        auth,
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
        diagnostics_logs: logs,
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: url_signer.unwrap_or_else(|| Arc::new(NoopEdgeUrlSigner)),
        rate_limiter,
        streams_rate_limiter,
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer,
        metrics: Arc::new(stream_api::PrometheusMetricsRecorder::new()),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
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
        jwt_issuer: None,
        jwt_audience: None,
        oidc_jwks_uri: None,
        oidc_tenant_claim: None,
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
    async fn transition_video_status_with_outbox(
        &self,
        video_id: &str,
        next: VideoStatus,
        progress_pct: Option<u8>,
        error_message: Option<&str>,
        outbox: Option<&WebhookOutboxEntry>,
    ) -> CoreResult<()> {
        self.inner
            .transition_video_status_with_outbox(
                video_id,
                next,
                progress_pct,
                error_message,
                outbox,
            )
            .await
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
    async fn prune_expired_idempotency_keys(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<u64> {
        self.inner.prune_expired_idempotency_keys(now, limit).await
    }
    async fn enqueue_webhook_outbox(&self, entry: &WebhookOutboxEntry) -> CoreResult<()> {
        self.inner.enqueue_webhook_outbox(entry).await
    }
    async fn claim_due_webhook_outbox(
        &self,
        now: DateTime<Utc>,
        limit: u32,
    ) -> CoreResult<Vec<WebhookOutboxEntry>> {
        self.inner.claim_due_webhook_outbox(now, limit).await
    }
    async fn mark_webhook_delivered(&self, id: &str, lease_token: &str) -> CoreResult<bool> {
        self.inner.mark_webhook_delivered(id, lease_token).await
    }
    async fn reschedule_webhook_outbox(
        &self,
        id: &str,
        lease_token: &str,
        attempts: u32,
        next_attempt_at: DateTime<Utc>,
        last_error: &str,
        dead_letter: bool,
    ) -> CoreResult<bool> {
        self.inner
            .reschedule_webhook_outbox(
                id,
                lease_token,
                attempts,
                next_attempt_at,
                last_error,
                dead_letter,
            )
            .await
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
        jwt_hs256_secret: Some("jwt-secret-123-at-least-32-bytes!".into()),
        jwt_issuer: None,
        jwt_audience: None,
        oidc_jwks_uri: None,
        oidc_tenant_claim: None,
        allow_public_streams: false,
        playback_signing_secret: Some("play-secret-456-at-least-32-bytes".into()),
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

    let jwt_a = make_jwt(
        "jwt-secret-123-at-least-32-bytes!",
        Some("tenant-a"),
        vec!["viewer"],
    );
    let jwt_b = make_jwt(
        "jwt-secret-123-at-least-32-bytes!",
        Some("tenant-b"),
        vec!["viewer"],
    );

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
    let signer = PlaybackTokenSigner::new("play-secret-456-at-least-32-bytes", 300).unwrap();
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
    assert!(master_body.contains(&format!("v_360p/index.m3u8?token={tok}")));
    assert!(!master_body.contains("edge_sig"));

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
    let expired = sign_playback_token_at(
        "play-secret-456-at-least-32-bytes",
        "vid-priv",
        Utc::now().timestamp() - 5,
    );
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

#[tokio::test]
async fn jwt_http_e2e_tenant_isolation_admin_query_filter_and_empty_tenant_rejection() {
    let secret = "jwt-http-e2e-secret-at-least-32-bytes!!";
    let auth_cfg = AuthConfig {
        mode: AuthMode::Jwt,
        api_keys: vec![],
        jwt_hs256_secret: Some(secret.into()),
        jwt_issuer: None,
        jwt_audience: None,
        oidc_jwks_uri: None,
        oidc_tenant_claim: None,
        allow_public_streams: true,
        playback_signing_secret: None,
        playback_token_ttl_secs: 3600,
    };
    let h = build_harness(auth_cfg, 0, 60, None, None, None, false).await;

    let jwt_a = make_jwt(secret, Some("tenant-a"), vec!["writer"]);
    let jwt_b = make_jwt(secret, Some("tenant-b"), vec!["writer"]);
    let jwt_admin = make_jwt(secret, None, vec!["admin"]);
    let jwt_empty_tenant = make_jwt(secret, Some("   "), vec!["writer"]);

    // Non-admin JWT ignores X-Tenant-Id spoofing
    let c_a = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::AUTHORIZATION, format!("Bearer {jwt_a}"))
                .header("x-tenant-id", "tenant-b")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "4")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(c_a.status(), StatusCode::CREATED);
    let j_a = read_json(c_a).await;
    let vid_a = j_a["video_id"].as_str().unwrap().to_string();
    let up_a = j_a["upload_id"].as_str().unwrap().to_string();

    // Admin JWT honors X-Tenant-Id when creating for tenant-b
    let c_b = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::AUTHORIZATION, format!("Bearer {jwt_admin}"))
                .header("x-tenant-id", "tenant-b")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "4")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(c_b.status(), StatusCode::CREATED);
    let vid_b = read_json(c_b).await["video_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Admin can list all OR filter via ?tenant_id=
    let admin_all = read_json(
        h.router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/videos")
                    .header(header::AUTHORIZATION, format!("Bearer {jwt_admin}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(admin_all["videos"].as_array().unwrap().len(), 2);

    let admin_filtered = read_json(
        h.router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/videos?tenant_id=tenant-b")
                    .header(header::AUTHORIZATION, format!("Bearer {jwt_admin}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let filtered_ids: Vec<&str> = admin_filtered["videos"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["id"].as_str().unwrap())
        .collect();
    assert_eq!(filtered_ids, vec![vid_b.as_str()]);

    // Non-admin ?tenant_id=tenant-b is ignored and still returns only tenant-a
    let list_a = read_json(
        h.router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/videos?tenant_id=tenant-b")
                    .header(header::AUTHORIZATION, format!("Bearer {jwt_a}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let a_ids: Vec<&str> = list_a["videos"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["id"].as_str().unwrap())
        .collect();
    assert_eq!(a_ids, vec![vid_a.as_str()]);

    // Upload PATCH by owner succeeds; cross-tenant GET/DELETE/upload returns 404
    let patch_a = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/v1/uploads/{up_a}"))
                .header(header::AUTHORIZATION, format!("Bearer {jwt_a}"))
                .header("tus-resumable", "1.0.0")
                .header("upload-offset", "0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .body(Body::from("abcd"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_a.status(), StatusCode::NO_CONTENT);

    let cross_del = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/videos/{vid_a}"))
                .header(header::AUTHORIZATION, format!("Bearer {jwt_b}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cross_del.status(), StatusCode::NOT_FOUND);

    // Empty/whitespace tenant_id without admin role -> 403 on create/list, 404 on get/delete
    let empty_create = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::AUTHORIZATION, format!("Bearer {jwt_empty_tenant}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(empty_create.status(), StatusCode::FORBIDDEN);

    let empty_list = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos")
                .header(header::AUTHORIZATION, format!("Bearer {jwt_empty_tenant}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(empty_list.status(), StatusCode::FORBIDDEN);

    let empty_get = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/videos/{vid_a}"))
                .header(header::AUTHORIZATION, format!("Bearer {jwt_empty_tenant}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(empty_get.status(), StatusCode::NOT_FOUND);

    let empty_del = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/videos/{vid_a}"))
                .header(header::AUTHORIZATION, format!("Bearer {jwt_empty_tenant}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(empty_del.status(), StatusCode::NOT_FOUND);

    // Non-admin diagnostics -> 403; admin diagnostics -> 200; admin DELETE succeeds
    let non_admin_diag = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/diagnostics/logs")
                .header(header::AUTHORIZATION, format!("Bearer {jwt_a}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(non_admin_diag.status(), StatusCode::FORBIDDEN);

    let admin_diag = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/diagnostics/logs")
                .header(header::AUTHORIZATION, format!("Bearer {jwt_admin}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(admin_diag.status(), StatusCode::OK);

    let admin_del = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/videos/{vid_a}"))
                .header(header::AUTHORIZATION, format!("Bearer {jwt_admin}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(admin_del.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn private_streams_cover_all_artifacts_cache_headers_invalidation_and_disabled_auth_401() {
    let play_secret = "private-playback-secret-32-bytes-long!";
    let jwt_secret = "private-jwt-secret-at-least-32-bytes!!";

    // 1. Private streams with AuthMode::Disabled + playback_signing_secret: missing ?token= -> 401
    let disabled_priv_cfg = AuthConfig {
        mode: AuthMode::Disabled,
        api_keys: vec![],
        jwt_hs256_secret: None,
        jwt_issuer: None,
        jwt_audience: None,
        oidc_jwks_uri: None,
        oidc_tenant_claim: None,
        allow_public_streams: false,
        playback_signing_secret: Some(play_secret.into()),
        playback_token_ttl_secs: 60,
    };
    let h_dis = build_harness(disabled_priv_cfg, 0, 60, None, None, None, false).await;
    let mut dis_asset = VideoAsset::new_vod("vid-dis-priv", None, None, None);
    dis_asset.has_dash = true;
    let dis_upload = UploadSession {
        id: "up-dis-priv".into(),
        video_id: "vid-dis-priv".into(),
        target_key: StorageKeys::raw_source("vid-dis-priv", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 5,
        received_bytes: 5,
        completed: true,
        created_at: dis_asset.created_at,
        updated_at: dis_asset.updated_at,
    };
    h_dis
        .state
        .metadata
        .create_video(&dis_asset, &dis_upload)
        .await
        .unwrap();
    h_dis
        .state
        .metadata
        .transition_video_status("vid-dis-priv", VideoStatus::Queued, Some(0), None)
        .await
        .unwrap();
    h_dis
        .state
        .metadata
        .transition_video_status("vid-dis-priv", VideoStatus::Processing, Some(50), None)
        .await
        .unwrap();
    h_dis
        .state
        .metadata
        .transition_video_status("vid-dis-priv", VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();
    h_dis
        .state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-dis-priv").unwrap(),
            Bytes::from_static(b"#EXTM3U\n"),
        )
        .await
        .unwrap();

    let missing_tok = h_dis
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-dis-priv/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_tok.status(), StatusCode::UNAUTHORIZED);

    // 2. Public streams omit playback_token on VideoResponse
    let h_pub = build_harness(
        api_key_auth_config(true, Some(play_secret)),
        0,
        60,
        None,
        None,
        None,
        false,
    )
    .await;
    let pub_create = h_pub
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let pub_vid = read_json(pub_create).await["video_id"]
        .as_str()
        .unwrap()
        .to_string();
    let pub_get = read_json(
        h_pub
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/v1/videos/{pub_vid}"))
                    .header("x-api-key", "sk-tenant-a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert!(pub_get.get("playback_token").is_none());

    // 3. Private streams with JWT + playback secret (direct serving, no redirect)
    let priv_cfg = AuthConfig {
        mode: AuthMode::Jwt,
        api_keys: vec![],
        jwt_hs256_secret: Some(jwt_secret.into()),
        jwt_issuer: None,
        jwt_audience: None,
        oidc_jwks_uri: None,
        oidc_tenant_claim: None,
        allow_public_streams: false,
        playback_signing_secret: Some(play_secret.into()),
        playback_token_ttl_secs: 45,
    };
    let h = build_harness(priv_cfg, 0, 60, None, None, None, false).await;

    let jwt_a = make_jwt(jwt_secret, Some("tenant-a"), vec!["writer"]);
    let jwt_b = make_jwt(jwt_secret, Some("tenant-b"), vec!["writer"]);

    // Non-ready video cross-tenant access returns 404 (Uploading, Processing, Failed)
    let mut non_ready = VideoAsset::new_vod("vid-nonready", None, None, None);
    non_ready.tenant_id = Some("tenant-a".into());
    let nr_up = UploadSession {
        id: "up-nonready".into(),
        video_id: "vid-nonready".into(),
        target_key: StorageKeys::raw_source("vid-nonready", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 5,
        received_bytes: 5,
        completed: true,
        created_at: non_ready.created_at,
        updated_at: non_ready.updated_at,
    };
    h.state
        .metadata
        .create_video(&non_ready, &nr_up)
        .await
        .unwrap();
    for next in [
        VideoStatus::Queued,
        VideoStatus::Processing,
        VideoStatus::Failed,
    ] {
        if next != VideoStatus::Queued {
            h.state
                .metadata
                .transition_video_status("vid-nonready", next, None, Some("err"))
                .await
                .unwrap();
        } else {
            h.state
                .metadata
                .transition_video_status("vid-nonready", next, Some(0), None)
                .await
                .unwrap();
        }
        let cross_stream = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/streams/vid-nonready/master.m3u8")
                    .header(header::AUTHORIZATION, format!("Bearer {jwt_b}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(cross_stream.status(), StatusCode::NOT_FOUND);
    }

    // Seed Ready private video with MPD, variant playlist, storyboard.vtt, poster.jpg, and segment
    let mut asset = VideoAsset::new_vod("vid-full-priv", Some("Full".into()), None, None);
    asset.tenant_id = Some("tenant-a".into());
    let upload = UploadSession {
        id: "up-full-priv".into(),
        video_id: "vid-full-priv".into(),
        target_key: StorageKeys::raw_source("vid-full-priv", "mp4").unwrap(),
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
        .transition_video_status("vid-full-priv", VideoStatus::Queued, Some(0), None)
        .await
        .unwrap();
    h.state
        .metadata
        .transition_video_status("vid-full-priv", VideoStatus::Processing, Some(50), None)
        .await
        .unwrap();
    h.state
        .metadata
        .set_video_metadata("vid-full-priv", 10.0, 640, 360, true)
        .await
        .unwrap();
    h.state
        .metadata
        .set_storyboard_key(
            "vid-full-priv",
            Some(&StorageKeys::storyboard_vtt("vid-full-priv").unwrap()),
        )
        .await
        .unwrap();
    h.state
        .metadata
        .transition_video_status("vid-full-priv", VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();

    for (key, body) in [
        (
            StorageKeys::cmaf_master_hls("vid-full-priv").unwrap(),
            b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nv_360p/playlist.m3u8\n".as_slice(),
        ),
        (
            StorageKeys::cmaf_manifest_dash("vid-full-priv").unwrap(),
            b"<MPD></MPD>".as_slice(),
        ),
        (
            StorageKeys::cmaf_file("vid-full-priv", "v_360p/playlist.m3u8").unwrap(),
            b"#EXTM3U\n#EXTINF:2.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n".as_slice(),
        ),
        (
            StorageKeys::cmaf_file("vid-full-priv", "v_360p/seg_00001.m4s").unwrap(),
            b"m4s-bytes".as_slice(),
        ),
        (
            StorageKeys::storyboard_vtt("vid-full-priv").unwrap(),
            b"WEBVTT\n\n00:00:00.000 --> 00:00:02.000\nsprite.jpg#xywh=0,0,160,90\n".as_slice(),
        ),
        (
            StorageKeys::poster_thumbnail("vid-full-priv").unwrap(),
            b"jpeg-bytes".as_slice(),
        ),
    ] {
        h.state
            .storage
            .put_bytes(&key, Bytes::copy_from_slice(body))
            .await
            .unwrap();
    }

    // VideoResponse.playback_token is populated on GET /v1/videos/{id} and GET /v1/videos
    let detail = read_json(
        h.router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/videos/vid-full-priv")
                    .header(header::AUTHORIZATION, format!("Bearer {jwt_a}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let tok = detail["playback_token"]
        .as_str()
        .expect("playback_token should be present")
        .to_string();

    let list_json = read_json(
        h.router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/videos")
                    .header(header::AUTHORIZATION, format!("Bearer {jwt_a}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    assert!(list_json["videos"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["id"] == "vid-full-priv")
        .unwrap()["playback_token"]
        .is_string());

    // Header auth on private stream emits Cache-Control: private, no-store and Vary: Origin, Authorization, X-API-Key
    let header_seg = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-full-priv/v_360p/seg_00001.m4s")
                .header(header::AUTHORIZATION, format!("Bearer {jwt_a}"))
                .header(header::ORIGIN, "https://player.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(header_seg.status(), StatusCode::OK);
    assert_eq!(
        header_seg.headers().get(header::CACHE_CONTROL).unwrap(),
        "private, no-store"
    );
    let vary_val = header_seg
        .headers()
        .get_all(header::VARY)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect::<Vec<_>>()
        .join(", ");
    assert!(vary_val.contains("Origin"));
    assert!(vary_val.contains("Authorization"));
    assert!(vary_val.contains("X-API-Key"));

    // ?token= auth works across manifest.mpd, variant playlist, storyboard.vtt, poster.jpg, and segment
    for artifact in [
        "manifest.mpd",
        "v_360p/playlist.m3u8",
        "storyboard.vtt",
        "poster.jpg",
        "v_360p/seg_00001.m4s",
    ] {
        let resp = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/streams/vid-full-priv/{artifact}?token={tok}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "artifact {artifact}");
        let cc = resp
            .headers()
            .get(header::CACHE_CONTROL)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(cc.starts_with("private, max-age="), "got {cc}");
        assert!(!cc.contains("public"));
        assert!(!cc.contains("immutable"));
        let max_age: u64 = cc
            .strip_prefix("private, max-age=")
            .unwrap()
            .parse()
            .unwrap();
        assert!(max_age <= 45, "max_age {max_age} exceeded token TTL 45");
    }

    // DELETE /v1/videos/{id} invalidates both ReadyStatusCache and ManifestCache
    let del_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/videos/vid-full-priv")
                .header(header::AUTHORIZATION, format!("Bearer {jwt_a}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);

    for path in ["master.m3u8", "v_360p/seg_00001.m4s"] {
        let after_del = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/streams/vid-full-priv/{path}?token={tok}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(after_del.status(), StatusCode::NOT_FOUND);
    }
}

struct FailingIdemMeta {
    inner: Arc<dyn MetadataStore>,
    fail_once: AtomicBool,
}

#[async_trait]
impl MetadataStore for FailingIdemMeta {
    async fn create_video(&self, asset: &VideoAsset, upload: &UploadSession) -> CoreResult<()> {
        self.inner.create_video(asset, upload).await
    }
    async fn create_video_idempotent(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
        idempotency: &IdempotencyRecord,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        if self.fail_once.swap(false, Ordering::SeqCst) {
            return Err(CoreError::Database("simulated mid-flight DB error".into()));
        }
        self.inner
            .create_video_idempotent(asset, upload, idempotency)
            .await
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
    async fn get_idempotency_record(
        &self,
        tenant_scope: &str,
        idempotency_key: &str,
    ) -> CoreResult<Option<IdempotencyRecord>> {
        self.inner
            .get_idempotency_record(tenant_scope, idempotency_key)
            .await
    }
}

struct PresignStubStorage {
    inner: Arc<dyn StorageBackend>,
}

#[async_trait]
impl StorageBackend for PresignStubStorage {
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
    async fn presign_put(
        &self,
        key: &str,
        _expires_in_secs: u64,
    ) -> CoreResult<Option<PresignedUploadTarget>> {
        Ok(Some(PresignedUploadTarget {
            method: "PUT".into(),
            url: format!("https://s3.example.test/{key}?sig=abc"),
            headers: vec![],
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
async fn cross_tenant_upload_body_and_idempotency_edge_cases() {
    let h = build_harness(
        api_key_auth_config(true, None),
        0,
        60,
        Some(Arc::new(|inner| {
            Arc::new(FailingIdemMeta {
                inner,
                fail_once: AtomicBool::new(true),
            })
        })),
        None,
        None,
        false,
    )
    .await;

    // 1. Mid-flight DB failure allows clean retry with the same Idempotency-Key
    let tus_body = json!({ "title": "Retryable", "filename": "r.mp4" }).to_string();
    let fail_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .header("idempotency-key", "retry-idem-1")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "8")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(tus_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail_res.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let ok_res = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .header("idempotency-key", "retry-idem-1")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "8")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(tus_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_res.status(), StatusCode::CREATED);
    assert!(ok_res.headers().get("idempotent-replayed").is_none());
    let ok_loc = ok_res
        .headers()
        .get(header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let ok_json = read_json(ok_res).await;
    let up_a = ok_json["upload_id"].as_str().unwrap().to_string();

    // Replay preserves Tus-Resumable and Location headers
    let replay_tus = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .header("idempotency-key", "retry-idem-1")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "8")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(tus_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay_tus.status(), StatusCode::CREATED);
    assert_eq!(replay_tus.headers().get("tus-resumable").unwrap(), "1.0.0");
    assert_eq!(replay_tus.headers().get(header::LOCATION).unwrap(), &ok_loc);
    assert_eq!(
        replay_tus.headers().get("idempotent-replayed").unwrap(),
        "true"
    );

    // 2. Cross-tenant PATCH and PUT with non-empty body return 404 and leave offset at 0
    let cross_patch = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/v1/uploads/{up_a}"))
                .header("x-api-key", "sk-tenant-b")
                .header("tus-resumable", "1.0.0")
                .header("upload-offset", "0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .body(Body::from("12345678"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cross_patch.status(), StatusCode::NOT_FOUND);

    let cross_put = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("/v1/uploads/{up_a}"))
                .header("x-api-key", "sk-tenant-b")
                .body(Body::from("12345678"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cross_put.status(), StatusCode::NOT_FOUND);

    let session_after = h.state.metadata.get_upload_session(&up_a).await.unwrap();
    assert_eq!(session_after.received_bytes, 0);
    assert!(!session_after.completed);

    // 3. Invalid Idempotency-Key values -> 400 Bad Request
    let too_long = "k".repeat(129);
    let non_ascii = HeaderValue::from_bytes(b"bad-\xe9-key").unwrap();
    for bad_val in [
        HeaderValue::from_static(""),
        HeaderValue::from_str(&too_long).unwrap(),
        non_ascii,
    ] {
        let bad = h
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/videos")
                    .header("x-api-key", "sk-tenant-a")
                    .header("idempotency-key", bad_val)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    }

    // 4. Presigned upload_strategy replay preserves Location and presigned fields
    let mut presign_state = h.state.clone();
    presign_state.storage = Arc::new(PresignStubStorage {
        inner: Arc::clone(&h.state.storage),
    });
    presign_state.storage_resolver = Arc::new(stream_core::DefaultStorageResolver::new(
        Arc::clone(&presign_state.storage),
        "local",
    ));
    let presign_router = build_router(presign_state, None);
    let presign_body = json!({
        "title": "Presigned",
        "filename": "p.mp4",
        "upload_strategy": "presigned"
    })
    .to_string();
    let p1 = presign_router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .header("idempotency-key", "presign-idem-1")
                .header("upload-length", "1024")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(presign_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(p1.status(), StatusCode::CREATED);
    let p1_loc = p1
        .headers()
        .get(header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let p1_json = read_json(p1).await;
    assert_eq!(p1_json["upload_method"], "presigned");

    let p2 = presign_router
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .header("idempotency-key", "presign-idem-1")
                .header("upload-length", "1024")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(presign_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(p2.status(), StatusCode::CREATED);
    assert_eq!(p2.headers().get("idempotent-replayed").unwrap(), "true");
    assert_eq!(p2.headers().get(header::LOCATION).unwrap(), &p1_loc);
    assert!(p2.headers().get("tus-resumable").is_none());
    let p2_json = read_json(p2).await;
    assert_eq!(p2_json["upload_method"], "presigned");
    assert_eq!(p2_json["video_id"], p1_json["video_id"]);
}

#[tokio::test]
async fn cursor_pagination_tie_breaking_boundary_deletes_and_invalid_cursors() {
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

    // Seed 5 videos with IDENTICAL created_at timestamp to test (created_at, id) tie-breaking
    let fixed_ts = Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true);
    let mut ids = vec![
        "vid-tie-a".to_string(),
        "vid-tie-b".to_string(),
        "vid-tie-c".to_string(),
        "vid-tie-d".to_string(),
        "vid-tie-e".to_string(),
    ];
    for id in &ids {
        let mut asset = VideoAsset::new_vod(id.clone(), Some(id.clone()), None, None);
        asset.tenant_id = Some("tenant-a".into());
        let upload = UploadSession {
            id: format!("up-{id}"),
            video_id: id.clone(),
            target_key: StorageKeys::raw_source(id, "mp4").unwrap(),
            storage_upload_id: None,
            total_bytes: 1,
            received_bytes: 0,
            completed: false,
            created_at: asset.created_at,
            updated_at: asset.updated_at,
        };
        h.state
            .metadata
            .create_video(&asset, &upload)
            .await
            .unwrap();
        sqlx::query("UPDATE videos SET created_at = ?1, updated_at = ?1 WHERE id = ?2")
            .bind(&fixed_ts)
            .bind(id)
            .execute(&h.db_pool)
            .await
            .unwrap();
    }
    ids.sort();
    ids.reverse(); // Descending by id for identical created_at

    let page1 = read_json(
        h.router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/videos?limit=2")
                    .header("x-api-key", "sk-tenant-a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let p1_ids: Vec<String> = page1["videos"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(p1_ids, vec![ids[0].clone(), ids[1].clone()]);
    let cursor1 = page1["next_cursor"].as_str().unwrap().to_string();

    // Delete the boundary item (ids[1]) before fetching page 2 -> no skips or dups
    let del = h
        .router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/videos/{}", ids[1]))
                .header("x-api-key", "sk-tenant-a")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del.status(), StatusCode::NO_CONTENT);

    let page2 = read_json(
        h.router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/v1/videos?limit=2&cursor={cursor1}"))
                    .header("x-api-key", "sk-tenant-a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let p2_ids: Vec<String> = page2["videos"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(p2_ids, vec![ids[2].clone(), ids[3].clone()]);
    let cursor2 = page2["next_cursor"].as_str().unwrap().to_string();

    let page3 = read_json(
        h.router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/v1/videos?limit=2&cursor={cursor2}"))
                    .header("x-api-key", "sk-tenant-a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap(),
    )
    .await;
    let p3_ids: Vec<String> = page3["videos"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(p3_ids, vec![ids[4].clone()]);
    assert!(page3["next_cursor"].is_null());

    // Empty ?cursor= and valid-base64url empty-id cursor -> 400 Bad Request
    let empty_id_cursor =
        URL_SAFE_NO_PAD.encode(br#"{"created_at":"2026-01-01T00:00:00Z","id":"  "}"#);
    for uri in [
        "/v1/videos?cursor=".to_string(),
        format!("/v1/videos?cursor={empty_id_cursor}"),
    ] {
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
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }
}

struct CountingAuthPolicy {
    inner: Arc<dyn AuthPolicy>,
    calls: AtomicUsize,
}

#[async_trait]
impl AuthPolicy for CountingAuthPolicy {
    async fn authorize(&self, ctx: AuthContext) -> CoreResult<TenantScope> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.authorize(ctx).await
    }

    fn is_enforced(&self) -> bool {
        self.inner.is_enforced()
    }
}

#[tokio::test]
async fn rate_limiter_tus_429_single_auth_call_ip_spoofing_ssrf_and_custom_policy_with_disabled_mode(
) {
    let h = build_harness(
        api_key_auth_config(true, None),
        10,
        2,
        None,
        None,
        None,
        false,
    )
    .await;

    // 1. Wrap auth in CountingAuthPolicy to prove rate_limit_middleware + handler invoke authorize ONCE per request
    let counting_auth = Arc::new(CountingAuthPolicy {
        inner: Arc::clone(&h.state.auth),
        calls: AtomicUsize::new(0),
    });
    let mut counted_state = h.state.clone();
    counted_state.auth = counting_auth.clone();
    counted_state.rate_limiter = Arc::new(TokenBucketRateLimiter::from_config(&ServerConfig {
        rate_limit_rps: 10,
        rate_limit_burst: 2,
        trusted_proxies: vec!["10.0.0.0/8".into()],
        ..Default::default()
    }));
    let counted_router = build_router(counted_state.clone(), None);

    let create_res = counted_router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "sk-tenant-a")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "10")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_res.status(), StatusCode::CREATED);
    assert_eq!(counting_auth.calls.load(Ordering::SeqCst), 1);
    let up_id = read_json(create_res).await["upload_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Second request uses remaining burst token -> 200 OK, authorize called once more (total = 2)
    let list_ok = counted_router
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
    assert_eq!(list_ok.status(), StatusCode::OK);
    assert_eq!(counting_auth.calls.load(Ordering::SeqCst), 2);

    // 2. Third request is tus PATCH -> 429 with Tus-Resumable: 1.0.0 + Retry-After: 1 without buffering body
    let patch_429 = counted_router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/v1/uploads/{up_id}"))
                .header("x-api-key", "sk-tenant-a")
                .header("tus-resumable", "1.0.0")
                .header("upload-offset", "0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .body(Body::from("0123456789"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_429.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(patch_429.headers().get("tus-resumable").unwrap(), "1.0.0");
    assert_eq!(patch_429.headers().get(header::RETRY_AFTER).unwrap(), "1");
    assert_eq!(
        h.state
            .metadata
            .get_upload_session(&up_id)
            .await
            .unwrap()
            .received_bytes,
        0
    );

    // 3. Unauthenticated & failed-auth IP rate limiting + untrusted XFF spoofing resistance
    let untrusted_peer: SocketAddr = "203.0.113.50:1234".parse().unwrap();
    let mut calls_before_throttled = 0usize;
    for (idx, spoof_xff) in ["1.1.1.1", "2.2.2.2", "3.3.3.3"].into_iter().enumerate() {
        if idx == 2 {
            calls_before_throttled = counting_auth.calls.load(Ordering::SeqCst);
        }
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/v1/videos")
            .header("x-api-key", "wrong-key")
            .header("x-forwarded-for", spoof_xff)
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(untrusted_peer));
        let res = counted_router.clone().oneshot(req).await.unwrap();
        if idx < 2 {
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        } else {
            // Untrusted peer could NOT evade IP rate limit by rotating X-Forwarded-For,
            // AND exhausted IPs are blocked BEFORE invoking state.auth.authorize().
            assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(
                counting_auth.calls.load(Ordering::SeqCst),
                calls_before_throttled
            );
        }
    }

    // Trusted proxy honors distinct client IPs in X-Forwarded-For
    let trusted_peer: SocketAddr = "10.1.2.3:8080".parse().unwrap();
    for client_ip in ["198.51.100.1", "198.51.100.2", "198.51.100.3"] {
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/v1/videos")
            .header("x-forwarded-for", client_ip)
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(trusted_peer));
        let res = counted_router.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    }

    // 4. SSRF webhook_url rejection on POST /v1/videos
    let h_ssrf = build_harness(
        api_key_auth_config(true, None),
        0,
        60,
        None,
        None,
        None,
        false,
    )
    .await;
    for bad_hook in [
        "http://127.0.0.1:8080/hook",
        "http://169.254.169.254/latest/meta-data/",
        "http://10.0.0.1/hook",
        "http://localhost/hook",
        "http://[::1]/hook",
        "https://user:pass@example.com/hook",
    ] {
        let res = h_ssrf
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/videos")
                    .header("x-api-key", "sk-tenant-a")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(json!({ "webhook_url": bad_hook }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::BAD_REQUEST,
            "expected SSRF webhook_url '{bad_hook}' to return 400"
        );
    }

    // 5. Custom AuthPolicy injected with AuthMode::Disabled still enforces admin diagnostics & tenant isolation
    struct CustomWriterPolicy;
    #[async_trait]
    impl AuthPolicy for CustomWriterPolicy {
        async fn authorize(&self, _ctx: AuthContext) -> CoreResult<TenantScope> {
            Ok(TenantScope {
                tenant_id: Some("custom-t1".into()),
                subject: Some("u1".into()),
                roles: vec!["writer".into()],
            })
        }
    }
    let mut custom_state = h.state.clone();
    custom_state.config.auth.mode = AuthMode::Disabled;
    custom_state.auth = Arc::new(CustomWriterPolicy);
    let custom_router = build_router(custom_state, None);

    let diag_res = custom_router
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
    assert_eq!(diag_res.status(), StatusCode::FORBIDDEN);

    let custom_create = custom_router
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-tenant-id", "spoofed-tenant")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(custom_create.status(), StatusCode::CREATED);
    let custom_vid = read_json(custom_create).await["video_id"]
        .as_str()
        .unwrap()
        .to_string();
    let stored = h.state.metadata.get_video(&custom_vid).await.unwrap();
    assert_eq!(stored.tenant_id.as_deref(), Some("custom-t1"));
}
