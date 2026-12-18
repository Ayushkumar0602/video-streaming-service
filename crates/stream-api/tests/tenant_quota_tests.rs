use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use futures_util::future::join_all;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use stream_api::{
    build_admin_router, build_router, AppState, BoundedManifestCache, BoundedReadyStatusCache,
    HotReloadableAuthPolicy, IdempotencyLockPool, PrometheusMetricsRecorder, RuntimePolicyCache,
    TokenBucketRateLimiter,
};
use stream_core::{
    ApiKeyEntry, AppConfig, AuthMode, CancellationRegistry, DiagnosticsLogStore,
    InProcessControlBus, MediaCapabilities, MetadataStore, NoopDiagnosticsLogStore,
    NoopEdgeUrlSigner, SecretCipher, StorageBackend, StorageBackendKind, StorageResolver,
    VideoStatus, WorkerCapabilities, WorkerJobManifest,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{ClusterStorageResolver, LocalAesGcmCipher, OpenDalStorage};
use stream_worker::ComputeDispatchBridge;
use tempfile::TempDir;
use tower::ServiceExt;

const BOOTSTRAP_TOKEN: &str = "bootstrap-quota-test-token-123456";
const KEY_TENANT_A: &str = "sk-quota-tenant-a";
const KEY_TENANT_B: &str = "sk-quota-tenant-b";
const KEY_TENANT_RACE: &str = "sk-quota-tenant-race";
const KEY_TENANT_IDEM: &str = "sk-quota-tenant-idem";
const KEY_TENANT_FALLBACK: &str = "sk-quota-tenant-fallback";
const KEY_TENANT_JOBS: &str = "sk-quota-tenant-jobs";
const KEY_OPERATOR: &str = "sk-quota-operator";

static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn setup_quota_routers(
    dir: &TempDir,
) -> (
    axum::Router,
    axum::Router,
    Arc<SqliteMetadataStore>,
    Arc<dyn StorageBackend>,
) {
    let mut cfg = AppConfig::default();
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.transcoder.raw_staging_dir = dir.path().join("staging").to_string_lossy().into_owned();
    std::fs::create_dir_all(&cfg.transcoder.raw_staging_dir).unwrap();
    cfg.webhooks.allow_private_urls = true;
    cfg.security.public_expose_admin = false;
    cfg.security.protect_admin_routes = true;
    cfg.security.admin_bootstrap_token = Some(BOOTSTRAP_TOKEN.into());
    cfg.auth.mode = AuthMode::ApiKey;
    cfg.auth.api_keys = vec![
        ApiKeyEntry {
            key: KEY_TENANT_A.into(),
            tenant_id: Some("tenant-a".into()),
            roles: vec!["uploader".into()],
        },
        ApiKeyEntry {
            key: KEY_TENANT_B.into(),
            tenant_id: Some("tenant-b".into()),
            roles: vec!["uploader".into()],
        },
        ApiKeyEntry {
            key: KEY_TENANT_RACE.into(),
            tenant_id: Some("tenant-race".into()),
            roles: vec!["uploader".into()],
        },
        ApiKeyEntry {
            key: KEY_TENANT_IDEM.into(),
            tenant_id: Some("tenant-idem".into()),
            roles: vec!["uploader".into()],
        },
        ApiKeyEntry {
            key: KEY_TENANT_FALLBACK.into(),
            tenant_id: Some("tenant-fallback".into()),
            roles: vec!["uploader".into()],
        },
        ApiKeyEntry {
            key: KEY_TENANT_JOBS.into(),
            tenant_id: Some("tenant-jobs".into()),
            roles: vec!["uploader".into()],
        },
        ApiKeyEntry {
            key: KEY_OPERATOR.into(),
            tenant_id: None,
            roles: vec!["operator".into()],
        },
    ];

    let db_path = dir.path().join("quotas.db");
    let metadata = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&format!(
            "sqlite://{}?mode=rwc",
            db_path.display()
        ))
        .await
        .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(metadata.pool().clone()));
    let primary: Arc<dyn stream_core::StorageBackend> =
        Arc::new(OpenDalStorage::from_config(&cfg.storage).await.unwrap());
    let cipher: Arc<dyn SecretCipher> =
        Arc::new(LocalAesGcmCipher::from_key_bytes("quota-key", [9u8; 32]));
    let control_bus = Arc::new(InProcessControlBus::default());
    let storage_resolver: Arc<dyn StorageResolver> = Arc::new(
        ClusterStorageResolver::new(
            StorageBackendKind::Local,
            Arc::clone(&primary),
            Arc::clone(&metadata) as Arc<dyn MetadataStore>,
            Arc::clone(&cipher),
            Some(control_bus.clone()),
            None,
            true,
            false,
        )
        .await
        .unwrap(),
    );

    let auth: Arc<dyn stream_core::AuthPolicy> = Arc::new(
        HotReloadableAuthPolicy::new(
            cfg.auth.clone(),
            Arc::clone(&metadata) as Arc<dyn MetadataStore>,
            cipher,
        )
        .await
        .unwrap(),
    );
    let diagnostics_logs: Arc<dyn DiagnosticsLogStore> = Arc::new(NoopDiagnosticsLogStore);
    let metrics: Arc<dyn stream_core::MetricsRecorder> = Arc::new(PrometheusMetricsRecorder::new());
    let dispatch_bridge = Arc::new(
        ComputeDispatchBridge::new(cfg.webhooks.allow_private_urls)
            .with_metrics(Arc::clone(&metrics)),
    );

    let state = AppState {
        config: cfg.clone(),
        storage: Arc::clone(&primary),
        storage_resolver,
        metadata: Arc::clone(&metadata) as Arc<dyn MetadataStore>,
        queue,
        auth,
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus,
        runtime_policy: RuntimePolicyCache::from_config(&cfg),
        dispatch_bridge,
        capabilities: MediaCapabilities::default(),
        diagnostics_logs,
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: AppState::build_playback_signer(&cfg.auth),
        metrics,
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };

    (
        build_router(state.clone(), None),
        build_admin_router(state, None),
        metadata,
        primary,
    )
}

async fn read_json(resp: axum::response::Response) -> Value {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

async fn put_quota(
    admin_app: &axum::Router,
    tenant_id: &str,
    body: Value,
) -> axum::response::Response {
    admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("/v1/admin/quotas/{tenant_id}"))
                .header("X-Admin-Token", BOOTSTRAP_TOKEN)
                .header("Content-Type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn post_video_custom(
    app: &axum::Router,
    api_key: &str,
    body: Value,
    extra_headers: &[(&str, &str)],
) -> axum::response::Response {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/v1/videos")
        .header("X-API-Key", api_key)
        .header("Content-Type", "application/json");
    for (k, v) in extra_headers {
        builder = builder.header(*k, *v);
    }
    app.clone()
        .oneshot(builder.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap()
}

async fn post_video(
    app: &axum::Router,
    api_key: &str,
    size_bytes: u64,
    idem_key: Option<&str>,
) -> axum::response::Response {
    let mut headers = Vec::new();
    if let Some(key) = idem_key {
        headers.push(("Idempotency-Key", key));
    }
    post_video_custom(
        app,
        api_key,
        json!({
            "title": "quota test video",
            "filename": "clip.mp4",
            "size_bytes": size_bytes
        }),
        &headers,
    )
    .await
}

#[tokio::test]
async fn tenant_quota_enforces_concurrent_uploads_storage_and_reclaims_on_delete() {
    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, _meta, _storage) = setup_quota_routers(&dir).await;

    let set_resp = put_quota(
        &admin_app,
        "tenant-a",
        json!({
            "max_storage_bytes": 10_000,
            "max_concurrent_uploads": 2,
            "max_active_jobs": 2,
            "max_video_duration_secs": 300,
            "max_source_pixels": 2_073_600
        }),
    )
    .await;
    assert_eq!(set_resp.status(), StatusCode::OK);
    let set_json = read_json(set_resp).await;
    assert_eq!(set_json["tenant_id"], "tenant-a");
    assert_eq!(set_json["max_storage_bytes"], 10_000);
    assert_eq!(set_json["max_concurrent_uploads"], 2);

    // First upload (6_000 bytes) -> 201
    let r1 = post_video(&public_app, KEY_TENANT_A, 6_000, None).await;
    assert_eq!(r1.status(), StatusCode::CREATED);
    let v1 = read_json(r1).await;
    let video_1_id = v1["video_id"].as_str().unwrap().to_string();

    // Second upload (6_000 bytes) -> exceeds 10_000 max_storage_bytes -> 429 quota_exceeded
    let r2_big = post_video(&public_app, KEY_TENANT_A, 6_000, None).await;
    assert_eq!(r2_big.status(), StatusCode::TOO_MANY_REQUESTS);
    let r2_big_json = read_json(r2_big).await;
    assert_eq!(r2_big_json["error"], "quota_exceeded");

    // Second upload (3_000 bytes) -> fits within 10_000 and max_concurrent_uploads=2 -> 201
    let r2_ok = post_video(&public_app, KEY_TENANT_A, 3_000, None).await;
    assert_eq!(r2_ok.status(), StatusCode::CREATED);

    // Third upload (500 bytes) -> exceeds max_concurrent_uploads=2 -> 429 quota_exceeded
    let r3 = post_video(&public_app, KEY_TENANT_A, 500, None).await;
    assert_eq!(r3.status(), StatusCode::TOO_MANY_REQUESTS);
    let r3_json = read_json(r3).await;
    assert_eq!(r3_json["error"], "quota_exceeded");

    // Tenant B is unaffected
    let rb = post_video(&public_app, KEY_TENANT_B, 50_000, None).await;
    assert_eq!(rb.status(), StatusCode::CREATED);

    // Delete first video -> reclaims storage + active upload slot
    let del_resp = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/videos/{video_1_id}"))
                .header("X-API-Key", KEY_TENANT_A)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::NO_CONTENT);

    // Usage view reflects reclaimed quota
    let get_resp = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/quotas/tenant-a")
                .header("X-Admin-Token", BOOTSTRAP_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    let get_json = read_json(get_resp).await;
    assert_eq!(get_json["usage"]["used_storage_bytes"], 3_000);
    assert_eq!(get_json["usage"]["active_uploads"], 1);

    // New upload for tenant-a succeeds again
    let r4 = post_video(&public_app, KEY_TENANT_A, 6_000, None).await;
    assert_eq!(r4.status(), StatusCode::CREATED);
}

#[tokio::test]
async fn tenant_quota_concurrent_burst_admission_is_race_safe() {
    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, _meta, _storage) = setup_quota_routers(&dir).await;

    let set_resp = put_quota(
        &admin_app,
        "tenant-race",
        json!({
            "max_storage_bytes": 100_000,
            "max_concurrent_uploads": 3
        }),
    )
    .await;
    assert_eq!(set_resp.status(), StatusCode::OK);

    let futs = (0..10).map(|_| post_video(&public_app, KEY_TENANT_RACE, 1_000, None));
    let responses = join_all(futs).await;

    let created = responses
        .iter()
        .filter(|r| r.status() == StatusCode::CREATED)
        .count();
    let rejected = responses
        .iter()
        .filter(|r| r.status() == StatusCode::TOO_MANY_REQUESTS)
        .count();

    assert_eq!(created, 3, "expected exact 3 admissions under limit=3");
    assert_eq!(rejected, 7, "expected exact 7 rejections under limit=3");

    let get_resp = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/quotas/tenant-race")
                .header("X-Admin-Token", BOOTSTRAP_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    let get_json = read_json(get_resp).await;
    assert_eq!(get_json["usage"]["active_uploads"], 3);
    assert_eq!(get_json["usage"]["used_storage_bytes"], 3_000);
}

#[tokio::test]
async fn tenant_quota_idempotency_replay_does_not_double_count_or_fail() {
    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, _meta, _storage) = setup_quota_routers(&dir).await;

    let set_resp = put_quota(
        &admin_app,
        "tenant-idem",
        json!({
            "max_storage_bytes": 5_000,
            "max_concurrent_uploads": 1
        }),
    )
    .await;
    assert_eq!(set_resp.status(), StatusCode::OK);

    // Concurrent burst with identical Idempotency-Key -> all return 201 with same video_id
    let futs = (0..5).map(|_| post_video(&public_app, KEY_TENANT_IDEM, 4_000, Some("idem-key-1")));
    let responses = join_all(futs).await;
    let mut video_ids = std::collections::HashSet::new();
    for resp in responses {
        assert_eq!(resp.status(), StatusCode::CREATED);
        let j = read_json(resp).await;
        video_ids.insert(j["video_id"].as_str().unwrap().to_string());
    }
    assert_eq!(video_ids.len(), 1);

    // Sequential replay still succeeds even at full quota
    let replay = post_video(&public_app, KEY_TENANT_IDEM, 4_000, Some("idem-key-1")).await;
    assert_eq!(replay.status(), StatusCode::CREATED);
    let replay_json = read_json(replay).await;
    assert!(video_ids.contains(replay_json["video_id"].as_str().unwrap()));

    // Different Idempotency-Key is rejected with 429 quota_exceeded
    let second = post_video(&public_app, KEY_TENANT_IDEM, 1_000, Some("idem-key-2")).await;
    assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
    let second_json = read_json(second).await;
    assert_eq!(second_json["error"], "quota_exceeded");
}

#[tokio::test]
async fn tenant_quota_global_default_wildcard_fallback_and_admin_rbac() {
    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, _meta, _storage) = setup_quota_routers(&dir).await;

    // Non-admin uploader/operator cannot PUT or DELETE quotas
    let uploader_put = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/v1/admin/quotas/tenant-fallback")
                .header("X-API-Key", KEY_TENANT_FALLBACK)
                .header("Content-Type", "application/json")
                .body(Body::from(json!({"max_concurrent_uploads": 5}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(uploader_put.status(), StatusCode::FORBIDDEN);

    let operator_put = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/v1/admin/quotas/tenant-fallback")
                .header("X-API-Key", KEY_OPERATOR)
                .header("Content-Type", "application/json")
                .body(Body::from(json!({"max_concurrent_uploads": 5}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(operator_put.status(), StatusCode::FORBIDDEN);

    // Operator CAN read quotas
    let operator_get = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/quotas")
                .header("X-API-Key", KEY_OPERATOR)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(operator_get.status(), StatusCode::OK);

    // Negative ceiling rejected with 400
    let neg_put = put_quota(
        &admin_app,
        "tenant-fallback",
        json!({ "max_storage_bytes": -1 }),
    )
    .await;
    assert_eq!(neg_put.status(), StatusCode::BAD_REQUEST);

    // Set wildcard global default "*" -> max_concurrent_uploads = 1
    let wildcard_put = put_quota(&admin_app, "*", json!({ "max_concurrent_uploads": 1 })).await;
    assert_eq!(wildcard_put.status(), StatusCode::OK);

    // tenant-fallback inherits "*" limit = 1
    let r1 = post_video(&public_app, KEY_TENANT_FALLBACK, 500, None).await;
    assert_eq!(r1.status(), StatusCode::CREATED);
    let r2 = post_video(&public_app, KEY_TENANT_FALLBACK, 500, None).await;
    assert_eq!(r2.status(), StatusCode::TOO_MANY_REQUESTS);

    // Override tenant-fallback -> 2
    let override_put = put_quota(
        &admin_app,
        "tenant-fallback",
        json!({ "max_concurrent_uploads": 2 }),
    )
    .await;
    assert_eq!(override_put.status(), StatusCode::OK);
    let r2_ok = post_video(&public_app, KEY_TENANT_FALLBACK, 500, None).await;
    assert_eq!(r2_ok.status(), StatusCode::CREATED);

    // Delete override -> reverts to "*"
    let del_quota = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/admin/quotas/tenant-fallback")
                .header("X-Admin-Token", BOOTSTRAP_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_quota.status(), StatusCode::NO_CONTENT);

    let r3 = post_video(&public_app, KEY_TENANT_FALLBACK, 500, None).await;
    assert_eq!(r3.status(), StatusCode::TOO_MANY_REQUESTS);

    let del_missing = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/admin/quotas/tenant-fallback")
                .header("X-Admin-Token", BOOTSTRAP_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_missing.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn tenant_quota_max_active_jobs_admission_control() {
    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, _meta, _storage) = setup_quota_routers(&dir).await;

    let set_resp = put_quota(
        &admin_app,
        "tenant-jobs",
        json!({
            "max_concurrent_uploads": 5,
            "max_active_jobs": 1
        }),
    )
    .await;
    assert_eq!(set_resp.status(), StatusCode::OK);

    // Create + upload 1 small file via PUT /v1/uploads/{upload_id}
    let c1 = post_video(&public_app, KEY_TENANT_JOBS, 4, None).await;
    assert_eq!(c1.status(), StatusCode::CREATED);
    let c1_json = read_json(c1).await;
    let upload_url = c1_json["upload_url"].as_str().unwrap();

    let put_resp = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(upload_url)
                .header("X-API-Key", KEY_TENANT_JOBS)
                .body(Body::from(vec![1u8, 2, 3, 4]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);

    // Now tenant-jobs has 1 active job -> next admission rejected with 429
    let c2 = post_video(&public_app, KEY_TENANT_JOBS, 4, None).await;
    assert_eq!(c2.status(), StatusCode::TOO_MANY_REQUESTS);
    let c2_json = read_json(c2).await;
    assert_eq!(c2_json["error"], "quota_exceeded");
}

#[tokio::test]
async fn worker_claim_manifest_includes_effective_tenant_duration_and_pixel_quotas() {
    struct EnvRestore(Option<String>);
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            match &self.0 {
                Some(prev) => std::env::set_var("STREAM_WORKER_CONTROL_TOKEN", prev),
                None => std::env::remove_var("STREAM_WORKER_CONTROL_TOKEN"),
            }
        }
    }
    let _env_guard = ENV_LOCK.lock().await;
    let worker_secret = "quota-worker-control-secret-32chars!";
    let _restore = EnvRestore(std::env::var("STREAM_WORKER_CONTROL_TOKEN").ok());
    std::env::set_var("STREAM_WORKER_CONTROL_TOKEN", worker_secret);

    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, _meta, _storage) = setup_quota_routers(&dir).await;

    let set_resp = put_quota(
        &admin_app,
        "tenant-a",
        json!({
            "max_video_duration_secs": 180,
            "max_source_pixels": 921_600
        }),
    )
    .await;
    assert_eq!(set_resp.status(), StatusCode::OK);

    let created = post_video(&public_app, KEY_TENANT_A, 4, None).await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let created_json = read_json(created).await;
    let upload_url = created_json["upload_url"].as_str().unwrap();

    let put_resp = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(upload_url)
                .header("X-API-Key", KEY_TENANT_A)
                .body(Body::from(vec![1u8, 2, 3, 4]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);

    let claim_resp = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header("Authorization", format!("Bearer {worker_secret}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "w-quota-1".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim_resp.status(), StatusCode::OK);
    let claim_bytes = claim_resp.into_body().collect().await.unwrap().to_bytes();
    let manifest: WorkerJobManifest = serde_json::from_slice(&claim_bytes).unwrap();
    assert_eq!(manifest.max_video_duration_secs, Some(180));
    assert_eq!(manifest.max_source_pixels, Some(921_600));
}

#[tokio::test]
async fn tenant_quota_max_active_jobs_enforced_at_finalize_and_retryable() {
    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, meta, storage) = setup_quota_routers(&dir).await;

    let set_resp = put_quota(
        &admin_app,
        "tenant-jobs",
        json!({
            "max_concurrent_uploads": 5,
            "max_active_jobs": 1,
            "max_storage_bytes": 100_000
        }),
    )
    .await;
    assert_eq!(set_resp.status(), StatusCode::OK);

    // Open 3 upload sessions while active_jobs == 0 (all 3 fit within max_concurrent_uploads=5)
    let mut uploads = Vec::new();
    for _ in 0..3 {
        let c = post_video(&public_app, KEY_TENANT_JOBS, 4, None).await;
        assert_eq!(c.status(), StatusCode::CREATED);
        let j = read_json(c).await;
        uploads.push((
            j["video_id"].as_str().unwrap().to_string(),
            j["upload_id"].as_str().unwrap().to_string(),
            j["upload_url"].as_str().unwrap().to_string(),
        ));
    }

    // Complete upload #1 -> 200 OK (active_jobs == 1)
    let put1 = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&uploads[0].2)
                .header("X-API-Key", KEY_TENANT_JOBS)
                .body(Body::from(vec![1u8, 2, 3, 4]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put1.status(), StatusCode::OK);

    // Upload #2 hits max_active_jobs=1 at finalization -> 429 quota_exceeded,
    // keeps video_2 Uploading, upload_2 incomplete, and source object preserved!
    let put2 = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&uploads[1].2)
                .header("X-API-Key", KEY_TENANT_JOBS)
                .body(Body::from(vec![5u8, 6, 7, 8]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put2.status(), StatusCode::TOO_MANY_REQUESTS);
    let put2_json = read_json(put2).await;
    assert_eq!(put2_json["error"], "quota_exceeded");

    let v2 = meta.get_video(&uploads[1].0).await.unwrap();
    assert_eq!(v2.status, VideoStatus::Uploading);
    let u2 = meta.get_upload_session(&uploads[1].1).await.unwrap();
    assert!(!u2.completed);
    assert!(storage.stat(&u2.target_key).await.is_ok());

    // Delete upload #1's video so active_jobs drops to 0, then race upload #2 retry (/complete) vs upload #3 (PUT)
    let del1 = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/videos/{}", uploads[0].0))
                .header("X-API-Key", KEY_TENANT_JOBS)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del1.status(), StatusCode::NO_CONTENT);

    let complete2_fut = public_app.clone().oneshot(
        Request::builder()
            .method(Method::POST)
            .uri(format!("/v1/uploads/{}/complete", uploads[1].1))
            .header("X-API-Key", KEY_TENANT_JOBS)
            .body(Body::empty())
            .unwrap(),
    );
    let put3_fut = public_app.clone().oneshot(
        Request::builder()
            .method(Method::PUT)
            .uri(&uploads[2].2)
            .header("X-API-Key", KEY_TENANT_JOBS)
            .body(Body::from(vec![9u8, 10, 11, 12]))
            .unwrap(),
    );
    let (res2, res3) = tokio::join!(complete2_fut, put3_fut);
    let statuses = [res2.unwrap().status(), res3.unwrap().status()];
    assert_eq!(
        statuses.iter().filter(|&&s| s == StatusCode::OK).count(),
        1,
        "expected exact 1 enqueue under max_active_jobs=1, got {statuses:?}"
    );
    assert_eq!(
        statuses
            .iter()
            .filter(|&&s| s == StatusCode::TOO_MANY_REQUESTS)
            .count(),
        1,
        "expected exact 1 429 quota_exceeded under max_active_jobs=1, got {statuses:?}"
    );
}

#[tokio::test]
async fn tenant_quota_unsized_put_upload_enforces_max_storage_bytes_and_cleans_up() {
    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, meta, storage) = setup_quota_routers(&dir).await;

    let set_resp = put_quota(
        &admin_app,
        "tenant-a",
        json!({
            "max_storage_bytes": 100,
            "max_concurrent_uploads": 5
        }),
    )
    .await;
    assert_eq!(set_resp.status(), StatusCode::OK);

    // Unsized POST /v1/videos (omits size_bytes -> total_bytes == 0)
    let created = post_video_custom(
        &public_app,
        KEY_TENANT_A,
        json!({ "filename": "unsized.mp4" }),
        &[],
    )
    .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let cj = read_json(created).await;
    let upload_id = cj["upload_id"].as_str().unwrap().to_string();
    let upload_url = cj["upload_url"].as_str().unwrap().to_string();

    // PUT 200 bytes > max_storage_bytes (100) -> 429 quota_exceeded + target_key deleted
    let put_big = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&upload_url)
                .header("X-API-Key", KEY_TENANT_A)
                .body(Body::from(vec![7u8; 200]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_big.status(), StatusCode::TOO_MANY_REQUESTS);
    let err_json = read_json(put_big).await;
    assert_eq!(err_json["error"], "quota_exceeded");

    let sess = meta.get_upload_session(&upload_id).await.unwrap();
    assert_eq!(sess.received_bytes, 0);
    assert!(!sess.completed);
    assert!(
        storage.stat(&sess.target_key).await.is_err(),
        "oversized object must be deleted so it is not orphaned"
    );
    assert_eq!(
        meta.get_tenant_usage("tenant-a")
            .await
            .unwrap()
            .used_storage_bytes,
        0
    );

    // Retrying PUT with 50 bytes <= 100 succeeds
    let put_ok = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&upload_url)
                .header("X-API-Key", KEY_TENANT_A)
                .body(Body::from(vec![7u8; 50]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_ok.status(), StatusCode::OK);
}

#[tokio::test]
async fn create_video_rejects_wildcard_tenant_id_and_admin_rejects_u32_above_i32_max() {
    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, _meta, _storage) = setup_quota_routers(&dir).await;

    let key_resp = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/auth/keys")
                .header("X-Admin-Token", BOOTSTRAP_TOKEN)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "name": "admin-key",
                        "roles": ["admin"]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(key_resp.status(), StatusCode::OK);
    let admin_plain_key = read_json(key_resp).await["key"]
        .as_str()
        .unwrap()
        .to_string();

    for bad_hint in ["*", " * "] {
        let resp = post_video_custom(
            &public_app,
            &admin_plain_key,
            json!({ "filename": "wild.mp4", "size_bytes": 100 }),
            &[("X-Tenant-Id", bad_hint)],
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let j = read_json(resp).await;
        assert_eq!(j["error"], "validation");
    }

    // max_concurrent_uploads > i32::MAX rejected cleanly
    let overflow_put = put_quota(
        &admin_app,
        "tenant-a",
        json!({ "max_concurrent_uploads": 3_000_000_000i64 }),
    )
    .await;
    assert_eq!(overflow_put.status(), StatusCode::BAD_REQUEST);
    let overflow_json = read_json(overflow_put).await;
    assert_eq!(overflow_json["error"], "validation");
}

#[tokio::test]
async fn worker_non_retryable_quota_failure_marks_job_dead_without_reclaim() {
    struct EnvRestore(Option<String>);
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            match &self.0 {
                Some(prev) => std::env::set_var("STREAM_WORKER_CONTROL_TOKEN", prev),
                None => std::env::remove_var("STREAM_WORKER_CONTROL_TOKEN"),
            }
        }
    }
    let _env_guard = ENV_LOCK.lock().await;
    let worker_secret = "quota-worker-dead-secret-32chars!!";
    let _restore = EnvRestore(std::env::var("STREAM_WORKER_CONTROL_TOKEN").ok());
    std::env::set_var("STREAM_WORKER_CONTROL_TOKEN", worker_secret);

    let dir = TempDir::new().unwrap();
    let (public_app, _admin_app, meta, _storage) = setup_quota_routers(&dir).await;

    let created = post_video(&public_app, KEY_TENANT_A, 4, None).await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let upload_url = read_json(created).await["upload_url"]
        .as_str()
        .unwrap()
        .to_string();
    let put_resp = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&upload_url)
                .header("X-API-Key", KEY_TENANT_A)
                .body(Body::from(vec![1u8, 2, 3, 4]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);

    let claim1 = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header("Authorization", format!("Bearer {worker_secret}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "w-dead-1".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim1.status(), StatusCode::OK);
    let manifest: WorkerJobManifest =
        serde_json::from_slice(&claim1.into_body().collect().await.unwrap().to_bytes()).unwrap();

    // Fail non-retryably (e.g. post-probe QuotaExceeded)
    let fail_resp = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "/v1/internal/workers/jobs/{}/fail",
                    manifest.job_id
                ))
                .header("Authorization", format!("Bearer {}", manifest.lease_token))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "worker_id": "w-dead-1",
                        "attempt": manifest.attempt,
                        "lease_token": manifest.lease_token,
                        "error_message": "quota exceeded: max_video_duration_secs",
                        "retryable": false,
                        "retry_after_secs": 0
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail_resp.status(), StatusCode::OK);

    let job_status: String = sqlx::query_scalar("SELECT status FROM jobs WHERE id = ?1")
        .bind(&manifest.job_id)
        .fetch_one(meta.pool())
        .await
        .unwrap();
    assert_eq!(job_status, "dead");

    let video = meta.get_video(&manifest.video_id).await.unwrap();
    assert_eq!(video.status, VideoStatus::Failed);

    // Subsequent claim must return 204 No Content (never re-claimed)
    let claim2 = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/internal/workers/jobs/claim")
                .header("Authorization", format!("Bearer {worker_secret}"))
                .header("Content-Type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&WorkerCapabilities {
                        worker_id: "w-dead-2".into(),
                        ..Default::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(claim2.status(), StatusCode::NO_CONTENT);
}
