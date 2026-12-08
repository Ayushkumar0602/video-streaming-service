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
    NoopEdgeUrlSigner, SecretCipher, StorageBackendKind, StorageResolver, WorkerCapabilities,
    WorkerJobManifest,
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

async fn setup_quota_routers(dir: &TempDir) -> (axum::Router, axum::Router, Arc<SqliteMetadataStore>) {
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
            tenant_id: Some("ops".into()),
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
        storage: primary,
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
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: AppState::build_playback_signer(&cfg.auth),
        metrics,
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };

    (
        build_router(state.clone(), None),
        build_admin_router(state, None),
        metadata,
    )
}

async fn read_json(resp: axum::response::Response) -> Value {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

async fn put_quota(admin_app: &axum::Router, tenant_id: &str, body: Value) -> axum::response::Response {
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

async fn post_video(
    app: &axum::Router,
    api_key: &str,
    size_bytes: u64,
    idem_key: Option<&str>,
) -> axum::response::Response {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/v1/videos")
        .header("X-API-Key", api_key)
        .header("Content-Type", "application/json");
    if let Some(key) = idem_key {
        builder = builder.header("Idempotency-Key", key);
    }
    app.clone()
        .oneshot(
            builder
                .body(Body::from(
                    json!({
                        "title": "quota test video",
                        "filename": "clip.mp4",
                        "size_bytes": size_bytes
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn tenant_quota_enforces_concurrent_uploads_storage_and_reclaims_on_delete() {
    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, _meta) = setup_quota_routers(&dir).await;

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
    let (public_app, admin_app, _meta) = setup_quota_routers(&dir).await;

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
    let (public_app, admin_app, _meta) = setup_quota_routers(&dir).await;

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
    let (public_app, admin_app, _meta) = setup_quota_routers(&dir).await;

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
    let (public_app, admin_app, _meta) = setup_quota_routers(&dir).await;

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
    let worker_secret = "quota-worker-control-secret-32chars!";
    let _restore = EnvRestore(std::env::var("STREAM_WORKER_CONTROL_TOKEN").ok());
    std::env::set_var("STREAM_WORKER_CONTROL_TOKEN", worker_secret);

    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, _meta) = setup_quota_routers(&dir).await;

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
