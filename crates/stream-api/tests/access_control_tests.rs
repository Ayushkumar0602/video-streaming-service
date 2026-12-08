use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use stream_api::{
    build_admin_router, build_router, AppState, BoundedManifestCache, BoundedReadyStatusCache,
    HotReloadableAuthPolicy, IdempotencyLockPool, PrometheusMetricsRecorder, RuntimePolicyCache,
    TokenBucketRateLimiter,
};
use stream_core::{
    AppConfig, AuthMode, CancellationRegistry, DiagnosticsLogStore, InProcessControlBus,
    MediaCapabilities, MetadataStore, NoopDiagnosticsLogStore, NoopEdgeUrlSigner, SecretCipher,
    StorageBackendKind, StorageResolver,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{ClusterStorageResolver, LocalAesGcmCipher, OpenDalStorage};
use stream_worker::ComputeDispatchBridge;
use tempfile::TempDir;
use tower::ServiceExt;

async fn setup_access_control_routers(
    dir: &TempDir,
) -> (axum::Router, axum::Router, Arc<SqliteMetadataStore>) {
    let mut cfg = AppConfig::default();
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.transcoder.raw_staging_dir = dir.path().join("staging").to_string_lossy().into_owned();
    std::fs::create_dir_all(&cfg.transcoder.raw_staging_dir).unwrap();
    cfg.webhooks.allow_private_urls = true;
    cfg.security.public_expose_admin = false;
    cfg.security.protect_admin_routes = true;
    cfg.security.admin_bootstrap_token = Some("bootstrap-secret-token-for-tests-123".into());
    cfg.auth.mode = AuthMode::Disabled;

    let db_path = dir.path().join("acl.db");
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
        Arc::new(LocalAesGcmCipher::from_key_bytes("acl-key", [7u8; 32]));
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
    )
}

async fn read_json(resp: axum::response::Response) -> Value {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn dynamic_api_keys_and_rbac_hot_reload_without_restart() {
    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, _meta) = setup_access_control_routers(&dir).await;
    let bootstrap = "bootstrap-secret-token-for-tests-123";

    // 0. Admin routes must remain 404 on public router.
    let pub_admin = public_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/auth/whoami")
                .header("X-Admin-Token", bootstrap)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pub_admin.status(), StatusCode::NOT_FOUND);

    // 1. Bootstrap admin can inspect identity.
    let whoami_res = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/auth/whoami")
                .header("X-Admin-Token", bootstrap)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(whoami_res.status(), StatusCode::OK);
    let whoami_json = read_json(whoami_res).await;
    assert_eq!(whoami_json["is_bootstrap_admin"], true);
    assert_eq!(whoami_json["permissions"]["manage_security"], true);

    // 2. Create scoped uploader, viewer, and operator keys.
    let uploader_res = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/auth/keys")
                .header("X-Admin-Token", bootstrap)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "name": "ci-uploader",
                        "roles": ["uploader"],
                        "tenant_id": "tenant-a",
                        "ttl_days": 30
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(uploader_res.status(), StatusCode::OK);
    let uploader_json = read_json(uploader_res).await;
    let uploader_key = uploader_json["key"].as_str().unwrap().to_string();
    let uploader_id = uploader_json["api_key"]["id"].as_str().unwrap().to_string();
    assert!(uploader_key.starts_with("sk_live_"));

    let viewer_res = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/auth/keys")
                .header("X-Admin-Token", bootstrap)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "name": "ro-viewer",
                        "roles": ["viewer"],
                        "tenant_id": "tenant-a"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(viewer_res.status(), StatusCode::OK);
    let viewer_key = read_json(viewer_res).await["key"]
        .as_str()
        .unwrap()
        .to_string();

    let operator_res = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/auth/keys")
                .header("X-Admin-Token", bootstrap)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "name": "ops-oncall",
                        "roles": ["operator"]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(operator_res.status(), StatusCode::OK);
    let operator_key = read_json(operator_res).await["key"]
        .as_str()
        .unwrap()
        .to_string();

    // 3. Hot-reload auth mode -> api_key and disable public streams with encrypted signing secret.
    let update_res = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/v1/admin/auth/policy")
                .header("X-Admin-Token", bootstrap)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "mode": "api_key",
                        "allow_public_streams": false,
                        "playback_token_ttl_secs": 900,
                        "playback_signing_secret": "super_secret_playback_signing_key_at_least_32_bytes_long"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(update_res.status(), StatusCode::OK);
    let updated_policy = read_json(update_res).await;
    assert_eq!(updated_policy["mode"], "api_key");
    assert_eq!(updated_policy["allow_public_streams"], false);
    assert_eq!(updated_policy["has_playback_signing_secret"], true);
    assert_eq!(updated_policy["active_db_key_count"], 3);

    // 4. Unauthenticated public POST /v1/videos -> 401 Unauthorized.
    let unauth_post = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/videos")
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({"title": "no-auth", "filename": "a.mp4"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_post.status(), StatusCode::UNAUTHORIZED);

    // 5. Viewer key cannot upload (403 Forbidden), but CAN list tenant videos (200 OK).
    let viewer_post = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/videos")
                .header("X-API-Key", &viewer_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({"title": "ro", "filename": "a.mp4"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(viewer_post.status(), StatusCode::FORBIDDEN);

    let viewer_list = public_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos")
                .header("X-API-Key", &viewer_key)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(viewer_list.status(), StatusCode::OK);

    // 6. Uploader key CAN create a video (201 Created), but CANNOT view admin security keys (403).
    let uploader_post = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/videos")
                .header("X-API-Key", &uploader_key)
                .header("Content-Type", "application/json")
                .header("Upload-Length", "1024")
                .body(Body::from(
                    json!({"title": "ok", "filename": "clip.mp4"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(uploader_post.status(), StatusCode::CREATED);

    let uploader_admin_keys = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/auth/keys")
                .header("Authorization", format!("Bearer {uploader_key}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(uploader_admin_keys.status(), StatusCode::FORBIDDEN);

    // 7. Operator key CAN inspect overview (200 OK), but CANNOT manage API keys (403).
    let ops_overview = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/overview")
                .header("Authorization", format!("Bearer {operator_key}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ops_overview.status(), StatusCode::OK);

    let ops_keys = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/auth/keys")
                .header("Authorization", format!("Bearer {operator_key}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ops_keys.status(), StatusCode::FORBIDDEN);

    // 8. Revoking uploader key immediately invalidates it.
    let revoke_res = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/v1/admin/auth/keys/{uploader_id}"))
                .header("X-Admin-Token", bootstrap)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(revoke_res.status(), StatusCode::OK);

    let revoked_post = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/videos")
                .header("X-API-Key", &uploader_key)
                .header("Content-Type", "application/json")
                .header("Upload-Length", "1024")
                .body(Body::from(
                    json!({"title": "revoked", "filename": "clip.mp4"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(revoked_post.status(), StatusCode::UNAUTHORIZED);
}
