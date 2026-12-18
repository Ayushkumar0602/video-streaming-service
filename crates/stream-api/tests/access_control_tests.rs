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

#[tokio::test]
async fn rbac_fail_closed_blocks_empty_roles_upload_mutations_and_cross_tenant_operator_idor() {
    let dir = TempDir::new().unwrap();
    let (public_app, admin_app, metadata) = setup_access_control_routers(&dir).await;

    let bootstrap = "bootstrap-secret-token-for-tests-123";

    // Create global admin policy (`api_key` mode).
    let policy_res = admin_app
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
    assert_eq!(policy_res.status(), StatusCode::OK);

    // Seed keys directly via metadata store so we test even empty roles & tenant-scoped operator keys.
    let now = chrono::Utc::now();
    let seed_key = |id: &str, raw: &str, tenant_id: Option<&str>, roles: Vec<&str>| {
        use sha2::{Digest, Sha256};
        let hash_hex = hex::encode(Sha256::digest(raw.as_bytes()));
        stream_core::ApiKeyRecord {
            id: id.into(),
            name: id.into(),
            key_prefix: raw.chars().take(8).collect(),
            key_hash_hex: hash_hex,
            roles: roles.into_iter().map(str::to_string).collect(),
            tenant_id: tenant_id.map(str::to_string),
            created_by: Some("test".into()),
            created_at: now,
            expires_at: None,
            revoked_at: None,
            last_used_at: None,
        }
    };

    let empty_roles_key = "sk_test_empty_roles_key_0001";
    let viewer_a_key = "sk_test_viewer_a_key_0001";
    let uploader_a_key = "sk_test_uploader_a_key_0001";
    let scoped_ops_a_key = "sk_test_scoped_ops_a_0001";

    metadata
        .create_api_key(&seed_key(
            "k-empty",
            empty_roles_key,
            Some("tenant-a"),
            vec![],
        ))
        .await
        .unwrap();
    metadata
        .create_api_key(&seed_key(
            "k-viewer-a",
            viewer_a_key,
            Some("tenant-a"),
            vec!["viewer"],
        ))
        .await
        .unwrap();
    metadata
        .create_api_key(&seed_key(
            "k-uploader-a",
            uploader_a_key,
            Some("tenant-a"),
            vec!["uploader"],
        ))
        .await
        .unwrap();
    metadata
        .create_api_key(&seed_key(
            "k-ops-a",
            scoped_ops_a_key,
            Some("tenant-a"),
            vec!["operator"],
        ))
        .await
        .unwrap();

    // Reload dynamic auth keys via admin policy reload (GET/PUT or sync).
    let _ = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/auth/keys")
                .header("X-Admin-Token", bootstrap)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "name": "sync-trigger", "roles": ["viewer"], "tenant_id": "tenant-a" })
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    // SEC-01: Empty roles must fail closed on write routes (403 Forbidden).
    let empty_post = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/videos")
                .header("X-API-Key", empty_roles_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({"title": "no-roles", "filename": "a.mp4"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(empty_post.status(), StatusCode::FORBIDDEN);

    // Create an upload session as uploader-a.
    let create_up = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/videos")
                .header("X-API-Key", uploader_a_key)
                .header("Content-Type", "application/json")
                .header("Upload-Length", "16")
                .body(Body::from(
                    json!({"title": "valid", "filename": "clip.mp4"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_up.status(), StatusCode::CREATED);
    let upload_id = read_json(create_up).await["upload_id"]
        .as_str()
        .unwrap()
        .to_string();

    // SEC-03: Same-tenant viewer must receive 403 on PATCH, PUT, and complete.
    let viewer_patch = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("/v1/uploads/{upload_id}"))
                .header("X-API-Key", viewer_a_key)
                .header("Tus-Resumable", "1.0.0")
                .header("Upload-Offset", "0")
                .header("Content-Type", "application/offset+octet-stream")
                .body(Body::from(vec![1u8; 16]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(viewer_patch.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        viewer_patch
            .headers()
            .get("tus-resumable")
            .and_then(|v| v.to_str().ok()),
        Some("1.0.0")
    );

    let viewer_put = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!("/v1/uploads/{upload_id}"))
                .header("X-API-Key", viewer_a_key)
                .body(Body::from(vec![1u8; 16]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(viewer_put.status(), StatusCode::FORBIDDEN);

    let viewer_complete = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/uploads/{upload_id}/complete"))
                .header("X-API-Key", viewer_a_key)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(viewer_complete.status(), StatusCode::FORBIDDEN);

    // SEC-02: Tenant-scoped operator must NOT access cluster-wide /v1/admin/* endpoints.
    for path in ["/v1/admin/overview", "/v1/admin/jobs", "/v1/admin/quotas"] {
        let resp = admin_app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(path)
                    .header("X-API-Key", scoped_ops_a_key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "tenant-scoped operator must be blocked on {path}"
        );
    }

    // SEC-04: Tenant uploader must NOT set default on a global storage profile (tenant_id = None).
    metadata
        .upsert_storage_profile(
            &stream_core::StorageProfileRecord {
                id: "global-s3-test".into(),
                tenant_id: None,
                provider: "s3".into(),
                config_json: r#"{"bucket":"b","region":"us-east-1","endpoint":"https://s3.amazonaws.com","access_key_id":"AKIA"}"#.into(),
                encrypted_secrets_json: None,
                is_default_upload: false,
                enabled: true,
                version: 1,
                created_at: now,
                updated_at: now,
                last_verified_at: None,
            },
            None,
        )
        .await
        .unwrap();
    let non_admin_default = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/storage/profiles/global-s3-test/default")
                .header("X-API-Key", uploader_a_key)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        matches!(
            non_admin_default.status(),
            StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
        ),
        "non-admin tenant caller must not alter global storage profile default, got {}",
        non_admin_default.status()
    );

    // SEC-06: Huge ttl_days returns 400 Bad Request (no chrono overflow panic).
    let huge_ttl_res = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/auth/keys")
                .header("X-Admin-Token", bootstrap)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "name": "overflow-key",
                        "roles": ["viewer"],
                        "tenant_id": "tenant-a",
                        "ttl_days": u32::MAX
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(huge_ttl_res.status(), StatusCode::BAD_REQUEST);

    // Zero ttl_days is also rejected (never silently creates a never-expiring key).
    let zero_ttl_res = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/auth/keys")
                .header("X-Admin-Token", bootstrap)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({
                        "name": "zero-ttl-key",
                        "roles": ["viewer"],
                        "tenant_id": "tenant-a",
                        "ttl_days": 0
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(zero_ttl_res.status(), StatusCode::BAD_REQUEST);

    // Round-2 P0: A tenant-scoped caller holding the "admin" role MUST NOT bypass global admin isolation.
    let scoped_admin_a_key = "ak-scoped-admin-a";
    metadata
        .create_api_key(&seed_key(
            "k-scoped-admin-a",
            scoped_admin_a_key,
            Some("tenant-a"),
            vec!["admin"],
        ))
        .await
        .unwrap();
    let _ = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/auth/keys")
                .header("X-Admin-Token", bootstrap)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "name": "sync-trigger-2", "roles": ["viewer"], "tenant_id": "tenant-a" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    for path in [
        "/v1/admin/overview",
        "/v1/diagnostics/logs",
        "/v1/storage/status",
    ] {
        let res = admin_app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(path)
                    .header("X-API-Key", scoped_admin_a_key)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::FORBIDDEN,
            "tenant-scoped admin must be blocked from cluster route {path}"
        );
    }

    let mint_global = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/admin/auth/keys")
                .header("X-API-Key", scoped_admin_a_key)
                .header("Content-Type", "application/json")
                .body(Body::from(
                    json!({ "name": "escalate", "roles": ["admin"] }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mint_global.status(), StatusCode::FORBIDDEN);

    // Tenant-scoped admin listing videos with ?tenant_id=tenant-b sees zero tenant-b videos.
    let list_cross = public_app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/videos?tenant_id=tenant-b")
                .header("X-API-Key", scoped_admin_a_key)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_cross.status(), StatusCode::OK);
    assert_eq!(
        list_cross
            .headers()
            .get(axum::http::header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let list_json = read_json(list_cross).await;
    assert!(
        list_json["videos"]
            .as_array()
            .unwrap()
            .iter()
            .all(|v| v["tenant_id"] != "tenant-b"),
        "tenant-scoped admin must stay confined to own tenant: {list_json}"
    );
}
