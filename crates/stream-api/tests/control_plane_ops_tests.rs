use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use stream_api::{
    build_auth_policy, build_router, AppState, BoundedManifestCache, BoundedReadyStatusCache,
    IdempotencyLockPool, PrometheusMetricsRecorder, TokenBucketRateLimiter,
};
use stream_core::{
    AdminOverviewSnapshot, ApiKeyEntry, AppConfig, AuthMode, ClusterEvent, InProcessControlBus,
    MetadataStore, NoopDiagnosticsLogStore, NoopEdgeUrlSigner, SecretCipher, StorageBackendKind,
    StorageProfileRecord, StorageResolver, UploadSession, VideoAsset, VideoStatus,
};
use stream_media::MediaCapabilities;
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{ClusterStorageResolver, LocalAesGcmCipher, OpenDalStorage};
use stream_worker::CancellationRegistry;
use tempfile::TempDir;
use tower::ServiceExt;

async fn setup_ops_state(
    dir: &TempDir,
    mut cfg: AppConfig,
) -> (AppState, Arc<SqliteMetadataStore>, axum::Router) {
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.transcoder.raw_staging_dir = dir.path().join("staging").to_string_lossy().into_owned();
    std::fs::create_dir_all(&cfg.transcoder.raw_staging_dir).unwrap();
    cfg.webhooks.allow_private_urls = true;
    cfg.security.allow_unauthenticated_admin = false;

    let db_path = dir.path().join("ops.db");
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
    let cipher = Arc::new(LocalAesGcmCipher::from_key_bytes("ops-key", [9u8; 32]));
    let control_bus = Arc::new(InProcessControlBus::default());
    let storage_resolver: Arc<dyn StorageResolver> = Arc::new(
        ClusterStorageResolver::new(
            StorageBackendKind::Local,
            Arc::clone(&primary),
            Arc::clone(&metadata) as Arc<dyn MetadataStore>,
            cipher,
            Some(control_bus.clone()),
            None,
            true,
            false,
        )
        .await
        .unwrap(),
    );
    let auth = build_auth_policy(&cfg.auth).unwrap();
    let state = AppState {
        config: cfg.clone(),
        storage: primary,
        storage_resolver,
        metadata: Arc::clone(&metadata) as Arc<dyn MetadataStore>,
        queue,
        auth,
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus,
        runtime_policy: stream_api::RuntimePolicyCache::from_config(&cfg),
        capabilities: MediaCapabilities::default(),
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: AppState::build_playback_signer(&cfg.auth),
        metrics: Arc::new(PrometheusMetricsRecorder::new()),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let router = build_router(state.clone(), None);
    (state, metadata, router)
}

#[tokio::test]
async fn admin_overview_and_job_control_fail_closed_for_unauthenticated_and_non_admin() {
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.auth.mode = AuthMode::ApiKey;
    cfg.auth.api_keys = vec![
        ApiKeyEntry {
            key: "tenant_writer_key_123456".into(),
            tenant_id: Some("tenant-a".into()),
            roles: vec!["writer".into()],
        },
        ApiKeyEntry {
            key: "super_admin_key_123456".into(),
            tenant_id: None,
            roles: vec!["admin".into()],
        },
    ];

    let (_state, _meta, app) = setup_ops_state(&dir, cfg).await;

    // 1. Unauthenticated caller -> 401 Unauthorized.
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/overview")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Non-admin tenant token -> 403 Forbidden across overview, jobs, retry, cancel.
    for (method, uri) in [
        (Method::GET, "/v1/admin/overview"),
        (Method::GET, "/v1/admin/jobs"),
        (Method::POST, "/v1/admin/jobs/job-1/retry"),
        (Method::POST, "/v1/admin/jobs/job-1/cancel"),
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header("x-api-key", "tenant_writer_key_123456")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "expected 403 for {uri}"
        );
    }

    // 3. Admin token succeeds on overview.
    let ok_resp = app
        .oneshot(
            Request::builder()
                .uri("/v1/admin/overview")
                .header("x-api-key", "super_admin_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn admin_overview_reports_telemetry_cost_hints_staging_pressure_and_job_controls() {
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.security.protect_admin_routes = true;
    cfg.security.admin_bootstrap_token = Some("ops-bootstrap-secret-123".into());
    cfg.storage.redirect_segments_to_public_url = false;
    // Force staging pressure active deterministically (u64::MAX > available disk).
    cfg.transcoder.min_free_staging_bytes = u64::MAX;

    let (state, metadata, app) = setup_ops_state(&dir, cfg).await;
    let now = Utc::now();

    // Seed an active non-local storage profile with delete_raw_after_ready = false (encrypted via cipher).
    let cipher = LocalAesGcmCipher::from_key_bytes("ops-key", [9u8; 32]);
    let sealed = cipher
        .encrypt("storage_profile:r2_prod", b"TEST_R2_SECRET_KEY_VALUE")
        .await
        .unwrap();
    let profile = StorageProfileRecord {
        id: "r2_prod".into(),
        tenant_id: None,
        provider: "r2".into(),
        config_json: json!({
            "endpoint": "https://acct.r2.cloudflarestorage.com",
            "bucket": "prod-vod",
            "region": "auto",
            "delete_raw_after_ready": false,
            "access_key_id": "AKIA_MASKED_TEST"
        })
        .to_string(),
        encrypted_secrets_json: Some(serde_json::to_string(&sealed).unwrap()),
        is_default_upload: true,
        enabled: true,
        version: 1,
        last_verified_at: None,
        created_at: now,
        updated_at: now,
    };
    metadata
        .upsert_storage_profile(&profile, None)
        .await
        .unwrap();
    state.storage_resolver.sync_from_store().await.unwrap();

    // Missing bootstrap token -> 401; wrong bootstrap token -> 403.
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/overview")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    let wrong = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/overview")
                .header("x-admin-token", "wrong-bootstrap-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::FORBIDDEN);

    // Seed an expired uncleaned upload, a running job, a failed job, and a queued job.
    let mut v_exp = VideoAsset::new_vod("vid_exp", None, Some("exp.mp4".into()), None);
    v_exp.created_at = now - chrono::Duration::hours(25);
    v_exp.updated_at = now - chrono::Duration::hours(25);
    metadata
        .create_video(
            &v_exp,
            &UploadSession {
                id: "up_exp".into(),
                video_id: "vid_exp".into(),
                target_key: "videos/vid_exp/raw.mp4".into(),
                storage_upload_id: None,
                total_bytes: 500,
                received_bytes: 100,
                completed: false,
                created_at: now - chrono::Duration::hours(25),
                updated_at: now - chrono::Duration::hours(25),
            },
        )
        .await
        .unwrap();

    for (vid, uid, status) in [
        ("vid_run", "up_run", VideoStatus::Processing),
        ("vid_fail", "up_fail", VideoStatus::Failed),
        ("vid_queue", "up_queue", VideoStatus::Queued),
    ] {
        let asset = VideoAsset::new_vod(vid, None, Some("v.mp4".into()), None);
        metadata
            .create_video(
                &asset,
                &UploadSession {
                    id: uid.into(),
                    video_id: vid.into(),
                    target_key: format!("videos/{vid}/raw.mp4"),
                    storage_upload_id: None,
                    total_bytes: 100,
                    received_bytes: 100,
                    completed: true,
                    created_at: now,
                    updated_at: now,
                },
            )
            .await
            .unwrap();
        metadata
            .transition_video_status(vid, VideoStatus::Queued, None, None)
            .await
            .unwrap();
        if status != VideoStatus::Queued {
            metadata
                .transition_video_status(vid, status, None, None)
                .await
                .unwrap();
        }
    }

    let ts_old =
        (now - chrono::Duration::seconds(90)).to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let ts_now = now.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let ts_lease =
        (now + chrono::Duration::seconds(120)).to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);

    sqlx::query(
        "INSERT INTO jobs (id, video_id, source_key, status, attempts, max_attempts, claimed_by, lease_expires_at, next_run_at, last_error, created_at, updated_at)
         VALUES
         ('job_run', 'vid_run', 'videos/vid_run/raw.mp4', 'leased', 1, 3, 'w-1', ?1, ?2, NULL, ?2, ?2),
         ('job_fail', 'vid_fail', 'videos/vid_fail/raw.mp4', 'dead', 3, 3, NULL, NULL, ?2, 'transcode error', ?2, ?2),
         ('job_queue', 'vid_queue', 'videos/vid_queue/raw.mp4', 'pending', 0, 3, NULL, NULL, ?3, NULL, ?3, ?3)",
    )
    .bind(&ts_lease)
    .bind(&ts_now)
    .bind(&ts_old)
    .execute(metadata.pool())
    .await
    .unwrap();

    // 1. GET /v1/admin/overview
    let ov_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/overview")
                .header("x-admin-token", "ops-bootstrap-secret-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ov_resp.status(), StatusCode::OK);
    let ov_bytes = ov_resp.into_body().collect().await.unwrap().to_bytes();
    let ov_text = String::from_utf8(ov_bytes.to_vec()).unwrap();
    assert!(!ov_text.contains("ops-bootstrap-secret-123"));
    assert!(!ov_text.contains("TEST_R2_SECRET_KEY_VALUE"));
    let overview: AdminOverviewSnapshot = serde_json::from_str(&ov_text).unwrap();

    assert_eq!(overview.database_backend, "sqlite");
    assert_eq!(overview.active_default_storage, "r2_prod");
    assert_eq!(overview.queue.queued, 1);
    assert_eq!(overview.queue.running, 1);
    assert_eq!(overview.queue.failed, 1);
    assert_eq!(overview.queue.active_leases, 1);
    assert!(overview.queue.oldest_queued_age_secs.unwrap_or(0) >= 90);
    assert_eq!(overview.uploads.expired_uncleaned, 1);
    assert!(overview.staging_pressure_active);

    let hint_codes: Vec<&str> = overview
        .cost_hints
        .iter()
        .map(|h| h.code.as_str())
        .collect();
    assert!(hint_codes.contains(&"raw_source_retained"));
    assert!(hint_codes.contains(&"segment_proxy_egress"));
    assert!(hint_codes.contains(&"expired_upload_backlog"));
    assert!(hint_codes.contains(&"staging_disk_pressure"));

    // 2. Retry actively running job -> 409 Conflict
    let conflict_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/jobs/job_run/retry")
                .header("x-admin-token", "ops-bootstrap-secret-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(conflict_resp.status(), StatusCode::CONFLICT);

    // 3. Retry failed job -> 200 OK + audit event
    let retry_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/jobs/job_fail/retry")
                .header("x-admin-token", "ops-bootstrap-secret-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retry_resp.status(), StatusCode::OK);
    let retried_json: Value =
        serde_json::from_slice(&retry_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(retried_json["status"], "queued");
    assert_eq!(retried_json["attempt"], 0);
    assert_eq!(retried_json["stage_detail"], "queued_for_retry");

    // 4. Cancel queued job -> 200 OK + ClusterEvent::VideoCancelled + audit event
    let mut bus_rx = state.control_bus.subscribe();
    let cancel_token = state.cancellations.register("vid_queue");
    let cancel_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/jobs/job_queue/cancel")
                .header("x-admin-token", "ops-bootstrap-secret-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cancel_resp.status(), StatusCode::OK);
    let cancel_json: Value =
        serde_json::from_slice(&cancel_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(cancel_json["status"], "cancelled");
    assert!(cancel_token.is_cancelled());
    assert_eq!(
        bus_rx.try_recv().unwrap(),
        ClusterEvent::VideoCancelled {
            video_id: "vid_queue".into()
        }
    );

    // 5. GET /v1/admin/jobs?status=cancelled&limit=10
    let list_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/jobs?status=cancelled&limit=10")
                .header(header::AUTHORIZATION, "Bearer ops-bootstrap-secret-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);
    let list_json: Vec<Value> =
        serde_json::from_slice(&list_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(list_json.len(), 1);
    assert_eq!(list_json[0]["job_id"], "job_queue");

    // 6. Audit events recorded for retry & cancel
    let events = metadata.list_audit_events(None, 20).await.unwrap();
    assert!(events
        .iter()
        .any(|e| e.action == "admin.job.retry" && e.target_id.as_deref() == Some("job_fail")));
    assert!(events
        .iter()
        .any(|e| e.action == "admin.job.cancel" && e.target_id.as_deref() == Some("job_queue")));

    // 7. Retried job is claimable by SqliteJobQueue::claim_next
    let claimed = state
        .queue
        .claim_next("worker-retry-check", 60)
        .await
        .unwrap()
        .expect("retried job should be claimable");
    assert_eq!(claimed.id, "job_fail");
    assert_eq!(claimed.attempts, 1);
}
