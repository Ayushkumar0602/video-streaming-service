use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State as AxumState};
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{any, get, post};
use axum::Router;
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use stream_api::{
    build_admin_router, build_auth_policy, build_router, AppState, BoundedManifestCache,
    BoundedReadyStatusCache, IdempotencyLockPool, PrometheusMetricsRecorder,
    TokenBucketRateLimiter,
};
use stream_core::{
    AdminOverviewSnapshot, ApiKeyEntry, AppConfig, AuthMode, CancellationRegistry, ClusterEvent,
    ComputeDispatchRequest, DiagnosticLogEntry, DiagnosticsLogStore, InProcessControlBus,
    MediaCapabilities, MetadataStore, NoopDiagnosticsLogStore, NoopEdgeUrlSigner,
    PlaybackProbeReport, RuntimeR2Config, SecretCipher, StorageBackendKind, StorageProfileRecord,
    StorageResolver, UploadSession, VideoAsset, VideoStatus,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{
    ClusterStorageResolver, LocalAesGcmCipher, OpenDalStorage, RuntimeStorageResolver,
};
use stream_worker::ComputeDispatchBridge;
use tempfile::TempDir;
use tower::ServiceExt;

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

async fn setup_ops_state(
    dir: &TempDir,
    cfg: AppConfig,
) -> (AppState, Arc<SqliteMetadataStore>, axum::Router) {
    setup_ops_state_with_logs(dir, cfg, Arc::new(NoopDiagnosticsLogStore)).await
}

async fn setup_ops_state_with_logs(
    dir: &TempDir,
    mut cfg: AppConfig,
    diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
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
    let metrics: Arc<dyn stream_core::MetricsRecorder> = Arc::new(PrometheusMetricsRecorder::new());
    let dispatch_bridge = Arc::new(
        ComputeDispatchBridge::new(cfg.webhooks.allow_private_urls)
            .with_webhook_secret(cfg.webhooks.secret.clone())
            .with_metrics(Arc::clone(&metrics))
            .with_diagnostics_logs(Arc::clone(&diagnostics_logs)),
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
        runtime_policy: stream_api::RuntimePolicyCache::from_config(&cfg),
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MockCorsMode {
    MissingAllowOrigin,
    MissingExposeContentRange,
    FullValid,
}

#[derive(Clone)]
struct MockS3CorsState {
    mode: Arc<Mutex<MockCorsMode>>,
    objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    seen_options: Arc<Mutex<bool>>,
    seen_range_header: Arc<Mutex<Option<String>>>,
}

async fn mock_s3_bucket_root(
    AxumState(state): AxumState<MockS3CorsState>,
    method: Method,
    AxumPath(bucket): AxumPath<String>,
    Query(params): Query<BTreeMap<String, String>>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    if method == Method::GET {
        let prefix = params.get("prefix").map(String::as_str).unwrap_or("");
        let keys: Vec<String> = state
            .objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect();
        let mut contents_xml = String::new();
        for key in &keys {
            contents_xml.push_str(&format!(
                "<Contents><Key>{key}</Key><LastModified>2026-11-30T00:00:00.000Z</LastModified><ETag>\"mock-etag\"</ETag><Size>64</Size></Contents>"
            ));
        }
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{bucket}</Name><Prefix>{prefix}</Prefix><KeyCount>{}</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{contents_xml}</ListBucketResult>",
            keys.len()
        );
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/xml")],
            xml,
        )
            .into_response();
    }
    if method == Method::POST {
        // S3 DeleteObjects batch XML support if OpenDAL uses it.
        let body_str = String::from_utf8_lossy(&body);
        let mut objs = state.objects.lock().unwrap();
        let mut rest = body_str.as_ref();
        while let Some(start) = rest.find("<Key>") {
            let after = &rest[start + 5..];
            let Some(end) = after.find("</Key>") else {
                break;
            };
            objs.remove(&after[..end]);
            rest = &after[end + 6..];
        }
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/xml")],
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"></DeleteResult>",
        )
            .into_response();
    }
    StatusCode::METHOD_NOT_ALLOWED.into_response()
}

async fn mock_s3_object_handler(
    AxumState(state): AxumState<MockS3CorsState>,
    method: Method,
    AxumPath((_bucket, key)): AxumPath<(String, String)>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> axum::response::Response {
    let mode = *state.mode.lock().unwrap();
    let req_origin = headers
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);

    match method {
        Method::PUT => {
            state.objects.lock().unwrap().insert(key, body.to_vec());
            (
                StatusCode::OK,
                [(header::ETAG, "\"mock-etag\"")],
                Body::empty(),
            )
                .into_response()
        }
        Method::HEAD => {
            let len_opt = state.objects.lock().unwrap().get(&key).map(Vec::len);
            match len_opt {
                Some(len) => (
                    StatusCode::OK,
                    [
                        (header::CONTENT_LENGTH, len.to_string()),
                        (header::ETAG, "\"mock-etag\"".to_string()),
                    ],
                    Body::empty(),
                )
                    .into_response(),
                None => StatusCode::NOT_FOUND.into_response(),
            }
        }
        Method::DELETE => {
            state.objects.lock().unwrap().remove(&key);
            StatusCode::NO_CONTENT.into_response()
        }
        Method::OPTIONS => {
            *state.seen_options.lock().unwrap() = true;
            match mode {
                MockCorsMode::MissingAllowOrigin => StatusCode::FORBIDDEN.into_response(),
                MockCorsMode::MissingExposeContentRange | MockCorsMode::FullValid => {
                    let mut resp_headers = HeaderMap::new();
                    if let Some(origin) = req_origin {
                        resp_headers
                            .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin.parse().unwrap());
                    }
                    resp_headers.insert(
                        header::ACCESS_CONTROL_ALLOW_METHODS,
                        "GET, HEAD, PUT, OPTIONS".parse().unwrap(),
                    );
                    resp_headers.insert(
                        header::ACCESS_CONTROL_ALLOW_HEADERS,
                        "*, Range".parse().unwrap(),
                    );
                    (StatusCode::NO_CONTENT, resp_headers, Body::empty()).into_response()
                }
            }
        }
        Method::GET => {
            let data = state.objects.lock().unwrap().get(&key).cloned();
            let Some(bytes) = data else {
                return StatusCode::NOT_FOUND.into_response();
            };
            let range_hdr = headers
                .get(header::RANGE)
                .and_then(|v| v.to_str().ok())
                .map(ToOwned::to_owned);
            if range_hdr.is_some() {
                *state.seen_range_header.lock().unwrap() = range_hdr.clone();
            }

            let mut resp_headers = HeaderMap::new();
            resp_headers.insert(header::ETAG, "\"mock-etag\"".parse().unwrap());
            resp_headers.insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());

            match mode {
                MockCorsMode::MissingAllowOrigin => {}
                MockCorsMode::MissingExposeContentRange => {
                    if let Some(origin) = req_origin {
                        resp_headers
                            .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin.parse().unwrap());
                    }
                    resp_headers.insert(
                        header::ACCESS_CONTROL_EXPOSE_HEADERS,
                        "ETag, Accept-Ranges".parse().unwrap(),
                    );
                }
                MockCorsMode::FullValid => {
                    if let Some(origin) = req_origin {
                        resp_headers
                            .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin.parse().unwrap());
                    }
                    resp_headers.insert(
                        header::ACCESS_CONTROL_EXPOSE_HEADERS,
                        "Content-Range, Accept-Ranges, ETag".parse().unwrap(),
                    );
                }
            }

            if range_hdr.as_deref() == Some("bytes=0-15") && bytes.len() >= 16 {
                resp_headers.insert(
                    header::CONTENT_RANGE,
                    format!("bytes 0-15/{}", bytes.len()).parse().unwrap(),
                );
                return (
                    StatusCode::PARTIAL_CONTENT,
                    resp_headers,
                    bytes[..16].to_vec(),
                )
                    .into_response();
            }
            (StatusCode::OK, resp_headers, bytes).into_response()
        }
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

async fn spawn_mock_cors_s3_server(mode: MockCorsMode) -> (String, MockS3CorsState) {
    let state = MockS3CorsState {
        mode: Arc::new(Mutex::new(mode)),
        objects: Arc::new(Mutex::new(BTreeMap::new())),
        seen_options: Arc::new(Mutex::new(false)),
        seen_range_header: Arc::new(Mutex::new(None)),
    };
    let app = Router::new()
        .route(
            "/{bucket}",
            get(mock_s3_bucket_root).post(mock_s3_bucket_root),
        )
        .route(
            "/{bucket}/",
            get(mock_s3_bucket_root).post(mock_s3_bucket_root),
        )
        .route("/{bucket}/{*key}", any(mock_s3_object_handler))
        .with_state(state.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), state)
}

#[tokio::test]
async fn verify_playback_cors_probe_detects_missing_cors_missing_expose_and_full_pass() {
    let (s3_endpoint, mock_state) =
        spawn_mock_cors_s3_server(MockCorsMode::MissingAllowOrigin).await;

    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.storage.allow_private_endpoints = true;
    cfg.storage.redirect_segments_to_public_url = true;
    cfg.auth.mode = AuthMode::ApiKey;
    cfg.auth.api_keys = vec![
        ApiKeyEntry {
            key: "super_admin_key_123456".into(),
            tenant_id: None,
            roles: vec!["admin".into()],
        },
        ApiKeyEntry {
            key: "tenant_a_key_123456".into(),
            tenant_id: Some("tenant-a".into()),
            roles: vec!["writer".into()],
        },
        ApiKeyEntry {
            key: "tenant_b_key_123456".into(),
            tenant_id: Some("tenant-b".into()),
            roles: vec!["writer".into()],
        },
    ];

    let (state, metadata, app) = setup_ops_state(&dir, cfg).await;

    // Seed global R2 profile + tenant-a BYOS profile pointing to mock S3 server.
    for (id, tenant_id) in [("r2_global", None), ("r2_tenant_a", Some("tenant-a"))] {
        let put_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::PUT)
                    .uri(format!("/v1/storage/profiles/{id}"))
                    .header("x-api-key", "super_admin_key_123456")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "provider": "r2",
                            "tenant_id": tenant_id,
                            "endpoint": s3_endpoint,
                            "bucket": "probe-bucket",
                            "region": "auto",
                            "access_key_id": "AKIA_PROBE_1",
                            "secret_access_key": "SECRET_PROBE_1",
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put_resp.status(), StatusCode::OK);
    }

    // (a) Missing Access-Control-Allow-Origin -> ok: false + suggested_cors_json + remediation + cleanup.
    let resp_a = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/r2_global/verify-playback")
                .header("x-api-key", "super_admin_key_123456")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "origin": "https://player.example.com" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_a.status(), StatusCode::OK);
    let report_a: PlaybackProbeReport =
        serde_json::from_slice(&resp_a.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(!report_a.ok);
    assert_eq!(report_a.profile_id, "r2_global");
    assert_eq!(report_a.delivery_mode, "redirect");
    assert!(report_a.presign_ok);
    assert_eq!(report_a.options_status, Some(403));
    assert_eq!(report_a.range_status, Some(206));
    assert!(report_a.cors_allow_origin.is_none());
    let rem_a = report_a.remediation.as_deref().unwrap_or("");
    assert!(
        rem_a.contains("Access-Control-Allow-Origin") || rem_a.contains("CORS"),
        "expected CORS remediation, got: {rem_a}"
    );
    let cors_json = report_a
        .suggested_cors_json
        .expect("suggested_cors_json must be provided on CORS failure");
    assert!(cors_json.to_string().contains("https://player.example.com"));
    assert!(cors_json.to_string().contains("Content-Range"));
    assert!(
        mock_state.objects.lock().unwrap().is_empty(),
        "probe object must be cleaned up after failed CORS probe"
    );
    assert!(*mock_state.seen_options.lock().unwrap());
    assert_eq!(
        mock_state.seen_range_header.lock().unwrap().as_deref(),
        Some("bytes=0-15")
    );

    // (b) Access-Control-Allow-Origin present + 206, but missing Content-Range in Expose-Headers -> ok: false + warns clearly.
    *mock_state.mode.lock().unwrap() = MockCorsMode::MissingExposeContentRange;
    let resp_b = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/r2_global/verify-playback")
                .header("x-api-key", "super_admin_key_123456")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "origin": "https://player.example.com" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_b.status(), StatusCode::OK);
    let report_b: PlaybackProbeReport =
        serde_json::from_slice(&resp_b.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(!report_b.ok);
    assert_eq!(report_b.options_status, Some(204));
    assert_eq!(report_b.range_status, Some(206));
    assert_eq!(
        report_b.cors_allow_origin.as_deref(),
        Some("https://player.example.com")
    );
    let rem_b = report_b.remediation.as_deref().unwrap_or("");
    assert!(
        rem_b.contains("Content-Range"),
        "expected warning about Content-Range, got: {rem_b}"
    );
    assert!(report_b.suggested_cors_json.is_some());
    assert!(mock_state.objects.lock().unwrap().is_empty());

    // (c) Full 206 Partial Content + Allow-Origin + Expose-Headers: Content-Range, Accept-Ranges, ETag -> ok: true.
    *mock_state.mode.lock().unwrap() = MockCorsMode::FullValid;
    let resp_c = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/r2_tenant_a/verify-playback")
                .header("x-api-key", "tenant_a_key_123456")
                .header(header::ORIGIN, "https://tenant-a.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_c.status(), StatusCode::OK);
    let report_c: PlaybackProbeReport =
        serde_json::from_slice(&resp_c.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(report_c.ok);
    assert_eq!(report_c.profile_id, "r2_tenant_a");
    assert_eq!(report_c.delivery_mode, "redirect");
    assert!(report_c.presign_ok);
    assert_eq!(report_c.options_status, Some(204));
    assert_eq!(report_c.range_status, Some(206));
    assert_eq!(
        report_c.cors_allow_origin.as_deref(),
        Some("https://tenant-a.example.com")
    );
    assert!(report_c
        .cors_expose_headers
        .as_deref()
        .unwrap_or("")
        .contains("Content-Range"));
    assert!(report_c.suggested_cors_json.is_none());
    assert!(mock_state.objects.lock().unwrap().is_empty());

    // (d) Cross-tenant and unauthorized access rejected cleanly (401/403).
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/r2_tenant_a/verify-playback")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    let cross_tenant = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/r2_tenant_a/verify-playback")
                .header("x-api-key", "tenant_b_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cross_tenant.status(), StatusCode::FORBIDDEN);

    let tenant_probing_global = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/r2_global/verify-playback")
                .header("x-api-key", "tenant_a_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tenant_probing_global.status(), StatusCode::FORBIDDEN);

    // Local profile reports proxy mode cleanly for admin.
    let local_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/local/verify-playback")
                .header("x-api-key", "super_admin_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(local_resp.status(), StatusCode::OK);
    let local_report: PlaybackProbeReport =
        serde_json::from_slice(&local_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert!(local_report.ok);
    assert_eq!(local_report.profile_id, "local");
    assert_eq!(local_report.delivery_mode, "proxy");
    assert!(!local_report.presign_ok);
    assert!(local_report.range_status.is_none());

    // Audit event recorded for verify_playback.
    let events = metadata.list_audit_events(None, 20).await.unwrap();
    assert!(events.iter().any(|e| {
        e.action == "storage.profile.verify_playback"
            && e.target_id.as_deref() == Some("r2_tenant_a")
    }));
    let _ = state;
}

#[tokio::test]
async fn verify_playback_rejects_non_admin_tenant_probing_runtime_global_r2_backend() {
    let (s3_endpoint, mock_state) = spawn_mock_cors_s3_server(MockCorsMode::FullValid).await;
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.storage.redirect_segments_to_public_url = true;
    cfg.storage.allow_private_endpoints = true;
    cfg.webhooks.allow_private_urls = true;
    cfg.auth.mode = AuthMode::ApiKey;
    cfg.auth.api_keys = vec![
        ApiKeyEntry {
            key: "super_admin_key_123456".into(),
            tenant_id: None,
            roles: vec!["admin".into()],
        },
        ApiKeyEntry {
            key: "tenant_a_key_123456".into(),
            tenant_id: Some("tenant-a".into()),
            roles: vec!["writer".into()],
        },
    ];

    let db_path = dir.path().join("runtime_r2.db");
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
    let runtime_resolver = Arc::new(
        RuntimeStorageResolver::with_options(
            StorageBackendKind::Local,
            Arc::clone(&primary),
            None,
            true,
        )
        .await,
    );
    assert!(runtime_resolver.as_profile_registry().is_none());
    runtime_resolver
        .configure_r2(
            RuntimeR2Config {
                account_id: None,
                endpoint: s3_endpoint,
                bucket: "runtime-r2-bucket".into(),
                region: "auto".into(),
                access_key_id: "AKIA_RUNTIME_1".into(),
                secret_access_key: "SECRET_RUNTIME_1".into(),
                public_base_url: None,
                delete_raw_after_ready: false,
            },
            true,
        )
        .await
        .unwrap();

    let state = AppState {
        config: cfg.clone(),
        storage: primary,
        storage_resolver: runtime_resolver,
        metadata,
        queue,
        auth: build_auth_policy(&cfg.auth).unwrap(),
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus: Arc::new(InProcessControlBus::default()),
        runtime_policy: stream_api::RuntimePolicyCache::from_config(&cfg),
        dispatch_bridge: Arc::new(ComputeDispatchBridge::default()),
        capabilities: MediaCapabilities::default(),
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: None,
        metrics: Arc::new(PrometheusMetricsRecorder::new()),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let app = build_router(state, None);

    // Non-admin tenant caller MUST be rejected with 403 Forbidden (and must NOT write probe objects).
    let non_admin_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/r2/verify-playback")
                .header("x-api-key", "tenant_a_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(non_admin_resp.status(), StatusCode::FORBIDDEN);
    assert!(mock_state.objects.lock().unwrap().is_empty());

    // Admin caller succeeds on global runtime "r2" backend.
    let admin_resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/r2/verify-playback")
                .header("x-api-key", "super_admin_key_123456")
                .header(header::ORIGIN, "https://player.example.com")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(admin_resp.status(), StatusCode::OK);
    let report: PlaybackProbeReport =
        serde_json::from_slice(&admin_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert!(report.ok);
    assert_eq!(report.profile_id, "r2");
    assert!(mock_state.objects.lock().unwrap().is_empty());
}

#[derive(Clone)]
struct CapturedDispatchWebhook {
    headers: HeaderMap,
    raw_body: axum::body::Bytes,
    payload: ComputeDispatchRequest,
}

#[derive(Clone, Default)]
struct MockDispatchWebhookState {
    received: Arc<Mutex<Vec<CapturedDispatchWebhook>>>,
    fail_status: Arc<std::sync::atomic::AtomicBool>,
}

async fn spawn_mock_dispatch_webhook() -> (String, MockDispatchWebhookState) {
    let state = MockDispatchWebhookState::default();
    let app = Router::new()
        .route(
            "/dispatch",
            post(
                |AxumState(st): AxumState<MockDispatchWebhookState>,
                 headers: HeaderMap,
                 body: axum::body::Bytes| async move {
                    let payload: ComputeDispatchRequest = serde_json::from_slice(&body).unwrap();
                    st.received.lock().unwrap().push(CapturedDispatchWebhook {
                        headers,
                        raw_body: body,
                        payload,
                    });
                    if st.fail_status.load(std::sync::atomic::Ordering::Acquire) {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            axum::Json(json!({ "error": "downstream orchestrator unavailable" })),
                        );
                    }
                    (
                        StatusCode::OK,
                        axum::Json(json!({ "execution_ref": "exec-ref-123" })),
                    )
                },
            ),
        )
        .with_state(state.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}/dispatch"), state)
}

fn assert_valid_dispatch_hmac(captured: &CapturedDispatchWebhook, secret: &str) {
    let ts = captured
        .headers
        .get("x-stream-timestamp")
        .and_then(|v| v.to_str().ok())
        .expect("missing X-Stream-Timestamp header");
    assert!(ts.parse::<i64>().is_ok(), "invalid timestamp header: {ts}");
    let sig = captured
        .headers
        .get("x-stream-signature")
        .and_then(|v| v.to_str().ok())
        .expect("missing X-Stream-Signature header");
    let expected = stream_worker::HttpWebhookNotifier::sign_payload_with_timestamp(
        secret,
        ts,
        &captured.raw_body,
    );
    assert_eq!(sig, expected, "HMAC dispatch signature mismatch");
}

#[tokio::test]
async fn compute_dispatch_external_webhook_fires_after_upload_and_admin_retry() {
    let (webhook_url, webhook_state) = spawn_mock_dispatch_webhook().await;
    let dispatch_secret = "test-dispatch-hmac-secret-123";
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.auth.mode = AuthMode::ApiKey;
    cfg.auth.api_keys = vec![
        ApiKeyEntry {
            key: "super_admin_key_123456".into(),
            tenant_id: None,
            roles: vec!["admin".into()],
        },
        ApiKeyEntry {
            key: "tenant_a_key_123456".into(),
            tenant_id: Some("tenant-a".into()),
            roles: vec!["writer".into()],
        },
    ];
    cfg.observability.metrics_enabled = true;
    cfg.webhooks.secret = Some(dispatch_secret.into());

    let logs = Arc::new(InMemoryDiagnosticsStore::default());
    let (_state, metadata, app) =
        setup_ops_state_with_logs(&dir, cfg, logs as Arc<dyn DiagnosticsLogStore>).await;

    let dispatch_yaml = format!(
        r#"api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: webhook-dispatch
spec:
  topology: remote_worker
  worker_executor: external_webhook
  webhook_url: {webhook_url}
  max_concurrent_jobs: 4
"#
    );
    let apply_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header("x-api-key", "super_admin_key_123456")
                .body(Body::from(dispatch_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply_resp.status(), StatusCode::OK);

    // 1. Create video and upload via PUT -> dispatches ComputeDispatchRequest asynchronously.
    let create_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "tenant_a_key_123456")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "title": "dispatch put", "filename": "clip.mp4" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::CREATED);
    let created: Value =
        serde_json::from_slice(&create_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let video_id = created["video_id"].as_str().unwrap().to_string();
    let upload_id = created["upload_id"].as_str().unwrap().to_string();

    let put_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("/v1/uploads/{upload_id}"))
                .header("x-api-key", "tenant_a_key_123456")
                .body(Body::from("fake-video-bytes"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if !webhook_state.received.lock().unwrap().is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for external_webhook compute dispatch after PUT upload"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let first = webhook_state.received.lock().unwrap()[0].clone();
    assert_valid_dispatch_hmac(&first, dispatch_secret);
    assert!(!first.payload.job_id.trim().is_empty());
    assert_eq!(first.payload.video_id, video_id);
    assert_eq!(first.payload.storage_location, "local");
    assert_eq!(first.payload.tenant_id.as_deref(), Some("tenant-a"));

    // 2. Also verify tus final PATCH /v1/uploads/{id} dispatches cleanly.
    let tus_create = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "tenant_a_key_123456")
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "5")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tus_create.status(), StatusCode::CREATED);
    let tus_json: Value =
        serde_json::from_slice(&tus_create.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let tus_video_id = tus_json["video_id"].as_str().unwrap().to_string();
    let tus_upload_id = tus_json["upload_id"].as_str().unwrap().to_string();

    let patch_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/v1/uploads/{tus_upload_id}"))
                .header("x-api-key", "tenant_a_key_123456")
                .header("tus-resumable", "1.0.0")
                .header("upload-offset", "0")
                .header(header::CONTENT_TYPE, "application/offset+octet-stream")
                .body(Body::from("12345"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_resp.status(), StatusCode::NO_CONTENT);

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if webhook_state.received.lock().unwrap().len() >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for external_webhook compute dispatch after tus PATCH"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let second = webhook_state.received.lock().unwrap()[1].clone();
    assert_valid_dispatch_hmac(&second, dispatch_secret);
    assert_eq!(second.payload.video_id, tus_video_id);
    assert_eq!(second.payload.storage_location, "local");

    // 3. Verify POST /v1/admin/jobs/{id}/retry also dispatches ComputeDispatchRequest.
    let now_ts = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let retry_video = VideoAsset::new_vod("vid_retry_disp", None, Some("r.mp4".into()), None);
    metadata
        .create_video(
            &retry_video,
            &UploadSession {
                id: "up_retry_disp".into(),
                video_id: "vid_retry_disp".into(),
                target_key: "videos/vid_retry_disp/raw.mp4".into(),
                storage_upload_id: None,
                total_bytes: 10,
                received_bytes: 10,
                completed: true,
                created_at: Utc::now(),
                updated_at: Utc::now(),
            },
        )
        .await
        .unwrap();
    metadata
        .transition_video_status("vid_retry_disp", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    metadata
        .transition_video_status("vid_retry_disp", VideoStatus::Failed, None, None)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO jobs (id, video_id, source_key, status, attempts, max_attempts, claimed_by, lease_expires_at, next_run_at, last_error, created_at, updated_at)
         VALUES ('job_retry_disp', 'vid_retry_disp', 'videos/vid_retry_disp/raw.mp4', 'dead', 3, 3, NULL, NULL, ?1, 'boom', ?1, ?1)",
    )
    .bind(&now_ts)
    .execute(metadata.pool())
    .await
    .unwrap();

    let retry_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/jobs/job_retry_disp/retry")
                .header("x-api-key", "super_admin_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retry_resp.status(), StatusCode::OK);

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if webhook_state.received.lock().unwrap().len() >= 3 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for external_webhook compute dispatch after admin retry"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let third = webhook_state.received.lock().unwrap()[2].clone();
    assert_valid_dispatch_hmac(&third, dispatch_secret);
    assert_eq!(third.payload.job_id, "job_retry_disp");
    assert_eq!(third.payload.video_id, "vid_retry_disp");
    assert_eq!(third.payload.storage_location, "local");
}

#[tokio::test]
async fn compute_dispatch_webhook_500_does_not_fail_upload_and_records_metric_and_log() {
    let (webhook_url, webhook_state) = spawn_mock_dispatch_webhook().await;
    webhook_state
        .fail_status
        .store(true, std::sync::atomic::Ordering::Release);

    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.auth.mode = AuthMode::ApiKey;
    cfg.auth.api_keys = vec![
        ApiKeyEntry {
            key: "super_admin_key_123456".into(),
            tenant_id: None,
            roles: vec!["admin".into()],
        },
        ApiKeyEntry {
            key: "tenant_a_key_123456".into(),
            tenant_id: Some("tenant-a".into()),
            roles: vec!["writer".into()],
        },
    ];
    cfg.observability.metrics_enabled = true;

    let logs = Arc::new(InMemoryDiagnosticsStore::default());
    let (state, metadata, app) =
        setup_ops_state_with_logs(&dir, cfg, logs as Arc<dyn DiagnosticsLogStore>).await;

    let dispatch_yaml = format!(
        r#"api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: failing-webhook
spec:
  topology: remote_worker
  worker_executor: external_webhook
  webhook_url: {webhook_url}
  max_concurrent_jobs: 4
"#
    );
    let apply_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header("x-api-key", "super_admin_key_123456")
                .body(Body::from(dispatch_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply_resp.status(), StatusCode::OK);

    // Seed a presigned upload session ready for POST /v1/uploads/{id}/complete.
    let now = Utc::now();
    let asset = VideoAsset::new_vod("vid_fail_hook", None, Some("clip.mp4".into()), None);
    let session = UploadSession {
        id: "up_fail_hook".into(),
        video_id: "vid_fail_hook".into(),
        target_key: "videos/vid_fail_hook/raw.mp4".into(),
        storage_upload_id: None,
        total_bytes: 5,
        received_bytes: 0,
        completed: false,
        created_at: now,
        updated_at: now,
    };
    metadata.create_video(&asset, &session).await.unwrap();
    let presigned_key = stream_core::StorageKeys::upload_presigned("up_fail_hook").unwrap();
    state
        .storage
        .put_stream(
            &presigned_key,
            Box::new(std::io::Cursor::new(b"12345".to_vec())),
        )
        .await
        .unwrap();

    let complete_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/uploads/up_fail_hook/complete")
                .header("x-api-key", "super_admin_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(complete_resp.status(), StatusCode::OK);

    // Wait for async dispatch attempt + metric + diagnostic log.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    let mut metrics_text;
    loop {
        let metrics_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(metrics_resp.status(), StatusCode::OK);
        metrics_text = String::from_utf8(
            metrics_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        if metrics_text.contains("compute_dispatch_failed") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for compute_dispatch_failed metric in /metrics; got:\n{metrics_text}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(metrics_text.contains("compute_dispatch_failed"));

    let logs_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/diagnostics/logs")
                .header("x-api-key", "super_admin_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(logs_resp.status(), StatusCode::OK);
    let logs_json: Value =
        serde_json::from_slice(&logs_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let entries = logs_json["logs"].as_array().unwrap();
    assert!(
        entries.iter().any(|e| {
            e["message"]
                .as_str()
                .is_some_and(|m| m.contains("vid_fail_hook") && m.contains("dispatch"))
        }),
        "expected dispatch failure diagnostic log, got: {entries:?}"
    );

    // Also verify unreachable/closed-port webhook endpoint does not fail PUT upload and records failure.
    let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_addr = closed_listener.local_addr().unwrap();
    drop(closed_listener);
    let unreachable_yaml = format!(
        r#"api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: unreachable-webhook
spec:
  topology: remote_worker
  worker_executor: external_webhook
  webhook_url: http://{closed_addr}/dispatch
  max_concurrent_jobs: 4
"#
    );
    let update_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header("x-api-key", "super_admin_key_123456")
                .body(Body::from(unreachable_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(update_resp.status(), StatusCode::OK);

    let create_unreach = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "tenant_a_key_123456")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "title": "unreachable hook", "filename": "clip.mp4" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_unreach.status(), StatusCode::CREATED);
    let created_unreach: Value = serde_json::from_slice(
        &create_unreach
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    let unreach_vid = created_unreach["video_id"].as_str().unwrap().to_string();
    let unreach_up = created_unreach["upload_id"].as_str().unwrap().to_string();

    let put_unreach = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("/v1/uploads/{unreach_up}"))
                .header("x-api-key", "tenant_a_key_123456")
                .body(Body::from("unreachable-payload"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_unreach.status(), StatusCode::OK);

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let metrics_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let text = String::from_utf8(
            metrics_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        if text.contains("compute_dispatch_failed\"} 2") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for compute_dispatch_failed == 2; got:\n{text}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let logs_resp_2 = app
        .oneshot(
            Request::builder()
                .uri("/v1/diagnostics/logs")
                .header("x-api-key", "super_admin_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(logs_resp_2.status(), StatusCode::OK);
    let logs_json_2: Value =
        serde_json::from_slice(&logs_resp_2.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let entries_2 = logs_json_2["logs"].as_array().unwrap();
    assert!(
        entries_2.iter().any(|e| {
            e["message"]
                .as_str()
                .is_some_and(|m| m.contains(&unreach_vid) && m.contains("dispatch"))
        }),
        "expected unreachable dispatch failure diagnostic log, got: {entries_2:?}"
    );
}

#[tokio::test]
async fn blueprints_require_admin_auth_and_reject_invalid_params() {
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
                .uri("/v1/admin/blueprints/env")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Non-admin tenant token -> 403 Forbidden.
    let forbidden = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/env")
                .header("x-api-key", "tenant_writer_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    // 3. Unknown target -> 400 Bad Request.
    let unknown_target = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/nomad")
                .header("x-api-key", "super_admin_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unknown_target.status(), StatusCode::BAD_REQUEST);

    // 4. Invalid query parameters & newline/template injection -> 400 Bad Request.
    for bad_uri in [
        "/v1/admin/blueprints/env?db=mysql",
        "/v1/admin/blueprints/env?topology=mesh",
        "/v1/admin/blueprints/env?worker_mode=cron",
        "/v1/admin/blueprints/env?format=toml",
        "/v1/admin/blueprints/docker-compose?api_image=stream-server%3Aapi%0Amalicious%3A%20true",
        "/v1/admin/blueprints/k8s-scaledjob?worker_image=stream-server%3Aworker%0D%0Aevil%3A%201",
        "/v1/admin/blueprints/systemd?api_image=stream-server%3Brm%20-rf",
        "/v1/admin/blueprints/ecs-fargate?worker_image=",
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(bad_uri)
                    .header("x-api-key", "super_admin_key_123456")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 Bad Request for {bad_uri}"
        );
    }
}

#[tokio::test]
async fn blueprints_generate_valid_zero_secret_manifests_across_all_five_targets() {
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.security.protect_admin_routes = true;
    cfg.security.admin_bootstrap_token = Some("SUPER_SECRET_BOOTSTRAP_TOKEN_XYZ".into());
    cfg.auth.mode = AuthMode::Jwt;
    cfg.auth.jwt_hs256_secret = Some("SUPER_SECRET_JWT_HS256_KEY_0123456789ABCDEF".into());
    cfg.auth.playback_signing_secret = Some("SUPER_SECRET_PLAYBACK_SIGNING_KEY_0123456789".into());
    cfg.webhooks.secret = Some("SUPER_SECRET_WEBHOOK_HMAC_XYZ".into());
    cfg.storage.redirect_segments_to_public_url = true;
    cfg.transcoder.profiles = vec!["360p".into(), "720p".into(), "1080p".into()];
    cfg.transcoder.encryption_mode = "aes128".into();

    let (state, metadata, app) = setup_ops_state(&dir, cfg).await;

    // Seed an active R2 storage profile with encrypted secret that MUST NEVER appear in output.
    let now = Utc::now();
    let cipher = LocalAesGcmCipher::from_key_bytes("ops-key", [9u8; 32]);
    let sealed = cipher
        .encrypt(
            "storage_profile:r2_prod_bp",
            b"SUPER_SECRET_R2_KEY_DO_NOT_LEAK",
        )
        .await
        .unwrap();
    let profile = StorageProfileRecord {
        id: "r2_prod_bp".into(),
        tenant_id: None,
        provider: "r2".into(),
        config_json: json!({
            "endpoint": "https://acct.r2.cloudflarestorage.com",
            "bucket": "prod-vod-bp",
            "region": "auto",
            "delete_raw_after_ready": true,
            "access_key_id": "AKIA_TEST_BLUEPRINT_SECRET"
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

    let forbidden_secrets = [
        "SUPER_SECRET_BOOTSTRAP_TOKEN_XYZ",
        "SUPER_SECRET_JWT_HS256_KEY_0123456789ABCDEF",
        "SUPER_SECRET_PLAYBACK_SIGNING_KEY_0123456789",
        "SUPER_SECRET_WEBHOOK_HMAC_XYZ",
        "SUPER_SECRET_R2_KEY_DO_NOT_LEAK",
        "AKIA_TEST_BLUEPRINT_SECRET",
    ];

    let assert_no_secrets = |label: &str, text: &str| {
        for secret in forbidden_secrets {
            assert!(
                !text.contains(secret),
                "{label} leaked secret '{secret}' in output:\n{text}"
            );
        }
    };

    let sign_admin_jwt = |secret: &str| -> String {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use base64::Engine as _;
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        let hdr = URL_SAFE_NO_PAD.encode(r#"{"alg":"HS256","typ":"JWT"}"#);
        let exp = (Utc::now() + chrono::Duration::hours(1)).timestamp();
        let payload = URL_SAFE_NO_PAD.encode(
            json!({
                "sub": "admin-ops",
                "roles": ["admin"],
                "exp": exp,
            })
            .to_string(),
        );
        let signing_input = format!("{hdr}.{payload}");
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(signing_input.as_bytes());
        let sig = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        format!("{signing_input}.{sig}")
    };
    let admin_bearer = format!(
        "Bearer {}",
        sign_admin_jwt("SUPER_SECRET_JWT_HS256_KEY_0123456789ABCDEF")
    );

    // 1. env target (split + postgres + worker-once)
    let env_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/env?db=postgres&worker_mode=worker-once")
                .header(header::AUTHORIZATION, admin_bearer.as_str())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(env_resp.status(), StatusCode::OK);
    let env_raw_body = String::from_utf8(
        env_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_no_secrets("env", &env_raw_body);
    let env_json: Value = serde_json::from_str(&env_raw_body).unwrap();
    assert_eq!(env_json["target"], "env");
    assert_eq!(env_json["db"], "postgres");
    assert_eq!(env_json["topology"], "split");
    assert_eq!(env_json["active_storage_target"], "r2_prod_bp");
    let profile_ids: Vec<&str> = env_json["storage_profile_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(profile_ids.contains(&"r2_prod_bp"));
    let env_content = env_json["content"].as_str().unwrap();
    assert!(env_content.contains("${STREAM_MASTER_KEY}"));
    assert!(env_content.contains("STREAM_DATABASE__URL"));
    assert!(env_content.contains("STREAM_STORAGE__REDIRECT_SEGMENTS_TO_PUBLIC_URL=true"));
    assert!(env_content.contains("STREAM_TRANSCODER__ENCRYPTION_MODE=aes128"));
    assert!(env_content.contains("STREAM_AUTH__MODE=jwt"));
    assert!(env_content.contains("720p"));
    assert!(env_content.contains("r2_prod_bp"));
    assert!(env_content.contains("--mode api"));
    assert!(env_content.contains("--mode worker-once --claim-next"));
    assert!(env_content.contains("streamctl apply"));

    // 2. docker-compose target (split + postgres + custom images + worker-once)
    let dc_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/docker-compose?db=postgres&worker_mode=worker-once&api_image=ghcr.io/acme/stream-api:v2&worker_image=ghcr.io/acme/stream-worker:v2")
                .header(header::AUTHORIZATION, admin_bearer.as_str())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dc_resp.status(), StatusCode::OK);
    let dc_raw_body = String::from_utf8(
        dc_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_no_secrets("docker-compose", &dc_raw_body);
    let dc_json: Value = serde_json::from_str(&dc_raw_body).unwrap();
    assert_eq!(dc_json["target"], "docker-compose");
    let dc_content = dc_json["content"].as_str().unwrap();
    let dc_yaml: serde_yaml::Value =
        serde_yaml::from_str(dc_content).expect("docker-compose must parse as valid YAML");
    let services = dc_yaml["services"].as_mapping().unwrap();
    assert!(services.contains_key("control-plane"));
    assert!(services.contains_key("worker"));
    assert!(services.contains_key("postgres"));
    assert_eq!(
        services["control-plane"]["image"].as_str(),
        Some("ghcr.io/acme/stream-api:v2")
    );
    assert_eq!(
        services["control-plane"]["build"]["target"].as_str(),
        Some("control-plane")
    );
    assert_eq!(
        services["worker"]["image"].as_str(),
        Some("ghcr.io/acme/stream-worker:v2")
    );
    assert_eq!(
        services["worker"]["build"]["target"].as_str(),
        Some("worker")
    );
    let cp_cmd: Vec<&str> = services["control-plane"]["command"]
        .as_sequence()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(cp_cmd, vec!["--mode", "api"]);
    let wk_cmd: Vec<&str> = services["worker"]["command"]
        .as_sequence()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(wk_cmd, vec!["--mode", "worker-once", "--claim-next"]);
    assert!(dc_content.contains("r2_prod_bp"));
    assert!(dc_content.contains("${STREAM_MASTER_KEY}"));

    // 3. k8s-scaledjob target (defaults to worker-once + multi-doc YAML)
    let k8s_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/k8s-scaledjob")
                .header(header::AUTHORIZATION, admin_bearer.as_str())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(k8s_resp.status(), StatusCode::OK);
    let k8s_raw_body = String::from_utf8(
        k8s_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_no_secrets("k8s-scaledjob", &k8s_raw_body);
    let k8s_json: Value = serde_json::from_str(&k8s_raw_body).unwrap();
    assert_eq!(k8s_json["target"], "k8s-scaledjob");
    assert_eq!(k8s_json["db"], "sqlite");
    let k8s_content = k8s_json["content"].as_str().unwrap();
    let docs: Vec<serde_yaml::Value> = serde_yaml::Deserializer::from_str(k8s_content)
        .map(|doc| serde::Deserialize::deserialize(doc).expect("valid YAML document"))
        .collect();
    assert!(
        docs.len() >= 3,
        "expected Deployment + Service + ScaledJob/Job docs, got {}",
        docs.len()
    );
    let kinds: Vec<&str> = docs.iter().filter_map(|d| d["kind"].as_str()).collect();
    assert!(kinds.contains(&"Deployment"));
    assert!(kinds.contains(&"Service"));
    assert!(kinds.contains(&"ScaledJob") || kinds.contains(&"Job"));
    assert!(k8s_content.contains("r2_prod_bp"));
    let deploy_doc = docs
        .iter()
        .find(|d| d["kind"].as_str() == Some("Deployment"))
        .unwrap();
    let deploy_args: Vec<&str> = deploy_doc["spec"]["template"]["spec"]["containers"][0]["args"]
        .as_sequence()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(deploy_args, vec!["--mode", "api"]);
    let scaled_doc = docs
        .iter()
        .find(|d| d["kind"].as_str() == Some("ScaledJob") || d["kind"].as_str() == Some("Job"))
        .unwrap();
    let worker_args: Vec<&str> = if scaled_doc["kind"].as_str() == Some("ScaledJob") {
        scaled_doc["spec"]["jobTargetRef"]["template"]["spec"]["containers"][0]["args"]
            .as_sequence()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect()
    } else {
        scaled_doc["spec"]["template"]["spec"]["containers"][0]["args"]
            .as_sequence()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect()
    };
    assert_eq!(worker_args, vec!["--mode", "worker-once", "--claim-next"]);
    let worker_sc = &scaled_doc["spec"]["jobTargetRef"]["template"]["spec"]["securityContext"];
    assert_eq!(worker_sc["runAsNonRoot"].as_bool(), Some(true));
    assert_eq!(worker_sc["runAsUser"].as_u64(), Some(10001));

    // Verify k8s-scaledjob?db=postgres includes TriggerAuthentication for KEDA.
    let k8s_pg_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/k8s-scaledjob?db=postgres")
                .header(header::AUTHORIZATION, admin_bearer.as_str())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(k8s_pg_resp.status(), StatusCode::OK);
    let k8s_pg_json: Value =
        serde_json::from_slice(&k8s_pg_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let pg_docs: Vec<serde_yaml::Value> =
        serde_yaml::Deserializer::from_str(k8s_pg_json["content"].as_str().unwrap())
            .map(|doc| serde::Deserialize::deserialize(doc).expect("valid PG k8s YAML doc"))
            .collect();
    assert!(
        pg_docs.iter().any(|d| d["kind"].as_str() == Some("TriggerAuthentication") && d["metadata"]["name"].as_str() == Some("stream-keda-pg-auth")),
        "expected postgres k8s-scaledjob blueprint to emit TriggerAuthentication stream-keda-pg-auth"
    );

    // 4. ecs-fargate target (defaults to worker-once + valid JSON)
    let ecs_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/ecs-fargate")
                .header(header::AUTHORIZATION, admin_bearer.as_str())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ecs_resp.status(), StatusCode::OK);
    let ecs_raw_body = String::from_utf8(
        ecs_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_no_secrets("ecs-fargate", &ecs_raw_body);
    let ecs_json: Value = serde_json::from_str(&ecs_raw_body).unwrap();
    assert_eq!(ecs_json["target"], "ecs-fargate");
    let ecs_content = ecs_json["content"].as_str().unwrap();
    let ecs_parsed: Value =
        serde_json::from_str(ecs_content).expect("ecs-fargate must parse as valid JSON");
    assert_eq!(
        ecs_parsed["control_plane_task_definition"]["containerDefinitions"][0]["command"],
        json!(["--mode", "api"])
    );
    assert_eq!(
        ecs_parsed["worker_task_definition"]["containerDefinitions"][0]["command"],
        json!(["--mode", "worker-once", "--claim-next"])
    );
    assert!(ecs_content.contains("r2_prod_bp"));

    // 5. systemd target (worker-once)
    let sysd_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/systemd?worker_mode=worker-once")
                .header(header::AUTHORIZATION, admin_bearer.as_str())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sysd_resp.status(), StatusCode::OK);
    let sysd_raw_body = String::from_utf8(
        sysd_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_no_secrets("systemd", &sysd_raw_body);
    let sysd_json: Value = serde_json::from_str(&sysd_raw_body).unwrap();
    assert_eq!(sysd_json["target"], "systemd");
    let sysd_content = sysd_json["content"].as_str().unwrap();
    assert!(sysd_content.contains("stream-control-plane.service"));
    assert!(sysd_content.contains("stream-worker.service"));
    assert!(sysd_content.contains("--mode api"));
    assert!(sysd_content.contains("--mode worker-once --claim-next"));
    assert!(sysd_content.contains("${STREAM_MASTER_KEY}"));
    assert!(sysd_content.contains("r2_prod_bp"));

    // 6. format=raw and Accept header negotiation + topology=all
    let raw_dc = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/docker-compose?format=raw")
                .header(header::AUTHORIZATION, admin_bearer.as_str())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(raw_dc.status(), StatusCode::OK);
    assert!(raw_dc
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("application/yaml"));
    let raw_dc_text = String::from_utf8(
        raw_dc
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_no_secrets("docker-compose raw", &raw_dc_text);
    let _: serde_yaml::Value = serde_yaml::from_str(&raw_dc_text).unwrap();

    let accept_yaml = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/k8s-scaledjob")
                .header(header::AUTHORIZATION, admin_bearer.as_str())
                .header(header::ACCEPT, "application/yaml")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(accept_yaml.status(), StatusCode::OK);
    assert!(accept_yaml
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("application/yaml"));

    let all_env = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/env?topology=all&db=sqlite")
                .header(header::AUTHORIZATION, admin_bearer.as_str())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(all_env.status(), StatusCode::OK);
    let all_env_json: Value =
        serde_json::from_slice(&all_env.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(all_env_json["topology"], "all");
    assert_eq!(all_env_json["db"], "sqlite");
    assert!(all_env_json["content"]
        .as_str()
        .unwrap()
        .contains("STREAM_SERVER__MODE=all"));

    // 7. Verify format=raw on ecs-fargate, Accept: text/plain on systemd, and topology=all across targets
    let raw_ecs = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/ecs-fargate?format=raw&worker_mode=worker")
                .header(header::AUTHORIZATION, admin_bearer.as_str())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(raw_ecs.status(), StatusCode::OK);
    assert!(raw_ecs
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("application/json"));
    let raw_ecs_val: Value =
        serde_json::from_slice(&raw_ecs.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(
        raw_ecs_val["worker_task_definition"]["containerDefinitions"][0]["command"],
        json!(["--mode", "worker"])
    );

    let accept_text = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/systemd")
                .header(header::AUTHORIZATION, admin_bearer.as_str())
                .header(header::ACCEPT, "text/plain")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(accept_text.status(), StatusCode::OK);
    assert!(accept_text
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("text/plain"));
    let accept_text_body = String::from_utf8(
        accept_text
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_no_secrets("systemd raw", &accept_text_body);
    assert!(accept_text_body.contains("--mode worker"));

    for target_all in ["docker-compose", "k8s-scaledjob", "ecs-fargate", "systemd"] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/v1/admin/blueprints/{target_all}?topology=all"))
                    .header(header::AUTHORIZATION, admin_bearer.as_str())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body_str = String::from_utf8(
            resp.into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        assert_no_secrets(&format!("{target_all} topology=all"), &body_str);
        let parsed: Value = serde_json::from_str(&body_str).unwrap();
        assert_eq!(parsed["topology"], "all");
    }
}

#[tokio::test]
async fn public_vs_admin_ui_route_isolation() {
    let web_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../web");
    assert!(
        web_dir.is_dir(),
        "expected web dir at {}",
        web_dir.display()
    );

    // 1. build_router with public_expose_admin = true:
    //    - / serves clean testing studio HTML without admin manifest/R2 config controls
    //    - /admin/ serves dedicated admin portal HTML containing admin-control-plane-root
    let dir_pub_exposed = TempDir::new().unwrap();
    let mut cfg_exposed = AppConfig::default();
    cfg_exposed.security.public_expose_admin = true;
    let (state_exposed, _meta_exposed, _) = setup_ops_state(&dir_pub_exposed, cfg_exposed).await;
    let router_exposed = build_router(state_exposed, Some(web_dir.clone()));

    let root_resp = router_exposed
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(root_resp.status(), StatusCode::OK);
    let root_ct = root_resp
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        root_ct.contains("text/html"),
        "unexpected root content-type: {root_ct}"
    );
    let root_html = String::from_utf8(
        root_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        !root_html.contains("manifest-yaml-input"),
        "public testing studio must not expose manifest-yaml-input"
    );
    assert!(
        !root_html.contains("r2-config-card"),
        "public testing studio must not expose r2-config-card"
    );

    let admin_ui_resp = router_exposed
        .clone()
        .oneshot(
            Request::builder()
                .uri("/admin/")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(admin_ui_resp.status(), StatusCode::OK);
    let admin_ct = admin_ui_resp
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        admin_ct.contains("text/html"),
        "unexpected /admin/ content-type: {admin_ct}"
    );
    let admin_html = String::from_utf8(
        admin_ui_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        admin_html.contains("admin-control-plane-root"),
        "expected /admin/ HTML to contain admin-control-plane-root"
    );

    let admin_bare_resp = router_exposed
        .oneshot(
            Request::builder()
                .uri("/admin")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        admin_bare_resp.status() == StatusCode::TEMPORARY_REDIRECT
            || admin_bare_resp.status() == StatusCode::PERMANENT_REDIRECT
            || admin_bare_resp.status() == StatusCode::OK,
        "expected /admin to redirect or serve cleanly when exposed, got {}",
        admin_bare_resp.status()
    );

    // 2. build_router with public_expose_admin = false:
    //    - / serves testing studio HTML
    //    - /admin, /admin/, /admin/index.html, /v1/admin/*, /v1/storage/*, /v1/audit/events, /v1/diagnostics/logs return 404
    let dir_pub_hidden = TempDir::new().unwrap();
    let mut cfg_hidden = AppConfig::default();
    cfg_hidden.security.public_expose_admin = false;
    let (state_hidden, _meta_hidden, _) = setup_ops_state(&dir_pub_hidden, cfg_hidden).await;
    let router_hidden = build_router(state_hidden, Some(web_dir.clone()));

    let hidden_root = router_hidden
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(hidden_root.status(), StatusCode::OK);
    assert_eq!(
        hidden_root
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-cache, must-revalidate")
    );

    for (method, blocked_uri) in [
        (Method::GET, "/admin"),
        (Method::GET, "/admin/"),
        (Method::GET, "/admin/index.html"),
        (Method::GET, "/v1/admin/overview"),
        (Method::GET, "/v1/admin/uploads"),
        (Method::POST, "/v1/admin/uploads/up-1/abort"),
        (Method::GET, "/v1/admin/videos"),
        (Method::GET, "/v1/admin/videos/vid-1/timeline"),
        (Method::GET, "/v1/admin/workers"),
        (Method::GET, "/v1/admin/deletions"),
        (Method::POST, "/v1/admin/deletions/del-1/retry"),
        (Method::GET, "/v1/admin/webhooks/outbox"),
        (Method::POST, "/v1/admin/webhooks/outbox/out-1/replay"),
        (Method::POST, "/v1/admin/jobs/job-1/retry"),
        (Method::GET, "/v1/storage/profiles"),
        (Method::PUT, "/v1/storage/r2"),
        (Method::GET, "/v1/audit/events"),
        (Method::GET, "/v1/diagnostics/logs"),
    ] {
        let resp = router_hidden
            .clone()
            .oneshot(
                Request::builder()
                    .method(method.clone())
                    .uri(blocked_uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "expected 404 on public router (public_expose_admin=false) for {method} {blocked_uri}"
        );
    }

    // 3. build_admin_router:
    //    - / redirects to /admin/ (307)
    //    - /admin/ serves admin HTML containing admin-control-plane-root
    //    - /v1/videos returns 404 Not Found
    let dir_admin = TempDir::new().unwrap();
    let cfg_admin = AppConfig::default();
    let (state_admin, _meta_admin, _) = setup_ops_state(&dir_admin, cfg_admin).await;
    let admin_router = build_admin_router(state_admin, Some(web_dir));

    let admin_root_redir = admin_router
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(admin_root_redir.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(
        admin_root_redir
            .headers()
            .get(header::LOCATION)
            .and_then(|v| v.to_str().ok()),
        Some("/admin/")
    );

    let admin_dash = admin_router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/admin/")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(admin_dash.status(), StatusCode::OK);
    let admin_dash_html = String::from_utf8(
        admin_dash
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(admin_dash_html.contains("admin-control-plane-root"));

    let videos_on_admin = admin_router
        .oneshot(
            Request::builder()
                .uri("/v1/videos")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(videos_on_admin.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn test_saved_storage_profile_enforces_403_cross_tenant_and_allows_owner() {
    let (s3_endpoint, mock_state) = spawn_mock_cors_s3_server(MockCorsMode::FullValid).await;

    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.auth.mode = AuthMode::ApiKey;
    cfg.auth.api_keys = vec![
        ApiKeyEntry {
            key: "super_admin_key_123456".into(),
            tenant_id: None,
            roles: vec!["admin".into()],
        },
        ApiKeyEntry {
            key: "tenant_a_key_123456".into(),
            tenant_id: Some("tenant-a".into()),
            roles: vec!["writer".into()],
        },
        ApiKeyEntry {
            key: "tenant_b_key_123456".into(),
            tenant_id: Some("tenant-b".into()),
            roles: vec!["writer".into()],
        },
    ];

    let (_state, _metadata, app) = setup_ops_state(&dir, cfg).await;

    // Seed global, tenant-a, and tenant-b storage profiles pointing at the mock S3 server.
    for (id, tenant_id) in [
        ("r2_global", None),
        ("r2_tenant_a", Some("tenant-a")),
        ("r2_tenant_b", Some("tenant-b")),
    ] {
        let put_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::PUT)
                    .uri(format!("/v1/storage/profiles/{id}"))
                    .header("x-api-key", "super_admin_key_123456")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "provider": "r2",
                            "tenant_id": tenant_id,
                            "endpoint": s3_endpoint,
                            "bucket": "probe-bucket",
                            "region": "auto",
                            "access_key_id": "AKIA_TEST_1",
                            "secret_access_key": "SECRET_TEST_1",
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put_resp.status(), StatusCode::OK);
    }

    // 1. Unauthenticated caller -> 401 Unauthorized.
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/r2_tenant_a/test")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Non-admin tenant-a calling POST /test on global profile -> 403 Forbidden.
    let tenant_a_on_global = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/r2_global/test")
                .header("x-api-key", "tenant_a_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tenant_a_on_global.status(), StatusCode::FORBIDDEN);

    // 3. Non-admin tenant-a calling POST /test on tenant-b profile -> 403 Forbidden.
    let tenant_a_on_b = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/r2_tenant_b/test")
                .header("x-api-key", "tenant_a_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tenant_a_on_b.status(), StatusCode::FORBIDDEN);
    assert!(
        mock_state.objects.lock().unwrap().is_empty(),
        "forbidden probes must not touch S3 mock state"
    );

    // 4. Owning tenant-a calling POST /test on tenant-a profile -> 200 OK.
    let tenant_a_own = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/profiles/r2_tenant_a/test")
                .header("x-api-key", "tenant_a_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tenant_a_own.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&tenant_a_own.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(body["ok"], true);
    assert_eq!(body["bucket"], "probe-bucket");
    assert!(
        mock_state.objects.lock().unwrap().is_empty(),
        "roundtrip probe object must be deleted after test"
    );
}

#[tokio::test]
async fn test_admin_monitoring_endpoints_and_upload_progress_tracking() {
    use stream_core::{
        AdminWorkerRecord, DeletionJobRecord, DeletionJobStatus, ExecutionLogEntry,
        UploadResumptionMeta, UploadSession, VideoAsset, WebhookOutboxEntry, WebhookOutboxStatus,
    };

    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.auth.mode = AuthMode::ApiKey;
    cfg.auth.api_keys = vec![
        ApiKeyEntry {
            key: "adm_mon_key_123456".into(),
            tenant_id: None,
            roles: vec!["admin".into()],
        },
        ApiKeyEntry {
            key: "wr_mon_key_123456".into(),
            tenant_id: Some("tenant-a".into()),
            roles: vec!["writer".into()],
        },
    ];
    let (state, meta, _) = setup_ops_state(&dir, cfg).await;
    let app = build_router(state.clone(), None);
    let admin_app = build_admin_router(state, None);

    let now = Utc::now();
    let mut video = VideoAsset::new_vod(
        "vid_api_mon",
        Some("4K Demo".into()),
        Some("4k-demo.mp4".into()),
        None,
    );
    video.tenant_id = Some("tenant-a".into());
    let upload = UploadSession {
        id: "up_api_mon".into(),
        video_id: "vid_api_mon".into(),
        target_key: "videos/vid_api_mon/raw/source.mp4".into(),
        storage_upload_id: None,
        total_bytes: 10_000,
        received_bytes: 0,
        completed: false,
        created_at: now,
        updated_at: now,
    };
    meta.create_video(&video, &upload).await.unwrap();
    meta.save_upload_resumption_meta(&UploadResumptionMeta {
        upload_id: "up_api_mon".into(),
        tenant_id: Some("tenant-a".into()),
        upload_fingerprint: Some("fp_mon".into()),
        upload_strategy: "multipart_presigned".into(),
        multipart_upload_id: Some("mp_mon_1".into()),
        last_activity_at: now,
        expires_at: now + chrono::Duration::hours(24),
    })
    .await
    .unwrap();

    // 1. Report upload progress via public endpoint
    let prog_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/uploads/up_api_mon/progress")
                .header("x-api-key", "wr_mon_key_123456")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "received_bytes": 4200,
                        "stage_detail": "uploading_part_2"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let prog_status = prog_resp.status();
    let prog_bytes = prog_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        prog_status,
        StatusCode::OK,
        "unexpected progress status: {}",
        String::from_utf8_lossy(&prog_bytes)
    );
    let prog_json: Value = serde_json::from_slice(&prog_bytes).unwrap();
    assert_eq!(prog_json["received_bytes"], 4200);
    assert_eq!(prog_json["progress_pct"], 42);

    // 2. Seed stage timing, worker heartbeat, execution log, deletion dead-letter, and failed outbox
    meta.record_video_stage_timing("vid_api_mon", "transcode", 4321, now)
        .await
        .unwrap();
    meta.upsert_worker_heartbeat(&AdminWorkerRecord {
        worker_id: "wrk-api-mon".into(),
        hostname: "node-1".into(),
        server_mode: "worker".into(),
        executor_kind: "embedded".into(),
        accel: "cpu".into(),
        active_jobs: 1,
        max_concurrent_jobs: 4,
        free_staging_bytes: 20_000_000,
        total_staging_bytes: 40_000_000,
        last_heartbeat_at: now,
        started_at: now - chrono::Duration::minutes(5),
        is_stale: false,
    })
    .await
    .unwrap();
    meta.append_execution_log(&ExecutionLogEntry {
        id: "log_api_mon".into(),
        occurred_at: now,
        level: "ERROR".into(),
        component: "worker".into(),
        target: "stream_worker::transcoder".into(),
        video_id: Some("vid_api_mon".into()),
        job_id: None,
        upload_id: Some("up_api_mon".into()),
        worker_id: Some("wrk-api-mon".into()),
        stage: Some("transcode".into()),
        message: "simulated worker error".into(),
        details_json: None,
    })
    .await
    .unwrap();

    // Seed deletion & outbox on a second video so we don't mutate vid_api_mon yet
    let mut video2 = VideoAsset::new_vod("vid_api_del", Some("Del Demo".into()), None, None);
    video2.tenant_id = Some("tenant-a".into());
    let upload2 = UploadSession {
        id: "up_api_del".into(),
        video_id: "vid_api_del".into(),
        target_key: "videos/vid_api_del/raw/source.mp4".into(),
        storage_upload_id: None,
        total_bytes: 500,
        received_bytes: 500,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    meta.create_video(&video2, &upload2).await.unwrap();
    meta.enqueue_video_deletion(&DeletionJobRecord {
        id: "del_api_mon".into(),
        video_id: "vid_api_del".into(),
        tenant_id: Some("tenant-a".into()),
        storage_location: "local".into(),
        upload_id: None,
        multipart_upload_id: None,
        status: DeletionJobStatus::Pending,
        attempts: 0,
        next_retry_at: now,
        last_error: None,
        reclaimed_bytes: 0,
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();
    meta.dead_letter_deletion_job("del_api_mon", "boom", now)
        .await
        .unwrap();
    meta.enqueue_webhook_outbox(&WebhookOutboxEntry {
        id: "out_api_mon".into(),
        video_id: "vid_api_del".into(),
        event_type: "video.failed".into(),
        target_url: "https://example.test/wh".into(),
        payload_json: "{}".into(),
        status: WebhookOutboxStatus::DeadLetter,
        attempts: 8,
        max_attempts: 8,
        next_attempt_at: now,
        lease_token: None,
        last_error: Some("500".into()),
        created_at: now,
        updated_at: now,
    })
    .await
    .unwrap();

    // 3. Query all admin inspection routes
    let get_json = |uri: &'static str| {
        let router = admin_app.clone();
        async move {
            let r = router
                .oneshot(
                    Request::builder()
                        .uri(uri)
                        .header("x-api-key", "adm_mon_key_123456")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK, "GET {uri}");
            serde_json::from_slice::<Value>(&r.into_body().collect().await.unwrap().to_bytes())
                .unwrap()
        }
    };

    let uploads_j = get_json("/v1/admin/uploads?status=active").await;
    assert_eq!(uploads_j.as_array().unwrap().len(), 1);
    assert_eq!(uploads_j[0]["progress_pct"], 42);

    let videos_j = get_json("/v1/admin/videos").await;
    assert!(videos_j
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v["id"] == "vid_api_mon"));

    let timeline_j = get_json("/v1/admin/videos/vid_api_mon/timeline").await;
    assert_eq!(timeline_j["stage_timings"]["transcode"], 4321);
    assert_eq!(timeline_j["logs"].as_array().unwrap().len(), 1);

    let workers_j = get_json("/v1/admin/workers").await;
    assert_eq!(workers_j[0]["worker_id"], "wrk-api-mon");

    let dels_j = get_json("/v1/admin/deletions?status=dead_letter").await;
    assert_eq!(dels_j[0]["id"], "del_api_mon");

    let outbox_j = get_json("/v1/admin/webhooks/outbox?status=failed").await;
    assert_eq!(outbox_j[0]["id"], "out_api_mon");

    let diag_j = get_json("/v1/diagnostics/logs?video_id=vid_api_mon&level=error").await;
    assert_eq!(diag_j["execution_logs"].as_array().unwrap().len(), 1);
    assert!(diag_j["logs"][0]["message"]
        .as_str()
        .unwrap()
        .contains("simulated worker error"));

    // 3b. RBAC enforcement: non-admin writer gets 403 and unauthenticated gets 401 across ALL 6 new admin GET endpoints
    for guarded_uri in [
        "/v1/admin/uploads",
        "/v1/admin/videos",
        "/v1/admin/videos/vid_api_mon/timeline",
        "/v1/admin/workers",
        "/v1/admin/deletions",
        "/v1/admin/webhooks/outbox",
    ] {
        let forbidden = admin_app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(guarded_uri)
                    .header("x-api-key", "wr_mon_key_123456")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            forbidden.status(),
            StatusCode::FORBIDDEN,
            "writer should be denied GET {guarded_uri}"
        );

        let unauth = admin_app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(guarded_uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            unauth.status(),
            StatusCode::UNAUTHORIZED,
            "unauthenticated should be denied GET {guarded_uri}"
        );
    }

    // 4. Operator actions: retry deletion, replay outbox, abort upload
    let retry_del = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/deletions/del_api_mon/retry")
                .header("x-api-key", "adm_mon_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retry_del.status(), StatusCode::OK);

    let replay_out = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/webhooks/outbox/out_api_mon/replay")
                .header("x-api-key", "adm_mon_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay_out.status(), StatusCode::OK);

    let abort_up = admin_app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/uploads/up_api_mon/abort")
                .header("x-api-key", "adm_mon_key_123456")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(abort_up.status(), StatusCode::OK);
    let aborted_video = meta.get_video("vid_api_mon").await.unwrap();
    assert_eq!(aborted_video.status, stream_core::VideoStatus::Deleting);
}

#[tokio::test]
async fn admin_overview_aggregates_staging_pressure_from_worker_heartbeats_in_api_mode() {
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.server.mode = stream_core::ServerMode::Api;
    cfg.security.protect_admin_routes = true;
    cfg.security.admin_bootstrap_token = Some("ops-worker-hb-secret-123".into());
    cfg.transcoder.min_free_staging_bytes = 1_000_000_000;

    let (_state, metadata, app) = setup_ops_state(&dir, cfg).await;
    let now = Utc::now();

    // 1. In ServerMode::Api with no active workers, staging_pressure_active stays false.
    let resp_none = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/overview")
                .header("x-admin-token", "ops-worker-hb-secret-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_none.status(), StatusCode::OK);
    let ov_none: AdminOverviewSnapshot =
        serde_json::from_slice(&resp_none.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(!ov_none.staging_pressure_active);

    // 2. Active worker reporting low staging space triggers staging_pressure_active.
    metadata
        .upsert_worker_heartbeat(&stream_core::AdminWorkerRecord {
            worker_id: "w-low-disk".into(),
            hostname: "worker-1".into(),
            server_mode: "worker".into(),
            executor_kind: "embedded".into(),
            accel: "cpu".into(),
            active_jobs: 1,
            max_concurrent_jobs: 2,
            free_staging_bytes: 500_000,
            total_staging_bytes: 10_000_000_000,
            last_heartbeat_at: now,
            started_at: now,
            is_stale: false,
        })
        .await
        .unwrap();

    let resp_low = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/overview")
                .header("x-admin-token", "ops-worker-hb-secret-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_low.status(), StatusCode::OK);
    let ov_low: AdminOverviewSnapshot =
        serde_json::from_slice(&resp_low.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(ov_low.staging_pressure_active);

    // 3. Healthy worker heartbeat clears staging_pressure_active.
    metadata
        .upsert_worker_heartbeat(&stream_core::AdminWorkerRecord {
            worker_id: "w-low-disk".into(),
            hostname: "worker-1".into(),
            server_mode: "worker".into(),
            executor_kind: "embedded".into(),
            accel: "cpu".into(),
            active_jobs: 0,
            max_concurrent_jobs: 2,
            free_staging_bytes: 5_000_000_000,
            total_staging_bytes: 10_000_000_000,
            last_heartbeat_at: Utc::now(),
            started_at: now,
            is_stale: false,
        })
        .await
        .unwrap();

    let resp_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/overview")
                .header("x-admin-token", "ops-worker-hb-secret-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_ok.status(), StatusCode::OK);
    let ov_ok: AdminOverviewSnapshot =
        serde_json::from_slice(&resp_ok.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(!ov_ok.staging_pressure_active);

    // 4. Stale low-disk worker heartbeat does NOT trigger pressure once stale, while a second
    //    fresh low-disk worker alongside a healthy worker DOES trigger pressure.
    metadata
        .upsert_worker_heartbeat(&stream_core::AdminWorkerRecord {
            worker_id: "w-stale-low".into(),
            hostname: "worker-stale".into(),
            server_mode: "worker-once".into(),
            executor_kind: "worker-once".into(),
            accel: "cpu".into(),
            active_jobs: 1,
            max_concurrent_jobs: 1,
            free_staging_bytes: 100_000,
            total_staging_bytes: 10_000_000_000,
            last_heartbeat_at: now - chrono::Duration::seconds(180),
            started_at: now - chrono::Duration::seconds(240),
            is_stale: true,
        })
        .await
        .unwrap();

    let resp_stale_ignored = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/overview")
                .header("x-admin-token", "ops-worker-hb-secret-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_stale_ignored.status(), StatusCode::OK);
    let ov_stale_ignored: AdminOverviewSnapshot = serde_json::from_slice(
        &resp_stale_ignored
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert!(!ov_stale_ignored.staging_pressure_active);

    metadata
        .upsert_worker_heartbeat(&stream_core::AdminWorkerRecord {
            worker_id: "w-fresh-low".into(),
            hostname: "worker-fresh-low".into(),
            server_mode: "worker-once".into(),
            executor_kind: "worker-once".into(),
            accel: "cpu".into(),
            active_jobs: 1,
            max_concurrent_jobs: 1,
            free_staging_bytes: 250_000,
            total_staging_bytes: 10_000_000_000,
            last_heartbeat_at: Utc::now(),
            started_at: Utc::now(),
            is_stale: false,
        })
        .await
        .unwrap();

    let resp_mixed = app
        .oneshot(
            Request::builder()
                .uri("/v1/admin/overview")
                .header("x-admin-token", "ops-worker-hb-secret-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_mixed.status(), StatusCode::OK);
    let ov_mixed: AdminOverviewSnapshot =
        serde_json::from_slice(&resp_mixed.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert!(ov_mixed.staging_pressure_active);
}

#[tokio::test]
async fn blueprints_generate_valid_zero_secret_three_plane_and_custom_worker_targets() {
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.security.protect_admin_routes = true;
    cfg.security.admin_bootstrap_token = Some("SUPER_SECRET_3P_BOOTSTRAP_TOKEN".into());
    cfg.auth.mode = AuthMode::Jwt;
    cfg.auth.jwt_hs256_secret = Some("SUPER_SECRET_3P_JWT_HS256_KEY_0123456789ABCDEF".into());
    cfg.auth.playback_signing_secret =
        Some("SUPER_SECRET_3P_PLAYBACK_SIGNING_KEY_0123456789".into());
    cfg.storage.redirect_segments_to_public_url = true;
    cfg.transcoder.profiles = vec!["360p".into(), "720p".into(), "1080p".into()];
    cfg.transcoder.distributed_chunking = true;
    cfg.transcoder.distributed_split_min_secs = 180;
    cfg.transcoder.max_fps = Some(60);

    let (_state, _metadata, app) = setup_ops_state(&dir, cfg).await;

    let forbidden = [
        "SUPER_SECRET_3P_BOOTSTRAP_TOKEN",
        "SUPER_SECRET_3P_JWT_HS256_KEY_0123456789ABCDEF",
        "SUPER_SECRET_3P_PLAYBACK_SIGNING_KEY_0123456789",
    ];
    let assert_no_secrets = |label: &str, text: &str| {
        for s in forbidden {
            assert!(!text.contains(s), "{label} leaked secret '{s}':\n{text}");
        }
    };

    // 1. three-plane-ecs
    let ecs_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/three-plane-ecs?db=postgres&playback_image=ghcr.io/acme/playback:v2")
                .header("x-admin-token", "SUPER_SECRET_3P_BOOTSTRAP_TOKEN")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ecs_resp.status(), StatusCode::OK);
    let ecs_raw = String::from_utf8(
        ecs_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_no_secrets("three-plane-ecs", &ecs_raw);
    let ecs_json: Value = serde_json::from_str(&ecs_raw).unwrap();
    assert_eq!(ecs_json["target"], "three-plane-ecs");
    let ecs_doc: Value = serde_json::from_str(ecs_json["content"].as_str().unwrap()).unwrap();
    assert_eq!(
        ecs_doc["control_plane_task_definition"]["family"],
        "stream-control-plane"
    );
    assert_eq!(
        ecs_doc["playback_task_definition"]["containerDefinitions"][0]["image"],
        "ghcr.io/acme/playback:v2"
    );
    assert_eq!(ecs_doc["worker_task_definition"]["family"], "stream-worker");
    assert_eq!(
        ecs_doc["manifest_v1alpha2_example"]["api_version"],
        "streamstudio.io/v1alpha2"
    );
    // Default local KMS & sql queue must NOT emit STREAM_KMS__ENDPOINT / STREAM_QUEUE__REDIS_URL;
    // hardened control-plane & playback must include CORS/rate-limit env vars and /tmp mountPoints.
    assert!(
        !ecs_raw.contains("STREAM_KMS__ENDPOINT") && !ecs_raw.contains("STREAM_QUEUE__REDIS_URL"),
        "default local KMS and sql queue must omit STREAM_KMS__ENDPOINT and STREAM_QUEUE__REDIS_URL:\n{ecs_raw}"
    );
    assert!(ecs_raw.contains("STREAM_SERVER__CORS_ALLOWED_ORIGINS"));
    assert!(ecs_raw.contains("STREAM_SERVER__RATE_LIMIT_RPS"));
    let cp_mounts = ecs_doc["control_plane_task_definition"]["containerDefinitions"][0]
        ["mountPoints"]
        .as_array()
        .unwrap();
    assert!(cp_mounts.iter().any(|m| m["containerPath"] == "/tmp"));
    let pb_mounts = ecs_doc["playback_task_definition"]["containerDefinitions"][0]["mountPoints"]
        .as_array()
        .unwrap();
    assert!(pb_mounts.iter().any(|m| m["containerPath"] == "/tmp"));
    let wk_mounts = ecs_doc["worker_task_definition"]["containerDefinitions"][0]["mountPoints"]
        .as_array()
        .unwrap();
    assert!(wk_mounts.iter().any(|m| m["containerPath"] == "/tmp"));
    assert!(wk_mounts.iter().any(|m| m["containerPath"] == "/data/tmp"));

    // 2. three-plane-eks
    let eks_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/three-plane-eks?db=postgres")
                .header("x-admin-token", "SUPER_SECRET_3P_BOOTSTRAP_TOKEN")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(eks_resp.status(), StatusCode::OK);
    let eks_raw = String::from_utf8(
        eks_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_no_secrets("three-plane-eks", &eks_raw);
    let eks_json: Value = serde_json::from_str(&eks_raw).unwrap();
    let eks_content = eks_json["content"].as_str().unwrap();
    let eks_docs: Vec<serde_yaml::Value> = serde_yaml::Deserializer::from_str(eks_content)
        .map(|doc| serde::Deserialize::deserialize(doc).expect("valid three-plane-eks YAML"))
        .collect();
    assert!(eks_docs.len() >= 5);
    assert!(eks_content.contains("stream-control-plane"));
    assert!(eks_content.contains("stream-playback"));
    assert!(eks_content.contains("stream-worker-scaledjob"));
    assert!(eks_content.contains("readOnlyRootFilesystem"));
    assert!(!eks_content.contains("STREAM_KMS__ENDPOINT"));
    assert!(!eks_content.contains("STREAM_QUEUE__REDIS_URL"));
    assert!(eks_content.contains("STREAM_SERVER__CORS_ALLOWED_ORIGINS"));
    assert!(eks_content.contains("STREAM_SERVER__RATE_LIMIT_RPS"));

    // three-plane-eks?db=sqlite mounts /data emptyDir cleanly
    let eks_sqlite_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/three-plane-eks?db=sqlite")
                .header("x-admin-token", "SUPER_SECRET_3P_BOOTSTRAP_TOKEN")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(eks_sqlite_resp.status(), StatusCode::OK);
    let eks_sqlite_json: Value = serde_json::from_slice(
        &eks_sqlite_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert!(eks_sqlite_json["content"]
        .as_str()
        .unwrap()
        .contains("mountPath: /data"));

    // 3. three-plane-compose
    let comp_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/three-plane-compose?db=postgres")
                .header("x-admin-token", "SUPER_SECRET_3P_BOOTSTRAP_TOKEN")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(comp_resp.status(), StatusCode::OK);
    let comp_raw = String::from_utf8(
        comp_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_no_secrets("three-plane-compose", &comp_raw);
    let comp_json: Value = serde_json::from_str(&comp_raw).unwrap();
    let comp_content = comp_json["content"].as_str().unwrap();
    let comp_yaml: serde_yaml::Value = serde_yaml::from_str(comp_content).unwrap();
    let svcs = comp_yaml["services"].as_mapping().unwrap();
    assert!(svcs.contains_key("postgres"));
    assert!(svcs.contains_key("control-plane"));
    assert!(svcs.contains_key("playback"));
    assert!(svcs.contains_key("worker"));
    assert_eq!(svcs["control-plane"]["read_only"].as_bool(), Some(true));
    assert_eq!(
        svcs["playback"]["build"]["target"].as_str(),
        Some("playback")
    );
    assert_eq!(svcs["worker"]["build"]["target"].as_str(), Some("worker"));
    assert!(!comp_content.contains("STREAM_KMS__ENDPOINT"));
    assert!(!comp_content.contains("STREAM_QUEUE__REDIS_URL"));
    assert!(comp_content.contains("STREAM_SERVER__CORS_ALLOWED_ORIGINS"));
    assert!(comp_content.contains("STREAM_SERVER__RATE_LIMIT_RPS"));

    // Verify http_bridge + vault_transit + disabled auth_mode emit expected conditional env vars
    let mut cfg2 = AppConfig::default();
    cfg2.security.protect_admin_routes = true;
    cfg2.security.admin_bootstrap_token = Some("SUPER_SECRET_3P_BOOTSTRAP_TOKEN".into());
    cfg2.auth.mode = AuthMode::Disabled;
    cfg2.queue.backend = stream_core::QueueBackendKind::HttpBridge;
    cfg2.kms.provider = stream_core::KmsProviderKind::VaultTransit;
    let dir2 = TempDir::new().unwrap();
    let (_s2, _m2, app2) = setup_ops_state(&dir2, cfg2).await;
    let ecs_vault_resp = app2
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/three-plane-ecs?db=sqlite")
                .header("x-admin-token", "SUPER_SECRET_3P_BOOTSTRAP_TOKEN")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ecs_vault_resp.status(), StatusCode::OK);
    let ecs_vault_json: Value = serde_json::from_slice(
        &ecs_vault_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    let ecs_vault_content = ecs_vault_json["content"].as_str().unwrap();
    let ecs_vault_doc: Value = serde_json::from_str(ecs_vault_content).unwrap();
    assert_eq!(
        ecs_vault_doc["manifest_v1alpha2_example"]["spec"]["job_queue"]["provider"],
        "http_bridge"
    );
    assert!(ecs_vault_content.contains("STREAM_KMS__ENDPOINT"));
    assert!(ecs_vault_content.contains("VAULT_TOKEN"));
    assert!(ecs_vault_content.contains("STREAM_QUEUE__BRIDGE_PUBLISH_URL"));
    assert!(ecs_vault_content.contains("STREAM_SECURITY__ALLOW_UNAUTHENTICATED_INGEST"));
    let ecs_cp_env = ecs_vault_doc["control_plane_task_definition"]["containerDefinitions"][0]
        ["environment"]
        .as_array()
        .unwrap();
    assert!(
        !ecs_cp_env
            .iter()
            .any(|e| e["name"] == "STREAM_SECURITY__ALLOW_UNAUTHENTICATED_ADMIN"),
        "control-plane should require admin bootstrap token rather than ALLOW_UNAUTHENTICATED_ADMIN"
    );
    let ecs_pb_env = ecs_vault_doc["playback_task_definition"]["containerDefinitions"][0]
        ["environment"]
        .as_array()
        .unwrap();
    assert!(
        ecs_pb_env
            .iter()
            .any(|e| e["name"] == "STREAM_SECURITY__ALLOW_UNAUTHENTICATED_ADMIN" && e["value"] == "true"),
        "playback must emit STREAM_SECURITY__ALLOW_UNAUTHENTICATED_ADMIN=true when auth_mode=disabled"
    );
    assert!(
        ecs_vault_doc["control_plane_task_definition"]["containerDefinitions"][0]["mountPoints"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["containerPath"] == "/data")
    );

    let eks_vault_resp = app2
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/three-plane-eks?db=postgres")
                .header("x-admin-token", "SUPER_SECRET_3P_BOOTSTRAP_TOKEN")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(eks_vault_resp.status(), StatusCode::OK);
    let eks_vault_json: Value = serde_json::from_slice(
        &eks_vault_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    let eks_vault_content = eks_vault_json["content"].as_str().unwrap();
    let eks_vault_docs: Vec<serde_yaml::Value> =
        serde_yaml::Deserializer::from_str(eks_vault_content)
            .map(|doc| serde::Deserialize::deserialize(doc).expect("valid eks vault yaml"))
            .collect();
    let eks_cp_doc = eks_vault_docs
        .iter()
        .find(|d| d["kind"] == "Deployment" && d["metadata"]["name"] == "stream-control-plane")
        .unwrap();
    let eks_pb_doc = eks_vault_docs
        .iter()
        .find(|d| d["kind"] == "Deployment" && d["metadata"]["name"] == "stream-playback")
        .unwrap();
    let eks_cp_env = eks_cp_doc["spec"]["template"]["spec"]["containers"][0]["env"]
        .as_sequence()
        .unwrap();
    assert!(eks_cp_env.iter().any(|e| {
        e["name"] == "VAULT_TOKEN"
            && e["valueFrom"]["secretKeyRef"]["name"] == "stream-secrets"
            && e["valueFrom"]["secretKeyRef"]["key"] == "vault-token"
    }));
    let eks_pb_env = eks_pb_doc["spec"]["template"]["spec"]["containers"][0]["env"]
        .as_sequence()
        .unwrap();
    assert!(eks_pb_env.iter().any(|e| {
        e["name"] == "VAULT_TOKEN"
            && e["valueFrom"]["secretKeyRef"]["name"] == "stream-secrets"
            && e["valueFrom"]["secretKeyRef"]["key"] == "vault-token"
    }));
    assert!(eks_pb_env.iter().any(
        |e| e["name"] == "STREAM_SECURITY__ALLOW_UNAUTHENTICATED_ADMIN" && e["value"] == "true"
    ));

    let comp_vault_resp = app2
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/three-plane-compose?db=postgres")
                .header("x-admin-token", "SUPER_SECRET_3P_BOOTSTRAP_TOKEN")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(comp_vault_resp.status(), StatusCode::OK);
    let comp_vault_json: Value = serde_json::from_slice(
        &comp_vault_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    let comp_vault_yaml: serde_yaml::Value =
        serde_yaml::from_str(comp_vault_json["content"].as_str().unwrap()).unwrap();
    assert_eq!(
        comp_vault_yaml["services"]["playback"]["environment"]
            ["STREAM_SECURITY__ALLOW_UNAUTHENTICATED_ADMIN"]
            .as_str(),
        Some("true")
    );
    assert!(comp_vault_yaml["services"]["control-plane"]["environment"]
        .get("STREAM_SECURITY__ALLOW_UNAUTHENTICATED_ADMIN")
        .is_none());

    // 4. external-custom-worker
    let cw_resp = app
        .oneshot(
            Request::builder()
                .uri("/v1/admin/blueprints/external-custom-worker?format=raw")
                .header("x-admin-token", "SUPER_SECRET_3P_BOOTSTRAP_TOKEN")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cw_resp.status(), StatusCode::OK);
    let cw_raw = String::from_utf8(
        cw_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_no_secrets("external-custom-worker", &cw_raw);
    assert!(cw_raw.contains("/v1/internal/workers/jobs/claim"));
    assert!(cw_raw.contains("examples/custom-python-worker/worker.py"));
    assert!(cw_raw.contains("${WORKER_HTTP_HOST}"));
    let cw_expanded = cw_raw.replace("${WORKER_HTTP_HOST}", "worker.example.com");
    let parsed_stream = stream_core::parse_manifest_stream(&cw_expanded).unwrap();
    assert_eq!(parsed_stream.len(), 3);
    assert!(stream_core::validate_manifest_stream(&parsed_stream, false).is_ok());
}
