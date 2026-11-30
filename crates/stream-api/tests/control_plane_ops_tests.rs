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
    build_auth_policy, build_router, AppState, BoundedManifestCache, BoundedReadyStatusCache,
    IdempotencyLockPool, PrometheusMetricsRecorder, TokenBucketRateLimiter,
};
use stream_core::{
    AdminOverviewSnapshot, ApiKeyEntry, AppConfig, AuthMode, ClusterEvent, ComputeDispatchRequest,
    DiagnosticLogEntry, DiagnosticsLogStore, InProcessControlBus, MetadataStore,
    NoopDiagnosticsLogStore, NoopEdgeUrlSigner, PlaybackProbeReport, RuntimeR2Config, SecretCipher,
    StorageBackendKind, StorageProfileRecord, StorageResolver, UploadSession, VideoAsset,
    VideoStatus,
};
use stream_media::MediaCapabilities;
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{
    ClusterStorageResolver, LocalAesGcmCipher, OpenDalStorage, RuntimeStorageResolver,
};
use stream_worker::{CancellationRegistry, ComputeDispatchBridge};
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
