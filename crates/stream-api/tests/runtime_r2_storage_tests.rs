use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use bytes::Bytes;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use stream_api::{
    build_auth_policy, build_router, AppState, BoundedManifestCache, BoundedReadyStatusCache,
    IdempotencyLockPool, TokenBucketRateLimiter,
};
use stream_core::{
    AllowAllAuthPolicy, AppConfig, AuthConfig, AuthMode, AuthPolicy, CancellationRegistry,
    CoreError, CoreResult, DetectedEncoder, MediaCapabilities, MetadataStore,
    NoopDiagnosticsLogStore, NoopEdgeUrlSigner, NoopJobDispatcher, R2StatusSummary, StorageBackend,
    StorageBackendKind, StorageKeys, StorageResolver, StorageRuntimeStatus, VideoAsset,
    VideoStatus,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{OpenDalStorage, RuntimeStorageResolver};
use tempfile::TempDir;
use tokio::sync::RwLock;
use tower::ServiceExt;

/// Two-root runtime resolver backed by two isolated local OpenDAL directories (`local` + `r2`),
/// simulating EC2 disk and external Cloudflare R2 without needing live internet access.
struct DualBackendTestResolver {
    local: Arc<dyn StorageBackend>,
    r2: Arc<dyn StorageBackend>,
    active_target: RwLock<String>,
}

impl DualBackendTestResolver {
    fn new(
        local: Arc<dyn StorageBackend>,
        r2: Arc<dyn StorageBackend>,
        active_target: &str,
    ) -> Self {
        Self {
            local,
            r2,
            active_target: RwLock::new(active_target.to_string()),
        }
    }
}

#[async_trait]
impl StorageResolver for DualBackendTestResolver {
    fn default_upload_location(&self) -> String {
        self.active_target
            .try_read()
            .map(|g| g.clone())
            .unwrap_or_else(|_| "local".to_string())
    }

    fn resolve(&self, location: &str) -> CoreResult<Arc<dyn StorageBackend>> {
        match location.trim().to_ascii_lowercase().as_str() {
            "" | "local" => Ok(Arc::clone(&self.local)),
            "r2" => Ok(Arc::clone(&self.r2)),
            other => Err(CoreError::Validation(format!(
                "unsupported test storage location '{other}'"
            ))),
        }
    }

    fn status(&self) -> StorageRuntimeStatus {
        let active = self.default_upload_location();
        StorageRuntimeStatus {
            default_backend: "local".to_string(),
            active_upload_target: active,
            available_targets: vec!["local".to_string(), "r2".to_string()],
            presigned_targets: vec!["r2".to_string()],
            r2: R2StatusSummary {
                configured: true,
                bucket: Some("r2-test-bucket".to_string()),
                endpoint: Some("https://acct.r2.cloudflarestorage.com".to_string()),
                region: Some("auto".to_string()),
                public_base_url: None,
                access_key_id_masked: Some("AKIA...WXYZ".to_string()),
                delete_raw_after_ready: false,
                last_verified_at: None,
            },
        }
    }

    async fn set_active_upload_target(&self, target: &str) -> CoreResult<StorageRuntimeStatus> {
        let norm = target.trim().to_ascii_lowercase();
        if norm != "local" && norm != "r2" {
            return Err(CoreError::Validation(format!("invalid target '{norm}'")));
        }
        *self.active_target.write().await = norm;
        Ok(self.status())
    }
}

async fn read_json(resp: axum::response::Response) -> (StatusCode, Value) {
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

#[tokio::test]
async fn storage_control_routes_mask_secrets_reject_ssrf_and_enforce_admin_role() {
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig::default();
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("local").to_string_lossy().into_owned();
    cfg.auth = AuthConfig {
        mode: AuthMode::ApiKey,
        api_keys: vec![
            stream_core::ApiKeyEntry {
                key: "admin-key".to_string(),
                tenant_id: None,
                roles: vec!["admin".to_string()],
            },
            stream_core::ApiKeyEntry {
                key: "operator-key".to_string(),
                tenant_id: None,
                roles: vec!["operator".to_string()],
            },
            stream_core::ApiKeyEntry {
                key: "tenant-key".to_string(),
                tenant_id: Some("acme".to_string()),
                roles: vec![],
            },
        ],
        ..AuthConfig::default()
    };

    let local_op = Arc::new(OpenDalStorage::from_config(&cfg.storage).await.unwrap());
    let local_backend: Arc<dyn StorageBackend> = Arc::clone(&local_op) as Arc<dyn StorageBackend>;
    let resolver = Arc::new(
        RuntimeStorageResolver::new(
            StorageBackendKind::Local,
            Arc::clone(&local_backend),
            Some(dir.path().join("r2-runtime.json")),
        )
        .await,
    );

    let db = SqliteMetadataStore::connect_and_migrate(&format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("meta.sqlite").display()
    ))
    .await
    .unwrap();
    let queue = Arc::new(SqliteJobQueue::new(db.pool().clone()));
    let metadata: Arc<dyn MetadataStore> = Arc::new(db);
    let auth: Arc<dyn AuthPolicy> = build_auth_policy(&cfg.auth).unwrap();

    let state = AppState {
        config: cfg.clone(),
        storage: local_backend,
        storage_resolver: resolver,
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
            encoder: DetectedEncoder::Libx264,
            supports_hw_scale: false,
        },
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: None,
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let router = build_router(state, None);

    // Tenant-scoped unprivileged key is rejected on cluster /v1/storage/status (403);
    // cluster-global operator can inspect sanitized targets without admin R2 secrets.
    let tenant_status_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/storage/status")
                .header(header::AUTHORIZATION, "Bearer tenant-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tenant_status_resp.status(), StatusCode::FORBIDDEN);

    let status_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/storage/status")
                .header(header::AUTHORIZATION, "Bearer operator-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status_code, status_json) = read_json(status_resp).await;
    assert_eq!(status_code, StatusCode::OK);
    assert_eq!(status_json["default_backend"], "local");
    assert_eq!(status_json["active_upload_target"], "local");
    assert_eq!(status_json["r2"]["configured"], false);

    let forbidden_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/r2/test")
                .header(header::AUTHORIZATION, "Bearer tenant-key")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "account_id": "acct123",
                        "bucket": "vid-bkt",
                        "access_key_id": "AKIA1234567890",
                        "secret_access_key": "secret1234567890"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden_resp.status(), StatusCode::FORBIDDEN);

    // Admin request with SSRF endpoint is rejected before making outbound network requests.
    let ssrf_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/storage/r2/test")
                .header(header::AUTHORIZATION, "Bearer admin-key")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "endpoint": "https://127.0.0.1:9000",
                        "bucket": "vid-bkt",
                        "access_key_id": "AKIA1234567890",
                        "secret_access_key": "secret1234567890"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let (ssrf_status, _) = read_json(ssrf_resp).await;
    assert_eq!(ssrf_status, StatusCode::BAD_REQUEST);

    let disconnect_resp = router
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/storage/r2")
                .header(header::AUTHORIZATION, "Bearer admin-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(disconnect_resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn hybrid_storage_routes_existing_local_videos_and_new_r2_videos_independently() {
    let dir = TempDir::new().unwrap();
    let local_root = dir.path().join("ec2-local-storage");
    let r2_root = dir.path().join("cloudflare-r2-storage");

    let mut local_cfg = AppConfig::default();
    local_cfg.storage.backend = StorageBackendKind::Local;
    local_cfg.storage.local_root = local_root.to_string_lossy().into_owned();
    let mut r2_cfg = AppConfig::default();
    r2_cfg.storage.backend = StorageBackendKind::Local;
    r2_cfg.storage.local_root = r2_root.to_string_lossy().into_owned();

    let local_backend: Arc<dyn StorageBackend> = Arc::new(
        OpenDalStorage::from_config(&local_cfg.storage)
            .await
            .unwrap(),
    );
    let r2_backend: Arc<dyn StorageBackend> =
        Arc::new(OpenDalStorage::from_config(&r2_cfg.storage).await.unwrap());
    let resolver = Arc::new(DualBackendTestResolver::new(
        Arc::clone(&local_backend),
        Arc::clone(&r2_backend),
        "r2",
    ));

    let db = SqliteMetadataStore::connect_and_migrate(&format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("meta.sqlite").display()
    ))
    .await
    .unwrap();
    let queue = Arc::new(SqliteJobQueue::new(db.pool().clone()));
    let metadata: Arc<dyn MetadataStore> = Arc::new(db);

    let mut cfg = AppConfig::default();
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = local_root.to_string_lossy().into_owned();
    cfg.auth.allow_public_streams = true;

    let state = AppState {
        config: cfg.clone(),
        storage: Arc::clone(&local_backend),
        storage_resolver: resolver,
        metadata: Arc::clone(&metadata),
        queue,
        auth: Arc::new(AllowAllAuthPolicy),
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus: Arc::new(stream_core::InProcessControlBus::default()),
        runtime_policy: stream_api::RuntimePolicyCache::default(),
        dispatch_bridge: Arc::new(NoopJobDispatcher),
        capabilities: MediaCapabilities {
            ffmpeg_available: true,
            ffprobe_available: true,
            shaka_available: false,
            encoder: DetectedEncoder::Libx264,
            supports_hw_scale: false,
        },
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: None,
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let router = build_router(state, None);

    // 1. Seed a pre-existing EC2 local ready video and verify it plays from local_backend
    // even while active default upload target is "r2".
    let mut legacy_local =
        VideoAsset::new_vod("vid-legacy-ec2", Some("Old EC2 Clip".into()), None, None);
    legacy_local.status = VideoStatus::Ready;
    legacy_local.progress_pct = 100;
    legacy_local.storage_location = "local".to_string();
    let legacy_upload = stream_core::UploadSession {
        id: "up-legacy-ec2".to_string(),
        video_id: "vid-legacy-ec2".to_string(),
        target_key: StorageKeys::raw_source("vid-legacy-ec2", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 5,
        received_bytes: 5,
        completed: true,
        created_at: legacy_local.created_at,
        updated_at: legacy_local.updated_at,
    };
    metadata
        .create_video(&legacy_local, &legacy_upload)
        .await
        .unwrap();
    local_backend
        .put_bytes(
            &StorageKeys::cmaf_master_hls("vid-legacy-ec2").unwrap(),
            Bytes::from_static(
                b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nv_360p/playlist.m3u8\n",
            ),
        )
        .await
        .unwrap();

    let legacy_m3u8 = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-legacy-ec2/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(legacy_m3u8.status(), StatusCode::OK);
    let legacy_body = legacy_m3u8.into_body().collect().await.unwrap().to_bytes();
    assert!(std::str::from_utf8(&legacy_body)
        .unwrap()
        .contains("v_360p/playlist.m3u8"));

    // 2. Create a new upload while default active target is "r2", upload via PUT, and verify
    // raw payload lands exclusively in r2_root (not local_root).
    let payload = b"fake-mp4-r2-bytes";
    let create_r2 = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::CONTENT_TYPE, "application/json")
                .header("Upload-Length", payload.len().to_string())
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "title": "New R2 Clip",
                        "filename": "clip.mp4"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let (create_status, created) = read_json(create_r2).await;
    assert_eq!(create_status, StatusCode::CREATED);
    assert_eq!(created["storage_location"], "r2");
    let r2_vid = created["video_id"].as_str().unwrap().to_string();
    let r2_up_url = created["upload_url"].as_str().unwrap().to_string();

    let put_r2 = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(&r2_up_url)
                .header(header::CONTENT_LENGTH, payload.len().to_string())
                .body(Body::from(&payload[..]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_r2.status(), StatusCode::OK);

    let raw_key = StorageKeys::raw_source(&r2_vid, "mp4").unwrap();
    assert!(r2_backend.stat(&raw_key).await.is_ok());
    assert!(local_backend.stat(&raw_key).await.is_err());

    // 3. Explicit override storage_target="local" routes upload to local_backend even while active="r2".
    let create_local_override = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::CONTENT_TYPE, "application/json")
                .header("Upload-Length", payload.len().to_string())
                .body(Body::from(
                    serde_json::to_vec(&json!({
                        "title": "Pinned EC2 Clip",
                        "filename": "pin.mp4",
                        "storage_target": "local"
                    }))
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let (ov_status, ov_json) = read_json(create_local_override).await;
    assert_eq!(ov_status, StatusCode::CREATED);
    assert_eq!(ov_json["storage_location"], "local");

    // 4. GET /v1/videos catalogs each video's storage_location.
    let list_resp = router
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
    let (list_status, list_json) = read_json(list_resp).await;
    assert_eq!(list_status, StatusCode::OK);
    let list_arr = list_json["videos"].as_array().unwrap();
    let r2_entry = list_arr.iter().find(|v| v["id"] == r2_vid).unwrap();
    let local_entry = list_arr
        .iter()
        .find(|v| v["id"] == "vid-legacy-ec2")
        .unwrap();
    assert_eq!(r2_entry["storage_location"], "r2");
    assert_eq!(local_entry["storage_location"], "local");

    // 5. Mark r2 video Ready in r2_backend and confirm streaming reads from r2_backend only,
    // and delete removes only from r2_backend while leaving vid-legacy-ec2 intact in local_backend.
    metadata
        .transition_video_status(&r2_vid, VideoStatus::Processing, Some(50), None)
        .await
        .unwrap();
    metadata
        .transition_video_status(&r2_vid, VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();
    r2_backend
        .put_bytes(
            &StorageKeys::cmaf_master_hls(&r2_vid).unwrap(),
            Bytes::from_static(
                b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1200000\nv_720p/playlist.m3u8\n",
            ),
        )
        .await
        .unwrap();

    let r2_m3u8 = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/streams/{r2_vid}/master.m3u8"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2_m3u8.status(), StatusCode::OK);

    let del_r2 = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/videos/{r2_vid}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_r2.status(), StatusCode::NO_CONTENT);
    let del_job = metadata
        .claim_next_deletion_job(chrono::Utc::now())
        .await
        .unwrap()
        .expect("expected r2 deletion job");
    assert_eq!(del_job.storage_location, "r2");
    r2_backend
        .delete_prefix_reclaimed_bytes(&StorageKeys::video_root(&del_job.video_id).unwrap())
        .await
        .unwrap();
    metadata
        .complete_deletion_job(&del_job.id, &del_job.video_id, 0, chrono::Utc::now())
        .await
        .unwrap();
    assert!(r2_backend.stat(&raw_key).await.is_err());
    assert!(local_backend
        .stat(&StorageKeys::cmaf_master_hls("vid-legacy-ec2").unwrap())
        .await
        .is_ok());
}

#[tokio::test]
async fn processing_202_and_video_detail_expose_stage_detail_and_presigned_targets() {
    let dir = TempDir::new().unwrap();
    let local_root = dir.path().join("local");
    let r2_root = dir.path().join("r2");

    let mut local_cfg = AppConfig::default();
    local_cfg.storage.backend = StorageBackendKind::Local;
    local_cfg.storage.local_root = local_root.to_string_lossy().into_owned();
    let mut r2_cfg = AppConfig::default();
    r2_cfg.storage.backend = StorageBackendKind::Local;
    r2_cfg.storage.local_root = r2_root.to_string_lossy().into_owned();

    let local_backend: Arc<dyn StorageBackend> = Arc::new(
        OpenDalStorage::from_config(&local_cfg.storage)
            .await
            .unwrap(),
    );
    let r2_backend: Arc<dyn StorageBackend> =
        Arc::new(OpenDalStorage::from_config(&r2_cfg.storage).await.unwrap());
    let resolver = Arc::new(DualBackendTestResolver::new(
        Arc::clone(&local_backend),
        r2_backend,
        "r2",
    ));

    let db = SqliteMetadataStore::connect_and_migrate(&format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("meta.sqlite").display()
    ))
    .await
    .unwrap();
    let queue = Arc::new(SqliteJobQueue::new(db.pool().clone()));
    let metadata: Arc<dyn MetadataStore> = Arc::new(db);

    let mut cfg = AppConfig::default();
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = local_root.to_string_lossy().into_owned();
    cfg.auth.allow_public_streams = true;

    let state = AppState {
        config: cfg.clone(),
        storage: local_backend,
        storage_resolver: resolver,
        metadata: Arc::clone(&metadata),
        queue,
        auth: Arc::new(AllowAllAuthPolicy),
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus: Arc::new(stream_core::InProcessControlBus::default()),
        runtime_policy: stream_api::RuntimePolicyCache::default(),
        dispatch_bridge: Arc::new(NoopJobDispatcher),
        capabilities: MediaCapabilities {
            ffmpeg_available: true,
            ffprobe_available: true,
            shaka_available: false,
            encoder: DetectedEncoder::Libx264,
            supports_hw_scale: false,
        },
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: None,
        metrics: Arc::new(stream_core::NoopMetricsRecorder),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let router = build_router(state, None);

    let storage_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/storage/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (st_code, st_json) = read_json(storage_resp).await;
    assert_eq!(st_code, StatusCode::OK);
    assert_eq!(st_json["presigned_targets"], json!(["r2"]));

    let asset = VideoAsset::new_vod("vid-stage", Some("Stage Test".into()), None, None);
    let upload = stream_core::UploadSession {
        id: "up-stage".to_string(),
        video_id: "vid-stage".to_string(),
        target_key: StorageKeys::raw_source("vid-stage", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 10,
        received_bytes: 10,
        completed: true,
        created_at: asset.created_at,
        updated_at: asset.updated_at,
    };
    metadata.create_video(&asset, &upload).await.unwrap();
    metadata
        .transition_video_status("vid-stage", VideoStatus::Queued, Some(0), None)
        .await
        .unwrap();
    metadata
        .transition_video_status("vid-stage", VideoStatus::Processing, Some(0), None)
        .await
        .unwrap();
    metadata
        .set_video_stage_progress("vid-stage", 7, Some("downloading_source"))
        .await
        .unwrap();

    let resp_202 = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-stage/master.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (code_202, json_202) = read_json(resp_202).await;
    assert_eq!(code_202, StatusCode::ACCEPTED);
    assert_eq!(json_202["progress_pct"], 7);
    assert_eq!(json_202["stage_detail"], "downloading_source");

    let resp_meta = router
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/videos/vid-stage")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (code_meta, json_meta) = read_json(resp_meta).await;
    assert_eq!(code_meta, StatusCode::OK);
    assert_eq!(json_meta["progress_pct"], 7);
    assert_eq!(json_meta["stage_detail"], "downloading_source");
}
