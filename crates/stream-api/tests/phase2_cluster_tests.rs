use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use chrono::Utc;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use stream_api::{
    build_auth_policy, build_router, spawn_api_control_bus_listener, AppState,
    BoundedManifestCache, BoundedReadyStatusCache, IdempotencyLockPool, PrometheusMetricsRecorder,
    TokenBucketRateLimiter,
};
use stream_core::{
    AllowAllAuthPolicy, ApiKeyEntry, AppConfig, AuthConfig, AuthMode, CachedManifest,
    CancellationRegistry, ClusterControlBus, CoreError, InProcessControlBus, ManifestCacheKey,
    ManifestMode, MediaCapabilities, MetadataStore, NoopDiagnosticsLogStore, NoopEdgeUrlSigner,
    NoopJobDispatcher, ReadyVideoSummary, SourceType, StorageBackendKind, StorageResolver,
    UploadSession, VideoAsset, VideoStatus,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{ClusterStorageResolver, LocalAesGcmCipher, OpenDalStorage};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

/// Minimal HTTP/1.1 in-memory S3 mock server supporting OpenDAL `PUT`, `GET`, `HEAD`, and `DELETE`.
async fn spawn_mock_s3_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let store: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut tmp = [0u8; 2048];
                let header_end = loop {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };
                let header_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let mut lines = header_str.split("\r\n");
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let raw_path = parts.next().unwrap_or("/");
                let (path, query_str) = raw_path.split_once('?').unwrap_or((raw_path, ""));
                let path = path.to_string();

                let mut content_len: usize = 0;
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.trim().eq_ignore_ascii_case("content-length") {
                            content_len = v.trim().parse().unwrap_or(0);
                        }
                    }
                }
                while buf.len() < header_end + content_len {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = if content_len > 0 && buf.len() >= header_end + content_len {
                    buf[header_end..header_end + content_len].to_vec()
                } else {
                    Vec::new()
                };

                let response_bytes = match method {
                    "PUT" => {
                        store.lock().unwrap().insert(path, body);
                        b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nETag: \"mock-etag\"\r\nConnection: close\r\n\r\n".to_vec()
                    }
                    "GET" if query_str.contains("list-type=2") || query_str.contains("prefix=") => {
                        let xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>shared-bucket</Name><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>";
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
                            xml.len()
                        )
                        .into_bytes()
                    }
                    "GET" => {
                        let data = store.lock().unwrap().get(&path).cloned();
                        if let Some(d) = data {
                            let mut resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"mock-etag\"\r\nConnection: close\r\n\r\n",
                                d.len()
                            )
                            .into_bytes();
                            resp.extend_from_slice(&d);
                            resp
                        } else {
                            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
                        }
                    }
                    "HEAD" => {
                        let len_opt = store.lock().unwrap().get(&path).map(|v| v.len());
                        if let Some(len) = len_opt {
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {len}\r\nETag: \"mock-etag\"\r\nConnection: close\r\n\r\n"
                            )
                            .into_bytes()
                        } else {
                            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
                        }
                    }
                    "DELETE" => {
                        store.lock().unwrap().remove(&path);
                        b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
                    }
                    _ => b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
                };
                let _ = stream.write_all(&response_bytes).await;
            });
        }
    });

    format!("http://{addr}")
}

async fn make_cluster_node(
    dir: &TempDir,
    db_url: &str,
    cipher: Arc<LocalAesGcmCipher>,
    bus: Arc<dyn ClusterControlBus>,
    auth_cfg: Option<AuthConfig>,
    local_root_name: &str,
) -> (AppState, axum::Router, Arc<ClusterStorageResolver>) {
    let mut cfg = AppConfig::default();
    cfg.storage.local_root = dir
        .path()
        .join(local_root_name)
        .to_string_lossy()
        .into_owned();
    cfg.webhooks.allow_private_urls = true;
    if let Some(auth) = auth_cfg {
        cfg.auth = auth;
    }

    let metadata = Arc::new(
        SqliteMetadataStore::connect_and_migrate(db_url)
            .await
            .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(metadata.pool().clone()));
    let primary = Arc::new(OpenDalStorage::from_config(&cfg.storage).await.unwrap());
    let resolver = Arc::new(
        ClusterStorageResolver::new(
            StorageBackendKind::Local,
            primary.clone(),
            metadata.clone(),
            cipher,
            Some(Arc::clone(&bus)),
            None,
            true,
            false,
        )
        .await
        .unwrap(),
    );
    let auth = build_auth_policy(&cfg.auth).unwrap_or_else(|_| Arc::new(AllowAllAuthPolicy));
    let state = AppState {
        config: cfg.clone(),
        storage: primary,
        storage_resolver: resolver.clone(),
        metadata,
        queue,
        auth,
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus: bus,
        runtime_policy: stream_api::RuntimePolicyCache::from_config(&cfg),
        dispatch_bridge: Arc::new(NoopJobDispatcher),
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
    let router = build_router(state.clone(), None);
    (state, router, resolver)
}

#[tokio::test]
async fn two_pod_split_shares_storage_profiles_and_propagates_cancel_and_cache_eviction() {
    let s3_endpoint = spawn_mock_s3_server().await;
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("cluster.db");
    let db_url = format!("sqlite://{}?mode=rwc", db_path.display());

    let cipher = Arc::new(LocalAesGcmCipher::from_key_bytes("cluster-key", [11u8; 32]));
    let bus: Arc<dyn ClusterControlBus> = Arc::new(InProcessControlBus::default());
    let shutdown = CancellationToken::new();

    let (_node_a_state, node_a_app, _) = make_cluster_node(
        &dir,
        &db_url,
        Arc::clone(&cipher),
        Arc::clone(&bus),
        None,
        "pod_a_local",
    )
    .await;
    let (node_b_state, _node_b_app, node_b_resolver) = make_cluster_node(
        &dir,
        &db_url,
        Arc::clone(&cipher),
        Arc::clone(&bus),
        None,
        "pod_b_local",
    )
    .await;
    let listener_handle = spawn_api_control_bus_listener(&node_b_state, shutdown.clone());

    // Initially neither pod knows about "cluster-r2".
    assert!(node_b_resolver.resolve("cluster-r2").is_err());

    // API Pod A attaches "cluster-r2" in the shared DB + emits ClusterEvent::StorageProfileChanged.
    let put_resp = node_a_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/v1/storage/profiles/cluster-r2")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "provider": "r2",
                        "endpoint": s3_endpoint,
                        "bucket": "shared-bucket",
                        "region": "auto",
                        "access_key_id": "AKIA_CLUSTER_1",
                        "secret_access_key": "CLUSTER_SECRET_NEVER_PLAINTEXT",
                        "is_default_upload": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);

    // Yield briefly for Pod B's control-bus listener to hot-reload without restart.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(node_b_resolver.resolve("cluster-r2").is_ok());
    assert_eq!(node_b_resolver.default_upload_location(), "cluster-r2");

    // API Pod A applies a RuntimePolicy via batch endpoint -> Pod B's RuntimePolicyCache hot-reloads.
    let rt_batch = r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: cluster-rt
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    remux_if_compatible: true
    encryption_mode: none
"#;
    let rt_resp = node_a_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .body(Body::from(rt_batch))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rt_resp.status(), StatusCode::OK);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let pod_b_rt = node_b_state.runtime_policy.get().await;
    assert_eq!(pod_b_rt.version, 1);
    assert!(pod_b_rt.media.remux_if_compatible);
    assert_eq!(pod_b_rt.media.profiles, vec!["360p", "720p"]);

    // Seed a video + populate Pod B's ReadyStatusCache, ManifestCache, and active CancellationToken.
    let now = Utc::now();
    let vid = "vid-cluster-sync";
    node_b_state
        .metadata
        .create_video(
            &VideoAsset {
                id: vid.into(),
                tenant_id: None,
                title: Some("Cluster Video".into()),
                original_filename: Some("c.mp4".into()),
                source_type: SourceType::VodUpload,
                manifest_mode: ManifestMode::Vod,
                status: VideoStatus::Ready,
                progress_pct: 100,
                stage_detail: Some("ready".into()),
                source_key: Some(format!("videos/{vid}/raw/source.mp4")),
                hls_master_key: Some(format!("videos/{vid}/cmaf/master.m3u8")),
                dash_manifest_key: None,
                poster_key: None,
                storyboard_key: None,
                has_dash: false,
                duration_secs: None,
                source_width: None,
                source_height: None,
                webhook_url: None,
                error_message: None,
                storage_location: "cluster-r2".into(),
                encryption_mode: None,
                created_at: now,
                updated_at: now,
            },
            &UploadSession {
                id: format!("up-{vid}"),
                video_id: vid.into(),
                target_key: format!("videos/{vid}/raw/source.mp4"),
                storage_upload_id: None,
                total_bytes: 16,
                received_bytes: 16,
                completed: true,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();

    node_b_state.ready_cache.put(
        vid,
        Arc::new(ReadyVideoSummary {
            tenant_id: None,
            manifest_mode: ManifestMode::Vod,
            has_dash: false,
            storage_location: "cluster-r2".into(),
        }),
    );
    node_b_state.manifest_cache.put(
        ManifestCacheKey {
            video_id: vid.into(),
            artifact_path: "master.m3u8".into(),
            variant_key: String::new(),
        },
        CachedManifest {
            body: Arc::from("#EXTM3U\n"),
            etag: "\"e1\"".into(),
            content_type: "application/vnd.apple.mpegurl",
            manifest_mode: ManifestMode::Vod,
        },
    );
    let cancel_tok = node_b_state.cancellations.register(vid);
    assert!(!cancel_tok.is_cancelled());

    // Deleting video on Pod A propagates cancellation + cache eviction to Pod B.
    let del_resp = node_a_app
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/videos/{vid}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::NO_CONTENT);

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(cancel_tok.is_cancelled());
    assert!(node_b_state.ready_cache.get(vid).is_none());
    assert!(node_b_state
        .manifest_cache
        .get(&ManifestCacheKey {
            video_id: vid.into(),
            artifact_path: "master.m3u8".into(),
            variant_key: String::new(),
        })
        .is_none());

    shutdown.cancel();
    let _ = listener_handle.await;
}

#[tokio::test]
async fn tenant_byos_isolation_forbids_cross_tenant_usage_and_mutations() {
    let s3_endpoint = spawn_mock_s3_server().await;
    let dir = TempDir::new().unwrap();
    let db_url = format!("sqlite://{}?mode=rwc", dir.path().join("byos.db").display());

    let auth_cfg = AuthConfig {
        mode: AuthMode::ApiKey,
        api_keys: vec![
            ApiKeyEntry {
                key: "key-tenant-a-secret".into(),
                tenant_id: Some("tenant-a".into()),
                roles: vec!["uploader".into()],
            },
            ApiKeyEntry {
                key: "key-tenant-b-secret".into(),
                tenant_id: Some("tenant-b".into()),
                roles: vec!["uploader".into()],
            },
        ],
        ..Default::default()
    };

    let (_state, app, resolver) = make_cluster_node(
        &dir,
        &db_url,
        Arc::new(LocalAesGcmCipher::from_key_bytes("k", [3u8; 32])),
        Arc::new(InProcessControlBus::default()),
        Some(auth_cfg),
        "byos_local",
    )
    .await;

    // Tenant A registers its own BYOS R2 profile.
    let create_prof = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/v1/storage/profiles/tenant-a-r2")
                .header("x-api-key", "key-tenant-a-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "provider": "r2",
                        "endpoint": s3_endpoint,
                        "bucket": "acme-bucket",
                        "region": "auto",
                        "access_key_id": "AKIA_ACME",
                        "secret_access_key": "ACME_SECRET_KEY",
                        "is_default_upload": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create_prof.status(), StatusCode::OK);

    // Tenant B listing profiles must NOT see Tenant A's BYOS profile.
    let list_b = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/storage/profiles")
                .header("x-api-key", "key-tenant-b-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_b.status(), StatusCode::OK);
    let body_b: Vec<Value> =
        serde_json::from_slice(&list_b.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(body_b.iter().all(|p| p["id"] != "tenant-a-r2"));

    // Tenant B attempting to upload directly to `tenant-a-r2` gets 403 Forbidden.
    let upload_b = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "key-tenant-b-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "title": "Steal Tenant A Bucket",
                        "storage_target": "tenant-a-r2"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(upload_b.status(), StatusCode::FORBIDDEN);

    // Direct resolver check also refuses Tenant B.
    assert!(matches!(
        resolver.resolve_for_tenant("tenant-a-r2", Some("tenant-b")),
        Err(CoreError::Forbidden(_))
    ));

    // Tenant B attempting to delete or overwrite Tenant A's profile gets 404 NotFound (preventing enumeration).
    let del_b = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/storage/profiles/tenant-a-r2")
                .header("x-api-key", "key-tenant-b-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_b.status(), StatusCode::NOT_FOUND);

    // Tenant A uploads automatically resolve its own BYOS default `tenant-a-r2`.
    let upload_a = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header("x-api-key", "key-tenant-a-secret")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "title": "Acme Video" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(upload_a.status(), StatusCode::CREATED);
    let created: Value =
        serde_json::from_slice(&upload_a.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(created["storage_location"], "tenant-a-r2");
}

#[tokio::test]
async fn legacy_r2_runtime_json_migrates_to_encrypted_db_profile_and_cas_prevents_races() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("migrate.db");
    let db_url = format!("sqlite://{}?mode=rwc", db_path.display());
    let r2_json_path = dir.path().join("r2-runtime.json");

    let legacy_json = json!({
        "config": {
            "account_id": "100f5fd4bd6ee508a3ccb4a06eb42461",
            "endpoint": "https://100f5fd4bd6ee508a3ccb4a06eb42461.r2.cloudflarestorage.com",
            "bucket": "legacy-bucket",
            "region": "auto",
            "access_key_id": "AKIA1234567890LEGACY",
            "secret_access_key": "LEGACY_PLAINTEXT_SECRET_TO_SEAL",
            "public_base_url": null,
            "delete_raw_after_ready": true
        },
        "active_upload_target": "r2",
        "last_verified_at": null
    });
    tokio::fs::write(
        &r2_json_path,
        serde_json::to_vec_pretty(&legacy_json).unwrap(),
    )
    .await
    .unwrap();

    let metadata = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap(),
    );
    let primary = Arc::new(
        OpenDalStorage::from_config(&stream_core::StorageConfig {
            local_root: dir.path().join("local").to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    let cipher = Arc::new(LocalAesGcmCipher::from_key_bytes("mig-key", [77u8; 32]));
    let resolver = ClusterStorageResolver::new(
        StorageBackendKind::Local,
        primary,
        metadata.clone(),
        cipher,
        None,
        Some(r2_json_path.clone()),
        false,
        false,
    )
    .await
    .unwrap();

    assert!(!r2_json_path.exists());
    assert!(r2_json_path.with_extension("json.migrated.bak").exists());
    assert_eq!(resolver.default_upload_location(), "r2");
    assert!(resolver.resolve("r2").is_ok());
    assert_eq!(resolver.delete_raw_after_ready("r2"), Some(true));

    let row = metadata.get_storage_profile("r2").await.unwrap().unwrap();
    let enc_json = row.encrypted_secrets_json.clone().unwrap();
    assert!(!enc_json.contains("LEGACY_PLAINTEXT_SECRET_TO_SEAL"));
    assert!(!row.config_json.contains("LEGACY_PLAINTEXT_SECRET_TO_SEAL"));

    // Optimistic CAS conflict on stale expected_version (version is 1; updating with 999 fails Conflict).
    let mut stale_update = row.clone();
    stale_update.enabled = false;
    let cas_err = metadata
        .upsert_storage_profile(&stale_update, Some(999))
        .await
        .unwrap_err();
    assert!(matches!(cas_err, CoreError::Conflict(_)));

    // Concurrent/alternating default toggles never leave >1 global default.
    let mut p2 = row.clone();
    p2.id = "r2-backup".into();
    p2.is_default_upload = true;
    p2.version = 1;
    metadata.upsert_storage_profile(&p2, None).await.unwrap();
    let all = metadata.list_storage_profiles().await.unwrap();
    assert_eq!(all.iter().filter(|p| p.is_default_upload).count(), 1);
    assert_eq!(
        all.iter().find(|p| p.is_default_upload).unwrap().id,
        "r2-backup"
    );
}
