use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use bytes::Bytes;
use chrono::Utc;
use http_body_util::BodyExt;
use rsa::pkcs8::EncodePrivateKey;
use rsa::RsaPrivateKey;
use serde_json::{json, Value};
use stream_api::{
    build_auth_policy, build_router, AppState, BoundedManifestCache, BoundedReadyStatusCache,
    HotReloadableAuthPolicy, IdempotencyLockPool, PrometheusMetricsRecorder,
    TokenBucketRateLimiter,
};
use stream_core::{
    ApiKeyEntry, AppConfig, AuthConfig, AuthMode, BoxAsyncRead, ByteStream, CancellationRegistry,
    CoreResult, EdgeSigningMode, EdgeUrlSigner, InProcessControlBus, MediaCapabilities,
    MetadataStore, NoopDiagnosticsLogStore, NoopEdgeUrlSigner, NoopJobDispatcher, ObjectMeta,
    PresignedUploadTarget, StorageBackend, StorageBackendKind, StorageDeliveryHints, StorageKeys,
    StorageResolver, UploadHandle, UploadPartRecord, UploadSession, VideoAsset, VideoStatus,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{
    CloudFrontSignedUrlSigner, CloudflareHmacSigner, ClusterStorageResolver, LocalAesGcmCipher,
    OpenDalStorage,
};
use tempfile::TempDir;
use tower::ServiceExt;

struct SpyPresignStorage {
    inner: Arc<dyn StorageBackend>,
    presign_ttl_seen: Arc<AtomicUsize>,
    read_count: Arc<AtomicUsize>,
    presign_enabled: bool,
}

#[async_trait]
impl StorageBackend for SpyPresignStorage {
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
        self.read_count.fetch_add(1, Ordering::SeqCst);
        self.inner.open_read(key, range).await
    }
    async fn open_read_known_size(
        &self,
        key: &str,
        known_size: u64,
        range: Option<RangeInclusive<u64>>,
    ) -> CoreResult<ByteStream> {
        self.read_count.fetch_add(1, Ordering::SeqCst);
        self.inner
            .open_read_known_size(key, known_size, range)
            .await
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
    async fn finalize_upload_from_parts(
        &self,
        handle: &UploadHandle,
        target_key: &str,
        parts: &[UploadPartRecord],
    ) -> CoreResult<()> {
        self.inner
            .finalize_upload_from_parts(handle, target_key, parts)
            .await
    }
    async fn presign_put(
        &self,
        key: &str,
        expires_in_secs: u64,
    ) -> CoreResult<Option<PresignedUploadTarget>> {
        if self.presign_enabled {
            Ok(Some(PresignedUploadTarget {
                method: "PUT".into(),
                url: format!("https://bucket.example.com/{key}?X-Amz-Expires={expires_in_secs}"),
                headers: Vec::new(),
            }))
        } else {
            self.inner.presign_put(key, expires_in_secs).await
        }
    }
    async fn presign_get(&self, key: &str, expires_in_secs: u64) -> CoreResult<Option<String>> {
        self.presign_ttl_seen
            .store(expires_in_secs as usize, Ordering::SeqCst);
        if self.presign_enabled {
            Ok(Some(format!(
                "https://bucket.example.com/{key}?X-Amz-Expires={expires_in_secs}&X-Amz-Signature=deadbeef"
            )))
        } else {
            Ok(None)
        }
    }
    async fn abort_upload(&self, handle: &UploadHandle) -> CoreResult<()> {
        self.inner.abort_upload(handle).await
    }
    fn public_url(&self, key: &str) -> Option<String> {
        self.inner.public_url(key)
    }
}

struct StubProfileResolver {
    primary: Arc<dyn StorageBackend>,
    hints: std::sync::RwLock<Option<StorageDeliveryHints>>,
}

impl StorageResolver for StubProfileResolver {
    fn default_upload_location(&self) -> String {
        "local".to_string()
    }
    fn resolve(&self, _location: &str) -> CoreResult<Arc<dyn StorageBackend>> {
        Ok(Arc::clone(&self.primary))
    }
    fn status(&self) -> stream_core::StorageRuntimeStatus {
        stream_core::StorageRuntimeStatus {
            default_backend: "local".into(),
            active_upload_target: "local".into(),
            available_targets: vec!["local".into()],
            presigned_targets: vec!["local".into()],
            r2: stream_core::R2StatusSummary::default(),
        }
    }
    fn profile_delivery_hints(&self, _location: &str) -> Option<StorageDeliveryHints> {
        self.hints.read().unwrap().clone()
    }
}

async fn setup_adv_state(
    dir: &TempDir,
    mut cfg: AppConfig,
    url_signer: Option<Arc<dyn EdgeUrlSigner>>,
    custom_primary: Option<Arc<dyn StorageBackend>>,
    hints_override: Option<Arc<StubProfileResolver>>,
) -> (
    AppState,
    Arc<SqliteMetadataStore>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
) {
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.webhooks.allow_private_urls = true;
    cfg.security.allow_unauthenticated_admin = false;
    cfg.security.protect_admin_routes = true;
    cfg.security.admin_bootstrap_token = Some("adv-admin-bootstrap-token-0123456789".into());
    cfg.auth.jwt_hs256_secret = Some("adv-jwt-hs256-master-secret-0123456789".into());

    let db_path = dir.path().join("adv.db");
    let metadata = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&format!(
            "sqlite://{}?mode=rwc",
            db_path.display()
        ))
        .await
        .unwrap(),
    );
    let queue = Arc::new(SqliteJobQueue::new(metadata.pool().clone()));
    let real_storage: Arc<dyn StorageBackend> = match custom_primary {
        Some(s) => s,
        None => Arc::new(OpenDalStorage::from_config(&cfg.storage).await.unwrap()),
    };
    let read_count = Arc::new(AtomicUsize::new(0));
    let presign_ttl_seen = Arc::new(AtomicUsize::new(0));
    let primary: Arc<dyn StorageBackend> = Arc::new(SpyPresignStorage {
        inner: Arc::clone(&real_storage),
        read_count: Arc::clone(&read_count),
        presign_ttl_seen: Arc::clone(&presign_ttl_seen),
        presign_enabled: false,
    });
    let cipher = Arc::new(LocalAesGcmCipher::from_key_bytes("adv-key", [9u8; 32]));
    let control_bus = Arc::new(InProcessControlBus::default());
    let storage_resolver: Arc<dyn StorageResolver> = match hints_override {
        Some(h) => h,
        None => Arc::new(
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
        ),
    };
    let auth = build_auth_policy(&cfg.auth).unwrap();
    let state = AppState {
        config: cfg.clone(),
        storage: Arc::clone(&primary),
        storage_resolver,
        metadata: Arc::clone(&metadata) as Arc<dyn MetadataStore>,
        queue,
        auth,
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus,
        runtime_policy: stream_api::RuntimePolicyCache::from_config(&cfg),
        dispatch_bridge: Arc::new(NoopJobDispatcher),
        capabilities: MediaCapabilities::default(),
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: url_signer.unwrap_or_else(|| Arc::new(NoopEdgeUrlSigner)),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: AppState::build_playback_signer(&cfg.auth),
        metrics: Arc::new(PrometheusMetricsRecorder::new()),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    (state, metadata, read_count, presign_ttl_seen)
}

async fn seed_ready_video_with_mode(
    metadata: &SqliteMetadataStore,
    storage: &dyn StorageBackend,
    video_id: &str,
    tenant_id: Option<&str>,
    encryption_mode: Option<&str>,
    playlist_body: &str,
) {
    let mut v = VideoAsset::new_vod(video_id, Some(video_id.to_string()), None, None);
    v.tenant_id = tenant_id.map(ToOwned::to_owned);
    v.status = VideoStatus::Uploading;
    let upload = UploadSession {
        id: format!("up_{video_id}"),
        video_id: video_id.to_string(),
        target_key: StorageKeys::raw_source(video_id, "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 10,
        received_bytes: 10,
        completed: true,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    metadata.create_video(&v, &upload).await.unwrap();
    metadata
        .set_video_metadata(video_id, 12.0, 1280, 720, true)
        .await
        .unwrap();
    if let Some(mode) = encryption_mode {
        metadata
            .set_video_encryption_mode(video_id, mode)
            .await
            .unwrap();
    }
    metadata
        .transition_video_status(video_id, VideoStatus::Queued, None, None)
        .await
        .unwrap();
    metadata
        .transition_video_status(video_id, VideoStatus::Processing, Some(10), None)
        .await
        .unwrap();
    metadata
        .transition_video_status(video_id, VideoStatus::Ready, Some(100), None)
        .await
        .unwrap();

    storage
        .put_bytes(
            &StorageKeys::cmaf_master_hls(video_id).unwrap(),
            Bytes::from_static(
                b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=2500000,RESOLUTION=1280x720\nv_720p/prog_index.m3u8\n",
            ),
        )
        .await
        .unwrap();
    storage
        .put_bytes(
            &StorageKeys::cmaf_file(video_id, "v_720p/prog_index.m3u8").unwrap(),
            Bytes::from(playlist_body.as_bytes().to_vec()),
        )
        .await
        .unwrap();
    storage
        .put_bytes(
            &StorageKeys::cmaf_manifest_dash(video_id).unwrap(),
            Bytes::from_static(
                b"<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\"><Period id=\"0\"/></MPD>",
            ),
        )
        .await
        .unwrap();
    storage
        .put_bytes(
            &StorageKeys::storyboard_vtt(video_id).unwrap(),
            Bytes::from_static(
                b"WEBVTT\n\n00:00:00.000 --> 00:00:02.000\nsprite.jpg#xywh=0,0,160,90\n",
            ),
        )
        .await
        .unwrap();
    storage
        .put_bytes(
            &StorageKeys::cmaf_file(video_id, "v_720p/init.mp4").unwrap(),
            Bytes::from_static(b"INIT"),
        )
        .await
        .unwrap();
    storage
        .put_bytes(
            &StorageKeys::cmaf_file(video_id, "v_720p/seg_00001.m4s").unwrap(),
            Bytes::from_static(b"SEGDATA"),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn adversarial_encryption_oracle_cross_tenant_and_key_uri_leak_blocked() {
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            allow_public_streams: false,
            api_keys: vec![
                ApiKeyEntry {
                    key: "admin-key-123".into(),
                    tenant_id: None,
                    roles: vec!["admin".into()],
                },
                ApiKeyEntry {
                    key: "key-tenant-a".into(),
                    tenant_id: Some("tenant-a".into()),
                    roles: vec!["operator".into()],
                },
                ApiKeyEntry {
                    key: "key-tenant-b".into(),
                    tenant_id: Some("tenant-b".into()),
                    roles: vec!["viewer".into()],
                },
            ],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.storage.public_base_url = Some("https://cdn.example.com".into());
    cfg.storage.edge_signing_mode = EdgeSigningMode::CloudflareHmac;

    let signer: Arc<dyn EdgeUrlSigner> =
        Arc::new(CloudflareHmacSigner::new(b"0123456789abcdef0123456789abcdef").unwrap());
    let prev_master_key = std::env::var("STREAM_MASTER_KEY").ok();
    struct MasterKeyRestore(Option<String>);
    impl Drop for MasterKeyRestore {
        fn drop(&mut self) {
            match self.0.take() {
                Some(v) => std::env::set_var("STREAM_MASTER_KEY", v),
                None => std::env::remove_var("STREAM_MASTER_KEY"),
            }
        }
    }
    let _master_guard = MasterKeyRestore(prev_master_key);
    std::env::set_var(
        "STREAM_MASTER_KEY",
        "adv-jwt-hs256-master-secret-0123456789",
    );
    let (state, metadata, _, _) = setup_adv_state(&dir, cfg, Some(signer), None, None).await;
    let app = build_router(state.clone(), None);

    // Seed an unencrypted video ("none") AND an encrypted video ("aes128") for tenant-a
    seed_ready_video_with_mode(
        &metadata,
        state.storage.as_ref(),
        "vid_plain",
        Some("tenant-a"),
        Some("none"),
        "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n",
    )
    .await;
    seed_ready_video_with_mode(
        &metadata,
        state.storage.as_ref(),
        "vid_aes",
        Some("tenant-a"),
        Some("aes128"),
        "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"/streams/vid_aes/encryption.key\"\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n",
    )
    .await;

    // Legacy row (encryption_mode: None) whose playlist has NO #EXT-X-KEY must fail closed once global mode is "none"
    seed_ready_video_with_mode(
        &metadata,
        state.storage.as_ref(),
        "vid_legacy_plain",
        Some("tenant-a"),
        None,
        "#EXTM3U\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n",
    )
    .await;
    seed_ready_video_with_mode(
        &metadata,
        state.storage.as_ref(),
        "vid_legacy_aes",
        Some("tenant-a"),
        None,
        "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"/streams/vid_legacy_aes/encryption.key\"\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n",
    )
    .await;

    // Toggle global policy -> aes128: unencrypted vid_plain MUST STILL return 404 (no oracle!)
    let mut pol = state.runtime_policy.get().await;
    pol.media.encryption_mode = "aes128".into();
    let saved = metadata.upsert_runtime_policy(&pol).await.unwrap();
    state.runtime_policy.set(saved).await;

    let res_plain_oracle = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_plain/encryption.key")
                .header(header::AUTHORIZATION, "Bearer key-tenant-a")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res_plain_oracle.status(), StatusCode::NOT_FOUND);

    // Toggle global policy -> none: encrypted vid_aes and legacy AES video MUST STILL return 200 OK
    pol.media.encryption_mode = "none".into();
    let saved_none = metadata.upsert_runtime_policy(&pol).await.unwrap();
    state.runtime_policy.set(saved_none).await;

    for target in ["vid_aes", "vid_legacy_aes"] {
        let res_ok = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/streams/{target}/encryption.key"))
                    .header(header::AUTHORIZATION, "Bearer key-tenant-a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let st = res_ok.status();
        let key_bytes = res_ok.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            st,
            StatusCode::OK,
            "failed on {target}: {}",
            String::from_utf8_lossy(&key_bytes)
        );
        assert_eq!(key_bytes.len(), 16);
    }

    // Legacy unencrypted video with global = none MUST return 404
    let res_legacy_plain = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_legacy_plain/encryption.key")
                .header(header::AUTHORIZATION, "Bearer key-tenant-a")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res_legacy_plain.status(), StatusCode::NOT_FOUND);

    // Unauthenticated (401) & cross-tenant existence-hiding (404) key fetch MUST fail (never leak key)
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_aes/encryption.key")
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
                .uri("/streams/vid_aes/encryption.key")
                .header(header::AUTHORIZATION, "Bearer key-tenant-b")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cross_tenant.status(), StatusCode::NOT_FOUND);

    // Zero-hop playlist rewrite MUST NEVER send #EXT-X-KEY to CDN or sign it!
    let m3u8_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_aes/v_720p/prog_index.m3u8")
                .header(header::AUTHORIZATION, "Bearer key-tenant-a")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(m3u8_resp.status(), StatusCode::OK);
    let m3u8_text = String::from_utf8(
        m3u8_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(m3u8_text.contains("#EXT-X-KEY:METHOD=AES-128,URI=\"/streams/vid_aes/encryption.key\""));
    assert!(!m3u8_text.contains("https://cdn.example.com/streams/vid_aes/encryption.key"));
    assert!(
        m3u8_text.contains("https://cdn.example.com/videos/vid_aes/cmaf/v_720p/seg_00001.m4s?exp=")
    );
    assert!(m3u8_text.contains("https://cdn.example.com/videos/vid_aes/cmaf/v_720p/init.mp4?exp="));
}

#[tokio::test]
async fn adversarial_manifest_cache_never_serves_stale_signatures_and_toggles_instantly() {
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            allow_public_streams: true,
            api_keys: vec![ApiKeyEntry {
                key: "admin-key-123".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.storage.public_base_url = Some("https://cdn.example.com".into());
    cfg.storage.edge_signing_mode = EdgeSigningMode::CloudflareHmac;
    cfg.storage.redirect_segments_to_public_url = true;

    let signer: Arc<dyn EdgeUrlSigner> =
        Arc::new(CloudflareHmacSigner::new(b"0123456789abcdef0123456789abcdef").unwrap());
    let (state, metadata, read_count, _) =
        setup_adv_state(&dir, cfg, Some(signer), None, None).await;
    let app = build_router(state.clone(), None);

    seed_ready_video_with_mode(
        &metadata,
        state.storage.as_ref(),
        "vid_cache_adv",
        None,
        Some("none"),
        "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n",
    )
    .await;

    let r1 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_cache_adv/v_720p/prog_index.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(
        r1.headers().get(header::CACHE_CONTROL).unwrap(),
        "private, no-store"
    );
    let etag1 = r1
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let body1 =
        String::from_utf8(r1.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    assert_eq!(read_count.load(Ordering::SeqCst), 1);

    // Wait >1s so Unix timestamp increments; stale If-None-Match MUST NOT return 304, AND storage read stays 1
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let r2 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_cache_adv/v_720p/prog_index.m3u8")
                .header(header::IF_NONE_MATCH, &etag1)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        r2.status(),
        StatusCode::OK,
        "fresh signature must never return stale 304"
    );
    let body2 =
        String::from_utf8(r2.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    assert_ne!(body1, body2, "signature timestamp must be freshly minted");
    assert_eq!(
        read_count.load(Ordering::SeqCst),
        1,
        "raw template stayed cached"
    );

    // Admin flips direct_segment_uris -> false via batchManifests; cache must invalidate immediately
    let toggle_yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: runtime-policy
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    encryption_mode: none
  abr_player:
    direct_segment_uris: false
"#;
    let apply_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .header(header::CONTENT_TYPE, "application/yaml")
                .body(Body::from(toggle_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply_res.status(), StatusCode::OK);

    let r3 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_cache_adv/v_720p/prog_index.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::OK);
    let body3 =
        String::from_utf8(r3.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    assert!(
        !body3.contains("https://cdn.example.com"),
        "direct_segment_uris=false must immediately hide CDN URLs"
    );
    assert!(body3.contains("seg_00001.m4s"));

    // Segment request now enforces strict 307 redirect with short TTL
    let seg_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_cache_adv/v_720p/seg_00001.m4s")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seg_res.status(), StatusCode::TEMPORARY_REDIRECT);
    assert!(seg_res
        .headers()
        .get(header::LOCATION)
        .unwrap()
        .to_str()
        .unwrap()
        .contains("?exp="));
}

#[tokio::test]
async fn adversarial_cloudfront_prefix_vtt_fragment_dash_mpd_and_proxy_override() {
    let dir = TempDir::new().unwrap();
    let mut rng = rand::thread_rng();
    let rsa_priv = RsaPrivateKey::new(&mut rng, 1024).unwrap();
    let rsa_pem = rsa_priv.to_pkcs8_pem(rsa::pkcs8::LineEnding::LF).unwrap();
    let raw_cf_signer = CloudFrontSignedUrlSigner::from_pem("KPREF999", &rsa_pem)
        .unwrap()
        .with_prefix_mode(true);
    let cf_signer: Arc<dyn EdgeUrlSigner> = Arc::new(raw_cf_signer.clone());

    let mut cfg = AppConfig::default();
    cfg.storage.public_base_url = Some("https://d123.cloudfront.net".into());
    cfg.storage.edge_signing_mode = EdgeSigningMode::CloudFrontPrefix;
    cfg.storage.signed_url_ttl_secs = 45;
    cfg.storage.redirect_segments_to_public_url = true;

    let stub_primary: Arc<dyn StorageBackend> = Arc::new(
        OpenDalStorage::from_config(&stream_core::StorageConfig {
            backend: StorageBackendKind::Local,
            local_root: dir.path().join("storage").to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    let hints_resolver = Arc::new(StubProfileResolver {
        primary: Arc::clone(&stub_primary),
        hints: std::sync::RwLock::new(Some(StorageDeliveryHints {
            upload_mode: None,
            edge_delivery: Some("public_url".into()),
            signed_url_ttl_secs: Some(45),
            public_base_url: Some("https://d123.cloudfront.net".into()),
        })),
    });

    let (state, metadata, _, _) = setup_adv_state(
        &dir,
        cfg,
        Some(cf_signer),
        Some(Arc::clone(&stub_primary)),
        Some(Arc::clone(&hints_resolver)),
    )
    .await;
    let app = build_router(state.clone(), None);

    seed_ready_video_with_mode(
        &metadata,
        state.storage.as_ref(),
        "vid_cf_pref",
        None,
        Some("none"),
        "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n",
    )
    .await;
    state
        .storage
        .put_bytes(
            &StorageKeys::cmaf_manifest_dash("vid_cf_pref").unwrap(),
            Bytes::from_static(
                b"<MPD xmlns=\"urn:mpeg:dash:schema:mpd:2011\"><Period id=\"0\"><AdaptationSet mimeType=\"video/mp4\"><Representation id=\"720p\"><SegmentTemplate initialization=\"v_720p/init.mp4\" media=\"v_720p/seg_$Number%05d$.m4s\"/></Representation></AdaptationSet></Period></MPD>",
            ),
        )
        .await
        .unwrap();

    // 1. Media playlist uses deterministic CloudFront Custom Policy & capped Cache-Control
    let pl_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_cf_pref/v_720p/prog_index.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pl_res.status(), StatusCode::OK);
    let cc = pl_res
        .headers()
        .get(header::CACHE_CONTROL)
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(cc, "private, max-age=11"); // min(45/4=11, bucket=60, 30)
    let pl_body = String::from_utf8(
        pl_res
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(pl_body.contains(
        "https://d123.cloudfront.net/videos/vid_cf_pref/cmaf/v_720p/seg_00001.m4s?Policy="
    ));
    assert!(pl_body.contains("&Key-Pair-Id=KPREF999"));

    // Verify Policy & deterministic Signature match exact CloudFront RSA-SHA1 custom policy
    let policy_cf = pl_body
        .split("Policy=")
        .nth(1)
        .unwrap()
        .split('&')
        .next()
        .unwrap();
    let sig_cf = pl_body
        .split("Signature=")
        .nth(1)
        .unwrap()
        .split('&')
        .next()
        .unwrap();
    let decode_cf = |s: &str| {
        BASE64_STANDARD
            .decode(s.replace('-', "+").replace('_', "=").replace('~', "/"))
            .unwrap()
    };
    let policy_bytes = decode_cf(policy_cf);
    let parsed_pol: Value = serde_json::from_slice(&policy_bytes).unwrap();
    assert_eq!(
        parsed_pol["Statement"][0]["Resource"],
        "https://d123.cloudfront.net/videos/vid_cf_pref/cmaf/*"
    );
    let epoch = parsed_pol["Statement"][0]["Condition"]["DateLessThan"]["AWS:EpochTime"]
        .as_i64()
        .unwrap();
    assert!(epoch >= Utc::now().timestamp() + 45);
    let expected_query = raw_cf_signer
        .sign_prefix_at(
            "https://d123.cloudfront.net/videos/vid_cf_pref/cmaf/*",
            epoch,
        )
        .unwrap();
    assert!(expected_query.contains(&format!("Signature={sig_cf}")));

    // 2. Storyboard VTT places #xywh fragment AFTER signed query string
    let vtt_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_cf_pref/storyboard.vtt")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(vtt_res.status(), StatusCode::OK);
    let vtt_body = String::from_utf8(
        vtt_res
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    let sprite_line = vtt_body.lines().find(|l| l.contains("sprite.jpg")).unwrap();
    assert!(sprite_line.contains("?Policy="));
    assert!(sprite_line.ends_with("#xywh=0,0,160,90"));
    assert!(
        sprite_line.find("?Policy=").unwrap() < sprite_line.find("#xywh=").unwrap(),
        "fragment must appear after signed query string: {sprite_line}"
    );

    // 3. DASH MPD with CloudFront prefix signing keeps <BaseURL> query-free and signs <SegmentTemplate> post-cache without leaking stale signatures into manifest_cache
    let mpd_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_cf_pref/manifest.mpd")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mpd_res.status(), StatusCode::OK);
    let mpd_body = String::from_utf8(
        mpd_res
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        mpd_body
            .contains("<BaseURL>https://d123.cloudfront.net/videos/vid_cf_pref/cmaf/</BaseURL>"),
        "expected query-free BaseURL in manifest.mpd, got: {mpd_body}"
    );
    assert!(
        mpd_body.contains("v_720p/init.mp4?Policy=")
            && mpd_body.contains("v_720p/seg_$Number%05d$.m4s?Policy="),
        "expected signed CloudFront prefix SegmentTemplate attributes in manifest.mpd, got: {mpd_body}"
    );

    // 4. Profile edge_delivery="proxy" hard-locks proxy mode even with direct_segment_uris=true + redirect=true
    *hints_resolver.hints.write().unwrap() = Some(StorageDeliveryHints {
        upload_mode: Some("proxy".into()),
        edge_delivery: Some("proxy".into()),
        signed_url_ttl_secs: None,
        public_base_url: Some("https://d123.cloudfront.net".into()),
    });
    state.manifest_cache.invalidate_all();

    let proxy_pl = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_cf_pref/v_720p/prog_index.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(proxy_pl.status(), StatusCode::OK);
    let proxy_body = String::from_utf8(
        proxy_pl
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        !proxy_body.contains("cloudfront.net"),
        "proxy profile must not emit CDN URLs"
    );

    let proxy_seg = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_cf_pref/v_720p/seg_00001.m4s")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        proxy_seg.status(),
        StatusCode::OK,
        "proxy profile must stream bytes directly, not 307 redirect"
    );
    let seg_bytes = proxy_seg.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(seg_bytes.as_ref(), b"SEGDATA");
}

#[tokio::test]
async fn adversarial_upload_mode_validation_export_fidelity_and_job_retry_races() {
    let dir = TempDir::new().unwrap();
    let cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            allow_public_streams: false,
            api_keys: vec![
                ApiKeyEntry {
                    key: "admin-key-123".into(),
                    tenant_id: None,
                    roles: vec!["admin".into()],
                },
                ApiKeyEntry {
                    key: "key-t1".into(),
                    tenant_id: Some("t1".into()),
                    roles: vec!["operator".into()],
                },
            ],
            ..Default::default()
        },
        ..Default::default()
    };

    let stub_base: Arc<dyn StorageBackend> = Arc::new(
        OpenDalStorage::from_config(&stream_core::StorageConfig {
            backend: StorageBackendKind::Local,
            local_root: dir.path().join("storage").to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    let presign_ttl_seen = Arc::new(AtomicUsize::new(0));
    let spy_storage: Arc<dyn StorageBackend> = Arc::new(SpyPresignStorage {
        inner: stub_base,
        read_count: Arc::new(AtomicUsize::new(0)),
        presign_ttl_seen: Arc::clone(&presign_ttl_seen),
        presign_enabled: true,
    });
    let hints_resolver = Arc::new(StubProfileResolver {
        primary: Arc::clone(&spy_storage),
        hints: std::sync::RwLock::new(Some(StorageDeliveryHints {
            upload_mode: Some("proxy".into()),
            edge_delivery: Some("presigned".into()),
            signed_url_ttl_secs: Some(77),
            public_base_url: None,
        })),
    });

    let (state, metadata, _, _) = setup_adv_state(
        &dir,
        cfg,
        None,
        Some(Arc::clone(&spy_storage)),
        Some(Arc::clone(&hints_resolver)),
    )
    .await;
    let app = build_router(state.clone(), None);

    // 1. Upload bypass attempt: upload_mode="proxy" MUST reject explicit upload_strategy="presigned"
    let bypass_up = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::AUTHORIZATION, "Bearer key-t1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "title": "bypass",
                        "size_bytes": 1024,
                        "upload_strategy": "presigned"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bypass_up.status(), StatusCode::BAD_REQUEST);

    // 2. Auto-select presigned when upload_mode="direct_presigned" & size_bytes > 0
    *hints_resolver.hints.write().unwrap() = Some(StorageDeliveryHints {
        upload_mode: Some("direct_presigned".into()),
        edge_delivery: Some("presigned".into()),
        signed_url_ttl_secs: Some(77),
        public_base_url: None,
    });
    let auto_presigned = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::AUTHORIZATION, "Bearer key-t1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "title": "auto-direct",
                        "size_bytes": 1024
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(auto_presigned.status(), StatusCode::CREATED);
    let up_json: Value = serde_json::from_slice(
        &auto_presigned
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert_eq!(up_json["upload_method"], "presigned");

    // 3. Direct zero-hop S3/R2 presigned GET in playlist respects profile TTL (77s)
    seed_ready_video_with_mode(
        &metadata,
        state.storage.as_ref(),
        "vid_presign_direct",
        Some("t1"),
        Some("none"),
        "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n",
    )
    .await;
    let pl_presign = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_presign_direct/v_720p/prog_index.m3u8")
                .header(header::AUTHORIZATION, "Bearer key-t1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let pl_st = pl_presign.status();
    let pl_presign_text = String::from_utf8(
        pl_presign
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_eq!(pl_st, StatusCode::OK, "pl_presign body: {pl_presign_text}");
    assert!(pl_presign_text.contains("https://bucket.example.com/videos/vid_presign_direct/cmaf/v_720p/seg_00001.m4s?X-Amz-Expires=77"));
    assert_eq!(presign_ttl_seen.load(Ordering::SeqCst), 77);

    // 4. Reject invalid profile name, bad TTL, and SSRF URL before mutating live policy
    for bad_yaml in [
        r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata: { name: bad-prof }
spec:
  media_defaults:
    profiles: ["8k_imaginary"]
"#,
        r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata: { name: bad-ttl }
spec:
  media_defaults:
    profiles: ["720p"]
  edge_delivery:
    signed_url_ttl_secs: 5
"#,
        r#"
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata: { name: ssrf-prof }
spec:
  id: ssrf-prof
  provider: r2
  bucket: media
  endpoint: https://acc.r2.cloudflarestorage.com
  public_base_url: http://169.254.169.254/latest
  secret_ref: secret://profile/ssrf-prof
"#,
    ] {
        let bad_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/admin/manifests/batch")
                    .header(header::AUTHORIZATION, "Bearer admin-key-123")
                    .header(header::CONTENT_TYPE, "application/yaml")
                    .body(Body::from(bad_yaml))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            bad_res.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for:\n{bad_yaml}"
        );
    }

    // 5. Export manifest preserves active ECS dispatch + 2160p + all runtime policy specs & redacts secrets
    let full_batch = r#"
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: dispatch-policy
spec:
  topology: ecs
  worker_executor: ecs_task
  ecs_cluster: prod-video-cluster
  ecs_task_definition: stream-worker:12
  ecs_subnets: ["subnet-aaa", "subnet-bbb"]
  ecs_security_groups: ["sg-123"]
  max_concurrent_jobs: 8
---
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: runtime-policy
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p", "1440p", "2160p"]
    encryption_mode: aes128
  abr_player:
    direct_segment_uris: false
  edge_delivery:
    edge_signing_mode: cloudfront_prefix
    signed_url_ttl_secs: 90
    cloudfront_prefix_bucket_secs: 30
  security:
    enable_hsts: true
"#;
    let ok_batch = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .header(header::CONTENT_TYPE, "application/yaml")
                .body(Body::from(full_batch))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_batch.status(), StatusCode::OK);

    let export_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/manifest?format=json")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(export_res.status(), StatusCode::OK);
    let exp_json: Value =
        serde_json::from_slice(&export_res.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(exp_json["spec"]["compute"]["worker_executor"], "ecs_task");
    assert_eq!(
        exp_json["spec"]["compute"]["ecs_cluster"],
        "prod-video-cluster"
    );
    assert_eq!(
        exp_json["spec"]["compute"]["ecs_subnets"],
        json!(["subnet-aaa", "subnet-bbb"])
    );
    assert_eq!(
        exp_json["spec"]["media_defaults"]["profiles"],
        json!(["360p", "720p", "1440p", "2160p"])
    );
    assert_eq!(exp_json["spec"]["abr_player"]["direct_segment_uris"], false);
    assert_eq!(
        exp_json["spec"]["edge_delivery"]["edge_signing_mode"],
        "cloudfront_prefix"
    );
    assert_eq!(exp_json["spec"]["edge_delivery"]["signed_url_ttl_secs"], 90);
    assert_eq!(exp_json["spec"]["security"]["enable_hsts"], true);

    // 6. Unclaimed queued job retry succeeds, leased running job retry returns 409 Conflict
    let v_job = VideoAsset::new_vod("vid_job_race", Some("t1".into()), None, None);
    let up_job = UploadSession {
        id: "up_job_race".into(),
        video_id: "vid_job_race".into(),
        target_key: StorageKeys::raw_source("vid_job_race", "mp4").unwrap(),
        storage_upload_id: None,
        total_bytes: 100,
        received_bytes: 100,
        completed: true,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    metadata.create_video(&v_job, &up_job).await.unwrap();
    metadata
        .transition_video_status("vid_job_race", VideoStatus::Queued, None, None)
        .await
        .unwrap();
    let now_ts = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    sqlx::query(
        "INSERT INTO jobs (id, video_id, source_key, status, attempts, max_attempts, claimed_by, lease_expires_at, next_run_at, created_at, updated_at)
         VALUES ('job_unclaimed_1', 'vid_job_race', 'videos/vid_job_race/raw/source.mp4', 'pending', 0, 3, NULL, NULL, ?1, ?1, ?1)"
    )
    .bind(&now_ts)
    .execute(metadata.pool())
    .await
    .unwrap();

    let retry_unclaimed = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/jobs/job_unclaimed_1/retry")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retry_unclaimed.status(), StatusCode::OK);

    // Now lease the job -> retry MUST fail with 409 Conflict
    sqlx::query(
        "UPDATE jobs SET status = 'leased', claimed_by = 'worker-99' WHERE id = 'job_unclaimed_1'",
    )
    .execute(metadata.pool())
    .await
    .unwrap();
    let retry_leased = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/jobs/job_unclaimed_1/retry")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retry_leased.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn adversarial_traversal_uri_rejection_prefix_switch_and_profile_patch_isolation() {
    let dir = TempDir::new().unwrap();
    let mut rng = rand::thread_rng();
    let rsa_priv = RsaPrivateKey::new(&mut rng, 1024).unwrap();
    let rsa_pem = rsa_priv.to_pkcs8_pem(rsa::pkcs8::LineEnding::LF).unwrap();
    let prefix_signer: Arc<dyn EdgeUrlSigner> = Arc::new(
        CloudFrontSignedUrlSigner::from_pem("KSWITCH1", &rsa_pem)
            .unwrap()
            .with_prefix_mode(true),
    );

    let mut cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            allow_public_streams: true,
            api_keys: vec![
                ApiKeyEntry {
                    key: "admin-key-123".into(),
                    tenant_id: None,
                    roles: vec!["admin".into()],
                },
                ApiKeyEntry {
                    key: "key-t1".into(),
                    tenant_id: Some("t1".into()),
                    roles: vec!["operator".into()],
                },
            ],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.storage.public_base_url = Some("https://d123.cloudfront.net".into());
    cfg.storage.edge_signing_mode = EdgeSigningMode::CloudFrontPrefix;
    cfg.storage.redirect_segments_to_public_url = true;

    let (state, metadata, _, _) = setup_adv_state(&dir, cfg, Some(prefix_signer), None, None).await;
    let app = build_router(state.clone(), None);

    // Seed playlist with a malicious traversal segment URI alongside a valid one
    seed_ready_video_with_mode(
        &metadata,
        state.storage.as_ref(),
        "vid_trav",
        None,
        Some("none"),
        "#EXTM3U\n#EXTINF:4.0,\n../../../secret/admin_key\n#EXTINF:4.0,\nseg_00001.m4s\n#EXT-X-ENDLIST\n",
    )
    .await;

    let trav_pl = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_trav/v_720p/prog_index.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(trav_pl.status(), StatusCode::OK);
    let trav_text = String::from_utf8(
        trav_pl
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(!trav_text
        .contains("https://d123.cloudfront.net/videos/vid_trav/cmaf/../../../secret/admin_key"));
    assert!(trav_text
        .contains("https://d123.cloudfront.net/videos/vid_trav/cmaf/v_720p/seg_00001.m4s?Policy="));

    // Switch runtime edge_signing_mode -> cloudfront_signed_url: 307 redirect MUST emit Cache-Control: private, no-store
    let switch_yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: runtime-policy
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
  abr_player:
    direct_segment_uris: false
  edge_delivery:
    edge_signing_mode: cloudfront_signed_url
    signed_url_ttl_secs: 60
"#;
    let switch_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .header(header::CONTENT_TYPE, "application/yaml")
                .body(Body::from(switch_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(switch_res.status(), StatusCode::OK);

    let seg_redir = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/streams/vid_trav/v_720p/seg_00001.m4s")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seg_redir.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(
        seg_redir.headers().get(header::CACHE_CONTROL).unwrap(),
        "private, no-store"
    );

    // Seed global + t1 storage profiles directly and verify PATCH /settings isolation & validation
    let now = Utc::now();
    let mk_profile = |id: &str, tid: Option<&str>| stream_core::StorageProfileRecord {
        id: id.to_string(),
        tenant_id: tid.map(ToOwned::to_owned),
        provider: "s3".into(),
        config_json: serde_json::json!({
            "endpoint": "https://s3.us-east-1.amazonaws.com",
            "bucket": "test-bucket",
            "region": "us-east-1",
            "access_key_id": "AKIA_TEST"
        })
        .to_string(),
        encrypted_secrets_json: None,
        is_default_upload: false,
        enabled: true,
        version: 1,
        last_verified_at: None,
        created_at: now,
        updated_at: now,
    };
    let cipher = LocalAesGcmCipher::from_key_bytes("adv-key", [9u8; 32]);
    let seal = |id: &str| {
        let ctx_str = format!("storage_profile:{id}");
        let cipher_ref = &cipher;
        async move {
            let env = stream_core::SecretCipher::encrypt(cipher_ref, &ctx_str, b"secret-key-val")
                .await
                .unwrap();
            serde_json::to_string(&env).unwrap()
        }
    };
    let mut g_prof = mk_profile("global-prof", None);
    g_prof.encrypted_secrets_json = Some(seal("global-prof").await);
    let mut t1_prof = mk_profile("t1-prof", Some("t1"));
    t1_prof.encrypted_secrets_json = Some(seal("t1-prof").await);
    metadata
        .upsert_storage_profile(&g_prof, None)
        .await
        .unwrap();
    metadata
        .upsert_storage_profile(&t1_prof, None)
        .await
        .unwrap();

    // Cross-tenant/global PATCH by t1 MUST return 404 NotFound (no tenant profile enumeration)
    let patch_global = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri("/v1/storage/profiles/global-prof/settings")
                .header(header::AUTHORIZATION, "Bearer key-t1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"edge_delivery":"proxy"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_global.status(), StatusCode::NOT_FOUND);

    // Owner PATCH of own profile without re-submitting secrets MUST succeed (200 OK)
    let patch_own = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri("/v1/storage/profiles/t1-prof/settings")
                .header(header::AUTHORIZATION, "Bearer key-t1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"upload_mode":"proxy","edge_delivery":"proxy","signed_url_ttl_secs":120}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_own.status(), StatusCode::OK);
    let patch_json: Value =
        serde_json::from_slice(&patch_own.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(patch_json["upload_mode"], "proxy");
    assert_eq!(patch_json["edge_delivery"], "proxy");
    assert_eq!(patch_json["signed_url_ttl_secs"], 120);
}

#[tokio::test]
async fn adversarial_oidc_policy_viewer_storage_rbac_metrics_gating_and_dynamic_headers() {
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            allow_public_streams: false,
            api_keys: vec![
                ApiKeyEntry {
                    key: "admin-key-123".into(),
                    tenant_id: None,
                    roles: vec!["admin".into()],
                },
                ApiKeyEntry {
                    key: "viewer-t1".into(),
                    tenant_id: Some("t1".into()),
                    roles: vec!["viewer".into()],
                },
                ApiKeyEntry {
                    key: "uploader-t1".into(),
                    tenant_id: Some("t1".into()),
                    roles: vec!["uploader".into()],
                },
            ],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.server.host = "0.0.0.0".into();
    cfg.security.public_expose_admin = false;
    cfg.security.embed_frame_ancestors = vec!["https://legacy.example.com".into()];
    cfg.security.enable_hsts = true;
    cfg.observability.metrics_auth_token = None;

    let (mut state, metadata, _, _) = setup_adv_state(&dir, cfg.clone(), None, None, None).await;
    // Allow public OIDC URIs cleanly while keeping private/IMDS URIs rejected.
    state.config.webhooks.allow_private_urls = false;
    let cipher = state
        .storage_resolver
        .secret_cipher()
        .expect("resolver cipher");
    let dyn_auth = Arc::new(
        HotReloadableAuthPolicy::new_with_options(
            state.config.auth.clone(),
            Arc::clone(&metadata) as Arc<dyn MetadataStore>,
            cipher,
            false,
        )
        .await
        .unwrap(),
    );
    state.auth = dyn_auth;
    let pub_app = build_router(state.clone(), None);
    let admin_app = stream_api::build_admin_router(state.clone(), None);

    // 1. public_expose_admin = false without metrics_auth_token hides /metrics on public router (404),
    //    while keeping it accessible on dedicated admin router (200).
    let pub_metrics = pub_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pub_metrics.status(), StatusCode::NOT_FOUND);
    let admin_metrics = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(admin_metrics.status(), StatusCode::OK);

    // 2. Tenant viewer RBAC MUST receive 403 Forbidden on storage mutations/probes.
    let viewer_put = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/v1/storage/profiles/v-prof")
                .header(header::AUTHORIZATION, "Bearer viewer-t1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"provider":"s3","bucket":"b","endpoint":"https://s3.us-east-1.amazonaws.com","region":"us-east-1","access_key_id":"ak","secret_access_key":"sk"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(viewer_put.status(), StatusCode::FORBIDDEN);
    let viewer_del = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/v1/storage/profiles/v-prof")
                .header(header::AUTHORIZATION, "Bearer viewer-t1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(viewer_del.status(), StatusCode::FORBIDDEN);

    let viewer_list_profiles = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/storage/profiles")
                .header(header::AUTHORIZATION, "Bearer viewer-t1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(viewer_list_profiles.status(), StatusCode::FORBIDDEN);

    let admin_csp_resp = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/admin/overview")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let admin_csp = admin_csp_resp
        .headers()
        .get(header::CONTENT_SECURITY_POLICY)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        admin_csp.contains("frame-ancestors 'none'") && !admin_csp.contains("legacy.example.com"),
        "admin routes must force frame-ancestors 'none': {admin_csp}"
    );

    // 3. PUT /v1/admin/auth/policy with mode="oidc" MUST reject IMDS SSRF (400) and accept valid HTTPS JWKS (200)!
    let bad_oidc = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/v1/admin/auth/policy")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"mode":"oidc","allow_public_streams":false,"playback_token_ttl_secs":300,"oidc_jwks_uri":"http://169.254.169.254/latest/meta-data/"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_oidc.status(), StatusCode::BAD_REQUEST);

    let ok_oidc = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/v1/admin/auth/policy")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"mode":"oidc","allow_public_streams":false,"playback_token_ttl_secs":300,"oidc_jwks_uri":"https://idp.example.com/.well-known/jwks.json"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_oidc.status(), StatusCode::OK);

    // 4. Applying RuntimePolicy with cleared embed_frame_ancestors and auth_idp updates headers & live auth!
    let rp_yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: sec-sync
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    encryption_mode: none
  security:
    embed_frame_ancestors: []
    enable_hsts: false
    csp_extra_media_origins: []
"#;
    let rp_resp = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header("x-admin-token", "adv-admin-bootstrap-token-0123456789")
                .body(Body::from(rp_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rp_resp.status(), StatusCode::OK);

    let live_policy = admin_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/admin/auth/policy")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(live_policy.status(), StatusCode::OK);
    let lp_json: Value =
        serde_json::from_slice(&live_policy.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(lp_json["mode"], "api_key");

    // Static legacy.example.com MUST be cleared back to 'self'
    let hdr_resp = pub_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz/live")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let csp = hdr_resp
        .headers()
        .get(header::CONTENT_SECURITY_POLICY)
        .unwrap()
        .to_str()
        .unwrap();
    assert!(csp.contains("frame-ancestors 'self'"), "got csp={csp}");
}
