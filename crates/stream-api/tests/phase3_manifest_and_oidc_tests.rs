use std::sync::{Arc, RwLock};

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use chrono::Utc;
use http_body_util::BodyExt;
use rsa::pkcs1v15::SigningKey as RsaSigningKey;
use rsa::sha2::Sha256 as RsaSha256;
use rsa::signature::{SignatureEncoding, Signer};
use rsa::traits::PublicKeyParts;
use rsa::RsaPrivateKey;
use serde_json::{json, Value};
use stream_api::{
    build_auth_policy, build_router, AppState, BoundedManifestCache, BoundedReadyStatusCache,
    IdempotencyLockPool, PrometheusMetricsRecorder, TokenBucketRateLimiter,
};
use stream_core::{
    ApiKeyEntry, AppConfig, AuthConfig, AuthContext, AuthMode, CancellationRegistry, ClusterEvent,
    InProcessControlBus, ManifestMode, MediaCapabilities, MetadataStore, NoopDiagnosticsLogStore,
    NoopEdgeUrlSigner, NoopJobDispatcher, SourceType, StaticAes128KeyProvider, StorageBackendKind,
    StorageResolver, UploadSession, VideoAsset, VideoStatus,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{ClusterStorageResolver, LocalAesGcmCipher, OpenDalStorage};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tower::ServiceExt;

async fn setup_test_state(
    dir: &TempDir,
    mut cfg: AppConfig,
) -> (AppState, Arc<SqliteMetadataStore>) {
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.storage.allow_private_endpoints = true;
    cfg.webhooks.allow_private_urls = true;
    cfg.security.allow_unauthenticated_admin = false;
    cfg.security.admin_bootstrap_token = Some("admin-bootstrap-test-secret-012345".into());

    let db_path = dir.path().join("phase3.db");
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
    let cipher = Arc::new(LocalAesGcmCipher::from_key_bytes("phase3-key", [7u8; 32]));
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
        dispatch_bridge: Arc::new(NoopJobDispatcher),
        capabilities: MediaCapabilities::default(),
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
        manifest_cache: Arc::new(BoundedManifestCache::default()),
        ready_cache: Arc::new(BoundedReadyStatusCache::default()),
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: AppState::build_playback_signer(&cfg.auth),
        metrics: Arc::new(PrometheusMetricsRecorder::new()),
        shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    (state, metadata)
}

fn sign_rs256_jwt(priv_key: &RsaPrivateKey, kid: &str, claims: &Value) -> String {
    let header_json =
        serde_json::to_vec(&json!({ "alg": "RS256", "typ": "JWT", "kid": kid })).unwrap();
    let payload_json = serde_json::to_vec(claims).unwrap();
    let h_b64 = URL_SAFE_NO_PAD.encode(header_json);
    let p_b64 = URL_SAFE_NO_PAD.encode(payload_json);
    let input = format!("{h_b64}.{p_b64}");
    let signing_key = RsaSigningKey::<RsaSha256>::new(priv_key.clone());
    let sig = signing_key.sign(input.as_bytes()).to_bytes();
    let s_b64 = URL_SAFE_NO_PAD.encode(sig.as_ref());
    format!("{input}.{s_b64}")
}

fn rsa_to_jwk(priv_key: &RsaPrivateKey, kid: &str) -> Value {
    let pub_key = priv_key.to_public_key();
    let n_b64 = URL_SAFE_NO_PAD.encode(pub_key.n().to_bytes_be());
    let e_b64 = URL_SAFE_NO_PAD.encode(pub_key.e().to_bytes_be());
    json!({
        "kty": "RSA",
        "alg": "RS256",
        "use": "sig",
        "kid": kid,
        "n": n_b64,
        "e": e_b64,
    })
}

async fn spawn_jwks_server(initial_jwks: Value) -> (String, Arc<RwLock<Value>>) {
    let jwks = Arc::new(RwLock::new(initial_jwks));
    let jwks_srv = Arc::clone(&jwks);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let jwks = Arc::clone(&jwks_srv);
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let body = jwks.read().unwrap().to_string();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}/.well-known/jwks.json"), jwks)
}

#[tokio::test]
async fn oidc_jwks_verifies_rs256_extracts_tenant_and_refreshes_on_key_rotation() {
    let mut rng = rand::thread_rng();
    let key1 = RsaPrivateKey::new(&mut rng, 2048).unwrap();
    let key2 = RsaPrivateKey::new(&mut rng, 2048).unwrap();

    let (jwks_uri, jwks_state) =
        spawn_jwks_server(json!({ "keys": [rsa_to_jwk(&key1, "kid-1")] })).await;

    let auth_cfg = AuthConfig {
        mode: AuthMode::Oidc,
        oidc_jwks_uri: Some(jwks_uri),
        jwt_issuer: Some("https://idp.example.com".into()),
        jwt_audience: Some("stream-api".into()),
        oidc_tenant_claim: Some("org_id".into()),
        ..Default::default()
    };
    let policy = build_auth_policy(&auth_cfg).unwrap();
    let exp = Utc::now().timestamp() + 300;

    let tok1 = sign_rs256_jwt(
        &key1,
        "kid-1",
        &json!({
            "sub": "alice",
            "org_id": "tenant-acme",
            "roles": ["writer"],
            "iss": "https://idp.example.com",
            "aud": "stream-api",
            "exp": exp,
        }),
    );
    let scope1 = policy
        .authorize(AuthContext {
            bearer_token: Some(tok1),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(scope1.subject.as_deref(), Some("alice"));
    assert_eq!(scope1.tenant_id.as_deref(), Some("tenant-acme"));
    assert_eq!(scope1.roles, vec!["writer"]);

    // Rotate JWKS to kid-2 and ensure cache misses trigger automatic JWKS refresh without restart!
    *jwks_state.write().unwrap() = json!({ "keys": [rsa_to_jwk(&key2, "kid-2")] });

    let tok2 = sign_rs256_jwt(
        &key2,
        "kid-2",
        &json!({
            "sub": "bob",
            "org_id": "tenant-beta",
            "roles": ["admin"],
            "iss": "https://idp.example.com",
            "aud": ["stream-api"],
            "exp": exp,
        }),
    );
    let scope2 = policy
        .authorize(AuthContext {
            bearer_token: Some(tok2),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(scope2.tenant_id.as_deref(), Some("tenant-beta"));
    assert!(scope2.is_admin());

    // Wrong issuer or unknown kid must still be rejected cleanly.
    let bad_tok = sign_rs256_jwt(
        &key2,
        "kid-unknown",
        &json!({
            "sub": "mallory",
            "iss": "https://idp.example.com",
            "aud": "stream-api",
            "exp": exp,
        }),
    );
    let err = policy
        .authorize(AuthContext {
            bearer_token: Some(bad_tok),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), "unauthorized");
}

#[tokio::test]
async fn oidc_jwks_throttles_unknown_kid_floods_and_blocks_redirects() {
    let mut rng = rand::thread_rng();
    let key = RsaPrivateKey::new(&mut rng, 2048).unwrap();
    let fetch_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    let jwks_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let jwks_addr = jwks_listener.local_addr().unwrap();
    let jwks_body = json!({ "keys": [rsa_to_jwk(&key, "kid-live")] }).to_string();
    let fetch_counter_srv = Arc::clone(&fetch_count);
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = jwks_listener.accept().await {
            let body = jwks_body.clone();
            let counter = Arc::clone(&fetch_counter_srv);
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    let auth_cfg = AuthConfig {
        mode: AuthMode::Oidc,
        oidc_jwks_uri: Some(format!("http://{jwks_addr}/.well-known/jwks.json")),
        jwt_issuer: Some("https://idp.example.com".into()),
        jwt_audience: Some("stream-api".into()),
        ..Default::default()
    };
    let policy = build_auth_policy(&auth_cfg).unwrap();
    let exp = Utc::now().timestamp() + 300;
    for idx in 0..10 {
        let tok = sign_rs256_jwt(
            &key,
            &format!("bogus-{idx}"),
            &json!({
                "sub": "attacker",
                "iss": "https://idp.example.com",
                "aud": "stream-api",
                "exp": exp,
            }),
        );
        let err = policy
            .authorize(AuthContext {
                bearer_token: Some(tok),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), "unauthorized");
    }
    assert!(
        fetch_count.load(std::sync::atomic::Ordering::SeqCst) <= 2,
        "unknown-kid flood should be throttled to <= 2 outbound JWKS fetches"
    );

    // HTTP redirect (302 -> 169.254.169.254) must NOT be followed
    let redir_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let redir_addr = redir_listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = redir_listener.accept().await {
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let resp = "HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/latest/meta-data/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    let redir_policy = build_auth_policy(&AuthConfig {
        mode: AuthMode::Oidc,
        oidc_jwks_uri: Some(format!("http://{redir_addr}/jwks.json")),
        ..Default::default()
    })
    .unwrap();
    let redir_tok = sign_rs256_jwt(&key, "kid-live", &json!({ "sub": "a", "exp": exp }));
    assert!(redir_policy
        .authorize(AuthContext {
            bearer_token: Some(redir_tok),
            ..Default::default()
        })
        .await
        .is_err());
}

async fn spawn_mock_s3_endpoint() -> String {
    use std::collections::HashMap;
    use std::sync::Mutex;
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
                let hdr_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let mut lines = hdr_str.split("\r\n");
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let raw_path = parts.next().unwrap_or("/");
                let (path, query) = raw_path.split_once('?').unwrap_or((raw_path, ""));
                let content_len: usize = hdr_str
                    .split("\r\n")
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.trim()
                            .eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())?
                    })
                    .unwrap_or(0);
                while buf.len() < header_end + content_len {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = buf[header_end..buf.len().min(header_end + content_len)].to_vec();
                let key = path.trim_start_matches('/').to_string();
                if method == "GET" && query.contains("list-type=2") {
                    let xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>test</Name><IsTruncated>false</IsTruncated></ListBucketResult>";
                    let resp = format!("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}", xml.len());
                    let _ = stream.write_all(resp.as_bytes()).await;
                    return;
                }
                match method {
                    "PUT" => {
                        store.lock().unwrap().insert(key, body);
                        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nETag: \"mock\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
                    }
                    "HEAD" => {
                        let len = store.lock().unwrap().get(&key).map(|d| d.len());
                        if let Some(len) = len {
                            let hdr = format!("HTTP/1.1 200 OK\r\nETag: \"mock\"\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n");
                            let _ = stream.write_all(hdr.as_bytes()).await;
                        } else {
                            let _ = stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
                        }
                    }
                    "GET" => {
                        let data = store.lock().unwrap().get(&key).cloned();
                        if let Some(d) = data {
                            let hdr = format!("HTTP/1.1 200 OK\r\nETag: \"mock\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", d.len());
                            let _ = stream.write_all(hdr.as_bytes()).await;
                            let _ = stream.write_all(&d).await;
                        } else {
                            let _ = stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
                        }
                    }
                    "DELETE" => {
                        store.lock().unwrap().remove(&key);
                        let _ = stream
                            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                            .await;
                    }
                    _ => {
                        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
                    }
                }
            });
        }
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn manifest_dry_run_apply_redacted_export_and_rollback_lifecycle() {
    let s3_ep = spawn_mock_s3_endpoint().await;
    let dir = TempDir::new().unwrap();
    let cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "admin-key-123".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    let (state, metadata) = setup_test_state(&dir, cfg).await;
    let app = build_router(state, None);

    // 1. Dry-run invalid manifest must be valid=false and perform ZERO mutations.
    let bad_yaml = "api_version: wrong/v1\nkind: Unknown\n";
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/dry-run")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(bad_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let dry_report: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(dry_report["valid"], false);
    assert!(metadata
        .list_deployment_manifests(10)
        .await
        .unwrap()
        .is_empty());

    // 2. Apply v1 manifest (embedded compute, empty storage_profiles)
    let v1_yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: prod-cluster
spec:
  compute:
    topology: embedded
    worker_executor: embedded
    max_concurrent_jobs: 2
    accel: auto
  auth_idp:
    mode: api_key
  media_defaults:
    encryption_mode: none
"#;
    let apply1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v1_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply1.status(), StatusCode::OK);
    let apply1_json: Value =
        serde_json::from_slice(&apply1.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(apply1_json["revision"]["version"], 1);

    // 3. Apply v2 manifest containing raw S3 credentials -> DB stores redacted secret:// only!
    let v2_yaml = format!(
        r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: prod-cluster
spec:
  compute:
    topology: eks
    worker_executor: kubernetes_job
    worker_image: ghcr.io/example/stream-server:v1
    max_concurrent_jobs: 4
    accel: auto
  storage_profiles:
    - id: s3_prod
      provider: s3
      endpoint: {s3_ep}
      bucket: media-prod-bucket
      region: us-east-1
      is_default_upload: true
      enabled: true
      access_key_id: AKIAIOSFODNN7EXAMPLE
      secret_access_key: wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
  auth_idp:
    mode: api_key
  media_defaults:
    remux_if_compatible: true
    encryption_mode: aes128
"#
    );
    let apply2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v2_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    let status2 = apply2.status();
    let bytes2 = apply2.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        status2,
        StatusCode::OK,
        "apply2 failed: {}",
        String::from_utf8_lossy(&bytes2)
    );
    let apply2_json: Value = serde_json::from_slice(&bytes2).unwrap();
    assert_eq!(apply2_json["revision"]["version"], 2);
    assert!(!apply2_json["redacted_yaml"]
        .as_str()
        .unwrap()
        .contains("wJalrXUtnFEMI"));

    // 4. GET /v1/admin/manifest export must never expose raw secrets
    let exported = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/admin/manifest")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(exported.status(), StatusCode::OK);
    let exported_yaml = String::from_utf8(
        exported
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(exported_yaml.contains("secret://profile/s3_prod"));
    assert!(!exported_yaml.contains("wJalrXUtnFEMI"));
    assert!(!exported_yaml.contains("AKIAIOSFODNN7EXAMPLE"));

    // 5. Rollback to v1 creates v3 active revision matching v1
    let rb = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/rollback/1")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rb.status(), StatusCode::OK);
    let rb_json: Value =
        serde_json::from_slice(&rb.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(rb_json["revision"]["version"], 3);
    assert_eq!(
        rb_json["manifest"]["spec"]["compute"]["topology"],
        "embedded"
    );
    assert_eq!(
        rb_json["manifest"]["spec"]["storage_profiles"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
}

#[tokio::test]
async fn aes128_encryption_key_endpoint_enforces_auth_and_matches_worker_key() {
    let dir = TempDir::new().unwrap();
    let master = "aes128-shared-cluster-master-secret-32b";
    struct MasterKeyRestore(Option<String>);
    impl Drop for MasterKeyRestore {
        fn drop(&mut self) {
            match self.0.take() {
                Some(v) => std::env::set_var("STREAM_MASTER_KEY", v),
                None => std::env::remove_var("STREAM_MASTER_KEY"),
            }
        }
    }
    let _master_restore = MasterKeyRestore(std::env::var("STREAM_MASTER_KEY").ok());
    std::env::set_var("STREAM_MASTER_KEY", master);
    let mut cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            allow_public_streams: false,
            api_keys: vec![
                ApiKeyEntry {
                    key: "tenant-a-key".into(),
                    tenant_id: Some("tenant-a".into()),
                    roles: vec!["reader".into()],
                },
                ApiKeyEntry {
                    key: "tenant-b-key".into(),
                    tenant_id: Some("tenant-b".into()),
                    roles: vec!["reader".into()],
                },
            ],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.auth.jwt_hs256_secret = Some(master.into());
    cfg.transcoder.encryption_mode = "aes-128".into();

    let (state, metadata) = setup_test_state(&dir, cfg).await;
    let mut video = VideoAsset::new_vod(
        "vid_aes_1",
        Some("Encrypted".into()),
        Some("src.mp4".into()),
        None,
    );
    video.tenant_id = Some("tenant-a".into());
    video.status = VideoStatus::Ready;
    video.manifest_mode = ManifestMode::Vod;
    video.source_type = SourceType::VodUpload;
    video.hls_master_key = Some("videos/vid_aes_1/cmaf/master.m3u8".into());
    let now = Utc::now();
    let upload = UploadSession {
        id: "upl_aes_1".into(),
        video_id: video.id.clone(),
        target_key: "videos/vid_aes_1/raw/src.mp4".into(),
        storage_upload_id: None,
        total_bytes: 1024,
        received_bytes: 1024,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    metadata.create_video(&video, &upload).await.unwrap();

    let app = build_router(state, None);

    // 1. Unauthenticated caller must get 401
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_aes_1/encryption.key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Wrong tenant must be rejected without revealing cross-tenant media
    let cross_tenant = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_aes_1/encryption.key")
                .header(header::AUTHORIZATION, "Bearer tenant-b-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(matches!(
        cross_tenant.status(),
        StatusCode::NOT_FOUND | StatusCode::FORBIDDEN
    ));

    // 3. Owning tenant receives exact 16-byte raw key with Cache-Control: private, no-store
    let ok_resp = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_aes_1/encryption.key")
                .header(header::AUTHORIZATION, "Bearer tenant-a-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);
    let cache_hdr = ok_resp
        .headers()
        .get(header::CACHE_CONTROL)
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(cache_hdr.contains("no-store"));
    let body = ok_resp.into_body().collect().await.unwrap().to_bytes();
    let expected_key = StaticAes128KeyProvider::new(master)
        .unwrap()
        .derive_raw_key("vid_aes_1");
    assert_eq!(&body[..], &expected_key[..]);

    // 4. RuntimePolicy encryption_mode: "aes128" activates key endpoint even when boot config is "none"
    let dir2 = TempDir::new().unwrap();
    let mut cfg2 = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            allow_public_streams: false,
            api_keys: vec![ApiKeyEntry {
                key: "tenant-a-key".into(),
                tenant_id: Some("tenant-a".into()),
                roles: vec!["reader".into()],
            }],
            jwt_hs256_secret: Some(master.into()),
            ..Default::default()
        },
        ..Default::default()
    };
    cfg2.transcoder.encryption_mode = "none".into();
    let (state2, metadata2) = setup_test_state(&dir2, cfg2).await;
    state2
        .runtime_policy
        .set(stream_core::RuntimePolicySnapshot {
            media: stream_core::MediaDefaultsSpec {
                encryption_mode: "aes128".into(),
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    let mut video2 = video.clone();
    video2.id = "vid_aes_rt".into();
    let mut upload2 = upload.clone();
    upload2.id = "upl_aes_rt".into();
    upload2.video_id = "vid_aes_rt".into();
    metadata2.create_video(&video2, &upload2).await.unwrap();

    let app2 = build_router(state2, None);
    let rt_resp = app2
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid_aes_rt/encryption.key")
                .header(header::AUTHORIZATION, "Bearer tenant-a-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rt_resp.status(), StatusCode::OK);
    let rt_body = rt_resp.into_body().collect().await.unwrap().to_bytes();
    let expected_rt_key = StaticAes128KeyProvider::new(master)
        .unwrap()
        .derive_raw_key("vid_aes_rt");
    assert_eq!(&rt_body[..], &expected_rt_key[..]);
}

#[tokio::test]
async fn apply_manifest_preserves_secret_ref_when_updating_flags() {
    let s3_ep = spawn_mock_s3_endpoint().await;
    let dir = TempDir::new().unwrap();
    let cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "admin-key-123".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    let (state, metadata) = setup_test_state(&dir, cfg).await;
    let resolver = Arc::clone(&state.storage_resolver);
    let app = build_router(state, None);

    // 1. Initial apply creates 'r2' profile with plaintext credentials and delete_raw_after_ready: false
    let v1_yaml = format!(
        r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: prod-cluster
spec:
  compute:
    topology: embedded
    worker_executor: embedded
    max_concurrent_jobs: 2
  storage_profiles:
    - id: r2
      provider: r2
      endpoint: {s3_ep}
      bucket: r2-media-prod
      region: auto
      public_base_url: https://cdn.example.com
      delete_raw_after_ready: false
      is_default_upload: true
      enabled: true
      access_key_id: AKIA_R2_INITIAL
      secret_access_key: SECRET_R2_INITIAL_VALUE
  auth_idp:
    mode: api_key
"#
    );
    let apply1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v1_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply1.status(), StatusCode::OK);
    let initial_record = metadata.get_storage_profile("r2").await.unwrap().unwrap();
    assert_eq!(resolver.delete_raw_after_ready("r2"), Some(false));

    // 2. Apply non-secret update omitting access_key_id & secret_access_key, using secret://profile/r2
    let v2_yaml = format!(
        r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: prod-cluster
spec:
  compute:
    topology: embedded
    worker_executor: embedded
    max_concurrent_jobs: 2
  storage_profiles:
    - id: r2
      provider: r2
      endpoint: {s3_ep}
      bucket: r2-media-prod
      region: auto
      public_base_url: https://cdn.example.com
      delete_raw_after_ready: true
      is_default_upload: true
      enabled: true
      secret_ref: secret://profile/r2
  auth_idp:
    mode: api_key
"#
    );
    let apply2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v2_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply2.status(), StatusCode::OK);

    // 3. Verify DB & resolver reflect delete_raw_after_ready = true while preserving encrypted secret ciphertext
    let updated_record = metadata.get_storage_profile("r2").await.unwrap().unwrap();
    assert_eq!(
        updated_record.encrypted_secrets_json,
        initial_record.encrypted_secrets_json
    );
    assert_eq!(updated_record.version, initial_record.version + 1);
    assert_eq!(resolver.delete_raw_after_ready("r2"), Some(true));
    assert!(resolver.status().r2.delete_raw_after_ready);

    // 4. Verify R2 backend credentials still function end-to-end
    let r2_backend = resolver.resolve("r2").unwrap();
    r2_backend
        .put_bytes("probe/check.txt", bytes::Bytes::from_static(b"ok"))
        .await
        .unwrap();
    let meta = r2_backend.stat("probe/check.txt").await.unwrap();
    assert_eq!(meta.size, 2);

    // 5. Brand-new non-local profile omitting secret_access_key must still fail cleanly with 400
    let invalid_new_yaml = format!(
        r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: prod-cluster
spec:
  compute:
    topology: embedded
    worker_executor: embedded
  storage_profiles:
    - id: brand_new_s3
      provider: s3
      endpoint: {s3_ep}
      bucket: new-bucket
      region: us-east-1
      secret_ref: secret://profile/brand_new_s3
  auth_idp:
    mode: api_key
"#
    );
    let bad_apply = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(invalid_new_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_apply.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn rollback_manifest_resyncs_storage_profiles_and_broadcasts_control_bus() {
    let s3_ep = spawn_mock_s3_endpoint().await;
    let dir = TempDir::new().unwrap();
    let cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "admin-key-123".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    let (state, metadata) = setup_test_state(&dir, cfg).await;
    let resolver = Arc::clone(&state.storage_resolver);
    let control_bus = Arc::clone(&state.control_bus);
    let app = build_router(state, None);

    // 1. Apply v1: r2 is default (delete_raw_after_ready: false), s3_backup is secondary
    let v1_yaml = format!(
        r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: prod-cluster
spec:
  compute:
    topology: embedded
    worker_executor: embedded
  storage_profiles:
    - id: r2
      provider: r2
      endpoint: {s3_ep}
      bucket: r2-bucket
      region: auto
      delete_raw_after_ready: false
      is_default_upload: true
      enabled: true
      access_key_id: AKIA_R2
      secret_access_key: SECRET_R2
    - id: s3_backup
      provider: s3
      endpoint: {s3_ep}
      bucket: s3-bucket
      region: us-east-1
      delete_raw_after_ready: false
      is_default_upload: false
      enabled: true
      access_key_id: AKIA_S3
      secret_access_key: SECRET_S3
  auth_idp:
    mode: api_key
"#
    );
    let apply1 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v1_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply1.status(), StatusCode::OK);
    assert_eq!(resolver.default_upload_location(), "r2");
    assert_eq!(resolver.status().r2.public_base_url, None);

    // 2. Apply v2: flip is_default_upload to s3_backup, set public_base_url on r2, and toggle delete_raw_after_ready: true (using secret_ref)
    let v2_yaml = format!(
        r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: prod-cluster
spec:
  compute:
    topology: embedded
    worker_executor: embedded
  storage_profiles:
    - id: r2
      provider: r2
      endpoint: {s3_ep}
      bucket: r2-bucket
      region: auto
      public_base_url: https://cdn.example.com
      delete_raw_after_ready: true
      is_default_upload: false
      enabled: true
      secret_ref: secret://profile/r2
    - id: s3_backup
      provider: s3
      endpoint: {s3_ep}
      bucket: s3-bucket
      region: us-east-1
      delete_raw_after_ready: true
      is_default_upload: true
      enabled: true
      secret_ref: secret://profile/s3_backup
  auth_idp:
    mode: api_key
"#
    );
    let apply2 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v2_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply2.status(), StatusCode::OK);
    assert_eq!(resolver.default_upload_location(), "s3_backup");
    assert_eq!(resolver.delete_raw_after_ready("r2"), Some(true));
    assert_eq!(
        resolver.status().r2.public_base_url.as_deref(),
        Some("https://cdn.example.com")
    );
    assert_eq!(
        resolver.resolve("r2").unwrap().public_url("k").as_deref(),
        Some("https://cdn.example.com/k")
    );

    // 3. Subscribe to ClusterControlBus, then rollback to v1
    let mut rx = control_bus.subscribe();
    let rb = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/rollback/1")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rb.status(), StatusCode::OK);

    // 4. Verify live StorageResolver & DB revert to v1 default, flags, and cleared public_base_url
    assert_eq!(resolver.default_upload_location(), "r2");
    assert_eq!(resolver.delete_raw_after_ready("r2"), Some(false));
    assert_eq!(resolver.delete_raw_after_ready("s3_backup"), Some(false));
    assert_eq!(resolver.status().r2.public_base_url, None);
    assert_eq!(resolver.resolve("r2").unwrap().public_url("k"), None);
    assert!(
        metadata
            .get_storage_profile("r2")
            .await
            .unwrap()
            .unwrap()
            .is_default_upload
    );
    assert!(
        !metadata
            .get_storage_profile("s3_backup")
            .await
            .unwrap()
            .unwrap()
            .is_default_upload
    );

    // 5. Verify ClusterControlBus received StorageProfileChanged events during rollback
    let mut changed_profiles = Vec::new();
    while let Ok(evt) = rx.try_recv() {
        if let ClusterEvent::StorageProfileChanged { profile_id, .. } = evt {
            changed_profiles.push(profile_id);
        }
    }
    assert!(
        changed_profiles.contains(&"r2".to_string()),
        "expected StorageProfileChanged for 'r2', got {changed_profiles:?}"
    );
    assert!(
        changed_profiles.contains(&"s3_backup".to_string()),
        "expected StorageProfileChanged for 's3_backup', got {changed_profiles:?}"
    );
}

#[tokio::test]
async fn batch_apply_is_atomic_on_invalid_third_doc() {
    let s3_ep = spawn_mock_s3_endpoint().await;
    let dir = TempDir::new().unwrap();
    let cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "admin-key-123".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    let (state, metadata) = setup_test_state(&dir, cfg).await;
    let resolver = Arc::clone(&state.storage_resolver);
    let app = build_router(state, None);

    // Doc 1: valid StorageProfile, Doc 2: valid RuntimePolicy, Doc 3: invalid DispatchPolicy (missing worker_image)
    let multi_yaml = format!(
        r#"---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: batch-r2
spec:
  id: r2_atomic
  provider: r2
  endpoint: {s3_ep}
  bucket: atomic-bucket
  region: auto
  access_key_id: ak_atomic
  secret_access_key: sk_atomic
  is_default_upload: true
  enabled: true
---
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: batch-rt
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    remux_if_compatible: true
    encryption_mode: none
---
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: broken-dispatch
spec:
  topology: eks
  worker_executor: kubernetes_job
  max_concurrent_jobs: 4
"#
    );

    let resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(multi_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Doc 1 & Doc 2 MUST remain completely unpersisted!
    assert!(metadata.list_storage_profiles().await.unwrap().is_empty());
    assert!(resolver.resolve("r2_atomic").is_err());
    assert!(metadata.get_runtime_policy().await.unwrap().is_none());
}

#[tokio::test]
async fn batch_apply_preflights_storage_profile_credentials_and_aborts_atomically() {
    let s3_ep = spawn_mock_s3_endpoint().await;
    let dir = TempDir::new().unwrap();
    let cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "admin-key-123".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    let (state, metadata) = setup_test_state(&dir, cfg).await;
    let resolver = Arc::clone(&state.storage_resolver);
    let app = build_router(state, None);

    // Doc 1 is completely valid; Doc 2 is a valid RuntimePolicy; Doc 3 has secret_access_key set
    // but omits required `bucket` (would fail inside ClusterStorageResolver::upsert_profile).
    let missing_bucket_yaml = format!(
        r#"---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: valid-first
spec:
  id: r2_valid_first
  provider: r2
  endpoint: {s3_ep}
  bucket: valid-bucket
  region: auto
  access_key_id: ak_valid
  secret_access_key: sk_valid
  is_default_upload: true
  enabled: true
---
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: valid-rt
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    remux_if_compatible: true
    encryption_mode: none
---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: missing-bucket-third
spec:
  id: s3_missing_bucket
  provider: s3
  endpoint: {s3_ep}
  region: us-east-1
  access_key_id: ak_third
  secret_access_key: sk_third
  enabled: true
"#
    );

    // Both dry-run and apply MUST reject Doc 3 upfront with 400 Bad Request, leaving Doc 1 & 2 unpersisted.
    let dry_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch?dry_run=true")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(missing_bucket_yaml.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dry_resp.status(), StatusCode::BAD_REQUEST);

    let apply_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(missing_bucket_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply_resp.status(), StatusCode::BAD_REQUEST);

    // Crucial atomicity check: Doc 1 must NOT be persisted in DB or resolver!
    assert!(metadata.list_storage_profiles().await.unwrap().is_empty());
    assert!(resolver.resolve("r2_valid_first").is_err());
    assert!(metadata.get_runtime_policy().await.unwrap().is_none());

    // Also verify missing access_key_id and invalid profile id syntax fail upfront without persisting Doc 1.
    let bad_id_yaml = format!(
        r#"---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: valid-first
spec:
  id: r2_valid_first
  provider: r2
  endpoint: {s3_ep}
  bucket: valid-bucket
  region: auto
  access_key_id: ak_valid
  secret_access_key: sk_valid
  enabled: true
---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: bad-id-doc
spec:
  id: "bad/id*chars"
  provider: s3
  endpoint: {s3_ep}
  bucket: some-bucket
  access_key_id: ak_bad
  secret_access_key: sk_bad
  enabled: true
"#
    );
    let bad_id_resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(bad_id_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_id_resp.status(), StatusCode::BAD_REQUEST);
    assert!(metadata.list_storage_profiles().await.unwrap().is_empty());
    assert!(resolver.resolve("r2_valid_first").is_err());
}

#[tokio::test]
async fn batch_apply_probes_endpoints_in_preflight_and_aborts_before_persisting_first_doc() {
    let s3_ep = spawn_mock_s3_endpoint().await;
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_port = dead_listener.local_addr().unwrap().port();
    drop(dead_listener);
    let dead_ep = format!("http://127.0.0.1:{dead_port}");

    let dir = TempDir::new().unwrap();
    let cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "admin-key-123".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    let (state, metadata) = setup_test_state(&dir, cfg).await;
    let resolver = Arc::clone(&state.storage_resolver);
    let app = build_router(state, None);

    let multi_yaml = format!(
        r#"---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: reachable-first
spec:
  id: r2_reachable
  provider: r2
  endpoint: {s3_ep}
  bucket: reachable-bucket
  region: auto
  access_key_id: ak_ok
  secret_access_key: sk_ok
  is_default_upload: true
  enabled: true
---
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: valid-rt
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    remux_if_compatible: true
    encryption_mode: none
---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: unreachable-third
spec:
  id: s3_unreachable
  provider: s3
  endpoint: {dead_ep}
  bucket: dead-bucket
  region: us-east-1
  access_key_id: ak_dead
  secret_access_key: sk_dead
  enabled: true
"#
    );

    // Dry-run validates syntax/fields/SSRF/backend build without hitting external network endpoints.
    let dry_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch?dry_run=true")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(multi_yaml.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dry_resp.status(), StatusCode::OK);

    // Live apply runs connectivity probe in preflight and fails BEFORE persisting Doc 1 or Doc 2.
    let apply_resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(multi_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        !apply_resp.status().is_success(),
        "expected non-2xx when Doc 3 endpoint is unreachable, got {}",
        apply_resp.status()
    );
    assert!(
        metadata.list_storage_profiles().await.unwrap().is_empty(),
        "Doc 1 must NOT be persisted when Doc 3 connectivity probe fails"
    );
    assert!(resolver.resolve("r2_reachable").is_err());
    assert!(metadata.get_runtime_policy().await.unwrap().is_none());
}

#[derive(Debug)]
struct FailingBatchMeta {
    inner: Arc<SqliteMetadataStore>,
    fail_upsert_runtime_policy: std::sync::atomic::AtomicBool,
    fail_save_deployment_manifest: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl MetadataStore for FailingBatchMeta {
    async fn create_video(
        &self,
        asset: &VideoAsset,
        upload: &UploadSession,
    ) -> stream_core::CoreResult<()> {
        self.inner.create_video(asset, upload).await
    }
    async fn get_video(&self, video_id: &str) -> stream_core::CoreResult<VideoAsset> {
        self.inner.get_video(video_id).await
    }
    async fn list_videos(
        &self,
        limit: u32,
        offset: u32,
    ) -> stream_core::CoreResult<Vec<VideoAsset>> {
        self.inner.list_videos(limit, offset).await
    }
    async fn transition_video_status(
        &self,
        video_id: &str,
        next: VideoStatus,
        progress_pct: Option<u8>,
        error_message: Option<&str>,
    ) -> stream_core::CoreResult<()> {
        self.inner
            .transition_video_status(video_id, next, progress_pct, error_message)
            .await
    }
    async fn set_video_metadata(
        &self,
        video_id: &str,
        duration_secs: f64,
        width: u32,
        height: u32,
        has_dash: bool,
    ) -> stream_core::CoreResult<()> {
        self.inner
            .set_video_metadata(video_id, duration_secs, width, height, has_dash)
            .await
    }
    async fn save_renditions(
        &self,
        video_id: &str,
        renditions: &[stream_core::Rendition],
    ) -> stream_core::CoreResult<()> {
        self.inner.save_renditions(video_id, renditions).await
    }
    async fn get_renditions(
        &self,
        video_id: &str,
    ) -> stream_core::CoreResult<Vec<stream_core::Rendition>> {
        self.inner.get_renditions(video_id).await
    }
    async fn get_upload_session(&self, upload_id: &str) -> stream_core::CoreResult<UploadSession> {
        self.inner.get_upload_session(upload_id).await
    }
    async fn get_upload_by_video(
        &self,
        video_id: &str,
    ) -> stream_core::CoreResult<Option<UploadSession>> {
        self.inner.get_upload_by_video(video_id).await
    }
    async fn update_upload_offset(
        &self,
        upload_id: &str,
        bytes_received: u64,
        completed_at: Option<chrono::DateTime<Utc>>,
    ) -> stream_core::CoreResult<()> {
        self.inner
            .update_upload_offset(upload_id, bytes_received, completed_at)
            .await
    }
    async fn acquire_upload_writer(
        &self,
        upload_id: &str,
        expected_offset: u64,
        writer_token: &str,
        lease_secs: i64,
    ) -> stream_core::CoreResult<()> {
        self.inner
            .acquire_upload_writer(upload_id, expected_offset, writer_token, lease_secs)
            .await
    }
    async fn renew_upload_writer(
        &self,
        upload_id: &str,
        writer_token: &str,
        lease_secs: i64,
    ) -> stream_core::CoreResult<()> {
        self.inner
            .renew_upload_writer(upload_id, writer_token, lease_secs)
            .await
    }
    async fn record_upload_chunk(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        part: Option<&stream_core::UploadPartRecord>,
    ) -> stream_core::CoreResult<()> {
        self.inner
            .record_upload_chunk(upload_id, writer_token, expected_offset, new_offset, part)
            .await
    }
    async fn commit_upload_chunk_and_release(
        &self,
        upload_id: &str,
        writer_token: &str,
        expected_offset: u64,
        new_offset: u64,
        completed_at: Option<chrono::DateTime<Utc>>,
        part: Option<&stream_core::UploadPartRecord>,
    ) -> stream_core::CoreResult<()> {
        self.inner
            .commit_upload_chunk_and_release(
                upload_id,
                writer_token,
                expected_offset,
                new_offset,
                completed_at,
                part,
            )
            .await
    }
    async fn release_upload_writer(
        &self,
        upload_id: &str,
        writer_token: &str,
    ) -> stream_core::CoreResult<()> {
        self.inner
            .release_upload_writer(upload_id, writer_token)
            .await
    }
    async fn mark_upload_expired(
        &self,
        upload_id: &str,
        writer_token: &str,
    ) -> stream_core::CoreResult<()> {
        self.inner
            .mark_upload_expired(upload_id, writer_token)
            .await
    }
    async fn list_upload_parts(
        &self,
        upload_id: &str,
    ) -> stream_core::CoreResult<Vec<stream_core::UploadPartRecord>> {
        self.inner.list_upload_parts(upload_id).await
    }
    async fn find_expired_uploads(
        &self,
        older_than: chrono::DateTime<Utc>,
        limit: u32,
    ) -> stream_core::CoreResult<Vec<UploadSession>> {
        self.inner.find_expired_uploads(older_than, limit).await
    }
    async fn list_storage_profiles(
        &self,
    ) -> stream_core::CoreResult<Vec<stream_core::StorageProfileRecord>> {
        self.inner.list_storage_profiles().await
    }
    async fn get_storage_profile(
        &self,
        id: &str,
    ) -> stream_core::CoreResult<Option<stream_core::StorageProfileRecord>> {
        self.inner.get_storage_profile(id).await
    }
    async fn upsert_storage_profile(
        &self,
        profile: &stream_core::StorageProfileRecord,
        expected_version: Option<i64>,
    ) -> stream_core::CoreResult<stream_core::StorageProfileRecord> {
        self.inner
            .upsert_storage_profile(profile, expected_version)
            .await
    }
    async fn set_default_storage_profile(
        &self,
        id: &str,
        tenant_id: Option<&str>,
    ) -> stream_core::CoreResult<stream_core::StorageProfileRecord> {
        self.inner.set_default_storage_profile(id, tenant_id).await
    }
    async fn delete_storage_profile(&self, id: &str) -> stream_core::CoreResult<bool> {
        self.inner.delete_storage_profile(id).await
    }
    async fn list_deployment_manifests(
        &self,
        limit: u32,
    ) -> stream_core::CoreResult<Vec<stream_core::DeploymentManifestRecord>> {
        self.inner.list_deployment_manifests(limit).await
    }
    async fn get_deployment_manifest(
        &self,
        version: i64,
    ) -> stream_core::CoreResult<Option<stream_core::DeploymentManifestRecord>> {
        self.inner.get_deployment_manifest(version).await
    }
    async fn get_active_deployment_manifest(
        &self,
    ) -> stream_core::CoreResult<Option<stream_core::DeploymentManifestRecord>> {
        self.inner.get_active_deployment_manifest().await
    }
    async fn save_deployment_manifest(
        &self,
        checksum_sha256: &str,
        manifest_yaml: &str,
        applied_by: Option<&str>,
    ) -> stream_core::CoreResult<stream_core::DeploymentManifestRecord> {
        if self
            .fail_save_deployment_manifest
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(stream_core::CoreError::Database(
                "simulated save_deployment_manifest failure".into(),
            ));
        }
        self.inner
            .save_deployment_manifest(checksum_sha256, manifest_yaml, applied_by)
            .await
    }
    async fn get_runtime_policy(
        &self,
    ) -> stream_core::CoreResult<Option<stream_core::RuntimePolicySnapshot>> {
        self.inner.get_runtime_policy().await
    }
    async fn upsert_runtime_policy(
        &self,
        policy: &stream_core::RuntimePolicySnapshot,
    ) -> stream_core::CoreResult<stream_core::RuntimePolicySnapshot> {
        if self
            .fail_upsert_runtime_policy
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(stream_core::CoreError::Database(
                "simulated upsert_runtime_policy failure".into(),
            ));
        }
        self.inner.upsert_runtime_policy(policy).await
    }
    async fn get_auth_policy_state(
        &self,
    ) -> stream_core::CoreResult<Option<stream_core::AuthPolicyState>> {
        self.inner.get_auth_policy_state().await
    }
    async fn upsert_auth_policy_state(
        &self,
        policy: &stream_core::AuthPolicyState,
    ) -> stream_core::CoreResult<stream_core::AuthPolicyState> {
        self.inner.upsert_auth_policy_state(policy).await
    }
    async fn get_tenant_quota(
        &self,
        tenant_id: &str,
    ) -> stream_core::CoreResult<Option<stream_core::TenantQuotaPolicy>> {
        self.inner.get_tenant_quota(tenant_id).await
    }
    async fn list_tenant_quotas(
        &self,
    ) -> stream_core::CoreResult<Vec<stream_core::TenantQuotaPolicy>> {
        self.inner.list_tenant_quotas().await
    }
    async fn upsert_tenant_quota(
        &self,
        policy: &stream_core::TenantQuotaPolicy,
    ) -> stream_core::CoreResult<stream_core::TenantQuotaPolicy> {
        self.inner.upsert_tenant_quota(policy).await
    }
    async fn delete_tenant_quota(&self, tenant_id: &str) -> stream_core::CoreResult<bool> {
        self.inner.delete_tenant_quota(tenant_id).await
    }
    async fn try_acquire_maintenance_leader(
        &self,
        lock_key: i64,
    ) -> stream_core::CoreResult<Option<Box<dyn stream_core::MaintenanceLockGuard>>> {
        self.inner.try_acquire_maintenance_leader(lock_key).await
    }
    async fn list_api_keys(&self) -> stream_core::CoreResult<Vec<stream_core::ApiKeyRecord>> {
        self.inner.list_api_keys().await
    }
    async fn create_api_key(
        &self,
        record: &stream_core::ApiKeyRecord,
    ) -> stream_core::CoreResult<()> {
        self.inner.create_api_key(record).await
    }
    async fn revoke_api_key(
        &self,
        id: &str,
        now: chrono::DateTime<Utc>,
    ) -> stream_core::CoreResult<bool> {
        self.inner.revoke_api_key(id, now).await
    }
    async fn touch_api_key_last_used(
        &self,
        id: &str,
        now: chrono::DateTime<Utc>,
    ) -> stream_core::CoreResult<()> {
        self.inner.touch_api_key_last_used(id, now).await
    }
    async fn rollback_deployment_manifest(
        &self,
        version: i64,
        applied_by: Option<&str>,
    ) -> stream_core::CoreResult<stream_core::DeploymentManifestRecord> {
        self.inner
            .rollback_deployment_manifest(version, applied_by)
            .await
    }
    async fn record_audit_event(
        &self,
        event: &stream_core::AuditEvent,
    ) -> stream_core::CoreResult<()> {
        self.inner.record_audit_event(event).await
    }
    async fn list_audit_events(
        &self,
        tenant_id: Option<&str>,
        limit: u32,
    ) -> stream_core::CoreResult<Vec<stream_core::AuditEvent>> {
        self.inner.list_audit_events(tenant_id, limit).await
    }
    async fn count_active_videos_by_storage(
        &self,
        storage_location: &str,
    ) -> stream_core::CoreResult<u64> {
        self.inner
            .count_active_videos_by_storage(storage_location)
            .await
    }
    async fn health_check(&self) -> stream_core::CoreResult<()> {
        self.inner.health_check().await
    }
    async fn get_tenant_usage(
        &self,
        tenant_id: &str,
    ) -> stream_core::CoreResult<stream_core::TenantUsageSummary> {
        self.inner.get_tenant_usage(tenant_id).await
    }
}

#[tokio::test]
async fn batch_apply_step4_failure_compensates_profiles_untouched_default_and_manifest() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let s3_ep = spawn_mock_s3_endpoint().await;
    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "admin-key-123".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.storage.allow_private_endpoints = true;
    cfg.webhooks.allow_private_urls = true;
    cfg.security.allow_unauthenticated_admin = false;
    cfg.security.admin_bootstrap_token = Some("admin-bootstrap-test-secret-012345".into());

    let db_path = dir.path().join("comp.db");
    let raw_meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&format!(
            "sqlite://{}?mode=rwc",
            db_path.display()
        ))
        .await
        .unwrap(),
    );
    let failing_meta = Arc::new(FailingBatchMeta {
        inner: Arc::clone(&raw_meta),
        fail_upsert_runtime_policy: AtomicBool::new(false),
        fail_save_deployment_manifest: AtomicBool::new(false),
    });
    let metadata: Arc<dyn MetadataStore> = failing_meta.clone();

    let queue = Arc::new(SqliteJobQueue::new(raw_meta.pool().clone()));
    let primary: Arc<dyn stream_core::StorageBackend> =
        Arc::new(OpenDalStorage::from_config(&cfg.storage).await.unwrap());
    let cipher = Arc::new(LocalAesGcmCipher::from_key_bytes("comp-key", [9u8; 32]));
    let control_bus = Arc::new(InProcessControlBus::default());
    let resolver: Arc<dyn StorageResolver> = Arc::new(
        ClusterStorageResolver::new(
            StorageBackendKind::Local,
            Arc::clone(&primary),
            Arc::clone(&metadata),
            cipher,
            Some(control_bus.clone()),
            None,
            true,
            false,
        )
        .await
        .unwrap(),
    );
    let state = AppState {
        config: cfg.clone(),
        storage: primary,
        storage_resolver: Arc::clone(&resolver),
        metadata: Arc::clone(&metadata),
        queue,
        auth: build_auth_policy(&cfg.auth).unwrap(),
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus,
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
        playback_signer: AppState::build_playback_signer(&cfg.auth),
        metrics: Arc::new(PrometheusMetricsRecorder::new()),
        shutting_down: Arc::new(AtomicBool::new(false)),
    };
    let rt_cache = state.runtime_policy.clone();
    let app = build_router(state, None);

    // 1. Seed initial DeploymentManifest v1 with default profile `r2_default` and `remux_if_compatible: false`.
    let seed_yaml = format!(
        r#"api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: seed-v1
spec:
  compute:
    topology: embedded
    worker_executor: embedded
  storage_profiles:
    - id: r2_default
      provider: r2
      endpoint: {s3_ep}
      bucket: default-bucket
      region: auto
      access_key_id: ak_def
      secret_access_key: sk_def
      is_default_upload: true
      enabled: true
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p"]
    remux_if_compatible: false
    encryption_mode: none
"#
    );
    let seed_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(seed_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seed_resp.status(), StatusCode::OK);
    assert_eq!(resolver.default_upload_location(), "r2_default");
    assert_eq!(
        raw_meta
            .get_active_deployment_manifest()
            .await
            .unwrap()
            .unwrap()
            .version,
        1
    );

    // 2. Inject failure on `upsert_runtime_policy` while submitting a batch that adds `r2_new`
    //    (with `is_default_upload: true`, which clears untouched `r2_default`'s default flag!)
    //    AND includes a new `DeploymentManifest` (without listing `r2_default` in its own profiles).
    failing_meta
        .fail_upsert_runtime_policy
        .store(true, Ordering::SeqCst);
    let next_batch = format!(
        r#"---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: new-default
spec:
  id: r2_new
  provider: s3
  endpoint: {s3_ep}
  bucket: new-bucket
  region: us-east-1
  access_key_id: ak_new
  secret_access_key: sk_new
  is_default_upload: true
  enabled: true
---
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: v2-should-rollback
spec:
  compute:
    topology: embedded
    worker_executor: embedded
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    remux_if_compatible: true
    encryption_mode: none
"#
    );
    let fail_rt_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(next_batch.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail_rt_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);

    // Verify untouched `r2_default` keeps `is_default_upload == true`, `r2_new` is deleted,
    // runtime_policy remains at v1, and deployment_manifests remains at v1!
    let restored_default = raw_meta
        .get_storage_profile("r2_default")
        .await
        .unwrap()
        .expect("untouched r2_default must still exist");
    assert!(
        restored_default.is_default_upload,
        "untouched r2_default must retain is_default_upload=true after compensation"
    );
    assert_eq!(resolver.default_upload_location(), "r2_default");
    assert!(raw_meta
        .get_storage_profile("r2_new")
        .await
        .unwrap()
        .is_none());
    assert!(resolver.resolve("r2_new").is_err());
    let rt_after_fail1 = raw_meta.get_runtime_policy().await.unwrap().unwrap();
    assert_eq!(rt_after_fail1.version, 1);
    assert!(!rt_after_fail1.media.remux_if_compatible);
    assert_eq!(
        raw_meta
            .get_active_deployment_manifest()
            .await
            .unwrap()
            .unwrap()
            .version,
        1
    );

    // 3. Also test failure at the final step (`save_deployment_manifest`), proving profiles,
    //    untouched default, and runtime_policy/cache are all compensated cleanly.
    failing_meta
        .fail_upsert_runtime_policy
        .store(false, Ordering::SeqCst);
    failing_meta
        .fail_save_deployment_manifest
        .store(true, Ordering::SeqCst);

    let fail_rev_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(next_batch))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail_rev_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);

    assert!(
        raw_meta
            .get_storage_profile("r2_default")
            .await
            .unwrap()
            .unwrap()
            .is_default_upload
    );
    assert_eq!(resolver.default_upload_location(), "r2_default");
    assert!(raw_meta
        .get_storage_profile("r2_new")
        .await
        .unwrap()
        .is_none());
    assert!(resolver.resolve("r2_new").is_err());
    assert!(
        !raw_meta
            .get_runtime_policy()
            .await
            .unwrap()
            .unwrap()
            .media
            .remux_if_compatible
    );
    assert!(!rt_cache.get().await.media.remux_if_compatible);
    assert_eq!(
        raw_meta
            .get_active_deployment_manifest()
            .await
            .unwrap()
            .unwrap()
            .version,
        1
    );

    // 4. apply_manifest failing at save_deployment_manifest also compensates newly added TenantQuota & StorageProfile!
    let apply_fail_yaml = format!(
        r#"api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: apply-should-compensate
spec:
  compute:
    topology: embedded
    worker_executor: embedded
  storage_profiles:
    - id: r2_apply_new
      provider: s3
      endpoint: {s3_ep}
      bucket: apply-bucket
      region: us-east-1
      access_key_id: ak_apply
      secret_access_key: sk_apply
      enabled: true
  auth_idp:
    mode: api_key
  quotas:
    - tenant_id: apply-comp-tenant
      max_active_jobs: 7
"#
    );
    let fail_apply_resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(apply_fail_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail_apply_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(raw_meta
        .get_storage_profile("r2_apply_new")
        .await
        .unwrap()
        .is_none());
    assert!(raw_meta
        .get_tenant_quota("apply-comp-tenant")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn batch_apply_updates_runtime_policy_and_prunes_with_active_video_guard() {
    let s3_ep = spawn_mock_s3_endpoint().await;
    let dir = TempDir::new().unwrap();
    let cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "admin-key-123".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    let (state, metadata) = setup_test_state(&dir, cfg).await;
    let control_bus = Arc::clone(&state.control_bus);
    let resolver = Arc::clone(&state.storage_resolver);
    let rt_cache = state.runtime_policy.clone();
    let app = build_router(state.clone(), None);
    let mut rx = control_bus.subscribe();

    // 1. Dry-run valid batch leaves DB empty
    let v1_batch = format!(
        r#"---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-keep
spec:
  id: r2_keep
  provider: r2
  endpoint: {s3_ep}
  bucket: keep-bucket
  region: auto
  access_key_id: ak_keep
  secret_access_key: sk_keep
  is_default_upload: true
  enabled: true
---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-drop
spec:
  id: r2_drop
  provider: s3
  endpoint: {s3_ep}
  bucket: drop-bucket
  region: us-east-1
  access_key_id: ak_drop
  secret_access_key: sk_drop
  is_default_upload: false
  enabled: true
---
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: runtime-defaults
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    remux_if_compatible: true
    encryption_mode: aes128
---
api_version: streamstudio.io/v1alpha1
kind: DispatchPolicy
metadata:
  name: dispatch-defaults
spec:
  topology: eks
  worker_executor: kubernetes_job
  worker_image: ghcr.io/example/worker:v1
  max_concurrent_jobs: 4
"#
    );

    let dry_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch?dry_run=true")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v1_batch.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dry_resp.status(), StatusCode::OK);
    let dry_json: Value =
        serde_json::from_slice(&dry_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(dry_json["dry_run"], true);
    assert!(metadata.list_storage_profiles().await.unwrap().is_empty());
    assert!(metadata.get_runtime_policy().await.unwrap().is_none());

    // 2. Apply batch
    let apply_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v1_batch))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply_resp.status(), StatusCode::OK);
    assert_eq!(resolver.default_upload_location(), "r2_keep");
    assert!(resolver.resolve("r2_drop").is_ok());

    let rt_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/admin/runtime-policy")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rt_resp.status(), StatusCode::OK);
    let rt_json: Value =
        serde_json::from_slice(&rt_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(rt_json["version"], 1);
    assert_eq!(rt_json["media"]["remux_if_compatible"], true);
    assert_eq!(rt_json["media"]["profiles"], json!(["360p", "720p"]));
    assert_eq!(rt_json["dispatch"]["worker_executor"], "kubernetes_job");
    assert_eq!(rt_cache.get().await.version, 1);
    assert!(rt_cache.get().await.media.remux_if_compatible);

    let mut saw_rt_event = false;
    while let Ok(evt) = rx.try_recv() {
        if matches!(evt, ClusterEvent::RuntimePolicyChanged { version: 1 }) {
            saw_rt_event = true;
        }
    }
    assert!(saw_rt_event, "expected ClusterEvent::RuntimePolicyChanged");

    // 3. Create an active non-deleted video on r2_drop, then try prune=true without force_prune -> 409 Conflict
    let now = Utc::now();
    let mut vid = VideoAsset::new_vod("vid_drop_ref", None, Some("clip.mp4".into()), None);
    vid.storage_location = "r2_drop".into();
    let up = UploadSession {
        id: "up_drop_ref".into(),
        video_id: "vid_drop_ref".into(),
        target_key: "videos/vid_drop_ref/raw/clip.mp4".into(),
        storage_upload_id: None,
        total_bytes: 100,
        received_bytes: 0,
        completed: false,
        created_at: now,
        updated_at: now,
    };
    metadata.create_video(&vid, &up).await.unwrap();

    let v2_prune_yaml = format!(
        r#"---
api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-keep
spec:
  id: r2_keep
  provider: r2
  endpoint: {s3_ep}
  bucket: keep-bucket-v2
  region: auto
  is_default_upload: true
  enabled: true
  secret_ref: secret://profile/r2_keep
---
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: runtime-defaults
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p"]
    remux_if_compatible: false
    encryption_mode: none
"#
    );

    let conflict_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch?prune=true")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v2_prune_yaml.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(conflict_resp.status(), StatusCode::CONFLICT);
    // Ensure preflight aborted before mutating r2_keep or RuntimePolicy!
    assert_eq!(
        metadata
            .get_runtime_policy()
            .await
            .unwrap()
            .unwrap()
            .version,
        1
    );
    assert!(metadata
        .get_storage_profile("r2_drop")
        .await
        .unwrap()
        .is_some());

    // 4. With force_prune=true, r2_drop is deleted and v2 updates take effect
    let forced_resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch?prune=true&force_prune=true")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v2_prune_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forced_resp.status(), StatusCode::OK);
    assert!(metadata
        .get_storage_profile("r2_drop")
        .await
        .unwrap()
        .is_none());
    assert!(resolver.resolve("r2_drop").is_err());
    assert_eq!(
        metadata
            .get_runtime_policy()
            .await
            .unwrap()
            .unwrap()
            .version,
        2
    );

    // 5. Policy-only batch with prune=true must NOT wipe existing global profiles like r2_keep.
    let policy_only_yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: media-only-update
spec:
  media_defaults:
    profiles: ["360p", "720p"]
    remux_if_compatible: false
    encryption_mode: none
"#;
    let policy_prune_resp = build_router(state.clone(), None)
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch?prune=true")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(policy_only_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(policy_prune_resp.status(), StatusCode::OK);
    let policy_prune_json: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(policy_prune_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(policy_prune_json["warnings"]
        .as_array()
        .unwrap()
        .iter()
        .any(|w| w.as_str().unwrap_or("").contains("prune ignored")));
    assert!(metadata
        .get_storage_profile("r2_keep")
        .await
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn v1alpha2_batch_tenant_quota_playback_plane_and_v1alpha1_non_destructive_preserve() {
    let dir = TempDir::new().unwrap();
    let cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "admin-key-123".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    let (state, metadata) = setup_test_state(&dir, cfg).await;
    let app = build_router(state.clone(), None);

    // 1. Dry-run v1alpha2 batch with TenantQuota + RuntimePolicy (playback_plane + distributed_transcode)
    let v2_batch = r#"---
api_version: streamstudio.io/v1alpha2
kind: TenantQuota
metadata:
  name: global-quota
spec:
  tenant_id: "*"
  max_storage_bytes: 10737418240
  max_concurrent_uploads: 4
  max_active_jobs: 8
  max_video_duration_secs: 3600
  max_source_pixels: 8294400
---
api_version: streamstudio.io/v1alpha2
kind: TenantQuota
metadata:
  name: tenant-a-quota
spec:
  tenant_id: tenant-a
  max_storage_bytes: 5368709120
  max_active_jobs: 3
---
api_version: streamstudio.io/v1alpha2
kind: RuntimePolicy
metadata:
  name: v2-runtime
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    max_fps: 60
    encode_preset: slow
  playback_plane:
    auth_mode: api_key
    cookie_enabled: true
    suppress_unsigned_direct_urls: true
    streams_rate_limit_rps: 150
    streams_rate_limit_burst: 300
  distributed_transcode:
    enabled: true
    split_min_secs: 180
"#;
    let dry_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch?dry_run=true")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v2_batch))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dry_resp.status(), StatusCode::OK);
    let dry_json: Value =
        serde_json::from_slice(&dry_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(dry_json["dry_run"], true);
    assert_eq!(
        dry_json["tenant_quotas_reconciled"],
        json!(["*", "tenant-a"])
    );
    assert!(metadata.list_tenant_quotas().await.unwrap().is_empty());

    // 2. Apply v1alpha2 batch
    let apply_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v2_batch))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply_resp.status(), StatusCode::OK);
    let apply_json: Value =
        serde_json::from_slice(&apply_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(
        apply_json["tenant_quotas_reconciled"],
        json!(["*", "tenant-a"])
    );

    let quotas = metadata.list_tenant_quotas().await.unwrap();
    assert_eq!(quotas.len(), 2);
    let q_a = metadata
        .get_tenant_quota("tenant-a")
        .await
        .unwrap()
        .expect("tenant-a quota persisted");
    assert_eq!(q_a.max_storage_bytes, Some(5_368_709_120));
    assert_eq!(q_a.max_active_jobs, Some(3));

    let rt = metadata
        .get_runtime_policy()
        .await
        .unwrap()
        .expect("runtime policy persisted");
    assert!(rt.media.distributed_chunking);
    assert_eq!(rt.media.distributed_split_min_secs, 180);
    assert_eq!(rt.media.max_fps, Some(60));
    assert_eq!(rt.media.encode_preset, "slow");
    assert!(!rt.abr_player.direct_segment_uris);

    // 3. Export GET /v1/admin/manifest?format=json includes persisted quotas
    let export_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/admin/manifest?format=json")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(export_resp.status(), StatusCode::OK);
    let export_json: Value =
        serde_json::from_slice(&export_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(export_json["spec"]["quotas"].as_array().unwrap().len(), 2);

    // 4. Applying an old v1alpha1 DeploymentManifest lacking quotas / playback_plane / distributed_transcode
    //    MUST NOT wipe persisted TenantQuotas or clear distributed_chunking / max_fps!
    let legacy_v1_yaml = r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: legacy-v1
spec:
  compute:
    topology: embedded
    worker_executor: embedded
    max_concurrent_jobs: 2
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    remux_if_compatible: true
    encryption_mode: none
"#;
    let legacy_apply = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(legacy_v1_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(legacy_apply.status(), StatusCode::OK);

    assert_eq!(
        metadata.list_tenant_quotas().await.unwrap().len(),
        2,
        "legacy v1alpha1 apply must not wipe existing tenant quotas"
    );
    let rt_after_v1 = metadata.get_runtime_policy().await.unwrap().unwrap();
    assert!(
        rt_after_v1.media.distributed_chunking,
        "legacy v1alpha1 apply omitting distributed_transcode must preserve distributed_chunking"
    );
    assert_eq!(
        rt_after_v1.media.distributed_split_min_secs, 180,
        "legacy v1alpha1 apply omitting distributed_transcode must preserve distributed_split_min_secs"
    );
    assert_eq!(
        rt_after_v1.media.max_fps,
        Some(60),
        "legacy v1alpha1 apply omitting max_fps must preserve max_fps"
    );

    // 5. Explicit v1alpha2 DeploymentManifest with quotas + rollback restores prior quota snapshot
    let v2_with_quotas = r#"
api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: explicit-v2-quotas
spec:
  compute:
    topology: embedded
    worker_executor: embedded
    max_concurrent_jobs: 2
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
  distributed_transcode:
    enabled: false
    split_min_secs: 600
  quotas:
    - tenant_id: "*"
      max_active_jobs: 25
"#;
    let apply_v2_quotas = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v2_with_quotas))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply_v2_quotas.status(), StatusCode::OK);
    let rt_v2 = metadata.get_runtime_policy().await.unwrap().unwrap();
    assert!(!rt_v2.media.distributed_chunking);
    assert_eq!(rt_v2.media.distributed_split_min_secs, 600);
    assert_eq!(
        metadata
            .get_tenant_quota("*")
            .await
            .unwrap()
            .unwrap()
            .max_active_jobs,
        Some(25)
    );

    // Now apply another revision changing "*" quota to 99 and adding tenant-b,
    // AND create an unrelated standalone quota via PUT /v1/admin/quotas/standalone-tenant,
    // then rollback to revision 2: standalone-tenant MUST NOT be deleted while tenant-b IS deleted!
    let v3_with_quotas = r#"
api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: explicit-v3-quotas
spec:
  compute:
    topology: embedded
    worker_executor: embedded
    max_concurrent_jobs: 2
  auth_idp:
    mode: api_key
  quotas:
    - tenant_id: "*"
      max_active_jobs: 99
    - tenant_id: tenant-b
      max_active_jobs: 4
"#;
    let apply_v3 = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(v3_with_quotas))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply_v3.status(), StatusCode::OK);

    let put_standalone = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/v1/admin/quotas/standalone-tenant")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"max_active_jobs": 12}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(put_standalone.status(), StatusCode::OK);

    let rb_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/rollback/2")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rb_resp.status(), StatusCode::OK);
    assert_eq!(
        metadata
            .get_tenant_quota("*")
            .await
            .unwrap()
            .unwrap()
            .max_active_jobs,
        Some(25)
    );
    assert!(metadata
        .get_tenant_quota("tenant-b")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        metadata
            .get_tenant_quota("standalone-tenant")
            .await
            .unwrap()
            .expect("standalone quota must survive deployment manifest rollback")
            .max_active_jobs,
        Some(12)
    );

    // 6. playback_plane.auth_mode: oidc without jwks_uri fails dry-run validation.
    let bad_oidc_dry = r#"
api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: bad-oidc
spec:
  auth_idp:
    mode: disabled
  playback_plane:
    auth_mode: oidc
"#;
    let dry_bad_resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/dry-run")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(bad_oidc_dry))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dry_bad_resp.status(), StatusCode::OK);
    let dry_bad_json: Value =
        serde_json::from_slice(&dry_bad_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(dry_bad_json["valid"], false);
}

#[tokio::test]
async fn playback_plane_cookie_enabled_false_stops_set_cookie_and_rejects_cookie_stream_auth() {
    let dir = TempDir::new().unwrap();
    let cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            allow_public_streams: false,
            playback_signing_secret: Some("0123456789abcdef0123456789abcdef".into()),
            api_keys: vec![
                ApiKeyEntry {
                    key: "admin-key-123".into(),
                    tenant_id: None,
                    roles: vec!["admin".into()],
                },
                ApiKeyEntry {
                    key: "tenant-a-key".into(),
                    tenant_id: Some("tenant-a".into()),
                    roles: vec!["reader".into()],
                },
            ],
            ..Default::default()
        },
        ..Default::default()
    };
    let (state, metadata) = setup_test_state(&dir, cfg).await;
    let now = Utc::now();
    let mut video = VideoAsset::new_vod("vid-cookie-toggle", None, None, None);
    video.tenant_id = Some("tenant-a".into());
    video.status = VideoStatus::Ready;
    video.hls_master_key = Some("videos/vid-cookie-toggle/cmaf/master.m3u8".into());
    video.storage_location = "local".into();
    let up = UploadSession {
        id: "up-cookie-toggle".into(),
        video_id: "vid-cookie-toggle".into(),
        target_key: "videos/vid-cookie-toggle/raw/src.mp4".into(),
        storage_upload_id: None,
        total_bytes: 100,
        received_bytes: 100,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    metadata.create_video(&video, &up).await.unwrap();
    state
        .storage
        .put_bytes(
            &stream_core::StorageKeys::cmaf_master_hls("vid-cookie-toggle").unwrap(),
            bytes::Bytes::from_static(b"#EXTM3U\n#EXT-X-VERSION:6\n"),
        )
        .await
        .unwrap();

    let app = build_router(state.clone(), None);

    // 1. Disable cookie auth via v1alpha2 RuntimePolicy
    let disable_cookie_yaml = r#"
api_version: streamstudio.io/v1alpha2
kind: RuntimePolicy
metadata:
  name: no-cookie-playback
spec:
  auth_idp:
    mode: api_key
  playback_plane:
    auth_mode: api_key
    cookie_enabled: false
    suppress_unsigned_direct_urls: true
"#;
    let apply_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(disable_cookie_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(apply_resp.status(), StatusCode::OK);

    // 2. POST /v1/videos/{id}/playback-session must NOT set Set-Cookie: stream_pb,
    //    and returns playback_token cleanly in JSON.
    let session_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos/vid-cookie-toggle/playback-session")
                .header("x-api-key", "tenant-a-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let session_status = session_resp.status();
    let session_headers = session_resp.headers().clone();
    let session_bytes = session_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        session_status,
        StatusCode::OK,
        "playback-session failed: {}",
        String::from_utf8_lossy(&session_bytes)
    );
    assert!(
        session_headers.get(header::SET_COOKIE).is_none(),
        "Set-Cookie must be omitted when cookie_enabled=false"
    );
    let session_json: Value = serde_json::from_slice(&session_bytes).unwrap();
    assert_eq!(session_json["cookie_enabled"], false);
    let tok = session_json["playback_token"]
        .as_str()
        .expect("playback_token in JSON")
        .to_string();

    // 3. Cookie auth on /streams/* is rejected with 401 while X-Playback-Token & ?token= succeed!
    let cookie_stream_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cookie-toggle/master.m3u8")
                .header(header::COOKIE, format!("stream_pb={tok}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cookie_stream_resp.status(), StatusCode::UNAUTHORIZED);

    let header_stream_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/streams/vid-cookie-toggle/master.m3u8")
                .header("x-playback-token", &tok)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(header_stream_resp.status(), StatusCode::OK);

    let query_stream_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!(
                    "/streams/vid-cookie-toggle/master.m3u8?token={tok}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(query_stream_resp.status(), StatusCode::OK);

    // 4. Applying a legacy v1alpha1 DeploymentManifest omitting playback_plane preserves cookie_enabled=false!
    let legacy_v1 = r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: legacy-keep-nocookie
spec:
  auth_idp:
    mode: api_key
"#;
    let legacy_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(legacy_v1))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(legacy_resp.status(), StatusCode::OK);
    assert!(!state.runtime_policy.get().await.abr_player.cookie_enabled);

    // 5. Reset cookie_enabled=true, then batch v1alpha2 Deployment(cookie_enabled=false)
    //    followed by v1alpha1 RuntimePolicy(omitting playback_plane) -> rolling policy keeps false!
    let reset_true_v2 = r#"
api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: reset-cookie-true
spec:
  auth_idp:
    mode: api_key
  playback_plane:
    cookie_enabled: true
"#;
    let reset_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifest/apply")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(reset_true_v2))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reset_resp.status(), StatusCode::OK);
    assert!(state.runtime_policy.get().await.abr_player.cookie_enabled);

    let batch_rolling_yaml = r#"---
api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: batch-disable-cookie
spec:
  auth_idp:
    mode: api_key
  playback_plane:
    cookie_enabled: false
---
api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: batch-v1-rt-omit-playback-plane
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    remux_if_compatible: true
    encryption_mode: none
"#;
    let batch_resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(batch_rolling_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(batch_resp.status(), StatusCode::OK);
    assert!(
        !state.runtime_policy.get().await.abr_player.cookie_enabled,
        "v1alpha1 RuntimePolicy omitting playback_plane must preserve rolling v1alpha2 Deployment cookie_enabled=false in same batch"
    );
}

#[tokio::test]
async fn batch_manifest_rollback_restores_auth_policy_state() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use stream_api::HotReloadableAuthPolicy;

    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "admin-key-123".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            }],
            jwt_hs256_secret: Some("0123456789abcdef0123456789abcdef".into()),
            playback_signing_secret: Some("fedcba9876543210fedcba9876543210".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.security.admin_bootstrap_token = Some("admin-bootstrap-test-secret-012345".into());

    let raw_meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("auth-rollback.db").display()
        ))
        .await
        .unwrap(),
    );
    let failing_meta = Arc::new(FailingBatchMeta {
        inner: Arc::clone(&raw_meta),
        fail_upsert_runtime_policy: AtomicBool::new(false),
        fail_save_deployment_manifest: AtomicBool::new(false),
    });
    let metadata: Arc<dyn MetadataStore> = failing_meta.clone();
    let queue = Arc::new(SqliteJobQueue::new(raw_meta.pool().clone()));
    let primary: Arc<dyn stream_core::StorageBackend> =
        Arc::new(OpenDalStorage::from_config(&cfg.storage).await.unwrap());
    let cipher: Arc<dyn stream_core::SecretCipher> =
        Arc::new(LocalAesGcmCipher::from_key_bytes("auth-rb", [7u8; 32]));
    let control_bus = Arc::new(InProcessControlBus::default());
    let resolver: Arc<dyn StorageResolver> = Arc::new(
        ClusterStorageResolver::new(
            StorageBackendKind::Local,
            Arc::clone(&primary),
            Arc::clone(&metadata),
            Arc::clone(&cipher),
            Some(control_bus.clone()),
            None,
            true,
            false,
        )
        .await
        .unwrap(),
    );
    let dyn_auth = Arc::new(
        HotReloadableAuthPolicy::new(cfg.auth.clone(), Arc::clone(&metadata), cipher)
            .await
            .unwrap(),
    );
    let auth: Arc<dyn stream_core::AuthPolicy> = dyn_auth.clone();

    let state = AppState {
        config: cfg.clone(),
        storage: primary,
        storage_resolver: resolver,
        metadata: Arc::clone(&metadata),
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
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: AppState::build_playback_signer(&cfg.auth),
        metrics: Arc::new(PrometheusMetricsRecorder::new()),
        shutting_down: Arc::new(AtomicBool::new(false)),
    };
    let app = build_router(state.clone(), None);

    // Seed initial auth_policy_state + runtime_policy with `api_key`.
    let seed = r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: seed-auth-api-key
spec:
  auth_idp:
    mode: api_key
"#;
    let seed_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(seed))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(seed_resp.status(), StatusCode::OK);
    assert_eq!(dyn_auth.snapshot().await.mode, AuthMode::ApiKey);

    // Fail step 4 at save_deployment_manifest AFTER sync_auth_policy_from_manifest switched to jwt!
    failing_meta
        .fail_save_deployment_manifest
        .store(true, Ordering::SeqCst);
    let next = r#"
api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: fail-switch-jwt
spec:
  auth_idp:
    mode: jwt
    issuer: https://issuer.example.com
    audience: vss-api
"#;
    let fail_resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(next))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fail_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);

    assert_eq!(state.runtime_policy.get().await.auth.mode, "api_key");
    assert_eq!(dyn_auth.snapshot().await.mode, AuthMode::ApiKey);
    assert_eq!(
        raw_meta
            .get_auth_policy_state()
            .await
            .unwrap()
            .unwrap()
            .mode,
        "api_key"
    );
}

#[tokio::test]
async fn concurrent_batch_and_missing_prior_policy_compensation_safe() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = TempDir::new().unwrap();
    let mut cfg = AppConfig {
        auth: AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "admin-key-123".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            }],
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();

    let raw_meta = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("manifest_race_comp.db").display()
        ))
        .await
        .unwrap(),
    );
    let failing_meta = Arc::new(FailingBatchMeta {
        inner: Arc::clone(&raw_meta),
        fail_upsert_runtime_policy: AtomicBool::new(false),
        fail_save_deployment_manifest: AtomicBool::new(true),
    });
    let metadata: Arc<dyn MetadataStore> = failing_meta.clone();

    let queue = Arc::new(SqliteJobQueue::new(raw_meta.pool().clone()));
    let primary: Arc<dyn stream_core::StorageBackend> =
        Arc::new(OpenDalStorage::from_config(&cfg.storage).await.unwrap());
    let cipher: Arc<dyn stream_core::SecretCipher> = Arc::new(LocalAesGcmCipher::from_key_bytes(
        "manifest-comp",
        [7u8; 32],
    ));
    let control_bus = Arc::new(InProcessControlBus::default());
    let mut bus_rx =
        <InProcessControlBus as stream_core::ClusterControlBus>::subscribe(&*control_bus);
    let resolver: Arc<dyn StorageResolver> = Arc::new(
        ClusterStorageResolver::new(
            StorageBackendKind::Local,
            Arc::clone(&primary),
            Arc::clone(&metadata),
            Arc::clone(&cipher),
            Some(control_bus.clone()),
            None,
            true,
            false,
        )
        .await
        .unwrap(),
    );
    let auth: Arc<dyn stream_core::AuthPolicy> = build_auth_policy(&cfg.auth).unwrap();

    let state = AppState {
        config: cfg.clone(),
        storage: primary,
        storage_resolver: resolver,
        metadata: Arc::clone(&metadata),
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
        url_signer: Arc::new(NoopEdgeUrlSigner),
        rate_limiter: Arc::new(TokenBucketRateLimiter::from_config(&cfg.server)),
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer: AppState::build_playback_signer(&cfg.auth),
        metrics: Arc::new(PrometheusMetricsRecorder::new()),
        shutting_down: Arc::new(AtomicBool::new(false)),
    };
    let app = build_router(state.clone(), None);

    // 1. Fresh cluster has `prior_runtime_policy == None`. Fail save_deployment_manifest AFTER
    // runtime_policy is updated: compensation must reset runtime_policy back to config defaults
    // AND RuntimePolicyChanged must NOT be published on failure.
    let fail_batch_yaml = r#"
api_version: streamstudio.io/v1alpha2
kind: DeploymentManifest
metadata:
  name: initial-fail
spec:
  compute:
    topology: embedded
    worker_executor: embedded
    max_concurrent_jobs: 2
  metadata_store:
    provider: sqlite
    max_connections: 64
  media_defaults:
    remux_if_compatible: true
    profiles: ["720p"]
"#;
    let err_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(fail_batch_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(err_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);

    assert!(
        !state.runtime_policy.get().await.media.remux_if_compatible,
        "runtime_policy in memory must reset to config default when prior_runtime_policy was None"
    );
    assert!(
        !raw_meta
            .get_runtime_policy()
            .await
            .unwrap()
            .unwrap()
            .media
            .remux_if_compatible,
        "runtime_policy in DB must reset to config default"
    );
    while let Ok(evt) = bus_rx.try_recv() {
        assert!(
            !matches!(evt, ClusterEvent::RuntimePolicyChanged { version: 1 }),
            "forward RuntimePolicyChanged (version 1) must never broadcast before deployment revision commits: {evt:?}"
        );
    }

    // 2. Concurrent leader lock held by another replica -> 409 Conflict; mismatched expected_revision -> 409 Conflict.
    failing_meta
        .fail_save_deployment_manifest
        .store(false, Ordering::SeqCst);
    let leader_guard = metadata
        .try_acquire_maintenance_leader(0x5653_534d_414e_4946)
        .await
        .unwrap()
        .expect("acquire manifest leader lock");
    let busy_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(fail_batch_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(busy_resp.status(), StatusCode::CONFLICT);
    leader_guard.release().await;

    let stale_rev_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch?expected_revision=99")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(fail_batch_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_rev_resp.status(), StatusCode::CONFLICT);

    // 3. Matching expected_revision=0 succeeds, publishes RuntimePolicyChanged after revision commit,
    // and reports restart_required + restart_required_fields for boot-time max_connections change.
    let ok_resp = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/admin/manifests/batch?expected_revision=0")
                .header(header::AUTHORIZATION, "Bearer admin-key-123")
                .body(Body::from(fail_batch_yaml))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);
    let ok_bytes = axum::body::to_bytes(ok_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let ok_json: serde_json::Value = serde_json::from_slice(&ok_bytes).unwrap();
    assert_eq!(ok_json["restart_required"], true);
    assert!(ok_json["restart_required_fields"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v == "spec.metadata_store"));
}
