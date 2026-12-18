use std::collections::HashMap;
use std::ffi::OsString;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use chrono::Utc;
use serde_json::Value;
use stream_api::{
    build_auth_policy, build_router, AppState, BoundedManifestCache, BoundedReadyStatusCache,
    IdempotencyLockPool, PrometheusMetricsRecorder, RuntimePolicyCache, TokenBucketRateLimiter,
};
use stream_core::{
    ApiKeyEntry, AppConfig, AuthConfig, AuthMode, EdgeSigningMode, InProcessControlBus, JobQueue,
    MetadataStore, NoopDiagnosticsLogStore, NoopEdgeUrlSigner, StorageBackendKind, StorageResolver,
    UploadSession, VideoAsset,
};
use stream_media::MediaCapabilities;
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::{ClusterStorageResolver, LocalAesGcmCipher, OpenDalStorage};
use stream_worker::{CancellationRegistry, ComputeDispatchBridge};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const ADMIN_TOKEN: &str = "streamctl-it-admin-token-99999";
const TENANT_A_TOKEN: &str = "streamctl-it-tenant-a-token-11111";

struct TestHarness {
    _dir: TempDir,
    server_url: String,
    cfg_path: std::path::PathBuf,
    metadata: Arc<SqliteMetadataStore>,
    queue: Arc<SqliteJobQueue>,
    resolver: Arc<dyn StorageResolver>,
}

async fn spawn_harness(redirect_segments: bool) -> TestHarness {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = AppConfig::default();
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
    cfg.storage.redirect_segments_to_public_url = redirect_segments;
    cfg.storage.edge_signing_mode = if redirect_segments {
        EdgeSigningMode::PresignedGet
    } else {
        EdgeSigningMode::None
    };
    cfg.transcoder.raw_staging_dir = dir.path().join("staging").to_string_lossy().into_owned();
    fs::create_dir_all(&cfg.transcoder.raw_staging_dir).expect("staging dir");
    cfg.storage.allow_private_endpoints = true;
    cfg.webhooks.allow_private_urls = true;
    cfg.security.public_expose_admin = true;
    cfg.security.allow_unauthenticated_admin = false;
    cfg.security.admin_bootstrap_token = Some(ADMIN_TOKEN.to_string());
    cfg.auth = AuthConfig {
        mode: AuthMode::ApiKey,
        api_keys: vec![
            ApiKeyEntry {
                key: ADMIN_TOKEN.to_string(),
                tenant_id: None,
                roles: vec!["admin".to_string()],
            },
            ApiKeyEntry {
                key: TENANT_A_TOKEN.to_string(),
                tenant_id: Some("tenant-a".to_string()),
                roles: vec!["writer".to_string()],
            },
        ],
        ..Default::default()
    };

    let db_path = dir.path().join("streamctl_it.db");
    let metadata = Arc::new(
        SqliteMetadataStore::connect_and_migrate(&format!(
            "sqlite://{}?mode=rwc",
            db_path.display()
        ))
        .await
        .expect("sqlite migrate"),
    );
    let queue = Arc::new(SqliteJobQueue::new(metadata.pool().clone()));
    let primary: Arc<dyn stream_core::StorageBackend> = Arc::new(
        OpenDalStorage::from_config(&cfg.storage)
            .await
            .expect("opendal"),
    );
    let cipher = Arc::new(LocalAesGcmCipher::from_key_bytes("it-key", [5u8; 32]));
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
        .expect("cluster resolver"),
    );
    let auth = build_auth_policy(&cfg.auth).expect("auth policy");
    let metrics = Arc::new(PrometheusMetricsRecorder::new());
    let state = AppState {
        config: cfg.clone(),
        storage: primary,
        storage_resolver: Arc::clone(&storage_resolver),
        metadata: Arc::clone(&metadata) as Arc<dyn MetadataStore>,
        queue: Arc::clone(&queue) as Arc<dyn JobQueue>,
        auth,
        cancellations: Arc::new(CancellationRegistry::new()),
        control_bus,
        runtime_policy: RuntimePolicyCache::from_config(&cfg),
        dispatch_bridge: Arc::new(ComputeDispatchBridge::new(true)),
        capabilities: MediaCapabilities::default(),
        diagnostics_logs: Arc::new(NoopDiagnosticsLogStore),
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

    let router = build_router(state, None);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, router).await.expect("serve");
    });

    let cfg_path = dir.path().join("streamctl").join("config.toml");
    TestHarness {
        _dir: dir,
        server_url: format!("http://{addr}"),
        cfg_path,
        metadata,
        queue,
        resolver: storage_resolver,
    }
}

async fn spawn_mock_s3_with_cors() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind s3");
    let addr = listener.local_addr().expect("addr s3");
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

                let mut content_len: usize = 0;
                let mut range_spec: Option<(usize, Option<usize>)> = None;
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.trim().eq_ignore_ascii_case("content-length") {
                            content_len = v.trim().parse().unwrap_or(0);
                        } else if k.trim().eq_ignore_ascii_case("range") {
                            if let Some(spec) = v.trim().strip_prefix("bytes=") {
                                if let Some((s, e)) = spec.split_once('-') {
                                    if let Ok(start) = s.trim().parse::<usize>() {
                                        let end = if e.trim().is_empty() {
                                            None
                                        } else {
                                            e.trim().parse::<usize>().ok()
                                        };
                                        range_spec = Some((start, end));
                                    }
                                }
                            }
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
                let body = buf[header_end..buf.len().min(header_end + content_len)].to_vec();
                let key = path.trim_start_matches('/').to_string();

                if method == "OPTIONS" {
                    let resp = "HTTP/1.1 200 OK\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: GET, HEAD, OPTIONS\r\nAccess-Control-Allow-Headers: Range\r\nAccess-Control-Expose-Headers: Content-Range, Content-Length, Accept-Ranges\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(resp.as_bytes()).await;
                    return;
                }
                if method == "GET" && query.contains("list-type=2") {
                    let xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>test</Name><IsTruncated>false</IsTruncated></ListBucketResult>";
                    let resp = format!("HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}", xml.len());
                    let _ = stream.write_all(resp.as_bytes()).await;
                    return;
                }

                match method {
                    "PUT" => {
                        store.lock().unwrap().insert(key, body);
                        let _ = stream
                            .write_all(b"HTTP/1.1 200 OK\r\nETag: \"mock\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                    }
                    "HEAD" => {
                        let len = store.lock().unwrap().get(&key).map(Vec::len);
                        if let Some(len) = len {
                            let hdr = format!("HTTP/1.1 200 OK\r\nETag: \"mock\"\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n");
                            let _ = stream.write_all(hdr.as_bytes()).await;
                        } else {
                            let _ = stream
                                .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                .await;
                        }
                    }
                    "GET" => {
                        let data = store.lock().unwrap().get(&key).cloned();
                        if let Some(d) = data {
                            if let Some((start, end_opt)) = range_spec.filter(|_| !d.is_empty()) {
                                let s = start.min(d.len() - 1);
                                let e = end_opt.map_or(d.len() - 1, |end| end.min(d.len() - 1));
                                let slice = &d[s..=e];
                                let hdr = format!(
                                    "HTTP/1.1 206 Partial Content\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Expose-Headers: Content-Range, Content-Length, Accept-Ranges\r\nContent-Range: bytes {s}-{e}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                    d.len(),
                                    slice.len()
                                );
                                let _ = stream.write_all(hdr.as_bytes()).await;
                                let _ = stream.write_all(slice).await;
                            } else {
                                let hdr = format!(
                                    "HTTP/1.1 200 OK\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Expose-Headers: Content-Range, Content-Length, Accept-Ranges\r\nETag: \"mock\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                    d.len()
                                );
                                let _ = stream.write_all(hdr.as_bytes()).await;
                                let _ = stream.write_all(&d).await;
                            }
                        } else {
                            let _ = stream
                                .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                .await;
                        }
                    }
                    "DELETE" => {
                        store.lock().unwrap().remove(&key);
                        let _ = stream
                            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                            .await;
                    }
                    _ => {
                        let _ = stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                    }
                }
            });
        }
    });
    format!("http://{addr}")
}

async fn run_ctl(cfg_path: &Path, args: &[&str]) -> (i32, String, String) {
    run_ctl_with_stdin(cfg_path, args, "").await
}

async fn run_ctl_with_stdin(
    cfg_path: &Path,
    args: &[&str],
    stdin_str: &str,
) -> (i32, String, String) {
    let mut full: Vec<OsString> = vec![
        "streamctl".into(),
        "--config".into(),
        cfg_path.as_os_str().to_os_string(),
    ];
    for a in args {
        full.push((*a).into());
    }
    let mut stdin = std::io::Cursor::new(stdin_str.as_bytes().to_vec());
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let code = streamctl::run_cli_with_io(full, &mut stdin, &mut stdout, &mut stderr).await;
    (
        code,
        String::from_utf8_lossy(&stdout).into_owned(),
        String::from_utf8_lossy(&stderr).into_owned(),
    )
}

#[tokio::test]
async fn login_get_overview_storage_jobs_audit_and_auth_failures() {
    let h = spawn_harness(false).await;

    // 401 unauthorized exits with code 1.
    let (bad_code, _, bad_err) = run_ctl(
        &h.cfg_path,
        &[
            "--server",
            &h.server_url,
            "--token",
            "wrong-token",
            "get",
            "overview",
        ],
    )
    .await;
    assert_eq!(bad_code, 1, "401 must fail cleanly: {bad_err}");
    assert!(
        bad_err.contains("401") || bad_err.to_ascii_lowercase().contains("auth"),
        "stderr should report auth failure: {bad_err}"
    );

    // Login saves context with 0600 permissions.
    let (login_code, login_out, login_err) = run_ctl(
        &h.cfg_path,
        &[
            "login",
            "--server",
            &h.server_url,
            "--token",
            ADMIN_TOKEN,
            "--context",
            "it",
        ],
    )
    .await;
    assert_eq!(login_code, 0, "login failed: {login_err}");
    assert!(!login_out.contains(ADMIN_TOKEN));

    // get overview (-o table and -o json)
    let (ov_code, ov_out, ov_err) = run_ctl(&h.cfg_path, &["get", "overview"]).await;
    assert_eq!(ov_code, 0, "get overview failed: {ov_err}");
    assert!(ov_out.contains("sqlite"), "overview table: {ov_out}");
    assert!(ov_out.contains("local"), "overview table: {ov_out}");

    let (ov_json_code, ov_json_out, _) =
        run_ctl(&h.cfg_path, &["-o", "json", "get", "overview"]).await;
    assert_eq!(ov_json_code, 0);
    let ov_val: Value = serde_json::from_str(&ov_json_out).expect("valid overview JSON");
    assert_eq!(ov_val["database_backend"], "sqlite");
    assert_eq!(ov_val["active_default_storage"], "local");

    // Seed a video + job so `get jobs` returns real records.
    let now = Utc::now();
    let vid = VideoAsset::new_vod("vid_ctl_1", None, Some("demo.mp4".into()), None);
    let up = UploadSession {
        id: "up_ctl_1".into(),
        video_id: vid.id.clone(),
        target_key: "videos/vid_ctl_1/raw/demo.mp4".into(),
        storage_upload_id: None,
        total_bytes: 1024,
        received_bytes: 1024,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    h.metadata
        .create_video(&vid, &up)
        .await
        .expect("create_video");
    let job_id = h.queue.enqueue(&vid.id, 3).await.expect("enqueue");

    let (jobs_code, jobs_out, jobs_err) =
        run_ctl(&h.cfg_path, &["-o", "json", "get", "jobs", "--limit", "10"]).await;
    assert_eq!(jobs_code, 0, "get jobs failed: {jobs_err}");
    let jobs_val: Value = serde_json::from_str(&jobs_out).expect("valid jobs JSON");
    let arr = jobs_val.as_array().expect("jobs array");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["job_id"], job_id);

    // get storage (-o table & -o wide & -o json)
    let (st_code, st_out, st_err) = run_ctl(&h.cfg_path, &["-o", "wide", "get", "storage"]).await;
    assert_eq!(st_code, 0, "get storage failed: {st_err}");
    assert!(st_out.contains("No storage profiles") || st_out.contains("ID"));

    // get runtime-policy
    let (rp_code, rp_out, rp_err) =
        run_ctl(&h.cfg_path, &["-o", "json", "get", "runtime-policy"]).await;
    assert_eq!(rp_code, 0, "get runtime-policy failed: {rp_err}");
    let rp_val: Value = serde_json::from_str(&rp_out).expect("valid runtime policy JSON");
    assert!(rp_val["media"].is_object());

    // audit
    let (aud_code, aud_out, aud_err) =
        run_ctl(&h.cfg_path, &["-o", "json", "audit", "--limit", "25"]).await;
    assert_eq!(aud_code, 0, "audit failed: {aud_err}");
    let aud_val: Value = serde_json::from_str(&aud_out).expect("valid audit JSON");
    assert!(aud_val.is_array());
}

#[tokio::test]
async fn diff_apply_idempotent_zero_drift_rollback_and_secret_redaction() {
    let s3_ep = spawn_mock_s3_with_cors().await;
    let h = spawn_harness(true).await;

    let (login_code, _, login_err) = run_ctl(
        &h.cfg_path,
        &[
            "login",
            "--server",
            &h.server_url,
            "--token",
            ADMIN_TOKEN,
            "--context",
            "gitops",
        ],
    )
    .await;
    assert_eq!(login_code, 0, "login failed: {login_err}");

    let raw_secret = "SUPER_SECRET_R2_KEY_DO_NOT_ECHO_847261";
    let raw_access_key = "AKIA_TEST_ACCESS_KEY_12345";
    std::env::set_var("STREAM_MANIFEST_IT_R2_EP_1", &s3_ep);
    std::env::set_var("STREAM_MANIFEST_IT_R2_AK_1", raw_access_key);
    std::env::set_var("STREAM_MANIFEST_IT_R2_SK_1", raw_secret);

    let manifests_dir = h._dir.path().join("gitops");
    fs::create_dir_all(manifests_dir.join("nested")).expect("mkdir");

    // Revision 1: DeploymentManifest (baseline) + StorageProfile + RuntimePolicy
    let storage_yaml = r#"api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-main
spec:
  id: r2_main
  provider: r2
  endpoint: ${STREAM_MANIFEST_IT_R2_EP_1}
  bucket: stream-it-bucket
  region: auto
  access_key_id: ${STREAM_MANIFEST_IT_R2_AK_1}
  secret_access_key: ${STREAM_MANIFEST_IT_R2_SK_1}
  delete_raw_after_ready: true
  is_default_upload: true
  enabled: true
"#;
    let policy_yaml = r#"api_version: streamstudio.io/v1alpha1
kind: RuntimePolicy
metadata:
  name: prod-policy
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    remux_if_compatible: true
    encryption_mode: aes128
"#;
    let deploy_v1 = format!(
        r#"api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: platform-v1
spec:
  compute:
    topology: embedded
    worker_executor: embedded
    max_concurrent_jobs: 2
  storage_profiles:
    - id: r2_main
      provider: r2
      endpoint: {s3_ep}
      bucket: stream-it-bucket
      region: auto
      access_key_id: ${{STREAM_MANIFEST_IT_R2_AK_1}}
      secret_access_key: ${{STREAM_MANIFEST_IT_R2_SK_1}}
      delete_raw_after_ready: true
      is_default_upload: true
      enabled: true
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    remux_if_compatible: true
    encryption_mode: aes128
"#
    );

    fs::write(manifests_dir.join("01-storage.yaml"), storage_yaml).unwrap();
    fs::write(manifests_dir.join("nested/02-policy.yaml"), policy_yaml).unwrap();
    let deploy_v1_path = h._dir.path().join("platform-v1.yaml");
    fs::write(&deploy_v1_path, &deploy_v1).unwrap();

    // 1. `diff -f dir/ -R --exit-code --verbose` must detect drift (exit code 2) and NEVER leak secret!
    let (diff_code, diff_out, diff_err) = run_ctl(
        &h.cfg_path,
        &[
            "--verbose",
            "diff",
            "-f",
            manifests_dir.to_str().unwrap(),
            "-R",
            "--exit-code",
            "--allow-private-urls",
        ],
    )
    .await;
    assert_eq!(
        diff_code, 2,
        "expected exit code 2 on drift, got {diff_code}; stdout={diff_out}; stderr={diff_err}"
    );
    assert!(
        !diff_out.contains(raw_secret) && !diff_err.contains(raw_secret),
        "raw secret leaked in diff output! stdout={diff_out} stderr={diff_err}"
    );
    assert!(
        diff_out.contains("secret://profile/r2_main"),
        "expected redacted secret_ref in diff output: {diff_out}"
    );

    // 2. Apply v1 DeploymentManifest first so revision 1 exists for rollback test.
    let (ap1_code, ap1_out, ap1_err) = run_ctl(
        &h.cfg_path,
        &[
            "apply",
            "-f",
            deploy_v1_path.to_str().unwrap(),
            "--allow-private-urls",
        ],
    )
    .await;
    assert_eq!(ap1_code, 0, "apply v1 failed: {ap1_err}");
    assert!(!ap1_out.contains(raw_secret) && !ap1_err.contains(raw_secret));
    assert_eq!(h.resolver.default_upload_location(), "r2_main");

    // 3. Apply recursive directory (`storage.yaml` + `nested/policy.yaml`) -> zero drift afterwards!
    let (ap_dir_code, ap_dir_out, ap_dir_err) = run_ctl(
        &h.cfg_path,
        &[
            "apply",
            "-f",
            manifests_dir.to_str().unwrap(),
            "-R",
            "--allow-private-urls",
        ],
    )
    .await;
    assert_eq!(ap_dir_code, 0, "apply dir failed: {ap_dir_err}");
    assert!(!ap_dir_out.contains(raw_secret) && !ap_dir_err.contains(raw_secret));

    let (diff_clean_code, diff_clean_out, diff_clean_err) = run_ctl(
        &h.cfg_path,
        &[
            "diff",
            "-f",
            manifests_dir.to_str().unwrap(),
            "-R",
            "--exit-code",
            "--allow-private-urls",
        ],
    )
    .await;
    assert_eq!(
        diff_clean_code, 0,
        "diff after apply must exit 0; out={diff_clean_out}; err={diff_clean_err}"
    );
    assert!(
        diff_clean_out.contains("no effective configuration changes"),
        "expected no effective changes message: {diff_clean_out}"
    );

    // 4. Apply v2 DeploymentManifest switching default upload back to `local` and disabling `r2_main` default,
    //    then `rollback 1` and verify `r2_main` is default again!
    let deploy_v2 = r#"api_version: streamstudio.io/v1alpha1
kind: DeploymentManifest
metadata:
  name: platform-v2
spec:
  compute:
    topology: embedded
    worker_executor: embedded
    max_concurrent_jobs: 4
  storage_profiles:
    - id: local
      provider: local
      is_default_upload: true
      enabled: true
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p"]
    remux_if_compatible: false
    encryption_mode: none
"#;
    let deploy_v2_path = h._dir.path().join("platform-v2.yaml");
    fs::write(&deploy_v2_path, deploy_v2).unwrap();

    let (ap2_code, _, ap2_err) = run_ctl(
        &h.cfg_path,
        &[
            "-o",
            "json",
            "apply",
            "-f",
            deploy_v2_path.to_str().unwrap(),
            "--allow-private-urls",
        ],
    )
    .await;
    assert_eq!(ap2_code, 0, "apply v2 failed: {ap2_err}");
    assert_eq!(h.resolver.default_upload_location(), "local");

    // Rollback without --yes fails safely without mutating, while --yes succeeds cleanly.
    let (rb_cancel_code, _, rb_cancel_err) =
        run_ctl(&h.cfg_path, &["-o", "json", "rollback", "1"]).await;
    assert_ne!(
        rb_cancel_code, 0,
        "rollback without --yes must prompt/abort"
    );
    assert!(rb_cancel_err.contains("--yes"));

    let (rb_code, rb_out, rb_err) =
        run_ctl(&h.cfg_path, &["-o", "json", "rollback", "1", "--yes"]).await;
    assert_eq!(rb_code, 0, "rollback 1 failed: {rb_err}");
    let rb_json: Value = serde_json::from_str(&rb_out).expect("rollback json");
    assert_eq!(rb_json["revision"]["version"], 3);
    assert_eq!(h.resolver.default_upload_location(), "r2_main");

    let (rev_code, rev_out, _) = run_ctl(&h.cfg_path, &["-o", "json", "get", "revisions"]).await;
    assert_eq!(rev_code, 0);
    let revs: Value = serde_json::from_str(&rev_out).expect("revisions json");
    assert_eq!(revs.as_array().map(Vec::len), Some(3));

    // 5. `get manifest` returns YAML without secrets.
    let (man_code, man_out, man_err) = run_ctl(&h.cfg_path, &["get", "manifest"]).await;
    assert_eq!(man_code, 0, "get manifest failed: {man_err}");
    assert!(!man_out.contains(raw_secret));
    assert!(man_out.contains("r2_main"));

    // 6. `--prune` without `--yes` fails safely without mutating.
    let (prune_no_yes, _, prune_err) = run_ctl(
        &h.cfg_path,
        &[
            "apply",
            "-f",
            manifests_dir.to_str().unwrap(),
            "-R",
            "--prune",
            "--allow-private-urls",
        ],
    )
    .await;
    assert_eq!(prune_no_yes, 1);
    assert!(prune_err.contains("--yes"));

    // 7. Invalid doc in multi-file directory fails client-side before any mutation occurs.
    let bad_dir = h._dir.path().join("bad_batch");
    fs::create_dir_all(&bad_dir).unwrap();
    fs::write(
        bad_dir.join("01-valid.yaml"),
        format!(
            r#"api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-should-not-apply
spec:
  id: r2_never_applied
  provider: r2
  endpoint: {s3_ep}
  bucket: never-bucket
  region: auto
  access_key_id: ak_never
  secret_access_key: {raw_secret}
  enabled: true
"#
        ),
    )
    .unwrap();
    fs::write(
        bad_dir.join("02-invalid.yaml"),
        r#"api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: bad-doc
spec:
  id: "bad/id*chars"
  provider: r2
  bucket: missing-ep
  enabled: true
"#,
    )
    .unwrap();
    let (bad_ap_code, bad_ap_out, bad_ap_err) = run_ctl(
        &h.cfg_path,
        &[
            "apply",
            "-f",
            bad_dir.to_str().unwrap(),
            "-R",
            "--allow-private-urls",
        ],
    )
    .await;
    assert_eq!(bad_ap_code, 1);
    assert!(!bad_ap_out.contains(raw_secret) && !bad_ap_err.contains(raw_secret));
    assert!(h
        .metadata
        .get_storage_profile("r2_never_applied")
        .await
        .unwrap()
        .is_none());

    // 8. Seed an extra unmanaged profile `r2_extra`, then `--prune --yes` deletes it cleanly.
    let extra_yaml = format!(
        r#"api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-extra
spec:
  id: r2_extra
  provider: s3
  endpoint: {s3_ep}
  bucket: extra-bucket
  region: us-east-1
  access_key_id: ak_extra
  secret_access_key: sk_extra_secret
  enabled: true
"#
    );
    let (extra_code, _, extra_err) = run_ctl_with_stdin(
        &h.cfg_path,
        &["apply", "-f", "-", "--allow-private-urls"],
        &extra_yaml,
    )
    .await;
    assert_eq!(extra_code, 0, "seed extra failed: {extra_err}");
    assert!(h
        .metadata
        .get_storage_profile("r2_extra")
        .await
        .unwrap()
        .is_some());

    let (prune_ok, prune_out, prune_ok_err) = run_ctl(
        &h.cfg_path,
        &[
            "-o",
            "json",
            "apply",
            "-f",
            manifests_dir.to_str().unwrap(),
            "-R",
            "--prune",
            "--yes",
            "--allow-private-urls",
        ],
    )
    .await;
    assert_eq!(prune_ok, 0, "prune --yes failed: {prune_ok_err}");
    let prune_json: Value = serde_json::from_str(&prune_out).expect("prune json");
    assert_eq!(
        prune_json["storage_profiles_pruned"],
        serde_json::json!(["r2_extra"])
    );
    assert!(h
        .metadata
        .get_storage_profile("r2_extra")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn storage_test_verify_playback_jobs_control_and_blueprint_commands() {
    let s3_ep = spawn_mock_s3_with_cors().await;
    let h = spawn_harness(true).await;

    let (login_code, _, login_err) = run_ctl(
        &h.cfg_path,
        &[
            "login",
            "--server",
            &h.server_url,
            "--token",
            ADMIN_TOKEN,
            "--context",
            "ops",
        ],
    )
    .await;
    assert_eq!(login_code, 0, "login failed: {login_err}");

    // Apply a storage profile via stdin (`-f -`)!
    let stdin_profile = format!(
        r#"api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-edge
spec:
  id: r2_edge
  provider: r2
  endpoint: {s3_ep}
  bucket: edge-bucket
  region: auto
  access_key_id: ak_edge_12345
  secret_access_key: sk_edge_secret_98765
  is_default_upload: true
  enabled: true
"#
    );
    let (stdin_code, _, stdin_err) = run_ctl_with_stdin(
        &h.cfg_path,
        &["apply", "-f", "-", "--allow-private-urls"],
        &stdin_profile,
    )
    .await;
    assert_eq!(stdin_code, 0, "apply from stdin failed: {stdin_err}");

    // `storage test r2_edge`
    let (test_code, test_out, test_err) =
        run_ctl(&h.cfg_path, &["-o", "json", "storage", "test", "r2_edge"]).await;
    assert_eq!(test_code, 0, "storage test failed: {test_err}");
    let test_json: Value = serde_json::from_str(&test_out).expect("storage test json");
    assert_eq!(test_json["ok"], true);
    assert_eq!(test_json["bucket"], "edge-bucket");

    // `storage test` on unknown profile ID fails cleanly (exit code 1).
    let (missing_test_code, _, _) =
        run_ctl(&h.cfg_path, &["storage", "test", "does_not_exist"]).await;
    assert_eq!(missing_test_code, 1);

    // `storage verify-playback r2_edge`
    let (vp_code, vp_out, vp_err) = run_ctl(
        &h.cfg_path,
        &[
            "-o",
            "json",
            "storage",
            "verify-playback",
            "r2_edge",
            "--origin",
            "https://player.example.com",
        ],
    )
    .await;
    assert_eq!(vp_code, 0, "verify-playback failed: {vp_err}");
    let vp_json: Value = serde_json::from_str(&vp_out).expect("verify-playback json");
    assert_eq!(vp_json["ok"], true);
    assert_eq!(vp_json["profile_id"], "r2_edge");
    assert_eq!(vp_json["options_status"], 200);
    assert_eq!(vp_json["range_status"], 206);

    // Seed a queued job -> cancel -> retry -> watch (once completed).
    let now = Utc::now();
    let vid = VideoAsset::new_vod("vid_jobs_1", None, Some("clip.mp4".into()), None);
    let up = UploadSession {
        id: "up_jobs_1".into(),
        video_id: vid.id.clone(),
        target_key: "videos/vid_jobs_1/raw/clip.mp4".into(),
        storage_upload_id: None,
        total_bytes: 512,
        received_bytes: 512,
        completed: true,
        created_at: now,
        updated_at: now,
    };
    h.metadata
        .create_video(&vid, &up)
        .await
        .expect("create_video");
    let job_id = h.queue.enqueue(&vid.id, 3).await.expect("enqueue");

    let (cancel_code, cancel_out, cancel_err) =
        run_ctl(&h.cfg_path, &["-o", "json", "jobs", "cancel", &job_id]).await;
    assert_eq!(cancel_code, 0, "jobs cancel failed: {cancel_err}");
    let cancel_json: Value = serde_json::from_str(&cancel_out).expect("cancel json");
    assert_eq!(cancel_json["status"], "cancelled");

    let (retry_code, retry_out, retry_err) =
        run_ctl(&h.cfg_path, &["-o", "json", "jobs", "retry", &job_id]).await;
    assert_eq!(retry_code, 0, "jobs retry failed: {retry_err}");
    let retry_json: Value = serde_json::from_str(&retry_out).expect("retry json");
    assert_eq!(retry_json["status"], "queued");

    // Mark job completed via JobQueue and verify `jobs watch <job_id>` exits 0.
    h.queue
        .claim_job_by_id(&job_id, "it-worker", 60)
        .await
        .expect("claim")
        .expect("job claimed");
    h.queue
        .complete(&job_id, "it-worker")
        .await
        .expect("complete");
    let (watch_code, watch_out, watch_err) = run_ctl(
        &h.cfg_path,
        &[
            "-o",
            "json",
            "jobs",
            "watch",
            &job_id,
            "--interval-ms",
            "50",
        ],
    )
    .await;
    assert_eq!(watch_code, 0, "jobs watch failed: {watch_err}");
    let watch_json: Value = serde_json::from_str(&watch_out).expect("watch json");
    assert_eq!(watch_json["status"], "completed");

    // `blueprint k8s-scaledjob` (multi-doc YAML stdout) + `-o json` validation.
    let (bp_code, bp_out, bp_err) = run_ctl(&h.cfg_path, &["blueprint", "k8s-scaledjob"]).await;
    assert_eq!(bp_code, 0, "blueprint k8s-scaledjob failed: {bp_err}");
    let docs: Vec<serde_yaml::Value> = serde_yaml::Deserializer::from_str(&bp_out)
        .map(|doc| serde::Deserialize::deserialize(doc).expect("valid YAML document"))
        .collect();
    assert!(docs.len() >= 3, "expected >=3 k8s docs, got {}", docs.len());
    assert!(
        bp_out.contains("--mode\n              - api")
            || bp_out.contains("--mode") && bp_out.contains("api")
    );
    assert!(bp_out.contains("worker-once") && bp_out.contains("--claim-next"));
    assert!(bp_out.contains("r2_edge"));

    let (bp_json_code, bp_json_out, bp_json_err) =
        run_ctl(&h.cfg_path, &["-o", "json", "blueprint", "k8s-scaledjob"]).await;
    assert_eq!(bp_json_code, 0, "blueprint json failed: {bp_json_err}");
    let bp_val: Value = serde_json::from_str(&bp_json_out).expect("blueprint json");
    assert_eq!(bp_val["target"], "k8s-scaledjob");
    assert_eq!(bp_val["active_storage_target"], "r2_edge");

    let out_file = h._dir.path().join("deploy.env");
    let (bp_file_code, _, bp_file_err) = run_ctl(
        &h.cfg_path,
        &[
            "blueprint",
            "env",
            "--db",
            "postgres",
            "--out",
            out_file.to_str().unwrap(),
        ],
    )
    .await;
    assert_eq!(bp_file_code, 0, "blueprint --out failed: {bp_file_err}");
    let env_text = fs::read_to_string(&out_file).expect("read out_file");
    assert!(env_text.contains("STREAM_SERVER__MODE=api"));
}

#[tokio::test]
async fn non_admin_api_key_receives_403_auth_error_without_modifying_saved_config() {
    let s3_ep = spawn_mock_s3_with_cors().await;
    let h = spawn_harness(false).await;

    // 1. Login with admin token so config.toml exists on disk, then snapshot its bytes.
    let (login_code, _, login_err) = run_ctl(
        &h.cfg_path,
        &[
            "login",
            "--server",
            &h.server_url,
            "--token",
            ADMIN_TOKEN,
            "--context",
            "ops",
        ],
    )
    .await;
    assert_eq!(login_code, 0, "admin login failed: {login_err}");

    let global_profile = format!(
        r#"api_version: streamstudio.io/v1alpha1
kind: StorageProfile
metadata:
  name: r2-global
spec:
  id: r2_global
  provider: r2
  endpoint: {s3_ep}
  bucket: global-bucket
  region: auto
  access_key_id: ak_global_12345
  secret_access_key: sk_global_secret_98765
  enabled: true
"#
    );
    let (apply_code, _, apply_err) = run_ctl_with_stdin(
        &h.cfg_path,
        &["apply", "-f", "-", "--allow-private-urls"],
        &global_profile,
    )
    .await;
    assert_eq!(apply_code, 0, "apply global profile failed: {apply_err}");

    let saved_before = fs::read_to_string(&h.cfg_path).expect("read saved config before");

    // 2. Non-admin API key (`tenant-a`) running `get overview` -> CliError::Auth (HTTP 403, non-zero exit).
    let (ov_code, _, ov_err) = run_ctl(
        &h.cfg_path,
        &[
            "--server",
            &h.server_url,
            "--token",
            TENANT_A_TOKEN,
            "get",
            "overview",
        ],
    )
    .await;
    assert_ne!(ov_code, 0, "non-admin get overview must exit non-zero");
    assert_eq!(
        ov_code, 1,
        "expected CliError::Auth exit code 1, got {ov_code}: {ov_err}"
    );
    assert!(
        ov_err.contains("403")
            && ov_err
                .to_ascii_lowercase()
                .contains("authentication failed"),
        "expected 403 CliError::Auth message, got: {ov_err}"
    );

    // 3. Non-admin API key (`tenant-a`) running `storage test r2_global` -> HTTP 404 (no cross-tenant profile existence oracle), non-zero exit.
    let (st_code, _, st_err) = run_ctl(
        &h.cfg_path,
        &[
            "--server",
            &h.server_url,
            "--token",
            TENANT_A_TOKEN,
            "storage",
            "test",
            "r2_global",
        ],
    )
    .await;
    assert_ne!(st_code, 0, "non-admin storage test must exit non-zero");
    assert_eq!(
        st_code, 1,
        "expected non-zero CliError exit code 1, got {st_code}: {st_err}"
    );
    assert!(
        st_err.contains("404")
            && st_err
                .to_ascii_lowercase()
                .contains("not found: storage profile 'r2_global'"),
        "expected 404 NotFound without existence oracle, got: {st_err}"
    );

    // 4. Saved config file must remain completely untouched, and saved admin context still works.
    let saved_after = fs::read_to_string(&h.cfg_path).expect("read saved config after");
    assert_eq!(
        saved_before, saved_after,
        "non-admin overrides must not modify saved config.toml"
    );

    let (admin_ov_code, _, admin_ov_err) = run_ctl(&h.cfg_path, &["get", "overview"]).await;
    assert_eq!(
        admin_ov_code, 0,
        "saved admin context should still succeed: {admin_ov_err}"
    );
}

#[tokio::test]
async fn blueprint_observability_and_multi_infra_generate_valid_yaml_and_grafana_json() {
    let dir = TempDir::new().expect("tempdir");
    let cfg_path = dir.path().join("streamctl-unused.toml");

    // 1. Compose Prometheus + Grafana observability stack written cleanly to --out-dir (offline, no server required).
    let obs_compose_dir = dir.path().join("obs-compose");
    let (obs_c_code, obs_c_out, obs_c_err) = run_ctl(
        &cfg_path,
        &[
            "-o",
            "json",
            "blueprint",
            "observability",
            "--target",
            "compose",
            "--out-dir",
            obs_compose_dir.to_str().unwrap(),
        ],
    )
    .await;
    assert_eq!(obs_c_code, 0, "observability compose failed: {obs_c_err}");
    let obs_c_json: Value = serde_json::from_str(&obs_c_out).expect("obs compose json");
    assert_eq!(obs_c_json["target"], "observability");
    assert_eq!(obs_c_json["sub_target"], "compose");

    let prom_yml =
        fs::read_to_string(obs_compose_dir.join("prometheus.yml")).expect("prometheus.yml");
    let prom_val: serde_yaml::Value =
        serde_yaml::from_str(&prom_yml).expect("valid prometheus.yml");
    assert!(prom_val["scrape_configs"].as_sequence().unwrap().len() >= 2);

    let compose_yml = fs::read_to_string(obs_compose_dir.join("docker-compose.observability.yml"))
        .expect("compose yml");
    let compose_val: serde_yaml::Value =
        serde_yaml::from_str(&compose_yml).expect("valid compose yml");
    assert!(compose_val["services"]["prometheus"].is_mapping());
    assert!(compose_val["services"]["grafana"].is_mapping());

    let ds_yml = fs::read_to_string(
        obs_compose_dir.join("grafana/provisioning/datasources/prometheus.yaml"),
    )
    .expect("datasource yaml");
    let _: serde_yaml::Value = serde_yaml::from_str(&ds_yml).expect("valid datasource yaml");

    let dash1_raw = fs::read_to_string(
        obs_compose_dir.join("grafana/dashboards/control-plane-abr-delivery.json"),
    )
    .expect("dashboard 1");
    let dash1: Value = serde_json::from_str(&dash1_raw).expect("valid dashboard 1 json");
    assert!(dash1["panels"].as_array().unwrap().len() >= 6);
    assert!(dash1_raw.contains("stream_manifest_singleflight_coalesced_total"));

    let dash2_raw = fs::read_to_string(
        obs_compose_dir.join("grafana/dashboards/workers-uploads-deletion-cost.json"),
    )
    .expect("dashboard 2");
    let dash2: Value = serde_json::from_str(&dash2_raw).expect("valid dashboard 2 json");
    assert!(dash2["panels"].as_array().unwrap().len() >= 6);
    assert!(dash2_raw.contains("stream_deleted_bytes_reclaimed_total"));
    assert!(dash2_raw.contains("stream_worker_jobs_active"));

    // 2. Kubernetes observability bundle parses as multi-doc YAML with ServiceMonitor.
    let (obs_k_code, obs_k_out, obs_k_err) = run_ctl(
        &cfg_path,
        &["blueprint", "observability", "--target", "k8s"],
    )
    .await;
    assert_eq!(obs_k_code, 0, "observability k8s failed: {obs_k_err}");
    let k8s_docs: Vec<serde_yaml::Value> = serde_yaml::Deserializer::from_str(&obs_k_out)
        .map(|doc| serde::Deserialize::deserialize(doc).expect("valid k8s obs yaml"))
        .collect();
    assert!(k8s_docs.len() >= 4);
    assert!(obs_k_out.contains("ServiceMonitor"));

    // 3. Multi-infra & storage-profile offline blueprints validate as clean YAML.
    for target in [
        "storage-profile",
        "ec2-ecs",
        "eks-multi-cluster",
        "ec2-lambda-http",
        "ec2-compose",
    ] {
        let (code, out, err) = run_ctl(&cfg_path, &["blueprint", target]).await;
        assert_eq!(code, 0, "blueprint {target} failed: {err}");
        let docs: Vec<serde_yaml::Value> = serde_yaml::Deserializer::from_str(&out)
            .map(|doc| serde::Deserialize::deserialize(doc).expect("valid multi-infra yaml"))
            .collect();
        assert!(!docs.is_empty(), "blueprint {target} returned empty YAML");
    }

    // 4. `auth keys create -o json` exposes both `key` and `secret` cleanly.
    let h = spawn_harness(false).await;
    let (k_code, k_out, k_err) = run_ctl(
        &h.cfg_path,
        &[
            "--server",
            &h.server_url,
            "--token",
            ADMIN_TOKEN,
            "-o",
            "json",
            "auth",
            "keys",
            "create",
            "--name",
            "ci-pipeline",
            "--role",
            "writer",
        ],
    )
    .await;
    assert_eq!(k_code, 0, "auth keys create failed: {k_err}");
    let created: Value = serde_json::from_str(&k_out).expect("created key json");
    assert_eq!(created["key"], created["secret"]);
    assert!(!created["secret"].as_str().unwrap_or("").is_empty());
}

#[tokio::test]
async fn tls_insecure_is_not_persisted_on_login_and_requires_per_command_flag() {
    let h = spawn_harness(false).await;

    // 1. `login --tls-insecure` applies only for the login call, warns on stderr,
    //    and writes `tls_insecure = false` (not persisted as true).
    let (login_code, _login_out, login_err) = run_ctl(
        &h.cfg_path,
        &[
            "login",
            "--server",
            &h.server_url,
            "--token",
            ADMIN_TOKEN,
            "--context",
            "dev-ephemeral",
            "--tls-insecure",
        ],
    )
    .await;
    assert_eq!(login_code, 0, "login --tls-insecure failed: {login_err}");
    assert!(
        login_err.contains("WARN: TLS certificate verification disabled"),
        "expected TLS warning on stderr, got: {login_err}"
    );

    let raw_cfg = fs::read_to_string(&h.cfg_path).expect("read config.toml");
    assert!(
        !raw_cfg.contains("tls_insecure = true"),
        "login --tls-insecure must NOT persist tls_insecure = true on disk:\n{raw_cfg}"
    );
    let parsed_cfg = streamctl::config::load_config(&h.cfg_path).expect("load_config");
    assert!(
        !parsed_cfg.contexts["dev-ephemeral"].tls_insecure,
        "context tls_insecure must default to false after login --tls-insecure"
    );

    // 2. Subsequent command without `--tls-insecure` does NOT warn / does NOT disable TLS.
    let (ov_code, _ov_out, ov_err) = run_ctl(&h.cfg_path, &["get", "overview"]).await;
    assert_eq!(ov_code, 0, "get overview failed: {ov_err}");
    assert!(
        !ov_err.contains("WARN: TLS certificate verification disabled"),
        "unexpected TLS warning when --tls-insecure not passed: {ov_err}"
    );

    // 3. Passing `--tls-insecure` per-command emits the prominent stderr warning.
    let (insec_code, _insec_out, insec_err) =
        run_ctl(&h.cfg_path, &["--tls-insecure", "get", "overview"]).await;
    assert_eq!(
        insec_code, 0,
        "--tls-insecure get overview failed: {insec_err}"
    );
    assert!(
        insec_err.contains("WARN: TLS certificate verification disabled"),
        "expected TLS warning for per-command --tls-insecure, got: {insec_err}"
    );

    // 4. Explicit `--persist-tls-insecure` persists `tls_insecure = true` for non-prod dev context,
    //    and subsequent commands using that context warn on stderr.
    let (persist_code, _persist_out, persist_err) = run_ctl(
        &h.cfg_path,
        &[
            "login",
            "--server",
            &h.server_url,
            "--token",
            ADMIN_TOKEN,
            "--context",
            "dev-persisted",
            "--persist-tls-insecure",
        ],
    )
    .await;
    assert_eq!(
        persist_code, 0,
        "login --persist-tls-insecure failed: {persist_err}"
    );
    assert!(
        persist_err.contains("WARN: TLS certificate verification disabled"),
        "expected TLS warning on login --persist-tls-insecure, got: {persist_err}"
    );
    let persisted_cfg = streamctl::config::load_config(&h.cfg_path).expect("reload config");
    assert!(
        persisted_cfg.contexts["dev-persisted"].tls_insecure,
        "expected tls_insecure = true when --persist-tls-insecure is passed"
    );
    let (persisted_ov_code, _persisted_ov_out, persisted_ov_err) =
        run_ctl(&h.cfg_path, &["get", "overview"]).await;
    assert_eq!(persisted_ov_code, 0);
    assert!(
        persisted_ov_err.contains("WARN: TLS certificate verification disabled"),
        "expected TLS warning when persisted tls_insecure = true is active: {persisted_ov_err}"
    );

    // 5. Production contexts (`environment = "production"` or `production = true`) MUST reject
    //    both `--tls-insecure` and `--persist-tls-insecure`.
    let legacy_and_prod_toml = format!(
        r#"current_context = "prod-env"

[contexts.prod-env]
name = "prod-env"
server = "{}"
token = "{ADMIN_TOKEN}"
auth_header = "auto"
environment = "production"
updated_at = "2026-12-01T00:00:00Z"

[contexts.prod-bool]
name = "prod-bool"
server = "{}"
token = "{ADMIN_TOKEN}"
auth_header = "auto"
production = true
updated_at = "2026-12-01T00:00:00Z"
"#,
        h.server_url, h.server_url
    );
    fs::write(&h.cfg_path, legacy_and_prod_toml).expect("write prod config");

    for ctx_name in ["prod-env", "prod-bool"] {
        let (cmd_code, _out, cmd_err) = run_ctl(
            &h.cfg_path,
            &["--context", ctx_name, "--tls-insecure", "get", "overview"],
        )
        .await;
        assert_ne!(
            cmd_code, 0,
            "--tls-insecure must fail for production context {ctx_name}"
        );
        assert!(
            cmd_err.to_ascii_lowercase().contains("production"),
            "expected production rejection message for {ctx_name}, got: {cmd_err}"
        );

        let (login_prod_code, _out, login_prod_err) = run_ctl(
            &h.cfg_path,
            &[
                "login",
                "--server",
                &h.server_url,
                "--token",
                ADMIN_TOKEN,
                "--context",
                ctx_name,
                "--tls-insecure",
            ],
        )
        .await;
        assert_ne!(
            login_prod_code, 0,
            "login --tls-insecure must fail for production context {ctx_name}"
        );
        assert!(
            login_prod_err.to_ascii_lowercase().contains("production"),
            "expected production rejection on login for {ctx_name}, got: {login_prod_err}"
        );

        let (persist_prod_code, _out, persist_prod_err) = run_ctl(
            &h.cfg_path,
            &[
                "login",
                "--server",
                &h.server_url,
                "--token",
                ADMIN_TOKEN,
                "--context",
                ctx_name,
                "--persist-tls-insecure",
            ],
        )
        .await;
        assert_ne!(
            persist_prod_code, 0,
            "login --persist-tls-insecure must fail for production context {ctx_name}"
        );
        assert!(
            persist_prod_err.to_ascii_lowercase().contains("production"),
            "expected production rejection on persist for {ctx_name}, got: {persist_prod_err}"
        );
    }

    // 6. Fresh login with `--environment production` and `--tls-insecure` also fails.
    let (new_prod_code, _out, new_prod_err) = run_ctl(
        &h.cfg_path,
        &[
            "login",
            "--server",
            &h.server_url,
            "--token",
            ADMIN_TOKEN,
            "--context",
            "new-prod",
            "--environment",
            "production",
            "--tls-insecure",
        ],
    )
    .await;
    assert_ne!(
        new_prod_code, 0,
        "login --environment production --tls-insecure must fail"
    );
    assert!(
        new_prod_err.to_ascii_lowercase().contains("production"),
        "expected production rejection message, got: {new_prod_err}"
    );

    // 7. Non-HTTP commands (`context list --tls-insecure`) also warn and respect production guard.
    let (ctx_warn_code, _ctx_out, ctx_warn_err) = run_ctl(
        &h.cfg_path,
        &["--context", "prod-env", "--tls-insecure", "context", "list"],
    )
    .await;
    assert_ne!(
        ctx_warn_code, 0,
        "context list --tls-insecure on production context must fail"
    );
    assert!(ctx_warn_err.to_ascii_lowercase().contains("production"));

    // And against a non-production context it warns cleanly.
    let (ctx_dev_code, _ctx_dev_out, ctx_dev_err) = run_ctl(
        &h.cfg_path,
        &[
            "login",
            "--server",
            &h.server_url,
            "--token",
            ADMIN_TOKEN,
            "--context",
            "dev-check",
        ],
    )
    .await;
    assert_eq!(ctx_dev_code, 0);
    let _ = ctx_dev_err;
    let (ctx_ok_code, _ctx_ok_out, ctx_ok_err) = run_ctl(
        &h.cfg_path,
        &[
            "--context",
            "dev-check",
            "--tls-insecure",
            "context",
            "list",
        ],
    )
    .await;
    assert_eq!(ctx_ok_code, 0);
    assert!(
        ctx_ok_err.contains("WARN: TLS certificate verification disabled"),
        "expected warning on context list --tls-insecure, got: {ctx_ok_err}"
    );
}

#[tokio::test]
async fn three_plane_blueprints_and_v1alpha2_tenant_quota_apply_end_to_end() {
    let h = spawn_harness(false).await;

    // 1. Validate all 4 new 3-plane & custom-worker blueprint targets via streamctl CLI
    for target in [
        "three-plane-ecs",
        "three-plane-eks",
        "three-plane-compose",
        "external-custom-worker",
    ] {
        let (code, out, err) = run_ctl(
            &h.cfg_path,
            &[
                "--server",
                &h.server_url,
                "--token",
                ADMIN_TOKEN,
                "-o",
                "json",
                "blueprint",
                target,
            ],
        )
        .await;
        assert_eq!(code, 0, "streamctl blueprint {target} failed: {err}");
        let val: Value = serde_json::from_str(&out).expect("blueprint json");
        assert_eq!(val["target"], target);
        let content = val["content"].as_str().expect("blueprint content");
        assert!(!content.contains(ADMIN_TOKEN));
        if target == "three-plane-ecs" {
            let _: Value = serde_json::from_str(content).expect("three-plane-ecs valid json");
        } else {
            let docs: Vec<serde_yaml::Value> = serde_yaml::Deserializer::from_str(content)
                .map(|doc| serde::Deserialize::deserialize(doc).expect("valid blueprint YAML"))
                .collect();
            assert!(!docs.is_empty());
        }
    }

    // 2. Apply v1alpha2 manifest containing TenantQuota + RuntimePolicy via streamctl apply
    let v2_path = h._dir.path().join("v2-quotas.yaml");
    fs::write(
        &v2_path,
        r#"---
api_version: streamstudio.io/v1alpha2
kind: TenantQuota
metadata:
  name: global-quota
spec:
  tenant_id: "*"
  max_storage_bytes: 2147483648
  max_concurrent_uploads: 5
  max_active_jobs: 6
---
api_version: streamstudio.io/v1alpha2
kind: RuntimePolicy
metadata:
  name: runtime-v2
spec:
  auth_idp:
    mode: api_key
  media_defaults:
    profiles: ["360p", "720p"]
    max_fps: 30
  distributed_transcode:
    enabled: true
    split_min_secs: 120
"#,
    )
    .expect("write v2 manifest");

    let (apply_code, apply_out, apply_err) = run_ctl(
        &h.cfg_path,
        &[
            "--server",
            &h.server_url,
            "--token",
            ADMIN_TOKEN,
            "-o",
            "json",
            "apply",
            "-f",
            v2_path.to_str().unwrap(),
        ],
    )
    .await;
    assert_eq!(apply_code, 0, "streamctl apply failed: {apply_err}");
    let apply_json: Value = serde_json::from_str(&apply_out).expect("apply json");
    assert_eq!(
        apply_json["tenant_quotas_reconciled"],
        serde_json::json!(["*"])
    );

    let persisted_q = h
        .metadata
        .get_tenant_quota("*")
        .await
        .expect("get quota")
        .expect("quota persisted");
    assert_eq!(persisted_q.max_active_jobs, Some(6));
    assert_eq!(persisted_q.max_concurrent_uploads, Some(5));
}

#[tokio::test]
async fn tls_insecure_and_http_guards_persist_correctly() {
    let h = spawn_harness(false).await;
    let tok_file = h._dir.path().join("admin.token");
    fs::write(&tok_file, format!("{ADMIN_TOKEN}\n")).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&tok_file, fs::Permissions::from_mode(0o600)).unwrap();
    }

    // 1. Login via --token-file and --environment production persists production=true so future --tls-insecure fails.
    let (login_code, _, login_err) = run_ctl(
        &h.cfg_path,
        &[
            "login",
            "--server",
            &h.server_url,
            "--token-file",
            tok_file.to_str().unwrap(),
            "--environment",
            "production",
            "--context",
            "prod-ctx",
        ],
    )
    .await;
    assert_eq!(login_code, 0, "login failed: {login_err}");

    let loaded = streamctl::config::load_config(&h.cfg_path).unwrap();
    assert!(loaded.contexts["prod-ctx"].production);

    let (ins_code, _, ins_err) = run_ctl(
        &h.cfg_path,
        &["--context", "prod-ctx", "--tls-insecure", "get", "overview"],
    )
    .await;
    assert_ne!(ins_code, 0);
    assert!(ins_err.contains("production"));

    // 2. Non-loopback http:// rejected unless --allow-insecure-http is supplied.
    let (http_code, _, http_err) = run_ctl(
        &h.cfg_path,
        &[
            "--server",
            "http://stream.example.com",
            "--token",
            ADMIN_TOKEN,
            "get",
            "overview",
        ],
    )
    .await;
    assert_ne!(http_code, 0);
    assert!(http_err.contains("--allow-insecure-http"));

    // 3. `blueprint env --out .env` writes with 0o600 permissions on Unix.
    let env_out = h._dir.path().join("prod.env");
    let (bp_code, _, bp_err) = run_ctl(
        &h.cfg_path,
        &[
            "--context",
            "prod-ctx",
            "blueprint",
            "env",
            "--out",
            env_out.to_str().unwrap(),
        ],
    )
    .await;
    assert_eq!(bp_code, 0, "blueprint env failed: {bp_err}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&env_out).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "expected 0o600 on .env output, got {:o}", mode);
    }
}
