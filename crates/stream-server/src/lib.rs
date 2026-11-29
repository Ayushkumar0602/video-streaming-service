//! Runtime composition root and lifecycle management for `stream-server`.

pub mod diagnostics;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::Router;
pub use diagnostics::{RingDiagnosticsLogStore, RingLogLayer};
use stream_api::{
    build_auth_policy, build_router, AppState, BoundedManifestCache, BoundedReadyStatusCache,
    IdempotencyLockPool, TokenBucketRateLimiter,
};
use stream_core::{
    new_id, AppConfig, AuthPolicy, CoreError, CoreResult, DiagnosticsLogStore, EdgeUrlSigner,
    JobQueue, ManifestCache, MediaInspector, MetadataStore, NoopEdgeUrlSigner, Packager,
    ReadyStatusCache, ServerMode, StorageBackend, TranscodeEngine, WebhookNotifier,
};
use stream_media::{
    detect_capabilities, AutoPackager, FfmpegTranscoder, FfprobeInspector, MediaCapabilities,
};
use stream_metadata::SqliteMetadataStore;
use stream_queue::SqliteJobQueue;
use stream_storage::OpenDalStorage;
use stream_worker::{
    CancellationRegistry, HttpWebhookNotifier, OrchestratorDeps, PipelineOrchestrator,
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::info;

/// Fully wired application state, optional HTTP router, media capabilities, and optional worker orchestrator.
pub struct ServerRuntime {
    pub config: AppConfig,
    pub state: Option<AppState>,
    pub router: Option<Router>,
    pub orchestrator: Option<PipelineOrchestrator>,
    pub capabilities: MediaCapabilities,
}

struct CoreRuntimeDeps {
    storage: Arc<dyn StorageBackend>,
    metadata: Arc<dyn MetadataStore>,
    queue: Arc<dyn JobQueue>,
    auth: Arc<dyn AuthPolicy>,
    cancellations: Arc<CancellationRegistry>,
}

/// Initializes storage, database, queue, media capabilities, worker orchestrator, and Axum router.
pub async fn build_runtime(cfg: AppConfig, web_dir: Option<PathBuf>) -> CoreResult<ServerRuntime> {
    let diagnostics_logs: Arc<dyn DiagnosticsLogStore> =
        Arc::new(RingDiagnosticsLogStore::default());
    build_runtime_with_logs(cfg, web_dir, diagnostics_logs).await
}

/// Initializes the server runtime using the supplied [`DiagnosticsLogStore`].
pub async fn build_runtime_with_logs(
    cfg: AppConfig,
    web_dir: Option<PathBuf>,
    diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
) -> CoreResult<ServerRuntime> {
    cfg.validate()?;

    if cfg.server.upload_expiry_secs < cfg.storage.signed_url_ttl_secs {
        tracing::warn!(
            upload_expiry_secs = cfg.server.upload_expiry_secs,
            signed_url_ttl_secs = cfg.storage.signed_url_ttl_secs,
            effective_presigned_ttl_secs = cfg.effective_presigned_ttl_secs(),
            "server.upload_expiry_secs is smaller than storage.signed_url_ttl_secs; clamping presigned upload URL TTL below upload_expiry_secs"
        );
    }

    if cfg.storage.redirect_segments_to_public_url
        && cfg
            .storage
            .public_base_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_none()
    {
        tracing::warn!(
            "storage.redirect_segments_to_public_url is true but storage.public_base_url is unset; segment redirects are disabled and segments will be proxied directly"
        );
    }

    let core = build_core_deps(&cfg).await?;

    let (capabilities, orchestrator) = match cfg.server.mode {
        ServerMode::Api => (MediaCapabilities::default(), None),
        ServerMode::Worker | ServerMode::All => {
            let capabilities =
                detect_capabilities(cfg.transcoder.accel, cfg.transcoder.packager).await;
            let orchestrator = build_worker_orchestrator(&cfg, &core, &capabilities);
            (capabilities, Some(orchestrator))
        }
    };

    let (state, router) = match cfg.server.mode {
        ServerMode::Worker => (None, None),
        ServerMode::Api | ServerMode::All => {
            let state = build_api_state(&cfg, &core, &capabilities, diagnostics_logs);
            let router = build_router(state.clone(), web_dir);
            (Some(state), Some(router))
        }
    };

    Ok(ServerRuntime {
        config: cfg,
        state,
        router,
        orchestrator,
        capabilities,
    })
}

async fn build_core_deps(cfg: &AppConfig) -> CoreResult<CoreRuntimeDeps> {
    let storage_impl = OpenDalStorage::from_config(&cfg.storage).await?;
    let storage: Arc<dyn StorageBackend> = Arc::new(storage_impl);

    let metadata_store = SqliteMetadataStore::connect_and_migrate(&cfg.database.url).await?;
    let queue: Arc<dyn JobQueue> = Arc::new(SqliteJobQueue::new(metadata_store.pool().clone()));
    let metadata: Arc<dyn MetadataStore> = Arc::new(metadata_store);

    let auth = build_auth_policy(&cfg.auth)?;
    let cancellations = Arc::new(CancellationRegistry::new());

    Ok(CoreRuntimeDeps {
        storage,
        metadata,
        queue,
        auth,
        cancellations,
    })
}

fn build_worker_orchestrator(
    cfg: &AppConfig,
    core: &CoreRuntimeDeps,
    capabilities: &MediaCapabilities,
) -> PipelineOrchestrator {
    let inspector: Arc<dyn MediaInspector> = Arc::new(FfprobeInspector::new());
    let transcoder: Arc<dyn TranscodeEngine> =
        Arc::new(FfmpegTranscoder::with_encoder(capabilities.encoder));
    let packager: Arc<dyn Packager> = Arc::new(AutoPackager::with_shaka_available(
        capabilities.shaka_available,
    ));
    let webhook: Arc<dyn WebhookNotifier> =
        Arc::new(HttpWebhookNotifier::new(cfg.webhooks.clone()));

    PipelineOrchestrator::new(
        OrchestratorDeps {
            storage: Arc::clone(&core.storage),
            metadata: Arc::clone(&core.metadata),
            queue: Arc::clone(&core.queue),
            inspector,
            transcoder,
            packager,
            webhook,
            cancellation: Arc::clone(&core.cancellations),
        },
        cfg.clone(),
    )
}

fn build_api_state(
    cfg: &AppConfig,
    core: &CoreRuntimeDeps,
    capabilities: &MediaCapabilities,
    diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
) -> AppState {
    let manifest_cache: Arc<dyn ManifestCache> = Arc::new(BoundedManifestCache::default());
    let ready_cache: Arc<dyn ReadyStatusCache> = Arc::new(BoundedReadyStatusCache::default());
    let url_signer: Arc<dyn EdgeUrlSigner> = Arc::new(NoopEdgeUrlSigner);
    let rate_limiter = Arc::new(TokenBucketRateLimiter::from_config(&cfg.server));
    let playback_signer = AppState::build_playback_signer(&cfg.auth);

    AppState {
        config: cfg.clone(),
        storage: Arc::clone(&core.storage),
        metadata: Arc::clone(&core.metadata),
        queue: Arc::clone(&core.queue),
        auth: Arc::clone(&core.auth),
        cancellations: Arc::clone(&core.cancellations),
        capabilities: capabilities.clone(),
        diagnostics_logs,
        manifest_cache,
        ready_cache,
        url_signer,
        rate_limiter,
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer,
    }
}

/// Runs the configured server mode (`all`, `api`, or `worker`) until `shutdown` is cancelled.
pub async fn run_runtime(runtime: ServerRuntime, shutdown: CancellationToken) -> CoreResult<()> {
    let mode = runtime.config.server.mode;
    if mode == ServerMode::Api {
        info!(
            mode = mode.as_str(),
            host = %runtime.config.server.host,
            port = runtime.config.server.port,
            worker_enabled = false,
            "starting stream-server"
        );
    } else {
        info!(
            mode = mode.as_str(),
            host = %runtime.config.server.host,
            port = runtime.config.server.port,
            worker_enabled = true,
            ffmpeg_available = runtime.capabilities.ffmpeg_available,
            ffprobe_available = runtime.capabilities.ffprobe_available,
            shaka_available = runtime.capabilities.shaka_available,
            encoder = runtime.capabilities.encoder.as_str(),
            "starting stream-server"
        );
    }

    match mode {
        ServerMode::Api => {
            let router = runtime
                .router
                .ok_or_else(|| CoreError::External("router missing in ServerMode::Api".into()))?;
            let listener = bind_http_listener(&runtime.config).await?;
            serve_http(listener, router, shutdown).await
        }
        ServerMode::Worker => {
            let orchestrator = runtime.orchestrator.ok_or_else(|| {
                CoreError::External("worker orchestrator missing in ServerMode::Worker".into())
            })?;
            let worker_id = format!("worker-{}", new_id());
            orchestrator.run_worker_loop(worker_id, shutdown).await;
            Ok(())
        }
        ServerMode::All => {
            let orchestrator = runtime.orchestrator.clone().ok_or_else(|| {
                CoreError::External("worker orchestrator missing in ServerMode::All".into())
            })?;
            let router = runtime
                .router
                .ok_or_else(|| CoreError::External("router missing in ServerMode::All".into()))?;
            let listener = bind_http_listener(&runtime.config).await?;
            let worker_id = format!("worker-{}", new_id());
            let worker_shutdown = shutdown.clone();
            let worker_handle = tokio::spawn(async move {
                orchestrator
                    .run_worker_loop(worker_id, worker_shutdown)
                    .await;
            });

            let api_res = serve_http(listener, router, shutdown.clone()).await;
            shutdown.cancel();
            let _ = worker_handle.await;
            api_res
        }
    }
}

async fn bind_http_listener(cfg: &AppConfig) -> CoreResult<TcpListener> {
    let bind_addr = format!("{}:{}", cfg.server.host, cfg.server.port);
    let listener = TcpListener::bind(&bind_addr).await.map_err(|err| {
        CoreError::External(format!(
            "failed to bind HTTP listener on '{bind_addr}': {err}"
        ))
    })?;
    let local_addr: SocketAddr = listener
        .local_addr()
        .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], cfg.server.port)));
    info!(address = %local_addr, "HTTP server listening");
    Ok(listener)
}

async fn serve_http(
    listener: TcpListener,
    router: Router,
    shutdown: CancellationToken,
) -> CoreResult<()> {
    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown.cancelled_owned())
    .await
    .map_err(|err| CoreError::External(format!("HTTP server exited with error: {err}")))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode};
    use http_body_util::BodyExt;
    use serde_json::Value;
    use stream_core::StorageBackendKind;
    use tempfile::TempDir;
    use tower::ServiceExt;
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::layer::SubscriberExt;

    use super::*;

    fn test_config(dir: &TempDir, mode: ServerMode, db_name: &str) -> AppConfig {
        let mut cfg = AppConfig::default();
        cfg.server.mode = mode;
        cfg.storage.backend = StorageBackendKind::Local;
        cfg.storage.local_root = dir.path().join("storage").to_string_lossy().into_owned();
        cfg.database.url = format!("sqlite://{}?mode=rwc", dir.path().join(db_name).display());
        cfg.transcoder.raw_staging_dir = dir.path().join("tmp").to_string_lossy().into_owned();
        cfg
    }

    #[tokio::test]
    async fn build_runtime_wires_dependencies_and_serves_healthz() {
        let dir = TempDir::new().unwrap();
        let cfg = test_config(&dir, ServerMode::All, "stream.db");

        let runtime = build_runtime(cfg, None).await.unwrap();
        assert!(runtime.state.is_some());
        assert!(runtime.orchestrator.is_some());
        let res = runtime
            .router
            .expect("router should be built in ServerMode::All")
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["status"], "ok");
        assert_eq!(body["mode"], "all");
        assert_eq!(body["worker_enabled"], true);
        assert_eq!(body["storage_backend"], "local");
    }

    #[tokio::test]
    async fn build_runtime_api_mode_skips_worker_and_reports_worker_disabled() {
        let dir = TempDir::new().unwrap();
        let cfg = test_config(&dir, ServerMode::Api, "stream_api.db");

        let runtime = build_runtime(cfg, None).await.unwrap();
        assert!(runtime.state.is_some());
        assert!(runtime.orchestrator.is_none());
        assert_eq!(runtime.capabilities, MediaCapabilities::default());

        let res = runtime
            .router
            .expect("router should be built in ServerMode::Api")
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["status"], "ok");
        assert_eq!(body["mode"], "api");
        assert_eq!(body["worker_enabled"], false);
        assert_eq!(body["ffmpeg_available"], false);
        assert_eq!(body["ffprobe_available"], false);
        assert_eq!(body["shaka_available"], false);
    }

    #[tokio::test]
    async fn build_runtime_wires_api_key_auth_from_config() {
        use stream_core::{ApiKeyEntry, AuthMode};

        let dir = TempDir::new().unwrap();
        let mut cfg = test_config(&dir, ServerMode::Api, "stream_auth.db");
        cfg.auth.mode = AuthMode::ApiKey;
        cfg.auth.api_keys = vec![ApiKeyEntry {
            key: "sk-server-test".into(),
            tenant_id: Some("tenant-server".into()),
            roles: vec!["writer".into()],
        }];

        let runtime = build_runtime(cfg, None).await.unwrap();
        let router = runtime.router.expect("router should exist");

        let unauth = router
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
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        let authed = router
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/videos")
                    .header("x-api-key", "sk-server-test")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(authed.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn build_runtime_worker_mode_skips_api_state_and_router() {
        let dir = TempDir::new().unwrap();
        let cfg = test_config(&dir, ServerMode::Worker, "stream_worker.db");

        let runtime = build_runtime(cfg, None).await.unwrap();
        assert!(runtime.state.is_none());
        assert!(runtime.router.is_none());
        assert!(runtime.orchestrator.is_some());
    }

    #[tokio::test]
    async fn run_runtime_api_mode_serves_healthz_on_ephemeral_port_and_shuts_down_cleanly() {
        let dir = TempDir::new().unwrap();
        let mut cfg = test_config(&dir, ServerMode::Api, "stream_run_api.db");
        cfg.server.host = "127.0.0.1".to_string();

        let diagnostics_logs = Arc::new(RingDiagnosticsLogStore::default());
        let diagnostics_trait: Arc<dyn DiagnosticsLogStore> = diagnostics_logs.clone();
        let mut runtime = build_runtime_with_logs(cfg, None, Arc::clone(&diagnostics_trait))
            .await
            .unwrap();
        // Bind OS-assigned ephemeral port 0 without relaxing AppConfig::validate() for production configs.
        runtime.config.server.port = 0;

        let subscriber =
            tracing_subscriber::registry().with(RingLogLayer::new(Arc::clone(&diagnostics_trait)));
        let shutdown = CancellationToken::new();
        let server_task =
            tokio::spawn(run_runtime(runtime, shutdown.clone()).with_subscriber(subscriber));

        let bound_addr: SocketAddr = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(addr) = diagnostics_logs.recent(20).into_iter().find_map(|entry| {
                    let marker = "HTTP server listening [address=";
                    let start = entry.message.find(marker)? + marker.len();
                    let rest = &entry.message[start..];
                    let end = rest.find(']')?;
                    rest[..end].parse::<SocketAddr>().ok()
                }) {
                    return addr;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("timed out waiting for HTTP server listening address");

        let res = reqwest::Client::new()
            .get(format!("http://{bound_addr}/healthz"))
            .send()
            .await
            .expect("GET /healthz should succeed");
        assert_eq!(res.status(), reqwest::StatusCode::OK);
        let body: Value = res.json().await.expect("parse /healthz JSON");
        assert_eq!(body["status"], "ok");
        assert_eq!(body["mode"], "api");
        assert_eq!(body["worker_enabled"], false);

        shutdown.cancel();
        let exit = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("run_runtime graceful shutdown timed out")
            .expect("run_runtime task should not panic");
        assert!(exit.is_ok(), "run_runtime returned error: {exit:?}");
    }
}
