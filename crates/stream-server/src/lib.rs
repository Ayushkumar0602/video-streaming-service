//! Runtime composition root and lifecycle management for `stream-server`.

pub mod diagnostics;
pub mod telemetry;

use std::collections::HashMap;
use std::future::IntoFuture;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use chrono::{DateTime, Utc};
pub use diagnostics::{RingDiagnosticsLogStore, RingLogLayer};
use stream_api::{
    build_admin_router, build_control_plane_router, build_router, spawn_api_control_bus_listener,
    AppState, BoundedManifestCache, BoundedReadyStatusCache, HotReloadableAuthPolicy,
    IdempotencyLockPool, PrometheusMetricsRecorder, RuntimePolicyCache, TokenBucketRateLimiter,
};
use stream_core::{
    is_aes128_encryption_mode, is_loopback_host, new_id,
    resolve_aes128_derivation_secret as core_resolve_aes128_derivation_secret, AppConfig, AuthMode,
    AuthPolicy, CancellationRegistry, ClusterControlBus, ComputeDispatchRequest, CoreError,
    CoreResult, DiagnosticsLogStore, EdgeUrlSigner, JobDispatcherPort, JobQueue, ManifestCache,
    MediaCapabilities, MediaInspector, MetadataStore, MetricsRecorder, NoopMetricsRecorder,
    Packager, ReadyStatusCache, RuntimePolicySnapshot, SecretCipher, ServerMode,
    StaticAes128KeyProvider, StorageBackend, StorageBackendKind, StorageResolver, TranscodeEngine,
    WebhookNotifier,
};
use stream_media::{detect_capabilities, AutoPackager, FfmpegTranscoder, FfprobeInspector};
use stream_metadata::{connect_control_bus, connect_metadata_backend_for_mode_with_migrations};
use stream_playback_api::{
    build_playback_router, spawn_playback_control_bus_listener, PlaybackState,
};
use stream_queue::connect_job_queue_with_config;
use stream_storage::cipher::generate_random_token;
use stream_storage::{
    build_edge_url_signer, build_kms_secret_cipher, validate_cipher_for_config,
    ClusterStorageResolver, LocalAesGcmCipher, NoopDevCipher, OpenDalStorage,
};
use stream_worker::{
    resolve_worker_control_token_from_env, ComputeDispatchBridge, HttpWebhookNotifier,
    HttpWorkerControlClient, MaintenanceCoordinator, MediaPipelineRunner, MediaRunnerConfig,
    OrchestratorDeps, PipelineOrchestrator,
};
pub use telemetry::{init_tracing, OtelGuard};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::info;

/// Fully wired application state, optional HTTP router(s), media capabilities, and optional worker orchestrator.
pub struct ServerRuntime {
    pub config: AppConfig,
    pub state: Option<AppState>,
    pub router: Option<Router>,
    pub admin_router: Option<Router>,
    pub orchestrator: Option<PipelineOrchestrator>,
    pub maintenance: Option<MaintenanceCoordinator>,
    pub metrics: Arc<dyn MetricsRecorder>,
    pub capabilities: MediaCapabilities,
    pub shutting_down: Arc<AtomicBool>,
    pub control_bus_shutdown: CancellationToken,
}

/// Dedicated control-plane runtime (`stream-control-plane` binary).
pub struct ControlPlaneRuntime {
    pub config: AppConfig,
    pub state: AppState,
    pub router: Router,
    pub admin_router: Option<Router>,
    pub maintenance: MaintenanceCoordinator,
    pub metrics: Arc<dyn MetricsRecorder>,
    pub shutting_down: Arc<AtomicBool>,
    pub control_bus_shutdown: CancellationToken,
}

/// Dedicated lean playback-plane runtime (`stream-playback` binary).
pub struct PlaybackRuntime {
    pub config: AppConfig,
    pub state: PlaybackState,
    pub router: Router,
    pub metrics: Arc<dyn MetricsRecorder>,
    pub shutting_down: Arc<AtomicBool>,
    pub control_bus_shutdown: CancellationToken,
}

/// Dedicated worker-plane runtime (`stream-worker` binary).
pub struct WorkerRuntime {
    pub config: AppConfig,
    pub orchestrator: Option<PipelineOrchestrator>,
    pub remote_runner: Option<MediaPipelineRunner>,
    pub maintenance: Option<MaintenanceCoordinator>,
    pub metrics: Arc<dyn MetricsRecorder>,
    pub capabilities: MediaCapabilities,
    pub shutting_down: Arc<AtomicBool>,
    pub control_bus_shutdown: CancellationToken,
}

struct CoreRuntimeDeps {
    storage: Arc<dyn StorageBackend>,
    storage_resolver: Arc<dyn StorageResolver>,
    metadata: Arc<dyn MetadataStore>,
    queue: Option<Arc<dyn JobQueue>>,
    auth: Option<Arc<dyn AuthPolicy>>,
    cancellations: Arc<CancellationRegistry>,
    control_bus: Arc<dyn ClusterControlBus>,
    control_bus_shutdown: CancellationToken,
    metrics: Arc<dyn MetricsRecorder>,
    shutting_down: Arc<AtomicBool>,
}

/// Loads [`AppConfig`] from `config_path` and applies optional `otlp_endpoint` override + validation.
pub fn load_config_with_otlp(
    config_path: Option<&std::path::Path>,
    otlp_endpoint: Option<String>,
) -> CoreResult<AppConfig> {
    let mut cfg = AppConfig::load(config_path)?;
    if let Some(endpoint) = otlp_endpoint {
        cfg.observability.otlp_endpoint = Some(endpoint);
        cfg.validate()?;
    }
    Ok(cfg)
}

/// Waits for `Ctrl-C` or `SIGTERM` and cancels `shutdown`.
pub async fn wait_for_shutdown_signal(shutdown: CancellationToken) {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => info!("received Ctrl-C, initiating graceful shutdown"),
        _ = terminate => info!("received SIGTERM, initiating graceful shutdown"),
    }

    shutdown.cancel();
}

fn warn_on_upload_ttl_and_local_redirect(cfg: &AppConfig) {
    if cfg.server.upload_expiry_secs < cfg.storage.signed_url_ttl_secs {
        tracing::warn!(
            upload_expiry_secs = cfg.server.upload_expiry_secs,
            signed_url_ttl_secs = cfg.storage.signed_url_ttl_secs,
            effective_presigned_ttl_secs = cfg.effective_presigned_ttl_secs(),
            "server.upload_expiry_secs is smaller than storage.signed_url_ttl_secs; clamping presigned upload URL TTL below upload_expiry_secs"
        );
    }

    if cfg.storage.redirect_segments_to_public_url
        && cfg.storage.backend == StorageBackendKind::Local
        && cfg
            .storage
            .public_base_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_none()
    {
        tracing::warn!(
            "storage.redirect_segments_to_public_url is true with local backend and unset storage.public_base_url; local segments will proxy directly while external S3/R2 objects use signed redirects"
        );
    }
}

fn warn_split_local_storage(plane: &str, cfg: &AppConfig) {
    if cfg.storage.backend == StorageBackendKind::Local {
        tracing::warn!(
            plane,
            local_root = %cfg.storage.local_root,
            "split-plane service started with local storage backend; ensure a shared filesystem is mounted or use S3/R2/GCS/AzBlob object storage in multi-node deployments"
        );
    }
}

fn maybe_generate_ephemeral_admin_token(cfg: &mut AppConfig) -> CoreResult<()> {
    let admin_listen_addr = cfg
        .security
        .admin_listen_addr
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let admin_non_loopback = admin_listen_addr
        .and_then(|s| s.parse::<SocketAddr>().ok())
        .is_some_and(|addr| !is_loopback_host(&addr.ip().to_string()));

    if (!is_loopback_host(&cfg.server.host) || admin_non_loopback)
        && cfg.auth.mode == AuthMode::Disabled
        && cfg.security.protect_admin_routes
        && !cfg.security.allow_unauthenticated_admin
        && cfg
            .security
            .admin_bootstrap_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_none()
    {
        if cfg.security.hardened {
            return Err(CoreError::Validation(
                "security.hardened = true requires explicit security.admin_bootstrap_token or [auth] mode != 'disabled' when listening non-loopback".into(),
            ));
        }
        let token = generate_random_token("stream_adm_")?;
        tracing::warn!(
            host = %cfg.server.host,
            admin_listen_addr = ?cfg.security.admin_listen_addr,
            "non-loopback bind without [auth] detected: generated ephemeral admin bootstrap token (value redacted from logs; configure security.admin_bootstrap_token explicitly in production)"
        );
        cfg.security.admin_bootstrap_token = Some(token);
    }
    Ok(())
}

fn validate_aes128_secret(
    cfg: &AppConfig,
    persisted_policy: Option<&RuntimePolicySnapshot>,
) -> CoreResult<()> {
    let effective_encryption_mode = persisted_policy
        .map(|p| p.media.encryption_mode.as_str())
        .filter(|m| !m.trim().is_empty())
        .unwrap_or(cfg.transcoder.encryption_mode.as_str());
    if is_aes128_encryption_mode(effective_encryption_mode)
        && core_resolve_aes128_derivation_secret(cfg, None).is_none()
    {
        return Err(CoreError::Validation(
            "encryption_mode = 'aes-128' requires shared STREAM_MASTER_KEY (>= 32 bytes; cannot fall back to jwt_hs256_secret or ephemeral security.admin_bootstrap_token)".into(),
        ));
    }
    Ok(())
}

fn has_admin_listener(cfg: &AppConfig) -> bool {
    cfg.security
        .admin_listen_addr
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty())
}

fn build_dispatch_bridge(
    cfg: &AppConfig,
    metrics: Arc<dyn MetricsRecorder>,
) -> CoreResult<Arc<dyn JobDispatcherPort>> {
    let dispatch_webhook_secret = std::env::var("STREAM_DISPATCH_WEBHOOK_SECRET")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    Ok(Arc::new(
        ComputeDispatchBridge::try_new(cfg.webhooks.allow_private_urls)?
            .with_webhook_secret(dispatch_webhook_secret)
            .with_metrics(metrics),
    ))
}

fn build_maintenance_coordinator(
    cfg: &AppConfig,
    core: &CoreRuntimeDeps,
    dispatch_bridge: Option<Arc<dyn JobDispatcherPort>>,
) -> CoreResult<MaintenanceCoordinator> {
    let queue = core.queue.as_ref().ok_or_else(|| {
        CoreError::External("job queue missing for maintenance coordinator".into())
    })?;
    let webhook: Arc<dyn WebhookNotifier> =
        Arc::new(HttpWebhookNotifier::try_new(cfg.webhooks.clone())?);
    let bridge = match dispatch_bridge {
        Some(b) => b,
        None => build_dispatch_bridge(cfg, Arc::clone(&core.metrics))?,
    };
    let m = MaintenanceCoordinator::new(
        cfg.clone(),
        Arc::clone(&core.metadata),
        Arc::clone(queue),
        Arc::clone(&core.storage_resolver),
        webhook,
        Arc::clone(&core.metrics),
    )
    .with_control_bus(Arc::clone(&core.control_bus))
    .with_dispatcher(bridge);
    Ok(m)
}

/// Initializes storage, database, queue, media capabilities, worker orchestrator, and Axum router.
pub async fn build_runtime(cfg: AppConfig, web_dir: Option<PathBuf>) -> CoreResult<ServerRuntime> {
    let diagnostics_logs: Arc<dyn DiagnosticsLogStore> =
        Arc::new(RingDiagnosticsLogStore::default());
    build_runtime_with_logs(cfg, web_dir, diagnostics_logs).await
}

/// Initializes the server runtime using the supplied [`DiagnosticsLogStore`].
pub async fn build_runtime_with_logs(
    mut cfg: AppConfig,
    web_dir: Option<PathBuf>,
    diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
) -> CoreResult<ServerRuntime> {
    cfg.validate()?;
    warn_on_upload_ttl_and_local_redirect(&cfg);

    let is_http_plane = matches!(cfg.server.mode, ServerMode::Api | ServerMode::All);
    if is_http_plane {
        maybe_generate_ephemeral_admin_token(&mut cfg)?;
    }

    let run_migrations = is_http_plane;
    let init_auth = is_http_plane;
    let init_queue = true;
    let core = build_core_deps_with_mode_options(
        &cfg,
        cfg.server.mode,
        run_migrations,
        init_auth,
        init_queue,
    )
    .await?;

    let persisted_policy = core.metadata.get_runtime_policy().await?;
    validate_aes128_secret(&cfg, persisted_policy.as_ref())?;

    let (capabilities, orchestrator) = match cfg.server.mode {
        ServerMode::Api => (MediaCapabilities::default(), None),
        ServerMode::Worker | ServerMode::WorkerOnce | ServerMode::WorkerHttp | ServerMode::All => {
            let capabilities =
                detect_capabilities(cfg.transcoder.accel, cfg.transcoder.packager).await;
            let orchestrator = build_worker_orchestrator(&cfg, &core, &capabilities)?;
            (capabilities, Some(orchestrator))
        }
    };

    let (state, router, admin_router) = match cfg.server.mode {
        ServerMode::Worker | ServerMode::WorkerOnce | ServerMode::WorkerHttp => (None, None, None),
        ServerMode::Api | ServerMode::All => {
            let state = build_api_state(
                &cfg,
                &core,
                &capabilities,
                diagnostics_logs,
                persisted_policy,
            )
            .await?;
            let router = build_router(state.clone(), web_dir.clone());
            let admin_router =
                has_admin_listener(&cfg).then(|| build_admin_router(state.clone(), web_dir));
            (Some(state), Some(router), admin_router)
        }
    };

    let maintenance = match cfg.server.mode {
        ServerMode::Api | ServerMode::Worker | ServerMode::All => {
            Some(build_maintenance_coordinator(
                &cfg,
                &core,
                state.as_ref().map(|s| Arc::clone(&s.dispatch_bridge)),
            )?)
        }
        ServerMode::WorkerOnce | ServerMode::WorkerHttp => None,
    };

    Ok(ServerRuntime {
        config: cfg,
        state,
        router,
        admin_router,
        orchestrator,
        maintenance,
        metrics: core.metrics,
        capabilities,
        shutting_down: core.shutting_down,
        control_bus_shutdown: core.control_bus_shutdown,
    })
}

/// Initializes the dedicated Control Plane runtime (`stream-control-plane` binary).
pub async fn build_control_plane_runtime_with_logs(
    mut cfg: AppConfig,
    web_dir: Option<PathBuf>,
    diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
) -> CoreResult<ControlPlaneRuntime> {
    cfg.server.mode = ServerMode::Api;
    cfg.validate()?;
    warn_on_upload_ttl_and_local_redirect(&cfg);
    maybe_generate_ephemeral_admin_token(&mut cfg)?;

    let core = build_core_deps_with_mode_options(&cfg, ServerMode::Api, true, true, true).await?;
    let persisted_policy = core.metadata.get_runtime_policy().await?;
    validate_aes128_secret(&cfg, persisted_policy.as_ref())?;

    let capabilities = MediaCapabilities::default();
    let state = build_api_state(
        &cfg,
        &core,
        &capabilities,
        diagnostics_logs,
        persisted_policy,
    )
    .await?;
    let router = build_control_plane_router(state.clone(), web_dir.clone());
    let admin_router = has_admin_listener(&cfg).then(|| build_admin_router(state.clone(), web_dir));
    let maintenance =
        build_maintenance_coordinator(&cfg, &core, Some(Arc::clone(&state.dispatch_bridge)))?;

    Ok(ControlPlaneRuntime {
        config: cfg,
        state,
        router,
        admin_router,
        maintenance,
        metrics: core.metrics,
        shutting_down: core.shutting_down,
        control_bus_shutdown: core.control_bus_shutdown,
    })
}

/// Initializes the dedicated lean Playback Plane runtime (`stream-playback` binary).
///
/// Never runs DB migrations and never instantiates `PipelineOrchestrator`, `JobQueue`,
/// `MaintenanceCoordinator`, or `MediaCapabilities`.
pub async fn build_playback_runtime(cfg: AppConfig) -> CoreResult<PlaybackRuntime> {
    cfg.validate()?;
    warn_split_local_storage("stream-playback", &cfg);
    if cfg.storage.redirect_segments_to_public_url
        && cfg.storage.backend == StorageBackendKind::Local
        && cfg
            .storage
            .public_base_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_none()
    {
        tracing::warn!(
            "storage.redirect_segments_to_public_url is true with local backend and unset storage.public_base_url; local segments will proxy directly while external S3/R2 objects use signed redirects"
        );
    }

    let core = build_core_deps_with_mode_options(&cfg, ServerMode::Api, false, true, false).await?;
    let persisted_policy = core.metadata.get_runtime_policy().await?;
    validate_aes128_secret(&cfg, persisted_policy.as_ref())?;

    let auth = core
        .auth
        .ok_or_else(|| CoreError::External("auth policy missing in playback runtime".into()))?;
    let manifest_cache: Arc<dyn ManifestCache> = Arc::new(BoundedManifestCache::default());
    let ready_cache: Arc<dyn ReadyStatusCache> = Arc::new(BoundedReadyStatusCache::default());
    let url_signer: Arc<dyn EdgeUrlSigner> = build_edge_url_signer(&cfg.storage)?;
    let playback_signer = PlaybackState::build_playback_signer(&cfg.auth);
    let initial_policy =
        persisted_policy.unwrap_or_else(|| RuntimePolicySnapshot::from_config(&cfg));
    let runtime_policy = RuntimePolicyCache::new(initial_policy);

    let state = PlaybackState {
        config: cfg.clone(),
        storage_resolver: core.storage_resolver,
        metadata: core.metadata,
        auth,
        control_bus: core.control_bus,
        runtime_policy,
        manifest_cache,
        ready_cache,
        url_signer,
        playback_signer,
        streams_rate_limiter: Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server)),
        metrics: Arc::clone(&core.metrics),
        shutting_down: Arc::clone(&core.shutting_down),
    };
    let router = build_playback_router(state.clone());

    Ok(PlaybackRuntime {
        config: cfg,
        state,
        router,
        metrics: core.metrics,
        shutting_down: core.shutting_down,
        control_bus_shutdown: core.control_bus_shutdown,
    })
}

/// Initializes the dedicated Worker Plane runtime (`stream-worker` binary).
///
/// When `STREAM_CONTROL_PLANE_URL` is configured, initializes a DB-less, secret-less
/// [`MediaPipelineRunner`] backed by [`HttpWorkerControlClient`] without opening any database
/// connection or requiring `STREAM_MASTER_KEY`. Otherwise uses direct SQL (`PipelineOrchestrator`)
/// without running DB migrations or initializing `HotReloadableAuthPolicy`.
pub async fn build_worker_runtime(cfg: AppConfig) -> CoreResult<WorkerRuntime> {
    if let Some(control_plane_url) = std::env::var("STREAM_CONTROL_PLANE_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        let token = resolve_worker_control_token_from_env(&cfg);
        return build_remote_worker_runtime(cfg, control_plane_url, token).await;
    }

    if !matches!(
        cfg.server.mode,
        ServerMode::Worker | ServerMode::WorkerOnce | ServerMode::WorkerHttp
    ) {
        return Err(CoreError::Validation(format!(
            "stream-worker requires worker, worker-once, or worker-http mode (got '{}')",
            cfg.server.mode.as_str()
        )));
    }
    cfg.validate()?;
    warn_split_local_storage("stream-worker", &cfg);

    let core = build_core_deps_with_mode_options(&cfg, cfg.server.mode, false, false, true).await?;
    let persisted_policy = core.metadata.get_runtime_policy().await?;
    validate_aes128_secret(&cfg, persisted_policy.as_ref())?;

    let capabilities = detect_capabilities(cfg.transcoder.accel, cfg.transcoder.packager).await;
    let orchestrator = build_worker_orchestrator(&cfg, &core, &capabilities)?;
    let maintenance = if cfg.server.mode == ServerMode::Worker {
        Some(build_maintenance_coordinator(&cfg, &core, None)?)
    } else {
        None
    };

    Ok(WorkerRuntime {
        config: cfg,
        orchestrator: Some(orchestrator),
        remote_runner: None,
        maintenance,
        metrics: core.metrics,
        capabilities,
        shutting_down: core.shutting_down,
        control_bus_shutdown: core.control_bus_shutdown,
    })
}

/// Initializes a DB-less, secret-less remote HTTP Worker Plane runtime targeting `control_plane_url`.
pub async fn build_remote_worker_runtime(
    cfg: AppConfig,
    control_plane_url: String,
    control_token: Option<String>,
) -> CoreResult<WorkerRuntime> {
    if !matches!(
        cfg.server.mode,
        ServerMode::Worker | ServerMode::WorkerOnce | ServerMode::WorkerHttp
    ) {
        return Err(CoreError::Validation(format!(
            "stream-worker requires worker, worker-once, or worker-http mode (got '{}')",
            cfg.server.mode.as_str()
        )));
    }
    cfg.validate()?;

    let metrics: Arc<dyn MetricsRecorder> = if cfg.observability.metrics_enabled {
        Arc::new(PrometheusMetricsRecorder::new())
    } else {
        Arc::new(NoopMetricsRecorder)
    };
    let capabilities = detect_capabilities(cfg.transcoder.accel, cfg.transcoder.packager).await;
    let worker_id = format!("worker-{}", new_id());
    let control = Arc::new(
        HttpWorkerControlClient::new(control_plane_url, control_token)?
            .with_worker_id(worker_id.clone()),
    );

    let probe_timeout = Duration::from_secs(cfg.transcoder.probe_timeout_secs);
    let transcode_timeout = Duration::from_secs(cfg.transcoder.transcode_timeout_secs);
    let inspector: Arc<dyn MediaInspector> =
        Arc::new(FfprobeInspector::new().with_timeout(probe_timeout));
    let transcoder: Arc<dyn TranscodeEngine> = Arc::new(
        FfmpegTranscoder::with_encoder(capabilities.encoder)
            .with_hw_scale(capabilities.supports_hw_scale)
            .with_probe_timeout(probe_timeout)
            .with_timeout(transcode_timeout),
    );
    let packager: Arc<dyn Packager> = Arc::new(
        AutoPackager::with_shaka_available(capabilities.shaka_available)
            .with_timeout(transcode_timeout),
    );

    let hostname = std::env::var("HOSTNAME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "local".to_string());
    let default_executor = if cfg.server.mode == ServerMode::WorkerOnce {
        "worker-once"
    } else {
        "remote_http"
    };
    let executor_kind = std::env::var("STREAM_WORKER__EXECUTOR_KIND")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default_executor.to_string());
    let max_concurrent_jobs = if cfg.server.mode == ServerMode::WorkerOnce {
        1
    } else {
        cfg.transcoder.max_concurrent_jobs.max(1) as u32
    };
    let runner_cfg = MediaRunnerConfig {
        worker_id,
        hostname,
        worker_mode: cfg.server.mode.as_str().to_string(),
        executor_kind,
        accel: cfg.transcoder.accel,
        raw_staging_dir: PathBuf::from(&cfg.transcoder.raw_staging_dir),
        min_free_staging_bytes: cfg.transcoder.min_free_staging_bytes,
        max_concurrent_jobs,
        lease_secs: 60,
        heartbeat_interval: None,
        progress_step_pct: 5,
        retry_after_secs: 10,
        poll_interval: Duration::from_millis(500),
        shutdown_drain_timeout: None,
        supports_ffmpeg: capabilities.ffmpeg_available,
        supports_shaka: capabilities.shaka_available,
        encoder: capabilities.encoder.as_str().to_string(),
    };

    let runner = MediaPipelineRunner::new(control, inspector, transcoder, packager, runner_cfg)
        .with_metrics(Arc::clone(&metrics));

    Ok(WorkerRuntime {
        config: cfg,
        orchestrator: None,
        remote_runner: Some(runner),
        maintenance: None,
        metrics,
        capabilities,
        shutting_down: Arc::new(AtomicBool::new(false)),
        control_bus_shutdown: CancellationToken::new(),
    })
}

fn resolve_r2_runtime_path(cfg: &AppConfig) -> PathBuf {
    if cfg.storage.backend == StorageBackendKind::Local {
        let local_root = PathBuf::from(&cfg.storage.local_root);
        if let Some(parent) = local_root.parent().filter(|p| !p.as_os_str().is_empty()) {
            return parent.join("r2-runtime.json");
        }
    }
    PathBuf::from("./data/r2-runtime.json")
}

/// Resolves the local HTTP port for `--healthcheck` probes from `STREAM_SERVER__PORT`,
/// optional config file, or the default `8080`.
pub fn resolve_healthcheck_port(config_path: Option<&std::path::Path>) -> u16 {
    if let Ok(raw) = std::env::var("STREAM_SERVER__PORT") {
        if let Ok(port) = raw.trim().parse::<u16>() {
            if port > 0 {
                return port;
            }
        }
    }
    AppConfig::load(config_path)
        .map(|cfg| cfg.server.port)
        .unwrap_or(8080)
}

/// Performs an in-binary HTTP `/healthz` liveness check against `127.0.0.1:<port>`,
/// allowing slim container images to run `HEALTHCHECK` without `curl` or a shell.
pub async fn run_local_healthcheck(port: u16) -> CoreResult<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let fut = async {
        let mut stream = tokio::net::TcpStream::connect(addr).await.map_err(|err| {
            CoreError::External(format!("healthcheck connect {addr} failed: {err}"))
        })?;
        let req =
            format!("GET /healthz HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
        stream
            .write_all(req.as_bytes())
            .await
            .map_err(|err| CoreError::External(format!("healthcheck write failed: {err}")))?;
        let mut buf = [0u8; 512];
        let n = stream
            .read(&mut buf)
            .await
            .map_err(|err| CoreError::External(format!("healthcheck read failed: {err}")))?;
        let head = std::str::from_utf8(&buf[..n]).unwrap_or_default();
        let status_line = head.lines().next().unwrap_or_default().trim();
        let status_code = status_line.split_whitespace().nth(1);
        if status_line.starts_with("HTTP/1.") && status_code == Some("200") {
            Ok(())
        } else {
            Err(CoreError::External(format!(
                "healthcheck returned unhealthy status: '{status_line}'"
            )))
        }
    };
    tokio::time::timeout(Duration::from_secs(3), fut)
        .await
        .map_err(|_| CoreError::External(format!("healthcheck timed out probing {addr}/healthz")))?
}

fn build_secret_cipher(
    cfg: &AppConfig,
    r2_config_path: &std::path::Path,
    mode: ServerMode,
) -> CoreResult<Arc<dyn SecretCipher>> {
    if let Some(kms_cipher) = build_kms_secret_cipher(&cfg.kms)? {
        return Ok(kms_cipher);
    }
    if let Some(env_cipher) = LocalAesGcmCipher::from_env()? {
        return Ok(Arc::new(env_cipher));
    }
    if cfg.security.allow_plaintext_dev_secrets {
        let dev_cipher: Arc<dyn SecretCipher> = Arc::new(NoopDevCipher);
        validate_cipher_for_config(cfg, dev_cipher.as_ref())?;
        return Ok(dev_cipher);
    }
    if cfg.security.hardened {
        return Err(CoreError::Validation(
            "security.hardened = true requires STREAM_MASTER_KEY env var or [kms] provider for encrypting stored credentials".into(),
        ));
    }
    if !matches!(mode, ServerMode::All) {
        return Err(CoreError::Validation(format!(
            "distributed mode '--mode {}' requires explicit STREAM_MASTER_KEY env var or [kms] provider (cannot auto-write local ./data/.master.key)",
            mode.as_str()
        )));
    }
    let db_lower = cfg.database.url.trim().to_ascii_lowercase();
    if db_lower.starts_with("postgres://") || db_lower.starts_with("postgresql://") {
        return Err(CoreError::Validation(
            "PostgreSQL mode requires explicit STREAM_MASTER_KEY env var or [kms] provider (cannot auto-write local ./data/.master.key)".into(),
        ));
    }
    let keyfile_path = r2_config_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(|p| p.join(".master.key"))
        .unwrap_or_else(|| PathBuf::from("./data/.master.key"));
    let keyfile_cipher = LocalAesGcmCipher::from_key_file(&keyfile_path, true)?
        .ok_or_else(|| CoreError::External("failed to initialize local master keyfile".into()))?;
    Ok(Arc::new(keyfile_cipher))
}

async fn build_core_deps_with_mode_options(
    cfg: &AppConfig,
    db_mode: ServerMode,
    run_migrations: bool,
    init_auth: bool,
    init_queue: bool,
) -> CoreResult<CoreRuntimeDeps> {
    let r2_config_path = resolve_r2_runtime_path(cfg);
    let cipher = build_secret_cipher(cfg, &r2_config_path, db_mode)?;
    validate_cipher_for_config(cfg, cipher.as_ref())?;
    build_core_deps_with_options(
        cfg,
        cipher,
        r2_config_path,
        db_mode,
        run_migrations,
        init_auth,
        init_queue,
    )
    .await
}

#[allow(dead_code)]
async fn build_core_deps_with_cipher(
    cfg: &AppConfig,
    cipher: Arc<dyn SecretCipher>,
    r2_config_path: PathBuf,
) -> CoreResult<CoreRuntimeDeps> {
    let is_http_plane = matches!(cfg.server.mode, ServerMode::Api | ServerMode::All);
    build_core_deps_with_options(
        cfg,
        cipher,
        r2_config_path,
        cfg.server.mode,
        is_http_plane,
        is_http_plane,
        true,
    )
    .await
}

async fn build_core_deps_with_options(
    cfg: &AppConfig,
    cipher: Arc<dyn SecretCipher>,
    r2_config_path: PathBuf,
    db_mode: ServerMode,
    run_migrations: bool,
    init_auth: bool,
    init_queue: bool,
) -> CoreResult<CoreRuntimeDeps> {
    let storage_impl = OpenDalStorage::from_config(&cfg.storage).await?;
    let storage: Arc<dyn StorageBackend> = Arc::new(storage_impl);

    let control_bus_shutdown = CancellationToken::new();
    let db_backend = connect_metadata_backend_for_mode_with_migrations(
        &cfg.database,
        db_mode,
        run_migrations,
        control_bus_shutdown.clone(),
    )
    .await?;
    let queue = if init_queue {
        Some(connect_job_queue_with_config(&db_backend, &cfg.queue)?)
    } else {
        None
    };
    let metadata = db_backend.store();
    let control_bus = connect_control_bus(&db_backend, control_bus_shutdown.clone());

    let storage_resolver: Arc<dyn StorageResolver> = Arc::new(
        ClusterStorageResolver::new(
            cfg.storage.backend,
            Arc::clone(&storage),
            Arc::clone(&metadata),
            Arc::clone(&cipher),
            Some(Arc::clone(&control_bus)),
            Some(r2_config_path),
            cfg.effective_allow_private_storage_endpoints(),
            cfg.security.allow_plaintext_dev_secrets,
        )
        .await?,
    );

    let auth: Option<Arc<dyn AuthPolicy>> = if init_auth {
        Some(Arc::new(
            HotReloadableAuthPolicy::new_with_options_and_hardened(
                cfg.auth.clone(),
                Arc::clone(&metadata),
                cipher,
                cfg.webhooks.allow_private_urls,
                cfg.security.hardened && !cfg.security.allow_unauthenticated_ingest,
            )
            .await?,
        ))
    } else {
        None
    };
    let cancellations = Arc::new(CancellationRegistry::new());
    let metrics: Arc<dyn MetricsRecorder> = if cfg.observability.metrics_enabled {
        Arc::new(PrometheusMetricsRecorder::new())
    } else {
        Arc::new(NoopMetricsRecorder)
    };
    let shutting_down = Arc::new(AtomicBool::new(false));

    Ok(CoreRuntimeDeps {
        storage,
        storage_resolver,
        metadata,
        queue,
        auth,
        cancellations,
        control_bus,
        control_bus_shutdown,
        metrics,
        shutting_down,
    })
}

fn build_worker_orchestrator(
    cfg: &AppConfig,
    core: &CoreRuntimeDeps,
    capabilities: &MediaCapabilities,
) -> CoreResult<PipelineOrchestrator> {
    let queue = core
        .queue
        .as_ref()
        .ok_or_else(|| CoreError::External("job queue missing for worker orchestrator".into()))?;
    let probe_timeout = std::time::Duration::from_secs(cfg.transcoder.probe_timeout_secs);
    let transcode_timeout = std::time::Duration::from_secs(cfg.transcoder.transcode_timeout_secs);
    let inspector: Arc<dyn MediaInspector> =
        Arc::new(FfprobeInspector::new().with_timeout(probe_timeout));
    let transcoder: Arc<dyn TranscodeEngine> = Arc::new(
        FfmpegTranscoder::with_encoder(capabilities.encoder)
            .with_hw_scale(capabilities.supports_hw_scale)
            .with_probe_timeout(probe_timeout)
            .with_timeout(transcode_timeout),
    );
    let packager: Arc<dyn Packager> = Arc::new(
        AutoPackager::with_shaka_available(capabilities.shaka_available)
            .with_timeout(transcode_timeout),
    );
    let webhook: Arc<dyn WebhookNotifier> =
        Arc::new(HttpWebhookNotifier::try_new(cfg.webhooks.clone())?);

    let mut orchestrator = PipelineOrchestrator::new(
        OrchestratorDeps {
            storage: Arc::clone(&core.storage),
            storage_resolver: Arc::clone(&core.storage_resolver),
            metadata: Arc::clone(&core.metadata),
            queue: Arc::clone(queue),
            inspector,
            transcoder,
            packager,
            webhook,
            cancellation: Arc::clone(&core.cancellations),
            metrics: Arc::clone(&core.metrics),
        },
        cfg.clone(),
    )
    .with_control_bus(Arc::clone(&core.control_bus));

    if let Some(secret) = core_resolve_aes128_derivation_secret(cfg, None) {
        if let Ok(provider) = StaticAes128KeyProvider::new(secret) {
            orchestrator = orchestrator.with_encryption_provider(Arc::new(provider));
        }
    }
    Ok(orchestrator)
}

/// Resolves the deterministic AES-128 content key derivation secret shared by `stream-worker` and `stream-api`.
pub fn resolve_aes128_derivation_secret(cfg: &AppConfig) -> Option<String> {
    core_resolve_aes128_derivation_secret(cfg, None)
}

async fn build_api_state(
    cfg: &AppConfig,
    core: &CoreRuntimeDeps,
    capabilities: &MediaCapabilities,
    diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
    persisted_policy: Option<RuntimePolicySnapshot>,
) -> CoreResult<AppState> {
    let queue = core.queue.as_ref().ok_or_else(|| {
        CoreError::External("job queue missing in control-plane API state".into())
    })?;
    let auth = core.auth.as_ref().ok_or_else(|| {
        CoreError::External("auth policy missing in control-plane API state".into())
    })?;
    let manifest_cache: Arc<dyn ManifestCache> = Arc::new(BoundedManifestCache::default());
    let ready_cache: Arc<dyn ReadyStatusCache> = Arc::new(BoundedReadyStatusCache::default());
    let url_signer: Arc<dyn EdgeUrlSigner> = build_edge_url_signer(&cfg.storage)?;
    let rate_limiter = Arc::new(TokenBucketRateLimiter::from_config(&cfg.server));
    let streams_rate_limiter = Arc::new(TokenBucketRateLimiter::streams_from_config(&cfg.server));
    let playback_signer = AppState::build_playback_signer(&cfg.auth);
    let initial_policy =
        persisted_policy.unwrap_or_else(|| RuntimePolicySnapshot::from_config(cfg));
    let runtime_policy = RuntimePolicyCache::new(initial_policy);
    let dispatch_bridge = build_dispatch_bridge(cfg, Arc::clone(&core.metrics))?;

    Ok(AppState {
        config: cfg.clone(),
        storage: Arc::clone(&core.storage),
        storage_resolver: Arc::clone(&core.storage_resolver),
        metadata: Arc::clone(&core.metadata),
        queue: Arc::clone(queue),
        auth: Arc::clone(auth),
        cancellations: Arc::clone(&core.cancellations),
        control_bus: Arc::clone(&core.control_bus),
        runtime_policy,
        dispatch_bridge,
        capabilities: capabilities.clone(),
        diagnostics_logs,
        manifest_cache,
        ready_cache,
        url_signer,
        rate_limiter,
        streams_rate_limiter,
        idempotency_locks: IdempotencyLockPool::default(),
        playback_signer,
        metrics: Arc::clone(&core.metrics),
        shutting_down: Arc::clone(&core.shutting_down),
    })
}

/// Target selection for [`ServerMode::WorkerOnce`] execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerOnceTarget {
    /// Claim and execute one explicit job by ID (`--job-id` / `STREAM_JOB_ID`).
    JobId(String),
    /// Atomically claim and execute the next pending job (`--claim-next` / `STREAM_CLAIM_NEXT`).
    ClaimNext,
}

fn resolve_worker_once_target(
    job_id: Option<&str>,
    claim_next: bool,
) -> CoreResult<WorkerOnceTarget> {
    let trimmed_job = job_id.map(str::trim).filter(|s| !s.is_empty());
    match (trimmed_job, claim_next) {
        (Some(_), true) => Err(CoreError::Validation(
            "--mode worker-once cannot combine --job-id with --claim-next".into(),
        )),
        (Some(id), false) => Ok(WorkerOnceTarget::JobId(id.to_string())),
        (None, true) => Ok(WorkerOnceTarget::ClaimNext),
        (None, false) => Err(CoreError::Validation(
            "--mode worker-once requires --job-id <JOB_ID> (or STREAM_JOB_ID) or --claim-next (or STREAM_CLAIM_NEXT=true)".into(),
        )),
    }
}

/// Runs the configured server mode (`all`, `api`, or `worker`) until `shutdown` is cancelled.
pub async fn run_runtime(runtime: ServerRuntime, shutdown: CancellationToken) -> CoreResult<()> {
    run_runtime_with_options(runtime, None, false, shutdown).await
}

/// Runs the configured server mode (`all`, `api`, `worker`, or `worker-once`) cleanly.
pub async fn run_runtime_with_job(
    runtime: ServerRuntime,
    job_id: Option<String>,
    shutdown: CancellationToken,
) -> CoreResult<()> {
    run_runtime_with_options(runtime, job_id, false, shutdown).await
}

/// Runs the configured server mode with explicit `worker-once` target options (`job_id` or `claim_next`).
pub async fn run_runtime_with_options(
    runtime: ServerRuntime,
    job_id: Option<String>,
    claim_next: bool,
    shutdown: CancellationToken,
) -> CoreResult<()> {
    let mode = runtime.config.server.mode;
    let grace_secs = runtime.config.server.shutdown_grace_secs;
    let shutting_down = Arc::clone(&runtime.shutting_down);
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

    let res = match mode {
        ServerMode::Api => {
            let router = runtime
                .router
                .ok_or_else(|| CoreError::External("router missing in ServerMode::Api".into()))?;
            let bound = bind_http_listeners(&runtime.config, router, runtime.admin_router).await?;
            let bus_listener = runtime
                .state
                .as_ref()
                .map(|s| spawn_api_control_bus_listener(s, shutdown.clone()));
            let watchdog = runtime
                .state
                .as_ref()
                .map(|s| spawn_api_stale_job_watchdog(s, shutdown.clone()));
            let maint_task = runtime.maintenance.map(|m| {
                let tok = shutdown.clone();
                tokio::spawn(async move { m.run_loop(tok).await })
            });
            let serve_res = serve_bound_listeners(bound, shutdown, shutting_down, grace_secs).await;
            if let Some(h) = bus_listener {
                let _ = h.await;
            }
            if let Some(h) = watchdog {
                let _ = h.await;
            }
            if let Some(h) = maint_task {
                let _ = h.await;
            }
            serve_res
        }
        ServerMode::Worker | ServerMode::WorkerOnce | ServerMode::WorkerHttp => {
            let orchestrator = runtime.orchestrator.ok_or_else(|| {
                CoreError::External(format!(
                    "worker orchestrator missing in ServerMode::{mode:?}"
                ))
            })?;
            run_worker_mode(
                &runtime.config,
                orchestrator,
                runtime.maintenance,
                runtime.metrics,
                shutting_down,
                job_id,
                claim_next,
                shutdown,
            )
            .await
        }
        ServerMode::All => {
            let orchestrator = runtime.orchestrator.clone().ok_or_else(|| {
                CoreError::External("worker orchestrator missing in ServerMode::All".into())
            })?;
            let router = runtime
                .router
                .ok_or_else(|| CoreError::External("router missing in ServerMode::All".into()))?;
            let bound = bind_http_listeners(&runtime.config, router, runtime.admin_router).await?;
            let bus_listener = runtime
                .state
                .as_ref()
                .map(|s| spawn_api_control_bus_listener(s, shutdown.clone()));
            let watchdog = if should_spawn_api_watchdog(ServerMode::All) {
                runtime
                    .state
                    .as_ref()
                    .map(|s| spawn_api_stale_job_watchdog(s, shutdown.clone()))
            } else {
                None
            };
            let maint_task = runtime.maintenance.map(|m| {
                let tok = shutdown.clone();
                tokio::spawn(async move { m.run_loop(tok).await })
            });
            let worker_id = format!("worker-{}", new_id());
            let worker_shutdown = shutdown.clone();
            let worker_handle = tokio::spawn(async move {
                orchestrator
                    .run_worker_loop(worker_id, worker_shutdown)
                    .await;
            });

            let api_res =
                serve_bound_listeners(bound, shutdown.clone(), shutting_down, grace_secs).await;
            shutdown.cancel();
            let _ = worker_handle.await;
            if let Some(h) = bus_listener {
                let _ = h.await;
            }
            if let Some(h) = watchdog {
                let _ = h.await;
            }
            if let Some(h) = maint_task {
                let _ = h.await;
            }
            api_res
        }
    };
    runtime.control_bus_shutdown.cancel();
    res
}

/// Runs the dedicated Control Plane runtime (`stream-control-plane` binary) until `shutdown` is cancelled.
pub async fn run_control_plane_runtime(
    runtime: ControlPlaneRuntime,
    shutdown: CancellationToken,
) -> CoreResult<()> {
    let grace_secs = runtime.config.server.shutdown_grace_secs;
    let shutting_down = Arc::clone(&runtime.shutting_down);
    info!(
        host = %runtime.config.server.host,
        port = runtime.config.server.port,
        "starting stream-control-plane"
    );
    let bound = bind_http_listeners(&runtime.config, runtime.router, runtime.admin_router).await?;
    let bus_listener = spawn_api_control_bus_listener(&runtime.state, shutdown.clone());
    let watchdog = spawn_api_stale_job_watchdog(&runtime.state, shutdown.clone());
    let maint = runtime.maintenance;
    let maint_tok = shutdown.clone();
    let maint_task = tokio::spawn(async move { maint.run_loop(maint_tok).await });
    let serve_res = serve_bound_listeners(bound, shutdown, shutting_down, grace_secs).await;
    let _ = bus_listener.await;
    let _ = watchdog.await;
    let _ = maint_task.await;
    runtime.control_bus_shutdown.cancel();
    serve_res
}

/// Runs the dedicated Playback Plane runtime (`stream-playback` binary) until `shutdown` is cancelled.
pub async fn run_playback_runtime(
    runtime: PlaybackRuntime,
    shutdown: CancellationToken,
) -> CoreResult<()> {
    let grace_secs = runtime.config.server.shutdown_grace_secs;
    let shutting_down = Arc::clone(&runtime.shutting_down);
    let public_addr = format!(
        "{}:{}",
        runtime.config.server.host, runtime.config.server.port
    );
    let listener = bind_addr(&public_addr).await?;
    let public_local: SocketAddr = listener
        .local_addr()
        .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], runtime.config.server.port)));
    info!(address = %public_local, "Playback HTTP server listening");

    let bus_listener = spawn_playback_control_bus_listener(&runtime.state, shutdown.clone());
    let serve_res = serve_http(
        listener,
        runtime.router,
        shutdown,
        shutting_down,
        grace_secs,
    )
    .await;
    let _ = bus_listener.await;
    runtime.control_bus_shutdown.cancel();
    serve_res
}

/// Runs the dedicated Worker Plane runtime (`stream-worker` binary).
pub async fn run_worker_runtime(
    runtime: WorkerRuntime,
    job_id: Option<String>,
    claim_next: bool,
    shutdown: CancellationToken,
) -> CoreResult<()> {
    info!(
        mode = runtime.config.server.mode.as_str(),
        remote_http = runtime.remote_runner.is_some(),
        ffmpeg_available = runtime.capabilities.ffmpeg_available,
        ffprobe_available = runtime.capabilities.ffprobe_available,
        shaka_available = runtime.capabilities.shaka_available,
        encoder = runtime.capabilities.encoder.as_str(),
        "starting stream-worker"
    );
    let res = if let Some(runner) = runtime.remote_runner {
        run_remote_worker_mode(
            &runtime.config,
            runner,
            runtime.metrics,
            runtime.shutting_down,
            job_id,
            claim_next,
            shutdown,
        )
        .await
    } else {
        let orchestrator = runtime.orchestrator.ok_or_else(|| {
            CoreError::External("worker runtime missing both orchestrator and remote_runner".into())
        })?;
        run_worker_mode(
            &runtime.config,
            orchestrator,
            runtime.maintenance,
            runtime.metrics,
            runtime.shutting_down,
            job_id,
            claim_next,
            shutdown,
        )
        .await
    };
    runtime.control_bus_shutdown.cancel();
    res
}

async fn run_remote_worker_mode(
    cfg: &AppConfig,
    runner: MediaPipelineRunner,
    metrics: Arc<dyn MetricsRecorder>,
    shutting_down: Arc<AtomicBool>,
    job_id: Option<String>,
    claim_next: bool,
    shutdown: CancellationToken,
) -> CoreResult<()> {
    let grace_secs = cfg.server.shutdown_grace_secs;
    match cfg.server.mode {
        ServerMode::Worker => {
            let metrics_task = if cfg.observability.metrics_enabled {
                if let Some(addr) = cfg
                    .observability
                    .worker_metrics_listen_addr
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let listener = bind_addr(addr).await?;
                    let local_addr = listener
                        .local_addr()
                        .map(|a| a.to_string())
                        .unwrap_or_else(|_| addr.to_string());
                    info!(address = %local_addr, "Worker metrics HTTP server listening");
                    let metrics_router = stream_api::build_worker_metrics_router(
                        Arc::clone(&metrics),
                        cfg.observability.metrics_enabled,
                        cfg.observability.metrics_auth_token.clone(),
                    );
                    let metrics_shutdown = shutdown.clone();
                    let metrics_shutting_down = Arc::clone(&shutting_down);
                    Some(tokio::spawn(async move {
                        serve_http(
                            listener,
                            metrics_router,
                            metrics_shutdown,
                            metrics_shutting_down,
                            grace_secs,
                        )
                        .await
                    }))
                } else {
                    None
                }
            } else {
                None
            };
            runner.run_worker_loop(shutdown, grace_secs).await;
            if let Some(handle) = metrics_task {
                match handle.await {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => return Err(err),
                    Err(err) => {
                        return Err(CoreError::External(format!(
                            "worker metrics listener task failed: {err}"
                        )))
                    }
                }
            }
            Ok(())
        }
        ServerMode::WorkerOnce => {
            let target = resolve_worker_once_target(job_id.as_deref(), claim_next)?;
            match target {
                WorkerOnceTarget::JobId(target_job) => {
                    let _ = runner.execute_by_id(&target_job, shutdown).await?;
                }
                WorkerOnceTarget::ClaimNext => {
                    let _ = runner.execute_next(shutdown).await?;
                }
            }
            Ok(())
        }
        ServerMode::WorkerHttp => {
            serve_remote_worker_http_listener(cfg, runner, metrics, shutdown).await
        }
        other => Err(CoreError::Validation(format!(
            "unexpected worker mode '{}'",
            other.as_str()
        ))),
    }
}

async fn serve_remote_worker_http_listener(
    cfg: &AppConfig,
    runner: MediaPipelineRunner,
    metrics: Arc<dyn MetricsRecorder>,
    shutdown: CancellationToken,
) -> CoreResult<()> {
    let addr = format!("{}:{}", cfg.server.host, cfg.server.port);
    let listener = bind_addr(&addr).await?;
    let local_addr = listener
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| addr.clone());
    info!(address = %local_addr, "Remote HTTP Worker serverless listener active");

    struct RemoteRunnerHttpHandler {
        runner: MediaPipelineRunner,
        shutdown: CancellationToken,
    }

    #[async_trait::async_trait]
    impl stream_api::WorkerHttpHandler for RemoteRunnerHttpHandler {
        async fn execute_job_id(&self, job_id: &str) -> CoreResult<String> {
            let executed = self
                .runner
                .execute_by_id(job_id, self.shutdown.clone())
                .await?;
            Ok(format!("executed={executed}"))
        }
    }

    let signing_secret = resolve_worker_http_signing_secret(cfg)?;
    let router = stream_api::build_worker_http_router_with_metrics(
        Arc::new(RemoteRunnerHttpHandler {
            runner,
            shutdown: shutdown.clone(),
        }),
        Some(signing_secret),
        Some(metrics),
        cfg.observability.metrics_enabled,
        cfg.observability.metrics_auth_token.clone(),
    );

    serve_http(
        listener,
        router,
        shutdown,
        Arc::new(AtomicBool::new(false)),
        cfg.server.shutdown_grace_secs,
    )
    .await
}

fn resolve_worker_http_signing_secret(_cfg: &AppConfig) -> CoreResult<String> {
    for env_key in [
        "STREAM_DISPATCH_WEBHOOK_SECRET",
        "STREAM_WORKER_CONTROL_TOKEN",
    ] {
        if let Ok(v) = std::env::var(env_key) {
            let trimmed = v.trim();
            if trimmed.len() >= stream_core::MIN_HMAC_SECRET_BYTES {
                return Ok(trimmed.to_string());
            }
        }
    }
    Err(CoreError::Validation(
        "--mode worker-http requires a >=32-byte signing secret via STREAM_DISPATCH_WEBHOOK_SECRET or STREAM_WORKER_CONTROL_TOKEN"
            .into(),
    ))
}

#[allow(clippy::too_many_arguments)]
async fn run_worker_mode(
    cfg: &AppConfig,
    orchestrator: PipelineOrchestrator,
    maintenance: Option<MaintenanceCoordinator>,
    metrics: Arc<dyn MetricsRecorder>,
    shutting_down: Arc<AtomicBool>,
    job_id: Option<String>,
    claim_next: bool,
    shutdown: CancellationToken,
) -> CoreResult<()> {
    let grace_secs = cfg.server.shutdown_grace_secs;
    match cfg.server.mode {
        ServerMode::Worker => {
            let metrics_task = if cfg.observability.metrics_enabled {
                if let Some(addr) = cfg
                    .observability
                    .worker_metrics_listen_addr
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let listener = bind_addr(addr).await?;
                    let local_addr = listener
                        .local_addr()
                        .map(|a| a.to_string())
                        .unwrap_or_else(|_| addr.to_string());
                    info!(address = %local_addr, "Worker metrics HTTP server listening");
                    let metrics_router = stream_api::build_worker_metrics_router(
                        Arc::clone(&metrics),
                        cfg.observability.metrics_enabled,
                        cfg.observability.metrics_auth_token.clone(),
                    );
                    let metrics_shutdown = shutdown.clone();
                    let metrics_shutting_down = Arc::clone(&shutting_down);
                    Some(tokio::spawn(async move {
                        serve_http(
                            listener,
                            metrics_router,
                            metrics_shutdown,
                            metrics_shutting_down,
                            grace_secs,
                        )
                        .await
                    }))
                } else {
                    None
                }
            } else {
                None
            };
            let maint_task = maintenance.map(|m| {
                let tok = shutdown.clone();
                tokio::spawn(async move { m.run_loop(tok).await })
            });
            let worker_id = format!("worker-{}", new_id());
            orchestrator.run_worker_loop(worker_id, shutdown).await;
            if let Some(h) = maint_task {
                let _ = h.await;
            }
            if let Some(handle) = metrics_task {
                match handle.await {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => return Err(err),
                    Err(err) => {
                        return Err(CoreError::External(format!(
                            "worker metrics listener task failed: {err}"
                        )))
                    }
                }
            }
            Ok(())
        }
        ServerMode::WorkerOnce => {
            let target = resolve_worker_once_target(job_id.as_deref(), claim_next)?;
            let worker_id = format!("worker-once-{}", new_id());
            match target {
                WorkerOnceTarget::JobId(target_job) => {
                    let _ = orchestrator
                        .execute_single_job_with_shutdown(&worker_id, &target_job, shutdown)
                        .await?;
                }
                WorkerOnceTarget::ClaimNext => {
                    let _ = orchestrator
                        .execute_next_job_with_shutdown(&worker_id, shutdown)
                        .await?;
                }
            }
            Ok(())
        }
        ServerMode::WorkerHttp => {
            serve_worker_http_listener(cfg, orchestrator, metrics, shutdown).await
        }
        other => Err(CoreError::Validation(format!(
            "unexpected worker mode '{}'",
            other.as_str()
        ))),
    }
}

struct BoundHttpListeners {
    public_listener: TcpListener,
    public_router: Router,
    admin_listener: Option<(TcpListener, Router)>,
}

const WATCHDOG_LEADER_LOCK_ID: i64 = 0x5653_5744;

fn should_spawn_api_watchdog(mode: ServerMode) -> bool {
    matches!(mode, ServerMode::Api | ServerMode::All)
}

fn spawn_api_stale_job_watchdog(
    state: &AppState,
    shutdown: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let state = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(30),
            Duration::from_secs(30),
        );
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_dispatched: HashMap<String, DateTime<Utc>> = HashMap::new();
        let mut tick_count: u64 = 0;

        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                _ = interval.tick() => {
                    let guard = match state
                        .metadata
                        .try_acquire_maintenance_leader(WATCHDOG_LEADER_LOCK_ID)
                        .await
                    {
                        Ok(Some(g)) => g,
                        Ok(None) | Err(_) => continue,
                    };
                    tick_count = tick_count.wrapping_add(1);
                    if tick_count.is_multiple_of(10) {
                        let _ = state
                            .metadata
                            .reconcile_tenant_usage_counters(Utc::now())
                            .await;
                    }
                    let dispatch_policy = state.runtime_policy.get().await.dispatch;
                    let exec_kind = dispatch_policy.worker_executor.trim().to_ascii_lowercase();
                    if exec_kind.is_empty() || exec_kind == "embedded" || exec_kind == "none" {
                        guard.release().await;
                        continue;
                    }
                    let Ok(queued) = state.metadata.list_admin_jobs(Some("queued"), 500).await else {
                        guard.release().await;
                        continue;
                    };
                    let active_running = state
                        .metadata
                        .list_admin_jobs(Some("running"), 500)
                        .await
                        .map(|v| v.len())
                        .unwrap_or(0);
                    let mut remaining_capacity = dispatch_policy
                        .max_concurrent_jobs
                        .saturating_sub(active_running);
                    if remaining_capacity == 0 {
                        guard.release().await;
                        continue;
                    }
                    let now = Utc::now();
                    if last_dispatched.len() > 500 {
                        last_dispatched.retain(|_, ts| (now - *ts).num_seconds() < 300);
                    }
                    for job in queued {
                        if remaining_capacity == 0 {
                            break;
                        }
                        if job.claimed_by.is_some() || (now - job.updated_at).num_seconds() < 30 {
                            continue;
                        }
                        if last_dispatched
                            .get(&job.job_id)
                            .is_some_and(|ts| (now - *ts).num_seconds() < 30)
                        {
                            continue;
                        }
                        let (storage_location, tenant_id) = match state.metadata.get_video(&job.video_id).await {
                            Ok(v) => (v.storage_location, v.tenant_id),
                            Err(_) => continue,
                        };
                        remaining_capacity -= 1;
                        last_dispatched.insert(job.job_id.clone(), now);
                        state.dispatch_bridge.notify_job_enqueued(
                            dispatch_policy.clone(),
                            ComputeDispatchRequest {
                                job_id: job.job_id,
                                video_id: job.video_id,
                                storage_location,
                                tenant_id,
                                attempt: Some(job.attempt.max(1)),
                                dispatch_generation: Some(job.dispatch_generation.max(1)),
                            },
                        );
                    }
                    guard.release().await;
                }
            }
        }
    })
}

async fn bind_addr(addr: &str) -> CoreResult<TcpListener> {
    TcpListener::bind(addr).await.map_err(|err| {
        CoreError::External(format!("failed to bind HTTP listener on '{addr}': {err}"))
    })
}

async fn bind_http_listeners(
    cfg: &AppConfig,
    public_router: Router,
    admin_router: Option<Router>,
) -> CoreResult<BoundHttpListeners> {
    let public_addr = format!("{}:{}", cfg.server.host, cfg.server.port);
    let public_listener = bind_addr(&public_addr).await?;
    let public_local: SocketAddr = public_listener
        .local_addr()
        .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], cfg.server.port)));
    info!(address = %public_local, "HTTP server listening");

    let admin_listener = match (
        cfg.security
            .admin_listen_addr
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
        admin_router,
    ) {
        (Some(addr), Some(router)) => {
            let listener = bind_addr(addr).await?;
            let admin_local = listener
                .local_addr()
                .map(|a| a.to_string())
                .unwrap_or_else(|_| addr.to_string());
            info!(address = %admin_local, "Admin control-plane listener active");
            Some((listener, router))
        }
        (Some(_), None) => {
            return Err(CoreError::External(
                "admin_router missing while security.admin_listen_addr is configured".into(),
            ));
        }
        (None, _) => None,
    };

    Ok(BoundHttpListeners {
        public_listener,
        public_router,
        admin_listener,
    })
}

async fn serve_bound_listeners(
    bound: BoundHttpListeners,
    shutdown: CancellationToken,
    shutting_down: Arc<AtomicBool>,
    grace_secs: u64,
) -> CoreResult<()> {
    let public_fut = serve_http(
        bound.public_listener,
        bound.public_router,
        shutdown.clone(),
        Arc::clone(&shutting_down),
        grace_secs,
    );
    let Some((admin_listener, admin_router)) = bound.admin_listener else {
        return public_fut.await;
    };

    let admin_fut = serve_http(
        admin_listener,
        admin_router,
        shutdown.clone(),
        shutting_down,
        grace_secs,
    );

    let mut public_task = tokio::spawn(public_fut);
    let mut admin_task = tokio::spawn(admin_fut);

    let (first_res, second_handle) = tokio::select! {
        res = &mut public_task => (res, admin_task),
        res = &mut admin_task => (res, public_task),
    };
    shutdown.cancel();
    let second_res = second_handle.await;

    let first = first_res
        .map_err(|err| CoreError::External(format!("HTTP server task panicked: {err}")))?;
    let second = second_res
        .map_err(|err| CoreError::External(format!("HTTP server task panicked: {err}")))?;
    first?;
    second?;
    Ok(())
}

async fn serve_worker_http_listener(
    cfg: &AppConfig,
    orchestrator: PipelineOrchestrator,
    metrics: Arc<dyn MetricsRecorder>,
    shutdown: CancellationToken,
) -> CoreResult<()> {
    let addr = format!("{}:{}", cfg.server.host, cfg.server.port);
    let listener = bind_addr(&addr).await?;
    let local_addr = listener
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| addr.clone());
    info!(address = %local_addr, "Worker HTTP serverless listener active");

    struct OrchestratorHttpHandler {
        orchestrator: Arc<PipelineOrchestrator>,
        shutdown: CancellationToken,
    }

    #[async_trait::async_trait]
    impl stream_api::WorkerHttpHandler for OrchestratorHttpHandler {
        async fn execute_job_id(&self, job_id: &str) -> CoreResult<String> {
            let worker_id = format!("worker-http-{}", new_id());
            let outcome = self
                .orchestrator
                .execute_single_job_with_shutdown(&worker_id, job_id, self.shutdown.clone())
                .await?;
            Ok(format!("{outcome:?}"))
        }
    }

    let signing_secret = resolve_worker_http_signing_secret(cfg)?;
    let router = stream_api::build_worker_http_router_with_metrics(
        Arc::new(OrchestratorHttpHandler {
            orchestrator: Arc::new(orchestrator),
            shutdown: shutdown.clone(),
        }),
        Some(signing_secret),
        Some(metrics),
        cfg.observability.metrics_enabled,
        cfg.observability.metrics_auth_token.clone(),
    );

    serve_http(
        listener,
        router,
        shutdown,
        Arc::new(AtomicBool::new(false)),
        cfg.server.shutdown_grace_secs,
    )
    .await
}

async fn serve_http(
    listener: TcpListener,
    router: Router,
    shutdown: CancellationToken,
    shutting_down: Arc<AtomicBool>,
    grace_secs: u64,
) -> CoreResult<()> {
    let drain_flag = Arc::clone(&shutting_down);
    let shutdown_signal = shutdown.clone();
    let server = axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        shutdown_signal.cancelled().await;
        drain_flag.store(true, Ordering::SeqCst);
    });

    let mut server_fut = std::pin::pin!(server.into_future());
    tokio::select! {
        res = &mut server_fut => {
            res.map_err(|err| CoreError::External(format!("HTTP server exited with error: {err}")))
        }
        _ = shutdown.cancelled() => {
            shutting_down.store(true, Ordering::SeqCst);
            match tokio::time::timeout(Duration::from_secs(grace_secs.max(1)), server_fut).await {
                Ok(res) => res.map_err(|err| CoreError::External(format!("HTTP server exited with error: {err}"))),
                Err(_) => {
                    tracing::warn!(grace_secs, "HTTP graceful shutdown timed out; terminating remaining connections");
                    Ok(())
                }
            }
        }
    }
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
        if mode != ServerMode::All {
            cfg.security.allow_plaintext_dev_secrets = true;
        }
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
            key: "sk-server-test-1234".into(),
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
                    .header("x-api-key", "sk-server-test-1234")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(authed.status(), StatusCode::OK);
    }

    async fn migrate_test_db(cfg: &AppConfig) {
        let _ = stream_metadata::SqliteMetadataStore::connect_and_migrate(&cfg.database.url)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn build_runtime_worker_mode_skips_api_state_and_router() {
        let dir = TempDir::new().unwrap();
        let cfg = test_config(&dir, ServerMode::Worker, "stream_worker.db");
        migrate_test_db(&cfg).await;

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

    #[tokio::test]
    async fn run_runtime_exposes_metrics_probes_and_flips_shutting_down_on_cancel() {
        let dir = TempDir::new().unwrap();
        let mut cfg = test_config(&dir, ServerMode::Api, "stream_stage14_probes.db");
        cfg.server.host = "127.0.0.1".to_string();

        let diagnostics_logs = Arc::new(RingDiagnosticsLogStore::default());
        let diagnostics_trait: Arc<dyn DiagnosticsLogStore> = diagnostics_logs.clone();
        let mut runtime = build_runtime_with_logs(cfg, None, Arc::clone(&diagnostics_trait))
            .await
            .unwrap();
        runtime.config.server.port = 0;
        let draining_flag = Arc::clone(&runtime.shutting_down);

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
        .expect("timed out waiting for listening address");

        let client = reqwest::Client::new();
        let live = client
            .get(format!("http://{bound_addr}/healthz/live"))
            .send()
            .await
            .unwrap();
        assert_eq!(live.status(), reqwest::StatusCode::OK);

        let ready = client
            .get(format!("http://{bound_addr}/healthz/ready"))
            .send()
            .await
            .unwrap();
        assert_eq!(ready.status(), reqwest::StatusCode::OK);

        let metrics = client
            .get(format!("http://{bound_addr}/metrics"))
            .send()
            .await
            .unwrap();
        assert_eq!(metrics.status(), reqwest::StatusCode::OK);
        let body = metrics.text().await.unwrap();
        assert!(body.contains("http_requests_total"));

        assert!(!draining_flag.load(Ordering::Acquire));
        shutdown.cancel();
        let exit = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("graceful drain timed out")
            .expect("server task should not panic");
        assert!(exit.is_ok());
        assert!(draining_flag.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn init_tracing_with_otlp_endpoint_initializes_and_shuts_down_without_blocking() {
        let obs = stream_core::ObservabilityConfig {
            otlp_endpoint: Some("http://127.0.0.1:4318/v1/traces".into()),
            service_name: "test-video-service".into(),
            ..Default::default()
        };
        let logs: Arc<dyn DiagnosticsLogStore> = Arc::new(RingDiagnosticsLogStore::default());
        let guard = init_tracing(logs, &obs);
        assert!(guard.is_otlp_enabled());
        drop(guard);
    }

    #[tokio::test]
    async fn worker_once_requires_job_id_and_exits_idempotently_when_job_missing() {
        let dir = TempDir::new().unwrap();
        let cfg = test_config(&dir, ServerMode::WorkerOnce, "stream_worker_once.db");
        migrate_test_db(&cfg).await;
        let runtime = build_runtime(cfg, None).await.unwrap();
        assert!(runtime.router.is_none());
        assert!(runtime.orchestrator.is_some());

        // Calling without --job-id must fail validation
        let runtime_missing_id = build_runtime(
            test_config(&dir, ServerMode::WorkerOnce, "stream_worker_once.db"),
            None,
        )
        .await
        .unwrap();
        let err = run_runtime_with_job(runtime_missing_id, None, CancellationToken::new())
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));

        // Calling with a nonexistent/already-claimed job_id exits cleanly (Ok) idempotently
        run_runtime_with_job(
            runtime,
            Some("job_already_done".into()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn worker_once_claim_next_processes_one_job_and_exits_cleanly() {
        use chrono::Utc;
        use stream_core::{UploadSession, VideoAsset, VideoStatus};
        use stream_metadata::SqliteMetadataStore;
        use stream_queue::SqliteJobQueue;

        let dir = TempDir::new().unwrap();
        let cfg = test_config(&dir, ServerMode::WorkerOnce, "stream_claim_next_one.db");
        let metadata = SqliteMetadataStore::connect_and_migrate(&cfg.database.url)
            .await
            .unwrap();
        let queue = SqliteJobQueue::new(metadata.pool().clone());

        let now = Utc::now();
        for vid in ["vid_cn_1", "vid_cn_2"] {
            let mut video =
                VideoAsset::new_vod(vid, Some(vid.into()), Some("src.mp4".into()), None);
            video.status = VideoStatus::Ready;
            let upload = UploadSession {
                id: format!("upl_{vid}"),
                video_id: vid.into(),
                target_key: format!("videos/{vid}/raw/src.mp4"),
                storage_upload_id: None,
                total_bytes: 10,
                received_bytes: 10,
                completed: true,
                created_at: now,
                updated_at: now,
            };
            metadata.create_video(&video, &upload).await.unwrap();
            queue.enqueue(vid, 3).await.unwrap();
        }

        let runtime = build_runtime(cfg, None).await.unwrap();
        run_runtime_with_options(runtime, None, true, CancellationToken::new())
            .await
            .unwrap();

        // Exactly one job should have been processed; the second must remain claimable.
        let remaining = queue.claim_next("verifier-worker", 30).await.unwrap();
        assert!(
            remaining.is_some(),
            "expected second queued job to remain pending after --claim-next processed one job"
        );
        assert!(
            queue
                .claim_next("verifier-worker", 30)
                .await
                .unwrap()
                .is_none(),
            "expected no third job in queue"
        );
    }

    #[tokio::test]
    async fn worker_once_claim_next_exits_ok_when_queue_empty() {
        let dir = TempDir::new().unwrap();
        let cfg = test_config(&dir, ServerMode::WorkerOnce, "stream_claim_next_empty.db");
        migrate_test_db(&cfg).await;
        let runtime = build_runtime(cfg.clone(), None).await.unwrap();

        run_runtime_with_options(runtime, None, true, CancellationToken::new())
            .await
            .unwrap();

        // Combining --job-id and --claim-next must be rejected as ambiguous Validation error.
        let runtime_both = build_runtime(cfg, None).await.unwrap();
        let err = run_runtime_with_options(
            runtime_both,
            Some("job_123".into()),
            true,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));
    }

    #[tokio::test]
    async fn aes128_mode_rejects_ambiguous_bootstrap_fallback_on_non_loopback() {
        let dir = TempDir::new().unwrap();
        let mut cfg = test_config(&dir, ServerMode::All, "stream_aes128_guard.db");
        cfg.server.host = "0.0.0.0".to_string();
        cfg.auth.mode = AuthMode::Disabled;
        cfg.security.protect_admin_routes = true;
        cfg.security.allow_unauthenticated_admin = false;
        cfg.security.admin_bootstrap_token = None;
        cfg.auth.jwt_hs256_secret = None;
        cfg.transcoder.encryption_mode = "aes-128".to_string();

        // Ephemeral bootstrap token generated on non-loopback bind must NOT satisfy AES-128 key guard.
        let err = match build_runtime(cfg.clone(), None).await {
            Ok(_) => panic!("expected build_runtime to fail fast without shared AES-128 secret"),
            Err(err) => err,
        };
        assert!(
            matches!(err, CoreError::Validation(_)),
            "expected CoreError::Validation, got {err:?}"
        );

        // Even an explicit admin_bootstrap_token must never be used for AES-128 key derivation.
        cfg.security.admin_bootstrap_token =
            Some("explicit-bootstrap-token-32-bytes-long!".to_string());
        assert!(stream_worker::resolve_aes128_derivation_secret(&cfg, Some("")).is_none());
        let err2 = match build_runtime(cfg.clone(), None).await {
            Ok(_) => {
                panic!("expected build_runtime to reject explicit admin_bootstrap_token fallback")
            }
            Err(err) => err,
        };
        assert!(matches!(err2, CoreError::Validation(_)));

        // jwt_hs256_secret must NOT satisfy AES-128 media key derivation (isolated key domain).
        cfg.auth.jwt_hs256_secret = Some("shared-cluster-aes128-secret-32-bytes!".to_string());
        let jwt_err = match build_runtime(cfg.clone(), None).await {
            Ok(_) => panic!("expected build_runtime to reject jwt_hs256_secret for AES-128 key"),
            Err(err) => err,
        };
        assert!(matches!(jwt_err, CoreError::Validation(_)));

        // Providing explicit shared STREAM_MASTER_KEY succeeds.
        assert!(validate_aes128_secret(&cfg, None).is_err());
        assert!(stream_worker::resolve_aes128_derivation_secret(
            &cfg,
            Some("shared-cluster-aes128-secret-32-bytes!")
        )
        .is_some());

        // Persisted RuntimePolicy with encryption_mode = "aes128" must also fail fast without shared secret.
        let dir_rt = TempDir::new().unwrap();
        let mut rt_cfg = test_config(&dir_rt, ServerMode::WorkerOnce, "stream_aes128_rt.db");
        rt_cfg.transcoder.encryption_mode = "none".to_string();
        rt_cfg.security.admin_bootstrap_token =
            Some("explicit-bootstrap-token-32-bytes-long!".to_string());
        let rt_meta =
            stream_metadata::SqliteMetadataStore::connect_and_migrate(&rt_cfg.database.url)
                .await
                .unwrap();
        rt_meta
            .upsert_runtime_policy(&RuntimePolicySnapshot {
                media: stream_core::MediaDefaultsSpec {
                    encryption_mode: "aes128".to_string(),
                    ..Default::default()
                },
                ..Default::default()
            })
            .await
            .unwrap();
        drop(rt_meta);
        let rt_err = match build_runtime(rt_cfg, None).await {
            Ok(_) => {
                panic!("expected persisted RuntimePolicy aes128 to reject missing shared secret")
            }
            Err(err) => err,
        };
        assert!(matches!(rt_err, CoreError::Validation(_)));
    }

    #[tokio::test]
    async fn dual_listener_isolates_admin_routes_from_public_port() {
        let dir = TempDir::new().unwrap();
        let web_dir = dir.path().join("web");
        std::fs::create_dir_all(web_dir.join("admin")).unwrap();
        std::fs::write(web_dir.join("index.html"), "<html>public</html>").unwrap();
        std::fs::write(
            web_dir.join("admin").join("index.html"),
            "<html>admin</html>",
        )
        .unwrap();

        let mut cfg = test_config(&dir, ServerMode::Api, "stream_dual_listener.db");
        cfg.server.host = "127.0.0.1".to_string();
        cfg.security.admin_listen_addr = Some("127.0.0.1:0".to_string());
        cfg.security.public_expose_admin = false;
        cfg.security.protect_admin_routes = true;
        cfg.security.allow_unauthenticated_admin = false;
        cfg.security.admin_bootstrap_token = Some("dual-listener-bootstrap-secret-123".into());

        let diagnostics_logs = Arc::new(RingDiagnosticsLogStore::default());
        let diagnostics_trait: Arc<dyn DiagnosticsLogStore> = diagnostics_logs.clone();
        let mut runtime =
            build_runtime_with_logs(cfg, Some(web_dir), Arc::clone(&diagnostics_trait))
                .await
                .unwrap();
        assert!(runtime.admin_router.is_some());
        runtime.config.server.port = 0;

        let subscriber =
            tracing_subscriber::registry().with(RingLogLayer::new(Arc::clone(&diagnostics_trait)));
        let shutdown = CancellationToken::new();
        let server_task =
            tokio::spawn(run_runtime(runtime, shutdown.clone()).with_subscriber(subscriber));

        let extract_addr = |marker: &str| {
            diagnostics_logs.recent(30).into_iter().find_map(|entry| {
                let start = entry.message.find(marker)? + marker.len();
                let rest = &entry.message[start..];
                let end = rest.find(']')?;
                rest[..end].parse::<SocketAddr>().ok()
            })
        };

        let (public_addr, admin_addr) = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let (Some(pub_addr), Some(adm_addr)) = (
                    extract_addr("HTTP server listening [address="),
                    extract_addr("Admin control-plane listener active [address="),
                ) {
                    return (pub_addr, adm_addr);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("timed out waiting for dual listener addresses");

        let client = reqwest::Client::new();

        // Public port: serves /healthz and /v1/videos, rejects admin routes and /admin UI with 404.
        assert_eq!(
            client
                .get(format!("http://{public_addr}/healthz"))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::OK
        );
        assert_eq!(
            client
                .get(format!("http://{public_addr}/v1/videos"))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::OK
        );
        for blocked_public_path in [
            "/v1/admin/overview",
            "/v1/storage/profiles",
            "/v1/audit/events",
            "/v1/diagnostics/logs",
            "/admin",
            "/admin/",
            "/admin/index.html",
        ] {
            let resp = client
                .get(format!("http://{public_addr}{blocked_public_path}"))
                .header("x-admin-token", "dual-listener-bootstrap-secret-123")
                .send()
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                reqwest::StatusCode::NOT_FOUND,
                "expected public port to return 404 for {blocked_public_path}"
            );
        }

        // Admin port: enforces bootstrap token on /v1/admin/overview and hides public media routes.
        assert_eq!(
            client
                .get(format!("http://{admin_addr}/healthz"))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::OK
        );
        assert_eq!(
            client
                .get(format!("http://{admin_addr}/v1/admin/overview"))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            client
                .get(format!("http://{admin_addr}/v1/admin/overview"))
                .header("x-admin-token", "dual-listener-bootstrap-secret-123")
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::OK
        );
        assert_eq!(
            client
                .get(format!("http://{admin_addr}/v1/storage/profiles"))
                .header("x-admin-token", "dual-listener-bootstrap-secret-123")
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::OK
        );
        assert_eq!(
            client
                .get(format!("http://{admin_addr}/admin/index.html"))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::OK
        );
        for hidden_media_path in ["/v1/videos", "/streams/vid-1/master.m3u8"] {
            assert_eq!(
                client
                    .get(format!("http://{admin_addr}{hidden_media_path}"))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                reqwest::StatusCode::NOT_FOUND,
                "expected admin port to return 404 for {hidden_media_path}"
            );
        }

        shutdown.cancel();
        let exit = tokio::time::timeout(Duration::from_secs(5), server_task)
            .await
            .expect("dual-listener shutdown timed out")
            .expect("server task should not panic");
        assert!(exit.is_ok(), "run_runtime returned error: {exit:?}");
    }

    #[tokio::test]
    async fn non_loopback_admin_listen_addr_generates_ephemeral_bootstrap_token_and_fails_early_on_bind_conflict(
    ) {
        let dir = TempDir::new().unwrap();
        let mut cfg = test_config(&dir, ServerMode::Api, "stream_admin_nonloopback.db");
        cfg.server.host = "127.0.0.1".to_string();
        cfg.security.admin_listen_addr = Some("0.0.0.0:9099".to_string());
        cfg.security.admin_bootstrap_token = None;
        cfg.auth.mode = AuthMode::Disabled;
        cfg.security.protect_admin_routes = true;
        cfg.security.allow_unauthenticated_admin = false;

        let runtime = build_runtime(cfg, None).await.unwrap();
        assert!(
            runtime
                .config
                .security
                .admin_bootstrap_token
                .as_deref()
                .is_some_and(|t| t.starts_with("stream_adm_")),
            "expected ephemeral bootstrap token when admin_listen_addr binds non-loopback"
        );

        // Occupy a port and verify run_runtime fails upfront when binding admin_listen_addr.
        let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let occupied_addr = occupied.local_addr().unwrap();

        let mut conflict_cfg = test_config(&dir, ServerMode::Api, "stream_admin_conflict.db");
        conflict_cfg.server.host = "127.0.0.1".to_string();
        conflict_cfg.security.admin_listen_addr = Some(occupied_addr.to_string());
        let mut conflict_runtime = build_runtime(conflict_cfg, None).await.unwrap();
        conflict_runtime.config.server.port = 0;

        let err = run_runtime(conflict_runtime, CancellationToken::new())
            .await
            .unwrap_err();
        assert!(
            matches!(err, CoreError::External(ref msg) if msg.contains("failed to bind HTTP listener")),
            "expected upfront bind error, got {err:?}"
        );
    }

    #[tokio::test]
    async fn worker_mode_exposes_metrics_listener_when_configured() {
        let dir = TempDir::new().unwrap();
        let mut cfg = test_config(&dir, ServerMode::Worker, "stream_worker_metrics.db");
        migrate_test_db(&cfg).await;
        cfg.observability.metrics_enabled = true;
        cfg.observability.worker_metrics_listen_addr = Some("127.0.0.1:0".to_string());
        cfg.observability.metrics_auth_token = Some("worker-scrape-token".to_string());

        let diagnostics_logs = Arc::new(RingDiagnosticsLogStore::default());
        let diagnostics_trait: Arc<dyn DiagnosticsLogStore> = diagnostics_logs.clone();
        let runtime = build_runtime_with_logs(cfg, None, Arc::clone(&diagnostics_trait))
            .await
            .unwrap();
        runtime.metrics.record_worker_disk_deferral();

        let subscriber =
            tracing_subscriber::registry().with(RingLogLayer::new(Arc::clone(&diagnostics_trait)));
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(run_runtime(runtime, shutdown.clone()).with_subscriber(subscriber));

        let bound_addr: SocketAddr = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(addr) = diagnostics_logs.recent(30).into_iter().find_map(|entry| {
                    let marker = "Worker metrics HTTP server listening [address=";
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
        .expect("timed out waiting for worker metrics listener address");

        let client = reqwest::Client::new();
        let live = client
            .get(format!("http://{bound_addr}/healthz/live"))
            .send()
            .await
            .unwrap();
        assert_eq!(live.status(), reqwest::StatusCode::OK);

        let unauth = client
            .get(format!("http://{bound_addr}/metrics"))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

        let authed = client
            .get(format!("http://{bound_addr}/metrics"))
            .bearer_auth("worker-scrape-token")
            .send()
            .await
            .unwrap();
        assert_eq!(authed.status(), reqwest::StatusCode::OK);
        let body = authed.text().await.unwrap();
        assert!(body.contains("stream_worker_disk_deferrals_total 1"));
        assert!(body.contains("stream_worker_jobs_active 0"));

        shutdown.cancel();
        let exit = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("worker shutdown timed out")
            .expect("worker task panicked");
        assert!(exit.is_ok(), "worker returned error: {exit:?}");
    }

    #[tokio::test]
    async fn hardened_startup_rejects_persisted_disabled_auth_policy_state() {
        let dir = TempDir::new().unwrap();
        let mut cfg = test_config(&dir, ServerMode::Api, "stream_hardened_db_auth.db");
        cfg.server.host = "0.0.0.0".to_string();
        cfg.server.rate_limit_rps = 100;
        cfg.server.cors_allowed_origins = vec!["https://player.example.com".into()];
        cfg.security.hardened = true;
        cfg.security.public_expose_admin = false;
        cfg.security.allow_plaintext_dev_secrets = false;
        cfg.security.admin_bootstrap_token = Some("bootstrap-secret-at-least-32-bytes!".into());
        cfg.auth.mode = AuthMode::ApiKey;
        cfg.auth.api_keys = vec![stream_core::ApiKeyEntry {
            key: "sk-hardened-1234567890".into(),
            tenant_id: Some("t1".into()),
            roles: vec!["admin".into()],
        }];
        cfg.auth.playback_signing_secret = Some("0123456789abcdef0123456789abcdef".into());
        cfg.observability.metrics_auth_token = Some("metrics_secret_token_1234".into());
        cfg.validate().unwrap();

        // Seed persisted auth_policy_state with mode = "disabled".
        let meta = stream_metadata::SqliteMetadataStore::connect_and_migrate(&cfg.database.url)
            .await
            .unwrap();
        meta.upsert_auth_policy_state(&stream_core::AuthPolicyState {
            version: 1,
            mode: "disabled".to_string(),
            allow_public_streams: false,
            playback_token_ttl_secs: 300,
            jwt_issuer: None,
            jwt_audience: None,
            oidc_jwks_uri: None,
            oidc_tenant_claim: None,
            encrypted_secrets_json: None,
            updated_at: chrono::Utc::now(),
        })
        .await
        .unwrap();
        drop(meta);

        let cipher: Arc<dyn SecretCipher> = Arc::new(
            stream_storage::LocalAesGcmCipher::from_key_bytes("test-hardened-key", [7u8; 32]),
        );
        let r2_path = dir.path().join("r2-runtime.json");

        let err = match build_core_deps_with_cipher(&cfg, Arc::clone(&cipher), r2_path.clone())
            .await
        {
            Ok(_) => panic!("expected hardened startup to reject persisted disabled auth policy"),
            Err(err) => err,
        };
        assert!(
            matches!(err, CoreError::Validation(_)),
            "expected Validation error, got {err:?}"
        );

        // Opting in via allow_unauthenticated_ingest = true permits startup.
        cfg.security.allow_unauthenticated_ingest = true;
        cfg.security.allow_unauthenticated_admin = true;
        cfg.validate().unwrap();
        let deps = build_core_deps_with_cipher(&cfg, cipher, r2_path)
            .await
            .unwrap();
        assert!(!deps.auth.expect("auth policy initialized").is_enforced());
    }

    #[tokio::test]
    async fn split_plane_runtimes_enforce_migration_auth_and_route_isolation() {
        use stream_core::{AuthMode, ClusterEvent, UploadSession, VideoAsset, VideoStatus};

        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("split_planes.db");
        let storage_root = dir.path().join("storage");
        let mut base_cfg = AppConfig::default();
        base_cfg.server.host = "127.0.0.1".to_string();
        base_cfg.security.allow_plaintext_dev_secrets = true;
        base_cfg.storage.backend = StorageBackendKind::Local;
        base_cfg.storage.local_root = storage_root.to_string_lossy().into_owned();
        base_cfg.database.url = format!("sqlite://{}?mode=rwc", db_path.display());
        base_cfg.transcoder.raw_staging_dir = dir.path().join("tmp").to_string_lossy().into_owned();

        // 1. Playback & Worker MUST NOT run migrations on an unmigrated database.
        let mut no_retry_cfg = base_cfg.clone();
        no_retry_cfg.database.connect_retry_max_wait_secs = 0;
        let pb_unmigrated_err = match build_playback_runtime(no_retry_cfg.clone()).await {
            Ok(_) => panic!("playback runtime must fail on unmigrated database"),
            Err(err) => err,
        };
        assert!(
            matches!(pb_unmigrated_err, CoreError::Database(_)),
            "expected Database error on unmigrated DB, got {pb_unmigrated_err:?}"
        );
        let mut worker_cfg = no_retry_cfg;
        worker_cfg.server.mode = ServerMode::Worker;
        let wk_unmigrated_err = match build_worker_runtime(worker_cfg.clone()).await {
            Ok(_) => panic!("worker runtime must fail on unmigrated database"),
            Err(err) => err,
        };
        assert!(
            matches!(wk_unmigrated_err, CoreError::Database(_)),
            "expected Database error on unmigrated DB, got {wk_unmigrated_err:?}"
        );

        // 2. Control Plane migrates the database and exposes control APIs (no /streams/*).
        let cp_diagnostics: Arc<dyn DiagnosticsLogStore> =
            Arc::new(RingDiagnosticsLogStore::default());
        let cp_runtime = build_control_plane_runtime_with_logs(
            base_cfg.clone(),
            None,
            Arc::clone(&cp_diagnostics),
        )
        .await
        .unwrap();

        // Seed a ready video + HLS master playlist via control-plane state/storage.
        let mut vid = VideoAsset::new_vod(
            "vid_split_1",
            Some("Split Video".into()),
            Some("split.mp4".into()),
            None,
        );
        vid.status = VideoStatus::Ready;
        vid.storage_location = "local".to_string();
        let upload = UploadSession {
            id: "upl_split_1".into(),
            video_id: "vid_split_1".into(),
            target_key: stream_core::StorageKeys::raw_source("vid_split_1", "mp4").unwrap(),
            storage_upload_id: None,
            total_bytes: 10,
            received_bytes: 10,
            completed: true,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        cp_runtime
            .state
            .metadata
            .create_video(&vid, &upload)
            .await
            .unwrap();
        cp_runtime
            .state
            .storage
            .put_bytes(
                &stream_core::StorageKeys::cmaf_master_hls("vid_split_1").unwrap(),
                axum::body::Bytes::from_static(
                    b"#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000000\nv_720p/prog.m3u8\n",
                ),
            )
            .await
            .unwrap();

        // Control plane router serves /v1/videos and rejects /streams/* with 404.
        let cp_videos = cp_runtime
            .router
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
        assert_eq!(cp_videos.status(), StatusCode::OK);
        let cp_stream = cp_runtime
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/streams/vid_split_1/master.m3u8")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(cp_stream.status(), StatusCode::NOT_FOUND);
        drop(cp_runtime);

        // 3. Playback runtime boots against migrated DB and runs control-bus cache invalidation.
        let pb_diagnostics = Arc::new(RingDiagnosticsLogStore::default());
        let pb_diag_trait: Arc<dyn DiagnosticsLogStore> = pb_diagnostics.clone();
        let mut pb_runtime = build_playback_runtime(base_cfg.clone()).await.unwrap();
        pb_runtime.config.server.port = 0;
        let pb_state = pb_runtime.state.clone();
        let subscriber =
            tracing_subscriber::registry().with(RingLogLayer::new(Arc::clone(&pb_diag_trait)));
        let pb_shutdown = CancellationToken::new();
        let pb_task = tokio::spawn(
            run_playback_runtime(pb_runtime, pb_shutdown.clone()).with_subscriber(subscriber),
        );

        let pb_addr: SocketAddr = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(addr) = pb_diagnostics.recent(20).into_iter().find_map(|entry| {
                    let marker = "Playback HTTP server listening [address=";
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
        .expect("timed out waiting for playback listener");

        let client = reqwest::Client::new();
        let master = client
            .get(format!("http://{pb_addr}/streams/vid_split_1/master.m3u8"))
            .send()
            .await
            .unwrap();
        assert_eq!(master.status(), reqwest::StatusCode::OK);
        assert!(pb_state.ready_cache.get("vid_split_1").is_some());

        // Control bus VideoInvalidated clears playback ready_cache.
        pb_state
            .control_bus
            .publish(ClusterEvent::VideoInvalidated {
                video_id: "vid_split_1".into(),
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(pb_state.ready_cache.get("vid_split_1").is_none());

        // Playback server returns 404 for control-plane & admin routes.
        assert_eq!(
            client
                .post(format!("http://{pb_addr}/v1/videos"))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::NOT_FOUND
        );
        assert_eq!(
            client
                .get(format!("http://{pb_addr}/v1/admin/overview"))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::NOT_FOUND
        );
        pb_shutdown.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), pb_task)
            .await
            .unwrap()
            .unwrap();

        // 4. Worker runtime boots against migrated DB and skips HotReloadableAuthPolicy init
        //    (even under hardened mode with a disabled persisted auth_policy_state row).
        let meta =
            stream_metadata::SqliteMetadataStore::connect_and_migrate(&base_cfg.database.url)
                .await
                .unwrap();
        meta.upsert_auth_policy_state(&stream_core::AuthPolicyState {
            version: 1,
            mode: "disabled".to_string(),
            allow_public_streams: false,
            playback_token_ttl_secs: 300,
            jwt_issuer: None,
            jwt_audience: None,
            oidc_jwks_uri: None,
            oidc_tenant_claim: None,
            encrypted_secrets_json: None,
            updated_at: Utc::now(),
        })
        .await
        .unwrap();
        drop(meta);

        worker_cfg.database.connect_retry_max_wait_secs =
            base_cfg.database.connect_retry_max_wait_secs;
        let worker_rt = build_worker_runtime(worker_cfg.clone()).await.unwrap();
        assert_eq!(worker_rt.config.server.mode, ServerMode::Worker);

        let mut hardened_worker_cfg = worker_cfg;
        hardened_worker_cfg.server.host = "0.0.0.0".to_string();
        hardened_worker_cfg.server.rate_limit_rps = 100;
        hardened_worker_cfg.server.cors_allowed_origins = vec!["https://player.example.com".into()];
        hardened_worker_cfg.security.hardened = true;
        hardened_worker_cfg.security.public_expose_admin = false;
        hardened_worker_cfg.security.allow_plaintext_dev_secrets = false;
        hardened_worker_cfg.security.admin_bootstrap_token =
            Some("bootstrap-secret-at-least-32-bytes!".into());
        hardened_worker_cfg.auth.mode = AuthMode::ApiKey;
        hardened_worker_cfg.auth.api_keys = vec![stream_core::ApiKeyEntry {
            key: "sk-worker-test-key-1234567890".into(),
            tenant_id: Some("t1".into()),
            roles: vec!["admin".into()],
        }];
        hardened_worker_cfg.auth.playback_signing_secret =
            Some("0123456789abcdef0123456789abcdef".into());
        hardened_worker_cfg.observability.metrics_auth_token =
            Some("metrics_secret_token_1234".into());
        hardened_worker_cfg.validate().unwrap();
        let cipher: Arc<dyn SecretCipher> = Arc::new(
            stream_storage::LocalAesGcmCipher::from_key_bytes("test-worker-key", [9u8; 32]),
        );
        let worker_deps = build_core_deps_with_options(
            &hardened_worker_cfg,
            cipher,
            dir.path().join("r2-runtime.json"),
            ServerMode::Worker,
            false,
            false,
            true,
        )
        .await
        .unwrap();
        assert!(
            worker_deps.auth.is_none(),
            "stream-worker must skip HotReloadableAuthPolicy initialization"
        );
    }

    #[tokio::test]
    async fn remote_worker_runtime_requires_zero_database_and_zero_master_key() {
        let dir = TempDir::new().unwrap();
        let mut cfg = AppConfig::default();
        cfg.server.mode = ServerMode::Worker;
        // Point database.url at an unreachable/nonexistent DB; remote HTTP worker must NEVER connect to it.
        cfg.database.url = format!(
            "sqlite://{}?mode=ro",
            dir.path().join("does-not-exist.db").display()
        );
        cfg.database.connect_retry_max_wait_secs = 0;
        cfg.transcoder.raw_staging_dir = dir.path().join("staging").to_string_lossy().into_owned();
        cfg.transcoder.encryption_mode = "aes128".to_string();

        let rt = build_remote_worker_runtime(
            cfg,
            "https://control-plane.internal:8443".to_string(),
            Some("worker-control-token-only".to_string()),
        )
        .await
        .unwrap();
        assert!(rt.orchestrator.is_none());
        assert!(rt.remote_runner.is_some());
        assert!(rt.maintenance.is_none());
    }

    #[tokio::test]
    async fn worker_runtime_wires_dispatcher_and_remote_worker_once_reports_single_slot() {
        let dir = TempDir::new().unwrap();
        let mut cfg = test_config(&dir, ServerMode::Worker, "stream_worker_disp.db");
        migrate_test_db(&cfg).await;
        let worker_rt = build_worker_runtime(cfg.clone()).await.unwrap();
        assert!(
            worker_rt
                .maintenance
                .as_ref()
                .is_some_and(MaintenanceCoordinator::has_dispatcher),
            "ServerMode::Worker MaintenanceCoordinator must wire dispatch bridge"
        );

        cfg.server.mode = ServerMode::WorkerOnce;
        cfg.transcoder.max_concurrent_jobs = 4;
        let remote_once = build_remote_worker_runtime(
            cfg,
            "https://control-plane.internal:8443".to_string(),
            Some("worker-control-token-only".to_string()),
        )
        .await
        .unwrap();
        let remote_caps = remote_once.remote_runner.as_ref().unwrap().capabilities();
        assert_eq!(remote_caps.max_concurrent_jobs, 1);
        assert_eq!(remote_caps.worker_mode, "worker-once");
        assert_eq!(remote_caps.executor_kind, "worker-once");
    }

    #[tokio::test]
    async fn build_secret_cipher_uses_kms_even_under_hardened_without_master_key() {
        let dir = TempDir::new().unwrap();
        let mut cfg = test_config(&dir, ServerMode::Api, "stream_kms_hardened.db");
        cfg.server.host = "0.0.0.0".to_string();
        cfg.server.rate_limit_rps = 50;
        cfg.server.cors_allowed_origins = vec!["https://studio.example.com".into()];
        cfg.security.hardened = true;
        cfg.security.public_expose_admin = false;
        cfg.security.allow_plaintext_dev_secrets = false;
        cfg.security.admin_bootstrap_token = Some("bootstrap-secret-at-least-32-bytes!".into());
        cfg.auth.mode = AuthMode::ApiKey;
        cfg.auth.api_keys = vec![stream_core::ApiKeyEntry {
            key: "sk-kms-hardened-key-1234567890".into(),
            tenant_id: Some("t1".into()),
            roles: vec!["admin".into()],
        }];
        cfg.auth.playback_signing_secret = Some("0123456789abcdef0123456789abcdef".into());
        cfg.kms = stream_core::KmsConfig {
            provider: stream_core::KmsProviderKind::VaultTransit,
            endpoint: Some("https://vault.example.com".into()),
            key_id: Some("stream-master".into()),
            vault_mount: "transit".into(),
            vault_token: Some("hvs.test-server-token".into()),
            vault_namespace: None,
            aws_region: None,
            timeout_secs: 5,
            allow_private_endpoints: false,
        };
        cfg.observability.metrics_auth_token = Some("metrics_secret_token_1234".into());
        cfg.validate().unwrap();

        let cipher =
            build_secret_cipher(&cfg, &dir.path().join("r2-runtime.json"), ServerMode::Api)
                .expect("KMS config must satisfy hardened mode without STREAM_MASTER_KEY");
        assert_eq!(cipher.provider_name(), "kms_envelope_aes_256_gcm");
    }

    #[tokio::test]
    async fn local_healthcheck_probe_verifies_200_and_rejects_503() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener_ok = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port_ok = listener_ok.local_addr().unwrap().port();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener_ok.accept().await {
                let mut buf = [0u8; 256];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                    .await;
            }
        });
        run_local_healthcheck(port_ok).await.unwrap();

        let listener_503 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port_503 = listener_503.local_addr().unwrap().port();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener_503.accept().await {
                let mut buf = [0u8; 256];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        });
        assert!(run_local_healthcheck(port_503).await.is_err());
    }

    #[tokio::test]
    async fn hardened_non_loopback_rejects_ephemeral_token_and_postgres_avoids_keyfile_write() {
        let dir = TempDir::new().unwrap();
        let mut hardened_cfg = test_config(&dir, ServerMode::Api, "hardened_ephemeral.db");
        hardened_cfg.security.hardened = true;
        hardened_cfg.server.host = "0.0.0.0".into();
        hardened_cfg.security.admin_bootstrap_token = None;
        hardened_cfg.auth.mode = AuthMode::Disabled;
        assert!(
            maybe_generate_ephemeral_admin_token(&mut hardened_cfg).is_err(),
            "hardened non-loopback must fail closed instead of minting ephemeral admin token"
        );

        let mut pg_cfg = AppConfig::default();
        pg_cfg.database.url = "postgres://user:pass@localhost:5432/vss".into();
        pg_cfg.security.hardened = false;
        assert!(
            build_secret_cipher(
                &pg_cfg,
                &dir.path().join("ro_dir/r2-runtime.json"),
                ServerMode::All,
            )
            .is_err(),
            "Postgres mode without STREAM_MASTER_KEY or [kms] must not auto-write ./data/.master.key"
        );
        pg_cfg.database.url = "sqlite://local.db?mode=rwc".into();
        assert!(
            build_secret_cipher(
                &pg_cfg,
                &dir.path().join("ro_dir/r2-runtime.json"),
                ServerMode::Api,
            )
            .is_err(),
            "Distributed --mode api without STREAM_MASTER_KEY or [kms] must not auto-write ./data/.master.key"
        );
    }

    #[test]
    fn all_mode_spawns_stale_job_and_reconcile_watchdog() {
        assert!(should_spawn_api_watchdog(ServerMode::Api));
        assert!(should_spawn_api_watchdog(ServerMode::All));
        assert!(!should_spawn_api_watchdog(ServerMode::Worker));
        assert!(!should_spawn_api_watchdog(ServerMode::WorkerOnce));
    }
}
