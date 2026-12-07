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
    build_admin_router, build_router, spawn_api_control_bus_listener, AppState,
    BoundedManifestCache, BoundedReadyStatusCache, HotReloadableAuthPolicy, IdempotencyLockPool,
    PrometheusMetricsRecorder, RuntimePolicyCache, TokenBucketRateLimiter,
};
use stream_core::{
    is_aes128_encryption_mode, is_loopback_host, new_id, resolve_aes128_derivation_secret as core_resolve_aes128_derivation_secret,
    AppConfig, AuthMode, AuthPolicy, CancellationRegistry, ClusterControlBus,
    ComputeDispatchRequest, CoreError, CoreResult, DiagnosticsLogStore, EdgeUrlSigner,
    JobDispatcherPort, JobQueue, ManifestCache, MediaCapabilities, MediaInspector, MetadataStore,
    MetricsRecorder, NoopMetricsRecorder, Packager, ReadyStatusCache, RuntimePolicySnapshot,
    SecretCipher, ServerMode, StaticAes128KeyProvider, StorageBackend, StorageBackendKind,
    StorageResolver, TranscodeEngine, WebhookNotifier,
};
use stream_media::{detect_capabilities, AutoPackager, FfmpegTranscoder, FfprobeInspector};
use stream_metadata::{connect_control_bus, connect_metadata_backend_for_mode};
use stream_queue::connect_job_queue;
use stream_storage::cipher::generate_random_token;
use stream_storage::{
    build_edge_url_signer, validate_cipher_for_config, ClusterStorageResolver, LocalAesGcmCipher,
    NoopDevCipher, OpenDalStorage,
};
use stream_worker::{
    ComputeDispatchBridge, HttpWebhookNotifier, MaintenanceCoordinator, OrchestratorDeps,
    PipelineOrchestrator,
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

struct CoreRuntimeDeps {
    storage: Arc<dyn StorageBackend>,
    storage_resolver: Arc<dyn StorageResolver>,
    metadata: Arc<dyn MetadataStore>,
    queue: Arc<dyn JobQueue>,
    auth: Arc<dyn AuthPolicy>,
    cancellations: Arc<CancellationRegistry>,
    control_bus: Arc<dyn ClusterControlBus>,
    control_bus_shutdown: CancellationToken,
    metrics: Arc<dyn MetricsRecorder>,
    shutting_down: Arc<AtomicBool>,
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
        let token = generate_random_token("stream_adm_")?;
        tracing::warn!(
            admin_bootstrap_token = %token,
            host = %cfg.server.host,
            admin_listen_addr = ?cfg.security.admin_listen_addr,
            "non-loopback bind without [auth] detected: generated ephemeral admin bootstrap token for /v1/storage/*, /v1/diagnostics/logs, and /v1/audit/events (pass via X-Admin-Token or Bearer header)"
        );
        cfg.security.admin_bootstrap_token = Some(token);
    }

    let core = build_core_deps(&cfg).await?;

    let persisted_policy = core.metadata.get_runtime_policy().await?;
    let effective_encryption_mode = persisted_policy
        .as_ref()
        .map(|p| p.media.encryption_mode.as_str())
        .filter(|m| !m.trim().is_empty())
        .unwrap_or(cfg.transcoder.encryption_mode.as_str());
    if is_aes128_encryption_mode(effective_encryption_mode)
        && core_resolve_aes128_derivation_secret(&cfg, None).is_none()
    {
        return Err(CoreError::Validation(
            "encryption_mode = 'aes-128' requires shared STREAM_MASTER_KEY (>= 32 bytes) or [auth].jwt_hs256_secret (cannot fall back to ephemeral security.admin_bootstrap_token)".into(),
        ));
    }

    let (capabilities, orchestrator) = match cfg.server.mode {
        ServerMode::Api => (MediaCapabilities::default(), None),
        ServerMode::Worker | ServerMode::WorkerOnce | ServerMode::WorkerHttp | ServerMode::All => {
            let capabilities =
                detect_capabilities(cfg.transcoder.accel, cfg.transcoder.packager).await;
            let orchestrator = build_worker_orchestrator(&cfg, &core, &capabilities);
            (capabilities, Some(orchestrator))
        }
    };

    let has_admin_listener = cfg
        .security
        .admin_listen_addr
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty());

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
                has_admin_listener.then(|| build_admin_router(state.clone(), web_dir));
            (Some(state), Some(router), admin_router)
        }
    };

    let maintenance = match cfg.server.mode {
        ServerMode::Api | ServerMode::Worker | ServerMode::All => {
            let webhook: Arc<dyn WebhookNotifier> =
                Arc::new(HttpWebhookNotifier::new(cfg.webhooks.clone()));
            let mut m = MaintenanceCoordinator::new(
                cfg.clone(),
                Arc::clone(&core.metadata),
                Arc::clone(&core.queue),
                Arc::clone(&core.storage_resolver),
                webhook,
                Arc::clone(&core.metrics),
            )
            .with_control_bus(Arc::clone(&core.control_bus));
            if let Some(ref s) = state {
                m = m.with_dispatch_bridge(Arc::clone(&s.dispatch_bridge));
            }
            Some(m)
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

fn resolve_r2_runtime_path(cfg: &AppConfig) -> PathBuf {
    if cfg.storage.backend == StorageBackendKind::Local {
        let local_root = PathBuf::from(&cfg.storage.local_root);
        if let Some(parent) = local_root.parent().filter(|p| !p.as_os_str().is_empty()) {
            return parent.join("r2-runtime.json");
        }
    }
    PathBuf::from("./data/r2-runtime.json")
}

fn build_secret_cipher(
    cfg: &AppConfig,
    r2_config_path: &std::path::Path,
) -> CoreResult<Arc<dyn SecretCipher>> {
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
            "security.hardened = true requires STREAM_MASTER_KEY env var for encrypting stored credentials".into(),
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

async fn build_core_deps(cfg: &AppConfig) -> CoreResult<CoreRuntimeDeps> {
    let r2_config_path = resolve_r2_runtime_path(cfg);
    let cipher = build_secret_cipher(cfg, &r2_config_path)?;
    validate_cipher_for_config(cfg, cipher.as_ref())?;
    build_core_deps_with_cipher(cfg, cipher, r2_config_path).await
}

async fn build_core_deps_with_cipher(
    cfg: &AppConfig,
    cipher: Arc<dyn SecretCipher>,
    r2_config_path: PathBuf,
) -> CoreResult<CoreRuntimeDeps> {
    let storage_impl = OpenDalStorage::from_config(&cfg.storage).await?;
    let storage: Arc<dyn StorageBackend> = Arc::new(storage_impl);

    let control_bus_shutdown = CancellationToken::new();
    let db_backend = connect_metadata_backend_for_mode(
        &cfg.database,
        cfg.server.mode,
        control_bus_shutdown.clone(),
    )
    .await?;
    let queue = connect_job_queue(&db_backend);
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

    let auth: Arc<dyn AuthPolicy> = Arc::new(
        HotReloadableAuthPolicy::new_with_options_and_hardened(
            cfg.auth.clone(),
            Arc::clone(&metadata),
            cipher,
            cfg.webhooks.allow_private_urls,
            cfg.security.hardened && !cfg.security.allow_unauthenticated_ingest,
        )
        .await?,
    );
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
) -> PipelineOrchestrator {
    let probe_timeout = std::time::Duration::from_secs(cfg.transcoder.probe_timeout_secs);
    let transcode_timeout = std::time::Duration::from_secs(cfg.transcoder.transcode_timeout_secs);
    let inspector: Arc<dyn MediaInspector> =
        Arc::new(FfprobeInspector::new().with_timeout(probe_timeout));
    let transcoder: Arc<dyn TranscodeEngine> = Arc::new(
        FfmpegTranscoder::with_encoder(capabilities.encoder)
            .with_probe_timeout(probe_timeout)
            .with_timeout(transcode_timeout),
    );
    let packager: Arc<dyn Packager> = Arc::new(
        AutoPackager::with_shaka_available(capabilities.shaka_available)
            .with_timeout(transcode_timeout),
    );
    let webhook: Arc<dyn WebhookNotifier> =
        Arc::new(HttpWebhookNotifier::new(cfg.webhooks.clone()));

    let mut orchestrator = PipelineOrchestrator::new(
        OrchestratorDeps {
            storage: Arc::clone(&core.storage),
            storage_resolver: Arc::clone(&core.storage_resolver),
            metadata: Arc::clone(&core.metadata),
            queue: Arc::clone(&core.queue),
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
    orchestrator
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
    let manifest_cache: Arc<dyn ManifestCache> = Arc::new(BoundedManifestCache::default());
    let ready_cache: Arc<dyn ReadyStatusCache> = Arc::new(BoundedReadyStatusCache::default());
    let url_signer: Arc<dyn EdgeUrlSigner> = build_edge_url_signer(&cfg.storage)?;
    let rate_limiter = Arc::new(TokenBucketRateLimiter::from_config(&cfg.server));
    let playback_signer = AppState::build_playback_signer(&cfg.auth);
    let initial_policy =
        persisted_policy.unwrap_or_else(|| RuntimePolicySnapshot::from_config(cfg));
    let runtime_policy = RuntimePolicyCache::new(initial_policy);
    let dispatch_webhook_secret = std::env::var("STREAM_DISPATCH_WEBHOOK_SECRET")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| cfg.webhooks.secret.clone());
    let dispatch_bridge: Arc<dyn JobDispatcherPort> = Arc::new(
        ComputeDispatchBridge::new(cfg.webhooks.allow_private_urls)
            .with_webhook_secret(dispatch_webhook_secret)
            .with_metrics(Arc::clone(&core.metrics)),
    );

    Ok(AppState {
        config: cfg.clone(),
        storage: Arc::clone(&core.storage),
        storage_resolver: Arc::clone(&core.storage_resolver),
        metadata: Arc::clone(&core.metadata),
        queue: Arc::clone(&core.queue),
        auth: Arc::clone(&core.auth),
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
        ServerMode::Worker => {
            let orchestrator = runtime.orchestrator.ok_or_else(|| {
                CoreError::External("worker orchestrator missing in ServerMode::Worker".into())
            })?;
            let metrics_task = if runtime.config.observability.metrics_enabled {
                if let Some(addr) = runtime
                    .config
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
                        Arc::clone(&runtime.metrics),
                        runtime.config.observability.metrics_enabled,
                        runtime.config.observability.metrics_auth_token.clone(),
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
            let maint_task = runtime.maintenance.map(|m| {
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
            let orchestrator = runtime.orchestrator.ok_or_else(|| {
                CoreError::External("worker orchestrator missing in ServerMode::WorkerOnce".into())
            })?;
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
            let orchestrator = runtime.orchestrator.ok_or_else(|| {
                CoreError::External("worker orchestrator missing in ServerMode::WorkerHttp".into())
            })?;
            serve_worker_http_listener(&runtime.config, orchestrator, runtime.metrics, shutdown)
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
            if let Some(h) = maint_task {
                let _ = h.await;
            }
            api_res
        }
    };
    runtime.control_bus_shutdown.cancel();
    res
}

struct BoundHttpListeners {
    public_listener: TcpListener,
    public_router: Router,
    admin_listener: Option<(TcpListener, Router)>,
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

        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                _ = interval.tick() => {
                    let dispatch_policy = state.runtime_policy.get().await.dispatch;
                    let exec_kind = dispatch_policy.worker_executor.trim().to_ascii_lowercase();
                    if exec_kind.is_empty() || exec_kind == "embedded" || exec_kind == "none" {
                        continue;
                    }
                    let Ok(queued) = state.metadata.list_admin_jobs(Some("queued"), 50).await else {
                        continue;
                    };
                    let now = Utc::now();
                    if last_dispatched.len() > 500 {
                        last_dispatched.retain(|_, ts| (now - *ts).num_seconds() < 300);
                    }
                    for job in queued {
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
                        last_dispatched.insert(job.job_id.clone(), now);
                        state.dispatch_bridge.notify_job_enqueued(
                            dispatch_policy.clone(),
                            ComputeDispatchRequest {
                                job_id: job.job_id,
                                video_id: job.video_id,
                                storage_location,
                                tenant_id,
                            },
                        );
                    }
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

    let signing_secret = std::env::var("STREAM_MASTER_KEY")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| s.len() >= stream_core::MIN_HMAC_SECRET_BYTES)
        .or_else(|| {
            std::env::var("STREAM_DISPATCH_WEBHOOK_SECRET")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| s.len() >= stream_core::MIN_HMAC_SECRET_BYTES)
        })
        .or_else(|| {
            cfg.auth
                .jwt_hs256_secret
                .as_deref()
                .map(str::trim)
                .filter(|s| s.len() >= stream_core::MIN_HMAC_SECRET_BYTES)
                .map(ToOwned::to_owned)
        })
        .ok_or_else(|| {
            CoreError::Validation(
                "--mode worker-http requires a >=32-byte signing secret via STREAM_MASTER_KEY, STREAM_DISPATCH_WEBHOOK_SECRET, or auth.jwt_hs256_secret"
                    .into(),
            )
        })?;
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

        // Providing an explicit shared jwt_hs256_secret succeeds.
        cfg.auth.jwt_hs256_secret = Some("shared-cluster-aes128-secret-32-bytes!".to_string());
        assert!(build_runtime(cfg, None).await.is_ok());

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
        cfg.security.allow_plaintext_dev_secrets = false;
        cfg.security.admin_bootstrap_token = Some("bootstrap-secret-at-least-32-bytes!".into());
        cfg.auth.mode = AuthMode::ApiKey;
        cfg.auth.api_keys = vec![stream_core::ApiKeyEntry {
            key: "sk-hardened-1234567890".into(),
            tenant_id: Some("t1".into()),
            roles: vec!["admin".into()],
        }];
        cfg.auth.playback_signing_secret = Some("0123456789abcdef0123456789abcdef".into());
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
        assert!(!deps.auth.is_enforced());
    }
}
