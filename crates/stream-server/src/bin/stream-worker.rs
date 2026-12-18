//! Dedicated Worker Plane binary (`stream-worker`).
//!
//! Executes transcoding/packaging jobs in `worker`, `worker-once`, or `worker-http` mode
//! without running DB migrations or initializing `HotReloadableAuthPolicy`.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use stream_core::{AppConfig, CoreResult, DiagnosticsLogStore, ServerMode};
use stream_server::{
    build_remote_worker_runtime, build_worker_runtime, init_tracing, load_config_with_otlp,
    run_worker_runtime, wait_for_shutdown_signal, RingDiagnosticsLogStore,
};
use stream_worker::resolve_worker_control_token_from_env;
use tokio_util::sync::CancellationToken;
use tracing::error;

#[derive(Parser)]
#[command(
    name = "stream-worker",
    version,
    about = "Dedicated VOD transcoding and CMAF packaging worker"
)]
struct Cli {
    /// Path to TOML configuration file (falls back to ./stream.toml if present).
    #[arg(long)]
    config: Option<PathBuf>,

    /// Override worker execution mode (`worker`, `worker-once`, `worker-http`).
    #[arg(long, value_parser = parse_worker_mode)]
    mode: Option<ServerMode>,

    /// Explicit transcode job ID to run and exit (`--mode worker-once`).
    #[arg(long)]
    job_id: Option<String>,

    /// Atomically claim and execute the next pending job and exit (`--mode worker-once`).
    #[arg(long)]
    claim_next: bool,

    /// Optional OpenTelemetry OTLP/HTTP trace endpoint (overrides `[observability].otlp_endpoint`).
    #[arg(long)]
    otlp_endpoint: Option<String>,

    /// Control Plane base HTTPS/HTTP URL for DB-less remote worker execution (`STREAM_CONTROL_PLANE_URL`).
    #[arg(long)]
    control_plane_url: Option<String>,

    /// Worker control bearer token for Control Plane `/v1/internal/workers/*` (`STREAM_WORKER_CONTROL_TOKEN`).
    #[arg(long)]
    control_token: Option<String>,
    /// File containing the worker control bearer token (preferred over `--control-token`).
    #[arg(long)]
    control_token_file: Option<PathBuf>,
}

impl std::fmt::Debug for Cli {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cli")
            .field("config", &self.config)
            .field("mode", &self.mode)
            .field("job_id", &self.job_id)
            .field("claim_next", &self.claim_next)
            .field("otlp_endpoint", &self.otlp_endpoint)
            .field("control_plane_url", &self.control_plane_url)
            .field(
                "control_token",
                &self.control_token.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

fn parse_worker_mode(raw: &str) -> Result<ServerMode, String> {
    let mode = raw.parse::<ServerMode>().map_err(|err| err.to_string())?;
    if !matches!(
        mode,
        ServerMode::Worker | ServerMode::WorkerOnce | ServerMode::WorkerHttp
    ) {
        return Err(format!(
            "stream-worker supports only worker, worker-once, or worker-http (got '{}')",
            mode.as_str()
        ));
    }
    Ok(mode)
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let mut cfg = match load_config_with_otlp(cli.config.as_deref(), cli.otlp_endpoint) {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("failed to load configuration: {err}");
            return ExitCode::FAILURE;
        }
    };
    cfg.server.mode = match cli.mode {
        Some(mode) => mode,
        None if matches!(
            cfg.server.mode,
            ServerMode::Worker | ServerMode::WorkerOnce | ServerMode::WorkerHttp
        ) =>
        {
            cfg.server.mode
        }
        None => ServerMode::Worker,
    };

    let diagnostics_logs: Arc<dyn DiagnosticsLogStore> =
        Arc::new(RingDiagnosticsLogStore::default());
    let _otel_guard = init_tracing(Arc::clone(&diagnostics_logs), &cfg.observability);

    let job_id = cli.job_id.or_else(|| std::env::var("STREAM_JOB_ID").ok());
    let claim_next = cli.claim_next
        || std::env::var("STREAM_CLAIM_NEXT").ok().is_some_and(|v| {
            matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes")
        });
    let control_plane_url = cli
        .control_plane_url
        .or_else(|| std::env::var("STREAM_CONTROL_PLANE_URL").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let control_token = if let Some(path) = cli.control_token_file.as_ref() {
        let raw = match std::fs::read_to_string(path) {
            Ok(raw) => raw,
            Err(err) => {
                error!(path = %path.display(), error = %err, "failed reading --control-token-file");
                return ExitCode::FAILURE;
            }
        };
        let trimmed = raw.trim().to_string();
        if trimmed.is_empty() {
            error!(path = %path.display(), "--control-token-file is empty");
            return ExitCode::FAILURE;
        }
        Some(trimmed)
    } else if let Some(token) = cli
        .control_token
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        tracing::warn!(
            "--control-token is deprecated because CLI arguments are visible in process listings; prefer --control-token-file or STREAM_WORKER_CONTROL_TOKEN"
        );
        Some(token)
    } else {
        resolve_worker_control_token_from_env(&cfg)
    };
    if let Err(err) = async_main(cfg, job_id, claim_next, control_plane_url, control_token).await {
        error!(error = %err, "stream-worker terminated with error");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

async fn async_main(
    cfg: AppConfig,
    job_id: Option<String>,
    claim_next: bool,
    control_plane_url: Option<String>,
    control_token: Option<String>,
) -> CoreResult<()> {
    let runtime = match control_plane_url {
        Some(url) => build_remote_worker_runtime(cfg, url, control_token).await?,
        None => build_worker_runtime(cfg).await?,
    };
    let shutdown = CancellationToken::new();
    let signal_task = tokio::spawn(wait_for_shutdown_signal(shutdown.clone()));

    let res = run_worker_runtime(runtime, job_id, claim_next, shutdown.clone()).await;
    shutdown.cancel();
    signal_task.abort();
    let _ = signal_task.await;
    res
}
