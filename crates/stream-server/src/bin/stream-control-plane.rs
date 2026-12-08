//! Dedicated Control Plane binary (`stream-control-plane`).
//!
//! Serves `/v1/videos*`, `/v1/uploads*`, `/v1/storage*`, `/v1/admin/*`, `/v1/internal/workers/*`,
//! `/admin/*`, and Studio `/` without media playback routes (`/streams/*`) or worker transcoders.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use stream_core::{AppConfig, CoreResult, DiagnosticsLogStore};
use stream_server::{
    build_control_plane_runtime_with_logs, init_tracing, load_config_with_otlp,
    resolve_healthcheck_port, run_control_plane_runtime, run_local_healthcheck,
    wait_for_shutdown_signal, RingDiagnosticsLogStore,
};
use tokio_util::sync::CancellationToken;
use tracing::error;

#[derive(Debug, Parser)]
#[command(
    name = "stream-control-plane",
    version,
    about = "Dedicated control-plane API, upload orchestrator, and admin server"
)]
struct Cli {
    /// Path to TOML configuration file (falls back to ./stream.toml if present).
    #[arg(long)]
    config: Option<PathBuf>,

    /// Directory containing static Studio / Admin web UI assets.
    #[arg(long, default_value = "./web")]
    web_dir: PathBuf,

    /// Optional OpenTelemetry OTLP/HTTP trace endpoint (overrides `[observability].otlp_endpoint`).
    #[arg(long)]
    otlp_endpoint: Option<String>,

    /// Probe local `GET /healthz` and exit 0 (healthy) or 1 (unhealthy) for container HEALTHCHECK.
    #[arg(long)]
    healthcheck: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    if cli.healthcheck {
        let port = resolve_healthcheck_port(cli.config.as_deref());
        return match run_local_healthcheck(port).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("{err}");
                ExitCode::FAILURE
            }
        };
    }
    let cfg = match load_config_with_otlp(cli.config.as_deref(), cli.otlp_endpoint) {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("failed to load configuration: {err}");
            return ExitCode::FAILURE;
        }
    };

    let diagnostics_logs: Arc<dyn DiagnosticsLogStore> =
        Arc::new(RingDiagnosticsLogStore::default());
    let _otel_guard = init_tracing(Arc::clone(&diagnostics_logs), &cfg.observability);

    if let Err(err) = async_main(cfg, cli.web_dir, diagnostics_logs).await {
        error!(error = %err, "stream-control-plane terminated with error");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

async fn async_main(
    cfg: AppConfig,
    web_dir: PathBuf,
    diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
) -> CoreResult<()> {
    let runtime =
        build_control_plane_runtime_with_logs(cfg, Some(web_dir), diagnostics_logs).await?;
    let shutdown = CancellationToken::new();
    let signal_task = tokio::spawn(wait_for_shutdown_signal(shutdown.clone()));

    let res = run_control_plane_runtime(runtime, shutdown.clone()).await;
    shutdown.cancel();
    signal_task.abort();
    let _ = signal_task.await;
    res
}
