//! Dedicated Playback Plane binary (`stream-playback`).
//!
//! Serves `/streams/{id}/*`, `/v1/videos/{id}/abr-config`, `/watch/{id}`, and `/healthz*`/`/metrics`
//! with zero DB migrations, zero upload/admin routes, and zero `ffmpeg` / worker dependencies.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use stream_core::{AppConfig, CoreResult, DiagnosticsLogStore};
use stream_server::{
    build_playback_runtime, init_tracing, load_config_with_otlp, resolve_healthcheck_port,
    run_local_healthcheck, run_playback_runtime, wait_for_shutdown_signal, RingDiagnosticsLogStore,
};
use tokio_util::sync::CancellationToken;
use tracing::error;

#[derive(Debug, Parser)]
#[command(
    name = "stream-playback",
    version,
    about = "Dedicated lean edge playback server for HLS/DASH manifests and segments"
)]
struct Cli {
    /// Path to TOML configuration file (falls back to ./stream.toml if present).
    #[arg(long)]
    config: Option<PathBuf>,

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

    if let Err(err) = async_main(cfg).await {
        error!(error = %err, "stream-playback terminated with error");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

async fn async_main(cfg: AppConfig) -> CoreResult<()> {
    let runtime = build_playback_runtime(cfg).await?;
    let shutdown = CancellationToken::new();
    let signal_task = tokio::spawn(wait_for_shutdown_signal(shutdown.clone()));

    let res = run_playback_runtime(runtime, shutdown.clone()).await;
    shutdown.cancel();
    signal_task.abort();
    let _ = signal_task.await;
    res
}
