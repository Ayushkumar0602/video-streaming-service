//! CLI entrypoint for `stream-server`.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use stream_core::{AppConfig, CoreResult, DiagnosticsLogStore, ServerMode};
use stream_server::{build_runtime_with_logs, init_tracing, RingDiagnosticsLogStore};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

#[derive(Debug, Parser)]
#[command(
    name = "stream-server",
    version,
    about = "Self-hosted VOD transcoding and HLS/DASH streaming server"
)]
struct Cli {
    /// Path to TOML configuration file (falls back to ./stream.toml if present).
    #[arg(long)]
    config: Option<PathBuf>,

    /// Override server execution mode (all, api, worker, worker-once, worker-http).
    #[arg(long, value_parser = parse_server_mode)]
    mode: Option<ServerMode>,

    /// Explicit transcode job ID to run and exit (`--mode worker-once`).
    #[arg(long)]
    job_id: Option<String>,

    /// Atomically claim and execute the next pending job and exit (`--mode worker-once`).
    #[arg(long)]
    claim_next: bool,

    /// Directory containing static web UI assets to serve as a fallback.
    #[arg(long, default_value = "./web")]
    web_dir: PathBuf,

    /// Optional OpenTelemetry OTLP/HTTP trace endpoint (overrides `[observability].otlp_endpoint`).
    #[arg(long)]
    otlp_endpoint: Option<String>,
}

fn parse_server_mode(raw: &str) -> Result<ServerMode, String> {
    raw.parse::<ServerMode>().map_err(|err| err.to_string())
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let mut cfg = match AppConfig::load(cli.config.as_deref()) {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("failed to load configuration: {err}");
            return ExitCode::FAILURE;
        }
    };
    if let Some(mode) = cli.mode {
        cfg.server.mode = mode;
    }
    if let Some(endpoint) = cli.otlp_endpoint {
        cfg.observability.otlp_endpoint = Some(endpoint);
        if let Err(err) = cfg.validate() {
            eprintln!("invalid configuration: {err}");
            return ExitCode::FAILURE;
        }
    }

    let diagnostics_logs: Arc<dyn DiagnosticsLogStore> =
        Arc::new(RingDiagnosticsLogStore::default());
    let _otel_guard = init_tracing(Arc::clone(&diagnostics_logs), &cfg.observability);

    let job_id = cli.job_id.or_else(|| std::env::var("STREAM_JOB_ID").ok());
    let claim_next = cli.claim_next
        || std::env::var("STREAM_CLAIM_NEXT").ok().is_some_and(|v| {
            matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes")
        });
    if let Err(err) = async_main(cfg, cli.web_dir, job_id, claim_next, diagnostics_logs).await {
        error!(error = %err, "stream-server terminated with error");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

async fn async_main(
    cfg: AppConfig,
    web_dir: PathBuf,
    job_id: Option<String>,
    claim_next: bool,
    diagnostics_logs: Arc<dyn DiagnosticsLogStore>,
) -> CoreResult<()> {
    let runtime = build_runtime_with_logs(cfg, Some(web_dir), diagnostics_logs).await?;
    let shutdown = CancellationToken::new();
    let signal_task = tokio::spawn(wait_for_shutdown_signal(shutdown.clone()));

    let res =
        stream_server::run_runtime_with_options(runtime, job_id, claim_next, shutdown.clone())
            .await;
    shutdown.cancel();
    signal_task.abort();
    let _ = signal_task.await;
    res
}

async fn wait_for_shutdown_signal(shutdown: CancellationToken) {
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
