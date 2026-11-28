//! CLI entrypoint for `stream-server`.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use stream_core::{AppConfig, CoreResult, DiagnosticsLogStore, ServerMode};
use stream_server::{build_runtime_with_logs, run_runtime, RingDiagnosticsLogStore, RingLogLayer};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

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

    /// Override server execution mode (all, api, worker).
    #[arg(long, value_parser = parse_server_mode)]
    mode: Option<ServerMode>,

    /// Directory containing static web UI assets to serve as a fallback.
    #[arg(long, default_value = "./web")]
    web_dir: PathBuf,
}

fn parse_server_mode(raw: &str) -> Result<ServerMode, String> {
    raw.parse::<ServerMode>().map_err(|err| err.to_string())
}

#[tokio::main]
async fn main() -> ExitCode {
    let diagnostics_logs: Arc<dyn DiagnosticsLogStore> =
        Arc::new(RingDiagnosticsLogStore::default());
    init_tracing(Arc::clone(&diagnostics_logs));

    if let Err(err) = async_main(diagnostics_logs).await {
        error!(error = %err, "stream-server terminated with error");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

async fn async_main(diagnostics_logs: Arc<dyn DiagnosticsLogStore>) -> CoreResult<()> {
    let cli = Cli::parse();
    let mut cfg = AppConfig::load(cli.config.as_deref())?;
    if let Some(mode) = cli.mode {
        cfg.server.mode = mode;
    }

    let runtime = build_runtime_with_logs(cfg, Some(cli.web_dir), diagnostics_logs).await?;
    let shutdown = CancellationToken::new();
    let signal_task = tokio::spawn(wait_for_shutdown_signal(shutdown.clone()));

    let res = run_runtime(runtime, shutdown.clone()).await;
    shutdown.cancel();
    signal_task.abort();
    let _ = signal_task.await;
    res
}

fn init_tracing(diagnostics_logs: Arc<dyn DiagnosticsLogStore>) {
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::layer())
        .with(RingLogLayer::new(diagnostics_logs))
        .try_init();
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
