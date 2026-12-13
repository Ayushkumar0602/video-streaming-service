//! Library entry point for `streamctl` CLI argument parsing and command execution.

pub mod blueprints;
pub mod client;
pub mod commands;
pub mod config;
pub mod error;
pub mod loader;

use std::ffi::OsString;
use std::io::{Read, Write};
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use clap::{Args, Parser, Subcommand, ValueEnum};
use serde::Serialize;

use crate::client::ControlPlaneClient;
use crate::commands::{
    handle_apply, handle_audit, handle_auth, handle_blueprint, handle_diff, handle_get,
    handle_jobs, handle_rollback, handle_storage, ApplyArgs, AuditArgs, AuthArgs, BlueprintArgs,
    DiffArgs, GetArgs, JobsArgs, RollbackArgs, StorageArgs,
};
use crate::config::{
    load_config, normalize_server_url, read_secret_file, redact_url_userinfo, resolve_config_path,
    save_config, AuthHeaderMode, ContextEntry, ResolvedConnection, MAX_SECRET_FILE_BYTES,
};
use crate::error::{CliError, CliResult};

/// Output serialization format for CLI commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum OutputFormat {
    #[default]
    Table,
    Wide,
    Json,
    Yaml,
}

/// Top-level `streamctl` command-line interface.
#[derive(Debug, Parser)]
#[command(
    name = "streamctl",
    version,
    about = "Declarative control-plane CLI for the video streaming platform"
)]
pub struct Cli {
    /// Explicit path to config.toml (overrides STREAMCTL_CONFIG and XDG/HOME defaults).
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,

    /// Named context to use for this command (overrides STREAMCTL_CONTEXT and current_context).
    #[arg(short = 'c', long, global = true, value_name = "NAME")]
    pub context: Option<String>,

    /// Control-plane base URL override (e.g. https://stream.example.com).
    #[arg(long, global = true, value_name = "URL")]
    pub server: Option<String>,

    /// Admin bootstrap token or bearer JWT override (never persisted unless running `login`).
    #[arg(long, global = true, value_name = "TOKEN")]
    pub token: Option<String>,

    /// Read the authentication token from a secret file (never exposed in process argv).
    #[arg(long, global = true, value_name = "PATH")]
    pub token_file: Option<PathBuf>,

    /// Output format.
    #[arg(short = 'o', long, global = true, value_enum, default_value_t = OutputFormat::Table)]
    pub output: OutputFormat,

    /// Enable verbose diagnostic logging to stderr (never logs credentials).
    #[arg(short = 'v', long, global = true)]
    pub verbose: bool,

    /// Allow self-signed or unverified TLS certificates for this command only.
    #[arg(long, global = true)]
    pub tls_insecure: bool,

    /// Allow plain http:// transport against non-loopback servers (explicit opt-in).
    #[arg(long, global = true)]
    pub allow_insecure_http: bool,

    #[command(subcommand)]
    pub command: Commands,
}

/// Top-level `streamctl` subcommands.
#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Authenticate against a control-plane server and save a named context.
    Login(LoginArgs),
    /// Inspect or switch saved CLI contexts.
    Context(ContextArgs),
    /// Inspect cluster overview, manifest, revisions, storage profiles, jobs, or runtime policy.
    Get(GetArgs),
    /// Validate and preview declarative manifest changes without mutating cluster state.
    Diff(DiffArgs),
    /// Apply declarative manifests (files, directories, or stdin) to the control plane.
    Apply(ApplyArgs),
    /// Roll back the active platform manifest to a previous immutable revision.
    Rollback(RollbackArgs),
    /// Manage and probe storage profiles.
    Storage(StorageArgs),
    /// Inspect, watch, retry, or cancel transcode jobs.
    Jobs(JobsArgs),
    /// Inspect immutable control-plane security audit events.
    Audit(AuditArgs),
    /// Render zero-secret deployment blueprints from live control-plane state.
    Blueprint(BlueprintArgs),
    /// Manage access control, auth policy, and RBAC API keys.
    Auth(AuthArgs),
}

/// Arguments for `streamctl login`.
#[derive(Debug, Args)]
pub struct LoginArgs {
    /// Read the authentication token from standard input instead of `--token`.
    #[arg(long)]
    pub token_stdin: bool,

    /// Persist `tls_insecure = true` into the saved context (non-production dev only).
    #[arg(long)]
    pub persist_tls_insecure: bool,

    /// Optional environment label for this context (e.g. `dev`, `staging`, `production`).
    #[arg(long, value_name = "ENV")]
    pub environment: Option<String>,

    /// Preferred authentication header mode for this context.
    #[arg(long, value_enum, default_value_t = AuthHeaderMode::Auto)]
    pub auth_header: AuthHeaderMode,
}

/// Arguments for `streamctl context`.
#[derive(Debug, Args)]
pub struct ContextArgs {
    #[command(subcommand)]
    pub action: ContextCommand,
}

/// Subcommands under `streamctl context`.
#[derive(Debug, Subcommand)]
pub enum ContextCommand {
    /// List all saved contexts.
    List,
    /// Set the active default context.
    Use {
        /// Context name to activate.
        name: String,
    },
    /// Print the active context name.
    Current,
    /// Remove a saved context from config.toml.
    Delete {
        /// Context name to delete.
        name: String,
    },
}

/// Redacted view of a saved context (never includes the secret token).
#[derive(Debug, Serialize)]
struct ContextSummary {
    name: String,
    current: bool,
    server: String,
    auth_header: AuthHeaderMode,
    tls_insecure: bool,
    updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
struct LoginOutput {
    context: String,
    server: String,
    server_mode: String,
    database_backend: String,
    active_default_storage: String,
    runtime_policy_version: Option<i64>,
    tls_insecure: bool,
}

#[derive(Debug, Serialize)]
struct CurrentContextOutput {
    current_context: String,
}

#[derive(Debug, Serialize)]
struct ContextMutationOutput {
    action: &'static str,
    context: String,
    current_context: Option<String>,
}

/// Runs `streamctl` with standard process stdio and returns the process exit code.
pub async fn run_cli(args: Vec<OsString>) -> i32 {
    let mut stdin = std::io::stdin();
    let mut stdout = std::io::stdout();
    let mut stderr = std::io::stderr();
    run_cli_with_io(args, &mut stdin, &mut stdout, &mut stderr).await
}

/// Runs `streamctl` with injectable I/O streams for deterministic testing.
pub async fn run_cli_with_io(
    args: Vec<OsString>,
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> i32 {
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(err) => {
            let code = err.exit_code();
            if err.use_stderr() {
                let _ = write!(stderr, "{err}");
            } else {
                let _ = write!(stdout, "{err}");
            }
            return code;
        }
    };

    match dispatch_command(&cli, stdin, stdout, stderr).await {
        Ok(()) => 0,
        Err(err) => {
            let _ = writeln!(stderr, "error: {err}");
            err.exit_code()
        }
    }
}

async fn dispatch_command(
    cli: &Cli,
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> CliResult<()> {
    match &cli.command {
        Commands::Login(args) => handle_login(cli, args, stdin, stdout, stderr).await,
        Commands::Context(args) => handle_context(cli, args, stdout, stderr),
        Commands::Get(args) => handle_get(cli, args, stdout, stderr).await,
        Commands::Diff(args) => handle_diff(cli, args, stdin, stdout, stderr).await,
        Commands::Apply(args) => handle_apply(cli, args, stdin, stdout, stderr).await,
        Commands::Rollback(args) => handle_rollback(cli, args, stdin, stdout, stderr).await,
        Commands::Storage(args) => handle_storage(cli, args, stdin, stdout, stderr).await,
        Commands::Jobs(args) => handle_jobs(cli, args, stdout, stderr).await,
        Commands::Audit(args) => handle_audit(cli, args, stdout, stderr).await,
        Commands::Blueprint(args) => handle_blueprint(cli, args, stdout, stderr).await,
        Commands::Auth(args) => handle_auth(cli, args, stdout, stderr).await,
    }
}

pub(crate) fn emit_tls_insecure_warning(stderr: &mut dyn Write) {
    let _ = writeln!(stderr, "WARN: TLS certificate verification disabled");
}

pub(crate) fn check_local_tls_insecure_guard(cli: &Cli, stderr: &mut dyn Write) -> CliResult<()> {
    if !cli.tls_insecure {
        return Ok(());
    }
    if let Ok(cfg_path) = resolve_config_path(cli.config.as_deref()) {
        if let Ok(cfg) = load_config(&cfg_path) {
            let ctx_name = cli
                .context
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or(cfg.current_context.as_deref());
            if let Some(entry) = ctx_name.and_then(|name| cfg.contexts.get(name)) {
                if entry.is_production() {
                    return Err(CliError::Validation(format!(
                        "refusing to disable TLS certificate verification for production context '{}'",
                        entry.name
                    )));
                }
            }
        }
    }
    emit_tls_insecure_warning(stderr);
    Ok(())
}

pub(crate) fn resolve_cli_token(cli: &Cli) -> CliResult<Option<String>> {
    if cli.token.is_some() && cli.token_file.is_some() {
        return Err(CliError::Validation(
            "cannot pass both `--token` and `--token-file`".to_string(),
        ));
    }
    if let Some(ref path) = cli.token_file {
        return read_secret_file("--token-file", path).map(Some);
    }
    Ok(cli
        .token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned))
}

async fn handle_login(
    cli: &Cli,
    args: &LoginArgs,
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> CliResult<()> {
    let raw_server = cli
        .server
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| {
            std::env::var("STREAMCTL_SERVER")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .ok_or_else(|| {
            CliError::Validation(
                "`--server` (or STREAMCTL_SERVER) is required for `streamctl login`".to_string(),
            )
        })?;
    let server = normalize_server_url(&raw_server);
    if server.is_empty() {
        return Err(CliError::Validation(
            "server URL cannot be empty".to_string(),
        ));
    }

    let flag_token = resolve_cli_token(cli)?;
    if args.token_stdin && flag_token.is_some() {
        return Err(CliError::Validation(
            "cannot pass both `--token`/`--token-file` and `--token-stdin`".to_string(),
        ));
    }

    let token = if args.token_stdin {
        let mut raw_bytes = Vec::new();
        std::io::Read::take(&mut *stdin, MAX_SECRET_FILE_BYTES + 1).read_to_end(&mut raw_bytes)?;
        if raw_bytes.len() as u64 > MAX_SECRET_FILE_BYTES {
            return Err(CliError::Validation(
                "stdin token exceeds 1 MiB limit for `--token-stdin`".to_string(),
            ));
        }
        let buf = String::from_utf8(raw_bytes).map_err(|err| {
            CliError::Validation(format!("stdin token is not valid UTF-8: {err}"))
        })?;
        let trimmed = buf.trim().to_string();
        if trimmed.is_empty() {
            return Err(CliError::Validation(
                "stdin token was empty for `--token-stdin`".to_string(),
            ));
        }
        trimmed
    } else {
        flag_token
            .or_else(|| {
                std::env::var("STREAMCTL_TOKEN")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            })
            .ok_or_else(|| {
                CliError::Validation(
                    "`--token`, `--token-file`, `--token-stdin`, or STREAMCTL_TOKEN is required for `streamctl login`"
                        .to_string(),
                )
            })?
    };

    let ctx_name = cli
        .context
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("default")
        .to_string();
    if ctx_name.chars().any(char::is_whitespace) {
        return Err(CliError::Validation(
            "context name cannot contain whitespace".to_string(),
        ));
    }

    if cli.verbose {
        let _ = writeln!(
            stderr,
            "[streamctl] verifying login for context '{}' at {}",
            ctx_name,
            redact_url_userinfo(&server)
        );
    }

    let cfg_path = resolve_config_path(cli.config.as_deref())?;
    let mut cfg = load_config(&cfg_path)?;
    let existing_ctx = cfg.contexts.get(&ctx_name);
    let resolved_env = args
        .environment
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| existing_ctx.and_then(|c| c.environment.clone()));
    let existing_production = existing_ctx.is_some_and(|c| c.production);
    let is_production = existing_production
        || resolved_env
            .as_deref()
            .is_some_and(|env| env.trim().eq_ignore_ascii_case("production"));

    let runtime_tls_insecure = cli.tls_insecure || args.persist_tls_insecure;
    let persisted_tls_insecure = args.persist_tls_insecure;

    if runtime_tls_insecure && is_production {
        return Err(CliError::Validation(format!(
            "refusing to disable TLS certificate verification for production context '{ctx_name}'"
        )));
    }
    if runtime_tls_insecure {
        emit_tls_insecure_warning(stderr);
    }

    let conn = ResolvedConnection {
        context_name: Some(ctx_name.clone()),
        server: server.clone(),
        token: token.clone(),
        auth_header: args.auth_header,
        tls_insecure: runtime_tls_insecure,
        allow_insecure_http: cli.allow_insecure_http,
        is_production,
    };
    let client = ControlPlaneClient::new(&conn)?;
    let verified = client.verify_login().await?;

    cfg.contexts.insert(
        ctx_name.clone(),
        ContextEntry {
            name: ctx_name.clone(),
            server: server.clone(),
            token,
            auth_header: args.auth_header,
            tls_insecure: persisted_tls_insecure,
            environment: resolved_env,
            production: is_production,
            updated_at: Utc::now(),
        },
    );
    cfg.current_context = Some(ctx_name.clone());
    save_config(&cfg_path, &cfg)?;

    let out = LoginOutput {
        context: ctx_name,
        server: redact_url_userinfo(&server),
        server_mode: verified.overview.server_mode,
        database_backend: verified.overview.database_backend,
        active_default_storage: verified.overview.active_default_storage,
        runtime_policy_version: verified.overview.runtime_policy_version,
        tls_insecure: persisted_tls_insecure,
    };

    match cli.output {
        OutputFormat::Json => write_json(stdout, &out)?,
        OutputFormat::Yaml => write_yaml(stdout, &out)?,
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(
                stdout,
                "Logged in to context '{}' ({}) [mode={}, db={}, storage={}]",
                out.context,
                out.server,
                out.server_mode,
                out.database_backend,
                out.active_default_storage
            )?;
        }
    }
    Ok(())
}

fn handle_context(
    cli: &Cli,
    args: &ContextArgs,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> CliResult<()> {
    check_local_tls_insecure_guard(cli, stderr)?;
    let cfg_path = resolve_config_path(cli.config.as_deref())?;
    let mut cfg = load_config(&cfg_path)?;

    match &args.action {
        ContextCommand::List => {
            let summaries: Vec<ContextSummary> = cfg
                .contexts
                .values()
                .map(|entry| ContextSummary {
                    name: entry.name.clone(),
                    current: cfg.current_context.as_deref() == Some(entry.name.as_str()),
                    server: redact_url_userinfo(&entry.server),
                    auth_header: entry.auth_header,
                    tls_insecure: entry.tls_insecure,
                    updated_at: entry.updated_at,
                })
                .collect();

            match cli.output {
                OutputFormat::Json => write_json(stdout, &summaries)?,
                OutputFormat::Yaml => write_yaml(stdout, &summaries)?,
                OutputFormat::Table | OutputFormat::Wide => {
                    if summaries.is_empty() {
                        writeln!(stdout, "No contexts configured.")?;
                    } else {
                        writeln!(
                            stdout,
                            "{:<2} {:<16} {:<36} {:<12} {:<8}",
                            "", "NAME", "SERVER", "AUTH", "INSECURE"
                        )?;
                        for item in &summaries {
                            let marker = if item.current { "*" } else { "" };
                            writeln!(
                                stdout,
                                "{:<2} {:<16} {:<36} {:<12} {:<8}",
                                marker,
                                item.name,
                                item.server,
                                item.auth_header.as_str(),
                                item.tls_insecure
                            )?;
                        }
                    }
                }
            }
            Ok(())
        }
        ContextCommand::Use { name } => {
            let name = name.trim();
            if !cfg.contexts.contains_key(name) {
                return Err(CliError::Config(format!("unknown context '{name}'")));
            }
            cfg.current_context = Some(name.to_string());
            save_config(&cfg_path, &cfg)?;

            let out = ContextMutationOutput {
                action: "use",
                context: name.to_string(),
                current_context: cfg.current_context.clone(),
            };
            match cli.output {
                OutputFormat::Json => write_json(stdout, &out)?,
                OutputFormat::Yaml => write_yaml(stdout, &out)?,
                OutputFormat::Table | OutputFormat::Wide => {
                    writeln!(stdout, "Switched to context '{name}'.")?;
                }
            }
            Ok(())
        }
        ContextCommand::Current => {
            let current = cfg.current_context.clone().ok_or_else(|| {
                CliError::Config(
                    "no current context is set; run `streamctl login` or `streamctl context use <name>`"
                        .to_string(),
                )
            })?;
            let out = CurrentContextOutput {
                current_context: current.clone(),
            };
            match cli.output {
                OutputFormat::Json => write_json(stdout, &out)?,
                OutputFormat::Yaml => write_yaml(stdout, &out)?,
                OutputFormat::Table | OutputFormat::Wide => {
                    writeln!(stdout, "{current}")?;
                }
            }
            Ok(())
        }
        ContextCommand::Delete { name } => {
            let name = name.trim();
            if cfg.contexts.remove(name).is_none() {
                return Err(CliError::Config(format!("unknown context '{name}'")));
            }
            if cfg.current_context.as_deref() == Some(name) {
                cfg.current_context = None;
            }
            save_config(&cfg_path, &cfg)?;

            let out = ContextMutationOutput {
                action: "delete",
                context: name.to_string(),
                current_context: cfg.current_context.clone(),
            };
            match cli.output {
                OutputFormat::Json => write_json(stdout, &out)?,
                OutputFormat::Yaml => write_yaml(stdout, &out)?,
                OutputFormat::Table | OutputFormat::Wide => {
                    writeln!(stdout, "Deleted context '{name}'.")?;
                }
            }
            Ok(())
        }
    }
}

pub(crate) fn write_json<T: Serialize>(out: &mut dyn Write, value: &T) -> CliResult<()> {
    let serialized = serde_json::to_string_pretty(value)
        .map_err(|err| CliError::Validation(format!("JSON serialization failed: {err}")))?;
    writeln!(out, "{serialized}")?;
    Ok(())
}

pub(crate) fn write_yaml<T: Serialize>(out: &mut dyn Write, value: &T) -> CliResult<()> {
    let serialized = serde_yaml::to_string(value)
        .map_err(|err| CliError::Validation(format!("YAML serialization failed: {err}")))?;
    write!(out, "{serialized}")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::get;
    use axum::{Json, Router};
    use chrono::Utc;
    use stream_core::{
        AdminOverviewSnapshot, JobQueueSummary, UploadBacklogSummary, VideoLibrarySummary,
    };
    use tempfile::TempDir;
    use tokio::net::TcpListener;

    #[derive(Clone)]
    struct MockAuthState {
        expected_token: String,
    }

    async fn mock_healthz() -> Json<serde_json::Value> {
        Json(serde_json::json!({ "status": "ok" }))
    }

    async fn mock_overview(
        State(state): State<MockAuthState>,
        headers: HeaderMap,
    ) -> Result<Json<AdminOverviewSnapshot>, (StatusCode, Json<serde_json::Value>)> {
        let ok = headers
            .get("x-admin-token")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|t| t.trim() == state.expected_token)
            || headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "))
                .is_some_and(|t| t.trim() == state.expected_token);

        if !ok {
            return Err((
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({
                    "error": "unauthorized",
                    "message": "bad token"
                })),
            ));
        }

        Ok(Json(AdminOverviewSnapshot {
            generated_at: Utc::now(),
            server_mode: "all-in-one".to_string(),
            database_backend: "sqlite".to_string(),
            active_default_storage: "local".to_string(),
            queue: JobQueueSummary::default(),
            uploads: UploadBacklogSummary::default(),
            videos: VideoLibrarySummary::default(),
            staging_pressure_active: false,
            cost_hints: Vec::new(),
            runtime_policy_version: Some(1),
            zombie_leases: 0,
            online_workers: 0,
            deletion_pending: 0,
            deletion_dead_letter: 0,
            outbox_pending: 0,
            outbox_failed: 0,
        }))
    }

    async fn spawn_server(expected_token: &str) -> String {
        let app = Router::new()
            .route("/healthz", get(mock_healthz))
            .route("/v1/admin/overview", get(mock_overview))
            .with_state(MockAuthState {
                expected_token: expected_token.to_string(),
            });
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve");
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn login_rejects_401_without_overwriting_saved_config_and_saves_on_200() {
        let server_url = spawn_server("correct-token").await;
        let dir = TempDir::new().expect("tempdir");
        let cfg_path = dir.path().join("config.toml");

        // Pre-seed a saved context so we verify failed login doesn't overwrite it.
        let mut initial = crate::config::ClientConfig {
            current_context: Some("existing".to_string()),
            ..Default::default()
        };
        initial.contexts.insert(
            "existing".to_string(),
            crate::config::ContextEntry {
                name: "existing".to_string(),
                server: "http://127.0.0.1:9999".to_string(),
                token: "old-token".to_string(),
                auth_header: AuthHeaderMode::Auto,
                tls_insecure: false,
                environment: None,
                production: false,
                updated_at: Utc::now(),
            },
        );
        save_config(&cfg_path, &initial).expect("seed config");

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut empty_in = std::io::empty();
        let code = run_cli_with_io(
            vec![
                "streamctl".into(),
                "--config".into(),
                cfg_path.as_os_str().to_os_string(),
                "login".into(),
                "--server".into(),
                server_url.clone().into(),
                "--token".into(),
                "invalid-token".into(),
                "--context".into(),
                "existing".into(),
            ],
            &mut empty_in,
            &mut stdout,
            &mut stderr,
        )
        .await;
        assert_eq!(code, 1, "401 login must exit non-zero");

        let after_fail = load_config(&cfg_path).expect("load config");
        assert_eq!(
            after_fail.contexts["existing"].token, "old-token",
            "failed login must not overwrite saved config"
        );

        // Now login via --token-stdin with the valid token into a new context `prod`.
        stdout.clear();
        stderr.clear();
        let mut token_in = std::io::Cursor::new(b"correct-token\n".to_vec());
        let ok_code = run_cli_with_io(
            vec![
                "streamctl".into(),
                "--config".into(),
                cfg_path.as_os_str().to_os_string(),
                "login".into(),
                "--server".into(),
                server_url.clone().into(),
                "--token-stdin".into(),
                "--context".into(),
                "prod".into(),
            ],
            &mut token_in,
            &mut stdout,
            &mut stderr,
        )
        .await;
        assert_eq!(
            ok_code,
            0,
            "valid login should succeed; stderr: {}",
            String::from_utf8_lossy(&stderr)
        );
        let out_str = String::from_utf8_lossy(&stdout);
        assert!(
            !out_str.contains("correct-token"),
            "login stdout must never leak token: {out_str}"
        );

        let after_ok = load_config(&cfg_path).expect("reload config");
        assert_eq!(after_ok.current_context.as_deref(), Some("prod"));
        assert_eq!(after_ok.contexts["prod"].server, server_url);
        assert_eq!(after_ok.contexts["prod"].token, "correct-token");
        assert_eq!(after_ok.contexts["existing"].token, "old-token");
    }

    #[tokio::test]
    async fn context_subcommands_list_use_current_and_delete() {
        let dir = TempDir::new().expect("tempdir");
        let cfg_path = dir.path().join("config.toml");

        let mut cfg = crate::config::ClientConfig {
            current_context: Some("dev".to_string()),
            ..Default::default()
        };
        cfg.contexts.insert(
            "dev".to_string(),
            ContextEntry {
                name: "dev".to_string(),
                server: "http://127.0.0.1:8080".to_string(),
                token: "secret-dev-tok".to_string(),
                auth_header: AuthHeaderMode::Auto,
                tls_insecure: false,
                environment: None,
                production: false,
                updated_at: Utc::now(),
            },
        );
        cfg.contexts.insert(
            "prod".to_string(),
            ContextEntry {
                name: "prod".to_string(),
                server: "https://stream.example.com".to_string(),
                token: "secret-prod-tok".to_string(),
                auth_header: AuthHeaderMode::Bearer,
                tls_insecure: false,
                environment: None,
                production: false,
                updated_at: Utc::now(),
            },
        );
        save_config(&cfg_path, &cfg).expect("save seed");

        // `context list -o json` must not leak tokens
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut empty_in = std::io::empty();
        let code = run_cli_with_io(
            vec![
                "streamctl".into(),
                "--config".into(),
                cfg_path.as_os_str().to_os_string(),
                "-o".into(),
                "json".into(),
                "context".into(),
                "list".into(),
            ],
            &mut empty_in,
            &mut stdout,
            &mut stderr,
        )
        .await;
        assert_eq!(code, 0);
        let list_json = String::from_utf8_lossy(&stdout);
        assert!(!list_json.contains("secret-dev-tok"));
        assert!(!list_json.contains("secret-prod-tok"));
        let parsed: serde_json::Value = serde_json::from_str(&list_json).expect("valid json");
        assert_eq!(parsed.as_array().map(Vec::len), Some(2));

        // `context use prod`
        stdout.clear();
        stderr.clear();
        let code = run_cli_with_io(
            vec![
                "streamctl".into(),
                "--config".into(),
                cfg_path.as_os_str().to_os_string(),
                "context".into(),
                "use".into(),
                "prod".into(),
            ],
            &mut empty_in,
            &mut stdout,
            &mut stderr,
        )
        .await;
        assert_eq!(code, 0);

        // `context current`
        stdout.clear();
        let code = run_cli_with_io(
            vec![
                "streamctl".into(),
                "--config".into(),
                cfg_path.as_os_str().to_os_string(),
                "context".into(),
                "current".into(),
            ],
            &mut empty_in,
            &mut stdout,
            &mut stderr,
        )
        .await;
        assert_eq!(code, 0);
        assert_eq!(String::from_utf8_lossy(&stdout).trim(), "prod");

        // `context use unknown` fails
        stderr.clear();
        let code = run_cli_with_io(
            vec![
                "streamctl".into(),
                "--config".into(),
                cfg_path.as_os_str().to_os_string(),
                "context".into(),
                "use".into(),
                "nope".into(),
            ],
            &mut empty_in,
            &mut stdout,
            &mut stderr,
        )
        .await;
        assert_eq!(code, 1);

        // `context delete prod` clears current_context
        stdout.clear();
        let code = run_cli_with_io(
            vec![
                "streamctl".into(),
                "--config".into(),
                cfg_path.as_os_str().to_os_string(),
                "context".into(),
                "delete".into(),
                "prod".into(),
            ],
            &mut empty_in,
            &mut stdout,
            &mut stderr,
        )
        .await;
        assert_eq!(code, 0);

        let reloaded = load_config(&cfg_path).expect("reload");
        assert_eq!(reloaded.current_context, None);
        assert!(!reloaded.contexts.contains_key("prod"));
    }

    #[tokio::test]
    async fn login_redacts_server_userinfo_in_output_and_enforces_token_file_perms() {
        let server_url = spawn_server("correct-token").await;
        let server_with_creds = server_url.replacen("http://", "http://alice:supersecretpass@", 1);
        let dir = TempDir::new().expect("tempdir");
        let cfg_path = dir.path().join("config.toml");
        let tok_file = dir.path().join("tok.secret");
        std::fs::write(&tok_file, "correct-token\n").unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tok_file, std::fs::Permissions::from_mode(0o644)).unwrap();
            let mut stdout = Vec::new();
            let mut stderr = Vec::new();
            let mut empty_in = std::io::empty();
            let code = run_cli_with_io(
                vec![
                    "streamctl".into(),
                    "--config".into(),
                    cfg_path.as_os_str().to_os_string(),
                    "--token-file".into(),
                    tok_file.as_os_str().to_os_string(),
                    "-o".into(),
                    "json".into(),
                    "login".into(),
                    "--server".into(),
                    server_with_creds.clone().into(),
                ],
                &mut empty_in,
                &mut stdout,
                &mut stderr,
            )
            .await;
            assert_eq!(code, 1);
            assert!(
                String::from_utf8_lossy(&stderr).contains("insecure permissions"),
                "expected insecure permissions error, got: {}",
                String::from_utf8_lossy(&stderr)
            );
            std::fs::set_permissions(&tok_file, std::fs::Permissions::from_mode(0o600)).unwrap();
        }

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut empty_in = std::io::empty();
        let code = run_cli_with_io(
            vec![
                "streamctl".into(),
                "--config".into(),
                cfg_path.as_os_str().to_os_string(),
                "--token-file".into(),
                tok_file.as_os_str().to_os_string(),
                "-o".into(),
                "json".into(),
                "login".into(),
                "--server".into(),
                server_with_creds.into(),
            ],
            &mut empty_in,
            &mut stdout,
            &mut stderr,
        )
        .await;
        assert_eq!(code, 0, "stderr: {}", String::from_utf8_lossy(&stderr));
        let out_str = String::from_utf8_lossy(&stdout);
        assert!(
            !out_str.contains("supersecretpass"),
            "LoginOutput leaked URL password: {out_str}"
        );
        assert!(
            !out_str.contains("alice:"),
            "LoginOutput leaked URL username: {out_str}"
        );
    }
}
