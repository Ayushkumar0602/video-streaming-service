//! Operational `streamctl` subcommands (`get`, `diff`, `apply`, `rollback`, `storage`, `jobs`, `audit`, `blueprint`).

use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use clap::{Args, Subcommand, ValueEnum};
use serde::Serialize;
use stream_core::{
    AdminJobRecord, AdminOverviewSnapshot, AuditEvent, ManifestResource, PlaybackProbeReport,
    RuntimePolicySnapshot, StorageProfileSummary, StorageRuntimeStatus,
};

use crate::blueprints::{
    render_multi_infra_blueprint, render_observability_bundle, render_storage_profile_blueprint,
    LocalBlueprintParams,
};
use crate::client::{
    ApiKeyView, AuthPolicyView, BlueprintOptions, ControlPlaneClient, CreateApiKeyPayload,
    CreateApiKeyResponse, ManifestApplyResponse, ManifestBatchOptions, ManifestBatchResponse,
    ManifestRevisionSummary, RevokeApiKeyResponse, StorageTestResponse, UpdateAuthPolicyPayload,
    WhoAmIResponse,
};
use crate::config::{read_secret_file, redact_url_userinfo, resolve_effective_connection};
use crate::error::{CliError, CliResult};
use crate::loader::{
    load_manifest_inputs_with_options, LoadedManifestBundle, ManifestLoadOptions,
    MAX_MANIFEST_FILE_BYTES,
};
use crate::{
    check_local_tls_insecure_guard, emit_tls_insecure_warning, resolve_cli_token, write_json,
    write_yaml, Cli, OutputFormat,
};

static ATOMIC_WRITE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Arguments for `streamctl get`.
#[derive(Debug, Args)]
pub struct GetArgs {
    #[command(subcommand)]
    pub resource: GetResource,
}

/// Inspectable cluster resources under `streamctl get`.
#[derive(Debug, Subcommand)]
pub enum GetResource {
    /// Fetch cluster overview (mode, DB, active storage, queue depths, staging pressure, cost hints).
    Overview,
    /// Export the currently active redacted platform manifest.
    Manifest,
    /// List immutable platform manifest revisions.
    Revisions,
    /// List configured storage profiles.
    Storage,
    /// List recent transcode jobs.
    Jobs(JobsListArgs),
    /// Fetch active hot-reloadable runtime policy.
    RuntimePolicy,
}

/// Shared list filter arguments for `get jobs` and `jobs list`.
#[derive(Debug, Args, Clone)]
pub struct JobsListArgs {
    /// Filter by job status (`queued`, `running`, `completed`, `failed`, `cancelled`).
    #[arg(long)]
    pub status: Option<String>,

    /// Maximum number of jobs to return (1..=200).
    #[arg(long)]
    pub limit: Option<u32>,
}

/// Arguments for `streamctl diff`.
#[derive(Debug, Args)]
pub struct DiffArgs {
    /// Manifest file, directory, or `-` for stdin (repeatable).
    #[arg(short = 'f', long = "file", required = true, value_name = "PATH")]
    pub files: Vec<PathBuf>,

    /// Recursively walk directories for `.yaml`, `.yml`, and `.json` manifests.
    #[arg(short = 'R', long = "recursive")]
    pub recursive: bool,

    /// Exit with code 2 when drift exists, 0 when in sync, 1 on error.
    #[arg(long)]
    pub exit_code: bool,

    /// Include prune drift preview for unmanaged global storage profiles.
    #[arg(long)]
    pub prune: bool,

    /// Allow private/loopback URLs during client-side manifest validation.
    #[arg(long)]
    pub allow_private_urls: bool,

    /// Explicitly allow interpolating non-`STREAM_MANIFEST_*` environment variable names.
    #[arg(long = "allow-env", value_name = "VAR")]
    pub allow_env: Vec<String>,

    /// Permit `--allow-env` on restricted secret/runtime env vars (`*_SECRET`, `*_TOKEN`, `*_PASSWORD`, `STREAM_MASTER_KEY`, `STREAM_DATABASE__URL`).
    #[arg(long = "allow-secret-env")]
    pub allow_secret_env: bool,
}

/// Arguments for `streamctl apply`.
#[derive(Debug, Args)]
pub struct ApplyArgs {
    /// Manifest file, directory, or `-` for stdin (repeatable).
    #[arg(short = 'f', long = "file", required = true, value_name = "PATH")]
    pub files: Vec<PathBuf>,

    /// Recursively walk directories for `.yaml`, `.yml`, and `.json` manifests.
    #[arg(short = 'R', long = "recursive")]
    pub recursive: bool,

    /// Delete global storage profiles not present in the submitted manifests.
    #[arg(long)]
    pub prune: bool,

    /// Force pruning even when active non-deleted videos still reference the profile.
    #[arg(long)]
    pub force_prune: bool,

    /// Confirm destructive mutations (required with `--prune`).
    #[arg(short = 'y', long = "yes")]
    pub yes: bool,

    /// Allow private/loopback URLs during client-side manifest validation.
    #[arg(long)]
    pub allow_private_urls: bool,

    /// Explicitly allow interpolating non-`STREAM_MANIFEST_*` environment variable names.
    #[arg(long = "allow-env", value_name = "VAR")]
    pub allow_env: Vec<String>,

    /// Permit `--allow-env` on restricted secret/runtime env vars (`*_SECRET`, `*_TOKEN`, `*_PASSWORD`, `STREAM_MASTER_KEY`, `STREAM_DATABASE__URL`).
    #[arg(long = "allow-secret-env")]
    pub allow_secret_env: bool,

    /// Guard apply against concurrent edits by requiring this active manifest revision version.
    #[arg(long, value_name = "VERSION")]
    pub expected_revision: Option<i64>,
}

/// Arguments for `streamctl rollback`.
#[derive(Debug, Args)]
pub struct RollbackArgs {
    /// Target immutable manifest revision version to promote.
    pub version: i64,

    /// Skip confirmation prompt (accepted for scripting consistency).
    #[arg(short = 'y', long = "yes")]
    pub yes: bool,
}

/// Arguments for `streamctl storage`.
#[derive(Debug, Args)]
pub struct StorageArgs {
    #[command(subcommand)]
    pub action: StorageCommand,
}

/// Storage profile subcommands.
#[derive(Debug, Subcommand)]
pub enum StorageCommand {
    /// List configured storage profiles (alias for `get storage`).
    List,
    /// Show active runtime storage status.
    Status,
    /// Run a Put/Get/Delete connectivity probe on a saved profile ID or `-f <profile.yaml>`.
    Test(StorageTestArgs),
    /// Verify direct browser playback (CORS OPTIONS + GET Range bytes=0-15) on a storage profile.
    VerifyPlayback(VerifyPlaybackArgs),
    /// Set the active global default upload target (`local` or profile ID).
    SetDefault {
        /// Profile ID (or `local`) to make default.
        id: String,
    },
}

/// Arguments for `streamctl storage test`.
#[derive(Debug, Args)]
pub struct StorageTestArgs {
    /// Saved storage profile ID to probe (omit when testing an unsaved profile via `-f`).
    pub id: Option<String>,

    /// Optional manifest file containing a `StorageProfile` to test without persisting.
    #[arg(short = 'f', long = "file", value_name = "PATH")]
    pub file: Option<PathBuf>,

    /// Allow private/loopback URLs during client-side manifest validation.
    #[arg(long)]
    pub allow_private_urls: bool,

    /// Explicitly allow interpolating non-`STREAM_MANIFEST_*` environment variable names.
    #[arg(long = "allow-env", value_name = "VAR")]
    pub allow_env: Vec<String>,

    /// Permit `--allow-env` on restricted secret/runtime env vars (`*_SECRET`, `*_TOKEN`, `*_PASSWORD`, `STREAM_MASTER_KEY`, `STREAM_DATABASE__URL`).
    #[arg(long = "allow-secret-env")]
    pub allow_secret_env: bool,
}

/// Arguments for `streamctl storage verify-playback`.
#[derive(Debug, Args)]
pub struct VerifyPlaybackArgs {
    /// Storage profile ID (or `local`) to probe.
    pub id: String,

    /// Browser Origin header to send during CORS preflight and range check.
    #[arg(long)]
    pub origin: Option<String>,
}

/// Arguments for `streamctl jobs`.
#[derive(Debug, Args)]
pub struct JobsArgs {
    #[command(subcommand)]
    pub action: JobsCommand,
}

/// Job inspection and control subcommands.
#[derive(Debug, Subcommand)]
pub enum JobsCommand {
    /// List recent transcode jobs (alias for `get jobs`).
    List(JobsListArgs),
    /// Watch jobs or a specific job ID with backoff on transient errors (Ctrl-C to exit).
    Watch(JobsWatchArgs),
    /// Retry a `failed` or `cancelled` transcode job.
    Retry {
        /// Job ID to retry.
        job_id: String,
    },
    /// Cancel a `queued` or `running` transcode job.
    Cancel {
        /// Job ID to cancel.
        job_id: String,
    },
}

/// Arguments for `streamctl jobs watch`.
#[derive(Debug, Args)]
pub struct JobsWatchArgs {
    /// Optional job ID to watch until it reaches `completed`, `failed`, or `cancelled`.
    pub job_id: Option<String>,

    /// Poll interval in milliseconds.
    #[arg(long, default_value_t = 1500)]
    pub interval_ms: u64,

    /// Filter by status when watching all jobs.
    #[arg(long)]
    pub status: Option<String>,

    /// Maximum number of jobs per poll when watching all jobs.
    #[arg(long)]
    pub limit: Option<u32>,
}

/// Arguments for `streamctl audit`.
#[derive(Debug, Args)]
pub struct AuditArgs {
    /// Maximum number of recent audit events to return (1..=500).
    #[arg(long, default_value_t = 50)]
    pub limit: u32,
}

/// Arguments for `streamctl auth`.
#[derive(Debug, Args)]
pub struct AuthArgs {
    #[command(subcommand)]
    pub action: AuthCommand,
}

/// Access-control & RBAC subcommands.
#[derive(Debug, Subcommand)]
pub enum AuthCommand {
    /// Show caller identity, active auth mode, roles, and effective permissions.
    Whoami,
    /// Show active authentication and playback security policy.
    Status,
    /// Update active authentication mode and playback security policy.
    SetPolicy(SetAuthPolicyArgs),
    /// Manage dynamic RBAC API keys.
    Keys(AuthKeysArgs),
}

/// Arguments for `streamctl auth set-policy`.
#[derive(Debug, Args)]
pub struct SetAuthPolicyArgs {
    /// Auth mode: `disabled`, `api_key`, `jwt`, or `oidc`.
    #[arg(long)]
    pub mode: String,
    /// Allow public unauthenticated streaming (when false, requires auth or playback token).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub allow_public_streams: bool,
    /// Default playback token TTL in seconds.
    #[arg(long, default_value_t = 3600)]
    pub playback_token_ttl_secs: u64,
    #[arg(long)]
    pub jwt_issuer: Option<String>,
    #[arg(long)]
    pub jwt_audience: Option<String>,
    #[arg(long)]
    pub oidc_jwks_uri: Option<String>,
    #[arg(long)]
    pub oidc_tenant_claim: Option<String>,
    #[arg(long)]
    pub jwt_hs256_secret: Option<String>,
    /// Read JWT HS256 signing secret from file instead of CLI argv.
    #[arg(long, value_name = "PATH")]
    pub jwt_hs256_secret_file: Option<PathBuf>,
    #[arg(long)]
    pub playback_signing_secret: Option<String>,
    /// Read playback signing secret from file instead of CLI argv.
    #[arg(long, value_name = "PATH")]
    pub playback_signing_secret_file: Option<PathBuf>,
}

/// Arguments for `streamctl auth keys`.
#[derive(Debug, Args)]
pub struct AuthKeysArgs {
    #[command(subcommand)]
    pub action: AuthKeysCommand,
}

/// Subcommands under `streamctl auth keys`.
#[derive(Debug, Subcommand)]
pub enum AuthKeysCommand {
    /// List dynamic API keys (never shows secrets or hashes).
    List,
    /// Create a new scoped RBAC API key (prints secret once).
    Create {
        #[arg(long)]
        name: String,
        #[arg(long = "role", value_name = "ROLE", required = true)]
        roles: Vec<String>,
        #[arg(long)]
        tenant: Option<String>,
        #[arg(long)]
        ttl_days: Option<u32>,
    },
    /// Revoke an active dynamic API key immediately.
    Revoke {
        /// API key ID to revoke.
        id: String,
    },
}

/// Supported deployment blueprint targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BlueprintTargetArg {
    Env,
    #[value(name = "docker-compose")]
    DockerCompose,
    #[value(name = "k8s-scaledjob")]
    K8sScaledJob,
    #[value(name = "ecs-fargate")]
    EcsFargate,
    Systemd,
    #[value(name = "three-plane-ecs")]
    ThreePlaneEcs,
    #[value(name = "three-plane-eks")]
    ThreePlaneEks,
    #[value(name = "three-plane-compose")]
    ThreePlaneCompose,
    #[value(name = "external-custom-worker")]
    ExternalCustomWorker,
    Observability,
    #[value(name = "storage-profile")]
    StorageProfile,
    #[value(name = "ec2-ecs")]
    Ec2Ecs,
    #[value(name = "eks-multi-cluster")]
    EksMultiCluster,
    #[value(name = "ec2-lambda-http")]
    Ec2LambdaHttp,
    #[value(name = "ec2-compose")]
    Ec2Compose,
}

impl BlueprintTargetArg {
    fn as_str(self) -> &'static str {
        match self {
            Self::Env => "env",
            Self::DockerCompose => "docker-compose",
            Self::K8sScaledJob => "k8s-scaledjob",
            Self::EcsFargate => "ecs-fargate",
            Self::Systemd => "systemd",
            Self::ThreePlaneEcs => "three-plane-ecs",
            Self::ThreePlaneEks => "three-plane-eks",
            Self::ThreePlaneCompose => "three-plane-compose",
            Self::ExternalCustomWorker => "external-custom-worker",
            Self::Observability => "observability",
            Self::StorageProfile => "storage-profile",
            Self::Ec2Ecs => "ec2-ecs",
            Self::EksMultiCluster => "eks-multi-cluster",
            Self::Ec2LambdaHttp => "ec2-lambda-http",
            Self::Ec2Compose => "ec2-compose",
        }
    }

    fn is_local_bundle(self) -> bool {
        matches!(
            self,
            Self::Observability
                | Self::StorageProfile
                | Self::Ec2Ecs
                | Self::EksMultiCluster
                | Self::Ec2LambdaHttp
                | Self::Ec2Compose
        )
    }
}

/// Database backend override for blueprint generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BlueprintDbArg {
    Postgres,
    Sqlite,
}

impl BlueprintDbArg {
    fn as_str(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::Sqlite => "sqlite",
        }
    }
}

/// Topology override for blueprint generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BlueprintTopologyArg {
    Split,
    All,
}

impl BlueprintTopologyArg {
    fn as_str(self) -> &'static str {
        match self {
            Self::Split => "split",
            Self::All => "all",
        }
    }
}

/// Worker execution mode override for blueprint generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BlueprintWorkerModeArg {
    #[value(name = "worker-once")]
    WorkerOnce,
    Worker,
}

impl BlueprintWorkerModeArg {
    fn as_str(self) -> &'static str {
        match self {
            Self::WorkerOnce => "worker-once",
            Self::Worker => "worker",
        }
    }
}

/// Arguments for `streamctl blueprint`.
#[derive(Debug, Args)]
pub struct BlueprintArgs {
    /// Target blueprint format.
    #[arg(value_enum)]
    pub target: BlueprintTargetArg,

    /// Database backend (`postgres` or `sqlite`).
    #[arg(long, value_enum)]
    pub db: Option<BlueprintDbArg>,

    /// Deployment topology (`split` or `all`).
    #[arg(long, value_enum)]
    pub topology: Option<BlueprintTopologyArg>,

    /// Worker mode (`worker-once` or `worker`).
    #[arg(long = "worker-mode", value_enum)]
    pub worker_mode: Option<BlueprintWorkerModeArg>,

    /// Override control-plane container image reference.
    #[arg(long = "api-image")]
    pub api_image: Option<String>,

    /// Override playback-plane container image reference.
    #[arg(long = "playback-image")]
    pub playback_image: Option<String>,

    /// Override worker container image reference.
    #[arg(long = "worker-image")]
    pub worker_image: Option<String>,

    /// Write rendered blueprint content atomically to a file instead of stdout.
    #[arg(long = "out", alias = "output-file", value_name = "PATH")]
    pub out_file: Option<PathBuf>,

    /// Sub-target for observability blueprints (`compose` or `k8s`).
    #[arg(long = "target", value_name = "SUB_TARGET")]
    pub sub_target: Option<String>,

    /// Directory to write multi-file blueprint bundles (e.g., Prometheus + Grafana stack).
    #[arg(long = "out-dir", value_name = "DIR")]
    pub out_dir: Option<PathBuf>,

    /// Prometheus scrape interval override (default: `15s`).
    #[arg(long = "scrape-interval")]
    pub scrape_interval: Option<String>,

    /// Control-plane metrics scrape target host:port (default: `control-plane:9090`).
    #[arg(long = "api-target")]
    pub api_target: Option<String>,

    /// Worker metrics scrape target host:port (default: `worker:9091`).
    #[arg(long = "worker-target")]
    pub worker_target: Option<String>,

    /// Storage provider for `storage-profile` blueprint (`s3`, `r2`, `minio`, `gcs`, `azblob`, `local`).
    #[arg(long)]
    pub provider: Option<String>,

    /// Storage profile identifier for `storage-profile` blueprint.
    #[arg(long)]
    pub id: Option<String>,
}

#[derive(Debug, Serialize)]
struct BlueprintWriteOutput {
    target: String,
    output_file: String,
    bytes: usize,
    topology: String,
    db: String,
    worker_mode: String,
}

fn build_client(cli: &Cli, stderr: &mut dyn Write) -> CliResult<ControlPlaneClient> {
    let token_override = resolve_cli_token(cli)?;
    let mut conn = resolve_effective_connection(
        cli.config.as_deref(),
        cli.context.as_deref(),
        cli.server.as_deref(),
        token_override.as_deref(),
    )?;
    if cli.tls_insecure {
        conn.tls_insecure = true;
    }
    if cli.allow_insecure_http {
        conn.allow_insecure_http = true;
    }
    if conn.tls_insecure && conn.is_production {
        let ctx_label = conn.context_name.as_deref().unwrap_or("production");
        return Err(CliError::Validation(format!(
            "refusing to disable TLS certificate verification for production context '{ctx_label}'"
        )));
    }
    if conn.tls_insecure {
        emit_tls_insecure_warning(stderr);
    }
    if cli.verbose {
        let ctx_label = conn.context_name.as_deref().unwrap_or("<ephemeral>");
        let _ = writeln!(
            stderr,
            "[streamctl] target={} context={} auth={}",
            redact_url_userinfo(&conn.server),
            ctx_label,
            conn.auth_header.as_str()
        );
    }
    ControlPlaneClient::new(&conn)
}

#[allow(clippy::too_many_arguments)]
fn load_bundle_from_args(
    files: &[PathBuf],
    recursive: bool,
    allow_private_urls: bool,
    allow_env: &[String],
    allow_secret_env: bool,
    stdin: &mut dyn Read,
    verbose: bool,
    stderr: &mut dyn Write,
) -> CliResult<LoadedManifestBundle> {
    let stdin_content = if files.iter().any(|p| p == Path::new("-")) {
        let mut raw_bytes = Vec::new();
        std::io::Read::take(&mut *stdin, MAX_MANIFEST_FILE_BYTES + 1)
            .read_to_end(&mut raw_bytes)?;
        if raw_bytes.len() as u64 > MAX_MANIFEST_FILE_BYTES {
            return Err(CliError::Validation(format!(
                "<stdin>: manifest exceeds maximum allowed size of {} bytes",
                MAX_MANIFEST_FILE_BYTES
            )));
        }
        let buf = String::from_utf8(raw_bytes).map_err(|err| {
            CliError::Validation(format!(
                "<stdin>: manifest stream is not valid UTF-8: {err}"
            ))
        })?;
        Some(buf)
    } else {
        None
    };

    let bundle = load_manifest_inputs_with_options(
        files,
        &ManifestLoadOptions {
            recursive,
            allow_private_urls,
            env_allowlist: allow_env.to_vec(),
            allow_secret_env,
        },
        stdin_content.as_deref(),
        |key| std::env::var(key).ok(),
    )?;

    if verbose {
        // Never print `bundle.to_batch_yaml()` which contains plaintext env secrets!
        let _ = writeln!(
            stderr,
            "[streamctl] loaded {} resource(s) from {} source(s): {}",
            bundle.resources.len(),
            bundle.source_files.len(),
            bundle.source_files.join(", ")
        );
    }

    Ok(bundle)
}

pub(crate) async fn handle_get(
    cli: &Cli,
    args: &GetArgs,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> CliResult<()> {
    let client = build_client(cli, stderr)?;
    match &args.resource {
        GetResource::Overview => {
            let snapshot = client.get_overview().await?;
            render_overview(cli.output, &snapshot, stdout)
        }
        GetResource::Manifest => match cli.output {
            OutputFormat::Json => {
                let manifest = client.get_manifest_json().await?;
                write_json(stdout, &manifest)
            }
            OutputFormat::Yaml | OutputFormat::Table | OutputFormat::Wide => {
                let yaml = client.get_manifest_yaml().await?;
                write!(stdout, "{yaml}")?;
                if !yaml.ends_with('\n') {
                    writeln!(stdout)?;
                }
                Ok(())
            }
        },
        GetResource::Revisions => {
            let revisions = client.get_revisions().await?;
            render_revisions(cli.output, &revisions, stdout)
        }
        GetResource::Storage => {
            let profiles = client.list_storage_profiles().await?;
            render_storage_profiles(cli.output, &profiles, stdout)
        }
        GetResource::Jobs(list_args) => {
            let jobs = client
                .list_jobs(list_args.status.as_deref(), list_args.limit)
                .await?;
            render_jobs(cli.output, &jobs, stdout)
        }
        GetResource::RuntimePolicy => {
            let policy = client.get_runtime_policy().await?;
            render_runtime_policy(cli.output, &policy, stdout)
        }
    }
}

pub(crate) async fn handle_diff(
    cli: &Cli,
    args: &DiffArgs,
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> CliResult<()> {
    let client = build_client(cli, stderr)?;
    let bundle = load_bundle_from_args(
        &args.files,
        args.recursive,
        args.allow_private_urls,
        &args.allow_env,
        args.allow_secret_env,
        stdin,
        cli.verbose,
        stderr,
    )?;

    let batch_yaml = bundle.to_batch_yaml()?;
    let resp = client
        .batch_manifests(
            &batch_yaml,
            ManifestBatchOptions {
                dry_run: true,
                prune: args.prune,
                force_prune: false,
                expected_revision: None,
            },
        )
        .await?;

    render_batch_response(cli.output, &resp, "Diff Preview", stdout)?;

    if args.exit_code && has_effective_drift(&resp.diff_summary) {
        return Err(CliError::DiffDrift);
    }
    Ok(())
}

pub(crate) async fn handle_apply(
    cli: &Cli,
    args: &ApplyArgs,
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> CliResult<()> {
    if args.prune && !args.yes {
        return Err(CliError::Validation(
            "--prune deletes unmanaged global storage profiles; pass `--yes` to confirm"
                .to_string(),
        ));
    }

    let client = build_client(cli, stderr)?;
    if let Some(expected) = args.expected_revision {
        let revisions = client.get_revisions().await?;
        let current = revisions
            .iter()
            .find(|r| r.status == "active")
            .or_else(|| revisions.first())
            .map_or(0, |r| r.version);
        if current != expected {
            return Err(CliError::Validation(format!(
                "manifest revision mismatch: expected revision {expected}, active cluster revision is {current}"
            )));
        }
    }
    let bundle = load_bundle_from_args(
        &args.files,
        args.recursive,
        args.allow_private_urls,
        &args.allow_env,
        args.allow_secret_env,
        stdin,
        cli.verbose,
        stderr,
    )?;

    let batch_yaml = bundle.to_batch_yaml()?;
    let preview = client
        .batch_manifests(
            &batch_yaml,
            ManifestBatchOptions {
                dry_run: true,
                prune: args.prune,
                force_prune: args.force_prune,
                expected_revision: args.expected_revision,
            },
        )
        .await?;

    if matches!(cli.output, OutputFormat::Table | OutputFormat::Wide) {
        writeln!(stdout, "Dry-run diff preview:")?;
        for line in &preview.diff_summary {
            writeln!(stdout, "  - {line}")?;
        }
        for warn in &preview.warnings {
            writeln!(stdout, "warning: {warn}")?;
        }
    }

    let applied = client
        .batch_manifests(
            &batch_yaml,
            ManifestBatchOptions {
                dry_run: false,
                prune: args.prune,
                force_prune: args.force_prune,
                expected_revision: args.expected_revision,
            },
        )
        .await?;

    render_batch_response(cli.output, &applied, "Applied", stdout)
}

pub(crate) async fn handle_rollback(
    cli: &Cli,
    args: &RollbackArgs,
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> CliResult<()> {
    if !args.yes {
        let _ = write!(
            stderr,
            "Confirm rollback to manifest revision {}? [y/N]: ",
            args.version
        );
        let _ = stderr.flush();
        let mut answer = String::new();
        BufReader::new(std::io::Read::take(&mut *stdin, 256)).read_line(&mut answer)?;
        let confirmed = matches!(
            answer
                .lines()
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase()
                .as_str(),
            "y" | "yes"
        );
        if !confirmed {
            return Err(CliError::Validation(
                "rollback aborted: pass `--yes` or answer 'yes' to confirm".to_string(),
            ));
        }
    }
    let client = build_client(cli, stderr)?;
    let resp = client.rollback_manifest(args.version).await?;
    render_apply_response(cli.output, &resp, stdout)
}

pub(crate) async fn handle_storage(
    cli: &Cli,
    args: &StorageArgs,
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> CliResult<()> {
    let client = build_client(cli, stderr)?;
    match &args.action {
        StorageCommand::List => {
            let profiles = client.list_storage_profiles().await?;
            render_storage_profiles(cli.output, &profiles, stdout)
        }
        StorageCommand::Status => {
            let status = client.get_storage_status().await?;
            render_storage_status(cli.output, &status, stdout)
        }
        StorageCommand::Test(test_args) => {
            let resp = if let Some(ref file_path) = test_args.file {
                let bundle = load_bundle_from_args(
                    std::slice::from_ref(file_path),
                    false,
                    test_args.allow_private_urls,
                    &test_args.allow_env,
                    test_args.allow_secret_env,
                    stdin,
                    cli.verbose,
                    stderr,
                )?;
                let profiles: Vec<_> = bundle
                    .resources
                    .iter()
                    .filter_map(|r| match r {
                        ManifestResource::StorageProfile(sp) => Some(&sp.spec),
                        _ => None,
                    })
                    .collect();
                let target = if let Some(ref wanted_id) = test_args.id {
                    profiles
                        .into_iter()
                        .find(|p| p.id.eq_ignore_ascii_case(wanted_id.trim()))
                        .ok_or_else(|| {
                            CliError::Validation(format!(
                                "storage profile '{}' not found in '{}'",
                                wanted_id,
                                file_path.display()
                            ))
                        })?
                } else if profiles.len() == 1 {
                    profiles[0]
                } else {
                    return Err(CliError::Validation(format!(
                        "expected exactly 1 StorageProfile in '{}' (or specify `<id>`), found {}",
                        file_path.display(),
                        profiles.len()
                    )));
                };
                client.test_storage_profile_spec(target).await?
            } else if let Some(ref id) = test_args.id {
                client.test_saved_storage_profile(id).await?
            } else {
                return Err(CliError::Validation(
                    "provide a saved storage profile `<id>` or `-f <profile.yaml>`".to_string(),
                ));
            };
            render_storage_test(cli.output, &resp, stdout)
        }
        StorageCommand::VerifyPlayback(vp_args) => {
            let report = client
                .verify_storage_playback(&vp_args.id, vp_args.origin.as_deref())
                .await?;
            render_playback_report(cli.output, &report, stdout)
        }
        StorageCommand::SetDefault { id } => {
            let trimmed = id.trim();
            if trimmed.eq_ignore_ascii_case("local") {
                let status = client.set_upload_target("local").await?;
                render_storage_status(cli.output, &status, stdout)
            } else {
                let summary = client.set_default_storage_profile(trimmed).await?;
                match cli.output {
                    OutputFormat::Json => write_json(stdout, &summary),
                    OutputFormat::Yaml => write_yaml(stdout, &summary),
                    OutputFormat::Table | OutputFormat::Wide => {
                        writeln!(
                            stdout,
                            "Active default storage profile set to '{}' (provider={}, version={}).",
                            summary.id, summary.provider, summary.version
                        )?;
                        Ok(())
                    }
                }
            }
        }
    }
}

pub(crate) async fn handle_jobs(
    cli: &Cli,
    args: &JobsArgs,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> CliResult<()> {
    let client = build_client(cli, stderr)?;
    match &args.action {
        JobsCommand::List(list_args) => {
            let jobs = client
                .list_jobs(list_args.status.as_deref(), list_args.limit)
                .await?;
            render_jobs(cli.output, &jobs, stdout)
        }
        JobsCommand::Retry { job_id } => {
            let job = client.retry_job(job_id).await?;
            render_single_job(cli.output, &job, "Retried", stdout)
        }
        JobsCommand::Cancel { job_id } => {
            let job = client.cancel_job(job_id).await?;
            render_single_job(cli.output, &job, "Cancelled", stdout)
        }
        JobsCommand::Watch(watch_args) => {
            watch_jobs(&client, cli.output, watch_args, stdout, stderr).await
        }
    }
}

async fn watch_jobs(
    client: &ControlPlaneClient,
    output: OutputFormat,
    args: &JobsWatchArgs,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> CliResult<()> {
    let base_interval = Duration::from_millis(args.interval_ms.max(50));
    let mut backoff = Duration::from_secs(1);
    let max_backoff = Duration::from_secs(8);
    let mut last_snapshot: Option<String> = None;

    loop {
        let poll_res = if args.job_id.is_some() {
            client.list_jobs(None, Some(200)).await
        } else {
            client.list_jobs(args.status.as_deref(), args.limit).await
        };

        let delay = match poll_res {
            Ok(jobs) => {
                backoff = Duration::from_secs(1);
                if let Some(ref target_id) = args.job_id {
                    let found = jobs.into_iter().find(|j| j.job_id == target_id.trim());
                    if let Some(job) = found {
                        let is_terminal =
                            matches!(job.status.as_str(), "completed" | "failed" | "cancelled");
                        let key =
                            format!("{}:{}:{:?}", job.status, job.progress_pct, job.stage_detail);
                        if is_terminal {
                            render_single_job(output, &job, "Job", stdout)?;
                            return Ok(());
                        }
                        if matches!(output, OutputFormat::Table | OutputFormat::Wide)
                            && last_snapshot.as_deref() != Some(&key)
                        {
                            writeln!(
                                stdout,
                                "[{}] job={} video={} status={} progress={}% stage={}",
                                job.updated_at.format("%H:%M:%S"),
                                job.job_id,
                                job.video_id,
                                job.status,
                                job.progress_pct,
                                job.stage_detail.as_deref().unwrap_or("-")
                            )?;
                            let _ = stdout.flush();
                            last_snapshot = Some(key);
                        }
                    } else if matches!(output, OutputFormat::Table | OutputFormat::Wide)
                        && last_snapshot.as_deref() != Some("<not-found>")
                    {
                        writeln!(stdout, "Waiting for job '{}'...", target_id.trim())?;
                        let _ = stdout.flush();
                        last_snapshot = Some("<not-found>".to_string());
                    }
                } else {
                    render_jobs(output, &jobs, stdout)?;
                    let _ = stdout.flush();
                }
                base_interval
            }
            Err(err) if is_transient_watch_error(&err) => {
                let _ = writeln!(
                    stderr,
                    "[streamctl] transient error polling jobs ({err}); retrying in {}s",
                    backoff.as_secs()
                );
                let current = backoff;
                backoff = (backoff * 2).min(max_backoff);
                current
            }
            Err(err) => return Err(err),
        };

        tokio::select! {
            ctrl = tokio::signal::ctrl_c() => {
                let _ = ctrl;
                return Ok(());
            }
            _ = tokio::time::sleep(delay) => {}
        }
    }
}

fn is_transient_watch_error(err: &CliError) -> bool {
    match err {
        CliError::Network(_) => true,
        CliError::Api { status, .. } => *status >= 500,
        _ => false,
    }
}

pub(crate) async fn handle_audit(
    cli: &Cli,
    args: &AuditArgs,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> CliResult<()> {
    let client = build_client(cli, stderr)?;
    let events = client.list_audit_events(args.limit).await?;
    render_audit_events(cli.output, &events, stdout)
}

pub(crate) async fn handle_blueprint(
    cli: &Cli,
    args: &BlueprintArgs,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> CliResult<()> {
    if args.target.is_local_bundle() {
        check_local_tls_insecure_guard(cli, stderr)?;
        let defaults = LocalBlueprintParams::default();
        let params = LocalBlueprintParams {
            api_image: args.api_image.clone().unwrap_or(defaults.api_image),
            worker_image: args.worker_image.clone().unwrap_or(defaults.worker_image),
            scrape_interval: args
                .scrape_interval
                .clone()
                .unwrap_or(defaults.scrape_interval),
            api_target: args.api_target.clone().unwrap_or(defaults.api_target),
            worker_target: args.worker_target.clone().unwrap_or(defaults.worker_target),
            storage_provider: args.provider.clone().unwrap_or(defaults.storage_provider),
            storage_id: args.id.clone().unwrap_or(defaults.storage_id),
        };
        let bundle = match args.target {
            BlueprintTargetArg::Observability => {
                let sub = args.sub_target.as_deref().unwrap_or("compose");
                render_observability_bundle(sub, &params)?
            }
            BlueprintTargetArg::StorageProfile => render_storage_profile_blueprint(&params)?,
            _ => render_multi_infra_blueprint(args.target.as_str(), &params)?,
        };

        if let Some(ref dir) = args.out_dir {
            for (rel_path, content) in &bundle.files {
                write_file_atomic(&dir.join(rel_path), content.as_bytes())?;
            }
            return match cli.output {
                OutputFormat::Json => write_json(stdout, &bundle),
                OutputFormat::Yaml => write_yaml(stdout, &bundle),
                OutputFormat::Table | OutputFormat::Wide => {
                    writeln!(
                        stdout,
                        "Wrote {} blueprint bundle ({} files) to '{}'",
                        bundle.target,
                        bundle.files.len(),
                        dir.display()
                    )?;
                    for rel_path in bundle.files.keys() {
                        writeln!(stdout, "  - {}", dir.join(rel_path).display())?;
                    }
                    Ok(())
                }
            };
        }

        if let Some(ref out_path) = args.out_file {
            write_file_atomic(out_path, bundle.content.as_bytes())?;
            let summary = BlueprintWriteOutput {
                target: bundle.target.clone(),
                output_file: out_path.display().to_string(),
                bytes: bundle.content.len(),
                topology: bundle.sub_target.clone(),
                db: "n/a".to_string(),
                worker_mode: "declarative".to_string(),
            };
            return match cli.output {
                OutputFormat::Json => write_json(stdout, &summary),
                OutputFormat::Yaml => write_yaml(stdout, &summary),
                OutputFormat::Table | OutputFormat::Wide => {
                    writeln!(
                        stdout,
                        "Wrote {} blueprint ({} bytes) to '{}'",
                        summary.target, summary.bytes, summary.output_file
                    )?;
                    Ok(())
                }
            };
        }

        return match cli.output {
            OutputFormat::Json => write_json(stdout, &bundle),
            OutputFormat::Yaml => write_yaml(stdout, &bundle),
            OutputFormat::Table | OutputFormat::Wide => {
                write!(stdout, "{}", bundle.content)?;
                if !bundle.content.ends_with('\n') {
                    writeln!(stdout)?;
                }
                Ok(())
            }
        };
    }

    let client = build_client(cli, stderr)?;
    let opts = BlueprintOptions {
        db: args.db.map(|d| d.as_str().to_string()),
        topology: args.topology.map(|t| t.as_str().to_string()),
        worker_mode: args.worker_mode.map(|w| w.as_str().to_string()),
        api_image: args.api_image.clone(),
        playback_image: args.playback_image.clone(),
        worker_image: args.worker_image.clone(),
    };
    let resp = client.get_blueprint(args.target.as_str(), &opts).await?;

    if let Some(ref out_path) = args.out_file {
        let restrict_perms =
            matches!(args.target, BlueprintTargetArg::Env) || is_sensitive_output_path(out_path);
        write_file_atomic_with_mode(out_path, resp.content.as_bytes(), restrict_perms)?;
        let summary = BlueprintWriteOutput {
            target: resp.target,
            output_file: out_path.display().to_string(),
            bytes: resp.content.len(),
            topology: resp.topology,
            db: resp.db,
            worker_mode: resp.worker_mode,
        };
        return match cli.output {
            OutputFormat::Json => write_json(stdout, &summary),
            OutputFormat::Yaml => write_yaml(stdout, &summary),
            OutputFormat::Table | OutputFormat::Wide => {
                writeln!(
                    stdout,
                    "Wrote {} blueprint ({} bytes) to '{}'",
                    summary.target, summary.bytes, summary.output_file
                )?;
                Ok(())
            }
        };
    }

    match cli.output {
        OutputFormat::Json => write_json(stdout, &resp),
        OutputFormat::Yaml => write_yaml(stdout, &resp),
        OutputFormat::Table | OutputFormat::Wide => {
            write!(stdout, "{}", resp.content)?;
            if !resp.content.ends_with('\n') {
                writeln!(stdout)?;
            }
            Ok(())
        }
    }
}

fn is_sensitive_output_path(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|name| name == ".env" || name.starts_with(".env.") || name.ends_with(".env"))
}

fn write_file_atomic(path: &Path, bytes: &[u8]) -> CliResult<()> {
    write_file_atomic_with_mode(path, bytes, is_sensitive_output_path(path))
}

fn write_file_atomic_with_mode(path: &Path, bytes: &[u8], mode_0600: bool) -> CliResult<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if !parent.exists() {
        fs::create_dir_all(parent)?;
    }

    let seq = ATOMIC_WRITE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        ".{}.tmp.{}.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("blueprint"),
        std::process::id(),
        seq
    );
    let tmp_path = parent.join(tmp_name);

    let res = (|| -> CliResult<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        if mode_0600 {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        #[cfg(unix)]
        if mode_0600 {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))?;
        }
        fs::rename(&tmp_path, path)?;
        Ok(())
    })();

    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    res
}

fn has_effective_drift(diff_summary: &[String]) -> bool {
    if diff_summary.is_empty() {
        return false;
    }
    !(diff_summary.len() == 1 && diff_summary[0] == "no effective configuration changes")
}

fn render_overview(
    format: OutputFormat,
    s: &AdminOverviewSnapshot,
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, s),
        OutputFormat::Yaml => write_yaml(out, s),
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(out, "Cluster Overview ({})", s.generated_at.to_rfc3339())?;
            writeln!(out, "  Mode:                  {}", s.server_mode)?;
            writeln!(out, "  Database:              {}", s.database_backend)?;
            writeln!(out, "  Active Storage:        {}", s.active_default_storage)?;
            writeln!(
                out,
                "  Runtime Policy Ver:    {}",
                s.runtime_policy_version
                    .map_or_else(|| "-".to_string(), |v| v.to_string())
            )?;
            writeln!(
                out,
                "  Staging Pressure:      {}",
                s.staging_pressure_active
            )?;
            writeln!(
                out,
                "  Queue:                 queued={} running={} failed={} completed={} cancelled={} active_leases={} oldest_queued_s={}",
                s.queue.queued,
                s.queue.running,
                s.queue.failed,
                s.queue.completed,
                s.queue.cancelled,
                s.queue.active_leases,
                s.queue
                    .oldest_queued_age_secs
                    .map_or_else(|| "-".to_string(), |v| v.to_string())
            )?;
            writeln!(
                out,
                "  Uploads:               active_sessions={} expired_uncleaned={}",
                s.uploads.active_sessions, s.uploads.expired_uncleaned
            )?;
            writeln!(
                out,
                "  Videos:                total={} ready={} processing={} failed={}",
                s.videos.total, s.videos.ready, s.videos.processing, s.videos.failed
            )?;
            if s.cost_hints.is_empty() {
                writeln!(out, "  Cost Hints:            none")?;
            } else {
                writeln!(out, "  Cost Hints ({}):", s.cost_hints.len())?;
                for hint in &s.cost_hints {
                    writeln!(
                        out,
                        "    - [{}] {}: {}",
                        hint.severity, hint.code, hint.message
                    )?;
                }
            }
            Ok(())
        }
    }
}

fn render_revisions(
    format: OutputFormat,
    revisions: &[ManifestRevisionSummary],
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, &revisions),
        OutputFormat::Yaml => write_yaml(out, &revisions),
        OutputFormat::Table | OutputFormat::Wide => {
            if revisions.is_empty() {
                writeln!(out, "No manifest revisions recorded.")?;
                return Ok(());
            }
            writeln!(
                out,
                "{:<8} {:<10} {:<18} {:<26} CHECKSUM",
                "VERSION", "STATUS", "APPLIED_BY", "APPLIED_AT"
            )?;
            for r in revisions {
                let checksum = if format == OutputFormat::Wide || r.checksum_sha256.len() <= 16 {
                    r.checksum_sha256.as_str()
                } else {
                    &r.checksum_sha256[..16]
                };
                writeln!(
                    out,
                    "{:<8} {:<10} {:<18} {:<26} {}",
                    r.version,
                    r.status,
                    r.applied_by.as_deref().unwrap_or("-"),
                    r.applied_at,
                    checksum
                )?;
            }
            Ok(())
        }
    }
}

fn render_storage_profiles(
    format: OutputFormat,
    profiles: &[StorageProfileSummary],
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, &profiles),
        OutputFormat::Yaml => write_yaml(out, &profiles),
        OutputFormat::Table => {
            if profiles.is_empty() {
                writeln!(out, "No storage profiles configured.")?;
                return Ok(());
            }
            writeln!(
                out,
                "{:<16} {:<8} {:<22} {:<8} {:<8} {:<8} TENANT",
                "ID", "PROVIDER", "BUCKET", "DEFAULT", "ENABLED", "VERSION"
            )?;
            for p in profiles {
                writeln!(
                    out,
                    "{:<16} {:<8} {:<22} {:<8} {:<8} {:<8} {}",
                    p.id,
                    p.provider,
                    p.bucket.as_deref().unwrap_or("-"),
                    p.is_default_upload,
                    p.enabled,
                    p.version,
                    p.tenant_id.as_deref().unwrap_or("global")
                )?;
            }
            Ok(())
        }
        OutputFormat::Wide => {
            if profiles.is_empty() {
                writeln!(out, "No storage profiles configured.")?;
                return Ok(());
            }
            writeln!(
                out,
                "{:<16} {:<8} {:<18} {:<7} {:<7} {:<4} {:<14} {:<10} {:<32} LAST_VERIFIED",
                "ID",
                "PROVIDER",
                "BUCKET",
                "DEFAULT",
                "ENABLED",
                "VER",
                "ACCESS_KEY",
                "DEL_RAW",
                "ENDPOINT"
            )?;
            for p in profiles {
                let verified = p
                    .last_verified_at
                    .map_or_else(|| "-".to_string(), |t| t.to_rfc3339());
                writeln!(
                    out,
                    "{:<16} {:<8} {:<18} {:<7} {:<7} {:<4} {:<14} {:<10} {:<32} {}",
                    p.id,
                    p.provider,
                    p.bucket.as_deref().unwrap_or("-"),
                    p.is_default_upload,
                    p.enabled,
                    p.version,
                    p.access_key_id_masked.as_deref().unwrap_or("-"),
                    p.delete_raw_after_ready,
                    p.endpoint.as_deref().unwrap_or("-"),
                    verified
                )?;
            }
            Ok(())
        }
    }
}

fn render_storage_status(
    format: OutputFormat,
    status: &StorageRuntimeStatus,
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, status),
        OutputFormat::Yaml => write_yaml(out, status),
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(out, "Default Backend:       {}", status.default_backend)?;
            writeln!(
                out,
                "Active Upload Target:  {}",
                status.active_upload_target
            )?;
            writeln!(
                out,
                "Available Targets:     {}",
                status.available_targets.join(", ")
            )?;
            writeln!(
                out,
                "Presigned Targets:     {}",
                if status.presigned_targets.is_empty() {
                    "-".to_string()
                } else {
                    status.presigned_targets.join(", ")
                }
            )?;
            Ok(())
        }
    }
}

fn render_storage_test(
    format: OutputFormat,
    resp: &StorageTestResponse,
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, resp),
        OutputFormat::Yaml => write_yaml(out, resp),
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(out, "{}", resp.message)?;
            writeln!(
                out,
                "  ok={} latency_ms={} bucket={} endpoint={}",
                resp.ok, resp.latency_ms, resp.bucket, resp.endpoint
            )?;
            Ok(())
        }
    }
}

fn render_playback_report(
    format: OutputFormat,
    report: &PlaybackProbeReport,
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, report),
        OutputFormat::Yaml => write_yaml(out, report),
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(
                out,
                "Playback Probe [profile={}]: ok={} delivery_mode={} presign_ok={}",
                report.profile_id, report.ok, report.delivery_mode, report.presign_ok
            )?;
            writeln!(
                out,
                "  options_status={} range_status={}",
                report
                    .options_status
                    .map_or_else(|| "-".to_string(), |s| s.to_string()),
                report
                    .range_status
                    .map_or_else(|| "-".to_string(), |s| s.to_string())
            )?;
            if let Some(ref origin) = report.cors_allow_origin {
                writeln!(out, "  access-control-allow-origin:  {origin}")?;
            }
            if let Some(ref expose) = report.cors_expose_headers {
                writeln!(out, "  access-control-expose-headers: {expose}")?;
            }
            if let Some(ref rem) = report.remediation {
                writeln!(out, "  remediation: {rem}")?;
            }
            if let Some(ref cors_json) = report.suggested_cors_json {
                let pretty = serde_json::to_string_pretty(cors_json).unwrap_or_default();
                writeln!(out, "  suggested_cors_json:\n{pretty}")?;
            }
            Ok(())
        }
    }
}

fn render_jobs(
    format: OutputFormat,
    jobs: &[AdminJobRecord],
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, &jobs),
        OutputFormat::Yaml => write_yaml(out, &jobs),
        OutputFormat::Table => {
            if jobs.is_empty() {
                writeln!(out, "No transcode jobs found.")?;
                return Ok(());
            }
            writeln!(
                out,
                "{:<26} {:<20} {:<11} {:<8} {:<9} {:<16} STAGE",
                "JOB_ID", "VIDEO_ID", "STATUS", "ATTEMPT", "PROGRESS", "CLAIMED_BY"
            )?;
            for j in jobs {
                writeln!(
                    out,
                    "{:<26} {:<20} {:<11} {:<8} {:<9} {:<16} {}",
                    j.job_id,
                    j.video_id,
                    j.status,
                    format!("{}/{}", j.attempt, j.max_attempts),
                    format!("{}%", j.progress_pct),
                    j.claimed_by.as_deref().unwrap_or("-"),
                    j.stage_detail.as_deref().unwrap_or("-")
                )?;
            }
            Ok(())
        }
        OutputFormat::Wide => {
            if jobs.is_empty() {
                writeln!(out, "No transcode jobs found.")?;
                return Ok(());
            }
            writeln!(
                out,
                "{:<26} {:<20} {:<11} {:<8} {:<9} {:<14} {:<22} LAST_ERROR",
                "JOB_ID", "VIDEO_ID", "STATUS", "ATTEMPT", "PROGRESS", "CLAIMED_BY", "UPDATED_AT"
            )?;
            for j in jobs {
                writeln!(
                    out,
                    "{:<26} {:<20} {:<11} {:<8} {:<9} {:<14} {:<22} {}",
                    j.job_id,
                    j.video_id,
                    j.status,
                    format!("{}/{}", j.attempt, j.max_attempts),
                    format!("{}%", j.progress_pct),
                    j.claimed_by.as_deref().unwrap_or("-"),
                    j.updated_at.to_rfc3339(),
                    j.last_error.as_deref().unwrap_or("-")
                )?;
            }
            Ok(())
        }
    }
}

fn render_single_job(
    format: OutputFormat,
    job: &AdminJobRecord,
    verb: &str,
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, job),
        OutputFormat::Yaml => write_yaml(out, job),
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(
                out,
                "{verb} job '{}' (video={}, status={}, attempt={}/{}, progress={}%)",
                job.job_id,
                job.video_id,
                job.status,
                job.attempt,
                job.max_attempts,
                job.progress_pct
            )?;
            Ok(())
        }
    }
}

fn render_runtime_policy(
    format: OutputFormat,
    policy: &RuntimePolicySnapshot,
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, policy),
        OutputFormat::Yaml => write_yaml(out, policy),
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(
                out,
                "Runtime Policy (version={}, updated_at={})",
                policy.version,
                policy.updated_at.to_rfc3339()
            )?;
            writeln!(out, "  auth.mode:                  {}", policy.auth.mode)?;
            writeln!(
                out,
                "  media.profiles:             {}",
                policy.media.profiles.join(", ")
            )?;
            writeln!(
                out,
                "  media.remux_if_compatible:  {}",
                policy.media.remux_if_compatible
            )?;
            writeln!(
                out,
                "  media.encryption_mode:      {}",
                policy.media.encryption_mode
            )?;
            writeln!(
                out,
                "  dispatch.topology:          {}",
                policy.dispatch.topology
            )?;
            writeln!(
                out,
                "  dispatch.worker_executor:   {}",
                policy.dispatch.worker_executor
            )?;
            writeln!(
                out,
                "  dispatch.accel:             {}",
                policy.dispatch.accel
            )?;
            writeln!(
                out,
                "  dispatch.max_concurrent:    {}",
                policy.dispatch.max_concurrent_jobs
            )?;
            Ok(())
        }
    }
}

fn render_batch_response(
    format: OutputFormat,
    resp: &ManifestBatchResponse,
    heading: &str,
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, resp),
        OutputFormat::Yaml => write_yaml(out, resp),
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(
                out,
                "{heading}: dry_run={} resources={}",
                resp.dry_run, resp.applied_resources
            )?;
            if let Some(ref rev) = resp.revision {
                writeln!(
                    out,
                    "  revision: version={} status={} checksum={}",
                    rev.version, rev.status, rev.checksum_sha256
                )?;
            }
            if let Some(ref rp) = resp.runtime_policy {
                writeln!(out, "  runtime_policy: version={}", rp.version)?;
            }
            if !resp.storage_profiles_reconciled.is_empty() {
                writeln!(
                    out,
                    "  storage_profiles_reconciled: {}",
                    resp.storage_profiles_reconciled.join(", ")
                )?;
            }
            if !resp.storage_profiles_pruned.is_empty() {
                writeln!(
                    out,
                    "  storage_profiles_pruned: {}",
                    resp.storage_profiles_pruned.join(", ")
                )?;
            }
            if !resp.tenant_quotas_reconciled.is_empty() {
                writeln!(
                    out,
                    "  tenant_quotas_reconciled: {}",
                    resp.tenant_quotas_reconciled.join(", ")
                )?;
            }
            if !resp.warnings.is_empty() {
                writeln!(out, "  warnings:")?;
                for w in &resp.warnings {
                    writeln!(out, "    - {w}")?;
                }
            }
            writeln!(out, "  diff_summary:")?;
            for d in &resp.diff_summary {
                writeln!(out, "    - {d}")?;
            }
            if resp.dry_run && !resp.redacted_yaml.trim().is_empty() {
                writeln!(
                    out,
                    "---\n# Redacted Manifest Preview\n{}",
                    resp.redacted_yaml
                )?;
            }
            Ok(())
        }
    }
}

fn render_apply_response(
    format: OutputFormat,
    resp: &ManifestApplyResponse,
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, resp),
        OutputFormat::Yaml => write_yaml(out, resp),
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(
                out,
                "Rolled back to revision {} (status={}, checksum={})",
                resp.revision.version, resp.revision.status, resp.revision.checksum_sha256
            )?;
            writeln!(out, "  diff_summary:")?;
            for d in &resp.diff_summary {
                writeln!(out, "    - {d}")?;
            }
            Ok(())
        }
    }
}

fn render_audit_events(
    format: OutputFormat,
    events: &[AuditEvent],
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, &events),
        OutputFormat::Yaml => write_yaml(out, &events),
        OutputFormat::Table => {
            if events.is_empty() {
                writeln!(out, "No audit events recorded.")?;
                return Ok(());
            }
            writeln!(
                out,
                "{:<26} {:<16} {:<10} {:<28} {:<20} OUTCOME",
                "OCCURRED_AT", "ACTOR", "ROLE", "ACTION", "TARGET"
            )?;
            for e in events {
                let target = match e.target_id.as_deref() {
                    Some(id) => format!("{}:{}", e.target_type, id),
                    None => e.target_type.clone(),
                };
                writeln!(
                    out,
                    "{:<26} {:<16} {:<10} {:<28} {:<20} {}",
                    e.occurred_at.to_rfc3339(),
                    e.actor_subject.as_deref().unwrap_or("-"),
                    e.actor_role,
                    e.action,
                    target,
                    e.outcome
                )?;
            }
            Ok(())
        }
        OutputFormat::Wide => {
            if events.is_empty() {
                writeln!(out, "No audit events recorded.")?;
                return Ok(());
            }
            writeln!(
                out,
                "{:<26} {:<14} {:<8} {:<24} {:<18} {:<8} {:<12} METADATA",
                "OCCURRED_AT", "ACTOR", "ROLE", "ACTION", "TARGET", "OUTCOME", "TENANT"
            )?;
            for e in events {
                let target = match e.target_id.as_deref() {
                    Some(id) => format!("{}:{}", e.target_type, id),
                    None => e.target_type.clone(),
                };
                writeln!(
                    out,
                    "{:<26} {:<14} {:<8} {:<24} {:<18} {:<8} {:<12} {}",
                    e.occurred_at.to_rfc3339(),
                    e.actor_subject.as_deref().unwrap_or("-"),
                    e.actor_role,
                    e.action,
                    target,
                    e.outcome,
                    e.tenant_id.as_deref().unwrap_or("global"),
                    e.metadata_json.as_deref().unwrap_or("-")
                )?;
            }
            Ok(())
        }
    }
}

/// Executes `streamctl auth`.
pub async fn handle_auth(
    cli: &Cli,
    args: &AuthArgs,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> CliResult<()> {
    let client = build_client(cli, err)?;
    match &args.action {
        AuthCommand::Whoami => {
            let resp = client.whoami().await?;
            render_whoami(cli.output, &resp, out)
        }
        AuthCommand::Status => {
            let view = client.get_auth_policy().await?;
            render_auth_policy(cli.output, &view, out)
        }
        AuthCommand::SetPolicy(p) => {
            let jwt_hs256_secret = resolve_secret_arg_or_file(
                "jwt-hs256-secret",
                p.jwt_hs256_secret.as_deref(),
                p.jwt_hs256_secret_file.as_deref(),
            )?;
            let playback_signing_secret = resolve_secret_arg_or_file(
                "playback-signing-secret",
                p.playback_signing_secret.as_deref(),
                p.playback_signing_secret_file.as_deref(),
            )?;
            let payload = UpdateAuthPolicyPayload {
                mode: p.mode.clone(),
                allow_public_streams: p.allow_public_streams,
                playback_token_ttl_secs: p.playback_token_ttl_secs,
                jwt_issuer: p.jwt_issuer.clone(),
                jwt_audience: p.jwt_audience.clone(),
                oidc_jwks_uri: p.oidc_jwks_uri.clone(),
                oidc_tenant_claim: p.oidc_tenant_claim.clone(),
                jwt_hs256_secret,
                playback_signing_secret,
            };
            let view = client.update_auth_policy(&payload).await?;
            render_auth_policy(cli.output, &view, out)
        }
        AuthCommand::Keys(k) => match &k.action {
            AuthKeysCommand::List => {
                let list = client.list_api_keys().await?;
                render_api_keys(cli.output, &list.keys, out)
            }
            AuthKeysCommand::Create {
                name,
                roles,
                tenant,
                ttl_days,
            } => {
                let created = client
                    .create_api_key(&CreateApiKeyPayload {
                        name: name.clone(),
                        roles: roles.clone(),
                        tenant_id: tenant.clone(),
                        ttl_days: *ttl_days,
                    })
                    .await?;
                render_created_api_key(cli.output, &created, out)
            }
            AuthKeysCommand::Revoke { id } => {
                let revoked = client.revoke_api_key(id).await?;
                render_revoked_api_key(cli.output, &revoked, out)
            }
        },
    }
}

fn render_whoami(
    format: OutputFormat,
    resp: &WhoAmIResponse,
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, resp),
        OutputFormat::Yaml => write_yaml(out, resp),
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(out, "Principal:            {}", resp.principal)?;
            writeln!(out, "Auth Mode:            {}", resp.mode)?;
            writeln!(out, "Bootstrap Admin:      {}", resp.is_bootstrap_admin)?;
            writeln!(
                out,
                "Roles:                {}",
                if resp.roles.is_empty() {
                    "-".to_string()
                } else {
                    resp.roles.join(", ")
                }
            )?;
            writeln!(
                out,
                "Tenant Scope:         {}",
                resp.tenant_id.as_deref().unwrap_or("global")
            )?;
            writeln!(out, "Public Streams:       {}", resp.allow_public_streams)?;
            writeln!(out, "Public Expose Admin:  {}", resp.public_expose_admin)?;
            Ok(())
        }
    }
}

fn render_auth_policy(
    format: OutputFormat,
    view: &AuthPolicyView,
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, view),
        OutputFormat::Yaml => write_yaml(out, view),
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(out, "Version:                 {}", view.version)?;
            writeln!(out, "Auth Mode:               {}", view.mode)?;
            writeln!(
                out,
                "Allow Public Streams:    {}",
                view.allow_public_streams
            )?;
            writeln!(
                out,
                "Playback Token TTL (s):  {}",
                view.playback_token_ttl_secs
            )?;
            writeln!(
                out,
                "JWT HS256 Secret Set:    {}",
                view.has_jwt_hs256_secret
            )?;
            writeln!(
                out,
                "Playback Secret Set:     {}",
                view.has_playback_signing_secret
            )?;
            writeln!(
                out,
                "OIDC JWKS URI:           {}",
                view.oidc_jwks_uri.as_deref().unwrap_or("-")
            )?;
            writeln!(out, "Active Dynamic Keys:     {}", view.active_db_key_count)?;
            writeln!(out, "Static Config Keys:      {}", view.static_key_count)?;
            writeln!(out, "Public Expose Admin:     {}", view.public_expose_admin)?;
            Ok(())
        }
    }
}

fn render_api_keys(
    format: OutputFormat,
    keys: &[ApiKeyView],
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, &keys),
        OutputFormat::Yaml => write_yaml(out, &keys),
        OutputFormat::Table | OutputFormat::Wide => {
            if keys.is_empty() {
                writeln!(out, "No dynamic API keys configured.")?;
                return Ok(());
            }
            writeln!(
                out,
                "{:<36} {:<18} {:<16} {:<20} {:<12} STATUS",
                "ID", "NAME", "PREFIX", "ROLES", "TENANT"
            )?;
            for k in keys {
                let status = if k.active {
                    "active"
                } else if k.revoked_at.is_some() {
                    "revoked"
                } else {
                    "expired"
                };
                writeln!(
                    out,
                    "{:<36} {:<18} {:<16} {:<20} {:<12} {}",
                    k.id,
                    k.name,
                    k.key_prefix,
                    k.roles.join(","),
                    k.tenant_id.as_deref().unwrap_or("global"),
                    status
                )?;
            }
            Ok(())
        }
    }
}

fn render_created_api_key(
    format: OutputFormat,
    resp: &CreateApiKeyResponse,
    out: &mut dyn Write,
) -> CliResult<()> {
    #[derive(Serialize)]
    struct CreatedApiKeyOut<'a> {
        key: &'a str,
        secret: &'a str,
        api_key: &'a ApiKeyView,
    }
    let payload = CreatedApiKeyOut {
        key: &resp.key,
        secret: resp.secret.as_deref().unwrap_or(&resp.key),
        api_key: &resp.api_key,
    };
    match format {
        OutputFormat::Json => write_json(out, &payload),
        OutputFormat::Yaml => write_yaml(out, &payload),
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(
                out,
                "Created API key '{}' (id={})",
                resp.api_key.name, resp.api_key.id
            )?;
            writeln!(out, "Roles:   {}", resp.api_key.roles.join(", "))?;
            writeln!(
                out,
                "Tenant:  {}",
                resp.api_key.tenant_id.as_deref().unwrap_or("global")
            )?;
            writeln!(out, "Secret (copy now, shown once): {}", resp.key)?;
            Ok(())
        }
    }
}

fn resolve_secret_arg_or_file(
    flag: &str,
    inline: Option<&str>,
    file: Option<&Path>,
) -> CliResult<Option<String>> {
    if inline.is_some() && file.is_some() {
        return Err(CliError::Validation(format!(
            "cannot pass both `--{flag}` and `--{flag}-file`"
        )));
    }
    if let Some(path) = file {
        return read_secret_file(&format!("--{flag}-file"), path).map(Some);
    }
    Ok(inline
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned))
}

fn render_revoked_api_key(
    format: OutputFormat,
    resp: &RevokeApiKeyResponse,
    out: &mut dyn Write,
) -> CliResult<()> {
    match format {
        OutputFormat::Json => write_json(out, resp),
        OutputFormat::Yaml => write_yaml(out, resp),
        OutputFormat::Table | OutputFormat::Wide => {
            writeln!(out, "Revoked API key {} at {}", resp.id, resp.revoked_at)?;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::Path as AxumPath;
    use axum::routing::post;
    use axum::{Json, Router};
    use clap::Parser;
    use stream_core::PlatformManifestV1;
    use tempfile::TempDir;
    use tokio::net::TcpListener;

    struct SingleLineNoEofReader {
        line: &'static [u8],
        reads: usize,
    }

    impl SingleLineNoEofReader {
        fn new(line: &'static [u8]) -> Self {
            Self { line, reads: 0 }
        }
    }

    impl Read for SingleLineNoEofReader {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.reads += 1;
            assert_eq!(
                self.reads, 1,
                "stdin reader polled past first newline (would block waiting for EOF)"
            );
            let n = self.line.len().min(buf.len());
            buf[..n].copy_from_slice(&self.line[..n]);
            Ok(n)
        }
    }

    struct InfiniteStreamReader {
        bytes_read: u64,
    }

    impl Read for InfiniteStreamReader {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = buf.len();
            buf[..n].fill(b'a');
            self.bytes_read += n as u64;
            Ok(n)
        }
    }

    #[tokio::test]
    async fn handle_rollback_reads_single_line_without_waiting_for_eof() {
        let app = Router::new().route(
            "/v1/admin/manifest/rollback/{version}",
            post(|AxumPath(version): AxumPath<i64>| async move {
                Json(ManifestApplyResponse {
                    revision: ManifestRevisionSummary {
                        version,
                        checksum_sha256: "abc123".to_string(),
                        applied_by: Some("admin".to_string()),
                        applied_at: "2026-12-13T00:00:00Z".to_string(),
                        status: "active".to_string(),
                    },
                    manifest: PlatformManifestV1::default(),
                    redacted_yaml: "api_version: streamstudio.io/v1alpha1\n".to_string(),
                    diff_summary: vec!["rolled back".to_string()],
                    restart_required: false,
                    restart_required_fields: Vec::new(),
                })
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let dir = TempDir::new().unwrap();
        let cfg_path = dir.path().join("config.toml");

        let cli = Cli::try_parse_from([
            "streamctl",
            "--config",
            cfg_path.to_str().unwrap(),
            "--server",
            &format!("http://{addr}"),
            "--token",
            "tok",
            "rollback",
            "2",
        ])
        .unwrap();
        let args = RollbackArgs {
            version: 2,
            yes: false,
        };

        // 1. Declining with `n\n` aborts after one line without requiring EOF.
        let mut no_reader = SingleLineNoEofReader::new(b"n\n");
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let err = handle_rollback(&cli, &args, &mut no_reader, &mut stdout, &mut stderr)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("rollback aborted"));
        assert_eq!(no_reader.reads, 1);

        // 2. Confirming with `y\n` completes rollback after one line without requiring EOF.
        let mut yes_reader = SingleLineNoEofReader::new(b"y\n");
        stdout.clear();
        stderr.clear();
        handle_rollback(&cli, &args, &mut yes_reader, &mut stdout, &mut stderr)
            .await
            .expect("rollback with y\\n must succeed without EOF");
        assert_eq!(yes_reader.reads, 1);
        assert!(String::from_utf8_lossy(&stdout).contains("Rolled back"));
    }

    #[test]
    fn load_bundle_from_args_bounds_stdin_to_max_manifest_bytes() {
        let mut infinite = InfiniteStreamReader { bytes_read: 0 };
        let mut stderr = Vec::new();
        let err = load_bundle_from_args(
            &[PathBuf::from("-")],
            false,
            false,
            &[],
            false,
            &mut infinite,
            false,
            &mut stderr,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("maximum allowed size"),
            "expected size limit error, got: {err}"
        );
        assert_eq!(
            infinite.bytes_read,
            MAX_MANIFEST_FILE_BYTES + 1,
            "stdin must stop reading at MAX_MANIFEST_FILE_BYTES + 1"
        );
    }

    #[test]
    fn resolve_secret_arg_or_file_enforces_0600_permissions() {
        let dir = TempDir::new().unwrap();
        let jwt_file = dir.path().join("jwt.secret");
        let playback_file = dir.path().join("playback.secret");
        fs::write(&jwt_file, "jwt-secret-value\n").unwrap();
        fs::write(&playback_file, "playback-secret-value\n").unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&jwt_file, fs::Permissions::from_mode(0o644)).unwrap();
            fs::set_permissions(&playback_file, fs::Permissions::from_mode(0o640)).unwrap();

            let err_jwt =
                resolve_secret_arg_or_file("jwt-hs256-secret", None, Some(&jwt_file)).unwrap_err();
            assert!(err_jwt.to_string().contains("insecure permissions"));

            let err_pb =
                resolve_secret_arg_or_file("playback-signing-secret", None, Some(&playback_file))
                    .unwrap_err();
            assert!(err_pb.to_string().contains("insecure permissions"));

            fs::set_permissions(&jwt_file, fs::Permissions::from_mode(0o600)).unwrap();
            fs::set_permissions(&playback_file, fs::Permissions::from_mode(0o600)).unwrap();
        }

        assert_eq!(
            resolve_secret_arg_or_file("jwt-hs256-secret", None, Some(&jwt_file))
                .unwrap()
                .as_deref(),
            Some("jwt-secret-value")
        );
        assert_eq!(
            resolve_secret_arg_or_file("playback-signing-secret", None, Some(&playback_file))
                .unwrap()
                .as_deref(),
            Some("playback-secret-value")
        );
    }
}
