//! Multi-context client configuration store (`~/.config/streamctl/config.toml`)
//! with POSIX `0o600` permission enforcement and environment precedence resolution.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Utc};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};

use crate::error::{CliError, CliResult};

static TMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Authentication header strategy sent to the control-plane API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum AuthHeaderMode {
    /// Automatically chooses `Authorization: Bearer` for JWTs and sends both
    /// `X-Admin-Token` and `Authorization: Bearer` for opaque/bootstrap tokens.
    #[default]
    Auto,
    /// Sends `X-Admin-Token: <token>`.
    AdminToken,
    /// Sends `Authorization: Bearer <token>`.
    Bearer,
}

impl AuthHeaderMode {
    /// Returns the kebab-case string representation used in table output.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::AdminToken => "admin-token",
            Self::Bearer => "bearer",
        }
    }
}

/// Named environment context stored in `config.toml`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContextEntry {
    pub name: String,
    pub server: String,
    pub token: String,
    #[serde(default)]
    pub auth_header: AuthHeaderMode,
    #[serde(default)]
    pub tls_insecure: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    #[serde(default)]
    pub production: bool,
    pub updated_at: DateTime<Utc>,
}

impl ContextEntry {
    fn matches_prod_label(raw: &str) -> bool {
        let norm = raw.trim().to_ascii_lowercase();
        matches!(norm.as_str(), "production" | "prod" | "prd")
            || norm.starts_with("prod-")
            || norm.starts_with("prod_")
            || norm.starts_with("prd-")
            || norm.starts_with("prd_")
            || norm.starts_with("production-")
            || norm.starts_with("production_")
            || norm.ends_with("-prod")
            || norm.ends_with("_prod")
            || norm.ends_with("-prd")
            || norm.ends_with("_prd")
            || norm.ends_with("-production")
            || norm.ends_with("_production")
    }

    /// Returns `true` when this context targets a production environment.
    pub fn is_production(&self) -> bool {
        self.production
            || self
                .environment
                .as_deref()
                .is_some_and(Self::matches_prod_label)
            || Self::matches_prod_label(&self.name)
    }
}

impl fmt::Debug for ContextEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ContextEntry")
            .field("name", &self.name)
            .field("server", &redact_url_userinfo(&self.server))
            .field("token", &"[redacted]")
            .field("auth_header", &self.auth_header)
            .field("tls_insecure", &self.tls_insecure)
            .field("environment", &self.environment)
            .field("production", &self.production)
            .field("updated_at", &self.updated_at)
            .finish()
    }
}

/// Root multi-context CLI configuration serialized to `config.toml`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientConfig {
    #[serde(default)]
    pub current_context: Option<String>,
    #[serde(default)]
    pub contexts: BTreeMap<String, ContextEntry>,
}

/// Effective connection settings resolved from flags, env vars, and saved contexts.
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedConnection {
    pub context_name: Option<String>,
    pub server: String,
    pub token: String,
    pub auth_header: AuthHeaderMode,
    pub tls_insecure: bool,
    pub allow_insecure_http: bool,
    pub is_production: bool,
}

impl fmt::Debug for ResolvedConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedConnection")
            .field("context_name", &self.context_name)
            .field("server", &redact_url_userinfo(&self.server))
            .field("token", &"[redacted]")
            .field("auth_header", &self.auth_header)
            .field("tls_insecure", &self.tls_insecure)
            .field("allow_insecure_http", &self.allow_insecure_http)
            .field("is_production", &self.is_production)
            .finish()
    }
}

/// Resolves the active `config.toml` path from explicit flag, `STREAMCTL_CONFIG`,
/// `$XDG_CONFIG_HOME/streamctl/config.toml`, or `$HOME/.config/streamctl/config.toml`.
pub fn resolve_config_path(explicit: Option<&Path>) -> CliResult<PathBuf> {
    resolve_config_path_with_env(explicit, |key| std::env::var(key).ok())
}

pub(crate) fn resolve_config_path_with_env<F>(
    explicit: Option<&Path>,
    get_env: F,
) -> CliResult<PathBuf>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(path) = explicit {
        if path.as_os_str().is_empty() {
            return Err(CliError::Config("config path cannot be empty".to_string()));
        }
        return Ok(path.to_path_buf());
    }

    if let Some(env_path) = non_empty_env(&get_env, "STREAMCTL_CONFIG") {
        return Ok(PathBuf::from(env_path));
    }

    if let Some(xdg) = non_empty_env(&get_env, "XDG_CONFIG_HOME") {
        return Ok(PathBuf::from(xdg).join("streamctl").join("config.toml"));
    }

    if let Some(home) = non_empty_env(&get_env, "HOME") {
        return Ok(PathBuf::from(home)
            .join(".config")
            .join("streamctl")
            .join("config.toml"));
    }

    if let Some(profile) = non_empty_env(&get_env, "USERPROFILE") {
        return Ok(PathBuf::from(profile)
            .join(".config")
            .join("streamctl")
            .join("config.toml"));
    }

    Err(CliError::Config(
        "cannot determine config path: set --config, STREAMCTL_CONFIG, XDG_CONFIG_HOME, or HOME"
            .to_string(),
    ))
}

/// Loads [`ClientConfig`] from `path`, returning an empty config if the file does not exist yet.
pub fn load_config(path: &Path) -> CliResult<ClientConfig> {
    if !path.exists() {
        return Ok(ClientConfig::default());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(path)?.permissions().mode();
        if (mode & 0o077) != 0 {
            return Err(CliError::Config(format!(
                "refusing to load config '{}' with insecure permissions {:o} (run `chmod 600`)",
                path.display(),
                mode & 0o777
            )));
        }
    }
    let raw = fs::read_to_string(path)?;
    toml::from_str::<ClientConfig>(&raw)
        .map_err(|err| CliError::Config(format!("invalid config at '{}': {err}", path.display())))
}

/// Atomically writes [`ClientConfig`] to `path` with `0o700` parent directory and `0o600` file mode on Unix.
pub fn save_config(path: &Path, config: &ClientConfig) -> CliResult<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    let created_parent = !parent.exists();
    if created_parent {
        fs::create_dir_all(parent)?;
    }
    #[cfg(unix)]
    if created_parent || parent.file_name().is_some_and(|n| n == "streamctl") {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(parent, fs::Permissions::from_mode(0o700))?;
    }

    let serialized = toml::to_string_pretty(config)
        .map_err(|err| CliError::Config(format!("failed to serialize config: {err}")))?;

    let seq = TMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        ".{}.tmp.{}.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("config.toml"),
        std::process::id(),
        seq
    );
    let tmp_path = parent.join(tmp_name);

    let write_result = (|| -> CliResult<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }

        let mut file = opts.open(&tmp_path)?;
        file.write_all(serialized.as_bytes())?;
        file.sync_all()?;
        drop(file);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))?;
        }

        fs::rename(&tmp_path, path)?;
        Ok(())
    })();

    if write_result.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_result
}

/// Resolves effective server/token/TLS settings without mutating the saved configuration file.
///
/// Precedence: explicit CLI override -> `STREAMCTL_SERVER`/`STREAMCTL_TOKEN`/`STREAMCTL_CONTEXT`
/// env vars -> selected context in saved `config.toml`.
pub fn resolve_effective_connection(
    config_path: Option<&Path>,
    ctx_override: Option<&str>,
    server_override: Option<&str>,
    token_override: Option<&str>,
) -> CliResult<ResolvedConnection> {
    resolve_effective_connection_with_env(
        config_path,
        ctx_override,
        server_override,
        token_override,
        |key| std::env::var(key).ok(),
    )
}

pub(crate) fn resolve_effective_connection_with_env<F>(
    config_path: Option<&Path>,
    ctx_override: Option<&str>,
    server_override: Option<&str>,
    token_override: Option<&str>,
    get_env: F,
) -> CliResult<ResolvedConnection>
where
    F: Fn(&str) -> Option<String>,
{
    let resolved_path = resolve_config_path_with_env(config_path, &get_env)?;
    let config = load_config(&resolved_path)?;

    let requested_ctx = non_empty_opt(ctx_override)
        .map(ToOwned::to_owned)
        .or_else(|| non_empty_env(&get_env, "STREAMCTL_CONTEXT"));

    let selected_context: Option<&ContextEntry> = match requested_ctx.as_deref() {
        Some(name) => {
            let entry = config
                .contexts
                .get(name)
                .ok_or_else(|| CliError::Config(format!("unknown context '{name}'")))?;
            Some(entry)
        }
        None => match config.current_context.as_deref() {
            Some(curr) => {
                let entry = config.contexts.get(curr).ok_or_else(|| {
                    CliError::Config(format!("current context '{curr}' not found in config"))
                })?;
                Some(entry)
            }
            None => None,
        },
    };

    let explicit_server = non_empty_opt(server_override)
        .map(ToOwned::to_owned)
        .or_else(|| non_empty_env(&get_env, "STREAMCTL_SERVER"));

    let raw_server = explicit_server
        .clone()
        .or_else(|| selected_context.map(|c| c.server.clone()))
        .ok_or_else(|| {
            CliError::Config(
                "no server configured; run `streamctl login` or pass `--server` / STREAMCTL_SERVER"
                    .to_string(),
            )
        })?;

    let server = normalize_server_url(&raw_server);
    if server.is_empty() {
        return Err(CliError::Config("server URL cannot be empty".to_string()));
    }

    // Isolate `--server` overrides targeting a server different from the selected/current context:
    // never ship saved context tokens or inherit dev `tls_insecure` across servers.
    let isolated_server_override = explicit_server.is_some()
        && selected_context.is_some_and(|c| normalize_server_url(&c.server) != server);

    let effective_context = if isolated_server_override {
        None
    } else {
        selected_context
    };

    let token = non_empty_opt(token_override)
        .map(ToOwned::to_owned)
        .or_else(|| non_empty_env(&get_env, "STREAMCTL_TOKEN"))
        .or_else(|| effective_context.map(|c| c.token.clone()))
        .unwrap_or_default();

    Ok(ResolvedConnection {
        context_name: effective_context.map(|c| c.name.clone()),
        server,
        token,
        auth_header: effective_context
            .map(|c| c.auth_header)
            .unwrap_or(AuthHeaderMode::Auto),
        tls_insecure: effective_context.is_some_and(|c| c.tls_insecure),
        allow_insecure_http: false,
        is_production: effective_context.is_some_and(ContextEntry::is_production),
    })
}

pub(crate) const MAX_SECRET_FILE_BYTES: u64 = 1024 * 1024;

/// Reads a secret or token file after verifying POSIX `0o600` permissions and a 1 MiB cap.
pub(crate) fn read_secret_file(flag_label: &str, path: &Path) -> CliResult<String> {
    let file = fs::File::open(path).map_err(|err| {
        CliError::Validation(format!(
            "failed reading `{flag_label}` '{}': {err}",
            path.display()
        ))
    })?;
    let meta = file.metadata().map_err(|err| {
        CliError::Validation(format!(
            "failed reading `{flag_label}` '{}': {err}",
            path.display()
        ))
    })?;
    if !meta.is_file() {
        return Err(CliError::Validation(format!(
            "refusing to read `{flag_label}` '{}': not a regular file",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode();
        if (mode & 0o077) != 0 {
            return Err(CliError::Validation(format!(
                "refusing to read `{flag_label}` '{}' with insecure permissions {:o} (run `chmod 600`)",
                path.display(),
                mode & 0o777
            )));
        }
    }
    if meta.len() > MAX_SECRET_FILE_BYTES {
        return Err(CliError::Validation(format!(
            "`{flag_label}` '{}' exceeds 1 MiB limit",
            path.display()
        )));
    }
    let mut raw = String::new();
    let mut limited = std::io::Read::take(file, MAX_SECRET_FILE_BYTES + 1);
    std::io::Read::read_to_string(&mut limited, &mut raw).map_err(|err| {
        CliError::Validation(format!(
            "failed reading `{flag_label}` '{}': {err}",
            path.display()
        ))
    })?;
    if raw.len() as u64 > MAX_SECRET_FILE_BYTES {
        return Err(CliError::Validation(format!(
            "`{flag_label}` '{}' exceeds 1 MiB limit",
            path.display()
        )));
    }
    let trimmed = raw.trim().to_string();
    if trimmed.is_empty() {
        return Err(CliError::Validation(format!(
            "`{flag_label}` '{}' is empty",
            path.display()
        )));
    }
    Ok(trimmed)
}

/// Normalizes a server base URL by trimming whitespace and trailing slashes.
pub fn normalize_server_url(raw: &str) -> String {
    raw.trim().trim_end_matches('/').to_string()
}

/// Redacts embedded `user:pass@` credentials from HTTP(S) URLs for safe logging/errors.
pub fn redact_url_userinfo(raw: &str) -> String {
    if let Ok(mut parsed) = reqwest::Url::parse(raw.trim()) {
        if !parsed.username().is_empty() || parsed.password().is_some() {
            let _ = parsed.set_username("[redacted]");
            let _ = parsed.set_password(None);
            return parsed.to_string().trim_end_matches('/').to_string();
        }
    }
    raw.trim().to_string()
}

fn non_empty_opt(val: Option<&str>) -> Option<&str> {
    val.map(str::trim).filter(|s| !s.is_empty())
}

fn non_empty_env<F>(get_env: &F, key: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    get_env(key)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use tempfile::TempDir;

    fn sample_context(name: &str, server: &str, token: &str) -> ContextEntry {
        ContextEntry {
            name: name.to_string(),
            server: server.to_string(),
            token: token.to_string(),
            auth_header: AuthHeaderMode::Auto,
            tls_insecure: false,
            environment: None,
            production: false,
            updated_at: DateTime::parse_from_rfc3339("2026-11-30T12:00:00Z")
                .expect("valid timestamp")
                .with_timezone(&Utc),
        }
    }

    #[test]
    fn config_path_resolution_respects_precedence() {
        let explicit = PathBuf::from("/custom/path/config.toml");
        let env_all = HashMap::from([
            ("STREAMCTL_CONFIG", "/env/streamctl.toml"),
            ("XDG_CONFIG_HOME", "/xdg"),
            ("HOME", "/home/alice"),
        ]);

        assert_eq!(
            resolve_config_path_with_env(Some(&explicit), |k| env_all
                .get(k)
                .map(|v| (*v).to_string()))
            .expect("explicit"),
            explicit
        );
        assert_eq!(
            resolve_config_path_with_env(None, |k| env_all.get(k).map(|v| (*v).to_string()))
                .expect("env"),
            PathBuf::from("/env/streamctl.toml")
        );

        let env_xdg = HashMap::from([("XDG_CONFIG_HOME", "/xdg"), ("HOME", "/home/alice")]);
        assert_eq!(
            resolve_config_path_with_env(None, |k| env_xdg.get(k).map(|v| (*v).to_string()))
                .expect("xdg"),
            PathBuf::from("/xdg/streamctl/config.toml")
        );

        let env_home = HashMap::from([("HOME", "/home/alice")]);
        assert_eq!(
            resolve_config_path_with_env(None, |k| env_home.get(k).map(|v| (*v).to_string()))
                .expect("home"),
            PathBuf::from("/home/alice/.config/streamctl/config.toml")
        );
    }

    #[test]
    fn config_round_trip_preserves_contexts_and_current_context() {
        let dir = TempDir::new().expect("tempdir");
        let cfg_path = dir.path().join("streamctl").join("config.toml");

        let mut cfg = ClientConfig {
            current_context: Some("prod".to_string()),
            ..Default::default()
        };
        cfg.contexts.insert(
            "dev".to_string(),
            sample_context("dev", "http://127.0.0.1:8080", "dev-secret-token"),
        );
        let mut prod = sample_context("prod", "https://stream.example.com", "prod.jwt.token");
        prod.auth_header = AuthHeaderMode::Bearer;
        prod.tls_insecure = true;
        cfg.contexts.insert("prod".to_string(), prod);

        save_config(&cfg_path, &cfg).expect("save_config");
        let loaded = load_config(&cfg_path).expect("load_config");
        assert_eq!(loaded, cfg);
    }

    #[cfg(unix)]
    #[test]
    fn save_config_enforces_0600_unix_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TempDir::new().expect("tempdir");
        let parent_dir = dir.path().join("streamctl");
        let cfg_path = parent_dir.join("config.toml");

        let mut cfg = ClientConfig {
            current_context: Some("dev".to_string()),
            ..Default::default()
        };
        cfg.contexts.insert(
            "dev".to_string(),
            sample_context("dev", "http://127.0.0.1:8080", "super-secret"),
        );

        save_config(&cfg_path, &cfg).expect("save_config");

        let file_mode = std::fs::metadata(&cfg_path)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            file_mode, 0o600,
            "config.toml must have 0600 permissions, got {:o}",
            file_mode
        );

        let dir_mode = std::fs::metadata(&parent_dir)
            .expect("dir metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            dir_mode, 0o700,
            "config parent dir must have 0700 permissions, got {:o}",
            dir_mode
        );
    }

    #[test]
    fn unknown_context_override_returns_error() {
        let dir = TempDir::new().expect("tempdir");
        let cfg_path = dir.path().join("config.toml");
        let mut cfg = ClientConfig {
            current_context: Some("dev".to_string()),
            ..Default::default()
        };
        cfg.contexts.insert(
            "dev".to_string(),
            sample_context("dev", "http://127.0.0.1:8080", "dev-token"),
        );
        save_config(&cfg_path, &cfg).expect("save_config");

        let err = resolve_effective_connection_with_env(
            Some(&cfg_path),
            Some("missing-ctx"),
            None,
            None,
            |_| None,
        )
        .expect_err("expected unknown context error");
        assert!(
            err.to_string().contains("missing-ctx"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn env_overrides_token_and_context_without_mutating_saved_config() {
        let dir = TempDir::new().expect("tempdir");
        let cfg_path = dir.path().join("config.toml");
        let mut cfg = ClientConfig {
            current_context: Some("dev".to_string()),
            ..Default::default()
        };
        cfg.contexts.insert(
            "dev".to_string(),
            sample_context("dev", "http://127.0.0.1:8080", "saved-dev-token"),
        );
        cfg.contexts.insert(
            "staging".to_string(),
            sample_context("staging", "https://staging.example.com/", "saved-stg-token"),
        );
        save_config(&cfg_path, &cfg).expect("save_config");

        let env_map: HashMap<&str, &str> = HashMap::from([
            ("STREAMCTL_CONTEXT", "staging"),
            ("STREAMCTL_TOKEN", "ephemeral-env-token"),
        ]);

        let resolved =
            resolve_effective_connection_with_env(Some(&cfg_path), None, None, None, |k| {
                env_map.get(k).map(|v| (*v).to_string())
            })
            .expect("resolve connection");

        assert_eq!(resolved.context_name.as_deref(), Some("staging"));
        assert_eq!(resolved.server, "https://staging.example.com");
        assert_eq!(resolved.token, "ephemeral-env-token");

        // CLI --token beats STREAMCTL_TOKEN, and --server beats saved server.
        let cli_override = resolve_effective_connection_with_env(
            Some(&cfg_path),
            None,
            Some("https://override.example.com/"),
            Some("cli-flag-token"),
            |k| env_map.get(k).map(|v| (*v).to_string()),
        )
        .expect("resolve with CLI overrides");
        assert_eq!(cli_override.server, "https://override.example.com");
        assert_eq!(cli_override.token, "cli-flag-token");

        // Saved config on disk must remain untouched.
        let reloaded = load_config(&cfg_path).expect("reload config");
        assert_eq!(reloaded.current_context.as_deref(), Some("dev"));
        assert_eq!(
            reloaded.contexts["staging"].token,
            "saved-stg-token".to_string()
        );
    }

    #[test]
    fn debug_impls_redact_token_secrets() {
        let entry = sample_context(
            "prod",
            "https://user:urlpass@stream.example.com",
            "top-secret-value-123",
        );
        let debug_entry = format!("{entry:?}");
        assert!(
            !debug_entry.contains("top-secret-value-123"),
            "ContextEntry Debug leaked token: {debug_entry}"
        );
        assert!(
            !debug_entry.contains("urlpass"),
            "ContextEntry Debug leaked URL password: {debug_entry}"
        );
        assert!(
            debug_entry.contains("[redacted]"),
            "ContextEntry Debug missing [redacted]: {debug_entry}"
        );

        let conn = ResolvedConnection {
            context_name: Some("prod".to_string()),
            server: "https://stream.example.com".to_string(),
            token: "another-secret-value-456".to_string(),
            auth_header: AuthHeaderMode::Auto,
            tls_insecure: false,
            allow_insecure_http: false,
            is_production: true,
        };
        let debug_conn = format!("{conn:?}");
        assert!(
            !debug_conn.contains("another-secret-value-456"),
            "ResolvedConnection Debug leaked token: {debug_conn}"
        );
        assert!(
            debug_conn.contains("[redacted]"),
            "ResolvedConnection Debug missing [redacted]: {debug_conn}"
        );
    }

    #[test]
    fn legacy_context_deserializes_with_defaults_and_detects_production() {
        let dir = TempDir::new().expect("tempdir");
        let cfg_path = dir.path().join("config.toml");
        let legacy_toml = r#"
current_context = "legacy"

[contexts.legacy]
name = "legacy"
server = "https://dev.example.com"
token = "legacy-tok"
auth_header = "auto"
tls_insecure = true
updated_at = "2026-11-30T12:00:00Z"

[contexts.prod_env]
name = "prod_env"
server = "https://prod.example.com"
token = "prod-tok"
environment = "Production"
updated_at = "2026-11-30T12:00:00Z"
"#;
        fs::write(&cfg_path, legacy_toml).expect("write legacy config");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let err = load_config(&cfg_path).unwrap_err();
            assert!(
                err.to_string().contains("insecure permissions"),
                "expected insecure permissions error, got: {err}"
            );
            fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o600))
                .expect("chmod 600 legacy config");
        }
        let cfg = load_config(&cfg_path).expect("load legacy config");
        assert!(cfg.contexts["legacy"].tls_insecure);
        assert_eq!(cfg.contexts["legacy"].environment, None);
        assert!(!cfg.contexts["legacy"].production);
        assert!(!cfg.contexts["legacy"].is_production());

        assert!(!cfg.contexts["prod_env"].tls_insecure);
        assert!(cfg.contexts["prod_env"].is_production());
    }

    #[test]
    fn server_override_does_not_inherit_dev_tls_insecure_or_context_token() {
        let dir = TempDir::new().expect("tempdir");
        let cfg_path = dir.path().join("config.toml");

        let mut cfg = ClientConfig::default();
        let mut dev = sample_context("dev", "https://dev.local:8443", "dev-secret-token");
        dev.tls_insecure = true;
        dev.auth_header = AuthHeaderMode::AdminToken;
        cfg.contexts.insert("dev".to_string(), dev);
        cfg.current_context = Some("dev".to_string());
        save_config(&cfg_path, &cfg).expect("save");

        let resolved = resolve_effective_connection_with_env(
            Some(&cfg_path),
            None,
            Some("https://prod.example.com/"),
            None,
            |_| None,
        )
        .expect("resolve with server override");
        assert_eq!(resolved.server, "https://prod.example.com");
        assert_eq!(resolved.context_name, None);
        assert_eq!(resolved.token, "");
        assert!(!resolved.tls_insecure);
        assert_eq!(resolved.auth_header, AuthHeaderMode::Auto);
    }

    #[test]
    fn is_production_matches_prod_prd_and_prefixed_names() {
        for (name, env, expected) in [
            ("prod", None, true),
            ("prd", None, true),
            ("prod-us-east", None, true),
            ("us-east-prod", None, true),
            ("staging", Some("prod"), true),
            ("cluster-a", Some("prd-eu"), true),
            ("cluster-b", Some("production_primary"), true),
            ("nonprod", Some("staging"), false),
            ("staging", Some("dev"), false),
        ] {
            let mut ctx = sample_context(name, "https://stream.example.com", "tok");
            ctx.environment = env.map(str::to_string);
            assert_eq!(ctx.is_production(), expected, "name={name} env={env:?}");
        }
    }
}
