//! Layered configuration loading (`figment`) and startup validation for `stream-core`.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::str::FromStr;

use figment::providers::{Env, Format, Serialized, Toml};
use figment::Figment;
use serde::{Deserialize, Serialize};

use crate::{built_in_profiles, AbrProfile, Codec, CoreError, CoreResult, PackagingLayout};

/// Execution mode of the `stream-server` binary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ServerMode {
    #[default]
    All,
    Api,
    Worker,
}

impl ServerMode {
    /// Returns the canonical lowercase mode identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Api => "api",
            Self::Worker => "worker",
        }
    }
}

impl fmt::Display for ServerMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ServerMode {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "all" => Ok(Self::All),
            "api" => Ok(Self::Api),
            "worker" => Ok(Self::Worker),
            other => Err(CoreError::Validation(format!(
                "unknown server mode '{other}'"
            ))),
        }
    }
}

/// Object/file storage backend selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageBackendKind {
    #[default]
    Local,
    S3,
}

impl StorageBackendKind {
    /// Returns the canonical lowercase backend identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::S3 => "s3",
        }
    }
}

impl fmt::Display for StorageBackendKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for StorageBackendKind {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "local" => Ok(Self::Local),
            "s3" => Ok(Self::S3),
            other => Err(CoreError::Validation(format!(
                "unknown storage backend '{other}'"
            ))),
        }
    }
}

/// Hardware acceleration mode for `ffmpeg` transcoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AccelMode {
    #[default]
    Auto,
    VideoToolbox,
    Nvenc,
    Qsv,
    Vaapi,
    Cpu,
}

impl AccelMode {
    /// Returns the canonical lowercase acceleration mode identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::VideoToolbox => "videotoolbox",
            Self::Nvenc => "nvenc",
            Self::Qsv => "qsv",
            Self::Vaapi => "vaapi",
            Self::Cpu => "cpu",
        }
    }
}

impl fmt::Display for AccelMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AccelMode {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "auto" => Ok(Self::Auto),
            "videotoolbox" => Ok(Self::VideoToolbox),
            "nvenc" => Ok(Self::Nvenc),
            "qsv" => Ok(Self::Qsv),
            "vaapi" => Ok(Self::Vaapi),
            "cpu" => Ok(Self::Cpu),
            other => Err(CoreError::Validation(format!(
                "unknown transcoder accel mode '{other}'"
            ))),
        }
    }
}

/// CMAF packaging backend selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PackagerMode {
    #[default]
    Auto,
    Shaka,
    Ffmpeg,
}

impl PackagerMode {
    /// Returns the canonical lowercase packager mode identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Shaka => "shaka",
            Self::Ffmpeg => "ffmpeg",
        }
    }
}

impl fmt::Display for PackagerMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for PackagerMode {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "auto" => Ok(Self::Auto),
            "shaka" => Ok(Self::Shaka),
            "ffmpeg" => Ok(Self::Ffmpeg),
            other => Err(CoreError::Validation(format!(
                "unknown packager mode '{other}'"
            ))),
        }
    }
}

fn default_chunk_idle_timeout_secs() -> u64 {
    30
}

fn default_upload_expiry_secs() -> u64 {
    86_400
}

fn default_rate_limit_burst() -> u32 {
    60
}

/// HTTP API and runtime server configuration (`[server]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub mode: ServerMode,
    pub cors_allowed_origins: Vec<String>,
    pub max_upload_bytes: u64,
    #[serde(default = "default_chunk_idle_timeout_secs")]
    pub chunk_idle_timeout_secs: u64,
    #[serde(default = "default_upload_expiry_secs")]
    pub upload_expiry_secs: u64,
    #[serde(default)]
    pub rate_limit_rps: u32,
    #[serde(default = "default_rate_limit_burst")]
    pub rate_limit_burst: u32,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "0.0.0.0".to_string(),
            port: 8080,
            mode: ServerMode::All,
            cors_allowed_origins: vec!["*".to_string()],
            max_upload_bytes: 5_368_709_120,
            chunk_idle_timeout_secs: default_chunk_idle_timeout_secs(),
            upload_expiry_secs: default_upload_expiry_secs(),
            rate_limit_rps: 0,
            rate_limit_burst: default_rate_limit_burst(),
        }
    }
}

fn default_signed_url_ttl_secs() -> u64 {
    300
}

/// Object/filesystem storage configuration (`[storage]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    pub backend: StorageBackendKind,
    pub local_root: String,
    pub s3_bucket: Option<String>,
    pub s3_region: Option<String>,
    pub s3_endpoint: Option<String>,
    pub public_base_url: Option<String>,
    pub delete_raw_after_ready: bool,
    #[serde(default)]
    pub redirect_segments_to_public_url: bool,
    #[serde(default = "default_signed_url_ttl_secs")]
    pub signed_url_ttl_secs: u64,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            backend: StorageBackendKind::Local,
            local_root: "./data/storage".to_string(),
            s3_bucket: None,
            s3_region: Some("us-east-1".to_string()),
            s3_endpoint: None,
            public_base_url: None,
            delete_raw_after_ready: false,
            redirect_segments_to_public_url: false,
            signed_url_ttl_secs: default_signed_url_ttl_secs(),
        }
    }
}

/// Metadata & queue database configuration (`[database]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DatabaseConfig {
    pub url: String,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            url: "sqlite://./data/stream.db?mode=rwc".to_string(),
        }
    }
}

/// Custom ABR rung definition under `[transcoder.custom_profiles.<name>]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustomProfileConfig {
    pub max_width: u32,
    pub max_height: u32,
    pub crf: u8,
    pub maxrate_kbps: u32,
    pub audio_kbps: u32,
}

fn default_chunk_segment_secs() -> u32 {
    20
}

fn default_chunk_max_parallel() -> usize {
    2
}

/// Transcoder and packager pipeline configuration (`[transcoder]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TranscoderConfig {
    pub accel: AccelMode,
    pub packager: PackagerMode,
    #[serde(default)]
    pub packaging_layout: PackagingLayout,
    pub max_concurrent_jobs: usize,
    pub segment_duration_secs: u32,
    pub keyframe_interval_secs: u32,
    #[serde(default)]
    pub chunk_split_min_duration_secs: u32,
    #[serde(default = "default_chunk_segment_secs")]
    pub chunk_segment_secs: u32,
    #[serde(default = "default_chunk_max_parallel")]
    pub chunk_max_parallel: usize,
    pub profiles: Vec<String>,
    pub raw_staging_dir: String,
    pub custom_profiles: BTreeMap<String, CustomProfileConfig>,
}

impl Default for TranscoderConfig {
    fn default() -> Self {
        Self {
            accel: AccelMode::Auto,
            packager: PackagerMode::Auto,
            packaging_layout: PackagingLayout::SingleFileByteRange,
            max_concurrent_jobs: 2,
            segment_duration_secs: 2,
            keyframe_interval_secs: 2,
            chunk_split_min_duration_secs: 0,
            chunk_segment_secs: default_chunk_segment_secs(),
            chunk_max_parallel: default_chunk_max_parallel(),
            profiles: vec![
                "360p".to_string(),
                "480p".to_string(),
                "720p".to_string(),
                "1080p".to_string(),
            ],
            raw_staging_dir: "./data/tmp".to_string(),
            custom_profiles: BTreeMap::new(),
        }
    }
}

/// Webhook notification delivery configuration (`[webhooks]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WebhookConfig {
    pub url: Option<String>,
    pub secret: Option<String>,
    pub timeout_secs: u64,
    pub max_retries: u32,
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            url: None,
            secret: None,
            timeout_secs: 5,
            max_retries: 3,
        }
    }
}

/// Authentication mode for API and playback endpoints (`[auth].mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthMode {
    #[default]
    Disabled,
    ApiKey,
    Jwt,
}

impl AuthMode {
    /// Returns the canonical snake_case authentication mode identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::ApiKey => "api_key",
            Self::Jwt => "jwt",
        }
    }
}

impl fmt::Display for AuthMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AuthMode {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "disabled" => Ok(Self::Disabled),
            "api_key" => Ok(Self::ApiKey),
            "jwt" => Ok(Self::Jwt),
            other => Err(CoreError::Validation(format!(
                "unknown auth mode '{other}'"
            ))),
        }
    }
}

/// Configured static API key entry mapping a secret key to a tenant and role set.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ApiKeyEntry {
    pub key: String,
    pub tenant_id: Option<String>,
    pub roles: Vec<String>,
}

fn default_allow_public_streams() -> bool {
    true
}

fn default_playback_token_ttl_secs() -> u64 {
    3600
}

/// Multi-tenant authentication and signed playback token configuration (`[auth]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthConfig {
    pub mode: AuthMode,
    pub api_keys: Vec<ApiKeyEntry>,
    pub jwt_hs256_secret: Option<String>,
    #[serde(default = "default_allow_public_streams")]
    pub allow_public_streams: bool,
    pub playback_signing_secret: Option<String>,
    #[serde(default = "default_playback_token_ttl_secs")]
    pub playback_token_ttl_secs: u64,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            mode: AuthMode::Disabled,
            api_keys: Vec::new(),
            jwt_hs256_secret: None,
            allow_public_streams: default_allow_public_streams(),
            playback_signing_secret: None,
            playback_token_ttl_secs: default_playback_token_ttl_secs(),
        }
    }
}

/// Root layered configuration for the video streaming service.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    pub server: ServerConfig,
    pub storage: StorageConfig,
    pub database: DatabaseConfig,
    pub transcoder: TranscoderConfig,
    pub webhooks: WebhookConfig,
    pub auth: AuthConfig,
}

impl AppConfig {
    /// Loads configuration from built-in defaults, optional TOML file, and `STREAM_*` env vars.
    pub fn load(path: Option<&Path>) -> CoreResult<Self> {
        let mut figment = Figment::from(Serialized::defaults(Self::default()));

        match path {
            Some(p) => {
                if !p.is_file() {
                    return Err(CoreError::Validation(format!(
                        "configuration file not found: {}",
                        p.display()
                    )));
                }
                figment = figment.merge(Toml::file(p));
            }
            None => {
                let default_path = Path::new("stream.toml");
                if default_path.is_file() {
                    figment = figment.merge(Toml::file(default_path));
                }
            }
        }

        figment = figment.merge(Env::prefixed("STREAM_").split("__"));

        let cfg: Self = figment.extract().map_err(|err| {
            CoreError::Validation(format!("failed to parse configuration: {err}"))
        })?;

        cfg.validate()?;
        Ok(cfg)
    }

    /// Validates cross-field invariants and resolves configured ABR profiles.
    pub fn validate(&self) -> CoreResult<()> {
        if self.server.host.trim().is_empty() {
            return Err(CoreError::Validation(
                "server.host must not be empty".to_string(),
            ));
        }
        if self.server.port == 0 {
            return Err(CoreError::Validation(
                "server.port must be greater than 0".to_string(),
            ));
        }
        if self.server.max_upload_bytes == 0 {
            return Err(CoreError::Validation(
                "server.max_upload_bytes must be greater than 0".to_string(),
            ));
        }
        if self.server.chunk_idle_timeout_secs == 0 {
            return Err(CoreError::Validation(
                "server.chunk_idle_timeout_secs must be greater than 0".to_string(),
            ));
        }
        if self.server.upload_expiry_secs == 0 {
            return Err(CoreError::Validation(
                "server.upload_expiry_secs must be greater than 0".to_string(),
            ));
        }
        if self.server.rate_limit_rps > 0 && self.server.rate_limit_burst == 0 {
            return Err(CoreError::Validation(
                "server.rate_limit_burst must be greater than 0 when server.rate_limit_rps > 0"
                    .to_string(),
            ));
        }

        match self.storage.backend {
            StorageBackendKind::Local => {
                if self.storage.local_root.trim().is_empty() {
                    return Err(CoreError::Validation(
                        "storage.local_root must not be empty when backend is 'local'".to_string(),
                    ));
                }
            }
            StorageBackendKind::S3 => {
                let valid_bucket = self
                    .storage
                    .s3_bucket
                    .as_deref()
                    .is_some_and(|b| !b.trim().is_empty());
                if !valid_bucket {
                    return Err(CoreError::Validation(
                        "storage.s3_bucket must be non-empty when storage.backend is 's3'"
                            .to_string(),
                    ));
                }
            }
        }

        if let Some(url) = &self.storage.public_base_url {
            validate_http_url("storage.public_base_url", url)?;
        }
        if self.storage.signed_url_ttl_secs == 0 {
            return Err(CoreError::Validation(
                "storage.signed_url_ttl_secs must be greater than 0".to_string(),
            ));
        }

        if self.database.url.trim().is_empty() {
            return Err(CoreError::Validation(
                "database.url must not be empty".to_string(),
            ));
        }

        if self.transcoder.max_concurrent_jobs == 0 {
            return Err(CoreError::Validation(
                "transcoder.max_concurrent_jobs must be greater than 0".to_string(),
            ));
        }
        if self.transcoder.segment_duration_secs == 0 {
            return Err(CoreError::Validation(
                "transcoder.segment_duration_secs must be greater than 0".to_string(),
            ));
        }
        if self.transcoder.keyframe_interval_secs == 0 {
            return Err(CoreError::Validation(
                "transcoder.keyframe_interval_secs must be greater than 0".to_string(),
            ));
        }
        if !self
            .transcoder
            .segment_duration_secs
            .is_multiple_of(self.transcoder.keyframe_interval_secs)
        {
            return Err(CoreError::Validation(format!(
                "transcoder.segment_duration_secs ({}) must be a multiple of transcoder.keyframe_interval_secs ({})",
                self.transcoder.segment_duration_secs, self.transcoder.keyframe_interval_secs
            )));
        }
        if self.transcoder.chunk_max_parallel == 0 {
            return Err(CoreError::Validation(
                "transcoder.chunk_max_parallel must be greater than 0".to_string(),
            ));
        }
        if self.transcoder.chunk_split_min_duration_secs > 0
            && self.transcoder.chunk_split_min_duration_secs < self.transcoder.chunk_segment_secs
        {
            return Err(CoreError::Validation(format!(
                "transcoder.chunk_split_min_duration_secs ({}) must be >= transcoder.chunk_segment_secs ({}) when chunk splitting is enabled",
                self.transcoder.chunk_split_min_duration_secs, self.transcoder.chunk_segment_secs
            )));
        }
        if self.transcoder.chunk_split_min_duration_secs > 0
            && self.transcoder.chunk_segment_secs < self.transcoder.keyframe_interval_secs
        {
            return Err(CoreError::Validation(format!(
                "transcoder.chunk_segment_secs ({}) must be >= transcoder.keyframe_interval_secs ({}) when chunk_split_min_duration_secs > 0",
                self.transcoder.chunk_segment_secs, self.transcoder.keyframe_interval_secs
            )));
        }
        if self.transcoder.raw_staging_dir.trim().is_empty() {
            return Err(CoreError::Validation(
                "transcoder.raw_staging_dir must not be empty".to_string(),
            ));
        }
        if self.transcoder.profiles.is_empty() {
            return Err(CoreError::Validation(
                "transcoder.profiles must contain at least one profile".to_string(),
            ));
        }

        for (name, custom) in &self.transcoder.custom_profiles {
            validate_custom_profile(name, custom)?;
        }

        let resolved = self.resolve_profiles()?;
        for profile in resolved {
            if profile.max_width == 0 || profile.max_height == 0 || profile.maxrate_kbps == 0 {
                return Err(CoreError::Validation(format!(
                    "resolved profile '{}' has zero width, height, or maxrate",
                    profile.name
                )));
            }
        }

        if let Some(url) = &self.webhooks.url {
            validate_http_url("webhooks.url", url)?;
        }
        if self.webhooks.timeout_secs == 0 {
            return Err(CoreError::Validation(
                "webhooks.timeout_secs must be greater than 0".to_string(),
            ));
        }

        match self.auth.mode {
            AuthMode::Disabled => {}
            AuthMode::ApiKey => {
                if self.auth.api_keys.is_empty() {
                    return Err(CoreError::Validation(
                        "auth.api_keys must not be empty when auth.mode is 'api_key'".to_string(),
                    ));
                }
                for (idx, entry) in self.auth.api_keys.iter().enumerate() {
                    if entry.key.trim().is_empty() {
                        return Err(CoreError::Validation(format!(
                            "auth.api_keys[{idx}].key must not be empty"
                        )));
                    }
                    if let Some(tid) = &entry.tenant_id {
                        if tid.trim().is_empty() {
                            return Err(CoreError::Validation(format!(
                                "auth.api_keys[{idx}].tenant_id must not be empty when set"
                            )));
                        }
                    }
                }
            }
            AuthMode::Jwt => {
                let has_secret = self
                    .auth
                    .jwt_hs256_secret
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty());
                if !has_secret {
                    return Err(CoreError::Validation(
                        "auth.jwt_hs256_secret must be non-empty when auth.mode is 'jwt'"
                            .to_string(),
                    ));
                }
            }
        }

        if self.auth.playback_token_ttl_secs == 0 {
            return Err(CoreError::Validation(
                "auth.playback_token_ttl_secs must be greater than 0".to_string(),
            ));
        }
        if let Some(secret) = &self.auth.playback_signing_secret {
            if secret.trim().is_empty() {
                return Err(CoreError::Validation(
                    "auth.playback_signing_secret must not be empty when set".to_string(),
                ));
            }
        }
        if !self.auth.allow_public_streams {
            let has_playback_secret = self
                .auth
                .playback_signing_secret
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
            if self.auth.mode == AuthMode::Disabled && !has_playback_secret {
                return Err(CoreError::Validation(
                    "auth.allow_public_streams = false requires auth.mode != 'disabled' or auth.playback_signing_secret to be configured"
                        .to_string(),
                ));
            }
        }

        Ok(())
    }

    /// Resolves configured profile names against built-in presets and custom overrides.
    pub fn resolve_profiles(&self) -> CoreResult<Vec<AbrProfile>> {
        let builtins = built_in_profiles();
        let mut resolved = Vec::with_capacity(self.transcoder.profiles.len());

        for name in &self.transcoder.profiles {
            if let Some(custom) = self.transcoder.custom_profiles.get(name) {
                resolved.push(AbrProfile {
                    name: name.clone(),
                    max_width: custom.max_width,
                    max_height: custom.max_height,
                    crf: custom.crf,
                    maxrate_kbps: custom.maxrate_kbps,
                    bufsize_kbps: custom.maxrate_kbps.saturating_mul(2),
                    audio_kbps: custom.audio_kbps,
                    codec: Codec::H264,
                });
            } else if let Some(builtin) = builtins.iter().find(|p| p.name == *name) {
                resolved.push(builtin.clone());
            } else {
                return Err(CoreError::Validation(format!(
                    "unknown transcoder profile '{name}'"
                )));
            }
        }

        Ok(resolved)
    }

    /// Returns the effective presigned upload URL TTL, clamped safely below `server.upload_expiry_secs`
    /// so signed upload URLs always expire before the incomplete-upload reaper runs.
    pub fn effective_presigned_ttl_secs(&self) -> u64 {
        let max_safe = (self.server.upload_expiry_secs / 2).max(1);
        self.storage.signed_url_ttl_secs.min(max_safe).max(1)
    }
}

fn validate_custom_profile(name: &str, custom: &CustomProfileConfig) -> CoreResult<()> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(CoreError::Validation(format!(
            "custom profile name '{name}' must be non-empty and contain only ASCII alphanumeric, '_' or '-' characters"
        )));
    }
    if custom.max_width == 0
        || custom.max_height == 0
        || custom.maxrate_kbps == 0
        || custom.audio_kbps == 0
    {
        return Err(CoreError::Validation(format!(
            "custom profile '{name}' must have positive dimensions, maxrate_kbps, and audio_kbps"
        )));
    }
    Ok(())
}

fn validate_http_url(field: &str, value: &str) -> CoreResult<()> {
    let rest = value
        .strip_prefix("http://")
        .or_else(|| value.strip_prefix("https://"))
        .ok_or_else(|| {
            CoreError::Validation(format!(
                "{field} must start with 'http://' or 'https://': '{value}'"
            ))
        })?;

    if value.bytes().any(|b| {
        matches!(b, b'?' | b'#' | b'@' | b'\\') || b.is_ascii_whitespace() || b.is_ascii_control()
    }) || value.chars().any(char::is_whitespace)
    {
        return Err(CoreError::Validation(format!(
            "{field} contains forbidden URL characters (userinfo, query, fragment, whitespace, or control chars): '{value}'"
        )));
    }

    let (authority, _path) = rest.split_once('/').unwrap_or((rest, ""));
    if !is_valid_http_authority(authority) {
        return Err(CoreError::Validation(format!(
            "{field} must contain a valid non-empty host[:port]: '{value}'"
        )));
    }

    Ok(())
}

fn is_valid_http_authority(authority: &str) -> bool {
    if authority.is_empty() {
        return false;
    }

    if let Some(after_open) = authority.strip_prefix('[') {
        let Some((ipv6, remainder)) = after_open.split_once(']') else {
            return false;
        };
        if ipv6.is_empty()
            || !ipv6
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || matches!(b, b':' | b'.'))
        {
            return false;
        }
        return match remainder {
            "" => true,
            port_part => port_part.strip_prefix(':').is_some_and(is_valid_port_str),
        };
    }

    let (host, port_opt) = match authority.split_once(':') {
        Some((h, p)) => (h, Some(p)),
        None => (authority, None),
    };

    if let Some(port_str) = port_opt {
        if !is_valid_port_str(port_str) {
            return false;
        }
    }

    is_valid_hostname(host)
}

fn is_valid_port_str(port_str: &str) -> bool {
    !port_str.is_empty()
        && port_str.bytes().all(|b| b.is_ascii_digit())
        && port_str.parse::<u16>().is_ok_and(|p| p > 0)
}

fn is_valid_hostname(host: &str) -> bool {
    if host.is_empty()
        || host.starts_with('.')
        || host.ends_with('.')
        || host.starts_with('-')
        || host.ends_with('-')
        || host.contains("..")
    {
        return false;
    }
    host.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::Mutex;

    use super::*;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    struct TempFileGuard {
        path: PathBuf,
    }

    impl TempFileGuard {
        fn new(contents: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("stream-core-config-{}.toml", crate::new_id()));
            fs::write(&path, contents).unwrap();
            Self { path }
        }
    }

    impl Drop for TempFileGuard {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.path);
        }
    }

    struct EnvVarGuard {
        keys: Vec<&'static str>,
    }

    impl EnvVarGuard {
        fn set(vars: &[(&'static str, &str)]) -> Self {
            for (k, v) in vars {
                std::env::set_var(k, v);
            }
            Self {
                keys: vars.iter().map(|(k, _)| *k).collect(),
            }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            for k in &self.keys {
                std::env::remove_var(k);
            }
        }
    }

    #[test]
    fn config_rejects_non_divisible_segment_and_keyframe_intervals() {
        let mut cfg = AppConfig::default();
        cfg.transcoder.segment_duration_secs = 5;
        cfg.transcoder.keyframe_interval_secs = 2;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn config_rejects_s3_without_bucket_and_resolves_custom_profiles() {
        let mut cfg = AppConfig::default();
        cfg.storage.backend = StorageBackendKind::S3;
        cfg.storage.s3_bucket = None;
        assert!(cfg.validate().is_err());

        cfg.storage.backend = StorageBackendKind::Local;
        cfg.transcoder.profiles.push("540p".into());
        cfg.transcoder.custom_profiles.insert(
            "540p".into(),
            CustomProfileConfig {
                max_width: 960,
                max_height: 540,
                crf: 22,
                maxrate_kbps: 1800,
                audio_kbps: 128,
            },
        );
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.resolve_profiles().unwrap().len(), 5);
    }

    #[test]
    fn config_defaults_match_specification_verbatim() {
        let cfg = AppConfig::default();
        assert_eq!(cfg.server.host, "0.0.0.0");
        assert_eq!(cfg.server.port, 8080);
        assert_eq!(cfg.server.mode, ServerMode::All);
        assert_eq!(cfg.server.cors_allowed_origins, vec!["*"]);
        assert_eq!(cfg.server.max_upload_bytes, 5_368_709_120);
        assert_eq!(cfg.server.chunk_idle_timeout_secs, 30);
        assert_eq!(cfg.server.upload_expiry_secs, 86_400);
        assert_eq!(cfg.server.rate_limit_rps, 0);
        assert_eq!(cfg.server.rate_limit_burst, 60);

        assert_eq!(cfg.storage.backend, StorageBackendKind::Local);
        assert_eq!(cfg.storage.local_root, "./data/storage");
        assert_eq!(cfg.storage.s3_bucket, None);
        assert_eq!(cfg.storage.s3_region.as_deref(), Some("us-east-1"));
        assert_eq!(cfg.storage.s3_endpoint, None);
        assert_eq!(cfg.storage.public_base_url, None);
        assert!(!cfg.storage.delete_raw_after_ready);
        assert!(!cfg.storage.redirect_segments_to_public_url);
        assert_eq!(cfg.storage.signed_url_ttl_secs, 300);

        assert_eq!(cfg.database.url, "sqlite://./data/stream.db?mode=rwc");

        assert_eq!(cfg.transcoder.accel, AccelMode::Auto);
        assert_eq!(cfg.transcoder.packager, PackagerMode::Auto);
        assert_eq!(
            cfg.transcoder.packaging_layout,
            PackagingLayout::SingleFileByteRange
        );
        assert_eq!(cfg.transcoder.max_concurrent_jobs, 2);
        assert_eq!(cfg.transcoder.segment_duration_secs, 2);
        assert_eq!(cfg.transcoder.keyframe_interval_secs, 2);
        assert_eq!(cfg.transcoder.chunk_split_min_duration_secs, 0);
        assert_eq!(cfg.transcoder.chunk_segment_secs, 20);
        assert_eq!(cfg.transcoder.chunk_max_parallel, 2);
        assert_eq!(
            cfg.transcoder.profiles,
            vec!["360p", "480p", "720p", "1080p"]
        );
        assert_eq!(cfg.transcoder.raw_staging_dir, "./data/tmp");
        assert!(cfg.transcoder.custom_profiles.is_empty());

        assert_eq!(cfg.webhooks.url, None);
        assert_eq!(cfg.webhooks.secret, None);
        assert_eq!(cfg.webhooks.timeout_secs, 5);
        assert_eq!(cfg.webhooks.max_retries, 3);

        assert_eq!(cfg.auth.mode, AuthMode::Disabled);
        assert!(cfg.auth.api_keys.is_empty());
        assert_eq!(cfg.auth.jwt_hs256_secret, None);
        assert!(cfg.auth.allow_public_streams);
        assert_eq!(cfg.auth.playback_signing_secret, None);
        assert_eq!(cfg.auth.playback_token_ttl_secs, 3600);
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn config_validates_auth_and_rate_limit_invariants() {
        let mut cfg = AppConfig::default();
        cfg.server.rate_limit_rps = 10;
        cfg.server.rate_limit_burst = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = AppConfig::default();
        cfg.auth.mode = AuthMode::ApiKey;
        assert!(cfg.validate().is_err());
        cfg.auth.api_keys.push(ApiKeyEntry {
            key: "   ".into(),
            tenant_id: Some("tenant-a".into()),
            roles: vec![],
        });
        assert!(cfg.validate().is_err());
        cfg.auth.api_keys[0].key = "k-123".into();
        cfg.auth.api_keys[0].tenant_id = Some(" ".into());
        assert!(cfg.validate().is_err());
        cfg.auth.api_keys[0].tenant_id = Some("tenant-a".into());
        assert!(cfg.validate().is_ok());

        let mut cfg = AppConfig::default();
        cfg.auth.mode = AuthMode::Jwt;
        assert!(cfg.validate().is_err());
        cfg.auth.jwt_hs256_secret = Some("".into());
        assert!(cfg.validate().is_err());
        cfg.auth.jwt_hs256_secret = Some("jwt-secret".into());
        assert!(cfg.validate().is_ok());

        let mut cfg = AppConfig::default();
        cfg.auth.allow_public_streams = false;
        assert!(cfg.validate().is_err());
        cfg.auth.playback_signing_secret = Some("  ".into());
        assert!(cfg.validate().is_err());
        cfg.auth.playback_signing_secret = Some("play-secret".into());
        assert!(cfg.validate().is_ok());

        cfg.auth.playback_token_ttl_secs = 0;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn config_validates_numeric_bounds_urls_and_unknown_profiles() {
        let mut cfg = AppConfig::default();
        cfg.server.port = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = AppConfig::default();
        cfg.server.max_upload_bytes = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = AppConfig::default();
        cfg.server.chunk_idle_timeout_secs = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = AppConfig::default();
        cfg.server.upload_expiry_secs = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = AppConfig::default();
        cfg.transcoder.max_concurrent_jobs = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = AppConfig::default();
        cfg.transcoder.segment_duration_secs = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = AppConfig::default();
        cfg.transcoder.keyframe_interval_secs = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = AppConfig::default();
        cfg.transcoder.chunk_max_parallel = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = AppConfig::default();
        cfg.transcoder.chunk_split_min_duration_secs = 120;
        cfg.transcoder.chunk_segment_secs = 1;
        cfg.transcoder.keyframe_interval_secs = 2;
        assert!(cfg.validate().is_err());

        // Disabled chunk splitting allows chunk_segment_secs < keyframe_interval_secs.
        let mut cfg = AppConfig::default();
        cfg.transcoder.chunk_split_min_duration_secs = 0;
        cfg.transcoder.chunk_segment_secs = 1;
        cfg.transcoder.keyframe_interval_secs = 2;
        assert!(cfg.validate().is_ok());

        // Enabled chunk splitting requires chunk_split_min_duration_secs >= chunk_segment_secs.
        let mut cfg = AppConfig::default();
        cfg.transcoder.chunk_split_min_duration_secs = 10;
        cfg.transcoder.chunk_segment_secs = 20;
        cfg.transcoder.keyframe_interval_secs = 2;
        assert!(cfg.validate().is_err());

        // Custom profile names must be non-empty and restricted to [a-zA-Z0-9_-].
        for bad_name in ["", "bad name", "bad/name", "bad.name", "bad'name"] {
            let mut cfg = AppConfig::default();
            cfg.transcoder.custom_profiles.insert(
                bad_name.to_string(),
                CustomProfileConfig {
                    max_width: 960,
                    max_height: 540,
                    crf: 22,
                    maxrate_kbps: 1800,
                    audio_kbps: 128,
                },
            );
            assert!(
                cfg.validate().is_err(),
                "expected invalid custom profile name '{bad_name}' to be rejected"
            );
        }

        let mut cfg = AppConfig::default();
        cfg.transcoder.profiles.push("custom_540-p".to_string());
        cfg.transcoder.custom_profiles.insert(
            "custom_540-p".to_string(),
            CustomProfileConfig {
                max_width: 960,
                max_height: 540,
                crf: 22,
                maxrate_kbps: 1800,
                audio_kbps: 128,
            },
        );
        assert!(cfg.validate().is_ok());

        let mut cfg = AppConfig::default();
        cfg.storage.public_base_url = Some("ftp://invalid.example.com".into());
        assert!(cfg.validate().is_err());

        for bad_url in [
            "https:///",
            "https://",
            "https://user@host",
            "https://host/path?a=1",
            "https://host/path#frag",
            "https://host:0/cdn",
            "https://host:abc/cdn",
            "https://host /cdn",
            "https://host\n/cdn",
            "https://:8080/cdn",
            "https://.example.com",
        ] {
            let mut cfg = AppConfig::default();
            cfg.storage.public_base_url = Some(bad_url.into());
            assert!(
                cfg.validate().is_err(),
                "expected invalid URL to be rejected: {bad_url}"
            );
        }

        for good_url in [
            "https://cdn.example.com/media",
            "https://example.com:8080/cdn",
            "http://localhost:9000",
            "http://[::1]:8080/cdn",
        ] {
            let mut cfg = AppConfig::default();
            cfg.storage.public_base_url = Some(good_url.into());
            assert!(
                cfg.validate().is_ok(),
                "expected valid URL to be accepted: {good_url}"
            );
        }

        let mut cfg = AppConfig::default();
        cfg.storage.signed_url_ttl_secs = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = AppConfig::default();
        cfg.transcoder.profiles.push("4k_unknown".into());
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn config_load_errors_on_missing_explicit_file() {
        let _guard = ENV_LOCK.lock().unwrap();
        let missing = std::env::temp_dir().join(format!("does-not-exist-{}.toml", crate::new_id()));
        let err = AppConfig::load(Some(&missing)).unwrap_err();
        assert_eq!(err.code(), "validation");
    }

    #[test]
    fn config_load_layers_defaults_toml_and_env_overrides() {
        let _lock = ENV_LOCK.lock().unwrap();
        let toml_file = TempFileGuard::new(
            r#"
[server]
port = 9090
mode = "api"

[storage]
backend = "s3"
s3_bucket = "my-stream-bucket"
public_base_url = "https://cdn.example.com"

[transcoder]
accel = "videotoolbox"
packager = "shaka"
profiles = ["360p", "540p"]

[transcoder.custom_profiles.540p]
max_width = 960
max_height = 540
crf = 22
maxrate_kbps = 1800
audio_kbps = 128
"#,
        );

        let _env = EnvVarGuard::set(&[
            ("STREAM_SERVER__PORT", "9191"),
            ("STREAM_TRANSCODER__MAX_CONCURRENT_JOBS", "4"),
        ]);

        let cfg = AppConfig::load(Some(&toml_file.path)).unwrap();
        assert_eq!(cfg.server.port, 9191);
        assert_eq!(cfg.server.mode, ServerMode::Api);
        assert_eq!(cfg.storage.backend, StorageBackendKind::S3);
        assert_eq!(cfg.storage.s3_bucket.as_deref(), Some("my-stream-bucket"));
        assert_eq!(
            cfg.storage.public_base_url.as_deref(),
            Some("https://cdn.example.com")
        );
        assert_eq!(cfg.transcoder.accel, AccelMode::VideoToolbox);
        assert_eq!(cfg.transcoder.packager, PackagerMode::Shaka);
        assert_eq!(cfg.transcoder.max_concurrent_jobs, 4);

        let profiles = cfg.resolve_profiles().unwrap();
        assert_eq!(profiles.len(), 2);
        assert_eq!(profiles[1].name, "540p");
        assert_eq!(profiles[1].bufsize_kbps, 3600);
    }

    #[test]
    fn config_load_without_path_uses_defaults_when_stream_toml_absent() {
        let _lock = ENV_LOCK.lock().unwrap();
        let cfg = AppConfig::load(None).unwrap();
        assert_eq!(cfg, AppConfig::default());
    }

    #[test]
    fn effective_presigned_ttl_clamps_below_upload_expiry() {
        let mut cfg = AppConfig::default();
        assert_eq!(cfg.effective_presigned_ttl_secs(), 300);

        cfg.server.upload_expiry_secs = 120;
        cfg.storage.signed_url_ttl_secs = 300;
        assert_eq!(cfg.effective_presigned_ttl_secs(), 60);

        cfg.server.upload_expiry_secs = 1;
        assert_eq!(cfg.effective_presigned_ttl_secs(), 1);
    }
}
