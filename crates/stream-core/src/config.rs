//! Layered configuration loading (`figment`) and startup validation for `stream-core`.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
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
    #[serde(rename = "worker-once")]
    WorkerOnce,
    #[serde(rename = "worker-http")]
    WorkerHttp,
}

impl ServerMode {
    /// Returns the canonical lowercase mode identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Api => "api",
            Self::Worker => "worker",
            Self::WorkerOnce => "worker-once",
            Self::WorkerHttp => "worker-http",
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
            "worker-once" | "worker_once" => Ok(Self::WorkerOnce),
            "worker-http" | "worker_http" => Ok(Self::WorkerHttp),
            other => Err(CoreError::Validation(format!(
                "unknown server mode '{other}'"
            ))),
        }
    }
}

/// Deserializes either a JSON/TOML sequence (`["360p","720p"]`) or a comma-separated string (`"360p,720p"`).
pub fn deserialize_string_or_seq<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct StringOrSeqVisitor;

    impl<'de> serde::de::Visitor<'de> for StringOrSeqVisitor {
        type Value = Vec<String>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a sequence of strings or comma-separated string")
        }

        fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            let trimmed = v.trim();
            if trimmed.is_empty() {
                return Ok(Vec::new());
            }
            if trimmed.starts_with('[') {
                if let Ok(parsed) = serde_json::from_str::<Vec<String>>(trimmed) {
                    return Ok(parsed
                        .into_iter()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect());
                }
            }
            Ok(trimmed
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect())
        }

        fn visit_string<E>(self, v: String) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            self.visit_str(&v)
        }

        fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
        where
            A: serde::de::SeqAccess<'de>,
        {
            let mut out = Vec::new();
            while let Some(elem) = seq.next_element::<String>()? {
                out.push(elem);
            }
            Ok(out)
        }
    }

    deserializer.deserialize_any(StringOrSeqVisitor)
}

/// Object/file storage backend selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageBackendKind {
    #[default]
    Local,
    S3,
    Azblob,
    Gcs,
}

impl StorageBackendKind {
    /// Returns the canonical lowercase backend identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::S3 => "s3",
            Self::Azblob => "azblob",
            Self::Gcs => "gcs",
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
            "azblob" | "azure" | "azure_blob" => Ok(Self::Azblob),
            "gcs" => Ok(Self::Gcs),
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
    172_800
}

fn default_enable_upload_resumption() -> bool {
    true
}

fn default_rate_limit_burst() -> u32 {
    60
}

fn default_streams_rate_limit_burst() -> u32 {
    300
}

fn default_shutdown_grace_secs() -> u64 {
    15
}

fn default_readiness_timeout_ms() -> u64 {
    1000
}

/// HTTP API and runtime server configuration (`[server]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub mode: ServerMode,
    #[serde(deserialize_with = "deserialize_string_or_seq")]
    pub cors_allowed_origins: Vec<String>,
    pub max_upload_bytes: u64,
    #[serde(default = "default_chunk_idle_timeout_secs")]
    pub chunk_idle_timeout_secs: u64,
    #[serde(default = "default_upload_expiry_secs")]
    pub upload_expiry_secs: u64,
    #[serde(default = "default_enable_upload_resumption")]
    pub enable_upload_resumption: bool,
    #[serde(default)]
    pub rate_limit_rps: u32,
    #[serde(default = "default_rate_limit_burst")]
    pub rate_limit_burst: u32,
    #[serde(default)]
    pub streams_rate_limit_rps: u32,
    #[serde(default = "default_streams_rate_limit_burst")]
    pub streams_rate_limit_burst: u32,
    #[serde(default, deserialize_with = "deserialize_string_or_seq")]
    pub trusted_proxies: Vec<String>,
    #[serde(default = "default_shutdown_grace_secs")]
    pub shutdown_grace_secs: u64,
    #[serde(default = "default_readiness_timeout_ms")]
    pub readiness_timeout_ms: u64,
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
            enable_upload_resumption: default_enable_upload_resumption(),
            rate_limit_rps: 0,
            rate_limit_burst: default_rate_limit_burst(),
            streams_rate_limit_rps: 0,
            streams_rate_limit_burst: default_streams_rate_limit_burst(),
            trusted_proxies: Vec::new(),
            shutdown_grace_secs: default_shutdown_grace_secs(),
            readiness_timeout_ms: default_readiness_timeout_ms(),
        }
    }
}

fn default_signed_url_ttl_secs() -> u64 {
    300
}

/// Edge URL signing strategy used when offloading binary segment delivery via HTTP redirects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeSigningMode {
    #[default]
    Auto,
    PresignedGet,
    CloudflareHmac,
    #[serde(rename = "cloudfront_signed_url")]
    CloudFrontSignedUrl,
    #[serde(rename = "cloudfront_prefix")]
    CloudFrontPrefix,
    None,
}

impl EdgeSigningMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::PresignedGet => "presigned_get",
            Self::CloudflareHmac => "cloudflare_hmac",
            Self::CloudFrontSignedUrl => "cloudfront_signed_url",
            Self::CloudFrontPrefix => "cloudfront_prefix",
            Self::None => "none",
        }
    }
}

impl FromStr for EdgeSigningMode {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "presigned_get" | "presigned" => Ok(Self::PresignedGet),
            "cloudflare_hmac" | "cloudflare" => Ok(Self::CloudflareHmac),
            "cloudfront_signed_url" | "cloudfront" => Ok(Self::CloudFrontSignedUrl),
            "cloudfront_prefix" => Ok(Self::CloudFrontPrefix),
            "none" | "disabled" => Ok(Self::None),
            other => Err(CoreError::Validation(format!(
                "unknown edge_signing_mode '{other}'"
            ))),
        }
    }
}

/// Object/filesystem storage configuration (`[storage]`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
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
    #[serde(default)]
    pub edge_signing_mode: EdgeSigningMode,
    pub edge_hmac_secret: Option<String>,
    pub cloudfront_key_pair_id: Option<String>,
    pub cloudfront_private_key_pem: Option<String>,
    #[serde(default)]
    pub allow_private_endpoints: bool,
    #[serde(default)]
    pub s3_virtual_host_style: bool,
}

impl fmt::Debug for StorageConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageConfig")
            .field("backend", &self.backend)
            .field("local_root", &self.local_root)
            .field("s3_bucket", &self.s3_bucket)
            .field("s3_region", &self.s3_region)
            .field(
                "s3_endpoint",
                &self.s3_endpoint.as_deref().map(redact_url_userinfo),
            )
            .field(
                "public_base_url",
                &self.public_base_url.as_deref().map(redact_url_userinfo),
            )
            .field("delete_raw_after_ready", &self.delete_raw_after_ready)
            .field(
                "redirect_segments_to_public_url",
                &self.redirect_segments_to_public_url,
            )
            .field("signed_url_ttl_secs", &self.signed_url_ttl_secs)
            .field("edge_signing_mode", &self.edge_signing_mode)
            .field("allow_private_endpoints", &self.allow_private_endpoints)
            .field("s3_virtual_host_style", &self.s3_virtual_host_style)
            .field(
                "edge_hmac_secret",
                &self.edge_hmac_secret.as_ref().map(|_| "[redacted]"),
            )
            .field("cloudfront_key_pair_id", &self.cloudfront_key_pair_id)
            .field(
                "cloudfront_private_key_pem",
                &self
                    .cloudfront_private_key_pem
                    .as_ref()
                    .map(|_| "[redacted]"),
            )
            .finish()
    }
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
            edge_signing_mode: EdgeSigningMode::Auto,
            edge_hmac_secret: None,
            cloudfront_key_pair_id: None,
            cloudfront_private_key_pem: None,
            allow_private_endpoints: false,
            s3_virtual_host_style: false,
        }
    }
}

/// Supported relational metadata/queue database backends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DatabaseBackendKind {
    #[default]
    Sqlite,
    Postgres,
}

impl DatabaseBackendKind {
    /// Returns the canonical lowercase database backend identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Sqlite => "sqlite",
            Self::Postgres => "postgres",
        }
    }
}

impl fmt::Display for DatabaseBackendKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

fn default_database_max_connections() -> u32 {
    16
}

fn default_database_worker_max_connections() -> u32 {
    4
}

fn default_database_acquire_timeout_secs() -> u64 {
    5
}

fn default_database_statement_timeout_secs() -> u64 {
    30
}

fn default_database_connect_retry_max_wait_secs() -> u64 {
    30
}

/// Metadata & queue database configuration (`[database]`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DatabaseConfig {
    pub url: String,
    #[serde(default = "default_database_max_connections")]
    pub max_connections: u32,
    #[serde(default)]
    pub worker_max_connections: Option<u32>,
    #[serde(default = "default_database_acquire_timeout_secs")]
    pub acquire_timeout_secs: u64,
    #[serde(default = "default_database_statement_timeout_secs")]
    pub statement_timeout_secs: u64,
    #[serde(default = "default_database_connect_retry_max_wait_secs")]
    pub connect_retry_max_wait_secs: u64,
}

impl std::fmt::Debug for DatabaseConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabaseConfig")
            .field("url", &redact_db_url(&self.url))
            .field("max_connections", &self.max_connections)
            .field("worker_max_connections", &self.worker_max_connections)
            .field("acquire_timeout_secs", &self.acquire_timeout_secs)
            .field("statement_timeout_secs", &self.statement_timeout_secs)
            .field(
                "connect_retry_max_wait_secs",
                &self.connect_retry_max_wait_secs,
            )
            .finish()
    }
}

fn redact_db_url(raw: &str) -> String {
    let trimmed = raw.trim();
    let base_redacted = redact_url_userinfo(trimmed);
    if let Ok(mut parsed) = url::Url::parse(&base_redacted) {
        let mut modified = false;
        let pairs: Vec<(String, String)> = parsed
            .query_pairs()
            .map(|(k, v)| {
                if matches!(
                    k.trim().to_ascii_lowercase().as_str(),
                    "password" | "sslpassword" | "pass" | "secret" | "token"
                ) {
                    modified = true;
                    (k.into_owned(), "REDACTED".to_string())
                } else {
                    (k.into_owned(), v.into_owned())
                }
            })
            .collect();
        if modified {
            parsed.query_pairs_mut().clear().extend_pairs(pairs);
            return redact_url_userinfo(parsed.as_str());
        }
    }
    base_redacted
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            url: "sqlite://./data/stream.db?mode=rwc".to_string(),
            max_connections: default_database_max_connections(),
            worker_max_connections: None,
            acquire_timeout_secs: default_database_acquire_timeout_secs(),
            statement_timeout_secs: default_database_statement_timeout_secs(),
            connect_retry_max_wait_secs: default_database_connect_retry_max_wait_secs(),
        }
    }
}

impl DatabaseConfig {
    /// Returns the mode-appropriate DB connection pool cap (compact pool for workers).
    pub fn effective_max_connections(&self, mode: ServerMode) -> u32 {
        match mode {
            ServerMode::Worker | ServerMode::WorkerOnce | ServerMode::WorkerHttp => self
                .worker_max_connections
                .unwrap_or_else(default_database_worker_max_connections)
                .max(1),
            ServerMode::All | ServerMode::Api => self.max_connections.max(1),
        }
    }

    /// Detects the relational database backend implied by `url`.
    pub fn backend_kind(&self) -> CoreResult<DatabaseBackendKind> {
        let trimmed = self.url.trim();
        if trimmed.is_empty() {
            return Err(CoreError::Validation(
                "database.url must not be empty".to_string(),
            ));
        }
        let lower = trimmed.to_ascii_lowercase();
        if lower.starts_with("postgres://") || lower.starts_with("postgresql://") {
            return Ok(DatabaseBackendKind::Postgres);
        }
        if lower.starts_with("sqlite:") || lower == ":memory:" {
            return Ok(DatabaseBackendKind::Sqlite);
        }
        if !trimmed.contains("://") && !looks_like_non_sqlite_scheme(trimmed) {
            return Ok(DatabaseBackendKind::Sqlite);
        }
        Err(CoreError::Validation(format!(
            "unsupported database.url scheme in '{trimmed}' (expected sqlite:// or postgres://)"
        )))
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

fn default_distributed_split_min_secs() -> u64 {
    300
}

fn default_min_free_staging_bytes() -> u64 {
    512 * 1024 * 1024
}

fn default_encryption_mode() -> String {
    "none".to_string()
}

fn default_encode_preset() -> String {
    "veryfast".to_string()
}

fn default_probe_timeout_secs() -> u64 {
    60
}

fn default_transcode_timeout_secs() -> u64 {
    7200
}

/// Validates and normalizes an x264/QSV/NVENC encoding speed preset name.
pub fn validate_encode_preset(raw: &str) -> CoreResult<String> {
    let normalized = raw.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "ultrafast" | "superfast" | "veryfast" | "faster" | "fast" | "medium" | "slow"
        | "slower" | "veryslow" => Ok(normalized),
        other => Err(CoreError::Validation(format!(
            "unsupported encode_preset '{other}'; expected ultrafast, superfast, veryfast, faster, fast, medium, slow, slower, or veryslow"
        ))),
    }
}

/// Validates an optional maximum output framerate cap (`1..=240` fps when set).
pub fn validate_max_fps(max_fps: Option<u32>) -> CoreResult<()> {
    if let Some(fps) = max_fps {
        if fps == 0 || fps > 240 {
            return Err(CoreError::Validation(format!(
                "max_fps ({fps}) must be between 1 and 240"
            )));
        }
    }
    Ok(())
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
    /// Enables multi-worker distributed GOP chunk fan-out (`split -> chunk -> stitch`).
    #[serde(default)]
    pub distributed_chunking: bool,
    /// Minimum source duration in seconds before distributed chunking activates (default `300`, >= `1`).
    #[serde(default = "default_distributed_split_min_secs")]
    pub distributed_split_min_secs: u64,
    #[serde(deserialize_with = "deserialize_string_or_seq")]
    pub profiles: Vec<String>,
    pub raw_staging_dir: String,
    /// Minimum free filesystem bytes required on `raw_staging_dir` before claiming new jobs (`0` disables check).
    #[serde(default = "default_min_free_staging_bytes")]
    pub min_free_staging_bytes: u64,
    /// When true and input is already compliant H.264/AAC MP4, remuxes compatible source without re-encoding.
    #[serde(default)]
    pub remux_if_compatible: bool,
    /// Media encryption mode: `"none"`, `"aes128"`, or `"cenc_clear_key"`.
    #[serde(default = "default_encryption_mode")]
    pub encryption_mode: String,
    /// Software/QSV encoder speed preset (`ultrafast`, `superfast`, `veryfast`, `faster`, `fast`, `medium`, `slow`, `slower`, `veryslow`).
    #[serde(default = "default_encode_preset")]
    pub encode_preset: String,
    /// Thread cap per ffmpeg transcode process (`0` = auto-balanced across parallel chunks).
    #[serde(default)]
    pub ffmpeg_threads: usize,
    /// Optional maximum output framerate cap (`None` = preserve source fps clamped to `15..=60`).
    #[serde(default)]
    pub max_fps: Option<u32>,
    /// Maximum wall-clock seconds allowed for a single media probe (`ffprobe`) invocation.
    #[serde(default = "default_probe_timeout_secs")]
    pub probe_timeout_secs: u64,
    /// Maximum wall-clock seconds allowed for a single transcode/package subprocess invocation.
    #[serde(default = "default_transcode_timeout_secs")]
    pub transcode_timeout_secs: u64,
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
            distributed_chunking: false,
            distributed_split_min_secs: default_distributed_split_min_secs(),
            profiles: vec![
                "360p".to_string(),
                "480p".to_string(),
                "720p".to_string(),
                "1080p".to_string(),
            ],
            raw_staging_dir: "./data/tmp".to_string(),
            min_free_staging_bytes: default_min_free_staging_bytes(),
            remux_if_compatible: false,
            encryption_mode: default_encryption_mode(),
            encode_preset: default_encode_preset(),
            ffmpeg_threads: 0,
            max_fps: None,
            probe_timeout_secs: default_probe_timeout_secs(),
            transcode_timeout_secs: default_transcode_timeout_secs(),
            custom_profiles: BTreeMap::new(),
        }
    }
}

/// Webhook notification delivery configuration (`[webhooks]`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WebhookConfig {
    pub url: Option<String>,
    pub secret: Option<String>,
    pub timeout_secs: u64,
    pub max_retries: u32,
    #[serde(default)]
    pub allow_private_urls: bool,
}

impl std::fmt::Debug for WebhookConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebhookConfig")
            .field("url", &self.url.as_deref().map(redact_url_userinfo))
            .field("secret", &self.secret.as_ref().map(|_| "[redacted]"))
            .field("timeout_secs", &self.timeout_secs)
            .field("max_retries", &self.max_retries)
            .field("allow_private_urls", &self.allow_private_urls)
            .finish()
    }
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            url: None,
            secret: None,
            timeout_secs: 5,
            max_retries: 3,
            allow_private_urls: false,
        }
    }
}

/// Optional external queue broker backend (`[queue].backend`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueBackendKind {
    #[default]
    Sql,
    RedisStreams,
    HttpBridge,
}

impl QueueBackendKind {
    /// Returns the canonical snake_case queue backend identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Sql => "sql",
            Self::RedisStreams => "redis_streams",
            Self::HttpBridge => "http_bridge",
        }
    }
}

impl fmt::Display for QueueBackendKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for QueueBackendKind {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "sql" | "sql_poll" => Ok(Self::Sql),
            "redis_streams" | "redis" => Ok(Self::RedisStreams),
            "http_bridge" | "http" => Ok(Self::HttpBridge),
            other => Err(CoreError::Validation(format!(
                "unknown queue backend '{other}'"
            ))),
        }
    }
}

fn default_redis_stream_key() -> String {
    "stream:transcode:jobs".to_string()
}

fn default_redis_consumer_group() -> String {
    "stream-workers".to_string()
}

/// Optional external queue push/pop transport configuration (`[queue]`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct QueueConfig {
    pub backend: QueueBackendKind,
    pub redis_url: Option<String>,
    #[serde(default = "default_redis_stream_key")]
    pub redis_stream_key: String,
    #[serde(default = "default_redis_consumer_group")]
    pub redis_consumer_group: String,
    pub redis_consumer_name: Option<String>,
    #[serde(default)]
    pub redis_tls: bool,
    pub bridge_publish_url: Option<String>,
    pub bridge_receive_url: Option<String>,
    pub bridge_ack_url: Option<String>,
    pub bridge_auth_token: Option<String>,
    #[serde(default)]
    pub allow_private_endpoints: bool,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            backend: QueueBackendKind::Sql,
            redis_url: None,
            redis_stream_key: default_redis_stream_key(),
            redis_consumer_group: default_redis_consumer_group(),
            redis_consumer_name: None,
            redis_tls: false,
            bridge_publish_url: None,
            bridge_receive_url: None,
            bridge_ack_url: None,
            bridge_auth_token: None,
            allow_private_endpoints: false,
        }
    }
}

/// Redacts embedded `userinfo@` credentials from a URL string before logging or `Debug` formatting.
pub fn redact_url_userinfo(raw: &str) -> String {
    let Some((scheme, rest)) = raw.split_once("://") else {
        return match raw.split_once('@') {
            Some((_, after)) => format!("[redacted]@{after}"),
            None => raw.to_string(),
        };
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, suffix) = rest.split_at(authority_end);
    match authority.rsplit_once('@') {
        Some((_, host_port)) => format!("{scheme}://[redacted]@{host_port}{suffix}"),
        None => raw.to_string(),
    }
}

impl fmt::Debug for QueueConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueConfig")
            .field("backend", &self.backend)
            .field(
                "redis_url",
                &self.redis_url.as_deref().map(redact_url_userinfo),
            )
            .field("redis_stream_key", &self.redis_stream_key)
            .field("redis_consumer_group", &self.redis_consumer_group)
            .field("redis_consumer_name", &self.redis_consumer_name)
            .field("redis_tls", &self.redis_tls)
            .field(
                "bridge_publish_url",
                &self.bridge_publish_url.as_deref().map(redact_url_userinfo),
            )
            .field(
                "bridge_receive_url",
                &self.bridge_receive_url.as_deref().map(redact_url_userinfo),
            )
            .field(
                "bridge_ack_url",
                &self.bridge_ack_url.as_deref().map(redact_url_userinfo),
            )
            .field(
                "bridge_auth_token",
                &self.bridge_auth_token.as_ref().map(|_| "[redacted]"),
            )
            .field("allow_private_endpoints", &self.allow_private_endpoints)
            .finish()
    }
}

/// Optional external KMS key-wrapping provider (`[kms].provider`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KmsProviderKind {
    #[default]
    Local,
    VaultTransit,
    AwsKmsHttp,
}

impl KmsProviderKind {
    /// Returns the canonical snake_case KMS provider identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::VaultTransit => "vault_transit",
            Self::AwsKmsHttp => "aws_kms_http",
        }
    }
}

impl fmt::Display for KmsProviderKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for KmsProviderKind {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "local" => Ok(Self::Local),
            "vault_transit" | "vault" => Ok(Self::VaultTransit),
            "aws_kms_http" | "aws_kms" => Ok(Self::AwsKmsHttp),
            other => Err(CoreError::Validation(format!(
                "unknown kms provider '{other}'"
            ))),
        }
    }
}

fn default_vault_transit_mount() -> String {
    "transit".to_string()
}

fn default_kms_timeout_secs() -> u64 {
    10
}

/// External KMS / HSM envelope-encryption configuration (`[kms]`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct KmsConfig {
    pub provider: KmsProviderKind,
    /// Base URL for Vault Transit (`https://vault.example.com`) or custom AWS KMS HTTP endpoint.
    pub endpoint: Option<String>,
    /// Vault Transit key name or AWS KMS Key ID / ARN / alias.
    pub key_id: Option<String>,
    /// Vault Transit secrets-engine mount path (defaults to `"transit"`).
    #[serde(default = "default_vault_transit_mount")]
    pub vault_mount: String,
    /// Vault token (falls back to `VAULT_TOKEN` env var when unset).
    pub vault_token: Option<String>,
    /// Optional Vault Enterprise / HCP Vault namespace (`X-Vault-Namespace`).
    pub vault_namespace: Option<String>,
    /// AWS region used for `aws_kms_http` SigV4 signing (falls back to `AWS_REGION` / `us-east-1`).
    pub aws_region: Option<String>,
    /// Request timeout in seconds for KMS HTTP calls (must be > 0).
    #[serde(default = "default_kms_timeout_secs")]
    pub timeout_secs: u64,
    /// Allow private/loopback KMS URLs (for local Vault dev or mock KMS; cloud IMDS remains blocked).
    #[serde(default)]
    pub allow_private_endpoints: bool,
}

impl Default for KmsConfig {
    fn default() -> Self {
        Self {
            provider: KmsProviderKind::Local,
            endpoint: None,
            key_id: None,
            vault_mount: default_vault_transit_mount(),
            vault_token: None,
            vault_namespace: None,
            aws_region: None,
            timeout_secs: default_kms_timeout_secs(),
            allow_private_endpoints: false,
        }
    }
}

impl fmt::Debug for KmsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KmsConfig")
            .field("provider", &self.provider)
            .field(
                "endpoint",
                &self.endpoint.as_deref().map(redact_url_userinfo),
            )
            .field("key_id", &self.key_id)
            .field("vault_mount", &self.vault_mount)
            .field(
                "vault_token",
                &self.vault_token.as_ref().map(|_| "[redacted]"),
            )
            .field("vault_namespace", &self.vault_namespace)
            .field("aws_region", &self.aws_region)
            .field("timeout_secs", &self.timeout_secs)
            .field("allow_private_endpoints", &self.allow_private_endpoints)
            .finish()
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
    Oidc,
}

impl AuthMode {
    /// Returns the canonical snake_case authentication mode identifier.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::ApiKey => "api_key",
            Self::Jwt => "jwt",
            Self::Oidc => "oidc",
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
            "oidc" => Ok(Self::Oidc),
            other => Err(CoreError::Validation(format!(
                "unknown auth mode '{other}'"
            ))),
        }
    }
}

/// Configured static API key entry mapping a secret key to a tenant and role set.
#[derive(Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ApiKeyEntry {
    pub key: String,
    pub tenant_id: Option<String>,
    pub roles: Vec<String>,
}

impl std::fmt::Debug for ApiKeyEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiKeyEntry")
            .field("key", &"[redacted]")
            .field("tenant_id", &self.tenant_id)
            .field("roles", &self.roles)
            .finish()
    }
}

fn default_allow_public_streams() -> bool {
    true
}

fn default_playback_token_ttl_secs() -> u64 {
    3600
}

/// Minimum byte length required for HMAC-SHA256 secrets (`jwt_hs256_secret`, `playback_signing_secret`).
pub const MIN_HMAC_SECRET_BYTES: usize = 32;

/// Multi-tenant authentication and signed playback token configuration (`[auth]`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthConfig {
    pub mode: AuthMode,
    pub api_keys: Vec<ApiKeyEntry>,
    pub jwt_hs256_secret: Option<String>,
    pub jwt_issuer: Option<String>,
    pub jwt_audience: Option<String>,
    pub oidc_jwks_uri: Option<String>,
    pub oidc_tenant_claim: Option<String>,
    #[serde(default = "default_allow_public_streams")]
    pub allow_public_streams: bool,
    pub playback_signing_secret: Option<String>,
    #[serde(default = "default_playback_token_ttl_secs")]
    pub playback_token_ttl_secs: u64,
}

impl std::fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthConfig")
            .field("mode", &self.mode)
            .field("api_keys", &self.api_keys)
            .field(
                "jwt_hs256_secret",
                &self.jwt_hs256_secret.as_ref().map(|_| "[redacted]"),
            )
            .field("jwt_issuer", &self.jwt_issuer)
            .field("jwt_audience", &self.jwt_audience)
            .field(
                "oidc_jwks_uri",
                &self.oidc_jwks_uri.as_deref().map(redact_url_userinfo),
            )
            .field("oidc_tenant_claim", &self.oidc_tenant_claim)
            .field("allow_public_streams", &self.allow_public_streams)
            .field(
                "playback_signing_secret",
                &self.playback_signing_secret.as_ref().map(|_| "[redacted]"),
            )
            .field("playback_token_ttl_secs", &self.playback_token_ttl_secs)
            .finish()
    }
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            mode: AuthMode::Disabled,
            api_keys: Vec::new(),
            jwt_hs256_secret: None,
            jwt_issuer: None,
            jwt_audience: None,
            oidc_jwks_uri: None,
            oidc_tenant_claim: None,
            allow_public_streams: default_allow_public_streams(),
            playback_signing_secret: None,
            playback_token_ttl_secs: default_playback_token_ttl_secs(),
        }
    }
}

fn looks_like_non_sqlite_scheme(raw: &str) -> bool {
    let Some((prefix, rest)) = raw.split_once(':') else {
        return false;
    };
    if prefix.is_empty() || prefix.contains('/') || prefix.contains('\\') {
        return false;
    }
    // Allow Windows drive letters such as `C:\path\db.sqlite` or `C:/path/db.sqlite`.
    if prefix.len() == 1
        && prefix.bytes().all(|b| b.is_ascii_alphabetic())
        && (rest.starts_with('/') || rest.starts_with('\\'))
    {
        return false;
    }
    prefix
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
}

fn default_metrics_enabled() -> bool {
    true
}

fn default_service_name() -> String {
    "video-streaming-service".to_string()
}

/// Metrics and distributed tracing configuration (`[observability]`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ObservabilityConfig {
    #[serde(default = "default_metrics_enabled")]
    pub metrics_enabled: bool,
    pub metrics_auth_token: Option<String>,
    pub otlp_endpoint: Option<String>,
    #[serde(default = "default_service_name")]
    pub service_name: String,
    pub worker_metrics_listen_addr: Option<String>,
}

impl std::fmt::Debug for ObservabilityConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObservabilityConfig")
            .field("metrics_enabled", &self.metrics_enabled)
            .field(
                "metrics_auth_token",
                &self.metrics_auth_token.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "otlp_endpoint",
                &self.otlp_endpoint.as_deref().map(redact_url_userinfo),
            )
            .field("service_name", &self.service_name)
            .field(
                "worker_metrics_listen_addr",
                &self.worker_metrics_listen_addr,
            )
            .finish()
    }
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            metrics_enabled: default_metrics_enabled(),
            metrics_auth_token: None,
            otlp_endpoint: None,
            service_name: default_service_name(),
            worker_metrics_listen_addr: None,
        }
    }
}

fn default_protect_admin_routes() -> bool {
    true
}

fn default_public_expose_admin() -> bool {
    true
}

fn default_enable_hsts() -> bool {
    true
}

fn default_hsts_max_age_secs() -> u64 {
    31_536_000
}

/// Control-plane security, secret protection, and fail-closed hardening settings (`[security]`).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SecurityConfig {
    /// Enforces admin authentication on `/v1/storage/*`, `/v1/diagnostics/logs`, and audit routes.
    #[serde(default = "default_protect_admin_routes")]
    pub protect_admin_routes: bool,
    /// Optional static bootstrap admin token allowing control-plane access when `auth.mode = "disabled"`.
    pub admin_bootstrap_token: Option<String>,
    /// Explicit opt-in required to expose unauthenticated admin routes on non-loopback interfaces.
    #[serde(default)]
    pub allow_unauthenticated_admin: bool,
    /// Explicit opt-in required to disable data-plane authentication (`auth.mode = "disabled"`) under `hardened = true`.
    #[serde(default)]
    pub allow_unauthenticated_ingest: bool,
    /// Explicit opt-in required to run without rate limiting (`server.rate_limit_rps = 0`) under `hardened = true`.
    #[serde(default)]
    pub allow_unmetered_hardened: bool,
    /// Explicit dev-only opt-in allowing unencrypted secrets when no `STREAM_MASTER_KEY` is configured.
    #[serde(default)]
    pub allow_plaintext_dev_secrets: bool,
    /// Enforces strict production startup checks (forbids wildcard CORS with auth and open admin).
    #[serde(default)]
    pub hardened: bool,
    /// Optional dedicated socket address (`ip:port`) for serving admin control-plane routes.
    #[serde(default)]
    pub admin_listen_addr: Option<String>,
    /// Controls whether admin control-plane routes and `/admin` UI are exposed on the public listener.
    #[serde(default = "default_public_expose_admin")]
    pub public_expose_admin: bool,
    /// Allowed `Content-Security-Policy` `frame-ancestors` for `/watch/{id}` embeds (empty = `'self'`).
    #[serde(default, deserialize_with = "deserialize_string_or_seq")]
    pub embed_frame_ancestors: Vec<String>,
    /// Emits `Strict-Transport-Security` when serving over HTTPS or `X-Forwarded-Proto: https`.
    #[serde(default = "default_enable_hsts")]
    pub enable_hsts: bool,
    /// `max-age` directive for `Strict-Transport-Security`.
    #[serde(default = "default_hsts_max_age_secs")]
    pub hsts_max_age_secs: u64,
    /// Additional origin allowlist entries for `Content-Security-Policy` `media-src` and `connect-src`.
    #[serde(default, deserialize_with = "deserialize_string_or_seq")]
    pub csp_extra_media_origins: Vec<String>,
}

impl fmt::Debug for SecurityConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecurityConfig")
            .field("protect_admin_routes", &self.protect_admin_routes)
            .field(
                "admin_bootstrap_token",
                &self.admin_bootstrap_token.as_ref().map(|_| "[redacted]"),
            )
            .field(
                "allow_unauthenticated_admin",
                &self.allow_unauthenticated_admin,
            )
            .field(
                "allow_unauthenticated_ingest",
                &self.allow_unauthenticated_ingest,
            )
            .field("allow_unmetered_hardened", &self.allow_unmetered_hardened)
            .field(
                "allow_plaintext_dev_secrets",
                &self.allow_plaintext_dev_secrets,
            )
            .field("hardened", &self.hardened)
            .field("admin_listen_addr", &self.admin_listen_addr)
            .field("public_expose_admin", &self.public_expose_admin)
            .field("embed_frame_ancestors", &self.embed_frame_ancestors)
            .field("enable_hsts", &self.enable_hsts)
            .field("hsts_max_age_secs", &self.hsts_max_age_secs)
            .field("csp_extra_media_origins", &self.csp_extra_media_origins)
            .finish()
    }
}

impl Default for SecurityConfig {
    fn default() -> Self {
        Self {
            protect_admin_routes: default_protect_admin_routes(),
            admin_bootstrap_token: None,
            allow_unauthenticated_admin: false,
            allow_unauthenticated_ingest: false,
            allow_unmetered_hardened: false,
            allow_plaintext_dev_secrets: false,
            hardened: false,
            admin_listen_addr: None,
            public_expose_admin: default_public_expose_admin(),
            embed_frame_ancestors: Vec::new(),
            enable_hsts: default_enable_hsts(),
            hsts_max_age_secs: default_hsts_max_age_secs(),
            csp_extra_media_origins: Vec::new(),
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
    #[serde(default)]
    pub queue: QueueConfig,
    #[serde(default)]
    pub kms: KmsConfig,
    pub auth: AuthConfig,
    pub observability: ObservabilityConfig,
    pub security: SecurityConfig,
}

impl AppConfig {
    /// Returns whether private/internal storage endpoints are permitted (strictly decoupled from webhooks).
    pub fn effective_allow_private_storage_endpoints(&self) -> bool {
        self.storage.allow_private_endpoints
    }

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

        let mut cfg: Self = figment.extract().map_err(|err| {
            CoreError::Validation(format!("failed to parse configuration: {err}"))
        })?;

        if let Some(addr) = cfg.security.admin_listen_addr.as_mut() {
            *addr = addr.trim().to_string();
        }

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
        if self.server.streams_rate_limit_rps > 0 && self.server.streams_rate_limit_burst == 0 {
            return Err(CoreError::Validation(
                "server.streams_rate_limit_burst must be greater than 0 when server.streams_rate_limit_rps > 0"
                    .to_string(),
            ));
        }
        if self.server.shutdown_grace_secs == 0 {
            return Err(CoreError::Validation(
                "server.shutdown_grace_secs must be greater than 0".to_string(),
            ));
        }
        if self.server.readiness_timeout_ms == 0 {
            return Err(CoreError::Validation(
                "server.readiness_timeout_ms must be greater than 0".to_string(),
            ));
        }
        for (idx, entry) in self.server.trusted_proxies.iter().enumerate() {
            let trimmed = entry.trim();
            if trimmed.is_empty() {
                return Err(CoreError::Validation(format!(
                    "server.trusted_proxies[{idx}] must not be empty"
                )));
            }
            IpCidr::from_str(trimmed).map_err(|err| {
                CoreError::Validation(format!("server.trusted_proxies[{idx}]: {err}"))
            })?;
        }

        match self.storage.backend {
            StorageBackendKind::Local => {
                if self.storage.local_root.trim().is_empty() {
                    return Err(CoreError::Validation(
                        "storage.local_root must not be empty when backend is 'local'".to_string(),
                    ));
                }
            }
            StorageBackendKind::S3 | StorageBackendKind::Azblob | StorageBackendKind::Gcs => {
                let valid_bucket = self
                    .storage
                    .s3_bucket
                    .as_deref()
                    .is_some_and(|b| !b.trim().is_empty());
                if !valid_bucket {
                    return Err(CoreError::Validation(format!(
                        "storage.s3_bucket (bucket/container) must be non-empty when storage.backend is '{}'",
                        self.storage.backend.as_str()
                    )));
                }
            }
        }

        if let Some(ep) = &self.storage.s3_endpoint {
            let trimmed = ep.trim();
            if !trimmed.is_empty() {
                validate_webhook_target_url(
                    "storage.s3_endpoint",
                    trimmed,
                    self.storage.allow_private_endpoints,
                )?;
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

        self.database.backend_kind()?;
        if self.database.max_connections == 0 {
            return Err(CoreError::Validation(
                "database.max_connections must be greater than 0".to_string(),
            ));
        }
        if self.database.acquire_timeout_secs == 0 {
            return Err(CoreError::Validation(
                "database.acquire_timeout_secs must be greater than 0".to_string(),
            ));
        }
        if self.database.statement_timeout_secs == 0 {
            return Err(CoreError::Validation(
                "database.statement_timeout_secs must be greater than 0".to_string(),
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
        if self.transcoder.probe_timeout_secs == 0 {
            return Err(CoreError::Validation(
                "transcoder.probe_timeout_secs must be greater than 0".to_string(),
            ));
        }
        if self.transcoder.transcode_timeout_secs == 0 {
            return Err(CoreError::Validation(
                "transcoder.transcode_timeout_secs must be greater than 0".to_string(),
            ));
        }
        validate_encode_preset(&self.transcoder.encode_preset)?;
        validate_max_fps(self.transcoder.max_fps)?;
        match self
            .transcoder
            .encryption_mode
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "none" => {}
            "aes128" | "aes-128" => {
                if self.transcoder.packager == PackagerMode::Shaka {
                    return Err(CoreError::Validation(
                        "transcoder.packager = 'shaka' does not support AES-128 key URI encryption; configure packager = 'auto' or 'ffmpeg'"
                            .to_string(),
                    ));
                }
            }
            "cenc_clear_key" => {
                return Err(CoreError::Validation(
                    "transcoder.encryption_mode 'cenc_clear_key' is not yet implemented; use 'aes128' or 'none'"
                        .to_string(),
                ));
            }
            other => {
                return Err(CoreError::Validation(format!(
                    "unsupported transcoder.encryption_mode '{other}' (expected 'none' or 'aes128')"
                )));
            }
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
        if self.transcoder.distributed_split_min_secs == 0 {
            return Err(CoreError::Validation(
                "transcoder.distributed_split_min_secs must be at least 1".to_string(),
            ));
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
            validate_webhook_target_url("webhooks.url", url, self.webhooks.allow_private_urls)?;
        }
        if let Some(secret) = &self.webhooks.secret {
            let trimmed = secret.trim();
            if trimmed.is_empty() || trimmed.len() < MIN_HMAC_SECRET_BYTES {
                return Err(CoreError::Validation(format!(
                    "webhooks.secret must be at least {MIN_HMAC_SECRET_BYTES} bytes when set"
                )));
            }
        }
        if self.webhooks.timeout_secs == 0 {
            return Err(CoreError::Validation(
                "webhooks.timeout_secs must be greater than 0".to_string(),
            ));
        }

        self.validate_queue_config()?;
        self.validate_kms_config()?;

        match self.auth.mode {
            AuthMode::Disabled => {}
            AuthMode::ApiKey => {
                if self.auth.api_keys.is_empty() {
                    return Err(CoreError::Validation(
                        "auth.api_keys must not be empty when auth.mode is 'api_key'".to_string(),
                    ));
                }
                let mut seen_keys = HashSet::with_capacity(self.auth.api_keys.len());
                for (idx, entry) in self.auth.api_keys.iter().enumerate() {
                    let trimmed_key = entry.key.trim();
                    if trimmed_key.len() < 16 {
                        return Err(CoreError::Validation(format!(
                            "auth.api_keys[{idx}].key must be at least 16 characters"
                        )));
                    }
                    if !seen_keys.insert(trimmed_key) {
                        return Err(CoreError::Validation(format!(
                            "auth.api_keys[{idx}].key duplicates an earlier API key"
                        )));
                    }
                    match entry.tenant_id.as_deref() {
                        Some(tid) if tid.trim().is_empty() => {
                            return Err(CoreError::Validation(format!(
                                "auth.api_keys[{idx}].tenant_id must not be empty when set"
                            )));
                        }
                        None if !entry
                            .roles
                            .iter()
                            .any(|r| r.trim().eq_ignore_ascii_case("admin")) =>
                        {
                            return Err(CoreError::Validation(format!(
                                "auth.api_keys[{idx}] without tenant_id must have the 'admin' role"
                            )));
                        }
                        _ => {}
                    }
                }
            }
            AuthMode::Jwt => {
                let secret = self
                    .auth
                    .jwt_hs256_secret
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        CoreError::Validation(
                            "auth.jwt_hs256_secret must be non-empty when auth.mode is 'jwt'"
                                .to_string(),
                        )
                    })?;
                if secret.len() < MIN_HMAC_SECRET_BYTES {
                    return Err(CoreError::Validation(format!(
                        "auth.jwt_hs256_secret must be at least {MIN_HMAC_SECRET_BYTES} bytes for HS256 security"
                    )));
                }
            }
            AuthMode::Oidc => {
                let jwks_uri = self
                    .auth
                    .oidc_jwks_uri
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        CoreError::Validation(
                            "auth.oidc_jwks_uri must not be empty when auth.mode is 'oidc'"
                                .to_string(),
                        )
                    })?;
                let allow_private_oidc =
                    !self.security.hardened && self.webhooks.allow_private_urls;
                validate_https_or_loopback_url("auth.oidc_jwks_uri", jwks_uri, allow_private_oidc)?;
            }
        }

        if let Some(iss) = &self.auth.jwt_issuer {
            if iss.trim().is_empty() {
                return Err(CoreError::Validation(
                    "auth.jwt_issuer must not be empty when set".to_string(),
                ));
            }
        }
        if let Some(aud) = &self.auth.jwt_audience {
            if aud.trim().is_empty() {
                return Err(CoreError::Validation(
                    "auth.jwt_audience must not be empty when set".to_string(),
                ));
            }
        }

        if self.auth.playback_token_ttl_secs == 0 {
            return Err(CoreError::Validation(
                "auth.playback_token_ttl_secs must be greater than 0".to_string(),
            ));
        }
        if let Some(secret) = &self.auth.playback_signing_secret {
            let trimmed = secret.trim();
            if trimmed.is_empty() {
                return Err(CoreError::Validation(
                    "auth.playback_signing_secret must not be empty when set".to_string(),
                ));
            }
            if trimmed.len() < MIN_HMAC_SECRET_BYTES {
                return Err(CoreError::Validation(format!(
                    "auth.playback_signing_secret must be at least {MIN_HMAC_SECRET_BYTES} bytes for HMAC-SHA256 security"
                )));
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

        if let Some(token) = &self.observability.metrics_auth_token {
            if token.trim().len() < 16 {
                return Err(CoreError::Validation(
                    "observability.metrics_auth_token must be at least 16 characters when set"
                        .to_string(),
                ));
            }
        }
        if let Some(endpoint) = &self.observability.otlp_endpoint {
            validate_webhook_target_url(
                "observability.otlp_endpoint",
                endpoint,
                !self.security.hardened,
            )?;
        }
        if self.observability.service_name.trim().is_empty() {
            return Err(CoreError::Validation(
                "observability.service_name must not be empty".to_string(),
            ));
        }
        if let Some(addr) = &self.observability.worker_metrics_listen_addr {
            let trimmed = addr.trim();
            if trimmed.is_empty() {
                return Err(CoreError::Validation(
                    "observability.worker_metrics_listen_addr must not be empty when set"
                        .to_string(),
                ));
            }
            if trimmed.parse::<std::net::SocketAddr>().is_err() {
                return Err(CoreError::Validation(format!(
                    "observability.worker_metrics_listen_addr must be a valid host:port socket address, got '{trimmed}'"
                )));
            }
        }

        if let Some(secret) = &self.storage.edge_hmac_secret {
            let trimmed = secret.trim();
            if trimmed.len() < MIN_HMAC_SECRET_BYTES {
                return Err(CoreError::Validation(format!(
                    "storage.edge_hmac_secret must be at least {MIN_HMAC_SECRET_BYTES} bytes"
                )));
            }
        }
        match self.storage.edge_signing_mode {
            EdgeSigningMode::CloudflareHmac => {
                if self
                    .storage
                    .edge_hmac_secret
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_none()
                {
                    return Err(CoreError::Validation(
                        "storage.edge_hmac_secret is required when storage.edge_signing_mode = 'cloudflare_hmac'"
                            .to_string(),
                    ));
                }
            }
            EdgeSigningMode::CloudFrontSignedUrl | EdgeSigningMode::CloudFrontPrefix => {
                let key_pair_id = self
                    .storage
                    .cloudfront_key_pair_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                let pem = self
                    .storage
                    .cloudfront_private_key_pem
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                if key_pair_id.is_none() || pem.is_none() {
                    return Err(CoreError::Validation(format!(
                        "storage.cloudfront_key_pair_id and storage.cloudfront_private_key_pem are required when storage.edge_signing_mode = '{}'",
                        self.storage.edge_signing_mode.as_str()
                    )));
                }
                if let Some(pem_body) = pem {
                    validate_pem_private_key("storage.cloudfront_private_key_pem", pem_body)?;
                }
            }
            EdgeSigningMode::Auto | EdgeSigningMode::PresignedGet | EdgeSigningMode::None => {}
        }

        if let Some(tok) = &self.security.admin_bootstrap_token {
            let trimmed = tok.trim();
            if trimmed.len() < 16 {
                return Err(CoreError::Validation(
                    "security.admin_bootstrap_token must be at least 16 characters".to_string(),
                ));
            }
        }
        if let Some(raw_addr) = &self.security.admin_listen_addr {
            let trimmed = raw_addr.trim();
            if trimmed.is_empty() {
                return Err(CoreError::Validation(
                    "security.admin_listen_addr must not be empty when set".to_string(),
                ));
            }
            let admin_addr: SocketAddr = trimmed.parse().map_err(|err| {
                CoreError::Validation(format!(
                    "security.admin_listen_addr '{trimmed}' must be a valid socket address (ip:port): {err}"
                ))
            })?;
            let public_host = self
                .server
                .host
                .trim()
                .trim_start_matches('[')
                .trim_end_matches(']');
            let public_ip = public_host.parse::<IpAddr>().ok();
            let public_addr = public_ip.map(|ip| SocketAddr::new(ip, self.server.port));
            let public_is_unspecified = public_ip.is_some_and(|ip| ip.is_unspecified())
                || self.server.host.trim() == "0.0.0.0"
                || self.server.host.trim() == "::";
            let localhost_loopback_collision =
                self.server.host.trim().eq_ignore_ascii_case("localhost")
                    && admin_addr.ip().is_loopback();
            if admin_addr.port() != 0
                && admin_addr.port() == self.server.port
                && (public_addr == Some(admin_addr)
                    || admin_addr.ip().is_unspecified()
                    || public_is_unspecified
                    || localhost_loopback_collision)
            {
                return Err(CoreError::Validation(
                    "security.admin_listen_addr conflicts with public server listen address"
                        .to_string(),
                ));
            }
        }
        if let Some(pem_body) = self
            .storage
            .cloudfront_private_key_pem
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            validate_pem_private_key("storage.cloudfront_private_key_pem", pem_body)?;
        }
        validate_csp_values(
            "security.embed_frame_ancestors",
            &self.security.embed_frame_ancestors,
        )?;
        validate_csp_values(
            "security.csp_extra_media_origins",
            &self.security.csp_extra_media_origins,
        )?;

        if self.security.hardened {
            if self.security.public_expose_admin {
                return Err(CoreError::Validation(
                    "security.public_expose_admin cannot be enabled when security.hardened = true"
                        .to_string(),
                ));
            }
            if self.storage.allow_private_endpoints {
                return Err(CoreError::Validation(
                    "storage.allow_private_endpoints cannot be enabled when security.hardened = true"
                        .to_string(),
                ));
            }
            if self.webhooks.allow_private_urls {
                return Err(CoreError::Validation(
                    "webhooks.allow_private_urls cannot be enabled when security.hardened = true"
                        .to_string(),
                ));
            }
            if self.kms.allow_private_endpoints {
                return Err(CoreError::Validation(
                    "kms.allow_private_endpoints cannot be enabled when security.hardened = true"
                        .to_string(),
                ));
            }
            if self.queue.allow_private_endpoints {
                return Err(CoreError::Validation(
                    "queue.allow_private_endpoints cannot be enabled when security.hardened = true"
                        .to_string(),
                ));
            }
            if self.queue.backend == QueueBackendKind::RedisStreams {
                let uses_rediss = self
                    .queue
                    .redis_url
                    .as_deref()
                    .is_some_and(|u| u.trim().to_ascii_lowercase().starts_with("rediss://"));
                if !self.queue.redis_tls && !uses_rediss {
                    return Err(CoreError::Validation(
                        "queue.backend = 'redis_streams' requires rediss:// or queue.redis_tls = true when security.hardened = true"
                            .to_string(),
                    ));
                }
            }
            if let Some(ep) = &self.storage.s3_endpoint {
                if !ep.trim().is_empty() {
                    validate_https_or_loopback_url("storage.s3_endpoint", ep, false)?;
                }
            }
            if let Some(pub_url) = &self.storage.public_base_url {
                if !pub_url.trim().is_empty() {
                    validate_https_or_loopback_url("storage.public_base_url", pub_url, false)?;
                }
            }
            if let Some(wh_url) = &self.webhooks.url {
                if !wh_url.trim().is_empty() {
                    validate_https_or_loopback_url("webhooks.url", wh_url, false)?;
                }
            }
            if let Some(otlp) = &self.observability.otlp_endpoint {
                if !otlp.trim().is_empty() {
                    validate_https_or_loopback_url("observability.otlp_endpoint", otlp, false)?;
                }
            }
            for (field, maybe_url) in [
                ("queue.bridge_publish_url", &self.queue.bridge_publish_url),
                ("queue.bridge_receive_url", &self.queue.bridge_receive_url),
                ("queue.bridge_ack_url", &self.queue.bridge_ack_url),
            ] {
                if let Some(url) = maybe_url {
                    if !url.trim().is_empty() {
                        validate_https_or_loopback_url(field, url, false)?;
                    }
                }
            }
            validate_hardened_postgres_tls(&self.database.url)?;
            if self.security.allow_plaintext_dev_secrets {
                return Err(CoreError::Validation(
                    "security.allow_plaintext_dev_secrets cannot be enabled when security.hardened = true"
                        .to_string(),
                ));
            }
            let has_admin_auth = self.auth.mode != AuthMode::Disabled
                || (self.security.protect_admin_routes
                    && self
                        .security
                        .admin_bootstrap_token
                        .as_deref()
                        .is_some_and(|s| !s.trim().is_empty()));
            if !has_admin_auth && !self.security.allow_unauthenticated_admin {
                return Err(CoreError::Validation(
                    "security.hardened = true requires auth.mode != 'disabled', security.admin_bootstrap_token, or explicit allow_unauthenticated_admin = true"
                        .to_string(),
                ));
            }
            if self.auth.mode == AuthMode::Disabled && !self.security.allow_unauthenticated_ingest {
                return Err(CoreError::Validation(
                    "security.hardened = true requires auth.mode != 'disabled' or explicit security.allow_unauthenticated_ingest = true"
                        .to_string(),
                ));
            }
            if self.server.rate_limit_rps == 0 && !self.security.allow_unmetered_hardened {
                return Err(CoreError::Validation(
                    "security.hardened = true requires server.rate_limit_rps > 0 or explicit security.allow_unmetered_hardened = true"
                        .to_string(),
                ));
            }
            if has_admin_auth
                && self
                    .server
                    .cors_allowed_origins
                    .iter()
                    .any(|o| o.trim() == "*")
            {
                return Err(CoreError::Validation(
                    "server.cors_allowed_origins must not contain '*' when security.hardened = true and auth/admin protection is enabled"
                        .to_string(),
                ));
            }
            if self.observability.metrics_enabled
                && self
                    .observability
                    .metrics_auth_token
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_none()
            {
                return Err(CoreError::Validation(
                    "observability.metrics_auth_token is required when observability.metrics_enabled = true and security.hardened = true"
                        .to_string(),
                ));
            }
        }

        Ok(())
    }

    /// Resolves configured profile names against built-in presets and custom overrides.
    pub fn resolve_profiles(&self) -> CoreResult<Vec<AbrProfile>> {
        Self::resolve_transcoder_profiles(&self.transcoder)
    }

    /// Resolves profile names from an arbitrary [`TranscoderConfig`] (e.g. merged with runtime policy).
    pub fn resolve_transcoder_profiles(
        transcoder: &TranscoderConfig,
    ) -> CoreResult<Vec<AbrProfile>> {
        let builtins = built_in_profiles();
        let mut resolved = Vec::with_capacity(transcoder.profiles.len());

        for name in &transcoder.profiles {
            if let Some(custom) = transcoder.custom_profiles.get(name) {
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

    fn validate_queue_config(&self) -> CoreResult<()> {
        if self.queue.redis_stream_key.trim().is_empty() {
            return Err(CoreError::Validation(
                "queue.redis_stream_key must not be empty".to_string(),
            ));
        }
        if self.queue.redis_consumer_group.trim().is_empty() {
            return Err(CoreError::Validation(
                "queue.redis_consumer_group must not be empty".to_string(),
            ));
        }
        if let Some(name) = &self.queue.redis_consumer_name {
            if name.trim().is_empty() {
                return Err(CoreError::Validation(
                    "queue.redis_consumer_name must not be empty when set".to_string(),
                ));
            }
        }
        if let Some(url) = &self.queue.redis_url {
            validate_redis_url("queue.redis_url", url)?;
        }
        if let Some(url) = &self.queue.bridge_publish_url {
            validate_webhook_target_url(
                "queue.bridge_publish_url",
                url,
                self.queue.allow_private_endpoints,
            )?;
        }
        if let Some(url) = &self.queue.bridge_receive_url {
            validate_webhook_target_url(
                "queue.bridge_receive_url",
                url,
                self.queue.allow_private_endpoints,
            )?;
        }
        if let Some(url) = &self.queue.bridge_ack_url {
            validate_webhook_target_url(
                "queue.bridge_ack_url",
                url,
                self.queue.allow_private_endpoints,
            )?;
        }
        if let Some(tok) = &self.queue.bridge_auth_token {
            if tok.trim().len() < 16 {
                return Err(CoreError::Validation(
                    "queue.bridge_auth_token must be at least 16 characters when set".to_string(),
                ));
            }
        }

        match self.queue.backend {
            QueueBackendKind::Sql => {}
            QueueBackendKind::RedisStreams => {
                if self
                    .queue
                    .redis_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_none()
                {
                    return Err(CoreError::Validation(
                        "queue.redis_url is required when queue.backend = 'redis_streams'"
                            .to_string(),
                    ));
                }
            }
            QueueBackendKind::HttpBridge => {
                if self
                    .queue
                    .bridge_publish_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_none()
                    || self
                        .queue
                        .bridge_receive_url
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .is_none()
                {
                    return Err(CoreError::Validation(
                        "queue.bridge_publish_url and queue.bridge_receive_url are required when queue.backend = 'http_bridge'"
                            .to_string(),
                    ));
                }
            }
        }

        Ok(())
    }

    fn validate_kms_config(&self) -> CoreResult<()> {
        if self.kms.timeout_secs == 0 {
            return Err(CoreError::Validation(
                "kms.timeout_secs must be greater than 0".to_string(),
            ));
        }

        let trimmed_mount = self.kms.vault_mount.trim().trim_matches('/');
        if trimmed_mount.is_empty()
            || trimmed_mount.contains("..")
            || trimmed_mount
                .bytes()
                .any(|b| matches!(b, b'?' | b'#' | b'\\' | b'@') || b.is_ascii_control())
            || trimmed_mount.chars().any(char::is_whitespace)
        {
            return Err(CoreError::Validation(
                "kms.vault_mount must be a non-empty relative path without '..', whitespace, or query characters"
                    .to_string(),
            ));
        }

        if let Some(tok) = &self.kms.vault_token {
            if tok.trim().len() < 8 {
                return Err(CoreError::Validation(
                    "kms.vault_token must be at least 8 characters when set".to_string(),
                ));
            }
        }
        if let Some(ns) = &self.kms.vault_namespace {
            if ns.trim().is_empty() {
                return Err(CoreError::Validation(
                    "kms.vault_namespace must not be empty when set".to_string(),
                ));
            }
        }
        if let Some(region) = &self.kms.aws_region {
            if region.trim().is_empty() {
                return Err(CoreError::Validation(
                    "kms.aws_region must not be empty when set".to_string(),
                ));
            }
        }

        if let Some(url) = &self.kms.endpoint {
            let parsed_kms =
                validate_webhook_target_url("kms.endpoint", url, self.kms.allow_private_endpoints)?;
            if !parsed_kms.is_https && !is_loopback_host(&parsed_kms.host) {
                return Err(CoreError::Validation(
                    "kms.endpoint must use https:// for non-loopback hosts".to_string(),
                ));
            }
        }

        match self.kms.provider {
            KmsProviderKind::Local => {}
            KmsProviderKind::VaultTransit => {
                if self
                    .kms
                    .endpoint
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_none()
                {
                    return Err(CoreError::Validation(
                        "kms.endpoint is required when kms.provider = 'vault_transit'".to_string(),
                    ));
                }
                let key_id = self
                    .kms
                    .key_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        CoreError::Validation(
                            "kms.key_id is required when kms.provider = 'vault_transit'"
                                .to_string(),
                        )
                    })?;
                if key_id.contains('/')
                    || key_id.contains("..")
                    || key_id
                        .bytes()
                        .any(|b| matches!(b, b'?' | b'#' | b'\\' | b'@') || b.is_ascii_control())
                    || key_id.chars().any(char::is_whitespace)
                {
                    return Err(CoreError::Validation(
                        "kms.key_id for vault_transit must be a single key name without '/', '..', whitespace, or query characters"
                            .to_string(),
                    ));
                }
            }
            KmsProviderKind::AwsKmsHttp => {
                if self
                    .kms
                    .key_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_none()
                {
                    return Err(CoreError::Validation(
                        "kms.key_id is required when kms.provider = 'aws_kms_http'".to_string(),
                    ));
                }
            }
        }

        Ok(())
    }
}

pub fn validate_csp_values(field: &str, values: &[String]) -> CoreResult<()> {
    for (idx, raw) in values.iter().enumerate() {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(CoreError::Validation(format!(
                "{field}[{idx}] must not be empty"
            )));
        }
        if trimmed.bytes().any(|b| {
            matches!(b, b';' | b',' | b'\r' | b'\n' | b'\0')
                || b.is_ascii_control()
                || b.is_ascii_whitespace()
        }) || trimmed.chars().any(char::is_whitespace)
        {
            return Err(CoreError::Validation(format!(
                "{field}[{idx}] contains forbidden CSP characters (';', whitespace, or control chars)"
            )));
        }
    }
    Ok(())
}

fn validate_pem_private_key(field: &str, raw: &str) -> CoreResult<()> {
    let trimmed = raw.trim();
    if !trimmed.contains("-----BEGIN ")
        || !trimmed.contains("PRIVATE KEY-----")
        || !trimmed.contains("-----END ")
    {
        return Err(CoreError::Validation(format!(
            "{field} must be a valid PEM-encoded private key"
        )));
    }
    let body: String = trimmed
        .lines()
        .map(str::trim)
        .filter(|line| {
            !line.is_empty() && !line.starts_with("-----BEGIN ") && !line.starts_with("-----END ")
        })
        .collect();
    if body.is_empty()
        || !body
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'='))
    {
        return Err(CoreError::Validation(format!(
            "{field} contains an invalid PEM private key body"
        )));
    }
    Ok(())
}

fn validate_hardened_postgres_tls(db_url: &str) -> CoreResult<()> {
    let trimmed = db_url.trim();
    let lower = trimmed.to_ascii_lowercase();
    if !lower.starts_with("postgres://") && !lower.starts_with("postgresql://") {
        return Ok(());
    }
    let parsed = url::Url::parse(trimmed).map_err(|err| {
        CoreError::Validation(format!("database.url is not a valid Postgres URL: {err}"))
    })?;
    let mut sslmodes = Vec::new();
    for (k, v) in parsed.query_pairs() {
        if k.trim().eq_ignore_ascii_case("sslmode") {
            sslmodes.push(v.trim().to_ascii_lowercase());
        }
    }
    if sslmodes.len() > 1 {
        return Err(CoreError::Validation(
            "database.url must not contain duplicate 'sslmode' query parameters".to_string(),
        ));
    }
    let has_tls = sslmodes
        .first()
        .is_some_and(|v| matches!(v.as_str(), "require" | "verify-ca" | "verify-full"));
    if !has_tls {
        return Err(CoreError::Validation(
            "database.url Postgres connections require sslmode=require|verify-ca|verify-full when security.hardened = true"
                .to_string(),
        ));
    }
    Ok(())
}

fn validate_redis_url(field: &str, value: &str) -> CoreResult<()> {
    let trimmed = value.trim();
    let rest = trimmed
        .strip_prefix("redis://")
        .or_else(|| trimmed.strip_prefix("rediss://"))
        .ok_or_else(|| {
            CoreError::Validation(format!("{field} must start with 'redis://' or 'rediss://'"))
        })?;
    if trimmed.bytes().any(|b| b.is_ascii_control() || b == b'\\')
        || trimmed.chars().any(char::is_whitespace)
    {
        return Err(CoreError::Validation(format!(
            "{field} contains forbidden whitespace or control characters"
        )));
    }
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, suffix) = rest.split_at(authority_end);
    let host_port = match authority.rsplit_once('@') {
        Some((_, hp)) => hp,
        None => authority,
    };
    if !is_valid_http_authority(host_port) {
        return Err(CoreError::Validation(format!(
            "{field} must contain a valid non-empty host[:port]"
        )));
    }
    if let Some(path) = suffix.strip_prefix('/') {
        let db_part = path.split(['?', '#']).next().unwrap_or("");
        if !db_part.is_empty() && db_part.parse::<u32>().is_err() {
            return Err(CoreError::Validation(format!(
                "{field} database index path '/{db_part}' must be a non-negative integer"
            )));
        }
    }
    Ok(())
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

/// Parsed IPv4 or IPv6 CIDR range for trusted proxy matching.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpCidr {
    V4 { net: u32, mask: u32 },
    V6 { net: u128, mask: u128 },
}

impl IpCidr {
    /// Returns `true` when `ip` falls inside this CIDR range (normalizing IPv4-mapped IPv6).
    pub fn contains(&self, ip: IpAddr) -> bool {
        let ip = normalize_ip(ip);
        match (*self, ip) {
            (Self::V4 { net, mask }, IpAddr::V4(v4)) => (u32::from(v4) & mask) == net,
            (Self::V6 { net, mask }, IpAddr::V6(v6)) => (u128::from(v6) & mask) == net,
            _ => false,
        }
    }
}

impl FromStr for IpCidr {
    type Err = CoreError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let s = raw.trim();
        if s.is_empty() {
            return Err(CoreError::Validation("CIDR/IP cannot be empty".to_string()));
        }
        match s.split_once('/') {
            Some((addr_str, prefix_str)) => {
                let ip: IpAddr = addr_str.trim().parse().map_err(|_| {
                    CoreError::Validation(format!("invalid IP address in CIDR '{s}'"))
                })?;
                let prefix: u32 = prefix_str.trim().parse().map_err(|_| {
                    CoreError::Validation(format!("invalid prefix length in CIDR '{s}'"))
                })?;
                match normalize_ip(ip) {
                    IpAddr::V4(v4) => {
                        if prefix > 32 {
                            return Err(CoreError::Validation(format!(
                                "IPv4 CIDR prefix /{prefix} exceeds 32 in '{s}'"
                            )));
                        }
                        let mask = if prefix == 0 {
                            0u32
                        } else {
                            !0u32 << (32 - prefix)
                        };
                        Ok(Self::V4 {
                            net: u32::from(v4) & mask,
                            mask,
                        })
                    }
                    IpAddr::V6(v6) => {
                        if prefix > 128 {
                            return Err(CoreError::Validation(format!(
                                "IPv6 CIDR prefix /{prefix} exceeds 128 in '{s}'"
                            )));
                        }
                        let mask = if prefix == 0 {
                            0u128
                        } else {
                            !0u128 << (128 - prefix)
                        };
                        Ok(Self::V6 {
                            net: u128::from(v6) & mask,
                            mask,
                        })
                    }
                }
            }
            None => {
                let ip: IpAddr = s
                    .parse()
                    .map_err(|_| CoreError::Validation(format!("invalid IP address '{s}'")))?;
                match normalize_ip(ip) {
                    IpAddr::V4(v4) => Ok(Self::V4 {
                        net: u32::from(v4),
                        mask: u32::MAX,
                    }),
                    IpAddr::V6(v6) => Ok(Self::V6 {
                        net: u128::from(v6),
                        mask: u128::MAX,
                    }),
                }
            }
        }
    }
}

/// Normalizes IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) to [`IpAddr::V4`].
pub fn normalize_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
    }
}

/// Returns `true` if `ip` is loopback, private, link-local, metadata, multicast, or reserved.
pub fn is_forbidden_ssrf_ip(ip: IpAddr) -> bool {
    match normalize_ip(ip) {
        IpAddr::V4(v4) => is_forbidden_ssrf_ipv4(v4),
        IpAddr::V6(v6) => is_forbidden_ssrf_ipv6(v6),
    }
}

fn is_forbidden_ssrf_ipv4(v4: Ipv4Addr) -> bool {
    let o = v4.octets();
    let addr = u32::from(v4);
    v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || v4.is_unspecified()
        || v4.is_broadcast()
        || v4.is_multicast()
        || v4.is_documentation()
        // 0.0.0.0/8 ("this network")
        || o[0] == 0
        // 100.64.0.0/10 (Carrier-grade NAT / shared address space)
        || (o[0] == 100 && (o[1] & 0b1100_0000) == 64)
        // 192.0.0.0/24 (IETF protocol assignments)
        || (o[0] == 192 && o[1] == 0 && o[2] == 0)
        // 198.18.0.0/15 (Benchmarking)
        || (o[0] == 198 && (o[1] == 18 || o[1] == 19))
        // 240.0.0.0/4 (Reserved for future use)
        || (addr & 0xf000_0000) == 0xf000_0000
}

fn nat64_embedded_ipv4(v6: Ipv6Addr) -> Option<Ipv4Addr> {
    let segs = v6.segments();
    // NAT64 well-known prefix 64:ff9b::/96 -> lowest 32 bits embed IPv4
    if segs[0] == 0x0064
        && segs[1] == 0xff9b
        && segs[2] == 0
        && segs[3] == 0
        && segs[4] == 0
        && segs[5] == 0
    {
        return Some(Ipv4Addr::new(
            (segs[6] >> 8) as u8,
            segs[6] as u8,
            (segs[7] >> 8) as u8,
            segs[7] as u8,
        ));
    }
    None
}

fn is_forbidden_ssrf_ipv6(v6: Ipv6Addr) -> bool {
    let segs = v6.segments();
    if let Some(v4) = nat64_embedded_ipv4(v6) {
        if is_forbidden_ssrf_ipv4(v4) {
            return true;
        }
    }
    v6.is_loopback()
        || v6.is_unspecified()
        || v6.is_multicast()
        // Deprecated IPv4-compatible ::/96 and IPv4-mapped ::ffff:0:0/96
        || (segs[0] == 0 && segs[1] == 0 && segs[2] == 0 && segs[3] == 0 && segs[4] == 0 && (segs[5] == 0 || segs[5] == 0xffff))
        // Unique local address fc00::/7
        || (segs[0] & 0xfe00) == 0xfc00
        // Link-local unicast fe80::/10
        || (segs[0] & 0xffc0) == 0xfe80
        // Site-local (deprecated) fec0::/10
        || (segs[0] & 0xffc0) == 0xfec0
        // Documentation 2001:db8::/32
        || (segs[0] == 0x2001 && segs[1] == 0x0db8)
        // Teredo 2001::/32
        || (segs[0] == 0x2001 && segs[1] == 0x0000)
        // 6to4 2002::/16 (can embed private IPv4)
        || segs[0] == 0x2002
}

/// Validated HTTP(S) webhook destination with extracted host and port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedWebhookUrl {
    pub host: String,
    pub port: u16,
    pub is_https: bool,
}

/// Returns `true` if `host` refers exclusively to a local loopback interface.
pub fn is_loopback_host(host: &str) -> bool {
    let trimmed = host.trim().trim_start_matches('[').trim_end_matches(']');
    if trimmed.eq_ignore_ascii_case("localhost") {
        return true;
    }
    trimmed.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// Resolves `host` via system DNS and enforces SSRF IP rules on **every** resolved socket address
/// immediately prior to TCP connect (eliminating DNS rebinding TOCTOU).
pub async fn resolve_validated_socket_addrs(
    host: &str,
    allow_private_urls: bool,
) -> std::io::Result<Vec<SocketAddr>> {
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, 0)).await?.collect();
    if addrs.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("DNS resolution returned no addresses for '{host}'"),
        ));
    }
    for addr in &addrs {
        // Cloud metadata endpoints (IMDS) are ALWAYS blocked even when allow_private_urls = true.
        if is_cloud_metadata_ip(addr.ip()) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!(
                    "target host '{host}' resolved to forbidden cloud metadata IP {}",
                    addr.ip()
                ),
            ));
        }
        if !allow_private_urls && is_forbidden_ssrf_ip(addr.ip()) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!(
                    "target host '{host}' resolved to disallowed IP {}",
                    addr.ip()
                ),
            ));
        }
    }
    Ok(addrs)
}

/// Validates an external endpoint (OIDC JWKS, Vault/AWS KMS, webhook-style control endpoint)
/// for SSRF safety and requires `https://` for all non-loopback hosts.
pub fn validate_https_or_loopback_url(
    field: &str,
    value: &str,
    allow_private_urls: bool,
) -> CoreResult<ParsedWebhookUrl> {
    let parsed = validate_webhook_target_url(field, value, allow_private_urls)?;
    if !parsed.is_https && !is_loopback_host(&parsed.host) {
        return Err(CoreError::Validation(format!(
            "{field} must use https:// for non-loopback hosts"
        )));
    }
    Ok(parsed)
}

/// Validates a webhook target URL for syntax, forbidden characters, and SSRF host/IP safety.
pub fn validate_webhook_target_url(
    field: &str,
    value: &str,
    allow_private_urls: bool,
) -> CoreResult<ParsedWebhookUrl> {
    let (is_https, rest) = if let Some(rest) = value.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = value.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(CoreError::Validation(format!(
            "{field} must start with 'http://' or 'https://': '{value}'"
        )));
    };

    if value.bytes().any(|b| {
        matches!(b, b'#' | b'@' | b'\\') || b.is_ascii_whitespace() || b.is_ascii_control()
    }) || value.chars().any(char::is_whitespace)
    {
        return Err(CoreError::Validation(format!(
            "{field} contains forbidden URL characters (userinfo, fragment, whitespace, or control chars): '{value}'"
        )));
    }

    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    if !is_valid_http_authority(authority) {
        return Err(CoreError::Validation(format!(
            "{field} must contain a valid non-empty host[:port]: '{value}'"
        )));
    }

    let (host, port_opt) = split_authority_host_port(authority)?;
    let port = port_opt.unwrap_or(if is_https { 443 } else { 80 });

    if let Ok(ip) = host.parse::<IpAddr>() {
        if is_cloud_metadata_ip(ip) {
            return Err(CoreError::Validation(format!(
                "{field} points to a forbidden cloud metadata IP address: '{value}'"
            )));
        }
        if !allow_private_urls && is_forbidden_ssrf_ip(ip) {
            return Err(CoreError::Validation(format!(
                "{field} points to a disallowed private/loopback/link-local IP address: '{value}'"
            )));
        }
        return Ok(ParsedWebhookUrl {
            host: host.to_string(),
            port,
            is_https,
        });
    }

    // Reject obfuscated numeric IPv4 hostnames (hex/octal/shortened like 127.1 or 0177.0.0.1).
    if looks_like_noncanonical_ip_literal(host) {
        return Err(CoreError::Validation(format!(
            "{field} contains a non-canonical IP host literal: '{value}'"
        )));
    }

    if is_cloud_metadata_hostname(host) {
        return Err(CoreError::Validation(format!(
            "{field} points to a forbidden cloud metadata hostname: '{value}'"
        )));
    }

    if !allow_private_urls && is_internal_hostname(host) {
        return Err(CoreError::Validation(format!(
            "{field} points to a disallowed internal hostname: '{value}'"
        )));
    }

    Ok(ParsedWebhookUrl {
        host: host.to_string(),
        port,
        is_https,
    })
}

/// Validates external/internal object-storage endpoint URLs, blocking cloud metadata endpoints unconditionally.
pub fn validate_storage_endpoint_url(
    field: &str,
    value: &str,
    allow_private_endpoints: bool,
) -> CoreResult<ParsedWebhookUrl> {
    validate_webhook_target_url(field, value, allow_private_endpoints)
}

/// Returns `true` for link-local or vendor cloud metadata IPs across AWS, GCP, Azure, Oracle, DO, and Alibaba.
pub fn is_cloud_metadata_ip(ip: IpAddr) -> bool {
    match normalize_ip(ip) {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            // 169.254.0.0/16 (AWS/GCP/Azure/DO/OCI IMDS) or 100.100.100.200 (Alibaba IMDS)
            v4.is_link_local() || (o[0] == 100 && o[1] == 100 && o[2] == 100 && o[3] == 200)
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = nat64_embedded_ipv4(v6) {
                let o = v4.octets();
                if v4.is_link_local() || (o[0] == 100 && o[1] == 100 && o[2] == 100 && o[3] == 200)
                {
                    return true;
                }
            }
            let segs = v6.segments();
            // Deprecated IPv4-compatible ::/96 (e.g. ::169.254.169.254)
            if segs[0] == 0
                && segs[1] == 0
                && segs[2] == 0
                && segs[3] == 0
                && segs[4] == 0
                && segs[5] == 0
            {
                let embedded = Ipv4Addr::new(
                    (segs[6] >> 8) as u8,
                    segs[6] as u8,
                    (segs[7] >> 8) as u8,
                    segs[7] as u8,
                );
                let o = embedded.octets();
                if embedded.is_link_local()
                    || (o[0] == 100 && o[1] == 100 && o[2] == 100 && o[3] == 200)
                {
                    return true;
                }
            }
            // Link-local fe80::/10 or AWS IPv6 metadata prefix fd00:ec2::/32 (fd00:ec2::254, fd00:ec2::23, ...)
            (segs[0] & 0xffc0) == 0xfe80 || (segs[0] == 0xfd00 && segs[1] == 0x0ec2)
        }
    }
}

fn is_cloud_metadata_hostname(host: &str) -> bool {
    let lower = host.trim_end_matches('.').to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "metadata"
            | "metadata.google.internal"
            | "metadata.goog"
            | "instance-data"
            | "169.254.169.254"
    ) || lower.ends_with(".metadata.google.internal")
}

fn split_authority_host_port(authority: &str) -> CoreResult<(&str, Option<u16>)> {
    if let Some(after_open) = authority.strip_prefix('[') {
        let Some((ipv6, remainder)) = after_open.split_once(']') else {
            return Err(CoreError::Validation("invalid IPv6 host".to_string()));
        };
        if ipv6.parse::<Ipv6Addr>().is_err() {
            return Err(CoreError::Validation(format!(
                "invalid IPv6 literal '[{ipv6}]'"
            )));
        }
        let port = match remainder {
            "" => None,
            port_part => {
                let p = port_part
                    .strip_prefix(':')
                    .and_then(|s| s.parse::<u16>().ok())
                    .filter(|&p| p > 0)
                    .ok_or_else(|| CoreError::Validation("invalid port in URL".to_string()))?;
                Some(p)
            }
        };
        return Ok((ipv6, port));
    }

    let (host, port) = match authority.split_once(':') {
        Some((h, p)) => {
            let parsed = p
                .parse::<u16>()
                .ok()
                .filter(|&v| v > 0)
                .ok_or_else(|| CoreError::Validation("invalid port in URL".to_string()))?;
            (h, Some(parsed))
        }
        None => (authority, None),
    };
    Ok((host, port))
}

fn looks_like_noncanonical_ip_literal(host: &str) -> bool {
    let labels: Vec<&str> = host.split('.').collect();
    !labels.is_empty()
        && labels.iter().all(|label| {
            !label.is_empty()
                && (label.bytes().all(|b| b.is_ascii_digit())
                    || label.starts_with("0x")
                    || label.starts_with("0X"))
        })
}

fn is_internal_hostname(host: &str) -> bool {
    let lower = host.to_ascii_lowercase();
    lower == "localhost"
        || lower == "ip6-localhost"
        || lower.ends_with(".localhost")
        || lower.ends_with(".local")
        || lower.ends_with(".internal")
        || lower.ends_with(".localdomain")
        || lower.ends_with(".arpa")
        || !lower.contains('.')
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
            // nosemgrep: rust.lang.security.temp-dir.temp-dir
            let base_dir = std::env::temp_dir();
            let path = base_dir.join(format!("stream-core-config-{}.toml", crate::new_id()));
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
        assert_eq!(cfg.server.upload_expiry_secs, 172_800);
        assert_eq!(cfg.server.rate_limit_rps, 0);
        assert_eq!(cfg.server.rate_limit_burst, 60);
        assert_eq!(cfg.server.streams_rate_limit_rps, 0);
        assert_eq!(cfg.server.streams_rate_limit_burst, 300);
        assert!(cfg.server.trusted_proxies.is_empty());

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
        assert_eq!(cfg.transcoder.probe_timeout_secs, 60);
        assert_eq!(cfg.transcoder.transcode_timeout_secs, 7200);
        assert!(cfg.transcoder.custom_profiles.is_empty());

        assert_eq!(cfg.webhooks.url, None);
        assert_eq!(cfg.webhooks.secret, None);
        assert_eq!(cfg.webhooks.timeout_secs, 5);
        assert_eq!(cfg.webhooks.max_retries, 3);
        assert!(!cfg.webhooks.allow_private_urls);

        assert_eq!(cfg.auth.mode, AuthMode::Disabled);
        assert!(cfg.auth.api_keys.is_empty());
        assert_eq!(cfg.auth.jwt_hs256_secret, None);
        assert_eq!(cfg.auth.jwt_issuer, None);
        assert_eq!(cfg.auth.jwt_audience, None);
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
        cfg.server.streams_rate_limit_rps = 50;
        cfg.server.streams_rate_limit_burst = 0;
        assert!(cfg.validate().is_err());

        // Trusted proxies CIDR/IP validation
        let mut cfg = AppConfig::default();
        cfg.server.trusted_proxies = vec!["10.0.0.0/8".into(), "::1".into(), "192.168.1.5".into()];
        assert!(cfg.validate().is_ok());
        cfg.server.trusted_proxies = vec!["10.0.0.0/33".into()];
        assert!(cfg.validate().is_err());
        cfg.server.trusted_proxies = vec!["not-an-ip".into()];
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
        assert!(cfg.validate().is_err());
        cfg.auth.api_keys[0].key = "k-123456789012345".into();
        cfg.auth.api_keys[0].tenant_id = Some(" ".into());
        assert!(cfg.validate().is_err());
        // Non-admin API key without tenant_id is rejected
        cfg.auth.api_keys[0].tenant_id = None;
        cfg.auth.api_keys[0].roles = vec!["writer".into()];
        assert!(cfg.validate().is_err());
        // Admin API key without tenant_id is accepted
        cfg.auth.api_keys[0].roles = vec!["admin".into()];
        assert!(cfg.validate().is_ok());
        // Duplicate API keys rejected
        cfg.auth.api_keys.push(ApiKeyEntry {
            key: "k-123456789012345".into(),
            tenant_id: Some("tenant-b".into()),
            roles: vec![],
        });
        assert!(cfg.validate().is_err());
        cfg.auth.api_keys.pop();
        cfg.auth.api_keys[0].tenant_id = Some("tenant-a".into());
        assert!(cfg.validate().is_ok());

        let mut cfg = AppConfig::default();
        cfg.auth.mode = AuthMode::Jwt;
        assert!(cfg.validate().is_err());
        cfg.auth.jwt_hs256_secret = Some("".into());
        assert!(cfg.validate().is_err());
        cfg.auth.jwt_hs256_secret = Some("too-short".into());
        assert!(cfg.validate().is_err());
        cfg.auth.jwt_hs256_secret = Some("jwt-secret-at-least-32-bytes-long!".into());
        assert!(cfg.validate().is_ok());

        let mut cfg = AppConfig::default();
        cfg.auth.allow_public_streams = false;
        assert!(cfg.validate().is_err());
        cfg.auth.playback_signing_secret = Some("  ".into());
        assert!(cfg.validate().is_err());
        cfg.auth.playback_signing_secret = Some("too-short".into());
        assert!(cfg.validate().is_err());
        cfg.auth.playback_signing_secret = Some("play-secret-at-least-32-bytes-long!".into());
        assert!(cfg.validate().is_ok());

        cfg.auth.playback_token_ttl_secs = 0;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn config_ssrf_and_cidr_helpers_reject_internal_targets() {
        for bad_hook in [
            "http://127.0.0.1:8080/hook",
            "http://localhost/hook",
            "http://169.254.169.254/latest/meta-data/",
            "http://10.0.0.1/hook",
            "http://172.16.0.1/hook",
            "http://192.168.1.1/hook",
            "http://100.64.0.1/hook",
            "http://[::1]:8080/hook",
            "http://[fc00::1]/hook",
            "http://[fe80::1]/hook",
            "http://[::ffff:127.0.0.1]/hook",
            "http://metadata.google.internal/computeMetadata/v1/",
            "http://redis/hook",
            "http://127.1/hook",
            "http://0177.0.0.1/hook",
            "https://user:pass@example.com/hook",
            "https://example.com/hook#frag",
            "https://example.com/hook\n",
        ] {
            assert!(
                validate_webhook_target_url("webhook_url", bad_hook, false).is_err(),
                "expected SSRF URL '{bad_hook}' to be rejected"
            );
        }

        assert!(
            validate_webhook_target_url("webhook_url", "https://example.com/hook?v=1", false)
                .is_ok()
        );
        assert!(
            validate_webhook_target_url("webhook_url", "http://127.0.0.1:9000/hook", true).is_ok()
        );

        let cidr: IpCidr = "10.20.0.0/16".parse().unwrap();
        assert!(cidr.contains("10.20.1.5".parse().unwrap()));
        assert!(!cidr.contains("10.21.1.5".parse().unwrap()));
        assert!(cidr.contains("::ffff:10.20.1.5".parse().unwrap()));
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
        cfg.transcoder.probe_timeout_secs = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = AppConfig::default();
        cfg.transcoder.transcode_timeout_secs = 0;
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
        // nosemgrep: rust.lang.security.temp-dir.temp-dir (unit-test probing non-existent UUID path; never created or executed)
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

    #[test]
    fn database_backend_kind_and_observability_config_validate() {
        let mut cfg = AppConfig::default();
        assert_eq!(
            cfg.database.backend_kind().unwrap(),
            DatabaseBackendKind::Sqlite
        );

        cfg.database.url = "postgres://user:pass@localhost:5432/stream".into();
        assert_eq!(
            cfg.database.backend_kind().unwrap(),
            DatabaseBackendKind::Postgres
        );
        cfg.validate().unwrap();

        cfg.database.url = "postgresql://user@db:5432/stream".into();
        assert_eq!(
            cfg.database.backend_kind().unwrap(),
            DatabaseBackendKind::Postgres
        );
        cfg.validate().unwrap();

        cfg.database.url = "mysql://user@db/stream".into();
        assert!(cfg.validate().is_err());

        cfg.database.url = "mysql:host=localhost".into();
        assert!(cfg.validate().is_err());

        cfg.database.url = "sqlite://./data/stream.db".into();
        cfg.database.max_connections = 0;
        assert!(cfg.validate().is_err());

        cfg.database.max_connections = 16;
        cfg.database.acquire_timeout_secs = 0;
        assert!(cfg.validate().is_err());

        cfg.database.acquire_timeout_secs = 5;
        cfg.database.statement_timeout_secs = 0;
        assert!(cfg.validate().is_err());

        cfg.database.statement_timeout_secs = 30;
        cfg.observability.otlp_endpoint = Some("ftp://collector:4318".into());
        assert!(cfg.validate().is_err());

        cfg.observability.otlp_endpoint = Some("http://127.0.0.1:4318/v1/traces".into());
        cfg.observability.metrics_auth_token = Some("   ".into());
        assert!(cfg.validate().is_err());

        cfg.observability.metrics_auth_token = Some("scrape-secret".into());
        assert!(cfg.validate().is_err());
        cfg.observability.metrics_auth_token = Some("scrape-secret-1234".into());
        cfg.observability.service_name = "  ".into();
        assert!(cfg.validate().is_err());

        cfg.observability.service_name = "video-streaming-service".into();
        cfg.observability.worker_metrics_listen_addr = Some("  ".into());
        assert!(cfg.validate().is_err());

        cfg.observability.worker_metrics_listen_addr = Some("not-a-socket-addr".into());
        assert!(cfg.validate().is_err());

        cfg.observability.worker_metrics_listen_addr = Some("0.0.0.0:9091".into());
        cfg.server.shutdown_grace_secs = 0;
        assert!(cfg.validate().is_err());

        cfg.server.shutdown_grace_secs = 15;
        cfg.server.readiness_timeout_ms = 0;
        assert!(cfg.validate().is_err());

        cfg.server.readiness_timeout_ms = 1000;
        cfg.validate().unwrap();
    }

    #[test]
    fn env_overrides_configure_database_and_observability() {
        let _lock = ENV_LOCK.lock().unwrap();
        let _env = EnvVarGuard::set(&[
            ("STREAM_DATABASE__URL", "postgres://user:pw@pg:5432/stream"),
            ("STREAM_DATABASE__MAX_CONNECTIONS", "32"),
            ("STREAM_DATABASE__ACQUIRE_TIMEOUT_SECS", "9"),
            ("STREAM_DATABASE__STATEMENT_TIMEOUT_SECS", "45"),
            (
                "STREAM_OBSERVABILITY__OTLP_ENDPOINT",
                "http://otel:4318/v1/traces",
            ),
            ("STREAM_OBSERVABILITY__METRICS_ENABLED", "false"),
            ("STREAM_OBSERVABILITY__SERVICE_NAME", "vod-api"),
        ]);

        let cfg = AppConfig::load(None).unwrap();
        assert_eq!(
            cfg.database.backend_kind().unwrap(),
            DatabaseBackendKind::Postgres
        );
        assert_eq!(cfg.database.max_connections, 32);
        assert_eq!(cfg.database.acquire_timeout_secs, 9);
        assert_eq!(cfg.database.statement_timeout_secs, 45);
        assert_eq!(
            cfg.observability.otlp_endpoint.as_deref(),
            Some("http://otel:4318/v1/traces")
        );
        assert!(!cfg.observability.metrics_enabled);
        assert_eq!(cfg.observability.service_name, "vod-api");
    }

    #[test]
    fn security_hardened_and_edge_signing_validation_enforced() {
        let mut cfg = AppConfig::default();
        cfg.security.hardened = true;
        cfg.security.public_expose_admin = false;
        // No auth, no bootstrap token, and allow_unauthenticated_admin = false -> fail closed.
        assert!(cfg.validate().is_err());

        // Plaintext dev secrets disallowed under hardened mode.
        cfg.security.admin_bootstrap_token = Some("bootstrap_secret_token_1234".into());
        cfg.security.allow_plaintext_dev_secrets = true;
        assert!(cfg.validate().is_err());

        // Wildcard CORS disallowed under hardened mode when admin/auth is enabled.
        cfg.security.allow_plaintext_dev_secrets = false;
        cfg.security.allow_unauthenticated_ingest = true;
        cfg.server.rate_limit_rps = 10;
        assert!(cfg.validate().is_err());

        cfg.observability.metrics_auth_token = Some("metrics_secret_token_1234".into());
        cfg.server.cors_allowed_origins = vec!["https://studio.example.com".into()];
        cfg.validate().expect("properly hardened config passes");

        // Edge signing validation
        cfg.storage.edge_signing_mode = EdgeSigningMode::CloudflareHmac;
        assert!(cfg.validate().is_err());
        cfg.storage.edge_hmac_secret = Some("short".into());
        assert!(cfg.validate().is_err());
        cfg.storage.edge_hmac_secret = Some("0123456789abcdef0123456789abcdef".into());
        cfg.validate().unwrap();

        cfg.storage.edge_signing_mode = EdgeSigningMode::CloudFrontSignedUrl;
        assert!(cfg.validate().is_err());
        cfg.storage.cloudfront_key_pair_id = Some("K2JCJMDEHXQW5F".into());
        cfg.storage.cloudfront_private_key_pem = Some("invalid-not-a-pem".into());
        assert!(cfg.validate().is_err());
        cfg.storage.cloudfront_private_key_pem =
            Some("-----BEGIN PRIVATE KEY-----\nYWJjZA==\n-----END PRIVATE KEY-----".into());
        cfg.validate().unwrap();
    }

    #[test]
    fn admin_listen_addr_rejects_invalid_and_colliding_addresses() {
        let mut cfg = AppConfig::default();
        assert_eq!(cfg.security.admin_listen_addr, None);
        assert!(cfg.security.public_expose_admin);

        // Invalid socket addresses rejected.
        for bad_addr in [
            "",
            "   ",
            "not-an-addr",
            "127.0.0.1",
            "localhost:9090",
            "127.0.0.1:99999",
        ] {
            cfg.security.admin_listen_addr = Some(bad_addr.into());
            assert!(
                cfg.validate().is_err(),
                "expected invalid admin_listen_addr '{bad_addr}' to fail validation"
            );
        }

        // Colliding with public address rejected.
        cfg.server.host = "0.0.0.0".into();
        cfg.server.port = 8080;
        cfg.security.admin_listen_addr = Some("127.0.0.1:8080".into());
        assert!(cfg.validate().is_err());

        cfg.server.host = "127.0.0.1".into();
        cfg.server.port = 8080;
        cfg.security.admin_listen_addr = Some("127.0.0.1:8080".into());
        assert!(cfg.validate().is_err());

        cfg.security.admin_listen_addr = Some("0.0.0.0:8080".into());
        assert!(cfg.validate().is_err());

        cfg.server.host = "::".into();
        cfg.server.port = 8080;
        cfg.security.admin_listen_addr = Some("[::1]:8080".into());
        assert!(cfg.validate().is_err());

        // Non-colliding addresses accepted.
        cfg.server.host = "0.0.0.0".into();
        cfg.server.port = 8080;
        cfg.security.admin_listen_addr = Some(" 127.0.0.1:9090 ".into());
        cfg.validate().unwrap();

        cfg.server.host = "127.0.0.1".into();
        cfg.server.port = 8080;
        cfg.security.admin_listen_addr = Some("127.0.0.1:0".into());
        cfg.validate().unwrap();

        cfg.server.host = "10.0.0.5".into();
        cfg.server.port = 8080;
        cfg.security.admin_listen_addr = Some("127.0.0.1:8080".into());
        cfg.validate().unwrap();
    }

    #[test]
    fn env_list_parses_both_json_and_csv() {
        let _lock = ENV_LOCK.lock().unwrap();
        let _guard = EnvVarGuard::set(&[
            ("STREAM_TRANSCODER__PROFILES", "360p, 720p"),
            (
                "STREAM_SERVER__CORS_ALLOWED_ORIGINS",
                "https://app.example.com, https://cdn.example.com",
            ),
        ]);
        let cfg = AppConfig::load(None).expect("CSV list env vars must deserialize cleanly");
        assert_eq!(cfg.transcoder.profiles, vec!["360p", "720p"]);
        assert_eq!(
            cfg.server.cors_allowed_origins,
            vec!["https://app.example.com", "https://cdn.example.com"]
        );
    }

    #[test]
    fn worker_mode_defaults_to_compact_pg_pool_and_48h_upload_retention() {
        let cfg = AppConfig::default();
        assert_eq!(cfg.server.upload_expiry_secs, 172_800);
        assert!(cfg.server.enable_upload_resumption);
        assert_eq!(cfg.database.connect_retry_max_wait_secs, 30);
        assert_eq!(cfg.database.effective_max_connections(ServerMode::Api), 16);
        assert_eq!(cfg.database.effective_max_connections(ServerMode::All), 16);
        assert_eq!(
            cfg.database.effective_max_connections(ServerMode::Worker),
            4
        );
        assert_eq!(
            cfg.database
                .effective_max_connections(ServerMode::WorkerOnce),
            4
        );
        assert_eq!(ServerMode::WorkerHttp.as_str(), "worker-http");
    }

    #[test]
    fn storage_endpoint_allows_internal_minio_when_private_enabled_but_blocks_imds() {
        assert!(validate_storage_endpoint_url(
            "storage.endpoint",
            "http://stream-minio:9000",
            true
        )
        .is_ok());
        for imds in [
            "http://169.254.169.254/latest/meta-data",
            "http://169.254.170.2/v2/credentials",
            "http://100.100.100.200/latest/meta-data",
            "http://[::ffff:169.254.169.254]/latest",
            "http://[fe80::1]/meta",
            "http://[fd00:ec2::254]/latest",
            "http://metadata.google.internal/computeMetadata/v1/",
            "http://metadata.goog/",
        ] {
            assert!(
                validate_storage_endpoint_url("storage.endpoint", imds, true).is_err(),
                "expected metadata SSRF target '{imds}' to be rejected even with allow_private=true"
            );
        }
    }

    #[test]
    fn hardened_rejects_disabled_data_auth_without_explicit_opt_in() {
        let mut cfg = AppConfig::default();
        cfg.security.hardened = true;
        cfg.security.public_expose_admin = false;
        cfg.security.admin_bootstrap_token = Some("x".repeat(24));
        cfg.auth.mode = AuthMode::Disabled;
        cfg.server.cors_allowed_origins = vec!["https://studio.example.com".into()];
        cfg.server.rate_limit_rps = 10;

        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("allow_unauthenticated_ingest"),
            "expected error mentioning allow_unauthenticated_ingest, got: {err}"
        );
    }

    #[test]
    fn hardened_allows_disabled_data_auth_only_when_explicitly_opted_in() {
        let mut cfg = AppConfig::default();
        cfg.security.hardened = true;
        cfg.security.public_expose_admin = false;
        cfg.security.admin_bootstrap_token = Some("x".repeat(24));
        cfg.observability.metrics_auth_token = Some("metrics_secret_token_1234".into());
        cfg.auth.mode = AuthMode::Disabled;
        cfg.security.allow_unauthenticated_ingest = true;
        cfg.server.rate_limit_rps = 10;
        cfg.server.cors_allowed_origins = vec!["https://studio.example.com".into()];

        cfg.validate()
            .expect("explicitly opted-in hardened config passes");
    }

    #[test]
    fn hardened_rejects_unmetered_without_explicit_opt_in() {
        let mut cfg = AppConfig::default();
        cfg.security.hardened = true;
        cfg.security.public_expose_admin = false;
        cfg.security.admin_bootstrap_token = Some("x".repeat(24));
        cfg.auth.mode = AuthMode::Disabled;
        cfg.security.allow_unauthenticated_ingest = true;
        cfg.server.rate_limit_rps = 0;
        cfg.server.cors_allowed_origins = vec!["https://studio.example.com".into()];

        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("allow_unmetered_hardened"),
            "expected error mentioning allow_unmetered_hardened, got: {err}"
        );
    }

    #[test]
    fn hardened_allows_unmetered_when_explicitly_opted_in() {
        let mut cfg = AppConfig::default();
        cfg.security.hardened = true;
        cfg.security.public_expose_admin = false;
        cfg.security.admin_bootstrap_token = Some("x".repeat(24));
        cfg.observability.metrics_auth_token = Some("metrics_secret_token_1234".into());
        cfg.auth.mode = AuthMode::Disabled;
        cfg.security.allow_unauthenticated_ingest = true;
        cfg.security.allow_unmetered_hardened = true;
        cfg.server.rate_limit_rps = 0;
        cfg.server.cors_allowed_origins = vec!["https://studio.example.com".into()];

        cfg.validate()
            .expect("explicitly opted-in unmetered hardened config passes");
    }

    #[test]
    fn queue_config_validates_backends_ssrf_and_redacts_debug() {
        let mut cfg = AppConfig::default();
        assert_eq!(cfg.queue.backend, QueueBackendKind::Sql);
        cfg.validate().unwrap();

        cfg.queue.backend = QueueBackendKind::RedisStreams;
        assert!(cfg.validate().is_err());

        cfg.queue.redis_url = Some("http://wrong-scheme:6379".into());
        assert!(cfg.validate().is_err());

        cfg.queue.redis_url = Some("rediss://user:secret_pass@redis.example.com:6380/0".into());
        cfg.validate().unwrap();

        cfg.queue.backend = QueueBackendKind::HttpBridge;
        assert!(cfg.validate().is_err());

        cfg.queue.bridge_publish_url = Some("https://queue.example.com/publish".into());
        assert!(cfg.validate().is_err());

        cfg.queue.bridge_receive_url = Some("http://127.0.0.1:8080/receive".into());
        assert!(
            cfg.validate().is_err(),
            "private loopback URL blocked when allow_private_endpoints = false"
        );

        cfg.queue.allow_private_endpoints = true;
        cfg.validate().unwrap();

        // Metadata IP is always rejected even when allow_private_endpoints = true.
        cfg.queue.bridge_ack_url = Some("http://169.254.169.254/latest/meta-data".into());
        assert!(cfg.validate().is_err());

        cfg.queue.bridge_ack_url = Some("http://127.0.0.1:8080/ack".into());
        cfg.queue.bridge_auth_token = Some("super-secret-token".into());
        cfg.validate().unwrap();

        let dbg = format!("{:?}", cfg.queue);
        assert!(!dbg.contains("secret_pass"));
        assert!(!dbg.contains("super-secret-token"));
        assert!(dbg.contains("[redacted]"));
    }

    #[test]
    fn kms_config_validates_providers_ssrf_and_redacts_debug() {
        let mut cfg = AppConfig::default();
        assert_eq!(cfg.kms.provider, KmsProviderKind::Local);
        assert_eq!(cfg.kms.vault_mount, "transit");
        assert_eq!(cfg.kms.timeout_secs, 10);
        cfg.validate().unwrap();

        cfg.kms.provider = KmsProviderKind::VaultTransit;
        assert!(cfg.validate().is_err());

        cfg.kms.endpoint = Some("http://127.0.0.1:8200".into());
        cfg.kms.key_id = Some("stream-master".into());
        assert!(
            cfg.validate().is_err(),
            "loopback KMS endpoint blocked when allow_private_endpoints = false"
        );

        cfg.kms.allow_private_endpoints = true;
        cfg.validate().unwrap();

        // Path traversal in vault key_id is always rejected.
        cfg.kms.key_id = Some("../other".into());
        assert!(cfg.validate().is_err());
        cfg.kms.key_id = Some("stream-master".into());

        // Cloud IMDS is always rejected even when allow_private_endpoints = true.
        cfg.kms.endpoint = Some("http://169.254.169.254/latest".into());
        assert!(cfg.validate().is_err());

        cfg.kms.endpoint = Some("https://vault.example.com".into());
        cfg.kms.vault_token = Some("hvs.super-secret-vault-token".into());
        cfg.validate().unwrap();

        let dbg = format!("{:?}", cfg.kms);
        assert!(!dbg.contains("hvs.super-secret-vault-token"));
        assert!(dbg.contains("[redacted]"));

        // Env override test
        let _lock = ENV_LOCK.lock().unwrap();
        let _guard = EnvVarGuard::set(&[
            ("STREAM_KMS__PROVIDER", "aws_kms_http"),
            ("STREAM_KMS__KEY_ID", "alias/stream-prod"),
            ("STREAM_KMS__AWS_REGION", "ap-south-1"),
        ]);
        let loaded = AppConfig::load(None).expect("STREAM_KMS__ env vars load cleanly");
        assert_eq!(loaded.kms.provider, KmsProviderKind::AwsKmsHttp);
        assert_eq!(loaded.kms.key_id.as_deref(), Some("alias/stream-prod"));
        assert_eq!(loaded.kms.aws_region.as_deref(), Some("ap-south-1"));
    }

    #[test]
    fn validate_encode_preset_and_max_fps_bounds() {
        for preset in [
            "ultrafast",
            "superfast",
            "veryfast",
            "faster",
            "fast",
            "medium",
            "slow",
            "slower",
            "veryslow",
            " Slow ",
        ] {
            let normalized = validate_encode_preset(preset).expect("valid preset");
            assert_eq!(normalized, preset.trim().to_ascii_lowercase());
        }

        assert!(matches!(
            validate_encode_preset("bogus"),
            Err(CoreError::Validation(_))
        ));
        assert!(validate_max_fps(None).is_ok());
        assert!(validate_max_fps(Some(30)).is_ok());
        assert!(matches!(
            validate_max_fps(Some(0)),
            Err(CoreError::Validation(_))
        ));
        assert!(matches!(
            validate_max_fps(Some(241)),
            Err(CoreError::Validation(_))
        ));
    }

    #[tokio::test]
    async fn resolve_validated_socket_addrs_blocks_imds_even_when_allow_private_true_and_debug_redacts_secrets(
    ) {
        // SEC-11: allow_private_urls = true must STILL block cloud metadata endpoints & NAT64/mapped IPs.
        assert!(resolve_validated_socket_addrs("169.254.169.254", true)
            .await
            .is_err());
        assert!(is_forbidden_ssrf_ip(
            "64:ff9b::169.254.169.254".parse().unwrap()
        ));
        assert!(is_cloud_metadata_ip(
            "64:ff9b::169.254.169.254".parse().unwrap()
        ));
        assert!(is_cloud_metadata_ip(
            "::ffff:169.254.169.254".parse().unwrap()
        ));

        // SEC-11: Non-loopback plaintext HTTP rejected on OIDC JWKS & external KMS.
        let mut oidc_cfg = AppConfig::default();
        oidc_cfg.auth.mode = AuthMode::Oidc;
        oidc_cfg.auth.oidc_jwks_uri = Some("http://idp.example.com/.well-known/jwks.json".into());
        assert!(oidc_cfg.validate().is_err());

        let mut kms_cfg = AppConfig::default();
        kms_cfg.kms.provider = KmsProviderKind::VaultTransit;
        kms_cfg.kms.endpoint = Some("http://vault.example.com:8200".into());
        kms_cfg.kms.key_id = Some("k1".into());
        assert!(kms_cfg.validate().is_err());

        // SEC-10: Secret fields must be redacted in Debug output.
        let db_cfg = DatabaseConfig {
            url: "postgres://user:super_secret_pw@db.internal:5432/vss".into(),
            ..Default::default()
        };
        assert!(!format!("{db_cfg:?}").contains("super_secret_pw"));

        let wh_cfg = WebhookConfig {
            secret: Some("wh_super_secret_12345".into()),
            ..Default::default()
        };
        assert!(!format!("{wh_cfg:?}").contains("wh_super_secret_12345"));

        let api_key = ApiKeyEntry {
            key: "sk_live_secret_value".into(),
            ..Default::default()
        };
        assert!(!format!("{api_key:?}").contains("sk_live_secret_value"));

        let auth_cfg = AuthConfig {
            jwt_hs256_secret: Some("jwt_secret_value_32_bytes_abcdef!".into()),
            playback_signing_secret: Some("pb_secret_value_32_bytes_abcdef!!".into()),
            ..Default::default()
        };
        let auth_dbg = format!("{auth_cfg:?}");
        assert!(!auth_dbg.contains("jwt_secret_value"));
        assert!(!auth_dbg.contains("pb_secret_value"));

        let obs_cfg = ObservabilityConfig {
            metrics_auth_token: Some("metrics_secret_token".into()),
            ..Default::default()
        };
        assert!(!format!("{obs_cfg:?}").contains("metrics_secret_token"));
    }

    #[test]
    fn shaka_packager_with_aes128_rejected_by_config_validate() {
        let mut cfg = AppConfig::default();
        cfg.transcoder.packager = PackagerMode::Shaka;
        cfg.transcoder.encryption_mode = "aes128".to_string();
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));
    }

    #[test]
    fn hardened_config_rejects_public_admin_non_tls_pg_and_private_ssrf() {
        let mut base = AppConfig::default();
        base.security.hardened = true;
        base.security.public_expose_admin = false;
        base.security.admin_bootstrap_token = Some("x".repeat(24));
        base.observability.metrics_auth_token = Some("metrics_secret_token_1234".into());
        base.auth.mode = AuthMode::ApiKey;
        base.auth.api_keys = vec![ApiKeyEntry {
            key: "sk-hard-0123456789".into(),
            tenant_id: None,
            roles: vec!["admin".into()],
        }];
        base.auth.playback_signing_secret = Some("0123456789abcdef0123456789abcdef".into());
        base.server.rate_limit_rps = 100;
        base.server.cors_allowed_origins = vec!["https://player.example.com".into()];
        base.validate().expect("clean hardened baseline passes");

        let mut pub_admin = base.clone();
        pub_admin.security.public_expose_admin = true;
        assert!(pub_admin.validate().is_err());

        let mut priv_storage = base.clone();
        priv_storage.storage.allow_private_endpoints = true;
        assert!(priv_storage.validate().is_err());

        let mut priv_webhooks = base.clone();
        priv_webhooks.webhooks.allow_private_urls = true;
        assert!(priv_webhooks.validate().is_err());
        assert!(!priv_webhooks.effective_allow_private_storage_endpoints());

        let mut non_tls_pg = base.clone();
        non_tls_pg.database.url = "postgres://user:pass@db.example.com:5432/vss".into();
        assert!(non_tls_pg.validate().is_err());

        non_tls_pg.database.url =
            "postgres://user:pass@db.example.com:5432/vss?sslmode=require".into();
        non_tls_pg.validate().expect("TLS Postgres passes hardened");

        let mut dup_sslmode_pg = base.clone();
        dup_sslmode_pg.database.url =
            "postgres://user:pass@db.example.com:5432/vss?sslmode=require&sslmode=disable".into();
        assert!(dup_sslmode_pg.validate().is_err());

        let mut pct_sslmode_pg = base.clone();
        pct_sslmode_pg.database.url =
            "postgres://user:pass@db.example.com:5432/vss?sslmode=require&ssl%6dode=disable".into();
        assert!(pct_sslmode_pg.validate().is_err());

        let mut pct_only_sslmode_pg = base.clone();
        pct_only_sslmode_pg.database.url =
            "postgres://user:pass@db.example.com:5432/vss?ssl%6dode=disable".into();
        assert!(pct_only_sslmode_pg.validate().is_err());

        assert!(is_cloud_metadata_ip("fd00:ec2::23".parse().unwrap()));
        assert!(is_cloud_metadata_ip("fd00:ec2::254".parse().unwrap()));
        assert!(is_cloud_metadata_ip("::169.254.169.254".parse().unwrap()));

        let mut frag_sslmode_pg = base.clone();
        frag_sslmode_pg.database.url =
            "postgres://user:pass@db.example.com:5432/vss?sslmode=require#frag".into();
        frag_sslmode_pg
            .validate()
            .expect("TLS Postgres with URL fragment passes hardened");

        let mut bad_s3 = base.clone();
        bad_s3.storage.s3_endpoint = Some("http://127.0.0.1:9000".into());
        assert!(bad_s3.validate().is_err());

        let mut bad_q_priv = base.clone();
        bad_q_priv.queue.allow_private_endpoints = true;
        assert!(bad_q_priv.validate().is_err());

        let mut bad_redis_plain = base.clone();
        bad_redis_plain.queue.backend = QueueBackendKind::RedisStreams;
        bad_redis_plain.queue.redis_url = Some("redis://redis.example.com:6379/0".into());
        bad_redis_plain.queue.redis_tls = false;
        assert!(bad_redis_plain.validate().is_err());

        let mut ok_rediss = bad_redis_plain.clone();
        ok_rediss.queue.redis_url = Some("rediss://redis.example.com:6379/0".into());
        ok_rediss
            .validate()
            .expect("rediss:// passes hardened validation");

        let mut ok_redis_tls = bad_redis_plain;
        ok_redis_tls.queue.redis_tls = true;
        ok_redis_tls
            .validate()
            .expect("redis_tls=true passes hardened validation");

        let mut bad_csp = base.clone();
        bad_csp.security.csp_extra_media_origins =
            vec!["https://cdn.example.com; script-src 'unsafe-inline'".into()];
        assert!(bad_csp.validate().is_err());

        // Redact DB URL userinfo containing `@` in passwords + query secrets.
        let pg_at_pass =
            "postgres://appuser:p@ss:word@db.example.com:5432/vss?sslmode=require&password=leak";
        let redacted = redact_db_url(pg_at_pass);
        assert!(!redacted.contains("p@ss"));
        assert!(!redacted.contains("leak"));
        assert!(redacted.contains("db.example.com"));
        assert!(redacted.contains("[redacted]"));

        // Hardened short secret / non-HTTPS URL / OTLP SSRF / missing metrics auth token checks.
        let mut short_api_key = base.clone();
        short_api_key.auth.api_keys = vec![ApiKeyEntry {
            key: "short-key".into(),
            tenant_id: None,
            roles: vec!["admin".into()],
        }];
        assert!(short_api_key.validate().is_err());

        let mut short_webhook_secret = base.clone();
        short_webhook_secret.webhooks.secret = Some("too-short".into());
        assert!(short_webhook_secret.validate().is_err());

        let mut http_webhook = base.clone();
        http_webhook.webhooks.url = Some("http://hooks.example.com/vss".into());
        assert!(http_webhook.validate().is_err());

        let mut metrics_no_token = base.clone();
        metrics_no_token.observability.metrics_enabled = true;
        metrics_no_token.observability.metrics_auth_token = None;
        assert!(metrics_no_token.validate().is_err());

        let mut otlp_imds = base;
        otlp_imds.observability.otlp_endpoint = Some("http://169.254.169.254/v1/traces".into());
        assert!(otlp_imds.validate().is_err());
    }
}
