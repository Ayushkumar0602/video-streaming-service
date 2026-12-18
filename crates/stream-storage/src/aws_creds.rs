//! Self-contained AWS credential resolution chain (static env -> ECS/Pod Identity -> IRSA -> EC2 IMDSv2)
//! with bounded pre-expiry refresh caching and SSRF-safe STS/metadata HTTP clients.

use std::fmt;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use reqwest::redirect;
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::Value;
use stream_core::{validate_webhook_target_url, CoreError, CoreResult};
use tokio::sync::{Mutex, RwLock};
use zeroize::{Zeroize, Zeroizing};

use crate::ssrf::build_ssrf_safe_http_client;

const DEFAULT_ECS_METADATA_BASE_URL: &str = "http://169.254.170.2";
const DEFAULT_IMDS_BASE_URL: &str = "http://169.254.169.254";
const IMDSV2_TOKEN_TTL_SECONDS: &str = "21600";
const IMDSV2_TOKEN_TTL_SECS: i64 = 21_600;
const CREDENTIAL_REFRESH_WINDOW_SECS: i64 = 60;
const DYNAMIC_FALLBACK_TTL_SECS: i64 = 300;
pub(crate) const CREDENTIAL_FAILURE_COOLDOWN: Duration = Duration::from_secs(1);
const CREDENTIAL_RETRY_MAX_ATTEMPTS: usize = 3;

/// Resolved temporary or static AWS SigV4 credentials.
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedAwsCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
}

impl Drop for ResolvedAwsCredentials {
    fn drop(&mut self) {
        self.secret_access_key.zeroize();
        if let Some(ref mut tok) = self.session_token {
            tok.zeroize();
        }
    }
}

impl fmt::Debug for ResolvedAwsCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedAwsCredentials")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"[redacted]")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "[redacted]"),
            )
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Clone)]
struct CachedDynamicCreds {
    creds: ResolvedAwsCredentials,
    fetched_at: DateTime<Utc>,
}

/// Asynchronous AWS credential chain resolving credentials in strict precedence:
/// 1. Static environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN`)
/// 2. ECS Task Role / EKS Pod Identity container credentials (`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` or `_FULL_URI`)
/// 3. EKS IRSA Web Identity (`AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN` via STS `AssumeRoleWithWebIdentity`)
/// 4. EC2 IMDSv2 (`PUT /latest/api/token` + `GET /latest/meta-data/iam/security-credentials/...`)
type ImdsTokenCache = Arc<RwLock<Option<(Zeroizing<String>, DateTime<Utc>)>>>;

#[derive(Clone)]
pub struct AwsCredentialChain {
    default_region: String,
    ecs_metadata_base_url: String,
    sts_endpoint_override: Option<String>,
    imds_base_url: String,
    imds_disabled: bool,
    #[cfg(test)]
    ignore_static_env: bool,
    static_override: Option<ResolvedAwsCredentials>,
    http: reqwest::Client,
    ssrf_http: reqwest::Client,
    imds_http: reqwest::Client,
    cache: Arc<RwLock<Option<CachedDynamicCreds>>>,
    refresh_lock: Arc<Mutex<()>>,
    imds_token_cache: ImdsTokenCache,
    last_failure_at: Arc<Mutex<Option<std::time::Instant>>>,
}

impl fmt::Debug for AwsCredentialChain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsCredentialChain")
            .field("default_region", &self.default_region)
            .field("ecs_metadata_base_url", &self.ecs_metadata_base_url)
            .field("sts_endpoint_override", &self.sts_endpoint_override)
            .field("imds_base_url", &self.imds_base_url)
            .field("imds_disabled", &self.imds_disabled)
            .field("has_static_override", &self.static_override.is_some())
            .finish()
    }
}

impl Default for AwsCredentialChain {
    fn default() -> Self {
        Self::new()
    }
}

impl AwsCredentialChain {
    /// Creates an [`AwsCredentialChain`] configured with standard AWS metadata/STS endpoints.
    pub fn new() -> Self {
        Self::try_new().expect("failed to initialize AwsCredentialChain HTTP clients")
    }

    /// Fallible constructor for [`AwsCredentialChain`] failing closed on HTTP client build errors.
    pub fn try_new() -> CoreResult<Self> {
        let default_region = env_non_empty("AWS_REGION")
            .or_else(|| env_non_empty("AWS_DEFAULT_REGION"))
            .unwrap_or_else(|| "us-east-1".to_string());
        let imds_disabled = env_non_empty("AWS_EC2_METADATA_DISABLED")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .no_proxy()
            .redirect(redirect::Policy::none())
            .build()
            .map_err(|err| {
                CoreError::External(format!("failed building AWS HTTP client: {err}"))
            })?;

        let ssrf_http = build_ssrf_safe_http_client(Some(Duration::from_secs(10)), false)?;

        let imds_http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(2))
            .no_proxy()
            .redirect(redirect::Policy::none())
            .build()
            .map_err(|err| {
                CoreError::External(format!("failed building IMDS HTTP client: {err}"))
            })?;

        Ok(Self {
            default_region,
            ecs_metadata_base_url: DEFAULT_ECS_METADATA_BASE_URL.to_string(),
            sts_endpoint_override: None,
            imds_base_url: DEFAULT_IMDS_BASE_URL.to_string(),
            imds_disabled,
            #[cfg(test)]
            ignore_static_env: false,
            static_override: None,
            http,
            ssrf_http,
            imds_http,
            cache: Arc::new(RwLock::new(None)),
            refresh_lock: Arc::new(Mutex::new(())),
            imds_token_cache: Arc::new(RwLock::new(None)),
            last_failure_at: Arc::new(Mutex::new(None)),
        })
    }

    /// Creates a chain pinned to explicit static credentials.
    pub fn from_static(creds: ResolvedAwsCredentials) -> Self {
        let mut chain = Self::new();
        chain.static_override = Some(creds);
        chain
    }

    /// Overrides the default AWS region used for regional STS endpoints.
    pub fn with_default_region(mut self, region: impl Into<String>) -> Self {
        if let Some(r) = non_empty(Some(&region.into())) {
            self.default_region = r;
        }
        self
    }

    /// Overrides the ECS container metadata base URL (defaults to `http://169.254.170.2`).
    pub fn with_ecs_metadata_base_url(mut self, base_url: impl Into<String>) -> Self {
        let trimmed = base_url.into().trim().trim_end_matches('/').to_string();
        if !trimmed.is_empty() {
            self.ecs_metadata_base_url = trimmed;
        }
        self
    }

    /// Overrides the STS endpoint URL used for `AssumeRoleWithWebIdentity`.
    pub fn with_sts_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.sts_endpoint_override = non_empty(Some(&endpoint.into()));
        self
    }

    /// Overrides the EC2 IMDSv2 base URL (defaults to `http://169.254.169.254`).
    pub fn with_imds_base_url(mut self, base_url: impl Into<String>) -> Self {
        let trimmed = base_url.into().trim().trim_end_matches('/').to_string();
        if !trimmed.is_empty() {
            self.imds_base_url = trimmed;
        }
        self
    }

    /// Disables or enables the EC2 IMDSv2 fallback provider.
    pub fn with_imds_disabled(mut self, disabled: bool) -> Self {
        self.imds_disabled = disabled;
        self
    }

    /// Resolves valid AWS credentials using `self.default_region`.
    pub async fn resolve(&self) -> CoreResult<ResolvedAwsCredentials> {
        self.resolve_for_region(&self.default_region).await
    }

    /// Attempts synchronous non-blocking resolution from static override, env vars, or live cache.
    pub fn try_resolve_cached_sync(&self) -> Option<ResolvedAwsCredentials> {
        if let Some(ref creds) = self.static_override {
            return Some(creds.clone());
        }
        if let Some(env_creds) = resolve_static_env_credentials() {
            return Some(env_creds);
        }
        if let Ok(guard) = self.cache.try_read() {
            if let Some(ref cached) = *guard {
                if !needs_refresh(cached, Utc::now()) {
                    return Some(cached.creds.clone());
                }
            }
        }
        None
    }

    /// Resolves valid AWS credentials using `region` for regional STS endpoints, caching
    /// dynamic credentials and refreshing automatically before expiry.
    pub async fn resolve_for_region(&self, region: &str) -> CoreResult<ResolvedAwsCredentials> {
        if let Some(ref creds) = self.static_override {
            return Ok(creds.clone());
        }

        #[cfg(test)]
        let skip_env = self.ignore_static_env;
        #[cfg(not(test))]
        let skip_env = false;
        if !skip_env {
            if let Some(env_creds) = resolve_static_env_credentials() {
                return Ok(env_creds);
            }
        }

        {
            let guard = self.cache.read().await;
            if let Some(ref cached) = *guard {
                if !needs_refresh(cached, Utc::now()) {
                    return Ok(cached.creds.clone());
                }
            }
        }

        // Singleflight mutex coalesces concurrent refreshes without holding `self.cache` across await points,
        // so `try_resolve_cached_sync()` and concurrent `cache.read().await` never block on network I/O.
        let _refresh_guard = self.refresh_lock.lock().await;
        let stale_valid_creds = {
            let guard = self.cache.read().await;
            if let Some(ref cached) = *guard {
                let now = Utc::now();
                if !needs_refresh(cached, now) {
                    return Ok(cached.creds.clone());
                }
                cached
                    .creds
                    .expires_at
                    .filter(|exp| *exp > now)
                    .map(|_| cached.creds.clone())
            } else {
                None
            }
        };

        {
            let last_fail = self.last_failure_at.lock().await;
            if let Some(at) = *last_fail {
                if at.elapsed() < CREDENTIAL_FAILURE_COOLDOWN {
                    if let Some(stale) = stale_valid_creds {
                        return Ok(stale);
                    }
                    return Err(CoreError::External(
                        "AWS credential refresh in failure cooldown after prior upstream error"
                            .into(),
                    ));
                }
            }
        }

        match self.resolve_uncached_dynamic_with_retry(region).await {
            Ok(resolved) => {
                *self.last_failure_at.lock().await = None;
                *self.cache.write().await = Some(CachedDynamicCreds {
                    creds: resolved.clone(),
                    fetched_at: Utc::now(),
                });
                Ok(resolved)
            }
            Err(err) => {
                if !matches!(err, CoreError::Validation(_)) {
                    *self.last_failure_at.lock().await = Some(std::time::Instant::now());
                }
                if let Some(stale) = stale_valid_creds {
                    tracing::warn!(
                        error = %err,
                        "AWS credential refresh failed; serving unexpired cached credentials (stale-while-revalidate)"
                    );
                    return Ok(stale);
                }
                Err(err)
            }
        }
    }

    async fn resolve_uncached_dynamic_with_retry(
        &self,
        region: &str,
    ) -> CoreResult<ResolvedAwsCredentials> {
        let mut last_err = None;
        for attempt in 0..CREDENTIAL_RETRY_MAX_ATTEMPTS {
            match self.resolve_uncached_dynamic(region).await {
                Ok(creds) => return Ok(creds),
                Err(err) => {
                    if matches!(err, CoreError::Validation(_))
                        || attempt + 1 >= CREDENTIAL_RETRY_MAX_ATTEMPTS
                    {
                        return Err(err);
                    }
                    last_err = Some(err);
                    let base_ms = 40u64 << attempt;
                    let mut byte = [0u8; 1];
                    let _ = SystemRandom::new().fill(&mut byte);
                    let jitter_ms = u64::from(byte[0] % 26);
                    tokio::time::sleep(Duration::from_millis(base_ms + jitter_ms)).await;
                }
            }
        }
        Err(last_err.unwrap_or_else(|| CoreError::External("AWS credential refresh failed".into())))
    }

    async fn resolve_uncached_dynamic(&self, region: &str) -> CoreResult<ResolvedAwsCredentials> {
        let mut errors = Vec::new();

        if has_ecs_container_env() {
            match self.resolve_ecs_container_credentials().await {
                Ok(creds) => return Ok(creds),
                Err(err) => {
                    if matches!(err, CoreError::Validation(_)) {
                        return Err(err);
                    }
                    errors.push(format!("ecs_container: {err}"));
                }
            }
        }

        if let (Some(token_file), Some(role_arn)) = (
            env_non_empty("AWS_WEB_IDENTITY_TOKEN_FILE"),
            env_non_empty("AWS_ROLE_ARN"),
        ) {
            match self
                .resolve_irsa_credentials(&token_file, &role_arn, region)
                .await
            {
                Ok(creds) => return Ok(creds),
                Err(err) => errors.push(format!("irsa: {err}")),
            }
        }

        let imds_disabled = self.imds_disabled
            || env_non_empty("AWS_EC2_METADATA_DISABLED")
                .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        if !imds_disabled {
            match self.resolve_imdsv2_credentials().await {
                Ok(creds) => return Ok(creds),
                Err(err) => errors.push(format!("imdsv2: {err}")),
            }
        }

        if errors.is_empty() {
            Err(CoreError::External(
                "no AWS credentials resolved from static env, ECS container metadata, IRSA web identity, or EC2 IMDSv2".into(),
            ))
        } else {
            Err(CoreError::External(format!(
                "failed to resolve AWS credentials ({})",
                errors.join("; ")
            )))
        }
    }

    async fn resolve_ecs_container_credentials(&self) -> CoreResult<ResolvedAwsCredentials> {
        let (target_url, use_ssrf_dns) =
            if let Some(rel) = env_non_empty("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI") {
                if rel.starts_with("//")
                    || rel
                        .bytes()
                        .any(|b| matches!(b, b'@' | b'#' | b'\\') || b.is_ascii_control())
                    || rel.chars().any(char::is_whitespace)
                {
                    return Err(CoreError::Validation(
                        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI contains invalid path characters"
                            .into(),
                    ));
                }
                let base = self.ecs_metadata_base_url.trim_end_matches('/');
                let url = if rel.starts_with('/') {
                    format!("{base}{rel}")
                } else {
                    format!("{base}/{rel}")
                };
                (url, false)
            } else if let Some(full) = env_non_empty("AWS_CONTAINER_CREDENTIALS_FULL_URI") {
                validate_container_full_uri(&full)?
            } else {
                return Err(CoreError::External(
                    "ECS container credential environment variables are unset".into(),
                ));
            };

        let auth_token = resolve_container_auth_token().await?;
        let client = if use_ssrf_dns {
            &self.ssrf_http
        } else {
            &self.http
        };

        let mut req = client.get(&target_url);
        if let Some(tok) = auth_token {
            req = req.header("Authorization", tok);
        }
        let resp = req.send().await.map_err(|err| {
            CoreError::External(format!("ECS container credential request failed: {err}"))
        })?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(CoreError::External(format!(
                "ECS container credential endpoint returned {status}: {}",
                truncate_for_error(&body)
            )));
        }

        let val: Value = resp.json().await.map_err(|err| {
            CoreError::External(format!("invalid ECS container credential JSON: {err}"))
        })?;
        parse_json_credentials(&val, "ECS container metadata")
    }

    async fn resolve_irsa_credentials(
        &self,
        token_file: &str,
        role_arn: &str,
        region: &str,
    ) -> CoreResult<ResolvedAwsCredentials> {
        let jwt = tokio::fs::read_to_string(token_file).await.map_err(|err| {
            CoreError::External(format!(
                "failed reading AWS_WEB_IDENTITY_TOKEN_FILE '{token_file}': {err}"
            ))
        })?;
        let jwt = jwt.trim();
        if jwt.is_empty() {
            return Err(CoreError::External(format!(
                "AWS_WEB_IDENTITY_TOKEN_FILE '{token_file}' is empty"
            )));
        }

        let session_name =
            env_non_empty("AWS_ROLE_SESSION_NAME").unwrap_or_else(|| "stream-storage".to_string());
        let (sts_url, use_ssrf_dns) = self.resolve_sts_endpoint(region)?;

        let form_body = format!(
            "Action=AssumeRoleWithWebIdentity&Version=2011-06-15&RoleArn={}&RoleSessionName={}&WebIdentityToken={}",
            form_urlencode(role_arn),
            form_urlencode(&session_name),
            form_urlencode(jwt),
        );

        let client = if use_ssrf_dns {
            &self.ssrf_http
        } else {
            &self.http
        };
        let resp = client
            .post(&sts_url)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .header("Accept", "application/json")
            .body(form_body)
            .send()
            .await
            .map_err(|err| {
                CoreError::External(format!(
                    "STS AssumeRoleWithWebIdentity request failed: {err}"
                ))
            })?;

        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(CoreError::External(format!(
                "STS AssumeRoleWithWebIdentity rejected ({status}): {}",
                truncate_for_error(&body)
            )));
        }

        parse_sts_response(&body)
    }

    fn resolve_sts_endpoint(&self, region: &str) -> CoreResult<(String, bool)> {
        if let Some(ref custom) = self.sts_endpoint_override {
            return validate_container_full_uri(custom);
        }

        let effective_region = non_empty(Some(region))
            .or_else(|| env_non_empty("AWS_REGION"))
            .or_else(|| env_non_empty("AWS_DEFAULT_REGION"));

        let use_legacy = env_non_empty("AWS_STS_REGIONAL_ENDPOINTS")
            .is_some_and(|v| v.eq_ignore_ascii_case("legacy"));

        if let Some(r) = effective_region {
            if !r.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
                return Err(CoreError::Validation(format!(
                    "invalid AWS region '{r}' for STS regional endpoint"
                )));
            }
            if r.starts_with("cn-") {
                return Ok((format!("https://sts.{r}.amazonaws.com.cn"), true));
            }
            if use_legacy {
                return Ok(("https://sts.amazonaws.com".to_string(), true));
            }
            Ok((format!("https://sts.{r}.amazonaws.com"), true))
        } else {
            Ok(("https://sts.amazonaws.com".to_string(), true))
        }
    }

    async fn fetch_imds_token(
        &self,
        base: &str,
        force_refresh: bool,
    ) -> CoreResult<Zeroizing<String>> {
        if !force_refresh {
            let guard = self.imds_token_cache.read().await;
            if let Some((ref tok, exp)) = *guard {
                if Utc::now() < exp - chrono::Duration::seconds(CREDENTIAL_REFRESH_WINDOW_SECS) {
                    return Ok(tok.clone());
                }
            }
        }

        let token_url = format!("{base}/latest/api/token");
        let token_resp = self
            .imds_http
            .put(&token_url)
            .header(
                "X-aws-ec2-metadata-token-ttl-seconds",
                IMDSV2_TOKEN_TTL_SECONDS,
            )
            .send()
            .await
            .map_err(|err| CoreError::External(format!("IMDSv2 token PUT failed: {err}")))?;

        if !token_resp.status().is_success() {
            return Err(CoreError::External(format!(
                "IMDSv2 token PUT returned {}",
                token_resp.status()
            )));
        }
        let raw_token = token_resp.text().await.unwrap_or_default();
        let trimmed = raw_token.trim();
        if trimmed.is_empty() {
            return Err(CoreError::External("IMDSv2 returned an empty token".into()));
        }
        let tok = Zeroizing::new(trimmed.to_string());
        let exp = Utc::now() + chrono::Duration::seconds(IMDSV2_TOKEN_TTL_SECS);
        *self.imds_token_cache.write().await = Some((tok.clone(), exp));
        Ok(tok)
    }

    async fn resolve_imdsv2_credentials(&self) -> CoreResult<ResolvedAwsCredentials> {
        let base = self.imds_base_url.trim_end_matches('/');
        for attempt in 0..2 {
            let imds_token = self.fetch_imds_token(base, attempt > 0).await?;

            let list_url = format!("{base}/latest/meta-data/iam/security-credentials/");
            let roles_resp = self
                .imds_http
                .get(&list_url)
                .header("X-aws-ec2-metadata-token", imds_token.as_str())
                .send()
                .await
                .map_err(|err| {
                    CoreError::External(format!("IMDSv2 role list GET failed: {err}"))
                })?;
            if roles_resp.status() == reqwest::StatusCode::UNAUTHORIZED && attempt == 0 {
                *self.imds_token_cache.write().await = None;
                continue;
            }
            if !roles_resp.status().is_success() {
                return Err(CoreError::External(format!(
                    "IMDSv2 role list GET returned {}",
                    roles_resp.status()
                )));
            }
            let roles_body = roles_resp.text().await.unwrap_or_default();
            let role_name = roles_body
                .lines()
                .map(str::trim)
                .find(|l| !l.is_empty())
                .ok_or_else(|| CoreError::External("IMDSv2 returned no IAM role name".into()))?;
            if role_name.contains('/')
                || role_name.contains('\\')
                || role_name.contains("..")
                || role_name.contains('?')
                || role_name.contains('#')
            {
                return Err(CoreError::External(
                    "IMDSv2 returned an invalid IAM role name".into(),
                ));
            }

            let creds_url = format!("{base}/latest/meta-data/iam/security-credentials/{role_name}");
            let creds_resp = self
                .imds_http
                .get(&creds_url)
                .header("X-aws-ec2-metadata-token", imds_token.as_str())
                .send()
                .await
                .map_err(|err| {
                    CoreError::External(format!("IMDSv2 credentials GET failed: {err}"))
                })?;
            if creds_resp.status() == reqwest::StatusCode::UNAUTHORIZED && attempt == 0 {
                *self.imds_token_cache.write().await = None;
                continue;
            }
            if !creds_resp.status().is_success() {
                return Err(CoreError::External(format!(
                    "IMDSv2 credentials GET returned {}",
                    creds_resp.status()
                )));
            }

            let val: Value = creds_resp.json().await.map_err(|err| {
                CoreError::External(format!("invalid IMDSv2 credentials JSON: {err}"))
            })?;
            if let Some(code) = val.get("Code").and_then(Value::as_str) {
                if !code.eq_ignore_ascii_case("Success") {
                    return Err(CoreError::External(format!(
                        "IMDSv2 credentials error code '{code}'"
                    )));
                }
            }
            return parse_json_credentials(&val, "IMDSv2");
        }
        Err(CoreError::External(
            "IMDSv2 rejected cached and refreshed session tokens".into(),
        ))
    }
}

fn resolve_static_env_credentials() -> Option<ResolvedAwsCredentials> {
    let access_key_id = env_non_empty("AWS_ACCESS_KEY_ID")?;
    let secret_access_key = env_non_empty("AWS_SECRET_ACCESS_KEY")?;
    Some(ResolvedAwsCredentials {
        access_key_id,
        secret_access_key,
        session_token: env_non_empty("AWS_SESSION_TOKEN"),
        expires_at: None,
    })
}

fn has_ecs_container_env() -> bool {
    env_non_empty("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI").is_some()
        || env_non_empty("AWS_CONTAINER_CREDENTIALS_FULL_URI").is_some()
}

async fn resolve_container_auth_token() -> CoreResult<Option<String>> {
    if let Some(path) = env_non_empty("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE") {
        let raw = tokio::fs::read_to_string(&path).await.map_err(|err| {
            CoreError::External(format!(
                "failed reading AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE '{path}': {err}"
            ))
        })?;
        let trimmed = raw.trim().to_string();
        if trimmed.is_empty() {
            return Err(CoreError::External(format!(
                "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE '{path}' is empty"
            )));
        }
        return Ok(Some(trimmed));
    }
    Ok(env_non_empty("AWS_CONTAINER_AUTHORIZATION_TOKEN"))
}

pub(crate) fn validate_container_full_uri(raw: &str) -> CoreResult<(String, bool)> {
    let trimmed = raw.trim();
    if trimmed.bytes().any(|b| {
        matches!(b, b'#' | b'@' | b'\\') || b.is_ascii_whitespace() || b.is_ascii_control()
    }) || trimmed.chars().any(char::is_whitespace)
    {
        return Err(CoreError::Validation(format!(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI contains forbidden characters: '{trimmed}'"
        )));
    }

    let (is_https, rest) = if let Some(rest) = trimmed.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(CoreError::Validation(format!(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI must start with 'http://' or 'https://': '{trimmed}'"
        )));
    };

    let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let host = extract_authority_host(authority)?;

    let is_ecs_or_eks_pod_identity = host == "169.254.170.2"
        || host == "169.254.170.23"
        || host
            .parse::<Ipv6Addr>()
            .map(|ip| ip == Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x23))
            .unwrap_or(false);
    let is_loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<IpAddr>()
            .map(|ip| ip.is_loopback())
            .unwrap_or(false);

    if is_ecs_or_eks_pod_identity || is_loopback {
        return Ok((trimmed.to_string(), false));
    }

    if !is_https {
        return Err(CoreError::Validation(format!(
            "AWS_CONTAINER_CREDENTIALS_FULL_URI must use https:// for non-loopback hosts: '{trimmed}'"
        )));
    }

    validate_webhook_target_url("AWS_CONTAINER_CREDENTIALS_FULL_URI", trimmed, false)?;
    Ok((trimmed.to_string(), true))
}

fn extract_authority_host(authority: &str) -> CoreResult<&str> {
    if authority.is_empty() {
        return Err(CoreError::Validation("missing host in URI".into()));
    }
    if let Some(after_open) = authority.strip_prefix('[') {
        let Some((ipv6, remainder)) = after_open.split_once(']') else {
            return Err(CoreError::Validation("invalid IPv6 host in URI".into()));
        };
        if ipv6.parse::<Ipv6Addr>().is_err() {
            return Err(CoreError::Validation("invalid IPv6 literal in URI".into()));
        }
        if !remainder.is_empty() {
            let valid_port = remainder
                .strip_prefix(':')
                .and_then(|s| s.parse::<u16>().ok())
                .is_some_and(|p| p > 0);
            if !valid_port {
                return Err(CoreError::Validation("invalid port in URI".into()));
            }
        }
        return Ok(ipv6);
    }

    let (host, port_opt) = match authority.split_once(':') {
        Some((h, p)) => (h, Some(p)),
        None => (authority, None),
    };
    if host.is_empty() {
        return Err(CoreError::Validation("missing host in URI".into()));
    }
    if let Some(p) = port_opt {
        let valid = p.parse::<u16>().ok().is_some_and(|v| v > 0);
        if !valid {
            return Err(CoreError::Validation("invalid port in URI".into()));
        }
    }
    Ok(host)
}

fn needs_refresh(cached: &CachedDynamicCreds, now: DateTime<Utc>) -> bool {
    match cached.creds.expires_at {
        Some(exp) => now >= exp - chrono::Duration::seconds(CREDENTIAL_REFRESH_WINDOW_SECS),
        None => now >= cached.fetched_at + chrono::Duration::seconds(DYNAMIC_FALLBACK_TTL_SECS),
    }
}

fn parse_json_credentials(val: &Value, source: &str) -> CoreResult<ResolvedAwsCredentials> {
    let access_key_id = val
        .get("AccessKeyId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| CoreError::External(format!("{source} JSON missing AccessKeyId")))?
        .to_string();

    let secret_access_key = val
        .get("SecretAccessKey")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| CoreError::External(format!("{source} JSON missing SecretAccessKey")))?
        .to_string();

    let session_token = val
        .get("SessionToken")
        .or_else(|| val.get("Token"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    let expires_at = val.get("Expiration").and_then(parse_expiration_value);

    Ok(ResolvedAwsCredentials {
        access_key_id,
        secret_access_key,
        session_token,
        expires_at,
    })
}

fn parse_sts_response(body: &str) -> CoreResult<ResolvedAwsCredentials> {
    let trimmed = body.trim();
    if trimmed.starts_with('{') {
        let val: Value = serde_json::from_str(trimmed)
            .map_err(|err| CoreError::External(format!("invalid STS JSON response: {err}")))?;
        let creds_val = val
            .pointer(
                "/AssumeRoleWithWebIdentityResponse/AssumeRoleWithWebIdentityResult/Credentials",
            )
            .or_else(|| val.pointer("/Credentials"))
            .unwrap_or(&val);
        return parse_json_credentials(creds_val, "STS AssumeRoleWithWebIdentity");
    }

    let access_key_id = extract_xml_tag(trimmed, "AccessKeyId")
        .ok_or_else(|| CoreError::External("STS XML response missing <AccessKeyId>".into()))?;
    let secret_access_key = extract_xml_tag(trimmed, "SecretAccessKey")
        .ok_or_else(|| CoreError::External("STS XML response missing <SecretAccessKey>".into()))?;
    let session_token = extract_xml_tag(trimmed, "SessionToken");
    let expires_at = extract_xml_tag(trimmed, "Expiration").and_then(|s| parse_expiration_str(&s));

    Ok(ResolvedAwsCredentials {
        access_key_id,
        secret_access_key,
        session_token,
        expires_at,
    })
}

fn parse_expiration_value(val: &Value) -> Option<DateTime<Utc>> {
    if let Some(s) = val.as_str() {
        return parse_expiration_str(s);
    }
    if let Some(secs) = val.as_i64() {
        return Utc.timestamp_opt(secs, 0).single();
    }
    if let Some(secs_f) = val.as_f64() {
        return Utc.timestamp_opt(secs_f.trunc() as i64, 0).single();
    }
    None
}

fn parse_expiration_str(raw: &str) -> Option<DateTime<Utc>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.with_timezone(&Utc));
    }
    if let Ok(secs) = trimmed.parse::<i64>() {
        return Utc.timestamp_opt(secs, 0).single();
    }
    None
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = start + xml[start..].find(&close)?;
    let raw = xml[start..end].trim();
    if raw.is_empty() {
        return None;
    }
    Some(
        raw.replace("&amp;", "&")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", "\"")
            .replace("&apos;", "'"),
    )
}

fn form_urlencode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.as_bytes() {
        match *byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char);
            }
            b' ' => out.push('+'),
            b => {
                out.push('%');
                out.push(hex_upper(b >> 4));
                out.push(hex_upper(b & 0x0f));
            }
        }
    }
    out
}

fn hex_upper(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        10..=15 => (b'A' + (nibble - 10)) as char,
        _ => '0',
    }
}

fn non_empty(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn env_non_empty(var: &str) -> Option<String> {
    std::env::var(var)
        .ok()
        .and_then(|val| non_empty(Some(&val)))
}

fn truncate_for_error(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.chars().count() <= 256 {
        trimmed.to_string()
    } else {
        let prefix: String = trimmed.chars().take(256).collect();
        format!("{prefix}...")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::Full;
    use hyper::body::Bytes;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    #[test]
    fn container_uri_and_china_sts_and_none_expiry_refresh() {
        assert_eq!(
            validate_container_full_uri("http://169.254.170.23/v1/credentials").unwrap(),
            ("http://169.254.170.23/v1/credentials".to_string(), false)
        );
        assert!(validate_container_full_uri("http://169.254.169.254/latest/meta-data/").is_err());

        let chain = AwsCredentialChain::new();
        assert_eq!(
            chain.resolve_sts_endpoint("cn-north-1").unwrap().0,
            "https://sts.cn-north-1.amazonaws.com.cn"
        );

        let now = Utc::now();
        let no_exp = CachedDynamicCreds {
            creds: ResolvedAwsCredentials {
                access_key_id: "ASIA1".into(),
                secret_access_key: "sec1".into(),
                session_token: None,
                expires_at: None,
            },
            fetched_at: now - chrono::Duration::seconds(DYNAMIC_FALLBACK_TTL_SECS + 1),
        };
        assert!(needs_refresh(&no_exp, now));
    }

    #[tokio::test]
    async fn imdsv2_chain_fetches_and_caches_temporary_credentials() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_srv = Arc::clone(&calls);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let calls = Arc::clone(&calls_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                        let calls = Arc::clone(&calls);
                        async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            let path = req.uri().path().to_string();
                            let (status, body) = match (req.method().as_str(), path.as_str()) {
                                ("PUT", "/latest/api/token") => {
                                    (StatusCode::OK, "imds-tok-1".into())
                                }
                                ("GET", "/latest/meta-data/iam/security-credentials/") => {
                                    (StatusCode::OK, "video-role\n".into())
                                }
                                (
                                    "GET",
                                    "/latest/meta-data/iam/security-credentials/video-role",
                                ) => {
                                    let exp =
                                        (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
                                    (
                                        StatusCode::OK,
                                        serde_json::json!({
                                            "Code": "Success",
                                            "AccessKeyId": "ASIAIMDS123",
                                            "SecretAccessKey": "imds-secret-key",
                                            "Token": "imds-session-tok",
                                            "Expiration": exp,
                                        })
                                        .to_string(),
                                    )
                                }
                                _ => (StatusCode::NOT_FOUND, "not found".into()),
                            };
                            Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(status)
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let mut chain = AwsCredentialChain::new().with_imds_base_url(format!("http://{addr}"));
        chain.ignore_static_env = true;
        chain.imds_disabled = false;
        let creds1 = chain.resolve().await.unwrap();
        assert_eq!(creds1.access_key_id, "ASIAIMDS123");
        assert_eq!(creds1.session_token.as_deref(), Some("imds-session-tok"));
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // Second resolve hits cache without extra HTTP calls.
        let creds2 = chain.resolve().await.unwrap();
        assert_eq!(creds2.access_key_id, "ASIAIMDS123");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn aws_creds_singleflight_imds_token_cache_retry_and_stale_while_revalidate() {
        use std::sync::atomic::AtomicBool;
        use tokio::sync::Mutex as TokioMutex;

        let token_calls = Arc::new(AtomicUsize::new(0));
        let cred_calls = Arc::new(AtomicUsize::new(0));
        let fail_creds = Arc::new(AtomicBool::new(false));
        let transient_once = Arc::new(AtomicBool::new(true));
        let next_expiry = Arc::new(TokioMutex::new(Utc::now() + chrono::Duration::seconds(120)));

        let token_srv = Arc::clone(&token_calls);
        let cred_srv = Arc::clone(&cred_calls);
        let fail_srv = Arc::clone(&fail_creds);
        let transient_srv = Arc::clone(&transient_once);
        let exp_srv = Arc::clone(&next_expiry);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let token_calls = Arc::clone(&token_srv);
                let cred_calls = Arc::clone(&cred_srv);
                let fail_creds = Arc::clone(&fail_srv);
                let transient_once = Arc::clone(&transient_srv);
                let next_expiry = Arc::clone(&exp_srv);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                        let token_calls = Arc::clone(&token_calls);
                        let cred_calls = Arc::clone(&cred_calls);
                        let fail_creds = Arc::clone(&fail_creds);
                        let transient_once = Arc::clone(&transient_once);
                        let next_expiry = Arc::clone(&next_expiry);
                        async move {
                            let path = req.uri().path().to_string();
                            let (status, body) = match (req.method().as_str(), path.as_str()) {
                                ("PUT", "/latest/api/token") => {
                                    token_calls.fetch_add(1, Ordering::SeqCst);
                                    (StatusCode::OK, "cached-imds-tok".into())
                                }
                                ("GET", "/latest/meta-data/iam/security-credentials/") => {
                                    (StatusCode::OK, "video-role\n".into())
                                }
                                (
                                    "GET",
                                    "/latest/meta-data/iam/security-credentials/video-role",
                                ) => {
                                    let n = cred_calls.fetch_add(1, Ordering::SeqCst);
                                    tokio::time::sleep(Duration::from_millis(40)).await;
                                    if fail_creds.load(Ordering::SeqCst) {
                                        (StatusCode::INTERNAL_SERVER_ERROR, "upstream down".into())
                                    } else if transient_once.swap(false, Ordering::SeqCst) {
                                        (StatusCode::SERVICE_UNAVAILABLE, "retry me".into())
                                    } else {
                                        let exp = (*next_expiry.lock().await).to_rfc3339();
                                        (
                                            StatusCode::OK,
                                            serde_json::json!({
                                                "Code": "Success",
                                                "AccessKeyId": format!("ASIASF{n}"),
                                                "SecretAccessKey": "sf-secret",
                                                "Token": "sf-session",
                                                "Expiration": exp,
                                            })
                                            .to_string(),
                                        )
                                    }
                                }
                                _ => (StatusCode::NOT_FOUND, "not found".into()),
                            };
                            Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(status)
                                    .body(Full::new(Bytes::from(body)))
                                    .unwrap(),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let mut chain = AwsCredentialChain::new().with_imds_base_url(format!("http://{addr}"));
        chain.ignore_static_env = true;
        chain.imds_disabled = false;

        // 1. Concurrent cold calls must coalesce via singleflight & retry once on 503.
        let futures = (0..6).map(|_| chain.resolve());
        let results = futures_util::future::join_all(futures).await;
        for res in results {
            let c = res.expect("singleflight + retry should succeed");
            assert!(c.access_key_id.starts_with("ASIASF"));
        }
        assert_eq!(token_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            cred_calls.load(Ordering::SeqCst),
            2,
            "expected 1 transient 503 + 1 retry"
        );

        // 2. Simulate time advancing into the 60s refresh window (expires_at = +20s, not expired).
        // Failing upstream refresh must serve stale-while-revalidate cached creds and NOT hold cache.write() across await.
        if let Some(ref mut cached) = *chain.cache.write().await {
            cached.creds.expires_at = Some(Utc::now() + chrono::Duration::seconds(20));
        }
        fail_creds.store(true, Ordering::SeqCst);
        let reader_chain = chain.clone();
        let slow_refresh = tokio::spawn(async move { reader_chain.resolve().await });
        tokio::time::sleep(Duration::from_millis(10)).await;
        // Cache lock must remain readable while refresh is in-flight over HTTP!
        assert!(
            chain.cache.try_read().is_ok(),
            "cache RwLock write guard must not be held across network await"
        );
        let stale_ok = slow_refresh
            .await
            .unwrap()
            .expect("stale-while-revalidate must return unexpired creds");
        assert!(stale_ok.access_key_id.starts_with("ASIASF"));

        // 3. Recovery refresh reuses cached IMDSv2 token without another PUT /latest/api/token.
        tokio::time::sleep(CREDENTIAL_FAILURE_COOLDOWN + Duration::from_millis(20)).await;
        fail_creds.store(false, Ordering::SeqCst);
        *next_expiry.lock().await = Utc::now() + chrono::Duration::hours(1);
        let refreshed = chain.resolve().await.unwrap();
        assert!(refreshed.access_key_id.starts_with("ASIASF"));
        assert_eq!(
            token_calls.load(Ordering::SeqCst),
            1,
            "IMDSv2 token must be cached across refreshes"
        );
    }
}
