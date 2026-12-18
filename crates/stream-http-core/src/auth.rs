//! Config-driven authentication policies (API keys, HS256 JWT) and HMAC playback token signing.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use async_trait::async_trait;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use rand::RngCore;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect;
use rsa::pkcs1v15::{Signature as RsaSignature, VerifyingKey as RsaVerifyingKey};
use rsa::sha2::Sha256 as RsaSha256;
use rsa::signature::Verifier as _;
use rsa::{BigUint, RsaPublicKey};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use stream_core::{
    resolve_validated_socket_addrs, validate_https_or_loopback_url, AllowAllAuthPolicy,
    ApiKeyEntry, ApiKeyRecord, AuthConfig, AuthContext, AuthMode, AuthPolicy, AuthPolicySecrets,
    AuthPolicyState, CoreError, CoreResult, MetadataStore, SecretCipher, TenantScope,
    MIN_HMAC_SECRET_BYTES,
};
use subtle::ConstantTimeEq;
use tokio::sync::{Mutex, RwLock};

type HmacSha256 = Hmac<Sha256>;

/// Constant-time byte-slice equality check using [`subtle::ConstantTimeEq`].
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    bool::from(a.ct_eq(b))
}

#[derive(Debug, Clone)]
struct HashedApiKey {
    digest: [u8; 32],
    tenant_id: Option<String>,
    roles: Vec<String>,
}

/// [`AuthPolicy`] validating static API keys via SHA-256 digests and constant-time comparison.
#[derive(Debug, Clone)]
pub struct ApiKeyAuthPolicy {
    entries: Vec<HashedApiKey>,
}

impl ApiKeyAuthPolicy {
    /// Constructs an [`ApiKeyAuthPolicy`] from configured [`ApiKeyEntry`] entries.
    pub fn from_config(api_keys: &[ApiKeyEntry]) -> CoreResult<Self> {
        if api_keys.is_empty() {
            return Err(CoreError::Validation(
                "api_keys must not be empty for ApiKeyAuthPolicy".to_string(),
            ));
        }
        let mut entries = Vec::with_capacity(api_keys.len());
        for entry in api_keys {
            let trimmed = entry.key.trim();
            if trimmed.is_empty() {
                return Err(CoreError::Validation(
                    "API key entry must not be empty".to_string(),
                ));
            }
            let digest: [u8; 32] = Sha256::digest(trimmed.as_bytes()).into();
            entries.push(HashedApiKey {
                digest,
                tenant_id: entry
                    .tenant_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned),
                roles: entry.roles.clone(),
            });
        }
        Ok(Self { entries })
    }
}

#[async_trait]
impl AuthPolicy for ApiKeyAuthPolicy {
    async fn authorize(&self, ctx: AuthContext) -> CoreResult<TenantScope> {
        let candidate = ctx
            .api_key
            .as_deref()
            .or(ctx.bearer_token.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| CoreError::Unauthorized("missing API key".to_string()))?;

        let candidate_digest: [u8; 32] = Sha256::digest(candidate.as_bytes()).into();

        let mut matched: Option<&HashedApiKey> = None;
        for entry in &self.entries {
            if bool::from(candidate_digest.ct_eq(&entry.digest)) {
                matched = Some(entry);
            }
        }

        let Some(entry) = matched else {
            return Err(CoreError::Unauthorized("invalid API key".to_string()));
        };

        Ok(TenantScope {
            tenant_id: entry.tenant_id.clone(),
            subject: Some(format!("api-key:{}", hex::encode(&entry.digest[..4]))),
            roles: entry.roles.clone(),
        })
    }
}

#[derive(Debug, Deserialize)]
struct JwtHeader {
    alg: String,
    #[serde(default)]
    kid: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum JwtAudience {
    One(String),
    Many(Vec<String>),
}

impl JwtAudience {
    fn contains(&self, expected: &str) -> bool {
        match self {
            Self::One(s) => s.trim() == expected,
            Self::Many(list) => list.iter().any(|s| s.trim() == expected),
        }
    }
}

#[derive(Debug, Deserialize)]
struct JwtClaims {
    sub: Option<String>,
    tenant_id: Option<String>,
    roles: Option<Vec<String>>,
    role: Option<String>,
    iss: Option<String>,
    aud: Option<JwtAudience>,
    exp: Option<i64>,
    nbf: Option<i64>,
    #[serde(flatten)]
    extra: HashMap<String, serde_json::Value>,
}

/// [`AuthPolicy`] validating HS256-signed JWT bearer tokens.
#[derive(Clone)]
pub struct JwtAuthPolicy {
    secret: Vec<u8>,
    expected_issuer: Option<String>,
    expected_audience: Option<String>,
}

impl std::fmt::Debug for JwtAuthPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JwtAuthPolicy")
            .field("secret", &"[redacted]")
            .field("expected_issuer", &self.expected_issuer)
            .field("expected_audience", &self.expected_audience)
            .finish()
    }
}

impl JwtAuthPolicy {
    /// Creates a new [`JwtAuthPolicy`] using the given HS256 shared secret.
    pub fn new(secret: impl AsRef<str>) -> CoreResult<Self> {
        Self::with_claims(secret, None, None)
    }

    /// Creates a new [`JwtAuthPolicy`] with optional expected `iss` and `aud` validation.
    pub fn with_claims(
        secret: impl AsRef<str>,
        expected_issuer: Option<String>,
        expected_audience: Option<String>,
    ) -> CoreResult<Self> {
        let secret = secret.as_ref();
        let trimmed = secret.trim();
        if trimmed.is_empty() {
            return Err(CoreError::Validation(
                "jwt_hs256_secret must not be empty".to_string(),
            ));
        }
        if trimmed.len() < MIN_HMAC_SECRET_BYTES {
            return Err(CoreError::Validation(format!(
                "jwt_hs256_secret must be at least {MIN_HMAC_SECRET_BYTES} bytes"
            )));
        }
        Ok(Self {
            secret: trimmed.as_bytes().to_vec(),
            expected_issuer: expected_issuer
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned),
            expected_audience: expected_audience
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned),
        })
    }
}

#[async_trait]
impl AuthPolicy for JwtAuthPolicy {
    async fn authorize(&self, ctx: AuthContext) -> CoreResult<TenantScope> {
        let token = ctx
            .bearer_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| CoreError::Unauthorized("missing bearer token".to_string()))?;

        let mut parts = token.split('.');
        let (Some(header_b64), Some(payload_b64), Some(sig_b64), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(CoreError::Unauthorized("malformed JWT".to_string()));
        };

        let header_bytes = decode_b64_url(header_b64)
            .map_err(|_| CoreError::Unauthorized("invalid JWT header encoding".to_string()))?;
        let header: JwtHeader = serde_json::from_slice(&header_bytes)
            .map_err(|_| CoreError::Unauthorized("invalid JWT header JSON".to_string()))?;
        if header.alg != "HS256" {
            return Err(CoreError::Unauthorized(
                "unsupported JWT algorithm".to_string(),
            ));
        }

        let sig_bytes = decode_b64_url(sig_b64)
            .map_err(|_| CoreError::Unauthorized("invalid JWT signature encoding".to_string()))?;

        let signing_input = format!("{header_b64}.{payload_b64}");
        let mut mac =
            HmacSha256::new_from_slice(&self.secret).expect("HMAC accepts keys of any length");
        mac.update(signing_input.as_bytes());
        mac.verify_slice(&sig_bytes)
            .map_err(|_| CoreError::Unauthorized("invalid JWT signature".to_string()))?;

        let payload_bytes = decode_b64_url(payload_b64)
            .map_err(|_| CoreError::Unauthorized("invalid JWT payload encoding".to_string()))?;
        let claims: JwtClaims = serde_json::from_slice(&payload_bytes)
            .map_err(|_| CoreError::Unauthorized("invalid JWT claims JSON".to_string()))?;

        let now = Utc::now().timestamp();
        let exp = claims
            .exp
            .ok_or_else(|| CoreError::Unauthorized("JWT missing exp claim".to_string()))?;
        if now >= exp {
            return Err(CoreError::Unauthorized("JWT expired".to_string()));
        }
        if let Some(nbf) = claims.nbf {
            if now < nbf {
                return Err(CoreError::Unauthorized("JWT not yet valid".to_string()));
            }
        }
        if let Some(expected_iss) = &self.expected_issuer {
            if claims.iss.as_deref().map(str::trim) != Some(expected_iss.as_str()) {
                return Err(CoreError::Unauthorized("invalid JWT issuer".to_string()));
            }
        }
        if let Some(expected_aud) = &self.expected_audience {
            let aud_ok = claims
                .aud
                .as_ref()
                .is_some_and(|aud| aud.contains(expected_aud));
            if !aud_ok {
                return Err(CoreError::Unauthorized("invalid JWT audience".to_string()));
            }
        }

        let roles = claims
            .roles
            .unwrap_or_else(|| claims.role.clone().into_iter().collect());
        let tenant_id = claims
            .tenant_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let subject = claims
            .sub
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        Ok(TenantScope {
            tenant_id,
            subject,
            roles,
        })
    }
}

/// Builds the configured [`AuthPolicy`] from [`AuthConfig`].
pub fn build_auth_policy(cfg: &AuthConfig) -> CoreResult<Arc<dyn AuthPolicy>> {
    match cfg.mode {
        AuthMode::Disabled => Ok(Arc::new(AllowAllAuthPolicy)),
        AuthMode::ApiKey => Ok(Arc::new(ApiKeyAuthPolicy::from_config(&cfg.api_keys)?)),
        AuthMode::Jwt => {
            let secret = cfg.jwt_hs256_secret.as_deref().unwrap_or_default();
            Ok(Arc::new(JwtAuthPolicy::with_claims(
                secret,
                cfg.jwt_issuer.clone(),
                cfg.jwt_audience.clone(),
            )?))
        }
        AuthMode::Oidc => {
            let jwks_uri = cfg.oidc_jwks_uri.as_deref().unwrap_or_default();
            let allow_private = reqwest::Url::parse(jwks_uri.trim())
                .ok()
                .and_then(|u| u.host_str().map(stream_core::is_loopback_host))
                .unwrap_or(false);
            Ok(Arc::new(OidcJwksAuthPolicy::new(
                jwks_uri,
                cfg.jwt_issuer.clone(),
                cfg.jwt_audience.clone(),
                cfg.oidc_tenant_claim
                    .clone()
                    .unwrap_or_else(|| "tenant_id".to_string()),
                allow_private,
            )?))
        }
    }
}

const JWKS_CACHE_TTL_SECS: u64 = 300;
const JWKS_MISS_REFRESH_COOLDOWN_SECS: u64 = 10;
const MAX_CONSECUTIVE_MISS_REFRESHES: u32 = 2;
const JWKS_DEFAULT_KEY_ID: &str = "_default_";

/// DNS resolver enforcing SSRF IP rules at JWKS connect time (blocking IMDS unconditionally).
#[derive(Debug)]
struct OidcSsrfSafeDnsResolver {
    allow_private_urls: bool,
}

impl Resolve for OidcSsrfSafeDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_string();
        let allow_private = self.allow_private_urls;
        Box::pin(async move {
            let addrs = resolve_validated_socket_addrs(&host, allow_private)
                .await
                .map_err(|err| -> Box<dyn std::error::Error + Send + Sync> { Box::new(err) })?;
            let iter: Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

#[derive(Debug, Deserialize)]
struct JwkSetDoc {
    keys: Vec<JwkEntry>,
}

#[derive(Debug, Deserialize)]
struct JwkEntry {
    kty: String,
    #[serde(default, rename = "use")]
    key_use: Option<String>,
    #[serde(default)]
    kid: Option<String>,
    #[serde(default)]
    alg: Option<String>,
    #[serde(default)]
    n: Option<String>,
    #[serde(default)]
    e: Option<String>,
}

#[derive(Debug, Clone, Default)]
struct JwksCache {
    keys: HashMap<String, RsaPublicKey>,
    fetched_at: Option<Instant>,
    last_miss_fetch_at: Option<Instant>,
    consecutive_misses_without_hit: u32,
}

/// OIDC JWKS [`AuthPolicy`] validating RS256 JWT signatures with lock-free atomic snapshot reads and key-rotation refresh.
pub struct OidcJwksAuthPolicy {
    jwks_uri: String,
    expected_issuer: Option<String>,
    expected_audience: Option<String>,
    tenant_claim: String,
    http: reqwest::Client,
    cache: ArcSwap<JwksCache>,
    refresh_lock: Mutex<()>,
}

impl std::fmt::Debug for OidcJwksAuthPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcJwksAuthPolicy")
            .field("jwks_uri", &self.jwks_uri)
            .field("expected_issuer", &self.expected_issuer)
            .field("expected_audience", &self.expected_audience)
            .field("tenant_claim", &self.tenant_claim)
            .finish()
    }
}

impl OidcJwksAuthPolicy {
    pub fn new(
        jwks_uri: impl Into<String>,
        expected_issuer: Option<String>,
        expected_audience: Option<String>,
        tenant_claim: impl Into<String>,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let jwks_uri = jwks_uri.into().trim().to_string();
        if jwks_uri.is_empty() {
            return Err(CoreError::Validation(
                "oidc_jwks_uri must not be empty when auth.mode is 'oidc'".into(),
            ));
        }
        validate_https_or_loopback_url("auth.oidc_jwks_uri", &jwks_uri, allow_private_endpoints)?;
        let claim = tenant_claim.into().trim().to_string();
        Ok(Self {
            jwks_uri,
            expected_issuer: expected_issuer
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned),
            expected_audience: expected_audience
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned),
            tenant_claim: if claim.is_empty() {
                "tenant_id".to_string()
            } else {
                claim
            },
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .redirect(redirect::Policy::none())
                .no_proxy()
                .dns_resolver(Arc::new(OidcSsrfSafeDnsResolver {
                    allow_private_urls: allow_private_endpoints,
                }))
                .build()
                .map_err(|err| {
                    CoreError::External(format!("failed building OIDC client: {err}"))
                })?,
            cache: ArcSwap::from_pointee(JwksCache::default()),
            refresh_lock: Mutex::new(()),
        })
    }

    async fn resolve_public_key(&self, kid: Option<&str>) -> CoreResult<RsaPublicKey> {
        let target_kid = kid.unwrap_or(JWKS_DEFAULT_KEY_ID);
        {
            let snap = self.cache.load_full();
            let fresh = snap
                .fetched_at
                .is_some_and(|t| t.elapsed() < Duration::from_secs(JWKS_CACHE_TTL_SECS));
            if fresh {
                if let Some(key) = snap.keys.get(target_kid) {
                    return Ok(key.clone());
                }
                if kid.is_none() && snap.keys.len() == 1 {
                    if let Some(only) = snap.keys.values().next() {
                        return Ok(only.clone());
                    }
                }
            }
            if snap.consecutive_misses_without_hit >= MAX_CONSECUTIVE_MISS_REFRESHES
                && snap.last_miss_fetch_at.is_some_and(|t| {
                    t.elapsed() < Duration::from_secs(JWKS_MISS_REFRESH_COOLDOWN_SECS)
                })
            {
                return Err(CoreError::Unauthorized(
                    "unknown OIDC key id (JWKS refresh throttled)".to_string(),
                ));
            }
        }

        let _refresh_guard = self.refresh_lock.lock().await;
        {
            let snap = self.cache.load_full();
            if snap
                .fetched_at
                .is_some_and(|t| t.elapsed() < Duration::from_secs(JWKS_CACHE_TTL_SECS))
            {
                if let Some(key) = snap.keys.get(target_kid) {
                    return Ok(key.clone());
                }
                if kid.is_none() && snap.keys.len() == 1 {
                    if let Some(only) = snap.keys.values().next() {
                        return Ok(only.clone());
                    }
                }
            }
            if snap.consecutive_misses_without_hit >= MAX_CONSECUTIVE_MISS_REFRESHES
                && snap.last_miss_fetch_at.is_some_and(|t| {
                    t.elapsed() < Duration::from_secs(JWKS_MISS_REFRESH_COOLDOWN_SECS)
                })
            {
                return Err(CoreError::Unauthorized(
                    "unknown OIDC key id (JWKS refresh throttled)".to_string(),
                ));
            }
        }

        let record_miss = || {
            self.cache.rcu(|prev| {
                let mut next = (**prev).clone();
                next.last_miss_fetch_at = Some(Instant::now());
                next.consecutive_misses_without_hit =
                    next.consecutive_misses_without_hit.saturating_add(1);
                next
            });
        };

        let resp = match self.http.get(&self.jwks_uri).send().await {
            Ok(resp) => resp,
            Err(_) => {
                record_miss();
                return Err(CoreError::Unauthorized("failed fetching JWKS".to_string()));
            }
        };
        if !resp.status().is_success() {
            record_miss();
            return Err(CoreError::Unauthorized(
                "JWKS endpoint returned error".to_string(),
            ));
        }
        const MAX_JWKS_BODY_BYTES: usize = 262_144;
        if let Some(len) = resp.content_length() {
            if len > MAX_JWKS_BODY_BYTES as u64 {
                record_miss();
                return Err(CoreError::Unauthorized(
                    "JWKS document exceeds maximum size".to_string(),
                ));
            }
        }
        let mut resp = resp;
        let mut raw_body = Vec::with_capacity(16 * 1024);
        loop {
            match resp.chunk().await {
                Ok(Some(chunk)) => {
                    if raw_body.len().saturating_add(chunk.len()) > MAX_JWKS_BODY_BYTES {
                        record_miss();
                        return Err(CoreError::Unauthorized(
                            "JWKS document exceeds maximum size".to_string(),
                        ));
                    }
                    raw_body.extend_from_slice(&chunk);
                }
                Ok(None) => break,
                Err(_) => {
                    record_miss();
                    return Err(CoreError::Unauthorized(
                        "failed reading JWKS body".to_string(),
                    ));
                }
            }
        }
        let doc: JwkSetDoc = match serde_json::from_slice(&raw_body) {
            Ok(doc) => doc,
            Err(_) => {
                record_miss();
                return Err(CoreError::Unauthorized("invalid JWKS JSON".to_string()));
            }
        };

        let mut parsed_keys = HashMap::new();
        for entry in doc.keys {
            if !entry.kty.eq_ignore_ascii_case("RSA") {
                continue;
            }
            if let Some(ref key_use) = entry.key_use {
                if !key_use.eq_ignore_ascii_case("sig") {
                    continue;
                }
            }
            if let Some(ref alg) = entry.alg {
                if !alg.eq_ignore_ascii_case("RS256") {
                    continue;
                }
            }
            let (Some(n_b64), Some(e_b64)) = (entry.n.as_deref(), entry.e.as_deref()) else {
                continue;
            };
            let Ok(n_bytes) = decode_b64_url(n_b64) else {
                continue;
            };
            let Ok(e_bytes) = decode_b64_url(e_b64) else {
                continue;
            };
            let n = BigUint::from_bytes_be(&n_bytes);
            if n.bits() < 2048 {
                continue;
            }
            let e = BigUint::from_bytes_be(&e_bytes);
            if let Ok(rsa_pub) = RsaPublicKey::new(n, e) {
                let id = entry
                    .kid
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(JWKS_DEFAULT_KEY_ID)
                    .to_string();
                parsed_keys.insert(id, rsa_pub);
            }
        }

        let mut next = (*self.cache.load_full()).clone();
        next.keys = parsed_keys;
        next.fetched_at = Some(Instant::now());
        if let Some(key) = next.keys.get(target_kid).cloned() {
            next.consecutive_misses_without_hit = 0;
            self.cache.store(Arc::new(next));
            return Ok(key);
        }
        if kid.is_none() && next.keys.len() == 1 {
            if let Some(only) = next.keys.values().next().cloned() {
                next.consecutive_misses_without_hit = 0;
                self.cache.store(Arc::new(next));
                return Ok(only);
            }
        }
        next.last_miss_fetch_at = Some(Instant::now());
        next.consecutive_misses_without_hit = next.consecutive_misses_without_hit.saturating_add(1);
        self.cache.store(Arc::new(next));

        Err(CoreError::Unauthorized(
            "unknown OIDC key id in JWKS".to_string(),
        ))
    }
}

#[async_trait]
impl AuthPolicy for OidcJwksAuthPolicy {
    async fn authorize(&self, ctx: AuthContext) -> CoreResult<TenantScope> {
        let token = ctx
            .bearer_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| CoreError::Unauthorized("missing bearer token".to_string()))?;

        let mut parts = token.split('.');
        let (Some(header_b64), Some(payload_b64), Some(sig_b64), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(CoreError::Unauthorized("malformed JWT".to_string()));
        };

        let header_bytes = decode_b64_url(header_b64)
            .map_err(|_| CoreError::Unauthorized("invalid JWT header encoding".to_string()))?;
        let header: JwtHeader = serde_json::from_slice(&header_bytes)
            .map_err(|_| CoreError::Unauthorized("invalid JWT header JSON".to_string()))?;
        if header.alg != "RS256" {
            return Err(CoreError::Unauthorized(
                "unsupported OIDC JWT algorithm (expected RS256)".to_string(),
            ));
        }

        let pub_key = self.resolve_public_key(header.kid.as_deref()).await?;
        let sig_bytes = decode_b64_url(sig_b64)
            .map_err(|_| CoreError::Unauthorized("invalid JWT signature encoding".to_string()))?;
        let sig = RsaSignature::try_from(sig_bytes.as_slice())
            .map_err(|_| CoreError::Unauthorized("malformed RSA signature bytes".to_string()))?;
        let verifying_key = RsaVerifyingKey::<RsaSha256>::new(pub_key);
        let signing_input = format!("{header_b64}.{payload_b64}");
        verifying_key
            .verify(signing_input.as_bytes(), &sig)
            .map_err(|_| CoreError::Unauthorized("invalid OIDC JWT signature".to_string()))?;
        if self.cache.load().consecutive_misses_without_hit > 0 {
            self.cache.rcu(|prev| {
                let mut next = (**prev).clone();
                next.consecutive_misses_without_hit = 0;
                next
            });
        }

        let payload_bytes = decode_b64_url(payload_b64)
            .map_err(|_| CoreError::Unauthorized("invalid JWT payload encoding".to_string()))?;
        let claims: JwtClaims = serde_json::from_slice(&payload_bytes)
            .map_err(|_| CoreError::Unauthorized("invalid JWT claims JSON".to_string()))?;

        let now = Utc::now().timestamp();
        let exp = claims
            .exp
            .ok_or_else(|| CoreError::Unauthorized("JWT missing exp claim".to_string()))?;
        if now >= exp {
            return Err(CoreError::Unauthorized("JWT expired".to_string()));
        }
        if let Some(nbf) = claims.nbf {
            if now < nbf {
                return Err(CoreError::Unauthorized("JWT not yet valid".to_string()));
            }
        }
        if let Some(expected_iss) = &self.expected_issuer {
            if claims.iss.as_deref().map(str::trim) != Some(expected_iss.as_str()) {
                return Err(CoreError::Unauthorized("invalid JWT issuer".to_string()));
            }
        }
        if let Some(expected_aud) = &self.expected_audience {
            let aud_ok = claims
                .aud
                .as_ref()
                .is_some_and(|aud| aud.contains(expected_aud));
            if !aud_ok {
                return Err(CoreError::Unauthorized("invalid JWT audience".to_string()));
            }
        }

        let roles = claims
            .roles
            .unwrap_or_else(|| claims.role.clone().into_iter().collect());
        let claim_name = self.tenant_claim.trim();
        let named_claim = match claim_name {
            "tenant_id" => claims.tenant_id.as_deref(),
            "sub" => claims.sub.as_deref(),
            "iss" => claims.iss.as_deref(),
            "role" => claims.role.as_deref(),
            _ => None,
        };
        let extra_claim = claims.extra.get(claim_name).and_then(|v| v.as_str());
        let resolved_claim = named_claim
            .or(extra_claim)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        if !claim_name.is_empty()
            && !claim_name.eq_ignore_ascii_case("tenant_id")
            && resolved_claim.is_none()
        {
            return Err(CoreError::Unauthorized(format!(
                "JWT missing required tenant claim '{claim_name}'"
            )));
        }
        let tenant_id = resolved_claim;
        let subject = claims
            .sub
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        Ok(TenantScope {
            tenant_id,
            subject,
            roles,
        })
    }
}

/// Signer/verifier for short-lived HMAC-SHA256 playback query tokens (`?token={exp}.{hex_hmac}`).
#[derive(Clone)]
pub struct PlaybackTokenSigner {
    secret: String,
    default_ttl_secs: u64,
}

impl std::fmt::Debug for PlaybackTokenSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlaybackTokenSigner")
            .field("secret", &"[redacted]")
            .field("default_ttl_secs", &self.default_ttl_secs)
            .finish()
    }
}

impl PlaybackTokenSigner {
    /// Creates a new [`PlaybackTokenSigner`] with a signing secret and default TTL in seconds.
    pub fn new(secret: impl Into<String>, default_ttl_secs: u64) -> CoreResult<Self> {
        let secret = secret.into();
        let trimmed = secret.trim();
        if trimmed.is_empty() {
            return Err(CoreError::Validation(
                "playback_signing_secret must not be empty".to_string(),
            ));
        }
        if trimmed.len() < MIN_HMAC_SECRET_BYTES {
            return Err(CoreError::Validation(format!(
                "playback_signing_secret must be at least {MIN_HMAC_SECRET_BYTES} bytes"
            )));
        }
        if default_ttl_secs == 0 {
            return Err(CoreError::Validation(
                "playback_token_ttl_secs must be greater than 0".to_string(),
            ));
        }
        Ok(Self {
            secret,
            default_ttl_secs,
        })
    }

    /// Returns the configured default TTL in seconds for issued playback tokens.
    pub fn ttl_secs(&self) -> u64 {
        self.default_ttl_secs
    }

    /// Issues a signed playback token scoped to `video_id`.
    pub fn sign(&self, video_id: &str, ttl_secs: Option<u64>) -> CoreResult<String> {
        let ttl = ttl_secs.unwrap_or(self.default_ttl_secs).max(1);
        let exp_unix = Utc::now()
            .timestamp()
            .saturating_add(i64::try_from(ttl).unwrap_or(i64::MAX));
        Ok(sign_playback_token_at(&self.secret, video_id, exp_unix))
    }

    /// Verifies `token` for `video_id` against the configured secret and current time.
    pub fn verify(&self, video_id: &str, token: &str) -> CoreResult<()> {
        verify_playback_token(&self.secret, video_id, token)
    }
}

/// Signs a playback token `{exp_unix}.{hex_hmac_sha256}` over `"{video_id}:{exp_unix}"`.
pub fn sign_playback_token_at(secret: &str, video_id: &str, exp_unix: i64) -> String {
    let payload = format!("{video_id}:{exp_unix}");
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(payload.as_bytes());
    let digest = mac.finalize().into_bytes();
    format!("{exp_unix}.{}", hex::encode(digest))
}

/// Verifies a signed playback token `{exp_unix}.{hex_hmac_sha256}` bound to `video_id`.
pub fn verify_playback_token(secret: &str, video_id: &str, token: &str) -> CoreResult<()> {
    verify_playback_token_with_exp(secret, video_id, token).map(|_| ())
}

/// Verifies a signed playback token and returns its expiration Unix timestamp on success.
pub fn verify_playback_token_with_exp(
    secret: &str,
    video_id: &str,
    token: &str,
) -> CoreResult<i64> {
    let trimmed = token.trim();
    let Some((exp_str, sig_hex)) = trimmed.split_once('.') else {
        return Err(CoreError::Unauthorized(
            "malformed playback token".to_string(),
        ));
    };
    if sig_hex.contains('.') || exp_str.is_empty() || sig_hex.is_empty() {
        return Err(CoreError::Unauthorized(
            "malformed playback token".to_string(),
        ));
    }

    let exp_unix = exp_str
        .parse::<i64>()
        .map_err(|_| CoreError::Unauthorized("invalid playback token expiry".to_string()))?;
    let sig_bytes = hex::decode(sig_hex)
        .map_err(|_| CoreError::Unauthorized("invalid playback token signature".to_string()))?;

    let payload = format!("{video_id}:{exp_unix}");
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(payload.as_bytes());
    mac.verify_slice(&sig_bytes)
        .map_err(|_| CoreError::Unauthorized("invalid playback token signature".to_string()))?;

    if Utc::now().timestamp() >= exp_unix {
        return Err(CoreError::Unauthorized(
            "playback token expired".to_string(),
        ));
    }

    Ok(exp_unix)
}

fn decode_b64_url(raw: &str) -> Result<Vec<u8>, base64::DecodeError> {
    URL_SAFE_NO_PAD.decode(raw)
}

/// Allowed RBAC roles assignable to dynamic API keys and UI permissions.
pub const ALLOWED_RBAC_ROLES: &[&str] = &["admin", "operator", "uploader", "writer", "viewer"];

/// Generates a CSPRNG API key secret (`sk_live_<43-char-base64url>`), its display prefix,
/// and its lowercase hex SHA-256 digest (for persistence).
pub fn generate_api_key_material() -> (String, String, String) {
    let mut raw_bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut raw_bytes);
    let secret = format!("sk_live_{}", URL_SAFE_NO_PAD.encode(raw_bytes));
    let prefix = secret.chars().take(16).collect::<String>();
    let hash_hex = hex::encode(Sha256::digest(secret.as_bytes()));
    (secret, prefix, hash_hex)
}

/// Normalizes and validates requested RBAC role names.
pub fn normalize_and_validate_roles(roles: &[String]) -> CoreResult<Vec<String>> {
    if roles.is_empty() {
        return Err(CoreError::Validation(
            "at least one RBAC role is required (admin, operator, uploader, viewer)".into(),
        ));
    }
    let mut normalized = Vec::with_capacity(roles.len());
    for raw in roles {
        let role = raw.trim().to_ascii_lowercase();
        if !ALLOWED_RBAC_ROLES.contains(&role.as_str()) {
            return Err(CoreError::Validation(format!(
                "unsupported role '{raw}'; allowed roles: admin, operator, uploader, viewer"
            )));
        }
        if !normalized.contains(&role) {
            normalized.push(role);
        }
    }
    Ok(normalized)
}

#[derive(Debug, Clone)]
struct DynamicHashedKey {
    id: Option<String>,
    digest: [u8; 32],
    tenant_id: Option<String>,
    roles: Vec<String>,
    expires_at: Option<DateTime<Utc>>,
}

const API_KEY_TOUCH_DEBOUNCE: Duration = Duration::from_secs(60);

/// [`AuthPolicy`] checking both static TOML keys and database-managed dynamic API keys.
pub struct CombinedApiKeyAuthPolicy {
    entries: Vec<DynamicHashedKey>,
    metadata: Arc<dyn MetadataStore>,
    last_touched: StdMutex<HashMap<String, Instant>>,
}

impl std::fmt::Debug for CombinedApiKeyAuthPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CombinedApiKeyAuthPolicy")
            .field("entry_count", &self.entries.len())
            .finish()
    }
}

impl CombinedApiKeyAuthPolicy {
    fn build(
        static_keys: &[ApiKeyEntry],
        db_keys: &[ApiKeyRecord],
        metadata: Arc<dyn MetadataStore>,
    ) -> CoreResult<Self> {
        let now = Utc::now();
        let mut entries = Vec::with_capacity(static_keys.len() + db_keys.len());
        for entry in static_keys {
            let trimmed = entry.key.trim();
            if trimmed.is_empty() {
                continue;
            }
            entries.push(DynamicHashedKey {
                id: None,
                digest: Sha256::digest(trimmed.as_bytes()).into(),
                tenant_id: entry
                    .tenant_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned),
                roles: entry.roles.clone(),
                expires_at: None,
            });
        }
        for rec in db_keys {
            if !rec.is_active_at(now) {
                continue;
            }
            if let Ok(raw_digest) = hex::decode(rec.key_hash_hex.trim()) {
                if let Ok(digest) = <[u8; 32]>::try_from(raw_digest.as_slice()) {
                    entries.push(DynamicHashedKey {
                        id: Some(rec.id.clone()),
                        digest,
                        tenant_id: rec
                            .tenant_id
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(ToOwned::to_owned),
                        roles: rec.roles.clone(),
                        expires_at: rec.expires_at,
                    });
                }
            }
        }
        Ok(Self {
            entries,
            metadata,
            last_touched: StdMutex::new(HashMap::new()),
        })
    }
}

#[async_trait]
impl AuthPolicy for CombinedApiKeyAuthPolicy {
    async fn authorize(&self, ctx: AuthContext) -> CoreResult<TenantScope> {
        let candidate = ctx
            .api_key
            .as_deref()
            .or(ctx.bearer_token.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| CoreError::Unauthorized("missing API key".to_string()))?;

        let candidate_digest: [u8; 32] = Sha256::digest(candidate.as_bytes()).into();
        let mut matched: Option<&DynamicHashedKey> = None;
        for entry in &self.entries {
            if bool::from(candidate_digest.ct_eq(&entry.digest)) {
                matched = Some(entry);
            }
        }
        let Some(entry) = matched else {
            return Err(CoreError::Unauthorized("invalid API key".to_string()));
        };
        if let Some(exp) = entry.expires_at {
            if exp <= Utc::now() {
                return Err(CoreError::Unauthorized("API key expired".to_string()));
            }
        }
        if let Some(key_id) = entry.id.clone() {
            let should_touch = {
                let now = Instant::now();
                let mut guard = self.last_touched.lock().unwrap_or_else(|p| p.into_inner());
                if guard.len() > 4096 {
                    guard.retain(|_, ts| {
                        now.saturating_duration_since(*ts) < API_KEY_TOUCH_DEBOUNCE
                    });
                }
                let due = guard
                    .get(&key_id)
                    .is_none_or(|ts| now.saturating_duration_since(*ts) >= API_KEY_TOUCH_DEBOUNCE);
                if due {
                    guard.insert(key_id.clone(), now);
                }
                due
            };
            if should_touch {
                let metadata = Arc::clone(&self.metadata);
                tokio::spawn(async move {
                    let _ = metadata.touch_api_key_last_used(&key_id, Utc::now()).await;
                });
            }
        }
        Ok(TenantScope {
            tenant_id: entry.tenant_id.clone(),
            subject: entry.id.clone().map(|id| format!("key:{id}")),
            roles: entry.roles.clone(),
        })
    }
}

/// Active immutable snapshot of hot-reloaded authentication and playback security policy.
#[derive(Clone)]
pub struct DynamicAuthRuntime {
    pub version: i64,
    pub mode: AuthMode,
    pub policy: Arc<dyn AuthPolicy>,
    pub allow_public_streams: bool,
    pub playback_token_ttl_secs: u64,
    pub playback_signing_secret: Option<String>,
    pub playback_signer: Option<PlaybackTokenSigner>,
    pub issuer: Option<String>,
    pub audience: Option<String>,
    pub jwks_uri: Option<String>,
    pub tenant_claim: Option<String>,
    pub has_jwt_hs256_secret: bool,
    pub has_playback_signing_secret: bool,
    pub active_db_key_count: usize,
    pub static_key_count: usize,
    pub updated_at: DateTime<Utc>,
}

/// Hot-reloadable [`AuthPolicy`] backed by `MetadataStore` (`auth_policy_state` + `api_keys`)
/// and startup [`AuthConfig`] fallback, synchronized across replicas via [`stream_core::ClusterControlBus`].
pub struct HotReloadableAuthPolicy {
    base_config: AuthConfig,
    allow_private_oidc: bool,
    require_auth: bool,
    metadata: Arc<dyn MetadataStore>,
    cipher: Arc<dyn SecretCipher>,
    enforced: AtomicBool,
    allow_public_streams: AtomicBool,
    mode_code: std::sync::atomic::AtomicU8,
    runtime: RwLock<Arc<DynamicAuthRuntime>>,
    revoked_key_ids: Arc<StdRwLock<HashSet<String>>>,
}

impl std::fmt::Debug for HotReloadableAuthPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HotReloadableAuthPolicy")
            .field("enforced", &self.enforced.load(Ordering::Acquire))
            .field(
                "allow_public_streams",
                &self.allow_public_streams.load(Ordering::Acquire),
            )
            .finish()
    }
}

fn encode_auth_mode(mode: AuthMode) -> u8 {
    match mode {
        AuthMode::Disabled => 0,
        AuthMode::ApiKey => 1,
        AuthMode::Jwt => 2,
        AuthMode::Oidc => 3,
    }
}

fn decode_auth_mode(code: u8) -> AuthMode {
    match code {
        1 => AuthMode::ApiKey,
        2 => AuthMode::Jwt,
        3 => AuthMode::Oidc,
        _ => AuthMode::Disabled,
    }
}

impl HotReloadableAuthPolicy {
    /// Constructs a [`HotReloadableAuthPolicy`] from startup config and syncs DB state immediately.
    pub async fn new(
        base_config: AuthConfig,
        metadata: Arc<dyn MetadataStore>,
        cipher: Arc<dyn SecretCipher>,
    ) -> CoreResult<Self> {
        Self::new_with_options(base_config, metadata, cipher, false).await
    }

    /// Constructs a [`HotReloadableAuthPolicy`] with explicit private-network OIDC allowance.
    pub async fn new_with_options(
        base_config: AuthConfig,
        metadata: Arc<dyn MetadataStore>,
        cipher: Arc<dyn SecretCipher>,
        allow_private_oidc: bool,
    ) -> CoreResult<Self> {
        Self::new_with_options_and_hardened(
            base_config,
            metadata,
            cipher,
            allow_private_oidc,
            false,
        )
        .await
    }

    /// Constructs a [`HotReloadableAuthPolicy`] with explicit private-network OIDC allowance
    /// and hardened `require_auth` enforcement (rejecting `AuthMode::Disabled` from both
    /// startup config and persisted `auth_policy_state`).
    pub async fn new_with_options_and_hardened(
        base_config: AuthConfig,
        metadata: Arc<dyn MetadataStore>,
        cipher: Arc<dyn SecretCipher>,
        allow_private_oidc: bool,
        require_auth: bool,
    ) -> CoreResult<Self> {
        let initial_policy = Self::build_runtime_from_parts(
            &base_config,
            None,
            &[],
            &metadata,
            &cipher,
            allow_private_oidc,
            require_auth,
        )
        .await?;
        let enforced = initial_policy.mode != AuthMode::Disabled;
        let allow_public = initial_policy.allow_public_streams;
        let mode_code = encode_auth_mode(initial_policy.mode);
        let holder = Self {
            base_config,
            allow_private_oidc,
            require_auth,
            metadata,
            cipher,
            enforced: AtomicBool::new(enforced),
            allow_public_streams: AtomicBool::new(allow_public),
            mode_code: std::sync::atomic::AtomicU8::new(mode_code),
            runtime: RwLock::new(Arc::new(initial_policy)),
            revoked_key_ids: Arc::new(StdRwLock::new(HashSet::new())),
        };
        holder.sync_from_store().await?;
        Ok(holder)
    }

    /// Reloads dynamic `auth_policy_state` and `api_keys` from `MetadataStore` atomically.
    pub async fn sync_from_store(&self) -> CoreResult<()> {
        let persisted = self.metadata.get_auth_policy_state().await?;
        let db_keys = self.metadata.list_api_keys().await?;
        let next = Self::build_runtime_from_parts(
            &self.base_config,
            persisted.as_ref(),
            &db_keys,
            &self.metadata,
            &self.cipher,
            self.allow_private_oidc,
            self.require_auth,
        )
        .await?;
        self.enforced
            .store(next.mode != AuthMode::Disabled, Ordering::Release);
        self.allow_public_streams
            .store(next.allow_public_streams, Ordering::Release);
        self.mode_code
            .store(encode_auth_mode(next.mode), Ordering::Release);
        *self.runtime.write().await = Arc::new(next);
        if let Ok(mut guard) = self.revoked_key_ids.write() {
            let active_ids: HashSet<&str> = db_keys
                .iter()
                .filter(|k| k.revoked_at.is_none())
                .map(|k| k.id.as_str())
                .collect();
            guard.retain(|id| active_ids.contains(id.as_str()));
        }
        Ok(())
    }

    /// Reloads dynamic auth state from `MetadataStore`, returning `true` if policy version,
    /// `allow_public_streams`, or `mode` changed since the previous snapshot.
    pub async fn sync_from_store_changed(&self) -> CoreResult<bool> {
        let prev = self.snapshot().await;
        self.sync_from_store().await?;
        let next = self.snapshot().await;
        Ok(prev.version != next.version
            || prev.allow_public_streams != next.allow_public_streams
            || prev.mode != next.mode)
    }

    /// Immediately evicts a revoked dynamic API key from live verification without waiting
    /// for periodic sync, and refreshes active keys from storage.
    pub async fn evict_api_key(&self, key_id: &str) {
        let trimmed = key_id.trim();
        if !trimmed.is_empty() {
            if let Ok(mut guard) = self.revoked_key_ids.write() {
                if guard.len() >= 4096 {
                    guard.clear();
                }
                guard.insert(trimmed.to_string());
            }
        }
        let _ = self.sync_from_store().await;
    }

    /// Returns a cloned Arc to the current live [`DynamicAuthRuntime`] snapshot.
    pub async fn snapshot(&self) -> Arc<DynamicAuthRuntime> {
        Arc::clone(&*self.runtime.read().await)
    }

    /// Lock-free O(1) read of effective `allow_public_streams`.
    pub fn allow_public_streams(&self) -> bool {
        self.allow_public_streams.load(Ordering::Acquire)
    }

    /// Lock-free O(1) read of effective [`AuthMode`].
    pub fn effective_mode(&self) -> AuthMode {
        decode_auth_mode(self.mode_code.load(Ordering::Acquire))
    }

    /// Decrypts persisted [`AuthPolicySecrets`] if present.
    pub async fn decrypt_secrets(
        cipher: &dyn SecretCipher,
        state: &AuthPolicyState,
    ) -> CoreResult<AuthPolicySecrets> {
        let Some(raw) = state.encrypted_secrets_json.as_deref() else {
            return Ok(AuthPolicySecrets::default());
        };
        let blob: stream_core::EncryptedSecret = serde_json::from_str(raw).map_err(|err| {
            CoreError::Database(format!(
                "invalid auth_policy_state encrypted_secrets: {err}"
            ))
        })?;
        let plaintext = cipher.decrypt("auth_policy_state:active", &blob).await?;
        serde_json::from_slice(&plaintext).map_err(|err| {
            CoreError::Database(format!("invalid decrypted auth policy secrets JSON: {err}"))
        })
    }

    /// Encrypts [`AuthPolicySecrets`] using `SecretCipher`.
    pub async fn encrypt_secrets(
        cipher: &dyn SecretCipher,
        secrets: &AuthPolicySecrets,
    ) -> CoreResult<String> {
        let plaintext = serde_json::to_vec(secrets).map_err(|err| {
            CoreError::External(format!("failed to serialize auth policy secrets: {err}"))
        })?;
        let blob = cipher
            .encrypt("auth_policy_state:active", &plaintext)
            .await?;
        serde_json::to_string(&blob).map_err(|err| {
            CoreError::External(format!("failed to encode encrypted auth secrets: {err}"))
        })
    }

    async fn build_runtime_from_parts(
        base: &AuthConfig,
        persisted: Option<&AuthPolicyState>,
        db_keys: &[ApiKeyRecord],
        metadata: &Arc<dyn MetadataStore>,
        cipher: &Arc<dyn SecretCipher>,
        allow_private_oidc: bool,
        require_auth: bool,
    ) -> CoreResult<DynamicAuthRuntime> {
        let secrets = match persisted {
            Some(p) => Self::decrypt_secrets(cipher.as_ref(), p).await?,
            None => AuthPolicySecrets::default(),
        };

        let mode = match persisted {
            Some(p) => parse_auth_mode_str(&p.mode)?,
            None => base.mode,
        };
        if require_auth && mode == AuthMode::Disabled {
            let source = if persisted.is_some() {
                "persisted auth_policy_state"
            } else {
                "auth.mode"
            };
            return Err(CoreError::Validation(format!(
                "security.hardened = true requires auth.mode != 'disabled' or explicit security.allow_unauthenticated_ingest = true (got mode = 'disabled' from {source})"
            )));
        }
        let allow_public_streams = persisted
            .map(|p| p.allow_public_streams)
            .unwrap_or(base.allow_public_streams);
        let playback_token_ttl_secs = persisted
            .map(|p| p.playback_token_ttl_secs.max(1))
            .unwrap_or(base.playback_token_ttl_secs.max(1));

        let jwt_issuer = persisted
            .and_then(|p| p.jwt_issuer.clone())
            .or_else(|| base.jwt_issuer.clone());
        let jwt_audience = persisted
            .and_then(|p| p.jwt_audience.clone())
            .or_else(|| base.jwt_audience.clone());
        let oidc_jwks_uri = persisted
            .and_then(|p| p.oidc_jwks_uri.clone())
            .or_else(|| base.oidc_jwks_uri.clone());
        let oidc_tenant_claim = persisted
            .and_then(|p| p.oidc_tenant_claim.clone())
            .or_else(|| base.oidc_tenant_claim.clone());

        let jwt_hs256_secret = secrets
            .jwt_hs256_secret
            .clone()
            .or_else(|| base.jwt_hs256_secret.clone());
        let playback_signing_secret = secrets
            .playback_signing_secret
            .clone()
            .or_else(|| base.playback_signing_secret.clone());

        let playback_signer = playback_signing_secret
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|sec| PlaybackTokenSigner::new(sec, playback_token_ttl_secs))
            .transpose()?;

        let policy: Arc<dyn AuthPolicy> = match mode {
            AuthMode::Disabled => Arc::new(AllowAllAuthPolicy),
            AuthMode::ApiKey => Arc::new(CombinedApiKeyAuthPolicy::build(
                &base.api_keys,
                db_keys,
                Arc::clone(metadata),
            )?),
            AuthMode::Jwt => Arc::new(JwtAuthPolicy::with_claims(
                jwt_hs256_secret.as_deref().unwrap_or_default(),
                jwt_issuer.clone(),
                jwt_audience.clone(),
            )?),
            AuthMode::Oidc => {
                let jwks = oidc_jwks_uri.as_deref().unwrap_or_default();
                Arc::new(OidcJwksAuthPolicy::new(
                    jwks,
                    jwt_issuer.clone(),
                    jwt_audience.clone(),
                    oidc_tenant_claim
                        .clone()
                        .unwrap_or_else(|| "tenant_id".to_string()),
                    allow_private_oidc,
                )?)
            }
        };

        let now = Utc::now();
        let active_db_key_count = db_keys.iter().filter(|k| k.is_active_at(now)).count();

        Ok(DynamicAuthRuntime {
            version: persisted.map(|p| p.version).unwrap_or(0),
            mode,
            policy,
            allow_public_streams,
            playback_token_ttl_secs,
            has_jwt_hs256_secret: jwt_hs256_secret
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()),
            has_playback_signing_secret: playback_signing_secret
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()),
            playback_signing_secret,
            playback_signer,
            issuer: jwt_issuer,
            audience: jwt_audience,
            jwks_uri: oidc_jwks_uri,
            tenant_claim: oidc_tenant_claim,
            active_db_key_count,
            static_key_count: base.api_keys.len(),
            updated_at: persisted
                .map(|p| p.updated_at)
                .unwrap_or(DateTime::UNIX_EPOCH),
        })
    }
}

fn parse_auth_mode_str(raw: &str) -> CoreResult<AuthMode> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "disabled" => Ok(AuthMode::Disabled),
        "api_key" | "apikey" => Ok(AuthMode::ApiKey),
        "jwt" => Ok(AuthMode::Jwt),
        "oidc" => Ok(AuthMode::Oidc),
        other => Err(CoreError::Validation(format!(
            "unsupported auth mode '{other}'; expected disabled, api_key, jwt, or oidc"
        ))),
    }
}

#[async_trait]
impl AuthPolicy for HotReloadableAuthPolicy {
    async fn authorize(&self, ctx: AuthContext) -> CoreResult<TenantScope> {
        let policy = Arc::clone(&self.runtime.read().await.policy);
        let scope = policy.authorize(ctx).await?;
        if let Some(sub) = scope.subject.as_deref() {
            if let Some(key_id) = sub.strip_prefix("key:") {
                let is_revoked = self
                    .revoked_key_ids
                    .read()
                    .map(|set| set.contains(key_id))
                    .unwrap_or(false);
                if is_revoked {
                    return Err(CoreError::Unauthorized("API key revoked".to_string()));
                }
            }
        }
        Ok(scope)
    }

    fn is_enforced(&self) -> bool {
        self.enforced.load(Ordering::Acquire)
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
}

#[cfg(test)]
mod tests {
    use serde::Serialize;

    use super::*;

    #[derive(Serialize)]
    struct TestHeader<'a> {
        alg: &'a str,
        typ: &'a str,
    }

    #[derive(Serialize)]
    struct TestClaims<'a> {
        sub: Option<&'a str>,
        tenant_id: Option<&'a str>,
        roles: Vec<&'a str>,
        exp: i64,
    }

    fn make_hs256_jwt(secret: &str, alg: &str, claims: &TestClaims<'_>) -> String {
        let header_json = serde_json::to_vec(&TestHeader { alg, typ: "JWT" }).unwrap();
        let payload_json = serde_json::to_vec(claims).unwrap();
        let h_b64 = URL_SAFE_NO_PAD.encode(header_json);
        let p_b64 = URL_SAFE_NO_PAD.encode(payload_json);
        let input = format!("{h_b64}.{p_b64}");
        let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(input.as_bytes());
        let s_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
        format!("{input}.{s_b64}")
    }

    #[tokio::test]
    async fn api_key_policy_authenticates_and_extracts_tenant_scope() {
        let policy = ApiKeyAuthPolicy::from_config(&[
            ApiKeyEntry {
                key: "sk-tenant-a".into(),
                tenant_id: Some("tenant-a".into()),
                roles: vec!["writer".into()],
            },
            ApiKeyEntry {
                key: "sk-admin".into(),
                tenant_id: None,
                roles: vec!["admin".into()],
            },
        ])
        .unwrap();

        let err = policy.authorize(AuthContext::default()).await.unwrap_err();
        assert_eq!(err.code(), "unauthorized");

        let err = policy
            .authorize(AuthContext {
                api_key: Some("wrong-key".into()),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), "unauthorized");

        let scope = policy
            .authorize(AuthContext {
                api_key: Some("sk-tenant-a".into()),
                tenant_hint: Some("spoofed-tenant".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(scope.tenant_id.as_deref(), Some("tenant-a"));
        assert_eq!(scope.roles, vec!["writer"]);

        let admin_scope = policy
            .authorize(AuthContext {
                bearer_token: Some("sk-admin".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(admin_scope.is_admin());
        let expected_admin_sub =
            format!("api-key:{}", hex::encode(&Sha256::digest(b"sk-admin")[..4]));
        assert_eq!(
            admin_scope.subject.as_deref(),
            Some(expected_admin_sub.as_str())
        );
        assert!(!admin_scope.subject.as_deref().unwrap().contains("sk-admin"));
        assert!(admin_scope.is_admin());
        assert_eq!(admin_scope.tenant_id, None);
    }

    #[tokio::test]
    async fn jwt_policy_validates_alg_signature_and_exp() {
        let secret = "super-jwt-secret-at-least-32-bytes-long!";
        let policy = JwtAuthPolicy::new(secret).unwrap();
        assert!(JwtAuthPolicy::new("too-short").is_err());
        let future = Utc::now().timestamp() + 600;
        let past = Utc::now().timestamp() - 60;

        let valid = make_hs256_jwt(
            secret,
            "HS256",
            &TestClaims {
                sub: Some("user_1"),
                tenant_id: Some("tenant-b"),
                roles: vec!["editor"],
                exp: future,
            },
        );
        let scope = policy
            .authorize(AuthContext {
                bearer_token: Some(valid),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(scope.subject.as_deref(), Some("user_1"));
        assert_eq!(scope.tenant_id.as_deref(), Some("tenant-b"));
        assert_eq!(scope.roles, vec!["editor"]);

        let expired = make_hs256_jwt(
            secret,
            "HS256",
            &TestClaims {
                sub: Some("user_1"),
                tenant_id: Some("tenant-b"),
                roles: vec![],
                exp: past,
            },
        );
        assert_eq!(
            policy
                .authorize(AuthContext {
                    bearer_token: Some(expired),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code(),
            "unauthorized"
        );

        let wrong_alg = make_hs256_jwt(
            secret,
            "none",
            &TestClaims {
                sub: Some("user_1"),
                tenant_id: Some("tenant-b"),
                roles: vec![],
                exp: future,
            },
        );
        assert_eq!(
            policy
                .authorize(AuthContext {
                    bearer_token: Some(wrong_alg),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code(),
            "unauthorized"
        );

        let wrong_sig = make_hs256_jwt(
            "other-secret-at-least-32-bytes-long!!",
            "HS256",
            &TestClaims {
                sub: Some("user_1"),
                tenant_id: Some("tenant-b"),
                roles: vec![],
                exp: future,
            },
        );
        assert_eq!(
            policy
                .authorize(AuthContext {
                    bearer_token: Some(wrong_sig),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code(),
            "unauthorized"
        );
    }

    #[tokio::test]
    async fn jwt_policy_edge_cases_nbf_missing_exp_role_iss_aud_and_malformed() {
        use base64::engine::general_purpose::URL_SAFE;
        use serde_json::json;

        let secret = "jwt-edge-case-secret-at-least-32-bytes!";
        let sign_raw = |h_b64: &str, p_b64: &str| -> String {
            let input = format!("{h_b64}.{p_b64}");
            let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).unwrap();
            mac.update(input.as_bytes());
            let s_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());
            format!("{input}.{s_b64}")
        };
        let sign_json = |payload: serde_json::Value| -> String {
            let h_b64 = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
            let p_b64 = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).unwrap());
            sign_raw(&h_b64, &p_b64)
        };

        let policy = JwtAuthPolicy::with_claims(
            secret,
            Some("https://issuer.test".into()),
            Some("stream-api".into()),
        )
        .unwrap();
        let future = Utc::now().timestamp() + 600;

        // 1. nbf in future -> rejected
        let not_yet = sign_json(json!({
            "sub": "u1",
            "tenant_id": "t1",
            "iss": "https://issuer.test",
            "aud": "stream-api",
            "nbf": Utc::now().timestamp() + 120,
            "exp": future
        }));
        assert_eq!(
            policy
                .authorize(AuthContext {
                    bearer_token: Some(not_yet),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code(),
            "unauthorized"
        );

        // 2. missing exp -> rejected
        let no_exp = sign_json(json!({
            "sub": "u1",
            "tenant_id": "t1",
            "iss": "https://issuer.test",
            "aud": "stream-api"
        }));
        assert_eq!(
            policy
                .authorize(AuthContext {
                    bearer_token: Some(no_exp),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code(),
            "unauthorized"
        );

        // 3. iss / aud mismatch -> rejected
        let bad_iss = sign_json(json!({
            "tenant_id": "t1",
            "iss": "https://evil.test",
            "aud": "stream-api",
            "exp": future
        }));
        assert_eq!(
            policy
                .authorize(AuthContext {
                    bearer_token: Some(bad_iss),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code(),
            "unauthorized"
        );

        let bad_aud = sign_json(json!({
            "tenant_id": "t1",
            "iss": "https://issuer.test",
            "aud": ["other-service"],
            "exp": future
        }));
        assert_eq!(
            policy
                .authorize(AuthContext {
                    bearer_token: Some(bad_aud),
                    ..Default::default()
                })
                .await
                .unwrap_err()
                .code(),
            "unauthorized"
        );

        // 4. singular `role` fallback and array `aud` accepted
        let singular_role = sign_json(json!({
            "sub": "u2",
            "tenant_id": "t2",
            "role": "admin",
            "iss": "https://issuer.test",
            "aud": ["other", "stream-api"],
            "nbf": Utc::now().timestamp() - 5,
            "exp": future
        }));
        let scope = policy
            .authorize(AuthContext {
                bearer_token: Some(singular_role),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(scope.is_admin());
        assert_eq!(scope.tenant_id.as_deref(), Some("t2"));
        assert_eq!(scope.subject.as_deref(), Some("u2"));

        // 5. malformed segment counts, invalid base64url, padded base64url, invalid JSON
        let padded_header = URL_SAFE.encode(br#"{"alg":"HS256","a":12}"#);
        let valid_payload = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(
                &json!({ "exp": future, "iss": "https://issuer.test", "aud": "stream-api" }),
            )
            .unwrap(),
        );
        let padded_jwt = sign_raw(&padded_header, &valid_payload);
        assert!(padded_header.contains('='));
        let invalid_json_jwt = sign_raw(
            &URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256"}"#),
            &URL_SAFE_NO_PAD.encode(b"{not-json"),
        );

        for bad in [
            "onlyonepart",
            "two.parts",
            "a.b.c.d",
            "!!!.bbb.ccc",
            &padded_jwt,
            &invalid_json_jwt,
        ] {
            assert_eq!(
                policy
                    .authorize(AuthContext {
                        bearer_token: Some(bad.to_string()),
                        ..Default::default()
                    })
                    .await
                    .unwrap_err()
                    .code(),
                "unauthorized",
                "expected JWT '{bad}' to be rejected"
            );
        }
    }

    #[test]
    fn playback_token_signer_verifies_video_binding_and_expiry() {
        let play_secret = "play-secret-at-least-32-bytes-long!";
        assert!(PlaybackTokenSigner::new("short", 300).is_err());
        let signer = PlaybackTokenSigner::new(play_secret, 300).unwrap();
        let tok = signer.sign("vid_1", None).unwrap();
        assert!(signer.verify("vid_1", &tok).is_ok());
        assert_eq!(
            signer.verify("vid_other", &tok).unwrap_err().code(),
            "unauthorized"
        );

        let expired = sign_playback_token_at(play_secret, "vid_1", Utc::now().timestamp() - 10);
        assert_eq!(
            verify_playback_token(play_secret, "vid_1", &expired)
                .unwrap_err()
                .code(),
            "unauthorized"
        );

        assert_eq!(
            verify_playback_token(play_secret, "vid_1", "bad-token")
                .unwrap_err()
                .code(),
            "unauthorized"
        );
    }

    #[tokio::test]
    async fn hot_reloadable_auth_policy_rejects_persisted_disabled_mode_when_require_auth() {
        let dir = tempfile::TempDir::new().unwrap();
        let db_path = dir.path().join("auth-hardened.db");
        let db_url = format!("sqlite://{}?mode=rwc", db_path.display());
        let metadata: Arc<dyn MetadataStore> = Arc::new(
            stream_metadata::SqliteMetadataStore::connect_and_migrate(&db_url)
                .await
                .unwrap(),
        );
        let cipher: Arc<dyn SecretCipher> = Arc::new(stream_storage::NoopDevCipher);

        let base_cfg = AuthConfig {
            mode: AuthMode::ApiKey,
            api_keys: vec![ApiKeyEntry {
                key: "sk-hardened-unit-test".into(),
                tenant_id: Some("tenant-a".into()),
                roles: vec!["admin".into()],
            }],
            ..Default::default()
        };

        // Seed persisted auth_policy_state with mode = "disabled".
        metadata
            .upsert_auth_policy_state(&AuthPolicyState {
                version: 1,
                mode: "disabled".to_string(),
                allow_public_streams: false,
                playback_token_ttl_secs: 300,
                jwt_issuer: None,
                jwt_audience: None,
                oidc_jwks_uri: None,
                oidc_tenant_claim: None,
                encrypted_secrets_json: None,
                updated_at: Utc::now(),
            })
            .await
            .unwrap();

        // 1. require_auth = true rejects persisted disabled state on startup.
        let err = HotReloadableAuthPolicy::new_with_options_and_hardened(
            base_cfg.clone(),
            Arc::clone(&metadata),
            Arc::clone(&cipher),
            false,
            true,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, CoreError::Validation(_)),
            "expected Validation error on startup with require_auth=true and persisted disabled mode, got {err:?}"
        );

        // 2. require_auth = false permits persisted disabled state on startup.
        let non_hardened = HotReloadableAuthPolicy::new_with_options_and_hardened(
            base_cfg.clone(),
            Arc::clone(&metadata),
            Arc::clone(&cipher),
            false,
            false,
        )
        .await
        .unwrap();
        assert!(!non_hardened.is_enforced());
        assert_eq!(non_hardened.effective_mode(), AuthMode::Disabled);

        // 3. Runtime sync_from_store() with require_auth = true refuses to flip enforced to false.
        metadata
            .upsert_auth_policy_state(&AuthPolicyState {
                version: 2,
                mode: "api_key".to_string(),
                allow_public_streams: false,
                playback_token_ttl_secs: 300,
                jwt_issuer: None,
                jwt_audience: None,
                oidc_jwks_uri: None,
                oidc_tenant_claim: None,
                encrypted_secrets_json: None,
                updated_at: Utc::now(),
            })
            .await
            .unwrap();

        let hardened = HotReloadableAuthPolicy::new_with_options_and_hardened(
            base_cfg,
            Arc::clone(&metadata),
            cipher,
            false,
            true,
        )
        .await
        .unwrap();
        assert!(hardened.is_enforced());
        assert_eq!(hardened.effective_mode(), AuthMode::ApiKey);

        metadata
            .upsert_auth_policy_state(&AuthPolicyState {
                version: 3,
                mode: "disabled".to_string(),
                allow_public_streams: false,
                playback_token_ttl_secs: 300,
                jwt_issuer: None,
                jwt_audience: None,
                oidc_jwks_uri: None,
                oidc_tenant_claim: None,
                encrypted_secrets_json: None,
                updated_at: Utc::now(),
            })
            .await
            .unwrap();

        let sync_err = hardened.sync_from_store().await.unwrap_err();
        assert!(
            matches!(sync_err, CoreError::Validation(_)),
            "expected Validation error on sync_from_store with require_auth=true, got {sync_err:?}"
        );
        assert!(hardened.is_enforced());
        assert_eq!(hardened.effective_mode(), AuthMode::ApiKey);
        assert_eq!(
            hardened
                .authorize(AuthContext::default())
                .await
                .unwrap_err()
                .code(),
            "unauthorized"
        );
    }

    #[test]
    fn jwt_and_playback_signer_debug_redacts_secrets() {
        let jwt_secret = "jwt-debug-secret-at-least-32-bytes-long!";
        let jwt_policy = JwtAuthPolicy::with_claims(
            jwt_secret,
            Some("https://issuer.test".to_string()),
            Some("stream-api".to_string()),
        )
        .unwrap();
        let jwt_dbg = format!("{jwt_policy:?}");
        assert!(!jwt_dbg.contains(jwt_secret));
        assert!(jwt_dbg.contains("[redacted]"));

        let play_secret = "playback-debug-secret-at-least-32-bytes!";
        let signer = PlaybackTokenSigner::new(play_secret, 300).unwrap();
        let signer_dbg = format!("{signer:?}");
        assert!(!signer_dbg.contains(play_secret));
        assert!(signer_dbg.contains("[redacted]"));
    }

    #[tokio::test]
    async fn oidc_jwks_auth_policy_enforces_https_or_loopback_and_blocks_imds() {
        // Non-loopback http:// must be rejected even when allow_private_endpoints = true.
        assert!(OidcJwksAuthPolicy::new(
            "http://idp.example.com/jwks.json",
            None,
            None,
            "tenant_id",
            false,
        )
        .is_err());
        assert!(OidcJwksAuthPolicy::new(
            "http://10.0.0.5/jwks.json",
            None,
            None,
            "tenant_id",
            true,
        )
        .is_err());
        // Loopback http:// requires allow_private_endpoints = true.
        assert!(OidcJwksAuthPolicy::new(
            "http://127.0.0.1:8080/jwks.json",
            None,
            None,
            "tenant_id",
            false,
        )
        .is_err());
        assert!(OidcJwksAuthPolicy::new(
            "http://127.0.0.1:8080/jwks.json",
            None,
            None,
            "tenant_id",
            true,
        )
        .is_ok());
        // Cloud IMDS is blocked even over https:// and allow_private_endpoints = true.
        assert!(OidcJwksAuthPolicy::new(
            "https://169.254.169.254/jwks.json",
            None,
            None,
            "tenant_id",
            true,
        )
        .is_err());
        // Unconditional DNS resolver blocks IMDS even when allow_private_urls = true.
        let resolver = OidcSsrfSafeDnsResolver {
            allow_private_urls: true,
        };
        let err = resolve_validated_socket_addrs("169.254.169.254", resolver.allow_private_urls)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
    }

    #[tokio::test]
    async fn oidc_jwks_miss_throttle_records_error_paths_and_does_not_reflect_kid() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let hit = hits_srv.fetch_add(1, AtomicOrdering::SeqCst);
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let resp = match hit {
                    // 1st hit: malformed JSON
                    0 => {
                        let body = b"{not-valid-jwks-json";
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            std::str::from_utf8(body).unwrap()
                        )
                    }
                    // 2nd hit: oversized body (> 256 KiB)
                    1 => {
                        "HTTP/1.1 200 OK\r\nContent-Length: 300000\r\nConnection: close\r\n\r\n{}"
                            .to_string()
                    }
                    // Any further hit (e.g., after test checks)
                    _ => "HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"keys\":[]}"
                        .to_string(),
                };
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });

        let policy = OidcJwksAuthPolicy::new(
            format!("http://127.0.0.1:{}/jwks.json", addr.port()),
            None,
            None,
            "tenant_id",
            true,
        )
        .unwrap();

        let make_rs256_token = |kid: &str| {
            let h = URL_SAFE_NO_PAD.encode(
                serde_json::to_vec(&serde_json::json!({ "alg": "RS256", "kid": kid })).unwrap(),
            );
            let p = URL_SAFE_NO_PAD.encode(br#"{"sub":"u1","exp":9999999999}"#);
            let s = URL_SAFE_NO_PAD.encode([0u8; 256]);
            format!("{h}.{p}.{s}")
        };

        // 1st miss: malformed JSON -> record_miss() -> count = 1
        let err1 = policy
            .authorize(AuthContext {
                bearer_token: Some(make_rs256_token("untrusted-kid-alpha")),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err1.code(), "unauthorized");
        assert!(!err1.to_string().contains("untrusted-kid-alpha"));

        // 2nd miss: oversized body -> record_miss() -> count = 2
        let err2 = policy
            .authorize(AuthContext {
                bearer_token: Some(make_rs256_token("untrusted-kid-beta")),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err2.code(), "unauthorized");
        assert!(!err2.to_string().contains("untrusted-kid-beta"));

        // 3rd request within cooldown must be throttled WITHOUT hitting JWKS endpoint again.
        let err3 = policy
            .authorize(AuthContext {
                bearer_token: Some(make_rs256_token("evil<script>kid")),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err3.code(), "unauthorized");
        assert!(err3.to_string().contains("throttled"));
        assert!(!err3.to_string().contains("evil<script>kid"));
        assert_eq!(hits.load(AtomicOrdering::SeqCst), 2);

        // Reset cooldown via ArcSwap and verify valid JSON with missing kid also does not reflect kid.
        policy.cache.store(Arc::new(JwksCache::default()));
        let err4 = policy
            .authorize(AuthContext {
                bearer_token: Some(make_rs256_token("secret-probed-kid-999")),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err4.code(), "unauthorized");
        assert_eq!(
            err4.to_string(),
            "unauthorized: unknown OIDC key id in JWKS"
        );
        assert!(!err4.to_string().contains("secret-probed-kid-999"));

        srv.abort();
    }

    #[tokio::test]
    async fn oidc_tenant_claim_resolves_named_fields_and_fails_closed_when_custom_claim_missing() {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use base64::Engine as _;
        use rsa::pkcs1v15::SigningKey;
        use rsa::pkcs8::EncodePublicKey;
        use rsa::signature::{SignatureEncoding, Signer};
        use rsa::traits::PublicKeyParts;
        use rsa::RsaPrivateKey;
        use sha2::Sha256;

        let mut rng = rand::thread_rng();
        let priv_key = RsaPrivateKey::new(&mut rng, 2048).unwrap();
        let pub_key = priv_key.to_public_key();
        let n_b64 = URL_SAFE_NO_PAD.encode(pub_key.n().to_bytes_be());
        let e_b64 = URL_SAFE_NO_PAD.encode(pub_key.e().to_bytes_be());
        let _ = pub_key.to_public_key_pem(rsa::pkcs8::LineEnding::LF);
        let jwks_body = serde_json::json!({
            "keys": [{ "kty": "RSA", "kid": "k1", "alg": "RS256", "use": "sig", "n": n_b64, "e": e_b64 }]
        })
        .to_string();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let jwks_app = axum::Router::new().route(
            "/jwks.json",
            axum::routing::get(move || {
                let body = jwks_body.clone();
                async move { ([("content-type", "application/json")], body) }
            }),
        );
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, jwks_app).await;
        });

        let sign_claims = |claims_json: serde_json::Value| {
            let h = URL_SAFE_NO_PAD.encode(
                serde_json::to_vec(&serde_json::json!({ "alg": "RS256", "kid": "k1" })).unwrap(),
            );
            let p = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims_json).unwrap());
            let msg = format!("{h}.{p}");
            let signing_key = SigningKey::<Sha256>::new(priv_key.clone());
            let sig = signing_key.sign(msg.as_bytes()).to_bytes();
            format!("{msg}.{}", URL_SAFE_NO_PAD.encode(sig))
        };

        // 1. Custom claim "org_id" present works; missing "org_id" MUST fail closed even if tenant_id is set.
        let org_policy = OidcJwksAuthPolicy::new(
            format!("http://127.0.0.1:{}/jwks.json", addr.port()),
            None,
            None,
            "org_id",
            true,
        )
        .unwrap();
        let bad_tok = sign_claims(serde_json::json!({
            "sub": "u-1",
            "tenant_id": "fallback-tenant",
            "roles": ["reader"],
            "exp": Utc::now().timestamp() + 300
        }));
        let err = org_policy
            .authorize(AuthContext {
                bearer_token: Some(bad_tok),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), "unauthorized");

        // 2. Named field "sub" configured as tenant_claim MUST resolve claims.sub instead of yielding None from extra.
        let sub_policy = OidcJwksAuthPolicy::new(
            format!("http://127.0.0.1:{}/jwks.json", addr.port()),
            None,
            None,
            "sub",
            true,
        )
        .unwrap();
        let sub_tok = sign_claims(serde_json::json!({
            "sub": "tenant-from-sub",
            "roles": ["uploader"],
            "exp": Utc::now().timestamp() + 300
        }));
        let scope = sub_policy
            .authorize(AuthContext {
                bearer_token: Some(sub_tok),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(scope.tenant_id.as_deref(), Some("tenant-from-sub"));

        srv.abort();
    }
}
