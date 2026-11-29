//! Config-driven authentication policies (API keys, HS256 JWT) and HMAC playback token signing.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use chrono::Utc;
use hmac::{Hmac, Mac};
use rsa::pkcs1v15::{Signature as RsaSignature, VerifyingKey as RsaVerifyingKey};
use rsa::sha2::Sha256 as RsaSha256;
use rsa::signature::Verifier as _;
use rsa::{BigUint, RsaPublicKey};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use stream_core::{
    validate_webhook_target_url, AllowAllAuthPolicy, ApiKeyEntry, AuthConfig, AuthContext,
    AuthMode, AuthPolicy, CoreError, CoreResult, TenantScope, MIN_HMAC_SECRET_BYTES,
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
            subject: None,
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
#[derive(Debug, Clone)]
pub struct JwtAuthPolicy {
    secret: Vec<u8>,
    expected_issuer: Option<String>,
    expected_audience: Option<String>,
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
            secret: secret.as_bytes().to_vec(),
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
            return Err(CoreError::Unauthorized(format!(
                "unsupported JWT algorithm '{}'",
                header.alg
            )));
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
            .unwrap_or_else(|| claims.role.into_iter().collect());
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
const JWKS_DEFAULT_KEY_ID: &str = "_default_";

#[derive(Debug, Deserialize)]
struct JwkSetDoc {
    keys: Vec<JwkEntry>,
}

#[derive(Debug, Deserialize)]
struct JwkEntry {
    kty: String,
    #[serde(default)]
    kid: Option<String>,
    #[serde(default)]
    alg: Option<String>,
    #[serde(default)]
    n: Option<String>,
    #[serde(default)]
    e: Option<String>,
}

#[derive(Default)]
struct JwksCache {
    keys: HashMap<String, RsaPublicKey>,
    fetched_at: Option<Instant>,
}

/// OIDC JWKS [`AuthPolicy`] validating RS256 JWT signatures with JWKS caching and key-rotation refresh.
pub struct OidcJwksAuthPolicy {
    jwks_uri: String,
    expected_issuer: Option<String>,
    expected_audience: Option<String>,
    tenant_claim: String,
    http: reqwest::Client,
    cache: RwLock<JwksCache>,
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
        validate_webhook_target_url("auth.oidc_jwks_uri", &jwks_uri, allow_private_endpoints)?;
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
                .build()
                .map_err(|err| {
                    CoreError::External(format!("failed building OIDC client: {err}"))
                })?,
            cache: RwLock::new(JwksCache::default()),
            refresh_lock: Mutex::new(()),
        })
    }

    async fn resolve_public_key(&self, kid: Option<&str>) -> CoreResult<RsaPublicKey> {
        let target_kid = kid.unwrap_or(JWKS_DEFAULT_KEY_ID);
        {
            let guard = self.cache.read().await;
            let fresh = guard
                .fetched_at
                .is_some_and(|t| t.elapsed() < Duration::from_secs(JWKS_CACHE_TTL_SECS));
            if fresh {
                if let Some(key) = guard.keys.get(target_kid) {
                    return Ok(key.clone());
                }
                if kid.is_none() && guard.keys.len() == 1 {
                    if let Some(only) = guard.keys.values().next() {
                        return Ok(only.clone());
                    }
                }
            }
        }

        let _refresh_guard = self.refresh_lock.lock().await;
        // Re-check after acquiring lock in case a concurrent caller just refreshed JWKS.
        {
            let guard = self.cache.read().await;
            if guard
                .fetched_at
                .is_some_and(|t| t.elapsed() < Duration::from_secs(JWKS_CACHE_TTL_SECS))
            {
                if let Some(key) = guard.keys.get(target_kid) {
                    return Ok(key.clone());
                }
            }
        }

        let resp = self
            .http
            .get(&self.jwks_uri)
            .send()
            .await
            .map_err(|err| CoreError::Unauthorized(format!("failed fetching JWKS: {err}")))?;
        if !resp.status().is_success() {
            return Err(CoreError::Unauthorized(format!(
                "JWKS endpoint returned HTTP {}",
                resp.status()
            )));
        }
        let doc: JwkSetDoc = resp
            .json()
            .await
            .map_err(|err| CoreError::Unauthorized(format!("invalid JWKS JSON: {err}")))?;

        let mut parsed_keys = HashMap::new();
        for entry in doc.keys {
            if !entry.kty.eq_ignore_ascii_case("RSA") {
                continue;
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

        {
            let mut guard = self.cache.write().await;
            guard.keys = parsed_keys;
            guard.fetched_at = Some(Instant::now());
            if let Some(key) = guard.keys.get(target_kid) {
                return Ok(key.clone());
            }
            if kid.is_none() && guard.keys.len() == 1 {
                if let Some(only) = guard.keys.values().next() {
                    return Ok(only.clone());
                }
            }
        }

        Err(CoreError::Unauthorized(format!(
            "unknown OIDC key id '{target_kid}' in JWKS"
        )))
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
            return Err(CoreError::Unauthorized(format!(
                "unsupported OIDC JWT algorithm '{}' (expected RS256)",
                header.alg
            )));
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
            .unwrap_or_else(|| claims.role.into_iter().collect());
        let tenant_id = claims
            .extra
            .get(&self.tenant_claim)
            .and_then(|v| v.as_str())
            .or(claims.tenant_id.as_deref())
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

/// Signer/verifier for short-lived HMAC-SHA256 playback query tokens (`?token={exp}.{hex_hmac}`).
#[derive(Debug, Clone)]
pub struct PlaybackTokenSigner {
    secret: String,
    default_ttl_secs: u64,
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
}
