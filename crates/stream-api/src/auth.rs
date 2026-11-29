//! Config-driven authentication policies (API keys, HS256 JWT) and HMAC playback token signing.

use std::sync::Arc;

use async_trait::async_trait;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine as _;
use chrono::Utc;
use hmac::{Hmac, Mac};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use stream_core::{
    AllowAllAuthPolicy, ApiKeyEntry, AuthConfig, AuthContext, AuthMode, AuthPolicy, CoreError,
    CoreResult, TenantScope,
};

type HmacSha256 = Hmac<Sha256>;

/// Constant-time byte-slice equality check without early return on byte mismatch.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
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
            if constant_time_eq(&candidate_digest, &entry.digest) {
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
}

#[derive(Debug, Deserialize)]
struct JwtClaims {
    sub: Option<String>,
    tenant_id: Option<String>,
    roles: Option<Vec<String>>,
    role: Option<String>,
    exp: Option<i64>,
    nbf: Option<i64>,
}

/// [`AuthPolicy`] validating HS256-signed JWT bearer tokens.
#[derive(Debug, Clone)]
pub struct JwtAuthPolicy {
    secret: Vec<u8>,
}

impl JwtAuthPolicy {
    /// Creates a new [`JwtAuthPolicy`] using the given HS256 shared secret.
    pub fn new(secret: impl AsRef<str>) -> CoreResult<Self> {
        let secret = secret.as_ref();
        if secret.trim().is_empty() {
            return Err(CoreError::Validation(
                "jwt_hs256_secret must not be empty".to_string(),
            ));
        }
        Ok(Self {
            secret: secret.as_bytes().to_vec(),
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
        let expected_sig = mac.finalize().into_bytes();

        if !constant_time_eq(&expected_sig, &sig_bytes) {
            return Err(CoreError::Unauthorized("invalid JWT signature".to_string()));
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
            Ok(Arc::new(JwtAuthPolicy::new(secret)?))
        }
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
        if secret.trim().is_empty() {
            return Err(CoreError::Validation(
                "playback_signing_secret must not be empty".to_string(),
            ));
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
    let expected = mac.finalize().into_bytes();

    if !constant_time_eq(&expected, &sig_bytes) {
        return Err(CoreError::Unauthorized(
            "invalid playback token signature".to_string(),
        ));
    }

    if Utc::now().timestamp() >= exp_unix {
        return Err(CoreError::Unauthorized(
            "playback token expired".to_string(),
        ));
    }

    Ok(())
}

fn decode_b64_url(raw: &str) -> Result<Vec<u8>, base64::DecodeError> {
    if raw.contains('=') {
        URL_SAFE.decode(raw)
    } else {
        URL_SAFE_NO_PAD.decode(raw)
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
        assert_eq!(admin_scope.tenant_id, None);
    }

    #[tokio::test]
    async fn jwt_policy_validates_alg_signature_and_exp() {
        let secret = "super-jwt-secret";
        let policy = JwtAuthPolicy::new(secret).unwrap();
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
            "other-secret",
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

    #[test]
    fn playback_token_signer_verifies_video_binding_and_expiry() {
        let signer = PlaybackTokenSigner::new("play-secret", 300).unwrap();
        let tok = signer.sign("vid_1", None).unwrap();
        assert!(signer.verify("vid_1", &tok).is_ok());
        assert_eq!(
            signer.verify("vid_other", &tok).unwrap_err().code(),
            "unauthorized"
        );

        let expired = sign_playback_token_at("play-secret", "vid_1", Utc::now().timestamp() - 10);
        assert_eq!(
            verify_playback_token("play-secret", "vid_1", &expired)
                .unwrap_err()
                .code(),
            "unauthorized"
        );

        assert_eq!(
            verify_playback_token("play-secret", "vid_1", "bad-token")
                .unwrap_err()
                .code(),
            "unauthorized"
        );
    }
}
