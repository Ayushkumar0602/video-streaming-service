//! Edge CDN URL signers ([`stream_core::EdgeUrlSigner`]) for Cloudflare Workers & AWS CloudFront.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use chrono::Utc;
use hmac::{Hmac, Mac};
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs1v15::SigningKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::signature::{SignatureEncoding, Signer};
use rsa::RsaPrivateKey;
use sha1::Sha1;
use sha2::Sha256;
use stream_core::{
    CoreError, CoreResult, EdgeSigningMode, EdgeUrlSigner, NoopEdgeUrlSigner, StorageConfig,
    MIN_HMAC_SECRET_BYTES,
};
use zeroize::Zeroize;

type HmacSha256 = Hmac<Sha256>;

/// Cloudflare Edge / Worker HMAC-SHA256 URL signer appending `?exp=<unix>&sig=<hex>`.
///
/// Signs the canonical `"<path_and_existing_query>\n<exp>"` message so edge Workers can verify
/// request authenticity cleanly even behind proxies or scheme termination.
#[derive(Clone)]
pub struct CloudflareHmacSigner {
    secret: Arc<SecretBytes>,
}

struct SecretBytes(Vec<u8>);

impl Drop for SecretBytes {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl fmt::Debug for CloudflareHmacSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudflareHmacSigner")
            .field("secret", &"[redacted]")
            .finish()
    }
}

impl CloudflareHmacSigner {
    pub fn new(secret: impl AsRef<[u8]>) -> CoreResult<Self> {
        let bytes = secret.as_ref();
        if bytes.len() < MIN_HMAC_SECRET_BYTES {
            return Err(CoreError::Validation(format!(
                "Cloudflare HMAC secret must be at least {MIN_HMAC_SECRET_BYTES} bytes"
            )));
        }
        Ok(Self {
            secret: Arc::new(SecretBytes(bytes.to_vec())),
        })
    }

    pub fn sign_at(&self, raw_url: &str, expires_at_unix: i64) -> CoreResult<String> {
        let parsed = validate_edge_sign_url(raw_url, "CloudflareHmacSigner")?;
        let trimmed = raw_url.trim();
        let canonical = match parsed.query() {
            Some(q) => format!("{}?{q}\n{expires_at_unix}", parsed.path()),
            None => format!("{}\n{expires_at_unix}", parsed.path()),
        };
        let mut mac = HmacSha256::new_from_slice(&self.secret.0)
            .map_err(|_| CoreError::External("invalid HMAC key".into()))?;
        mac.update(canonical.as_bytes());
        let sig = hex::encode(mac.finalize().into_bytes());
        let sep = if trimmed.contains('?') { '&' } else { '?' };
        Ok(format!("{trimmed}{sep}exp={expires_at_unix}&sig={sig}"))
    }
}

#[async_trait]
impl EdgeUrlSigner for CloudflareHmacSigner {
    async fn sign_url(&self, raw_url: &str, expires_in_secs: u64) -> CoreResult<String> {
        let ttl = expires_in_secs.max(1) as i64;
        let exp = Utc::now().timestamp().saturating_add(ttl);
        self.sign_at(raw_url, exp)
    }

    async fn sign_prefix_query(
        &self,
        _raw_prefix_wildcard_url: &str,
        _expires_in_secs: u64,
        _bucket_secs: u64,
    ) -> CoreResult<Option<String>> {
        // CloudflareHmacSigner::sign_at verifies exact object paths; it cannot issue wildcard `/*`
        // prefix signatures. Return None so callers fall back to per-object URL signing/redirects.
        Ok(None)
    }

    fn is_per_request_signed(&self) -> bool {
        true
    }
}

/// AWS CloudFront canned-policy or custom-prefix-policy RSA-SHA1 [`EdgeUrlSigner`].
#[derive(Clone)]
pub struct CloudFrontSignedUrlSigner {
    key_pair_id: String,
    signing_key: SigningKey<Sha1>,
    prefix_mode: bool,
}

impl fmt::Debug for CloudFrontSignedUrlSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudFrontSignedUrlSigner")
            .field("key_pair_id", &self.key_pair_id)
            .field("private_key", &"[redacted]")
            .finish()
    }
}

impl CloudFrontSignedUrlSigner {
    pub fn from_pem(key_pair_id: impl Into<String>, private_key_pem: &str) -> CoreResult<Self> {
        let raw_id = key_pair_id.into();
        let key_pair_id = raw_id.trim();
        if key_pair_id.is_empty()
            || key_pair_id.len() > 64
            || !key_pair_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(CoreError::Validation(
                "CloudFront key_pair_id must be 1..=64 ASCII alphanumeric, '-', or '_' characters"
                    .into(),
            ));
        }
        let pem = private_key_pem.trim();
        let rsa_key = RsaPrivateKey::from_pkcs8_pem(pem)
            .or_else(|_| RsaPrivateKey::from_pkcs1_pem(pem))
            .map_err(|err| {
                CoreError::Validation(format!(
                    "failed to parse CloudFront RSA private key PEM (PKCS#1 or PKCS#8): {err}"
                ))
            })?;
        Ok(Self {
            key_pair_id: key_pair_id.to_string(),
            signing_key: SigningKey::<Sha1>::new(rsa_key),
            prefix_mode: false,
        })
    }

    pub fn with_prefix_mode(mut self, prefix_mode: bool) -> Self {
        self.prefix_mode = prefix_mode;
        self
    }

    /// Computes a deterministic expiry quantized to `bucket_secs` so all viewers in the same
    /// bucket receive an identical CloudFront Custom Policy query string with at least `expires_in_secs`
    /// remaining lifetime.
    pub fn quantized_bucket_expiry(now_unix: i64, expires_in_secs: u64, bucket_secs: u64) -> i64 {
        let ttl = expires_in_secs.clamp(1, 86_400) as i64;
        if bucket_secs == 0 {
            return now_unix.saturating_add(ttl);
        }
        let b = bucket_secs as i64;
        let bucket_end = now_unix.div_euclid(b).saturating_add(1).saturating_mul(b);
        bucket_end.saturating_add(ttl)
    }

    pub fn sign_at(&self, raw_url: &str, expires_at_unix: i64) -> CoreResult<String> {
        let trimmed = raw_url.trim();
        let policy = policy_json(trimmed, expires_at_unix)?;
        let signature = self.signing_key.sign(policy.as_bytes());
        let encoded_sig = cloudfront_base64(signature.to_bytes().as_ref());
        let sep = if trimmed.contains('?') { '&' } else { '?' };
        Ok(format!(
            "{trimmed}{sep}Expires={expires_at_unix}&Signature={encoded_sig}&Key-Pair-Id={}",
            self.key_pair_id
        ))
    }

    /// Signs a CloudFront custom policy for a wildcard resource URL (e.g.
    /// `https://cdn.example.com/videos/v1/cmaf/*`), returning only the query parameters
    /// (`Policy=...&Signature=...&Key-Pair-Id=...`).
    pub fn sign_prefix_at(
        &self,
        wildcard_resource_url: &str,
        expires_at_unix: i64,
    ) -> CoreResult<String> {
        let trimmed = wildcard_resource_url.trim();
        let policy = policy_json(trimmed, expires_at_unix)?;
        let encoded_policy = cloudfront_base64(policy.as_bytes());
        let signature = self.signing_key.sign(policy.as_bytes());
        let encoded_sig = cloudfront_base64(signature.to_bytes().as_ref());
        Ok(format!(
            "Policy={encoded_policy}&Signature={encoded_sig}&Key-Pair-Id={}",
            self.key_pair_id
        ))
    }
}

#[async_trait]
impl EdgeUrlSigner for CloudFrontSignedUrlSigner {
    async fn sign_url(&self, raw_url: &str, expires_in_secs: u64) -> CoreResult<String> {
        let ttl = expires_in_secs.clamp(1, 86_400) as i64;
        let exp = Utc::now().timestamp().saturating_add(ttl);
        self.sign_at(raw_url, exp)
    }

    async fn sign_prefix_query(
        &self,
        raw_prefix_wildcard_url: &str,
        expires_in_secs: u64,
        bucket_secs: u64,
    ) -> CoreResult<Option<String>> {
        if !self.prefix_mode {
            return Ok(None);
        }
        let exp =
            Self::quantized_bucket_expiry(Utc::now().timestamp(), expires_in_secs, bucket_secs);
        let query = self.sign_prefix_at(raw_prefix_wildcard_url, exp)?;
        Ok(Some(query))
    }

    fn is_per_request_signed(&self) -> bool {
        !self.prefix_mode
    }

    fn supports_prefix_signing(&self) -> bool {
        self.prefix_mode
    }
}

fn validate_edge_sign_url(raw_url: &str, signer_name: &str) -> CoreResult<reqwest::Url> {
    if raw_url.chars().any(|c| c.is_control()) {
        return Err(CoreError::Validation(format!(
            "{signer_name} URL contains control characters"
        )));
    }
    let trimmed = raw_url.trim();
    if trimmed.is_empty()
        || trimmed.contains('"')
        || trimmed.contains('\\')
        || trimmed.chars().any(|c| c.is_whitespace())
    {
        return Err(CoreError::Validation(format!(
            "{signer_name} URL contains invalid or control characters"
        )));
    }
    let parsed = reqwest::Url::parse(trimmed).map_err(|err| {
        CoreError::Validation(format!("invalid URL passed to {signer_name}: {err}"))
    })?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(CoreError::Validation(format!(
            "{signer_name} URL scheme must be http or https"
        )));
    }
    if parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
    {
        return Err(CoreError::Validation(format!(
            "{signer_name} URL must not contain userinfo or fragments"
        )));
    }
    Ok(parsed)
}

fn policy_json(resource_url: &str, expires_at_unix: i64) -> CoreResult<String> {
    let trimmed = resource_url.trim();
    let _ = validate_edge_sign_url(trimmed, "CloudFrontSignedUrlSigner")?;
    Ok(format!(
        "{{\"Statement\":[{{\"Resource\":\"{trimmed}\",\"Condition\":{{\"DateLessThan\":{{\"AWS:EpochTime\":{expires_at_unix}}}}}}}]}}"
    ))
}

fn cloudfront_base64(bytes: &[u8]) -> String {
    BASE64_STANDARD
        .encode(bytes)
        .replace('+', "-")
        .replace('=', "_")
        .replace('/', "~")
}

fn build_cloudfront_signer(
    cfg: &StorageConfig,
    prefix_mode: bool,
) -> CoreResult<Arc<dyn EdgeUrlSigner>> {
    let mode_label = if prefix_mode {
        "cloudfront_prefix"
    } else {
        "cloudfront_signed_url"
    };
    let key_id = cfg
        .cloudfront_key_pair_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            CoreError::Validation(format!(
                "storage.cloudfront_key_pair_id is required for {mode_label} signing"
            ))
        })?;
    let pem = cfg
        .cloudfront_private_key_pem
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            CoreError::Validation(format!(
                "storage.cloudfront_private_key_pem is required for {mode_label} signing"
            ))
        })?;
    Ok(Arc::new(
        CloudFrontSignedUrlSigner::from_pem(key_id, pem)?.with_prefix_mode(prefix_mode),
    ))
}

/// Builds the configured [`EdgeUrlSigner`] from [`StorageConfig`].
pub fn build_edge_url_signer(cfg: &StorageConfig) -> CoreResult<Arc<dyn EdgeUrlSigner>> {
    match cfg.edge_signing_mode {
        EdgeSigningMode::None | EdgeSigningMode::PresignedGet => Ok(Arc::new(NoopEdgeUrlSigner)),
        EdgeSigningMode::CloudflareHmac => {
            let secret = cfg
                .edge_hmac_secret
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    CoreError::Validation(
                        "storage.edge_hmac_secret is required for cloudflare_hmac signing".into(),
                    )
                })?;
            Ok(Arc::new(CloudflareHmacSigner::new(secret.as_bytes())?))
        }
        EdgeSigningMode::CloudFrontSignedUrl => build_cloudfront_signer(cfg, false),
        EdgeSigningMode::CloudFrontPrefix => build_cloudfront_signer(cfg, true),
        EdgeSigningMode::Auto => {
            if let Some(secret) = cfg
                .edge_hmac_secret
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Ok(Arc::new(CloudflareHmacSigner::new(secret.as_bytes())?));
            }
            if cfg
                .cloudfront_key_pair_id
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty())
                && cfg
                    .cloudfront_private_key_pem
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|s| !s.is_empty())
            {
                return build_cloudfront_signer(cfg, true);
            }
            Ok(Arc::new(NoopEdgeUrlSigner))
        }
    }
}

#[cfg(test)]
mod tests {
    use rsa::pkcs8::EncodePrivateKey;
    use rsa::signature::Verifier;

    use super::*;

    #[test]
    fn cloudflare_hmac_signer_appends_verifiable_exp_and_sig() {
        let signer =
            CloudflareHmacSigner::new(b"0123456789abcdef0123456789abcdef").expect("valid key");
        assert!(signer.is_per_request_signed());
        let signed = signer
            .sign_at(
                "https://cdn.example.com/videos/v1/720p/media.mp4",
                1_800_000_000,
            )
            .unwrap();
        assert!(signed.contains("?exp=1800000000&sig="));
        assert!(!signed.contains("0123456789abcdef"));

        let same = signer
            .sign_at(
                "https://cdn.example.com/videos/v1/720p/media.mp4",
                1_800_000_000,
            )
            .unwrap();
        assert_eq!(signed, same);

        let diff_path = signer
            .sign_at(
                "https://cdn.example.com/videos/v2/720p/media.mp4",
                1_800_000_000,
            )
            .unwrap();
        assert_ne!(signed.split("sig=").nth(1), diff_path.split("sig=").nth(1));
    }

    #[test]
    fn cloudfront_signed_url_signer_generates_verifiable_rsa_sha1_canned_policy() {
        let mut rng = rand::thread_rng();
        let private_key = RsaPrivateKey::new(&mut rng, 1024).unwrap();
        let pem = private_key
            .to_pkcs8_pem(rsa::pkcs8::LineEnding::LF)
            .unwrap();

        let signer = CloudFrontSignedUrlSigner::from_pem("K2JCJMDEHXQW5F", &pem).unwrap();
        assert!(signer.is_per_request_signed());
        let raw_url = "https://d111111abcdef8.cloudfront.net/videos/v1/720p/media.mp4";
        let signed = signer.sign_at(raw_url, 1_900_000_000).unwrap();
        assert!(signed.contains("Expires=1900000000&Signature="));
        assert!(signed.contains("&Key-Pair-Id=K2JCJMDEHXQW5F"));

        let sig_cf = signed
            .split("Signature=")
            .nth(1)
            .unwrap()
            .split('&')
            .next()
            .unwrap();
        let sig_std = sig_cf.replace('-', "+").replace('_', "=").replace('~', "/");
        let sig_bytes = BASE64_STANDARD.decode(sig_std).unwrap();
        let verifying = rsa::pkcs1v15::VerifyingKey::<Sha1>::new(private_key.to_public_key());
        let policy = policy_json(raw_url, 1_900_000_000).unwrap();
        let parsed_json: serde_json::Value = serde_json::from_str(&policy).unwrap();
        assert_eq!(parsed_json["Statement"][0]["Resource"], raw_url);
        let parsed_sig = rsa::pkcs1v15::Signature::try_from(sig_bytes.as_slice()).unwrap();
        verifying.verify(policy.as_bytes(), &parsed_sig).unwrap();
    }

    #[test]
    fn cloudfront_prefix_signer_generates_custom_policy_and_deterministic_buckets() {
        let mut rng = rand::thread_rng();
        let private_key = RsaPrivateKey::new(&mut rng, 1024).unwrap();
        let pem = private_key
            .to_pkcs8_pem(rsa::pkcs8::LineEnding::LF)
            .unwrap();

        let signer = CloudFrontSignedUrlSigner::from_pem("KPREFIX123", &pem)
            .unwrap()
            .with_prefix_mode(true);
        assert!(!signer.is_per_request_signed());

        let wildcard = "https://d111111abcdef8.cloudfront.net/videos/v1/cmaf/*";
        let q1 = signer.sign_prefix_at(wildcard, 1_900_000_060).unwrap();
        assert!(q1.starts_with("Policy="));
        assert!(q1.contains("&Signature="));
        assert!(q1.contains("&Key-Pair-Id=KPREFIX123"));

        let policy_cf = q1
            .split("Policy=")
            .nth(1)
            .unwrap()
            .split('&')
            .next()
            .unwrap();
        let sig_cf = q1
            .split("Signature=")
            .nth(1)
            .unwrap()
            .split('&')
            .next()
            .unwrap();
        let decode_cf = |s: &str| {
            BASE64_STANDARD
                .decode(s.replace('-', "+").replace('_', "=").replace('~', "/"))
                .unwrap()
        };
        let policy_bytes = decode_cf(policy_cf);
        let sig_bytes = decode_cf(sig_cf);
        let parsed_json: serde_json::Value = serde_json::from_slice(&policy_bytes).unwrap();
        assert_eq!(parsed_json["Statement"][0]["Resource"], wildcard);

        let verifying = rsa::pkcs1v15::VerifyingKey::<Sha1>::new(private_key.to_public_key());
        let parsed_sig = rsa::pkcs1v15::Signature::try_from(sig_bytes.as_slice()).unwrap();
        verifying.verify(&policy_bytes, &parsed_sig).unwrap();

        let applied = signer.apply_prefix_query(
            "https://d111111abcdef8.cloudfront.net/videos/v1/cmaf/720p/seg1.m4s",
            &q1,
        );
        assert!(applied.contains("?Policy="));

        // Deterministic bucket guarantees > ttl remaining lifetime even if ttl < bucket
        let exp_a = CloudFrontSignedUrlSigner::quantized_bucket_expiry(1000, 10, 60);
        let exp_b = CloudFrontSignedUrlSigner::quantized_bucket_expiry(1019, 10, 60);
        assert_eq!(exp_a, exp_b);
        assert!(exp_b >= 1019 + 10);

        // Rejects JSON-breaking characters in resource URL
        assert!(signer
            .sign_prefix_at("https://cdn.example.com/a\",\"evil\":1", 1_900_000_000)
            .is_err());
    }

    #[tokio::test]
    async fn edge_signing_auto_cloudfront_uses_quantized_prefix_and_cloudflare_prefix_quantizes() {
        let mut rng = rand::thread_rng();
        let private_key = RsaPrivateKey::new(&mut rng, 1024).unwrap();
        let pem = private_key
            .to_pkcs8_pem(rsa::pkcs8::LineEnding::LF)
            .unwrap()
            .to_string();

        let cfg = StorageConfig {
            edge_signing_mode: EdgeSigningMode::Auto,
            cloudfront_key_pair_id: Some("KAUTO123".into()),
            cloudfront_private_key_pem: Some(pem),
            ..Default::default()
        };
        let signer = build_edge_url_signer(&cfg).unwrap();
        // Auto CloudFront now defaults to cacheable quantized prefix signing (not per-request).
        assert!(!signer.is_per_request_signed());
        let q1 = signer
            .sign_prefix_query("https://cdn.example.com/videos/v1/cmaf/*", 60, 900)
            .await
            .unwrap()
            .expect("prefix query expected");
        let q2 = signer
            .sign_prefix_query("https://cdn.example.com/videos/v1/cmaf/*", 60, 900)
            .await
            .unwrap()
            .expect("prefix query expected");
        assert_eq!(q1, q2);

        let hmac_signer = CloudflareHmacSigner::new(b"0123456789abcdef0123456789abcdef").unwrap();
        assert!(!hmac_signer.supports_prefix_signing());
        assert!(hmac_signer
            .sign_prefix_query("https://cdn.example.com/videos/v1/cmaf/*", 60, 900)
            .await
            .unwrap()
            .is_none());
    }

    #[test]
    fn edge_url_validation_rejects_fragments_userinfo_non_http_and_bad_key_pair_id() {
        let hmac = CloudflareHmacSigner::new(b"0123456789abcdef0123456789abcdef").unwrap();
        for bad_url in [
            "https://cdn.example.com/videos/v1/seg.m4s#frag",
            "https://user:pass@cdn.example.com/videos/v1/seg.m4s",
            "ftp://cdn.example.com/videos/v1/seg.m4s",
            "https://cdn.example.com/videos/v1/seg.m4s\n",
        ] {
            assert!(
                hmac.sign_at(bad_url, 1_900_000_000).is_err(),
                "HMAC signer should reject malformed URL: {bad_url}"
            );
        }

        let mut rng = rand::thread_rng();
        let private_key = RsaPrivateKey::new(&mut rng, 1024).unwrap();
        let pem = private_key
            .to_pkcs8_pem(rsa::pkcs8::LineEnding::LF)
            .unwrap()
            .to_string();

        assert!(
            CloudFrontSignedUrlSigner::from_pem("KID&Injected=1", &pem).is_err(),
            "CloudFront key_pair_id with query delimiter must be rejected"
        );
        let cf = CloudFrontSignedUrlSigner::from_pem("KTEST123", &pem).unwrap();
        for bad_url in [
            "https://cdn.example.com/videos/v1/master.m3u8#frag",
            "https://user:secret@cdn.example.com/videos/v1/master.m3u8",
            "javascript:alert(1)",
        ] {
            assert!(cf.sign_at(bad_url, 1_900_000_000).is_err());
            assert!(cf.sign_prefix_at(bad_url, 1_900_000_000).is_err());
        }
    }
}
