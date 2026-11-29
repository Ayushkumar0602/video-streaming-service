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
        let trimmed = raw_url.trim();
        let parsed = reqwest::Url::parse(trimmed).map_err(|err| {
            CoreError::Validation(format!("invalid URL passed to CloudflareHmacSigner: {err}"))
        })?;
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

    fn is_per_request_signed(&self) -> bool {
        true
    }
}

/// AWS CloudFront canned-policy RSA-SHA1 [`EdgeUrlSigner`] (`Expires`, `Signature`, `Key-Pair-Id`).
#[derive(Clone)]
pub struct CloudFrontSignedUrlSigner {
    key_pair_id: String,
    signing_key: SigningKey<Sha1>,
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
        let key_pair_id = key_pair_id.into();
        if key_pair_id.trim().is_empty() {
            return Err(CoreError::Validation(
                "CloudFront key_pair_id must not be empty".into(),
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
            key_pair_id: key_pair_id.trim().to_string(),
            signing_key: SigningKey::<Sha1>::new(rsa_key),
        })
    }

    pub fn sign_at(&self, raw_url: &str, expires_at_unix: i64) -> CoreResult<String> {
        let trimmed = raw_url.trim();
        let policy = canned_policy(trimmed, expires_at_unix);
        let signature = self.signing_key.sign(policy.as_bytes());
        let encoded_sig = cloudfront_base64(signature.to_bytes().as_ref());
        let sep = if trimmed.contains('?') { '&' } else { '?' };
        Ok(format!(
            "{trimmed}{sep}Expires={expires_at_unix}&Signature={encoded_sig}&Key-Pair-Id={}",
            self.key_pair_id
        ))
    }
}

#[async_trait]
impl EdgeUrlSigner for CloudFrontSignedUrlSigner {
    async fn sign_url(&self, raw_url: &str, expires_in_secs: u64) -> CoreResult<String> {
        let ttl = expires_in_secs.max(1) as i64;
        let exp = Utc::now().timestamp().saturating_add(ttl);
        self.sign_at(raw_url, exp)
    }

    fn is_per_request_signed(&self) -> bool {
        true
    }
}

fn canned_policy(raw_url: &str, expires_at_unix: i64) -> String {
    format!(
        "{{\"Statement\":[{{\"Resource\":\"{raw_url}\",\"Condition\":{{\"DateLessThan\":{{\"AWS:EpochTime\":{expires_at_unix}}}}}}}]}}"
    )
}

fn cloudfront_base64(bytes: &[u8]) -> String {
    BASE64_STANDARD
        .encode(bytes)
        .replace('+', "-")
        .replace('=', "_")
        .replace('/', "~")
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
        EdgeSigningMode::CloudFrontSignedUrl => {
            let key_id = cfg
                .cloudfront_key_pair_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    CoreError::Validation(
                        "storage.cloudfront_key_pair_id is required for cloudfront_signed_url signing"
                            .into(),
                    )
                })?;
            let pem = cfg
                .cloudfront_private_key_pem
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    CoreError::Validation(
                        "storage.cloudfront_private_key_pem is required for cloudfront_signed_url signing"
                            .into(),
                    )
                })?;
            Ok(Arc::new(CloudFrontSignedUrlSigner::from_pem(key_id, pem)?))
        }
        EdgeSigningMode::Auto => {
            if let Some(secret) = cfg
                .edge_hmac_secret
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Ok(Arc::new(CloudflareHmacSigner::new(secret.as_bytes())?));
            }
            if let (Some(key_id), Some(pem)) = (
                cfg.cloudfront_key_pair_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
                cfg.cloudfront_private_key_pem
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
            ) {
                return Ok(Arc::new(CloudFrontSignedUrlSigner::from_pem(key_id, pem)?));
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
        let policy = canned_policy(raw_url, 1_900_000_000);
        let parsed_json: serde_json::Value = serde_json::from_str(&policy).unwrap();
        assert_eq!(parsed_json["Statement"][0]["Resource"], raw_url);
        let parsed_sig = rsa::pkcs1v15::Signature::try_from(sig_bytes.as_slice()).unwrap();
        verifying.verify(policy.as_bytes(), &parsed_sig).unwrap();
    }
}
