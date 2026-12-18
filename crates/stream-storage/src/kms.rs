//! External KMS key-wrapping adapters (`VaultTransitKmsWrapper`, `AwsKmsHttpWrapper`)
//! implementing [`crate::cipher::KmsKeyWrapper`] for [`crate::cipher::EnvelopeSecretCipher`].
//!
//! All outbound HTTP requests use [`crate::ssrf::build_ssrf_safe_http_client`] with redirects
//! disabled and [`validate_https_or_loopback_url`] SSRF/TLS checks (blocking cloud IMDS unconditionally,
//! requiring `https://` for non-loopback hosts, and blocking loopback/RFC1918 unless `allow_private_endpoints = true`).

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use chrono::Utc;
use hmac::{Hmac, Mac};
use reqwest::Client;
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use stream_core::{
    validate_https_or_loopback_url, CoreError, CoreResult, KmsConfig, KmsProviderKind, SecretCipher,
};
use zeroize::{Zeroize, Zeroizing};

use crate::aws_creds::{AwsCredentialChain, ResolvedAwsCredentials};
use crate::cipher::{EnvelopeSecretCipher, GeneratedDataKey, KmsKeyWrapper, ZeroizingDekCache};
use crate::ssrf::build_ssrf_safe_http_client;

const AES_256_KEY_LEN: usize = 32;
type HmacSha256 = Hmac<Sha256>;

struct ZeroizingSecret(String);

impl Drop for ZeroizingSecret {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

/// HashiCorp Vault Transit secrets engine key-wrapping adapter.
///
/// Calls `POST /v1/{mount}/encrypt/{key}` and `POST /v1/{mount}/decrypt/{key}` with
/// `X-Vault-Token` to wrap/unwrap locally generated 256-bit CSPRNG data encryption keys.
pub struct VaultTransitKmsWrapper {
    endpoint: String,
    mount: String,
    key_id: String,
    token: ZeroizingSecret,
    namespace: Option<String>,
    http: Client,
    rng: SystemRandom,
    allow_private_endpoints: bool,
}

impl fmt::Debug for VaultTransitKmsWrapper {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VaultTransitKmsWrapper")
            .field("endpoint", &self.endpoint)
            .field("mount", &self.mount)
            .field("key_id", &self.key_id)
            .field("token", &"[redacted]")
            .field("namespace", &self.namespace)
            .field("allow_private_endpoints", &self.allow_private_endpoints)
            .finish()
    }
}

impl VaultTransitKmsWrapper {
    /// Constructs a [`VaultTransitKmsWrapper`] enforcing SSRF validation on `endpoint`.
    pub fn new(
        endpoint: &str,
        mount: &str,
        key_id: &str,
        token: &str,
        namespace: Option<String>,
        timeout_secs: u64,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let clean_endpoint = endpoint.trim().trim_end_matches('/').to_string();
        if clean_endpoint.is_empty() {
            return Err(CoreError::Validation(
                "Vault Transit kms.endpoint must not be empty".into(),
            ));
        }
        validate_https_or_loopback_url("kms.endpoint", &clean_endpoint, allow_private_endpoints)?;

        let clean_mount = mount.trim().trim_matches('/').to_string();
        if clean_mount.is_empty()
            || clean_mount.contains("..")
            || clean_mount
                .bytes()
                .any(|b| matches!(b, b'?' | b'#' | b'\\' | b'@') || b.is_ascii_control())
            || clean_mount.chars().any(char::is_whitespace)
        {
            return Err(CoreError::Validation(
                "Vault Transit kms.vault_mount contains invalid path characters".into(),
            ));
        }

        let clean_key = key_id.trim().to_string();
        if clean_key.is_empty()
            || clean_key.contains('/')
            || clean_key.contains("..")
            || clean_key
                .bytes()
                .any(|b| matches!(b, b'?' | b'#' | b'\\' | b'@') || b.is_ascii_control())
            || clean_key.chars().any(char::is_whitespace)
        {
            return Err(CoreError::Validation(
                "Vault Transit kms.key_id must be a single non-empty key name".into(),
            ));
        }

        let clean_token = token.trim().to_string();
        if clean_token.is_empty() {
            return Err(CoreError::Validation(
                "Vault Transit token must not be empty (set kms.vault_token or VAULT_TOKEN)".into(),
            ));
        }

        let clean_ns = namespace
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        let timeout = Duration::from_secs(timeout_secs.max(1));
        let http = build_ssrf_safe_http_client(Some(timeout), allow_private_endpoints)?;

        Ok(Self {
            endpoint: clean_endpoint,
            mount: clean_mount,
            key_id: clean_key,
            token: ZeroizingSecret(clean_token),
            namespace: clean_ns,
            http,
            rng: SystemRandom::new(),
            allow_private_endpoints,
        })
    }

    fn post_vault(&self, op: &str, payload: &Value) -> CoreResult<reqwest::RequestBuilder> {
        let url = format!("{}/v1/{}/{op}/{}", self.endpoint, self.mount, self.key_id);
        validate_https_or_loopback_url("kms.endpoint", &url, self.allow_private_endpoints)?;
        let mut req = self
            .http
            .post(url)
            .header("X-Vault-Token", &self.token.0)
            .header("content-type", "application/json");
        if let Some(ref ns) = self.namespace {
            req = req.header("X-Vault-Namespace", ns);
        }
        Ok(req.json(payload))
    }
}

#[async_trait]
impl KmsKeyWrapper for VaultTransitKmsWrapper {
    async fn generate_data_key(&self, _context: &str) -> CoreResult<GeneratedDataKey> {
        let mut plaintext_dek = Zeroizing::new([0u8; AES_256_KEY_LEN]);
        self.rng
            .fill(&mut *plaintext_dek)
            .map_err(|_| CoreError::External("failed to generate CSPRNG DEK".into()))?;

        let plaintext_b64 = Zeroizing::new(BASE64_STANDARD.encode(plaintext_dek.as_slice()));
        let payload = json!({ "plaintext": &*plaintext_b64 });
        let req = self.post_vault("encrypt", &payload)?;

        let resp = req.send().await.map_err(|err| {
            CoreError::External(format!("Vault Transit encrypt request failed: {err}"))
        })?;
        if !resp.status().is_success() {
            let status = resp.status();
            let err_body = resp.text().await.unwrap_or_default();
            return Err(CoreError::External(format!(
                "Vault Transit encrypt returned HTTP {status}: {err_body}"
            )));
        }

        let json_resp: Value = resp.json().await.map_err(|err| {
            CoreError::External(format!(
                "Vault Transit encrypt returned invalid JSON: {err}"
            ))
        })?;
        let ciphertext = json_resp
            .pointer("/data/ciphertext")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                CoreError::External("Vault Transit encrypt response missing data.ciphertext".into())
            })?
            .to_string();

        if ciphertext == *plaintext_b64 || ciphertext.as_bytes() == plaintext_dek.as_slice() {
            return Err(CoreError::External(
                "Vault Transit returned unwrapped DEK".into(),
            ));
        }

        Ok(GeneratedDataKey {
            key_id: format!("vault:{}:{}", self.mount, self.key_id),
            plaintext_dek: *plaintext_dek,
            wrapped_dek: ciphertext.into_bytes(),
        })
    }

    async fn decrypt_data_key(&self, _context: &str, wrapped_dek: &[u8]) -> CoreResult<[u8; 32]> {
        let ciphertext = std::str::from_utf8(wrapped_dek)
            .map_err(|_| {
                CoreError::Validation("Vault Transit wrapped_dek is not valid UTF-8".into())
            })?
            .trim();
        if ciphertext.is_empty() {
            return Err(CoreError::Validation(
                "Vault Transit wrapped_dek must not be empty".into(),
            ));
        }

        let payload = json!({ "ciphertext": ciphertext });
        let req = self.post_vault("decrypt", &payload)?;
        let resp = req.send().await.map_err(|err| {
            CoreError::External(format!("Vault Transit decrypt request failed: {err}"))
        })?;
        if !resp.status().is_success() {
            let status = resp.status();
            let err_body = resp.text().await.unwrap_or_default();
            return Err(CoreError::External(format!(
                "Vault Transit decrypt returned HTTP {status}: {err_body}"
            )));
        }

        let json_resp: Value = resp.json().await.map_err(|err| {
            CoreError::External(format!(
                "Vault Transit decrypt returned invalid JSON: {err}"
            ))
        })?;
        let mut plaintext_b64 = json_resp
            .pointer("/data/plaintext")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                CoreError::External("Vault Transit decrypt response missing data.plaintext".into())
            })?
            .to_string();

        let mut raw = BASE64_STANDARD.decode(&plaintext_b64).map_err(|err| {
            plaintext_b64.zeroize();
            CoreError::External(format!(
                "Vault Transit decrypt invalid base64 plaintext: {err}"
            ))
        })?;
        plaintext_b64.zeroize();

        if raw.len() != AES_256_KEY_LEN {
            let len = raw.len();
            raw.zeroize();
            return Err(CoreError::External(format!(
                "Vault Transit decrypt expected {AES_256_KEY_LEN}-byte DEK, got {len} bytes"
            )));
        }

        let mut dek = [0u8; AES_256_KEY_LEN];
        dek.copy_from_slice(&raw);
        raw.zeroize();
        Ok(dek)
    }
}

/// AWS SigV4 credentials for [`AwsKmsHttpWrapper`].
#[derive(Clone)]
pub struct AwsKmsCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

impl Drop for AwsKmsCredentials {
    fn drop(&mut self) {
        self.secret_access_key.zeroize();
        if let Some(ref mut tok) = self.session_token {
            tok.zeroize();
        }
    }
}

impl fmt::Debug for AwsKmsCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsKmsCredentials")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"[redacted]")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

impl AwsKmsCredentials {
    /// Loads AWS credentials from standard `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` /
    /// optional `AWS_SESSION_TOKEN` environment variables.
    pub fn from_env() -> CoreResult<Self> {
        let access_key_id = std::env::var("AWS_ACCESS_KEY_ID")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                CoreError::Validation(
                    "aws_kms_http requires AWS_ACCESS_KEY_ID environment variable".into(),
                )
            })?;
        let secret_access_key = std::env::var("AWS_SECRET_ACCESS_KEY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                CoreError::Validation(
                    "aws_kms_http requires AWS_SECRET_ACCESS_KEY environment variable".into(),
                )
            })?;
        let session_token = std::env::var("AWS_SESSION_TOKEN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Ok(Self {
            access_key_id,
            secret_access_key,
            session_token,
        })
    }
}

#[derive(Clone, Debug)]
enum AwsKmsCredSource {
    Static(AwsKmsCredentials),
    Chain(AwsCredentialChain),
}

/// Pure-Rust AWS KMS JSON 1.1 HTTP client signed with AWS SigV4 (`kms` service scope).
pub struct AwsKmsHttpWrapper {
    endpoint: String,
    region: String,
    key_id: String,
    creds: AwsKmsCredSource,
    http: Client,
    allow_private_endpoints: bool,
    dek_cache: ZeroizingDekCache,
}

impl fmt::Debug for AwsKmsHttpWrapper {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsKmsHttpWrapper")
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("key_id", &self.key_id)
            .field("creds", &self.creds)
            .field("allow_private_endpoints", &self.allow_private_endpoints)
            .finish()
    }
}

impl AwsKmsHttpWrapper {
    /// Constructs an [`AwsKmsHttpWrapper`] with explicit static credentials targeting `endpoint`
    /// (or `https://kms.{region}.amazonaws.com`).
    pub fn new(
        endpoint: Option<String>,
        region: &str,
        key_id: &str,
        creds: AwsKmsCredentials,
        timeout_secs: u64,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        if creds.access_key_id.trim().is_empty() || creds.secret_access_key.trim().is_empty() {
            return Err(CoreError::Validation(
                "aws_kms_http credentials must not be empty".into(),
            ));
        }
        Self::new_with_source(
            endpoint,
            region,
            key_id,
            AwsKmsCredSource::Static(creds),
            timeout_secs,
            allow_private_endpoints,
        )
    }

    /// Constructs an [`AwsKmsHttpWrapper`] resolving dynamic credentials via [`AwsCredentialChain`]
    /// (static env -> ECS container -> EKS IRSA -> EC2 IMDSv2).
    pub fn from_credential_chain(
        endpoint: Option<String>,
        region: &str,
        key_id: &str,
        chain: AwsCredentialChain,
        timeout_secs: u64,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        Self::new_with_source(
            endpoint,
            region,
            key_id,
            AwsKmsCredSource::Chain(chain),
            timeout_secs,
            allow_private_endpoints,
        )
    }

    fn new_with_source(
        endpoint: Option<String>,
        region: &str,
        key_id: &str,
        creds: AwsKmsCredSource,
        timeout_secs: u64,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let clean_region = region.trim().to_string();
        if clean_region.is_empty() {
            return Err(CoreError::Validation(
                "aws_kms_http region must not be empty".into(),
            ));
        }
        let clean_key = key_id.trim().to_string();
        if clean_key.is_empty() {
            return Err(CoreError::Validation(
                "aws_kms_http key_id must not be empty".into(),
            ));
        }

        let resolved_endpoint = endpoint
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.trim_end_matches('/').to_string())
            .unwrap_or_else(|| format!("https://kms.{clean_region}.amazonaws.com"));

        validate_https_or_loopback_url(
            "kms.endpoint",
            &resolved_endpoint,
            allow_private_endpoints,
        )?;
        let _ = extract_sigv4_endpoint_parts(&resolved_endpoint)?;
        let timeout = Duration::from_secs(timeout_secs.max(1));
        let http = build_ssrf_safe_http_client(Some(timeout), allow_private_endpoints)?;

        Ok(Self {
            endpoint: resolved_endpoint,
            region: clean_region,
            key_id: clean_key,
            creds,
            http,
            allow_private_endpoints,
            dek_cache: ZeroizingDekCache::default_bounded(),
        })
    }

    async fn resolve_creds(&self) -> CoreResult<AwsKmsCredentials> {
        match &self.creds {
            AwsKmsCredSource::Static(c) => Ok(c.clone()),
            AwsKmsCredSource::Chain(chain) => {
                let resolved: ResolvedAwsCredentials =
                    chain.resolve_for_region(&self.region).await?;
                Ok(AwsKmsCredentials {
                    access_key_id: resolved.access_key_id.clone(),
                    secret_access_key: resolved.secret_access_key.clone(),
                    session_token: resolved.session_token.clone(),
                })
            }
        }
    }

    async fn call_kms(&self, amz_target: &str, payload_val: &Value) -> CoreResult<Value> {
        validate_https_or_loopback_url(
            "kms.endpoint",
            &self.endpoint,
            self.allow_private_endpoints,
        )?;
        let payload = serde_json::to_vec(payload_val)
            .map_err(|err| CoreError::External(format!("failed serializing KMS request: {err}")))?;
        let active_creds = self.resolve_creds().await?;

        let (amz_date, authorization) = build_kms_sigv4_headers(
            &active_creds,
            &self.region,
            &self.endpoint,
            amz_target,
            &payload,
        )?;

        let mut builder = self
            .http
            .post(&self.endpoint)
            .header("content-type", "application/x-amz-json-1.1")
            .header("x-amz-target", amz_target)
            .header("x-amz-date", amz_date)
            .header("authorization", authorization);

        if let Some(tok) = active_creds
            .session_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            builder = builder.header("x-amz-security-token", tok);
        }

        let resp =
            builder.body(payload).send().await.map_err(|err| {
                CoreError::External(format!("AWS KMS HTTP request failed: {err}"))
            })?;
        if !resp.status().is_success() {
            let status = resp.status();
            let err_body = resp.text().await.unwrap_or_default();
            return Err(CoreError::External(format!(
                "AWS KMS {amz_target} returned HTTP {status}: {err_body}"
            )));
        }
        resp.json::<Value>().await.map_err(|err| {
            CoreError::External(format!("AWS KMS {amz_target} returned invalid JSON: {err}"))
        })
    }
}

#[async_trait]
impl KmsKeyWrapper for AwsKmsHttpWrapper {
    async fn generate_data_key(&self, context: &str) -> CoreResult<GeneratedDataKey> {
        let req_body = json!({
            "KeyId": self.key_id,
            "KeySpec": "AES_256",
            "EncryptionContext": { "stream_context": context },
        });
        let resp = self
            .call_kms("TrentService.GenerateDataKey", &req_body)
            .await?;

        let mut plaintext_b64 = resp
            .get("Plaintext")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                CoreError::External("AWS KMS GenerateDataKey response missing Plaintext".into())
            })?
            .to_string();
        let mut raw_plain = BASE64_STANDARD.decode(&plaintext_b64).map_err(|err| {
            plaintext_b64.zeroize();
            CoreError::External(format!("AWS KMS GenerateDataKey invalid Plaintext: {err}"))
        })?;
        plaintext_b64.zeroize();

        if raw_plain.len() != AES_256_KEY_LEN {
            let len = raw_plain.len();
            raw_plain.zeroize();
            return Err(CoreError::External(format!(
                "AWS KMS GenerateDataKey expected {AES_256_KEY_LEN}-byte DEK, got {len} bytes"
            )));
        }
        let mut plaintext_dek = [0u8; AES_256_KEY_LEN];
        plaintext_dek.copy_from_slice(&raw_plain);
        raw_plain.zeroize();

        let wrapped_b64 = resp
            .get("CiphertextBlob")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                plaintext_dek.zeroize();
                CoreError::External(
                    "AWS KMS GenerateDataKey response missing CiphertextBlob".into(),
                )
            })?;
        let wrapped_dek = BASE64_STANDARD.decode(wrapped_b64).map_err(|err| {
            plaintext_dek.zeroize();
            CoreError::External(format!(
                "AWS KMS GenerateDataKey invalid CiphertextBlob: {err}"
            ))
        })?;

        if wrapped_dek.is_empty() || wrapped_dek.as_slice() == plaintext_dek.as_slice() {
            plaintext_dek.zeroize();
            return Err(CoreError::External(
                "AWS KMS GenerateDataKey returned invalid/unwrapped CiphertextBlob".into(),
            ));
        }

        let key_id = resp
            .get("KeyId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.key_id)
            .to_string();

        Ok(GeneratedDataKey {
            key_id,
            plaintext_dek,
            wrapped_dek,
        })
    }

    async fn decrypt_data_key(&self, context: &str, wrapped_dek: &[u8]) -> CoreResult<[u8; 32]> {
        if wrapped_dek.is_empty() {
            return Err(CoreError::Validation(
                "AWS KMS wrapped_dek must not be empty".into(),
            ));
        }
        if let Some(cached) = self.dek_cache.get(context, wrapped_dek) {
            return Ok(*cached);
        }
        let req_body = json!({
            "KeyId": self.key_id,
            "CiphertextBlob": BASE64_STANDARD.encode(wrapped_dek),
            "EncryptionContext": { "stream_context": context },
        });
        let resp = self.call_kms("TrentService.Decrypt", &req_body).await?;

        if let Some(resp_key_id) = resp
            .get("KeyId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let expected = self.key_id.trim();
            if !expected.starts_with("alias/") {
                let matches_expected = if expected.starts_with("arn:") {
                    resp_key_id == expected
                } else {
                    resp_key_id == expected || resp_key_id.ends_with(&format!(":key/{expected}"))
                };
                if !matches_expected {
                    return Err(CoreError::External(format!(
                        "AWS KMS Decrypt KeyId mismatch: expected '{expected}', got '{resp_key_id}'"
                    )));
                }
            }
        }

        let mut plaintext_b64 = resp
            .get("Plaintext")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                CoreError::External("AWS KMS Decrypt response missing Plaintext".into())
            })?
            .to_string();
        let mut raw_plain = BASE64_STANDARD.decode(&plaintext_b64).map_err(|err| {
            plaintext_b64.zeroize();
            CoreError::External(format!("AWS KMS Decrypt invalid Plaintext: {err}"))
        })?;
        plaintext_b64.zeroize();

        if raw_plain.len() != AES_256_KEY_LEN {
            let len = raw_plain.len();
            raw_plain.zeroize();
            return Err(CoreError::External(format!(
                "AWS KMS Decrypt expected {AES_256_KEY_LEN}-byte DEK, got {len} bytes"
            )));
        }

        let mut dek = [0u8; AES_256_KEY_LEN];
        dek.copy_from_slice(&raw_plain);
        raw_plain.zeroize();
        self.dek_cache.insert(context, wrapped_dek, dek);
        Ok(dek)
    }
}

/// Builds an [`EnvelopeSecretCipher`] from [`KmsConfig`], returning `Ok(None)` when
/// `cfg.provider == KmsProviderKind::Local`.
pub fn build_kms_secret_cipher(cfg: &KmsConfig) -> CoreResult<Option<Arc<dyn SecretCipher>>> {
    match cfg.provider {
        KmsProviderKind::Local => Ok(None),
        KmsProviderKind::VaultTransit => {
            let endpoint = cfg
                .endpoint
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    CoreError::Validation(
                        "kms.endpoint is required when kms.provider = 'vault_transit'".into(),
                    )
                })?;
            let key_id = cfg
                .key_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    CoreError::Validation(
                        "kms.key_id is required when kms.provider = 'vault_transit'".into(),
                    )
                })?;
            let token = cfg
                .vault_token
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .or_else(|| {
                    std::env::var("VAULT_TOKEN")
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                })
                .ok_or_else(|| {
                    CoreError::Validation(
                        "vault_transit requires kms.vault_token or VAULT_TOKEN environment variable"
                            .into(),
                    )
                })?;
            let wrapper = VaultTransitKmsWrapper::new(
                endpoint,
                &cfg.vault_mount,
                key_id,
                &token,
                cfg.vault_namespace.clone(),
                cfg.timeout_secs,
                cfg.allow_private_endpoints,
            )?;
            Ok(Some(Arc::new(EnvelopeSecretCipher::new(wrapper))))
        }
        KmsProviderKind::AwsKmsHttp => {
            let key_id = cfg
                .key_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    CoreError::Validation(
                        "kms.key_id is required when kms.provider = 'aws_kms_http'".into(),
                    )
                })?;
            let region = cfg
                .aws_region
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .or_else(|| {
                    std::env::var("AWS_REGION")
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                })
                .or_else(|| {
                    std::env::var("AWS_DEFAULT_REGION")
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or_else(|| "us-east-1".to_string());
            let wrapper = match AwsKmsCredentials::from_env() {
                Ok(creds) => AwsKmsHttpWrapper::new(
                    cfg.endpoint.clone(),
                    &region,
                    key_id,
                    creds,
                    cfg.timeout_secs,
                    cfg.allow_private_endpoints,
                )?,
                Err(_) => AwsKmsHttpWrapper::from_credential_chain(
                    cfg.endpoint.clone(),
                    &region,
                    key_id,
                    AwsCredentialChain::new().with_default_region(&region),
                    cfg.timeout_secs,
                    cfg.allow_private_endpoints,
                )?,
            };
            Ok(Some(Arc::new(EnvelopeSecretCipher::new(wrapper))))
        }
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

fn extract_sigv4_endpoint_parts(url: &str) -> CoreResult<(String, String)> {
    let parsed = reqwest::Url::parse(url)
        .map_err(|err| CoreError::Validation(format!("invalid KMS endpoint URL '{url}': {err}")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(CoreError::Validation(format!(
            "KMS endpoint URL must use http or https: '{url}'"
        )));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(CoreError::Validation(format!(
            "aws_kms_http endpoint must not contain query string or fragment: '{url}'"
        )));
    }
    let host_str = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| CoreError::Validation(format!("missing host in '{url}'")))?;
    let host = match parsed.port() {
        Some(port) => format!("{host_str}:{port}"),
        None => host_str.to_string(),
    };
    let canonical_uri = normalize_sigv4_path(parsed.path());
    Ok((host, canonical_uri))
}

fn normalize_sigv4_path(path: &str) -> String {
    if path.is_empty() || path == "/" {
        return "/".to_string();
    }
    let bytes = path.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'%'
            && i + 2 < bytes.len()
            && bytes[i + 1].is_ascii_hexdigit()
            && bytes[i + 2].is_ascii_hexdigit()
        {
            out.push('%');
            out.push((bytes[i + 1] as char).to_ascii_uppercase());
            out.push((bytes[i + 2] as char).to_ascii_uppercase());
            i += 3;
            continue;
        }
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
        i += 1;
    }
    out
}

fn build_kms_sigv4_headers(
    creds: &AwsKmsCredentials,
    region: &str,
    endpoint_url: &str,
    amz_target: &str,
    payload: &[u8],
) -> CoreResult<(String, String)> {
    build_kms_sigv4_headers_at(creds, region, endpoint_url, amz_target, payload, Utc::now())
}

fn build_kms_sigv4_headers_at(
    creds: &AwsKmsCredentials,
    region: &str,
    endpoint_url: &str,
    amz_target: &str,
    payload: &[u8],
    now: chrono::DateTime<Utc>,
) -> CoreResult<(String, String)> {
    let (host, canonical_uri) = extract_sigv4_endpoint_parts(endpoint_url)?;
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();
    let payload_hash = sha256_hex(payload);

    let mut headers = vec![
        ("content-type", "application/x-amz-json-1.1"),
        ("host", host.as_str()),
        ("x-amz-date", amz_date.as_str()),
    ];
    let session_token = creds
        .session_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(tok) = session_token {
        headers.push(("x-amz-security-token", tok));
    }
    headers.push(("x-amz-target", amz_target));
    headers.sort_by(|a, b| a.0.cmp(b.0));

    let canonical_headers: String = headers.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_headers: String = headers
        .iter()
        .map(|(k, _)| *k)
        .collect::<Vec<_>>()
        .join(";");
    let canonical_request =
        format!("POST\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    let scope = format!("{date_stamp}/{}/kms/aws4_request", region.trim());
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );

    let mut root_secret = format!("AWS4{}", creds.secret_access_key.trim()).into_bytes();
    let mut k_date = hmac_sha256(&root_secret, date_stamp.as_bytes());
    root_secret.zeroize();
    let mut k_region = hmac_sha256(&k_date, region.trim().as_bytes());
    k_date.zeroize();
    let mut k_service = hmac_sha256(&k_region, b"kms");
    k_region.zeroize();
    let mut k_signing = hmac_sha256(&k_service, b"aws4_request");
    k_service.zeroize();
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    k_signing.zeroize();

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        creds.access_key_id.trim()
    );
    Ok((amz_date, authorization))
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn extract_sigv4_endpoint_parts_strips_default_ports_preserves_path_and_rejects_query() {
        assert_eq!(
            extract_sigv4_endpoint_parts("https://kms.us-east-1.amazonaws.com:443").unwrap(),
            ("kms.us-east-1.amazonaws.com".to_string(), "/".to_string())
        );
        assert_eq!(
            extract_sigv4_endpoint_parts("https://kms.us-east-1.amazonaws.com:443/prefix").unwrap(),
            (
                "kms.us-east-1.amazonaws.com".to_string(),
                "/prefix".to_string()
            )
        );
        assert_eq!(
            extract_sigv4_endpoint_parts("https://proxy.internal:443/aws-kms").unwrap(),
            ("proxy.internal".to_string(), "/aws-kms".to_string())
        );
        assert_eq!(
            extract_sigv4_endpoint_parts("http://127.0.0.1:80/custom-kms").unwrap(),
            ("127.0.0.1".to_string(), "/custom-kms".to_string())
        );
        assert_eq!(
            extract_sigv4_endpoint_parts("http://127.0.0.1:4566/custom-kms").unwrap(),
            ("127.0.0.1:4566".to_string(), "/custom-kms".to_string())
        );
        assert_eq!(
            extract_sigv4_endpoint_parts("https://[::1]:443/kms").unwrap(),
            ("[::1]".to_string(), "/kms".to_string())
        );
        assert!(extract_sigv4_endpoint_parts("https://proxy.internal/aws-kms?foo=bar").is_err());
    }

    #[test]
    fn build_kms_sigv4_headers_signs_non_root_canonical_path_and_strips_default_port() {
        let creds = AwsKmsCredentials {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            session_token: None,
        };
        let ts = Utc.with_ymd_and_hms(2026, 12, 8, 12, 0, 0).unwrap();
        let payload = br#"{"KeyId":"alias/test"}"#;

        let (amz_date_default_port, auth_default_port) = build_kms_sigv4_headers_at(
            &creds,
            "us-east-1",
            "https://proxy.internal:443/aws-kms",
            "TrentService.GenerateDataKey",
            payload,
            ts,
        )
        .unwrap();
        let (amz_date_implicit_port, auth_implicit_port) = build_kms_sigv4_headers_at(
            &creds,
            "us-east-1",
            "https://proxy.internal/aws-kms",
            "TrentService.GenerateDataKey",
            payload,
            ts,
        )
        .unwrap();
        assert_eq!(amz_date_default_port, "20261208T120000Z");
        assert_eq!(amz_date_default_port, amz_date_implicit_port);
        assert_eq!(
            auth_default_port, auth_implicit_port,
            "explicit :443 and implicit 443 must yield identical SigV4 signature"
        );

        let (_, auth_root) = build_kms_sigv4_headers_at(
            &creds,
            "us-east-1",
            "https://proxy.internal",
            "TrentService.GenerateDataKey",
            payload,
            ts,
        )
        .unwrap();
        assert_ne!(
            auth_implicit_port, auth_root,
            "non-root path /aws-kms must produce distinct canonical SigV4 signature from /"
        );
    }

    #[test]
    fn kms_constructors_reject_non_loopback_http_even_when_allow_private_true() {
        let vault_err = VaultTransitKmsWrapper::new(
            "http://10.0.0.5:8200",
            "transit",
            "k1",
            "tok",
            None,
            5,
            true,
        )
        .unwrap_err();
        assert!(vault_err.to_string().contains("https://"));

        let creds = AwsKmsCredentials {
            access_key_id: "AKIA".into(),
            secret_access_key: "SECRET".into(),
            session_token: None,
        };
        let aws_err = AwsKmsHttpWrapper::new(
            Some("http://10.0.0.5:4566".into()),
            "us-east-1",
            "alias/test",
            creds,
            5,
            true,
        )
        .unwrap_err();
        assert!(aws_err.to_string().contains("https://"));
    }
}
