//! Multi-cloud [`StorageProviderFactory`] + URL presigners for Azure Blob SAS and GCS V4.
//!
//! Keeps cloud-vendor construction isolated inside `stream-storage` while exposing the
//! uniform [`stream_core::StorageBackend`] contract (Liskov Substitution Principle).

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use hmac::{Hmac, Mac};
#[cfg(any(feature = "azblob", feature = "gcs"))]
use opendal::layers::{LoggingLayer, RetryLayer};
#[cfg(feature = "azblob")]
use opendal::services::Azblob;
#[cfg(feature = "gcs")]
use opendal::services::Gcs;
#[cfg(any(feature = "azblob", feature = "gcs"))]
use opendal::OperationContext;
use opendal::Operator;
use rsa::pkcs1v15::SigningKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::signature::{SignatureEncoding, Signer};
use rsa::RsaPrivateKey;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use stream_core::StorageBackendKind;
use stream_core::{
    validate_webhook_target_url, CompletedPartSpec, CoreError, CoreResult, PresignedUploadTarget,
    SignedPartTarget, StorageConfig, StorageProfileInput,
};
use zeroize::Zeroize;

#[cfg(any(feature = "azblob", feature = "gcs"))]
use crate::map_opendal_err;
use crate::ssrf::build_ssrf_safe_http_client;
#[cfg(any(feature = "azblob", feature = "gcs"))]
use crate::ssrf::build_ssrf_safe_http_transporter;
#[cfg(any(feature = "azblob", feature = "gcs"))]
use crate::upload::UploadCoordinator;
use crate::OpenDalStorage;

type HmacSha256 = Hmac<Sha256>;

/// Provider-specific presigner abstraction for backends whose OpenDAL service lacks
/// native presigning or requires custom SharedKey / RSA-V4 query parameters.
#[async_trait]
pub trait CustomObjectPresigner: Send + Sync + fmt::Debug {
    async fn presign_put(
        &self,
        key: &str,
        expires_in_secs: u64,
    ) -> CoreResult<PresignedUploadTarget>;

    async fn presign_get(&self, key: &str, expires_in_secs: u64) -> CoreResult<String>;

    async fn init_multipart_upload(
        &self,
        _key: &str,
        _content_type: Option<&str>,
    ) -> CoreResult<Option<String>> {
        Ok(None)
    }

    async fn presign_upload_part(
        &self,
        _key: &str,
        _multipart_upload_id: &str,
        _part_number: u32,
        _content_length: Option<u64>,
        _expires_in_secs: u64,
    ) -> CoreResult<Option<SignedPartTarget>> {
        Ok(None)
    }

    async fn complete_multipart_upload(
        &self,
        _key: &str,
        _multipart_upload_id: &str,
        _parts: &[CompletedPartSpec],
    ) -> CoreResult<()> {
        Err(CoreError::Validation(
            "multipart_presigned is not supported by this storage signer".into(),
        ))
    }

    async fn abort_multipart_upload_by_key(
        &self,
        _key: &str,
        _multipart_upload_id: &str,
    ) -> CoreResult<()> {
        Ok(())
    }
}

/// Azure Blob Storage SharedKey SAS signer (`sv=2022-11-02`, HMAC-SHA256).
#[derive(Clone)]
pub struct AzureBlobSasSigner {
    endpoint: String,
    container: String,
    account_name: String,
    account_key: Vec<u8>,
    allow_private_endpoints: bool,
    http_client: reqwest::Client,
}

impl Drop for AzureBlobSasSigner {
    fn drop(&mut self) {
        self.account_key.zeroize();
    }
}

impl fmt::Debug for AzureBlobSasSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AzureBlobSasSigner")
            .field("endpoint", &self.endpoint)
            .field("container", &self.container)
            .field("account_name", &self.account_name)
            .field("account_key", &"[redacted]")
            .finish()
    }
}

impl AzureBlobSasSigner {
    pub fn new(
        endpoint: impl Into<String>,
        container: impl Into<String>,
        account_name: impl Into<String>,
        account_key_b64: &str,
    ) -> CoreResult<Self> {
        let key = BASE64_STANDARD
            .decode(account_key_b64.trim())
            .map_err(|err| {
                CoreError::Validation(format!("invalid base64 Azure account_key: {err}"))
            })?;
        if key.is_empty() {
            return Err(CoreError::Validation(
                "Azure account_key must decode to non-empty bytes".into(),
            ));
        }
        let http_client =
            build_ssrf_safe_http_client(Some(std::time::Duration::from_secs(30)), false)?;
        Ok(Self {
            endpoint: endpoint.into().trim_end_matches('/').to_string(),
            container: container.into().trim_matches('/').to_string(),
            account_name: account_name.into().trim().to_string(),
            account_key: key,
            allow_private_endpoints: false,
            http_client,
        })
    }

    pub fn with_allow_private_endpoints(mut self, allow: bool) -> Self {
        if let Ok(client) =
            build_ssrf_safe_http_client(Some(std::time::Duration::from_secs(30)), allow)
        {
            self.http_client = client;
        }
        self.allow_private_endpoints = allow;
        self
    }

    pub fn build_sas_string_to_sign(
        &self,
        key: &str,
        permissions: &str,
        now: DateTime<Utc>,
        expires_in_secs: u64,
    ) -> (String, String, String, String, String) {
        let ttl = expires_in_secs.max(1) as i64;
        let start = (now - ChronoDuration::seconds(30))
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string();
        let expiry = (now + ChronoDuration::seconds(ttl))
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string();
        let protocol = if self.endpoint.starts_with("http://") {
            "https,http"
        } else {
            "https"
        }
        .to_string();
        let clean_key = key.trim_start_matches('/').to_string();
        let canonicalized_resource = format!(
            "/blob/{}/{}/{}",
            self.account_name, self.container, clean_key
        );
        let sv = "2022-11-02";
        // Canonical string-to-sign for Blob Service SAS (`sv=2022-11-02`, resource `b`, 15 `\n` separators).
        let string_to_sign = format!(
            "{permissions}\n{start}\n{expiry}\n{canonicalized_resource}\n\n\n{protocol}\n{sv}\nb\n\n\n\n\n\n\n"
        );
        (string_to_sign, start, expiry, protocol, clean_key)
    }

    pub fn sign_sas(
        &self,
        key: &str,
        permissions: &str,
        now: DateTime<Utc>,
        expires_in_secs: u64,
    ) -> CoreResult<String> {
        let sv = "2022-11-02";
        let (string_to_sign, start, expiry, protocol, clean_key) =
            self.build_sas_string_to_sign(key, permissions, now, expires_in_secs);
        let mut mac = HmacSha256::new_from_slice(&self.account_key)
            .map_err(|_| CoreError::External("invalid Azure SharedKey length".into()))?;
        mac.update(string_to_sign.as_bytes());
        let sig = BASE64_STANDARD.encode(mac.finalize().into_bytes());

        let base = format!(
            "{}/{}/{}",
            self.endpoint,
            self.container,
            encode_uri_path(&clean_key)
        );
        let query = form_urlencoded(&[
            ("sv", sv),
            ("st", &start),
            ("se", &expiry),
            ("sr", "b"),
            ("sp", permissions),
            ("spr", &protocol),
            ("sig", &sig),
        ]);
        Ok(format!("{base}?{query}"))
    }
}

#[async_trait]
impl CustomObjectPresigner for AzureBlobSasSigner {
    async fn presign_put(
        &self,
        key: &str,
        expires_in_secs: u64,
    ) -> CoreResult<PresignedUploadTarget> {
        let url = self.sign_sas(key, "cw", Utc::now(), expires_in_secs)?;
        Ok(PresignedUploadTarget {
            method: "PUT".to_string(),
            url,
            headers: vec![("x-ms-blob-type".to_string(), "BlockBlob".to_string())],
        })
    }

    async fn presign_get(&self, key: &str, expires_in_secs: u64) -> CoreResult<String> {
        self.sign_sas(key, "r", Utc::now(), expires_in_secs)
    }

    async fn init_multipart_upload(
        &self,
        _key: &str,
        _content_type: Option<&str>,
    ) -> CoreResult<Option<String>> {
        let raw = stream_core::new_id().replace('-', "");
        Ok(Some(format!("azblob:{raw}")))
    }

    async fn presign_upload_part(
        &self,
        key: &str,
        multipart_upload_id: &str,
        part_number: u32,
        content_length: Option<u64>,
        expires_in_secs: u64,
    ) -> CoreResult<Option<SignedPartTarget>> {
        let block_id = crate::multipart::azblob_block_id(multipart_upload_id, part_number)?;
        let ttl = expires_in_secs.max(1);
        let sas_url = self.sign_sas(key, "cw", Utc::now(), ttl)?;
        let url = format!(
            "{sas_url}&comp=block&blockid={}",
            pct_encode(&block_id, true)
        );
        let mut headers = std::collections::BTreeMap::new();
        if let Some(len) = content_length {
            headers.insert("Content-Length".to_string(), len.to_string());
        }
        Ok(Some(SignedPartTarget {
            part_number,
            method: "PUT".to_string(),
            url,
            headers,
            expires_in_secs: ttl,
        }))
    }

    async fn complete_multipart_upload(
        &self,
        key: &str,
        multipart_upload_id: &str,
        parts: &[CompletedPartSpec],
    ) -> CoreResult<()> {
        let xml =
            crate::multipart::build_azblob_block_list_xml_with_upload(multipart_upload_id, parts)?;
        let sas_url = self.sign_sas(key, "cw", Utc::now(), 300)?;
        let commit_url = format!("{sas_url}&comp=blocklist");
        let resp = self
            .http_client
            .put(commit_url)
            .header("Content-Type", "application/xml")
            .body(xml)
            .send()
            .await
            .map_err(|err| CoreError::Storage(format!("Azure PutBlockList failed: {err}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(CoreError::Storage(format!(
                "Azure PutBlockList returned HTTP {}: {body}",
                status.as_u16()
            )));
        }
        Ok(())
    }
}

/// GCS XML API V4 Signed URL signer (`GOOG4-RSA-SHA256`) using a Service Account JSON key.
#[derive(Clone)]
pub struct GcsV4SignedUrlSigner {
    endpoint: String,
    bucket: String,
    client_email: String,
    signing_key: SigningKey<Sha256>,
}

impl fmt::Debug for GcsV4SignedUrlSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GcsV4SignedUrlSigner")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("client_email", &self.client_email)
            .field("signing_key", &"[redacted]")
            .finish()
    }
}

#[derive(Deserialize)]
struct GcsServiceAccountJson {
    client_email: String,
    private_key: String,
}

impl GcsV4SignedUrlSigner {
    pub fn from_service_account_json(
        endpoint: impl Into<String>,
        bucket: impl Into<String>,
        sa_json: &str,
    ) -> CoreResult<Self> {
        let mut parsed: GcsServiceAccountJson = serde_json::from_str(sa_json).map_err(|err| {
            CoreError::Validation(format!("invalid GCS service account JSON: {err}"))
        })?;
        if parsed.client_email.trim().is_empty() {
            parsed.private_key.zeroize();
            return Err(CoreError::Validation(
                "GCS service account JSON missing client_email".into(),
            ));
        }
        let rsa_res = RsaPrivateKey::from_pkcs8_pem(parsed.private_key.trim());
        parsed.private_key.zeroize();
        let rsa_key = rsa_res.map_err(|err| {
            CoreError::Validation(format!(
                "invalid GCS service account private_key PEM: {err}"
            ))
        })?;
        Ok(Self {
            endpoint: endpoint.into().trim_end_matches('/').to_string(),
            bucket: bucket.into().trim_matches('/').to_string(),
            client_email: parsed.client_email.trim().to_string(),
            signing_key: SigningKey::<Sha256>::new(rsa_key),
        })
    }

    pub fn sign_v4(
        &self,
        method: &str,
        key: &str,
        now: DateTime<Utc>,
        expires_in_secs: u64,
    ) -> CoreResult<String> {
        let ttl = expires_in_secs.clamp(1, 604_800);
        let parsed_ep = reqwest::Url::parse(&self.endpoint).map_err(|err| {
            CoreError::Validation(format!("invalid GCS endpoint '{}': {err}", self.endpoint))
        })?;
        let host_header = match parsed_ep.port() {
            Some(port) => format!(
                "{}:{port}",
                parsed_ep.host_str().unwrap_or("storage.googleapis.com")
            ),
            None => parsed_ep
                .host_str()
                .unwrap_or("storage.googleapis.com")
                .to_string(),
        };
        let ep_path = parsed_ep.path().trim_end_matches('/');
        let clean_key = key.trim_start_matches('/');
        let canonical_uri = format!("{ep_path}/{}/{}", self.bucket, encode_uri_path(clean_key));

        let datestamp = now.format("%Y%m%d").to_string();
        let timestamp = now.format("%Y%m%dT%H%M%SZ").to_string();
        let credential_scope = format!("{datestamp}/auto/storage/goog4_request");
        let credential = format!("{}/{credential_scope}", self.client_email);
        let ttl_str = ttl.to_string();

        let canonical_query = form_urlencoded(&[
            ("X-Goog-Algorithm", "GOOG4-RSA-SHA256"),
            ("X-Goog-Credential", &credential),
            ("X-Goog-Date", &timestamp),
            ("X-Goog-Expires", &ttl_str),
            ("X-Goog-SignedHeaders", "host"),
        ]);
        let canonical_request = format!(
            "{method}\n{canonical_uri}\n{canonical_query}\nhost:{host_header}\n\nhost\nUNSIGNED-PAYLOAD"
        );
        let req_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
        let string_to_sign =
            format!("GOOG4-RSA-SHA256\n{timestamp}\n{credential_scope}\n{req_hash}");
        let sig = hex::encode(self.signing_key.sign(string_to_sign.as_bytes()).to_bytes());
        Ok(format!(
            "{}/{}/{}?{canonical_query}&X-Goog-Signature={sig}",
            self.endpoint,
            self.bucket,
            encode_uri_path(clean_key)
        ))
    }
}

#[async_trait]
impl CustomObjectPresigner for GcsV4SignedUrlSigner {
    async fn presign_put(
        &self,
        key: &str,
        expires_in_secs: u64,
    ) -> CoreResult<PresignedUploadTarget> {
        let url = self.sign_v4("PUT", key, Utc::now(), expires_in_secs)?;
        Ok(PresignedUploadTarget {
            method: "PUT".to_string(),
            url,
            headers: Vec::new(),
        })
    }

    async fn presign_get(&self, key: &str, expires_in_secs: u64) -> CoreResult<String> {
        self.sign_v4("GET", key, Utc::now(), expires_in_secs)
    }
}

/// Unified multi-cloud factory building [`OpenDalStorage`] instances from config or cluster profiles.
pub struct StorageProviderFactory;

impl StorageProviderFactory {
    /// Builds an [`OpenDalStorage`] backend from normalized provider credentials.
    #[allow(clippy::too_many_arguments)]
    pub fn build_profile_backend(
        provider: &str,
        bucket: &str,
        region: &str,
        endpoint: &str,
        access_key_id: &str,
        secret: &str,
        public_base_url: Option<&str>,
        allow_private_endpoints: bool,
    ) -> CoreResult<OpenDalStorage> {
        match provider.trim().to_ascii_lowercase().as_str() {
            "s3" | "r2" => OpenDalStorage::from_s3_credentials_with_options(
                bucket,
                region,
                endpoint,
                access_key_id,
                secret,
                public_base_url,
                allow_private_endpoints,
            ),
            "azblob" => OpenDalStorage::from_azblob_credentials_with_options(
                bucket,
                endpoint,
                access_key_id,
                secret,
                public_base_url,
                allow_private_endpoints,
            ),
            "gcs" => OpenDalStorage::from_gcs_credentials_with_options(
                bucket,
                endpoint,
                secret,
                public_base_url,
                allow_private_endpoints,
            ),
            other => Err(CoreError::Validation(format!(
                "unsupported storage provider '{other}'"
            ))),
        }
    }
}

/// Validates and defaults [`StorageProfileInput`] endpoint & region cleanly across `r2`/`s3`/`azblob`/`gcs`.
pub(crate) fn default_endpoint_and_region(
    input: &StorageProfileInput,
    account_id: Option<&str>,
    allow_private_endpoints: bool,
) -> CoreResult<(String, String)> {
    let provider = input.provider.trim().to_ascii_lowercase();
    let ep = input.endpoint.trim();
    let endpoint = if !ep.is_empty() {
        ep.trim_end_matches('/').to_string()
    } else {
        match provider.as_str() {
            "r2" => {
                let acct = account_id.ok_or_else(|| {
                    CoreError::Validation("provide either endpoint URL or account_id for R2".into())
                })?;
                format!("https://{acct}.r2.cloudflarestorage.com")
            }
            "azblob" => {
                let acct = input.access_key_id.trim();
                if acct.is_empty() {
                    return Err(CoreError::Validation(
                        "provide Azure endpoint URL or account name in access_key_id".into(),
                    ));
                }
                format!("https://{acct}.blob.core.windows.net")
            }
            "gcs" => "https://storage.googleapis.com".to_string(),
            _ => {
                let region = input.region.trim();
                if region.is_empty() {
                    "https://s3.us-east-1.amazonaws.com".to_string()
                } else {
                    format!("https://s3.{region}.amazonaws.com")
                }
            }
        }
    };
    validate_webhook_target_url("profile.endpoint", &endpoint, allow_private_endpoints)?;
    if !allow_private_endpoints && !endpoint.starts_with("https://") {
        return Err(CoreError::Validation(
            "storage profile endpoint must start with 'https://'".into(),
        ));
    }

    let region = {
        let r = input.region.trim();
        if r.is_empty() {
            match provider.as_str() {
                "r2" | "gcs" => "auto".to_string(),
                "azblob" => "global".to_string(),
                _ => "us-east-1".to_string(),
            }
        } else {
            r.to_string()
        }
    };
    Ok((endpoint, region))
}

#[allow(dead_code)]
fn env_non_empty_storage(var: &str) -> Option<String> {
    std::env::var(var)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

#[allow(dead_code)]
fn resolve_azblob_env_creds(
    endpoint_opt: Option<&str>,
) -> (Option<String>, Option<String>, Option<String>) {
    let account_name = env_non_empty_storage("AZURE_STORAGE_ACCOUNT_NAME")
        .or_else(|| env_non_empty_storage("AZURE_STORAGE_ACCOUNT"))
        .or_else(|| env_non_empty_storage("AZBLOB_ACCOUNT_NAME"))
        .or_else(|| {
            endpoint_opt.and_then(|ep| {
                reqwest::Url::parse(ep).ok().and_then(|u| {
                    u.host_str()
                        .and_then(|h| h.strip_suffix(".blob.core.windows.net"))
                        .filter(|s| !s.is_empty() && !s.contains('.'))
                        .map(ToOwned::to_owned)
                })
            })
        });
    let account_key = env_non_empty_storage("AZURE_STORAGE_ACCOUNT_KEY")
        .or_else(|| env_non_empty_storage("AZURE_STORAGE_ACCESS_KEY"))
        .or_else(|| env_non_empty_storage("AZURE_STORAGE_MASTER_KEY"))
        .or_else(|| env_non_empty_storage("AZBLOB_ACCOUNT_KEY"));
    let sas_token = env_non_empty_storage("AZURE_STORAGE_SAS_TOKEN")
        .or_else(|| env_non_empty_storage("AZURE_STORAGE_SAS_KEY"));
    (account_name, account_key, sas_token)
}

#[cfg(feature = "azblob")]
pub(crate) fn build_azblob_operator_from_config(cfg: &StorageConfig) -> CoreResult<Operator> {
    let bucket = cfg
        .s3_bucket
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            CoreError::Validation(
                "storage.s3_bucket (Azure container) must be non-empty when backend is 'azblob'"
                    .into(),
            )
        })?;
    let ep_opt = cfg
        .s3_endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.trim_end_matches('/').to_string());
    let (account_name, account_key, sas_token) = resolve_azblob_env_creds(ep_opt.as_deref());
    let resolved_ep = ep_opt.or_else(|| {
        account_name
            .as_deref()
            .map(|acct| format!("https://{acct}.blob.core.windows.net"))
    });

    let mut builder = Azblob::default().container(bucket);
    if let Some(ref ep) = resolved_ep {
        validate_webhook_target_url("azblob.endpoint", ep, cfg.allow_private_endpoints)?;
        builder = builder.endpoint(ep);
    }
    if let Some(ref acct) = account_name {
        builder = builder.account_name(acct);
    }
    if let Some(ref key) = account_key {
        builder = builder.account_key(key);
    } else if let Some(ref sas) = sas_token {
        builder = builder.sas_token(sas);
    }
    Operator::new(builder).map_err(map_opendal_err)
}

#[cfg(not(feature = "azblob"))]
pub(crate) fn build_azblob_operator_from_config(_cfg: &StorageConfig) -> CoreResult<Operator> {
    Err(CoreError::Validation(
        "Azure Blob backend requested, but the 'azblob' Cargo feature is disabled".into(),
    ))
}

#[cfg(feature = "gcs")]
pub(crate) fn build_gcs_operator_from_config(cfg: &StorageConfig) -> CoreResult<Operator> {
    let bucket = cfg
        .s3_bucket
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            CoreError::Validation(
                "storage.s3_bucket (GCS bucket) must be non-empty when backend is 'gcs'".into(),
            )
        })?;
    let mut builder = Gcs::default().bucket(bucket);
    if let Some(ep) = cfg
        .s3_endpoint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let clean_ep = ep.trim_end_matches('/');
        validate_webhook_target_url("gcs.endpoint", clean_ep, cfg.allow_private_endpoints)?;
        builder = builder.endpoint(clean_ep);
    }
    if let Some(sa_json) = env_non_empty_storage("GOOGLE_SERVICE_ACCOUNT_KEY")
        .or_else(|| env_non_empty_storage("GCS_SERVICE_ACCOUNT_JSON"))
    {
        builder = builder.credential(&sa_json);
    } else if let Some(sa_path) = env_non_empty_storage("GOOGLE_APPLICATION_CREDENTIALS")
        .or_else(|| env_non_empty_storage("GOOGLE_SERVICE_ACCOUNT_PATH"))
    {
        builder = builder.credential_path(&sa_path);
    }
    if let Some(token) =
        env_non_empty_storage("GOOGLE_OAUTH2_TOKEN").or_else(|| env_non_empty_storage("GCS_TOKEN"))
    {
        builder = builder.token(token);
    }
    Operator::new(builder).map_err(map_opendal_err)
}

#[cfg(not(feature = "gcs"))]
pub(crate) fn build_gcs_operator_from_config(_cfg: &StorageConfig) -> CoreResult<Operator> {
    Err(CoreError::Validation(
        "GCS backend requested, but the 'gcs' Cargo feature is disabled".into(),
    ))
}

pub(crate) fn build_custom_presigner_from_config(
    cfg: &StorageConfig,
) -> CoreResult<Option<Arc<dyn CustomObjectPresigner>>> {
    #[allow(unused_variables)]
    let Some(bucket) = cfg
        .s3_bucket
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Ok(None);
    };
    match cfg.backend {
        StorageBackendKind::Azblob => {
            #[cfg(feature = "azblob")]
            {
                let ep_opt = cfg
                    .s3_endpoint
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| s.trim_end_matches('/').to_string());
                let (account_name, account_key, _) = resolve_azblob_env_creds(ep_opt.as_deref());
                let resolved_ep = ep_opt.or_else(|| {
                    account_name
                        .as_deref()
                        .map(|acct| format!("https://{acct}.blob.core.windows.net"))
                });
                if let (Some(ep), Some(acct), Some(key)) = (resolved_ep, account_name, account_key)
                {
                    let signer = AzureBlobSasSigner::new(ep, bucket, acct, &key)?
                        .with_allow_private_endpoints(cfg.allow_private_endpoints);
                    return Ok(Some(Arc::new(signer)));
                }
            }
            Ok(None)
        }
        StorageBackendKind::Gcs => {
            #[cfg(feature = "gcs")]
            {
                let endpoint = cfg
                    .s3_endpoint
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(|s| s.trim_end_matches('/').to_string())
                    .unwrap_or_else(|| "https://storage.googleapis.com".to_string());
                let sa_json = env_non_empty_storage("GOOGLE_SERVICE_ACCOUNT_KEY")
                    .or_else(|| env_non_empty_storage("GCS_SERVICE_ACCOUNT_JSON"))
                    .or_else(|| {
                        env_non_empty_storage("GOOGLE_APPLICATION_CREDENTIALS")
                            .or_else(|| env_non_empty_storage("GOOGLE_SERVICE_ACCOUNT_PATH"))
                            .and_then(|path| std::fs::read_to_string(path).ok())
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                    })
                    .map(zeroize::Zeroizing::new);
                if let Some(sa_json) = sa_json {
                    let signer = GcsV4SignedUrlSigner::from_service_account_json(
                        endpoint,
                        bucket,
                        sa_json.as_str(),
                    )?;
                    return Ok(Some(Arc::new(signer)));
                }
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

impl OpenDalStorage {
    /// Builds an Azure Blob [`OpenDalStorage`] instance with SharedKey HMAC SAS presigning.
    #[cfg(feature = "azblob")]
    pub fn from_azblob_credentials_with_options(
        container: &str,
        endpoint: &str,
        account_name: &str,
        account_key: &str,
        public_base_url: Option<&str>,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let container = container.trim();
        let endpoint = endpoint.trim().trim_end_matches('/');
        let account_name = account_name.trim();
        let account_key = account_key.trim();
        if container.is_empty()
            || endpoint.is_empty()
            || account_name.is_empty()
            || account_key.is_empty()
        {
            return Err(CoreError::Validation(
                "azblob requires non-empty container, endpoint, account_name, and account_key"
                    .into(),
            ));
        }
        validate_webhook_target_url("azblob.endpoint", endpoint, allow_private_endpoints)?;

        let builder = Azblob::default()
            .container(container)
            .endpoint(endpoint)
            .account_name(account_name)
            .account_key(account_key);

        let transport = build_ssrf_safe_http_transporter(None, allow_private_endpoints)?;
        let base_op = Operator::new(builder)
            .map_err(map_opendal_err)?
            .with_context(OperationContext::new().with_http_transport(transport));
        let op = base_op
            .layer(LoggingLayer::default())
            .layer(RetryLayer::default());
        let upload = UploadCoordinator::new(StorageBackendKind::Azblob, op.clone(), None)?;
        let presigner: Arc<dyn CustomObjectPresigner> = Arc::new(
            AzureBlobSasSigner::new(endpoint, container, account_name, account_key)?
                .with_allow_private_endpoints(allow_private_endpoints),
        );
        Ok(Self {
            op,
            local_root: None,
            backend: StorageBackendKind::Azblob,
            public_base_url: clean_public_base_url(public_base_url),
            upload,
            custom_presigner: Some(presigner),
            s3_multipart: None,
        })
    }

    #[cfg(not(feature = "azblob"))]
    pub fn from_azblob_credentials_with_options(
        _container: &str,
        _endpoint: &str,
        _account_name: &str,
        _account_key: &str,
        _public_base_url: Option<&str>,
        _allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        Err(CoreError::Validation(
            "Azure Blob backend requested, but the 'azblob' Cargo feature is disabled".into(),
        ))
    }

    /// Builds a Google Cloud Storage [`OpenDalStorage`] instance from a Service Account JSON key
    /// (with SSRF protection and GCS V4 RSA signed URL generation).
    #[cfg(feature = "gcs")]
    pub fn from_gcs_credentials_with_options(
        bucket: &str,
        endpoint: &str,
        service_account_json: &str,
        public_base_url: Option<&str>,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let bucket = bucket.trim();
        let endpoint = endpoint.trim().trim_end_matches('/');
        let sa_json = service_account_json.trim();
        if bucket.is_empty() || endpoint.is_empty() || sa_json.is_empty() {
            return Err(CoreError::Validation(
                "gcs requires non-empty bucket, endpoint, and service account JSON".into(),
            ));
        }
        validate_webhook_target_url("gcs.endpoint", endpoint, allow_private_endpoints)?;
        let presigner: Arc<dyn CustomObjectPresigner> = Arc::new(
            GcsV4SignedUrlSigner::from_service_account_json(endpoint, bucket, sa_json)?,
        );

        let mut builder = Gcs::default()
            .bucket(bucket)
            .endpoint(endpoint)
            .credential(sa_json)
            .disable_config_load()
            .disable_vm_metadata();
        if endpoint.starts_with("http://") {
            // Local mock / emulator mode where no real Google OAuth token endpoint is reachable:
            // let OpenDAL perform requests cleanly without real OAuth roundtrip if bearer token is supplied,
            // otherwise OpenDAL uses the SA JSON directly against real GCS OAuth2.
            let _ = &mut builder;
        }

        let transport = build_ssrf_safe_http_transporter(None, allow_private_endpoints)?;
        let base_op = Operator::new(builder)
            .map_err(map_opendal_err)?
            .with_context(OperationContext::new().with_http_transport(transport));
        let op = base_op
            .layer(LoggingLayer::default())
            .layer(RetryLayer::default());
        let upload = UploadCoordinator::new(StorageBackendKind::Gcs, op.clone(), None)?;
        Ok(Self {
            op,
            local_root: None,
            backend: StorageBackendKind::Gcs,
            public_base_url: clean_public_base_url(public_base_url),
            upload,
            custom_presigner: Some(presigner),
            s3_multipart: None,
        })
    }

    #[cfg(not(feature = "gcs"))]
    pub fn from_gcs_credentials_with_options(
        _bucket: &str,
        _endpoint: &str,
        _service_account_json: &str,
        _public_base_url: Option<&str>,
        _allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        Err(CoreError::Validation(
            "GCS backend requested, but the 'gcs' Cargo feature is disabled".into(),
        ))
    }
}

#[cfg(any(feature = "azblob", feature = "gcs"))]
fn clean_public_base_url(public_base_url: Option<&str>) -> Option<String> {
    public_base_url
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.trim_end_matches('/').to_string())
}

fn encode_uri_path(path: &str) -> String {
    path.split('/')
        .map(|seg| pct_encode(seg, false))
        .collect::<Vec<_>>()
        .join("/")
}

fn form_urlencoded(pairs: &[(&str, &str)]) -> String {
    pairs
        .iter()
        .map(|(k, v)| format!("{}={}", pct_encode(k, true), pct_encode(v, true)))
        .collect::<Vec<_>>()
        .join("&")
}

pub(crate) fn pct_encode(input: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        let unreserved = b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'_' | b'.' | b'~')
            || (!encode_slash && b == b'/');
        if unreserved {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use rsa::pkcs8::EncodePrivateKey;

    #[test]
    fn azblob_sas_signer_produces_valid_sharedkey_urls() {
        let key_b64 = BASE64_STANDARD.encode(b"0123456789abcdef0123456789abcdef");
        let signer = AzureBlobSasSigner::new(
            "https://acct1.blob.core.windows.net",
            "media-bucket",
            "acct1",
            &key_b64,
        )
        .unwrap();
        let now = DateTime::parse_from_rfc3339("2026-11-30T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let url = signer
            .sign_sas("videos/v1/master.m3u8", "r", now, 600)
            .unwrap();
        assert!(url.starts_with(
            "https://acct1.blob.core.windows.net/media-bucket/videos/v1/master.m3u8?sv=2022-11-02"
        ));
        assert!(url.contains("&sr=b&sp=r&"));
        assert!(url.contains("&sig="));

        // Verify exact sv=2022-11-02 canonical string-to-sign (15 `\n` separators) and HMAC signature.
        let (sts, start, expiry, protocol, clean_key) =
            signer.build_sas_string_to_sign("videos/v1/master.m3u8", "r", now, 600);
        assert_eq!(clean_key, "videos/v1/master.m3u8");
        assert_eq!(sts.matches('\n').count(), 15);
        assert_eq!(
            sts,
            format!(
                "r\n{start}\n{expiry}\n/blob/acct1/media-bucket/videos/v1/master.m3u8\n\n\n{protocol}\n2022-11-02\nb\n\n\n\n\n\n\n"
            )
        );
        let mut mac = HmacSha256::new_from_slice(b"0123456789abcdef0123456789abcdef").unwrap();
        mac.update(sts.as_bytes());
        let expected_sig = pct_encode(&BASE64_STANDARD.encode(mac.finalize().into_bytes()), true);
        assert!(url.ends_with(&format!("&sig={expected_sig}")));
    }

    #[test]
    fn gcs_v4_signer_produces_valid_signed_urls() {
        let mut rng = rand::thread_rng();
        let priv_key = RsaPrivateKey::new(&mut rng, 2048).unwrap();
        let pem = priv_key
            .to_pkcs8_pem(rsa::pkcs8::LineEnding::LF)
            .unwrap()
            .to_string();
        let sa_json = serde_json::json!({
            "client_email": "signer@proj.iam.gserviceaccount.com",
            "private_key": pem,
        })
        .to_string();
        let signer = GcsV4SignedUrlSigner::from_service_account_json(
            "https://storage.googleapis.com",
            "gcs-bucket",
            &sa_json,
        )
        .unwrap();
        let now = DateTime::parse_from_rfc3339("2026-11-30T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let url = signer
            .sign_v4("GET", "videos/v1/720p/init.mp4", now, 900)
            .unwrap();
        assert!(url.starts_with(
            "https://storage.googleapis.com/gcs-bucket/videos/v1/720p/init.mp4?X-Goog-Algorithm=GOOG4-RSA-SHA256"
        ));
        assert!(url.contains("X-Goog-SignedHeaders=host"));
        assert!(url.contains("X-Goog-Signature="));
    }

    #[tokio::test]
    async fn azblob_multipart_uses_unique_upload_prefixes_for_block_ids() {
        let key_b64 = BASE64_STANDARD.encode(b"0123456789abcdef0123456789abcdef");
        let signer = AzureBlobSasSigner::new(
            "https://acct1.blob.core.windows.net",
            "media-bucket",
            "acct1",
            &key_b64,
        )
        .unwrap();

        let id1 = signer
            .init_multipart_upload("uploads/shared/raw.mp4", Some("video/mp4"))
            .await
            .unwrap()
            .expect("upload id1");
        let id2 = signer
            .init_multipart_upload("uploads/shared/raw.mp4", Some("video/mp4"))
            .await
            .unwrap()
            .expect("upload id2");
        assert_ne!(
            id1, id2,
            "each Azure multipart upload must use a unique block prefix"
        );

        let p1 = signer
            .presign_upload_part("uploads/shared/raw.mp4", &id1, 1, Some(1024), 300)
            .await
            .unwrap()
            .unwrap();
        let p2 = signer
            .presign_upload_part("uploads/shared/raw.mp4", &id2, 1, Some(1024), 300)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(
            p1.url, p2.url,
            "concurrent uploads must emit disjoint blockid parameters"
        );

        let expected_block = crate::multipart::azblob_block_id(&id1, 1).unwrap();
        let encoded_block = pct_encode(&expected_block, true);
        assert!(
            p1.url.contains(&format!("&blockid={encoded_block}")),
            "presigned URL {} missing expected blockid {}",
            p1.url,
            encoded_block
        );

        let xml = crate::multipart::build_azblob_block_list_xml_with_upload(
            &id1,
            &[CompletedPartSpec {
                part_number: 1,
                etag: "e1".into(),
            }],
        )
        .unwrap();
        assert!(xml.contains(&format!("<Latest>{expected_block}</Latest>")));
    }
}
