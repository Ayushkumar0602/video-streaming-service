//! Vendor-neutral multipart presigned upload & ETag/XML sanitization helpers.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use stream_core::{
    validate_webhook_target_url, CompletedPartSpec, CoreError, CoreResult, SignedPartTarget,
};
use zeroize::Zeroizing;

use crate::aws_creds::AwsCredentialChain;
use crate::factory::pct_encode;
use crate::ssrf::build_ssrf_safe_http_client;

type HmacSha256 = Hmac<Sha256>;

/// Strictly sanitizes an uploaded part ETag so XML payloads cannot be injected.
///
/// Strips optional surrounding double quotes and accepts only ASCII safe characters
/// (`a-zA-Z0-9-_.`). Rejects empty values, quotes, angle brackets, ampersands, and control chars.
pub fn sanitize_multipart_etag(raw: &str) -> CoreResult<String> {
    let trimmed = raw.trim().trim_matches('"').trim();
    if trimmed.is_empty() || trimmed.len() > 256 {
        return Err(CoreError::Validation(
            "multipart part etag must be 1..=256 characters".into(),
        ));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(CoreError::Validation(format!(
            "invalid characters in multipart part etag '{trimmed}'"
        )));
    }
    Ok(trimmed.to_string())
}

/// Validates, deduplicates/checks uniqueness, sorts parts by `part_number`,
/// and builds `<CompleteMultipartUpload>` XML cleanly.
pub fn build_complete_multipart_xml(parts: &[CompletedPartSpec]) -> CoreResult<String> {
    if parts.is_empty() {
        return Err(CoreError::Validation(
            "complete_multipart_upload requires at least one uploaded part".into(),
        ));
    }
    if parts.len() > 10_000 {
        return Err(CoreError::Validation(
            "complete_multipart_upload exceeds 10,000 part limit".into(),
        ));
    }

    let mut ordered: Vec<(u32, String)> = Vec::with_capacity(parts.len());
    for part in parts {
        if part.part_number == 0 || part.part_number > 10_000 {
            return Err(CoreError::Validation(format!(
                "invalid multipart part_number {} (expected 1..=10000)",
                part.part_number
            )));
        }
        let clean_etag = sanitize_multipart_etag(&part.etag)?;
        ordered.push((part.part_number, clean_etag));
    }
    ordered.sort_by_key(|(num, _)| *num);
    for pair in ordered.windows(2) {
        if pair[0].0 == pair[1].0 {
            return Err(CoreError::Validation(format!(
                "duplicate multipart part_number {}",
                pair[0].0
            )));
        }
    }

    let mut xml = String::from("<CompleteMultipartUpload>");
    for (part_number, etag) in ordered {
        xml.push_str("<Part><PartNumber>");
        xml.push_str(&part_number.to_string());
        xml.push_str("</PartNumber><ETag>\"");
        xml.push_str(&etag);
        xml.push_str("\"</ETag></Part>");
    }
    xml.push_str("</CompleteMultipartUpload>");
    Ok(xml)
}

/// Extracts `<UploadId>...</UploadId>` from an S3 InitiateMultipartUpload XML response.
pub fn parse_upload_id_xml(xml: &str) -> CoreResult<String> {
    let start_tag = "<UploadId>";
    let end_tag = "</UploadId>";
    let start = xml.find(start_tag).ok_or_else(|| {
        CoreError::Storage("InitiateMultipartUpload response missing <UploadId>".into())
    })? + start_tag.len();
    let rest = &xml[start..];
    let end = rest.find(end_tag).ok_or_else(|| {
        CoreError::Storage("InitiateMultipartUpload response malformed </UploadId>".into())
    })?;
    let id = rest[..end].trim();
    if id.is_empty() {
        return Err(CoreError::Storage(
            "InitiateMultipartUpload returned empty <UploadId>".into(),
        ));
    }
    Ok(id.to_string())
}

const DEFAULT_AZBLOB_BLOCK_PREFIX: &str = "0000000000000000";

fn extract_azblob_prefix(multipart_upload_id: &str) -> CoreResult<&str> {
    let raw = multipart_upload_id.trim();
    let stripped = raw.strip_prefix("azblob:").unwrap_or(raw);
    if stripped.is_empty() || stripped == "azblob-block-list" {
        return Ok(DEFAULT_AZBLOB_BLOCK_PREFIX);
    }
    if stripped.len() > 48
        || !stripped
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(CoreError::Validation(
            "invalid Azure multipart upload identifier".into(),
        ));
    }
    Ok(stripped)
}

/// Builds a uniform-length base64 Azure Blob block ID scoped to `multipart_upload_id`.
pub fn azblob_block_id(multipart_upload_id: &str, part_number: u32) -> CoreResult<String> {
    if part_number == 0 || part_number > 50_000 {
        return Err(CoreError::Validation(format!(
            "invalid multipart part_number {part_number}"
        )));
    }
    let prefix = extract_azblob_prefix(multipart_upload_id)?;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use base64::Engine as _;
    Ok(BASE64_STANDARD.encode(format!("{prefix}-{part_number:06}")))
}

/// Builds Azure Blob `PutBlockList` XML payload scoped to a specific `multipart_upload_id`.
pub fn build_azblob_block_list_xml_with_upload(
    multipart_upload_id: &str,
    parts: &[CompletedPartSpec],
) -> CoreResult<String> {
    if parts.is_empty() {
        return Err(CoreError::Validation(
            "complete_multipart_upload requires at least one uploaded part".into(),
        ));
    }
    let mut numbers: Vec<u32> = parts.iter().map(|p| p.part_number).collect();
    numbers.sort_unstable();
    numbers.dedup();
    if numbers.len() != parts.len() {
        return Err(CoreError::Validation(
            "duplicate multipart part_number in Azure block list".into(),
        ));
    }

    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>");
    for num in numbers {
        let block_id = azblob_block_id(multipart_upload_id, num)?;
        xml.push_str("<Latest>");
        xml.push_str(&block_id);
        xml.push_str("</Latest>");
    }
    xml.push_str("</BlockList>");
    Ok(xml)
}

/// Builds Azure Blob `PutBlockList` XML payload for legacy unprefixed block lists.
pub fn build_azblob_block_list_xml(parts: &[CompletedPartSpec]) -> CoreResult<String> {
    build_azblob_block_list_xml_with_upload("", parts)
}

const S3_MULTIPART_HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// Pure-Rust AWS SigV4 multipart signer & client for S3 / R2 / MinIO / GCS-interop.
#[derive(Clone)]
pub struct S3MultipartSigner {
    endpoint: String,
    bucket: String,
    region: String,
    access_key_id: String,
    secret_access_key: Zeroizing<String>,
    session_token: Option<Zeroizing<String>>,
    cred_chain: Option<Arc<AwsCredentialChain>>,
    virtual_host_style: bool,
    client: reqwest::Client,
}

impl std::fmt::Debug for S3MultipartSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3MultipartSigner")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("access_key_id", &"[redacted]")
            .field("secret_access_key", &"[redacted]")
            .field("has_session_token", &self.session_token.is_some())
            .field("uses_credential_chain", &self.cred_chain.is_some())
            .field("virtual_host_style", &self.virtual_host_style)
            .finish()
    }
}

impl S3MultipartSigner {
    pub fn new(
        endpoint: impl Into<String>,
        bucket: impl Into<String>,
        region: impl Into<String>,
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let endpoint = endpoint.into().trim().trim_end_matches('/').to_string();
        let bucket = bucket.into().trim().trim_matches('/').to_string();
        let region_raw = region.into();
        let region = if region_raw.trim().is_empty() {
            "us-east-1".to_string()
        } else {
            region_raw.trim().to_string()
        };
        let access_key_id = access_key_id.into().trim().to_string();
        let secret_access_key = Zeroizing::new(secret_access_key.into().trim().to_string());

        if endpoint.is_empty()
            || bucket.is_empty()
            || access_key_id.is_empty()
            || secret_access_key.is_empty()
        {
            return Err(CoreError::Validation(
                "S3 multipart signer requires endpoint, bucket, access_key_id, and secret_access_key".into(),
            ));
        }
        validate_webhook_target_url("s3.endpoint", &endpoint, allow_private_endpoints)?;
        let client =
            build_ssrf_safe_http_client(Some(S3_MULTIPART_HTTP_TIMEOUT), allow_private_endpoints)?;
        Ok(Self {
            endpoint,
            bucket,
            region,
            access_key_id,
            secret_access_key,
            session_token: None,
            cred_chain: None,
            virtual_host_style: false,
            client,
        })
    }

    /// Builds an [`S3MultipartSigner`] backed by [`AwsCredentialChain`] (env -> ECS -> IRSA -> IMDSv2).
    pub fn from_credential_chain(
        endpoint: impl Into<String>,
        bucket: impl Into<String>,
        region: impl Into<String>,
        chain: AwsCredentialChain,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let endpoint = endpoint.into().trim().trim_end_matches('/').to_string();
        let bucket = bucket.into().trim().trim_matches('/').to_string();
        let region_raw = region.into();
        let region = if region_raw.trim().is_empty() {
            "us-east-1".to_string()
        } else {
            region_raw.trim().to_string()
        };
        if endpoint.is_empty() || bucket.is_empty() {
            return Err(CoreError::Validation(
                "S3 multipart signer requires non-empty endpoint and bucket".into(),
            ));
        }
        validate_webhook_target_url("s3.endpoint", &endpoint, allow_private_endpoints)?;
        let client =
            build_ssrf_safe_http_client(Some(S3_MULTIPART_HTTP_TIMEOUT), allow_private_endpoints)?;
        Ok(Self {
            endpoint,
            bucket,
            region,
            access_key_id: String::new(),
            secret_access_key: Zeroizing::new(String::new()),
            session_token: None,
            cred_chain: Some(Arc::new(chain)),
            virtual_host_style: false,
            client,
        })
    }

    pub fn with_session_token(mut self, session_token: Option<String>) -> Self {
        self.session_token = session_token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .map(Zeroizing::new);
        self
    }

    /// Enables or disables S3 virtual-hosted-style URLs (`https://{bucket}.{endpoint}/{key}`).
    pub fn with_virtual_host_style(mut self, enabled: bool) -> Self {
        self.virtual_host_style = enabled;
        self
    }

    async fn resolve_signing_creds(
        &self,
    ) -> CoreResult<(String, Zeroizing<String>, Option<Zeroizing<String>>)> {
        if let Some(ref chain) = self.cred_chain {
            let resolved = chain.resolve_for_region(&self.region).await?;
            return Ok((
                resolved.access_key_id.clone(),
                Zeroizing::new(resolved.secret_access_key.clone()),
                resolved.session_token.clone().map(Zeroizing::new),
            ));
        }
        Ok((
            self.access_key_id.clone(),
            self.secret_access_key.clone(),
            self.session_token.clone(),
        ))
    }

    fn resolve_signing_creds_sync(
        &self,
    ) -> CoreResult<(String, Zeroizing<String>, Option<Zeroizing<String>>)> {
        if let Some(ref chain) = self.cred_chain {
            let resolved = chain.try_resolve_cached_sync().ok_or_else(|| {
                CoreError::External(
                    "dynamic AWS credentials are not cached yet; use async presign method".into(),
                )
            })?;
            return Ok((
                resolved.access_key_id.clone(),
                Zeroizing::new(resolved.secret_access_key.clone()),
                resolved.session_token.clone().map(Zeroizing::new),
            ));
        }
        Ok((
            self.access_key_id.clone(),
            self.secret_access_key.clone(),
            self.session_token.clone(),
        ))
    }

    fn parse_host_and_uri(&self, clean_key: &str) -> CoreResult<(String, String, String)> {
        let parsed = reqwest::Url::parse(&self.endpoint).map_err(|err| {
            CoreError::Validation(format!("invalid S3 endpoint '{}': {err}", self.endpoint))
        })?;
        let base_host = parsed.host_str().unwrap_or("s3.amazonaws.com");
        let base_path = parsed.path().trim_end_matches('/');
        let encoded_key = clean_key
            .trim_start_matches('/')
            .split('/')
            .map(|seg| pct_encode(seg, false))
            .collect::<Vec<_>>()
            .join("/");
        if self.virtual_host_style {
            let bucket_prefix = format!("{}.", self.bucket);
            let vhost = if base_host.starts_with(&bucket_prefix) {
                base_host.to_string()
            } else {
                format!("{}.{}", self.bucket, base_host)
            };
            let host_header = match parsed.port() {
                Some(p) => format!("{vhost}:{p}"),
                None => vhost,
            };
            let canonical_uri = format!("{base_path}/{encoded_key}");
            let full_base = format!(
                "{}://{host_header}{base_path}/{encoded_key}",
                parsed.scheme()
            );
            Ok((host_header, canonical_uri, full_base))
        } else {
            let host_header = match parsed.port() {
                Some(p) => format!("{base_host}:{p}"),
                None => base_host.to_string(),
            };
            let canonical_uri = format!(
                "{base_path}/{}/{encoded_key}",
                pct_encode(&self.bucket, false)
            );
            let full_base = format!(
                "{}/{}/{}",
                self.endpoint,
                pct_encode(&self.bucket, false),
                encoded_key
            );
            Ok((host_header, canonical_uri, full_base))
        }
    }

    fn signing_key_for_secret(&self, secret: &str, datestamp: &str) -> CoreResult<Vec<u8>> {
        let k_date = hmac_sha256(format!("AWS4{secret}").as_bytes(), datestamp.as_bytes())?;
        let k_region = hmac_sha256(&k_date, self.region.as_bytes())?;
        let k_service = hmac_sha256(&k_region, b"s3")?;
        hmac_sha256(&k_service, b"aws4_request")
    }

    #[allow(clippy::too_many_arguments)]
    fn sign_header_request_with_creds(
        &self,
        access_key_id: &str,
        secret_access_key: &str,
        session_token: Option<&str>,
        method: &str,
        canonical_uri: &str,
        canonical_query: &str,
        host: &str,
        payload: &[u8],
        now: DateTime<Utc>,
    ) -> CoreResult<(String, String, String)> {
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let datestamp = now.format("%Y%m%d").to_string();
        let payload_hash = hex::encode(Sha256::digest(payload));
        let (canonical_headers, signed_headers) = match session_token {
            Some(tok) => (
                format!(
                    "host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\nx-amz-security-token:{tok}\n",
                ),
                "host;x-amz-content-sha256;x-amz-date;x-amz-security-token",
            ),
            None => (
                format!(
                    "host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
                ),
                "host;x-amz-content-sha256;x-amz-date",
            ),
        };
        let canonical_request = format!(
            "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
        );
        let req_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
        let scope = format!("{datestamp}/{}/s3/aws4_request", self.region);
        let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{req_hash}");
        let k_signing = self.signing_key_for_secret(secret_access_key, &datestamp)?;
        let sig = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes())?);
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={access_key_id}/{scope}, SignedHeaders={signed_headers}, Signature={sig}",
        );
        Ok((auth, amz_date, payload_hash))
    }

    pub fn presign_upload_part(
        &self,
        key: &str,
        multipart_upload_id: &str,
        part_number: u32,
        content_length: Option<u64>,
        expires_in_secs: u64,
        now: DateTime<Utc>,
    ) -> CoreResult<SignedPartTarget> {
        let (access_key_id, secret_access_key, session_token) =
            self.resolve_signing_creds_sync()?;
        self.presign_upload_part_with_creds(
            &access_key_id,
            secret_access_key.as_str(),
            session_token.as_deref().map(|s| s.as_str()),
            key,
            multipart_upload_id,
            part_number,
            content_length,
            expires_in_secs,
            now,
        )
    }

    pub async fn presign_upload_part_async(
        &self,
        key: &str,
        multipart_upload_id: &str,
        part_number: u32,
        content_length: Option<u64>,
        expires_in_secs: u64,
        now: DateTime<Utc>,
    ) -> CoreResult<SignedPartTarget> {
        let (access_key_id, secret_access_key, session_token) =
            self.resolve_signing_creds().await?;
        self.presign_upload_part_with_creds(
            &access_key_id,
            secret_access_key.as_str(),
            session_token.as_deref().map(|s| s.as_str()),
            key,
            multipart_upload_id,
            part_number,
            content_length,
            expires_in_secs,
            now,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn presign_upload_part_with_creds(
        &self,
        access_key_id: &str,
        secret_access_key: &str,
        session_token: Option<&str>,
        key: &str,
        multipart_upload_id: &str,
        part_number: u32,
        content_length: Option<u64>,
        expires_in_secs: u64,
        now: DateTime<Utc>,
    ) -> CoreResult<SignedPartTarget> {
        if part_number == 0 || part_number > 10_000 {
            return Err(CoreError::Validation(format!(
                "invalid part_number {part_number}"
            )));
        }
        let ttl = expires_in_secs.clamp(1, 604_800);
        let (host, canonical_uri, full_base) = self.parse_host_and_uri(key)?;
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let datestamp = now.format("%Y%m%d").to_string();
        let scope = format!("{datestamp}/{}/s3/aws4_request", self.region);
        let credential = format!("{access_key_id}/{scope}");
        let ttl_str = ttl.to_string();
        let part_str = part_number.to_string();

        let (canonical_headers, signed_headers) = match content_length {
            Some(len) => (
                format!("content-length:{len}\nhost:{host}\n"),
                "content-length;host",
            ),
            None => (format!("host:{host}\n"), "host"),
        };

        // Alphabetical key sort (ASCII): X-Amz-* < partNumber < uploadId
        let mut params: BTreeMap<&str, &str> = BTreeMap::new();
        params.insert("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
        params.insert("X-Amz-Credential", &credential);
        params.insert("X-Amz-Date", &amz_date);
        params.insert("X-Amz-Expires", &ttl_str);
        if let Some(tok) = session_token {
            params.insert("X-Amz-Security-Token", tok);
        }
        params.insert("X-Amz-SignedHeaders", signed_headers);
        params.insert("partNumber", &part_str);
        params.insert("uploadId", multipart_upload_id);

        let canonical_query = params
            .iter()
            .map(|(k, v)| format!("{}={}", pct_encode(k, true), pct_encode(v, true)))
            .collect::<Vec<_>>()
            .join("&");

        let canonical_request = format!(
            "PUT\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\nUNSIGNED-PAYLOAD"
        );
        let req_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
        let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{req_hash}");
        let k_signing = self.signing_key_for_secret(secret_access_key, &datestamp)?;
        let sig = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes())?);
        let url = format!("{full_base}?{canonical_query}&X-Amz-Signature={sig}");

        let mut headers = BTreeMap::new();
        if let Some(len) = content_length {
            headers.insert("Content-Length".to_string(), len.to_string());
        }

        Ok(SignedPartTarget {
            part_number,
            method: "PUT".to_string(),
            url,
            headers,
            expires_in_secs: ttl,
        })
    }

    /// Generates an S3 SigV4 presigned GET URL, optionally overriding scheme/host/path from `public_base_url`
    /// so reverse-proxied object stores sign the browser-visible `Host` header.
    pub fn presign_get_at(
        &self,
        endpoint_override: Option<&str>,
        key: &str,
        expires_in_secs: u64,
        now: DateTime<Utc>,
    ) -> CoreResult<String> {
        let (access_key_id, secret_access_key, session_token) =
            self.resolve_signing_creds_sync()?;
        self.presign_get_at_with_creds(
            &access_key_id,
            secret_access_key.as_str(),
            session_token.as_deref().map(|s| s.as_str()),
            endpoint_override,
            key,
            expires_in_secs,
            now,
        )
    }

    pub async fn presign_get_at_async(
        &self,
        endpoint_override: Option<&str>,
        key: &str,
        expires_in_secs: u64,
        now: DateTime<Utc>,
    ) -> CoreResult<String> {
        let (access_key_id, secret_access_key, session_token) =
            self.resolve_signing_creds().await?;
        self.presign_get_at_with_creds(
            &access_key_id,
            secret_access_key.as_str(),
            session_token.as_deref().map(|s| s.as_str()),
            endpoint_override,
            key,
            expires_in_secs,
            now,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn presign_get_at_with_creds(
        &self,
        access_key_id: &str,
        secret_access_key: &str,
        session_token: Option<&str>,
        endpoint_override: Option<&str>,
        key: &str,
        expires_in_secs: u64,
        now: DateTime<Utc>,
    ) -> CoreResult<String> {
        let ttl = expires_in_secs.clamp(1, 604_800);
        let encoded_key = key
            .trim_start_matches('/')
            .split('/')
            .map(|seg| pct_encode(seg, false))
            .collect::<Vec<_>>()
            .join("/");
        let (host, canonical_uri, full_base) = if let Some(base_raw) =
            endpoint_override.map(str::trim).filter(|s| !s.is_empty())
        {
            let clean_base = base_raw.trim_end_matches('/');
            let parsed = reqwest::Url::parse(clean_base).map_err(|err| {
                CoreError::Validation(format!("invalid S3 public_base_url '{clean_base}': {err}"))
            })?;
            let host_header = match parsed.port() {
                Some(p) => format!("{}:{p}", parsed.host_str().unwrap_or("s3.amazonaws.com")),
                None => parsed.host_str().unwrap_or("s3.amazonaws.com").to_string(),
            };
            let base_path = parsed.path().trim_end_matches('/');
            let canonical_uri = format!("{base_path}/{encoded_key}");
            let full_base = format!("{clean_base}/{encoded_key}");
            (host_header, canonical_uri, full_base)
        } else {
            self.parse_host_and_uri(key)?
        };

        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let datestamp = now.format("%Y%m%d").to_string();
        let scope = format!("{datestamp}/{}/s3/aws4_request", self.region);
        let credential = format!("{access_key_id}/{scope}");
        let ttl_str = ttl.to_string();

        let mut params: BTreeMap<&str, &str> = BTreeMap::new();
        params.insert("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
        params.insert("X-Amz-Credential", &credential);
        params.insert("X-Amz-Date", &amz_date);
        params.insert("X-Amz-Expires", &ttl_str);
        if let Some(tok) = session_token {
            params.insert("X-Amz-Security-Token", tok);
        }
        params.insert("X-Amz-SignedHeaders", "host");

        let canonical_query = params
            .iter()
            .map(|(k, v)| format!("{}={}", pct_encode(k, true), pct_encode(v, true)))
            .collect::<Vec<_>>()
            .join("&");

        let canonical_request = format!(
            "GET\n{canonical_uri}\n{canonical_query}\nhost:{host}\n\nhost\nUNSIGNED-PAYLOAD"
        );
        let req_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
        let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{req_hash}");
        let k_signing = self.signing_key_for_secret(secret_access_key, &datestamp)?;
        let sig = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes())?);
        Ok(format!(
            "{full_base}?{canonical_query}&X-Amz-Signature={sig}"
        ))
    }

    pub async fn init_multipart_upload(
        &self,
        key: &str,
        content_type: Option<&str>,
    ) -> CoreResult<String> {
        let (access_key_id, secret_access_key, session_token) =
            self.resolve_signing_creds().await?;
        let (host, canonical_uri, full_base) = self.parse_host_and_uri(key)?;
        let canonical_query = "uploads=";
        let (auth, amz_date, payload_hash) = self.sign_header_request_with_creds(
            &access_key_id,
            secret_access_key.as_str(),
            session_token.as_deref().map(|s| s.as_str()),
            "POST",
            &canonical_uri,
            canonical_query,
            &host,
            &[],
            Utc::now(),
        )?;

        let mut req = self
            .client
            .post(format!("{full_base}?uploads="))
            .header("Authorization", auth)
            .header("x-amz-date", amz_date)
            .header("x-amz-content-sha256", payload_hash);
        if let Some(tok) = session_token.as_deref() {
            req = req.header("x-amz-security-token", tok.as_str());
        }
        if let Some(ct) = content_type.map(str::trim).filter(|s| !s.is_empty()) {
            req = req.header("Content-Type", ct);
        }

        let resp = req
            .send()
            .await
            .map_err(|err| CoreError::Storage(format!("S3 CreateMultipartUpload failed: {err}")))?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(CoreError::Storage(format!(
                "S3 CreateMultipartUpload returned HTTP {}: {body}",
                status.as_u16()
            )));
        }
        parse_upload_id_xml(&body)
    }

    pub async fn complete_multipart_upload(
        &self,
        key: &str,
        multipart_upload_id: &str,
        parts: &[CompletedPartSpec],
    ) -> CoreResult<()> {
        let xml_body = build_complete_multipart_xml(parts)?;
        let (access_key_id, secret_access_key, session_token) =
            self.resolve_signing_creds().await?;
        let (host, canonical_uri, full_base) = self.parse_host_and_uri(key)?;
        let canonical_query = format!("uploadId={}", pct_encode(multipart_upload_id, true));
        let (auth, amz_date, payload_hash) = self.sign_header_request_with_creds(
            &access_key_id,
            secret_access_key.as_str(),
            session_token.as_deref().map(|s| s.as_str()),
            "POST",
            &canonical_uri,
            &canonical_query,
            &host,
            xml_body.as_bytes(),
            Utc::now(),
        )?;

        let mut req = self
            .client
            .post(format!("{full_base}?{canonical_query}"))
            .header("Authorization", auth)
            .header("x-amz-date", amz_date)
            .header("x-amz-content-sha256", payload_hash)
            .header("Content-Type", "application/xml");
        if let Some(tok) = session_token.as_deref() {
            req = req.header("x-amz-security-token", tok.as_str());
        }
        let resp = req.body(xml_body).send().await.map_err(|err| {
            CoreError::Storage(format!("S3 CompleteMultipartUpload failed: {err}"))
        })?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() || body.contains("<Error>") {
            return Err(CoreError::Storage(format!(
                "S3 CompleteMultipartUpload failed HTTP {}: {body}",
                status.as_u16()
            )));
        }
        Ok(())
    }

    pub async fn abort_multipart_upload(
        &self,
        key: &str,
        multipart_upload_id: &str,
    ) -> CoreResult<()> {
        let (access_key_id, secret_access_key, session_token) =
            self.resolve_signing_creds().await?;
        let (host, canonical_uri, full_base) = self.parse_host_and_uri(key)?;
        let canonical_query = format!("uploadId={}", pct_encode(multipart_upload_id, true));
        let (auth, amz_date, payload_hash) = self.sign_header_request_with_creds(
            &access_key_id,
            secret_access_key.as_str(),
            session_token.as_deref().map(|s| s.as_str()),
            "DELETE",
            &canonical_uri,
            &canonical_query,
            &host,
            &[],
            Utc::now(),
        )?;

        let mut req = self
            .client
            .delete(format!("{full_base}?{canonical_query}"))
            .header("Authorization", auth)
            .header("x-amz-date", amz_date)
            .header("x-amz-content-sha256", payload_hash);
        if let Some(tok) = session_token.as_deref() {
            req = req.header("x-amz-security-token", tok.as_str());
        }
        let resp = req
            .send()
            .await
            .map_err(|err| CoreError::Storage(format!("S3 AbortMultipartUpload failed: {err}")))?;
        let status = resp.status();
        if status.is_success() || status == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        let body = resp.text().await.unwrap_or_default();
        if body.contains("NoSuchUpload") {
            return Ok(());
        }
        Err(CoreError::Storage(format!(
            "S3 AbortMultipartUpload returned HTTP {}: {body}",
            status.as_u16()
        )))
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> CoreResult<Vec<u8>> {
    let mut mac = HmacSha256::new_from_slice(key)
        .map_err(|_| CoreError::External("invalid HMAC-SHA256 key".into()))?;
    mac.update(data);
    Ok(mac.finalize().into_bytes().to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use http_body_util::BodyExt;
    use hyper::service::service_fn;
    use hyper::{Request, Response};
    use hyper_util::rt::TokioIo;
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;

    #[test]
    fn complete_multipart_xml_sanitizes_etag_and_enforces_part_order() {
        let err = build_complete_multipart_xml(&[CompletedPartSpec {
            part_number: 1,
            etag: "\"abc</ETag><Inject/>\"".into(),
        }])
        .unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));

        let dup = build_complete_multipart_xml(&[
            CompletedPartSpec {
                part_number: 2,
                etag: "e2".into(),
            },
            CompletedPartSpec {
                part_number: 2,
                etag: "e2b".into(),
            },
        ])
        .unwrap_err();
        assert!(matches!(dup, CoreError::Validation(_)));

        let xml = build_complete_multipart_xml(&[
            CompletedPartSpec {
                part_number: 2,
                etag: "\"b2-hash\"".into(),
            },
            CompletedPartSpec {
                part_number: 1,
                etag: "a1-hash".into(),
            },
        ])
        .unwrap();
        assert_eq!(
            xml,
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"a1-hash\"</ETag></Part><Part><PartNumber>2</PartNumber><ETag>\"b2-hash\"</ETag></Part></CompleteMultipartUpload>"
        );
    }

    #[test]
    fn s3_presign_upload_part_includes_canonical_part_number_and_upload_id() {
        let signer = S3MultipartSigner::new(
            "http://127.0.0.1:9000",
            "media",
            "us-east-1",
            "AKIAIOSFODNN7",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            true,
        )
        .unwrap();
        let fixed_now = Utc.with_ymd_and_hms(2026, 12, 2, 10, 0, 0).unwrap();
        let signed = signer
            .presign_upload_part(
                "uploads/up_1/raw",
                "upload+id/123",
                3,
                Some(5_242_880),
                900,
                fixed_now,
            )
            .unwrap();
        assert_eq!(signed.method, "PUT");
        assert_eq!(signed.part_number, 3);
        assert_eq!(
            signed.headers.get("Content-Length").map(String::as_str),
            Some("5242880")
        );
        // Verify canonical alphabetical ordering: X-Amz-SignedHeaders appears before partNumber & uploadId.
        let idx_signed = signed.url.find("X-Amz-SignedHeaders=").unwrap();
        let idx_part = signed.url.find("&partNumber=3").unwrap();
        let idx_uid = signed.url.find("&uploadId=upload%2Bid%2F123").unwrap();
        assert!(idx_signed < idx_part && idx_part < idx_uid);
    }

    #[tokio::test]
    async fn s3_multipart_init_complete_and_abort_roundtrip_against_mock_server() {
        let seen_requests: Arc<Mutex<Vec<(String, String, String)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let seen_clone = Arc::clone(&seen_requests);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let seen = Arc::clone(&seen_clone);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<hyper::body::Incoming>| {
                        let seen = Arc::clone(&seen);
                        async move {
                            let method = req.method().to_string();
                            let uri = req.uri().to_string();
                            let body_bytes = req
                                .into_body()
                                .collect()
                                .await
                                .map(|b| b.to_bytes())
                                .unwrap_or_default();
                            let body_str = String::from_utf8_lossy(&body_bytes).to_string();
                            seen.lock()
                                .unwrap()
                                .push((method.clone(), uri.clone(), body_str));
                            if method == "POST" && uri.contains("uploads=") {
                                return Ok::<_, hyper::Error>(Response::new(
                                    http_body_util::Full::new(bytes::Bytes::from(
                                        "<InitiateMultipartUploadResult><UploadId>up-s3-42</UploadId></InitiateMultipartUploadResult>",
                                    )),
                                ));
                            }
                            Ok::<_, hyper::Error>(Response::new(http_body_util::Full::new(
                                bytes::Bytes::from_static(b"<CompleteMultipartUploadResult/>"),
                            )))
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), svc)
                        .await;
                });
            }
        });

        let signer = S3MultipartSigner::new(
            format!("http://{addr}"),
            "media-bucket",
            "us-east-1",
            "AKIA",
            "SECRET",
            true,
        )
        .unwrap();

        let uid = signer
            .init_multipart_upload("uploads/u1/raw.mp4", Some("video/mp4"))
            .await
            .unwrap();
        assert_eq!(uid, "up-s3-42");

        signer
            .complete_multipart_upload(
                "uploads/u1/raw.mp4",
                &uid,
                &[CompletedPartSpec {
                    part_number: 1,
                    etag: "\"abc123\"".into(),
                }],
            )
            .await
            .unwrap();

        signer
            .abort_multipart_upload("uploads/u1/raw.mp4", &uid)
            .await
            .unwrap();

        let recorded = seen_requests.lock().unwrap();
        assert_eq!(recorded.len(), 3);
        assert_eq!(recorded[0].0, "POST");
        assert!(recorded[0].1.contains("uploads="));
        assert_eq!(recorded[1].0, "POST");
        assert!(recorded[1].1.contains("uploadId=up-s3-42"));
        assert!(recorded[1].2.contains("<ETag>\"abc123\"</ETag>"));
        assert_eq!(recorded[2].0, "DELETE");
        assert!(recorded[2].1.contains("uploadId=up-s3-42"));
    }

    #[test]
    fn presign_get_at_signs_public_proxy_host_when_configured() {
        let signer = S3MultipartSigner::new(
            "http://minio:9000",
            "media-bucket",
            "us-east-1",
            "AKIA",
            "SECRET",
            true,
        )
        .unwrap();
        let fixed_now = Utc.with_ymd_and_hms(2026, 12, 2, 10, 0, 0).unwrap();
        let pub_signed = signer
            .presign_get_at(
                Some("https://cdn.example.com/media-bucket"),
                "videos/v1/cmaf/seg.m4s",
                300,
                fixed_now,
            )
            .unwrap();
        assert!(
            pub_signed.starts_with("https://cdn.example.com/media-bucket/videos/v1/cmaf/seg.m4s?")
        );
        let internal_signed = signer
            .presign_get_at(None, "videos/v1/cmaf/seg.m4s", 300, fixed_now)
            .unwrap();
        assert!(
            internal_signed.starts_with("http://minio:9000/media-bucket/videos/v1/cmaf/seg.m4s?")
        );
        assert_ne!(pub_signed, internal_signed);
    }

    #[test]
    fn s3_multipart_signer_includes_security_token_and_content_length() {
        let signer = S3MultipartSigner::new(
            "https://s3.us-east-1.amazonaws.com",
            "media-bucket",
            "us-east-1",
            "ASIAIOSFODNN7",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            false,
        )
        .unwrap()
        .with_session_token(Some("sts-tok".to_string()));

        let fixed_now = Utc.with_ymd_and_hms(2026, 12, 2, 10, 0, 0).unwrap();
        let signed = signer
            .presign_upload_part(
                "uploads/up_1/raw",
                "uid1",
                2,
                Some(5_242_880),
                900,
                fixed_now,
            )
            .unwrap();

        assert!(signed.url.contains("X-Amz-Security-Token=sts-tok"));
        assert!(signed
            .url
            .contains("X-Amz-SignedHeaders=content-length%3Bhost"));
        assert_eq!(
            signed.headers.get("Content-Length").map(String::as_str),
            Some("5242880")
        );

        let get_url = signer
            .presign_get_at(None, "videos/v1/master.m3u8", 300, fixed_now)
            .unwrap();
        assert!(get_url.contains("X-Amz-Security-Token=sts-tok"));

        let signer_no_tok = S3MultipartSigner::new(
            "https://s3.us-east-1.amazonaws.com",
            "media-bucket",
            "us-east-1",
            "ASIAIOSFODNN7",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            false,
        )
        .unwrap();
        let signed_no_tok = signer_no_tok
            .presign_upload_part("uploads/up_1/raw", "uid1", 2, None, 900, fixed_now)
            .unwrap();
        assert!(!signed_no_tok.url.contains("X-Amz-Security-Token"));
        assert!(signed_no_tok.url.contains("X-Amz-SignedHeaders=host&"));
        assert_ne!(signed.url, signed_no_tok.url);
    }

    #[tokio::test]
    async fn s3_multipart_signer_supports_virtual_host_style_and_credential_chain() {
        use crate::aws_creds::ResolvedAwsCredentials;

        let chain = AwsCredentialChain::from_static(ResolvedAwsCredentials {
            access_key_id: "ASIACHAIN123".into(),
            secret_access_key: "chain-secret-key".into(),
            session_token: Some("chain-sts-tok".into()),
            expires_at: None,
        });
        let signer = S3MultipartSigner::from_credential_chain(
            "https://s3.us-east-1.amazonaws.com",
            "media-bucket",
            "us-east-1",
            chain,
            false,
        )
        .unwrap()
        .with_virtual_host_style(true);

        let fixed_now = Utc.with_ymd_and_hms(2026, 12, 2, 10, 0, 0).unwrap();
        let part = signer
            .presign_upload_part_async("uploads/u1/raw", "uid1", 1, Some(5_242_880), 300, fixed_now)
            .await
            .unwrap();
        assert!(part
            .url
            .starts_with("https://media-bucket.s3.us-east-1.amazonaws.com/uploads/u1/raw?"));
        assert!(part.url.contains("X-Amz-Credential=ASIACHAIN123%2F"));
        assert!(part.url.contains("X-Amz-Security-Token=chain-sts-tok"));

        let get_url = signer
            .presign_get_at_async(None, "videos/v1/master.m3u8", 300, fixed_now)
            .await
            .unwrap();
        assert!(get_url
            .starts_with("https://media-bucket.s3.us-east-1.amazonaws.com/videos/v1/master.m3u8?"));
        assert!(get_url.contains("X-Amz-Security-Token=chain-sts-tok"));
    }
}
