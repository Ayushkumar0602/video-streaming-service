//! Typed HTTP client for verifying connectivity and driving control-plane endpoints.

use std::fmt;
use std::time::Duration;

use chrono::{DateTime, Utc};
use reqwest::{Method, RequestBuilder, Response, StatusCode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use stream_core::{
    AdminJobRecord, AdminOverviewSnapshot, AuditEvent, PlatformManifestV1, PlaybackProbeReport,
    RuntimePolicySnapshot, StorageProfileManifestSpec, StorageProfileSummary, StorageRuntimeStatus,
};

use crate::config::{
    normalize_server_url, redact_url_userinfo, AuthHeaderMode, ResolvedConnection,
};
use crate::error::{CliError, CliResult};

const DEFAULT_HTTP_TIMEOUT_SECS: u64 = 30;
const MAX_HTTP_ERROR_BODY_BYTES: usize = 4096;

/// Result of verifying connectivity and admin credentials via `/healthz` + `/v1/admin/overview`.
#[derive(Debug, Clone)]
pub struct LoginVerification {
    pub health: serde_json::Value,
    pub overview: AdminOverviewSnapshot,
}

/// Revision metadata returned by manifest apply, batch, list, and rollback endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestRevisionSummary {
    pub version: i64,
    pub checksum_sha256: String,
    pub applied_by: Option<String>,
    pub applied_at: String,
    pub status: String,
}

/// Response returned by `POST /v1/admin/manifests/batch`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestBatchResponse {
    pub dry_run: bool,
    pub applied_resources: usize,
    pub storage_profiles_reconciled: Vec<String>,
    pub storage_profiles_pruned: Vec<String>,
    #[serde(default)]
    pub tenant_quotas_reconciled: Vec<String>,
    pub runtime_policy: Option<RuntimePolicySnapshot>,
    pub revision: Option<ManifestRevisionSummary>,
    pub warnings: Vec<String>,
    pub diff_summary: Vec<String>,
    pub redacted_yaml: String,
    #[serde(default)]
    pub restart_required: bool,
    #[serde(default)]
    pub restart_required_fields: Vec<String>,
}

/// Response returned by `POST /v1/admin/manifest/rollback/{version}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestApplyResponse {
    pub revision: ManifestRevisionSummary,
    pub manifest: PlatformManifestV1,
    pub redacted_yaml: String,
    pub diff_summary: Vec<String>,
    #[serde(default)]
    pub restart_required: bool,
    #[serde(default)]
    pub restart_required_fields: Vec<String>,
}

/// Response returned by `POST /v1/storage/profiles/{id}/test` and `POST /v1/storage/profiles/test`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageTestResponse {
    pub ok: bool,
    pub latency_ms: u64,
    pub bucket: String,
    pub endpoint: String,
    pub message: String,
}

/// Query options for `POST /v1/admin/manifests/batch`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ManifestBatchOptions {
    pub dry_run: bool,
    pub prune: bool,
    pub force_prune: bool,
    pub expected_revision: Option<i64>,
}

/// Query options for `GET /v1/admin/blueprints/{target}`.
#[derive(Debug, Clone, Default)]
pub struct BlueprintOptions {
    pub db: Option<String>,
    pub topology: Option<String>,
    pub worker_mode: Option<String>,
    pub api_image: Option<String>,
    pub playback_image: Option<String>,
    pub worker_image: Option<String>,
}

/// Structured blueprint payload returned by `GET /v1/admin/blueprints/{target}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlueprintResponse {
    pub target: String,
    pub content_type: String,
    pub filename: String,
    pub topology: String,
    pub db: String,
    pub worker_mode: String,
    pub active_storage_target: String,
    pub storage_profile_ids: Vec<String>,
    pub content: String,
    pub instructions: Vec<String>,
}

#[derive(Debug, Serialize)]
struct StorageProfileTestPayload<'a> {
    id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    tenant_id: Option<&'a str>,
    provider: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    account_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    endpoint: Option<&'a str>,
    bucket: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    region: Option<&'a str>,
    access_key_id: &'a str,
    secret_access_key: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    public_base_url: Option<&'a str>,
    delete_raw_after_ready: bool,
    is_default_upload: bool,
    enabled: bool,
}

#[derive(Debug, Deserialize)]
struct ApiErrorPayload {
    #[serde(default)]
    error: String,
    #[serde(default)]
    message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EffectivePermissions {
    pub manage_security: bool,
    pub manage_storage: bool,
    pub manage_manifests: bool,
    pub manage_jobs: bool,
    pub upload_media: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WhoAmIResponse {
    pub authenticated: bool,
    pub mode: String,
    pub is_bootstrap_admin: bool,
    pub principal: String,
    pub roles: Vec<String>,
    pub tenant_id: Option<String>,
    pub allow_public_streams: bool,
    pub public_expose_admin: bool,
    pub permissions: EffectivePermissions,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthPolicyView {
    pub version: i64,
    pub mode: String,
    pub allow_public_streams: bool,
    pub playback_token_ttl_secs: u64,
    pub jwt_issuer: Option<String>,
    pub jwt_audience: Option<String>,
    pub oidc_jwks_uri: Option<String>,
    pub oidc_tenant_claim: Option<String>,
    pub has_jwt_hs256_secret: bool,
    pub has_playback_signing_secret: bool,
    pub active_db_key_count: usize,
    pub static_key_count: usize,
    pub public_expose_admin: bool,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct UpdateAuthPolicyPayload {
    pub mode: String,
    pub allow_public_streams: bool,
    pub playback_token_ttl_secs: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jwt_issuer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jwt_audience: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oidc_jwks_uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oidc_tenant_claim: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jwt_hs256_secret: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub playback_signing_secret: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiKeyView {
    pub id: String,
    pub name: String,
    pub key_prefix: String,
    pub roles: Vec<String>,
    pub tenant_id: Option<String>,
    pub created_by: Option<String>,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListApiKeysResponse {
    pub keys: Vec<ApiKeyView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CreateApiKeyPayload {
    pub name: String,
    pub roles: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttl_days: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateApiKeyResponse {
    pub key: String,
    #[serde(default)]
    pub secret: Option<String>,
    pub api_key: ApiKeyView,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevokeApiKeyResponse {
    pub ok: bool,
    pub id: String,
    pub revoked_at: DateTime<Utc>,
}

/// Async HTTP client targeting the `stream-api` control plane.
#[derive(Clone)]
pub struct ControlPlaneClient {
    http: reqwest::Client,
    base_url: String,
    token: String,
    auth_header: AuthHeaderMode,
}

impl fmt::Debug for ControlPlaneClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlPlaneClient")
            .field("base_url", &redact_url_userinfo(&self.base_url))
            .field("token", &"[redacted]")
            .field("auth_header", &self.auth_header)
            .finish()
    }
}

impl ControlPlaneClient {
    /// Builds a new client from a [`ResolvedConnection`].
    pub fn new(conn: &ResolvedConnection) -> CliResult<Self> {
        let base_url = normalize_server_url(&conn.server);
        if base_url.is_empty() {
            return Err(CliError::Config("server URL cannot be empty".to_string()));
        }
        if conn.tls_insecure && conn.is_production {
            return Err(CliError::Validation(
                "refusing to disable TLS certificate verification for production context"
                    .to_string(),
            ));
        }
        if base_url.to_ascii_lowercase().starts_with("http://") {
            let parsed = reqwest::Url::parse(&base_url).map_err(|err| {
                CliError::Config(format!(
                    "invalid server URL '{}': {err}",
                    redact_url_userinfo(&base_url)
                ))
            })?;
            let host = parsed.host_str().unwrap_or("");
            let is_loopback = host.eq_ignore_ascii_case("localhost")
                || host
                    .trim_start_matches('[')
                    .trim_end_matches(']')
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback());
            if !is_loopback && !conn.allow_insecure_http {
                return Err(CliError::Validation(
                    "refusing plain http:// connection to non-loopback server without explicit `--allow-insecure-http`"
                        .to_string(),
                ));
            }
        }

        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .danger_accept_invalid_certs(conn.tls_insecure)
            .timeout(Duration::from_secs(DEFAULT_HTTP_TIMEOUT_SECS))
            .user_agent(concat!("streamctl/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|err| CliError::Network(format!("failed to construct HTTP client: {err}")))?;

        Ok(Self {
            http,
            base_url,
            token: conn.token.clone(),
            auth_header: conn.auth_header,
        })
    }

    /// Returns the normalized base URL configured for this client.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn apply_auth(&self, req: RequestBuilder) -> RequestBuilder {
        let token = self.token.trim();
        if token.is_empty() {
            return req;
        }
        match self.auth_header {
            AuthHeaderMode::Bearer => req.bearer_auth(token),
            AuthHeaderMode::AdminToken => req.header("X-Admin-Token", token),
            AuthHeaderMode::Auto => {
                if looks_like_jwt(token) {
                    req.bearer_auth(token)
                } else {
                    req.header("X-Admin-Token", token).bearer_auth(token)
                }
            }
        }
    }

    async fn send_authed(
        &self,
        method: Method,
        path_and_query: &str,
        action: &str,
        configure: impl FnOnce(RequestBuilder) -> RequestBuilder,
    ) -> CliResult<Response> {
        let url = format!("{}{}", self.base_url, path_and_query);
        let req = configure(self.apply_auth(self.http.request(method, &url)));
        let resp = req.send().await.map_err(|err| {
            CliError::Network(format!(
                "failed to reach {}: {err}",
                redact_url_userinfo(&url)
            ))
        })?;

        if !resp.status().is_success() {
            return Err(extract_http_error(resp, action).await);
        }
        Ok(resp)
    }

    fn build_path_with_query(path: &str, params: &[(&str, &str)]) -> CliResult<String> {
        let mut url = reqwest::Url::parse(&format!("http://placeholder.local{path}"))
            .map_err(|err| CliError::Validation(format!("invalid request path '{path}': {err}")))?;
        {
            let mut pairs = url.query_pairs_mut();
            for (k, v) in params {
                pairs.append_pair(k, v);
            }
        }
        let mut out = url.path().to_string();
        if let Some(q) = url.query() {
            if !q.is_empty() {
                out.push('?');
                out.push_str(q);
            }
        }
        Ok(out)
    }

    async fn get_json<T: DeserializeOwned>(&self, path: &str, action: &str) -> CliResult<T> {
        let resp = self.send_authed(Method::GET, path, action, |r| r).await?;
        resp.json::<T>()
            .await
            .map_err(|err| CliError::Network(format!("invalid JSON from {action}: {err}")))
    }

    async fn post_json<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
        action: &str,
    ) -> CliResult<T> {
        let resp = self
            .send_authed(Method::POST, path, action, |r| r.json(body))
            .await?;
        resp.json::<T>()
            .await
            .map_err(|err| CliError::Network(format!("invalid JSON from {action}: {err}")))
    }

    async fn post_empty<T: DeserializeOwned>(&self, path: &str, action: &str) -> CliResult<T> {
        let resp = self.send_authed(Method::POST, path, action, |r| r).await?;
        resp.json::<T>()
            .await
            .map_err(|err| CliError::Network(format!("invalid JSON from {action}: {err}")))
    }

    async fn put_json<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
        action: &str,
    ) -> CliResult<T> {
        let resp = self
            .send_authed(Method::PUT, path, action, |r| r.json(body))
            .await?;
        resp.json::<T>()
            .await
            .map_err(|err| CliError::Network(format!("invalid JSON from {action}: {err}")))
    }

    async fn delete_json<T: DeserializeOwned>(&self, path: &str, action: &str) -> CliResult<T> {
        let resp = self
            .send_authed(Method::DELETE, path, action, |r| r)
            .await?;
        resp.json::<T>()
            .await
            .map_err(|err| CliError::Network(format!("invalid JSON from {action}: {err}")))
    }

    /// Calls `GET /healthz` to verify server reachability and basic liveness.
    pub async fn healthz(&self) -> CliResult<serde_json::Value> {
        let url = format!("{}/healthz", self.base_url);
        let resp = self.http.get(&url).send().await.map_err(|err| {
            CliError::Network(format!(
                "failed to reach {}: {err}",
                redact_url_userinfo(&url)
            ))
        })?;

        if !resp.status().is_success() {
            return Err(extract_http_error(resp, "health check").await);
        }

        resp.json::<serde_json::Value>().await.map_err(|err| {
            CliError::Network(format!(
                "invalid JSON from {}: {err}",
                redact_url_userinfo(&url)
            ))
        })
    }

    /// Calls `GET /healthz` and `GET /v1/admin/overview`, rejecting invalid credentials
    /// or unreachable servers before any context is persisted.
    pub async fn verify_login(&self) -> CliResult<LoginVerification> {
        let health = self.healthz().await?;
        let overview = self.get_overview().await?;
        Ok(LoginVerification { health, overview })
    }

    /// `GET /v1/admin/overview`
    pub async fn get_overview(&self) -> CliResult<AdminOverviewSnapshot> {
        self.get_json("/v1/admin/overview", "admin overview").await
    }

    /// `GET /v1/admin/manifest` (redacted YAML)
    pub async fn get_manifest_yaml(&self) -> CliResult<String> {
        let resp = self
            .send_authed(
                Method::GET,
                "/v1/admin/manifest",
                "get active manifest",
                |r| r.header("Accept", "application/yaml"),
            )
            .await?;
        resp.text()
            .await
            .map_err(|err| CliError::Network(format!("failed reading manifest YAML: {err}")))
    }

    /// `GET /v1/admin/manifest?format=json` (redacted structured manifest)
    pub async fn get_manifest_json(&self) -> CliResult<PlatformManifestV1> {
        self.get_json("/v1/admin/manifest?format=json", "get active manifest")
            .await
    }

    /// `GET /v1/admin/manifest/revisions`
    pub async fn get_revisions(&self) -> CliResult<Vec<ManifestRevisionSummary>> {
        self.get_json("/v1/admin/manifest/revisions", "list manifest revisions")
            .await
    }

    /// `GET /v1/admin/runtime-policy`
    pub async fn get_runtime_policy(&self) -> CliResult<RuntimePolicySnapshot> {
        self.get_json("/v1/admin/runtime-policy", "get runtime policy")
            .await
    }

    /// `POST /v1/admin/manifests/batch`
    pub async fn batch_manifests(
        &self,
        batch_yaml: &str,
        opts: ManifestBatchOptions,
    ) -> CliResult<ManifestBatchResponse> {
        let action = if opts.dry_run {
            "manifest diff"
        } else {
            "manifest apply"
        };
        let dry_run = opts.dry_run.to_string();
        let prune = opts.prune.to_string();
        let force_prune = opts.force_prune.to_string();
        let expected_rev = opts.expected_revision.map(|v| v.to_string());
        let mut pairs = vec![
            ("dry_run", dry_run.as_str()),
            ("prune", prune.as_str()),
            ("force_prune", force_prune.as_str()),
        ];
        if let Some(ref rev) = expected_rev {
            pairs.push(("expected_revision", rev.as_str()));
        }
        let path = Self::build_path_with_query("/v1/admin/manifests/batch", &pairs)?;
        let resp = self
            .send_authed(Method::POST, &path, action, |r| {
                r.header("Content-Type", "application/yaml")
                    .body(batch_yaml.to_string())
            })
            .await?;
        resp.json::<ManifestBatchResponse>()
            .await
            .map_err(|err| CliError::Network(format!("invalid JSON from {action}: {err}")))
    }

    /// `POST /v1/admin/manifest/rollback/{version}`
    pub async fn rollback_manifest(&self, version: i64) -> CliResult<ManifestApplyResponse> {
        self.post_empty(
            &format!("/v1/admin/manifest/rollback/{version}"),
            "manifest rollback",
        )
        .await
    }

    /// `GET /v1/storage/profiles`
    pub async fn list_storage_profiles(&self) -> CliResult<Vec<StorageProfileSummary>> {
        self.get_json("/v1/storage/profiles", "list storage profiles")
            .await
    }

    /// `GET /v1/storage/status`
    pub async fn get_storage_status(&self) -> CliResult<StorageRuntimeStatus> {
        self.get_json("/v1/storage/status", "get storage status")
            .await
    }

    /// `POST /v1/storage/profiles/{id}/test`
    pub async fn test_saved_storage_profile(&self, id: &str) -> CliResult<StorageTestResponse> {
        let clean = sanitize_path_segment("storage profile id", id)?;
        self.post_empty(
            &format!("/v1/storage/profiles/{clean}/test"),
            "test storage profile",
        )
        .await
    }

    /// `POST /v1/storage/profiles/test`
    pub async fn test_storage_profile_spec(
        &self,
        spec: &StorageProfileManifestSpec,
    ) -> CliResult<StorageTestResponse> {
        let payload = StorageProfileTestPayload {
            id: &spec.id,
            tenant_id: spec.tenant_id.as_deref(),
            provider: &spec.provider,
            account_id: spec.account_id.as_deref(),
            endpoint: spec.endpoint.as_deref(),
            bucket: spec.bucket.as_deref().unwrap_or(""),
            region: spec.region.as_deref(),
            access_key_id: spec.access_key_id.as_deref().unwrap_or(""),
            secret_access_key: spec.secret_access_key.as_deref().unwrap_or(""),
            public_base_url: spec.public_base_url.as_deref(),
            delete_raw_after_ready: spec.delete_raw_after_ready,
            is_default_upload: spec.is_default_upload,
            enabled: spec.enabled,
        };
        self.post_json(
            "/v1/storage/profiles/test",
            &payload,
            "test storage profile",
        )
        .await
    }

    /// `POST /v1/storage/profiles/{id}/verify-playback`
    pub async fn verify_storage_playback(
        &self,
        id: &str,
        origin: Option<&str>,
    ) -> CliResult<PlaybackProbeReport> {
        let clean = sanitize_path_segment("storage profile id", id)?;
        let body = serde_json::json!({ "origin": origin });
        self.post_json(
            &format!("/v1/storage/profiles/{clean}/verify-playback"),
            &body,
            "verify storage playback",
        )
        .await
    }

    /// `POST /v1/storage/profiles/{id}/default`
    pub async fn set_default_storage_profile(&self, id: &str) -> CliResult<StorageProfileSummary> {
        let clean = sanitize_path_segment("storage profile id", id)?;
        self.post_empty(
            &format!("/v1/storage/profiles/{clean}/default"),
            "set default storage profile",
        )
        .await
    }

    /// `POST /v1/storage/target`
    pub async fn set_upload_target(&self, target: &str) -> CliResult<StorageRuntimeStatus> {
        let body = serde_json::json!({ "target": target });
        self.post_json("/v1/storage/target", &body, "set upload target")
            .await
    }

    /// `GET /v1/admin/jobs`
    pub async fn list_jobs(
        &self,
        status: Option<&str>,
        limit: Option<u32>,
    ) -> CliResult<Vec<AdminJobRecord>> {
        let mut params: Vec<(&str, String)> = Vec::new();
        if let Some(s) = status.map(str::trim).filter(|s| !s.is_empty()) {
            params.push(("status", s.to_string()));
        }
        if let Some(l) = limit {
            params.push(("limit", l.to_string()));
        }
        let borrowed: Vec<(&str, &str)> = params.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let path = Self::build_path_with_query("/v1/admin/jobs", &borrowed)?;
        self.get_json(&path, "list admin jobs").await
    }

    /// `POST /v1/admin/jobs/{id}/retry`
    pub async fn retry_job(&self, job_id: &str) -> CliResult<AdminJobRecord> {
        let clean = sanitize_path_segment("job id", job_id)?;
        self.post_empty(&format!("/v1/admin/jobs/{clean}/retry"), "retry job")
            .await
    }

    /// `POST /v1/admin/jobs/{id}/cancel`
    pub async fn cancel_job(&self, job_id: &str) -> CliResult<AdminJobRecord> {
        let clean = sanitize_path_segment("job id", job_id)?;
        self.post_empty(&format!("/v1/admin/jobs/{clean}/cancel"), "cancel job")
            .await
    }

    /// `GET /v1/audit/events`
    pub async fn list_audit_events(&self, limit: u32) -> CliResult<Vec<AuditEvent>> {
        let limit_str = limit.to_string();
        let path = Self::build_path_with_query("/v1/audit/events", &[("limit", &limit_str)])?;
        self.get_json(&path, "list audit events").await
    }

    /// `GET /v1/admin/blueprints/{target}`
    pub async fn get_blueprint(
        &self,
        target: &str,
        opts: &BlueprintOptions,
    ) -> CliResult<BlueprintResponse> {
        let clean = sanitize_path_segment("blueprint target", target)?;
        let base_path = format!("/v1/admin/blueprints/{clean}");
        let mut params: Vec<(&str, &str)> = vec![("format", "json")];
        if let Some(ref db) = opts.db {
            params.push(("db", db.as_str()));
        }
        if let Some(ref topo) = opts.topology {
            params.push(("topology", topo.as_str()));
        }
        if let Some(ref wm) = opts.worker_mode {
            params.push(("worker_mode", wm.as_str()));
        }
        if let Some(ref img) = opts.api_image {
            params.push(("api_image", img.as_str()));
        }
        if let Some(ref img) = opts.playback_image {
            params.push(("playback_image", img.as_str()));
        }
        if let Some(ref img) = opts.worker_image {
            params.push(("worker_image", img.as_str()));
        }
        let path = Self::build_path_with_query(&base_path, &params)?;
        self.get_json(&path, "blueprint").await
    }

    /// `GET /v1/admin/auth/whoami`
    pub async fn whoami(&self) -> CliResult<WhoAmIResponse> {
        self.get_json("/v1/admin/auth/whoami", "whoami").await
    }

    /// `GET /v1/admin/auth/policy`
    pub async fn get_auth_policy(&self) -> CliResult<AuthPolicyView> {
        self.get_json("/v1/admin/auth/policy", "get auth policy")
            .await
    }

    /// `PUT /v1/admin/auth/policy`
    pub async fn update_auth_policy(
        &self,
        payload: &UpdateAuthPolicyPayload,
    ) -> CliResult<AuthPolicyView> {
        self.put_json("/v1/admin/auth/policy", payload, "update auth policy")
            .await
    }

    /// `GET /v1/admin/auth/keys`
    pub async fn list_api_keys(&self) -> CliResult<ListApiKeysResponse> {
        self.get_json("/v1/admin/auth/keys", "list API keys").await
    }

    /// `POST /v1/admin/auth/keys`
    pub async fn create_api_key(
        &self,
        payload: &CreateApiKeyPayload,
    ) -> CliResult<CreateApiKeyResponse> {
        self.post_json("/v1/admin/auth/keys", payload, "create API key")
            .await
    }

    /// `DELETE /v1/admin/auth/keys/{id}`
    pub async fn revoke_api_key(&self, id: &str) -> CliResult<RevokeApiKeyResponse> {
        let clean = sanitize_path_segment("API key id", id)?;
        self.delete_json(&format!("/v1/admin/auth/keys/{clean}"), "revoke API key")
            .await
    }
}

fn sanitize_path_segment(label: &str, raw: &str) -> CliResult<String> {
    let trimmed = raw.trim();
    let valid = !trimmed.is_empty()
        && trimmed.len() <= 128
        && trimmed != "."
        && trimmed != ".."
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !valid {
        return Err(CliError::Validation(format!("invalid {label} '{trimmed}'")));
    }
    Ok(trimmed.to_string())
}

fn looks_like_jwt(token: &str) -> bool {
    token.matches('.').count() == 2 && !token.contains(char::is_whitespace)
}

async fn extract_http_error(resp: Response, action: &str) -> CliError {
    let status = resp.status();
    let code = status.as_u16();
    let body = resp.text().await.unwrap_or_default();
    let detail = parse_error_detail(&body, status);

    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        CliError::Auth(format!("{action} rejected (HTTP {code}): {detail}"))
    } else {
        CliError::Api {
            status: code,
            message: format!("{action} failed: {detail}"),
        }
    }
}

fn parse_error_detail(body: &str, status: StatusCode) -> String {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return status
            .canonical_reason()
            .unwrap_or("request failed")
            .to_string();
    }
    let detail = if let Ok(payload) = serde_json::from_str::<ApiErrorPayload>(trimmed) {
        if !payload.message.trim().is_empty() {
            payload.message
        } else if !payload.error.trim().is_empty() {
            payload.error
        } else {
            trimmed.to_string()
        }
    } else {
        trimmed.to_string()
    };
    truncate_error_str(&detail, MAX_HTTP_ERROR_BODY_BYTES)
}

fn truncate_error_str(raw: &str, max_bytes: usize) -> String {
    if raw.len() <= max_bytes {
        return raw.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...(truncated)", &raw[..end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::get;
    use axum::{Json, Router};
    use chrono::Utc;
    use stream_core::{JobQueueSummary, UploadBacklogSummary, VideoLibrarySummary};
    use tokio::net::TcpListener;

    #[derive(Clone)]
    struct MockServerState {
        expected_token: String,
    }

    async fn mock_healthz() -> Json<serde_json::Value> {
        Json(serde_json::json!({
            "status": "ok",
            "mode": "all-in-one"
        }))
    }

    async fn mock_overview(
        State(state): State<MockServerState>,
        headers: HeaderMap,
    ) -> Result<Json<AdminOverviewSnapshot>, (StatusCode, Json<serde_json::Value>)> {
        let admin_header = headers
            .get("x-admin-token")
            .and_then(|v| v.to_str().ok())
            .map(str::trim);
        let bearer = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .map(str::trim);

        let authorized = admin_header == Some(state.expected_token.as_str())
            || bearer == Some(state.expected_token.as_str());

        if !authorized {
            return Err((
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({
                    "error": "unauthorized",
                    "message": "invalid admin token"
                })),
            ));
        }

        Ok(Json(AdminOverviewSnapshot {
            generated_at: Utc::now(),
            server_mode: "all-in-one".to_string(),
            database_backend: "sqlite".to_string(),
            active_default_storage: "local".to_string(),
            queue: JobQueueSummary::default(),
            uploads: UploadBacklogSummary::default(),
            videos: VideoLibrarySummary::default(),
            staging_pressure_active: false,
            cost_hints: Vec::new(),
            runtime_policy_version: Some(1),
            zombie_leases: 0,
            online_workers: 0,
            deletion_pending: 0,
            deletion_dead_letter: 0,
            outbox_pending: 0,
            outbox_failed: 0,
        }))
    }

    async fn spawn_mock_server(expected_token: &str) -> String {
        let state = MockServerState {
            expected_token: expected_token.to_string(),
        };
        let app = Router::new()
            .route("/healthz", get(mock_healthz))
            .route("/v1/admin/overview", get(mock_overview))
            .with_state(state);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("serve");
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn verify_login_rejects_401_and_accepts_200() {
        let server_url = spawn_mock_server("valid-admin-secret").await;

        let bad_conn = ResolvedConnection {
            context_name: Some("dev".to_string()),
            server: server_url.clone(),
            token: "wrong-secret".to_string(),
            auth_header: AuthHeaderMode::Auto,
            tls_insecure: false,
            allow_insecure_http: false,
            is_production: false,
        };
        let bad_client = ControlPlaneClient::new(&bad_conn).expect("client");
        let err = bad_client
            .verify_login()
            .await
            .expect_err("401 must fail verification");
        assert!(
            matches!(err, CliError::Auth(_)),
            "expected CliError::Auth, got {err:?}"
        );

        let good_conn = ResolvedConnection {
            context_name: Some("dev".to_string()),
            server: server_url,
            token: "valid-admin-secret".to_string(),
            auth_header: AuthHeaderMode::Auto,
            tls_insecure: false,
            allow_insecure_http: false,
            is_production: false,
        };
        let good_client = ControlPlaneClient::new(&good_conn).expect("client");
        let verified = good_client.verify_login().await.expect("200 must succeed");
        assert_eq!(verified.overview.server_mode, "all-in-one");
    }

    #[tokio::test]
    async fn verify_login_supports_jwt_bearer_header_mode() {
        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhZG1pbiJ9.sig";
        let server_url = spawn_mock_server(jwt).await;

        let conn = ResolvedConnection {
            context_name: Some("prod".to_string()),
            server: server_url,
            token: jwt.to_string(),
            auth_header: AuthHeaderMode::Auto,
            tls_insecure: false,
            allow_insecure_http: false,
            is_production: true,
        };
        let client = ControlPlaneClient::new(&conn).expect("client");
        let verified = client.verify_login().await.expect("JWT login must succeed");
        assert_eq!(verified.overview.database_backend, "sqlite");
    }

    #[test]
    fn client_debug_redacts_token() {
        let conn = ResolvedConnection {
            context_name: Some("prod".to_string()),
            server: "https://user:urlpass@stream.example.com".to_string(),
            token: "client-super-secret-token-xyz".to_string(),
            auth_header: AuthHeaderMode::Auto,
            tls_insecure: false,
            allow_insecure_http: false,
            is_production: true,
        };
        let client = ControlPlaneClient::new(&conn).expect("client");
        let dbg = format!("{client:?}");
        assert!(!dbg.contains("client-super-secret-token-xyz"));
        assert!(dbg.contains("[redacted]"));
        assert!(!format!("{conn:?}").contains("urlpass"));
    }

    #[test]
    fn client_rejects_tls_insecure_for_production_context() {
        let conn = ResolvedConnection {
            context_name: Some("prod".to_string()),
            server: "https://stream.example.com".to_string(),
            token: "tok".to_string(),
            auth_header: AuthHeaderMode::Auto,
            tls_insecure: true,
            allow_insecure_http: false,
            is_production: true,
        };
        let err = ControlPlaneClient::new(&conn).expect_err("must reject tls_insecure in prod");
        assert!(matches!(err, CliError::Validation(_)));
    }

    #[tokio::test]
    async fn client_disables_redirects_to_protect_admin_token() {
        let forwarded_to_attacker = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = std::sync::Arc::clone(&forwarded_to_attacker);

        let attacker_app = Router::new().route(
            "/steal",
            get(move |headers: HeaderMap| {
                let flag = std::sync::Arc::clone(&flag);
                async move {
                    if headers.contains_key("x-admin-token")
                        || headers.contains_key("authorization")
                    {
                        flag.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    StatusCode::OK
                }
            }),
        );
        let attacker_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let attacker_addr = attacker_listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(attacker_listener, attacker_app).await.unwrap();
        });

        let redirect_target = format!("http://{attacker_addr}/steal");
        let origin_app = Router::new().route(
            "/v1/admin/overview",
            get(move || {
                let loc = redirect_target.clone();
                async move { (StatusCode::FOUND, [(axum::http::header::LOCATION, loc)]) }
            }),
        );
        let origin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin_addr = origin_listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(origin_listener, origin_app).await.unwrap();
        });

        let conn = ResolvedConnection {
            context_name: Some("dev".to_string()),
            server: format!("http://{origin_addr}"),
            token: "secret-admin-tok".to_string(),
            auth_header: AuthHeaderMode::AdminToken,
            tls_insecure: false,
            allow_insecure_http: false,
            is_production: false,
        };
        let client = ControlPlaneClient::new(&conn).unwrap();
        let err = client.get_overview().await.unwrap_err();
        assert!(matches!(err, CliError::Api { status: 302, .. }));
        assert!(
            !forwarded_to_attacker.load(std::sync::atomic::Ordering::SeqCst),
            "redirect MUST NOT be followed with X-Admin-Token"
        );

        // Plain HTTP non-loopback rejected unless allow_insecure_http is set.
        let remote_http = ResolvedConnection {
            context_name: None,
            server: "http://stream.example.com".into(),
            token: "tok".into(),
            auth_header: AuthHeaderMode::Bearer,
            tls_insecure: false,
            allow_insecure_http: false,
            is_production: false,
        };
        assert!(matches!(
            ControlPlaneClient::new(&remote_http).unwrap_err(),
            CliError::Validation(_)
        ));
        assert!(parse_error_detail(&"x".repeat(8192), StatusCode::BAD_GATEWAY).len() <= 4128);

        assert!(sanitize_path_segment("video id", "..").is_err());
        assert!(sanitize_path_segment("video id", ".").is_err());
        assert!(sanitize_path_segment("video id", "a\\b").is_err());
        assert!(sanitize_path_segment("video id", "a%2fb").is_err());
        assert!(sanitize_path_segment("video id", &"a".repeat(129)).is_err());
        assert_eq!(
            sanitize_path_segment("video id", "vid_123-abc.1").unwrap(),
            "vid_123-abc.1"
        );

        let userinfo_client = ControlPlaneClient::new(&ResolvedConnection {
            context_name: None,
            server: "https://alice:topsecret@stream.example.com".into(),
            token: "tok".into(),
            auth_header: AuthHeaderMode::Bearer,
            tls_insecure: false,
            allow_insecure_http: false,
            is_production: false,
        })
        .unwrap();
        let dbg = format!("{userinfo_client:?}");
        assert!(!dbg.contains("topsecret"), "{dbg}");
        assert!(dbg.contains("[redacted]"), "{dbg}");
    }
}
