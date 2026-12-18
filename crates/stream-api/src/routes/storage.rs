//! Control-plane endpoints for runtime storage inspection and Cloudflare R2 configuration.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use stream_core::{
    AuditEvent, CoreError, EdgeSigningMode, PlaybackProbeReport, RuntimeR2Config, StorageBackend,
    StorageProfileInput, StorageProfileRecord, StorageProfileRegistry, StorageProfileSettingsPatch,
    StorageProfileSummary, StorageRuntimeStatus, TenantScope,
};
use stream_storage::{probe_storage_playback_cors, probe_storage_roundtrip};

use crate::error::ApiError;
use crate::state::{
    authorize_admin_or_request, record_control_audit_event, require_admin_access,
    require_write_access, AuditRecordInput,
};
use crate::AppState;

/// Request payload for testing or configuring Cloudflare R2 credentials at runtime.
#[derive(Deserialize)]
pub struct R2ConfigRequest {
    pub account_id: Option<String>,
    pub endpoint: Option<String>,
    pub bucket: String,
    pub region: Option<String>,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub public_base_url: Option<String>,
    #[serde(default)]
    pub upload_mode: Option<String>,
    #[serde(default)]
    pub edge_delivery: Option<String>,
    #[serde(default)]
    pub signed_url_ttl_secs: Option<u64>,
    #[serde(default)]
    pub delete_raw_after_ready: bool,
    #[serde(default = "default_make_active")]
    pub make_active: bool,
}

impl std::fmt::Debug for R2ConfigRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("R2ConfigRequest")
            .field("account_id", &self.account_id)
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("access_key_id", &"[redacted]")
            .field("secret_access_key", &"[redacted]")
            .field("public_base_url", &self.public_base_url)
            .field("upload_mode", &self.upload_mode)
            .field("edge_delivery", &self.edge_delivery)
            .field("signed_url_ttl_secs", &self.signed_url_ttl_secs)
            .field("delete_raw_after_ready", &self.delete_raw_after_ready)
            .field("make_active", &self.make_active)
            .finish()
    }
}

fn default_make_active() -> bool {
    true
}

impl R2ConfigRequest {
    fn into_runtime_config(self) -> Result<RuntimeR2Config, ApiError> {
        let account_id = self
            .account_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let raw_endpoint = self
            .endpoint
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let endpoint = match (raw_endpoint, account_id.as_deref()) {
            (Some(ep), _) => ep,
            (None, Some(acc)) => {
                if !acc
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
                {
                    return Err(ApiError(CoreError::Validation(
                        "Cloudflare account_id contains invalid characters".to_string(),
                    )));
                }
                format!("https://{acc}.r2.cloudflarestorage.com")
            }
            (None, None) => {
                return Err(ApiError(CoreError::Validation(
                    "either R2 endpoint URL or Cloudflare account_id is required".to_string(),
                )));
            }
        };

        let region = self
            .region
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "auto".to_string());

        Ok(RuntimeR2Config {
            account_id,
            endpoint,
            bucket: self.bucket.trim().to_string(),
            region,
            access_key_id: self.access_key_id.trim().to_string(),
            secret_access_key: self.secret_access_key.trim().to_string(),
            public_base_url: self
                .public_base_url
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            delete_raw_after_ready: self.delete_raw_after_ready,
        })
    }
}

/// Response returned by `POST /v1/storage/r2/test`.
#[derive(Debug, Serialize)]
pub struct TestR2Response {
    pub ok: bool,
    pub latency_ms: u64,
    pub bucket: String,
    pub endpoint: String,
    pub message: String,
}

/// Request payload for switching the active upload target (`"local"`, `"s3"`, `"r2"`).
#[derive(Debug, Deserialize)]
pub struct SetUploadTargetRequest {
    pub target: String,
}

/// Query parameters for `GET /v1/audit/events`.
#[derive(Debug, Deserialize)]
pub struct ListAuditEventsQuery {
    pub limit: Option<u32>,
}

/// Optional optimistic-locking query parameter for `PUT /v1/storage/profiles/{id}`.
#[derive(Debug, Deserialize)]
pub struct UpsertProfileQuery {
    pub expected_version: Option<i64>,
}

/// Payload accepted by `PUT /v1/storage/profiles/{id}` and `POST /v1/storage/profiles/test`.
#[derive(Deserialize)]
pub struct StorageProfileRequest {
    pub id: Option<String>,
    pub tenant_id: Option<String>,
    #[serde(default = "default_r2_provider")]
    pub provider: String,
    pub account_id: Option<String>,
    pub endpoint: Option<String>,
    pub bucket: String,
    pub region: Option<String>,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub public_base_url: Option<String>,
    #[serde(default)]
    pub upload_mode: Option<String>,
    #[serde(default)]
    pub edge_delivery: Option<String>,
    #[serde(default)]
    pub signed_url_ttl_secs: Option<u64>,
    #[serde(default)]
    pub delete_raw_after_ready: bool,
    #[serde(default)]
    pub is_default_upload: bool,
    #[serde(default = "default_make_active")]
    pub enabled: bool,
    pub expected_version: Option<i64>,
}

impl std::fmt::Debug for StorageProfileRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageProfileRequest")
            .field("id", &self.id)
            .field("tenant_id", &self.tenant_id)
            .field("provider", &self.provider)
            .field("account_id", &self.account_id)
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("access_key_id", &"[redacted]")
            .field("secret_access_key", &"[redacted]")
            .field("public_base_url", &self.public_base_url)
            .field("upload_mode", &self.upload_mode)
            .field("edge_delivery", &self.edge_delivery)
            .field("signed_url_ttl_secs", &self.signed_url_ttl_secs)
            .field("delete_raw_after_ready", &self.delete_raw_after_ready)
            .field("is_default_upload", &self.is_default_upload)
            .field("enabled", &self.enabled)
            .field("expected_version", &self.expected_version)
            .finish()
    }
}

fn default_r2_provider() -> String {
    "r2".to_string()
}

fn profile_registry(state: &AppState) -> Result<&dyn StorageProfileRegistry, ApiError> {
    state.storage_resolver.as_profile_registry().ok_or_else(|| {
        ApiError(CoreError::Validation(
            "cluster storage profile registry is not enabled on this server".into(),
        ))
    })
}

fn build_profile_input(
    id: String,
    req: StorageProfileRequest,
    effective_tenant_id: Option<String>,
) -> StorageProfileInput {
    StorageProfileInput {
        id,
        tenant_id: effective_tenant_id,
        provider: req.provider,
        account_id: req.account_id,
        endpoint: req.endpoint.unwrap_or_default(),
        bucket: req.bucket,
        region: req.region.unwrap_or_default(),
        access_key_id: req.access_key_id,
        secret_access_key: req.secret_access_key,
        public_base_url: req.public_base_url,
        upload_mode: req.upload_mode,
        edge_delivery: req.edge_delivery,
        signed_url_ttl_secs: req.signed_url_ttl_secs,
        delete_raw_after_ready: req.delete_raw_after_ready,
        is_default_upload: req.is_default_upload,
        enabled: req.enabled,
    }
}

fn resolve_profile_tenant_scope(
    state: &AppState,
    headers: &HeaderMap,
    scope: &TenantScope,
    requested_tenant_id: Option<&str>,
    action_desc: &str,
) -> Result<Option<String>, ApiError> {
    let req_tid = requested_tenant_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    if require_admin_access(state, headers, scope, action_desc).is_ok() {
        return Ok(req_tid);
    }

    if state.auth.is_enforced() {
        crate::state::require_write_access(state, scope, action_desc)?;
        let Some(caller_tid) = scope
            .tenant_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(ApiError(CoreError::Forbidden(format!(
                "admin or tenant identity required to {action_desc}"
            ))));
        };
        if let Some(ref requested) = req_tid {
            if requested != caller_tid {
                return Err(ApiError(CoreError::Forbidden(
                    "cannot manage storage profiles belonging to another tenant".into(),
                )));
            }
        }
        return Ok(Some(caller_tid.to_string()));
    }

    require_admin_access(state, headers, scope, action_desc)?;
    Ok(req_tid)
}

/// Registers storage and audit management routes on the control-plane router.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/storage/status", get(get_storage_status))
        .route("/v1/storage/profiles", get(list_storage_profiles))
        .route("/v1/storage/profiles/test", post(test_storage_profile))
        .route(
            "/v1/storage/profiles/{id}/test",
            post(test_saved_storage_profile),
        )
        .route(
            "/v1/storage/profiles/{id}",
            axum::routing::put(upsert_storage_profile)
                .patch(patch_storage_profile_settings)
                .delete(delete_storage_profile),
        )
        .route(
            "/v1/storage/profiles/{id}/settings",
            axum::routing::patch(patch_storage_profile_settings),
        )
        .route(
            "/v1/storage/profiles/{id}/default",
            post(set_default_storage_profile),
        )
        .route(
            "/v1/storage/profiles/{id}/verify-playback",
            post(verify_storage_profile_playback),
        )
        .route("/v1/storage/r2/test", post(test_r2_connection))
        .route(
            "/v1/storage/r2",
            axum::routing::put(configure_r2).delete(disconnect_r2),
        )
        .route("/v1/storage/target", post(set_upload_target))
        .route("/v1/audit/events", get(list_audit_events))
}

/// `GET /v1/storage/profiles` lists global and caller-owned BYOS storage profiles (masked secrets).
pub async fn list_storage_profiles(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<Vec<StorageProfileSummary>>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    if !state.auth.is_enforced() {
        require_admin_access(&state, &headers, &scope, "list storage profiles")?;
    } else {
        require_write_access(&state, &scope, "list storage profiles")?;
    }
    let registry = profile_registry(&state)?;
    let profiles = registry
        .list_profiles(&scope, state.auth.is_enforced())
        .await?;
    Ok(Json(profiles))
}

/// `POST /v1/storage/profiles/test` tests connectivity of a storage profile without persisting it.
pub async fn test_storage_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Json(req): Json<StorageProfileRequest>,
) -> Result<Json<TestR2Response>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    let tenant_id = resolve_profile_tenant_scope(
        &state,
        &headers,
        &scope,
        req.tenant_id.as_deref(),
        "test storage profile",
    )?;
    let registry = profile_registry(&state)?;
    let id = req.id.clone().unwrap_or_else(|| "probe".to_string());
    let input = build_profile_input(id.clone(), req, tenant_id);
    let bucket = input.bucket.clone();
    let endpoint = input.endpoint.clone();
    let latency_ms = registry.test_profile_connection(&input).await?;
    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "storage.profile.test",
            target_type: "storage_profile",
            target_id: Some(&id),
            outcome: "ok",
            metadata: serde_json::json!({ "bucket": bucket, "latency_ms": latency_ms }),
        },
    )
    .await;
    Ok(Json(TestR2Response {
        ok: true,
        latency_ms,
        bucket,
        endpoint,
        message: format!("Storage profile verified (Put/Get/Delete passed in {latency_ms} ms)"),
    }))
}

/// `PUT /v1/storage/profiles/{id}` verifies, encrypts, and stores a global or tenant BYOS profile.
pub async fn upsert_storage_profile(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<UpsertProfileQuery>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Json(req): Json<StorageProfileRequest>,
) -> Result<Json<StorageProfileSummary>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    let tenant_id = resolve_profile_tenant_scope(
        &state,
        &headers,
        &scope,
        req.tenant_id.as_deref(),
        "configure storage profile",
    )?;
    if state.auth.is_enforced() && !crate::state::is_global_admin(&scope) {
        if let Some(existing) = state
            .metadata
            .get_storage_profile(&id.trim().to_ascii_lowercase())
            .await?
        {
            if existing.tenant_id.as_deref() != tenant_id.as_deref() {
                return Err(ApiError(CoreError::NotFound(format!(
                    "storage profile '{id}'"
                ))));
            }
        }
    }

    let expected_version = query.expected_version.or(req.expected_version);
    let registry = profile_registry(&state)?;
    let input = build_profile_input(id.clone(), req, tenant_id);
    let summary = registry.upsert_profile(input, expected_version).await?;
    state.manifest_cache.invalidate_all();
    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "storage.profile.upsert",
            target_type: "storage_profile",
            target_id: Some(&summary.id),
            outcome: "ok",
            metadata: serde_json::json!({
                "provider": summary.provider,
                "tenant_id": summary.tenant_id,
                "version": summary.version,
                "is_default_upload": summary.is_default_upload,
            }),
        },
    )
    .await;
    Ok(Json(summary))
}

/// `PATCH /v1/storage/profiles/{id}` updates non-secret settings (delivery mode, TTL, endpoint,
/// active flags) on an existing storage profile without re-submitting credentials.
pub async fn patch_storage_profile_settings(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Json(patch): Json<StorageProfileSettingsPatch>,
) -> Result<Json<StorageProfileSummary>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    let actor_tenant = if state.auth.is_enforced() && !crate::state::is_global_admin(&scope) {
        resolve_profile_tenant_scope(
            &state,
            &headers,
            &scope,
            scope.tenant_id.as_deref(),
            "patch storage profile settings",
        )?
    } else {
        require_admin_access(&state, &headers, &scope, "patch storage profile settings")?;
        None
    };

    let registry = profile_registry(&state)?;
    let summary = registry
        .update_profile_settings(&id, patch, actor_tenant.as_deref())
        .await
        .map_err(|err| match err {
            CoreError::Forbidden(_) => CoreError::NotFound(format!("storage profile '{id}'")),
            other => other,
        })?;
    state.manifest_cache.invalidate_all();
    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "storage.profile.patch",
            target_type: "storage_profile",
            target_id: Some(&summary.id),
            outcome: "ok",
            metadata: serde_json::json!({
                "version": summary.version,
                "upload_mode": summary.upload_mode,
                "edge_delivery": summary.edge_delivery,
                "signed_url_ttl_secs": summary.signed_url_ttl_secs,
                "enabled": summary.enabled,
            }),
        },
    )
    .await;
    Ok(Json(summary))
}

/// `DELETE /v1/storage/profiles/{id}` deletes a named global or tenant-owned storage profile.
pub async fn delete_storage_profile(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<StatusCode, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    let _ = resolve_profile_tenant_scope(&state, &headers, &scope, None, "delete storage profile")?;
    let registry = profile_registry(&state)?;
    registry
        .delete_profile(&id, &scope, state.auth.is_enforced())
        .await
        .map_err(|err| match err {
            CoreError::Forbidden(_) => CoreError::NotFound(format!("storage profile '{id}'")),
            other => other,
        })?;
    state.manifest_cache.invalidate_all();
    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "storage.profile.delete",
            target_type: "storage_profile",
            target_id: Some(&id),
            outcome: "ok",
            metadata: serde_json::json!({}),
        },
    )
    .await;
    Ok(StatusCode::NO_CONTENT)
}

/// `POST /v1/storage/profiles/{id}/default` sets the active upload profile for admin global or tenant scope.
pub async fn set_default_storage_profile(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<StorageProfileSummary>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    let existing = state
        .metadata
        .get_storage_profile(&id.trim().to_ascii_lowercase())
        .await?
        .ok_or_else(|| ApiError(CoreError::NotFound(format!("storage profile '{id}'"))))?;
    let target_tenant = if state.auth.is_enforced() && !crate::state::is_global_admin(&scope) {
        let caller_tid = scope
            .tenant_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                ApiError(CoreError::Forbidden(
                    "tenant-scoped caller required to set default storage profile".into(),
                ))
            })?;
        if existing.tenant_id.as_deref() != Some(caller_tid) {
            return Err(ApiError(CoreError::NotFound(format!(
                "storage profile '{id}'"
            ))));
        }
        resolve_profile_tenant_scope(
            &state,
            &headers,
            &scope,
            existing.tenant_id.as_deref(),
            "set default tenant storage profile",
        )?
    } else {
        require_admin_access(&state, &headers, &scope, "set default storage profile")?;
        existing.tenant_id.clone()
    };

    let registry = profile_registry(&state)?;
    let summary = registry
        .set_default_profile(&id, target_tenant.as_deref())
        .await?;
    state.manifest_cache.invalidate_all();
    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "storage.profile.set_default",
            target_type: "storage_profile",
            target_id: Some(&summary.id),
            outcome: "ok",
            metadata: serde_json::json!({
                "tenant_id": summary.tenant_id,
                "version": summary.version,
            }),
        },
    )
    .await;
    Ok(Json(summary))
}

/// Optional payload accepted by `POST /v1/storage/profiles/{id}/verify-playback`.
#[derive(Debug, Default, Deserialize)]
pub struct VerifyPlaybackRequest {
    pub origin: Option<String>,
}

fn resolve_probe_origin(req: &VerifyPlaybackRequest, headers: &HeaderMap) -> String {
    if let Some(origin) = req
        .origin
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return origin.to_string();
    }
    if let Some(origin) = headers
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return origin.to_string();
    }
    if let Some(referer) = headers
        .get(header::REFERER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if let Ok(parsed) = reqwest::Url::parse(referer) {
            let origin = parsed.origin().ascii_serialization();
            if origin != "null" && !origin.is_empty() {
                return origin;
            }
        }
    }
    "http://localhost:8080".to_string()
}

struct ResolvedProfileTarget {
    id_norm: String,
    storage: Arc<dyn StorageBackend>,
    record: Option<StorageProfileRecord>,
    bucket: String,
    endpoint: String,
}

async fn resolve_profile_target(
    state: &AppState,
    headers: &HeaderMap,
    scope: &TenantScope,
    raw_id: &str,
    action_desc: &str,
) -> Result<ResolvedProfileTarget, ApiError> {
    let id_norm = raw_id.trim().to_ascii_lowercase();
    if id_norm.is_empty() {
        return Err(ApiError(CoreError::Validation(
            "storage profile id must not be empty".into(),
        )));
    }

    if id_norm == state.config.storage.backend.as_str() {
        require_admin_access(state, headers, scope, action_desc)?;
        let storage = state.storage_resolver.resolve(&id_norm)?;
        let bucket = state
            .config
            .storage
            .s3_bucket
            .clone()
            .unwrap_or_else(|| id_norm.clone());
        let endpoint = state
            .config
            .storage
            .s3_endpoint
            .clone()
            .unwrap_or_else(|| state.config.storage.local_root.clone());
        return Ok(ResolvedProfileTarget {
            id_norm,
            storage,
            record: None,
            bucket,
            endpoint,
        });
    }

    if let Some(existing) = state.metadata.get_storage_profile(&id_norm).await? {
        let caller_tenant = resolve_profile_tenant_scope(
            state,
            headers,
            scope,
            existing.tenant_id.as_deref(),
            action_desc,
        )?;
        if state.auth.is_enforced()
            && !crate::state::is_global_admin(scope)
            && existing.tenant_id.as_deref() != caller_tenant.as_deref()
        {
            return Err(ApiError(CoreError::NotFound(format!(
                "storage profile '{id_norm}'"
            ))));
        }
        let storage = state
            .storage_resolver
            .resolve_for_tenant(&id_norm, existing.tenant_id.as_deref())?;
        let cfg_val = serde_json::from_str::<serde_json::Value>(&existing.config_json).ok();
        let bucket = cfg_val
            .as_ref()
            .and_then(|v| v.get("bucket"))
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        let endpoint = cfg_val
            .as_ref()
            .and_then(|v| v.get("endpoint"))
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        return Ok(ResolvedProfileTarget {
            id_norm,
            storage,
            record: Some(existing),
            bucket,
            endpoint,
        });
    }

    if state.storage_resolver.as_profile_registry().is_none() && id_norm == "r2" {
        require_admin_access(state, headers, scope, action_desc)?;
        let storage = state.storage_resolver.resolve(&id_norm)?;
        let status = state.storage_resolver.status();
        return Ok(ResolvedProfileTarget {
            id_norm,
            storage,
            record: None,
            bucket: status.r2.bucket.unwrap_or_default(),
            endpoint: status.r2.endpoint.unwrap_or_default(),
        });
    }

    let _ = resolve_profile_tenant_scope(state, headers, scope, None, action_desc)?;
    Err(ApiError(CoreError::NotFound(format!(
        "storage profile '{id_norm}'"
    ))))
}

/// `POST /v1/storage/profiles/{id}/test` runs a live Put/Get/Delete round-trip against an
/// already-saved storage profile (decrypting stored credentials server-side) and updates `last_verified_at`.
pub async fn test_saved_storage_profile(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<TestR2Response>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    let target =
        resolve_profile_target(&state, &headers, &scope, &id, "test saved storage profile").await?;

    match probe_storage_roundtrip(target.storage.as_ref()).await {
        Ok(latency_ms) => {
            if let Some(mut rec) = target.record {
                let now = Utc::now();
                let expected_version = rec.version;
                rec.last_verified_at = Some(now);
                rec.updated_at = now;
                if let Err(err) = state
                    .metadata
                    .upsert_storage_profile(&rec, Some(expected_version))
                    .await
                {
                    tracing::warn!(
                        profile_id = %target.id_norm,
                        error = %err,
                        "failed updating last_verified_at after saved profile test"
                    );
                } else {
                    let _ = state.storage_resolver.sync_from_store().await;
                }
            }
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.profile.test",
                    target_type: "storage_profile",
                    target_id: Some(&target.id_norm),
                    outcome: "ok",
                    metadata: serde_json::json!({
                        "bucket": target.bucket,
                        "latency_ms": latency_ms,
                        "saved_profile": true,
                    }),
                },
            )
            .await;
            Ok(Json(TestR2Response {
                ok: true,
                latency_ms,
                bucket: target.bucket,
                endpoint: target.endpoint,
                message: format!(
                    "Storage profile '{}' verified (Put/Get/Delete passed in {latency_ms} ms)",
                    target.id_norm
                ),
            }))
        }
        Err(err) => {
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.profile.test",
                    target_type: "storage_profile",
                    target_id: Some(&target.id_norm),
                    outcome: "error",
                    metadata: serde_json::json!({
                        "bucket": target.bucket,
                        "error": err.to_string(),
                        "saved_profile": true,
                    }),
                },
            )
            .await;
            Err(ApiError(err))
        }
    }
}

/// `POST /v1/storage/profiles/{id}/verify-playback` verifies direct segment playback (`OPTIONS` +
/// `GET Range: bytes=0-15` + CORS headers) and cleans up the probe object immediately.
pub async fn verify_storage_profile_playback(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    body: Bytes,
) -> Result<Json<PlaybackProbeReport>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;

    let req = if body.is_empty() {
        VerifyPlaybackRequest::default()
    } else {
        serde_json::from_slice::<VerifyPlaybackRequest>(&body).map_err(|err| {
            ApiError(CoreError::Validation(format!(
                "invalid verify-playback JSON payload: {err}"
            )))
        })?
    };
    let origin = resolve_probe_origin(&req, &headers);
    let target = resolve_profile_target(
        &state,
        &headers,
        &scope,
        &id,
        "verify storage profile playback",
    )
    .await?;
    let id_norm = target.id_norm;
    let storage = target.storage;

    let runtime_policy = state.runtime_policy.get().await;
    let hints = state
        .storage_resolver
        .profile_delivery_hints(&id_norm)
        .unwrap_or_default();
    let effective_signing_mode = runtime_policy
        .edge_delivery
        .edge_signing_mode
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|s| s.parse::<EdgeSigningMode>().ok())
        .unwrap_or(state.config.storage.edge_signing_mode);
    let runtime_redirect = runtime_policy
        .edge_delivery
        .redirect_segments_to_public_url
        .unwrap_or(state.config.storage.redirect_segments_to_public_url);
    let redirect_enabled = if hints.edge_delivery.as_deref() == Some("proxy") {
        false
    } else if matches!(
        hints.edge_delivery.as_deref(),
        Some("public_url") | Some("presigned")
    ) {
        true
    } else {
        (runtime_redirect || runtime_policy.abr_player.direct_segment_uris)
            && effective_signing_mode != EdgeSigningMode::None
    };
    let url_signer = if effective_signing_mode == EdgeSigningMode::PresignedGet
        || hints.edge_delivery.as_deref() == Some("presigned")
    {
        None
    } else {
        Some(state.url_signer.as_ref())
    };

    match probe_storage_playback_cors(
        storage.as_ref(),
        url_signer,
        &id_norm,
        redirect_enabled,
        &origin,
        state.config.effective_allow_private_storage_endpoints(),
    )
    .await
    {
        Ok(report) => {
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.profile.verify_playback",
                    target_type: "storage_profile",
                    target_id: Some(&id_norm),
                    outcome: if report.ok { "ok" } else { "failed" },
                    metadata: serde_json::json!({
                        "origin": origin,
                        "delivery_mode": report.delivery_mode,
                        "ok": report.ok,
                        "options_status": report.options_status,
                        "range_status": report.range_status,
                    }),
                },
            )
            .await;
            Ok(Json(report))
        }
        Err(err) => {
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.profile.verify_playback",
                    target_type: "storage_profile",
                    target_id: Some(&id_norm),
                    outcome: "error",
                    metadata: serde_json::json!({
                        "origin": origin,
                        "error": err.to_string(),
                    }),
                },
            )
            .await;
            Err(ApiError(err))
        }
    }
}

/// `GET /v1/audit/events` returns recent immutable control-plane security audit events.
pub async fn list_audit_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ListAuditEventsQuery>,
) -> Result<Json<Vec<AuditEvent>>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "inspect security audit events")?;

    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let tenant_filter = if state.auth.is_enforced() && !crate::state::is_global_admin(&scope) {
        scope.tenant_id.as_deref()
    } else {
        None
    };
    let events = state
        .metadata
        .list_audit_events(tenant_filter, limit)
        .await?;
    Ok(Json(events))
}

/// `GET /v1/storage/status` returns current storage targets and masked R2 connection state.
pub async fn get_storage_status(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<StorageRuntimeStatus>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    if state.auth.is_enforced() || state.config.security.hardened {
        crate::state::require_operator_access(&state, &headers, &scope, "inspect storage status")?;
    }

    let mut status = state.storage_resolver.status();
    let has_admin = require_admin_access(&state, &headers, &scope, "inspect R2 details").is_ok();
    if !has_admin {
        status.r2.bucket = None;
        status.r2.endpoint = None;
        status.r2.region = None;
        status.r2.public_base_url = None;
        status.r2.access_key_id_masked = None;
    }

    Ok(Json(status))
}

/// `POST /v1/storage/r2/test` performs a live Put/Get/Delete round-trip against Cloudflare R2.
pub async fn test_r2_connection(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Json(req): Json<R2ConfigRequest>,
) -> Result<Json<TestR2Response>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(
        &state,
        &headers,
        &scope,
        "test runtime storage configuration",
    )?;

    let cfg = match req.into_runtime_config() {
        Ok(cfg) => cfg,
        Err(err) => {
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.r2.test",
                    target_type: "storage",
                    target_id: Some("r2"),
                    outcome: "error",
                    metadata: serde_json::json!({ "error": err.0.to_string() }),
                },
            )
            .await;
            return Err(err);
        }
    };
    let bucket = cfg.bucket.clone();
    let endpoint = cfg.endpoint.clone();
    match state.storage_resolver.test_r2_connection(&cfg).await {
        Ok(latency_ms) => {
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.r2.test",
                    target_type: "storage",
                    target_id: Some("r2"),
                    outcome: "ok",
                    metadata: serde_json::json!({
                        "bucket": bucket,
                        "endpoint": endpoint,
                        "latency_ms": latency_ms,
                    }),
                },
            )
            .await;
            Ok(Json(TestR2Response {
                ok: true,
                latency_ms,
                bucket,
                endpoint,
                message: format!(
                    "Cloudflare R2 verified (Put/Get/Delete passed in {latency_ms} ms)"
                ),
            }))
        }
        Err(err) => {
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.r2.test",
                    target_type: "storage",
                    target_id: Some("r2"),
                    outcome: "error",
                    metadata: serde_json::json!({
                        "bucket": bucket,
                        "endpoint": endpoint,
                        "error": err.to_string(),
                    }),
                },
            )
            .await;
            Err(ApiError(err))
        }
    }
}

/// `PUT /v1/storage/r2` verifies, persists, and connects Cloudflare R2 at runtime.
pub async fn configure_r2(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Json(req): Json<R2ConfigRequest>,
) -> Result<Json<StorageRuntimeStatus>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(
        &state,
        &headers,
        &scope,
        "modify runtime storage configuration",
    )?;

    let make_active = req.make_active;
    let cfg = match req.into_runtime_config() {
        Ok(cfg) => cfg,
        Err(err) => {
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.r2.configure",
                    target_type: "storage",
                    target_id: Some("r2"),
                    outcome: "error",
                    metadata: serde_json::json!({ "error": err.0.to_string() }),
                },
            )
            .await;
            return Err(err);
        }
    };
    let bucket = cfg.bucket.clone();
    let endpoint = cfg.endpoint.clone();
    let delete_raw_after_ready = cfg.delete_raw_after_ready;
    match state.storage_resolver.configure_r2(cfg, make_active).await {
        Ok(status) => {
            state.manifest_cache.invalidate_all();
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.r2.configure",
                    target_type: "storage",
                    target_id: Some("r2"),
                    outcome: "ok",
                    metadata: serde_json::json!({
                        "bucket": bucket,
                        "endpoint": endpoint,
                        "make_active": make_active,
                        "delete_raw_after_ready": delete_raw_after_ready,
                    }),
                },
            )
            .await;
            Ok(Json(status))
        }
        Err(err) => {
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.r2.configure",
                    target_type: "storage",
                    target_id: Some("r2"),
                    outcome: "error",
                    metadata: serde_json::json!({
                        "bucket": bucket,
                        "endpoint": endpoint,
                        "error": err.to_string(),
                    }),
                },
            )
            .await;
            Err(ApiError(err))
        }
    }
}

/// `DELETE /v1/storage/r2` disconnects runtime Cloudflare R2 and switches new uploads back to default.
pub async fn disconnect_r2(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<StorageRuntimeStatus>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(
        &state,
        &headers,
        &scope,
        "disconnect runtime storage configuration",
    )?;

    match state.storage_resolver.clear_r2().await {
        Ok(status) => {
            state.manifest_cache.invalidate_all();
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.r2.disconnect",
                    target_type: "storage",
                    target_id: Some("r2"),
                    outcome: "ok",
                    metadata: serde_json::json!({}),
                },
            )
            .await;
            Ok(Json(status))
        }
        Err(err) => {
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.r2.disconnect",
                    target_type: "storage",
                    target_id: Some("r2"),
                    outcome: "error",
                    metadata: serde_json::json!({ "error": err.to_string() }),
                },
            )
            .await;
            Err(ApiError(err))
        }
    }
}

/// `POST /v1/storage/target` sets the default upload destination (`"local"` / `"r2"`).
pub async fn set_upload_target(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Json(req): Json<SetUploadTargetRequest>,
) -> Result<Json<StorageRuntimeStatus>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "change active upload target")?;

    let target = req.target.clone();
    match state
        .storage_resolver
        .set_active_upload_target(&req.target)
        .await
    {
        Ok(status) => {
            state.manifest_cache.invalidate_all();
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.target.set",
                    target_type: "storage",
                    target_id: Some(&target),
                    outcome: "ok",
                    metadata: serde_json::json!({ "active_upload_target": status.active_upload_target }),
                },
            )
            .await;
            Ok(Json(status))
        }
        Err(err) => {
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "storage.target.set",
                    target_type: "storage",
                    target_id: Some(&target),
                    outcome: "error",
                    metadata: serde_json::json!({ "error": err.to_string() }),
                },
            )
            .await;
            Err(ApiError(err))
        }
    }
}
