//! Control-plane endpoints for runtime storage inspection and Cloudflare R2 configuration.

use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use serde::{Deserialize, Serialize};
use stream_core::{AuditEvent, CoreError, RuntimeR2Config, StorageRuntimeStatus, TenantScope};

use crate::error::ApiError;
use crate::state::{
    authorize_request, record_control_audit_event, require_admin_access, AuditRecordInput,
};
use crate::AppState;

/// Request payload for testing or configuring Cloudflare R2 credentials at runtime.
#[derive(Debug, Deserialize)]
pub struct R2ConfigRequest {
    pub account_id: Option<String>,
    pub endpoint: Option<String>,
    pub bucket: String,
    pub region: Option<String>,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub public_base_url: Option<String>,
    #[serde(default)]
    pub delete_raw_after_ready: bool,
    #[serde(default = "default_make_active")]
    pub make_active: bool,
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

/// Registers storage and audit management routes on the control-plane router.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/storage/status", get(get_storage_status))
        .route("/v1/storage/r2/test", post(test_r2_connection))
        .route(
            "/v1/storage/r2",
            axum::routing::put(configure_r2).delete(disconnect_r2),
        )
        .route("/v1/storage/target", post(set_upload_target))
        .route("/v1/audit/events", get(list_audit_events))
}

/// `GET /v1/audit/events` returns recent immutable control-plane security audit events.
pub async fn list_audit_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ListAuditEventsQuery>,
) -> Result<Json<Vec<AuditEvent>>, ApiError> {
    let scope = authorize_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "inspect security audit events")?;

    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let tenant_filter = if state.auth.is_enforced() && !scope.is_admin() {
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
    let scope = authorize_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;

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
    let scope = authorize_request(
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
    let scope = authorize_request(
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
    let scope = authorize_request(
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
    let scope = authorize_request(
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
