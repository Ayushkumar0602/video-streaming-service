//! Admin control-plane telemetry (`/v1/admin/overview`) and job control (`/v1/admin/jobs*`) endpoints.

use std::path::Path;

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::HeaderMap;
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use chrono::Utc;
use serde::Deserialize;
use stream_core::{
    AdminJobRecord, AdminOverviewSnapshot, ClusterEvent, ComputeDispatchRequest,
    CostOptimizationHint, StagingDiskProbe, StorageBackendKind, StorageProfileSummary, TenantScope,
};
use stream_worker::OsStagingDiskProbe;

use crate::error::ApiError;
use crate::state::{
    authorize_admin_or_request, record_control_audit_event, require_operator_access,
    AuditRecordInput,
};
use crate::AppState;

const DEFAULT_ADMIN_JOBS_LIMIT: u32 = 50;
const MAX_ADMIN_JOBS_LIMIT: u32 = 200;

/// Query parameters for `GET /v1/admin/jobs`.
#[derive(Debug, Default, Deserialize)]
pub struct ListAdminJobsQuery {
    pub status: Option<String>,
    pub limit: Option<u32>,
}

/// Registers `/v1/admin/overview`, `/v1/admin/jobs*`, and `/v1/admin/blueprints/{target}` endpoints on the control-plane router.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/admin/overview", get(get_admin_overview))
        .route("/v1/admin/jobs", get(list_admin_jobs))
        .route("/v1/admin/jobs/{id}/retry", post(retry_admin_job))
        .route("/v1/admin/jobs/{id}/cancel", post(cancel_admin_job))
        .route(
            "/v1/admin/blueprints/{target}",
            get(super::blueprints::get_blueprint),
        )
}

/// `GET /v1/admin/overview` returns bounded cluster queue, upload, video, staging, and cost telemetry.
pub async fn get_admin_overview(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<AdminOverviewSnapshot>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_operator_access(&state, &headers, &scope, "inspect admin cluster overview")?;

    let now = Utc::now();
    let mut snapshot = state.metadata.get_admin_overview(now).await?;
    snapshot.server_mode = state.config.server.mode.as_str().to_string();
    snapshot.active_default_storage = state.storage_resolver.default_upload_location();
    snapshot.staging_pressure_active = is_staging_under_pressure(&state);

    if snapshot.runtime_policy_version.is_none() {
        let cached_policy = state.runtime_policy.get().await;
        if cached_policy.version > 0 {
            snapshot.runtime_policy_version = Some(cached_policy.version);
        }
    }

    let admin_scope = TenantScope {
        tenant_id: None,
        subject: Some("admin-overview".to_string()),
        roles: vec!["admin".to_string()],
    };
    let profiles = match state.storage_resolver.as_profile_registry() {
        Some(registry) => registry
            .list_profiles(&admin_scope, false)
            .await
            .unwrap_or_default(),
        None => Vec::new(),
    };
    snapshot.cost_hints = build_overview_cost_hints(&state, &snapshot, &profiles);

    Ok(Json(snapshot))
}

/// `GET /v1/admin/jobs` lists up to 200 recent transcode jobs, optionally filtered by status.
pub async fn list_admin_jobs(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ListAdminJobsQuery>,
) -> Result<Json<Vec<AdminJobRecord>>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_operator_access(&state, &headers, &scope, "list admin transcode jobs")?;

    let limit = query
        .limit
        .unwrap_or(DEFAULT_ADMIN_JOBS_LIMIT)
        .clamp(1, MAX_ADMIN_JOBS_LIMIT);
    let status_filter = query
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let jobs = state.metadata.list_admin_jobs(status_filter, limit).await?;
    Ok(Json(jobs))
}

/// `POST /v1/admin/jobs/{id}/retry` resets a `failed` or `cancelled` job back to `queued`.
pub async fn retry_admin_job(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<AdminJobRecord>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_operator_access(&state, &headers, &scope, "retry transcode job")?;

    match state.metadata.retry_admin_job(&id, Utc::now()).await {
        Ok(updated) => {
            state.ready_cache.invalidate(&updated.video_id);
            state.manifest_cache.invalidate_video(&updated.video_id);
            let (storage_location, tenant_id) =
                match state.metadata.get_video(&updated.video_id).await {
                    Ok(video) => (video.storage_location, video.tenant_id),
                    Err(_) => (state.storage_resolver.default_upload_location(), None),
                };
            let dispatch_policy = state.runtime_policy.get().await.dispatch;
            state.dispatch_bridge.notify_job_enqueued(
                dispatch_policy,
                ComputeDispatchRequest {
                    job_id: updated.job_id.clone(),
                    video_id: updated.video_id.clone(),
                    storage_location,
                    tenant_id,
                },
            );
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "admin.job.retry",
                    target_type: "job",
                    target_id: Some(&id),
                    outcome: "ok",
                    metadata: serde_json::json!({
                        "video_id": updated.video_id,
                        "status": updated.status,
                    }),
                },
            )
            .await;
            Ok(Json(updated))
        }
        Err(err) => {
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "admin.job.retry",
                    target_type: "job",
                    target_id: Some(&id),
                    outcome: "error",
                    metadata: serde_json::json!({
                        "error": err.to_string(),
                    }),
                },
            )
            .await;
            Err(ApiError(err))
        }
    }
}

/// `POST /v1/admin/jobs/{id}/cancel` cancels a `queued` or `running` job and notifies cluster workers.
pub async fn cancel_admin_job(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<AdminJobRecord>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_operator_access(&state, &headers, &scope, "cancel transcode job")?;

    match state.metadata.cancel_admin_job(&id, Utc::now()).await {
        Ok(updated) => {
            state.cancellations.cancel(&updated.video_id);
            state.ready_cache.invalidate(&updated.video_id);
            state.manifest_cache.invalidate_video(&updated.video_id);
            let _ = state
                .control_bus
                .publish(ClusterEvent::VideoCancelled {
                    video_id: updated.video_id.clone(),
                })
                .await;

            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "admin.job.cancel",
                    target_type: "job",
                    target_id: Some(&id),
                    outcome: "ok",
                    metadata: serde_json::json!({
                        "video_id": updated.video_id,
                        "status": updated.status,
                    }),
                },
            )
            .await;
            Ok(Json(updated))
        }
        Err(err) => {
            record_control_audit_event(
                &state,
                &headers,
                &scope,
                AuditRecordInput {
                    action: "admin.job.cancel",
                    target_type: "job",
                    target_id: Some(&id),
                    outcome: "error",
                    metadata: serde_json::json!({
                        "error": err.to_string(),
                    }),
                },
            )
            .await;
            Err(ApiError(err))
        }
    }
}

fn is_staging_under_pressure(state: &AppState) -> bool {
    let min_free = state.config.transcoder.min_free_staging_bytes;
    if min_free == 0 {
        return false;
    }
    let path = Path::new(&state.config.transcoder.raw_staging_dir);
    matches!(OsStagingDiskProbe.free_bytes(path), Ok(free) if free < min_free)
}

fn build_overview_cost_hints(
    state: &AppState,
    snapshot: &AdminOverviewSnapshot,
    profiles: &[StorageProfileSummary],
) -> Vec<CostOptimizationHint> {
    let mut hints = Vec::new();
    let mut has_external_storage = false;
    let mut covered_profile_ids = std::collections::HashSet::new();

    for profile in profiles {
        if !profile.enabled {
            continue;
        }
        covered_profile_ids.insert(profile.id.to_ascii_lowercase());
        if !profile.provider.eq_ignore_ascii_case("local") {
            has_external_storage = true;
            if !profile.delete_raw_after_ready {
                hints.push(CostOptimizationHint {
                    code: "raw_source_retained".to_string(),
                    severity: "warning".to_string(),
                    profile_id: Some(profile.id.clone()),
                    message: format!(
                        "Storage profile '{}' ({}) retains raw source uploads after transcode completion (delete_raw_after_ready = false).",
                        profile.id, profile.provider
                    ),
                    recommendation: "Set delete_raw_after_ready = true on the storage profile to avoid paying duplicate storage for raw uploads after CMAF packaging.".to_string(),
                });
            }
        }
    }

    if state.config.storage.backend != StorageBackendKind::Local {
        has_external_storage = true;
        let backend_id = state.config.storage.backend.as_str();
        if !covered_profile_ids.contains(backend_id) && !state.config.storage.delete_raw_after_ready
        {
            hints.push(CostOptimizationHint {
                code: "raw_source_retained".to_string(),
                severity: "warning".to_string(),
                profile_id: Some(backend_id.to_string()),
                message: format!(
                    "Primary '{}' storage retains raw source uploads after transcode completion (delete_raw_after_ready = false).",
                    backend_id
                ),
                recommendation: "Set storage.delete_raw_after_ready = true once source archival is no longer needed.".to_string(),
            });
        }
    }

    let r2_status = state.storage_resolver.status().r2;
    if r2_status.configured {
        has_external_storage = true;
        if !covered_profile_ids.contains("r2") && !r2_status.delete_raw_after_ready {
            hints.push(CostOptimizationHint {
                code: "raw_source_retained".to_string(),
                severity: "warning".to_string(),
                profile_id: Some("r2".to_string()),
                message: "Runtime R2 storage retains raw source uploads after transcode completion (delete_raw_after_ready = false).".to_string(),
                recommendation: "Enable delete_raw_after_ready on runtime R2 configuration to reduce object storage footprint.".to_string(),
            });
        }
    }

    if has_external_storage && !state.config.storage.redirect_segments_to_public_url {
        hints.push(CostOptimizationHint {
            code: "segment_proxy_egress".to_string(),
            severity: "warning".to_string(),
            profile_id: None,
            message: "External object storage is active while storage.redirect_segments_to_public_url is false; binary media segments are proxied through the API server.".to_string(),
            recommendation: "Enable storage.redirect_segments_to_public_url = true with a public CDN URL or presigned GET so viewers fetch segments directly from edge/object storage.".to_string(),
        });
    }

    if snapshot.uploads.expired_uncleaned > 0 {
        hints.push(CostOptimizationHint {
            code: "expired_upload_backlog".to_string(),
            severity: "warning".to_string(),
            profile_id: None,
            message: format!(
                "{} expired incomplete upload session(s) have not yet been reaped from staging/object storage.",
                snapshot.uploads.expired_uncleaned
            ),
            recommendation: "Verify a worker process is running so the orphan upload reaper purges expired staged parts.".to_string(),
        });
    }

    if snapshot.staging_pressure_active {
        hints.push(CostOptimizationHint {
            code: "staging_disk_pressure".to_string(),
            severity: "critical".to_string(),
            profile_id: None,
            message: format!(
                "Staging directory '{}' has less free disk space than transcoder.min_free_staging_bytes ({} bytes).",
                state.config.transcoder.raw_staging_dir,
                state.config.transcoder.min_free_staging_bytes
            ),
            recommendation: "Free space in raw_staging_dir, expand the staging volume, or lower transcoder.max_concurrent_jobs.".to_string(),
        });
    }

    hints
}
