//! Admin control-plane telemetry (`/v1/admin/overview`) and job control (`/v1/admin/jobs*`) endpoints.

use std::path::Path;

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use stream_core::{
    new_id, validate_tenant_quota_id, AdminJobRecord, AdminOverviewSnapshot, AdminUploadRecord,
    AdminVideoRecord, AdminWorkerRecord, ClusterEvent, ComputeDispatchRequest, CoreError,
    CostOptimizationHint, DeletionJobRecord, DeletionJobStatus, ExecutionLogEntry,
    ExecutionLogFilter, OsStagingDiskProbe, ServerMode, StagingDiskProbe, StorageBackendKind,
    StorageKeys, StorageProfileSummary, TenantQuotaPolicy, TenantScope, TenantUsageSummary,
    UploadHandle, VideoStatus, WebhookOutboxEntry,
};

use crate::error::ApiError;
use crate::state::{
    authorize_admin_or_request, record_control_audit_event, require_admin_access,
    require_operator_access, resolve_storage_with_sync, AuditRecordInput,
};
use crate::AppState;

const DEFAULT_ADMIN_JOBS_LIMIT: u32 = 50;
const MAX_ADMIN_JOBS_LIMIT: u32 = 200;

/// Query parameters for filtered admin list endpoints (`jobs`, `uploads`, `videos`, `deletions`, `outbox`).
#[derive(Debug, Default, Deserialize)]
pub struct ListAdminJobsQuery {
    pub status: Option<String>,
    pub limit: Option<u32>,
}

#[derive(Debug, Serialize)]
pub struct AdminUploadAbortResponse {
    pub upload_id: String,
    pub video_id: String,
    pub status: &'static str,
}

#[derive(Debug, Serialize)]
pub struct AdminVideoTimelineResponse {
    pub video: AdminVideoRecord,
    pub stage_timings: serde_json::Value,
    pub jobs: Vec<AdminJobRecord>,
    pub logs: Vec<ExecutionLogEntry>,
}

/// Combined quota policy and live usage view returned by `GET /v1/admin/quotas*`.
#[derive(Debug, Serialize)]
pub struct AdminTenantQuotaView {
    pub tenant_id: String,
    pub policy: Option<TenantQuotaPolicy>,
    pub effective_policy: Option<TenantQuotaPolicy>,
    pub usage: TenantUsageSummary,
}

/// Request payload for `PUT /v1/admin/quotas/{tenant_id}`.
#[derive(Debug, Default, Deserialize)]
pub struct UpsertTenantQuotaRequest {
    #[serde(default)]
    pub max_storage_bytes: Option<i64>,
    #[serde(default)]
    pub max_concurrent_uploads: Option<i64>,
    #[serde(default)]
    pub max_active_jobs: Option<i64>,
    #[serde(default)]
    pub max_video_duration_secs: Option<i64>,
    #[serde(default)]
    pub max_source_pixels: Option<i64>,
}

/// Registers `/v1/admin/overview`, `/v1/admin/jobs*`, `/v1/admin/uploads*`,
/// `/v1/admin/videos*`, `/v1/admin/workers`, `/v1/admin/deletions*`,
/// `/v1/admin/webhooks/outbox*`, `/v1/admin/quotas*`, and `/v1/admin/blueprints/{target}` endpoints.
pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/admin/overview", get(get_admin_overview))
        .route("/v1/admin/jobs", get(list_admin_jobs))
        .route("/v1/admin/jobs/{id}/retry", post(retry_admin_job))
        .route("/v1/admin/jobs/{id}/cancel", post(cancel_admin_job))
        .route("/v1/admin/uploads", get(list_admin_uploads))
        .route("/v1/admin/uploads/{id}/abort", post(abort_admin_upload))
        .route("/v1/admin/videos", get(list_admin_videos))
        .route(
            "/v1/admin/videos/{id}/timeline",
            get(get_admin_video_timeline),
        )
        .route("/v1/admin/workers", get(list_admin_workers))
        .route("/v1/admin/deletions", get(list_admin_deletions))
        .route("/v1/admin/deletions/{id}/retry", post(retry_admin_deletion))
        .route("/v1/admin/webhooks/outbox", get(list_admin_outbox))
        .route(
            "/v1/admin/webhooks/outbox/{id}/replay",
            post(replay_admin_outbox),
        )
        .route("/v1/admin/quotas", get(list_admin_quotas))
        .route(
            "/v1/admin/quotas/{tenant_id}",
            get(get_admin_quota)
                .put(upsert_admin_quota)
                .delete(delete_admin_quota),
        )
        .route(
            "/v1/admin/blueprints/{target}",
            get(super::blueprints::get_blueprint),
        )
}

async fn authorize_admin_operator(
    state: &AppState,
    headers: &HeaderMap,
    cached_scope: Option<&Extension<TenantScope>>,
    action: &str,
) -> Result<TenantScope, ApiError> {
    let scope =
        authorize_admin_or_request(state, headers, cached_scope.map(|Extension(s)| s)).await?;
    require_operator_access(state, headers, &scope, action)?;
    if state.auth.is_enforced() && scope.tenant_id.is_some() {
        return Err(ApiError(CoreError::Forbidden(format!(
            "cluster-global operator or admin credential required to {action}"
        ))));
    }
    Ok(scope)
}

/// `GET /v1/admin/overview` returns bounded cluster queue, upload, video, staging, and cost telemetry.
pub async fn get_admin_overview(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<AdminOverviewSnapshot>, ApiError> {
    let _scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "inspect admin cluster overview",
    )
    .await?;

    let now = Utc::now();
    let mut snapshot = state.metadata.get_admin_overview(now).await?;
    snapshot.server_mode = state.config.server.mode.as_str().to_string();
    snapshot.active_default_storage = state.storage_resolver.default_upload_location();
    snapshot.staging_pressure_active = is_staging_under_pressure(&state, now).await;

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
    let _scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "list admin transcode jobs",
    )
    .await?;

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
    let scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "retry transcode job",
    )
    .await?;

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
                    attempt: Some(updated.attempt.max(1)),
                    dispatch_generation: Some(updated.dispatch_generation.max(1)),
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
    let scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "cancel transcode job",
    )
    .await?;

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

/// `GET /v1/admin/uploads` returns active, stalled, expired, or completed upload sessions.
pub async fn list_admin_uploads(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ListAdminJobsQuery>,
) -> Result<Json<Vec<AdminUploadRecord>>, ApiError> {
    let _scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "list admin upload sessions",
    )
    .await?;
    let limit = query
        .limit
        .unwrap_or(DEFAULT_ADMIN_JOBS_LIMIT)
        .clamp(1, MAX_ADMIN_JOBS_LIMIT);
    let uploads = state
        .metadata
        .list_admin_uploads(query.status.as_deref(), limit, Utc::now())
        .await?;
    Ok(Json(uploads))
}

/// `POST /v1/admin/uploads/{id}/abort` aborts an active/stalled upload, cleans multipart/staged parts, and tombstones the asset.
pub async fn abort_admin_upload(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<AdminUploadAbortResponse>, ApiError> {
    let scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "abort upload session",
    )
    .await?;

    let session = state.metadata.get_upload_session(&id).await?;
    let video = state.metadata.get_video(&session.video_id).await?;
    if matches!(
        video.status,
        VideoStatus::Ready | VideoStatus::Deleting | VideoStatus::Deleted
    ) {
        return Err(ApiError(CoreError::Conflict(format!(
            "upload '{id}' belongs to video '{}' in terminal status '{}'",
            video.id,
            video.status.as_str()
        ))));
    }

    let mp_id = state
        .metadata
        .get_upload_resumption_meta(&id)
        .await
        .ok()
        .flatten()
        .and_then(|m| m.multipart_upload_id);

    if let Ok(storage) =
        resolve_storage_with_sync(&state, &video.storage_location, video.tenant_id.as_deref()).await
    {
        if let Some(ref mp) = mp_id {
            let _ = storage
                .abort_multipart_upload_by_key(&session.target_key, mp)
                .await;
        }
        let _ = storage
            .abort_upload(&UploadHandle {
                upload_id: id.clone(),
                target_key: session.target_key.clone(),
                backend_upload_id: session.storage_upload_id.clone(),
            })
            .await;
        if let Ok(prefix) = StorageKeys::upload_prefix(&id) {
            let _ = storage.delete_prefix(&prefix).await;
        }
    }

    let now = Utc::now();
    state
        .metadata
        .enqueue_video_deletion(&DeletionJobRecord {
            id: new_id(),
            video_id: video.id.clone(),
            tenant_id: video.tenant_id.clone(),
            storage_location: video.storage_location.clone(),
            upload_id: Some(id.clone()),
            multipart_upload_id: mp_id,
            status: DeletionJobStatus::Pending,
            attempts: 0,
            next_retry_at: now,
            last_error: Some("upload aborted by admin".to_string()),
            reclaimed_bytes: 0,
            created_at: now,
            updated_at: now,
        })
        .await?;

    let _ = state
        .control_bus
        .publish(ClusterEvent::VideoCancelled {
            video_id: video.id.clone(),
        })
        .await;
    let _ = state
        .metadata
        .append_execution_log(&ExecutionLogEntry {
            id: new_id(),
            occurred_at: now,
            level: "WARN".to_string(),
            component: "admin".to_string(),
            target: "stream_api::admin_ops".to_string(),
            video_id: Some(video.id.clone()),
            job_id: None,
            upload_id: Some(id.clone()),
            worker_id: None,
            stage: Some("upload_aborted".to_string()),
            message: "upload session aborted and queued for cleanup by admin".to_string(),
            details_json: None,
        })
        .await;
    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "admin.upload.abort",
            target_type: "upload",
            target_id: Some(&id),
            outcome: "ok",
            metadata: serde_json::json!({ "video_id": video.id }),
        },
    )
    .await;

    Ok(Json(AdminUploadAbortResponse {
        upload_id: id,
        video_id: video.id,
        status: "aborted",
    }))
}

/// `GET /v1/admin/videos` returns operational video catalog rows with stage timings.
pub async fn list_admin_videos(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ListAdminJobsQuery>,
) -> Result<Json<Vec<AdminVideoRecord>>, ApiError> {
    let _scope =
        authorize_admin_operator(&state, &headers, cached_scope.as_ref(), "list admin videos")
            .await?;
    let limit = query
        .limit
        .unwrap_or(DEFAULT_ADMIN_JOBS_LIMIT)
        .clamp(1, MAX_ADMIN_JOBS_LIMIT);
    let videos = state
        .metadata
        .list_admin_videos(query.status.as_deref(), limit)
        .await?;
    Ok(Json(videos))
}

/// `GET /v1/admin/videos/{id}/timeline` returns video details, parsed stage durations, jobs, and execution logs.
pub async fn get_admin_video_timeline(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<AdminVideoTimelineResponse>, ApiError> {
    let _scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "inspect admin video timeline",
    )
    .await?;

    let asset = state.metadata.get_video(&id).await?;
    let stage_timings_json = state
        .metadata
        .get_video_stage_timings(&id)
        .await
        .unwrap_or_else(|_| "{}".to_string());
    let title = asset
        .title
        .clone()
        .or_else(|| asset.original_filename.clone())
        .unwrap_or_else(|| asset.id.clone());
    let video = AdminVideoRecord {
        id: asset.id.clone(),
        title,
        original_filename: asset.original_filename,
        tenant_id: asset.tenant_id,
        status: asset.status.as_str().to_string(),
        progress_pct: asset.progress_pct,
        stage_detail: asset.stage_detail,
        storage_location: asset.storage_location,
        encryption_mode: asset.encryption_mode,
        duration_secs: asset.duration_secs,
        source_width: asset.source_width,
        source_height: asset.source_height,
        has_dash: asset.has_dash,
        error_message: asset.error_message,
        stage_timings_json: stage_timings_json.clone(),
        created_at: asset.created_at,
        updated_at: asset.updated_at,
    };

    let stage_timings =
        serde_json::from_str(&stage_timings_json).unwrap_or_else(|_| serde_json::json!({}));
    let jobs = state.metadata.list_admin_jobs_for_video(&id, 100).await?;
    let logs = state
        .metadata
        .list_execution_logs(&ExecutionLogFilter {
            video_id: Some(id),
            limit: 200,
            ..Default::default()
        })
        .await?;

    Ok(Json(AdminVideoTimelineResponse {
        video,
        stage_timings,
        jobs,
        logs,
    }))
}

/// `GET /v1/admin/workers` lists active and recently stale worker nodes with staging disk metrics.
pub async fn list_admin_workers(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ListAdminJobsQuery>,
) -> Result<Json<Vec<AdminWorkerRecord>>, ApiError> {
    let _scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "list admin workers",
    )
    .await?;
    let limit = query
        .limit
        .unwrap_or(DEFAULT_ADMIN_JOBS_LIMIT)
        .clamp(1, MAX_ADMIN_JOBS_LIMIT);
    let workers = state
        .metadata
        .list_active_workers(Utc::now(), 90, limit)
        .await?;
    Ok(Json(workers))
}

/// `GET /v1/admin/deletions` returns asynchronous deletion jobs and dead-letter failures.
pub async fn list_admin_deletions(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ListAdminJobsQuery>,
) -> Result<Json<Vec<DeletionJobRecord>>, ApiError> {
    let _scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "list admin deletion jobs",
    )
    .await?;
    let limit = query
        .limit
        .unwrap_or(DEFAULT_ADMIN_JOBS_LIMIT)
        .clamp(1, MAX_ADMIN_JOBS_LIMIT);
    let deletions = state
        .metadata
        .list_admin_deletions(query.status.as_deref(), limit)
        .await?;
    Ok(Json(deletions))
}

/// `POST /v1/admin/deletions/{id}/retry` resets a `failed` or `dead_letter` deletion job to `pending`.
pub async fn retry_admin_deletion(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<DeletionJobRecord>, ApiError> {
    let scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "retry deletion job",
    )
    .await?;

    let retried = state.metadata.retry_admin_deletion(&id, Utc::now()).await?;
    let _ = state
        .control_bus
        .publish(ClusterEvent::VideoCancelled {
            video_id: retried.video_id.clone(),
        })
        .await;
    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "admin.deletion.retry",
            target_type: "deletion",
            target_id: Some(&id),
            outcome: "ok",
            metadata: serde_json::json!({ "video_id": retried.video_id }),
        },
    )
    .await;
    Ok(Json(retried))
}

/// `GET /v1/admin/webhooks/outbox` lists webhook delivery attempts, pending retries, and dead-letters.
pub async fn list_admin_outbox(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Query(query): Query<ListAdminJobsQuery>,
) -> Result<Json<Vec<WebhookOutboxEntry>>, ApiError> {
    let _scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "list admin webhook outbox",
    )
    .await?;
    let limit = query
        .limit
        .unwrap_or(DEFAULT_ADMIN_JOBS_LIMIT)
        .clamp(1, MAX_ADMIN_JOBS_LIMIT);
    let entries = state
        .metadata
        .list_admin_outbox(query.status.as_deref(), limit)
        .await?;
    Ok(Json(entries))
}

/// `POST /v1/admin/webhooks/outbox/{id}/replay` re-queues a `dead_letter` or `delivered` webhook outbox entry.
pub async fn replay_admin_outbox(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<WebhookOutboxEntry>, ApiError> {
    let scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "replay webhook outbox",
    )
    .await?;

    let replayed = state.metadata.replay_admin_outbox(&id, Utc::now()).await?;
    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "admin.outbox.replay",
            target_type: "webhook_outbox",
            target_id: Some(&id),
            outcome: "ok",
            metadata: serde_json::json!({
                "video_id": replayed.video_id,
                "event_type": replayed.event_type,
            }),
        },
    )
    .await;
    Ok(Json(replayed))
}

fn validate_non_negative_u64(raw: Option<i64>, field: &str) -> Result<Option<u64>, ApiError> {
    raw.map(|v| {
        u64::try_from(v).map_err(|_| {
            ApiError(CoreError::Validation(format!(
                "{field} must be a non-negative integer"
            )))
        })
    })
    .transpose()
}

fn validate_non_negative_u32(raw: Option<i64>, field: &str) -> Result<Option<u32>, ApiError> {
    raw.map(|v| {
        i32::try_from(v)
            .ok()
            .filter(|&n| n >= 0)
            .map(|n| n as u32)
            .ok_or_else(|| {
                ApiError(CoreError::Validation(format!(
                    "{field} must be a non-negative 32-bit integer (0..={})",
                    i32::MAX
                )))
            })
    })
    .transpose()
}

/// `GET /v1/admin/quotas` lists configured tenant quota policies with live usage summaries.
pub async fn list_admin_quotas(
    State(state): State<AppState>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<Vec<AdminTenantQuotaView>>, ApiError> {
    let _scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "list tenant quotas",
    )
    .await?;

    let policies = state.metadata.list_tenant_quotas().await?;
    let mut views = Vec::with_capacity(policies.len());
    for policy in policies {
        let usage = state.metadata.get_tenant_usage(&policy.tenant_id).await?;
        views.push(AdminTenantQuotaView {
            tenant_id: policy.tenant_id.clone(),
            effective_policy: Some(policy.clone()),
            policy: Some(policy),
            usage,
        });
    }
    Ok(Json(views))
}

/// `GET /v1/admin/quotas/{tenant_id}` returns the custom/effective quota policy and live usage for `tenant_id`.
pub async fn get_admin_quota(
    State(state): State<AppState>,
    AxumPath(tenant_id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<Json<AdminTenantQuotaView>, ApiError> {
    let _scope = authorize_admin_operator(
        &state,
        &headers,
        cached_scope.as_ref(),
        "inspect tenant quota",
    )
    .await?;

    let tid = validate_tenant_quota_id(&tenant_id)?;
    let policy = state.metadata.get_tenant_quota(&tid).await?;
    let effective_policy = if policy.is_some() {
        policy.clone()
    } else {
        state.metadata.get_tenant_quota("*").await?
    };
    let usage = state.metadata.get_tenant_usage(&tid).await?;

    Ok(Json(AdminTenantQuotaView {
        tenant_id: tid,
        policy,
        effective_policy,
        usage,
    }))
}

/// `PUT /v1/admin/quotas/{tenant_id}` upserts per-tenant (or `"*"` global default) quota ceilings.
pub async fn upsert_admin_quota(
    State(state): State<AppState>,
    AxumPath(tenant_id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Json(req): Json<UpsertTenantQuotaRequest>,
) -> Result<Json<TenantQuotaPolicy>, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "update tenant quota")?;

    let tid = validate_tenant_quota_id(&tenant_id)?;
    let policy = TenantQuotaPolicy {
        tenant_id: tid.clone(),
        max_storage_bytes: validate_non_negative_u64(req.max_storage_bytes, "max_storage_bytes")?,
        max_concurrent_uploads: validate_non_negative_u32(
            req.max_concurrent_uploads,
            "max_concurrent_uploads",
        )?,
        max_active_jobs: validate_non_negative_u32(req.max_active_jobs, "max_active_jobs")?,
        max_video_duration_secs: validate_non_negative_u64(
            req.max_video_duration_secs,
            "max_video_duration_secs",
        )?,
        max_source_pixels: validate_non_negative_u64(req.max_source_pixels, "max_source_pixels")?,
        updated_at: Utc::now(),
    };
    let saved = state.metadata.upsert_tenant_quota(&policy).await?;

    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "admin.quota.upsert",
            target_type: "tenant_quota",
            target_id: Some(&tid),
            outcome: "ok",
            metadata: serde_json::json!({
                "max_storage_bytes": saved.max_storage_bytes,
                "max_concurrent_uploads": saved.max_concurrent_uploads,
                "max_active_jobs": saved.max_active_jobs,
                "max_video_duration_secs": saved.max_video_duration_secs,
                "max_source_pixels": saved.max_source_pixels,
            }),
        },
    )
    .await;

    Ok(Json(saved))
}

/// `DELETE /v1/admin/quotas/{tenant_id}` removes a custom quota override for `tenant_id`.
pub async fn delete_admin_quota(
    State(state): State<AppState>,
    AxumPath(tenant_id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
) -> Result<StatusCode, ApiError> {
    let scope = authorize_admin_or_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_admin_access(&state, &headers, &scope, "delete tenant quota")?;

    let tid = validate_tenant_quota_id(&tenant_id)?;
    let deleted = state.metadata.delete_tenant_quota(&tid).await?;
    if !deleted {
        return Err(ApiError(CoreError::NotFound(format!(
            "tenant quota '{tid}'"
        ))));
    }

    record_control_audit_event(
        &state,
        &headers,
        &scope,
        AuditRecordInput {
            action: "admin.quota.delete",
            target_type: "tenant_quota",
            target_id: Some(&tid),
            outcome: "ok",
            metadata: serde_json::json!({}),
        },
    )
    .await;

    Ok(StatusCode::NO_CONTENT)
}

async fn is_staging_under_pressure(state: &AppState, now: DateTime<Utc>) -> bool {
    let min_free = state.config.transcoder.min_free_staging_bytes;
    if min_free == 0 {
        return false;
    }
    if let Ok(workers) = state.metadata.list_active_workers(now, 90, 200).await {
        let with_telemetry: Vec<&AdminWorkerRecord> = workers
            .iter()
            .filter(|w| !w.is_stale && w.total_staging_bytes > 0)
            .collect();
        if !with_telemetry.is_empty() {
            return with_telemetry
                .iter()
                .any(|w| w.free_staging_bytes < min_free);
        }
    }
    if state.config.server.mode == ServerMode::Api {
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
