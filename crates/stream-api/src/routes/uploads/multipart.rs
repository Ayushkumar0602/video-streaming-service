//! Presigned S3/R2/GCS/Azure multipart part presigning, client progress reporting, and completion handlers.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use axum::extract::{Extension, Path as AxumPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use chrono::{Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};
use stream_core::{
    new_id, CompletedPartSpec, CoreError, ExecutionLogEntry, SignedPartTarget, StorageKeys,
    TenantScope, UploadHandle, UploadPartRecord,
};

use crate::error::ApiError;
use crate::state::{authorize_request, require_write_access, resolve_storage_with_sync};
use crate::AppState;

use super::finalize::{
    authorize_tus_aware, ensure_video_not_deleted, finalize_and_queue_upload,
    load_active_upload_session, FinalizeStorageAction,
};
use super::tus::{writer_lease_secs, UploadWriterLease};
use super::PutUploadResponse;

#[derive(Debug, Deserialize)]
pub struct ReportUploadProgressRequest {
    received_bytes: u64,
    #[serde(default)]
    progress_pct: Option<u8>,
    #[serde(default)]
    stage_detail: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ReportUploadProgressResponse {
    upload_id: String,
    video_id: String,
    received_bytes: u64,
    progress_pct: u8,
}

/// `POST /v1/uploads/{upload_id}/progress` reports client-side multipart/direct upload progress
/// and refreshes sliding upload retention so `/admin` displays real-time upload progress bars.
pub async fn report_upload_progress(
    State(state): State<AppState>,
    AxumPath(upload_id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Json(req): Json<ReportUploadProgressRequest>,
) -> Result<Json<ReportUploadProgressResponse>, ApiError> {
    let scope = authorize_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_write_access(&state, &scope, "report upload progress")?;

    let (session, _video) = load_active_upload_session(&state, &scope, &upload_id, false).await?;
    let clamped_bytes = if session.total_bytes > 0 {
        req.received_bytes.min(session.total_bytes)
    } else {
        req.received_bytes
    };
    let progress_pct = req
        .progress_pct
        .unwrap_or_else(|| {
            clamped_bytes
                .saturating_mul(100)
                .checked_div(session.total_bytes)
                .unwrap_or(0)
                .min(100) as u8
        })
        .min(100);
    let stage_clean = req
        .stage_detail
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 128)
        .map(str::to_string);

    let now = Utc::now();
    let retention_secs = effective_upload_retention_secs(&state).await;
    state
        .metadata
        .update_upload_client_progress(
            &upload_id,
            clamped_bytes,
            progress_pct,
            stage_clean.as_deref(),
            now,
            now + ChronoDuration::seconds(retention_secs),
        )
        .await?;

    Ok(Json(ReportUploadProgressResponse {
        upload_id,
        video_id: session.video_id,
        received_bytes: clamped_bytes,
        progress_pct,
    }))
}

#[derive(Debug, Deserialize)]
pub struct PresignUploadPartsRequest {
    pub part_numbers: Vec<u32>,
    #[serde(default)]
    pub part_size_bytes: Option<u64>,
    #[serde(default)]
    pub part_sizes: BTreeMap<u32, u64>,
}

#[derive(Debug, Serialize)]
pub struct PresignUploadPartsResponse {
    pub upload_id: String,
    pub video_id: String,
    pub multipart_upload_id: String,
    pub urls: Vec<SignedPartTarget>,
    pub already_completed_parts: Vec<u32>,
}

#[derive(Debug, Default, Deserialize)]
struct CompleteUploadRequestBody {
    #[serde(default)]
    parts: Vec<CompletePartItem>,
}

#[derive(Debug, Deserialize)]
struct CompletePartItem {
    part_number: u32,
    etag: String,
    #[serde(default)]
    size_bytes: Option<u64>,
}

pub(super) async fn effective_upload_retention_secs(state: &AppState) -> i64 {
    let policy = state.runtime_policy.get().await;
    let secs = if policy.retention.upload_retention_secs > 0 {
        policy.retention.upload_retention_secs
    } else {
        state.config.server.upload_expiry_secs
    };
    i64::try_from(secs.max(60)).unwrap_or(172_800)
}

pub(super) async fn effective_resumption_enabled(state: &AppState) -> bool {
    let policy = state.runtime_policy.get().await;
    state.config.server.enable_upload_resumption && policy.retention.enable_upload_resumption
}

/// `POST /v1/uploads/{upload_id}/parts` issues signed per-part PUT URLs for `multipart_presigned` uploads,
/// skipping any part numbers already persisted in `upload_parts`.
pub async fn presign_upload_parts(
    State(state): State<AppState>,
    AxumPath(upload_id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    Json(req): Json<PresignUploadPartsRequest>,
) -> Result<Json<PresignUploadPartsResponse>, ApiError> {
    let scope = authorize_request(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await?;
    require_write_access(&state, &scope, "presign upload parts")?;

    if req.part_numbers.is_empty() || req.part_numbers.len() > 100 {
        return Err(ApiError(CoreError::Validation(
            "part_numbers must contain between 1 and 100 entries per request".into(),
        )));
    }

    let (session, video) = load_active_upload_session(&state, &scope, &upload_id, false).await?;
    let meta = state
        .metadata
        .get_upload_resumption_meta(&upload_id)
        .await?
        .and_then(|m| m.multipart_upload_id)
        .ok_or_else(|| {
            ApiError(CoreError::Conflict(format!(
                "upload '{upload_id}' is not a multipart_presigned session"
            )))
        })?;

    let storage =
        resolve_storage_with_sync(&state, &video.storage_location, video.tenant_id.as_deref())
            .await?;

    let existing_parts = state.metadata.list_upload_parts(&upload_id).await?;
    let already_completed_parts: Vec<u32> = existing_parts.iter().map(|p| p.part_number).collect();
    let completed_set: HashSet<u32> = already_completed_parts.iter().copied().collect();

    let ttl_secs = state.config.effective_presigned_ttl_secs();
    let mut urls = Vec::with_capacity(req.part_numbers.len());
    for part_number in req.part_numbers {
        if part_number == 0 || part_number > 10_000 {
            return Err(ApiError(CoreError::Validation(format!(
                "invalid part_number {part_number}; expected 1..=10000"
            ))));
        }
        if completed_set.contains(&part_number) {
            continue;
        }
        let part_len = req
            .part_sizes
            .get(&part_number)
            .copied()
            .or(req.part_size_bytes);
        let signed = storage
            .presign_upload_part(&session.target_key, &meta, part_number, part_len, ttl_secs)
            .await?
            .ok_or_else(|| {
                ApiError(CoreError::Validation(
                    "multipart_presigned is not supported by the active storage backend".into(),
                ))
            })?;
        urls.push(signed);
    }

    let now = Utc::now();
    let retention_secs = effective_upload_retention_secs(&state).await;
    let _ = state
        .metadata
        .touch_upload_activity(
            &upload_id,
            now,
            now + ChronoDuration::seconds(retention_secs),
        )
        .await;

    Ok(Json(PresignUploadPartsResponse {
        upload_id,
        video_id: session.video_id,
        multipart_upload_id: meta,
        urls,
        already_completed_parts,
    }))
}

/// `POST /v1/uploads/{upload_id}/complete` verifies a presigned/multipart upload (or retries finalization) and queues transcoding.
pub async fn complete_upload(
    State(state): State<AppState>,
    AxumPath(upload_id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let scope = match authorize_tus_aware(
        &state,
        &headers,
        cached_scope.as_ref().map(|Extension(s)| s),
    )
    .await
    {
        Ok(scope) => scope,
        Err(resp) => return Ok(*resp),
    };
    require_write_access(&state, &scope, "complete upload")?;

    let req_body: CompleteUploadRequestBody = if body.is_empty() {
        CompleteUploadRequestBody::default()
    } else {
        serde_json::from_slice(&body).map_err(|err| {
            ApiError(CoreError::Validation(format!(
                "invalid JSON complete upload payload: {err}"
            )))
        })?
    };

    let (session, video) = load_active_upload_session(&state, &scope, &upload_id, true).await?;
    let storage =
        resolve_storage_with_sync(&state, &video.storage_location, video.tenant_id.as_deref())
            .await?;

    if session.completed {
        return Err(ApiError(CoreError::Conflict(format!(
            "upload '{upload_id}' cannot be completed in its current state"
        ))));
    }

    let lease_secs = writer_lease_secs(&state);
    let mut writer_lease = UploadWriterLease::acquire(
        Arc::clone(&state.metadata),
        &upload_id,
        session.received_bytes,
        lease_secs,
    )
    .await?;

    if let Err(err) = ensure_video_not_deleted(&state, &session, &storage).await {
        writer_lease.release().await;
        return Err(err);
    }

    let handle = UploadHandle {
        upload_id: session.id.clone(),
        target_key: session.target_key.clone(),
        backend_upload_id: session.storage_upload_id.clone(),
    };
    let resumption_meta = state
        .metadata
        .get_upload_resumption_meta(&upload_id)
        .await?;
    let multipart_id = resumption_meta
        .as_ref()
        .and_then(|m| m.multipart_upload_id.as_deref());

    // If all declared bytes were already received via TUS or prior commit (including unsized PUT
    // awaiting active job quota), idempotently finalize/enqueue.
    if multipart_id.is_none()
        && (session.received_bytes == session.total_bytes
            || (session.total_bytes == 0
                && session.received_bytes > 0
                && storage.stat(&session.target_key).await.is_ok()))
    {
        let action = if session.total_bytes == 0 {
            FinalizeStorageAction::AlreadyAtTarget
        } else {
            FinalizeStorageAction::TusParts(&handle)
        };
        finalize_and_queue_upload(
            &state,
            &storage,
            &session,
            &mut writer_lease,
            action,
            session.received_bytes,
        )
        .await?;
    } else if let Some(mp_id) = multipart_id {
        if req_body.parts.len() > 10_000 {
            writer_lease.release().await;
            return Err(ApiError(CoreError::Validation(format!(
                "multipart upload parts count {} exceeds S3 maximum of 10000",
                req_body.parts.len()
            ))));
        }
        let mut merged_parts: BTreeMap<u32, (String, u64)> = BTreeMap::new();
        for existing in state.metadata.list_upload_parts(&upload_id).await? {
            merged_parts.insert(
                existing.part_number,
                (existing.storage_key, existing.size_bytes),
            );
        }
        let mut batch_records = Vec::with_capacity(req_body.parts.len());
        for item in &req_body.parts {
            if item.part_number == 0 || item.part_number > 10_000 {
                writer_lease.release().await;
                return Err(ApiError(CoreError::Validation(format!(
                    "invalid part_number {}; expected 1..=10000",
                    item.part_number
                ))));
            }
            let clean_etag = item.etag.trim().trim_matches('"').to_string();
            let size = item.size_bytes.unwrap_or(0);
            merged_parts.insert(item.part_number, (clean_etag.clone(), size));
            batch_records.push(UploadPartRecord {
                upload_id: upload_id.clone(),
                part_number: item.part_number,
                storage_key: clean_etag,
                offset_start: 0,
                size_bytes: size,
            });
        }
        if !batch_records.is_empty() {
            state
                .metadata
                .upsert_multipart_parts_batch(&batch_records)
                .await?;
        }

        if merged_parts.is_empty() {
            writer_lease.release().await;
            return Err(ApiError(CoreError::Validation(
                "multipart upload completion requires uploaded part records".into(),
            )));
        }

        let specs: Vec<CompletedPartSpec> = merged_parts
            .into_iter()
            .map(|(part_number, (etag, _))| CompletedPartSpec { part_number, etag })
            .collect();

        // Only call CompleteMultipartUpload if target object does not already exist (idempotent retry).
        let final_meta = match storage.stat(&session.target_key).await {
            Ok(meta) => meta,
            Err(CoreError::NotFound(_)) => {
                match storage
                    .complete_multipart_upload(&session.target_key, mp_id, &specs)
                    .await
                {
                    Ok(()) => {}
                    Err(err) => {
                        let _ = state
                            .metadata
                            .append_execution_log(&ExecutionLogEntry {
                                id: new_id(),
                                occurred_at: Utc::now(),
                                level: "ERROR".to_string(),
                                component: "upload".to_string(),
                                target: "stream_api::uploads".to_string(),
                                video_id: Some(session.video_id.clone()),
                                job_id: None,
                                upload_id: Some(upload_id.clone()),
                                worker_id: None,
                                stage: Some("complete_multipart".to_string()),
                                message: format!("multipart completion failed: {err}"),
                                details_json: None,
                            })
                            .await;
                        writer_lease.release().await;
                        return Err(ApiError(err));
                    }
                }
                match storage.stat(&session.target_key).await {
                    Ok(meta) => meta,
                    Err(err) => {
                        writer_lease.release().await;
                        return Err(ApiError(err));
                    }
                }
            }
            Err(err) => {
                writer_lease.release().await;
                return Err(ApiError(err));
            }
        };

        if final_meta.size > state.config.server.max_upload_bytes {
            let _ = storage.delete_prefix(&session.target_key).await;
            writer_lease.release().await;
            return Err(ApiError(CoreError::PayloadTooLarge(format!(
                "uploaded object size {} exceeds max_upload_bytes {}",
                final_meta.size, state.config.server.max_upload_bytes
            ))));
        }
        if session.total_bytes > 0 && final_meta.size != session.total_bytes {
            writer_lease.release().await;
            return Err(ApiError(CoreError::Conflict(format!(
                "uploaded object size {} does not match declared total_bytes {}",
                final_meta.size, session.total_bytes
            ))));
        }
        if session.received_bytes != final_meta.size {
            if let Err(err) = state
                .metadata
                .record_upload_chunk_with_quota_check(
                    &session.id,
                    writer_lease.token(),
                    session.received_bytes,
                    final_meta.size,
                    None,
                )
                .await
            {
                if session.total_bytes == 0 {
                    let _ = storage.delete_prefix(&session.target_key).await;
                }
                writer_lease.release().await;
                return Err(ApiError(err));
            }
        }
        state
            .metrics
            .record_upload_bytes("multipart_presigned", final_meta.size);

        finalize_and_queue_upload(
            &state,
            &storage,
            &session,
            &mut writer_lease,
            FinalizeStorageAction::AlreadyAtTarget,
            final_meta.size,
        )
        .await?;
    } else {
        let presigned_key = match StorageKeys::upload_presigned(&session.id) {
            Ok(key) => key,
            Err(err) => {
                writer_lease.release().await;
                return Err(ApiError(err));
            }
        };

        let meta = match storage.stat(&presigned_key).await {
            Ok(meta) => meta,
            Err(CoreError::NotFound(_)) => {
                writer_lease.release().await;
                return Err(ApiError(CoreError::Conflict(format!(
                    "uploaded object '{presigned_key}' not found in storage"
                ))));
            }
            Err(err) => {
                writer_lease.release().await;
                return Err(ApiError(err));
            }
        };

        if meta.size > state.config.server.max_upload_bytes {
            let _ = storage.delete_prefix(&presigned_key).await;
            writer_lease.release().await;
            return Err(ApiError(CoreError::PayloadTooLarge(format!(
                "uploaded object size {} exceeds max_upload_bytes {}",
                meta.size, state.config.server.max_upload_bytes
            ))));
        }

        if meta.size != session.total_bytes {
            let _ = storage.delete_prefix(&presigned_key).await;
            writer_lease.release().await;
            return Err(ApiError(CoreError::Conflict(format!(
                "uploaded object size {} does not match declared total_bytes {}",
                meta.size, session.total_bytes
            ))));
        }

        finalize_and_queue_upload(
            &state,
            &storage,
            &session,
            &mut writer_lease,
            FinalizeStorageAction::PresignedStaging {
                presigned_key,
                size: meta.size,
            },
            meta.size,
        )
        .await?;
    }

    Ok((
        StatusCode::OK,
        Json(PutUploadResponse {
            video_id: session.video_id,
            status: "queued",
        }),
    )
        .into_response())
}

