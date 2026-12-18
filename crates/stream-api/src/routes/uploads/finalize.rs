//! Shared upload authorization, session lookup, finalization queuing, and delete cleanup helpers.

use std::sync::Arc;

use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use chrono::Utc;
use stream_core::{
    enforce_tenant_isolation, ComputeDispatchRequest, CoreError, StorageKeys, TenantScope,
    UploadHandle, UploadSession, VideoAsset, VideoStatus,
};

use crate::error::ApiError;
use crate::state::authorize_request;
use crate::AppState;

use super::tus::{with_tus_resumable, UploadWriterLease};
use super::DEFAULT_JOB_MAX_ATTEMPTS;

pub(super) async fn authorize_tus_aware(
    state: &AppState,
    headers: &HeaderMap,
    cached_scope: Option<&TenantScope>,
) -> Result<TenantScope, Box<Response>> {
    authorize_request(state, headers, cached_scope)
        .await
        .map_err(|err| {
            let resp = ApiError(err).into_response();
            Box::new(if headers.contains_key("tus-resumable") {
                with_tus_resumable(resp)
            } else {
                resp
            })
        })
}

pub(super) async fn load_active_upload_session(
    state: &AppState,
    scope: &TenantScope,
    upload_id: &str,
    allow_queued_retry: bool,
) -> Result<(UploadSession, VideoAsset), ApiError> {
    StorageKeys::upload_staging(upload_id)?;
    let session = state.metadata.get_upload_session(upload_id).await?;
    let video = state.metadata.get_video(&session.video_id).await?;
    if video.status == VideoStatus::Deleted {
        return Err(ApiError(CoreError::NotFound(format!(
            "upload session '{upload_id}'"
        ))));
    }
    enforce_tenant_isolation(
        state.auth.is_enforced(),
        scope,
        video.tenant_id.as_deref(),
        &format!("upload session '{upload_id}'"),
    )?;
    let can_retry_queued = allow_queued_retry
        && video.status == VideoStatus::Queued
        && !session.completed
        && session.received_bytes == session.total_bytes;
    if video.status != VideoStatus::Uploading && !can_retry_queued {
        return Err(ApiError(CoreError::Conflict(format!(
            "upload '{upload_id}' is not active (status: {})",
            video.status
        ))));
    }
    Ok((session, video))
}

pub(super) async fn ensure_video_not_deleted(
    state: &AppState,
    session: &UploadSession,
    storage: &Arc<dyn stream_core::StorageBackend>,
) -> Result<(), ApiError> {
    let video = state.metadata.get_video(&session.video_id).await?;
    if matches!(video.status, VideoStatus::Deleted | VideoStatus::Deleting) {
        cleanup_deleted_upload(storage, session).await;
        return Err(ApiError(CoreError::NotFound(format!(
            "upload session '{}'",
            session.id
        ))));
    }
    Ok(())
}

pub(super) enum FinalizeStorageAction<'a> {
    TusParts(&'a UploadHandle),
    PresignedStaging { presigned_key: String, size: u64 },
    AlreadyAtTarget,
}

async fn run_finalize_storage_action(
    state: &AppState,
    storage: &Arc<dyn stream_core::StorageBackend>,
    session: &UploadSession,
    writer_token: &str,
    action: FinalizeStorageAction<'_>,
) -> Result<(), ApiError> {
    match action {
        FinalizeStorageAction::TusParts(handle) => {
            let parts = state.metadata.list_upload_parts(&session.id).await?;
            storage
                .finalize_upload_from_parts(handle, &session.target_key, &parts)
                .await?;
        }
        FinalizeStorageAction::PresignedStaging {
            presigned_key,
            size,
        } => {
            storage
                .copy_object(&presigned_key, &session.target_key)
                .await?;
            if let Ok(upload_prefix) = StorageKeys::upload_prefix(&session.id) {
                if let Err(err) = storage.delete_prefix(&upload_prefix).await {
                    tracing::warn!(
                        upload_id = %session.id,
                        prefix = %upload_prefix,
                        error = %err,
                        "failed to clean up presigned staging prefix after copy"
                    );
                }
            }
            state
                .metadata
                .record_upload_chunk(
                    &session.id,
                    writer_token,
                    session.received_bytes,
                    size,
                    None,
                )
                .await?;
            state.metrics.record_upload_bytes("presigned", size);
        }
        FinalizeStorageAction::AlreadyAtTarget => {}
    }
    Ok(())
}

pub(super) async fn finalize_and_queue_upload(
    state: &AppState,
    storage: &Arc<dyn stream_core::StorageBackend>,
    session: &UploadSession,
    writer_lease: &mut UploadWriterLease,
    storage_action: FinalizeStorageAction<'_>,
    final_offset: u64,
) -> Result<(), ApiError> {
    let res = finalize_and_queue_upload_inner(
        state,
        storage,
        session,
        writer_lease,
        storage_action,
        final_offset,
    )
    .await;
    if res.is_err() {
        writer_lease.release().await;
    }
    res
}

pub(super) async fn finalize_and_queue_upload_inner(
    state: &AppState,
    storage: &Arc<dyn stream_core::StorageBackend>,
    session: &UploadSession,
    writer_lease: &mut UploadWriterLease,
    storage_action: FinalizeStorageAction<'_>,
    final_offset: u64,
) -> Result<(), ApiError> {
    let video = state.metadata.get_video(&session.video_id).await?;
    if matches!(video.status, VideoStatus::Deleted | VideoStatus::Deleting) {
        cleanup_deleted_upload(storage, session).await;
        return Err(ApiError(CoreError::NotFound(format!(
            "upload session '{}'",
            session.id
        ))));
    }

    let enqueued_job_id = match video.status {
        VideoStatus::Uploading | VideoStatus::Queued => {
            match storage.stat(&session.target_key).await {
                Ok(_) => {}
                Err(CoreError::NotFound(_)) => {
                    run_finalize_storage_action(
                        state,
                        storage,
                        session,
                        writer_lease.token(),
                        storage_action,
                    )
                    .await?;
                    ensure_video_not_deleted(state, session, storage).await?;
                }
                Err(err) => return Err(ApiError(err)),
            }

            match state
                .queue
                .enqueue_admitted_job(&session.video_id, DEFAULT_JOB_MAX_ATTEMPTS)
                .await
            {
                Ok(job_id) => job_id,
                Err(CoreError::NotFound(_)) => {
                    cleanup_deleted_upload(storage, session).await;
                    return Err(ApiError(CoreError::NotFound(format!(
                        "video '{}'",
                        session.video_id
                    ))));
                }
                Err(err) => return Err(ApiError(err)),
            }
        }
        VideoStatus::Processing | VideoStatus::Ready => None,
        _ => {
            return Err(ApiError(CoreError::Conflict(format!(
                "upload '{}' cannot be finalized in video status '{}'",
                session.id, video.status
            ))));
        }
    };

    state
        .metadata
        .commit_upload_chunk_and_release(
            &session.id,
            writer_lease.token(),
            final_offset,
            final_offset,
            Some(Utc::now()),
            None,
        )
        .await?;
    writer_lease.mark_released();

    if let Some(job_id) = enqueued_job_id {
        let dispatch_policy = state.runtime_policy.get().await.dispatch;
        state.dispatch_bridge.notify_job_enqueued(
            dispatch_policy,
            ComputeDispatchRequest {
                job_id,
                video_id: video.id,
                storage_location: video.storage_location,
                tenant_id: video.tenant_id,
                attempt: Some(1),
                dispatch_generation: None,
            },
        );
    }

    Ok(())
}


async fn cleanup_deleted_upload(
    storage: &Arc<dyn stream_core::StorageBackend>,
    session: &UploadSession,
) {
    if let Ok(root_prefix) = StorageKeys::video_root(&session.video_id) {
        let _ = storage.delete_prefix(&root_prefix).await;
    }
    if let Ok(upload_prefix) = StorageKeys::upload_prefix(&session.id) {
        let _ = storage.delete_prefix(&upload_prefix).await;
    }
}

