//! Worker progress, timing, distributed fanout/chunk-complete, completion, failure, release, and cleanup callbacks.

use axum::extract::{Path as AxumPath, State};
use axum::http::HeaderMap;
use axum::Json;
use chrono::Utc;
use stream_core::{
    AdminJobRecord, ClusterEvent, CoreError, CoreResult, DistributedChunkMeta,
    FinalizeVideoCompletion, StorageKeys, VideoStatus, WebhookEvent, WorkerChunkCompleteRequest,
    WorkerChunkFanoutRequest,
};
use stream_http_core::resolve_storage_with_sync;
use tracing::warn;

use crate::error::ApiError;
use crate::AppState;

use super::auth::{
    validate_job_id_segment, verify_active_lease_ownership,
    verify_active_lease_ownership_with_cancel, verify_worker_job_or_control, VerifiedLeaseOwner,
    WorkerCallerAuth,
};
use super::jobs::{
    build_webhook_outbox_entry, cleanup_published_artifacts, is_root_or_split_job_kind,
    mark_worker_job_finished_heartbeat, notify_dispatch_bridge_for_jobs, record_worker_log,
    resolve_job_context, validate_chunk_intermediate_key,
};
use super::{
    WorkerCallbackAck, WorkerChunkCompleteAck, WorkerCleanupPayload, WorkerCompletePayload,
    WorkerFailPayload, WorkerFanoutAck, WorkerJobStatusResponse, WorkerProgressPayload,
    WorkerReleasePayload, WorkerStageTimingPayload, DEFAULT_RETRY_AFTER_SECS,
};

pub(super) async fn report_worker_progress(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerProgressPayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let _ = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        false,
    )?;
    let pct = body.progress_pct.min(100);
    state
        .metadata
        .set_video_stage_progress(&video_id, pct, body.stage_detail.as_deref())
        .await?;
    if let (Some(stage), Some(elapsed_ms)) = (body.stage_detail.as_deref(), body.stage_timing_ms) {
        let trimmed = stage.trim();
        if !trimmed.is_empty() {
            let _ = state
                .metadata
                .record_video_stage_timing(&video_id, trimmed, elapsed_ms, Utc::now())
                .await;
        }
    }
    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id,
    }))
}

pub(super) async fn record_worker_stage_timing(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerStageTimingPayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let _ = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        false,
    )?;
    let stage = body.stage.trim();
    if stage.is_empty() {
        return Err(ApiError(CoreError::Validation(
            "stage must not be empty".into(),
        )));
    }
    state
        .metadata
        .record_video_stage_timing(&video_id, stage, body.elapsed_ms, Utc::now())
        .await?;
    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id,
    }))
}

pub(super) async fn get_worker_job_status(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
) -> Result<Json<WorkerJobStatusResponse>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let _ = verify_active_lease_ownership_with_cancel(
        &job_id,
        job_record.as_ref(),
        &auth,
        None,
        None,
        true,
        true,
    )?;
    let video = state.metadata.get_video(&video_id).await?;
    let job_cancelled = job_record
        .as_ref()
        .is_some_and(|j| j.status.eq_ignore_ascii_case("cancelled"));
    let status =
        if job_cancelled || matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
            "cancelled"
        } else if video.status == VideoStatus::Ready {
            "already_ready"
        } else {
            "active"
        };
    Ok(Json(WorkerJobStatusResponse { state: status }))
}

fn validate_video_artifact_key(video_id: &str, raw: &str, field: &str) -> CoreResult<()> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(CoreError::Validation(format!("{field} must not be empty")));
    }
    if trimmed.contains("..") {
        return Err(CoreError::Validation(format!(
            "{field} '{trimmed}' contains forbidden traversal sequence"
        )));
    }
    let expected_prefix = StorageKeys::video_root(video_id)?;
    let rel = trimmed.strip_prefix(&expected_prefix).ok_or_else(|| {
        CoreError::Validation(format!(
            "{field} '{trimmed}' escapes video prefix '{expected_prefix}'"
        ))
    })?;
    StorageKeys::validate_relative_path(rel)?;
    Ok(())
}

fn validate_optional_video_artifact_key(
    video_id: &str,
    key: Option<&str>,
    field: &str,
) -> CoreResult<()> {
    let Some(raw) = key.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    validate_video_artifact_key(video_id, raw, field)
}

pub(super) async fn release_claimed_manifest_on_error(
    state: &AppState,
    job_id: &str,
    video_id: &str,
    job_kind: &str,
    worker_id: &str,
    err: &CoreError,
) {
    if is_root_or_split_job_kind(job_kind) {
        let _ = state
            .metadata
            .transition_video_status(video_id, VideoStatus::Queued, Some(0), None)
            .await;
    }
    if state.queue.release_lease(job_id, worker_id).await.is_err() {
        let _ = state
            .queue
            .fail(
                job_id,
                worker_id,
                &err.to_string(),
                DEFAULT_RETRY_AFTER_SECS,
            )
            .await;
    }
}

pub(super) async fn complete_worker_split_fanout(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerChunkFanoutRequest>,
) -> Result<Json<WorkerFanoutAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        false,
    )?;

    stream_core::validate_unique_chunk_fanout_indices(&body.chunks).map_err(ApiError)?;

    let video = state.metadata.get_video(&video_id).await?;
    if matches!(
        video.status,
        VideoStatus::Deleting | VideoStatus::Deleted | VideoStatus::Ready | VideoStatus::Failed
    ) {
        return Err(ApiError(CoreError::Conflict(format!(
            "video '{video_id}' is in terminal status '{}'",
            video.status
        ))));
    }

    for chunk in &body.chunks {
        let (canonical_src, _) = validate_chunk_intermediate_key(
            &video_id,
            &chunk.chunk_source_key,
            "chunk_source_key",
        )?;
        let parsed_child: DistributedChunkMeta = serde_json::from_str(&chunk.chunk_meta_json)
            .map_err(|err| {
                ApiError(CoreError::Validation(format!(
                    "invalid child chunk_meta_json for chunk {}: {err}",
                    chunk.chunk_index
                )))
            })?;
        if let Some(child_idx) = parsed_child.chunk_index {
            if child_idx != chunk.chunk_index {
                return Err(ApiError(CoreError::Validation(format!(
                    "chunk {} chunk_meta.chunk_index ({child_idx}) mismatch",
                    chunk.chunk_index
                ))));
            }
        }
        if let Some(ref inner_src) = parsed_child.chunk_source_key {
            let (canonical_inner, _) = validate_chunk_intermediate_key(
                &video_id,
                inner_src,
                "chunk_meta.chunk_source_key",
            )?;
            if canonical_inner != canonical_src {
                return Err(ApiError(CoreError::Validation(format!(
                    "chunk {} chunk_meta.chunk_source_key mismatch",
                    chunk.chunk_index
                ))));
            }
        }
    }

    if let Some(ref audio_key) = body.parent_meta.audio_key {
        let _ = validate_chunk_intermediate_key(&video_id, audio_key, "audio_key")?;
    }
    validate_optional_video_artifact_key(
        &video_id,
        body.parent_meta.poster_key.as_deref(),
        "poster_key",
    )?;
    validate_optional_video_artifact_key(
        &video_id,
        body.parent_meta.storyboard_sprite_key.as_deref(),
        "storyboard_sprite_key",
    )?;
    validate_optional_video_artifact_key(
        &video_id,
        body.parent_meta.storyboard_vtt_key.as_deref(),
        "storyboard_vtt_key",
    )?;

    let parent_meta_json = serde_json::to_string(&body.parent_meta).map_err(|err| {
        ApiError(CoreError::External(format!(
            "failed serializing parent chunk meta: {err}"
        )))
    })?;
    let expected_attempt = u32::try_from(verified.attempt.max(1)).unwrap_or(1);
    let created = state
        .queue
        .enqueue_chunk_fanout_fenced(
            &job_id,
            &verified.worker_id,
            expected_attempt,
            Some(verified.dispatch_generation),
            Some(&parent_meta_json),
            &body.chunks,
        )
        .await?;

    let now = Utc::now();
    for (stage, elapsed_ms) in &body.parent_meta.stage_timings_ms {
        let trimmed = stage.trim();
        if !trimmed.is_empty() {
            let _ = state
                .metadata
                .record_video_stage_timing(&video_id, trimmed, *elapsed_ms, now)
                .await;
        }
    }
    let _ = state
        .metadata
        .set_video_stage_progress(&video_id, 20, Some("transcoding_chunks"))
        .await;

    mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;
    notify_dispatch_bridge_for_jobs(&state, &video, &created).await;
    record_worker_log(
        &state,
        &job_id,
        &video_id,
        Some(verified.worker_id.as_str()),
        "INFO",
        "split_fanout",
        format!(
            "fanned out {} distributed GOP chunk sub-jobs",
            created.len()
        ),
    )
    .await;

    Ok(Json(WorkerFanoutAck {
        ok: true,
        job_id,
        video_id,
        chunk_job_ids: created.into_iter().map(|j| j.id).collect(),
    }))
}

pub(super) async fn complete_worker_chunk(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerChunkCompleteRequest>,
) -> Result<Json<WorkerChunkCompleteAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        false,
    )?;

    let job = job_record
        .as_ref()
        .ok_or_else(|| ApiError(CoreError::NotFound(format!("job '{job_id}'"))))?;
    if job.job_kind != "chunk" {
        return Err(ApiError(CoreError::Validation(format!(
            "job '{job_id}' has kind '{}', expected 'chunk'",
            job.job_kind
        ))));
    }
    if job.chunk_index != Some(body.chunk_index) {
        return Err(ApiError(CoreError::Validation(format!(
            "chunk_index mismatch for job '{job_id}': payload={}, expected={:?}",
            body.chunk_index, job.chunk_index
        ))));
    }
    if body.tracks.is_empty() {
        return Err(ApiError(CoreError::Validation(
            "chunk completion requires at least one encoded track".into(),
        )));
    }

    let video = state.metadata.get_video(&video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::Conflict(format!(
            "video '{video_id}' is deleting or deleted"
        ))));
    }

    for (idx, track) in body.tracks.iter().enumerate() {
        stream_core::StorageKeys::validate_profile_segment(&track.profile_name)
            .map_err(ApiError)?;
        let _ = validate_chunk_intermediate_key(
            &video_id,
            &track.object_key,
            &format!("tracks[{idx}].object_key"),
        )?;
    }

    let chunk_meta = DistributedChunkMeta {
        chunk_index: Some(body.chunk_index),
        chunk_output_keys: body.tracks.clone(),
        stage_timings_ms: body.stage_timings_ms.clone(),
        ..Default::default()
    };
    let chunk_meta_json = serde_json::to_string(&chunk_meta).map_err(|err| {
        ApiError(CoreError::External(format!(
            "failed serializing chunk completion meta: {err}"
        )))
    })?;
    let expected_attempt = u32::try_from(verified.attempt.max(1)).unwrap_or(1);
    let stitch_opt = state
        .queue
        .try_complete_chunk_and_enqueue_stitch_fenced(
            &job_id,
            &verified.worker_id,
            expected_attempt,
            Some(verified.dispatch_generation),
            &chunk_meta_json,
        )
        .await?;

    let now = Utc::now();
    for (stage, elapsed_ms) in &body.stage_timings_ms {
        let trimmed = stage.trim();
        if !trimmed.is_empty() {
            let _ = state
                .metadata
                .record_video_stage_timing(
                    &video_id,
                    &format!("chunk_{}_{}", body.chunk_index, trimmed),
                    *elapsed_ms,
                    now,
                )
                .await;
        }
    }

    mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;
    if let Some(ref stitch_job) = stitch_opt {
        notify_dispatch_bridge_for_jobs(&state, &video, std::slice::from_ref(stitch_job)).await;
    }
    record_worker_log(
        &state,
        &job_id,
        &video_id,
        Some(verified.worker_id.as_str()),
        "INFO",
        "chunk_completed",
        format!(
            "completed distributed chunk {} (enqueued_stitch={})",
            body.chunk_index,
            stitch_opt.is_some()
        ),
    )
    .await;

    Ok(Json(WorkerChunkCompleteAck {
        ok: true,
        job_id,
        video_id,
        stitch_job_id: stitch_opt.map(|j| j.id),
    }))
}

async fn complete_job_if_leased(
    state: &AppState,
    job_id: &str,
    video_already_ready: bool,
    job_record: Option<&AdminJobRecord>,
    verified_owner: &VerifiedLeaseOwner,
) -> Result<bool, ApiError> {
    if job_record.is_some_and(|j| {
        j.status.eq_ignore_ascii_case("completed")
            && j.claimed_by.as_deref().map(str::trim) == Some(verified_owner.worker_id.as_str())
            && i32::try_from(j.attempt).unwrap_or(i32::MAX) == verified_owner.attempt
            && j.dispatch_generation.max(1) == verified_owner.dispatch_generation
    }) {
        return Ok(false);
    }
    let expected_attempt = u32::try_from(verified_owner.attempt.max(1)).ok();
    match state
        .queue
        .complete_fenced(
            job_id,
            &verified_owner.worker_id,
            expected_attempt,
            Some(verified_owner.dispatch_generation),
        )
        .await
    {
        Ok(()) => Ok(true),
        Err(CoreError::Conflict(msg)) => {
            let latest_matching_completed = state
                .metadata
                .get_admin_job(job_id)
                .await?
                .is_some_and(|j| {
                    j.status.eq_ignore_ascii_case("completed")
                        && j.claimed_by.as_deref().map(str::trim)
                            == Some(verified_owner.worker_id.as_str())
                        && i32::try_from(j.attempt).unwrap_or(i32::MAX) == verified_owner.attempt
                        && j.dispatch_generation.max(1) == verified_owner.dispatch_generation
                });
            if video_already_ready && latest_matching_completed {
                Ok(false)
            } else {
                Err(ApiError(CoreError::Conflict(msg)))
            }
        }
        Err(err) => Err(ApiError(err)),
    }
}

pub(super) async fn report_worker_complete(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerCompletePayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;

    if !body.ok {
        let msg = body
            .error_message
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("remote worker execution failed");
        fail_worker_job_inner(
            &state,
            &job_id,
            &video_id,
            job_record.as_ref(),
            &auth,
            msg,
            false,
            body.worker_id.as_deref(),
            body.attempt,
            DEFAULT_RETRY_AFTER_SECS,
        )
        .await?;
        return Ok(Json(WorkerCallbackAck {
            ok: true,
            job_id,
            video_id,
        }));
    }

    let video = state.metadata.get_video(&video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::Conflict(format!(
            "video '{video_id}' is deleting or deleted"
        ))));
    }

    let job_already_completed_by_owner = job_record
        .as_ref()
        .is_some_and(|j| j.status.eq_ignore_ascii_case("completed"));
    let verified = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        video.status == VideoStatus::Ready || job_already_completed_by_owner,
    )?;

    validate_optional_video_artifact_key(
        &video_id,
        body.storyboard_vtt_key.as_deref(),
        "storyboard_key",
    )?;
    validate_optional_video_artifact_key(&video_id, body.poster_key.as_deref(), "poster_key")?;
    for (idx, rendition) in body.renditions.iter().enumerate() {
        validate_video_artifact_key(
            &video_id,
            &rendition.playlist_key,
            &format!("renditions[{idx}].playlist_key"),
        )?;
    }

    if video.status == VideoStatus::Ready {
        let transitioned =
            complete_job_if_leased(&state, &job_id, true, job_record.as_ref(), &verified).await?;
        if transitioned {
            mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;
        }
        return Ok(Json(WorkerCallbackAck {
            ok: true,
            job_id,
            video_id,
        }));
    }

    let enc_mode = body
        .encryption_mode
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("none");
    let outbox_entry = build_webhook_outbox_entry(
        &state.config,
        WebhookEvent::ready(&video_id, video.webhook_url.clone()),
    );
    let finalize_input = FinalizeVideoCompletion {
        job_id: &job_id,
        worker_id: &verified.worker_id,
        attempt: verified.attempt,
        expected_dispatch_generation: Some(verified.dispatch_generation),
        video_id: &video_id,
        duration_secs: body.duration_secs.unwrap_or(0.0),
        source_width: body.source_width.unwrap_or(0),
        source_height: body.source_height.unwrap_or(0),
        has_dash: body.has_dash.unwrap_or(false),
        encryption_mode: enc_mode,
        storyboard_vtt_key: body.storyboard_vtt_key.as_deref(),
        renditions: &body.renditions,
        stage_timings_ms: &body.stage_timings_ms,
        outbox_entry: outbox_entry.as_ref(),
    };
    if let Err(err) = state
        .metadata
        .finalize_leased_video_artifacts(&finalize_input)
        .await
    {
        if let Ok(latest) = state.metadata.get_video(&video_id).await {
            if latest.status == VideoStatus::Ready {
                let transitioned =
                    complete_job_if_leased(&state, &job_id, true, job_record.as_ref(), &verified)
                        .await?;
                if transitioned {
                    mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;
                }
                return Ok(Json(WorkerCallbackAck {
                    ok: true,
                    job_id,
                    video_id,
                }));
            }
        }
        return Err(ApiError(err));
    }

    let transitioned =
        complete_job_if_leased(&state, &job_id, true, job_record.as_ref(), &verified).await?;

    if transitioned {
        mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;
    }

    let delete_raw_after_ready = state
        .storage_resolver
        .delete_raw_after_ready(&video.storage_location)
        .unwrap_or(state.config.storage.delete_raw_after_ready);
    let is_stitch_job = job_record.as_ref().is_some_and(|j| j.job_kind == "stitch");
    if delete_raw_after_ready || is_stitch_job {
        if let Ok(job_storage) = resolve_storage_with_sync(
            &state.storage_resolver,
            &video.storage_location,
            video.tenant_id.as_deref(),
        )
        .await
        {
            if delete_raw_after_ready {
                if let Ok(raw_prefix) = StorageKeys::raw_prefix(&video_id) {
                    if let Err(err) = job_storage.delete_prefix(&raw_prefix).await {
                        warn!(
                            job_id = %job_id,
                            video_id = %video_id,
                            error = %err,
                            "failed deleting raw prefix after video became ready"
                        );
                    }
                }
            }
            if is_stitch_job {
                if let Ok(tmp_prefix) = StorageKeys::chunk_tmp_prefix(&video_id) {
                    if let Err(err) = job_storage.delete_prefix(&tmp_prefix).await {
                        warn!(
                            job_id = %job_id,
                            video_id = %video_id,
                            error = %err,
                            "failed deleting tmp_chunks prefix after stitch completion"
                        );
                    }
                }
            }
        }
    }

    state.ready_cache.invalidate(&video_id);
    state.manifest_cache.invalidate_video(&video_id);
    let _ = state
        .control_bus
        .publish(ClusterEvent::VideoInvalidated {
            video_id: video_id.clone(),
        })
        .await;

    record_worker_log(
        &state,
        &job_id,
        &video_id,
        Some(verified.worker_id.as_str()),
        "INFO",
        "completed",
        "transcode pipeline completed cleanly",
    )
    .await;

    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn fail_worker_job_inner(
    state: &AppState,
    job_id: &str,
    video_id: &str,
    job_record: Option<&AdminJobRecord>,
    auth: &WorkerCallerAuth,
    error_message: &str,
    retryable: bool,
    explicit_worker_id: Option<&str>,
    explicit_attempt: Option<i32>,
    retry_after_secs: i64,
) -> Result<(), ApiError> {
    let verified = verify_active_lease_ownership(
        job_id,
        job_record,
        auth,
        explicit_worker_id,
        explicit_attempt,
        false,
    )?;

    let video = state.metadata.get_video(video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        cleanup_published_artifacts(
            state,
            &video.storage_location,
            video.tenant_id.as_deref(),
            video_id,
            false,
        )
        .await;
        if complete_job_if_leased(state, job_id, false, job_record, &verified)
            .await
            .is_ok_and(|t| t)
        {
            mark_worker_job_finished_heartbeat(state, &verified.worker_id).await;
        }
        return Err(ApiError(CoreError::Conflict(
            "job cancelled or parent video deleted".into(),
        )));
    }

    let expected_attempt = u32::try_from(verified.attempt.max(1)).ok();
    if let Err(err) = state
        .queue
        .fail_with_options_fenced(
            job_id,
            &verified.worker_id,
            error_message,
            retry_after_secs.max(0),
            retryable,
            expected_attempt,
            Some(verified.dispatch_generation),
        )
        .await
    {
        return Err(ApiError(err));
    }

    let attempts = job_record.map(|j| j.attempt).unwrap_or(1);
    let max_attempts = job_record.map(|j| j.max_attempts).unwrap_or(1);
    let permanent = !retryable || attempts >= max_attempts;

    mark_worker_job_finished_heartbeat(state, &verified.worker_id).await;

    record_worker_log(
        state,
        job_id,
        video_id,
        Some(verified.worker_id.as_str()),
        "ERROR",
        if permanent {
            "dead_letter"
        } else {
            "retry_scheduled"
        },
        format!("pipeline attempt {attempts}/{max_attempts} failed: {error_message}"),
    )
    .await;

    if permanent {
        cleanup_published_artifacts(
            state,
            &video.storage_location,
            video.tenant_id.as_deref(),
            video_id,
            false,
        )
        .await;
        let outbox_entry = build_webhook_outbox_entry(
            &state.config,
            WebhookEvent::failed(video_id, error_message, video.webhook_url.clone()),
        );
        state
            .metadata
            .transition_video_status_with_outbox(
                video_id,
                VideoStatus::Failed,
                None,
                Some(error_message),
                outbox_entry.as_ref(),
            )
            .await?;
        state.ready_cache.invalidate(video_id);
        state.manifest_cache.invalidate_video(video_id);
        let _ = state
            .control_bus
            .publish(ClusterEvent::VideoInvalidated {
                video_id: video_id.to_string(),
            })
            .await;
    } else if video.status == VideoStatus::Processing
        && job_record
            .as_ref()
            .is_none_or(|j| is_root_or_split_job_kind(&j.job_kind))
    {
        let _ = state
            .metadata
            .transition_video_status(video_id, VideoStatus::Queued, Some(0), None)
            .await;
    }

    Ok(())
}

pub(super) async fn fail_worker_job(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerFailPayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let err_msg = if body.error.trim().is_empty() {
        "remote worker execution failed"
    } else {
        body.error.trim()
    };
    let retry_after = body.retry_after_secs.unwrap_or(DEFAULT_RETRY_AFTER_SECS);
    fail_worker_job_inner(
        &state,
        &job_id,
        &video_id,
        job_record.as_ref(),
        &auth,
        err_msg,
        body.retryable,
        body.worker_id.as_deref(),
        body.attempt,
        retry_after,
    )
    .await?;
    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id,
    }))
}

pub(super) async fn release_worker_job(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerReleasePayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        false,
    )?;

    let video = state.metadata.get_video(&video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        cleanup_published_artifacts(
            &state,
            &video.storage_location,
            video.tenant_id.as_deref(),
            &video_id,
            false,
        )
        .await;
        if complete_job_if_leased(&state, &job_id, false, job_record.as_ref(), &verified)
            .await
            .is_ok_and(|t| t)
        {
            mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;
        }
        return Ok(Json(WorkerCallbackAck {
            ok: true,
            job_id,
            video_id,
        }));
    }

    let expected_attempt = u32::try_from(verified.attempt.max(1)).ok();
    let defer_delay = body
        .defer_after_secs
        .filter(|&s| s > 0)
        .map(std::time::Duration::from_secs)
        .unwrap_or(std::time::Duration::ZERO);
    let release_res = state
        .queue
        .release_lease_after_fenced(
            &job_id,
            &verified.worker_id,
            defer_delay,
            expected_attempt,
            Some(verified.dispatch_generation),
        )
        .await;
    if let Err(err) = release_res {
        return Err(ApiError(err));
    }

    if video.status == VideoStatus::Processing
        && job_record
            .as_ref()
            .is_none_or(|j| is_root_or_split_job_kind(&j.job_kind))
    {
        let _ = state
            .metadata
            .transition_video_status(&video_id, VideoStatus::Queued, Some(0), None)
            .await;
    }

    mark_worker_job_finished_heartbeat(&state, &verified.worker_id).await;

    let msg = body
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("released job lease back to pending queue (shutdown or staging deferral)");
    record_worker_log(
        &state,
        &job_id,
        &video_id,
        Some(verified.worker_id.as_str()),
        "WARN",
        "lease_released",
        msg,
    )
    .await;

    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id,
    }))
}

pub(super) async fn cleanup_worker_job(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<WorkerCleanupPayload>,
) -> Result<Json<WorkerCallbackAck>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = verify_active_lease_ownership_with_cancel(
        &job_id,
        job_record.as_ref(),
        &auth,
        body.worker_id.as_deref(),
        body.attempt,
        !body.cancel,
        body.cancel,
    )?;

    let video = state.metadata.get_video(&video_id).await?;
    if video.status != VideoStatus::Ready {
        let terminal_or_cancel = body.cancel
            || matches!(
                video.status,
                VideoStatus::Deleting | VideoStatus::Deleted | VideoStatus::Failed
            );
        if terminal_or_cancel {
            cleanup_published_artifacts(
                &state,
                &video.storage_location,
                video.tenant_id.as_deref(),
                &video_id,
                body.cmaf_only,
            )
            .await;
        } else if let Some(ref jr) = job_record {
            match jr.job_kind.as_str() {
                "chunk" => {
                    if !body.cmaf_only {
                        if let (Some(chunk_idx), Ok(storage)) = (
                            jr.chunk_index,
                            resolve_storage_with_sync(
                                &state.storage_resolver,
                                &video.storage_location,
                                video.tenant_id.as_deref(),
                            )
                            .await,
                        ) {
                            if let Ok(chunk_out_prefix) = StorageKeys::chunk_intermediate(
                                &video_id,
                                &format!("out_{chunk_idx:04}"),
                            ) {
                                let _ =
                                    storage.delete_prefix(&format!("{chunk_out_prefix}/")).await;
                            }
                        }
                    }
                }
                "stitch" => {
                    cleanup_published_artifacts(
                        &state,
                        &video.storage_location,
                        video.tenant_id.as_deref(),
                        &video_id,
                        true,
                    )
                    .await;
                }
                _ => {
                    cleanup_published_artifacts(
                        &state,
                        &video.storage_location,
                        video.tenant_id.as_deref(),
                        &video_id,
                        body.cmaf_only,
                    )
                    .await;
                }
            }
        } else {
            cleanup_published_artifacts(
                &state,
                &video.storage_location,
                video.tenant_id.as_deref(),
                &video_id,
                body.cmaf_only,
            )
            .await;
        }
    }

    if body.cancel {
        let _ = state.queue.complete(&job_id, &verified.worker_id).await;
        let msg = body
            .reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("job cancelled or parent video deleted");
        record_worker_log(
            &state,
            &job_id,
            &video_id,
            Some(verified.worker_id.as_str()),
            "WARN",
            "cancelled",
            msg,
        )
        .await;
    }

    Ok(Json(WorkerCallbackAck {
        ok: true,
        job_id,
        video_id,
    }))
}
