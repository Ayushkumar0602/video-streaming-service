//! Worker job claim, heartbeat, manifest preparation, presigning, and source/object transfer routes.

use std::collections::HashMap;

use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use chrono::{Duration as ChronoDuration, Utc};
use futures_util::StreamExt;
use stream_core::{
    is_aes128_encryption_mode, mint_job_token_with_generation, new_id,
    resolve_aes128_derivation_secret, resolve_effective_packaging_layout, verify_job_token,
    AdminJobRecord, AdminWorkerRecord, AppConfig, ComputeDispatchRequest, CoreError, CoreResult,
    DistributedChunkMeta, EncryptionKeyProvider, ExecutionLogEntry, HeartbeatOutcome,
    StaticAes128KeyProvider, StorageKeys, TranscodeJob, VideoAsset, VideoStatus, WebhookEvent,
    WebhookOutboxEntry, WebhookOutboxStatus, WorkerCallbackUrls, WorkerCapabilities,
    WorkerEncryptionSpec, WorkerHeartbeatRequest, WorkerHeartbeatResponse, WorkerHeartbeatStatus,
    WorkerJobManifest, WorkerPresignedDownloadTarget, WorkerPresignedUploadTarget,
    WorkerTranscodeOptions,
};
use stream_http_core::resolve_storage_with_sync;
use tracing::warn;

use crate::error::ApiError;
use crate::AppState;

use super::auth::{
    ct_eq_secret, resolve_job_token_secret, validate_job_id_segment, verify_active_lease_ownership,
    verify_scoped_job_token_header_or_query, verify_worker_control_bearer,
    verify_worker_job_or_control, WorkerCallerAuth,
};
use super::callbacks::release_claimed_manifest_on_error;
use super::{
    WorkerClaimRequest, WorkerObjectQuery, WorkerPresignDownloadsResponse,
    WorkerPresignUploadsRequest, WorkerPresignUploadsResponse, DEFAULT_OUTBOX_MAX_ATTEMPTS,
    DEFAULT_RETRY_AFTER_SECS, DEFAULT_WORKER_LEASE_SECS, MAX_PRESIGN_KEYS_PER_REQUEST,
    MAX_WORKER_LEASE_SECS, MIN_WORKER_LEASE_SECS,
};

pub(super) async fn mark_worker_job_finished_heartbeat(state: &AppState, worker_id: &str) {
    let now = Utc::now();
    if let Ok(workers) = state.metadata.list_active_workers(now, 3600, 200).await {
        if let Some(mut record) = workers.into_iter().find(|w| w.worker_id == worker_id) {
            record.active_jobs = record.active_jobs.saturating_sub(1);
            record.last_heartbeat_at = now;
            record.is_stale = false;
            let _ = state.metadata.upsert_worker_heartbeat(&record).await;
        }
    }
}

pub(super) async fn notify_dispatch_bridge_for_jobs(
    state: &AppState,
    video: &VideoAsset,
    jobs: &[TranscodeJob],
) {
    if jobs.is_empty() {
        return;
    }
    let dispatch_policy = state.runtime_policy.get().await.dispatch;
    for job in jobs {
        state.dispatch_bridge.notify_job_enqueued(
            dispatch_policy.clone(),
            ComputeDispatchRequest {
                job_id: job.id.clone(),
                video_id: job.video_id.clone(),
                storage_location: video.storage_location.clone(),
                tenant_id: video.tenant_id.clone(),
                attempt: Some(job.attempts.max(1)),
                dispatch_generation: Some(job.dispatch_generation.max(1)),
            },
        );
    }
}

pub(super) fn is_root_or_split_job_kind(job_kind: &str) -> bool {
    matches!(job_kind, "" | "full" | "split")
}

async fn fail_pre_dispatch_job(
    state: &AppState,
    job: &stream_core::TranscodeJob,
    video: &VideoAsset,
    worker_id: &str,
    err: &CoreError,
) {
    let err_msg = err.to_string();
    let _ = state
        .queue
        .fail(&job.id, worker_id, &err_msg, DEFAULT_RETRY_AFTER_SECS)
        .await;
    if job.attempts >= job.max_attempts {
        let outbox_entry = build_webhook_outbox_entry(
            &state.config,
            WebhookEvent::failed(&video.id, &err_msg, video.webhook_url.clone()),
        );
        let _ = state
            .metadata
            .transition_video_status_with_outbox(
                &video.id,
                VideoStatus::Failed,
                None,
                Some(&err_msg),
                outbox_entry.as_ref(),
            )
            .await;
    } else if video.status == VideoStatus::Processing && is_root_or_split_job_kind(&job.job_kind) {
        let _ = state
            .metadata
            .transition_video_status(&video.id, VideoStatus::Queued, Some(0), None)
            .await;
    }
}

pub(super) async fn resolve_job_context(
    state: &AppState,
    job_id: &str,
    auth: &WorkerCallerAuth,
) -> Result<(String, Option<AdminJobRecord>), ApiError> {
    match auth {
        WorkerCallerAuth::JobToken { claims, .. } => {
            let job = state.metadata.get_admin_job(job_id).await?;
            if let Some(ref j) = job {
                if j.video_id != claims.video_id {
                    return Err(ApiError(CoreError::Forbidden(
                        "job token video_id does not match job record".into(),
                    )));
                }
            }
            Ok((claims.video_id.clone(), job))
        }
        WorkerCallerAuth::ControlSecret => {
            let job = state
                .metadata
                .get_admin_job(job_id)
                .await?
                .ok_or_else(|| ApiError(CoreError::NotFound(format!("job '{job_id}'"))))?;
            Ok((job.video_id.clone(), Some(job)))
        }
    }
}

async fn resolve_control_plane_base_url(
    state: &AppState,
    headers: &HeaderMap,
    uri: &Uri,
    peer_addr: Option<std::net::SocketAddr>,
) -> String {
    if let Ok(env_url) = std::env::var("STREAM_CONTROL_PLANE_URL") {
        let trimmed = env_url.trim().trim_end_matches('/');
        if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            return trimmed.to_string();
        }
    }

    let trust_proxy =
        super::super::is_trusted_proxy_ip(peer_addr, &state.config.server.trusted_proxies);
    let forwarded_host = if trust_proxy {
        headers
            .get("x-forwarded-host")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(',').next())
            .map(str::trim)
            .filter(|s| {
                !s.is_empty()
                    && !s.contains('/')
                    && !s.contains('@')
                    && !s.chars().any(char::is_whitespace)
            })
    } else {
        None
    };
    let host_header = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| {
            !s.is_empty()
                && !s.contains('/')
                && !s.contains('@')
                && !s.chars().any(char::is_whitespace)
        });

    if let Some(host) = if trust_proxy {
        forwarded_host.or(host_header)
    } else {
        None
    } {
        let forwarded_proto = stream_http_core::extract_forwarded_proto(headers, trust_proxy);
        let scheme = match uri.scheme_str() {
            Some("https") => "https",
            Some("http") => "http",
            _ => forwarded_proto.unwrap_or("http"),
        };
        return format!("{scheme}://{host}");
    }

    let fallback_host = match state.config.server.host.trim() {
        "" | "0.0.0.0" | "::" | "[::]" => "127.0.0.1",
        other => other,
    };
    format!("http://{fallback_host}:{}", state.config.server.port)
}

async fn resolve_transcode_and_encryption(
    state: &AppState,
    job_id: &str,
    video: &VideoAsset,
) -> CoreResult<(WorkerTranscodeOptions, Option<WorkerEncryptionSpec>)> {
    let mut transcoder = state.config.transcoder.clone();
    let mut gop_size = 0;
    let effective_policy = match state.metadata.get_runtime_policy().await {
        Ok(Some(policy)) => Some(policy),
        Ok(None) => {
            let cached = state.runtime_policy.get().await;
            (cached.version > 0).then_some(cached)
        }
        Err(err) => {
            warn!(
                error = %err,
                job_id = %job_id,
                "failed loading runtime policy; falling back to cached/static transcoder config"
            );
            let cached = state.runtime_policy.get().await;
            (cached.version > 0).then_some(cached)
        }
    };
    if let Some(policy) = effective_policy {
        if !policy.media.profiles.is_empty() {
            transcoder.profiles = policy.media.profiles;
        }
        transcoder.remux_if_compatible = policy.media.remux_if_compatible;
        if !policy.media.encryption_mode.trim().is_empty() {
            transcoder.encryption_mode = policy.media.encryption_mode;
        }
        if !policy.media.encode_preset.trim().is_empty() {
            transcoder.encode_preset = policy.media.encode_preset;
        }
        transcoder.ffmpeg_threads = policy.media.ffmpeg_threads;
        transcoder.max_fps = policy.media.max_fps;
        if policy.media.segment_duration_secs > 0 {
            transcoder.segment_duration_secs = policy.media.segment_duration_secs;
        }
        transcoder.distributed_chunking = policy.media.distributed_chunking;
        if policy.media.distributed_split_min_secs > 0 {
            transcoder.distributed_split_min_secs = policy.media.distributed_split_min_secs;
        }
        gop_size = policy.media.gop_size;
    }

    let profiles = AppConfig::resolve_transcoder_profiles(&transcoder)?;
    let packaging_layout = resolve_effective_packaging_layout(
        video.manifest_mode,
        state.config.transcoder.packaging_layout,
    );
    let opts = WorkerTranscodeOptions {
        profiles,
        remux_if_compatible: transcoder.remux_if_compatible,
        encode_preset: transcoder.encode_preset.clone(),
        ffmpeg_threads: transcoder.ffmpeg_threads,
        max_fps: transcoder.max_fps,
        segment_duration_secs: transcoder.segment_duration_secs,
        gop_size,
        keyframe_interval_secs: transcoder.keyframe_interval_secs,
        packaging_layout,
        manifest_mode: video.manifest_mode,
        packager: state.config.transcoder.packager,
        chunk_split_min_duration_secs: transcoder.chunk_split_min_duration_secs,
        chunk_segment_secs: transcoder.chunk_segment_secs,
        chunk_max_parallel: transcoder.chunk_max_parallel,
        distributed_chunking: transcoder.distributed_chunking,
        distributed_split_min_secs: transcoder.distributed_split_min_secs.max(1),
        probe_timeout_secs: transcoder.probe_timeout_secs,
        transcode_timeout_secs: transcoder.transcode_timeout_secs,
    };

    let encryption = if is_aes128_encryption_mode(&transcoder.encryption_mode) {
        let secret = resolve_aes128_derivation_secret(&state.config, None).ok_or_else(|| {
            CoreError::Validation(
                "encryption_mode = 'aes-128' requires shared STREAM_MASTER_KEY or auth.jwt_hs256_secret on control plane".into(),
            )
        })?;
        let provider = StaticAes128KeyProvider::new(secret)?;
        provider
            .issue_key(&video.id, &transcoder.encryption_mode)
            .await?
            .map(|k| WorkerEncryptionSpec::from_media_key(&transcoder.encryption_mode, &k))
    } else {
        None
    };

    Ok((opts, encryption))
}

fn resolve_source_key(job: &stream_core::TranscodeJob, video: &VideoAsset) -> CoreResult<String> {
    let from_job = job.source_key.trim();
    if !from_job.is_empty() {
        return Ok(from_job.to_string());
    }
    if let Some(from_video) = video
        .source_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Ok(from_video.to_string());
    }
    let ext = resolve_extension(None, video.original_filename.as_deref());
    StorageKeys::raw_source(&video.id, &ext)
}

fn resolve_extension(source_key: Option<&str>, original_filename: Option<&str>) -> String {
    let candidate = source_key
        .and_then(|s| std::path::Path::new(s).extension().and_then(|e| e.to_str()))
        .or_else(|| {
            original_filename
                .and_then(|s| std::path::Path::new(s).extension().and_then(|e| e.to_str()))
        });

    match candidate {
        Some(ext)
            if !ext.is_empty()
                && ext.len() <= 16
                && ext.chars().all(|c| c.is_ascii_alphanumeric()) =>
        {
            ext.to_ascii_lowercase()
        }
        _ => "mp4".to_string(),
    }
}

pub(super) fn build_webhook_outbox_entry(
    cfg: &AppConfig,
    event: WebhookEvent,
) -> Option<WebhookOutboxEntry> {
    let target_url = event
        .override_url
        .as_deref()
        .or(cfg.webhooks.url.as_deref())
        .map(str::trim)
        .filter(|u| !u.is_empty())?
        .to_string();

    let payload_json = serde_json::to_string(&event).ok()?;
    let now = Utc::now();
    Some(WebhookOutboxEntry {
        id: new_id(),
        video_id: event.video_id,
        event_type: event.event_type,
        target_url,
        payload_json,
        status: WebhookOutboxStatus::Pending,
        attempts: 0,
        max_attempts: DEFAULT_OUTBOX_MAX_ATTEMPTS,
        next_attempt_at: now,
        lease_token: None,
        last_error: None,
        created_at: now,
        updated_at: now,
    })
}

pub(super) async fn record_worker_log(
    state: &AppState,
    job_id: &str,
    video_id: &str,
    worker_id: Option<&str>,
    level: &str,
    stage: &str,
    message: impl Into<String>,
) {
    let _ = state
        .metadata
        .append_execution_log(&ExecutionLogEntry {
            id: new_id(),
            occurred_at: Utc::now(),
            level: level.to_string(),
            component: "worker".to_string(),
            target: "stream_api::internal_workers".to_string(),
            video_id: Some(video_id.to_string()),
            job_id: Some(job_id.to_string()),
            upload_id: None,
            worker_id: worker_id.map(ToOwned::to_owned),
            stage: Some(stage.to_string()),
            message: message.into(),
            details_json: None,
        })
        .await;
}

pub(super) async fn cleanup_published_artifacts(
    state: &AppState,
    storage_location: &str,
    tenant_id: Option<&str>,
    video_id: &str,
    cmaf_only: bool,
) {
    let Ok(storage) =
        resolve_storage_with_sync(&state.storage_resolver, storage_location, tenant_id).await
    else {
        return;
    };
    if let Ok(cmaf_prefix) = StorageKeys::cmaf_prefix(video_id) {
        if let Err(err) = storage.delete_prefix(&cmaf_prefix).await {
            warn!(video_id = %video_id, error = %err, "failed cleaning up cmaf prefix");
        }
    }
    if cmaf_only {
        return;
    }
    for prefix in [
        StorageKeys::poster_thumbnail(video_id),
        StorageKeys::storyboard_sprite(video_id),
        StorageKeys::storyboard_vtt(video_id),
        StorageKeys::chunk_tmp_prefix(video_id),
    ]
    .into_iter()
    .flatten()
    {
        if let Err(err) = storage.delete_prefix(&prefix).await {
            warn!(video_id = %video_id, error = %err, "failed cleaning up artifact prefix");
        }
    }
}

enum PrepareHttpJobOutcome {
    Ready(Box<WorkerJobManifest>),
    Skipped,
}

async fn prepare_http_job_manifest(
    state: &AppState,
    job: &stream_core::TranscodeJob,
    cap: &WorkerCapabilities,
    worker_id: &str,
    lease_secs: i64,
    token_secret: &str,
    base_url: &str,
) -> Result<PrepareHttpJobOutcome, ApiError> {
    let video = match state.metadata.get_video(&job.video_id).await {
        Ok(v) => v,
        Err(err) => {
            let _ = state
                .queue
                .fail(
                    &job.id,
                    worker_id,
                    &err.to_string(),
                    DEFAULT_RETRY_AFTER_SECS,
                )
                .await;
            return Err(ApiError(err));
        }
    };

    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        let _ = state.queue.complete(&job.id, worker_id).await;
        record_worker_log(
            state,
            &job.id,
            &job.video_id,
            Some(worker_id),
            "WARN",
            "cancelled",
            "job cancelled or parent video deleted",
        )
        .await;
        return Ok(PrepareHttpJobOutcome::Skipped);
    }

    if video.status == VideoStatus::Ready {
        let _ = state.queue.complete(&job.id, worker_id).await;
        return Ok(PrepareHttpJobOutcome::Skipped);
    }
    if video.status == VideoStatus::Failed {
        let _ = state
            .queue
            .fail_with_options(
                &job.id,
                worker_id,
                video
                    .error_message
                    .as_deref()
                    .unwrap_or("parent video already failed"),
                0,
                false,
            )
            .await;
        return Ok(PrepareHttpJobOutcome::Skipped);
    }

    let storage = match resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await
    {
        Ok(s) => s,
        Err(err) => {
            fail_pre_dispatch_job(state, job, &video, worker_id, &err).await;
            return Err(ApiError(err));
        }
    };

    let source_key = match resolve_source_key(job, &video) {
        Ok(k) => k,
        Err(err) => {
            fail_pre_dispatch_job(state, job, &video, worker_id, &err).await;
            return Err(ApiError(err));
        }
    };
    let source_ext = resolve_extension(Some(&source_key), video.original_filename.as_deref());
    let source_size_bytes = storage.stat(&source_key).await.ok().map(|m| m.size);

    let (transcode, encryption) =
        match resolve_transcode_and_encryption(state, &job.id, &video).await {
            Ok(res) => res,
            Err(err) => {
                fail_pre_dispatch_job(state, job, &video, worker_id, &err).await;
                return Err(ApiError(err));
            }
        };
    let quota_policy = match state
        .metadata
        .resolve_effective_tenant_quota(video.tenant_id.as_deref())
        .await
    {
        Ok(q) => q,
        Err(err) => {
            fail_pre_dispatch_job(state, job, &video, worker_id, &err).await;
            return Err(ApiError(err));
        }
    };

    let attempt = i32::try_from(job.attempts.max(1)).unwrap_or(i32::MAX);
    let claimed_worker_id = job
        .claimed_by
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(worker_id);

    let token_ttl_secs = i64::try_from(state.config.transcoder.transcode_timeout_secs.max(3600))
        .unwrap_or(7200)
        .max(lease_secs * 2);
    let exp_unix = Utc::now().timestamp() + token_ttl_secs;
    let job_token = match mint_job_token_with_generation(
        token_secret,
        job.id.clone(),
        job.video_id.clone(),
        video.tenant_id.clone(),
        exp_unix,
        claimed_worker_id,
        attempt,
        Some(job.dispatch_generation.max(1)),
    ) {
        Ok(tok) => tok,
        Err(err) => {
            release_claimed_manifest_on_error(
                state,
                &job.id,
                &job.video_id,
                &job.job_kind,
                worker_id,
                &err,
            )
            .await;
            return Err(ApiError(err));
        }
    };

    let presign_ttl = state.config.effective_presigned_ttl_secs().max(600);
    let source_get_url = match storage.presign_get(&source_key, presign_ttl).await {
        Ok(Some(url)) => Some(url),
        Ok(None) => Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/source",
            job.id
        )),
        Err(err) => {
            release_claimed_manifest_on_error(
                state,
                &job.id,
                &job.video_id,
                &job.job_kind,
                worker_id,
                &err,
            )
            .await;
            return Err(ApiError(err));
        }
    };

    let progress_init = (video.status != VideoStatus::Processing).then_some(0);
    if let Err(err) = state
        .metadata
        .transition_video_status(&job.video_id, VideoStatus::Processing, progress_init, None)
        .await
    {
        if matches!(err, CoreError::InvalidState { .. }) {
            if let Ok(latest) = state.metadata.get_video(&job.video_id).await {
                if latest.status == VideoStatus::Failed {
                    let _ = state
                        .queue
                        .fail_with_options(
                            &job.id,
                            worker_id,
                            latest
                                .error_message
                                .as_deref()
                                .unwrap_or("parent video already failed"),
                            0,
                            false,
                        )
                        .await;
                    return Ok(PrepareHttpJobOutcome::Skipped);
                }
                if matches!(
                    latest.status,
                    VideoStatus::Ready | VideoStatus::Deleting | VideoStatus::Deleted
                ) {
                    let _ = state.queue.complete(&job.id, worker_id).await;
                    return Ok(PrepareHttpJobOutcome::Skipped);
                }
            }
        }
        fail_pre_dispatch_job(state, job, &video, worker_id, &err).await;
        return Err(ApiError(err));
    }

    let now = Utc::now();
    let _ = state
        .metadata
        .upsert_worker_heartbeat(&AdminWorkerRecord {
            worker_id: claimed_worker_id.to_string(),
            hostname: if cap.hostname.trim().is_empty() {
                "remote".to_string()
            } else {
                cap.hostname.trim().to_string()
            },
            server_mode: if cap.worker_mode.trim().is_empty() {
                "worker-http".to_string()
            } else {
                cap.worker_mode.trim().to_string()
            },
            executor_kind: if cap.executor_kind.trim().is_empty() {
                "remote_http".to_string()
            } else {
                cap.executor_kind.trim().to_string()
            },
            accel: if cap.accel.trim().is_empty() {
                "auto".to_string()
            } else {
                cap.accel.trim().to_string()
            },
            active_jobs: 1,
            max_concurrent_jobs: cap.max_concurrent_jobs.max(1),
            free_staging_bytes: cap.free_staging_bytes,
            total_staging_bytes: cap.total_staging_bytes,
            last_heartbeat_at: now,
            started_at: now,
            is_stale: false,
        })
        .await;

    record_worker_log(
        state,
        &job.id,
        &job.video_id,
        Some(claimed_worker_id),
        "INFO",
        "claim",
        format!(
            "remote worker '{}' claimed transcode job (attempt {}/{})",
            claimed_worker_id, job.attempts, job.max_attempts
        ),
    )
    .await;

    let delete_raw_after_ready = state
        .storage_resolver
        .delete_raw_after_ready(&video.storage_location)
        .unwrap_or(state.config.storage.delete_raw_after_ready);

    let callbacks = WorkerCallbackUrls {
        heartbeat_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/heartbeat",
            job.id
        )),
        presign_uploads_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/presign-uploads",
            job.id
        )),
        presign_downloads_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/presign-downloads",
            job.id
        )),
        progress_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/progress",
            job.id
        )),
        fanout_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/fanout",
            job.id
        )),
        chunk_complete_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/chunk-complete",
            job.id
        )),
        complete_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/complete",
            job.id
        )),
        fail_url: Some(format!(
            "{base_url}/v1/internal/workers/jobs/{}/fail",
            job.id
        )),
    };

    let parsed_chunk_meta: Option<DistributedChunkMeta> = job
        .chunk_meta_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok());

    Ok(PrepareHttpJobOutcome::Ready(Box::new(WorkerJobManifest {
        job_id: job.id.clone(),
        video_id: job.video_id.clone(),
        tenant_id: video.tenant_id,
        storage_location: video.storage_location,
        source_key,
        source_ext,
        source_get_url,
        source_size_bytes,
        attempt: job.attempts.max(1),
        max_attempts: job.max_attempts.max(1),
        lease_token: job_token,
        lease_expires_at: job.lease_expires_at,
        lease_secs: u64::try_from(lease_secs).unwrap_or(60),
        delete_raw_after_ready,
        transcode,
        encryption,
        job_kind: job.job_kind.clone(),
        parent_job_id: job.parent_job_id.clone(),
        chunk_index: job.chunk_index,
        chunk_meta: parsed_chunk_meta,
        callbacks: Some(callbacks),
        max_video_duration_secs: quota_policy
            .as_ref()
            .and_then(|q| q.max_video_duration_secs),
        max_source_pixels: quota_policy.as_ref().and_then(|q| q.max_source_pixels),
    })))
}

pub(super) async fn claim_worker_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: Uri,
    connect_info: Option<
        axum::extract::Extension<axum::extract::ConnectInfo<std::net::SocketAddr>>,
    >,
    body: Bytes,
) -> Result<Response, ApiError> {
    verify_worker_control_bearer(&state, &headers)?;
    let token_secret = resolve_job_token_secret(&state).ok_or_else(|| {
        ApiError(CoreError::Unauthorized(
            "worker job token signing secret is not configured".into(),
        ))
    })?;

    let req: WorkerClaimRequest = if body.is_empty() {
        WorkerClaimRequest::default()
    } else {
        serde_json::from_slice(&body).map_err(|err| {
            ApiError(CoreError::Validation(format!(
                "invalid claim request payload: {err}"
            )))
        })?
    };

    let worker_id = if req.capabilities.worker_id.trim().is_empty() {
        "worker-http-default".to_string()
    } else {
        req.capabilities.worker_id.trim().to_string()
    };
    let lease_secs = req
        .lease_secs
        .unwrap_or(DEFAULT_WORKER_LEASE_SECS)
        .clamp(MIN_WORKER_LEASE_SECS, MAX_WORKER_LEASE_SECS);
    let peer_addr =
        connect_info.map(|axum::extract::Extension(axum::extract::ConnectInfo(addr))| addr);
    let base_url = resolve_control_plane_base_url(&state, &headers, &uri, peer_addr).await;

    if let Some(target_job_id) = req
        .job_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        validate_job_id_segment(target_job_id)?;
        let Some(job) = state
            .queue
            .claim_job_by_id(target_job_id, &worker_id, lease_secs)
            .await?
        else {
            return Ok(StatusCode::NO_CONTENT.into_response());
        };
        return match prepare_http_job_manifest(
            &state,
            &job,
            &req.capabilities,
            &worker_id,
            lease_secs,
            &token_secret,
            &base_url,
        )
        .await?
        {
            PrepareHttpJobOutcome::Ready(manifest) => {
                Ok((StatusCode::OK, Json(*manifest)).into_response())
            }
            PrepareHttpJobOutcome::Skipped => Ok(StatusCode::NO_CONTENT.into_response()),
        };
    }

    for _ in 0..5 {
        let Some(job) = state.queue.claim_next(&worker_id, lease_secs).await? else {
            return Ok(StatusCode::NO_CONTENT.into_response());
        };
        if let PrepareHttpJobOutcome::Ready(manifest) = prepare_http_job_manifest(
            &state,
            &job,
            &req.capabilities,
            &worker_id,
            lease_secs,
            &token_secret,
            &base_url,
        )
        .await?
        {
            return Ok((StatusCode::OK, Json(*manifest)).into_response());
        }
    }

    Ok(StatusCode::NO_CONTENT.into_response())
}

pub(super) async fn heartbeat_worker_job(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    Json(req): Json<WorkerHeartbeatRequest>,
) -> Result<Json<WorkerHeartbeatResponse>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;

    if let Some(lt) = req
        .lease_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        match &auth {
            WorkerCallerAuth::JobToken { raw_token, .. } => {
                if !ct_eq_secret(raw_token, lt) {
                    let secret = resolve_job_token_secret(&state).ok_or_else(|| {
                        ApiError(CoreError::Unauthorized(
                            "worker job token verifier secret is not configured".into(),
                        ))
                    })?;
                    verify_job_token(&secret, lt, &job_id, Utc::now().timestamp())
                        .map_err(ApiError)?;
                }
            }
            WorkerCallerAuth::ControlSecret => {
                let secret = resolve_job_token_secret(&state).ok_or_else(|| {
                    ApiError(CoreError::Unauthorized(
                        "worker job token verifier secret is not configured".into(),
                    ))
                })?;
                verify_job_token(&secret, lt, &job_id, Utc::now().timestamp()).map_err(ApiError)?;
            }
        }
    }

    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = match verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        (!req.worker_id.trim().is_empty()).then_some(req.worker_id.trim()),
        req.attempt,
        false,
    ) {
        Ok(v) => v,
        Err(err) => {
            if let Some(ref j) = job_record {
                if j.status.eq_ignore_ascii_case("cancelled") {
                    let owner_matches = match &auth {
                        WorkerCallerAuth::JobToken { claims, .. } => {
                            let active_attempt = i32::try_from(j.attempt).unwrap_or(i32::MAX);
                            let claim_worker_ok = claims
                                .worker_id
                                .as_deref()
                                .map(str::trim)
                                .is_some_and(|w| !w.is_empty())
                                && j.claimed_by
                                    .as_deref()
                                    .is_none_or(|c| Some(c) == claims.worker_id.as_deref());
                            let req_worker_ok = req.worker_id.trim().is_empty()
                                || Some(req.worker_id.trim()) == claims.worker_id.as_deref();
                            claim_worker_ok
                                && req_worker_ok
                                && claims.attempt == Some(active_attempt)
                                && claims
                                    .dispatch_generation
                                    .is_none_or(|g| g == j.dispatch_generation.max(1))
                        }
                        WorkerCallerAuth::ControlSecret => {
                            req.worker_id.trim().is_empty()
                                || j.claimed_by
                                    .as_deref()
                                    .is_none_or(|c| c == req.worker_id.trim())
                        }
                    };
                    if owner_matches {
                        return Ok(Json(WorkerHeartbeatResponse {
                            status: WorkerHeartbeatStatus::Cancel,
                            lease_expires_at: None,
                        }));
                    }
                }
            }
            return Err(err);
        }
    };
    let worker_id = verified.worker_id;

    let lease_secs = i64::try_from(req.lease_secs)
        .unwrap_or(DEFAULT_WORKER_LEASE_SECS)
        .clamp(MIN_WORKER_LEASE_SECS, MAX_WORKER_LEASE_SECS);

    let now = Utc::now();
    let _ = state
        .metadata
        .upsert_worker_heartbeat(&AdminWorkerRecord {
            worker_id: worker_id.clone(),
            hostname: if req.hostname.trim().is_empty() {
                "remote".to_string()
            } else {
                req.hostname.trim().to_string()
            },
            server_mode: if req.worker_mode.trim().is_empty() {
                "worker-http".to_string()
            } else {
                req.worker_mode.trim().to_string()
            },
            executor_kind: if req.executor_kind.trim().is_empty() {
                "remote_http".to_string()
            } else {
                req.executor_kind.trim().to_string()
            },
            accel: if req.accel.trim().is_empty() {
                "auto".to_string()
            } else {
                req.accel.trim().to_string()
            },
            active_jobs: req.active_jobs,
            max_concurrent_jobs: req.max_concurrent_jobs.max(1),
            free_staging_bytes: req.free_staging_bytes,
            total_staging_bytes: req.total_staging_bytes,
            last_heartbeat_at: now,
            started_at: now,
            is_stale: false,
        })
        .await;

    let expected_attempt = u32::try_from(verified.attempt.max(1)).ok();
    match state
        .queue
        .heartbeat_checked_fenced(
            &job_id,
            &worker_id,
            lease_secs,
            expected_attempt,
            Some(verified.dispatch_generation),
        )
        .await
    {
        Ok(HeartbeatOutcome::Continue) => Ok(Json(WorkerHeartbeatResponse {
            status: WorkerHeartbeatStatus::Continue,
            lease_expires_at: Some(now + ChronoDuration::seconds(lease_secs)),
        })),
        Ok(HeartbeatOutcome::CancelRequested) => Ok(Json(WorkerHeartbeatResponse {
            status: WorkerHeartbeatStatus::Cancel,
            lease_expires_at: None,
        })),
        Err(CoreError::Conflict(msg)) => {
            let video_deleted = matches!(
                state.metadata.get_video(&video_id).await.map(|v| v.status),
                Ok(VideoStatus::Deleting | VideoStatus::Deleted)
            );
            let job_cancelled = job_record
                .as_ref()
                .is_some_and(|j| j.status.eq_ignore_ascii_case("cancelled"));
            if video_deleted || job_cancelled {
                Ok(Json(WorkerHeartbeatResponse {
                    status: WorkerHeartbeatStatus::Cancel,
                    lease_expires_at: None,
                }))
            } else {
                Err(ApiError(CoreError::Conflict(msg)))
            }
        }
        Err(err) => Err(ApiError(err)),
    }
}

pub(super) async fn presign_worker_uploads(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    uri: Uri,
    connect_info: Option<
        axum::extract::Extension<axum::extract::ConnectInfo<std::net::SocketAddr>>,
    >,
    Json(req): Json<WorkerPresignUploadsRequest>,
) -> Result<Json<WorkerPresignUploadsResponse>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let peer_addr =
        connect_info.map(|axum::extract::Extension(axum::extract::ConnectInfo(addr))| addr);
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    if req.keys.len() > MAX_PRESIGN_KEYS_PER_REQUEST {
        return Err(ApiError(CoreError::Validation(format!(
            "too many keys in presign-uploads request (max {MAX_PRESIGN_KEYS_PER_REQUEST})"
        ))));
    }

    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        req.worker_id.as_deref(),
        req.attempt,
        false,
    )?;
    let expected_prefix = StorageKeys::video_root(&video_id)?;

    let mut validated_keys = Vec::with_capacity(req.keys.len());
    for raw_key in &req.keys {
        if raw_key.contains("..") {
            return Err(ApiError(CoreError::Validation(format!(
                "upload key '{raw_key}' contains forbidden traversal sequence"
            ))));
        }
        let Some(rel) = raw_key.strip_prefix(&expected_prefix) else {
            return Err(ApiError(CoreError::Validation(format!(
                "upload key '{raw_key}' escapes video prefix '{expected_prefix}'"
            ))));
        };
        let normalized_rel = StorageKeys::validate_relative_path(rel)?;
        let canonical = format!("{expected_prefix}{normalized_rel}");
        if canonical != *raw_key {
            return Err(ApiError(CoreError::Validation(format!(
                "upload key '{raw_key}' is not canonical under '{expected_prefix}'"
            ))));
        }
        validated_keys.push((canonical, normalized_rel));
    }

    let video = state.metadata.get_video(&video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::Conflict(format!(
            "video '{video_id}' is deleting or deleted"
        ))));
    }
    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;

    let presign_ttl = state.config.effective_presigned_ttl_secs().max(600);
    let base_url = resolve_control_plane_base_url(&state, &headers, &uri, peer_addr).await;
    let mut fallback_token: Option<String> = None;
    let mut targets = Vec::with_capacity(validated_keys.len());

    for (full_key, normalized_rel) in validated_keys {
        if let Some(signed) = storage.presign_put(&full_key, presign_ttl).await? {
            targets.push(WorkerPresignedUploadTarget {
                key: full_key,
                put_url: signed.url,
                headers: signed.headers.into_iter().collect(),
            });
        } else {
            let token = match &fallback_token {
                Some(tok) => tok.clone(),
                None => {
                    let tok = match &auth {
                        WorkerCallerAuth::JobToken { raw_token, .. } => raw_token.clone(),
                        WorkerCallerAuth::ControlSecret => {
                            let secret = resolve_job_token_secret(&state).ok_or_else(|| {
                                ApiError(CoreError::Unauthorized(
                                    "worker job token signing secret is not configured".into(),
                                ))
                            })?;
                            mint_job_token_with_generation(
                                &secret,
                                job_id.clone(),
                                video_id.clone(),
                                video.tenant_id.clone(),
                                Utc::now().timestamp() + presign_ttl as i64,
                                verified.worker_id.clone(),
                                verified.attempt,
                                Some(verified.dispatch_generation),
                            )?
                        }
                    };
                    fallback_token = Some(tok.clone());
                    tok
                }
            };
            targets.push(WorkerPresignedUploadTarget {
                key: full_key,
                put_url: format!(
                    "{base_url}/v1/internal/workers/jobs/{job_id}/object/{normalized_rel}"
                ),
                headers: HashMap::from([("authorization".to_string(), format!("Bearer {token}"))]),
            });
        }
    }

    Ok(Json(WorkerPresignUploadsResponse { targets }))
}

pub(super) fn validate_chunk_intermediate_key(
    video_id: &str,
    raw_key: &str,
    field: &str,
) -> Result<(String, String), ApiError> {
    if raw_key.contains("..") {
        return Err(ApiError(CoreError::Validation(format!(
            "{field} '{raw_key}' contains forbidden traversal sequence"
        ))));
    }
    let tmp_prefix = StorageKeys::chunk_tmp_prefix(video_id).map_err(ApiError)?;
    let Some(tmp_rel) = raw_key.strip_prefix(&tmp_prefix) else {
        return Err(ApiError(CoreError::Forbidden(format!(
            "{field} '{raw_key}' escapes intermediate prefix '{tmp_prefix}'"
        ))));
    };
    let canonical = StorageKeys::chunk_intermediate(video_id, tmp_rel).map_err(ApiError)?;
    if canonical != *raw_key {
        return Err(ApiError(CoreError::Validation(format!(
            "{field} '{raw_key}' is not canonical under '{tmp_prefix}'"
        ))));
    }
    let video_root = StorageKeys::video_root(video_id).map_err(ApiError)?;
    let rel_under_video = canonical
        .strip_prefix(&video_root)
        .unwrap_or("")
        .to_string();
    Ok((canonical, rel_under_video))
}

pub(super) async fn presign_worker_downloads(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    headers: HeaderMap,
    uri: Uri,
    connect_info: Option<
        axum::extract::Extension<axum::extract::ConnectInfo<std::net::SocketAddr>>,
    >,
    Json(req): Json<WorkerPresignUploadsRequest>,
) -> Result<Json<WorkerPresignDownloadsResponse>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let peer_addr =
        connect_info.map(|axum::extract::Extension(axum::extract::ConnectInfo(addr))| addr);
    let auth = verify_worker_job_or_control(&state, &headers, &job_id)?;
    if req.keys.len() > MAX_PRESIGN_KEYS_PER_REQUEST {
        return Err(ApiError(CoreError::Validation(format!(
            "too many keys in presign-downloads request (max {MAX_PRESIGN_KEYS_PER_REQUEST})"
        ))));
    }

    let (video_id, job_record) = resolve_job_context(&state, &job_id, &auth).await?;
    let verified = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &auth,
        req.worker_id.as_deref(),
        req.attempt,
        false,
    )?;

    let mut validated_keys = Vec::with_capacity(req.keys.len());
    for raw_key in &req.keys {
        validated_keys.push(validate_chunk_intermediate_key(
            &video_id,
            raw_key,
            "download key",
        )?);
    }

    let video = state.metadata.get_video(&video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::Conflict(format!(
            "video '{video_id}' is deleting or deleted"
        ))));
    }
    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;

    let presign_ttl = state.config.effective_presigned_ttl_secs().max(600);
    let base_url = resolve_control_plane_base_url(&state, &headers, &uri, peer_addr).await;
    let mut fallback_token: Option<String> = None;
    let mut targets = Vec::with_capacity(validated_keys.len());

    for (full_key, rel_under_video) in validated_keys {
        if let Some(signed_url) = storage.presign_get(&full_key, presign_ttl).await? {
            targets.push(WorkerPresignedDownloadTarget {
                key: full_key,
                get_url: signed_url,
                headers: HashMap::new(),
            });
        } else {
            let token = match &fallback_token {
                Some(tok) => tok.clone(),
                None => {
                    let tok = match &auth {
                        WorkerCallerAuth::JobToken { raw_token, .. } => raw_token.clone(),
                        WorkerCallerAuth::ControlSecret => {
                            let secret = resolve_job_token_secret(&state).ok_or_else(|| {
                                ApiError(CoreError::Unauthorized(
                                    "worker job token signing secret is not configured".into(),
                                ))
                            })?;
                            mint_job_token_with_generation(
                                &secret,
                                job_id.clone(),
                                video_id.clone(),
                                video.tenant_id.clone(),
                                Utc::now().timestamp() + presign_ttl as i64,
                                verified.worker_id.clone(),
                                verified.attempt,
                                Some(verified.dispatch_generation),
                            )?
                        }
                    };
                    fallback_token = Some(tok.clone());
                    tok
                }
            };
            targets.push(WorkerPresignedDownloadTarget {
                key: full_key,
                get_url: format!(
                    "{base_url}/v1/internal/workers/jobs/{job_id}/object/{rel_under_video}"
                ),
                headers: HashMap::from([("authorization".to_string(), format!("Bearer {token}"))]),
            });
        }
    }

    Ok(Json(WorkerPresignDownloadsResponse { targets }))
}

pub(super) async fn download_worker_source(
    State(state): State<AppState>,
    AxumPath(job_id): AxumPath<String>,
    Query(query): Query<WorkerObjectQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    validate_job_id_segment(&job_id)?;
    let claims =
        verify_scoped_job_token_header_or_query(&state, &headers, query.token.as_deref(), &job_id)?;
    let job_record = state.metadata.get_admin_job(&job_id).await?;
    let token_auth = WorkerCallerAuth::JobToken {
        claims: claims.clone(),
        raw_token: String::new(),
    };
    let _ = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &token_auth,
        None,
        None,
        false,
    )?;

    let video = state.metadata.get_video(&claims.video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::NotFound(format!(
            "video '{}'",
            claims.video_id
        ))));
    }

    let source_key = if let Some(job) = state.queue.get_job(&job_id).await? {
        if job.video_id != claims.video_id {
            return Err(ApiError(CoreError::Forbidden(
                "job token video_id does not match job record".into(),
            )));
        }
        resolve_source_key(&job, &video)?
    } else if let Some(key) = video
        .source_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        key.to_string()
    } else {
        let ext = resolve_extension(None, video.original_filename.as_deref());
        StorageKeys::raw_source(&video.id, &ext)?
    };

    let expected_root = StorageKeys::video_root(&claims.video_id)?;
    if !source_key.starts_with(&expected_root) {
        return Err(ApiError(CoreError::Forbidden(format!(
            "source key '{source_key}' escapes video prefix '{expected_root}'"
        ))));
    }

    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;
    let meta = storage.stat(&source_key).await?;
    let byte_stream = storage
        .open_read_known_size(&source_key, meta.size, None)
        .await?;

    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(header::CONTENT_LENGTH, HeaderValue::from(meta.size));
    resp_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    let content_type = meta
        .content_type
        .as_deref()
        .and_then(|ct| HeaderValue::from_str(ct).ok())
        .unwrap_or_else(|| HeaderValue::from_static("application/octet-stream"));
    resp_headers.insert(header::CONTENT_TYPE, content_type);

    let body = Body::from_stream(
        byte_stream.map(|res| res.map_err(|err| std::io::Error::other(err.to_string()))),
    );
    Ok((StatusCode::OK, resp_headers, body).into_response())
}

pub(super) async fn download_worker_object(
    State(state): State<AppState>,
    AxumPath((job_id, key)): AxumPath<(String, String)>,
    Query(query): Query<WorkerObjectQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    validate_job_id_segment(&job_id)?;
    let claims =
        verify_scoped_job_token_header_or_query(&state, &headers, query.token.as_deref(), &job_id)?;
    let job_record = state.metadata.get_admin_job(&job_id).await?;
    let token_auth = WorkerCallerAuth::JobToken {
        claims: claims.clone(),
        raw_token: String::new(),
    };
    let _ = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &token_auth,
        None,
        None,
        false,
    )?;

    if key.contains("..") {
        return Err(ApiError(CoreError::Validation(format!(
            "object key '{key}' contains forbidden traversal sequence"
        ))));
    }
    let normalized_rel = StorageKeys::validate_relative_path(&key)?;
    let full_key = format!(
        "{}{normalized_rel}",
        StorageKeys::video_root(&claims.video_id)?
    );

    let video = state.metadata.get_video(&claims.video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::NotFound(format!(
            "video '{}'",
            claims.video_id
        ))));
    }
    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;
    let meta = storage.stat(&full_key).await?;
    let byte_stream = storage
        .open_read_known_size(&full_key, meta.size, None)
        .await?;

    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(header::CONTENT_LENGTH, HeaderValue::from(meta.size));
    resp_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    let content_type = meta
        .content_type
        .as_deref()
        .and_then(|ct| HeaderValue::from_str(ct).ok())
        .unwrap_or_else(|| HeaderValue::from_static("application/octet-stream"));
    resp_headers.insert(header::CONTENT_TYPE, content_type);

    let body = Body::from_stream(
        byte_stream.map(|res| res.map_err(|err| std::io::Error::other(err.to_string()))),
    );
    Ok((StatusCode::OK, resp_headers, body).into_response())
}

pub(super) async fn upload_worker_object(
    State(state): State<AppState>,
    AxumPath((job_id, key)): AxumPath<(String, String)>,
    Query(query): Query<WorkerObjectQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<serde_json::Value>, ApiError> {
    validate_job_id_segment(&job_id)?;
    let claims =
        verify_scoped_job_token_header_or_query(&state, &headers, query.token.as_deref(), &job_id)?;
    let job_record = state.metadata.get_admin_job(&job_id).await?;
    let token_auth = WorkerCallerAuth::JobToken {
        claims: claims.clone(),
        raw_token: String::new(),
    };
    let _ = verify_active_lease_ownership(
        &job_id,
        job_record.as_ref(),
        &token_auth,
        None,
        None,
        false,
    )?;

    if key.contains("..") {
        return Err(ApiError(CoreError::Validation(format!(
            "object key '{key}' contains forbidden traversal sequence"
        ))));
    }
    let normalized_rel = StorageKeys::validate_relative_path(&key)?;
    let full_key = format!(
        "{}{normalized_rel}",
        StorageKeys::video_root(&claims.video_id)?
    );

    let video = state.metadata.get_video(&claims.video_id).await?;
    if matches!(video.status, VideoStatus::Deleting | VideoStatus::Deleted) {
        return Err(ApiError(CoreError::Conflict(format!(
            "video '{}' is deleting or deleted",
            claims.video_id
        ))));
    }
    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;

    let max_bytes = state.config.server.max_upload_bytes;
    if let Some(content_len) =
        super::super::uploads::parse_optional_u64_header(&headers, header::CONTENT_LENGTH.as_str())?
    {
        if content_len > max_bytes {
            return Err(ApiError(CoreError::PayloadTooLarge(format!(
                "Content-Length {content_len} exceeds max_upload_bytes {max_bytes}"
            ))));
        }
    }

    let idle_secs = state.config.server.chunk_idle_timeout_secs.max(1);
    let idle_timeout = std::time::Duration::from_secs(idle_secs);
    let max_duration = std::time::Duration::from_secs(idle_secs.saturating_mul(60).max(3600));
    let (reader, exceeded, timed_out) =
        super::super::uploads::bounded_body_reader(body, max_bytes, idle_timeout, max_duration);
    let written = storage.put_stream(&full_key, reader).await.map_err(|err| {
        ApiError(super::super::uploads::map_stream_read_err(
            err,
            &exceeded,
            &timed_out,
            format!("worker object body exceeds max_upload_bytes ({max_bytes})"),
            format!("worker object upload timed out after {idle_secs}s of inactivity"),
        ))
    })?;
    Ok(Json(serde_json::json!({
        "ok": true,
        "key": full_key,
        "bytes_written": written,
    })))
}
