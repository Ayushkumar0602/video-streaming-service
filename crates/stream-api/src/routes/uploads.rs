//! Resumable `tus` v1.0.0 upload and direct `PUT` streaming upload handlers.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Path as AxumPath, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use bytes::Bytes;
use chrono::Utc;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use stream_core::{
    new_id, BoxAsyncRead, CoreError, MetadataStore, PresignedUploadTarget, StorageKeys,
    TenantScope, UploadHandle, UploadPartRecord, UploadSession, VideoAsset, VideoStatus,
};
use tokio_util::io::StreamReader;

use crate::error::{json_error_response, ApiError};
use crate::state::auth_context_from_headers;
use crate::AppState;

const TUS_VERSION: &str = "1.0.0";
const TUS_EXTENSIONS: &str = "creation";
const TUS_PATCH_CONTENT_TYPE: &str = "application/offset+octet-stream";
const DEFAULT_JOB_MAX_ATTEMPTS: u32 = 3;

#[derive(Debug, Default, Deserialize)]
struct CreateVideoRequest {
    title: Option<String>,
    filename: Option<String>,
    webhook_url: Option<String>,
    upload_strategy: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UploadStrategyKind {
    Tus,
    Presigned,
}

#[derive(Debug, Serialize)]
struct CreateVideoResponse {
    video_id: String,
    upload_id: String,
    upload_url: String,
    upload_method: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    presigned_put: Option<PresignedUploadTarget>,
    #[serde(skip_serializing_if = "Option::is_none")]
    complete_url: Option<String>,
}

#[derive(Debug, Serialize)]
struct PutUploadResponse {
    video_id: String,
    status: &'static str,
}

/// `OPTIONS /v1/videos` and `OPTIONS /v1/uploads/{upload_id}` tus v1.0.0 discovery handler.
pub async fn tus_options(State(state): State<AppState>) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
    headers.insert("tus-version", HeaderValue::from_static(TUS_VERSION));
    headers.insert("tus-extension", HeaderValue::from_static(TUS_EXTENSIONS));
    if let Ok(max_size) = HeaderValue::from_str(&state.config.server.max_upload_bytes.to_string()) {
        headers.insert("tus-max-size", max_size);
    }
    (StatusCode::NO_CONTENT, headers).into_response()
}

/// `POST /v1/videos` creates a video asset and initializes a resumable upload session.
pub async fn create_video(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ApiError> {
    let scope = state
        .auth
        .authorize(auth_context_from_headers(&headers))
        .await?;

    if let Some(resp) = validate_tus_resumable_optional(&headers) {
        return Ok(resp);
    }
    let is_tus = headers.contains_key("tus-resumable");

    match create_video_inner(&state, &headers, body, scope, is_tus).await {
        Ok(resp) => Ok(resp),
        Err(err) if is_tus => Ok(with_tus_resumable(err.into_response())),
        Err(err) => Err(err),
    }
}

async fn create_video_inner(
    state: &AppState,
    headers: &HeaderMap,
    body: Bytes,
    scope: TenantScope,
    is_tus: bool,
) -> Result<Response, ApiError> {
    let json_req = if body.iter().any(|b| !b.is_ascii_whitespace()) {
        serde_json::from_slice::<CreateVideoRequest>(&body)
            .map_err(|err| ApiError(CoreError::Validation(format!("invalid JSON body: {err}"))))?
    } else {
        CreateVideoRequest::default()
    };

    let tus_meta = match headers.get("upload-metadata") {
        Some(raw) => {
            let s = raw.to_str().map_err(|_| {
                ApiError(CoreError::Validation(
                    "Upload-Metadata header must be valid ASCII/UTF-8".into(),
                ))
            })?;
            parse_upload_metadata(s)?
        }
        None => HashMap::new(),
    };

    let title = normalize_opt_string(json_req.title).or_else(|| {
        tus_meta
            .get("title")
            .and_then(|v| normalize_opt_string(Some(v.clone())))
    });

    let filename = normalize_opt_string(json_req.filename)
        .or_else(|| {
            tus_meta
                .get("filename")
                .and_then(|v| normalize_opt_string(Some(v.clone())))
        })
        .or_else(|| {
            tus_meta
                .get("name")
                .and_then(|v| normalize_opt_string(Some(v.clone())))
        });

    let webhook_url = normalize_opt_string(json_req.webhook_url).or_else(|| {
        tus_meta
            .get("webhook_url")
            .and_then(|v| normalize_opt_string(Some(v.clone())))
    });

    if let Some(url) = &webhook_url {
        validate_webhook_url(url)?;
    }

    let strategy = parse_upload_strategy(json_req.upload_strategy.as_deref())?;
    if is_tus && strategy == UploadStrategyKind::Presigned {
        return Err(ApiError(CoreError::Validation(
            "upload_strategy 'presigned' cannot be combined with Tus-Resumable".into(),
        )));
    }

    let total_bytes = if is_tus {
        parse_required_upload_length(headers, state.config.server.max_upload_bytes)?
    } else {
        parse_optional_upload_length(headers, state.config.server.max_upload_bytes)?
    };

    let video_id = new_id();
    let upload_id = new_id();
    let ext = sanitize_extension(filename.as_deref());
    let target_key = StorageKeys::raw_source(&video_id, &ext)?;

    let (handle, presigned_put) = match strategy {
        UploadStrategyKind::Tus => {
            let handle = state.storage.init_upload(&upload_id, &target_key).await?;
            (Some(handle), None)
        }
        UploadStrategyKind::Presigned => {
            let ttl = state.config.storage.signed_url_ttl_secs.max(1);
            let Some(target) = state.storage.presign_put(&target_key, ttl).await? else {
                return Err(ApiError(CoreError::Validation(
                    "presigned upload strategy is not supported by the configured storage backend"
                        .into(),
                )));
            };
            (None, Some(target))
        }
    };

    let now = Utc::now();
    let mut asset = VideoAsset::new_vod(video_id.clone(), title, filename, webhook_url);
    asset.tenant_id = scope.tenant_id;
    asset.source_key = Some(target_key.clone());
    asset.created_at = now;
    asset.updated_at = now;

    let upload_session = UploadSession {
        id: upload_id.clone(),
        video_id: video_id.clone(),
        target_key,
        storage_upload_id: handle.as_ref().and_then(|h| h.backend_upload_id.clone()),
        total_bytes,
        received_bytes: 0,
        completed: false,
        created_at: now,
        updated_at: now,
    };

    if let Err(err) = state.metadata.create_video(&asset, &upload_session).await {
        if let Some(h) = &handle {
            let _ = state.storage.abort_upload(h).await;
        }
        return Err(ApiError(err));
    }

    let mut resp_headers = HeaderMap::new();
    let payload = match presigned_put {
        Some(target) => {
            let complete_url = format!("/v1/uploads/{upload_id}/complete");
            if let Ok(loc) = HeaderValue::from_str(&complete_url) {
                resp_headers.insert(header::LOCATION, loc);
            }
            CreateVideoResponse {
                video_id,
                upload_id,
                upload_url: target.url.clone(),
                upload_method: "presigned",
                presigned_put: Some(target),
                complete_url: Some(complete_url),
            }
        }
        None => {
            let upload_url = format!("/v1/uploads/{upload_id}");
            if let Ok(loc) = HeaderValue::from_str(&upload_url) {
                resp_headers.insert(header::LOCATION, loc);
            }
            resp_headers.insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
            CreateVideoResponse {
                video_id,
                upload_id,
                upload_url,
                upload_method: "tus",
                presigned_put: None,
                complete_url: None,
            }
        }
    };

    Ok((StatusCode::CREATED, resp_headers, Json(payload)).into_response())
}

/// `HEAD /v1/uploads/{upload_id}` returns the current tus v1.0.0 upload offset and total length.
pub async fn head_upload(
    State(state): State<AppState>,
    AxumPath(upload_id): AxumPath<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    state
        .auth
        .authorize(auth_context_from_headers(&headers))
        .await?;

    if let Some(resp) = validate_tus_resumable_required(&headers) {
        return Ok(resp);
    }

    match head_upload_inner(&state, &upload_id).await {
        Ok(resp) => Ok(resp),
        Err(err) => Ok(with_tus_resumable(err.into_response())),
    }
}

async fn head_upload_inner(state: &AppState, upload_id: &str) -> Result<Response, ApiError> {
    StorageKeys::upload_staging(upload_id)?;
    let session = state.metadata.get_upload_session(upload_id).await?;
    let video = state.metadata.get_video(&session.video_id).await?;
    if video.status == VideoStatus::Deleted {
        return Err(ApiError(CoreError::NotFound(format!(
            "upload session '{upload_id}'"
        ))));
    }

    let mut resp_headers = HeaderMap::new();
    resp_headers.insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
    resp_headers.insert("upload-offset", header_u64(session.received_bytes)?);
    resp_headers.insert("upload-length", header_u64(session.total_bytes)?);
    resp_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));

    Ok((StatusCode::OK, resp_headers).into_response())
}

/// `PATCH /v1/uploads/{upload_id}` streams a resumable tus v1.0.0 chunk into storage.
pub async fn patch_upload(
    State(state): State<AppState>,
    AxumPath(upload_id): AxumPath<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    state
        .auth
        .authorize(auth_context_from_headers(&headers))
        .await?;

    if let Some(resp) = validate_tus_resumable_required(&headers) {
        return Ok(resp);
    }

    match patch_upload_inner(&state, &upload_id, &headers, body).await {
        Ok(resp) => Ok(resp),
        Err(err) => Ok(with_tus_resumable(err.into_response())),
    }
}

async fn patch_upload_inner(
    state: &AppState,
    upload_id: &str,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    if !is_tus_patch_content_type(headers) {
        return Ok(with_tus_resumable(json_error_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media_type",
            format!("Content-Type must be '{TUS_PATCH_CONTENT_TYPE}'"),
        )));
    }

    let offset = parse_required_u64_header(headers, "upload-offset")?;

    StorageKeys::upload_staging(upload_id)?;
    let session = state.metadata.get_upload_session(upload_id).await?;
    let video = state.metadata.get_video(&session.video_id).await?;
    if video.status == VideoStatus::Deleted {
        return Err(ApiError(CoreError::NotFound(format!(
            "upload session '{upload_id}'"
        ))));
    }

    if session.completed || offset != session.received_bytes {
        return Ok(tus_offset_conflict_response(
            session.received_bytes,
            format!(
                "upload offset mismatch: expected {}, got {offset}",
                session.received_bytes
            ),
        ));
    }

    let remaining = session.total_bytes.saturating_sub(offset);
    if let Some(content_len) = parse_optional_u64_header(headers, header::CONTENT_LENGTH.as_str())?
    {
        if content_len > remaining {
            return Err(ApiError(CoreError::PayloadTooLarge(format!(
                "chunk size {content_len} exceeds remaining upload bytes {remaining}"
            ))));
        }
    }

    let lease_secs = writer_lease_secs(state);
    let mut writer_lease = match UploadWriterLease::acquire(
        Arc::clone(&state.metadata),
        upload_id,
        offset,
        lease_secs,
    )
    .await
    {
        Ok(lease) => lease,
        Err(ApiError(CoreError::Conflict(msg))) => {
            let latest = state
                .metadata
                .get_upload_session(upload_id)
                .await
                .map(|s| s.received_bytes)
                .unwrap_or(session.received_bytes);
            return Ok(tus_offset_conflict_response(latest, msg));
        }
        Err(err) => return Err(err),
    };

    if let Err(err) = ensure_video_not_deleted(state, &session).await {
        writer_lease.release().await;
        return Err(err);
    }

    let existing_parts = match state.metadata.list_upload_parts(upload_id).await {
        Ok(parts) => parts,
        Err(err) => {
            writer_lease.release().await;
            return Err(ApiError(err));
        }
    };
    let next_part_number = u32::try_from(existing_parts.len() + 1)
        .map_err(|_| ApiError(CoreError::Validation("upload part count exceeded".into())))?;

    let handle = UploadHandle {
        upload_id: session.id.clone(),
        target_key: session.target_key.clone(),
        backend_upload_id: session.storage_upload_id.clone(),
    };

    let idle_timeout = Duration::from_secs(state.config.server.chunk_idle_timeout_secs.max(1));
    let (reader, exceeded, timed_out) = bounded_body_reader(body, remaining, idle_timeout);
    let new_offset = match state
        .storage
        .append_upload_chunk(&handle, offset, reader)
        .await
    {
        Ok(n) => n,
        Err(err) => {
            writer_lease.release().await;
            if exceeded.load(Ordering::Acquire) {
                return Err(ApiError(CoreError::PayloadTooLarge(format!(
                    "uploaded bytes exceed declared Upload-Length ({}): {err}",
                    session.total_bytes
                ))));
            }
            if timed_out.load(Ordering::Acquire) {
                return Err(ApiError(CoreError::Timeout(format!(
                    "upload chunk read timed out after {}s of inactivity",
                    state.config.server.chunk_idle_timeout_secs
                ))));
            }
            if let CoreError::Conflict(msg) = err {
                let latest = state
                    .metadata
                    .get_upload_session(upload_id)
                    .await
                    .map(|s| s.received_bytes)
                    .unwrap_or(session.received_bytes);
                return Ok(tus_offset_conflict_response(latest, msg));
            }
            return Err(ApiError(err));
        }
    };

    if let Err(err) = ensure_video_not_deleted(state, &session).await {
        writer_lease.release().await;
        return Err(err);
    }

    let chunk_bytes = new_offset.saturating_sub(offset);
    let part_record = if chunk_bytes > 0 {
        let storage_key = match StorageKeys::upload_part(&session.id, offset) {
            Ok(key) => key,
            Err(err) => {
                writer_lease.release().await;
                return Err(ApiError(err));
            }
        };
        Some(UploadPartRecord {
            upload_id: session.id.clone(),
            part_number: next_part_number,
            storage_key,
            offset_start: offset,
            size_bytes: chunk_bytes,
        })
    } else {
        None
    };

    let is_complete = new_offset == session.total_bytes;
    let completed_at = is_complete.then(Utc::now);
    if let Err(err) = state
        .metadata
        .commit_upload_chunk_and_release(
            &session.id,
            writer_lease.token(),
            offset,
            new_offset,
            completed_at,
            part_record.as_ref(),
        )
        .await
    {
        writer_lease.release().await;
        return Err(ApiError(err));
    }
    writer_lease.mark_released();

    if is_complete {
        ensure_video_not_deleted(state, &session).await?;
        let parts = state.metadata.list_upload_parts(&session.id).await?;
        state
            .storage
            .finalize_upload_from_parts(&handle, &session.target_key, &parts)
            .await?;
        queue_completed_upload(state, &session).await?;
    }

    let mut resp_headers = HeaderMap::new();
    resp_headers.insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
    resp_headers.insert("upload-offset", header_u64(new_offset)?);

    Ok((StatusCode::NO_CONTENT, resp_headers).into_response())
}

/// `PUT /v1/uploads/{upload_id}` provides a single-request direct-streaming upload fast path.
pub async fn put_upload(
    State(state): State<AppState>,
    AxumPath(upload_id): AxumPath<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    state
        .auth
        .authorize(auth_context_from_headers(&headers))
        .await?;

    StorageKeys::upload_staging(&upload_id)?;
    let session = state.metadata.get_upload_session(&upload_id).await?;
    let video = state.metadata.get_video(&session.video_id).await?;
    if video.status == VideoStatus::Deleted {
        return Err(ApiError(CoreError::NotFound(format!(
            "upload session '{upload_id}'"
        ))));
    }

    if session.completed || video.status != VideoStatus::Uploading || session.received_bytes != 0 {
        return Err(ApiError(CoreError::Conflict(format!(
            "upload '{upload_id}' cannot accept PUT in its current state"
        ))));
    }

    let max_bytes = state.config.server.max_upload_bytes;
    if let Some(content_len) = parse_optional_u64_header(&headers, header::CONTENT_LENGTH.as_str())?
    {
        if content_len > max_bytes {
            return Err(ApiError(CoreError::PayloadTooLarge(format!(
                "Content-Length {content_len} exceeds max_upload_bytes {max_bytes}"
            ))));
        }
    }

    let lease_secs = writer_lease_secs(&state);
    let mut writer_lease =
        UploadWriterLease::acquire(Arc::clone(&state.metadata), &upload_id, 0, lease_secs).await?;

    if let Err(err) = ensure_video_not_deleted(&state, &session).await {
        let _ = state.storage.delete_prefix(&session.target_key).await;
        writer_lease.release().await;
        return Err(err);
    }

    let idle_timeout = Duration::from_secs(state.config.server.chunk_idle_timeout_secs.max(1));
    let (reader, exceeded, timed_out) = bounded_body_reader(body, max_bytes, idle_timeout);
    let total_written = match state.storage.put_stream(&session.target_key, reader).await {
        Ok(n) => n,
        Err(err) => {
            let _ = state.storage.delete_prefix(&session.target_key).await;
            writer_lease.release().await;
            if exceeded.load(Ordering::Acquire) {
                return Err(ApiError(CoreError::PayloadTooLarge(format!(
                    "upload body exceeds max_upload_bytes ({max_bytes}): {err}"
                ))));
            }
            if timed_out.load(Ordering::Acquire) {
                return Err(ApiError(CoreError::Timeout(format!(
                    "upload body read timed out after {}s of inactivity",
                    state.config.server.chunk_idle_timeout_secs
                ))));
            }
            return Err(ApiError(err));
        }
    };

    if let Err(err) = ensure_video_not_deleted(&state, &session).await {
        let _ = state.storage.delete_prefix(&session.target_key).await;
        writer_lease.release().await;
        return Err(err);
    }

    if let Err(err) = state
        .metadata
        .commit_upload_chunk_and_release(
            &session.id,
            writer_lease.token(),
            0,
            total_written,
            Some(Utc::now()),
            None,
        )
        .await
    {
        let _ = state.storage.delete_prefix(&session.target_key).await;
        writer_lease.release().await;
        return Err(ApiError(err));
    }
    writer_lease.mark_released();

    if let Ok(upload_prefix) = StorageKeys::upload_prefix(&session.id) {
        let _ = state.storage.delete_prefix(&upload_prefix).await;
    }

    queue_completed_upload(&state, &session).await?;

    Ok((
        StatusCode::OK,
        Json(PutUploadResponse {
            video_id: session.video_id,
            status: "queued",
        }),
    )
        .into_response())
}

/// `POST /v1/uploads/{upload_id}/complete` verifies a presigned direct-to-S3 upload and queues transcoding.
pub async fn complete_upload(
    State(state): State<AppState>,
    AxumPath(upload_id): AxumPath<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    state
        .auth
        .authorize(auth_context_from_headers(&headers))
        .await?;

    StorageKeys::upload_staging(&upload_id)?;
    let session = state.metadata.get_upload_session(&upload_id).await?;
    let video = state.metadata.get_video(&session.video_id).await?;
    if video.status == VideoStatus::Deleted {
        return Err(ApiError(CoreError::NotFound(format!(
            "upload session '{upload_id}'"
        ))));
    }

    if session.completed || video.status != VideoStatus::Uploading {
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

    if let Err(err) = ensure_video_not_deleted(&state, &session).await {
        writer_lease.release().await;
        return Err(err);
    }

    let meta = match state.storage.stat(&session.target_key).await {
        Ok(meta) => meta,
        Err(CoreError::NotFound(_)) => {
            writer_lease.release().await;
            return Err(ApiError(CoreError::Conflict(format!(
                "uploaded object '{}' not found in storage",
                session.target_key
            ))));
        }
        Err(err) => {
            writer_lease.release().await;
            return Err(ApiError(err));
        }
    };

    if meta.size != session.total_bytes {
        writer_lease.release().await;
        return Err(ApiError(CoreError::Conflict(format!(
            "uploaded object size {} does not match declared total_bytes {}",
            meta.size, session.total_bytes
        ))));
    }

    if meta.size > state.config.server.max_upload_bytes {
        writer_lease.release().await;
        return Err(ApiError(CoreError::PayloadTooLarge(format!(
            "uploaded object size {} exceeds max_upload_bytes {}",
            meta.size, state.config.server.max_upload_bytes
        ))));
    }

    if let Err(err) = state
        .metadata
        .commit_upload_chunk_and_release(
            &session.id,
            writer_lease.token(),
            session.received_bytes,
            meta.size,
            Some(Utc::now()),
            None,
        )
        .await
    {
        writer_lease.release().await;
        return Err(ApiError(err));
    }
    writer_lease.mark_released();

    queue_completed_upload(&state, &session).await?;

    Ok((
        StatusCode::OK,
        Json(PutUploadResponse {
            video_id: session.video_id,
            status: "queued",
        }),
    )
        .into_response())
}

struct UploadWriterLease {
    metadata: Arc<dyn MetadataStore>,
    upload_id: String,
    writer_token: String,
    released: bool,
}

impl UploadWriterLease {
    async fn acquire(
        metadata: Arc<dyn MetadataStore>,
        upload_id: &str,
        expected_offset: u64,
        lease_secs: i64,
    ) -> Result<Self, ApiError> {
        let writer_token = new_id();
        metadata
            .acquire_upload_writer(upload_id, expected_offset, &writer_token, lease_secs)
            .await?;
        Ok(Self {
            metadata,
            upload_id: upload_id.to_owned(),
            writer_token,
            released: false,
        })
    }

    fn token(&self) -> &str {
        &self.writer_token
    }

    fn mark_released(&mut self) {
        self.released = true;
    }

    async fn release(&mut self) {
        if !self.released {
            self.released = true;
            let _ = self
                .metadata
                .release_upload_writer(&self.upload_id, &self.writer_token)
                .await;
        }
    }
}

impl Drop for UploadWriterLease {
    fn drop(&mut self) {
        if !self.released {
            self.released = true;
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let metadata = Arc::clone(&self.metadata);
                let upload_id = self.upload_id.clone();
                let writer_token = self.writer_token.clone();
                handle.spawn(async move {
                    let _ = metadata
                        .release_upload_writer(&upload_id, &writer_token)
                        .await;
                });
            }
        }
    }
}

fn writer_lease_secs(state: &AppState) -> i64 {
    i64::try_from(
        state
            .config
            .server
            .chunk_idle_timeout_secs
            .saturating_mul(4)
            .max(300),
    )
    .unwrap_or(3600)
}

async fn ensure_video_not_deleted(
    state: &AppState,
    session: &UploadSession,
) -> Result<(), ApiError> {
    let video = state.metadata.get_video(&session.video_id).await?;
    if video.status == VideoStatus::Deleted {
        cleanup_deleted_upload(state, session).await;
        return Err(ApiError(CoreError::NotFound(format!(
            "upload session '{}'",
            session.id
        ))));
    }
    Ok(())
}

async fn queue_completed_upload(state: &AppState, session: &UploadSession) -> Result<(), ApiError> {
    if let Err(err) = state
        .metadata
        .transition_video_status(&session.video_id, VideoStatus::Queued, Some(0), None)
        .await
    {
        if matches!(err, CoreError::InvalidState { .. }) {
            cleanup_deleted_upload(state, session).await;
            if let Ok(latest) = state.metadata.get_video(&session.video_id).await {
                if latest.status == VideoStatus::Deleted {
                    return Err(ApiError(CoreError::NotFound(format!(
                        "video '{}'",
                        session.video_id
                    ))));
                }
            }
        }
        return Err(ApiError(err));
    }

    state
        .queue
        .enqueue(&session.video_id, DEFAULT_JOB_MAX_ATTEMPTS)
        .await?;

    Ok(())
}

async fn cleanup_deleted_upload(state: &AppState, session: &UploadSession) {
    if let Ok(root_prefix) = StorageKeys::video_root(&session.video_id) {
        let _ = state.storage.delete_prefix(&root_prefix).await;
    }
    if let Ok(upload_prefix) = StorageKeys::upload_prefix(&session.id) {
        let _ = state.storage.delete_prefix(&upload_prefix).await;
    }
}

fn bounded_body_reader(
    body: Body,
    max_bytes: u64,
    idle_timeout: Duration,
) -> (BoxAsyncRead, Arc<AtomicBool>, Arc<AtomicBool>) {
    let seen = Arc::new(AtomicU64::new(0));
    let exceeded = Arc::new(AtomicBool::new(false));
    let exceeded_flag = Arc::clone(&exceeded);
    let timed_out = Arc::new(AtomicBool::new(false));
    let timed_out_flag = Arc::clone(&timed_out);

    let stream = Box::pin(futures_util::stream::unfold(
        (
            body.into_data_stream(),
            seen,
            exceeded,
            timed_out,
            max_bytes,
            idle_timeout,
        ),
        |(mut data_stream, seen, exceeded, timed_out, max_bytes, idle_timeout)| async move {
            match tokio::time::timeout(idle_timeout, data_stream.next()).await {
                Ok(Some(Ok(chunk))) => {
                    let len = chunk.len() as u64;
                    let prev = seen.fetch_add(len, Ordering::Relaxed);
                    if prev.saturating_add(len) > max_bytes {
                        exceeded.store(true, Ordering::Release);
                        Some((
                            Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidInput,
                                "upload body exceeds maximum allowed size",
                            )),
                            (
                                data_stream,
                                seen,
                                exceeded,
                                timed_out,
                                max_bytes,
                                idle_timeout,
                            ),
                        ))
                    } else {
                        Some((
                            Ok(chunk),
                            (
                                data_stream,
                                seen,
                                exceeded,
                                timed_out,
                                max_bytes,
                                idle_timeout,
                            ),
                        ))
                    }
                }
                Ok(Some(Err(err))) => Some((
                    Err(std::io::Error::other(err.to_string())),
                    (
                        data_stream,
                        seen,
                        exceeded,
                        timed_out,
                        max_bytes,
                        idle_timeout,
                    ),
                )),
                Ok(None) => None,
                Err(_) => {
                    timed_out.store(true, Ordering::Release);
                    Some((
                        Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "upload chunk read timed out waiting for client data",
                        )),
                        (
                            data_stream,
                            seen,
                            exceeded,
                            timed_out,
                            max_bytes,
                            idle_timeout,
                        ),
                    ))
                }
            }
        },
    ));

    (
        Box::new(StreamReader::new(stream)),
        exceeded_flag,
        timed_out_flag,
    )
}

fn parse_upload_strategy(raw: Option<&str>) -> Result<UploadStrategyKind, ApiError> {
    let Some(strategy) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(UploadStrategyKind::Tus);
    };
    match strategy {
        "tus" => Ok(UploadStrategyKind::Tus),
        "presigned" => Ok(UploadStrategyKind::Presigned),
        other => Err(ApiError(CoreError::Validation(format!(
            "unsupported upload_strategy '{other}'; expected 'tus' or 'presigned'"
        )))),
    }
}

fn validate_tus_resumable_required(headers: &HeaderMap) -> Option<Response> {
    match headers.get("tus-resumable").and_then(|v| v.to_str().ok()) {
        Some(v) if v.trim() == TUS_VERSION => None,
        _ => Some(tus_precondition_failed_response()),
    }
}

fn validate_tus_resumable_optional(headers: &HeaderMap) -> Option<Response> {
    match headers.get("tus-resumable") {
        None => None,
        Some(val) => match val.to_str() {
            Ok(s) if s.trim() == TUS_VERSION => None,
            _ => Some(tus_precondition_failed_response()),
        },
    }
}

fn with_tus_resumable(mut resp: Response) -> Response {
    resp.headers_mut()
        .insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
    resp
}

fn tus_precondition_failed_response() -> Response {
    let mut resp = json_error_response(
        StatusCode::PRECONDITION_FAILED,
        "precondition_failed",
        format!("Tus-Resumable header must be '{TUS_VERSION}'"),
    );
    resp.headers_mut()
        .insert("tus-version", HeaderValue::from_static(TUS_VERSION));
    resp
}

fn tus_offset_conflict_response(current_offset: u64, message: String) -> Response {
    let mut resp = json_error_response(StatusCode::CONFLICT, "conflict", message);
    resp.headers_mut()
        .insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
    if let Ok(val) = HeaderValue::from_str(&current_offset.to_string()) {
        resp.headers_mut().insert("upload-offset", val);
    }
    resp
}

fn is_tus_patch_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|ct| ct.split(';').next())
        .is_some_and(|media_type| {
            media_type
                .trim()
                .eq_ignore_ascii_case(TUS_PATCH_CONTENT_TYPE)
        })
}

fn parse_optional_upload_length(
    headers: &HeaderMap,
    max_upload_bytes: u64,
) -> Result<u64, ApiError> {
    let Some(len) = parse_optional_u64_header(headers, "upload-length")? else {
        return Ok(0);
    };
    validate_upload_length(len, max_upload_bytes)
}

fn parse_required_upload_length(
    headers: &HeaderMap,
    max_upload_bytes: u64,
) -> Result<u64, ApiError> {
    let len = parse_required_u64_header(headers, "upload-length")?;
    validate_upload_length(len, max_upload_bytes)
}

fn validate_upload_length(len: u64, max_upload_bytes: u64) -> Result<u64, ApiError> {
    if len > max_upload_bytes {
        return Err(ApiError(CoreError::PayloadTooLarge(format!(
            "Upload-Length {len} exceeds max_upload_bytes {max_upload_bytes}"
        ))));
    }
    if i64::try_from(len).is_err() {
        return Err(ApiError(CoreError::PayloadTooLarge(format!(
            "Upload-Length {len} exceeds storage metadata limit"
        ))));
    }
    Ok(len)
}

fn parse_required_u64_header(headers: &HeaderMap, name: &str) -> Result<u64, ApiError> {
    parse_optional_u64_header(headers, name)?.ok_or_else(|| {
        ApiError(CoreError::Validation(format!(
            "missing required header '{name}'"
        )))
    })
}

fn parse_optional_u64_header(headers: &HeaderMap, name: &str) -> Result<Option<u64>, ApiError> {
    let Some(val) = headers.get(name) else {
        return Ok(None);
    };
    let s = val
        .to_str()
        .map_err(|_| {
            ApiError(CoreError::Validation(format!(
                "header '{name}' is not valid ASCII"
            )))
        })?
        .trim();
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ApiError(CoreError::Validation(format!(
            "header '{name}' must be a non-negative integer"
        ))));
    }
    let parsed = s.parse::<u64>().map_err(|_| {
        ApiError(CoreError::Validation(format!(
            "header '{name}' overflows 64-bit unsigned integer"
        )))
    })?;
    Ok(Some(parsed))
}

fn parse_upload_metadata(raw: &str) -> Result<HashMap<String, String>, ApiError> {
    let mut map = HashMap::new();
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        match trimmed.split_once(' ') {
            Some((key, b64_val)) => {
                let key = key.trim();
                if key.is_empty() || key.chars().any(char::is_whitespace) {
                    return Err(ApiError(CoreError::Validation(
                        "Upload-Metadata contains invalid key".into(),
                    )));
                }
                let decoded = BASE64_STANDARD.decode(b64_val.trim()).map_err(|err| {
                    ApiError(CoreError::Validation(format!(
                        "Upload-Metadata value for '{key}' is invalid base64: {err}"
                    )))
                })?;
                let value = String::from_utf8(decoded).map_err(|err| {
                    ApiError(CoreError::Validation(format!(
                        "Upload-Metadata value for '{key}' is not valid UTF-8: {err}"
                    )))
                })?;
                map.insert(key.to_string(), value);
            }
            None => {
                map.insert(trimmed.to_string(), String::new());
            }
        }
    }
    Ok(map)
}

fn sanitize_extension(filename: Option<&str>) -> String {
    let raw_ext = filename.and_then(|name| Path::new(name).extension().and_then(|e| e.to_str()));
    match raw_ext {
        Some(ext) => {
            let cleaned: String = ext
                .chars()
                .filter(|c| c.is_ascii_alphanumeric())
                .map(|c| c.to_ascii_lowercase())
                .collect();
            if cleaned.is_empty() || cleaned.len() > 16 {
                "mp4".to_string()
            } else {
                cleaned
            }
        }
        None => "mp4".to_string(),
    }
}

fn normalize_opt_string(opt: Option<String>) -> Option<String> {
    opt.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

fn validate_webhook_url(value: &str) -> Result<(), ApiError> {
    let rest = value
        .strip_prefix("http://")
        .or_else(|| value.strip_prefix("https://"));
    match rest {
        Some(after_scheme)
            if !after_scheme.is_empty() && !value.chars().any(char::is_whitespace) =>
        {
            Ok(())
        }
        _ => Err(ApiError(CoreError::Validation(format!(
            "webhook_url must start with 'http://' or 'https://' and have a host: '{value}'"
        )))),
    }
}

fn header_u64(value: u64) -> Result<HeaderValue, ApiError> {
    HeaderValue::from_str(&value.to_string()).map_err(|err| {
        ApiError(CoreError::Validation(format!(
            "invalid header value: {err}"
        )))
    })
}
