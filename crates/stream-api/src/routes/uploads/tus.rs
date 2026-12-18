//! Resumable `tus` v1.0.0 `HEAD` / `PATCH`, writer leases, and bounded idle-timed streaming.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Extension, Path as AxumPath, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{Duration as ChronoDuration, Utc};
use futures_util::StreamExt;
use stream_core::{
    new_id, BoxAsyncRead, CoreError, MetadataStore, StorageKeys, TenantScope, UploadHandle,
    UploadPartRecord, VideoStatus,
};
use tokio_util::io::StreamReader;
use tokio_util::sync::CancellationToken;

use crate::error::{json_error_response, ApiError};
use crate::state::{require_write_access, resolve_storage_with_sync};
use crate::AppState;

use super::create::parse_required_u64_header;
use super::finalize::{
    authorize_tus_aware, ensure_video_not_deleted, finalize_and_queue_upload,
    load_active_upload_session, FinalizeStorageAction,
};
use super::multipart::effective_upload_retention_secs;
use super::{MIN_CHUNK_DEADLINE_SECS, TUS_PATCH_CONTENT_TYPE, TUS_VERSION};

/// `HEAD /v1/uploads/{upload_id}` returns the current tus v1.0.0 upload offset and total length.
pub async fn head_upload(
    State(state): State<AppState>,
    AxumPath(upload_id): AxumPath<String>,
    headers: HeaderMap,
    cached_scope: Option<Extension<TenantScope>>,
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

    if let Some(resp) = validate_tus_resumable_required(&headers) {
        return Ok(resp);
    }

    match head_upload_inner(&state, &scope, &upload_id).await {
        Ok(resp) => Ok(resp),
        Err(err) => Ok(with_tus_resumable(err.into_response())),
    }
}

async fn head_upload_inner(
    state: &AppState,
    scope: &TenantScope,
    upload_id: &str,
) -> Result<Response, ApiError> {
    let (session, _video) = load_active_upload_session(state, scope, upload_id, false).await?;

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
    cached_scope: Option<Extension<TenantScope>>,
    body: Body,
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

    if let Some(resp) = validate_tus_resumable_required(&headers) {
        return Ok(resp);
    }

    if let Err(err) = require_write_access(&state, &scope, "upload video chunk") {
        return Ok(with_tus_resumable(ApiError(err).into_response()));
    }

    match patch_upload_inner(&state, &scope, &upload_id, &headers, body).await {
        Ok(resp) => Ok(resp),
        Err(err) => Ok(with_tus_resumable(err.into_response())),
    }
}

async fn patch_upload_inner(
    state: &AppState,
    scope: &TenantScope,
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
    let (session, video) = load_active_upload_session(state, scope, upload_id, true).await?;
    let storage =
        resolve_storage_with_sync(state, &video.storage_location, video.tenant_id.as_deref())
            .await?;

    if video.status == VideoStatus::Queued && offset != session.total_bytes {
        return Err(ApiError(CoreError::Conflict(format!(
            "upload '{upload_id}' is not active (status: {})",
            video.status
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

    if let Err(err) = ensure_video_not_deleted(state, &session, &storage).await {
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
    let max_part = existing_parts
        .iter()
        .map(|p| p.part_number)
        .max()
        .unwrap_or(0);
    let next_part_number = match max_part.checked_add(1) {
        Some(n) => n,
        None => {
            writer_lease.release().await;
            return Err(ApiError(CoreError::Validation(
                "upload part count exceeded".into(),
            )));
        }
    };

    let handle = UploadHandle {
        upload_id: session.id.clone(),
        target_key: session.target_key.clone(),
        backend_upload_id: session.storage_upload_id.clone(),
    };

    let idle_timeout = Duration::from_secs(state.config.server.chunk_idle_timeout_secs.max(1));
    let max_duration = max_chunk_duration(state);
    let (mut reader, exceeded, timed_out) =
        bounded_body_reader(body, remaining, idle_timeout, max_duration);

    let already_finalized = video.status == VideoStatus::Queued
        || (offset == session.total_bytes && storage.stat(&session.target_key).await.is_ok());
    if already_finalized {
        // Storage was already finalized in an earlier attempt before enqueue failed;
        // verify no extra payload bytes were sent and retry finalization/enqueue idempotently.
        if let Err(io_err) = tokio::io::copy(&mut reader, &mut tokio::io::sink()).await {
            writer_lease.release().await;
            let mapped = map_stream_read_err(
                CoreError::Storage(io_err.to_string()),
                &exceeded,
                &timed_out,
                format!(
                    "uploaded bytes exceed declared Upload-Length ({})",
                    session.total_bytes
                ),
                format!(
                    "upload chunk read timed out after {}s of inactivity",
                    state.config.server.chunk_idle_timeout_secs
                ),
            );
            return Err(ApiError(mapped));
        }

        finalize_and_queue_upload(
            state,
            &storage,
            &session,
            &mut writer_lease,
            FinalizeStorageAction::TusParts(&handle),
            offset,
        )
        .await?;

        let mut resp_headers = HeaderMap::new();
        resp_headers.insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
        resp_headers.insert("upload-offset", header_u64(offset)?);
        return Ok((StatusCode::NO_CONTENT, resp_headers).into_response());
    }

    let new_offset = match storage
        .append_upload_chunk_with_token(&handle, offset, writer_lease.token(), reader)
        .await
    {
        Ok(n) => n,
        Err(err) => {
            writer_lease.release().await;
            let mapped = map_stream_read_err(
                err,
                &exceeded,
                &timed_out,
                format!(
                    "uploaded bytes exceed declared Upload-Length ({})",
                    session.total_bytes
                ),
                format!(
                    "upload chunk read timed out after {}s of inactivity",
                    state.config.server.chunk_idle_timeout_secs
                ),
            );
            if let CoreError::Conflict(msg) = mapped {
                let latest = state
                    .metadata
                    .get_upload_session(upload_id)
                    .await
                    .map(|s| s.received_bytes)
                    .unwrap_or(session.received_bytes);
                return Ok(tus_offset_conflict_response(latest, msg));
            }
            return Err(ApiError(mapped));
        }
    };

    if let Err(err) = ensure_video_not_deleted(state, &session, &storage).await {
        writer_lease.release().await;
        return Err(err);
    }

    let chunk_bytes = new_offset.saturating_sub(offset);
    let part_record = if chunk_bytes > 0 {
        let storage_key =
            match StorageKeys::upload_part_unique(&session.id, offset, writer_lease.token()) {
                Ok(key) => key,
                Err(err) => {
                    let _ = storage
                        .rollback_upload_chunk(&handle, offset, Some(writer_lease.token()))
                        .await;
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
    if !is_complete {
        if let Err(err) = state
            .metadata
            .commit_upload_chunk_and_release(
                &session.id,
                writer_lease.token(),
                offset,
                new_offset,
                None,
                part_record.as_ref(),
            )
            .await
        {
            if chunk_bytes > 0 {
                let _ = storage
                    .rollback_upload_chunk(&handle, offset, Some(writer_lease.token()))
                    .await;
            }
            writer_lease.release().await;
            return Err(ApiError(err));
        }
        writer_lease.mark_released();
        let activity_now = Utc::now();
        let retention_secs = effective_upload_retention_secs(state).await;
        let _ = state
            .metadata
            .touch_upload_activity(
                &session.id,
                activity_now,
                activity_now + ChronoDuration::seconds(retention_secs),
            )
            .await;
        state.metrics.record_upload_bytes("tus", chunk_bytes);
    } else {
        // Record the final part without setting `completed = 1` or releasing the writer lease yet;
        // `completed = 1` is only persisted after storage finalization, status transition, and enqueue succeed.
        if chunk_bytes > 0 {
            if let Err(err) = state
                .metadata
                .record_upload_chunk(
                    &session.id,
                    writer_lease.token(),
                    offset,
                    new_offset,
                    part_record.as_ref(),
                )
                .await
            {
                let _ = storage
                    .rollback_upload_chunk(&handle, offset, Some(writer_lease.token()))
                    .await;
                writer_lease.release().await;
                return Err(ApiError(err));
            }
            state.metrics.record_upload_bytes("tus", chunk_bytes);
        }

        finalize_and_queue_upload(
            state,
            &storage,
            &session,
            &mut writer_lease,
            FinalizeStorageAction::TusParts(&handle),
            new_offset,
        )
        .await?;
    }

    let mut resp_headers = HeaderMap::new();
    resp_headers.insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
    resp_headers.insert("upload-offset", header_u64(new_offset)?);

    Ok((StatusCode::NO_CONTENT, resp_headers).into_response())
}

/// `PUT /v1/uploads/{upload_id}` provides a single-request direct-streaming upload fast path.

pub(super) struct UploadWriterLease {
    metadata: Arc<dyn MetadataStore>,
    upload_id: String,
    writer_token: String,
    released: bool,
    stop_heartbeat: CancellationToken,
}

impl UploadWriterLease {
    pub(super) async fn acquire(
        metadata: Arc<dyn MetadataStore>,
        upload_id: &str,
        expected_offset: u64,
        lease_secs: i64,
    ) -> Result<Self, ApiError> {
        let writer_token = new_id();
        metadata
            .acquire_upload_writer(upload_id, expected_offset, &writer_token, lease_secs)
            .await?;

        let stop_heartbeat = CancellationToken::new();
        let interval_secs = u64::try_from((lease_secs / 3).max(1)).unwrap_or(1);
        let hb_meta = Arc::clone(&metadata);
        let hb_upload_id = upload_id.to_owned();
        let hb_token = writer_token.clone();
        let hb_stop = stop_heartbeat.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                tokio::select! {
                    biased;
                    _ = hb_stop.cancelled() => break,
                    _ = ticker.tick() => {
                        match hb_meta.renew_upload_writer(&hb_upload_id, &hb_token, lease_secs).await {
                            Ok(()) => {}
                            Err(CoreError::Conflict(_) | CoreError::NotFound(_)) => break,
                            Err(err) => {
                                tracing::warn!(
                                    upload_id = %hb_upload_id,
                                    error = %err,
                                    "failed to renew upload writer lease heartbeat"
                                );
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            metadata,
            upload_id: upload_id.to_owned(),
            writer_token,
            released: false,
            stop_heartbeat,
        })
    }

    pub(super) fn token(&self) -> &str {
        &self.writer_token
    }

    pub(super) fn mark_released(&mut self) {
        self.released = true;
        self.stop_heartbeat.cancel();
    }

    pub(super) async fn release(&mut self) {
        self.stop_heartbeat.cancel();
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
        self.stop_heartbeat.cancel();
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

pub(super) fn writer_lease_secs(state: &AppState) -> i64 {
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

pub(super) fn max_chunk_duration(state: &AppState) -> Duration {
    let secs = state
        .config
        .server
        .chunk_idle_timeout_secs
        .saturating_mul(10)
        .max(MIN_CHUNK_DEADLINE_SECS);
    Duration::from_secs(secs)
}


pub(crate) fn map_stream_read_err(
    err: CoreError,
    exceeded: &AtomicBool,
    timed_out: &AtomicBool,
    exceeded_msg: String,
    timeout_msg: String,
) -> CoreError {
    if exceeded.load(Ordering::Acquire) {
        CoreError::PayloadTooLarge(format!("{exceeded_msg}: {err}"))
    } else if timed_out.load(Ordering::Acquire) {
        CoreError::Timeout(timeout_msg)
    } else {
        err
    }
}


pub(crate) fn bounded_body_reader(
    body: Body,
    max_bytes: u64,
    idle_timeout: Duration,
    max_duration: Duration,
) -> (BoxAsyncRead, Arc<AtomicBool>, Arc<AtomicBool>) {
    let seen = Arc::new(AtomicU64::new(0));
    let exceeded = Arc::new(AtomicBool::new(false));
    let exceeded_flag = Arc::clone(&exceeded);
    let timed_out = Arc::new(AtomicBool::new(false));
    let timed_out_flag = Arc::clone(&timed_out);
    let deadline = tokio::time::Instant::now() + max_duration;

    let stream = Box::pin(futures_util::stream::unfold(
        (
            body.into_data_stream(),
            seen,
            exceeded,
            timed_out,
            max_bytes,
            idle_timeout,
            deadline,
        ),
        |(mut data_stream, seen, exceeded, timed_out, max_bytes, idle_timeout, deadline)| async move {
            let remaining_total = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining_total.is_zero() {
                timed_out.store(true, Ordering::Release);
                return Some((
                    Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "upload chunk request exceeded maximum duration",
                    )),
                    (
                        data_stream,
                        seen,
                        exceeded,
                        timed_out,
                        max_bytes,
                        idle_timeout,
                        deadline,
                    ),
                ));
            }
            let step_timeout = idle_timeout.min(remaining_total);
            match tokio::time::timeout(step_timeout, data_stream.next()).await {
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
                                deadline,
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
                                deadline,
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
                        deadline,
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
                            deadline,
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


fn validate_tus_resumable_required(headers: &HeaderMap) -> Option<Response> {
    match headers.get("tus-resumable").and_then(|v| v.to_str().ok()) {
        Some(v) if v.trim() == TUS_VERSION => None,
        _ => Some(tus_precondition_failed_response()),
    }
}

pub(super) fn validate_tus_resumable_optional(headers: &HeaderMap) -> Option<Response> {
    match headers.get("tus-resumable") {
        None => None,
        Some(val) => match val.to_str() {
            Ok(s) if s.trim() == TUS_VERSION => None,
            _ => Some(tus_precondition_failed_response()),
        },
    }
}

pub(super) fn with_tus_resumable(mut resp: Response) -> Response {
    resp.headers_mut()
        .insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
    resp
}

pub(super) fn tus_precondition_failed_response() -> Response {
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


pub(crate) fn parse_optional_u64_header(
    headers: &HeaderMap,
    name: &str,
) -> Result<Option<u64>, ApiError> {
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


pub(super) fn header_u64(value: u64) -> Result<HeaderValue, ApiError> {
    HeaderValue::from_str(&value.to_string()).map_err(|err| {
        ApiError(CoreError::Validation(format!(
            "invalid header value: {err}"
        )))
    })
}

