//! Resumable `tus` v1.0.0 upload and direct `PUT` streaming upload handlers.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Extension, Path as AxumPath, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use bytes::Bytes;
use chrono::{Duration as ChronoDuration, Utc};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use stream_core::{
    enforce_tenant_isolation, new_id, validate_webhook_target_url, BoxAsyncRead,
    ComputeDispatchRequest, CoreError, IdempotencyRecord, MetadataStore, PresignedUploadTarget,
    StorageKeys, TenantScope, UploadHandle, UploadPartRecord, UploadSession, VideoAsset,
    VideoStatus,
};
use tokio_util::io::StreamReader;
use tokio_util::sync::CancellationToken;

use crate::error::{json_error_response, ApiError};
use crate::state::{
    auth_context_from_headers, authorize_request, require_write_access, resolve_storage_with_sync,
};
use crate::AppState;

const TUS_VERSION: &str = "1.0.0";
const TUS_EXTENSIONS: &str = "creation";
const TUS_PATCH_CONTENT_TYPE: &str = "application/offset+octet-stream";
const DEFAULT_JOB_MAX_ATTEMPTS: u32 = 3;
const MAX_TITLE_LEN: usize = 256;
const MAX_FILENAME_LEN: usize = 256;
const MAX_WEBHOOK_URL_LEN: usize = 2048;
const MAX_UPLOAD_METADATA_HEADER_BYTES: usize = 4096;
const MAX_UPLOAD_METADATA_PAIRS: usize = 16;
const MIN_CHUNK_DEADLINE_SECS: u64 = 600;

#[derive(Debug, Default, Deserialize)]
struct CreateVideoRequest {
    title: Option<String>,
    filename: Option<String>,
    webhook_url: Option<String>,
    upload_strategy: Option<String>,
    storage_target: Option<String>,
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
    storage_location: String,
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
    require_write_access(state, &scope, "create upload or video")?;
    let json_req = if body.iter().any(|b| !b.is_ascii_whitespace()) {
        serde_json::from_slice::<CreateVideoRequest>(&body)
            .map_err(|err| ApiError(CoreError::Validation(format!("invalid JSON body: {err}"))))?
    } else {
        CreateVideoRequest::default()
    };

    let tus_meta = match headers.get("upload-metadata") {
        Some(raw) => {
            if raw.as_bytes().len() > MAX_UPLOAD_METADATA_HEADER_BYTES {
                return Err(ApiError(CoreError::Validation(format!(
                    "Upload-Metadata header exceeds maximum length of {MAX_UPLOAD_METADATA_HEADER_BYTES} bytes"
                ))));
            }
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
    if let Some(t) = &title {
        validate_max_len("title", t, MAX_TITLE_LEN)?;
    }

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
    if let Some(f) = &filename {
        validate_max_len("filename", f, MAX_FILENAME_LEN)?;
    }

    let webhook_url = normalize_opt_string(json_req.webhook_url).or_else(|| {
        tus_meta
            .get("webhook_url")
            .and_then(|v| normalize_opt_string(Some(v.clone())))
    });

    if let Some(url) = &webhook_url {
        validate_max_len("webhook_url", url, MAX_WEBHOOK_URL_LEN)?;
        validate_webhook_target_url("webhook_url", url, state.config.webhooks.allow_private_urls)?;
    }

    let auth_ctx = auth_context_from_headers(headers);
    let effective_tenant_id = if !state.auth.is_enforced() || scope.is_admin() {
        auth_ctx.tenant_hint.or_else(|| scope.tenant_id.clone())
    } else {
        let Some(tid) = scope.tenant_id.clone() else {
            return Err(ApiError(CoreError::Forbidden(
                "authenticated caller without admin role must belong to a tenant".into(),
            )));
        };
        Some(tid)
    };

    let strategy = parse_upload_strategy(json_req.upload_strategy.as_deref())?;
    let requested_storage_target = normalize_opt_string(json_req.storage_target)
        .or_else(|| {
            tus_meta
                .get("storage_target")
                .and_then(|v| normalize_opt_string(Some(v.clone())))
        })
        .map(|s| s.to_ascii_lowercase());
    let storage_location = match requested_storage_target.as_deref() {
        Some(target) => {
            if target.is_empty()
                || target.len() > 64
                || !target.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_')
                })
            {
                return Err(ApiError(CoreError::Validation(format!(
                    "invalid storage_target '{target}'; must match [a-z0-9-_]+"
                ))));
            }
            target.to_string()
        }
        None => state
            .storage_resolver
            .default_upload_location_for_tenant(effective_tenant_id.as_deref()),
    };
    let upload_storage =
        resolve_storage_with_sync(state, &storage_location, effective_tenant_id.as_deref()).await?;
    if is_tus && strategy == UploadStrategyKind::Presigned {
        return Err(ApiError(CoreError::Validation(
            "upload_strategy 'presigned' cannot be combined with Tus-Resumable".into(),
        )));
    }
    if strategy == UploadStrategyKind::Presigned
        && (headers.contains_key("upload-offset") || headers.contains_key("upload-defer-length"))
    {
        return Err(ApiError(CoreError::Validation(
            "upload_strategy 'presigned' cannot be combined with tus offset or defer-length headers".into(),
        )));
    }

    let total_bytes = match strategy {
        UploadStrategyKind::Presigned => {
            let len = parse_required_upload_length(headers, state.config.server.max_upload_bytes)?;
            if len == 0 {
                return Err(ApiError(CoreError::Validation(
                    "Upload-Length must be greater than 0 for presigned uploads".into(),
                )));
            }
            len
        }
        UploadStrategyKind::Tus if is_tus => {
            parse_required_upload_length(headers, state.config.server.max_upload_bytes)?
        }
        UploadStrategyKind::Tus => {
            parse_optional_upload_length(headers, state.config.server.max_upload_bytes)?
        }
    };

    let idempotency_key = parse_idempotency_key(headers)?;
    let (tenant_scope_str, request_hash, _idem_guard) = if let Some(ref idem_key) = idempotency_key
    {
        let tenant_scope_str = if let Some(tid) = effective_tenant_id.as_deref() {
            format!("tenant:{tid}")
        } else if let Some(sub) = scope.subject.as_deref() {
            format!("subject:{sub}")
        } else {
            "global".to_string()
        };
        let req_hash = compute_create_video_request_hash(
            title.as_deref(),
            filename.as_deref(),
            webhook_url.as_deref(),
            total_bytes,
            strategy,
            requested_storage_target.as_deref(),
            &tus_meta,
        );
        let guard = state
            .idempotency_locks
            .lock(&tenant_scope_str, idem_key)
            .await;

        if let Some(existing) = state
            .metadata
            .get_idempotency_record(&tenant_scope_str, idem_key)
            .await?
        {
            if existing.request_hash != req_hash {
                return Err(ApiError(CoreError::Conflict(
                    "idempotency key already used with different request parameters".into(),
                )));
            }
            return Ok(build_replayed_create_response(&existing, is_tus));
        }

        (Some(tenant_scope_str), Some(req_hash), Some(guard))
    } else {
        (None, None, None)
    };

    let video_id = new_id();
    let upload_id = new_id();
    let ext = sanitize_extension(filename.as_deref());
    let target_key = StorageKeys::raw_source(&video_id, &ext)?;

    let (handle, presigned_put) = match strategy {
        UploadStrategyKind::Tus => {
            let handle = upload_storage.init_upload(&upload_id, &target_key).await?;
            (Some(handle), None)
        }
        UploadStrategyKind::Presigned => {
            let presigned_key = StorageKeys::upload_presigned(&upload_id)?;
            let ttl = state.config.effective_presigned_ttl_secs();
            let Some(target) = upload_storage.presign_put(&presigned_key, ttl).await? else {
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
    asset.tenant_id = effective_tenant_id;
    asset.storage_location = storage_location.clone();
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
                storage_location: storage_location.clone(),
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
                storage_location: storage_location.clone(),
                upload_url,
                upload_method: "tus",
                presigned_put: None,
                complete_url: None,
            }
        }
    };

    if let (Some(idem_key), Some(tenant_scope_str), Some(req_hash)) =
        (idempotency_key, tenant_scope_str, request_hash)
    {
        let payload_json = serde_json::to_string(&payload).map_err(|err| {
            ApiError(CoreError::External(format!(
                "failed to serialize create video response: {err}"
            )))
        })?;
        let record = IdempotencyRecord {
            tenant_scope: tenant_scope_str,
            idempotency_key: idem_key,
            request_hash: req_hash,
            response_status: StatusCode::CREATED.as_u16(),
            response_body: payload_json,
            created_at: now,
            expires_at: now + ChronoDuration::hours(24),
        };
        match state
            .metadata
            .create_video_idempotent(&asset, &upload_session, &record)
            .await
        {
            Ok(Some(existing)) => {
                if let Some(h) = &handle {
                    let _ = upload_storage.abort_upload(h).await;
                }
                return Ok(build_replayed_create_response(&existing, is_tus));
            }
            Ok(None) => {}
            Err(err) => {
                if let Some(h) = &handle {
                    let _ = upload_storage.abort_upload(h).await;
                }
                return Err(ApiError(err));
            }
        }
    } else if let Err(err) = state.metadata.create_video(&asset, &upload_session).await {
        if let Some(h) = &handle {
            let _ = upload_storage.abort_upload(h).await;
        }
        return Err(ApiError(err));
    }

    Ok((StatusCode::CREATED, resp_headers, Json(payload)).into_response())
}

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

    if video.status == VideoStatus::Queued {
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
pub async fn put_upload(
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

    let (session, video) = load_active_upload_session(&state, &scope, &upload_id, false).await?;
    let storage =
        resolve_storage_with_sync(&state, &video.storage_location, video.tenant_id.as_deref())
            .await?;

    if session.completed || session.received_bytes != 0 {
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
        if session.total_bytes > 0 && content_len != session.total_bytes {
            return Err(ApiError(CoreError::Conflict(format!(
                "Content-Length {content_len} does not match declared Upload-Length {}",
                session.total_bytes
            ))));
        }
    }

    let lease_secs = writer_lease_secs(&state);
    let mut writer_lease =
        UploadWriterLease::acquire(Arc::clone(&state.metadata), &upload_id, 0, lease_secs).await?;

    if let Err(err) = ensure_video_not_deleted(&state, &session, &storage).await {
        let _ = storage.delete_prefix(&session.target_key).await;
        writer_lease.release().await;
        return Err(err);
    }

    let idle_timeout = Duration::from_secs(state.config.server.chunk_idle_timeout_secs.max(1));
    let max_duration = max_chunk_duration(&state);
    let (reader, exceeded, timed_out) =
        bounded_body_reader(body, max_bytes, idle_timeout, max_duration);
    let total_written = match storage.put_stream(&session.target_key, reader).await {
        Ok(n) => n,
        Err(err) => {
            let _ = storage.delete_prefix(&session.target_key).await;
            writer_lease.release().await;
            let mapped = map_stream_read_err(
                err,
                &exceeded,
                &timed_out,
                format!("upload body exceeds max_upload_bytes ({max_bytes})"),
                format!(
                    "upload body read timed out after {}s of inactivity",
                    state.config.server.chunk_idle_timeout_secs
                ),
            );
            return Err(ApiError(mapped));
        }
    };

    if session.total_bytes > 0 && total_written != session.total_bytes {
        let _ = storage.delete_prefix(&session.target_key).await;
        writer_lease.release().await;
        return Err(ApiError(CoreError::Conflict(format!(
            "uploaded size {total_written} does not match declared Upload-Length {}",
            session.total_bytes
        ))));
    }

    if let Err(err) = ensure_video_not_deleted(&state, &session, &storage).await {
        let _ = storage.delete_prefix(&session.target_key).await;
        writer_lease.release().await;
        return Err(err);
    }

    if let Err(err) = state
        .metadata
        .record_upload_chunk(&session.id, writer_lease.token(), 0, total_written, None)
        .await
    {
        let _ = storage.delete_prefix(&session.target_key).await;
        writer_lease.release().await;
        return Err(ApiError(err));
    }

    state.metrics.record_upload_bytes("put", total_written);

    if let Ok(upload_prefix) = StorageKeys::upload_prefix(&session.id) {
        let _ = storage.delete_prefix(&upload_prefix).await;
    }

    finalize_and_queue_upload(
        &state,
        &storage,
        &session,
        &mut writer_lease,
        FinalizeStorageAction::AlreadyAtTarget,
        total_written,
    )
    .await?;

    Ok((
        StatusCode::OK,
        Json(PutUploadResponse {
            video_id: session.video_id,
            status: "queued",
        }),
    )
        .into_response())
}

/// `POST /v1/uploads/{upload_id}/complete` verifies a presigned upload (or retries finalization) and queues transcoding.
pub async fn complete_upload(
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

    // If all declared bytes were already received (e.g. tus final PATCH or presigned copy succeeded
    // before a transient finalize/enqueue error), idempotently finalize/enqueue from existing state.
    if session.received_bytes == session.total_bytes {
        finalize_and_queue_upload(
            &state,
            &storage,
            &session,
            &mut writer_lease,
            FinalizeStorageAction::TusParts(&handle),
            session.received_bytes,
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

struct UploadWriterLease {
    metadata: Arc<dyn MetadataStore>,
    upload_id: String,
    writer_token: String,
    released: bool,
    stop_heartbeat: CancellationToken,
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

    fn token(&self) -> &str {
        &self.writer_token
    }

    fn mark_released(&mut self) {
        self.released = true;
        self.stop_heartbeat.cancel();
    }

    async fn release(&mut self) {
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

fn max_chunk_duration(state: &AppState) -> Duration {
    let secs = state
        .config
        .server
        .chunk_idle_timeout_secs
        .saturating_mul(10)
        .max(MIN_CHUNK_DEADLINE_SECS);
    Duration::from_secs(secs)
}

async fn authorize_tus_aware(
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

async fn load_active_upload_session(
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

async fn ensure_video_not_deleted(
    state: &AppState,
    session: &UploadSession,
    storage: &Arc<dyn stream_core::StorageBackend>,
) -> Result<(), ApiError> {
    let video = state.metadata.get_video(&session.video_id).await?;
    if video.status == VideoStatus::Deleted {
        cleanup_deleted_upload(storage, session).await;
        return Err(ApiError(CoreError::NotFound(format!(
            "upload session '{}'",
            session.id
        ))));
    }
    Ok(())
}

enum FinalizeStorageAction<'a> {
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

async fn finalize_and_queue_upload(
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

async fn finalize_and_queue_upload_inner(
    state: &AppState,
    storage: &Arc<dyn stream_core::StorageBackend>,
    session: &UploadSession,
    writer_lease: &mut UploadWriterLease,
    storage_action: FinalizeStorageAction<'_>,
    final_offset: u64,
) -> Result<(), ApiError> {
    let video = state.metadata.get_video(&session.video_id).await?;
    if video.status == VideoStatus::Deleted {
        cleanup_deleted_upload(storage, session).await;
        return Err(ApiError(CoreError::NotFound(format!(
            "upload session '{}'",
            session.id
        ))));
    }

    let needs_enqueue = if video.status == VideoStatus::Uploading {
        run_finalize_storage_action(
            state,
            storage,
            session,
            writer_lease.token(),
            storage_action,
        )
        .await?;
        ensure_video_not_deleted(state, session, storage).await?;

        match state
            .metadata
            .transition_video_status(&session.video_id, VideoStatus::Queued, Some(0), None)
            .await
        {
            Ok(()) => true,
            Err(CoreError::InvalidState { .. }) => {
                let latest = state.metadata.get_video(&session.video_id).await?;
                if latest.status == VideoStatus::Deleted {
                    cleanup_deleted_upload(storage, session).await;
                    return Err(ApiError(CoreError::NotFound(format!(
                        "video '{}'",
                        session.video_id
                    ))));
                }
                if matches!(
                    latest.status,
                    VideoStatus::Queued | VideoStatus::Processing | VideoStatus::Ready
                ) {
                    false
                } else {
                    return Err(ApiError(CoreError::Conflict(format!(
                        "video '{}' cannot be queued from status '{}'",
                        session.video_id, latest.status
                    ))));
                }
            }
            Err(err) => return Err(ApiError(err)),
        }
    } else if video.status == VideoStatus::Queued && !session.completed {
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
            }
            Err(err) => return Err(ApiError(err)),
        }
        true
    } else {
        return Err(ApiError(CoreError::Conflict(format!(
            "upload '{}' cannot be finalized in video status '{}'",
            session.id, video.status
        ))));
    };

    let enqueued_job_id = if needs_enqueue {
        Some(
            state
                .queue
                .enqueue(&session.video_id, DEFAULT_JOB_MAX_ATTEMPTS)
                .await?,
        )
    } else {
        None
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
            },
        );
    }

    Ok(())
}

fn map_stream_read_err(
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

fn bounded_body_reader(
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
    let mut pair_count = 0usize;
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        pair_count += 1;
        if pair_count > MAX_UPLOAD_METADATA_PAIRS {
            return Err(ApiError(CoreError::Validation(format!(
                "Upload-Metadata exceeds maximum of {MAX_UPLOAD_METADATA_PAIRS} key-value pairs"
            ))));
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

fn validate_max_len(field: &str, value: &str, max_len: usize) -> Result<(), ApiError> {
    if value.chars().count() > max_len {
        return Err(ApiError(CoreError::Validation(format!(
            "{field} exceeds maximum length of {max_len} characters"
        ))));
    }
    Ok(())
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

fn header_u64(value: u64) -> Result<HeaderValue, ApiError> {
    HeaderValue::from_str(&value.to_string()).map_err(|err| {
        ApiError(CoreError::Validation(format!(
            "invalid header value: {err}"
        )))
    })
}

fn parse_idempotency_key(headers: &HeaderMap) -> Result<Option<String>, ApiError> {
    let Some(raw) = headers.get("idempotency-key") else {
        return Ok(None);
    };
    let s = raw
        .to_str()
        .map_err(|_| {
            ApiError(CoreError::Validation(
                "Idempotency-Key header must be valid ASCII".into(),
            ))
        })?
        .trim();
    if s.is_empty() || s.len() > 128 || !s.bytes().all(|b| (0x20..=0x7e).contains(&b)) {
        return Err(ApiError(CoreError::Validation(
            "Idempotency-Key must be 1..=128 printable ASCII characters".into(),
        )));
    }
    Ok(Some(s.to_string()))
}

fn compute_create_video_request_hash(
    title: Option<&str>,
    filename: Option<&str>,
    webhook_url: Option<&str>,
    upload_length: u64,
    strategy: UploadStrategyKind,
    storage_target: Option<&str>,
    tus_meta: &HashMap<String, String>,
) -> String {
    #[derive(Serialize)]
    struct CanonicalCreateRequest<'a> {
        title: Option<&'a str>,
        filename: Option<&'a str>,
        webhook_url: Option<&'a str>,
        upload_length: u64,
        upload_strategy: &'static str,
        #[serde(skip_serializing_if = "Option::is_none")]
        storage_target: Option<&'a str>,
        tus_meta: BTreeMap<&'a str, &'a str>,
    }

    let ordered_meta: BTreeMap<&str, &str> = tus_meta
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let canonical = CanonicalCreateRequest {
        title,
        filename,
        webhook_url,
        upload_length,
        upload_strategy: match strategy {
            UploadStrategyKind::Tus => "tus",
            UploadStrategyKind::Presigned => "presigned",
        },
        storage_target,
        tus_meta: ordered_meta,
    };
    let encoded = serde_json::to_vec(&canonical).unwrap_or_default();
    hex::encode(Sha256::digest(&encoded))
}

fn build_replayed_create_response(record: &IdempotencyRecord, is_tus: bool) -> Response {
    let status = StatusCode::from_u16(record.response_status).unwrap_or(StatusCode::CREATED);
    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    resp_headers.insert("idempotent-replayed", HeaderValue::from_static("true"));

    if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&record.response_body) {
        let loc = parsed
            .get("complete_url")
            .and_then(|v| v.as_str())
            .or_else(|| parsed.get("upload_url").and_then(|v| v.as_str()));
        if let Some(loc_str) = loc {
            if let Ok(val) = HeaderValue::from_str(loc_str) {
                resp_headers.insert(header::LOCATION, val);
            }
        }
        let method_is_tus = parsed
            .get("upload_method")
            .and_then(|v| v.as_str())
            .is_some_and(|m| m == "tus");
        if is_tus || method_is_tus {
            resp_headers.insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
        }
    } else if is_tus {
        resp_headers.insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
    }

    (status, resp_headers, record.response_body.clone()).into_response()
}
