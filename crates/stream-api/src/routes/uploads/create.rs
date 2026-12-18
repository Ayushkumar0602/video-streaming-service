//! `OPTIONS`/`POST /v1/videos` creation + `PUT /v1/uploads/{id}` direct stream ingest.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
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
use serde::Serialize;
use sha2::{Digest, Sha256};
use stream_core::{
    new_id, validate_webhook_target_url, CoreError, IdempotencyRecord, StorageKeys, TenantScope,
    UploadHandle, UploadResumptionMeta, UploadSession, VideoAsset,
};

use crate::error::ApiError;
use crate::state::{auth_context_from_headers, require_write_access, resolve_storage_with_sync};
use crate::AppState;

use super::finalize::{
    authorize_tus_aware, ensure_video_not_deleted, finalize_and_queue_upload,
    load_active_upload_session, FinalizeStorageAction,
};
use super::multipart::{effective_resumption_enabled, effective_upload_retention_secs};
use super::tus::{
    bounded_body_reader, map_stream_read_err, max_chunk_duration, parse_optional_u64_header,
    validate_tus_resumable_optional, with_tus_resumable, writer_lease_secs, UploadWriterLease,
};
use super::{
    CreateVideoRequest, CreateVideoResponse, PutUploadResponse, UploadStrategyKind,
    MAX_FILENAME_LEN, MAX_TITLE_LEN, MAX_UPLOAD_METADATA_HEADER_BYTES, MAX_UPLOAD_METADATA_PAIRS,
    MAX_WEBHOOK_URL_LEN, TUS_EXTENSIONS, TUS_VERSION,
};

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
    let effective_tenant_id = if !state.auth.is_enforced() || crate::state::is_global_admin(&scope)
    {
        auth_ctx.tenant_hint.or_else(|| scope.tenant_id.clone())
    } else {
        let Some(tid) = scope.tenant_id.clone() else {
            return Err(ApiError(CoreError::Forbidden(
                "authenticated caller without admin role must belong to a tenant".into(),
            )));
        };
        Some(tid)
    };
    if effective_tenant_id.as_deref().map(str::trim) == Some("*") {
        return Err(ApiError(CoreError::Validation(
            "tenant_id '*' is reserved for global quota defaults".into(),
        )));
    }

    let requested_strategy = json_req
        .upload_strategy
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let strategy = parse_upload_strategy(requested_strategy)?;
    let upload_fingerprint = normalize_opt_string(json_req.upload_fingerprint).or_else(|| {
        tus_meta
            .get("fingerprint")
            .and_then(|v| normalize_opt_string(Some(v.clone())))
    });
    if let Some(ref fp) = upload_fingerprint {
        validate_max_len("upload_fingerprint", fp, 256)?;
    }
    let content_type = normalize_opt_string(json_req.content_type).or_else(|| {
        tus_meta
            .get("filetype")
            .and_then(|v| normalize_opt_string(Some(v.clone())))
    });
    let json_size_bytes = json_req.size_bytes;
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
    let profile_upload_mode = state
        .storage_resolver
        .profile_delivery_hints(&storage_location)
        .and_then(|h| h.upload_mode);
    let strategy = if let Some(ref mode) = profile_upload_mode {
        match (requested_strategy, mode.as_str()) {
            (Some(_), "proxy") if strategy != UploadStrategyKind::Tus => {
                return Err(ApiError(CoreError::Validation(format!(
                    "storage profile '{storage_location}' enforces proxy upload_mode; direct presigned uploads are disabled"
                ))));
            }
            (None, "direct_presigned") if !is_tus => UploadStrategyKind::Presigned,
            (None, "multipart_presigned") if !is_tus => UploadStrategyKind::MultipartPresigned,
            _ => strategy,
        }
    } else {
        strategy
    };
    if is_tus && strategy != UploadStrategyKind::Tus {
        return Err(ApiError(CoreError::Validation(format!(
            "upload_strategy '{}' cannot be combined with Tus-Resumable",
            strategy.as_str()
        ))));
    }
    if strategy != UploadStrategyKind::Tus
        && (headers.contains_key("upload-offset") || headers.contains_key("upload-defer-length"))
    {
        return Err(ApiError(CoreError::Validation(format!(
            "upload_strategy '{}' cannot be combined with tus offset or defer-length headers",
            strategy.as_str()
        ))));
    }

    let total_bytes = match strategy {
        UploadStrategyKind::Presigned | UploadStrategyKind::MultipartPresigned => {
            let len = match json_size_bytes {
                Some(sz) => validate_upload_length(sz, state.config.server.max_upload_bytes)?,
                None => {
                    parse_required_upload_length(headers, state.config.server.max_upload_bytes)?
                }
            };
            if len == 0 {
                return Err(ApiError(CoreError::Validation(
                    "size_bytes / Upload-Length must be greater than 0 for presigned uploads"
                        .into(),
                )));
            }
            len
        }
        UploadStrategyKind::Tus if is_tus => match json_size_bytes {
            Some(sz) => validate_upload_length(sz, state.config.server.max_upload_bytes)?,
            None => parse_required_upload_length(headers, state.config.server.max_upload_bytes)?,
        },
        UploadStrategyKind::Tus => match json_size_bytes {
            Some(sz) => validate_upload_length(sz, state.config.server.max_upload_bytes)?,
            None => parse_optional_upload_length(headers, state.config.server.max_upload_bytes)?,
        },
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

    if idempotency_key.is_none() && total_bytes > 0 && effective_resumption_enabled(state).await {
        if let Some(ref fp) = upload_fingerprint {
            let tenant_norm = effective_tenant_id.as_deref().unwrap_or("");
            let now_resume = Utc::now();
            if let Some(existing_session) = state
                .metadata
                .find_resumable_upload(tenant_norm, fp, total_bytes, now_resume)
                .await?
            {
                let res_meta = state
                    .metadata
                    .get_upload_resumption_meta(&existing_session.id)
                    .await?;
                let existing_strategy = res_meta
                    .as_ref()
                    .map(|m| m.upload_strategy.as_str())
                    .unwrap_or("tus")
                    .to_string();
                if existing_strategy == strategy.as_str() {
                    let retention_secs = effective_upload_retention_secs(state).await;
                    let _ = state
                        .metadata
                        .touch_upload_activity(
                            &existing_session.id,
                            now_resume,
                            now_resume + ChronoDuration::seconds(retention_secs),
                        )
                        .await;
                    let existing_video =
                        state.metadata.get_video(&existing_session.video_id).await?;
                    let parts = state
                        .metadata
                        .list_upload_parts(&existing_session.id)
                        .await?;
                    let uploaded_parts: Vec<u32> = parts.iter().map(|p| p.part_number).collect();
                    let multipart_id = res_meta.and_then(|m| m.multipart_upload_id);
                    let (upload_url, parts_url, complete_url, upload_method) =
                        match existing_strategy.as_str() {
                            "multipart_presigned" => (
                                format!("/v1/uploads/{}/parts", existing_session.id),
                                Some(format!("/v1/uploads/{}/parts", existing_session.id)),
                                Some(format!("/v1/uploads/{}/complete", existing_session.id)),
                                "multipart_presigned",
                            ),
                            _ => (
                                format!("/v1/uploads/{}", existing_session.id),
                                None,
                                None,
                                "tus",
                            ),
                        };
                    let mut resp_headers = HeaderMap::new();
                    if let Ok(loc) = HeaderValue::from_str(&upload_url) {
                        resp_headers.insert(header::LOCATION, loc);
                    }
                    if upload_method == "tus" {
                        resp_headers.insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
                    }
                    state
                        .metrics
                        .record_upload_resumed(existing_session.received_bytes);
                    let resume_payload = CreateVideoResponse {
                        video_id: existing_session.video_id,
                        upload_id: existing_session.id,
                        storage_location: existing_video.storage_location,
                        upload_url,
                        upload_method,
                        presigned_put: None,
                        complete_url,
                        resumed: Some(true),
                        upload_offset: Some(existing_session.received_bytes),
                        multipart_upload_id: multipart_id,
                        parts_url,
                        uploaded_parts,
                    };
                    return Ok((StatusCode::OK, resp_headers, Json(resume_payload)).into_response());
                }
            }
        }
    }

    let video_id = new_id();
    let upload_id = new_id();
    let ext = sanitize_extension(filename.as_deref());
    let target_key = StorageKeys::raw_source(&video_id, &ext)?;

    let (handle, presigned_put, multipart_upload_id, effective_strategy) = match strategy {
        UploadStrategyKind::Tus => {
            let handle = upload_storage.init_upload(&upload_id, &target_key).await?;
            (Some(handle), None, None, UploadStrategyKind::Tus)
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
            (None, Some(target), None, UploadStrategyKind::Presigned)
        }
        UploadStrategyKind::MultipartPresigned => {
            match upload_storage
                .init_multipart_upload(&target_key, content_type.as_deref())
                .await?
            {
                Some(mp_id) => (
                    None,
                    None,
                    Some(mp_id),
                    UploadStrategyKind::MultipartPresigned,
                ),
                None => {
                    // Storage backend (e.g. LocalFS) does not support native multipart presigning:
                    // degrade cleanly to resumable chunked TUS without failing client request.
                    let handle = upload_storage.init_upload(&upload_id, &target_key).await?;
                    (Some(handle), None, None, UploadStrategyKind::Tus)
                }
            }
        }
    };

    let now = Utc::now();
    let mut asset = VideoAsset::new_vod(video_id.clone(), title, filename, webhook_url);
    asset.tenant_id = effective_tenant_id.clone();
    asset.storage_location = storage_location.clone();
    asset.source_key = Some(target_key.clone());
    asset.created_at = now;
    asset.updated_at = now;

    let upload_session = UploadSession {
        id: upload_id.clone(),
        video_id: video_id.clone(),
        target_key,
        storage_upload_id: multipart_upload_id
            .clone()
            .or_else(|| handle.as_ref().and_then(|h| h.backend_upload_id.clone())),
        total_bytes,
        received_bytes: 0,
        completed: false,
        created_at: now,
        updated_at: now,
    };

    let mut resp_headers = HeaderMap::new();
    let payload = if let Some(target) = presigned_put {
        let complete_url = format!("/v1/uploads/{upload_id}/complete");
        if let Ok(loc) = HeaderValue::from_str(&complete_url) {
            resp_headers.insert(header::LOCATION, loc);
        }
        CreateVideoResponse {
            video_id,
            upload_id: upload_id.clone(),
            storage_location: storage_location.clone(),
            upload_url: target.url.clone(),
            upload_method: "presigned",
            presigned_put: Some(target),
            complete_url: Some(complete_url),
            resumed: None,
            upload_offset: None,
            multipart_upload_id: None,
            parts_url: None,
            uploaded_parts: Vec::new(),
        }
    } else if let Some(ref mp_id) = multipart_upload_id {
        let parts_url = format!("/v1/uploads/{upload_id}/parts");
        let complete_url = format!("/v1/uploads/{upload_id}/complete");
        if let Ok(loc) = HeaderValue::from_str(&parts_url) {
            resp_headers.insert(header::LOCATION, loc);
        }
        CreateVideoResponse {
            video_id,
            upload_id: upload_id.clone(),
            storage_location: storage_location.clone(),
            upload_url: parts_url.clone(),
            upload_method: "multipart_presigned",
            presigned_put: None,
            complete_url: Some(complete_url),
            resumed: Some(false),
            upload_offset: Some(0),
            multipart_upload_id: Some(mp_id.clone()),
            parts_url: Some(parts_url),
            uploaded_parts: Vec::new(),
        }
    } else {
        let upload_url = format!("/v1/uploads/{upload_id}");
        if let Ok(loc) = HeaderValue::from_str(&upload_url) {
            resp_headers.insert(header::LOCATION, loc);
        }
        resp_headers.insert("tus-resumable", HeaderValue::from_static(TUS_VERSION));
        CreateVideoResponse {
            video_id,
            upload_id: upload_id.clone(),
            storage_location: storage_location.clone(),
            upload_url,
            upload_method: "tus",
            presigned_put: None,
            complete_url: None,
            resumed: None,
            upload_offset: None,
            multipart_upload_id: None,
            parts_url: None,
            uploaded_parts: Vec::new(),
        }
    };

    let retention_secs = effective_upload_retention_secs(state).await;
    let resumption_meta = UploadResumptionMeta {
        upload_id: upload_id.clone(),
        tenant_id: effective_tenant_id,
        upload_fingerprint,
        upload_strategy: effective_strategy.as_str().to_string(),
        multipart_upload_id: multipart_upload_id.clone(),
        last_activity_at: now,
        expires_at: now + ChronoDuration::seconds(retention_secs),
    };

    let abort_staged_upload =
        |h: Option<UploadHandle>, mp_id: Option<String>, target_key: String| {
            let upload_storage = Arc::clone(&upload_storage);
            async move {
                if let Some(ref handle) = h {
                    let _ = upload_storage.abort_upload(handle).await;
                }
                if let Some(ref mp) = mp_id {
                    let _ = upload_storage
                        .abort_multipart_upload_by_key(&target_key, mp)
                        .await;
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
            .check_and_reserve_tenant_quota(&asset, &upload_session, Some(&record))
            .await
        {
            Ok(Some(existing)) => {
                abort_staged_upload(
                    handle,
                    multipart_upload_id,
                    upload_session.target_key.clone(),
                )
                .await;
                return Ok(build_replayed_create_response(&existing, is_tus));
            }
            Ok(None) => {
                let _ = state
                    .metadata
                    .save_upload_resumption_meta(&resumption_meta)
                    .await;
            }
            Err(err) => {
                abort_staged_upload(
                    handle,
                    multipart_upload_id,
                    upload_session.target_key.clone(),
                )
                .await;
                return Err(ApiError(err));
            }
        }
    } else if let Err(err) = state
        .metadata
        .check_and_reserve_tenant_quota(&asset, &upload_session, None)
        .await
    {
        abort_staged_upload(
            handle,
            multipart_upload_id,
            upload_session.target_key.clone(),
        )
        .await;
        return Err(ApiError(err));
    } else {
        let _ = state
            .metadata
            .save_upload_resumption_meta(&resumption_meta)
            .await;
    }

    Ok((StatusCode::CREATED, resp_headers, Json(payload)).into_response())
}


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
    require_write_access(&state, &scope, "upload video body")?;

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
        .record_upload_chunk_with_quota_check(
            &session.id,
            writer_lease.token(),
            0,
            total_written,
            None,
        )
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

fn parse_upload_strategy(raw: Option<&str>) -> Result<UploadStrategyKind, ApiError> {
    let Some(strategy) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(UploadStrategyKind::Tus);
    };
    match strategy {
        "tus" => Ok(UploadStrategyKind::Tus),
        "presigned" => Ok(UploadStrategyKind::Presigned),
        "multipart_presigned" => Ok(UploadStrategyKind::MultipartPresigned),
        other => Err(ApiError(CoreError::Validation(format!(
            "unsupported upload_strategy '{other}'; expected 'tus', 'presigned', or 'multipart_presigned'"
        )))),
    }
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

pub(super) fn validate_upload_length(len: u64, max_upload_bytes: u64) -> Result<u64, ApiError> {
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

pub(super) fn parse_required_u64_header(headers: &HeaderMap, name: &str) -> Result<u64, ApiError> {
    parse_optional_u64_header(headers, name)?.ok_or_else(|| {
        ApiError(CoreError::Validation(format!(
            "missing required header '{name}'"
        )))
    })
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
        upload_strategy: strategy.as_str(),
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
