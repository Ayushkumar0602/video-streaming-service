//! Stream delivery routes for HLS master/media playlists, DASH manifests, CMAF segments, and thumbnails.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use chrono::Utc;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use stream_core::{
    authorize_tenant_access, AuthMode, CachedManifest, CoreError, ManifestCacheKey, ManifestMode,
    ObjectMeta, ReadyVideoSummary, StorageKeys, TenantScope, VideoStatus,
};

use crate::cache::{BoundedManifestCache, ManifestInflightSlot};
use crate::error::{json_error_response, ApiError};
use crate::manifest::{
    filter_and_rewrite_m3u8, rewrite_media_playlist_m3u8, rewrite_mpd_base_url,
    rewrite_storyboard_vtt,
};
use crate::range::{parse_http_range, RangeError};
use crate::state::{auth_context_from_headers, resolve_storage_with_sync};
use crate::AppState;

const MAX_PROFILES_QUERY_BYTES: usize = 256;
const MAX_PROFILES_QUERY_ITEMS: usize = 16;
const MAX_MANIFEST_BYTES: usize = 16 * 1024 * 1024;

/// Optional query parameters for `GET /streams/{id}/master.m3u8`.
#[derive(Debug, Default, Deserialize)]
pub struct MasterPlaylistQuery {
    pub profiles: Option<String>,
    pub token: Option<String>,
}

/// Optional query parameters for signed playback token auth on stream endpoints.
#[derive(Debug, Default, Deserialize)]
pub struct StreamAuthQuery {
    pub token: Option<String>,
}

#[derive(Debug, Serialize)]
struct ProcessingStatusResponse {
    video_id: String,
    status: VideoStatus,
    progress_pct: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    stage_detail: Option<String>,
}

#[derive(Debug, Clone)]
struct StreamAuth {
    scope: Option<TenantScope>,
    via_token_exp: Option<i64>,
}

#[derive(Debug, Clone)]
struct StreamCachePolicy {
    cache_control: Option<String>,
    vary: &'static str,
}

/// `GET /streams/{id}/master.m3u8` returns the HLS multivariant master playlist or `202` while processing.
pub async fn get_master_m3u8(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<MasterPlaylistQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    let stream_auth =
        authorize_stream_access(&state, &id, &headers, query.token.as_deref()).await?;

    let video = match ensure_video_ready(&state, &id, stream_auth.scope.as_ref()).await? {
        Ok(video) => video,
        Err(early_resp) => return Ok(early_resp),
    };
    let storage = resolve_storage_with_sync(&state, &video.storage_location, None).await?;

    let (profiles_filter, variant_key) = parse_profiles_query(query.profiles.as_deref())?;
    let abr_policy = state.runtime_policy.get().await.abr_player;
    let rewrite_base = manifest_rewrite_base_url_with_policy(
        &state,
        &video.storage_location,
        abr_policy.direct_segment_uris,
    );
    let key = StorageKeys::cmaf_master_hls(&id)?;
    let cache_key = ManifestCacheKey {
        video_id: id.clone(),
        artifact_path: "master.m3u8".to_string(),
        variant_key,
    };
    let policy = manifest_cache_policy(&state, video.manifest_mode, &stream_auth);
    let (resp, status, bytes_served, cache_hit) = serve_cached_or_render_manifest(
        &state,
        &storage,
        &headers,
        video.manifest_mode,
        &policy,
        cache_key,
        &key,
        "application/vnd.apple.mpegurl",
        |raw| {
            Ok(filter_and_rewrite_m3u8(
                raw,
                profiles_filter.as_deref(),
                rewrite_base,
                &id,
            )?)
        },
    )
    .await?;

    log_stream_delivery(
        &id,
        "master.m3u8",
        status,
        "-",
        bytes_served,
        cache_hit,
        started,
    );

    Ok(resp)
}

/// `GET /streams/{id}/manifest.mpd` returns the MPEG-DASH MPD manifest or `202`/`404` when unavailable.
pub async fn get_manifest_mpd(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<StreamAuthQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    let stream_auth =
        authorize_stream_access(&state, &id, &headers, query.token.as_deref()).await?;

    let video = match ensure_video_ready(&state, &id, stream_auth.scope.as_ref()).await? {
        Ok(video) => video,
        Err(early_resp) => return Ok(early_resp),
    };
    let storage = resolve_storage_with_sync(&state, &video.storage_location, None).await?;

    if !video.has_dash {
        return Ok(json_error_response(
            StatusCode::NOT_FOUND,
            "dash_not_available",
            format!("DASH manifest is not available for video '{id}'"),
        ));
    }

    let abr_policy = state.runtime_policy.get().await.abr_player;
    let rewrite_base = manifest_rewrite_base_url_with_policy(
        &state,
        &video.storage_location,
        abr_policy.direct_segment_uris,
    );
    let key = StorageKeys::cmaf_manifest_dash(&id)?;
    let cache_key = ManifestCacheKey {
        video_id: id.clone(),
        artifact_path: "manifest.mpd".to_string(),
        variant_key: String::new(),
    };
    let policy = manifest_cache_policy(&state, video.manifest_mode, &stream_auth);
    let (resp, status, bytes_served, cache_hit) = serve_cached_or_render_manifest(
        &state,
        &storage,
        &headers,
        video.manifest_mode,
        &policy,
        cache_key,
        &key,
        "application/dash+xml",
        |raw| Ok(rewrite_mpd_base_url(raw, rewrite_base, &id)),
    )
    .await?;

    log_stream_delivery(
        &id,
        "manifest.mpd",
        status,
        "-",
        bytes_served,
        cache_hit,
        started,
    );

    Ok(resp)
}

/// `GET /streams/{id}/encryption.key` serves the 16-byte raw AES-128 content key to authorized
/// playback callers (`Cache-Control: private, no-store`).
pub async fn get_encryption_key(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<StreamAuthQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let stream_auth =
        authorize_stream_access(&state, &id, &headers, query.token.as_deref()).await?;

    let _video = match ensure_video_ready(&state, &id, stream_auth.scope.as_ref()).await? {
        Ok(video) => video,
        Err(early_resp) => return Ok(early_resp),
    };

    let policy = state.runtime_policy.get().await;
    let effective_encryption_mode = if policy.media.encryption_mode.trim().is_empty() {
        state.config.transcoder.encryption_mode.as_str()
    } else {
        policy.media.encryption_mode.as_str()
    };
    if !stream_worker::is_aes128_encryption_mode(effective_encryption_mode) {
        return Err(ApiError(CoreError::NotFound(
            "encryption key is not enabled for this stream".into(),
        )));
    }

    let secret =
        stream_worker::resolve_aes128_derivation_secret(&state.config, None).ok_or_else(|| {
            ApiError(CoreError::External(
                "AES-128 encryption key derivation secret not configured".into(),
            ))
        })?;

    let provider = stream_worker::StaticAes128KeyProvider::new(secret)?;
    let raw_key = provider.derive_raw_key(&id);

    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/octet-stream"),
            (header::CACHE_CONTROL, "private, no-store, max-age=0"),
            (header::PRAGMA, "no-cache"),
        ],
        Bytes::copy_from_slice(&raw_key),
    )
        .into_response())
}

/// `GET /streams/{id}/{*path}` streams CMAF playlists, init/media segments, and thumbnails
/// with `ETag` / `If-None-Match` (`304`) and RFC 9110 `Range` support.
pub async fn get_stream_artifact(
    State(state): State<AppState>,
    AxumPath((id, path)): AxumPath<(String, String)>,
    Query(query): Query<StreamAuthQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    let stream_auth =
        authorize_stream_access(&state, &id, &headers, query.token.as_deref()).await?;

    let video = match ensure_video_ready(&state, &id, stream_auth.scope.as_ref()).await? {
        Ok(video) => video,
        Err(early_resp) => return Ok(early_resp),
    };
    let storage = resolve_storage_with_sync(&state, &video.storage_location, None).await?;

    let is_storyboard_vtt = path == "storyboard.vtt" || path == "thumbnails/storyboard.vtt";
    let storage_key = if path == "poster.jpg" || path == "thumbnails/poster.jpg" {
        StorageKeys::poster_thumbnail(&id)?
    } else if is_storyboard_vtt {
        StorageKeys::storyboard_vtt(&id)?
    } else if path == "sprite.jpg" || path == "thumbnails/sprite.jpg" {
        StorageKeys::storyboard_sprite(&id)?
    } else {
        StorageKeys::cmaf_file(&id, &path)?
    };

    let abr_policy = state.runtime_policy.get().await.abr_player;
    let rewrite_base = manifest_rewrite_base_url_with_policy(
        &state,
        &video.storage_location,
        abr_policy.direct_segment_uris,
    );

    if is_m3u8_path(&path) {
        let rel_dir = Path::new(&path)
            .parent()
            .and_then(|p| p.to_str())
            .unwrap_or("");
        let cache_key = ManifestCacheKey {
            video_id: id.clone(),
            artifact_path: path.clone(),
            variant_key: String::new(),
        };
        let policy = manifest_cache_policy(&state, video.manifest_mode, &stream_auth);
        let (resp, status, bytes_served, cache_hit) = serve_cached_or_render_manifest(
            &state,
            &storage,
            &headers,
            video.manifest_mode,
            &policy,
            cache_key,
            &storage_key,
            "application/vnd.apple.mpegurl",
            |raw| Ok(rewrite_media_playlist_m3u8(raw, rewrite_base, &id, rel_dir)),
        )
        .await?;

        log_stream_delivery(&id, &path, status, "-", bytes_served, cache_hit, started);
        return Ok(resp);
    }

    if is_storyboard_vtt {
        let cache_key = ManifestCacheKey {
            video_id: id.clone(),
            artifact_path: "storyboard.vtt".to_string(),
            variant_key: String::new(),
        };
        let policy = manifest_cache_policy(&state, video.manifest_mode, &stream_auth);
        let (resp, status, bytes_served, cache_hit) = serve_cached_or_render_manifest(
            &state,
            &storage,
            &headers,
            video.manifest_mode,
            &policy,
            cache_key,
            &storage_key,
            "text/vtt; charset=utf-8",
            |raw| Ok(rewrite_storyboard_vtt(raw, rewrite_base, &id)),
        )
        .await?;

        log_stream_delivery(&id, &path, status, "-", bytes_served, cache_hit, started);
        return Ok(resp);
    }

    let range_label = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("-");

    if state.config.storage.redirect_segments_to_public_url
        && !is_manifest_or_vtt_path(&path)
        && state.config.storage.edge_signing_mode != stream_core::EdgeSigningMode::None
    {
        let ttl = state.config.storage.signed_url_ttl_secs;
        let redirect_target: Option<(String, bool)> = if state.config.storage.edge_signing_mode
            == stream_core::EdgeSigningMode::PresignedGet
        {
            storage
                .presign_get_for_edge(&storage_key, ttl)
                .await?
                .map(|url| (url, true))
        } else if let Some(raw_url) = storage.public_url(&storage_key) {
            let signed_url = state.url_signer.sign_url(&raw_url, ttl).await?;
            Some((signed_url, state.url_signer.is_per_request_signed()))
        } else {
            storage
                .presign_get_for_edge(&storage_key, ttl)
                .await?
                .map(|url| (url, true))
        };

        if let Some((signed_url, per_request_signed)) = redirect_target {
            let location = HeaderValue::from_str(&signed_url).map_err(|err| {
                ApiError(CoreError::External(format!(
                    "invalid signed redirect URL header: {err}"
                )))
            })?;
            let policy = redirect_cache_policy(&state, &stream_auth);
            let mut resp_headers = HeaderMap::new();
            resp_headers.insert(header::LOCATION, location);
            if per_request_signed {
                resp_headers.insert(
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("private, no-store"),
                );
            } else if let Some(cc) = policy.cache_control {
                if let Ok(val) = HeaderValue::from_str(&cc) {
                    resp_headers.insert(header::CACHE_CONTROL, val);
                }
            }
            resp_headers.insert(header::VARY, HeaderValue::from_static(policy.vary));

            log_stream_delivery(
                &id,
                &path,
                StatusCode::TEMPORARY_REDIRECT,
                range_label,
                0,
                false,
                started,
            );
            return Ok(
                (StatusCode::TEMPORARY_REDIRECT, resp_headers, Body::empty()).into_response(),
            );
        }
    }

    let meta = match storage.stat(&storage_key).await {
        Ok(meta) => meta,
        Err(err) => {
            record_storage_error_if_unexpected(&state.metrics, "stat", &err);
            return Err(ApiError(err));
        }
    };
    let etag = artifact_etag(&meta);
    let content_type = mime_type_for_path(&path);
    let policy = artifact_cache_policy(&state, &path, &stream_auth);

    if if_none_match_matches(&headers, &etag) {
        let resp_headers = cache_headers(&etag, &policy)?;
        log_stream_delivery(
            &id,
            &path,
            StatusCode::NOT_MODIFIED,
            range_label,
            0,
            true,
            started,
        );
        return Ok((StatusCode::NOT_MODIFIED, resp_headers, Body::empty()).into_response());
    }

    if let Some(range_header) = headers.get(header::RANGE) {
        let range_str = range_header
            .to_str()
            .map_err(|_| ApiError(CoreError::Validation("invalid HTTP Range header".into())))?;

        let (start, end) = match parse_http_range(range_str, meta.size) {
            Ok(bounds) => bounds,
            Err(RangeError::Unsatisfiable) => {
                let mut resp = json_error_response(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "range_not_satisfiable",
                    format!(
                        "requested byte range is not satisfiable for resource size {}",
                        meta.size
                    ),
                );
                if let Ok(val) = HeaderValue::from_str(&format!("bytes */{}", meta.size)) {
                    resp.headers_mut().insert(header::CONTENT_RANGE, val);
                }
                log_stream_delivery(
                    &id,
                    &path,
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    range_str,
                    0,
                    false,
                    started,
                );
                return Ok(resp);
            }
            Err(RangeError::Malformed) => {
                return Err(ApiError(CoreError::Validation(
                    "malformed HTTP Range header".into(),
                )));
            }
        };

        let byte_stream = match storage
            .open_read_known_size(&storage_key, meta.size, Some(start..=end))
            .await
        {
            Ok(stream) => stream,
            Err(err) => {
                record_storage_error_if_unexpected(&state.metrics, "open_read", &err);
                return Err(ApiError(err));
            }
        };
        let metrics = Arc::clone(&state.metrics);
        let body = Body::from_stream(byte_stream.map(move |res| {
            res.map_err(|err| {
                record_storage_error_if_unexpected(&metrics, "read_chunk", &err);
                std::io::Error::other(err.to_string())
            })
        }));
        let content_len = end - start + 1;

        let mut resp_headers = artifact_headers(content_type, content_len, &policy, &etag)?;
        if let Ok(val) = HeaderValue::from_str(&format!("bytes {start}-{end}/{}", meta.size)) {
            resp_headers.insert(header::CONTENT_RANGE, val);
        }

        log_stream_delivery(
            &id,
            &path,
            StatusCode::PARTIAL_CONTENT,
            range_str,
            content_len,
            false,
            started,
        );

        Ok((StatusCode::PARTIAL_CONTENT, resp_headers, body).into_response())
    } else {
        let byte_stream = match storage
            .open_read_known_size(&storage_key, meta.size, None)
            .await
        {
            Ok(stream) => stream,
            Err(err) => {
                record_storage_error_if_unexpected(&state.metrics, "open_read", &err);
                return Err(ApiError(err));
            }
        };
        let metrics = Arc::clone(&state.metrics);
        let body = Body::from_stream(byte_stream.map(move |res| {
            res.map_err(|err| {
                record_storage_error_if_unexpected(&metrics, "read_chunk", &err);
                std::io::Error::other(err.to_string())
            })
        }));
        let resp_headers = artifact_headers(content_type, meta.size, &policy, &etag)?;

        log_stream_delivery(&id, &path, StatusCode::OK, "-", meta.size, false, started);

        Ok((StatusCode::OK, resp_headers, body).into_response())
    }
}

async fn authorize_stream_access(
    state: &AppState,
    video_id: &str,
    headers: &HeaderMap,
    query_token: Option<&str>,
) -> Result<StreamAuth, ApiError> {
    StorageKeys::video_root(video_id)?;

    if state.effective_allow_public_streams() {
        if state.effective_auth_mode() == AuthMode::Disabled && state.auth.is_enforced() {
            let _ = state
                .auth
                .authorize(auth_context_from_headers(headers))
                .await?;
        }
        return Ok(StreamAuth {
            scope: None,
            via_token_exp: None,
        });
    }

    if let Some(raw_token) = query_token.map(str::trim).filter(|s| !s.is_empty()) {
        let exp_unix = state
            .verify_playback_query_token(video_id, raw_token)
            .await?;
        return Ok(StreamAuth {
            scope: None,
            via_token_exp: Some(exp_unix),
        });
    }

    if !state.auth.is_enforced() {
        return Err(ApiError(CoreError::Unauthorized(
            "authentication or signed playback token required".into(),
        )));
    }

    let scope = state
        .auth
        .authorize(auth_context_from_headers(headers))
        .await?;
    if scope.tenant_id.is_none() && !scope.is_admin() {
        return Err(ApiError(CoreError::Unauthorized(
            "authenticated tenant or admin scope required for private stream".into(),
        )));
    }

    Ok(StreamAuth {
        scope: Some(scope),
        via_token_exp: None,
    })
}

async fn ensure_video_ready(
    state: &AppState,
    id: &str,
    scope: Option<&TenantScope>,
) -> Result<Result<Arc<ReadyVideoSummary>, Response>, ApiError> {
    StorageKeys::video_root(id)?;
    if let Some(summary) = state.ready_cache.get(id) {
        state.metrics.record_cache_lookup("ready_status", true);
        if let Some(caller) = scope {
            authorize_tenant_access(
                caller,
                summary.tenant_id.as_deref(),
                &format!("video '{id}'"),
            )?;
        }
        return Ok(Ok(summary));
    }
    state.metrics.record_cache_lookup("ready_status", false);

    let epoch = state.ready_cache.generation(id);
    let video = state.metadata.get_video(id).await?;
    if matches!(video.status, VideoStatus::Deleted | VideoStatus::Deleting) {
        return Err(ApiError(CoreError::NotFound(format!("video '{id}'"))));
    }
    if let Some(caller) = scope {
        authorize_tenant_access(caller, video.tenant_id.as_deref(), &format!("video '{id}'"))?;
    }

    match video.status {
        VideoStatus::Uploading | VideoStatus::Queued | VideoStatus::Processing => {
            let mut headers = HeaderMap::new();
            headers.insert(header::RETRY_AFTER, HeaderValue::from_static("2"));
            let payload = ProcessingStatusResponse {
                video_id: video.id,
                status: video.status,
                progress_pct: video.progress_pct,
                stage_detail: video.stage_detail,
            };
            Ok(Err(
                (StatusCode::ACCEPTED, headers, Json(payload)).into_response()
            ))
        }
        VideoStatus::Deleted | VideoStatus::Deleting => {
            Err(ApiError(CoreError::NotFound(format!("video '{id}'"))))
        }
        VideoStatus::Failed => {
            let message = video
                .error_message
                .unwrap_or_else(|| "video processing failed".to_string());
            Ok(Err(json_error_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "processing_failed",
                message,
            )))
        }
        VideoStatus::Ready => {
            let summary = Arc::new(ReadyVideoSummary {
                tenant_id: video.tenant_id,
                manifest_mode: video.manifest_mode,
                has_dash: video.has_dash,
                storage_location: if video.storage_location.trim().is_empty() {
                    "local".to_string()
                } else {
                    video.storage_location
                },
            });
            if video.manifest_mode == ManifestMode::Vod {
                state
                    .ready_cache
                    .put_if_unchanged(id, Arc::clone(&summary), epoch);
            }
            Ok(Ok(summary))
        }
    }
}

fn record_storage_error_if_unexpected(
    metrics: &Arc<dyn stream_core::MetricsRecorder>,
    op: &str,
    err: &CoreError,
) {
    if !matches!(err, CoreError::NotFound(_)) {
        metrics.record_storage_error(op);
    }
}

async fn read_storage_utf8(
    state: &AppState,
    storage: &Arc<dyn stream_core::StorageBackend>,
    key: &str,
) -> Result<String, ApiError> {
    let meta = match storage.stat(key).await {
        Ok(meta) => meta,
        Err(err) => {
            record_storage_error_if_unexpected(&state.metrics, "stat", &err);
            return Err(ApiError(err));
        }
    };
    if meta.size > MAX_MANIFEST_BYTES as u64 {
        return Err(ApiError(CoreError::PayloadTooLarge(format!(
            "manifest '{key}' size {} exceeds maximum size of {MAX_MANIFEST_BYTES} bytes",
            meta.size
        ))));
    }

    let mut stream = match storage.open_read_known_size(key, meta.size, None).await {
        Ok(stream) => stream,
        Err(err) => {
            record_storage_error_if_unexpected(&state.metrics, "open_read", &err);
            return Err(ApiError(err));
        }
    };
    let mut buf = Vec::with_capacity(meta.size as usize);
    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(err) => {
                record_storage_error_if_unexpected(&state.metrics, "read_chunk", &err);
                return Err(ApiError(err));
            }
        };
        if buf.len().saturating_add(chunk.len()) > MAX_MANIFEST_BYTES {
            return Err(ApiError(CoreError::PayloadTooLarge(format!(
                "manifest '{key}' exceeds maximum size of {MAX_MANIFEST_BYTES} bytes"
            ))));
        }
        buf.extend_from_slice(&chunk);
    }
    String::from_utf8(buf).map_err(|err| {
        ApiError(CoreError::Storage(format!(
            "object '{key}' is not valid UTF-8: {err}"
        )))
    })
}

fn parse_profiles_query(raw: Option<&str>) -> Result<(Option<Vec<String>>, String), ApiError> {
    let Some(raw) = raw else {
        return Ok((None, String::new()));
    };
    if raw.len() > MAX_PROFILES_QUERY_BYTES {
        return Err(ApiError(CoreError::Validation(format!(
            "profiles query exceeds maximum length of {MAX_PROFILES_QUERY_BYTES} bytes"
        ))));
    }

    let raw_items: Vec<&str> = raw.split(',').collect();
    if raw_items.len() > MAX_PROFILES_QUERY_ITEMS {
        return Err(ApiError(CoreError::Validation(format!(
            "profiles query exceeds maximum of {MAX_PROFILES_QUERY_ITEMS} items"
        ))));
    }

    let mut profiles: Vec<String> = raw_items
        .into_iter()
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    profiles.sort();
    profiles.dedup();

    if profiles.is_empty() {
        Ok((None, String::new()))
    } else {
        let variant_key = profiles.join(",");
        Ok((Some(profiles), variant_key))
    }
}

fn private_token_cache_control(exp_unix: i64, intended_ttl: u64) -> String {
    let remaining_secs = (exp_unix - Utc::now().timestamp()).max(0) as u64;
    let capped = remaining_secs.min(intended_ttl);
    if capped == 0 {
        "private, no-store".to_string()
    } else {
        format!("private, max-age={capped}")
    }
}

fn manifest_cache_policy(
    state: &AppState,
    mode: ManifestMode,
    stream_auth: &StreamAuth,
) -> StreamCachePolicy {
    if state.effective_allow_public_streams() {
        let cc = match mode {
            ManifestMode::Vod => "public, max-age=300",
            ManifestMode::LiveSlidingWindow => "no-cache",
        };
        return StreamCachePolicy {
            cache_control: Some(cc.to_string()),
            vary: "Origin",
        };
    }

    match stream_auth.via_token_exp {
        Some(exp_unix) => {
            let cc = match mode {
                ManifestMode::Vod => private_token_cache_control(exp_unix, 300),
                ManifestMode::LiveSlidingWindow => "private, no-cache".to_string(),
            };
            StreamCachePolicy {
                cache_control: Some(cc),
                vary: "Origin",
            }
        }
        None => StreamCachePolicy {
            cache_control: Some("private, no-store".to_string()),
            vary: "Origin, Authorization, X-API-Key",
        },
    }
}

fn artifact_cache_policy(
    state: &AppState,
    path: &str,
    stream_auth: &StreamAuth,
) -> StreamCachePolicy {
    if state.effective_allow_public_streams() {
        return StreamCachePolicy {
            cache_control: cache_control_for_path(path).map(ToOwned::to_owned),
            vary: "Origin",
        };
    }

    match stream_auth.via_token_exp {
        Some(exp_unix) => {
            let cc = match intended_ttl_for_path(path) {
                Some(intended_ttl) => private_token_cache_control(exp_unix, intended_ttl),
                None => "private, no-store".to_string(),
            };
            StreamCachePolicy {
                cache_control: Some(cc),
                vary: "Origin",
            }
        }
        None => StreamCachePolicy {
            cache_control: Some("private, no-store".to_string()),
            vary: "Origin, Authorization, X-API-Key",
        },
    }
}

fn redirect_cache_policy(state: &AppState, stream_auth: &StreamAuth) -> StreamCachePolicy {
    if state.effective_allow_public_streams() {
        return StreamCachePolicy {
            cache_control: Some(redirect_cache_control_str(
                state.config.storage.signed_url_ttl_secs,
            )),
            vary: "Origin",
        };
    }

    match stream_auth.via_token_exp {
        Some(exp_unix) => {
            let intended_ttl = (state.config.storage.signed_url_ttl_secs / 2).min(60);
            StreamCachePolicy {
                cache_control: Some(private_token_cache_control(exp_unix, intended_ttl)),
                vary: "Origin",
            }
        }
        None => StreamCachePolicy {
            cache_control: Some("private, no-store".to_string()),
            vary: "Origin, Authorization, X-API-Key",
        },
    }
}

fn fnv1a_64_etag(bytes: &[u8]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("\"{hash:016x}\"")
}

fn artifact_etag(meta: &ObjectMeta) -> String {
    if let Some(raw) = meta
        .etag
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if raw.starts_with('"') && raw.ends_with('"') && raw.len() >= 2 {
            return raw.to_string();
        }
        if raw.starts_with("W/\"") && raw.ends_with('"') && raw.len() >= 4 {
            return raw.to_string();
        }
        let escaped = raw.replace('"', "");
        return format!("\"{escaped}\"");
    }

    let mtime_nanos: i128 = meta
        .last_modified
        .map(|ts| {
            i128::from(ts.timestamp()) * 1_000_000_000 + i128::from(ts.timestamp_subsec_nanos())
        })
        .unwrap_or(0);
    format!("\"{:x}-{:x}\"", meta.size, mtime_nanos as u128)
}

fn strip_weak_prefix(tag: &str) -> &str {
    let trimmed = tag.trim();
    trimmed
        .strip_prefix("W/")
        .or_else(|| trimmed.strip_prefix("w/"))
        .unwrap_or(trimmed)
}

fn if_none_match_matches(headers: &HeaderMap, current_etag: &str) -> bool {
    let current = strip_weak_prefix(current_etag);
    for value in headers.get_all(header::IF_NONE_MATCH) {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        for part in raw.split(',') {
            let candidate = part.trim();
            if candidate.is_empty() {
                continue;
            }
            if candidate == "*" || strip_weak_prefix(candidate) == current {
                return true;
            }
        }
    }
    false
}

fn cache_headers(etag: &str, policy: &StreamCachePolicy) -> Result<HeaderMap, ApiError> {
    let mut headers = HeaderMap::new();
    let etag_val = HeaderValue::from_str(etag)
        .map_err(|err| ApiError(CoreError::Storage(format!("invalid etag header: {err}"))))?;
    headers.insert(header::ETAG, etag_val);
    headers.insert(header::VARY, HeaderValue::from_static(policy.vary));
    if let Some(cc) = &policy.cache_control {
        let cc_val = HeaderValue::from_str(cc).map_err(|err| {
            ApiError(CoreError::Storage(format!(
                "invalid cache-control header: {err}"
            )))
        })?;
        headers.insert(header::CACHE_CONTROL, cc_val);
    }
    Ok(headers)
}

struct ArcStrBytes(Arc<str>);

impl AsRef<[u8]> for ArcStrBytes {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

#[allow(clippy::too_many_arguments)]
async fn serve_cached_or_render_manifest<F>(
    state: &AppState,
    storage: &Arc<dyn stream_core::StorageBackend>,
    req_headers: &HeaderMap,
    manifest_mode: ManifestMode,
    policy: &StreamCachePolicy,
    cache_key: ManifestCacheKey,
    storage_key: &str,
    content_type: &'static str,
    render: F,
) -> Result<(Response, StatusCode, u64, bool), ApiError>
where
    F: FnOnce(&str) -> Result<String, ApiError>,
{
    let use_cache = manifest_mode == ManifestMode::Vod;
    let mut inflight_leader = None;

    if use_cache {
        if let Some(cached) = state.manifest_cache.get(&cache_key) {
            state.metrics.record_cache_lookup("manifest", true);
            let (resp, status, bytes_served) =
                cached_manifest_response(req_headers, &cached, policy)?;
            return Ok((resp, status, bytes_served, true));
        }

        if let Some(bounded) = state
            .manifest_cache
            .as_any()
            .and_then(|a| a.downcast_ref::<BoundedManifestCache>())
        {
            match bounded.try_begin_or_subscribe(&cache_key) {
                ManifestInflightSlot::Follower(mut rx) => loop {
                    if let Some(res) = rx.borrow().clone() {
                        match res {
                            Ok(cached) => {
                                state.metrics.record_cache_lookup("manifest", true);
                                state.metrics.record_manifest_singleflight_coalesced();
                                let (resp, status, bytes_served) =
                                    cached_manifest_response(req_headers, &cached, policy)?;
                                return Ok((resp, status, bytes_served, true));
                            }
                            Err(msg) => return Err(ApiError(CoreError::Storage(msg))),
                        }
                    }
                    if rx.changed().await.is_err() {
                        break;
                    }
                },
                ManifestInflightSlot::Leader(guard) => {
                    // Re-check cache once after winning leadership to eliminate TOCTOU race.
                    if let Some(cached) = state.manifest_cache.get(&cache_key) {
                        state.metrics.record_cache_lookup("manifest", true);
                        guard.finish(Ok(cached.clone()));
                        let (resp, status, bytes_served) =
                            cached_manifest_response(req_headers, &cached, policy)?;
                        return Ok((resp, status, bytes_served, true));
                    }
                    inflight_leader = Some(guard);
                }
            }
        }
        state.metrics.record_cache_lookup("manifest", false);
    }

    let manifest_epoch = state.manifest_cache.generation(&cache_key.video_id);
    let raw = match read_storage_utf8(state, storage, storage_key).await {
        Ok(raw) => raw,
        Err(err) => {
            if let Some(guard) = inflight_leader {
                guard.finish(Err(err.0.to_string()));
            }
            return Err(err);
        }
    };
    let body = match render(&raw) {
        Ok(body) => body,
        Err(err) => {
            if let Some(guard) = inflight_leader {
                guard.finish(Err(err.0.to_string()));
            }
            return Err(err);
        }
    };
    let etag = fnv1a_64_etag(body.as_bytes());
    let cached = CachedManifest {
        body: Arc::from(body),
        etag,
        content_type,
        manifest_mode,
    };

    if use_cache {
        state
            .manifest_cache
            .put_if_unchanged(cache_key, cached.clone(), manifest_epoch);
    }
    if let Some(guard) = inflight_leader {
        guard.finish(Ok(cached.clone()));
    }

    let (resp, status, bytes_served) = cached_manifest_response(req_headers, &cached, policy)?;
    Ok((resp, status, bytes_served, false))
}

fn cached_manifest_response(
    req_headers: &HeaderMap,
    cached: &CachedManifest,
    policy: &StreamCachePolicy,
) -> Result<(Response, StatusCode, u64), ApiError> {
    let mut headers = cache_headers(&cached.etag, policy)?;
    if if_none_match_matches(req_headers, &cached.etag) {
        return Ok((
            (StatusCode::NOT_MODIFIED, headers, Body::empty()).into_response(),
            StatusCode::NOT_MODIFIED,
            0,
        ));
    }

    let bytes_served = cached.body.len() as u64;
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(cached.content_type),
    );
    let body = Body::from(Bytes::from_owner(ArcStrBytes(Arc::clone(&cached.body))));
    Ok((
        (StatusCode::OK, headers, body).into_response(),
        StatusCode::OK,
        bytes_served,
    ))
}

fn artifact_headers(
    content_type: &'static str,
    content_length: u64,
    policy: &StreamCachePolicy,
    etag: &str,
) -> Result<HeaderMap, ApiError> {
    let mut headers = cache_headers(etag, policy)?;
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    let len_header = HeaderValue::from_str(&content_length.to_string()).map_err(|err| {
        ApiError(CoreError::Storage(format!(
            "invalid content-length header: {err}"
        )))
    })?;
    headers.insert(header::CONTENT_LENGTH, len_header);
    Ok(headers)
}

fn log_stream_delivery(
    video_id: &str,
    path: &str,
    status: StatusCode,
    range: &str,
    bytes_served: u64,
    cache_hit: bool,
    started: Instant,
) {
    let elapsed_ms = started.elapsed().as_millis() as u64;
    tracing::info!(
        video_id = %video_id,
        path = %path,
        status = status.as_u16(),
        range = %range,
        bytes_served,
        cache_hit,
        elapsed_ms,
        "stream delivery"
    );
}

fn normalized_public_base_url(state: &AppState) -> Option<&str> {
    state
        .config
        .storage
        .public_base_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// `GET /v1/videos/{id}/abr-config` returns the active YouTube-grade ABR player policy
/// and rendition ladder metadata for `id` (respecting stream auth & tenant isolation).
pub async fn get_video_abr_config(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<StreamAuthQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let stream_auth =
        authorize_stream_access(&state, &id, &headers, query.token.as_deref()).await?;
    StorageKeys::video_root(&id)?;
    let video = state.metadata.get_video(&id).await?;
    if matches!(video.status, VideoStatus::Deleted | VideoStatus::Deleting) {
        return Err(ApiError(CoreError::NotFound(format!("video '{id}'"))));
    }
    if let Some(caller) = stream_auth.scope.as_ref() {
        authorize_tenant_access(caller, video.tenant_id.as_deref(), &format!("video '{id}'"))?;
    }
    let abr = state.runtime_policy.get().await.abr_player;
    let renditions = state
        .metadata
        .get_renditions(&id)
        .await
        .unwrap_or_default();
    let mut ladder: Vec<serde_json::Value> = renditions
        .into_iter()
        .map(|r| {
            serde_json::json!({
                "profile_name": r.profile_name,
                "width": r.width,
                "height": r.height,
                "bitrate_kbps": r.bitrate_kbps,
            })
        })
        .collect();
    ladder.sort_by_key(|v| v["bitrate_kbps"].as_u64().unwrap_or(0));

    let payload = serde_json::json!({
        "video_id": id,
        "strategy": abr.strategy,
        "default_bandwidth_bps": abr.default_bandwidth_bps,
        "min_payload_sample_bytes": abr.min_payload_sample_bytes,
        "min_buffer_secs": abr.min_buffer_secs,
        "max_buffer_secs": abr.max_buffer_secs,
        "direct_segment_uris": abr.direct_segment_uris,
        "renditions": ladder,
    });
    Ok((
        StatusCode::OK,
        [(header::CACHE_CONTROL, "private, max-age=30")],
        axum::Json(payload),
    )
        .into_response())
}

fn manifest_rewrite_base_url_with_policy<'a>(
    state: &'a AppState,
    storage_location: &str,
    direct_segment_uris: bool,
) -> Option<&'a str> {
    let can_direct_override = direct_segment_uris
        && !state.url_signer.is_per_request_signed()
        && state.config.storage.edge_signing_mode != stream_core::EdgeSigningMode::PresignedGet;
    if (state.config.storage.redirect_segments_to_public_url && !can_direct_override)
        || !storage_location.eq_ignore_ascii_case(state.config.storage.backend.as_str())
    {
        None
    } else {
        normalized_public_base_url(state)
    }
}

#[allow(dead_code)]
fn manifest_rewrite_base_url<'a>(state: &'a AppState, storage_location: &str) -> Option<&'a str> {
    manifest_rewrite_base_url_with_policy(state, storage_location, false)
}

fn path_extension(path: &str) -> Option<&str> {
    Path::new(path).extension().and_then(|e| e.to_str())
}

fn is_m3u8_path(path: &str) -> bool {
    path_extension(path).is_some_and(|e| e.eq_ignore_ascii_case("m3u8"))
}

fn is_manifest_or_vtt_path(path: &str) -> bool {
    path_extension(path).is_some_and(|e| {
        e.eq_ignore_ascii_case("m3u8")
            || e.eq_ignore_ascii_case("mpd")
            || e.eq_ignore_ascii_case("vtt")
    })
}

fn redirect_cache_control_str(ttl_secs: u64) -> String {
    let max_age = (ttl_secs / 2).min(60);
    if max_age == 0 {
        "no-store".to_string()
    } else {
        format!("private, max-age={max_age}")
    }
}

fn mime_type_for_path(path: &str) -> &'static str {
    let Some(ext) = path_extension(path) else {
        return "application/octet-stream";
    };
    if ext.eq_ignore_ascii_case("m3u8") {
        "application/vnd.apple.mpegurl"
    } else if ext.eq_ignore_ascii_case("mpd") {
        "application/dash+xml"
    } else if ext.eq_ignore_ascii_case("vtt") {
        "text/vtt; charset=utf-8"
    } else if ext.eq_ignore_ascii_case("m4s") {
        "video/iso.segment"
    } else if ext.eq_ignore_ascii_case("ts") {
        "video/mp2t"
    } else if ext.eq_ignore_ascii_case("mp4") {
        "video/mp4"
    } else if ext.eq_ignore_ascii_case("jpg") || ext.eq_ignore_ascii_case("jpeg") {
        "image/jpeg"
    } else {
        "application/octet-stream"
    }
}

fn intended_ttl_for_path(path: &str) -> Option<u64> {
    let ext = path_extension(path)?;
    if ext.eq_ignore_ascii_case("m4s")
        || ext.eq_ignore_ascii_case("mp4")
        || ext.eq_ignore_ascii_case("ts")
    {
        Some(31_536_000)
    } else if ext.eq_ignore_ascii_case("m3u8")
        || ext.eq_ignore_ascii_case("mpd")
        || ext.eq_ignore_ascii_case("vtt")
        || ext.eq_ignore_ascii_case("jpg")
        || ext.eq_ignore_ascii_case("jpeg")
    {
        Some(300)
    } else {
        None
    }
}

fn cache_control_for_path(path: &str) -> Option<&'static str> {
    let ext = path_extension(path)?;
    if ext.eq_ignore_ascii_case("m4s")
        || ext.eq_ignore_ascii_case("mp4")
        || ext.eq_ignore_ascii_case("ts")
    {
        Some("public, max-age=31536000, immutable")
    } else if ext.eq_ignore_ascii_case("m3u8")
        || ext.eq_ignore_ascii_case("mpd")
        || ext.eq_ignore_ascii_case("vtt")
        || ext.eq_ignore_ascii_case("jpg")
        || ext.eq_ignore_ascii_case("jpeg")
    {
        Some("public, max-age=300")
    } else {
        None
    }
}
