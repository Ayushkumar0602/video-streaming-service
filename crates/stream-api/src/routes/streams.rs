//! Stream delivery routes for HLS master/media playlists, DASH manifests, CMAF segments, and thumbnails.

use std::path::Path;
use std::time::Instant;

use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use stream_core::{CoreError, ManifestMode, ObjectMeta, StorageKeys, VideoAsset, VideoStatus};

use crate::error::{json_error_response, ApiError};
use crate::manifest::{filter_and_rewrite_m3u8, rewrite_media_playlist_m3u8, rewrite_mpd_base_url};
use crate::range::{parse_http_range, RangeError};
use crate::state::auth_context_from_headers;
use crate::AppState;

/// Optional query parameters for `GET /streams/{id}/master.m3u8`.
#[derive(Debug, Default, Deserialize)]
pub struct MasterPlaylistQuery {
    pub profiles: Option<String>,
}

#[derive(Debug, Serialize)]
struct ProcessingStatusResponse {
    video_id: String,
    status: VideoStatus,
    progress_pct: u8,
}

/// `GET /streams/{id}/master.m3u8` returns the HLS multivariant master playlist or `202` while processing.
pub async fn get_master_m3u8(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<MasterPlaylistQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    state
        .auth
        .authorize(auth_context_from_headers(&headers))
        .await?;

    let video = match ensure_video_ready(&state, &id).await? {
        Ok(video) => video,
        Err(early_resp) => return Ok(early_resp),
    };

    let profiles_filter = parse_profiles_query(query.profiles.as_deref());
    let key = StorageKeys::cmaf_master_hls(&id)?;
    let raw = read_storage_utf8(&state, &key).await?;
    let body = filter_and_rewrite_m3u8(
        &raw,
        profiles_filter.as_deref(),
        state.config.storage.public_base_url.as_deref(),
        &id,
    )?;

    let cache_control = manifest_cache_control(video.manifest_mode);
    let (resp, status, bytes_served, is_304) = manifest_response(
        &headers,
        "application/vnd.apple.mpegurl",
        cache_control,
        body,
    )?;

    log_stream_delivery(
        &id,
        "master.m3u8",
        status,
        "-",
        bytes_served,
        is_304,
        started,
    );

    Ok(resp)
}

/// `GET /streams/{id}/manifest.mpd` returns the MPEG-DASH MPD manifest or `202`/`404` when unavailable.
pub async fn get_manifest_mpd(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    state
        .auth
        .authorize(auth_context_from_headers(&headers))
        .await?;

    let video = match ensure_video_ready(&state, &id).await? {
        Ok(video) => video,
        Err(early_resp) => return Ok(early_resp),
    };

    if !video.has_dash {
        return Ok(json_error_response(
            StatusCode::NOT_FOUND,
            "dash_not_available",
            format!("DASH manifest is not available for video '{id}'"),
        ));
    }

    let key = StorageKeys::cmaf_manifest_dash(&id)?;
    let raw = read_storage_utf8(&state, &key).await?;
    let body = rewrite_mpd_base_url(&raw, state.config.storage.public_base_url.as_deref(), &id);

    let cache_control = manifest_cache_control(video.manifest_mode);
    let (resp, status, bytes_served, is_304) =
        manifest_response(&headers, "application/dash+xml", cache_control, body)?;

    log_stream_delivery(
        &id,
        "manifest.mpd",
        status,
        "-",
        bytes_served,
        is_304,
        started,
    );

    Ok(resp)
}

/// `GET /streams/{id}/{*path}` streams CMAF playlists, init/media segments, and poster thumbnails
/// with `ETag` / `If-None-Match` (`304`) and RFC 9110 `Range` support.
pub async fn get_stream_artifact(
    State(state): State<AppState>,
    AxumPath((id, path)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    state
        .auth
        .authorize(auth_context_from_headers(&headers))
        .await?;

    let video = match ensure_video_ready(&state, &id).await? {
        Ok(video) => video,
        Err(early_resp) => return Ok(early_resp),
    };

    let storage_key = if path == "poster.jpg" || path == "thumbnails/poster.jpg" {
        StorageKeys::poster_thumbnail(&id)?
    } else {
        StorageKeys::cmaf_file(&id, &path)?
    };

    let public_base_url = state
        .config
        .storage
        .public_base_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if is_m3u8_path(&path) {
        let raw = read_storage_utf8(&state, &storage_key).await?;
        let rel_dir = Path::new(&path)
            .parent()
            .and_then(|p| p.to_str())
            .unwrap_or("");
        let body = rewrite_media_playlist_m3u8(&raw, public_base_url, &id, rel_dir);
        let cache_control = manifest_cache_control(video.manifest_mode);
        let (resp, status, bytes_served, is_304) = manifest_response(
            &headers,
            "application/vnd.apple.mpegurl",
            cache_control,
            body,
        )?;

        log_stream_delivery(&id, &path, status, "-", bytes_served, is_304, started);
        return Ok(resp);
    }

    let meta = state.storage.stat(&storage_key).await?;
    let etag = artifact_etag(&meta);
    let content_type = mime_type_for_path(&path);
    let cache_control = cache_control_for_path(&path);
    let range_label = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("-");

    if if_none_match_matches(&headers, &etag) {
        let resp_headers = cache_headers(&etag, cache_control)?;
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

        let byte_stream = state
            .storage
            .open_read(&storage_key, Some(start..=end))
            .await?;
        let body = Body::from_stream(
            byte_stream.map(|res| res.map_err(|err| std::io::Error::other(err.to_string()))),
        );
        let content_len = end - start + 1;

        let mut resp_headers = artifact_headers(content_type, content_len, cache_control, &etag)?;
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
        let byte_stream = state.storage.open_read(&storage_key, None).await?;
        let body = Body::from_stream(
            byte_stream.map(|res| res.map_err(|err| std::io::Error::other(err.to_string()))),
        );
        let resp_headers = artifact_headers(content_type, meta.size, cache_control, &etag)?;

        log_stream_delivery(&id, &path, StatusCode::OK, "-", meta.size, false, started);

        Ok((StatusCode::OK, resp_headers, body).into_response())
    }
}

async fn ensure_video_ready(
    state: &AppState,
    id: &str,
) -> Result<Result<VideoAsset, Response>, ApiError> {
    StorageKeys::video_root(id)?;
    let video = state.metadata.get_video(id).await?;
    match video.status {
        VideoStatus::Uploading | VideoStatus::Queued | VideoStatus::Processing => {
            let mut headers = HeaderMap::new();
            headers.insert(header::RETRY_AFTER, HeaderValue::from_static("2"));
            let payload = ProcessingStatusResponse {
                video_id: video.id,
                status: video.status,
                progress_pct: video.progress_pct,
            };
            Ok(Err(
                (StatusCode::ACCEPTED, headers, Json(payload)).into_response()
            ))
        }
        VideoStatus::Deleted => Err(ApiError(CoreError::NotFound(format!("video '{id}'")))),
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
        VideoStatus::Ready => Ok(Ok(video)),
    }
}

async fn read_storage_utf8(state: &AppState, key: &str) -> Result<String, ApiError> {
    let mut stream = state.storage.open_read(key, None).await?;
    let mut buf = Vec::new();
    while let Some(chunk) = stream.next().await {
        buf.extend_from_slice(&chunk?);
    }
    String::from_utf8(buf).map_err(|err| {
        ApiError(CoreError::Storage(format!(
            "object '{key}' is not valid UTF-8: {err}"
        )))
    })
}

fn parse_profiles_query(raw: Option<&str>) -> Option<Vec<String>> {
    raw.and_then(|s| {
        let profiles: Vec<String> = s
            .split(',')
            .map(str::trim)
            .filter(|part| !part.is_empty())
            .map(ToOwned::to_owned)
            .collect();
        (!profiles.is_empty()).then_some(profiles)
    })
}

fn manifest_cache_control(mode: ManifestMode) -> &'static str {
    match mode {
        ManifestMode::Vod => "public, max-age=300",
        ManifestMode::LiveSlidingWindow => "no-cache",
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

fn cache_headers(etag: &str, cache_control: Option<&'static str>) -> Result<HeaderMap, ApiError> {
    let mut headers = HeaderMap::new();
    let etag_val = HeaderValue::from_str(etag)
        .map_err(|err| ApiError(CoreError::Storage(format!("invalid etag header: {err}"))))?;
    headers.insert(header::ETAG, etag_val);
    headers.insert(header::VARY, HeaderValue::from_static("Origin"));
    if let Some(cc) = cache_control {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static(cc));
    }
    Ok(headers)
}

fn manifest_response(
    req_headers: &HeaderMap,
    content_type: &'static str,
    cache_control: &'static str,
    body: String,
) -> Result<(Response, StatusCode, u64, bool), ApiError> {
    let etag = fnv1a_64_etag(body.as_bytes());
    let mut headers = cache_headers(&etag, Some(cache_control))?;
    if if_none_match_matches(req_headers, &etag) {
        return Ok((
            (StatusCode::NOT_MODIFIED, headers, Body::empty()).into_response(),
            StatusCode::NOT_MODIFIED,
            0,
            true,
        ));
    }

    let bytes_served = body.len() as u64;
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    Ok((
        (StatusCode::OK, headers, body).into_response(),
        StatusCode::OK,
        bytes_served,
        false,
    ))
}

fn artifact_headers(
    content_type: &'static str,
    content_length: u64,
    cache_control: Option<&'static str>,
    etag: &str,
) -> Result<HeaderMap, ApiError> {
    let mut headers = cache_headers(etag, cache_control)?;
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

fn is_m3u8_path(path: &str) -> bool {
    Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("m3u8"))
}

fn mime_type_for_path(path: &str) -> &'static str {
    let ext = Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    match ext.as_deref() {
        Some("m3u8") => "application/vnd.apple.mpegurl",
        Some("mpd") => "application/dash+xml",
        Some("m4s") => "video/iso.segment",
        Some("mp4") => "video/mp4",
        Some("jpg") | Some("jpeg") => "image/jpeg",
        _ => "application/octet-stream",
    }
}

fn cache_control_for_path(path: &str) -> Option<&'static str> {
    let ext = Path::new(path)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    match ext.as_deref() {
        Some("m4s") | Some("mp4") => Some("public, max-age=31536000, immutable"),
        Some("m3u8") | Some("mpd") => Some("public, max-age=300"),
        Some("jpg") | Some("jpeg") => Some("public, max-age=300"),
        _ => None,
    }
}
