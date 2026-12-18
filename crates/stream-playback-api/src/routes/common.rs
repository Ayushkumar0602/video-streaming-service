//! Stream playback authorization, readiness checks, cache policy headers, and delivery helpers.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use bytes::Bytes;
use chrono::Utc;
use futures_util::stream::StreamExt;
use serde::{Deserialize, Serialize};
use stream_core::{
    authorize_tenant_access, AuthMode, CachedManifest, CoreError, EdgeSigningMode,
    ManifestCacheKey, ManifestMode, ObjectMeta, ReadyVideoSummary, StorageBackend, StorageKeys,
    TenantScope, VideoStatus,
};
use stream_http_core::{
    auth_context_from_headers, json_error_response, ApiError, BoundedManifestCache,
    ManifestInflightSlot, ManifestSingleflightError,
};

use super::signing::EffectiveDeliveryConfig;
use crate::PlaybackState;

pub(crate) const MAX_PROFILES_QUERY_BYTES: usize = 256;
pub(crate) const MAX_PROFILES_QUERY_ITEMS: usize = 16;
pub(crate) const MAX_MANIFEST_BYTES: usize = 16 * 1024 * 1024;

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
pub(crate) struct ProcessingStatusResponse {
    pub(crate) video_id: String,
    pub(crate) status: VideoStatus,
    pub(crate) progress_pct: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) stage_detail: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PlaybackTokenSource {
    Header,
    Cookie,
    Query,
}

#[derive(Debug, Clone)]
pub(crate) struct StreamAuth {
    pub(crate) scope: Option<TenantScope>,
    pub(crate) via_token_exp: Option<i64>,
    pub(crate) via_query_token: Option<String>,
    pub(crate) token_source: Option<PlaybackTokenSource>,
}

#[derive(Debug, Clone)]
pub(crate) struct StreamCachePolicy {
    pub(crate) cache_control: Option<String>,
    pub(crate) vary: &'static str,
}

pub(crate) fn extract_playback_header_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get("x-playback-token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

pub(crate) fn extract_playback_cookie_token(headers: &HeaderMap) -> Option<&str> {
    let mut secure_val: Option<&str> = None;
    let mut plain_val: Option<&str> = None;
    for header_val in headers.get_all(header::COOKIE) {
        let Ok(raw) = header_val.to_str() else {
            continue;
        };
        for pair in raw.split(';') {
            let pair = pair.trim();
            if pair.is_empty() {
                continue;
            }
            let Some((name, val)) = pair.split_once('=') else {
                continue;
            };
            let name = name.trim();
            let val = val.trim();
            let val = val
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .map(str::trim)
                .unwrap_or(val);
            if val.is_empty() {
                continue;
            }
            if name == "__Secure-stream_pb" && secure_val.is_none() {
                secure_val = Some(val);
            } else if name == "stream_pb" && plain_val.is_none() {
                plain_val = Some(val);
            }
        }
    }
    secure_val.or(plain_val)
}

pub(crate) async fn authorize_stream_access(
    state: &PlaybackState,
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
            via_query_token: None,
            token_source: None,
        });
    }

    let cookie_enabled = state.runtime_policy.get().await.abr_player.cookie_enabled;
    let token_candidate = extract_playback_header_token(headers)
        .map(|tok| (tok, PlaybackTokenSource::Header))
        .or_else(|| {
            if cookie_enabled {
                extract_playback_cookie_token(headers).map(|tok| (tok, PlaybackTokenSource::Cookie))
            } else {
                None
            }
        })
        .or_else(|| {
            query_token
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|tok| (tok, PlaybackTokenSource::Query))
        });

    if let Some((raw_token, source)) = token_candidate {
        let exp_unix = state
            .verify_playback_query_token(video_id, raw_token)
            .await?;
        let via_query_token = (source == PlaybackTokenSource::Query).then(|| raw_token.to_string());
        return Ok(StreamAuth {
            scope: None,
            via_token_exp: Some(exp_unix),
            via_query_token,
            token_source: Some(source),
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
        via_query_token: None,
        token_source: None,
    })
}

pub(crate) async fn ensure_video_ready(
    state: &PlaybackState,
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

pub(crate) fn record_storage_error_if_unexpected(
    metrics: &Arc<dyn stream_core::MetricsRecorder>,
    op: &str,
    err: &CoreError,
) {
    if !matches!(err, CoreError::NotFound(_)) {
        metrics.record_storage_error(op);
    }
}

pub(crate) async fn read_storage_utf8(
    state: &PlaybackState,
    storage: &Arc<dyn StorageBackend>,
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

pub(crate) fn parse_profiles_query(
    raw: Option<&str>,
) -> Result<(Option<Vec<String>>, String), ApiError> {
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

pub(crate) fn private_token_cache_control(exp_unix: i64, intended_ttl: u64) -> String {
    let remaining_secs = (exp_unix - Utc::now().timestamp()).max(0) as u64;
    let capped = remaining_secs.min(intended_ttl);
    if capped == 0 {
        "private, no-store".to_string()
    } else {
        format!("private, max-age={capped}")
    }
}

pub(crate) fn private_token_vary(stream_auth: &StreamAuth) -> &'static str {
    match stream_auth.token_source {
        Some(PlaybackTokenSource::Header) | Some(PlaybackTokenSource::Cookie) => {
            "Origin, Cookie, X-Playback-Token"
        }
        _ => "Origin",
    }
}

pub(crate) fn manifest_cache_policy(
    state: &PlaybackState,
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
                vary: private_token_vary(stream_auth),
            }
        }
        None => StreamCachePolicy {
            cache_control: Some("private, no-store".to_string()),
            vary: "Origin, Authorization, X-API-Key",
        },
    }
}

pub(crate) fn artifact_cache_policy(
    state: &PlaybackState,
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
                vary: private_token_vary(stream_auth),
            }
        }
        None => StreamCachePolicy {
            cache_control: Some("private, no-store".to_string()),
            vary: "Origin, Authorization, X-API-Key",
        },
    }
}

pub(crate) fn redirect_cache_policy_with_ttl(
    state: &PlaybackState,
    stream_auth: &StreamAuth,
    delivery: &EffectiveDeliveryConfig,
) -> StreamCachePolicy {
    let using_prefix = delivery.edge_signing_mode == EdgeSigningMode::CloudFrontPrefix
        || (delivery.edge_signing_mode == EdgeSigningMode::Auto
            && state.url_signer.supports_prefix_signing());
    let raw_ttl = if using_prefix && delivery.cloudfront_prefix_bucket_secs > 0 {
        delivery
            .signed_url_ttl_secs
            .min(delivery.cloudfront_prefix_bucket_secs)
    } else {
        delivery.signed_url_ttl_secs
    };
    if state.effective_allow_public_streams() {
        return StreamCachePolicy {
            cache_control: Some(redirect_cache_control_str(raw_ttl)),
            vary: "Origin",
        };
    }

    match stream_auth.via_token_exp {
        Some(exp_unix) => {
            let intended_ttl = (raw_ttl / 2).min(60);
            StreamCachePolicy {
                cache_control: Some(private_token_cache_control(exp_unix, intended_ttl)),
                vary: private_token_vary(stream_auth),
            }
        }
        None => StreamCachePolicy {
            cache_control: Some("private, no-store".to_string()),
            vary: "Origin, Authorization, X-API-Key",
        },
    }
}

pub(crate) fn fnv1a_64_etag(bytes: &[u8]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("\"{hash:016x}\"")
}

pub(crate) fn artifact_etag(meta: &ObjectMeta) -> String {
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

pub(crate) fn if_none_match_matches(headers: &HeaderMap, current_etag: &str) -> bool {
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

pub(crate) fn cache_headers(etag: &str, policy: &StreamCachePolicy) -> Result<HeaderMap, ApiError> {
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

pub(crate) struct ArcStrBytes(pub(crate) Arc<str>);

impl AsRef<[u8]> for ArcStrBytes {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

pub(crate) async fn fetch_or_render_manifest_template<F>(
    state: &PlaybackState,
    storage: &Arc<dyn StorageBackend>,
    manifest_mode: ManifestMode,
    cache_key: ManifestCacheKey,
    storage_key: &str,
    content_type: &'static str,
    render: F,
) -> Result<(CachedManifest, bool), ApiError>
where
    F: FnOnce(&str) -> Result<String, ApiError>,
{
    let use_cache = manifest_mode == ManifestMode::Vod;
    let mut inflight_leader = None;

    if use_cache {
        if let Some(cached) = state.manifest_cache.get(&cache_key) {
            state.metrics.record_cache_lookup("manifest", true);
            return Ok((cached, true));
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
                                return Ok((cached, true));
                            }
                            Err(sf_err) => return Err(ApiError(sf_err.into_core_error())),
                        }
                    }
                    if rx.changed().await.is_err() {
                        if let Some(cached) = state.manifest_cache.get(&cache_key) {
                            state.metrics.record_cache_lookup("manifest", true);
                            state.metrics.record_manifest_singleflight_coalesced();
                            return Ok((cached, true));
                        }
                        break;
                    }
                },
                ManifestInflightSlot::Leader(guard) => {
                    if let Some(cached) = state.manifest_cache.get(&cache_key) {
                        state.metrics.record_cache_lookup("manifest", true);
                        guard.finish(Ok(cached.clone()));
                        return Ok((cached, true));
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
                guard.finish(Err(ManifestSingleflightError::from_core_error(&err.0)));
            }
            return Err(err);
        }
    };
    let body = match render(&raw) {
        Ok(body) => body,
        Err(err) => {
            if let Some(guard) = inflight_leader {
                guard.finish(Err(ManifestSingleflightError::from_core_error(&err.0)));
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

    Ok((cached, false))
}

pub(crate) fn cached_manifest_response(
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

pub(crate) fn artifact_headers(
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

pub(crate) fn log_stream_delivery(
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

pub(crate) fn scoped_manifest_variant_key(
    state: &PlaybackState,
    base_variant: &str,
    rewrite_base: Option<&str>,
) -> String {
    let scope = if state.effective_allow_public_streams() {
        "public"
    } else {
        "private"
    };
    let rewrite = rewrite_base.unwrap_or("");
    if scope == "public" && rewrite.is_empty() {
        base_variant.to_string()
    } else {
        format!("{base_variant}\0{scope}\0{rewrite}")
    }
}

pub(crate) fn normalized_public_base_url(state: &PlaybackState) -> Option<&str> {
    state
        .config
        .storage
        .public_base_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

pub(crate) fn path_extension(path: &str) -> Option<&str> {
    Path::new(path).extension().and_then(|e| e.to_str())
}

pub(crate) fn is_m3u8_path(path: &str) -> bool {
    path_extension(path).is_some_and(|e| e.eq_ignore_ascii_case("m3u8"))
}

pub(crate) fn is_manifest_or_vtt_path(path: &str) -> bool {
    path_extension(path).is_some_and(|e| {
        e.eq_ignore_ascii_case("m3u8")
            || e.eq_ignore_ascii_case("mpd")
            || e.eq_ignore_ascii_case("vtt")
    })
}

pub(crate) fn redirect_cache_control_str(ttl_secs: u64) -> String {
    let max_age = (ttl_secs / 2).min(60);
    if max_age == 0 {
        "no-store".to_string()
    } else {
        format!("private, max-age={max_age}")
    }
}

pub(crate) fn mime_type_for_path(path: &str) -> &'static str {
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

pub(crate) fn intended_ttl_for_path(path: &str) -> Option<u64> {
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

pub(crate) fn cache_control_for_path(path: &str) -> Option<&'static str> {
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
