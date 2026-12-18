//! Stream delivery routes for HLS master/media playlists, DASH manifests, CMAF segments, and thumbnails.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Redirect, Response};
use axum::Json;
use bytes::Bytes;
use chrono::Utc;
use futures_util::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use stream_core::{
    authorize_tenant_access, AuthMode, CachedManifest, CoreError, EdgeDeliveryPolicySpec,
    EdgeSigningMode, ManifestCacheKey, ManifestMode, ObjectMeta, ReadyVideoSummary,
    RuntimePolicySnapshot, StorageBackend, StorageKeys, TenantScope, VideoStatus,
};

use axum::routing::{any, get};
use axum::Router;
use stream_http_core::{
    apply_http_layers, auth_context_from_headers, collect_media_playlist_uris,
    collect_storyboard_vtt_targets, extract_client_ip, filter_and_rewrite_m3u8, healthz_live,
    http_metrics_middleware, json_error_response, parse_http_range, probe_readiness,
    propagate_playback_token_to_hls, propagate_playback_token_to_mpd,
    propagate_playback_token_to_vtt, public_metrics_exposed, render_prometheus_response,
    resolve_storage_with_sync, rewrite_media_playlist_m3u8, rewrite_media_playlist_m3u8_with_map,
    rewrite_mpd_base_url_with_query, rewrite_storyboard_vtt, rewrite_storyboard_vtt_with_map,
    ApiError, BoundedManifestCache, ManifestInflightSlot, ManifestSingleflightError, RangeError,
    ReadinessResponse,
};

use crate::PlaybackState;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlaybackTokenSource {
    Header,
    Cookie,
    Query,
}

#[derive(Debug, Clone)]
struct StreamAuth {
    scope: Option<TenantScope>,
    via_token_exp: Option<i64>,
    via_query_token: Option<String>,
    token_source: Option<PlaybackTokenSource>,
}

#[derive(Debug, Clone)]
struct StreamCachePolicy {
    cache_control: Option<String>,
    vary: &'static str,
}

/// `GET /streams/{id}/master.m3u8` returns the HLS multivariant master playlist or `202` while processing.
pub async fn get_master_m3u8(
    State(state): State<PlaybackState>,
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
    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;

    let runtime_policy = state.runtime_policy.get().await;
    let delivery = resolve_effective_delivery(&state, &video.storage_location, &runtime_policy);
    let (profiles_filter, variant_key) = parse_profiles_query(query.profiles.as_deref())?;
    let rewrite_base = delivery.master_or_mpd_rewrite_base(&state);
    let key = StorageKeys::cmaf_master_hls(&id)?;
    let cache_key = ManifestCacheKey {
        video_id: id.clone(),
        artifact_path: "master.m3u8".to_string(),
        variant_key: scoped_manifest_variant_key(&state, &variant_key, rewrite_base.as_deref()),
    };
    let policy = manifest_cache_policy(&state, video.manifest_mode, &stream_auth);
    let (template, cache_hit) = fetch_or_render_manifest_template(
        &state,
        &storage,
        video.manifest_mode,
        cache_key,
        &key,
        "application/vnd.apple.mpegurl",
        |raw| {
            Ok(filter_and_rewrite_m3u8(
                raw,
                profiles_filter.as_deref(),
                rewrite_base.as_deref(),
                &id,
            )?)
        },
    )
    .await?;
    let final_cached =
        apply_query_token_post_cache(template, &stream_auth, propagate_playback_token_to_hls);
    let (resp, status, bytes_served) = cached_manifest_response(&headers, &final_cached, &policy)?;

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
    State(state): State<PlaybackState>,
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
    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;

    if !video.has_dash {
        return Ok(json_error_response(
            StatusCode::NOT_FOUND,
            "dash_not_available",
            format!("DASH manifest is not available for video '{id}'"),
        ));
    }

    let runtime_policy = state.runtime_policy.get().await;
    let delivery = resolve_effective_delivery(&state, &video.storage_location, &runtime_policy);
    let template_rewrite_base = delivery.master_or_mpd_rewrite_base(&state);
    let key = StorageKeys::cmaf_manifest_dash(&id)?;
    let cache_key = ManifestCacheKey {
        video_id: id.clone(),
        artifact_path: "manifest.mpd".to_string(),
        variant_key: scoped_manifest_variant_key(&state, "", template_rewrite_base.as_deref()),
    };
    let base_policy = manifest_cache_policy(&state, video.manifest_mode, &stream_auth);
    let prefix_base = (delivery.requires_dynamic_segment_signing(&state)
        && !delivery.is_presigned_forced()
        && state.url_signer.supports_prefix_signing()
        && matches!(
            delivery.edge_signing_mode,
            EdgeSigningMode::CloudFrontPrefix | EdgeSigningMode::Auto
        ))
    .then(|| delivery.public_base_url.as_deref())
    .flatten()
    .map(str::trim)
    .filter(|s| !s.is_empty());
    let prefix_query = if let Some(base) = prefix_base {
        let wildcard = format!("{}/videos/{id}/cmaf/*", base.trim_end_matches('/'));
        state
            .url_signer
            .sign_prefix_query(
                &wildcard,
                delivery.signed_url_ttl_secs,
                delivery.cloudfront_prefix_bucket_secs,
            )
            .await?
    } else {
        None
    };
    let effective_policy = if prefix_query.is_some() {
        redirect_cache_policy_with_ttl(&state, &stream_auth, &delivery)
    } else {
        base_policy
    };
    let template_base_opt = template_rewrite_base.as_deref();
    let (template, cache_hit) = fetch_or_render_manifest_template(
        &state,
        &storage,
        video.manifest_mode,
        cache_key,
        &key,
        "application/dash+xml",
        |raw| {
            // Cache only the unsigned base-rewritten MPD template so quantized
            // prefix signatures are never frozen across bucket rollovers.
            Ok(rewrite_mpd_base_url_with_query(
                raw,
                template_base_opt,
                &id,
                None,
            ))
        },
    )
    .await?;
    let effective_rewrite_base = if prefix_query.is_some() {
        prefix_base
    } else {
        template_base_opt
    };
    let template = apply_mpd_prefix_query_post_cache(
        template,
        effective_rewrite_base,
        &id,
        prefix_query.as_deref(),
    );
    let final_cached = if effective_rewrite_base.is_none() {
        apply_query_token_post_cache(template, &stream_auth, propagate_playback_token_to_mpd)
    } else {
        template
    };
    let (resp, status, bytes_served) =
        cached_manifest_response(&headers, &final_cached, &effective_policy)?;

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
    State(state): State<PlaybackState>,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<StreamAuthQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let stream_auth =
        authorize_stream_access(&state, &id, &headers, query.token.as_deref()).await?;

    let video_summary = match ensure_video_ready(&state, &id, stream_auth.scope.as_ref()).await? {
        Ok(video) => video,
        Err(early_resp) => return Ok(early_resp),
    };

    let policy = state.runtime_policy.get().await;
    let full_video = state.metadata.get_video(&id).await?;
    let aes128_enabled = is_aes128_enabled_for_video(
        &state,
        &full_video,
        &video_summary.storage_location,
        &policy,
    )
    .await?;
    if !aes128_enabled {
        return Err(ApiError(CoreError::NotFound(
            "encryption key is not enabled for this stream".into(),
        )));
    }

    let secret =
        stream_core::resolve_aes128_derivation_secret(&state.config, None).ok_or_else(|| {
            ApiError(CoreError::External(
                "AES-128 encryption key derivation secret not configured".into(),
            ))
        })?;

    let provider = stream_core::StaticAes128KeyProvider::new(secret)?;
    let raw_key = provider.derive_raw_key(&id);

    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/octet-stream"),
            (header::CACHE_CONTROL, "private, no-store, max-age=0"),
            (header::PRAGMA, "no-cache"),
            (
                header::VARY,
                "Origin, Authorization, Cookie, X-API-Key, X-Playback-Token",
            ),
        ],
        Bytes::copy_from_slice(&raw_key),
    )
        .into_response())
}

/// `GET /streams/{id}/{*path}` streams CMAF playlists, init/media segments, and thumbnails
/// with `ETag` / `If-None-Match` (`304`) and RFC 9110 `Range` support.
pub async fn get_stream_artifact(
    State(state): State<PlaybackState>,
    method: Method,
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
    let storage = resolve_storage_with_sync(
        &state.storage_resolver,
        &video.storage_location,
        video.tenant_id.as_deref(),
    )
    .await?;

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

    let runtime_policy = state.runtime_policy.get().await;
    let delivery = resolve_effective_delivery(&state, &video.storage_location, &runtime_policy);

    if is_m3u8_path(&path) {
        let rel_dir = Path::new(&path)
            .parent()
            .and_then(|p| p.to_str())
            .unwrap_or("");
        let unsigned_rewrite_base = if delivery.requires_dynamic_segment_signing(&state) {
            None
        } else {
            delivery.static_media_rewrite_base(&state)
        };
        let cache_key = ManifestCacheKey {
            video_id: id.clone(),
            artifact_path: path.clone(),
            variant_key: scoped_manifest_variant_key(&state, "", unsigned_rewrite_base.as_deref()),
        };
        let base_policy = manifest_cache_policy(&state, video.manifest_mode, &stream_auth);
        let (template, cache_hit) = fetch_or_render_manifest_template(
            &state,
            &storage,
            video.manifest_mode,
            cache_key,
            &storage_key,
            "application/vnd.apple.mpegurl",
            |raw| {
                Ok(rewrite_media_playlist_m3u8(
                    raw,
                    unsigned_rewrite_base.as_deref(),
                    &id,
                    rel_dir,
                ))
            },
        )
        .await?;

        let (final_cached, final_policy) = if delivery.requires_dynamic_segment_signing(&state) {
            sign_media_playlist_template(
                &state,
                storage.as_ref(),
                &id,
                rel_dir,
                &template.body,
                template.manifest_mode,
                &delivery,
                &stream_auth,
                base_policy,
            )
            .await?
        } else {
            (template, base_policy)
        };
        let final_cached = apply_query_token_post_cache(
            final_cached,
            &stream_auth,
            propagate_playback_token_to_hls,
        );

        let (resp, status, bytes_served) =
            cached_manifest_response(&headers, &final_cached, &final_policy)?;
        log_stream_delivery(&id, &path, status, "-", bytes_served, cache_hit, started);
        return Ok(resp);
    }

    if is_storyboard_vtt {
        let unsigned_rewrite_base = if delivery.requires_dynamic_segment_signing(&state) {
            None
        } else {
            delivery.static_media_rewrite_base(&state)
        };
        let cache_key = ManifestCacheKey {
            video_id: id.clone(),
            artifact_path: "storyboard.vtt".to_string(),
            variant_key: scoped_manifest_variant_key(&state, "", unsigned_rewrite_base.as_deref()),
        };
        let base_policy = manifest_cache_policy(&state, video.manifest_mode, &stream_auth);
        let (template, cache_hit) = fetch_or_render_manifest_template(
            &state,
            &storage,
            video.manifest_mode,
            cache_key,
            &storage_key,
            "text/vtt; charset=utf-8",
            |raw| {
                Ok(rewrite_storyboard_vtt(
                    raw,
                    unsigned_rewrite_base.as_deref(),
                    &id,
                ))
            },
        )
        .await?;

        let (final_cached, final_policy) = if delivery.requires_dynamic_segment_signing(&state) {
            sign_storyboard_vtt_template(
                &state,
                storage.as_ref(),
                &id,
                &template.body,
                template.manifest_mode,
                &delivery,
                &stream_auth,
                base_policy,
            )
            .await?
        } else {
            (template, base_policy)
        };
        let final_cached = apply_query_token_post_cache(
            final_cached,
            &stream_auth,
            propagate_playback_token_to_vtt,
        );

        let (resp, status, bytes_served) =
            cached_manifest_response(&headers, &final_cached, &final_policy)?;
        log_stream_delivery(&id, &path, status, "-", bytes_served, cache_hit, started);
        return Ok(resp);
    }

    let range_label = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("-");

    if !delivery.is_proxy_forced()
        && !is_manifest_or_vtt_path(&path)
        && (delivery.redirect_segments_to_public_url
            || delivery.profile_edge_delivery.as_deref() == Some("public_url")
            || delivery.is_presigned_forced())
        && (delivery.edge_signing_mode != EdgeSigningMode::None
            || delivery.profile_edge_delivery.is_some())
    {
        let ttl = delivery.signed_url_ttl_secs;
        let scope_prefix = if is_storyboard_vtt
            || path == "poster.jpg"
            || path == "thumbnails/poster.jpg"
            || path == "sprite.jpg"
            || path == "thumbnails/sprite.jpg"
        {
            "thumbnails"
        } else {
            "cmaf"
        };
        let redirect_target: Option<(String, bool)> = if delivery.is_presigned_forced() {
            storage
                .presign_get_for_edge(&storage_key, ttl)
                .await?
                .map(|url| (url, true))
        } else if let Some(ref base) = delivery.public_base_url {
            let allow_public = state.effective_allow_public_streams();
            let clean_base = base.trim_end_matches('/');
            let raw_url = format!("{clean_base}/{storage_key}");
            let candidate = if matches!(
                delivery.edge_signing_mode,
                EdgeSigningMode::CloudFrontPrefix | EdgeSigningMode::Auto
            ) && state.url_signer.supports_prefix_signing()
            {
                let wildcard = format!("{clean_base}/videos/{id}/{scope_prefix}/*");
                match state
                    .url_signer
                    .sign_prefix_query(&wildcard, ttl, delivery.cloudfront_prefix_bucket_secs)
                    .await?
                {
                    Some(prefix_q) => (
                        state.url_signer.apply_prefix_query(&raw_url, &prefix_q),
                        false,
                    ),
                    None => (state.url_signer.sign_url(&raw_url, ttl).await?, true),
                }
            } else if delivery.edge_signing_mode == EdgeSigningMode::None {
                (raw_url.clone(), false)
            } else {
                let signed_url = state.url_signer.sign_url(&raw_url, ttl).await?;
                let per_req = matches!(
                    delivery.edge_signing_mode,
                    EdgeSigningMode::CloudFrontSignedUrl
                        | EdgeSigningMode::CloudflareHmac
                        | EdgeSigningMode::PresignedGet
                ) || state.url_signer.is_per_request_signed();
                (signed_url, per_req)
            };
            Some(candidate).filter(|(url, _)| allow_public || url != &raw_url)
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
            let policy = redirect_cache_policy_with_ttl(&state, &stream_auth, &delivery);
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

    if method == Method::HEAD {
        let resp_headers = artifact_headers(content_type, meta.size, &policy, &etag)?;
        log_stream_delivery(&id, &path, StatusCode::OK, "-", 0, false, started);
        return Ok((StatusCode::OK, resp_headers, Body::empty()).into_response());
    }

    let if_range_allows = headers
        .get(header::IF_RANGE)
        .and_then(|v| v.to_str().ok())
        .map(|val| {
            let trimmed = val.trim();
            !trimmed.starts_with("W/") && trimmed == etag
        })
        .unwrap_or(true);

    if if_range_allows {
        let mut range_headers = headers.get_all(header::RANGE).iter();
        if let Some(range_header) = range_headers.next() {
            if range_headers.next().is_some() {
                return Err(ApiError(CoreError::Validation(
                    "multiple HTTP Range headers are not supported".into(),
                )));
            }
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

            return Ok((StatusCode::PARTIAL_CONTENT, resp_headers, body).into_response());
        }
    }

    {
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

fn extract_playback_header_token(headers: &HeaderMap) -> Option<&str> {
    headers
        .get("x-playback-token")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn extract_playback_cookie_token(headers: &HeaderMap) -> Option<&str> {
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

async fn authorize_stream_access(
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

async fn ensure_video_ready(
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
    state: &PlaybackState,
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

fn private_token_vary(stream_auth: &StreamAuth) -> &'static str {
    match stream_auth.token_source {
        Some(PlaybackTokenSource::Header) | Some(PlaybackTokenSource::Cookie) => {
            "Origin, Cookie, X-Playback-Token"
        }
        _ => "Origin",
    }
}

fn manifest_cache_policy(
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

fn artifact_cache_policy(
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

fn redirect_cache_policy_with_ttl(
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

#[derive(Debug, Clone)]
struct EffectiveDeliveryConfig {
    edge_signing_mode: EdgeSigningMode,
    signed_url_ttl_secs: u64,
    cloudfront_prefix_bucket_secs: u64,
    redirect_segments_to_public_url: bool,
    direct_segment_uris: bool,
    public_base_url: Option<String>,
    profile_edge_delivery: Option<String>,
}

impl EffectiveDeliveryConfig {
    fn is_proxy_forced(&self) -> bool {
        self.profile_edge_delivery.as_deref() == Some("proxy")
    }

    fn is_presigned_forced(&self) -> bool {
        self.profile_edge_delivery.as_deref() == Some("presigned")
            || self.edge_signing_mode == EdgeSigningMode::PresignedGet
    }

    fn requires_dynamic_segment_signing(&self, state: &PlaybackState) -> bool {
        if !self.direct_segment_uris || self.is_proxy_forced() {
            return false;
        }
        if self.is_presigned_forced() {
            return true;
        }
        let signing_configured = self.edge_signing_mode != EdgeSigningMode::Auto
            || self.redirect_segments_to_public_url
            || state.url_signer.is_active();
        let signer_allowed = if state.effective_allow_public_streams() {
            signing_configured
        } else {
            state.url_signer.is_active() && signing_configured
        };
        self.public_base_url.is_some()
            && self.edge_signing_mode != EdgeSigningMode::None
            && signer_allowed
    }

    fn static_media_rewrite_base(&self, state: &PlaybackState) -> Option<String> {
        if !state.effective_allow_public_streams()
            || !self.direct_segment_uris
            || self.is_proxy_forced()
            || self.is_presigned_forced()
        {
            return None;
        }
        self.public_base_url.clone()
    }

    fn master_or_mpd_rewrite_base(&self, state: &PlaybackState) -> Option<String> {
        if !state.effective_allow_public_streams()
            || !self.direct_segment_uris
            || self.is_proxy_forced()
            || self.is_presigned_forced()
            || self.requires_dynamic_segment_signing(state)
            || self.redirect_segments_to_public_url
        {
            return None;
        }
        self.public_base_url.clone()
    }
}

fn resolve_effective_delivery(
    state: &PlaybackState,
    storage_location: &str,
    policy: &RuntimePolicySnapshot,
) -> EffectiveDeliveryConfig {
    let hints = state
        .storage_resolver
        .profile_delivery_hints(storage_location)
        .unwrap_or_default();
    let default_edge = EdgeDeliveryPolicySpec::default();
    let has_runtime_edge_override = policy.version > 0 || policy.edge_delivery != default_edge;

    let mut edge_signing_mode = policy
        .edge_delivery
        .edge_signing_mode
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|s| s.parse::<EdgeSigningMode>().ok())
        .unwrap_or(state.config.storage.edge_signing_mode);
    if hints.edge_delivery.as_deref() == Some("presigned") {
        edge_signing_mode = EdgeSigningMode::PresignedGet;
    }

    let signed_url_ttl_secs = hints
        .signed_url_ttl_secs
        .unwrap_or(if has_runtime_edge_override {
            policy.edge_delivery.signed_url_ttl_secs
        } else {
            state.config.storage.signed_url_ttl_secs
        })
        .max(1);

    let redirect_segments_to_public_url = policy
        .edge_delivery
        .redirect_segments_to_public_url
        .unwrap_or(state.config.storage.redirect_segments_to_public_url);

    let public_base_url = hints
        .public_base_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.trim_end_matches('/').to_string())
        .or_else(|| {
            if storage_location.eq_ignore_ascii_case(state.config.storage.backend.as_str()) {
                normalized_public_base_url(state).map(|s| s.trim_end_matches('/').to_string())
            } else {
                None
            }
        });

    EffectiveDeliveryConfig {
        edge_signing_mode,
        signed_url_ttl_secs,
        cloudfront_prefix_bucket_secs: policy.edge_delivery.cloudfront_prefix_bucket_secs,
        redirect_segments_to_public_url,
        direct_segment_uris: policy.abr_player.direct_segment_uris,
        public_base_url,
        profile_edge_delivery: hints.edge_delivery,
    }
}

async fn is_aes128_enabled_for_video(
    state: &PlaybackState,
    video: &stream_core::VideoAsset,
    storage_location: &str,
    policy: &RuntimePolicySnapshot,
) -> Result<bool, ApiError> {
    if let Some(ref mode) = video.encryption_mode {
        return Ok(stream_core::is_aes128_encryption_mode(mode));
    }
    let global_mode = if policy.media.encryption_mode.trim().is_empty() {
        state.config.transcoder.encryption_mode.as_str()
    } else {
        policy.media.encryption_mode.as_str()
    };
    if stream_core::is_aes128_encryption_mode(global_mode) {
        return Ok(true);
    }
    let Ok(storage) = resolve_storage_with_sync(
        &state.storage_resolver,
        storage_location,
        video.tenant_id.as_deref(),
    )
    .await
    else {
        return Ok(false);
    };
    let Ok(master_key) = StorageKeys::cmaf_master_hls(&video.id) else {
        return Ok(false);
    };
    let Ok(master_raw) = read_storage_utf8(state, &storage, &master_key).await else {
        return Ok(false);
    };
    let first_variant = master_raw
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with('#'));
    let Some(rel_variant) = first_variant else {
        return Ok(false);
    };
    let Ok(variant_key) = StorageKeys::cmaf_file(&video.id, rel_variant) else {
        return Ok(false);
    };
    let Ok(variant_raw) = read_storage_utf8(state, &storage, &variant_key).await else {
        return Ok(false);
    };
    Ok(variant_raw.contains("#EXT-X-KEY:METHOD=AES-128"))
}

fn signed_manifest_cache_policy(
    state: &PlaybackState,
    stream_auth: &StreamAuth,
    delivery: &EffectiveDeliveryConfig,
    is_prefix_mode: bool,
    fallback: StreamCachePolicy,
) -> StreamCachePolicy {
    if !is_prefix_mode {
        return StreamCachePolicy {
            cache_control: Some("private, no-store".to_string()),
            vary: fallback.vary,
        };
    }
    let bucket_cap = if delivery.cloudfront_prefix_bucket_secs == 0 {
        1
    } else {
        delivery.cloudfront_prefix_bucket_secs
    };
    let max_age = (delivery.signed_url_ttl_secs / 4)
        .min(bucket_cap)
        .clamp(1, 30);
    if state.effective_allow_public_streams() {
        return StreamCachePolicy {
            cache_control: Some(format!("private, max-age={max_age}")),
            vary: "Origin",
        };
    }
    match stream_auth.via_token_exp {
        Some(exp_unix) => StreamCachePolicy {
            cache_control: Some(private_token_cache_control(exp_unix, max_age)),
            vary: private_token_vary(stream_auth),
        },
        None => StreamCachePolicy {
            cache_control: Some("private, no-store".to_string()),
            vary: "Origin, Authorization, X-API-Key",
        },
    }
}

fn validated_video_asset_key(
    video_id: &str,
    scope_prefix: &str,
    rel_dir: &str,
    raw_uri: &str,
) -> Option<String> {
    let clean = raw_uri.trim_start_matches("./");
    if scope_prefix == "thumbnails" {
        let clean_thumb = clean.strip_prefix("thumbnails/").unwrap_or(clean);
        if clean_thumb == "sprite.jpg" {
            StorageKeys::storyboard_sprite(video_id).ok()
        } else if clean_thumb == "poster.jpg" {
            StorageKeys::poster_thumbnail(video_id).ok()
        } else if StorageKeys::cmaf_file(video_id, clean_thumb).is_ok() {
            Some(format!("videos/{video_id}/thumbnails/{clean_thumb}"))
        } else {
            None
        }
    } else {
        let clean_dir = rel_dir.trim().trim_matches('/');
        let joined = if clean_dir.is_empty() {
            clean.to_string()
        } else {
            format!("{clean_dir}/{clean}")
        };
        StorageKeys::cmaf_file(video_id, &joined).ok()
    }
}

async fn sign_unique_delivery_urls(
    state: &PlaybackState,
    storage: &dyn StorageBackend,
    video_id: &str,
    scope_prefix: &str,
    rel_dir: &str,
    unique_uris: Vec<String>,
    delivery: &EffectiveDeliveryConfig,
) -> Result<(HashMap<String, String>, bool), ApiError> {
    let ttl = delivery.signed_url_ttl_secs;
    let mut url_map = HashMap::with_capacity(unique_uris.len());

    let validated_keys: Vec<(String, String)> = unique_uris
        .into_iter()
        .filter_map(|orig_uri| {
            validated_video_asset_key(video_id, scope_prefix, rel_dir, &orig_uri)
                .map(|obj_key| (orig_uri, obj_key))
        })
        .collect();

    if delivery.is_presigned_forced() || delivery.public_base_url.is_none() {
        let signed_pairs: Vec<(String, Option<String>)> = stream::iter(validated_keys)
            .map(|(orig_uri, obj_key)| async move {
                let res = storage.presign_get_for_edge(&obj_key, ttl).await;
                res.map(|opt| (orig_uri, opt))
            })
            .buffer_unordered(16)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;

        for (orig_uri, signed_opt) in signed_pairs {
            if let Some(signed_url) = signed_opt {
                url_map.insert(orig_uri, signed_url);
            }
        }
        return Ok((url_map, false));
    }

    let allow_public = state.effective_allow_public_streams();
    if !allow_public && delivery.edge_signing_mode == EdgeSigningMode::None {
        return Ok((url_map, false));
    }
    let Some(ref base) = delivery.public_base_url else {
        return Ok((url_map, false));
    };
    let clean_base = base.trim_end_matches('/');

    let raw_urls: Vec<(String, String)> = validated_keys
        .into_iter()
        .map(|(orig_uri, obj_key)| {
            let full = format!("{clean_base}/{obj_key}");
            (orig_uri, full)
        })
        .collect();

    if matches!(
        delivery.edge_signing_mode,
        EdgeSigningMode::CloudFrontPrefix | EdgeSigningMode::Auto
    ) && state.url_signer.supports_prefix_signing()
    {
        let wildcard = format!("{clean_base}/videos/{video_id}/{scope_prefix}/*");
        if let Some(prefix_q) = state
            .url_signer
            .sign_prefix_query(&wildcard, ttl, delivery.cloudfront_prefix_bucket_secs)
            .await?
        {
            for (orig_uri, full) in raw_urls {
                let signed = state.url_signer.apply_prefix_query(&full, &prefix_q);
                if allow_public || signed != full {
                    url_map.insert(orig_uri, signed);
                }
            }
            return Ok((url_map, true));
        }
    }

    let url_signer = Arc::clone(&state.url_signer);
    let signed_pairs: Vec<(String, String, String)> = stream::iter(raw_urls)
        .map(|(orig_uri, full)| {
            let signer = Arc::clone(&url_signer);
            async move {
                let signed = signer.sign_url(&full, ttl).await?;
                Ok::<(String, String, String), CoreError>((orig_uri, full, signed))
            }
        })
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

    for (orig_uri, full, signed) in signed_pairs {
        if allow_public || signed != full {
            url_map.insert(orig_uri, signed);
        }
    }
    Ok((url_map, false))
}

#[allow(clippy::too_many_arguments)]
async fn sign_media_playlist_template(
    state: &PlaybackState,
    storage: &dyn StorageBackend,
    video_id: &str,
    rel_dir: &str,
    raw_body: &str,
    manifest_mode: ManifestMode,
    delivery: &EffectiveDeliveryConfig,
    stream_auth: &StreamAuth,
    fallback_policy: StreamCachePolicy,
) -> Result<(CachedManifest, StreamCachePolicy), ApiError> {
    let unique_uris = collect_media_playlist_uris(raw_body);
    let (url_map, is_prefix_mode) = sign_unique_delivery_urls(
        state,
        storage,
        video_id,
        "cmaf",
        rel_dir,
        unique_uris,
        delivery,
    )
    .await?;
    let body = rewrite_media_playlist_m3u8_with_map(raw_body, |uri| {
        url_map.get(uri).cloned().unwrap_or_else(|| uri.to_string())
    });
    let etag = fnv1a_64_etag(body.as_bytes());
    let policy = signed_manifest_cache_policy(
        state,
        stream_auth,
        delivery,
        is_prefix_mode,
        fallback_policy,
    );
    Ok((
        CachedManifest {
            body: Arc::from(body),
            etag,
            content_type: "application/vnd.apple.mpegurl",
            manifest_mode,
        },
        policy,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn sign_storyboard_vtt_template(
    state: &PlaybackState,
    storage: &dyn StorageBackend,
    video_id: &str,
    raw_body: &str,
    manifest_mode: ManifestMode,
    delivery: &EffectiveDeliveryConfig,
    stream_auth: &StreamAuth,
    fallback_policy: StreamCachePolicy,
) -> Result<(CachedManifest, StreamCachePolicy), ApiError> {
    let unique_targets = collect_storyboard_vtt_targets(raw_body);
    let (url_map, is_prefix_mode) = sign_unique_delivery_urls(
        state,
        storage,
        video_id,
        "thumbnails",
        "",
        unique_targets,
        delivery,
    )
    .await?;
    let body = rewrite_storyboard_vtt_with_map(raw_body, |uri| {
        let (path_part, frag_part) = match uri.split_once('#') {
            Some((p, f)) => (p, Some(f)),
            None => (uri, None),
        };
        let signed_base = url_map
            .get(path_part)
            .cloned()
            .unwrap_or_else(|| path_part.to_string());
        match frag_part {
            Some(frag) => format!("{signed_base}#{frag}"),
            None => signed_base,
        }
    });
    let etag = fnv1a_64_etag(body.as_bytes());
    let policy = signed_manifest_cache_policy(
        state,
        stream_auth,
        delivery,
        is_prefix_mode,
        fallback_policy,
    );
    Ok((
        CachedManifest {
            body: Arc::from(body),
            etag,
            content_type: "text/vtt; charset=utf-8",
            manifest_mode,
        },
        policy,
    ))
}

fn rewrite_cached_manifest(cached: CachedManifest, rewritten: String) -> CachedManifest {
    let etag = fnv1a_64_etag(rewritten.as_bytes());
    CachedManifest {
        body: Arc::from(rewritten),
        etag,
        content_type: cached.content_type,
        manifest_mode: cached.manifest_mode,
    }
}

fn apply_mpd_prefix_query_post_cache(
    cached: CachedManifest,
    rewrite_base: Option<&str>,
    video_id: &str,
    prefix_query: Option<&str>,
) -> CachedManifest {
    let Some(q) = prefix_query.map(str::trim).filter(|s| !s.is_empty()) else {
        return cached;
    };
    let rewritten = rewrite_mpd_base_url_with_query(&cached.body, rewrite_base, video_id, Some(q));
    rewrite_cached_manifest(cached, rewritten)
}

fn apply_query_token_post_cache<F>(
    cached: CachedManifest,
    stream_auth: &StreamAuth,
    transform: F,
) -> CachedManifest
where
    F: FnOnce(&str, &str) -> String,
{
    let Some(ref token) = stream_auth.via_query_token else {
        return cached;
    };
    let rewritten = transform(&cached.body, token);
    rewrite_cached_manifest(cached, rewritten)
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

async fn fetch_or_render_manifest_template<F>(
    state: &PlaybackState,
    storage: &Arc<dyn stream_core::StorageBackend>,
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
                    // Re-check cache once after winning leadership to eliminate TOCTOU race.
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

fn scoped_manifest_variant_key(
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

fn normalized_public_base_url(state: &PlaybackState) -> Option<&str> {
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
    State(state): State<PlaybackState>,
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
    let runtime_policy = state.runtime_policy.get().await;
    let delivery = resolve_effective_delivery(&state, &video.storage_location, &runtime_policy);
    let abr = runtime_policy.abr_player;
    let renditions = state.metadata.get_renditions(&id).await.unwrap_or_default();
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

    let direct_segment_uris = delivery.direct_segment_uris
        && !delivery.is_proxy_forced()
        && (state.effective_allow_public_streams()
            || delivery.is_presigned_forced()
            || delivery.requires_dynamic_segment_signing(&state));

    let payload = serde_json::json!({
        "video_id": id,
        "strategy": abr.strategy,
        "default_bandwidth_bps": abr.default_bandwidth_bps,
        "min_payload_sample_bytes": abr.min_payload_sample_bytes,
        "min_buffer_secs": abr.min_buffer_secs,
        "max_buffer_secs": abr.max_buffer_secs,
        "direct_segment_uris": direct_segment_uris,
        "renditions": ladder,
    });
    Ok((
        StatusCode::OK,
        [(header::CACHE_CONTROL, "private, max-age=30")],
        axum::Json(payload),
    )
        .into_response())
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

/// `GET /watch/{id}` validates the video ID and redirects to the web player deep link.
pub async fn watch_video(AxumPath(id): AxumPath<String>) -> Result<Redirect, ApiError> {
    StorageKeys::video_root(&id)?;
    Ok(Redirect::temporary(&format!("/?video={id}")))
}

/// Response payload returned by `GET /healthz` on the playback plane.
#[derive(Debug, Serialize)]
pub struct PlaybackHealthResponse {
    pub status: &'static str,
    pub mode: &'static str,
    pub worker_enabled: bool,
    pub storage_backend: &'static str,
    pub profiles: Vec<String>,
}

/// `GET /healthz` liveness and runtime metadata probe for the playback plane.
pub async fn playback_healthz(State(state): State<PlaybackState>) -> Json<PlaybackHealthResponse> {
    Json(PlaybackHealthResponse {
        status: "ok",
        mode: "playback",
        worker_enabled: false,
        storage_backend: state.config.storage.backend.as_str(),
        profiles: state.config.transcoder.profiles.clone(),
    })
}

/// `GET /healthz/ready` readiness probe for the playback plane.
pub async fn playback_healthz_ready(
    State(state): State<PlaybackState>,
) -> (StatusCode, Json<ReadinessResponse>) {
    probe_readiness(
        &state.shutting_down,
        state.config.server.readiness_timeout_ms,
        state.metadata.as_ref(),
    )
    .await
}

/// `GET /metrics` Prometheus text exposition endpoint (`0.0.4`) for the playback plane.
pub async fn playback_metrics(State(state): State<PlaybackState>, headers: HeaderMap) -> Response {
    render_prometheus_response(
        state.metrics.as_ref(),
        state.config.observability.metrics_enabled,
        state.config.observability.metrics_auth_token.as_deref(),
        &headers,
    )
}

async fn not_found_handler() -> StatusCode {
    StatusCode::NOT_FOUND
}

/// Builds the playback API sub-routes (`/watch/{id}` and `/v1/videos/{id}/abr-config`)
/// with HTTP request metrics instrumentation.
async fn rate_limit_with_prefix(
    state: PlaybackState,
    prefix: &'static str,
    metric_label: &'static str,
    req: Request<Body>,
    next: Next,
) -> Response {
    if state.streams_rate_limiter.is_disabled() {
        return next.run(req).await;
    }

    let client_ip = extract_client_ip(&req, state.streams_rate_limiter.trusted_proxies());
    let key = format!("{prefix}:ip:{client_ip}");
    if state.streams_rate_limiter.check(&key) {
        return next.run(req).await;
    }

    state.metrics.record_rate_limit_rejected(metric_label);
    let mut resp = json_error_response(
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limited",
        "playback rate limit exceeded",
    );
    resp.headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    resp
}

pub fn playback_api_routes(state: PlaybackState) -> Router {
    let metrics = Arc::clone(&state.metrics);
    Router::new()
        .route("/watch/{id}", get(watch_video))
        .route("/v1/videos/{id}/abr-config", get(get_video_abr_config))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            |State(st): State<PlaybackState>, req, next| async move {
                rate_limit_with_prefix(st, "playback_api", "playback_api_ip", req, next).await
            },
        ))
        .layer(middleware::from_fn_with_state(
            metrics,
            http_metrics_middleware,
        ))
        .with_state(state)
}

async fn streams_rate_limit_middleware(
    State(state): State<PlaybackState>,
    req: Request<Body>,
    next: Next,
) -> Response {
    rate_limit_with_prefix(state, "streams", "streams_ip", req, next).await
}

/// Builds the `/streams/{id}/*` delivery routes with optional high-throughput burst rate limiting
/// and HTTP request metrics instrumentation.
pub fn playback_stream_routes(state: PlaybackState) -> Router {
    let metrics = Arc::clone(&state.metrics);
    Router::new()
        .route("/streams/{id}/master.m3u8", get(get_master_m3u8))
        .route("/streams/{id}/manifest.mpd", get(get_manifest_mpd))
        .route("/streams/{id}/encryption.key", get(get_encryption_key))
        .route("/streams/{id}/{*path}", get(get_stream_artifact))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            streams_rate_limit_middleware,
        ))
        .layer(middleware::from_fn_with_state(
            metrics,
            http_metrics_middleware,
        ))
        .with_state(state)
}

/// Combines all playback routes (`/watch/{id}`, `/v1/videos/{id}/abr-config`, `/streams/{id}/*`)
/// without top-level CORS/security/tracing layers so `stream-api` can compose them cleanly.
pub fn playback_routes(state: PlaybackState) -> Router {
    playback_api_routes(state.clone()).merge(playback_stream_routes(state))
}

/// Builds the standalone, isolated playback-plane HTTP router serving `/streams/{id}/*`,
/// `/v1/videos/{id}/abr-config`, `/watch/{id}`, `/healthz*`, and conditional `/metrics`
/// (with zero upload, CRUD, admin, or worker routes).
pub fn build_playback_router(state: PlaybackState) -> Router {
    let middleware_state = state.http_middleware_state();
    let metrics = Arc::clone(&state.metrics);
    let expose_metrics = public_metrics_exposed(&state.config);

    let mut throttled_health = Router::new()
        .route("/healthz", get(playback_healthz))
        .route("/healthz/ready", get(playback_healthz_ready));
    if expose_metrics {
        throttled_health = throttled_health.route("/metrics", get(playback_metrics));
    } else {
        throttled_health = throttled_health.route("/metrics", any(not_found_handler));
    }
    let health_router = Router::new()
        .route("/healthz/live", get(healthz_live))
        .merge(throttled_health.layer(middleware::from_fn_with_state(
            state.clone(),
            |State(st): State<PlaybackState>, req, next| async move {
                rate_limit_with_prefix(st, "ops", "playback_ops_ip", req, next).await
            },
        )))
        .layer(middleware::from_fn_with_state(
            metrics,
            http_metrics_middleware,
        ))
        .with_state(state.clone());

    let router = health_router.merge(playback_routes(state));
    apply_http_layers(router, middleware_state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn post_cache_mpd_prefix_query_updates_signature_and_etag_across_bucket_rollovers() {
        let raw_mpd = r#"<MPD xmlns="urn:mpeg:dash:schema:mpd:2011"><Period><AdaptationSet><Representation><SegmentTemplate media="seg_$Number$.m4s"/></Representation></AdaptationSet></Period></MPD>"#;
        let base = Some("https://cdn.example.com");
        let video_id = "vid_mpd_bucket";

        let base_body = rewrite_mpd_base_url_with_query(raw_mpd, base, video_id, None);
        assert!(!base_body.contains("Policy="));

        let cached_template = CachedManifest {
            body: Arc::from(base_body),
            etag: fnv1a_64_etag(b"base"),
            content_type: "application/dash+xml",
            manifest_mode: ManifestMode::Vod,
        };

        let bucket1 = apply_mpd_prefix_query_post_cache(
            cached_template.clone(),
            base,
            video_id,
            Some("Policy=b1&Signature=sig1&Key-Pair-Id=KP1"),
        );
        let bucket2 = apply_mpd_prefix_query_post_cache(
            cached_template,
            base,
            video_id,
            Some("Policy=b2&Signature=sig2&Key-Pair-Id=KP1"),
        );

        assert!(bucket1
            .body
            .contains("<BaseURL>https://cdn.example.com/videos/vid_mpd_bucket/cmaf/</BaseURL>"));
        assert!(
            bucket1.body.contains(
                "media=\"seg_$Number$.m4s?Policy=b1&amp;Signature=sig1&amp;Key-Pair-Id=KP1\""
            ) || bucket1
                .body
                .contains("media=\"seg_$Number$.m4s?Policy=b1&Signature=sig1&Key-Pair-Id=KP1\""),
            "expected signed segment template in bucket1: {}",
            bucket1.body
        );
        assert!(bucket2
            .body
            .contains("<BaseURL>https://cdn.example.com/videos/vid_mpd_bucket/cmaf/</BaseURL>"));
        assert!(
            bucket2.body.contains(
                "media=\"seg_$Number$.m4s?Policy=b2&amp;Signature=sig2&amp;Key-Pair-Id=KP1\""
            ) || bucket2
                .body
                .contains("media=\"seg_$Number$.m4s?Policy=b2&Signature=sig2&Key-Pair-Id=KP1\""),
            "expected signed segment template in bucket2: {}",
            bucket2.body
        );
        assert!(!bucket2.body.contains("sig1"));
        assert_ne!(bucket1.etag, bucket2.etag);
    }
}
