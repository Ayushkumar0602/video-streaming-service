//! Wildcard `/streams/{id}/{*path}` handler for media playlists, VTT storyboards, CMAF segments, and thumbnails.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::stream::StreamExt;
use stream_core::{CoreError, EdgeSigningMode, ManifestCacheKey, StorageKeys};
use stream_http_core::{
    json_error_response, parse_http_range, propagate_playback_token_to_hls,
    propagate_playback_token_to_vtt, resolve_storage_with_sync, rewrite_media_playlist_m3u8,
    rewrite_storyboard_vtt, ApiError, RangeError,
};

use super::common::{
    artifact_cache_policy, artifact_etag, artifact_headers, authorize_stream_access, cache_headers,
    cached_manifest_response, ensure_video_ready, fetch_or_render_manifest_template,
    if_none_match_matches, is_m3u8_path, is_manifest_or_vtt_path, log_stream_delivery,
    manifest_cache_policy, mime_type_for_path, record_storage_error_if_unexpected,
    redirect_cache_policy_with_ttl, scoped_manifest_variant_key, StreamAuthQuery,
};
use super::signing::{
    apply_query_token_post_cache, resolve_effective_delivery, sign_media_playlist_template,
    sign_storyboard_vtt_template,
};
use crate::PlaybackState;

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
