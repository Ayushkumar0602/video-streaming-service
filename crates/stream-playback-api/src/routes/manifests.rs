//! Master HLS (`master.m3u8`), DASH (`manifest.mpd`), and AES-128 key delivery handlers.

use std::time::Instant;

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use stream_core::{CoreError, EdgeSigningMode, ManifestCacheKey, StorageKeys};
use stream_http_core::{
    filter_and_rewrite_m3u8, json_error_response, propagate_playback_token_to_hls,
    propagate_playback_token_to_mpd, resolve_storage_with_sync, rewrite_mpd_base_url_with_query,
    ApiError,
};

use super::common::{
    authorize_stream_access, cached_manifest_response, ensure_video_ready,
    fetch_or_render_manifest_template, log_stream_delivery, manifest_cache_policy,
    parse_profiles_query, redirect_cache_policy_with_ttl, scoped_manifest_variant_key,
    MasterPlaylistQuery, StreamAuthQuery,
};
use super::signing::{
    apply_mpd_prefix_query_post_cache, apply_query_token_post_cache, is_aes128_enabled_for_video,
    resolve_effective_delivery,
};
use crate::PlaybackState;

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
    .then_some(delivery.public_base_url.as_deref())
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
