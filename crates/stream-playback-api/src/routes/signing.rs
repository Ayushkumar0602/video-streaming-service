//! Effective edge delivery resolution and post-cache URL/query signing helpers for playback manifests.

use std::collections::HashMap;
use std::sync::Arc;

use futures_util::stream::{self, StreamExt};
use stream_core::{
    CachedManifest, CoreError, EdgeDeliveryPolicySpec, EdgeSigningMode, ManifestMode,
    RuntimePolicySnapshot, StorageBackend, StorageKeys,
};
use stream_http_core::{
    collect_media_playlist_uris, collect_storyboard_vtt_targets,
    rewrite_media_playlist_m3u8_with_map, rewrite_mpd_base_url_with_query,
    rewrite_storyboard_vtt_with_map, ApiError,
};

use super::common::{
    fnv1a_64_etag, normalized_public_base_url, private_token_cache_control, private_token_vary,
    read_storage_utf8, StreamAuth, StreamCachePolicy,
};
use crate::PlaybackState;

#[derive(Debug, Clone)]
pub(crate) struct EffectiveDeliveryConfig {
    pub(crate) edge_signing_mode: EdgeSigningMode,
    pub(crate) signed_url_ttl_secs: u64,
    pub(crate) cloudfront_prefix_bucket_secs: u64,
    pub(crate) redirect_segments_to_public_url: bool,
    pub(crate) direct_segment_uris: bool,
    pub(crate) public_base_url: Option<String>,
    pub(crate) profile_edge_delivery: Option<String>,
}

impl EffectiveDeliveryConfig {
    pub(crate) fn is_proxy_forced(&self) -> bool {
        self.profile_edge_delivery.as_deref() == Some("proxy")
    }

    pub(crate) fn is_presigned_forced(&self) -> bool {
        self.profile_edge_delivery.as_deref() == Some("presigned")
            || self.edge_signing_mode == EdgeSigningMode::PresignedGet
    }

    pub(crate) fn requires_dynamic_segment_signing(&self, state: &PlaybackState) -> bool {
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

    pub(crate) fn static_media_rewrite_base(&self, state: &PlaybackState) -> Option<String> {
        if !state.effective_allow_public_streams()
            || !self.direct_segment_uris
            || self.is_proxy_forced()
            || self.is_presigned_forced()
        {
            return None;
        }
        self.public_base_url.clone()
    }

    pub(crate) fn master_or_mpd_rewrite_base(&self, state: &PlaybackState) -> Option<String> {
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

pub(crate) fn resolve_effective_delivery(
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

pub(crate) async fn is_aes128_enabled_for_video(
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
    let Ok(storage) = stream_http_core::resolve_storage_with_sync(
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

pub(crate) fn signed_manifest_cache_policy(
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

pub(crate) fn validated_video_asset_key(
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
pub(crate) async fn sign_media_playlist_template(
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
pub(crate) async fn sign_storyboard_vtt_template(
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

pub(crate) fn apply_mpd_prefix_query_post_cache(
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

pub(crate) fn apply_query_token_post_cache<F>(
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
