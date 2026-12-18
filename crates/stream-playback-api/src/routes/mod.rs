//! Stream delivery routes and router composition for HLS, DASH, CMAF segments, and thumbnails.

mod abr;
mod common;
mod manifests;
mod segments;
mod signing;

use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderValue, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{any, get};
use axum::Router;
use stream_http_core::{
    apply_http_layers, extract_client_ip, healthz_live, http_metrics_middleware, json_error_response,
    public_metrics_exposed,
};

pub use abr::{
    get_video_abr_config, playback_healthz, playback_healthz_ready, playback_metrics, watch_video,
    PlaybackHealthResponse,
};
pub use common::{MasterPlaylistQuery, StreamAuthQuery};
pub use manifests::{get_encryption_key, get_manifest_mpd, get_master_m3u8};
pub use segments::get_stream_artifact;

use crate::PlaybackState;

async fn not_found_handler() -> StatusCode {
    StatusCode::NOT_FOUND
}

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

/// Builds the playback API sub-routes (`/watch/{id}` and `/v1/videos/{id}/abr-config`)
/// with HTTP request metrics instrumentation.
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
    use std::sync::Arc;

    use stream_core::{CachedManifest, ManifestMode};
    use stream_http_core::rewrite_mpd_base_url_with_query;

    use super::common::fnv1a_64_etag;
    use super::signing::apply_mpd_prefix_query_post_cache;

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
