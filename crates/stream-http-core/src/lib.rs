//! Shared HTTP authentication, caching, manifest rewriting, metrics, byte-range parsing,
//! security headers, and control-bus sync primitives for `stream-playback-api` and `stream-api`.

pub mod auth;
pub mod cache;
pub mod common;
pub mod error;
pub mod manifest;
pub mod metrics;
pub mod range;
pub mod rate_limit;

pub use auth::{
    build_auth_policy, sign_playback_token_at, verify_playback_token,
    verify_playback_token_with_exp, ApiKeyAuthPolicy, HotReloadableAuthPolicy, JwtAuthPolicy,
    OidcJwksAuthPolicy, PlaybackTokenSigner,
};
pub use cache::{
    BoundedManifestCache, BoundedReadyStatusCache, ManifestInflightSlot, ManifestSingleflightError,
    SingleflightErrorKind,
};
pub use common::{
    apply_http_layers, auth_context_from_headers, build_cors_layer, build_cors_layer_with_security,
    build_playback_signer, build_worker_metrics_router, current_request_peer_addr, dynamic_auth,
    effective_allow_public_streams, effective_auth_mode, effective_playback_signer,
    extract_forwarded_proto, healthz_live, http_metrics_middleware, is_https_request,
    is_trusted_proxy_ip, probe_readiness, public_metrics_exposed, redact_uri_for_logs,
    render_prometheus_response, resolve_storage_with_sync, spawn_control_bus_listener,
    verify_playback_query_token, CompressTextAndManifests, ControlBusSyncDeps, HttpMiddlewareState,
    LivenessResponse, ReadinessResponse, RuntimePolicyCache,
};
pub use error::{json_error_response, ApiError};
pub use manifest::{
    apply_query_params_to_mpd_segments, collect_media_playlist_uris,
    collect_storyboard_vtt_targets, filter_and_rewrite_m3u8, propagate_playback_token_to_hls,
    propagate_playback_token_to_mpd, propagate_playback_token_to_vtt, rewrite_media_playlist_m3u8,
    rewrite_media_playlist_m3u8_with_map, rewrite_mpd_base_url, rewrite_mpd_base_url_with_query,
    rewrite_storyboard_vtt, rewrite_storyboard_vtt_with_map,
};
pub use metrics::PrometheusMetricsRecorder;
pub use range::{parse_http_range, RangeError};
pub use rate_limit::{extract_client_ip, extract_client_ip_from_parts, TokenBucketRateLimiter};
