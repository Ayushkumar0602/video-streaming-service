//! Control-plane HTTP API, upload lifecycle, admin ops, and full single-node composition.

pub use stream_http_core::{auth, cache, error, manifest, metrics, range};

pub mod rate_limit;
pub mod routes;
pub mod state;

pub use auth::{
    build_auth_policy, sign_playback_token_at, verify_playback_token, ApiKeyAuthPolicy,
    HotReloadableAuthPolicy, JwtAuthPolicy, OidcJwksAuthPolicy, PlaybackTokenSigner,
};
pub use cache::{BoundedManifestCache, BoundedReadyStatusCache};
pub use error::ApiError;
pub use manifest::{
    filter_and_rewrite_m3u8, propagate_playback_token_to_hls, propagate_playback_token_to_mpd,
    propagate_playback_token_to_vtt, rewrite_media_playlist_m3u8, rewrite_mpd_base_url,
    rewrite_storyboard_vtt,
};
pub use metrics::PrometheusMetricsRecorder;
pub use range::{parse_http_range, RangeError};
pub use rate_limit::TokenBucketRateLimiter;
pub use routes::health::build_worker_metrics_router;
pub use routes::internal_workers::{
    build_worker_http_router, build_worker_http_router_with_metrics, WorkerHttpHandler,
};
pub use routes::{
    base_api_router, build_admin_router, build_control_plane_router, build_router,
    redact_uri_for_logs,
};
pub use state::{
    auth_context_from_headers, spawn_api_control_bus_listener, AppState, IdempotencyLockPool,
    RuntimePolicyCache,
};
