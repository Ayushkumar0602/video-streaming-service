//! Lean HTTP playback API for `/streams/{id}/*`, `/v1/videos/{id}/abr-config`, `/watch/{id}`,
//! and read-only health/readiness/metrics probes.

pub mod routes;
pub mod state;

pub use routes::{
    build_playback_router, get_encryption_key, get_manifest_mpd, get_master_m3u8,
    get_stream_artifact, get_video_abr_config, playback_api_routes, playback_routes,
    playback_stream_routes, watch_video, PlaybackHealthResponse,
};
pub use state::{spawn_playback_control_bus_listener, PlaybackState};
