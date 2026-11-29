//! HTTP API, manifest rewriting, and byte-range parsing for the video streaming service.

pub mod cache;
pub mod error;
pub mod manifest;
pub mod range;
pub mod routes;
pub mod state;

pub use cache::{BoundedManifestCache, BoundedReadyStatusCache};
pub use error::ApiError;
pub use manifest::{
    filter_and_rewrite_m3u8, rewrite_media_playlist_m3u8, rewrite_mpd_base_url,
    rewrite_storyboard_vtt,
};
pub use range::{parse_http_range, RangeError};
pub use routes::{base_api_router, build_router};
pub use state::{auth_context_from_headers, AppState};
