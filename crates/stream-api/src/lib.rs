//! HTTP API, manifest rewriting, and byte-range parsing for the video streaming service.

pub mod manifest;
pub mod range;

pub use manifest::{filter_and_rewrite_m3u8, rewrite_media_playlist_m3u8, rewrite_mpd_base_url};
pub use range::{parse_http_range, RangeError};
