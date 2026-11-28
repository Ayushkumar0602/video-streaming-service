# Stage 8 LLD Implementation Plan — 2s Single-File CMAF, Bounded Manifest Cache, Selective Compression & Storyboard Sprites

**Goal:** Deliver the approved Today LLD improvements on top of `feat/mvp` following SOLID principles with zero performance or UX regression and thorough edge-case coverage.

## Scope & Architecture

### Task 1: Core Domain, DIP Ports & Additive Metadata Migration (`stream-core`, `stream-metadata`, `stream-server`)
- **`PackagingLayout` (`MultiSegment` | `SingleFileByteRange`):**
  - Default VOD layout = `SingleFileByteRange` and default `segment_duration_secs = 2` (aligned with `keyframe_interval_secs = 2`).
  - Helper `resolve_effective_packaging_layout(ManifestMode, PackagingLayout)` automatically enforces `MultiSegment` when `ManifestMode::LiveSlidingWindow` is requested.
  - Backwards compatibility: existing `MultiSegment` videos remain untouched and playable; `AppConfig::validate()` ensures divisibility invariants cleanly.
- **`ManifestCache` DIP Port (`stream-core::ports`):**
  - `ManifestCacheKey { video_id, artifact_path, variant_key }`, `CachedManifest { body: Arc<str>, etag: String, content_type: &'static str, manifest_mode: ManifestMode }`, `ManifestCache` trait (`get`, `put`, `invalidate_video`), and `NoopManifestCache` (zero-dependency unit-test default).
- **Storyboard Keys & Metadata (`stream-core::keys`, `domain`, `stream-metadata`):**
  - `StorageKeys::storyboard_sprite(&id)` (`videos/{id}/thumbnails/sprite.jpg`), `StorageKeys::storyboard_vtt(&id)` (`videos/{id}/thumbnails/storyboard.vtt`).
  - `TranscodeArtifacts` adds `storyboard_sprite_path: Option<PathBuf>`, `storyboard_vtt_path: Option<PathBuf>`.
  - `VideoAsset` & `MarkReadyUpdate` add `storyboard_key: Option<String>`.
  - Additive SQLite migration `0002_storyboard.sql` (`ALTER TABLE videos ADD COLUMN storyboard_key TEXT`) — zero extra per-row `stat()` I/O in `list_videos`.

### Task 2: Bounded Hot `ManifestCache`, Selective `gzip`/`br` Compression & Storyboard Serving (`stream-api`, `stream-server`)
- **Selective HTTP Compression (`Cargo.toml` + `stream-api/src/routes/mod.rs`):**
  - Enable `tower-http` `compression-gzip` + `compression-br` features.
  - Attach `CompressionLayer` with a strict predicate: compress ONLY `application/vnd.apple.mpegurl`, `application/dash+xml`, `application/json`, `text/vtt`, and `text/*` responses with NO `Content-Range` header (so `.m4s`/`.mp4`/`.jpg` and `206` byte ranges are never compressed).
- **Bounded LRU `BoundedManifestCache` (`stream-api/src/cache.rs`):**
  - Bounded by both `max_entries` (e.g. `2048`) and `max_bytes` (e.g. `32 MiB`) with O(1)/clean eviction, storing `Arc<str>` + precomputed `ETag` (`304 Not Modified` hits zero disk I/O and zero string allocations!).
  - Only caches `ManifestMode::Vod` (never `LiveSlidingWindow`, never `202`/`4xx`), canonicalizes `?profiles=` keys, rejects absurd filter queries (> 16 profiles / > 256 chars), and calls `manifest_cache.invalidate_video(&id)` on `DELETE /v1/videos/{id}`.
- **Storyboard Serving (`streams.rs` & `videos.rs`):**
  - Serve `storyboard.vtt` (`text/vtt; charset=utf-8` + optional `public_base_url` sprite URI rewriting) and `sprite.jpg` (`image/jpeg` + `ETag`/`304`/`Range`).
  - Expose `storyboard_vtt_url` on `VideoResponse`.

### Task 3: `2s` Single-File Byte-Range Packagers, Non-Fatal Storyboard Sprites & Seek Scrub UI (`stream-media`, `stream-worker`, `web/`)
- **`FfmpegHlsFallbackPackager` & `ShakaPackager`:**
  - Add layout-aware `build_ffmpeg_packager_args_for_layout` (`-hls_flags single_file+independent_segments` -> `v_{name}/media.mp4`) and `build_shaka_args_for_layout` (`output=.../v_{name}/media.mp4`, `a_default/media.mp4`), normalizing `%2F` inside `<BaseURL>` tags in `manifest.mpd` so Axum `*path` routes cleanly. Keep `MultiSegment` tests & paths intact.
- **`FfmpegTranscoder` & `orchestrator.rs`:**
  - Add pure `compute_storyboard_plan(duration_secs)` (dynamic `1..=10s` interval, compact `cols x rows` sprite grid so short clips don't pad blank tiles, skipped `< 0.5s` / non-finite durations) and `build_storyboard_vtt(...)` with **non-fatal fallback** if sprite generation fails.
  - Upload `sprite.jpg` + `storyboard.vtt` cleanly in `orchestrator.rs` and persist `storyboard_key`.
- **Frontend Scrub Tooltip & Byte-Range Probe (`web/`):**
  - Parse `storyboard_vtt_url` lazily, render a smooth YouTube-style hover thumbnail preview strip when seeking (`#scrub-bar-wrap`), gracefully hidden on legacy videos without `storyboard_vtt_url`.
  - Update `resolveFirstSegmentTarget` to support single-file `#EXT-X-BYTERANGE` playlists cleanly.
