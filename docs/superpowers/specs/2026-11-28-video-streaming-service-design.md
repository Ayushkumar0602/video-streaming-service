# Video Streaming Service — MVP Design Specification

**Date:** 2026-11-28  
**Status:** Ready for Approval (Builder Check Completed)  
**Selected Approach:** Option 1 — Rust Modular Monolith + Managed `FFmpeg` / `Shaka Packager` Subprocesses

---

## 1. Intent & Why

Build an **open-source, self-hostable, YouTube-grade adaptive bitrate (ABR) video streaming service** engineered around strict **Low-Level Design (LLD)** boundaries. Any developer should be able to configure storage/delivery paths and run the service locally on day one at near-zero cost, embed it behind multiple external client apps or dashboards via clean APIs, and scale out later (S3/R2, distributed workers, live streaming, auth/DRM) without breaking existing contracts.

---

## 2. Goals, Non-Goals & Anti-Goals

### Goals (MVP)
- **End-to-End Local VOD Pipeline:** Upload video (resumable chunked or direct PUT) → probe (`ffprobe`) → transcode ABR ladder (`ffmpeg`) → package CMAF `fMP4` (`Shaka Packager v3`, with FFmpeg `fMP4` fallback) → stream HLS (`master.m3u8`) and DASH (`manifest.mpd`).
- **Strictly Decoupled LLD Core:** Every volatile boundary (`StorageBackend`, `MetadataStore`, `JobQueue`, `TranscodeEngine`, `Packager`, `AuthPolicy`) lives behind clean Rust traits in `stream-core`.
- **Configurable Storage & Delivery:** Swap LocalFS (`./data`) and S3-compatible object storage (`OpenDAL`) via `stream.toml` / env vars.
- **Cost & Compute Efficiency:** Single-storage CMAF (`fMP4` shared across HLS & DASH), no-upscale ABR ladder, capped-CRF rate control, auto-detected hardware acceleration (`VideoToolbox` / `NVENC` / `VAAPI` / `QSV` / CPU), and optional raw-source cleanup after encoding.
- **Multi-Client Ready + Decoupled Reference UI:** Headless REST API + optional static web player/studio (`hls.js` / `shaka-player`) built strictly as a consumer of the public API.

### Non-Goals (Deferred to Future Scope via LLD Seams)
- Live stream ingestion (RTMP / WHIP / SRT) — modeled in `VideoAsset` / `IngestSource` boundaries, not implemented in MVP.
- Multi-tenant API keys, signed/expiring playback URLs, and CENC/CBCS DRM encryption — modeled via `AuthPolicy` / `EncryptionConfig` seams, no-op in MVP.
- Distributed chunk-level MapReduce transcoding, VMAF per-scene analysis, and multi-CDN brokering.

### Anti-Goals
- Do **not** couple the web dashboard/player to internal Rust crates or local file paths.
- Do **not** buffer full video files in RAM during upload or playback.
- Do **not** generate separate `.ts` and `fMP4` segment copies (CMAF single-storage only).
- Do **not** require Kafka, Redis, Kubernetes, or cloud accounts to run locally.

---

## 3. Constraints & Target Environment

- **Primary Runtime:** Rust (2021 edition) workspace (`axum`, `tokio`, `opendal`, `sqlx`, `figment`, `tracing`).
- **External Media Binaries:** `ffmpeg` + `ffprobe` required; `packager` (Shaka Packager v3) strongly recommended for dual HLS+DASH CMAF, with an `ffmpeg` HLS-fMP4 fallback when `packager` is absent.
- **Local Host Compatibility:** Must run natively on macOS (Apple Silicon `arm64`, leveraging `h264_videotoolbox` when available) and Linux (`amd64` / `arm64`), plus via a reproducible Docker/Compose setup bundling `ffmpeg` + `shaka-packager`.
- **Single-Process or Split-Process:** Same binary supports `--mode all` (API + background worker for local MVP) or `--mode api` / `--mode worker` for multi-process scaling.

---

## 4. Approaches Considered & Selection

| Approach | Summary | Why Kept / Dropped |
| :--- | :--- | :--- |
| **Option 1: Rust Modular Monolith + Managed `FFmpeg`/`Shaka` Subprocesses *(Selected)*** | Rust (`axum` + `opendal` + `sqlx`) orchestrating `ffmpeg`/`packager` behind strict traits. | Best balance of zero-GC streaming performance, tiny idle RAM, crash isolation on untrusted uploads, MIT/Apache licensing, and clean LLD extensibility. |
| **Option 2: Go Control Plane (`tusd` + `gocloud.dev`) + Subprocesses** | Go HTTP/tus server wrapping `ffmpeg`/`packager`. | Fast initial build, but GC pauses/heap overhead and Cgo friction if moving live media packet handling in-process later. |
| **Option 3: Rust Native In-Process `libav*` (`rsmpeg`)** | Direct C FFI linking FFmpeg libraries and writing ISOBMFF boxes in Rust. | Complex `unsafe` FFI, decoder crashes kill worker process, GPL/LGPL linking friction, harder cross-platform dev setup. |

---

## 5. MVP Architecture & Component Design

### Workspace Crates
- `stream-core`: Domain models (`VideoAsset`, `VideoStatus`, `Rendition`, `AbrProfile`, `Codec` enum, `TranscodeJob`), `Config`, and async port traits (`StorageBackend`, `MetadataStore`, `JobQueue`, `TranscodeEngine`, `Packager`, `AuthPolicy`, `WebhookNotifier`).
- `stream-storage`: `OpenDalStorage` supporting `fs` (local directory) and `s3` (AWS S3 / R2 / MinIO), resumable chunked upload handles (`init_upload` / `append_upload_chunk` / `finalize_upload`), plus `public_base_url` rewriting.
- `stream-metadata`: `SqliteMetadataStore` with embedded migrations (`videos`, `renditions`, `upload_sessions`, `jobs`).
- `stream-queue`: `SqliteJobQueue` with atomic claim, lease expiration (`lease_seconds`), heartbeat, and retry backoff so restarts never lose in-flight jobs.
- `stream-media`:
  - `FfprobeInspector`: JSON probe of resolution, fps, duration, codecs, audio presence.
  - `AbrLadderPlanner`: Filters configured ladder (`360p`, `480p`, `720p`, `1080p`, plus optional custom overrides) using **no-upscale**, handles landscape & vertical/portrait ratios cleanly, enforces `2s` GOP + `6s` segment alignment.
  - `FfmpegTranscoder`: **H.264 + AAC** single-decode multi-output filtergraph with auto-detected HW accel (`videotoolbox` → `nvenc` → `qsv` → `vaapi` → `libx264`), capped CRF, and `poster.jpg` thumbnail extraction. *(AV1 deferred to v1.1 via `Codec` enum — Agent Call).*
  - `ShakaPackager` (+ `FfmpegHlsFallbackPackager`): Consumes normalized intermediate MP4s (`video_{rung}.mp4` + optional `audio.m4a`) from `FfmpegTranscoder`. `ShakaPackager` emits unified CMAF `init.mp4` + `.m4s` + `master.m3u8` + `manifest.mpd`. `FfmpegHlsFallbackPackager` emits a valid HLS-only `fMP4` layout via `-c copy -f hls -hls_segment_type fmp4` (muxed audio per variant allowed in fallback mode — *Agent Call*).
- `stream-api`: `axum` REST + strict `tus` v1.0.0 server + CORS + manifest URI rewriting + optional `web/` static UI mount.
- `stream-server`: Binary entrypoint loading `stream.toml` / `STREAM_*` env vars, running migrations, detecting media binaries/HW encoders, and launching API + worker loops (plus `HttpWebhookNotifier` via `reqwest` with bounded retries & HMAC-SHA256 signing when configured — *Agent Call*).

### Video Lifecycle State Machine
`uploading` → `queued` → `processing` (tracks `progress_pct` 0–100) → `ready` | `failed` | `deleted` (active cancellation)

---

## 6. MVP Configuration & API Surface

### Developer Configuration (`stream.toml` / `STREAM_*` Env Vars)
```toml
[server]
host = "0.0.0.0"
port = 8080
mode = "all" # "all" | "api" | "worker"
cors_allowed_origins = ["*"]
max_upload_bytes = 5368709120 # 5 GiB default

[storage]
backend = "local" # "local" | "s3"
local_root = "./data/storage"
# s3_bucket = ""
# s3_region = "us-east-1"
# s3_endpoint = ""
# public_base_url = "" # optional CDN/S3 base URL; rewrites segment/variant URIs inside manifests
delete_raw_after_ready = false

[database]
url = "sqlite://./data/stream.db?mode=rwc"

[transcoder]
accel = "auto" # "auto" | "videotoolbox" | "nvenc" | "qsv" | "vaapi" | "cpu"
packager = "auto" # "auto" (shaka if present, else ffmpeg) | "shaka" | "ffmpeg"
max_concurrent_jobs = 2
segment_duration_secs = 6
keyframe_interval_secs = 2
profiles = ["360p", "480p", "720p", "1080p"]
raw_staging_dir = "./data/tmp"

# Optional custom ladder definitions (Agent Call: H.264+AAC presets + optional custom overrides)
# [transcoder.custom_profiles.540p]
# max_width = 960
# max_height = 540
# crf = 22
# maxrate_kbps = 1800
# audio_kbps = 128

[webhooks]
# url = "https://example.com/hooks/video"
# secret = "hmac-secret"
timeout_secs = 5
max_retries = 3
```

### HTTP Endpoints (v1)
| Method & Path | Purpose | Notes |
| :--- | :--- | :--- |
| `GET /healthz` | Liveness + binary/storage diagnostics | Reports `ffmpeg`, `packager`, HW accel detected |
| `POST /v1/videos` | Create video asset & upload session | Accepts optional `filename`, `title`, `webhook_url`, `Upload-Length` (`tus` v1.0.0 `Tus-Resumable: 1.0.0`, `Location`, `Tus-Extension: creation`); returns `video_id`, `upload_url` |
| `HEAD /v1/uploads/{upload_id}` | Tus v1.0.0 offset query | Returns `Tus-Resumable: 1.0.0`, `Upload-Offset`, `Upload-Length`, `Cache-Control: no-store` |
| `PATCH /v1/uploads/{upload_id}` | Tus v1.0.0 resumable chunk append | Requires `Content-Type: application/offset+octet-stream` + exact `Upload-Offset`; streams via `StorageBackend::append_upload_chunk`; final byte enqueues `TranscodeJob` |
| `PUT /v1/uploads/{upload_id}` | Single-request streaming upload (dev shortcut) | Streams directly to `StorageBackend` and enqueues `TranscodeJob` |
| `GET /v1/videos` | List videos (paginated) | Used by developer dashboards & reference UI |
| `GET /v1/videos/{id}` | Video status, metadata, renditions, stream URLs | Always returns API `hls_url` (`/streams/{id}/master.m3u8`) and `dash_url` (when DASH packaged), plus `direct_hls_url`/`direct_dash_url` if `public_base_url` is set |
| `DELETE /v1/videos/{id}` | Delete video, cancel active work & clean storage | Actively aborts `uploading`/`processing` (marks `deleted`, signals `CancellationToken` to kill `ffmpeg`/`packager`, prevents late worker commit), deletes stored objects |
| `GET /streams/{id}/master.m3u8` | HLS multivariant playlist | Supports `?profiles=360p,720p` (`400` if zero requested profiles exist); rewrites variant/segment base URIs to `public_base_url` if set; **`202 Accepted`** JSON if not `ready` |
| `GET /streams/{id}/manifest.mpd` | MPEG-DASH manifest | **`202 Accepted`** if not `ready`; **`404 Not Found`** (`dash_not_available`) if `ready` in HLS-only fallback mode; rewrites base URL if `public_base_url` set |
| `GET /streams/{id}/*path` | Serve media playlists, `init.mp4`, `.m4s`, `poster.jpg` | `Accept-Ranges: bytes`, `206 Partial Content`, `Cache-Control: public, max-age=31536000, immutable` on `.m4s`/`init.mp4` |

---

## 7. Design Calls Made (From Builder Review)

1. **Upload Chunking & `tus` Protocol (Agent Call):** Implemented strict `tus` v1.0.0 core (`Creation` with `Upload-Length` required upfront, `HEAD`, `PATCH`) for `tus-js-client` compatibility plus `PUT` shortcut, backed by explicit `init_upload` / `append_upload_chunk` / `finalize_upload` methods on `StorageBackend` so S3 Multipart and multi-API-replica deployments work without rewriting ingestion.
2. **CDN `public_base_url` & `?profiles=` Semantics (Agent Call):** `hls_url`/`dash_url` always route through `stream-api` so `202 Accepted` readiness and `?profiles=` filtering work consistently; when `public_base_url` is configured, manifest handlers rewrite segment/variant paths to point directly at `{public_base_url}` so heavy `.m4s` traffic bypasses the API. `?profiles=` filters `master.m3u8` in MVP (returning `400` if none match) and is not applied to DASH `.mpd` in MVP.
3. **FFmpeg Fallback Layout & `.mpd` Readiness (Agent Call):** `FfmpegTranscoder` emits normalized per-rung MP4 intermediates; `FfmpegHlsFallbackPackager` outputs a valid HLS-only `fMP4` tree (muxed audio allowed in fallback). `manifest.mpd` returns `202` while processing and `404` once `ready` if DASH was not packaged.
4. **Webhooks & Active Cancellation on `DELETE` (Agent Call):** Included real async HTTP `POST` webhook delivery (`video.ready` / `video.failed`) with optional HMAC-SHA256 signing and 3x retry when a URL is configured (no-op otherwise). `DELETE /v1/videos/{id}` actively cancels in-flight uploads/transcodes via `CancellationToken` + `Child::kill()` and guards worker completion writes.
5. **Codecs & Profiles in MVP (Agent Call):** Strictly **H.264 + AAC** in MVP (`AV1` deferred to v1.1 behind `Codec` enum), supporting built-in presets plus optional `[transcoder.custom_profiles.<name>]` overrides in `stream.toml`.

---

## 8. Error Handling, Resilience & Verification Strategy

- **Upload Safety:** Enforce configurable max upload size (`max_upload_bytes`), validate `Upload-Offset` strictly on tus `PATCH`, reject invalid MIME/probe results before transcoding.
- **Worker Crash Recovery:** SQLite job lease (`lease_expires_at`) + bounded retries (`max_attempts = 3`) ensures killed processes don't leave videos stuck in `processing`.
- **Temp Disk Hygiene:** Each job works in `{raw_staging_dir}/{job_id}/` and removes it on completion or failure.
- **Verification Plan:**
  - Unit tests for `AbrLadderPlanner` (no-upscale, portrait video, no-audio, even dimensions), HTTP `Range` parser, tus offset validation, and `?profiles=` manifest filtering.
  - Integration tests using synthetic FFmpeg testsrc videos (`testsrc2` + `sine`) verifying full upload → transcode → `master.m3u8` / `.m4s` delivery + `202` → `200` transition.
  - Spec validation with `ffprobe` on generated `.m4s` + `init.mp4` segments and headless playback check in the decoupled `web/` player.

---

## 9. Left to the Builder (Explicitly Delegated)

- Exact SQLite schema column types, migration numbering, and index definitions.
- Exact Rust crate patch versions in `Cargo.toml` and internal module file splits inside each crate.
- Exact visual styling of the decoupled `web/` reference player & upload UI (Tailwind/vanilla HTML+JS using `hls.js` / `shaka-player`).
- Exact `Dockerfile` and `docker-compose.yml` multi-stage build details bundling Rust binary + `ffmpeg` + `shaka-packager`.
