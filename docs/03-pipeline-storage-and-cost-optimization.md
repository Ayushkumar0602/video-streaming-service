# 03 — Processing Pipeline, Storage & Cost Optimization

## 1. End-to-End VOD Processing Pipeline

Every uploaded video flows through six deterministic, observable stages. No stage ever buffers an entire video file into RAM.

```mermaid
sequenceDiagram
    participant C as Client / App
    participant API as HTTP API (Axum)
    participant ST as StorageBackend (OpenDAL)
    participant DB as MetadataStore (SQLite/PG)
    participant Q as JobQueue
    participant W as Worker (FFmpeg + Shaka)

    C->>API: POST /v1/videos (create asset + upload session)
    API->>DB: Insert video (status = uploading)
    API-->>C: 201 Created (video_id, upload_url)
    C->>API: PATCH /v1/uploads/{id} (resumable chunks / stream)
    API->>ST: Stream chunks to videos/{id}/raw/source
    C->>API: Final chunk received
    API->>DB: Update status = queued
    API->>Q: Enqueue TranscodeJob(video_id)
    API-->>C: 200 OK (status = queued)

    Q->>W: Pop TranscodeJob
    W->>DB: Update status = processing
    W->>W: 1. ffprobe source metadata
    W->>W: 2. Plan ABR ladder (no upscale)
    W->>W: 3. FFmpeg transcode (aligned GOPs + capped CRF) + poster thumbnail
    W->>W: 4. Shaka Packager -> CMAF fMP4 + master.m3u8 + manifest.mpd
    W->>ST: Upload/commit cmaf/ + thumbnails/ (+ optional raw cleanup)
    W->>DB: Update status = ready, duration, renditions
    opt Webhook configured
        W-->>C: POST webhook (video.ready)
    end
```

### Stage-by-Stage Breakdown

#### Stage 1: Resumable Chunked Ingestion (`IngestPort`)
- Implements **strict `tus` v1.0.0 core** (`POST` creation with `Upload-Length` returning `Location` & `Tus-Resumable: 1.0.0`, `HEAD` returning `Upload-Offset`, and `PATCH` with `application/offset+octet-stream`) so standard `tus-js-client` SDKs work out of the box, plus a single-request `PUT /v1/uploads/{id}` shortcut for quick CLI testing.
- Streams chunks through `StorageBackend::append_upload_chunk` (`LocalFS` writes/appends directly under `uploads/{upload_id}/data`; future `S3` adapter maps to S3 Multipart Upload with >=5 MiB buffering and persisted part ETags in `MetadataStore`), then atomically commits to `videos/{video_id}/raw/source.{ext}`—keeping API RAM flat (<16 MB per upload even for multi-GB 4K files).

#### Stage 2: Media Probing & Validation (`ffprobe`)
- Extracts width, height, frame rate (`r_frame_rate`), duration, pixel format, video/audio codecs, and bitrates as JSON.
- Rejects corrupt, zero-frame, or non-video payloads immediately with a clear `failed` reason before wasting transcode CPU.

#### Stage 3: Smart ABR Ladder Planner (Pure Domain Logic)
- Enforces the **No-Upscale Rule**: if the source is `1280x720`, the planner only builds `720p`, `480p`, `360p`—never `1080p`.
- Preserves source aspect ratio (handles vertical 9:16 shorts/reels cleanly by scaling on the **short edge** or fitting within bounding boxes with even dimensions divisible by 2).
- Default VOD ladder (fully configurable in `stream.toml`):

| Rung | Max Dimensions (Landscape) | Target CRF (H.264) | Maxrate Cap | Bufsize | Audio |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `1080p` | `1920x1080` | `21` | `5000 kbps` | `10000 kbps` | Shared `128k` AAC |
| `720p` | `1280x720` | `22` | `2800 kbps` | `5600 kbps` | Shared `128k` AAC |
| `480p` | `854x480` | `23` | `1400 kbps` | `2800 kbps` | Shared `128k` AAC |
| `360p` | `640x360` | `24` | `800 kbps` | `1600 kbps` | Shared `96k` or `128k` AAC |

*(If source has no audio track, the planner automatically omits the audio stream map instead of failing.)*

#### Stage 4: GOP-Aligned Transcoding (`FFmpeg`)
- Single-pass multi-output filtergraph (`split` + `scale`) decodes the source **once** and encodes all ladder rungs in parallel—cutting decode CPU by up to 4x compared to running 4 separate FFmpeg invocations on a single node.
- Locks keyframes across every rung:
  - `-g {fps * 2}` (2-second keyframe interval)
  - `-keyint_min {fps * 2}`
  - `-sc_threshold 0` (disables variable scene-cut IDR injection)
  - `-flags +cgop` (closed GOP)
- Emits a poster thumbnail (`thumbnails/poster.jpg`) at `10%` of video duration (avoiding black intro frames).

#### Stage 5: Unified CMAF Packaging (`Shaka Packager v3`)
- Packages all video rungs + single shared audio stream into **CMAF `fMP4`** (`init.mp4` + 6-second `.m4s` segments) plus:
  - `cmaf/master.m3u8` + per-rung `playlist.m3u8` (HLS v7+)
  - `cmaf/manifest.mpd` (MPEG-DASH)
- Relative paths inside all manifests ensure outputs work identically from `http://localhost:8080/streams/{id}/...`, Nginx, or any CDN origin.

#### Stage 6: Post-Processing Cleanup & Webhook Notification
- Cleans local scratch working directories deterministically (even on error, via RAII `Drop` / cleanup guard).
- Applies configurable raw source policy (`keep`, `delete_after_transcode`, or future `archive_tier`).
- Fires optional webhook (`video.ready` / `video.failed`) so external developer platforms update their UI without polling.

---

## 2. Unified Storage Layout (Local Disk & S3-Compatible)

Every storage backend (`LocalFS`, `S3`, `Cloudflare R2`, `MinIO`) shares the exact same key hierarchy rooted at a developer-configured prefix:

```text
{storage_root}/
└── videos/
    └── {video_id}/
        ├── raw/
        │   └── source.mp4               # Optional retention after processing
        ├── cmaf/
        │   ├── master.m3u8              # HLS Multivariant Playlist (short/no cache)
        │   ├── manifest.mpd             # MPEG-DASH MPD (short/no cache)
        │   ├── v_1080p/
        │   │   ├── playlist.m3u8
        │   │   ├── init.mp4             # Immutable init box
        │   │   ├── seg_00001.m4s        # Immutable 6s media segment
        │   │   └── ...
        │   ├── v_720p/
        │   ├── v_480p/
        │   ├── v_360p/
        │   └── a_default/
        │       ├── playlist.m3u8
        │       ├── init.mp4
        │       └── seg_00001.m4s
        └── thumbnails/
            └── poster.jpg
```

### Delivery Modes (Configurable)
1. **Local / Single-VM MVP Mode:** Rust `axum` API serves `master.m3u8`, `manifest.mpd`, and `.m4s` segments straight from `StorageBackend` with proper `Content-Type`, `ETag`, `Accept-Ranges`, and `Cache-Control` headers.
2. **High-Scale CDN / Direct-S3 Mode:** `public_base_url` points directly to S3/R2 + CloudFront/Cloudflare CDN (or Nginx `X-Accel-Redirect`), bypassing the Rust API completely for media bytes while the API handles uploads, metadata, and manifest filtering.

---

## 3. Cost-Optimization Architecture Summary

| Cost Driver | Engineering Lever | Expected Impact |
| :--- | :--- | :--- |
| **Storage Footprint** | **CMAF single-storage** (`fMP4` shared by HLS & DASH) | **~50% storage savings** vs dual `.ts` + `fMP4` |
| **Raw Mezzanine Bloat** | Configurable **`delete_raw_after_ready`** (or S3 Glacier/IA lifecycle rule) | **~30–50% additional storage savings** |
| **Bitrate & Egress Waste** | **Capped CRF** (`-crf` + `-maxrate`) instead of CBR + **No-Upscale** ladder | **20–40% bandwidth savings** on simple/moderate scenes without visual loss |
| **Decode & Transcode CPU** | **Single-decode multi-output FFmpeg graph** + **HW encoder auto-detection** (`VideoToolbox` / `NVENC`) | **2–4x faster** local/VM processing; fewer worker hours |
| **Future Egress / CDN Cost** | **Immutable segment caching** (`Cache-Control: public, max-age=31536000, immutable`) + optional **AV1 (`libsvtav1`)** for hot videos | **>95% CDN cache hit ratio** + **30–50% lower bitrate** with AV1 |
| **Always-On Idle Cost** | Rust single-binary + SQLite local default (~20–40 MB RAM) | Runs on a **\$5/mo VM** or laptop with zero managed DB/queue bills |
