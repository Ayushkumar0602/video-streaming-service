# 05 — End-to-End Video Flow: Upload, Multi-Format Encoding & Network Delivery

This document walks through the complete lifecycle of a single video—from the moment a user selects a file to upload, through multi-resolution encoding and CMAF packaging, all the way to adaptive playback over the network.

---

## 1. Bird's-Eye View

```mermaid
flowchart LR
    U["1. Client Upload (tus chunks or PUT)"] --> S["2. Raw Storage (LocalFS or S3)"]
    S --> Q["3. Job Queue (SQLite Lease Queue)"]
    Q --> P["4. Probe & ABR Plan (ffprobe + No-Upscale)"]
    P --> E["5. Multi-Format Encode (FFmpeg Single-Decode)"]
    E --> K["6. CMAF Package (Shaka Packager -> fMP4)"]
    K --> O["7. Ready Storage (master.m3u8, manifest.mpd, .m4s)"]
    O --> N["8. Network Delivery (API / CDN -> Player ABR Loop)"]
```

---

## 2. Phase A — How the System Accepts & Stores an Incoming Video

Suppose a user uploads a `1.2 GB` `1080p` `.mp4` file (`demo.mp4`). Never load the file into server memory—every byte streams incrementally to storage.

```mermaid
sequenceDiagram
    participant Client as Web / Mobile / CLI Client
    participant API as stream-api (Axum)
    participant DB as MetadataStore (SQLite)
    participant Store as StorageBackend (OpenDAL)
    participant Queue as JobQueue

    Client->>API: POST /v1/videos (Upload-Length: 1200000000, filename: demo.mp4)
    API->>Store: init_upload(upload_id, raw_key)
    API->>DB: Insert VideoAsset (status = uploading) + UploadSession
    API-->>Client: 201 Created (Location: /v1/uploads/{id}, Tus-Resumable: 1.0.0)

    loop Resumable 8 MB Chunks (Network Drop Safe)
        Client->>API: PATCH /v1/uploads/{id} (Upload-Offset: N, bytes)
        API->>Store: append_upload_chunk(handle, offset, stream)
        API->>DB: Update bytes_received = N + chunk_len
        API-->>Client: 204 No Content (Upload-Offset: N + chunk_len)
    end

    Note over Client,Queue: Once bytes_received == Upload-Length
    API->>Store: finalize_upload(handle, videos/{id}/raw/source.mp4)
    API->>DB: Update VideoAsset (status = queued)
    API->>Queue: Enqueue TranscodeJob(video_id)
    API-->>Client: 204 No Content (Upload complete)
```

### What happens if the user's Wi-Fi drops at 60%?
1. The client calls `HEAD /v1/uploads/{upload_id}`.
2. `stream-api` reads `bytes_received` from `MetadataStore` and replies `Upload-Offset: 720000000`.
3. The client resumes `PATCH` from byte `720,000,000`—zero progress lost.

*(For quick local tests, `PUT /v1/uploads/{upload_id}` skips chunking and streams the whole body directly into `StorageBackend` in one request.)*

---

## 3. Phase B — How the Worker Probes & Plans Multiple Formats

A background worker (`stream-worker` or embedded worker loop) polls `JobQueue` and atomically claims `TranscodeJob` with a timed **lease** (`lease_expires_at`).

1. **Stage to Local Scratch (`{raw_staging_dir}/{job_id}/`):**
   - If `StorageBackend` is LocalFS, it reads locally; if S3/R2, it streams `raw/source.mp4` to scratch disk.
2. **Inspect with `ffprobe`:**
   - Reads exact source properties: e.g., `width=1920`, `height=1080`, `fps=30`, `duration=142.4s`, `has_audio=true`.
   - Rejects invalid or zero-frame files immediately (`status = failed` + webhook notification).
3. **Plan the ABR Ladder (`AbrLadderPlanner`):**
   - Compares source height (`1080`) against configured presets (`360p`, `480p`, `720p`, `1080p`):
     - **No-Upscale Rule:** If a user uploads a `720p` video, `1080p` is automatically skipped to save CPU, disk, and bandwidth.
     - **Aspect-Ratio Safe Scaling:** Landscape (`16:9`) scales by width/height; vertical (`9:16` Shorts/Reels) fits within the rung's short-edge/bounding box while forcing even pixel dimensions (`divisible by 2` required by H.264 `yuv420p`).

---

## 4. Phase C — Multi-Resolution Encoding & Unified CMAF Packaging

Instead of running 4 separate encode passes that decode the 1.2 GB source 4 times, **FFmpeg decodes the source once** and splits the decoded frames across all target rungs inside one filtergraph.

```mermaid
flowchart TD
    SRC["Source File (source.mp4)"] --> DEC["Single Video Decode + Audio Decode"]
    DEC --> THUMB["Extract Poster Thumbnail at 10% (thumbnails/poster.jpg)"]
    DEC --> SPL["FFmpeg split=4 Filter"]
    SPL --> R1["Scale 1920x1080 -> H.264 Capped CRF 21 (max 5M)"]
    SPL --> R2["Scale 1280x720 -> H.264 Capped CRF 22 (max 2.8M)"]
    SPL --> R3["Scale 854x480 -> H.264 Capped CRF 23 (max 1.4M)"]
    SPL --> R4["Scale 640x360 -> H.264 Capped CRF 24 (max 800k)"]
    DEC --> AUD["Encode 1x Shared Audio (AAC 128k)"]

    R1 & R2 & R3 & R4 & AUD --> SHAKA["Shaka Packager v3 (or FFmpeg fMP4 Fallback)"]
    SHAKA --> OUT["Unified CMAF Output Tree"]
```

### Why the Output Works Everywhere (Key Encoding Rules)
1. **Locked Keyframes (`-g 60 -keyint_min 60 -sc_threshold 0 -flags +cgop` at 30fps):**
   - Every single rung inserts an independent **IDR keyframe** every **2.0 seconds** (frames `0, 60, 120, 180...`).
   - Because keyframes occur at identical timestamps across `1080p`, `720p`, `480p`, and `360p`, a player can switch from `360p` at `t=6s` to `1080p` at `t=6s` with **zero visual glitch or decoder stall**.
2. **Hardware Acceleration + Capped CRF:**
   - On Mac (`VideoToolbox`), NVIDIA (`NVENC`), or Intel/AMD (`QSV`/`VAAPI`), encoding uses dedicated silicon for high speed; on standard CPUs it uses `libx264` Capped CRF (saving 20–40% bitrate on simple scenes without ever exceeding `maxrate`).
3. **Shared Audio Track (`a_default/`):**
   - Audio (`128 kbps AAC`) is packaged **once**, not duplicated inside all 4 video tiers.
4. **Unified CMAF (`fMP4`) Files:**
   - Shaka Packager cuts each rung into **6-second `.m4s` segments** (`3 GOPs` per segment) + one tiny `init.mp4` header, then generates **both**:
     - `master.m3u8` + `v_*/playlist.m3u8` (for **Apple HLS / Safari / iOS / `hls.js`**)
     - `manifest.mpd` (for **MPEG-DASH / Android / Smart TVs / `shaka-player`**)
   - Both manifests point to the **exact same `.m4s` files**—cutting storage ~50%.

### Resulting Files Committed to `StorageBackend`
```text
videos/{video_id}/
├── raw/source.mp4                   # Kept or deleted per delete_raw_after_ready
├── thumbnails/poster.jpg
└── cmaf/
    ├── master.m3u8                  # HLS Multivariant Playlist
    ├── manifest.mpd                 # DASH MPD Manifest
    ├── a_default/
    │   ├── playlist.m3u8
    │   ├── init.mp4
    │   ├── seg_00001.m4s ... seg_00024.m4s
    ├── v_1080p/ (init.mp4, seg_00001.m4s ... seg_00024.m4s, playlist.m3u8)
    ├── v_720p/  (init.mp4, seg_00001.m4s ... seg_00024.m4s, playlist.m3u8)
    ├── v_480p/  (init.mp4, seg_00001.m4s ... seg_00024.m4s, playlist.m3u8)
    └── v_360p/  (init.mp4, seg_00001.m4s ... seg_00024.m4s, playlist.m3u8)
```

Once uploaded to `StorageBackend`, the worker marks the video `ready` in `MetadataStore`, fires the optional `video.ready` webhook, and deletes the temporary local scratch folder.

---

## 5. Phase D — How Video is Served Over the Network (Playback & Adaptive Switching)

When a viewer opens a video page in a browser, mobile app, or Smart TV, the player never downloads the whole video upfront. It performs an **adaptive HTTP pull loop**:

```mermaid
sequenceDiagram
    participant Player as Video Player (hls.js / Safari / Shaka)
    participant API as stream-api (Axum)
    participant Edge as Storage / CDN (LocalFS or S3+CDN)

    Player->>API: GET /streams/{id}/master.m3u8
    alt Video still uploading or processing
        API-->>Player: 202 Accepted (Retry-After: 2, progress_pct: 45)
    else Video is ready
        API-->>Player: 200 OK (master.m3u8 listing 360p..1080p + audio)
    end

    Note over Player: Player checks initial bandwidth -> starts with 720p
    Player->>API: GET /streams/{id}/v_720p/playlist.m3u8
    API-->>Player: 200 OK (List of 24 segments, 6s each)
    Player->>Edge: GET /streams/{id}/v_720p/init.mp4
    Edge-->>Player: 200 OK (Decoder config boxes, cached immutably)
    Player->>Edge: GET /streams/{id}/a_default/init.mp4 + seg_00001.m4s
    Player->>Edge: GET /streams/{id}/v_720p/seg_00001.m4s (0s - 6s)
    Edge-->>Player: 200 OK (Cache-Control: max-age=31536000, immutable)

    Note over Player: Network throughput rises to 12 Mbps -> player steps up!
    Player->>API: GET /streams/{id}/v_1080p/playlist.m3u8
    Player->>Edge: GET /streams/{id}/v_1080p/init.mp4
    Player->>Edge: GET /streams/{id}/v_1080p/seg_00002.m4s (6s - 12s)

    Note over Player: User drags scrub bar to 01:30 (90s -> segment 16)
    Player->>Edge: GET /streams/{id}/v_1080p/seg_00016.m4s
```

### Key Network Delivery Mechanics
1. **Graceful Readiness (`202` vs `200`):**
   - If a client requests `master.m3u8` while transcoding is still running, the API returns `202 Accepted` with `progress_pct` so UIs show a progress bar instead of throwing a broken-video error.
2. **Dynamic Profile Filtering (`?profiles=360p,720p`):**
   - External apps can cap bandwidth for mobile users or free tiers simply by requesting `/streams/{id}/master.m3u8?profiles=360p,720p`. `stream-api` filters the playlist lines in microseconds with zero re-encoding.
3. **Byte-Range (`206 Partial Content`) & Scrubbing:**
   - Every media endpoint supports `Accept-Ranges: bytes` and HTTP `206` partial content responses.
   - Seeking to `01:30` does **not** download `00:00–01:30`—the player maps `90s / 6s = segment 16` and fetches only `seg_00016.m4s` (~1–3 MB).
4. **Local Serving vs Production CDN Offload (`public_base_url`):**
   - **Local MVP:** `stream-api` streams `master.m3u8` and `.m4s` bytes straight from `LocalFS` via `OpenDAL`.
   - **Scaled Production:** Set `storage.public_base_url = "https://cdn.example.com"`. `stream-api` still handles `master.m3u8` (preserving `202` checks and `?profiles=` filtering), but rewrites the segment/variant URIs inside the playlist to point directly to `https://cdn.example.com/videos/{id}/cmaf/...`. Heavy `.m4s` segment downloads never touch your Rust servers—they serve straight from CDN edge caches with `Cache-Control: public, max-age=31536000, immutable`.
