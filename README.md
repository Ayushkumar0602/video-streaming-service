# Video Streaming Service

Self-hosted, YouTube-grade adaptive bitrate (ABR) VOD transcoding and **CMAF (HLS + MPEG-DASH)** streaming engine written in Rust. Built with strict Low-Level Design (LLD) boundaries so it runs with zero external dependencies on a single laptop or VM (`LocalFS` + `SQLite`) and scales cleanly to S3/R2, CDN origin shielding, and split API/worker processes.

## Architecture Overview

- **Control Plane & Delivery (`stream-api`, `stream-server`)**: Axum HTTP server exposing `tus` v1.0.0 resumable uploads (`POST`/`HEAD`/`PATCH`) + direct `PUT`, video metadata CRUD, `202 Accepted` readiness polling, HTTP `206` byte-range `.m4s` serving, optional `?profiles=` playlist filtering, and static `web/` studio hosting.
- **Media Pipeline (`stream-media`, `stream-worker`)**: `ffprobe` inspection → no-upscale ABR ladder planning (`360p`, `480p`, `720p`, `1080p`, or custom rungs) → single-decode multi-rung H.264/AAC FFmpeg encoding (with auto hardware acceleration for VideoToolbox/NVENC/QSV/VAAPI or CPU `libx264`) → **Shaka Packager** CMAF output (shared `init.mp4` + `.m4s` segments for both HLS `master.m3u8` and MPEG-DASH `manifest.mpd`, with automatic FFmpeg HLS-fMP4 fallback when `packager` is absent).
- **Storage & State (`stream-storage`, `stream-metadata`, `stream-queue`)**: Apache OpenDAL (`LocalFS` or `S3`/R2/MinIO), SQLite metadata & lease-based job queue with crash recovery, active cancellation on `DELETE`, and HMAC-SHA256 webhooks.

```text
crates/
├── stream-core      # Domain models, Config (Figment), Storage/Queue/Media ports
├── stream-storage   # OpenDAL LocalFS & S3-compatible backend + resumable upload coordinator
├── stream-metadata  # SQLite metadata store & migrations
├── stream-queue     # Durable SQLite job queue with timed leases & backoff
├── stream-media     # ffprobe, ABR planner, FFmpeg transcoder, Shaka/FFmpeg CMAF packager
├── stream-worker    # Pipeline orchestrator, active cancellation, HMAC webhooks
├── stream-api       # Axum routes (/healthz, /v1/videos, /v1/uploads, /streams/*)
└── stream-server    # Binary entrypoint & runtime wiring (--config, --mode, --web-dir)
```

---

## Quickstart

### Option 1: Docker Compose (Recommended — includes `ffmpeg` & `shaka-packager`)

```bash
docker compose up --build
```

- **Reference Web Studio & ABR Player:** `http://localhost:8080`
- **Health & Capabilities:** `http://localhost:8080/healthz`
- Persistent storage and SQLite database are stored in the named Docker volume `stream_data` (mounted at `/data` inside the container).

#### Split Container Targets (`Dockerfile`)

The multi-stage [`Dockerfile`](./Dockerfile) defaults to `all-in-one` on bare `docker build .`, and also provides slim split images sharing `runtime-base`:

```bash
# Control plane only (HTTP API + web/ UI; no ffmpeg, ffprobe, or shaka-packager)
docker build --target control-plane -t stream-control-plane .

# Worker only (ffmpeg + ffprobe + shaka-packager; no web/ UI or exposed HTTP port)
docker build --target worker -t stream-worker .

# Run a one-shot worker that claims the next queued job and exits cleanly
docker run --rm -e STREAM_DATABASE__URL=... -e STREAM_STORAGE__BACKEND=s3 ... \
  stream-worker --config /etc/stream/stream.toml --mode worker-once --claim-next
```

### Option 2: Native macOS / Linux

**Prerequisites:**
- Rust toolchain (`1.75+`)
- `ffmpeg` and `ffprobe` on `PATH`
- Optional: `packager` (Shaka Packager v3) on `PATH` for dual HLS + MPEG-DASH CMAF (falls back to FFmpeg HLS-fMP4 automatically if absent)

```bash
# macOS (Homebrew)
brew install rust ffmpeg

# Ubuntu / Debian
sudo apt-get update && sudo apt-get install -y ffmpeg

# Copy example config and run (uses LocalFS + SQLite under ./data)
cp stream.example.toml stream.toml
cargo run -p stream-server -- --config stream.toml
```

Open **`http://localhost:8080`** to access the Reference Web Studio (resumable `tus` upload, live transcode progress, and HLS/DASH ABR player).

### CLI Flags

```text
stream-server [OPTIONS]
  --config <PATH>    Path to TOML config file (falls back to ./stream.toml if present)
  --mode <MODE>      Override server execution mode: all | api | worker | worker-once
  --job-id <ID>      Explicit transcode job ID to run and exit (--mode worker-once)
  --claim-next       Claim and execute the next pending job and exit (--mode worker-once)
  --web-dir <PATH>   Directory containing static web UI assets [default: ./web]
```

---

## API & Upload Examples (`curl` / `tus`)

### 1. Check Server & Toolchain Capabilities

```bash
curl -s http://localhost:8080/healthz | jq
```

### 2. Direct Streaming Upload (`POST` + `PUT` dev shortcut)

```bash
# Create the video asset and upload session
CREATE=$(curl -s -X POST http://localhost:8080/v1/videos \
  -H "Content-Type: application/json" \
  -d '{"title": "Demo Clip", "filename": "demo.mp4"}')

VIDEO_ID=$(echo "$CREATE" | jq -r '.video_id')
UPLOAD_URL=$(echo "$CREATE" | jq -r '.upload_url')

# Stream the file directly and enqueue transcoding
curl -X PUT "http://localhost:8080${UPLOAD_URL}" \
  --data-binary @demo.mp4
```

### 3. Resumable `tus` v1.0.0 Upload (`POST` + `HEAD` + `PATCH`)

```bash
FILE="demo.mp4"
SIZE=$(wc -c < "$FILE" | tr -d ' ')
META_FILENAME=$(printf "demo.mp4" | base64)

# 1. Create tus upload session
UPLOAD_PATH=$(curl -si -X POST http://localhost:8080/v1/videos \
  -H "Tus-Resumable: 1.0.0" \
  -H "Upload-Length: ${SIZE}" \
  -H "Upload-Metadata: filename ${META_FILENAME}" \
  | awk -F': ' 'tolower($1)=="location"{print $2}' | tr -d '\r')

# 2. (Optional) Query current offset for resume
curl -sI "http://localhost:8080${UPLOAD_PATH}" \
  -H "Tus-Resumable: 1.0.0"

# 3. Upload bytes starting at Upload-Offset: 0
curl -i -X PATCH "http://localhost:8080${UPLOAD_PATH}" \
  -H "Tus-Resumable: 1.0.0" \
  -H "Content-Type: application/offset+octet-stream" \
  -H "Upload-Offset: 0" \
  --data-binary @"$FILE"
```

### 4. Poll Readiness & Stream HLS / DASH

```bash
# Returns HTTP 202 JSON while processing, then HTTP 200 master playlist when ready
curl -i "http://localhost:8080/streams/${VIDEO_ID}/master.m3u8"

# Optional ABR rung filtering on HLS master playlist
curl -s "http://localhost:8080/streams/${VIDEO_ID}/master.m3u8?profiles=360p,720p"

# MPEG-DASH manifest (when Shaka Packager is enabled/available)
curl -s "http://localhost:8080/streams/${VIDEO_ID}/manifest.mpd"

# Full metadata, renditions, and playback URLs
curl -s "http://localhost:8080/v1/videos/${VIDEO_ID}" | jq

# Cancel active transcode / purge stored segments & metadata
curl -i -X DELETE "http://localhost:8080/v1/videos/${VIDEO_ID}"
```

---

## Configuration (`LocalFS` vs `S3` / `R2` / `MinIO`)

See [`stream.example.toml`](./stream.example.toml) for every option and default. Any key can be overridden via `STREAM_<SECTION>__<KEY>` environment variables.

### Local Filesystem (Default)

```toml
[storage]
backend = "local"
local_root = "./data/storage"

[database]
url = "sqlite://./data/stream.db?mode=rwc"
```

### S3-Compatible Object Storage (AWS S3, Cloudflare R2, MinIO)

```toml
[storage]
backend = "s3"
s3_bucket = "my-stream-bucket"
s3_region = "auto" # "us-east-1" for AWS, "auto" for Cloudflare R2
s3_endpoint = "https://<account-id>.r2.cloudflarestorage.com"
public_base_url = "https://cdn.example.com" # Optional: rewrites manifests to offload .m4s reads to CDN
delete_raw_after_ready = true
```

Export standard AWS credentials before starting `stream-server`:

```bash
export AWS_ACCESS_KEY_ID="your-access-key"
export AWS_SECRET_ACCESS_KEY="your-secret-key"
```

---

## Documentation

- [**Operator & Developer Usage Guide (`docs/USAGE.md`)**](./docs/USAGE.md)
- [Documentation Index](./docs/README.md)
- [01 — Protocols & Adaptive Bitrate (ABR) Research](./docs/01-research-protocols-and-abr.md)
- [02 — Language, Tech Stack & Libraries](./docs/02-tech-stack-and-libraries.md)
- [03 — Processing Pipeline, Storage & Cost Optimization](./docs/03-pipeline-storage-and-cost-optimization.md)
- [04 — LLD Boundaries & Future HLD Scaling Path](./docs/04-lld-architecture-and-future-hld.md)
- [05 — End-to-End Video Flow](./docs/05-end-to-end-video-flow.md)
- [Design Specification](./docs/superpowers/specs/2026-11-28-video-streaming-service-design.md)
- [Implementation Plans](./docs/plan/mcp/README.md)
